from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from it_stream import (
    ItProcessResultV1,
    build_it_projection_plan_v1,
    build_it_projection_ref_v1,
    build_it_projection_result_v1,
    build_it_vector_handoff_plan_v1,
    build_it_vector_handoff_ref_v1,
    build_it_vector_handoff_result_v1,
    canonical_it_read_result_json_v1,
    dump_it_artifacts,
    process_file,
    run_it_sync_from_process_result_v1,
    validate_it_read_result_v1,
    write_it_projection_artifacts_v1,
    write_it_read_result_staging_v1,
    write_it_vector_handoff_artifacts_v1,
)
from it_stream.sources.sqlite_source import SQLITE_LOCAL_SOURCE_KIND
from zephyr_core.contracts.v2.artifact_manifest import (
    MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION,
    MINIMAL_ARTIFACT_MANIFEST_KIND,
    MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION,
    MinimalArtifactDescriptorV1,
    MinimalArtifactManifestV1,
    MinimalArtifactSourceRefV1,
    MinimalArtifactVisibilityV1,
    canonical_minimal_artifact_manifest_json_v1,
    compute_minimal_artifact_manifest_sha256_v1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.minimal_workflow_runtime import MinimalWorkflowRunV1
from zephyr_ingest._internal.artifact_manifest import (
    MINIMAL_ARTIFACT_MANIFEST_FILENAME,
    MinimalArtifactManifestBuildSpecV1,
    build_minimal_artifact_descriptor_v1,
    find_unregistered_output_paths_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MINIMAL_WORKFLOW_RUN_FILENAME,
    MinimalWorkflowStepResultBuildSpecV1,
    write_minimal_workflow_run_for_local_spine_v1,
)

P3_R01_EVIDENCE_SUMMARY_FILENAME = "p3_r01_evidence_summary.json"
P3_R01_WORKFLOW_ID = "workflow-p3-it-representative-runtime"
P3_R01_RUN_ID = "run-p3-r01"
P3_R01_TASK_ID = "task-p3-r01-sqlite"
P3_R01_CREATED_AT_UTC = "2026-01-01T00:00:00Z"
P3_R01_COMPLETED_AT_UTC = "2026-01-01T00:00:01Z"
_PIPELINE_VERSION = "p3-r01"
_SOURCE_DB_RELATIVE_PATH = Path("source") / "customers.sqlite"
_SOURCE_SPEC_RELATIVE_PATH = Path("source") / "sqlite_source_spec.json"
_FORBIDDEN_OUTPUT_FILENAMES = frozenset(
    {
        "embeddings.jsonl",
        "vectors.jsonl",
        "provider_response.json",
        "destination_write_result.json",
        "public_api.json",
        "vector_db_execution.json",
        "hosted_connector_catalog.json",
        "exactly_once.json",
    }
)


@dataclass(frozen=True, slots=True)
class Phase3ItRepresentativeRuntimeResultV1:
    out_dir: Path
    sqlite_database_path: Path
    sqlite_source_spec_path: Path
    sync_result_path: Path
    sync_summary_path: Path
    evidence_summary_path: Path
    artifact_manifest_path: Path
    workflow_run_path: Path
    artifact_manifest: MinimalArtifactManifestV1
    workflow_run: MinimalWorkflowRunV1
    artifact_id_by_kind: dict[str, str]
    unregistered_output_paths: tuple[Path, ...]
    process_backend: str
    staging_ref: str
    projection_ref: str
    handoff_ref: str


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _pretty_json_text(payload: object) -> str:
    return f"{json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)}\n"


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(_pretty_json_text(payload), encoding="utf-8")


def _write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _read_json_mapping(path: Path) -> Mapping[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object at {path}")
    return cast("Mapping[str, object]", payload)


def _artifact_ids_by_kind(manifest: MinimalArtifactManifestV1) -> dict[str, str]:
    return {
        artifact["artifact_kind"]: artifact["artifact_id"] for artifact in manifest["artifacts"]
    }


def _artifact_id(
    *,
    run_id: str,
    task_id: str,
    artifact_kind: str,
    relative_path: str,
    visibility: MinimalArtifactVisibilityV1,
    producer: str,
) -> str:
    body = (
        f"minimal_artifact_manifest_v1\n{run_id}\n{task_id}\n{artifact_kind}\n"
        f"{relative_path}\n{visibility}\n{producer}\n"
    ).encode("utf-8")
    return f"minart_v1_{hashlib.sha256(body).hexdigest()}"


def _artifact_manifest_descriptor(*, run_id: str, task_id: str) -> MinimalArtifactDescriptorV1:
    artifact_kind = "artifact_manifest"
    relative_path = MINIMAL_ARTIFACT_MANIFEST_FILENAME
    visibility: MinimalArtifactVisibilityV1 = "operator"
    producer = "zephyr-ingest"
    return {
        "schema_version": MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION,
        "artifact_id": _artifact_id(
            run_id=run_id,
            task_id=task_id,
            artifact_kind=artifact_kind,
            relative_path=relative_path,
            visibility=visibility,
            producer=producer,
        ),
        "artifact_kind": artifact_kind,
        "path": relative_path,
        "relative_path": relative_path,
        "media_type": "application/json",
        "visibility": visibility,
        "hash_status": "not_hashed",
        "sha256": None,
        "size_bytes": None,
        "created": True,
        "required": True,
        "producer": producer,
        "metadata": {
            "self_referential_manifest": True,
            "hash_policy": "not_hashed_to_avoid_manifest_self_hash_cycle",
        },
    }


def _build_manifest(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    source_ref: MinimalArtifactSourceRefV1,
    artifact_specs: Sequence[MinimalArtifactManifestBuildSpecV1],
) -> MinimalArtifactManifestV1:
    descriptors = [
        build_minimal_artifact_descriptor_v1(
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            spec=spec,
        )
        for spec in artifact_specs
    ]
    descriptors.append(_artifact_manifest_descriptor(run_id=run_id, task_id=task_id))
    ordered_descriptors = sorted(
        descriptors,
        key=lambda descriptor: (
            descriptor["visibility"],
            descriptor["artifact_kind"],
            descriptor["relative_path"],
            descriptor["producer"],
        ),
    )
    manifest: MinimalArtifactManifestV1 = {
        "schema_version": MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION,
        "manifest_kind": MINIMAL_ARTIFACT_MANIFEST_KIND,
        "run_id": run_id,
        "task_id": task_id,
        "flow_kind": "it",
        "profile": "minimal",
        "source_ref": source_ref,
        "artifacts": ordered_descriptors,
        "manifest_sha256": None,
        "created_at_utc": P3_R01_CREATED_AT_UTC,
        "metadata": {
            "helper": "phase3_it_representative_runtime",
            "representative_source": "sqlite_local_source_v1",
            "runtime_closure": "p3_r01",
            "phase3_ready": "not_claimed",
            "phase4_ready": "not_claimed",
        },
    }
    manifest["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest)
    return validate_minimal_artifact_manifest_v1(manifest)


def _write_manifest(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    source_ref: MinimalArtifactSourceRefV1,
    artifact_specs: Sequence[MinimalArtifactManifestBuildSpecV1],
) -> MinimalArtifactManifestV1:
    manifest = _build_manifest(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        source_ref=source_ref,
        artifact_specs=artifact_specs,
    )
    path = out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(
        canonical_minimal_artifact_manifest_json_v1(
            cast("Mapping[str, object]", manifest),
            pretty=True,
        ),
        encoding="utf-8",
    )
    tmp_path.replace(path)
    return validate_minimal_artifact_manifest_v1(_read_json_mapping(path))


def _reject_preexisting_files(out_dir: Path) -> None:
    if not out_dir.exists():
        return
    files = sorted(path for path in out_dir.rglob("*") if path.is_file())
    if not files:
        return
    forbidden = [path for path in files if path.name in _FORBIDDEN_OUTPUT_FILENAMES]
    if forbidden:
        names = ", ".join(path.name for path in forbidden)
        raise ValueError(f"P3-R01 forbidden pre-existing output detected: {names}")
    raise ValueError("P3-R01 output directory must not contain pre-existing files")


def _create_sqlite_fixture(database_path: Path) -> None:
    database_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(database_path) as connection:
        connection.execute("PRAGMA journal_mode=OFF")
        connection.execute("PRAGMA synchronous=OFF")
        connection.execute(
            "CREATE TABLE customers ("
            "id TEXT PRIMARY KEY, "
            "updated_at TEXT NOT NULL, "
            "name TEXT NOT NULL, "
            "tier TEXT NOT NULL)"
        )
        connection.executemany(
            "INSERT INTO customers (id, updated_at, name, tier) VALUES (?, ?, ?, ?)",
            [
                ("cust-3", "2026-01-04T00:00:00Z", "Cy", "bronze"),
                ("cust-1", "2026-01-02T00:00:00Z", "Ada", "gold"),
                ("cust-2", "2026-01-03T00:00:00Z", "Bob", "silver"),
            ],
        )


def _sqlite_source_spec_payload() -> dict[str, object]:
    return {
        "source": {
            "kind": SQLITE_LOCAL_SOURCE_KIND,
            "stream": "customers",
            "database_path": _SOURCE_DB_RELATIVE_PATH.as_posix(),
            "table": "customers",
            "columns": ["id", "updated_at", "name", "tier"],
            "cursor_column": "updated_at",
            "cursor_start": None,
            "batch_size": 2,
        }
    }


def _write_source_fixture(out_dir: Path) -> tuple[Path, Path, str]:
    database_path = out_dir / _SOURCE_DB_RELATIVE_PATH
    source_spec_path = out_dir / _SOURCE_SPEC_RELATIVE_PATH
    _create_sqlite_fixture(database_path)
    source_spec_payload = _sqlite_source_spec_payload()
    _write_json(source_spec_path, source_spec_payload)
    source_spec_sha256 = _sha256_text(_canonical_json_text(source_spec_payload))
    return database_path, source_spec_path, source_spec_sha256


def _process_sqlite_source_from_out_dir(
    *,
    out_dir: Path,
    source_spec_sha256: str,
) -> ItProcessResultV1:
    original_cwd = Path.cwd()
    try:
        os.chdir(out_dir)
        return process_file(
            filename=_SOURCE_SPEC_RELATIVE_PATH.as_posix(),
            sha256=source_spec_sha256,
            size_bytes=(out_dir / _SOURCE_SPEC_RELATIVE_PATH).stat().st_size,
        )
    finally:
        os.chdir(original_cwd)


def _write_sync_result_artifacts(
    *,
    out_dir: Path,
    read_result: Mapping[str, object],
) -> tuple[Path, Path, dict[str, object]]:
    sync_dir = out_dir / "sync"
    sync_result = validate_it_read_result_v1(read_result)
    sync_result_path = sync_dir / "sync_result.json"
    _write_text(sync_result_path, canonical_it_read_result_json_v1(sync_result))
    final_checkpoint = sync_result.get("final_checkpoint")
    final_cursor: str | None = None
    if final_checkpoint is not None:
        cursor = final_checkpoint.get("state", {}).get("cursor")
        if isinstance(cursor, str):
            final_cursor = cursor
    summary: dict[str, object] = {
        "schema_version": 1,
        "status": sync_result["status"],
        "request_id": sync_result["request"]["request_id"],
        "connector_ref": sync_result["request"]["connector_ref"],
        "stream_id": sync_result["request"]["stream_id"],
        "sync_mode": sync_result["request"]["sync_mode"],
        "batch_count": len(sync_result["batches"]),
        "record_count": sum(len(batch["records"]) for batch in sync_result["batches"]),
        "final_cursor": final_cursor,
        "read_result_sha256": _sha256_text(canonical_it_read_result_json_v1(sync_result)),
    }
    sync_summary_path = sync_dir / "sync_summary.json"
    _write_json(sync_summary_path, summary)
    return sync_result_path, sync_summary_path, summary


def _artifact_specs_from_refs(
    *,
    out_dir: Path,
    root_dir: Path,
    refs: Sequence[Mapping[str, object]],
    kind_map: Mapping[str, str],
    visibility: MinimalArtifactVisibilityV1,
    producer: str,
) -> list[MinimalArtifactManifestBuildSpecV1]:
    specs: list[MinimalArtifactManifestBuildSpecV1] = []
    for ref in refs:
        ref_kind = ref["artifact_kind"]
        if not isinstance(ref_kind, str):
            raise ValueError("artifact ref kind must be a string")
        mapped_kind = kind_map[ref_kind]
        ref_path = ref["path"]
        if not isinstance(ref_path, str):
            raise ValueError("artifact ref path must be a string")
        specs.append(
            MinimalArtifactManifestBuildSpecV1(
                path=root_dir / ref_path,
                artifact_kind=mapped_kind,
                visibility=visibility,
                producer=producer,
                media_type=(
                    "application/x-ndjson" if ref_path.endswith(".jsonl") else "application/json"
                ),
                metadata={"source_artifact_ref": cast("str", ref["artifact_ref"])},
            )
        )
    return specs


def _base_artifact_specs(
    *,
    out_dir: Path,
    evidence_required: bool,
    workflow_required: bool,
    staging_refs: Sequence[Mapping[str, object]],
    projection_refs: Sequence[Mapping[str, object]],
    handoff_refs: Sequence[Mapping[str, object]],
) -> tuple[MinimalArtifactManifestBuildSpecV1, ...]:
    specs: list[MinimalArtifactManifestBuildSpecV1] = [
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / _SOURCE_DB_RELATIVE_PATH,
            artifact_kind="sqlite_database",
            visibility="internal",
            producer="zephyr-ingest",
            media_type="application/vnd.sqlite3",
            metadata={"source_kind": SQLITE_LOCAL_SOURCE_KIND},
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / _SOURCE_SPEC_RELATIVE_PATH,
            artifact_kind="sqlite_source_spec",
            visibility="operator",
            producer="zephyr-ingest",
            media_type="application/json",
            metadata={"source_kind": SQLITE_LOCAL_SOURCE_KIND},
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / "records.jsonl",
            artifact_kind="it_records",
            visibility="operator",
            producer="it-stream",
            media_type="application/x-ndjson",
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / "checkpoint.json",
            artifact_kind="it_checkpoint",
            visibility="internal",
            producer="it-stream",
            media_type="application/json",
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / "logs.jsonl",
            artifact_kind="it_logs",
            visibility="internal",
            producer="it-stream",
            media_type="application/x-ndjson",
            required=False,
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / "sync" / "sync_result.json",
            artifact_kind="it_sync_result",
            visibility="operator",
            producer="it-stream",
            media_type="application/json",
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / "sync" / "sync_summary.json",
            artifact_kind="it_sync_summary",
            visibility="evidence",
            producer="it-stream",
            media_type="application/json",
        ),
    ]
    specs.extend(
        _artifact_specs_from_refs(
            out_dir=out_dir,
            root_dir=out_dir / "staging",
            refs=staging_refs,
            kind_map={
                "records_jsonl": "it_staging_records",
                "batches_jsonl": "it_staging_batches",
                "checkpoints_jsonl": "it_staging_checkpoints",
                "final_checkpoint_json": "it_staging_final_checkpoint",
                "manifest_json": "it_staging_manifest",
                "summary_json": "it_staging_summary",
            },
            visibility="operator",
            producer="it-stream",
        )
    )
    specs.extend(
        _artifact_specs_from_refs(
            out_dir=out_dir,
            root_dir=out_dir / "projection",
            refs=projection_refs,
            kind_map={
                "text_documents_jsonl": "it_projection_text_documents",
                "chunks_jsonl": "it_projection_chunks",
                "projection_manifest_json": "it_projection_manifest",
                "projection_summary_json": "it_projection_summary",
            },
            visibility="operator",
            producer="it-stream",
        )
    )
    specs.extend(
        _artifact_specs_from_refs(
            out_dir=out_dir,
            root_dir=out_dir / "vector_handoff",
            refs=handoff_refs,
            kind_map={
                "handoff_items_jsonl": "it_vector_handoff_items",
                "handoff_manifest_json": "it_vector_handoff_manifest",
                "handoff_summary_json": "it_vector_handoff_summary",
            },
            visibility="operator",
            producer="it-stream",
        )
    )
    specs.extend(
        [
            MinimalArtifactManifestBuildSpecV1(
                path=out_dir / P3_R01_EVIDENCE_SUMMARY_FILENAME,
                artifact_kind="p3_r01_evidence_summary",
                visibility="evidence",
                producer="zephyr-ingest",
                media_type="application/json",
                required=evidence_required,
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=out_dir / MINIMAL_WORKFLOW_RUN_FILENAME,
                artifact_kind="workflow_run",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
                required=workflow_required,
            ),
        ]
    )
    return tuple(specs)


def _source_ref(*, source_spec_sha256: str) -> MinimalArtifactSourceRefV1:
    source_id = f"p3_r01_sqlite_{source_spec_sha256[:16]}"
    return {
        "schema_version": 1,
        "source_uri": "local-fixture://p3-r01/sqlite/customers",
        "source_sha256": source_spec_sha256,
        "source_id": source_id,
        "source_kind": SQLITE_LOCAL_SOURCE_KIND,
        "metadata": {
            "table": "customers",
            "cursor_column": "updated_at",
            "selected_columns": ["id", "updated_at", "name", "tier"],
            "credential_free": True,
            "network": "not_used",
        },
    }


def _write_evidence_summary(
    *,
    out_dir: Path,
    source_spec_sha256: str,
    process_backend: str,
    sync_summary: Mapping[str, object],
    staging_summary: Mapping[str, object],
    projection_summary: Mapping[str, object],
    handoff_summary: Mapping[str, object],
    artifact_kinds: Sequence[str],
    workflow_step_ids: Sequence[str],
    unregistered_output_paths: Sequence[Path],
) -> Path:
    payload: dict[str, object] = {
        "schema_version": 1,
        "goal_id": "Kernel-P-Phase3-P3-R01",
        "representative_source": SQLITE_LOCAL_SOURCE_KIND,
        "source_spec_sha256": source_spec_sha256,
        "process_backend": process_backend,
        "sync_summary": dict(sync_summary),
        "staging_summary": dict(staging_summary),
        "projection_summary": dict(projection_summary),
        "handoff_summary": dict(handoff_summary),
        "artifact_kinds": list(artifact_kinds),
        "workflow_step_ids": list(workflow_step_ids),
        "unregistered_output_paths": [
            path.relative_to(out_dir).as_posix() for path in unregistered_output_paths
        ],
        "nonclaims": [
            "vector_DB_runtime",
            "embedding_provider_runtime",
            "destination_write_runtime",
            "hosted_connector_catalog",
            "exactly_once",
            "phase3_ready",
            "phase4_ready",
        ],
    }
    path = out_dir / P3_R01_EVIDENCE_SUMMARY_FILENAME
    _write_json(path, payload)
    return path


def _workflow_steps(
    artifact_id_by_kind: Mapping[str, str],
) -> tuple[MinimalWorkflowStepResultBuildSpecV1, ...]:
    return (
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="source",
            step_kind="source",
            status="succeeded",
            output_refs=("p3_r01_sqlite_source",),
            artifact_refs=(
                artifact_id_by_kind["sqlite_database"],
                artifact_id_by_kind["sqlite_source_spec"],
            ),
            output_policy="minimal",
            metadata={"source_kind": SQLITE_LOCAL_SOURCE_KIND},
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="it_process",
            step_kind="it",
            flow_kind="it",
            status="succeeded",
            depends_on=("source",),
            artifact_refs=(
                artifact_id_by_kind["it_records"],
                artifact_id_by_kind["it_checkpoint"],
                artifact_id_by_kind["it_logs"],
            ),
            output_policy="minimal",
            metadata={"backend": "sqlite-local"},
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="sync",
            step_kind="it",
            flow_kind="it",
            status="succeeded",
            depends_on=("it_process",),
            artifact_refs=(
                artifact_id_by_kind["it_sync_result"],
                artifact_id_by_kind["it_sync_summary"],
            ),
            output_policy="minimal",
            metadata={"sync_mode": "full_refresh"},
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="staging",
            step_kind="it",
            flow_kind="it",
            status="succeeded",
            depends_on=("sync",),
            artifact_refs=(
                artifact_id_by_kind["it_staging_records"],
                artifact_id_by_kind["it_staging_batches"],
                artifact_id_by_kind["it_staging_checkpoints"],
                artifact_id_by_kind["it_staging_final_checkpoint"],
                artifact_id_by_kind["it_staging_manifest"],
                artifact_id_by_kind["it_staging_summary"],
            ),
            output_policy="minimal",
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="projection",
            step_kind="it",
            flow_kind="it",
            status="succeeded",
            depends_on=("staging",),
            artifact_refs=(
                artifact_id_by_kind["it_projection_text_documents"],
                artifact_id_by_kind["it_projection_chunks"],
                artifact_id_by_kind["it_projection_manifest"],
                artifact_id_by_kind["it_projection_summary"],
            ),
            output_policy="minimal",
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="vector_handoff",
            step_kind="it",
            flow_kind="it",
            status="succeeded",
            depends_on=("projection",),
            artifact_refs=(
                artifact_id_by_kind["it_vector_handoff_items"],
                artifact_id_by_kind["it_vector_handoff_manifest"],
                artifact_id_by_kind["it_vector_handoff_summary"],
            ),
            output_policy="handoff_only",
            metadata={
                "gate_status": "ready",
                "vector_DB_runtime": "not_executed",
                "embedding_provider_runtime": "not_executed",
            },
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="deliver",
            step_kind="deliver",
            status="succeeded",
            depends_on=("vector_handoff",),
            evidence_refs=(artifact_id_by_kind["p3_r01_evidence_summary"],),
            output_policy="evidence_only",
            metadata={"destination_write_runtime": "not_executed"},
        ),
    )


def _load_workflow(path: Path) -> MinimalWorkflowRunV1:
    from zephyr_core.contracts.v2.minimal_workflow_runtime import validate_minimal_workflow_run_v1

    return validate_minimal_workflow_run_v1(_read_json_mapping(path))


def write_phase3_it_representative_runtime_closure_v1(
    *,
    out_dir: Path,
) -> Phase3ItRepresentativeRuntimeResultV1:
    _reject_preexisting_files(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    sqlite_database_path, sqlite_source_spec_path, source_spec_sha256 = _write_source_fixture(
        out_dir
    )
    process_result = _process_sqlite_source_from_out_dir(
        out_dir=out_dir,
        source_spec_sha256=source_spec_sha256,
    )
    if process_result.backend != "sqlite-local":
        raise ValueError("P3-R01 representative process_file backend must be sqlite-local")
    dump_it_artifacts(out_dir=out_dir, result=process_result, pipeline_version=_PIPELINE_VERSION)

    read_result = run_it_sync_from_process_result_v1(
        result=process_result,
        request_id="p3_r01_sqlite_full_refresh",
        connector_ref="sqlite_local_source_v1",
        stream_id="customers",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("id",),
        batch_size=2,
    )
    sync_result_path, sync_summary_path, sync_summary = _write_sync_result_artifacts(
        out_dir=out_dir,
        read_result=read_result,
    )
    staging_result = write_it_read_result_staging_v1(
        read_result=read_result,
        staging_dir=out_dir / "staging",
    )
    projection_ref = build_it_projection_ref_v1(
        read_result=read_result,
        projection_mode="selected_fields_text",
        selected_fields=("id", "name", "tier"),
        metadata={"phase": "p3_r01"},
    )
    projection_plan = build_it_projection_plan_v1(
        projection_ref=projection_ref,
        projection_mode="selected_fields_text",
        selected_fields=("id", "name", "tier"),
        metadata={"phase": "p3_r01"},
    )
    projection_result = build_it_projection_result_v1(read_result=read_result, plan=projection_plan)
    projection_artifacts = write_it_projection_artifacts_v1(
        projection_result=projection_result,
        projection_dir=out_dir / "projection",
    )
    handoff_ref = build_it_vector_handoff_ref_v1(
        projection_result=projection_result,
        target_ref="p3_r01_future_vector_runtime",
        handoff_profile_ref="p3_r01_handoff_only",
        metadata={"phase": "p3_r01"},
    )
    handoff_plan = build_it_vector_handoff_plan_v1(
        handoff_ref=handoff_ref,
        projection_ref=projection_result["projection_ref"],
        gate_status="ready",
        target_ref="p3_r01_future_vector_runtime",
        handoff_profile_ref="p3_r01_handoff_only",
        metadata={"phase": "p3_r01"},
    )
    handoff_result = build_it_vector_handoff_result_v1(
        projection_result=projection_result,
        plan=handoff_plan,
    )
    handoff_artifacts = write_it_vector_handoff_artifacts_v1(
        handoff_result=handoff_result,
        handoff_dir=out_dir / "vector_handoff",
    )

    initial_artifact_specs = _base_artifact_specs(
        out_dir=out_dir,
        evidence_required=False,
        workflow_required=False,
        staging_refs=staging_result["artifact_refs"],
        projection_refs=projection_artifacts["artifact_refs"],
        handoff_refs=handoff_artifacts["artifact_refs"],
    )
    initial_manifest = _write_manifest(
        out_dir=out_dir,
        run_id=P3_R01_RUN_ID,
        task_id=P3_R01_TASK_ID,
        source_ref=_source_ref(source_spec_sha256=source_spec_sha256),
        artifact_specs=initial_artifact_specs,
    )
    initial_artifact_id_by_kind = _artifact_ids_by_kind(initial_manifest)
    step_ids = tuple(step.step_id for step in _workflow_steps(initial_artifact_id_by_kind))
    _write_evidence_summary(
        out_dir=out_dir,
        source_spec_sha256=source_spec_sha256,
        process_backend=process_result.backend,
        sync_summary=sync_summary,
        staging_summary=staging_result["summary"],
        projection_summary=projection_artifacts["summary"],
        handoff_summary=handoff_artifacts["summary"],
        artifact_kinds=sorted(initial_artifact_id_by_kind),
        workflow_step_ids=step_ids,
        unregistered_output_paths=(),
    )
    manifest = _write_manifest(
        out_dir=out_dir,
        run_id=P3_R01_RUN_ID,
        task_id=P3_R01_TASK_ID,
        source_ref=_source_ref(source_spec_sha256=source_spec_sha256),
        artifact_specs=initial_artifact_specs,
    )
    artifact_id_by_kind = _artifact_ids_by_kind(manifest)
    workflow_path = write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id=P3_R01_WORKFLOW_ID,
        workflow_run_id=P3_R01_RUN_ID,
        task_id=P3_R01_TASK_ID,
        status="succeeded",
        profile="minimal",
        artifact_manifest_path=out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME,
        artifact_manifest=manifest,
        steps=_workflow_steps(artifact_id_by_kind),
        created_at_utc=P3_R01_CREATED_AT_UTC,
        completed_at_utc=P3_R01_COMPLETED_AT_UTC,
        metadata={
            "helper": "phase3_it_representative_runtime",
            "phase3_ready": "not_claimed",
            "phase4_ready": "not_claimed",
        },
    )
    final_artifact_specs = _base_artifact_specs(
        out_dir=out_dir,
        evidence_required=True,
        workflow_required=True,
        staging_refs=staging_result["artifact_refs"],
        projection_refs=projection_artifacts["artifact_refs"],
        handoff_refs=handoff_artifacts["artifact_refs"],
    )
    manifest = _write_manifest(
        out_dir=out_dir,
        run_id=P3_R01_RUN_ID,
        task_id=P3_R01_TASK_ID,
        source_ref=_source_ref(source_spec_sha256=source_spec_sha256),
        artifact_specs=final_artifact_specs,
    )
    artifact_id_by_kind = _artifact_ids_by_kind(manifest)
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    _write_evidence_summary(
        out_dir=out_dir,
        source_spec_sha256=source_spec_sha256,
        process_backend=process_result.backend,
        sync_summary=sync_summary,
        staging_summary=staging_result["summary"],
        projection_summary=projection_artifacts["summary"],
        handoff_summary=handoff_artifacts["summary"],
        artifact_kinds=sorted(artifact_id_by_kind),
        workflow_step_ids=step_ids,
        unregistered_output_paths=unregistered,
    )
    manifest = _write_manifest(
        out_dir=out_dir,
        run_id=P3_R01_RUN_ID,
        task_id=P3_R01_TASK_ID,
        source_ref=_source_ref(source_spec_sha256=source_spec_sha256),
        artifact_specs=final_artifact_specs,
    )
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if unregistered:
        relative = ", ".join(path.relative_to(out_dir).as_posix() for path in unregistered)
        raise ValueError(f"P3-R01 unregistered outputs detected: {relative}")
    return Phase3ItRepresentativeRuntimeResultV1(
        out_dir=out_dir,
        sqlite_database_path=sqlite_database_path,
        sqlite_source_spec_path=sqlite_source_spec_path,
        sync_result_path=sync_result_path,
        sync_summary_path=sync_summary_path,
        evidence_summary_path=out_dir / P3_R01_EVIDENCE_SUMMARY_FILENAME,
        artifact_manifest_path=out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME,
        workflow_run_path=workflow_path,
        artifact_manifest=manifest,
        workflow_run=_load_workflow(workflow_path),
        artifact_id_by_kind=artifact_id_by_kind,
        unregistered_output_paths=unregistered,
        process_backend=process_result.backend,
        staging_ref=staging_result["staging_ref"],
        projection_ref=projection_artifacts["projection_ref"],
        handoff_ref=handoff_artifacts["handoff_ref"],
    )


def stable_phase3_it_representative_artifact_fingerprint_v1(
    result: Phase3ItRepresentativeRuntimeResultV1,
) -> dict[str, object]:
    manifest = result.artifact_manifest
    return {
        "artifact_descriptors": [
            {
                "artifact_kind": artifact["artifact_kind"],
                "relative_path": artifact["relative_path"],
                "visibility": artifact["visibility"],
                "hash_status": artifact["hash_status"],
                "created": artifact["created"],
                "producer": artifact["producer"],
            }
            for artifact in manifest["artifacts"]
        ],
        "sync_summary": _read_json_mapping(result.sync_summary_path),
        "evidence_summary": _read_json_mapping(result.evidence_summary_path),
        "workflow_step_ids": [step["step_id"] for step in result.workflow_run["steps"]],
        "forbidden_output_names": sorted(_FORBIDDEN_OUTPUT_FILENAMES),
    }


__all__ = [
    "P3_R01_EVIDENCE_SUMMARY_FILENAME",
    "Phase3ItRepresentativeRuntimeResultV1",
    "stable_phase3_it_representative_artifact_fingerprint_v1",
    "write_phase3_it_representative_runtime_closure_v1",
]
