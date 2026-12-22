from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, cast

from uns_stream.artifact_provenance import (
    build_file_partition_public_output_provenance_v1,
    validate_uns_artifact_provenance_payload_v1,
)
from uns_stream.chunking.rule_based import (
    default_chunking_config_v1,
    read_chunk_manifest_v1,
    read_chunks_jsonl_v1,
    run_rule_based_chunker_v1,
)
from uns_stream.local_partition_public_output import (
    public_elements_from_file_partition_result_v1,
    write_public_elements_jsonl_v1,
)
from uns_stream.local_source_acquisition import acquire_local_folder_artifacts_v1
from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    run_safe_local_file_partition_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
    MinimalArtifactManifestV1,
    MinimalArtifactSourceRefV1,
    validate_minimal_artifact_manifest_v1,
    validate_minimal_artifact_source_ref_v1,
)
from zephyr_core.contracts.v2.chunk_contracts import (
    ChunkManifestV1,
    ChunkV1,
    validate_chunk_manifest_v1,
    validate_chunk_v1,
)
from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    FilePartitionResultV1,
    LocalFileArtifactV1,
    validate_file_partition_result_v1,
    validate_local_file_artifact_v1,
)
from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    MinimalWorkflowRunV1,
    validate_minimal_workflow_run_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleRunContextV1,
)
from zephyr_core.contracts.v2.public_element_contracts import (
    PublicElementV1,
    validate_public_element_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MINIMAL_ARTIFACT_MANIFEST_FILENAME,
    MinimalArtifactManifestBuildSpecV1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MINIMAL_WORKFLOW_RUN_FILENAME,
    MinimalWorkflowStepResultBuildSpecV1,
    write_minimal_workflow_run_for_local_spine_v1,
)
from zephyr_ingest._internal.route_decision import (
    MINIMAL_ROUTE_DECISION_FILENAME,
    MinimalRouteDecisionBuildSpecV1,
    write_minimal_route_decision_for_local_spine_v1,
)

PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME: Final = "phase2_uns_representative_evidence.json"
PHASE2_UNS_PROVENANCE_FILENAME: Final = "uns_artifact_provenance.json"
PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME: Final = "elements.jsonl"
PHASE2_UNS_CHUNKS_FILENAME: Final = "chunks.jsonl"
PHASE2_UNS_CHUNK_MANIFEST_FILENAME: Final = "chunk_manifest.json"
_WORKFLOW_ID: Final = "workflow-p2-uns-representative"
_CREATED_AT: Final = "unknown"
_NONCLAIMS: Final[tuple[str, ...]] = (
    "production_OCR_not_claimed",
    "OCR_VLM_provider_runtime_not_claimed",
    "DocTree_truth_layer_not_claimed",
    "live_source_platform_not_claimed",
    "parser_quality_authority_not_claimed",
    "vector_DB_runtime_not_claimed",
    "public_API_not_claimed",
    "hosted_document_platform_not_claimed",
    "production_readiness_not_claimed",
)
SelectedPublicPath = Literal["text", "markdown"]
PartitionStrategy = Literal["basic_text", "markdown_blocks"]


@dataclass(frozen=True, slots=True)
class Phase2UnsRepresentativeRuntimeResultV1:
    out_dir: Path
    artifact_manifest_path: Path
    workflow_run_path: Path
    route_decision_path: Path
    evidence_summary_path: Path
    artifact_manifest: MinimalArtifactManifestV1
    workflow_run: MinimalWorkflowRunV1
    public_elements: tuple[PublicElementV1, ...]
    chunks: tuple[ChunkV1, ...]
    chunk_manifest: ChunkManifestV1
    evidence_summary: Mapping[str, object]
    unregistered_output_paths: tuple[Path, ...]


@dataclass(frozen=True, slots=True)
class _PartitionEvidenceV1:
    relative_path: str
    artifact: LocalFileArtifactV1
    partition_result: FilePartitionResultV1
    selected_path: SelectedPublicPath


def _canonical_json(value: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(_canonical_json(payload, pretty=True), encoding="utf-8")


def _artifact_relative_path(artifact: Mapping[str, object]) -> str:
    metadata = artifact.get("metadata")
    if not isinstance(metadata, Mapping):
        raise ValueError("LocalFileArtifactV1 metadata is required for P2-R01")
    value = cast("Mapping[str, object]", metadata).get("relative_posix_path")
    if not isinstance(value, str) or not value:
        raise ValueError("LocalFileArtifactV1 metadata.relative_posix_path is required")
    return value


def _selected_path_for_artifact(artifact: Mapping[str, object]) -> SelectedPublicPath:
    extension = artifact.get("extension")
    if extension == ".txt":
        return "text"
    if extension in {".md", ".markdown"}:
        return "markdown"
    raise ValueError(f"Unsupported selected P2-R01 extension: {extension!r}")


def _partition_strategy_for_artifact(artifact: Mapping[str, object]) -> PartitionStrategy:
    extension = artifact.get("extension")
    if extension == ".txt":
        return "basic_text"
    if extension in {".md", ".markdown"}:
        return "markdown_blocks"
    raise ValueError(f"Unsupported selected P2-R01 extension: {extension!r}")


def _prefixed_public_elements(
    *,
    relative_path: str,
    source_id: str,
    elements: Sequence[PublicElementV1],
) -> tuple[PublicElementV1, ...]:
    prefix = _sha256_text(relative_path)[:12]
    prefixed: list[PublicElementV1] = []
    for element in elements:
        validated = validate_public_element_v1(cast("Mapping[str, object]", element))
        metadata = dict(validated["metadata"])
        metadata["source_ref"] = source_id
        metadata["source_relative_path"] = relative_path
        metadata["p2r_public_output_scope"] = "selected_local_folder_representative"
        prefixed.append(
            validate_public_element_v1(
                {
                    **validated,
                    "element_id": f"{prefix}_{validated['element_id']}",
                    "metadata": metadata,
                }
            )
        )
    return tuple(prefixed)


def _partition_subdir(relative_path: str) -> str:
    stem = relative_path.replace("\\", "/").replace("/", "__")
    return f"partition__{stem}"


def _partition_payload_path(*, out_dir: Path, relative_path: str) -> Path:
    return out_dir / _partition_subdir(relative_path) / "file_partition_payload.json"


def _partition_manifest_path(*, out_dir: Path, relative_path: str) -> Path:
    return out_dir / _partition_subdir(relative_path) / "file_partition_manifest.json"


def _run_partition(
    *,
    out_dir: Path,
    artifact: LocalFileArtifactV1,
    relative_path: str,
) -> FilePartitionResultV1:
    return run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(
            strategy=_partition_strategy_for_artifact(artifact)
        ),
        output_dir=out_dir / _partition_subdir(relative_path),
    )


def _module_context(*, run_id: str, task_id: str) -> ModuleRunContextV1:
    return {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "run_id": run_id,
        "workflow_id": _WORKFLOW_ID,
        "workflow_plan_id": _WORKFLOW_ID,
        "compile_id": "p2r01",
        "lane_id": "uns",
        "node_id": "p2r01-rule-based-chunker",
        "module_id": "chunker",
        "pipeline_version": "p2r01",
        "metadata": {"task_id": task_id},
    }


def _folder_source_ref(
    *,
    root_identity_sha256: str,
    selected_count: int,
    excluded_count: int,
) -> MinimalArtifactSourceRefV1:
    return validate_minimal_artifact_source_ref_v1(
        {
            "schema_version": MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
            "source_uri": "local_folder://representative_batch",
            "source_sha256": root_identity_sha256,
            "source_id": f"local_folder:{root_identity_sha256[:24]}",
            "source_kind": "local_folder",
            "metadata": {
                "source_identity_scope": "p2r01_representative_local_folder",
                "selected_artifact_count": selected_count,
                "excluded_path_count": excluded_count,
                "source_uri_visibility": "public_logical_uri_only",
                "source_path_policy": "internal_only",
            },
        }
    )


def _route_decision(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    source_ref: MinimalArtifactSourceRefV1,
) -> Path:
    return write_minimal_route_decision_for_local_spine_v1(
        out_dir=out_dir,
        spec=MinimalRouteDecisionBuildSpecV1(
            run_id=run_id,
            task_id=task_id,
            decision_status="selected",
            selected_flow_kind="uns",
            candidate_flow_kinds=("it", "uns"),
            decision_reason=(
                "P2-R01 selected local folder document batch uses UNS representative path"
            ),
            route_runtime_available=True,
            created_at_utc=_CREATED_AT,
            workflow_id=_WORKFLOW_ID,
            workflow_run_id=run_id,
            route_policy="local_source_contract_v1",
            source_ref=source_ref["source_id"],
            source_identity_ref=source_ref["source_uri"],
            source_identity_sha256=source_ref["source_sha256"],
            artifact_manifest_ref=MINIMAL_ARTIFACT_MANIFEST_FILENAME,
            input_refs=(source_ref["source_id"] or "local_folder",),
            evidence_refs=(MINIMAL_ARTIFACT_MANIFEST_FILENAME,),
            metadata={
                "route_evidence_scope": "p2r01_representative_local_folder",
                "selected_step_kind": "uns_representative_local_folder_partition",
                "route_runtime_available": True,
                "route_engine_decision_not_claimed": True,
            },
        ),
    )


def _manifest_specs(
    *,
    out_dir: Path,
    selected_relative_paths: Sequence[str],
) -> tuple[MinimalArtifactManifestBuildSpecV1, ...]:
    specs = [
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME,
            artifact_kind="uns_elements_jsonl",
            visibility="public",
            producer="zephyr-ingest.p2r01",
            media_type="application/jsonl",
            metadata={
                "canonical_output": "PublicElementV1",
                "p2r01_role": "public_elements",
            },
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / PHASE2_UNS_PROVENANCE_FILENAME,
            artifact_kind="uns_artifact_provenance",
            visibility="evidence",
            producer="zephyr-ingest.p2r01",
            media_type="application/json",
            metadata={"p2r01_role": "provenance_accounting"},
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / PHASE2_UNS_CHUNKS_FILENAME,
            artifact_kind="chunks",
            visibility="operator",
            producer="uns_stream.chunking.rule_based",
            media_type="application/jsonl",
            metadata={"p2r01_role": "rule_based_chunks"},
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / PHASE2_UNS_CHUNK_MANIFEST_FILENAME,
            artifact_kind="chunk_manifest",
            visibility="operator",
            producer="uns_stream.chunking.rule_based",
            media_type="application/json",
            metadata={"p2r01_role": "chunk_manifest"},
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME,
            artifact_kind="phase2_uns_representative_evidence",
            visibility="evidence",
            producer="zephyr-ingest.p2r01",
            media_type="application/json",
            metadata={"p2r01_role": "aggregate_evidence_summary"},
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / MINIMAL_ROUTE_DECISION_FILENAME,
            artifact_kind="route_decision",
            visibility="operator",
            producer="zephyr-ingest.p2r01",
            media_type="application/json",
            metadata={"p2r01_role": "route_decision"},
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / MINIMAL_WORKFLOW_RUN_FILENAME,
            artifact_kind="workflow_run",
            visibility="evidence",
            producer="zephyr-ingest.p2r01",
            required=False,
            media_type="application/json",
            metadata={"p2r01_role": "workflow_run"},
        ),
    ]
    for relative_path in selected_relative_paths:
        specs.extend(
            [
                MinimalArtifactManifestBuildSpecV1(
                    path=_partition_payload_path(out_dir=out_dir, relative_path=relative_path),
                    artifact_kind="partition_payload",
                    visibility="operator",
                    producer="uns_stream.partitioning.local_file_partition",
                    media_type="application/json",
                    metadata={
                        "source_relative_path": relative_path,
                        "p2r01_role": "partition_payload",
                    },
                ),
                MinimalArtifactManifestBuildSpecV1(
                    path=_partition_manifest_path(out_dir=out_dir, relative_path=relative_path),
                    artifact_kind="partition_manifest",
                    visibility="operator",
                    producer="uns_stream.partitioning.local_file_partition",
                    media_type="application/json",
                    metadata={
                        "source_relative_path": relative_path,
                        "p2r01_role": "partition_manifest",
                    },
                ),
            ]
        )
    return tuple(specs)


def _artifact_ids_by_kind(manifest: MinimalArtifactManifestV1) -> dict[str, list[str]]:
    by_kind: dict[str, list[str]] = {}
    for artifact in manifest["artifacts"]:
        by_kind.setdefault(artifact["artifact_kind"], []).append(artifact["artifact_id"])
    return by_kind


def _one_artifact_id(by_kind: Mapping[str, Sequence[str]], kind: str) -> str:
    values = by_kind.get(kind)
    if not values:
        raise ValueError(f"Artifact manifest is missing required kind {kind!r}")
    return values[0]


def _workflow_steps(
    *,
    artifact_manifest: MinimalArtifactManifestV1,
    selected_relative_paths: Sequence[str],
    selected_source_ids: Sequence[str],
) -> tuple[MinimalWorkflowStepResultBuildSpecV1, ...]:
    by_kind = _artifact_ids_by_kind(artifact_manifest)
    partition_artifacts = tuple(by_kind.get("partition_payload", ())) + tuple(
        by_kind.get("partition_manifest", ())
    )
    source_refs = tuple(f"source_id:{source_id}" for source_id in selected_source_ids)
    return (
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="source",
            step_kind="source",
            status="succeeded",
            output_refs=source_refs,
            output_policy="p2r01_local_folder_acquisition",
            metadata={
                "selected_relative_paths": list(selected_relative_paths),
                "source_acquisition": "bounded_local_folder",
            },
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="route",
            step_kind="route",
            status="succeeded",
            depends_on=("source",),
            artifact_refs=(_one_artifact_id(by_kind, "route_decision"),),
            output_refs=("selected_flow:uns",),
            output_policy="local_source_contract_v1",
            metadata={
                "route_runtime_available": True,
                "route_engine_decision_not_claimed": True,
            },
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="uns_partition",
            step_kind="uns",
            flow_kind="uns",
            status="succeeded",
            depends_on=("route",),
            input_refs=source_refs,
            artifact_refs=partition_artifacts,
            output_policy="p2r01_file_partition_result",
            metadata={"selected_file_count": len(selected_relative_paths)},
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="uns_public_output",
            step_kind="uns",
            flow_kind="uns",
            status="succeeded",
            depends_on=("uns_partition",),
            artifact_refs=(_one_artifact_id(by_kind, "uns_elements_jsonl"),),
            output_refs=("PublicElementV1:elements.jsonl",),
            output_policy="PublicElementV1_jsonl",
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="uns_provenance",
            step_kind="uns",
            flow_kind="uns",
            status="succeeded",
            depends_on=("uns_public_output",),
            evidence_refs=(_one_artifact_id(by_kind, "uns_artifact_provenance"),),
            output_policy="p2_g04_provenance_accounting",
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="uns_chunk",
            step_kind="uns",
            flow_kind="uns",
            status="succeeded",
            depends_on=("uns_provenance",),
            artifact_refs=(
                _one_artifact_id(by_kind, "chunks"),
                _one_artifact_id(by_kind, "chunk_manifest"),
            ),
            output_refs=("chunks:chunks.jsonl",),
            output_policy="p2_g05_rule_based_chunker",
            metadata={"vector_runtime": "not_claimed"},
        ),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="deliver",
            step_kind="deliver",
            status="succeeded",
            depends_on=("uns_chunk",),
            evidence_refs=(_one_artifact_id(by_kind, "phase2_uns_representative_evidence"),),
            output_policy="local_artifact_evidence_closure_only",
            metadata={"delivery_runtime": "not_claimed_by_p2r01"},
        ),
    )


def _artifact_summary(manifest: MinimalArtifactManifestV1) -> dict[str, list[str]]:
    summary: dict[str, list[str]] = {
        "public": [],
        "operator": [],
        "internal": [],
        "evidence": [],
    }
    for artifact in manifest["artifacts"]:
        summary[artifact["visibility"]].append(artifact["relative_path"])
    return {key: sorted(values) for key, values in summary.items()}


def _golden_artifact_list(out_dir: Path) -> list[str]:
    return sorted(
        path.relative_to(out_dir).as_posix() for path in out_dir.rglob("*") if path.is_file()
    )


def _build_evidence_summary(
    *,
    acquisition: Mapping[str, object],
    selected_artifacts: Sequence[Mapping[str, object]],
    selected_relative_paths: Sequence[str],
    excluded: Sequence[Mapping[str, object]],
    public_elements: Sequence[PublicElementV1],
    public_elements_sha256: str,
    chunks: Sequence[ChunkV1],
    chunk_manifest: ChunkManifestV1,
    provenance_payloads: Sequence[Mapping[str, object]],
    artifact_summary: Mapping[str, Sequence[str]],
    golden_artifact_list: Sequence[str],
    repeated_run_hashes: Mapping[str, str] | None,
    source_ref_alignment: Mapping[str, str],
    hash_alignment: Mapping[str, object],
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "evidence_kind": "phase2_uns_representative_runtime_flow_v1",
        "input": {
            "kind": "local_folder_representative_batch",
            "root_identity_sha256": acquisition["root_identity_sha256"],
            "selected_relative_paths": list(selected_relative_paths),
            "excluded": [dict(item) for item in excluded],
        },
        "selected_artifacts": [
            {
                "source_id": artifact["source_id"],
                "file_artifact_id": artifact["file_artifact_id"],
                "filename": artifact["filename"],
                "extension": artifact["extension"],
                "content_sha256": artifact["content_sha256"],
                "path_identity_sha256": artifact["path_identity_sha256"],
                "relative_posix_path": _artifact_relative_path(artifact),
            }
            for artifact in selected_artifacts
        ],
        "artifacts_emitted": {key: list(value) for key, value in artifact_summary.items()},
        "golden_artifact_list": list(golden_artifact_list),
        "public_output": {
            "element_count": len(public_elements),
            "elements_jsonl_sha256": public_elements_sha256,
        },
        "provenance": {
            "payload_count": len(provenance_payloads),
            "source_refs": [payload["source_ref"] for payload in provenance_payloads],
        },
        "chunking": {
            "chunk_count": len(chunks),
            "chunks_sha256": chunk_manifest["chunks_sha256"],
            "strategy": chunk_manifest["strategy"],
        },
        "repeated_run_hashes": dict(repeated_run_hashes or {}),
        "source_ref_alignment": dict(source_ref_alignment),
        "hash_alignment": dict(hash_alignment),
        "nonclaims": list(_NONCLAIMS),
    }


def _write_initial_evidence_placeholder(out_dir: Path) -> None:
    _write_json(
        out_dir / PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME,
        {
            "schema_version": 1,
            "evidence_kind": "phase2_uns_representative_runtime_flow_v1",
            "status": "pending_manifest_registration",
        },
    )


def write_phase2_uns_representative_runtime_flow_v1(
    *,
    input_root: Path,
    out_dir: Path,
    run_id: str = "p2r01-run",
    task_id: str = "p2r01-task",
    max_files: int = 20,
    repeated_run_hashes: Mapping[str, str] | None = None,
) -> Phase2UnsRepresentativeRuntimeResultV1:
    out_dir.mkdir(parents=True, exist_ok=True)
    acquisition = acquire_local_folder_artifacts_v1(root=input_root, max_files=max_files)
    selected_artifacts = tuple(
        validate_local_file_artifact_v1(cast("Mapping[str, object]", artifact))
        for artifact in acquisition["artifacts"]
    )
    if len(selected_artifacts) < 2:
        raise ValueError("P2-R01 requires a representative local folder batch, not a single file")
    selected_relative_paths = tuple(
        _artifact_relative_path(artifact) for artifact in selected_artifacts
    )
    public_elements: list[PublicElementV1] = []
    provenance_payloads: list[Mapping[str, object]] = []
    partition_evidence: list[_PartitionEvidenceV1] = []
    source_ref_alignment: dict[str, str] = {}
    hash_alignment: dict[str, object] = {}

    for artifact in selected_artifacts:
        relative_path = _artifact_relative_path(artifact)
        partition_result = validate_file_partition_result_v1(
            cast(
                "Mapping[str, object]",
                _run_partition(
                    out_dir=out_dir,
                    artifact=artifact,
                    relative_path=relative_path,
                ),
            )
        )
        element_rows = _prefixed_public_elements(
            relative_path=relative_path,
            source_id=artifact["source_id"],
            elements=public_elements_from_file_partition_result_v1(partition_result),
        )
        public_elements.extend(element_rows)
        partition_evidence.append(
            _PartitionEvidenceV1(
                relative_path=relative_path,
                artifact=artifact,
                partition_result=partition_result,
                selected_path=_selected_path_for_artifact(artifact),
            )
        )

    public_elements_tuple = tuple(public_elements)
    public_elements_sha256 = write_public_elements_jsonl_v1(
        out_dir / PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME,
        public_elements_tuple,
    )

    for evidence in partition_evidence:
        provenance_payload = validate_uns_artifact_provenance_payload_v1(
            build_file_partition_public_output_provenance_v1(
                result=evidence.partition_result,
                public_elements_path=PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME,
                public_elements_sha256=public_elements_sha256,
                selected_path=evidence.selected_path,
            )
        )
        provenance_payloads.append(provenance_payload)
        source_ref_alignment[evidence.relative_path] = str(provenance_payload["source_ref"])
        hash_alignment[evidence.relative_path] = {
            "content_sha256": evidence.artifact["content_sha256"],
            "partition_input_content_sha256": evidence.partition_result["manifest"][
                "input_content_sha256"
            ],
            "aggregate_elements_jsonl_sha256": public_elements_sha256,
            "provenance_public_elements_sha256": public_elements_sha256,
        }
    _write_json(
        out_dir / PHASE2_UNS_PROVENANCE_FILENAME,
        {"provenance_payloads": provenance_payloads},
    )
    chunk_result = run_rule_based_chunker_v1(
        input_payload={"elements": [dict(element) for element in public_elements_tuple]},
        input_artifact_kind="partition_elements",
        input_artifact_id=f"p2r01_public_elements_{public_elements_sha256[:24]}",
        context=_module_context(run_id=run_id, task_id=task_id),
        config=default_chunking_config_v1(strategy="by_title", max_chars=400),
        output_dir=out_dir,
    )
    chunk_manifest = validate_chunk_manifest_v1(
        cast("Mapping[str, object]", chunk_result["manifest"])
    )
    read_chunk_manifest_v1(out_dir / PHASE2_UNS_CHUNK_MANIFEST_FILENAME)
    chunks = tuple(
        validate_chunk_v1(cast("Mapping[str, object]", chunk))
        for chunk in read_chunks_jsonl_v1(
            out_dir / PHASE2_UNS_CHUNKS_FILENAME,
            manifest=chunk_manifest,
        )
    )
    source_ref = _folder_source_ref(
        root_identity_sha256=acquisition["root_identity_sha256"],
        selected_count=len(selected_artifacts),
        excluded_count=len(acquisition["excluded"]),
    )
    _route_decision(out_dir=out_dir, run_id=run_id, task_id=task_id, source_ref=source_ref)
    _write_initial_evidence_placeholder(out_dir)
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        profile="operator",
        source_ref=source_ref,
        artifacts=_manifest_specs(
            out_dir=out_dir,
            selected_relative_paths=selected_relative_paths,
        ),
        flow_kind="uns",
        created_at_utc=_CREATED_AT,
        metadata={
            "goal_id": "Kernel-P-Phase2-P2-R01",
            "representative_flow": "local_folder_uns_public_elements_provenance_chunks",
        },
    )
    manifest = validate_minimal_artifact_manifest_v1(
        cast("Mapping[str, object]", json.loads(manifest_path.read_text(encoding="utf-8")))
    )
    workflow_path = write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id=_WORKFLOW_ID,
        workflow_run_id=run_id,
        task_id=task_id,
        status="succeeded",
        profile="operator",
        artifact_manifest_path=manifest_path,
        artifact_manifest=manifest,
        steps=_workflow_steps(
            artifact_manifest=manifest,
            selected_relative_paths=selected_relative_paths,
            selected_source_ids=tuple(artifact["source_id"] for artifact in selected_artifacts),
        ),
        created_at_utc=_CREATED_AT,
        metadata={"goal_id": "Kernel-P-Phase2-P2-R01"},
    )
    workflow = validate_minimal_workflow_run_v1(
        cast("Mapping[str, object]", json.loads(workflow_path.read_text(encoding="utf-8")))
    )
    golden_artifact_list = _golden_artifact_list(out_dir)
    artifact_summary = _artifact_summary(manifest)
    evidence_summary = _build_evidence_summary(
        acquisition=acquisition,
        selected_artifacts=selected_artifacts,
        selected_relative_paths=selected_relative_paths,
        excluded=acquisition["excluded"],
        public_elements=public_elements_tuple,
        public_elements_sha256=public_elements_sha256,
        chunks=chunks,
        chunk_manifest=chunk_manifest,
        provenance_payloads=provenance_payloads,
        artifact_summary=artifact_summary,
        golden_artifact_list=golden_artifact_list,
        repeated_run_hashes=repeated_run_hashes,
        source_ref_alignment=source_ref_alignment,
        hash_alignment=hash_alignment,
    )
    _write_json(out_dir / PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME, evidence_summary)
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=run_id,
        task_id=task_id,
        profile="operator",
        source_ref=source_ref,
        artifacts=_manifest_specs(
            out_dir=out_dir,
            selected_relative_paths=selected_relative_paths,
        ),
        flow_kind="uns",
        created_at_utc=_CREATED_AT,
        metadata={
            "goal_id": "Kernel-P-Phase2-P2-R01",
            "representative_flow": "local_folder_uns_public_elements_provenance_chunks",
        },
    )
    manifest = validate_minimal_artifact_manifest_v1(
        cast("Mapping[str, object]", json.loads(manifest_path.read_text(encoding="utf-8")))
    )
    workflow_path = write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id=_WORKFLOW_ID,
        workflow_run_id=run_id,
        task_id=task_id,
        status="succeeded",
        profile="operator",
        artifact_manifest_path=manifest_path,
        artifact_manifest=manifest,
        steps=_workflow_steps(
            artifact_manifest=manifest,
            selected_relative_paths=selected_relative_paths,
            selected_source_ids=tuple(artifact["source_id"] for artifact in selected_artifacts),
        ),
        created_at_utc=_CREATED_AT,
        metadata={"goal_id": "Kernel-P-Phase2-P2-R01"},
    )
    workflow = validate_minimal_workflow_run_v1(
        cast("Mapping[str, object]", json.loads(workflow_path.read_text(encoding="utf-8")))
    )
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    return Phase2UnsRepresentativeRuntimeResultV1(
        out_dir=out_dir,
        artifact_manifest_path=manifest_path,
        workflow_run_path=workflow_path,
        route_decision_path=out_dir / MINIMAL_ROUTE_DECISION_FILENAME,
        evidence_summary_path=out_dir / PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME,
        artifact_manifest=manifest,
        workflow_run=workflow,
        public_elements=public_elements_tuple,
        chunks=chunks,
        chunk_manifest=chunk_manifest,
        evidence_summary=evidence_summary,
        unregistered_output_paths=unregistered,
    )


def write_repeated_phase2_uns_representative_runtime_flow_v1(
    *,
    input_root: Path,
    first_out_dir: Path,
    second_out_dir: Path,
) -> tuple[
    Phase2UnsRepresentativeRuntimeResultV1,
    Phase2UnsRepresentativeRuntimeResultV1,
]:
    first = write_phase2_uns_representative_runtime_flow_v1(
        input_root=input_root,
        out_dir=first_out_dir,
        run_id="p2r01-run",
        task_id="p2r01-task",
    )
    repeated_hashes = {
        "first_elements_jsonl_sha256": _sha256_path(
            first.out_dir / PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME
        ),
        "first_chunks_jsonl_sha256": _sha256_path(first.out_dir / PHASE2_UNS_CHUNKS_FILENAME),
        "first_chunk_manifest_sha256": _sha256_path(
            first.out_dir / PHASE2_UNS_CHUNK_MANIFEST_FILENAME
        ),
        "first_artifact_manifest_sha256": _sha256_path(first.artifact_manifest_path),
        "first_workflow_run_sha256": _sha256_path(first.workflow_run_path),
    }
    second = write_phase2_uns_representative_runtime_flow_v1(
        input_root=input_root,
        out_dir=second_out_dir,
        run_id="p2r01-run",
        task_id="p2r01-task",
        repeated_run_hashes=repeated_hashes,
    )
    return first, second


__all__ = [
    "PHASE2_UNS_CHUNK_MANIFEST_FILENAME",
    "PHASE2_UNS_CHUNKS_FILENAME",
    "PHASE2_UNS_PROVENANCE_FILENAME",
    "PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME",
    "PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME",
    "Phase2UnsRepresentativeRuntimeResultV1",
    "write_phase2_uns_representative_runtime_flow_v1",
    "write_repeated_phase2_uns_representative_runtime_flow_v1",
]
