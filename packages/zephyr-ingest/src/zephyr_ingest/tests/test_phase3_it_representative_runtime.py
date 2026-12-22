from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

from it_stream import validate_it_read_result_v1
from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_manifest_v1
from zephyr_core.contracts.v2.minimal_workflow_runtime import validate_minimal_workflow_run_v1
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.phase3_it_representative_runtime import (
    P3_R01_EVIDENCE_SUMMARY_FILENAME,
    stable_phase3_it_representative_artifact_fingerprint_v1,
    write_phase3_it_representative_runtime_closure_v1,
)

_REQUIRED_ARTIFACT_KINDS = {
    "sqlite_database",
    "sqlite_source_spec",
    "it_records",
    "it_checkpoint",
    "it_logs",
    "it_sync_result",
    "it_sync_summary",
    "it_staging_records",
    "it_staging_batches",
    "it_staging_checkpoints",
    "it_staging_final_checkpoint",
    "it_staging_manifest",
    "it_staging_summary",
    "it_projection_text_documents",
    "it_projection_chunks",
    "it_projection_manifest",
    "it_projection_summary",
    "it_vector_handoff_items",
    "it_vector_handoff_manifest",
    "it_vector_handoff_summary",
    "p3_r01_evidence_summary",
    "artifact_manifest",
    "workflow_run",
}

_FORBIDDEN_OUTPUT_FILENAMES = {
    "embeddings.jsonl",
    "vectors.jsonl",
    "provider_response.json",
    "destination_write_result.json",
    "public_api.json",
    "vector_db_execution.json",
    "hosted_connector_catalog.json",
    "exactly_once.json",
}


def _json(path: Path) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return cast("dict[str, object]", payload)


def _artifact_by_kind(result: object) -> dict[str, dict[str, object]]:
    manifest = getattr(result, "artifact_manifest")
    return {artifact["artifact_kind"]: dict(artifact) for artifact in manifest["artifacts"]}


def _walk_files(root: Path) -> set[str]:
    return {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()}


def _metadata(payload: Mapping[str, object]) -> Mapping[str, object]:
    metadata = payload.get("metadata")
    assert isinstance(metadata, Mapping)
    return cast("Mapping[str, object]", metadata)


def test_phase3_it_representative_runtime_writes_valid_closure(tmp_path: Path) -> None:
    result = write_phase3_it_representative_runtime_closure_v1(out_dir=tmp_path / "run")
    artifacts = _artifact_by_kind(result)

    assert result.process_backend == "sqlite-local"
    assert result.sqlite_database_path.exists()
    assert result.sqlite_source_spec_path.exists()
    assert (result.out_dir / "records.jsonl").exists()
    assert (result.out_dir / "checkpoint.json").exists()
    assert (result.out_dir / "logs.jsonl").exists()
    assert result.sync_result_path.exists()
    assert result.sync_summary_path.exists()
    assert result.evidence_summary_path.name == P3_R01_EVIDENCE_SUMMARY_FILENAME
    assert set(artifacts) == _REQUIRED_ARTIFACT_KINDS

    validate_it_read_result_v1(_json(result.sync_result_path))
    validate_minimal_artifact_manifest_v1(_json(result.artifact_manifest_path))
    validate_minimal_workflow_run_v1(_json(result.workflow_run_path))
    assert result.unregistered_output_paths == ()
    assert (
        find_unregistered_output_paths_v1(
            out_dir=result.out_dir,
            manifest=result.artifact_manifest,
        )
        == ()
    )

    workflow_steps = result.workflow_run["steps"]
    assert [step["step_id"] for step in workflow_steps] == [
        "source",
        "it_process",
        "sync",
        "staging",
        "projection",
        "vector_handoff",
        "deliver",
    ]
    assert [step["depends_on"] for step in workflow_steps] == [
        [],
        ["source"],
        ["it_process"],
        ["sync"],
        ["staging"],
        ["projection"],
        ["vector_handoff"],
    ]
    registered_artifact_ids = {
        artifact["artifact_id"] for artifact in result.artifact_manifest["artifacts"]
    }
    for step in workflow_steps:
        assert set(step["artifact_refs"]).issubset(registered_artifact_ids)
        assert set(step["evidence_refs"]).issubset(registered_artifact_ids)

    assert artifacts["artifact_manifest"]["hash_status"] == "not_hashed"
    assert artifacts["workflow_run"]["relative_path"] == "workflow_run.min.json"
    assert artifacts["p3_r01_evidence_summary"]["relative_path"] == (
        P3_R01_EVIDENCE_SUMMARY_FILENAME
    )


def test_phase3_it_representative_runtime_repeated_runs_are_stable(
    tmp_path: Path,
) -> None:
    first = write_phase3_it_representative_runtime_closure_v1(out_dir=tmp_path / "first")
    second = write_phase3_it_representative_runtime_closure_v1(out_dir=tmp_path / "second")

    first_fingerprint = stable_phase3_it_representative_artifact_fingerprint_v1(first)
    second_fingerprint = stable_phase3_it_representative_artifact_fingerprint_v1(second)

    assert first_fingerprint["artifact_descriptors"] == second_fingerprint["artifact_descriptors"]
    assert first_fingerprint["sync_summary"] == second_fingerprint["sync_summary"]
    assert first_fingerprint["evidence_summary"] == second_fingerprint["evidence_summary"]
    assert first_fingerprint["workflow_step_ids"] == second_fingerprint["workflow_step_ids"]


def test_phase3_it_representative_runtime_preserves_boundaries(tmp_path: Path) -> None:
    result = write_phase3_it_representative_runtime_closure_v1(out_dir=tmp_path / "run")
    output_names = {path.name for path in result.out_dir.rglob("*") if path.is_file()}
    evidence_summary = _json(result.evidence_summary_path)
    nonclaims = set(cast("list[str]", evidence_summary["nonclaims"]))
    handoff_summary = _json(
        result.out_dir / "vector_handoff" / result.handoff_ref / "handoff_summary.json"
    )

    assert output_names.isdisjoint(_FORBIDDEN_OUTPUT_FILENAMES)
    assert handoff_summary["gate_status"] == "ready"
    assert {
        "vector_DB_runtime",
        "embedding_provider_runtime",
        "destination_write_runtime",
        "hosted_connector_catalog",
        "exactly_once",
        "phase3_ready",
        "phase4_ready",
    }.issubset(nonclaims)


def test_phase3_it_representative_runtime_registers_every_output(
    tmp_path: Path,
) -> None:
    result = write_phase3_it_representative_runtime_closure_v1(out_dir=tmp_path / "run")
    registered = {
        artifact["relative_path"]
        for artifact in result.artifact_manifest["artifacts"]
        if artifact["created"]
    }

    assert _walk_files(result.out_dir) == registered
    assert _metadata(result.artifact_manifest)["phase3_ready"] == "not_claimed"
    assert _metadata(result.workflow_run)["phase4_ready"] == "not_claimed"


def test_phase3_it_representative_runtime_rejects_preexisting_contamination(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "run"
    out_dir.mkdir()
    (out_dir / "embeddings.jsonl").write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="forbidden pre-existing output"):
        write_phase3_it_representative_runtime_closure_v1(out_dir=out_dir)
