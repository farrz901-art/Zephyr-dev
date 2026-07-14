from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_manifest_v1
from zephyr_core.contracts.v2.minimal_workflow_runtime import validate_minimal_workflow_run_v1
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.p4_g03_dual_flow_orchestration import (
    P4_G03_DUAL_FLOW_SUMMARY_FILENAME,
    compare_dual_flow_manifest_spines_v1,
    stable_p4_g03_dual_flow_orchestration_fingerprint_v1,
    write_p4_g03_dual_flow_orchestration_proof_v1,
)
from zephyr_ingest._internal.runtime_status import validate_runtime_status_payload_v1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _json(path: Path) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return cast("dict[str, object]", payload)


def _artifact_by_kind(manifest: Mapping[str, object]) -> dict[str, Mapping[str, object]]:
    by_kind: dict[str, Mapping[str, object]] = {}
    for item in cast("list[object]", manifest["artifacts"]):
        artifact = cast("Mapping[str, object]", item)
        by_kind[str(artifact["artifact_kind"])] = artifact
    return by_kind


def _summary_section(
    payload: Mapping[str, object],
    key: str,
) -> Mapping[str, object]:
    section = payload[key]
    assert isinstance(section, Mapping)
    return cast("Mapping[str, object]", section)


def test_p4_g03_writes_dual_flow_orchestration_proof(tmp_path: Path) -> None:
    result = write_p4_g03_dual_flow_orchestration_proof_v1(out_root=tmp_path / "proof")

    assert result.summary_path.name == P4_G03_DUAL_FLOW_SUMMARY_FILENAME
    assert result.summary_path.exists()
    summary = _json(result.summary_path)
    acceptance = _summary_section(summary, "acceptance_matrix")
    assert acceptance["uns_task_through_ingest"] is True
    assert acceptance["it_task_through_ingest"] is True
    assert acceptance["p2_representative_closure_consumed"] is True
    assert acceptance["p3_representative_closure_consumed"] is True
    assert acceptance["manifests_comparable"] is True
    assert acceptance["unregistered_output_detector_clean"] is True
    assert acceptance["workflow_refs_registered_artifacts"] is True

    validate_minimal_artifact_manifest_v1(_json(result.p2_uns.artifact_manifest_path))
    validate_minimal_workflow_run_v1(_json(result.p2_uns.workflow_run_path))
    validate_minimal_artifact_manifest_v1(_json(result.p3_it.artifact_manifest_path))
    validate_minimal_workflow_run_v1(_json(result.p3_it.workflow_run_path))
    assert result.p2_uns.unregistered_output_paths == ()
    assert result.p3_it.unregistered_output_paths == ()


def test_p4_g03_process_task_manifests_and_delivery_are_classified(
    tmp_path: Path,
) -> None:
    result = write_p4_g03_dual_flow_orchestration_proof_v1(out_root=tmp_path / "proof")

    for proof in (result.uns_ingest, result.it_ingest):
        manifest = validate_minimal_artifact_manifest_v1(_json(proof.artifact_manifest_path))
        workflow = validate_minimal_workflow_run_v1(_json(proof.workflow_run_path))
        validate_runtime_status_payload_v1(_json(proof.runtime_status_path))
        assert find_unregistered_output_paths_v1(out_dir=proof.out_dir, manifest=manifest) == ()
        assert proof.unregistered_output_paths == ()
        artifacts = _artifact_by_kind(manifest)
        assert artifacts["delivery_receipt"]["visibility"] == "evidence"
        assert artifacts["usage_record"]["visibility"] == "evidence"
        assert artifacts["runtime_status"]["visibility"] == "evidence"
        assert artifacts["runner_task_ref"]["visibility"] == "internal"
        assert artifacts["workflow_run"]["visibility"] == "operator"
        registered_artifact_ids = {str(artifact["artifact_id"]) for artifact in artifacts.values()}
        for step in workflow["steps"]:
            artifact_refs = cast("list[object]", step["artifact_refs"])
            assert {str(item) for item in artifact_refs}.issubset(registered_artifact_ids)

    comparison = compare_dual_flow_manifest_spines_v1(
        uns_manifest=result.uns_ingest.artifact_manifest,
        it_manifest=result.it_ingest.artifact_manifest,
    )
    assert comparison["flow_kinds"] == {"uns": "uns", "it": "it"}
    shared = set(cast("list[str]", comparison["shared_artifact_kinds"]))
    assert {
        "runner_task_ref",
        "runner_flow_status",
        "runtime_status",
        "run_meta",
        "delivery_receipt",
        "usage_record",
        "workflow_run",
        "unregistered_output_detector_result",
    }.issubset(shared)

    uns_run_meta = _json(result.uns_ingest.out_dir / "run_meta.json")
    it_run_meta = _json(result.it_ingest.out_dir / "run_meta.json")
    assert cast("Mapping[str, object]", uns_run_meta["engine"])["backend"] == "local"
    assert cast("Mapping[str, object]", it_run_meta["engine"])["backend"] == "airbyte-message-json"
    source_root = result.out_root / "source"
    assert hashlib.sha256((source_root / "p4_g03_uns.txt").read_bytes()).hexdigest() == (
        result.uns_ingest.sha256
    )
    assert hashlib.sha256((source_root / "p4_g03_customers.json").read_bytes()).hexdigest() == (
        result.it_ingest.sha256
    )


def test_p4_g03_repeated_dual_flow_local_run_is_deterministic(tmp_path: Path) -> None:
    shared_p2_input = tmp_path / "stable_p2_input"
    first = write_p4_g03_dual_flow_orchestration_proof_v1(
        out_root=tmp_path / "first",
        p2_input_root=shared_p2_input,
    )
    second = write_p4_g03_dual_flow_orchestration_proof_v1(
        out_root=tmp_path / "second",
        p2_input_root=shared_p2_input,
    )

    assert stable_p4_g03_dual_flow_orchestration_fingerprint_v1(
        first
    ) == stable_p4_g03_dual_flow_orchestration_fingerprint_v1(second)


def test_p4_g03_malformed_mixed_flow_manifest_is_rejected(tmp_path: Path) -> None:
    result = write_p4_g03_dual_flow_orchestration_proof_v1(out_root=tmp_path / "proof")
    tampered_uns_manifest = dict(result.uns_ingest.artifact_manifest)
    tampered_uns_manifest["flow_kind"] = "it"

    with pytest.raises(ValueError, match="UNS manifest comparison requires flow_kind='uns'"):
        compare_dual_flow_manifest_spines_v1(
            uns_manifest=tampered_uns_manifest,
            it_manifest=result.it_ingest.artifact_manifest,
        )


def test_p4_g03_preserves_private_boundary_nonclaims(tmp_path: Path) -> None:
    result = write_p4_g03_dual_flow_orchestration_proof_v1(out_root=tmp_path / "proof")
    summary = _json(result.summary_path)
    nonclaims = set(cast("list[str]", summary["nonclaims"]))
    assert {
        "production_scheduler_not_claimed",
        "exactly_once_not_claimed",
        "public_API_not_claimed",
        "process_task_auto_P2R_artifact_emission_not_claimed",
        "OCR_VLM_provider_runtime_not_claimed",
        "vector_DB_runtime_not_claimed",
    }.issubset(nonclaims)

    boundary_checks = _summary_section(summary, "boundary_checks")
    assert boundary_checks["process_task_auto_P2R_artifact_emission"] == "not_claimed"
    assert boundary_checks["runner_integrated_P2_R_callsite"] == "not_claimed"
    assert boundary_checks["uns_it_private_boundary_leak"] == (
        "not_detected_in_shared_process_task_evidence"
    )
    for proof in (result.uns_ingest, result.it_ingest):
        task_ref = _json(proof.out_dir / "runner_task_ref.json")
        text = json.dumps(task_ref, ensure_ascii=False, sort_keys=True).lower()
        assert str(tmp_path).lower() not in text
        assert "api_key" not in text
        assert "password" not in text
        assert "private_key" not in text
