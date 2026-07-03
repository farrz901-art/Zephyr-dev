from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.phase1_local_spine_closure as closure_module
from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_manifest_v1
from zephyr_ingest._internal.artifact_manifest import (
    build_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.phase1_local_spine_closure import (
    PHASE1_LOCAL_SPINE_CLOSURE_ARTIFACT_KINDS,
    PHASE1_LOCAL_SPINE_CLOSURE_FILENAME,
    Phase1LocalSpineClosureSpecV1,
    build_phase1_local_spine_closure_artifact_specs_v1,
    build_phase1_local_spine_gate_matrix_v1,
    validate_phase1_local_spine_helper_level_closure_v1,
    write_phase1_local_spine_closure_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

BASELINE_SHA = "3c71b4d93a0a3daeb96f0db9463ae9873b0d9cf7"
REQUIRED_GATES = {
    "artifact_manifest_contract",
    "workflow_vocabulary_adapter",
    "source_identity_alignment",
    "route_decision_minimal_artifact",
    "UNS_local_slice_manifest_integration",
    "IT_local_cursor_manifest_integration",
    "ingest_delivery_manifest_integration",
    "failure_fixture",
    "unregistered_output_detector",
}
REQUIRED_NON_CLAIMS = {
    "runner_automatic_emission",
    "DLQ_integration",
    "runtime_route_engine",
    "runtime_failure_handling",
    "broad_failure_taxonomy",
    "production_readiness",
    "public_api_release",
}


def _spec(out_dir: Path) -> Phase1LocalSpineClosureSpecV1:
    return Phase1LocalSpineClosureSpecV1(
        out_dir=out_dir,
        created_at_utc="2026-06-25T00:00:00Z",
    )


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_uri": "local_json_file://phase1-close.json",
        "source_sha256": "1" * 64,
        "source_id": "source.local.phase1.close",
        "source_kind": "filesystem",
    }


def _read_payload(path: Path) -> dict[str, object]:
    return cast("dict[str, object]", json.loads(path.read_text(encoding="utf-8")))


def _closure_payload(tmp_path: Path) -> dict[str, object]:
    result = write_phase1_local_spine_closure_v1(_spec(tmp_path / "out"))
    return _read_payload(result.closure_path)


def test_writes_phase1_local_spine_closure_json(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"

    result = write_phase1_local_spine_closure_v1(_spec(out_dir))

    assert result.closure_path == out_dir / PHASE1_LOCAL_SPINE_CLOSURE_FILENAME
    assert result.closure_path.exists()
    assert [path.name for path in out_dir.rglob("*") if path.is_file()] == [
        "phase1_local_spine_closure.json"
    ]
    assert result.release_gate_scope == "helper_level"
    assert result.release_gate_status == "helper_level_closed"
    assert result.runtime_gate_status == "not_claimed"


def test_closure_json_has_required_gate_matrix_for_G01_to_G08(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    gate_matrix = cast("dict[str, dict[str, object]]", payload["gate_matrix"])

    assert set(gate_matrix) == REQUIRED_GATES
    assert gate_matrix["artifact_manifest_contract"]["goal_id"] == "P1-G01"
    assert gate_matrix["workflow_vocabulary_adapter"]["goal_id"] == "P1-G02"
    assert gate_matrix["source_identity_alignment"]["goal_id"] == "P1-G03"
    assert gate_matrix["route_decision_minimal_artifact"]["goal_id"] == "P1-G04"
    assert gate_matrix["UNS_local_slice_manifest_integration"]["goal_id"] == "P1-G05"
    assert gate_matrix["IT_local_cursor_manifest_integration"]["goal_id"] == "P1-G06"
    assert gate_matrix["ingest_delivery_manifest_integration"]["goal_id"] == "P1-G07"
    assert gate_matrix["failure_fixture"]["goal_id"] == "P1-G08"
    assert gate_matrix["unregistered_output_detector"]["goal_id"] == "P1-G01/P1-G08"
    assert {str(entry["status"]) for entry in gate_matrix.values()} <= {
        "pass",
        "pass_with_runtime_integration_deferred",
        "pass_with_accepted_local_debt",
    }


def test_closure_artifact_spec_can_be_registered_in_minimal_manifest(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    result = write_phase1_local_spine_closure_v1(_spec(out_dir))

    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-close",
        task_id="task-p1-close",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=result.artifact_specs,
        created_at_utc="2026-06-25T00:00:00Z",
    )
    validated = validate_minimal_artifact_manifest_v1(manifest)
    artifacts = {artifact["artifact_kind"]: artifact for artifact in validated["artifacts"]}

    assert artifacts["phase1_local_spine_closure"]["relative_path"] == (
        PHASE1_LOCAL_SPINE_CLOSURE_FILENAME
    )
    assert artifacts["phase1_local_spine_closure"]["visibility"] == "evidence"
    assert artifacts["phase1_local_spine_closure"]["producer"] == "zephyr-ingest"


def test_closure_records_helper_level_release_scope(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)

    assert payload["schema_version"] == 1
    assert payload["closure_kind"] == "phase1_local_spine_closure_v1"
    assert payload["baseline_sha"] == BASELINE_SHA
    assert payload["release_gate_scope"] == "helper_level"
    assert payload["release_gate_status"] == "helper_level_closed"
    assert payload["runtime_gate_status"] == "not_claimed"


def test_closure_records_runtime_non_claims(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)

    assert set(cast("list[str]", payload["explicit_non_claims"])) == REQUIRED_NON_CLAIMS


def test_closure_records_all_accepted_local_debts(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    debts = cast("list[dict[str, object]]", payload["accepted_local_debts"])

    assert [debt["issue_id"] for debt in debts] == [6, 7, 8, 9]
    assert [debt["severity"] for debt in debts] == ["low", "low", "low", "low"]
    debt_titles = {debt["issue_id"]: debt["title"] for debt in debts}
    assert debt_titles[8] == "P1-G07 delivery evidence mapping remains helper-level only"
    assert "not yet wired" not in str(debt_titles[8])


def test_closure_rejects_missing_gate_entry(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    gate_matrix = cast("dict[str, object]", payload["gate_matrix"])
    gate_matrix.pop("failure_fixture")

    with pytest.raises(ValueError, match="gate_matrix"):
        validate_phase1_local_spine_helper_level_closure_v1(payload)


def test_closure_rejects_runtime_gate_claim(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    payload["runtime_gate_status"] = "closed"

    with pytest.raises(ValueError, match="runtime_gate_status"):
        validate_phase1_local_spine_helper_level_closure_v1(payload)


def test_closure_rejects_missing_non_claim(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    non_claims = cast("list[str]", payload["explicit_non_claims"])
    non_claims.remove("public_api_release")

    with pytest.raises(ValueError, match="explicit_non_claims"):
        validate_phase1_local_spine_helper_level_closure_v1(payload)


def test_closure_rejects_missing_accepted_debt(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    debts = cast("list[dict[str, object]]", payload["accepted_local_debts"])
    payload["accepted_local_debts"] = [debt for debt in debts if debt["issue_id"] != 8]

    with pytest.raises(ValueError, match="debt ids"):
        validate_phase1_local_spine_helper_level_closure_v1(payload)


def test_closure_rejects_unknown_accepted_debt(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    debts = cast("list[dict[str, object]]", payload["accepted_local_debts"])
    payload["accepted_local_debts"] = [*debts, {"issue_id": 10, "blocks": ["future_claim"]}]

    with pytest.raises(ValueError, match="debt ids"):
        validate_phase1_local_spine_helper_level_closure_v1(payload)


def test_closure_does_not_claim_production_or_public_api_release(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    non_claims = set(cast("list[str]", payload["explicit_non_claims"]))
    readiness = cast("dict[str, object]", payload["readiness"])

    assert "production_readiness" in non_claims
    assert "public_api_release" in non_claims
    assert readiness["runtime_integrated_phase1_local_spine"] == "not_claimed"
    assert readiness["phase2_UNS_runtime"] == "not_started"


def test_closure_uses_existing_helper_evidence_refs_without_refactor() -> None:
    gate_matrix = cast(
        "dict[str, dict[str, object]]",
        build_phase1_local_spine_gate_matrix_v1(),
    )

    assert gate_matrix["artifact_manifest_contract"]["evidence_refs"] == [
        "zephyr_ingest._internal.artifact_manifest",
        "test_minimal_artifact_manifest_helper",
    ]
    assert gate_matrix["route_decision_minimal_artifact"]["evidence_refs"] == [
        "zephyr_ingest._internal.route_decision",
        "test_minimal_route_decision_helper",
    ]


def test_closure_does_not_import_runner_or_DLQ_runtime() -> None:
    source = inspect.getsource(closure_module)
    forbidden_refs = (
        "zephyr_ingest.runner",
        "process_task",
        "write_delivery_dlq",
        "delivery_dlq",
        "FilesystemDestination",
        "queue_backend",
        "worker_runtime",
        "run_p1",
        "docs/",
        "validation/",
    )

    assert not any(ref in source for ref in forbidden_refs)


def test_phase1_closure_helper_level_claim_is_not_runtime_or_production_claim(
    tmp_path: Path,
) -> None:
    payload = _closure_payload(tmp_path)
    validated = validate_phase1_local_spine_helper_level_closure_v1(payload)

    assert validated["release_gate_scope"] == "helper_level"
    assert validated["runtime_gate_status"] == "not_claimed"
    assert "production_readiness" in cast("list[str]", validated["explicit_non_claims"])
    assert "public_api_release" in cast("list[str]", validated["explicit_non_claims"])


def test_closure_keeps_runtime_and_phase2_claims_blocked_after_record_reconciliation(
    tmp_path: Path,
) -> None:
    payload = _closure_payload(tmp_path)
    readiness = cast("dict[str, object]", payload["readiness"])
    non_claims = set(cast("list[str]", payload["explicit_non_claims"]))

    assert payload["release_gate_status"] == "helper_level_closed"
    assert payload["runtime_gate_status"] == "not_claimed"
    assert readiness["runtime_integrated_phase1_local_spine"] == "not_claimed"
    assert readiness["phase2_UNS_runtime"] == "not_started"
    assert {"runner_automatic_emission", "runtime_failure_handling"} <= non_claims


def test_closure_json_has_readiness_block(tmp_path: Path) -> None:
    payload = _closure_payload(tmp_path)
    readiness = cast("dict[str, object]", payload["readiness"])

    assert readiness == {
        "helper_level_phase1_local_spine": "closed",
        "runtime_integrated_phase1_local_spine": "not_claimed",
        "phase2_UNS_runtime": "not_started",
    }


def test_closure_gate_entries_have_boundaries() -> None:
    gate_matrix = cast("dict[str, dict[str, object]]", build_phase1_local_spine_gate_matrix_v1())

    for entry in gate_matrix.values():
        assert isinstance(entry["boundary"], str)
        assert str(entry["boundary"]).startswith("helper_level")


def test_closure_payload_is_stable_sorted_json(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    result_a = write_phase1_local_spine_closure_v1(_spec(out_dir))
    first = result_a.closure_path.read_text(encoding="utf-8")
    result_b = write_phase1_local_spine_closure_v1(_spec(out_dir))
    second = result_b.closure_path.read_text(encoding="utf-8")

    assert first == second


def test_builds_closure_artifact_spec(tmp_path: Path) -> None:
    spec = _spec(tmp_path / "out")

    artifact_specs = build_phase1_local_spine_closure_artifact_specs_v1(spec)

    assert PHASE1_LOCAL_SPINE_CLOSURE_ARTIFACT_KINDS == ("phase1_local_spine_closure",)
    assert len(artifact_specs) == 1
    artifact_spec = artifact_specs[0]
    assert artifact_spec.path == spec.out_dir / PHASE1_LOCAL_SPINE_CLOSURE_FILENAME
    assert artifact_spec.artifact_kind == "phase1_local_spine_closure"
    assert artifact_spec.visibility == "evidence"
    assert artifact_spec.producer == "zephyr-ingest"
    assert artifact_spec.required is True
    assert artifact_spec.media_type == "application/json"
    assert artifact_spec.metadata == {
        "helper": "phase1_local_spine_closure",
        "release_gate_scope": "helper_level",
    }
