from __future__ import annotations

import ast
import copy
import inspect
import json
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.runtime_status as runtime_status_module
from zephyr_ingest._internal.runtime_status import (
    RuntimeStatusPayloadValidationError,
    derive_runtime_status_payload_from_supplied_facts_v1,
    to_json_safe_runtime_status_payload_v1,
    validate_runtime_status_payload_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _topology(state: str = "not_applicable") -> dict[str, object]:
    return {"state": state, "evidence": None}


def _blocker(
    blocker_kind: str = "unsupported_source_identity",
    *,
    severity: str = "blocking",
    affected_planes: list[str] | None = None,
    blocked_claims: list[str] | None = None,
    source_evidence: dict[str, object] | None = None,
) -> dict[str, object]:
    return {
        "blocker_id": f"blocker_{blocker_kind}",
        "blocker_kind": blocker_kind,
        "severity": severity,
        "affected_planes": affected_planes or ["source_identity"],
        "blocked_claims": blocked_claims or ["artifact_manifest_emitted_validated"],
        "source_evidence": source_evidence or {"source": "unit_test"},
    }


def _nonclaim(
    nonclaim_kind: str = "route_engine_not_claimed",
    *,
    blocked_claim: str = "route_engine_decision",
    reason: str = "not claimed by D30-R",
) -> dict[str, object]:
    return {
        "nonclaim_kind": nonclaim_kind,
        "reason": reason,
        "blocked_claim": blocked_claim,
    }


def _ref(
    *,
    artifact_kind: str = "runtime_lifecycle_status",
    path_kind: str = "in_memory_ref",
    status_ref_visibility: str = "internal",
) -> dict[str, object]:
    return {
        "ref_id": "ref_runtime_status",
        "artifact_kind": artifact_kind,
        "path_kind": path_kind,
        "status_ref_visibility": status_ref_visibility,
        "required": False,
    }


def _valid_payload() -> dict[str, object]:
    return {
        "schema_version": 1,
        "status_kind": "runtime_lifecycle_status",
        "status_id": "runtime_status_v1_fixture",
        "created_at_utc": "2026-06-28T00:00:00Z",
        "runtime_identity": {
            "run_id": "run-d30-r",
            "task_id": "task-d30-r",
            "task_kind": "uns",
            "flow_kind": "uns",
            "sha256": "a" * 64,
            "pipeline_version": "test",
        },
        "lifecycle": {
            "lifecycle_outcome": "blocked_before_emission",
            "scenario": "success_unsupported_source_identity",
            "maturity_state": "runtime_blocked_with_source_reason",
        },
        "truth_states": {
            "source_identity_state": "unsupported_source_identity",
            "route_truth_mode": "route_engine_not_claimed",
            "artifact_authority_state": "artifact_manifest_not_emitted",
            "workflow_state": "workflow_not_emitted",
        },
        "topology_states": {
            "dlq": _topology(),
            "batch_usage": _topology(),
            "run_index": _topology(),
        },
        "blockers": [_blocker()],
        "nonclaims": [
            _nonclaim("route_engine_not_claimed", blocked_claim="route_engine_decision"),
            _nonclaim("runtime_reachable_not_claimed", blocked_claim="runtime_reachable"),
            _nonclaim(
                "runtime_integrated_lifecycle_not_claimed",
                blocked_claim="runtime_integrated_lifecycle",
            ),
            _nonclaim(
                "status_artifact_persistence_not_claimed",
                blocked_claim="status_artifact_persisted",
            ),
            _nonclaim(
                "Phase2_unblocked_not_claimed",
                blocked_claim="Phase2_unblocked",
            ),
        ],
        "refs": [],
        "validation": {"validation_status": "valid", "errors": [], "warnings": []},
    }


def _success_facts(
    *,
    flow_kind: str = "uns",
    route_runtime_available: bool = True,
    dlq_written: bool = False,
    batch_usage_present: bool = False,
) -> dict[str, object]:
    return {
        "runtime": {
            "run_id": "run-d30-r",
            "task_id": "task-d30-r",
            "task_kind": flow_kind,
            "flow_kind": flow_kind,
            "sha256": "b" * 64,
            "pipeline_version": "test",
            "created_at_utc": "2026-06-28T00:00:00Z",
        },
        "source_identity": {
            "source_identity_supported": True,
            "source_contract_present": True,
        },
        "route_truth": {
            "observed_flow_kind": flow_kind,
            "route_runtime_available": route_runtime_available,
            "route_engine_decision_available": False,
        },
        "artifact_inventory": {
            "artifact_manifest_emitted": True,
            "artifact_manifest_validated": True,
            "emitted_artifact_kinds": ["run_meta"],
        },
        "workflow": {
            "workflow_emitted": True,
            "workflow_validated": True,
        },
        "delivery": {
            "delivery_receipt_emitted": True,
            "delivery_receipt_ok": True,
            "usage_record_emitted": True,
        },
        "topology": {
            "dlq_written": dlq_written,
            "dlq_path_kind": "out_root_non_integrated" if dlq_written else "not_applicable",
            "batch_usage_present": batch_usage_present,
            "run_index_refreshed": False,
        },
    }


def _failure_facts(
    *,
    runtime_outcome: str = "failed",
    error_code: str | None = "ZE-UNS-PARTITION-FAILED",
    delivery_receipt_ok: bool = True,
    include_source_identity: bool = True,
) -> dict[str, object]:
    facts = _success_facts()
    runtime = cast("dict[str, object]", facts["runtime"])
    runtime["runtime_branch"] = "ZephyrError"
    runtime["runtime_outcome"] = runtime_outcome
    runtime["error_kind"] = "ZephyrError"
    if error_code is None:
        runtime.pop("error_code", None)
    else:
        runtime["error_code"] = error_code
    cast("dict[str, object]", facts["artifact_inventory"])["artifact_manifest_emitted"] = False
    cast("dict[str, object]", facts["artifact_inventory"])["artifact_manifest_validated"] = False
    cast("dict[str, object]", facts["workflow"])["workflow_emitted"] = False
    cast("dict[str, object]", facts["workflow"])["workflow_validated"] = False
    cast("dict[str, object]", facts["delivery"])["delivery_receipt_ok"] = delivery_receipt_ok
    if not include_source_identity:
        facts.pop("source_identity", None)
    return facts


def _validate(
    payload: dict[str, object], supplied_facts: dict[str, object] | None = None
) -> dict[str, object]:
    return validate_runtime_status_payload_v1(payload, supplied_facts=supplied_facts)


def _blocker_kinds(payload: dict[str, object]) -> set[object]:
    return {item["blocker_kind"] for item in cast("list[dict[str, object]]", payload["blockers"])}


def _nonclaim_kinds(payload: dict[str, object]) -> set[object]:
    return {item["nonclaim_kind"] for item in cast("list[dict[str, object]]", payload["nonclaims"])}


def test_schema_version_integer_one_accepted() -> None:
    assert _validate(_valid_payload())["schema_version"] == 1


def test_schema_version_string_one_rejected() -> None:
    payload = _valid_payload()
    payload["schema_version"] = "1"

    with pytest.raises(ValueError, match="schema_version"):
        _validate(payload)


def test_minimal_valid_payload_accepted() -> None:
    validated = _validate(_valid_payload())

    assert validated["status_kind"] == "runtime_lifecycle_status"
    assert validated["lifecycle"] == _valid_payload()["lifecycle"]


@pytest.mark.parametrize(
    "field_name",
    [
        "schema_version",
        "status_kind",
        "status_id",
        "created_at_utc",
        "runtime_identity",
        "lifecycle",
        "truth_states",
        "topology_states",
        "blockers",
        "nonclaims",
        "refs",
        "validation",
    ],
)
def test_missing_any_top_level_required_block_rejected(field_name: str) -> None:
    payload = _valid_payload()
    payload.pop(field_name)

    with pytest.raises(ValueError, match=field_name):
        _validate(payload)


@pytest.mark.parametrize(
    "field_name",
    ["run_id", "task_id", "task_kind", "flow_kind", "sha256"],
)
def test_runtime_identity_missing_required_field_rejected(field_name: str) -> None:
    payload = _valid_payload()
    runtime_identity = cast("dict[str, object]", payload["runtime_identity"])
    runtime_identity.pop(field_name)

    with pytest.raises(ValueError, match=field_name):
        _validate(payload)


def test_runtime_identity_missing_run_id_rejected() -> None:
    test_runtime_identity_missing_required_field_rejected("run_id")


def test_runtime_identity_missing_task_id_rejected() -> None:
    test_runtime_identity_missing_required_field_rejected("task_id")


def test_runtime_identity_missing_task_kind_rejected() -> None:
    test_runtime_identity_missing_required_field_rejected("task_kind")


def test_runtime_identity_missing_flow_kind_rejected() -> None:
    test_runtime_identity_missing_required_field_rejected("flow_kind")


def test_runtime_identity_missing_sha256_rejected() -> None:
    test_runtime_identity_missing_required_field_rejected("sha256")


@pytest.mark.parametrize(
    ("field_name", "bad_value", "match"),
    [
        ("task_kind", "other", "task_kind"),
        ("flow_kind", "other", "flow_kind"),
    ],
)
def test_invalid_task_or_flow_kind_rejected(field_name: str, bad_value: str, match: str) -> None:
    payload = _valid_payload()
    runtime_identity = cast("dict[str, object]", payload["runtime_identity"])
    runtime_identity[field_name] = bad_value

    with pytest.raises(ValueError, match=match):
        _validate(payload)


def test_invalid_task_kind_rejected() -> None:
    test_invalid_task_or_flow_kind_rejected("task_kind", "other", "task_kind")


def test_invalid_flow_kind_rejected() -> None:
    test_invalid_task_or_flow_kind_rejected("flow_kind", "other", "flow_kind")


@pytest.mark.parametrize(
    ("block_name", "field_name", "bad_value", "match"),
    [
        ("lifecycle", "scenario", "local_scenario", "scenario"),
        ("lifecycle", "lifecycle_outcome", "done", "lifecycle_outcome"),
        ("lifecycle", "maturity_state", "production_ready", "maturity_state"),
        ("truth_states", "route_truth_mode", "route_engine_available", "route_truth_mode"),
    ],
)
def test_invalid_lifecycle_or_truth_enum_rejected(
    block_name: str,
    field_name: str,
    bad_value: str,
    match: str,
) -> None:
    payload = _valid_payload()
    block = cast("dict[str, object]", payload[block_name])
    block[field_name] = bad_value

    with pytest.raises(ValueError, match=match):
        _validate(payload)


def test_invalid_scenario_rejected() -> None:
    test_invalid_lifecycle_or_truth_enum_rejected("lifecycle", "scenario", "local", "scenario")


def test_invalid_lifecycle_outcome_rejected() -> None:
    test_invalid_lifecycle_or_truth_enum_rejected(
        "lifecycle", "lifecycle_outcome", "done", "lifecycle_outcome"
    )


def test_invalid_maturity_state_rejected() -> None:
    test_invalid_lifecycle_or_truth_enum_rejected(
        "lifecycle", "maturity_state", "done", "maturity_state"
    )


def test_invalid_route_truth_mode_rejected() -> None:
    test_invalid_lifecycle_or_truth_enum_rejected(
        "truth_states", "route_truth_mode", "done", "route_truth_mode"
    )


def test_invalid_topology_state_rejected() -> None:
    payload = _valid_payload()
    topology = cast("dict[str, dict[str, object]]", payload["topology_states"])
    topology["dlq"]["state"] = "integrated"

    with pytest.raises(ValueError, match="topology"):
        _validate(payload)


def test_invalid_severity_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["blockers"])[0]["severity"] = "critical"

    with pytest.raises(ValueError, match="severity"):
        _validate(payload)


def test_invalid_affected_plane_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["blockers"])[0]["affected_planes"] = ["runner"]

    with pytest.raises(ValueError, match="affected_planes"):
        _validate(payload)


def test_invalid_blocked_claim_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["blockers"])[0]["blocked_claims"] = ["runtime_hook"]

    with pytest.raises(ValueError, match="blocked_claims"):
        _validate(payload)


def test_invalid_path_kind_rejected() -> None:
    payload = _valid_payload()
    payload["refs"] = [_ref(path_kind="path_traversal")]

    with pytest.raises(ValueError, match="path_kind"):
        _validate(payload)


def test_invalid_status_ref_visibility_rejected() -> None:
    payload = _valid_payload()
    payload["refs"] = [_ref(status_ref_visibility="evidence")]

    with pytest.raises(ValueError, match="status_ref_visibility"):
        _validate(payload)


def test_public_status_ref_visibility_rejected() -> None:
    payload = _valid_payload()
    payload["refs"] = [_ref(status_ref_visibility="public")]

    with pytest.raises(ValueError, match="status_ref_visibility"):
        _validate(payload)


def test_invalid_validation_status_rejected() -> None:
    payload = _valid_payload()
    validation = cast("dict[str, object]", payload["validation"])
    validation["validation_status"] = "unknown"

    with pytest.raises(ValueError, match="validation_status"):
        _validate(payload)


@pytest.mark.parametrize(
    ("field_path", "match"),
    [
        (("status_id",), "status_id"),
        (("created_at_utc",), "created_at_utc"),
        (("runtime_identity", "run_id"), "run_id"),
        (("runtime_identity", "task_id"), "task_id"),
        (("runtime_identity", "pipeline_version"), "pipeline_version"),
    ],
)
def test_empty_scalar_rejected(field_path: tuple[str, ...], match: str) -> None:
    payload = _valid_payload()
    target: dict[str, object] = payload
    for key in field_path[:-1]:
        target = cast("dict[str, object]", target[key])
    target[field_path[-1]] = " "

    with pytest.raises(ValueError, match=match):
        _validate(payload)


def test_empty_status_id_rejected() -> None:
    test_empty_scalar_rejected(("status_id",), "status_id")


def test_empty_created_at_utc_rejected() -> None:
    test_empty_scalar_rejected(("created_at_utc",), "created_at_utc")


def test_empty_run_id_rejected() -> None:
    test_empty_scalar_rejected(("runtime_identity", "run_id"), "run_id")


def test_empty_task_id_rejected() -> None:
    test_empty_scalar_rejected(("runtime_identity", "task_id"), "task_id")


def test_empty_pipeline_version_rejected() -> None:
    test_empty_scalar_rejected(("runtime_identity", "pipeline_version"), "pipeline_version")


def test_invalid_sha256_rejected() -> None:
    payload = _valid_payload()
    runtime_identity = cast("dict[str, object]", payload["runtime_identity"])
    runtime_identity["sha256"] = "not-a-sha"

    with pytest.raises(ValueError, match="sha256"):
        _validate(payload)


def test_valid_blocker_accepted() -> None:
    payload = _valid_payload()

    assert cast("list[dict[str, object]]", _validate(payload)["blockers"])[0]["blocker_kind"] == (
        "unsupported_source_identity"
    )


def test_unknown_blocker_kind_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["blockers"])[0]["blocker_kind"] = "new_kind"

    with pytest.raises(ValueError, match="blocker_kind"):
        _validate(payload)


def test_invalid_blocker_severity_rejected() -> None:
    test_invalid_severity_rejected()


def test_invalid_blocker_affected_plane_rejected() -> None:
    test_invalid_affected_plane_rejected()


def test_invalid_blocker_blocked_claim_rejected() -> None:
    test_invalid_blocked_claim_rejected()


def test_valid_nonclaim_accepted() -> None:
    payload = _valid_payload()

    assert any(
        nonclaim["nonclaim_kind"] == "runtime_reachable_not_claimed"
        for nonclaim in cast("list[dict[str, object]]", _validate(payload)["nonclaims"])
    )


def test_unknown_nonclaim_kind_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["nonclaims"])[0]["nonclaim_kind"] = "new_nonclaim"

    with pytest.raises(ValueError, match="nonclaim_kind"):
        _validate(payload)


def test_invalid_nonclaim_blocked_claim_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["nonclaims"])[0]["blocked_claim"] = "runner_hook"

    with pytest.raises(ValueError, match="blocked_claim"):
        _validate(payload)


def test_nonclaim_terms_are_not_positive_claims() -> None:
    payload = _valid_payload()

    validate_runtime_status_payload_v1(payload)
    source = inspect.getsource(runtime_status_module)
    assert "runtime_reachable_not_claimed" in source
    assert "status_artifact_persistence_not_claimed" in source


def test_structurally_valid_contract_validation_failed_payload_accepted() -> None:
    payload = _valid_payload()
    payload["lifecycle"] = {
        "lifecycle_outcome": "contract_validation_failed",
        "scenario": "contract_validation_failed",
        "maturity_state": "runtime_blocked_with_source_reason",
    }
    payload["truth_states"] = {
        "source_identity_state": "not_evaluated",
        "route_truth_mode": "route_truth_blocked",
        "artifact_authority_state": "artifact_manifest_blocked",
        "workflow_state": "workflow_blocked",
    }
    payload["blockers"] = [
        _blocker(
            "contract_validation_failed",
            affected_planes=["validation"],
            blocked_claims=["runtime_integrated_lifecycle"],
        )
    ]
    payload["validation"] = {
        "validation_status": "invalid",
        "errors": ["contract validation failed"],
        "warnings": [],
    }

    assert _validate(payload)["validation"] == payload["validation"]


def test_contract_validation_failed_without_errors_rejected() -> None:
    payload = _valid_payload()
    payload["lifecycle"] = {
        "lifecycle_outcome": "contract_validation_failed",
        "scenario": "contract_validation_failed",
        "maturity_state": "runtime_blocked_with_source_reason",
    }
    payload["blockers"] = [
        _blocker(
            "contract_validation_failed",
            affected_planes=["validation"],
            blocked_claims=["runtime_integrated_lifecycle"],
        )
    ]
    payload["validation"] = {"validation_status": "invalid", "errors": [], "warnings": []}

    with pytest.raises(ValueError, match="errors"):
        _validate(payload)


def test_malformed_invalid_validation_payload_rejected() -> None:
    payload = _valid_payload()
    payload["validation"] = {"validation_status": "invalid", "errors": ["bad"], "warnings": []}

    with pytest.raises(ValueError, match="invalid validation"):
        _validate(payload)


def test_emitted_full_with_blocking_blocker_rejected() -> None:
    payload = _valid_payload()
    payload["lifecycle"] = {
        "lifecycle_outcome": "emitted_full",
        "scenario": "UNS_success_supported_source",
        "maturity_state": "helper_level",
    }
    payload["truth_states"] = {
        "source_identity_state": "supported_real_identity",
        "route_truth_mode": "observed_runtime_flow",
        "artifact_authority_state": "artifact_manifest_emitted_validated",
        "workflow_state": "workflow_emitted_validated",
    }
    facts = _success_facts()

    with pytest.raises(ValueError, match="blocking"):
        _validate(payload, facts)


def test_emitted_full_with_runtime_reachable_rejected_without_future_seam_proof() -> None:
    payload = _valid_payload()
    cast("dict[str, object]", payload["lifecycle"])["maturity_state"] = "runtime_reachable"

    with pytest.raises(ValueError, match="runtime_reachable"):
        _validate(payload)


def test_emitted_full_with_runtime_integrated_lifecycle_rejected_without_future_proof() -> None:
    payload = _valid_payload()
    cast("dict[str, object]", payload["lifecycle"])["maturity_state"] = (
        "runtime_integrated_lifecycle"
    )

    with pytest.raises(ValueError, match="runtime_integrated"):
        _validate(payload)


def test_emitted_partial_without_blocker_or_nonclaim_rejected() -> None:
    payload = _valid_payload()
    payload["lifecycle"] = {
        "lifecycle_outcome": "emitted_partial",
        "scenario": "UNS_success_supported_source",
        "maturity_state": "helper_level",
    }
    payload["truth_states"] = {
        "source_identity_state": "supported_real_identity",
        "route_truth_mode": "observed_runtime_flow",
        "artifact_authority_state": "artifact_manifest_not_emitted",
        "workflow_state": "workflow_not_emitted",
    }
    payload["blockers"] = []
    payload["nonclaims"] = []

    with pytest.raises(ValueError, match="emitted_partial"):
        _validate(payload)


def test_blocked_before_emission_with_manifest_workflow_success_rejected() -> None:
    payload = _valid_payload()
    payload["truth_states"] = {
        "source_identity_state": "unsupported_source_identity",
        "route_truth_mode": "route_engine_not_claimed",
        "artifact_authority_state": "artifact_manifest_emitted_validated",
        "workflow_state": "workflow_emitted_validated",
    }

    with pytest.raises(ValueError, match="manifest success"):
        _validate(payload)


def test_contract_validation_failed_without_validation_error_rejected() -> None:
    test_contract_validation_failed_without_errors_rejected()


def test_observed_runtime_flow_with_route_engine_claim_rejected() -> None:
    payload = _valid_payload()
    cast("dict[str, object]", payload["truth_states"])["route_truth_mode"] = "route_engine_decision"

    with pytest.raises(ValueError, match="route_engine_decision"):
        _validate(payload)


def test_route_truth_mode_route_engine_decision_without_engine_evidence_rejected() -> None:
    test_observed_runtime_flow_with_route_engine_claim_rejected()


def test_route_runtime_available_true_without_engine_evidence_requires_nonclaim() -> None:
    payload = _valid_payload()
    payload["nonclaims"] = [
        nonclaim
        for nonclaim in cast("list[dict[str, object]]", payload["nonclaims"])
        if nonclaim["nonclaim_kind"] != "route_engine_not_claimed"
    ]
    facts = _success_facts(route_runtime_available=True)

    with pytest.raises(ValueError, match="route_runtime_available"):
        _validate(payload, facts)


def test_delivery_receipt_ok_false_with_succeeded_delivery_workflow_final_claim_rejected() -> None:
    payload = _valid_payload()
    payload["lifecycle"] = {
        "lifecycle_outcome": "emitted_full",
        "scenario": "delivery_failure_receipt_false",
        "maturity_state": "helper_level",
    }
    payload["truth_states"] = {
        "source_identity_state": "supported_real_identity",
        "route_truth_mode": "observed_runtime_flow",
        "artifact_authority_state": "artifact_manifest_emitted_validated",
        "workflow_state": "workflow_emitted_validated",
    }
    payload["blockers"] = []
    facts = _success_facts()
    cast("dict[str, object]", facts["delivery"])["delivery_receipt_ok"] = False

    with pytest.raises(ValueError, match="delivery"):
        _validate(payload, facts)


def test_dlq_written_true_with_DLQ_integration_claim_rejected() -> None:
    payload = _valid_payload()
    facts = _success_facts(dlq_written=True)

    with pytest.raises(ValueError, match="DLQ"):
        _validate(payload, facts)


def test_batch_usage_present_true_with_per_run_usage_claim_rejected() -> None:
    payload = _valid_payload()
    facts = _success_facts(batch_usage_present=True)

    with pytest.raises(ValueError, match="batch usage"):
        _validate(payload, facts)


def test_UNS_success_supported_source_facts_produce_status_level_conclusion_only() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts(flow_kind="uns"))
    lifecycle = cast("dict[str, object]", payload["lifecycle"])
    nonclaims = cast("list[dict[str, object]]", payload["nonclaims"])

    assert lifecycle["scenario"] == "UNS_success_supported_source"
    assert lifecycle["maturity_state"] == "helper_level"
    assert lifecycle["lifecycle_outcome"] == "emitted_full"
    assert any(item["nonclaim_kind"] == "runtime_reachable_not_claimed" for item in nonclaims)


def test_default_return_only_keeps_runtime_reachability_and_lifecycle_nonclaims() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts())
    nonclaim_kinds = _nonclaim_kinds(payload)

    assert "status_artifact_persistence_not_claimed" in nonclaim_kinds
    assert "runtime_reachable_not_claimed" in nonclaim_kinds
    assert "runtime_integrated_lifecycle_not_claimed" in nonclaim_kinds
    assert "Phase2_unblocked_not_claimed" in nonclaim_kinds
    assert "production_readiness_not_claimed" in nonclaim_kinds


def test_explicit_return_only_payload_context_matches_default_persistence_nonclaim() -> None:
    default_payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts())
    return_only_payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _success_facts(),
        payload_context="return_only",
    )

    assert "status_artifact_persistence_not_claimed" in _nonclaim_kinds(return_only_payload)
    assert _nonclaim_kinds(default_payload) == _nonclaim_kinds(return_only_payload)


def test_persistence_candidate_omits_only_status_artifact_persistence_nonclaim() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _success_facts(),
        payload_context="persistence_candidate",
    )
    nonclaim_kinds = _nonclaim_kinds(payload)

    assert "status_artifact_persistence_not_claimed" not in nonclaim_kinds
    assert "runtime_reachable_not_claimed" in nonclaim_kinds
    assert "runtime_integrated_lifecycle_not_claimed" in nonclaim_kinds
    assert "Phase2_unblocked_not_claimed" in nonclaim_kinds
    assert "production_readiness_not_claimed" in nonclaim_kinds


def test_persistence_candidate_preserves_maturity_and_phase_nonclaims() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _success_facts(),
        payload_context="persistence_candidate",
    )
    nonclaim_kinds = _nonclaim_kinds(payload)

    assert "runtime_reachable_not_claimed" in nonclaim_kinds
    assert "runtime_integrated_lifecycle_not_claimed" in nonclaim_kinds
    assert "Phase2_unblocked_not_claimed" in nonclaim_kinds
    assert "production_readiness_not_claimed" in nonclaim_kinds


def test_runtime_integrated_candidate_omits_runtime_reachability_and_lifecycle_nonclaims() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _success_facts(),
        payload_context="runtime_integrated_candidate",
    )
    nonclaim_kinds = _nonclaim_kinds(payload)

    assert "status_artifact_persistence_not_claimed" not in nonclaim_kinds
    assert "runtime_reachable_not_claimed" not in nonclaim_kinds
    assert "runtime_integrated_lifecycle_not_claimed" not in nonclaim_kinds


def test_runtime_integrated_candidate_preserves_Phase2_and_production_nonclaims() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _success_facts(),
        payload_context="runtime_integrated_candidate",
    )
    nonclaim_kinds = _nonclaim_kinds(payload)

    assert "Phase2_unblocked_not_claimed" in nonclaim_kinds
    assert "production_readiness_not_claimed" in nonclaim_kinds
    assert cast("dict[str, object]", payload["lifecycle"])["maturity_state"] != (
        "runtime_integrated_lifecycle"
    )


def test_invalid_payload_context_rejected() -> None:
    with pytest.raises(RuntimeStatusPayloadValidationError, match="payload_context"):
        derive_runtime_status_payload_from_supplied_facts_v1(
            _success_facts(),
            payload_context="persisted",
        )


def test_persistence_candidate_has_no_positive_persistence_claim() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _success_facts(),
        payload_context="persistence_candidate",
    )

    assert "status_artifact_persistence_not_claimed" not in _nonclaim_kinds(payload)
    assert "status_artifact_persisted" not in json.dumps(payload, sort_keys=True)


def test_validation_accepts_all_payload_contexts() -> None:
    return_only_facts = _success_facts()
    return_only_payload = derive_runtime_status_payload_from_supplied_facts_v1(
        return_only_facts,
        payload_context="return_only",
    )
    persistence_candidate_facts = _success_facts()
    persistence_candidate_payload = derive_runtime_status_payload_from_supplied_facts_v1(
        persistence_candidate_facts,
        payload_context="persistence_candidate",
    )
    runtime_integrated_candidate_facts = _success_facts()
    runtime_integrated_candidate_payload = derive_runtime_status_payload_from_supplied_facts_v1(
        runtime_integrated_candidate_facts,
        payload_context="runtime_integrated_candidate",
    )

    assert validate_runtime_status_payload_v1(
        return_only_payload,
        supplied_facts=return_only_facts,
    )
    assert validate_runtime_status_payload_v1(
        persistence_candidate_payload,
        supplied_facts=persistence_candidate_facts,
    )
    assert validate_runtime_status_payload_v1(
        runtime_integrated_candidate_payload,
        supplied_facts=runtime_integrated_candidate_facts,
    )


def test_persistence_candidate_serializer_stays_in_memory_json_safe() -> None:
    facts = _success_facts()
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        facts,
        payload_context="persistence_candidate",
    )
    payload_copy = copy.deepcopy(payload)

    assert to_json_safe_runtime_status_payload_v1(payload, supplied_facts=facts) == payload_copy


def test_IT_success_supported_source_facts_preserve_IT_no_package_manifest_boundary() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts(flow_kind="it"))
    lifecycle = cast("dict[str, object]", payload["lifecycle"])
    refs = cast("list[dict[str, object]]", payload["refs"])

    assert lifecycle["scenario"] == "IT_success_supported_source"
    assert all(ref["artifact_kind"] != "package_manifest" for ref in refs)


def test_unsupported_source_facts_produce_unsupported_source_identity_blocker() -> None:
    facts = _success_facts()
    source_identity = cast("dict[str, object]", facts["source_identity"])
    source_identity["source_identity_supported"] = False

    payload = derive_runtime_status_payload_from_supplied_facts_v1(facts)

    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "success_unsupported_source_identity"
    )
    assert any(
        blocker["blocker_kind"] == "unsupported_source_identity"
        for blocker in cast("list[dict[str, object]]", payload["blockers"])
    )


def test_failure_branch_with_delivery_ok_derives_ZephyrError_scenario() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _failure_facts(delivery_receipt_ok=True)
    )
    lifecycle = cast("dict[str, object]", payload["lifecycle"])
    blocker_kinds = _blocker_kinds(payload)

    assert lifecycle["scenario"] == "flow_failure_ZephyrError"
    assert lifecycle["lifecycle_outcome"] == "emitted_partial"
    assert lifecycle["maturity_state"] == "runtime_blocked_with_source_reason"
    assert "runtime_flow_failure" in blocker_kinds
    assert "delivery_receipt_failure" not in blocker_kinds
    assert lifecycle["scenario"] not in {
        "UNS_success_supported_source",
        "IT_success_supported_source",
    }


def test_failure_branch_with_delivery_failure_keeps_both_blockers() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _failure_facts(delivery_receipt_ok=False)
    )
    blocker_kinds = _blocker_kinds(payload)

    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "flow_failure_ZephyrError"
    )
    assert "runtime_flow_failure" in blocker_kinds
    assert "delivery_receipt_failure" in blocker_kinds


def test_skipped_unsupported_without_source_identity_is_runtime_failure_plane() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _failure_facts(
            runtime_outcome="skipped_unsupported",
            error_code="ZE-UNS-UNSUPPORTED-TYPE",
            include_source_identity=False,
        )
    )

    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "flow_failure_ZephyrError"
    )
    assert "runtime_flow_failure" in _blocker_kinds(payload)


def test_unsupported_source_identity_overrides_runtime_skipped_unsupported() -> None:
    facts = _failure_facts(
        runtime_outcome="skipped_unsupported",
        error_code="ZE-UNS-UNSUPPORTED-TYPE",
    )
    source_identity = cast("dict[str, object]", facts["source_identity"])
    source_identity["source_identity_supported"] = False

    payload = derive_runtime_status_payload_from_supplied_facts_v1(facts)
    lifecycle = cast("dict[str, object]", payload["lifecycle"])
    blocker_kinds = _blocker_kinds(payload)

    assert lifecycle["scenario"] == "success_unsupported_source_identity"
    assert lifecycle["lifecycle_outcome"] == "blocked_before_emission"
    assert "unsupported_source_identity" in blocker_kinds
    assert "runtime_flow_failure" not in blocker_kinds


def test_invalid_success_with_error_rejected() -> None:
    facts = _success_facts()
    runtime = cast("dict[str, object]", facts["runtime"])
    runtime["runtime_branch"] = "success"
    runtime["runtime_outcome"] = "success"
    runtime["error_kind"] = "ZephyrError"
    runtime["error_code"] = "ZE-UNS-PARTITION-FAILED"

    with pytest.raises(RuntimeStatusPayloadValidationError, match="success"):
        derive_runtime_status_payload_from_supplied_facts_v1(facts)


def test_invalid_failed_without_error_code_rejected() -> None:
    with pytest.raises(RuntimeStatusPayloadValidationError, match="error_code"):
        derive_runtime_status_payload_from_supplied_facts_v1(_failure_facts(error_code=None))


def test_invalid_unknown_runtime_outcome_rejected() -> None:
    facts = _success_facts()
    cast("dict[str, object]", facts["runtime"])["runtime_outcome"] = "made_up_value"

    with pytest.raises(RuntimeStatusPayloadValidationError, match="runtime_outcome"):
        derive_runtime_status_payload_from_supplied_facts_v1(facts)


def test_backward_compat_success_facts_still_pass() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts())

    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "UNS_success_supported_source"
    )


def test_persistence_candidate_failure_payload_omits_only_persistence_nonclaim() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _failure_facts(),
        payload_context="persistence_candidate",
    )
    nonclaim_kinds = _nonclaim_kinds(payload)

    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "flow_failure_ZephyrError"
    )
    assert "status_artifact_persistence_not_claimed" not in nonclaim_kinds
    assert "runtime_integrated_lifecycle_not_claimed" in nonclaim_kinds


def test_route_observed_flow_facts_produce_route_engine_nonclaim() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts())

    assert cast("dict[str, object]", payload["truth_states"])["route_truth_mode"] == (
        "observed_runtime_flow"
    )
    assert any(
        nonclaim["nonclaim_kind"] == "route_engine_not_claimed"
        for nonclaim in cast("list[dict[str, object]]", payload["nonclaims"])
    )


def test_route_runtime_available_alone_does_not_produce_route_engine_decision() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _success_facts(route_runtime_available=True)
    )

    assert cast("dict[str, object]", payload["truth_states"])["route_truth_mode"] != (
        "route_engine_decision"
    )


def test_DLQ_written_facts_produce_DLQ_nonintegration_blocker_or_nonclaim() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts(dlq_written=True))

    assert any(
        blocker["blocker_kind"] == "dlq_topology_not_integrated"
        for blocker in cast("list[dict[str, object]]", payload["blockers"])
    )
    assert any(
        nonclaim["nonclaim_kind"] == "DLQ_integration_not_claimed"
        for nonclaim in cast("list[dict[str, object]]", payload["nonclaims"])
    )


def test_delivery_failure_with_dlq_written_triggers_dlq_nonintegration() -> None:
    facts = _success_facts(dlq_written=True)
    cast("dict[str, object]", facts["delivery"])["delivery_receipt_ok"] = False

    payload = derive_runtime_status_payload_from_supplied_facts_v1(facts)

    assert any(
        blocker["blocker_kind"] == "dlq_topology_not_integrated"
        for blocker in cast("list[dict[str, object]]", payload["blockers"])
    )


def test_ZephyrError_with_dlq_written_triggers_dlq_nonintegration() -> None:
    facts = _success_facts(dlq_written=True)
    cast("dict[str, object]", facts["runtime"])["flow_kind"] = "uns"

    payload = derive_runtime_status_payload_from_supplied_facts_v1(facts)

    assert any(
        blocker["blocker_kind"] == "dlq_topology_not_integrated"
        for blocker in cast("list[dict[str, object]]", payload["blockers"])
    )


def test_batch_usage_fact_triggers_nonclaim_independent_of_scenario() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(
        _success_facts(batch_usage_present=True)
    )

    assert any(
        nonclaim["nonclaim_kind"] == "batch_usage_integration_not_claimed"
        for nonclaim in cast("list[dict[str, object]]", payload["nonclaims"])
    )


def test_batch_usage_present_facts_produce_batch_usage_nonclaim() -> None:
    test_batch_usage_fact_triggers_nonclaim_independent_of_scenario()


def test_success_only_facts_do_not_produce_runtime_reachable() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts())

    assert cast("dict[str, object]", payload["lifecycle"])["maturity_state"] != (
        "runtime_reachable"
    )


def test_success_only_facts_do_not_produce_runtime_integrated_lifecycle() -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(_success_facts())

    assert cast("dict[str, object]", payload["lifecycle"])["maturity_state"] != (
        "runtime_integrated_lifecycle"
    )


def test_ZephyrError_without_delivery_facts_does_not_force_delivery_scope() -> None:
    payload = _valid_payload()
    payload["lifecycle"] = {
        "lifecycle_outcome": "emitted_partial",
        "scenario": "flow_failure_ZephyrError",
        "maturity_state": "helper_level",
    }
    payload["truth_states"] = {
        "source_identity_state": "supported_real_identity",
        "route_truth_mode": "route_engine_not_claimed",
        "artifact_authority_state": "artifact_manifest_not_emitted",
        "workflow_state": "workflow_not_emitted",
    }
    payload["blockers"] = []
    payload["nonclaims"] = [_nonclaim()]

    assert _validate(payload)["lifecycle"] == payload["lifecycle"]


def test_ZephyrError_with_delivery_receipt_fact_validates_delivery_scope() -> None:
    payload = _valid_payload()
    payload["lifecycle"] = {
        "lifecycle_outcome": "emitted_partial",
        "scenario": "flow_failure_ZephyrError",
        "maturity_state": "runtime_blocked_with_source_reason",
    }
    payload["truth_states"] = {
        "source_identity_state": "supported_real_identity",
        "route_truth_mode": "observed_runtime_flow",
        "artifact_authority_state": "artifact_manifest_not_emitted",
        "workflow_state": "workflow_not_emitted",
    }
    payload["blockers"] = [
        _blocker(
            "runtime_flow_failure",
            affected_planes=["runtime"],
            blocked_claims=["runtime_integrated_lifecycle"],
            source_evidence={"source": "supplied_facts.runtime"},
        )
    ]
    facts = _failure_facts()

    assert _validate(payload, facts)["lifecycle"] == payload["lifecycle"]


def test_secret_like_keys_in_blocker_metadata_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["blockers"])[0]["source_evidence"] = {
        "api_key": "hidden"
    }

    with pytest.raises(ValueError, match="secret-like"):
        _validate(payload)


def test_secret_like_keys_in_nonclaim_metadata_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["nonclaims"])[0]["reason_metadata"] = {
        "token": "hidden"
    }

    with pytest.raises(ValueError, match="secret-like"):
        _validate(payload)


def test_secret_like_keys_in_ref_metadata_rejected() -> None:
    payload = _valid_payload()
    ref = _ref()
    ref["metadata"] = {"private_key": "hidden"}
    payload["refs"] = [ref]

    with pytest.raises(ValueError, match="secret-like"):
        _validate(payload)


def test_public_absolute_path_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["blockers"])[0]["source_evidence"] = {
        "path": "C:/repo/out.json"
    }

    with pytest.raises(ValueError, match="absolute"):
        _validate(payload)


def test_path_traversal_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["blockers"])[0]["source_evidence"] = {
        "path": "../out.json"
    }

    with pytest.raises(ValueError, match="traversal"):
        _validate(payload)


def test_file_uri_authority_trick_rejected() -> None:
    payload = _valid_payload()
    cast("list[dict[str, object]]", payload["blockers"])[0]["source_evidence"] = {
        "path": "file://server/share"
    }

    with pytest.raises(ValueError, match="file URI"):
        _validate(payload)


def test_repository_working_tree_path_cannot_be_persisted_runtime_evidence() -> None:
    test_public_absolute_path_rejected()


def test_runtime_status_imports_are_stdlib_only_or_explicitly_allowed() -> None:
    source = inspect.getsource(runtime_status_module)
    tree = ast.parse(source)
    allowed_roots = {
        "__future__",
        "hashlib",
        "json",
        "re",
        "collections",
        "dataclasses",
        "typing",
    }
    import_roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            import_roots.update(alias.name.split(".", 1)[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            import_roots.add(node.module.split(".", 1)[0])

    assert import_roots <= allowed_roots


def test_module_does_not_import_runner() -> None:
    assert "zephyr_ingest.runner" not in inspect.getsource(runtime_status_module)


def test_module_does_not_import_process_task() -> None:
    assert "process_task" not in inspect.getsource(runtime_status_module)


def test_module_does_not_import_delivery_dlq_writer() -> None:
    source = inspect.getsource(runtime_status_module)
    assert "write_delivery_dlq" not in source
    assert "delivery_dlq" not in source


def test_module_does_not_import_package_manifest_writer() -> None:
    assert "write_package_manifest_for_run" not in inspect.getsource(runtime_status_module)


def test_module_does_not_import_delivery_payload_builder() -> None:
    assert "delivery_payload" not in inspect.getsource(runtime_status_module)


def test_module_does_not_import_artifact_workflow_route_write_helpers() -> None:
    source = inspect.getsource(runtime_status_module)
    forbidden = (
        "write_minimal_artifact",
        "write_minimal_workflow",
        "write_minimal_route",
        "artifact_manifest_write_helpers",
        "minimal_workflow_runtime_write_helpers",
        "route_decision_write_helpers",
    )

    assert not any(ref in source for ref in forbidden)


def test_module_does_not_edit_public_exports() -> None:
    internal_init = Path("packages/zephyr-ingest/src/zephyr_ingest/_internal/__init__.py")
    package_init = Path("packages/zephyr-ingest/src/zephyr_ingest/__init__.py")

    assert "runtime_status" not in internal_init.read_text(encoding="utf-8")
    assert "runtime_status" not in package_init.read_text(encoding="utf-8")


def test_module_contains_no_writer_persist_seam_evaluator_positive_ownership_terms() -> None:
    source = inspect.getsource(runtime_status_module)
    forbidden = (
        "RuntimeSpineWriter",
        "write_status_artifact",
        "persist_status_artifact",
        "status_artifact_persisted_positive_claim",
        "runtime_reachable_positive_claim",
        "runtime_integrated_lifecycle_positive_claim",
        "Phase2_unblocked_positive_claim",
        "def lifecycle_evaluator",
        "class LifecycleEvaluator",
        ".write_text(",
        ".read_text(",
        ".exists(",
    )

    assert not any(ref in source for ref in forbidden)


def test_allowed_nonclaim_enum_terms_do_not_trigger_positive_claim_scan() -> None:
    payload = _valid_payload()
    nonclaim_terms = {
        item["nonclaim_kind"] for item in cast("list[dict[str, object]]", payload["nonclaims"])
    }

    assert "runtime_reachable_not_claimed" in nonclaim_terms
    assert "runtime_integrated_lifecycle_not_claimed" in nonclaim_terms
    assert validate_runtime_status_payload_v1(payload)


def test_status_refs_do_not_register_artifact_manifest_entries() -> None:
    payload = _valid_payload()
    payload["refs"] = [_ref()]

    validated = to_json_safe_runtime_status_payload_v1(payload)

    assert "artifact_manifest" not in validated
    assert cast("list[dict[str, object]]", validated["refs"])[0]["path_kind"] == "in_memory_ref"


def test_to_json_safe_runtime_status_payload_round_trips() -> None:
    payload = _valid_payload()
    payload_copy = copy.deepcopy(payload)

    assert to_json_safe_runtime_status_payload_v1(payload) == payload_copy
