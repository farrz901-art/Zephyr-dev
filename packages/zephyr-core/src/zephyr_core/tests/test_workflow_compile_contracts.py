from __future__ import annotations

import json
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
    WORKFLOW_COMPILE_SCHEMA_VERSION,
    CompiledWorkflowPlanV1,
    ModuleRuntimeReadinessV1,
    RuntimeReadinessSummaryV1,
    WorkflowLaneCompileResultV1,
    WorkflowPlanArtifactV1,
    WorkflowPlanCompileResultV1,
    WorkflowPlanDiagnosticV1,
    WorkflowPlanIdentityV1,
    WorkflowPlanInputV1,
    validate_compiled_workflow_plan_v1,
    validate_workflow_lane_compile_result_v1,
    validate_workflow_plan_artifact_v1,
    validate_workflow_plan_compile_result_v1,
    validate_workflow_plan_identity_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _runtime_readiness_payload() -> RuntimeReadinessSummaryV1:
    module_payload: ModuleRuntimeReadinessV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "module_id": "uns_partitioner",
        "module_family": "partition",
        "selected": True,
        "inserted_by_planner": False,
        "required": True,
        "contract_known": True,
        "currently_implemented": True,
        "runtime_ready": True,
        "side_effect_free": True,
        "requires_model": False,
        "requires_network": False,
        "requires_external_service": False,
        "requires_credentials": False,
        "deterministic": True,
        "readiness_source": "module_runtime_registry",
        "missing_reason": None,
    }
    return {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "required_modules": ["uns_partitioner"],
        "runtime_ready_modules": ["uns_partitioner"],
        "unimplemented_modules": [],
        "not_runtime_ready_modules": [],
        "future_modules_required": [],
        "missing_runtime_contracts": [],
        "module_readiness": [module_payload],
        "warnings": [],
        "errors": [],
    }


def _plan_payload() -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": "wf2_a",
        "lanes": [
            {
                "schema_version": 1,
                "lane_id": "lane_uns",
                "lane_kind": "uns",
                "display_name": "UNS Lane",
                "required": True,
                "allow_auto_insert": False,
                "allow_future_modules": False,
                "nodes": [
                    {
                        "schema_version": 1,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_uns",
                        "ref": "file_artifact",
                        "display_name": "Source",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_uns",
                        "ref": "kafka",
                        "display_name": "Kafka",
                    },
                ],
                "edges": [
                    {
                        "schema_version": 1,
                        "edge_id": "e1",
                        "from_node_id": "src",
                        "to_node_id": "dest",
                        "lane_id": "lane_uns",
                    },
                ],
            },
        ],
    }


def _diagnostic_payload() -> WorkflowPlanDiagnosticV1:
    return {
        "schema_version": 1,
        "workflow_id": "wf2_a",
        "ok": True,
        "workflow_contract_path_reachable": True,
        "workflow_runtime_ready": True,
        "required_lane_count": 1,
        "optional_lane_count": 0,
        "lane_diagnostics": [],
        "graph_errors": [],
        "runtime_readiness_summary": _runtime_readiness_payload(),
        "hidden_compensation_allowed": False,
        "message": "ready",
        "severity": "info",
    }


def _identity_payload() -> WorkflowPlanIdentityV1:
    return {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_id": "wf2_a",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "workflow_plan_sha256": "a" * 64,
        "canonicalization": "json_sorted_keys_compact_v1",
        "identity_inputs": ["workflow_id", "lanes", "metadata"],
    }


def _artifact_payload() -> WorkflowPlanArtifactV1:
    return {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "workflow_plan_sha256": "a" * 64,
        "workflow_id": "wf2_a",
        "plan": _plan_payload(),
        "created_at_utc": "2026-05-22T00:00:00Z",
        "producer": "test",
        "compatibility": {"workflow_contract_schema_version": 1},
        "identity": _identity_payload(),
    }


def _compiled_payload() -> CompiledWorkflowPlanV1:
    return {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "workflow_plan_sha256": "a" * 64,
        "workflow_id": "wf2_a",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "compile_sha256": "b" * 64,
        "compile_mode": "dry_run_static",
        "diagnostic": _diagnostic_payload(),
        "lane_compile_results": [],
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "required_modules": ["package_event_builder", "uns_partitioner"],
        "future_modules_required": [],
        "unimplemented_modules": [],
        "runtime_ready_modules": ["package_event_builder", "uns_partitioner"],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": cast(
            "RuntimeReadinessSummaryV1",
            {
                **_runtime_readiness_payload(),
                "required_modules": ["package_event_builder", "uns_partitioner"],
                "runtime_ready_modules": ["package_event_builder", "uns_partitioner"],
                "module_readiness": [
                    {
                        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
                        "module_id": "package_event_builder",
                        "module_family": "package",
                        "selected": True,
                        "inserted_by_planner": False,
                        "required": True,
                        "contract_known": True,
                        "currently_implemented": True,
                        "runtime_ready": True,
                        "side_effect_free": True,
                        "requires_model": False,
                        "requires_network": False,
                        "requires_external_service": False,
                        "requires_credentials": False,
                        "deterministic": True,
                        "readiness_source": "module_runtime_registry",
                        "missing_reason": None,
                    },
                    {
                        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
                        "module_id": "uns_partitioner",
                        "module_family": "partition",
                        "selected": True,
                        "inserted_by_planner": False,
                        "required": True,
                        "contract_known": True,
                        "currently_implemented": True,
                        "runtime_ready": True,
                        "side_effect_free": True,
                        "requires_model": False,
                        "requires_network": False,
                        "requires_external_service": False,
                        "requires_credentials": False,
                        "deterministic": True,
                        "readiness_source": "module_runtime_registry",
                        "missing_reason": None,
                    },
                ],
            },
        ),
        "hidden_compensation_allowed": False,
        "executable": False,
        "created_at_utc": "2026-05-22T00:00:00Z",
        "producer": "test",
    }


def test_workflow_plan_identity_round_trips() -> None:
    payload = _identity_payload()
    restored = validate_workflow_plan_identity_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_workflow_plan_artifact_round_trips() -> None:
    payload = _artifact_payload()
    restored = validate_workflow_plan_artifact_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_workflow_lane_compile_result_round_trips() -> None:
    payload: WorkflowLaneCompileResultV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "lane_id": "lane_uns",
        "lane_kind": "uns",
        "required": True,
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "final_output": "package_event",
        "destination_id": "kafka",
        "selected_modules": ["uns_partitioner", "package_event_builder"],
        "future_modules_required": [],
        "unimplemented_modules": [],
        "runtime_ready_modules": ["package_event_builder", "uns_partitioner"],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "compile_notes": [],
    }
    restored = validate_workflow_lane_compile_result_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_compiled_workflow_plan_round_trips() -> None:
    payload = _compiled_payload()
    restored = validate_compiled_workflow_plan_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_workflow_plan_compile_result_round_trips() -> None:
    payload: WorkflowPlanCompileResultV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_artifact": {**_artifact_payload(), "created_at_utc": None},
        "compiled_plan": {**_compiled_payload(), "created_at_utc": None},
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "message": "ready",
        "severity": "info",
    }
    restored = validate_workflow_plan_compile_result_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_executable_must_be_false() -> None:
    payload: dict[str, object] = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "workflow_plan_sha256": "a" * 64,
        "workflow_id": "wf2_a",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "compile_sha256": "b" * 64,
        "compile_mode": "dry_run_static",
        "diagnostic": _diagnostic_payload(),
        "lane_compile_results": [],
        "ok": False,
        "contract_path_reachable": True,
        "runtime_ready": False,
        "required_modules": [],
        "future_modules_required": [],
        "unimplemented_modules": [],
        "runtime_ready_modules": [],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": cast(
            "RuntimeReadinessSummaryV1",
            {
                **_runtime_readiness_payload(),
                "ok": False,
                "runtime_ready": False,
                "required_modules": [],
                "runtime_ready_modules": [],
                "module_readiness": [],
            },
        ),
        "hidden_compensation_allowed": False,
        "executable": True,
        "created_at_utc": None,
        "producer": "test",
    }
    with pytest.raises(ValueError, match="executable must always be False"):
        validate_compiled_workflow_plan_v1(payload)


def test_prefix_guards_are_enforced() -> None:
    identity = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_id": "wf2_a",
        "workflow_plan_id": "bad",
        "workflow_plan_sha256": "a" * 64,
        "canonicalization": "json_sorted_keys_compact_v1",
        "identity_inputs": ["workflow_id", "lanes", "metadata"],
    }
    with pytest.raises(ValueError, match="workflow_plan_id must start"):
        validate_workflow_plan_identity_v1(identity)

    compiled: CompiledWorkflowPlanV1 = {
        **_compiled_payload(),
        "compile_id": "bad",
        "ok": False,
        "contract_path_reachable": False,
        "runtime_ready": False,
        "required_modules": [],
        "future_modules_required": [],
        "unimplemented_modules": [],
        "runtime_ready_modules": [],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": cast(
            "RuntimeReadinessSummaryV1",
            {
                **_runtime_readiness_payload(),
                "ok": False,
                "runtime_ready": False,
                "required_modules": [],
                "runtime_ready_modules": [],
                "module_readiness": [],
            },
        ),
    }
    with pytest.raises(ValueError, match="compile_id must start"):
        validate_compiled_workflow_plan_v1(compiled)


def test_ok_guard_is_enforced() -> None:
    payload: WorkflowPlanCompileResultV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_artifact": {**_artifact_payload(), "created_at_utc": None},
        "compiled_plan": {
            **_compiled_payload(),
            "diagnostic": {
                **_diagnostic_payload(),
                "ok": False,
                "workflow_runtime_ready": False,
                "runtime_readiness_summary": cast(
                    "RuntimeReadinessSummaryV1",
                    {
                        **_runtime_readiness_payload(),
                        "ok": False,
                        "runtime_ready": False,
                        "required_modules": [],
                        "runtime_ready_modules": [],
                        "module_readiness": [],
                    },
                ),
            },
            "ok": False,
            "contract_path_reachable": True,
            "runtime_ready": False,
            "required_modules": [],
            "future_modules_required": [],
            "unimplemented_modules": [],
            "runtime_ready_modules": [],
            "not_runtime_ready_modules": [],
            "missing_runtime_contracts": [],
            "runtime_readiness": cast(
                "RuntimeReadinessSummaryV1",
                {
                    **_runtime_readiness_payload(),
                    "ok": False,
                    "runtime_ready": False,
                    "required_modules": [],
                    "runtime_ready_modules": [],
                    "module_readiness": [],
                },
            ),
            "created_at_utc": None,
        },
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": False,
        "message": "not ready",
        "severity": "warning",
    }
    with pytest.raises(ValueError, match="ok=true requires"):
        validate_workflow_plan_compile_result_v1(payload)
