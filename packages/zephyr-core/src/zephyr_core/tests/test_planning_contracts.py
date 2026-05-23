from __future__ import annotations

import json
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    PLANNING_CONTRACT_SCHEMA_VERSION,
    RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
    ModuleRuntimeReadinessV1,
    PlanningDiagnosticV1,
    PlanningInputV1,
    PlanningStepV1,
    RuntimeReadinessSummaryV1,
    validate_planning_diagnostic_v1,
    validate_planning_input_v1,
    validate_planning_step_v1,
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


def test_planning_input_round_trips() -> None:
    payload: PlanningInputV1 = {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "source_artifact_kind": "file_artifact",
        "selected_modules": ["uns_partitioner", "package_event_builder"],
        "destination_id": "kafka",
        "allow_future_modules": False,
        "allow_auto_insert": False,
    }

    restored = validate_planning_input_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )

    assert restored == payload


def test_planning_step_round_trips() -> None:
    payload: PlanningStepV1 = {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "module_id": "uns_partitioner",
        "accepts": ["file_artifact", "downloaded_asset"],
        "produces": ["partition_elements"],
        "input_artifact_kind": "file_artifact",
        "output_artifact_kind": "partition_elements",
        "currently_implemented": True,
        "auto_insertable_future": False,
        "selected_by_user": True,
        "inserted_by_planner": False,
        "status": "selected_implemented",
    }

    restored = validate_planning_step_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )

    assert restored == payload


def test_planning_diagnostic_round_trips() -> None:
    payload: PlanningDiagnosticV1 = {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "source_artifact_kind": "file_artifact",
        "destination_id": "kafka",
        "selected_modules": ["uns_partitioner", "package_event_builder"],
        "steps": [
            {
                "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
                "module_id": "uns_partitioner",
                "accepts": ["file_artifact", "downloaded_asset"],
                "produces": ["partition_elements"],
                "input_artifact_kind": "file_artifact",
                "output_artifact_kind": "partition_elements",
                "currently_implemented": True,
                "auto_insertable_future": False,
                "selected_by_user": True,
                "inserted_by_planner": False,
                "status": "selected_implemented",
            },
        ],
        "final_output": "package_event",
        "destination_accepted": True,
        "accepted_outputs": ["package_event", "evidence_event"],
        "preferred_outputs": ["package_event"],
        "missing_modules": [],
        "future_modules_required": [],
        "unimplemented_modules": [],
        "runtime_ready_modules": ["uns_partitioner"],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": _runtime_readiness_payload(),
        "missing_artifact_kinds": [],
        "hidden_compensation_allowed": False,
        "message": "Contract path is reachable and runtime is ready.",
        "severity": "info",
    }

    restored = validate_planning_diagnostic_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )

    assert restored == payload


def test_ok_requires_contract_path_reachable_runtime_ready_and_destination_accepted() -> None:
    payload: PlanningDiagnosticV1 = {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": False,
        "source_artifact_kind": "file_artifact",
        "destination_id": "kafka",
        "selected_modules": [],
        "steps": [],
        "final_output": "package_event",
        "destination_accepted": True,
        "accepted_outputs": ["package_event"],
        "preferred_outputs": ["package_event"],
        "missing_modules": [],
        "future_modules_required": [],
        "unimplemented_modules": ["chunker"],
        "runtime_ready_modules": [],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": cast(
            "RuntimeReadinessSummaryV1",
            {
                **_runtime_readiness_payload(),
                "ok": False,
                "runtime_ready": False,
                "required_modules": ["chunker"],
                "runtime_ready_modules": [],
                "unimplemented_modules": ["chunker"],
                "module_readiness": [
                    {
                        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
                        "module_id": "chunker",
                        "module_family": "chunk",
                        "selected": True,
                        "inserted_by_planner": False,
                        "required": True,
                        "contract_known": True,
                        "currently_implemented": False,
                        "runtime_ready": False,
                        "side_effect_free": True,
                        "requires_model": False,
                        "requires_network": False,
                        "requires_external_service": False,
                        "requires_credentials": False,
                        "deterministic": True,
                        "readiness_source": "module_runtime_registry",
                        "missing_reason": "module is declared but not implemented",
                    },
                ],
                "warnings": ["unimplemented modules: chunker"],
            },
        ),
        "missing_artifact_kinds": [],
        "hidden_compensation_allowed": False,
        "message": "not ready",
        "severity": "warning",
    }

    with pytest.raises(ValueError, match="ok=true requires"):
        validate_planning_diagnostic_v1(payload)
