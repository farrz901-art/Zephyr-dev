from __future__ import annotations

import pytest

from zephyr_core.contracts.v2.production_acceptance_plan_contracts import (
    validate_production_acceptance_benchmark_plan_ref_v1,
    validate_production_acceptance_boundary_set_v1,
    validate_production_acceptance_budget_gate_ref_v1,
    validate_production_acceptance_gate_v1,
    validate_production_acceptance_matrix_ref_v1,
    validate_production_acceptance_output_gate_ref_v1,
    validate_production_acceptance_quality_gate_ref_v1,
    validate_production_acceptance_recovery_gate_ref_v1,
    validate_production_acceptance_stress_gate_ref_v1,
)
from zephyr_core.contracts.v2.production_acceptance_plan_fixtures import (
    valid_production_acceptance_benchmark_plan_ref_fixture_v1,
    valid_production_acceptance_boundary_set_fixture_v1,
    valid_production_acceptance_budget_gate_ref_fixture_v1,
    valid_production_acceptance_gate_fixture_v1,
    valid_production_acceptance_matrix_ref_fixture_v1,
    valid_production_acceptance_output_gate_ref_fixture_v1,
    valid_production_acceptance_quality_gate_ref_fixture_v1,
    valid_production_acceptance_recovery_gate_ref_fixture_v1,
    valid_production_acceptance_stress_gate_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]


def test_production_acceptance_plan_fixture_helpers_validate() -> None:
    assert validate_production_acceptance_matrix_ref_v1(
        valid_production_acceptance_matrix_ref_fixture_v1()
    )
    assert validate_production_acceptance_benchmark_plan_ref_v1(
        valid_production_acceptance_benchmark_plan_ref_fixture_v1()
    )
    assert validate_production_acceptance_quality_gate_ref_v1(
        valid_production_acceptance_quality_gate_ref_fixture_v1()
    )
    assert validate_production_acceptance_budget_gate_ref_v1(
        valid_production_acceptance_budget_gate_ref_fixture_v1()
    )
    assert validate_production_acceptance_stress_gate_ref_v1(
        valid_production_acceptance_stress_gate_ref_fixture_v1()
    )
    assert validate_production_acceptance_recovery_gate_ref_v1(
        valid_production_acceptance_recovery_gate_ref_fixture_v1()
    )
    assert validate_production_acceptance_output_gate_ref_v1(
        valid_production_acceptance_output_gate_ref_fixture_v1()
    )
    assert validate_production_acceptance_gate_v1(valid_production_acceptance_gate_fixture_v1())
    assert validate_production_acceptance_boundary_set_v1(
        valid_production_acceptance_boundary_set_fixture_v1()
    )


def test_production_acceptance_plan_fixtures_are_refs_only_and_false_gated() -> None:
    boundary = validate_production_acceptance_boundary_set_v1(
        valid_production_acceptance_boundary_set_fixture_v1()
    )
    assert boundary["matrix_refs"]
    assert boundary["benchmark_plans"]
    assert boundary["quality_gates"]
    assert boundary["budget_gates"]
    assert boundary["stress_gates"]
    assert boundary["recovery_gates"]
    assert boundary["output_gates"]

    gate = boundary["gates"][0]
    assert gate["benchmark_runner_allowed"] is False
    assert gate["benchmark_dataset_allowed"] is False
    assert gate["benchmark_scoring_allowed"] is False
    assert gate["quality_scoring_allowed"] is False
    assert gate["budget_measurement_allowed"] is False
    assert gate["stress_test_execution_allowed"] is False
    assert gate["recovery_test_execution_allowed"] is False
    assert gate["provider_call_allowed"] is False
    assert gate["model_download_allowed"] is False
    assert gate["gpu_runtime_allowed"] is False
    assert gate["parsed_output_allowed"] is False
    assert gate["markdown_output_allowed"] is False
    assert gate["prerequisite_satisfied"] is False


def test_production_acceptance_plan_fixtures_preserve_handoff_refs_only() -> None:
    matrix = validate_production_acceptance_matrix_ref_v1(
        valid_production_acceptance_matrix_ref_fixture_v1()
    )
    assert matrix["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert (
        matrix["doc_runtime_orchestration_matrix_ref"]
        == "p6k_doc_runtime_orchestration1_matrix_ref"
    )
