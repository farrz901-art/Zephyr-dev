from __future__ import annotations

import pytest

from zephyr_core.contracts.v2.plat_public_contract_plan_contracts import (
    validate_plat_public_contract_artifact_view_ref_v1,
    validate_plat_public_contract_boundary_set_v1,
    validate_plat_public_contract_gate_v1,
    validate_plat_public_contract_identity_view_ref_v1,
    validate_plat_public_contract_job_view_ref_v1,
    validate_plat_public_contract_release_gate_ref_v1,
    validate_plat_public_contract_status_view_ref_v1,
    validate_plat_public_contract_surface_ref_v1,
    validate_plat_public_contract_sync_plan_ref_v1,
)
from zephyr_core.contracts.v2.plat_public_contract_plan_fixtures import (
    valid_plat_public_contract_artifact_view_ref_fixture_v1,
    valid_plat_public_contract_boundary_set_fixture_v1,
    valid_plat_public_contract_gate_fixture_v1,
    valid_plat_public_contract_identity_view_ref_fixture_v1,
    valid_plat_public_contract_job_view_ref_fixture_v1,
    valid_plat_public_contract_release_gate_ref_fixture_v1,
    valid_plat_public_contract_status_view_ref_fixture_v1,
    valid_plat_public_contract_surface_ref_fixture_v1,
    valid_plat_public_contract_sync_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]


def test_plat_public_contract_plan_fixture_helpers_validate() -> None:
    assert validate_plat_public_contract_surface_ref_v1(
        valid_plat_public_contract_surface_ref_fixture_v1()
    )
    assert validate_plat_public_contract_job_view_ref_v1(
        valid_plat_public_contract_job_view_ref_fixture_v1()
    )
    assert validate_plat_public_contract_artifact_view_ref_v1(
        valid_plat_public_contract_artifact_view_ref_fixture_v1()
    )
    assert validate_plat_public_contract_identity_view_ref_v1(
        valid_plat_public_contract_identity_view_ref_fixture_v1()
    )
    assert validate_plat_public_contract_status_view_ref_v1(
        valid_plat_public_contract_status_view_ref_fixture_v1()
    )
    assert validate_plat_public_contract_sync_plan_ref_v1(
        valid_plat_public_contract_sync_plan_ref_fixture_v1()
    )
    assert validate_plat_public_contract_release_gate_ref_v1(
        valid_plat_public_contract_release_gate_ref_fixture_v1()
    )
    assert validate_plat_public_contract_gate_v1(valid_plat_public_contract_gate_fixture_v1())
    assert validate_plat_public_contract_boundary_set_v1(
        valid_plat_public_contract_boundary_set_fixture_v1()
    )


def test_plat_public_contract_plan_fixtures_are_refs_only_and_false_gated() -> None:
    boundary = validate_plat_public_contract_boundary_set_v1(
        valid_plat_public_contract_boundary_set_fixture_v1()
    )
    assert boundary["surface_refs"]
    assert boundary["job_views"]
    assert boundary["artifact_views"]
    assert boundary["identity_views"]
    assert boundary["status_views"]
    assert boundary["sync_plans"]
    assert boundary["release_gates"]

    gate = boundary["gates"][0]
    assert gate["plat_shell_runtime_allowed"] is False
    assert gate["public_api_runtime_allowed"] is False
    assert gate["http_route_allowed"] is False
    assert gate["graphql_route_allowed"] is False
    assert gate["web_ui_allowed"] is False
    assert gate["account_runtime_allowed"] is False
    assert gate["billing_runtime_allowed"] is False
    assert gate["it_stream_runtime_allowed"] is False
    assert gate["route_runtime_allowed"] is False
    assert gate["orchestration_runtime_allowed"] is False
    assert gate["production_acceptance_runtime_allowed"] is False
    assert gate["benchmark_runner_allowed"] is False
    assert gate["parsed_output_allowed"] is False
    assert gate["markdown_output_allowed"] is False
    assert gate["prerequisite_satisfied"] is False


def test_plat_public_contract_plan_fixtures_preserve_matrix_refs_only() -> None:
    surface = validate_plat_public_contract_surface_ref_v1(
        valid_plat_public_contract_surface_ref_fixture_v1()
    )
    assert surface["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert (
        surface["doc_runtime_orchestration_matrix_ref"]
        == "p6k_doc_runtime_orchestration1_matrix_ref"
    )
    assert surface["production_acceptance_matrix_ref"] == "p6k_production_acceptance1_matrix_ref"
