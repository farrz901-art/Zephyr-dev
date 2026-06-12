from __future__ import annotations

import pytest

from zephyr_core.contracts.v2.source_destination_public_view_plan_contracts import (
    validate_destination_identity_public_view_ref_v1,
    validate_source_destination_artifact_link_ref_v1,
    validate_source_destination_identity_join_ref_v1,
    validate_source_destination_projection_ref_v1,
    validate_source_destination_public_view_boundary_set_v1,
    validate_source_destination_public_view_gate_v1,
    validate_source_destination_public_view_surface_ref_v1,
    validate_source_destination_release_gate_ref_v1,
    validate_source_destination_status_view_ref_v1,
    validate_source_identity_public_view_ref_v1,
)
from zephyr_core.contracts.v2.source_destination_public_view_plan_fixtures import (
    valid_destination_identity_public_view_ref_fixture_v1,
    valid_source_destination_artifact_link_ref_fixture_v1,
    valid_source_destination_identity_join_ref_fixture_v1,
    valid_source_destination_projection_ref_fixture_v1,
    valid_source_destination_public_view_boundary_set_fixture_v1,
    valid_source_destination_public_view_gate_fixture_v1,
    valid_source_destination_public_view_surface_ref_fixture_v1,
    valid_source_destination_release_gate_ref_fixture_v1,
    valid_source_destination_status_view_ref_fixture_v1,
    valid_source_identity_public_view_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]


def test_source_destination_public_view_fixture_helpers_validate() -> None:
    assert validate_source_destination_public_view_surface_ref_v1(
        valid_source_destination_public_view_surface_ref_fixture_v1()
    )
    assert validate_source_identity_public_view_ref_v1(
        valid_source_identity_public_view_ref_fixture_v1()
    )
    assert validate_destination_identity_public_view_ref_v1(
        valid_destination_identity_public_view_ref_fixture_v1()
    )
    assert validate_source_destination_identity_join_ref_v1(
        valid_source_destination_identity_join_ref_fixture_v1()
    )
    assert validate_source_destination_projection_ref_v1(
        valid_source_destination_projection_ref_fixture_v1()
    )
    assert validate_source_destination_status_view_ref_v1(
        valid_source_destination_status_view_ref_fixture_v1()
    )
    assert validate_source_destination_artifact_link_ref_v1(
        valid_source_destination_artifact_link_ref_fixture_v1()
    )
    assert validate_source_destination_release_gate_ref_v1(
        valid_source_destination_release_gate_ref_fixture_v1()
    )
    assert validate_source_destination_public_view_gate_v1(
        valid_source_destination_public_view_gate_fixture_v1()
    )
    assert validate_source_destination_public_view_boundary_set_v1(
        valid_source_destination_public_view_boundary_set_fixture_v1()
    )


def test_source_destination_public_view_fixtures_are_refs_only_and_false_gated() -> None:
    boundary = validate_source_destination_public_view_boundary_set_v1(
        valid_source_destination_public_view_boundary_set_fixture_v1()
    )
    assert boundary["surface_refs"]
    assert boundary["source_identity_views"]
    assert boundary["destination_identity_views"]
    assert boundary["identity_joins"]
    assert boundary["projections"]
    assert boundary["status_views"]
    assert boundary["artifact_links"]
    assert boundary["release_gates"]

    gate = boundary["gates"][0]
    assert gate["source_runtime_allowed"] is False
    assert gate["destination_runtime_allowed"] is False
    assert gate["connector_runtime_allowed"] is False
    assert gate["connector_execution_allowed"] is False
    assert gate["source_ingestion_allowed"] is False
    assert gate["destination_write_allowed"] is False
    assert gate["sync_runtime_allowed"] is False
    assert gate["workflow_runtime_allowed"] is False
    assert gate["job_runtime_allowed"] is False
    assert gate["worker_runtime_allowed"] is False
    assert gate["cache_runtime_allowed"] is False
    assert gate["backpressure_runtime_allowed"] is False
    assert gate["it_stream_runtime_allowed"] is False
    assert gate["plat_shell_runtime_allowed"] is False
    assert gate["public_api_runtime_allowed"] is False
    assert gate["http_route_allowed"] is False
    assert gate["graphql_route_allowed"] is False
    assert gate["web_ui_allowed"] is False
    assert gate["dashboard_allowed"] is False
    assert gate["account_runtime_allowed"] is False
    assert gate["tenant_runtime_allowed"] is False
    assert gate["billing_runtime_allowed"] is False
    assert gate["commercial_runtime_allowed"] is False
    assert gate["auth_runtime_allowed"] is False
    assert gate["credential_access_allowed"] is False
    assert gate["route_runtime_allowed"] is False
    assert gate["orchestration_runtime_allowed"] is False
    assert gate["production_acceptance_runtime_allowed"] is False
    assert gate["benchmark_runner_allowed"] is False
    assert gate["parsed_output_allowed"] is False
    assert gate["markdown_output_allowed"] is False
    assert gate["prerequisite_satisfied"] is False


def test_source_destination_public_view_fixtures_preserve_prerequisite_refs_only() -> None:
    surface = validate_source_destination_public_view_surface_ref_v1(
        valid_source_destination_public_view_surface_ref_fixture_v1()
    )
    assert surface["plat_public_contract_matrix1_ref"] == "p6k_plat_public_contract1_matrix_ref"
    assert surface["plat_public_contract_matrix2_ref"] == "p6k_plat_public_contract2_matrix_ref"
    assert surface["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert (
        surface["doc_runtime_orchestration_matrix_ref"]
        == "p6k_doc_runtime_orchestration1_matrix_ref"
    )
    assert surface["production_acceptance_matrix_ref"] == "p6k_production_acceptance1_matrix_ref"
