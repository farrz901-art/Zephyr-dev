from __future__ import annotations

import pytest

from zephyr_core.contracts.v2.job_worker_public_status_plan_contracts import (
    validate_backpressure_public_status_ref_v1,
    validate_cache_public_status_ref_v1,
    validate_job_public_status_ref_v1,
    validate_job_worker_public_status_boundary_set_v1,
    validate_job_worker_public_status_gate_v1,
    validate_job_worker_public_status_release_gate_ref_v1,
    validate_job_worker_public_status_surface_ref_v1,
    validate_job_worker_status_manifest_ref_v1,
    validate_job_worker_status_projection_ref_v1,
    validate_pipeline_public_status_ref_v1,
    validate_retry_dlq_public_status_review_ref_v1,
    validate_worker_public_status_ref_v1,
)
from zephyr_core.contracts.v2.job_worker_public_status_plan_fixtures import (
    valid_backpressure_public_status_ref_fixture_v1,
    valid_cache_public_status_ref_fixture_v1,
    valid_job_public_status_ref_fixture_v1,
    valid_job_worker_public_status_boundary_set_fixture_v1,
    valid_job_worker_public_status_gate_fixture_v1,
    valid_job_worker_public_status_release_gate_ref_fixture_v1,
    valid_job_worker_public_status_surface_ref_fixture_v1,
    valid_job_worker_status_manifest_ref_fixture_v1,
    valid_job_worker_status_projection_ref_fixture_v1,
    valid_pipeline_public_status_ref_fixture_v1,
    valid_retry_dlq_public_status_review_ref_fixture_v1,
    valid_worker_public_status_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]


def test_job_worker_public_status_fixture_helpers_validate() -> None:
    assert validate_job_worker_public_status_surface_ref_v1(
        valid_job_worker_public_status_surface_ref_fixture_v1()
    )
    assert validate_pipeline_public_status_ref_v1(valid_pipeline_public_status_ref_fixture_v1())
    assert validate_job_public_status_ref_v1(valid_job_public_status_ref_fixture_v1())
    assert validate_worker_public_status_ref_v1(valid_worker_public_status_ref_fixture_v1())
    assert validate_cache_public_status_ref_v1(valid_cache_public_status_ref_fixture_v1())
    assert validate_backpressure_public_status_ref_v1(
        valid_backpressure_public_status_ref_fixture_v1()
    )
    assert validate_retry_dlq_public_status_review_ref_v1(
        valid_retry_dlq_public_status_review_ref_fixture_v1()
    )
    assert validate_job_worker_status_manifest_ref_v1(
        valid_job_worker_status_manifest_ref_fixture_v1()
    )
    assert validate_job_worker_status_projection_ref_v1(
        valid_job_worker_status_projection_ref_fixture_v1()
    )
    assert validate_job_worker_public_status_release_gate_ref_v1(
        valid_job_worker_public_status_release_gate_ref_fixture_v1()
    )
    assert validate_job_worker_public_status_gate_v1(
        valid_job_worker_public_status_gate_fixture_v1()
    )
    assert validate_job_worker_public_status_boundary_set_v1(
        valid_job_worker_public_status_boundary_set_fixture_v1()
    )


def test_job_worker_public_status_fixtures_are_refs_only_and_false_gated() -> None:
    boundary = validate_job_worker_public_status_boundary_set_v1(
        valid_job_worker_public_status_boundary_set_fixture_v1()
    )
    assert boundary["surface_refs"]
    assert boundary["pipeline_statuses"]
    assert boundary["job_statuses"]
    assert boundary["worker_statuses"]
    assert boundary["cache_statuses"]
    assert boundary["backpressure_statuses"]
    assert boundary["retry_dlq_reviews"]
    assert boundary["status_manifests"]
    assert boundary["status_projections"]
    assert boundary["release_gates"]

    gate = boundary["gates"][0]
    assert gate["pipeline_runtime_allowed"] is False
    assert gate["job_runtime_allowed"] is False
    assert gate["worker_runtime_allowed"] is False
    assert gate["worker_pool_runtime_allowed"] is False
    assert gate["queue_runtime_allowed"] is False
    assert gate["scheduler_runtime_allowed"] is False
    assert gate["cache_runtime_allowed"] is False
    assert gate["backpressure_runtime_allowed"] is False
    assert gate["retry_executor_allowed"] is False
    assert gate["replay_executor_allowed"] is False
    assert gate["dlq_runtime_allowed"] is False
    assert gate["visibility_timeout_runtime_allowed"] is False
    assert gate["it_stream_runtime_allowed"] is False
    assert gate["sync_runtime_allowed"] is False
    assert gate["event_bus_allowed"] is False
    assert gate["message_queue_allowed"] is False
    assert gate["source_runtime_allowed"] is False
    assert gate["destination_runtime_allowed"] is False
    assert gate["connector_runtime_allowed"] is False
    assert gate["connector_execution_allowed"] is False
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
    assert gate["benchmark_runner_allowed"] is False
    assert gate["parsed_output_allowed"] is False
    assert gate["markdown_output_allowed"] is False
    assert gate["prerequisite_satisfied"] is False


def test_job_worker_public_status_fixtures_preserve_prerequisite_refs_only() -> None:
    surface = validate_job_worker_public_status_surface_ref_v1(
        valid_job_worker_public_status_surface_ref_fixture_v1()
    )
    assert surface["it_stream_public_sync_matrix_ref"] == "p6k_it_stream_public_sync1_matrix_ref"
    assert surface["it_stream_public_sync_qa_ref"] == "p6k_it_stream_public_sync_qa1_ref"
    assert (
        surface["source_destination_public_view_matrix_ref"]
        == "p6k_src_dest_public_view1_matrix_ref"
    )
    assert surface["source_destination_public_view_qa_ref"] == "p6k_src_dest_public_view_qa1_ref"
    assert surface["plat_public_contract_matrix1_ref"] == "p6k_plat_public_contract1_matrix_ref"
    assert surface["plat_public_contract_matrix2_ref"] == "p6k_plat_public_contract2_matrix_ref"
    assert surface["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert (
        surface["doc_runtime_orchestration_matrix_ref"]
        == "p6k_doc_runtime_orchestration1_matrix_ref"
    )
    assert surface["production_acceptance_matrix_ref"] == "p6k_production_acceptance1_matrix_ref"
