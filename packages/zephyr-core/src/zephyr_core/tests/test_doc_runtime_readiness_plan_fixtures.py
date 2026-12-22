from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import cast

import pytest

from zephyr_core.contracts.v2.doc_runtime_readiness_plan_contracts import (
    validate_doc_orchestration_readiness_handoff_ref_v1,
    validate_doc_runtime_readiness_boundary_set_v1,
    validate_doc_runtime_readiness_gate_v1,
    validate_doc_runtime_readiness_release_gate_ref_v1,
    validate_doc_runtime_readiness_surface_ref_v1,
    validate_it_stream_sync_readiness_handoff_ref_v1,
    validate_job_worker_status_readiness_handoff_ref_v1,
    validate_ocr_readiness_review_ref_v1,
    validate_parser_readiness_review_ref_v1,
    validate_partition_readiness_review_ref_v1,
    validate_provider_model_readiness_review_ref_v1,
    validate_public_output_readiness_review_ref_v1,
    validate_route_capability_readiness_handoff_ref_v1,
    validate_source_destination_readiness_handoff_ref_v1,
    validate_vlm_readiness_review_ref_v1,
)
from zephyr_core.contracts.v2.doc_runtime_readiness_plan_fixtures import (
    valid_doc_orchestration_readiness_handoff_ref_fixture_v1,
    valid_doc_runtime_readiness_boundary_set_fixture_v1,
    valid_doc_runtime_readiness_gate_fixture_v1,
    valid_doc_runtime_readiness_release_gate_ref_fixture_v1,
    valid_doc_runtime_readiness_surface_ref_fixture_v1,
    valid_it_stream_sync_readiness_handoff_ref_fixture_v1,
    valid_job_worker_status_readiness_handoff_ref_fixture_v1,
    valid_ocr_readiness_review_ref_fixture_v1,
    valid_parser_readiness_review_ref_fixture_v1,
    valid_partition_readiness_review_ref_fixture_v1,
    valid_provider_model_readiness_review_ref_fixture_v1,
    valid_public_output_readiness_review_ref_fixture_v1,
    valid_route_capability_readiness_handoff_ref_fixture_v1,
    valid_source_destination_readiness_handoff_ref_fixture_v1,
    valid_vlm_readiness_review_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_FIELDS = {
    "document_runtime_allowed",
    "parser_runtime_allowed",
    "partition_runtime_allowed",
    "unstructured_call_allowed",
    "ocr_runtime_allowed",
    "paddleocr_call_allowed",
    "vlm_runtime_allowed",
    "local_document_vlm_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "hybrid_worker_runtime_allowed",
    "route_runtime_allowed",
    "orchestration_runtime_allowed",
    "production_acceptance_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "worker_pool_runtime_allowed",
    "queue_runtime_allowed",
    "scheduler_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
    "sync_runtime_allowed",
    "event_bus_allowed",
    "message_queue_allowed",
    "stream_processor_allowed",
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "connector_runtime_allowed",
    "connector_execution_allowed",
    "source_ingestion_allowed",
    "destination_write_allowed",
    "plat_shell_runtime_allowed",
    "public_api_runtime_allowed",
    "http_route_allowed",
    "graphql_route_allowed",
    "web_ui_allowed",
    "dashboard_allowed",
    "account_runtime_allowed",
    "tenant_runtime_allowed",
    "billing_runtime_allowed",
    "commercial_runtime_allowed",
    "auth_runtime_allowed",
    "credential_access_allowed",
    "benchmark_runner_allowed",
    "dataset_access_allowed",
    "scoring_allowed",
    "measurement_allowed",
    "dependency_install_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
}
_FORBIDDEN_FIXTURE_FIELDS = {
    "document_runtime_payload",
    "parser_runtime_payload",
    "partition_runtime_payload",
    "unstructured_payload",
    "unstructured_response",
    "ocr_runtime_payload",
    "paddleocr_payload",
    "layout_payload",
    "vlm_runtime_payload",
    "local_document_vlm_payload",
    "provider_request",
    "provider_response",
    "model_input",
    "model_output",
    "model_weights",
    "model_checkpoint",
    "gpu_payload",
    "source_document_payload",
    "destination_artifact_payload",
    "parsed_document_output",
    "elements_jsonl_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "credential",
    "api_key",
    "token",
    "secret",
    "endpoint_url",
    "download_url",
    "clone_url",
    "file_path",
    "local_path",
    "payload",
    "body",
    "data",
    "request",
    "response",
}


def _walk(value: object) -> list[object]:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        return list(mapping.keys()) + list(mapping.values())
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return list(cast("Sequence[object]", value))
    return []


def _assert_no_forbidden_material(value: object) -> None:
    pending: list[object] = [value]
    while pending:
        current = pending.pop()
        if isinstance(current, str):
            assert "://" not in current
            assert "\\" not in current
        if isinstance(current, Mapping):
            mapping = cast("Mapping[object, object]", current)
            assert not (_FORBIDDEN_FIXTURE_FIELDS & {str(key) for key in mapping})
        pending.extend(_walk(cast("object", current)))


def test_doc_runtime_readiness_fixture_refs_validate() -> None:
    validate_doc_runtime_readiness_surface_ref_v1(
        valid_doc_runtime_readiness_surface_ref_fixture_v1()
    )
    validate_parser_readiness_review_ref_v1(valid_parser_readiness_review_ref_fixture_v1())
    validate_partition_readiness_review_ref_v1(valid_partition_readiness_review_ref_fixture_v1())
    validate_ocr_readiness_review_ref_v1(valid_ocr_readiness_review_ref_fixture_v1())
    validate_vlm_readiness_review_ref_v1(valid_vlm_readiness_review_ref_fixture_v1())
    validate_provider_model_readiness_review_ref_v1(
        valid_provider_model_readiness_review_ref_fixture_v1()
    )
    validate_route_capability_readiness_handoff_ref_v1(
        valid_route_capability_readiness_handoff_ref_fixture_v1()
    )
    validate_doc_orchestration_readiness_handoff_ref_v1(
        valid_doc_orchestration_readiness_handoff_ref_fixture_v1()
    )
    validate_job_worker_status_readiness_handoff_ref_v1(
        valid_job_worker_status_readiness_handoff_ref_fixture_v1()
    )
    validate_source_destination_readiness_handoff_ref_v1(
        valid_source_destination_readiness_handoff_ref_fixture_v1()
    )
    validate_it_stream_sync_readiness_handoff_ref_v1(
        valid_it_stream_sync_readiness_handoff_ref_fixture_v1()
    )
    validate_public_output_readiness_review_ref_v1(
        valid_public_output_readiness_review_ref_fixture_v1()
    )
    validate_doc_runtime_readiness_release_gate_ref_v1(
        valid_doc_runtime_readiness_release_gate_ref_fixture_v1()
    )
    validate_doc_runtime_readiness_gate_v1(valid_doc_runtime_readiness_gate_fixture_v1())
    validate_doc_runtime_readiness_boundary_set_v1(
        valid_doc_runtime_readiness_boundary_set_fixture_v1()
    )


def test_doc_runtime_readiness_fixture_gates_are_false_only() -> None:
    gate = valid_doc_runtime_readiness_gate_fixture_v1()
    gate_mapping = cast("Mapping[str, object]", gate)
    for field in _FALSE_ONLY_FIELDS:
        assert gate_mapping[field] is False
    assert gate["prerequisite_satisfied"] is False


def test_doc_runtime_readiness_fixtures_are_refs_only_and_material_free() -> None:
    boundary = valid_doc_runtime_readiness_boundary_set_fixture_v1()
    _assert_no_forbidden_material(boundary)
    gate = valid_doc_runtime_readiness_gate_fixture_v1()
    assert set(gate["prerequisite_refs"]) == {
        "p6k_job_worker_public_status_qa1_ref",
        "p6k_doc_runtime_orchestration_qa1_ref",
        "p6k_production_acceptance_qa1_ref",
        "p6k_it_stream_public_sync_qa1_ref",
        "p6k_src_dest_public_view_qa1_ref",
    }
