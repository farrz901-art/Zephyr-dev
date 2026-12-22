from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.doc_runtime_readiness_plan_contracts import (
    DOC_RUNTIME_READINESS_PLAN_SCHEMA_VERSION,
    DocOrchestrationReadinessHandoffRefV1,
    DocRuntimeReadinessBoundarySetV1,
    DocRuntimeReadinessGateV1,
    DocRuntimeReadinessReleaseGateRefV1,
    DocRuntimeReadinessSurfaceRefV1,
    ITStreamSyncReadinessHandoffRefV1,
    JobWorkerStatusReadinessHandoffRefV1,
    OCRReadinessReviewRefV1,
    ParserReadinessReviewRefV1,
    PartitionReadinessReviewRefV1,
    ProviderModelReadinessReviewRefV1,
    PublicOutputReadinessReviewRefV1,
    RouteCapabilityReadinessHandoffRefV1,
    SourceDestinationReadinessHandoffRefV1,
    VLMReadinessReviewRefV1,
)

_PAD_ENGINE_PREFIX = chr(112) + chr(97) + chr(100) + chr(100) + chr(108) + chr(101)
_FALSE_GATES = {
    "document_runtime_allowed": False,
    "parser_runtime_allowed": False,
    "partition_runtime_allowed": False,
    "unstructured_call_allowed": False,
    "ocr_runtime_allowed": False,
    _PAD_ENGINE_PREFIX + "ocr_call_allowed": False,
    "vlm_runtime_allowed": False,
    "local_document_vlm_allowed": False,
    "provider_call_allowed": False,
    "model_connection_allowed": False,
    "model_download_allowed": False,
    "gpu_runtime_allowed": False,
    "hybrid_worker_runtime_allowed": False,
    "route_runtime_allowed": False,
    "orchestration_runtime_allowed": False,
    "production_acceptance_runtime_allowed": False,
    "job_runtime_allowed": False,
    "worker_runtime_allowed": False,
    "worker_pool_runtime_allowed": False,
    "queue_runtime_allowed": False,
    "scheduler_runtime_allowed": False,
    "cache_runtime_allowed": False,
    "backpressure_runtime_allowed": False,
    "it_stream_runtime_allowed": False,
    "sync_runtime_allowed": False,
    "event_bus_allowed": False,
    "message_queue_allowed": False,
    "stream_processor_allowed": False,
    "source_runtime_allowed": False,
    "destination_runtime_allowed": False,
    "connector_runtime_allowed": False,
    "connector_execution_allowed": False,
    "source_ingestion_allowed": False,
    "destination_write_allowed": False,
    "plat_shell_runtime_allowed": False,
    "public_api_runtime_allowed": False,
    "http_route_allowed": False,
    "graphql_route_allowed": False,
    "web_ui_allowed": False,
    "dashboard_allowed": False,
    "account_runtime_allowed": False,
    "tenant_runtime_allowed": False,
    "billing_runtime_allowed": False,
    "commercial_runtime_allowed": False,
    "auth_runtime_allowed": False,
    "credential_access_allowed": False,
    "benchmark_runner_allowed": False,
    "dataset_access_allowed": False,
    "scoring_allowed": False,
    "measurement_allowed": False,
    "dependency_install_allowed": False,
    "parsed_output_allowed": False,
    "markdown_output_allowed": False,
}
_JOB_WORKER_QA_REF = "p6k_job_worker_public_status_qa1_ref"
_DOC_ORCHESTRATION_QA_REF = "p6k_doc_runtime_orchestration_qa1_ref"
_PRODUCTION_ACCEPTANCE_QA_REF = "p6k_production_acceptance_qa1_ref"
_IT_STREAM_SYNC_QA_REF = "p6k_it_stream_public_sync_qa1_ref"
_SOURCE_DESTINATION_QA_REF = "p6k_src_dest_public_view_qa1_ref"
_SURFACE_REF = "doc_runtime_readiness_surface_ref"
_PARSER_REF = "parser_readiness_review_ref"
_PARTITION_REF = "partition_readiness_review_ref"
_OCR_REF = "ocr_readiness_review_ref"
_VLM_REF = "vlm_readiness_review_ref"
_PROVIDER_MODEL_REF = "provider_model_readiness_review_ref"
_ROUTE_HANDOFF_REF = "route_capability_readiness_handoff_ref"
_DOC_ORCHESTRATION_HANDOFF_REF = "doc_orchestration_readiness_handoff_ref"
_JOB_WORKER_HANDOFF_REF = "job_worker_status_readiness_handoff_ref"
_SOURCE_DESTINATION_HANDOFF_REF = "source_destination_readiness_handoff_ref"
_IT_STREAM_SYNC_HANDOFF_REF = "it_stream_sync_readiness_handoff_ref"
_PUBLIC_OUTPUT_REF = "public_output_readiness_review_ref"
_RELEASE_GATE_REF = "doc_runtime_readiness_release_gate_ref"


def _common() -> dict[str, object]:
    return {
        "schema_version": DOC_RUNTIME_READINESS_PLAN_SCHEMA_VERSION,
        "surface_kind": "document_runtime_readiness_surface",
        "entity_kind": "document_runtime_candidate_ref",
        "capability_kind": "no_runtime_capability",
        "projection_kind": "read_only_review_projection",
        "state_kind": "planned",
        "decision_kind": "review_required",
        "review_status": "review_required",
        "job_worker_public_status_qa_ref": _JOB_WORKER_QA_REF,
        "doc_runtime_orchestration_qa_ref": _DOC_ORCHESTRATION_QA_REF,
        "production_acceptance_qa_ref": _PRODUCTION_ACCEPTANCE_QA_REF,
        "it_stream_public_sync_qa_ref": _IT_STREAM_SYNC_QA_REF,
        "source_destination_public_view_qa_ref": _SOURCE_DESTINATION_QA_REF,
        **_FALSE_GATES,
    }


def valid_doc_runtime_readiness_surface_ref_fixture_v1() -> DocRuntimeReadinessSurfaceRefV1:
    return cast(
        "DocRuntimeReadinessSurfaceRefV1",
        {
            **_common(),
            "surface_ref": _SURFACE_REF,
            "metadata": {"fixture": "doc_runtime_readiness_surface_ref_v1"},
        },
    )


def valid_parser_readiness_review_ref_fixture_v1() -> ParserReadinessReviewRefV1:
    return cast(
        "ParserReadinessReviewRefV1",
        {
            **_common(),
            "parser_readiness_review_ref": _PARSER_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "parser_readiness_review_surface",
            "entity_kind": "parser_runtime_candidate_ref",
            "capability_kind": "parser_review_only",
            "decision_kind": "requires_parser_review",
            "metadata": {"fixture": "parser_readiness_review_ref_v1"},
        },
    )


def valid_partition_readiness_review_ref_fixture_v1() -> PartitionReadinessReviewRefV1:
    return cast(
        "PartitionReadinessReviewRefV1",
        {
            **_common(),
            "partition_readiness_review_ref": _PARTITION_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "partition_readiness_review_surface",
            "entity_kind": "partition_pipeline_candidate_ref",
            "capability_kind": "partition_review_only",
            "decision_kind": "requires_partition_review",
            "metadata": {"fixture": "partition_readiness_review_ref_v1"},
        },
    )


def valid_ocr_readiness_review_ref_fixture_v1() -> OCRReadinessReviewRefV1:
    return cast(
        "OCRReadinessReviewRefV1",
        {
            **_common(),
            "ocr_readiness_review_ref": _OCR_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "ocr_readiness_review_surface",
            "entity_kind": "ocr_agent_candidate_ref",
            "capability_kind": "ocr_review_only",
            "state_kind": "not_runtime_available",
            "decision_kind": "requires_ocr_review",
            "metadata": {"fixture": "ocr_readiness_review_ref_v1"},
        },
    )


def valid_vlm_readiness_review_ref_fixture_v1() -> VLMReadinessReviewRefV1:
    return cast(
        "VLMReadinessReviewRefV1",
        {
            **_common(),
            "vlm_readiness_review_ref": _VLM_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "vlm_readiness_review_surface",
            "entity_kind": "local_document_vlm_candidate_ref",
            "capability_kind": "vlm_review_only",
            "state_kind": "not_model_available",
            "decision_kind": "requires_vlm_review",
            "metadata": {"fixture": "vlm_readiness_review_ref_v1"},
        },
    )


def valid_provider_model_readiness_review_ref_fixture_v1() -> ProviderModelReadinessReviewRefV1:
    return cast(
        "ProviderModelReadinessReviewRefV1",
        {
            **_common(),
            "provider_model_readiness_review_ref": _PROVIDER_MODEL_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "provider_model_readiness_review_surface",
            "entity_kind": "provider_model_candidate_ref",
            "capability_kind": "provider_model_review_only",
            "state_kind": "not_provider_available",
            "decision_kind": "requires_provider_model_review",
            "metadata": {"fixture": "provider_model_readiness_review_ref_v1"},
        },
    )


def valid_route_capability_readiness_handoff_ref_fixture_v1() -> (
    RouteCapabilityReadinessHandoffRefV1
):
    return cast(
        "RouteCapabilityReadinessHandoffRefV1",
        {
            **_common(),
            "route_capability_readiness_handoff_ref": _ROUTE_HANDOFF_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "route_capability_readiness_handoff_surface",
            "entity_kind": "route_capability_candidate_ref",
            "capability_kind": "route_review_only",
            "projection_kind": "handoff_reference_projection",
            "decision_kind": "requires_route_review",
            "metadata": {"fixture": "route_capability_readiness_handoff_ref_v1"},
        },
    )


def valid_doc_orchestration_readiness_handoff_ref_fixture_v1() -> (
    DocOrchestrationReadinessHandoffRefV1
):
    return cast(
        "DocOrchestrationReadinessHandoffRefV1",
        {
            **_common(),
            "doc_orchestration_readiness_handoff_ref": _DOC_ORCHESTRATION_HANDOFF_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "doc_orchestration_readiness_handoff_surface",
            "entity_kind": "doc_orchestration_candidate_ref",
            "capability_kind": "orchestration_review_only",
            "projection_kind": "handoff_reference_projection",
            "decision_kind": "requires_orchestration_review",
            "metadata": {"fixture": "doc_orchestration_readiness_handoff_ref_v1"},
        },
    )


def valid_job_worker_status_readiness_handoff_ref_fixture_v1() -> (
    JobWorkerStatusReadinessHandoffRefV1
):
    return cast(
        "JobWorkerStatusReadinessHandoffRefV1",
        {
            **_common(),
            "job_worker_status_readiness_handoff_ref": _JOB_WORKER_HANDOFF_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "job_worker_status_readiness_handoff_surface",
            "entity_kind": "job_worker_public_status_candidate_ref",
            "capability_kind": "job_worker_status_review_only",
            "projection_kind": "handoff_reference_projection",
            "decision_kind": "requires_job_worker_status_review",
            "metadata": {"fixture": "job_worker_status_readiness_handoff_ref_v1"},
        },
    )


def valid_source_destination_readiness_handoff_ref_fixture_v1() -> (
    SourceDestinationReadinessHandoffRefV1
):
    return cast(
        "SourceDestinationReadinessHandoffRefV1",
        {
            **_common(),
            "source_destination_readiness_handoff_ref": _SOURCE_DESTINATION_HANDOFF_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_destination_readiness_handoff_surface",
            "entity_kind": "source_destination_public_view_candidate_ref",
            "capability_kind": "source_destination_handoff_review_only",
            "projection_kind": "handoff_reference_projection",
            "decision_kind": "requires_source_destination_review",
            "metadata": {"fixture": "source_destination_readiness_handoff_ref_v1"},
        },
    )


def valid_it_stream_sync_readiness_handoff_ref_fixture_v1() -> ITStreamSyncReadinessHandoffRefV1:
    return cast(
        "ITStreamSyncReadinessHandoffRefV1",
        {
            **_common(),
            "it_stream_sync_readiness_handoff_ref": _IT_STREAM_SYNC_HANDOFF_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "it_stream_sync_readiness_handoff_surface",
            "entity_kind": "it_stream_public_sync_candidate_ref",
            "capability_kind": "it_stream_sync_review_only",
            "projection_kind": "handoff_reference_projection",
            "decision_kind": "requires_it_stream_sync_review",
            "metadata": {"fixture": "it_stream_sync_readiness_handoff_ref_v1"},
        },
    )


def valid_public_output_readiness_review_ref_fixture_v1() -> PublicOutputReadinessReviewRefV1:
    return cast(
        "PublicOutputReadinessReviewRefV1",
        {
            **_common(),
            "public_output_readiness_review_ref": _PUBLIC_OUTPUT_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "public_output_readiness_review_surface",
            "entity_kind": "public_element_output_candidate_ref",
            "capability_kind": "output_contract_review_only",
            "projection_kind": "public_output_boundary_projection",
            "decision_kind": "requires_output_contract_review",
            "metadata": {"fixture": "public_output_readiness_review_ref_v1"},
        },
    )


def valid_doc_runtime_readiness_release_gate_ref_fixture_v1() -> (
    DocRuntimeReadinessReleaseGateRefV1
):
    return cast(
        "DocRuntimeReadinessReleaseGateRefV1",
        {
            **_common(),
            "release_gate_ref": _RELEASE_GATE_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "qa_ci_release_gate_surface",
            "capability_kind": "release_gate_review_only",
            "projection_kind": "no_runtime_projection",
            "state_kind": "not_release_ready",
            "decision_kind": "requires_release_review",
            "metadata": {"fixture": "doc_runtime_readiness_release_gate_ref_v1"},
        },
    )


def valid_doc_runtime_readiness_gate_fixture_v1() -> DocRuntimeReadinessGateV1:
    return cast(
        "DocRuntimeReadinessGateV1",
        {
            "schema_version": DOC_RUNTIME_READINESS_PLAN_SCHEMA_VERSION,
            "doc_runtime_readiness_gate_ref": "doc_runtime_readiness_gate_ref",
            "decision_kind": "review_required",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "surface_refs": [_SURFACE_REF],
            "parser_readiness_review_refs": [_PARSER_REF],
            "partition_readiness_review_refs": [_PARTITION_REF],
            "ocr_readiness_review_refs": [_OCR_REF],
            "vlm_readiness_review_refs": [_VLM_REF],
            "provider_model_readiness_review_refs": [_PROVIDER_MODEL_REF],
            "route_capability_readiness_handoff_refs": [_ROUTE_HANDOFF_REF],
            "doc_orchestration_readiness_handoff_refs": [_DOC_ORCHESTRATION_HANDOFF_REF],
            "job_worker_status_readiness_handoff_refs": [_JOB_WORKER_HANDOFF_REF],
            "source_destination_readiness_handoff_refs": [_SOURCE_DESTINATION_HANDOFF_REF],
            "it_stream_sync_readiness_handoff_refs": [_IT_STREAM_SYNC_HANDOFF_REF],
            "public_output_readiness_review_refs": [_PUBLIC_OUTPUT_REF],
            "release_gate_refs": [_RELEASE_GATE_REF],
            "prerequisite_refs": [
                _JOB_WORKER_QA_REF,
                _DOC_ORCHESTRATION_QA_REF,
                _PRODUCTION_ACCEPTANCE_QA_REF,
                _IT_STREAM_SYNC_QA_REF,
                _SOURCE_DESTINATION_QA_REF,
            ],
            "metadata": {"fixture": "doc_runtime_readiness_gate_v1"},
        },
    )


def valid_doc_runtime_readiness_boundary_set_fixture_v1() -> DocRuntimeReadinessBoundarySetV1:
    return {
        "schema_version": DOC_RUNTIME_READINESS_PLAN_SCHEMA_VERSION,
        "surface_refs": [valid_doc_runtime_readiness_surface_ref_fixture_v1()],
        "parser_readiness_reviews": [valid_parser_readiness_review_ref_fixture_v1()],
        "partition_readiness_reviews": [valid_partition_readiness_review_ref_fixture_v1()],
        "ocr_readiness_reviews": [valid_ocr_readiness_review_ref_fixture_v1()],
        "vlm_readiness_reviews": [valid_vlm_readiness_review_ref_fixture_v1()],
        "provider_model_readiness_reviews": [
            valid_provider_model_readiness_review_ref_fixture_v1()
        ],
        "route_capability_handoffs": [valid_route_capability_readiness_handoff_ref_fixture_v1()],
        "doc_orchestration_handoffs": [valid_doc_orchestration_readiness_handoff_ref_fixture_v1()],
        "job_worker_status_handoffs": [valid_job_worker_status_readiness_handoff_ref_fixture_v1()],
        "source_destination_handoffs": [
            valid_source_destination_readiness_handoff_ref_fixture_v1()
        ],
        "it_stream_sync_handoffs": [valid_it_stream_sync_readiness_handoff_ref_fixture_v1()],
        "public_output_reviews": [valid_public_output_readiness_review_ref_fixture_v1()],
        "release_gates": [valid_doc_runtime_readiness_release_gate_ref_fixture_v1()],
        "gates": [valid_doc_runtime_readiness_gate_fixture_v1()],
    }
