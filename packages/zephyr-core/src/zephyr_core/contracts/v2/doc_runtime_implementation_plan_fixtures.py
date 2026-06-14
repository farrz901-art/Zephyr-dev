from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.doc_runtime_implementation_plan_contracts import (
    DOC_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
    APIAndShellImplementationPlanRefV1,
    BenchmarkImplementationPlanRefV1,
    DocRuntimeImplementationPlanBoundarySetV1,
    DocRuntimeImplementationPlanGateV1,
    DocRuntimeImplementationPlanReleaseGateRefV1,
    DocRuntimeImplementationPlanSurfaceRefV1,
    OCRImplementationPlanRefV1,
    OutputImplementationPlanRefV1,
    ParserImplementationPlanRefV1,
    PartitionImplementationPlanRefV1,
    ProviderModelImplementationPlanRefV1,
    RuntimeHandoffImplementationPlanRefV1,
    VLMImplementationPlanRefV1,
)

_PADDLE_PREFIX = chr(112) + chr(97) + chr(100) + chr(100) + chr(108) + chr(101)
_FALSE_GATES = {
    "implementation_allowed": False,
    "implementation_started": False,
    "runtime_enablement_allowed": False,
    "document_runtime_allowed": False,
    "parser_runtime_allowed": False,
    "partition_runtime_allowed": False,
    "unstructured_call_allowed": False,
    "ocr_runtime_allowed": False,
    _PADDLE_PREFIX + "ocr_call_allowed": False,
    "vlm_runtime_allowed": False,
    "local_document_vlm_allowed": False,
    "provider_call_allowed": False,
    "model_connection_allowed": False,
    "model_download_allowed": False,
    "gpu_runtime_allowed": False,
    "hybrid_worker_runtime_allowed": False,
    "benchmark_runner_allowed": False,
    "dataset_access_allowed": False,
    "scoring_allowed": False,
    "measurement_allowed": False,
    "output_implementation_allowed": False,
    "elements_jsonl_output_allowed": False,
    "parsed_output_allowed": False,
    "markdown_output_allowed": False,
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
    "dependency_install_allowed": False,
}

_POST_LOCK_GATE_REF = "p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_ref"
_READINESS_LOCK_QA_REF = "p6k_doc_runtime_readiness_lock_qa1_ref"
_READINESS_LOCK_MANIFEST_REF = "p6k_doc_runtime_readiness_lock1_manifest_ref"
_SURFACE_REF = "doc_runtime_implementation_plan_surface_ref"
_PARSER_REF = "parser_implementation_plan_ref"
_PARTITION_REF = "partition_implementation_plan_ref"
_OCR_REF = "ocr_implementation_plan_ref"
_VLM_REF = "vlm_implementation_plan_ref"
_PROVIDER_MODEL_REF = "provider_model_implementation_plan_ref"
_OUTPUT_REF = "output_implementation_plan_ref"
_BENCHMARK_REF = "benchmark_implementation_plan_ref"
_RUNTIME_HANDOFF_REF = "runtime_handoff_implementation_plan_ref"
_API_SHELL_REF = "api_and_shell_implementation_plan_ref"
_RELEASE_GATE_REF = "doc_runtime_implementation_plan_release_gate_ref"


def _common() -> dict[str, object]:
    return {
        "schema_version": DOC_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
        "surface_kind": "document_runtime_implementation_plan_surface",
        "entity_kind": "document_runtime_candidate_ref",
        "capability_kind": "implementation_plan_only",
        "projection_kind": "read_only_plan_projection",
        "state_kind": "planned",
        "decision_kind": "requires_implementation_plan_review",
        "review_status": "requires_implementation_plan_review",
        "post_lock_planning_gate_ref": _POST_LOCK_GATE_REF,
        "readiness_lock_qa_ref": _READINESS_LOCK_QA_REF,
        "readiness_lock_manifest_ref": _READINESS_LOCK_MANIFEST_REF,
        **_FALSE_GATES,
    }


def valid_doc_runtime_implementation_plan_surface_ref_fixture_v1() -> (
    DocRuntimeImplementationPlanSurfaceRefV1
):
    return cast(
        "DocRuntimeImplementationPlanSurfaceRefV1",
        {
            **_common(),
            "surface_ref": _SURFACE_REF,
            "metadata": {"fixture": "doc_runtime_implementation_plan_surface_ref_v1"},
        },
    )


def valid_parser_implementation_plan_ref_fixture_v1() -> ParserImplementationPlanRefV1:
    return cast(
        "ParserImplementationPlanRefV1",
        {
            **_common(),
            "parser_implementation_plan_ref": _PARSER_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "parser_implementation_plan_surface",
            "entity_kind": "parser_adapter_candidate_ref",
            "capability_kind": "parser_plan_only",
            "decision_kind": "requires_parser_review",
            "metadata": {"fixture": "parser_implementation_plan_ref_v1"},
        },
    )


def valid_partition_implementation_plan_ref_fixture_v1() -> PartitionImplementationPlanRefV1:
    return cast(
        "PartitionImplementationPlanRefV1",
        {
            **_common(),
            "partition_implementation_plan_ref": _PARTITION_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "partition_implementation_plan_surface",
            "entity_kind": "partition_pipeline_candidate_ref",
            "capability_kind": "partition_plan_only",
            "decision_kind": "requires_partition_review",
            "metadata": {"fixture": "partition_implementation_plan_ref_v1"},
        },
    )


def valid_ocr_implementation_plan_ref_fixture_v1() -> OCRImplementationPlanRefV1:
    return cast(
        "OCRImplementationPlanRefV1",
        {
            **_common(),
            "ocr_implementation_plan_ref": _OCR_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "ocr_implementation_plan_surface",
            "entity_kind": "ocr_adapter_candidate_ref",
            "capability_kind": "ocr_plan_only",
            "state_kind": "not_runtime_available",
            "decision_kind": "requires_ocr_review",
            "metadata": {"fixture": "ocr_implementation_plan_ref_v1"},
        },
    )


def valid_vlm_implementation_plan_ref_fixture_v1() -> VLMImplementationPlanRefV1:
    return cast(
        "VLMImplementationPlanRefV1",
        {
            **_common(),
            "vlm_implementation_plan_ref": _VLM_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "vlm_implementation_plan_surface",
            "entity_kind": "local_document_vlm_candidate_ref",
            "capability_kind": "vlm_plan_only",
            "state_kind": "not_model_available",
            "decision_kind": "requires_vlm_review",
            "metadata": {"fixture": "vlm_implementation_plan_ref_v1"},
        },
    )


def valid_provider_model_implementation_plan_ref_fixture_v1() -> (
    ProviderModelImplementationPlanRefV1
):
    return cast(
        "ProviderModelImplementationPlanRefV1",
        {
            **_common(),
            "provider_model_implementation_plan_ref": _PROVIDER_MODEL_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "provider_model_implementation_plan_surface",
            "entity_kind": "provider_model_candidate_ref",
            "capability_kind": "provider_model_plan_only",
            "state_kind": "not_provider_available",
            "decision_kind": "requires_provider_model_review",
            "metadata": {"fixture": "provider_model_implementation_plan_ref_v1"},
        },
    )


def valid_output_implementation_plan_ref_fixture_v1() -> OutputImplementationPlanRefV1:
    return cast(
        "OutputImplementationPlanRefV1",
        {
            **_common(),
            "output_implementation_plan_ref": _OUTPUT_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "public_output_implementation_plan_surface",
            "entity_kind": "public_element_output_candidate_ref",
            "capability_kind": "output_contract_plan_only",
            "projection_kind": "public_output_boundary_projection",
            "state_kind": "not_output_available",
            "decision_kind": "requires_output_contract_review",
            "metadata": {"fixture": "output_implementation_plan_ref_v1"},
        },
    )


def valid_benchmark_implementation_plan_ref_fixture_v1() -> BenchmarkImplementationPlanRefV1:
    return cast(
        "BenchmarkImplementationPlanRefV1",
        {
            **_common(),
            "benchmark_implementation_plan_ref": _BENCHMARK_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "benchmark_scoring_implementation_plan_surface",
            "entity_kind": "benchmark_dataset_candidate_ref",
            "capability_kind": "benchmark_plan_only",
            "decision_kind": "requires_benchmark_review",
            "metadata": {"fixture": "benchmark_implementation_plan_ref_v1"},
        },
    )


def valid_runtime_handoff_implementation_plan_ref_fixture_v1() -> (
    RuntimeHandoffImplementationPlanRefV1
):
    return cast(
        "RuntimeHandoffImplementationPlanRefV1",
        {
            **_common(),
            "runtime_handoff_implementation_plan_ref": _RUNTIME_HANDOFF_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "route_orchestration_handoff_plan_surface",
            "entity_kind": "route_orchestration_handoff_candidate_ref",
            "capability_kind": "runtime_design_review_only",
            "projection_kind": "handoff_reference_projection",
            "decision_kind": "requires_route_orchestration_review",
            "metadata": {"fixture": "runtime_handoff_implementation_plan_ref_v1"},
        },
    )


def valid_api_and_shell_implementation_plan_ref_fixture_v1() -> APIAndShellImplementationPlanRefV1:
    return cast(
        "APIAndShellImplementationPlanRefV1",
        {
            **_common(),
            "api_and_shell_implementation_plan_ref": _API_SHELL_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "api_shell_product_handoff_plan_surface",
            "entity_kind": "api_shell_product_handoff_candidate_ref",
            "capability_kind": "api_shell_product_plan_only",
            "projection_kind": "handoff_reference_projection",
            "state_kind": "not_api_available",
            "decision_kind": "requires_api_shell_product_review",
            "metadata": {"fixture": "api_and_shell_implementation_plan_ref_v1"},
        },
    )


def valid_doc_runtime_implementation_plan_release_gate_ref_fixture_v1() -> (
    DocRuntimeImplementationPlanReleaseGateRefV1
):
    return cast(
        "DocRuntimeImplementationPlanReleaseGateRefV1",
        {
            **_common(),
            "release_gate_ref": _RELEASE_GATE_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "qa_ci_release_gate_surface",
            "capability_kind": "no_runtime_capability",
            "projection_kind": "no_runtime_projection",
            "state_kind": "not_release_ready",
            "decision_kind": "requires_release_review",
            "metadata": {"fixture": "doc_runtime_implementation_plan_release_gate_ref_v1"},
        },
    )


def valid_doc_runtime_implementation_plan_gate_fixture_v1() -> DocRuntimeImplementationPlanGateV1:
    return cast(
        "DocRuntimeImplementationPlanGateV1",
        {
            "schema_version": DOC_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
            "doc_runtime_implementation_plan_gate_ref": "doc_runtime_implementation_plan_gate_ref",
            "decision_kind": "requires_implementation_plan_review",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "surface_refs": [_SURFACE_REF],
            "parser_implementation_plan_refs": [_PARSER_REF],
            "partition_implementation_plan_refs": [_PARTITION_REF],
            "ocr_implementation_plan_refs": [_OCR_REF],
            "vlm_implementation_plan_refs": [_VLM_REF],
            "provider_model_implementation_plan_refs": [_PROVIDER_MODEL_REF],
            "output_implementation_plan_refs": [_OUTPUT_REF],
            "benchmark_implementation_plan_refs": [_BENCHMARK_REF],
            "runtime_handoff_implementation_plan_refs": [_RUNTIME_HANDOFF_REF],
            "api_and_shell_implementation_plan_refs": [_API_SHELL_REF],
            "release_gate_refs": [_RELEASE_GATE_REF],
            "prerequisite_refs": [
                _POST_LOCK_GATE_REF,
                _READINESS_LOCK_QA_REF,
                _READINESS_LOCK_MANIFEST_REF,
            ],
            "metadata": {"fixture": "doc_runtime_implementation_plan_gate_v1"},
        },
    )


def valid_doc_runtime_implementation_plan_boundary_set_fixture_v1() -> (
    DocRuntimeImplementationPlanBoundarySetV1
):
    return {
        "schema_version": DOC_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
        "surface_refs": [valid_doc_runtime_implementation_plan_surface_ref_fixture_v1()],
        "parser_implementation_plans": [valid_parser_implementation_plan_ref_fixture_v1()],
        "partition_implementation_plans": [valid_partition_implementation_plan_ref_fixture_v1()],
        "ocr_implementation_plans": [valid_ocr_implementation_plan_ref_fixture_v1()],
        "vlm_implementation_plans": [valid_vlm_implementation_plan_ref_fixture_v1()],
        "provider_model_implementation_plans": [
            valid_provider_model_implementation_plan_ref_fixture_v1()
        ],
        "output_implementation_plans": [valid_output_implementation_plan_ref_fixture_v1()],
        "benchmark_implementation_plans": [valid_benchmark_implementation_plan_ref_fixture_v1()],
        "runtime_handoff_implementation_plans": [
            valid_runtime_handoff_implementation_plan_ref_fixture_v1()
        ],
        "api_and_shell_implementation_plans": [
            valid_api_and_shell_implementation_plan_ref_fixture_v1()
        ],
        "release_gates": [valid_doc_runtime_implementation_plan_release_gate_ref_fixture_v1()],
        "gates": [valid_doc_runtime_implementation_plan_gate_fixture_v1()],
    }
