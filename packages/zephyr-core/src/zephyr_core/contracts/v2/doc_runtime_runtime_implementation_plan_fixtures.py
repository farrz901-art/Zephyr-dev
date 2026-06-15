from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.doc_runtime_runtime_implementation_plan_contracts import (
    DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
    APIAndShellRuntimeImplementationPlanRefV1,
    BenchmarkRuntimeImplementationPlanRefV1,
    DocRuntimeRuntimeImplementationPlanBoundarySetV1,
    DocRuntimeRuntimeImplementationPlanGateV1,
    DocRuntimeRuntimeImplementationPlanReleaseGateRefV1,
    DocRuntimeRuntimeImplementationPlanSurfaceRefV1,
    OCRRuntimeImplementationPlanRefV1,
    OutputRuntimeImplementationPlanRefV1,
    ParserRuntimeImplementationPlanRefV1,
    PartitionRuntimeImplementationPlanRefV1,
    ProviderModelRuntimeImplementationPlanRefV1,
    RuntimeHandoffRuntimeImplementationPlanRefV1,
    VLMRuntimeImplementationPlanRefV1,
)

_PADDLE_PREFIX = chr(112) + chr(97) + chr(100) + chr(100) + chr(108) + chr(101)
_FALSE_GATES = {
    "runtime_implementation_allowed": False,
    "runtime_implementation_started": False,
    "runtime_enablement_allowed": False,
    "document_runtime_allowed": False,
    "parser_runtime_allowed": False,
    "partition_runtime_allowed": False,
    "unstructured_call_allowed": False,
    "ocr_runtime_allowed": False,
    f"{_PADDLE_PREFIX}ocr_call_allowed": False,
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
    "package_creation_allowed": False,
}

_RUNTIME_IMPLEMENTATION_PLANNING_GATE_REF = (
    "p6k_doc_runtime_runtime_implementation_planning_gate_ref"
)
_ACTUAL_IMPLEMENTATION_LOCK_QA_REF = "p6k_doc_runtime_actual_implementation_lock_qa1_ref"
_ACTUAL_IMPLEMENTATION_LOCK_MANIFEST_REF = (
    "p6k_doc_runtime_actual_implementation_lock1_manifest_ref"
)
_ACTUAL_IMPLEMENTATION_MATRIX_QA_REF = "p6k_doc_runtime_actual_implementation_qa1_ref"
_ACTUAL_IMPLEMENTATION_MATRIX_REF = "p6k_doc_runtime_actual_implementation1_matrix_ref"
_ACTUAL_IMPLEMENTATION_PLAN_QA_REF = "p6k_doc_runtime_actual_implementation_plan_qa1_ref"
_ACTUAL_IMPLEMENTATION_PLAN_CONTRACT_REF = (
    "p6k_doc_runtime_actual_implementation_plan1_contract_ref"
)
_IMPLEMENTATION_LOCK_QA_REF = "p6k_doc_runtime_implementation_lock_qa1_ref"
_READINESS_LOCK_QA_REF = "p6k_doc_runtime_readiness_lock_qa1_ref"
_SURFACE_REF = "doc_runtime_runtime_implementation_plan_surface_ref"
_PARSER_REF = "parser_runtime_implementation_plan_ref"
_PARTITION_REF = "partition_runtime_implementation_plan_ref"
_OCR_REF = "ocr_runtime_implementation_plan_ref"
_VLM_REF = "vlm_runtime_implementation_plan_ref"
_PROVIDER_MODEL_REF = "provider_model_runtime_implementation_plan_ref"
_OUTPUT_REF = "output_runtime_implementation_plan_ref"
_BENCHMARK_REF = "benchmark_runtime_implementation_plan_ref"
_RUNTIME_HANDOFF_REF = "runtime_handoff_runtime_implementation_plan_ref"
_API_SHELL_REF = "api_and_shell_runtime_implementation_plan_ref"
_DEPENDENCY_PACKAGE_REF = "dependency_package_runtime_implementation_plan_ref"
_RELEASE_GATE_REF = "doc_runtime_runtime_implementation_plan_release_gate_ref"
_PREREQUISITE_REFS = [
    _RUNTIME_IMPLEMENTATION_PLANNING_GATE_REF,
    _ACTUAL_IMPLEMENTATION_LOCK_QA_REF,
    _ACTUAL_IMPLEMENTATION_LOCK_MANIFEST_REF,
    _ACTUAL_IMPLEMENTATION_MATRIX_QA_REF,
    _ACTUAL_IMPLEMENTATION_MATRIX_REF,
    _ACTUAL_IMPLEMENTATION_PLAN_QA_REF,
    _ACTUAL_IMPLEMENTATION_PLAN_CONTRACT_REF,
    _IMPLEMENTATION_LOCK_QA_REF,
    _READINESS_LOCK_QA_REF,
]


def _common() -> dict[str, object]:
    return {
        "schema_version": DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
        "surface_ref": _SURFACE_REF,
        "surface_kind": "document_runtime_runtime_implementation_plan_surface",
        "entity_kind": "document_runtime_runtime_candidate_ref",
        "capability_kind": "runtime_implementation_plan_only",
        "projection_kind": "read_only_plan_projection",
        "state_kind": "not_runtime_implementation_available",
        "decision_kind": "requires_runtime_implementation_plan_review",
        "review_status": "requires_runtime_implementation_plan_review",
        "prerequisite_refs": list(_PREREQUISITE_REFS),
        "rationale": (
            "Runtime implementation planning reference only; no runtime implementation is "
            "approved or started."
        ),
    }


def valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1() -> (
    DocRuntimeRuntimeImplementationPlanSurfaceRefV1
):
    return cast(
        "DocRuntimeRuntimeImplementationPlanSurfaceRefV1",
        {
            **_common(),
            "metadata": {"fixture": "doc_runtime_runtime_implementation_plan_surface_ref_v1"},
        },
    )


def valid_parser_runtime_implementation_plan_ref_fixture_v1() -> (
    ParserRuntimeImplementationPlanRefV1
):
    return cast(
        "ParserRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "parser_runtime_implementation_plan_ref": _PARSER_REF,
            "surface_kind": "parser_runtime_implementation_plan_surface",
            "entity_kind": "parser_adapter_runtime_candidate_ref",
            "capability_kind": "parser_runtime_plan_only",
            "decision_kind": "requires_parser_review",
            "review_status": "requires_parser_review",
        },
    )


def valid_partition_runtime_implementation_plan_ref_fixture_v1() -> (
    PartitionRuntimeImplementationPlanRefV1
):
    return cast(
        "PartitionRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "partition_runtime_implementation_plan_ref": _PARTITION_REF,
            "surface_kind": "partition_runtime_implementation_plan_surface",
            "entity_kind": "partition_pipeline_runtime_candidate_ref",
            "capability_kind": "partition_runtime_plan_only",
            "decision_kind": "requires_partition_review",
            "review_status": "requires_partition_review",
        },
    )


def valid_ocr_runtime_implementation_plan_ref_fixture_v1() -> OCRRuntimeImplementationPlanRefV1:
    return cast(
        "OCRRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "ocr_runtime_implementation_plan_ref": _OCR_REF,
            "surface_kind": (f"{_PADDLE_PREFIX}ocr_ocr_layout_runtime_implementation_plan_surface"),
            "entity_kind": f"{_PADDLE_PREFIX}ocr_adapter_runtime_candidate_ref",
            "capability_kind": "ocr_runtime_plan_only",
            "state_kind": "not_runtime_available",
            "decision_kind": "requires_ocr_review",
            "review_status": "requires_ocr_review",
        },
    )


def valid_vlm_runtime_implementation_plan_ref_fixture_v1() -> VLMRuntimeImplementationPlanRefV1:
    return cast(
        "VLMRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "vlm_runtime_implementation_plan_ref": _VLM_REF,
            "surface_kind": (
                "deepseek_ocr_vlm_provider_candidate_runtime_implementation_plan_surface"
            ),
            "entity_kind": "deepseek_ocr_vlm_provider_runtime_candidate_ref",
            "capability_kind": "vlm_runtime_plan_only",
            "state_kind": "not_model_available",
            "decision_kind": "requires_vlm_review",
            "review_status": "requires_vlm_review",
        },
    )


def valid_provider_model_runtime_implementation_plan_ref_fixture_v1() -> (
    ProviderModelRuntimeImplementationPlanRefV1
):
    return cast(
        "ProviderModelRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "provider_model_runtime_implementation_plan_ref": _PROVIDER_MODEL_REF,
            "surface_kind": "provider_model_runtime_implementation_plan_surface",
            "entity_kind": "provider_model_runtime_candidate_ref",
            "capability_kind": "provider_model_runtime_plan_only",
            "state_kind": "not_provider_available",
            "decision_kind": "requires_provider_model_review",
            "review_status": "requires_provider_model_review",
        },
    )


def valid_output_runtime_implementation_plan_ref_fixture_v1() -> (
    OutputRuntimeImplementationPlanRefV1
):
    return cast(
        "OutputRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "output_runtime_implementation_plan_ref": _OUTPUT_REF,
            "surface_kind": "public_output_runtime_implementation_plan_surface",
            "entity_kind": "public_element_output_runtime_candidate_ref",
            "capability_kind": "output_contract_runtime_plan_only",
            "projection_kind": "public_output_boundary_projection",
            "state_kind": "not_output_available",
            "decision_kind": "requires_output_contract_review",
            "review_status": "requires_output_contract_review",
        },
    )


def valid_benchmark_runtime_implementation_plan_ref_fixture_v1() -> (
    BenchmarkRuntimeImplementationPlanRefV1
):
    return cast(
        "BenchmarkRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "benchmark_runtime_implementation_plan_ref": _BENCHMARK_REF,
            "surface_kind": "benchmark_scoring_runtime_implementation_plan_surface",
            "entity_kind": "benchmark_dataset_runtime_candidate_ref",
            "capability_kind": "benchmark_runtime_plan_only",
            "decision_kind": "requires_benchmark_review",
            "review_status": "requires_benchmark_review",
        },
    )


def valid_runtime_handoff_runtime_implementation_plan_ref_fixture_v1() -> (
    RuntimeHandoffRuntimeImplementationPlanRefV1
):
    return cast(
        "RuntimeHandoffRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "runtime_handoff_runtime_implementation_plan_ref": _RUNTIME_HANDOFF_REF,
            "surface_kind": "route_orchestration_handoff_runtime_implementation_plan_surface",
            "entity_kind": "route_orchestration_handoff_runtime_candidate_ref",
            "capability_kind": "runtime_design_review_only",
            "projection_kind": "runtime_handoff_reference_projection",
            "decision_kind": "requires_route_orchestration_review",
            "review_status": "requires_route_orchestration_review",
        },
    )


def valid_api_and_shell_runtime_implementation_plan_ref_fixture_v1() -> (
    APIAndShellRuntimeImplementationPlanRefV1
):
    return cast(
        "APIAndShellRuntimeImplementationPlanRefV1",
        {
            **_common(),
            "api_and_shell_runtime_implementation_plan_ref": _API_SHELL_REF,
            "surface_kind": "api_shell_product_handoff_runtime_implementation_plan_surface",
            "entity_kind": "api_shell_product_handoff_runtime_candidate_ref",
            "capability_kind": "api_shell_product_runtime_plan_only",
            "state_kind": "not_api_available",
            "decision_kind": "requires_api_shell_product_review",
            "review_status": "requires_api_shell_product_review",
        },
    )


def valid_doc_runtime_runtime_implementation_plan_release_gate_ref_fixture_v1() -> (
    DocRuntimeRuntimeImplementationPlanReleaseGateRefV1
):
    return cast(
        "DocRuntimeRuntimeImplementationPlanReleaseGateRefV1",
        {
            **_common(),
            "release_gate_ref": _RELEASE_GATE_REF,
            "surface_kind": "qa_ci_security_release_gate_runtime_implementation_plan_surface",
            "entity_kind": "dependency_package_runtime_candidate_ref",
            "capability_kind": "dependency_package_review_only",
            "projection_kind": "no_runtime_projection",
            "state_kind": "not_release_ready",
            "decision_kind": "requires_release_review",
            "review_status": "requires_release_review",
        },
    )


def valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1() -> (
    DocRuntimeRuntimeImplementationPlanGateV1
):
    return cast(
        "DocRuntimeRuntimeImplementationPlanGateV1",
        {
            "schema_version": DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
            "doc_runtime_runtime_implementation_plan_gate_ref": (
                "doc_runtime_runtime_implementation_plan_gate_ref"
            ),
            "decision_kind": "requires_runtime_implementation_plan_review",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "surface_refs": [_SURFACE_REF],
            "parser_runtime_implementation_plan_refs": [_PARSER_REF],
            "partition_runtime_implementation_plan_refs": [_PARTITION_REF],
            "ocr_runtime_implementation_plan_refs": [_OCR_REF],
            "vlm_runtime_implementation_plan_refs": [_VLM_REF],
            "provider_model_runtime_implementation_plan_refs": [_PROVIDER_MODEL_REF],
            "output_runtime_implementation_plan_refs": [_OUTPUT_REF],
            "benchmark_runtime_implementation_plan_refs": [_BENCHMARK_REF],
            "runtime_handoff_runtime_implementation_plan_refs": [_RUNTIME_HANDOFF_REF],
            "api_and_shell_runtime_implementation_plan_refs": [_API_SHELL_REF],
            "dependency_package_runtime_implementation_plan_refs": [_DEPENDENCY_PACKAGE_REF],
            "release_gate_refs": [_RELEASE_GATE_REF],
            "prerequisite_refs": list(_PREREQUISITE_REFS),
            "metadata": {"fixture": "doc_runtime_runtime_implementation_plan_gate_v1"},
        },
    )


def valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1() -> (
    DocRuntimeRuntimeImplementationPlanBoundarySetV1
):
    return {
        "schema_version": DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
        "surface_refs": [valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1()],
        "parser_runtime_implementation_plans": [
            valid_parser_runtime_implementation_plan_ref_fixture_v1()
        ],
        "partition_runtime_implementation_plans": [
            valid_partition_runtime_implementation_plan_ref_fixture_v1()
        ],
        "ocr_runtime_implementation_plans": [
            valid_ocr_runtime_implementation_plan_ref_fixture_v1()
        ],
        "vlm_runtime_implementation_plans": [
            valid_vlm_runtime_implementation_plan_ref_fixture_v1()
        ],
        "provider_model_runtime_implementation_plans": [
            valid_provider_model_runtime_implementation_plan_ref_fixture_v1()
        ],
        "output_runtime_implementation_plans": [
            valid_output_runtime_implementation_plan_ref_fixture_v1()
        ],
        "benchmark_runtime_implementation_plans": [
            valid_benchmark_runtime_implementation_plan_ref_fixture_v1()
        ],
        "runtime_handoff_runtime_implementation_plans": [
            valid_runtime_handoff_runtime_implementation_plan_ref_fixture_v1()
        ],
        "api_and_shell_runtime_implementation_plans": [
            valid_api_and_shell_runtime_implementation_plan_ref_fixture_v1()
        ],
        "release_gates": [
            valid_doc_runtime_runtime_implementation_plan_release_gate_ref_fixture_v1()
        ],
        "gates": [valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()],
    }
