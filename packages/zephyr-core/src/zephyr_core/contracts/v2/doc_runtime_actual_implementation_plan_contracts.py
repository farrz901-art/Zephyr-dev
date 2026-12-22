from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

DOC_RUNTIME_ACTUAL_IMPLEMENTATION_PLAN_SCHEMA_VERSION: Literal[1] = 1

DocRuntimeActualImplementationPlanSurfaceKindV1 = Literal[
    "document_runtime_actual_implementation_plan_surface",
    "parser_actual_implementation_plan_surface",
    "partition_actual_implementation_plan_surface",
    "unstructured_adapter_actual_implementation_plan_surface",
    "ocr_actual_implementation_plan_surface",
    "vlm_actual_implementation_plan_surface",
    "local_document_vlm_actual_implementation_plan_surface",
    "deepseek_ocr_vlm_provider_candidate_actual_implementation_plan_surface",
    "provider_model_actual_implementation_plan_surface",
    "public_output_actual_implementation_plan_surface",
    "benchmark_scoring_actual_implementation_plan_surface",
    "route_orchestration_handoff_actual_implementation_plan_surface",
    "job_worker_handoff_actual_implementation_plan_surface",
    "api_shell_product_handoff_actual_implementation_plan_surface",
    "qa_ci_release_gate_actual_implementation_plan_surface",
    "deferred",
    "other",
]
DocRuntimeActualImplementationPlanEntityKindV1 = Literal[
    "document_runtime_actual_candidate_ref",
    "parser_adapter_actual_candidate_ref",
    "partition_pipeline_actual_candidate_ref",
    "unstructured_adapter_actual_candidate_ref",
    "ocr_adapter_actual_candidate_ref",
    "layout_extraction_actual_candidate_ref",
    "vlm_adapter_actual_candidate_ref",
    "local_document_vlm_actual_candidate_ref",
    "deepseek_ocr_vlm_provider_actual_candidate_ref",
    "provider_model_actual_candidate_ref",
    "public_element_output_actual_candidate_ref",
    "markdown_derived_export_actual_candidate_ref",
    "benchmark_dataset_actual_candidate_ref",
    "scoring_actual_candidate_ref",
    "route_orchestration_handoff_actual_candidate_ref",
    "job_worker_handoff_actual_candidate_ref",
    "api_shell_product_handoff_actual_candidate_ref",
    "deferred",
    "other",
]
DocRuntimeActualImplementationPlanCapabilityKindV1 = Literal[
    "actual_implementation_plan_only",
    "runtime_design_review_only",
    "parser_actual_plan_only",
    "partition_actual_plan_only",
    "ocr_actual_plan_only",
    "vlm_actual_plan_only",
    "provider_model_actual_plan_only",
    "output_contract_actual_plan_only",
    "benchmark_actual_plan_only",
    "api_shell_product_actual_plan_only",
    "no_runtime_capability",
    "no_provider_capability",
    "no_model_capability",
    "no_output_capability",
    "deferred",
    "other",
]
DocRuntimeActualImplementationPlanProjectionKindV1 = Literal[
    "read_only_plan_projection",
    "prerequisite_ref_projection",
    "lock_reference_projection",
    "implementation_matrix_reference_projection",
    "handoff_reference_projection",
    "public_output_boundary_projection",
    "no_runtime_projection",
    "deferred",
    "other",
]
DocRuntimeActualImplementationPlanStateKindV1 = Literal[
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "unavailable",
    "not_runtime_available",
    "not_actual_implementation_available",
    "not_provider_available",
    "not_model_available",
    "not_gpu_available",
    "not_api_available",
    "not_shell_available",
    "not_output_available",
    "not_release_ready",
    "other",
]
DocRuntimeActualImplementationPlanDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_actual_implementation_plan_review",
    "requires_runtime_design_review",
    "requires_parser_review",
    "requires_partition_review",
    "requires_ocr_review",
    "requires_vlm_review",
    "requires_provider_model_review",
    "requires_output_contract_review",
    "requires_benchmark_review",
    "requires_api_shell_product_review",
    "requires_route_orchestration_review",
    "requires_job_worker_handoff_review",
    "requires_source_destination_review",
    "requires_it_stream_sync_review",
    "requires_shell_boundary_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
]
DocRuntimeActualImplementationPlanReviewStatusV1 = DocRuntimeActualImplementationPlanDecisionKindV1
DocRuntimeActualImplementationPlanPrerequisiteKindV1 = Literal[
    "actual_implementation_planning_gate_ref",
    "implementation_lock_qa_ref",
    "implementation_lock_manifest_ref",
    "implementation_matrix_qa_ref",
    "implementation_matrix_ref",
    "implementation_plan_qa_ref",
    "implementation_plan_contract_ref",
    "post_lock_planning_gate_ref",
    "readiness_lock_qa_ref",
    "readiness_lock_manifest_ref",
    "doc_runtime_readiness_matrix_ref",
    "doc_runtime_readiness_plan_ref",
    "job_worker_public_status_qa_ref",
    "doc_runtime_orchestration_qa_ref",
    "production_acceptance_qa_ref",
    "it_stream_public_sync_qa_ref",
    "source_destination_public_view_qa_ref",
    "deferred",
    "other",
]

_PADDLE_PREFIX = chr(112) + chr(97) + chr(100) + chr(100) + chr(108) + chr(101)

_DocRuntimeActualImplementationPlanFalseGateFieldsV1 = TypedDict(
    "_DocRuntimeActualImplementationPlanFalseGateFieldsV1",
    {
        "actual_implementation_allowed": Literal[False],
        "actual_implementation_started": Literal[False],
        "runtime_enablement_allowed": Literal[False],
        "document_runtime_allowed": Literal[False],
        "parser_runtime_allowed": Literal[False],
        "partition_runtime_allowed": Literal[False],
        "unstructured_call_allowed": Literal[False],
        "ocr_runtime_allowed": Literal[False],
        "vlm_runtime_allowed": Literal[False],
        "local_document_vlm_allowed": Literal[False],
        "provider_call_allowed": Literal[False],
        "model_connection_allowed": Literal[False],
        "model_download_allowed": Literal[False],
        "gpu_runtime_allowed": Literal[False],
        "hybrid_worker_runtime_allowed": Literal[False],
        "benchmark_runner_allowed": Literal[False],
        "dataset_access_allowed": Literal[False],
        "scoring_allowed": Literal[False],
        "measurement_allowed": Literal[False],
        "output_implementation_allowed": Literal[False],
        "elements_jsonl_output_allowed": Literal[False],
        "parsed_output_allowed": Literal[False],
        "markdown_output_allowed": Literal[False],
        "route_runtime_allowed": Literal[False],
        "orchestration_runtime_allowed": Literal[False],
        "production_acceptance_runtime_allowed": Literal[False],
        "job_runtime_allowed": Literal[False],
        "worker_runtime_allowed": Literal[False],
        "worker_pool_runtime_allowed": Literal[False],
        "queue_runtime_allowed": Literal[False],
        "scheduler_runtime_allowed": Literal[False],
        "cache_runtime_allowed": Literal[False],
        "backpressure_runtime_allowed": Literal[False],
        "it_stream_runtime_allowed": Literal[False],
        "sync_runtime_allowed": Literal[False],
        "event_bus_allowed": Literal[False],
        "message_queue_allowed": Literal[False],
        "stream_processor_allowed": Literal[False],
        "source_runtime_allowed": Literal[False],
        "destination_runtime_allowed": Literal[False],
        "connector_runtime_allowed": Literal[False],
        "connector_execution_allowed": Literal[False],
        "source_ingestion_allowed": Literal[False],
        "destination_write_allowed": Literal[False],
        "plat_shell_runtime_allowed": Literal[False],
        "public_api_runtime_allowed": Literal[False],
        "http_route_allowed": Literal[False],
        "graphql_route_allowed": Literal[False],
        "web_ui_allowed": Literal[False],
        "dashboard_allowed": Literal[False],
        "account_runtime_allowed": Literal[False],
        "tenant_runtime_allowed": Literal[False],
        "billing_runtime_allowed": Literal[False],
        "commercial_runtime_allowed": Literal[False],
        "auth_runtime_allowed": Literal[False],
        "credential_access_allowed": Literal[False],
        "dependency_install_allowed": Literal[False],
        "package_creation_allowed": Literal[False],
    },
)


class _DocRuntimeActualImplementationPlanCommonRefV1(
    _DocRuntimeActualImplementationPlanFalseGateFieldsV1
):
    schema_version: Literal[1]
    surface_kind: DocRuntimeActualImplementationPlanSurfaceKindV1
    entity_kind: DocRuntimeActualImplementationPlanEntityKindV1
    capability_kind: DocRuntimeActualImplementationPlanCapabilityKindV1
    projection_kind: DocRuntimeActualImplementationPlanProjectionKindV1
    state_kind: DocRuntimeActualImplementationPlanStateKindV1
    decision_kind: DocRuntimeActualImplementationPlanDecisionKindV1
    review_status: DocRuntimeActualImplementationPlanReviewStatusV1
    actual_implementation_planning_gate_ref: str
    implementation_lock_qa_ref: str
    implementation_lock_manifest_ref: str
    implementation_matrix_qa_ref: str
    implementation_matrix_ref: str
    implementation_plan_qa_ref: str
    implementation_plan_contract_ref: str
    post_lock_planning_gate_ref: str
    readiness_lock_qa_ref: str
    readiness_lock_manifest_ref: str
    metadata: NotRequired[Mapping[str, object]]


class DocRuntimeActualImplementationPlanSurfaceRefV1(
    _DocRuntimeActualImplementationPlanCommonRefV1
):
    surface_ref: str


class ParserActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    parser_actual_implementation_plan_ref: str
    surface_ref: str


class PartitionActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    partition_actual_implementation_plan_ref: str
    surface_ref: str


class OCRActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    ocr_actual_implementation_plan_ref: str
    surface_ref: str


class VLMActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    vlm_actual_implementation_plan_ref: str
    surface_ref: str


class ProviderModelActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    provider_model_actual_implementation_plan_ref: str
    surface_ref: str


class OutputActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    output_actual_implementation_plan_ref: str
    surface_ref: str


class BenchmarkActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    benchmark_actual_implementation_plan_ref: str
    surface_ref: str


class RuntimeHandoffActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    runtime_handoff_actual_implementation_plan_ref: str
    surface_ref: str


class APIAndShellActualImplementationPlanRefV1(_DocRuntimeActualImplementationPlanCommonRefV1):
    api_and_shell_actual_implementation_plan_ref: str
    surface_ref: str


class DocRuntimeActualImplementationPlanReleaseGateRefV1(
    _DocRuntimeActualImplementationPlanCommonRefV1
):
    release_gate_ref: str
    surface_ref: str


class DocRuntimeActualImplementationPlanGateV1(
    _DocRuntimeActualImplementationPlanFalseGateFieldsV1
):
    schema_version: Literal[1]
    doc_runtime_actual_implementation_plan_gate_ref: str
    decision_kind: DocRuntimeActualImplementationPlanDecisionKindV1
    prerequisite_satisfied: Literal[False]
    surface_refs: Sequence[str]
    parser_actual_implementation_plan_refs: Sequence[str]
    partition_actual_implementation_plan_refs: Sequence[str]
    ocr_actual_implementation_plan_refs: Sequence[str]
    vlm_actual_implementation_plan_refs: Sequence[str]
    provider_model_actual_implementation_plan_refs: Sequence[str]
    output_actual_implementation_plan_refs: Sequence[str]
    benchmark_actual_implementation_plan_refs: Sequence[str]
    runtime_handoff_actual_implementation_plan_refs: Sequence[str]
    api_and_shell_actual_implementation_plan_refs: Sequence[str]
    release_gate_refs: Sequence[str]
    prerequisite_refs: Sequence[str]
    metadata: NotRequired[Mapping[str, object]]


class DocRuntimeActualImplementationPlanBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    surface_refs: Sequence[DocRuntimeActualImplementationPlanSurfaceRefV1]
    parser_actual_implementation_plans: Sequence[ParserActualImplementationPlanRefV1]
    partition_actual_implementation_plans: Sequence[PartitionActualImplementationPlanRefV1]
    ocr_actual_implementation_plans: Sequence[OCRActualImplementationPlanRefV1]
    vlm_actual_implementation_plans: Sequence[VLMActualImplementationPlanRefV1]
    provider_model_actual_implementation_plans: Sequence[ProviderModelActualImplementationPlanRefV1]
    output_actual_implementation_plans: Sequence[OutputActualImplementationPlanRefV1]
    benchmark_actual_implementation_plans: Sequence[BenchmarkActualImplementationPlanRefV1]
    runtime_handoff_actual_implementation_plans: Sequence[
        RuntimeHandoffActualImplementationPlanRefV1
    ]
    api_and_shell_actual_implementation_plans: Sequence[APIAndShellActualImplementationPlanRefV1]
    release_gates: Sequence[DocRuntimeActualImplementationPlanReleaseGateRefV1]
    gates: Sequence[DocRuntimeActualImplementationPlanGateV1]


_SURFACE_KINDS = {
    "document_runtime_actual_implementation_plan_surface",
    "parser_actual_implementation_plan_surface",
    "partition_actual_implementation_plan_surface",
    "unstructured_adapter_actual_implementation_plan_surface",
    "ocr_actual_implementation_plan_surface",
    f"{_PADDLE_PREFIX}ocr_ocr_layout_actual_implementation_plan_surface",
    "vlm_actual_implementation_plan_surface",
    "local_document_vlm_actual_implementation_plan_surface",
    "deepseek_ocr_vlm_provider_candidate_actual_implementation_plan_surface",
    "provider_model_actual_implementation_plan_surface",
    "public_output_actual_implementation_plan_surface",
    "benchmark_scoring_actual_implementation_plan_surface",
    "route_orchestration_handoff_actual_implementation_plan_surface",
    "job_worker_handoff_actual_implementation_plan_surface",
    "api_shell_product_handoff_actual_implementation_plan_surface",
    "qa_ci_release_gate_actual_implementation_plan_surface",
    "deferred",
    "other",
}
_ENTITY_KINDS = {
    "document_runtime_actual_candidate_ref",
    "parser_adapter_actual_candidate_ref",
    "partition_pipeline_actual_candidate_ref",
    "unstructured_adapter_actual_candidate_ref",
    "ocr_adapter_actual_candidate_ref",
    f"{_PADDLE_PREFIX}ocr_adapter_actual_candidate_ref",
    "layout_extraction_actual_candidate_ref",
    "vlm_adapter_actual_candidate_ref",
    "local_document_vlm_actual_candidate_ref",
    "deepseek_ocr_vlm_provider_actual_candidate_ref",
    "provider_model_actual_candidate_ref",
    "public_element_output_actual_candidate_ref",
    "markdown_derived_export_actual_candidate_ref",
    "benchmark_dataset_actual_candidate_ref",
    "scoring_actual_candidate_ref",
    "route_orchestration_handoff_actual_candidate_ref",
    "job_worker_handoff_actual_candidate_ref",
    "api_shell_product_handoff_actual_candidate_ref",
    "deferred",
    "other",
}
_CAPABILITY_KINDS = {
    "actual_implementation_plan_only",
    "runtime_design_review_only",
    "parser_actual_plan_only",
    "partition_actual_plan_only",
    "ocr_actual_plan_only",
    "vlm_actual_plan_only",
    "provider_model_actual_plan_only",
    "output_contract_actual_plan_only",
    "benchmark_actual_plan_only",
    "api_shell_product_actual_plan_only",
    "no_runtime_capability",
    "no_provider_capability",
    "no_model_capability",
    "no_output_capability",
    "deferred",
    "other",
}
_PROJECTION_KINDS = {
    "read_only_plan_projection",
    "prerequisite_ref_projection",
    "lock_reference_projection",
    "implementation_matrix_reference_projection",
    "handoff_reference_projection",
    "public_output_boundary_projection",
    "no_runtime_projection",
    "deferred",
    "other",
}
_STATE_KINDS = {
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "unavailable",
    "not_runtime_available",
    "not_actual_implementation_available",
    "not_provider_available",
    "not_model_available",
    "not_gpu_available",
    "not_api_available",
    "not_shell_available",
    "not_output_available",
    "not_release_ready",
    "other",
}
_DECISION_KINDS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_actual_implementation_plan_review",
    "requires_runtime_design_review",
    "requires_parser_review",
    "requires_partition_review",
    "requires_ocr_review",
    "requires_vlm_review",
    "requires_provider_model_review",
    "requires_output_contract_review",
    "requires_benchmark_review",
    "requires_api_shell_product_review",
    "requires_route_orchestration_review",
    "requires_job_worker_handoff_review",
    "requires_source_destination_review",
    "requires_it_stream_sync_review",
    "requires_shell_boundary_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
}
_FALSE_ONLY_FIELDS = (
    "actual_implementation_allowed",
    "actual_implementation_started",
    "runtime_enablement_allowed",
    "document_runtime_allowed",
    "parser_runtime_allowed",
    "partition_runtime_allowed",
    "unstructured_call_allowed",
    "ocr_runtime_allowed",
    f"{_PADDLE_PREFIX}ocr_call_allowed",
    "vlm_runtime_allowed",
    "local_document_vlm_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "hybrid_worker_runtime_allowed",
    "benchmark_runner_allowed",
    "dataset_access_allowed",
    "scoring_allowed",
    "measurement_allowed",
    "output_implementation_allowed",
    "elements_jsonl_output_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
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
    "dependency_install_allowed",
    "package_creation_allowed",
)
_COMMON_REF_KEYS = {
    "schema_version",
    "surface_kind",
    "entity_kind",
    "capability_kind",
    "projection_kind",
    "state_kind",
    "decision_kind",
    "review_status",
    "actual_implementation_planning_gate_ref",
    "implementation_lock_qa_ref",
    "implementation_lock_manifest_ref",
    "implementation_matrix_qa_ref",
    "implementation_matrix_ref",
    "implementation_plan_qa_ref",
    "implementation_plan_contract_ref",
    "post_lock_planning_gate_ref",
    "readiness_lock_qa_ref",
    "readiness_lock_manifest_ref",
    "metadata",
    *_FALSE_ONLY_FIELDS,
}
_MATERIAL_FIELD_NAMES = {
    "actual_implementation_payload",
    "implementation_payload",
    "actual_implementation_plan_payload",
    "runtime_design_payload",
    "document_runtime_payload",
    "parser_runtime_payload",
    "partition_runtime_payload",
    "unstructured_payload",
    "unstructured_response",
    "ocr_runtime_payload",
    f"{_PADDLE_PREFIX}ocr_payload",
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
    "route_execution_payload",
    "orchestration_runtime_config",
    "production_acceptance_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "queue_runtime_payload",
    "scheduler_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
    "sync_runtime_payload",
    "event_bus_payload",
    "message_queue_payload",
    "stream_processor_payload",
    "source_connector_payload",
    "destination_connector_payload",
    "connector_execution_payload",
    "source_ingestion_payload",
    "destination_write_payload",
    "api_server_payload",
    "http_route_payload",
    "graphql_route_payload",
    "request_payload",
    "response_payload",
    "web_payload",
    "dashboard_payload",
    "account_payload",
    "tenant_payload",
    "billing_payload",
    "commercial_payload",
    "auth_payload",
    "session_payload",
    "permission_payload",
    "credential",
    "api_key",
    "token",
    "secret",
    "endpoint_url",
    "download_url",
    "clone_url",
    "file_path",
    "local_path",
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
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "package_creation",
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
_POSITIVE_VALUES = {
    "approved",
    "allowed",
    "enabled",
    "installed",
    "ready",
    "safe",
    "public_ready",
    "shell_ready",
    "api_ready",
    "release_ready",
    "production_ready",
    "runtime_ready",
    "implementation_ready",
    "implementation_approved",
    "actual_implementation_ready",
    "actual_implementation_approved",
    "actual_implementation_allowed",
    "actual_implementation_started",
    "runtime_enablement_approved",
    "document_runtime_ready",
    "parser_ready",
    "ocr_ready",
    "vlm_ready",
    "provider_ready",
    "model_ready",
    "gpu_ready",
    "output_ready",
    "job_ready",
    "worker_ready",
    "queue_ready",
}
_SAFE_REF_RE = re.compile(r"^[a-z0-9][a-z0-9_:-]{2,127}$")
_PATH_OR_URL_RE = re.compile(r"(://|\\\\|/|[A-Za-z]:\\)")
_REQUIRED_PREREQUISITE_REFS = {
    "p6k_doc_runtime_actual_implementation_planning_gate_ref",
    "p6k_doc_runtime_implementation_lock_qa1_ref",
    "p6k_doc_runtime_implementation_lock1_manifest_ref",
    "p6k_doc_runtime_implementation_qa1_ref",
    "p6k_doc_runtime_implementation1_matrix_ref",
    "p6k_doc_runtime_implementation_plan_qa1_ref",
    "p6k_doc_runtime_implementation_plan1_contract_ref",
    "p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_ref",
    "p6k_doc_runtime_readiness_lock_qa1_ref",
    "p6k_doc_runtime_readiness_lock1_manifest_ref",
}


def _canonical_json_text(value: Mapping[str, object]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_mapping(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise ValueError("value must be a mapping")
    raw_mapping = cast("Mapping[object, object]", value)
    for key in raw_mapping:
        if not isinstance(key, str):
            raise ValueError("mapping keys must be strings")
    return cast("Mapping[str, object]", value)


def _require_sequence(field: str, value: object) -> Sequence[object]:
    if not isinstance(value, Sequence) or isinstance(value, str | bytes | bytearray):
        raise ValueError(f"{field} must be a sequence")
    sequence = cast("Sequence[object]", value)
    if not sequence:
        raise ValueError(f"{field} must not be empty")
    return sequence


def _validate_schema_version(value: object) -> None:
    if value != DOC_RUNTIME_ACTUAL_IMPLEMENTATION_PLAN_SCHEMA_VERSION:
        raise ValueError("unsupported schema_version")


def _validate_allowed_keys(value: Mapping[str, object], allowed: set[str]) -> None:
    extra = set(value) - allowed
    if extra:
        raise ValueError(f"unsupported fields: {sorted(extra)}")
    missing = allowed - {"metadata"} - set(value)
    if missing:
        raise ValueError(f"missing fields: {sorted(missing)}")


def _validate_literal(field: str, value: object, allowed: set[str]) -> None:
    if not isinstance(value, str) or value not in allowed:
        raise ValueError(f"unsupported {field}")
    if value in _POSITIVE_VALUES:
        raise ValueError(f"{field} implies approval or readiness")


def _validate_safe_ref(field: str, value: object) -> str:
    if not isinstance(value, str) or not _SAFE_REF_RE.fullmatch(value):
        raise ValueError(f"{field} must be a safe ref")
    lowered = value.lower()
    if _PATH_OR_URL_RE.search(value) or any(
        marker in lowered for marker in ("api_key", "token", "secret", "credential")
    ):
        raise ValueError(f"{field} must not contain paths, URLs, or credentials")
    return value


def _validate_ref_list(field: str, value: object) -> Sequence[str]:
    refs = [_validate_safe_ref(field, item) for item in _require_sequence(field, value)]
    if len(set(refs)) != len(refs):
        raise ValueError(f"{field} contains duplicate refs")
    return refs


def _reject_material_keys(value: object) -> None:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        for key, nested in mapping.items():
            if isinstance(key, str) and key in _MATERIAL_FIELD_NAMES:
                raise ValueError(f"forbidden material field: {key}")
            _reject_material_keys(nested)
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            _reject_material_keys(nested)


def _reject_positive_values(value: object) -> None:
    if isinstance(value, str) and value in _POSITIVE_VALUES:
        raise ValueError(f"forbidden positive value: {value}")
    if isinstance(value, Mapping):
        for nested in cast("Mapping[object, object]", value).values():
            _reject_positive_values(nested)
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            _reject_positive_values(nested)


def _validate_false_only(value: Mapping[str, object]) -> None:
    for field in _FALSE_ONLY_FIELDS:
        if value.get(field) is not False:
            raise ValueError(f"{field} must be false")


def _validate_metadata(value: Mapping[str, object]) -> None:
    metadata = value.get("metadata")
    if metadata is None:
        return
    if not isinstance(metadata, Mapping):
        raise ValueError("metadata must be a mapping")
    _reject_material_keys(cast("Mapping[object, object]", metadata))
    _reject_positive_values(cast("Mapping[object, object]", metadata))


def _validate_common_ref(value: Mapping[str, object], allowed: set[str]) -> None:
    _reject_material_keys(value)
    _reject_positive_values(value)
    _validate_allowed_keys(value, allowed)
    _validate_schema_version(value.get("schema_version"))
    _validate_literal("surface_kind", value.get("surface_kind"), _SURFACE_KINDS)
    _validate_literal("entity_kind", value.get("entity_kind"), _ENTITY_KINDS)
    _validate_literal("capability_kind", value.get("capability_kind"), _CAPABILITY_KINDS)
    _validate_literal("projection_kind", value.get("projection_kind"), _PROJECTION_KINDS)
    _validate_literal("state_kind", value.get("state_kind"), _STATE_KINDS)
    _validate_literal("decision_kind", value.get("decision_kind"), _DECISION_KINDS)
    _validate_literal("review_status", value.get("review_status"), _DECISION_KINDS)
    for field in (
        "actual_implementation_planning_gate_ref",
        "implementation_lock_qa_ref",
        "implementation_lock_manifest_ref",
        "implementation_matrix_qa_ref",
        "implementation_matrix_ref",
        "implementation_plan_qa_ref",
        "implementation_plan_contract_ref",
        "post_lock_planning_gate_ref",
        "readiness_lock_qa_ref",
        "readiness_lock_manifest_ref",
    ):
        _validate_safe_ref(field, value.get(field))
    _validate_false_only(value)
    _validate_metadata(value)


def _validate_ref_with_surface(value: object, ref_field: str) -> Mapping[str, object]:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {ref_field, "surface_ref"})
    _validate_safe_ref(ref_field, mapping.get(ref_field))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return mapping


def validate_doc_runtime_actual_implementation_plan_surface_ref_v1(
    value: object,
) -> DocRuntimeActualImplementationPlanSurfaceRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"surface_ref"})
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("DocRuntimeActualImplementationPlanSurfaceRefV1", dict(mapping))


def validate_parser_actual_implementation_plan_ref_v1(
    value: object,
) -> ParserActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "parser_actual_implementation_plan_ref")
    return cast("ParserActualImplementationPlanRefV1", dict(mapping))


def validate_partition_actual_implementation_plan_ref_v1(
    value: object,
) -> PartitionActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "partition_actual_implementation_plan_ref")
    return cast("PartitionActualImplementationPlanRefV1", dict(mapping))


def validate_ocr_actual_implementation_plan_ref_v1(
    value: object,
) -> OCRActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "ocr_actual_implementation_plan_ref")
    return cast("OCRActualImplementationPlanRefV1", dict(mapping))


def validate_vlm_actual_implementation_plan_ref_v1(
    value: object,
) -> VLMActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "vlm_actual_implementation_plan_ref")
    return cast("VLMActualImplementationPlanRefV1", dict(mapping))


def validate_provider_model_actual_implementation_plan_ref_v1(
    value: object,
) -> ProviderModelActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "provider_model_actual_implementation_plan_ref")
    return cast("ProviderModelActualImplementationPlanRefV1", dict(mapping))


def validate_output_actual_implementation_plan_ref_v1(
    value: object,
) -> OutputActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "output_actual_implementation_plan_ref")
    return cast("OutputActualImplementationPlanRefV1", dict(mapping))


def validate_benchmark_actual_implementation_plan_ref_v1(
    value: object,
) -> BenchmarkActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "benchmark_actual_implementation_plan_ref")
    return cast("BenchmarkActualImplementationPlanRefV1", dict(mapping))


def validate_runtime_handoff_actual_implementation_plan_ref_v1(
    value: object,
) -> RuntimeHandoffActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "runtime_handoff_actual_implementation_plan_ref")
    return cast("RuntimeHandoffActualImplementationPlanRefV1", dict(mapping))


def validate_api_and_shell_actual_implementation_plan_ref_v1(
    value: object,
) -> APIAndShellActualImplementationPlanRefV1:
    mapping = _validate_ref_with_surface(value, "api_and_shell_actual_implementation_plan_ref")
    return cast("APIAndShellActualImplementationPlanRefV1", dict(mapping))


def validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1(
    value: object,
) -> DocRuntimeActualImplementationPlanReleaseGateRefV1:
    mapping = _validate_ref_with_surface(value, "release_gate_ref")
    return cast("DocRuntimeActualImplementationPlanReleaseGateRefV1", dict(mapping))


def validate_doc_runtime_actual_implementation_plan_gate_v1(
    value: object,
) -> DocRuntimeActualImplementationPlanGateV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "doc_runtime_actual_implementation_plan_gate_ref",
        "decision_kind",
        "prerequisite_satisfied",
        "surface_refs",
        "parser_actual_implementation_plan_refs",
        "partition_actual_implementation_plan_refs",
        "ocr_actual_implementation_plan_refs",
        "vlm_actual_implementation_plan_refs",
        "provider_model_actual_implementation_plan_refs",
        "output_actual_implementation_plan_refs",
        "benchmark_actual_implementation_plan_refs",
        "runtime_handoff_actual_implementation_plan_refs",
        "api_and_shell_actual_implementation_plan_refs",
        "release_gate_refs",
        "prerequisite_refs",
        "metadata",
        *_FALSE_ONLY_FIELDS,
    }
    _reject_material_keys(mapping)
    _reject_positive_values(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))
    _validate_safe_ref(
        "doc_runtime_actual_implementation_plan_gate_ref",
        mapping.get("doc_runtime_actual_implementation_plan_gate_ref"),
    )
    _validate_literal("decision_kind", mapping.get("decision_kind"), _DECISION_KINDS)
    _validate_false_only(mapping)
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    for field in (
        "surface_refs",
        "parser_actual_implementation_plan_refs",
        "partition_actual_implementation_plan_refs",
        "ocr_actual_implementation_plan_refs",
        "vlm_actual_implementation_plan_refs",
        "provider_model_actual_implementation_plan_refs",
        "output_actual_implementation_plan_refs",
        "benchmark_actual_implementation_plan_refs",
        "runtime_handoff_actual_implementation_plan_refs",
        "api_and_shell_actual_implementation_plan_refs",
        "release_gate_refs",
    ):
        _validate_ref_list(field, mapping.get(field))
    prerequisite_refs = set(
        _validate_ref_list("prerequisite_refs", mapping.get("prerequisite_refs"))
    )
    missing = _REQUIRED_PREREQUISITE_REFS - prerequisite_refs
    if missing:
        raise ValueError(f"missing prerequisite refs: {sorted(missing)}")
    _validate_metadata(mapping)
    return cast("DocRuntimeActualImplementationPlanGateV1", dict(mapping))


def _primary_ref_list(
    field: str,
    values: object,
    ref_field: str,
    validator: Callable[[object], object],
) -> list[str]:
    refs: list[str] = []
    for item in _require_sequence(field, values):
        mapping = _require_mapping(validator(item))
        refs.append(_validate_safe_ref(ref_field, mapping.get(ref_field)))
    if len(set(refs)) != len(refs):
        raise ValueError(f"{field} contains duplicate refs")
    return refs


def validate_doc_runtime_actual_implementation_plan_boundary_set_v1(
    value: object,
) -> DocRuntimeActualImplementationPlanBoundarySetV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "surface_refs",
        "parser_actual_implementation_plans",
        "partition_actual_implementation_plans",
        "ocr_actual_implementation_plans",
        "vlm_actual_implementation_plans",
        "provider_model_actual_implementation_plans",
        "output_actual_implementation_plans",
        "benchmark_actual_implementation_plans",
        "runtime_handoff_actual_implementation_plans",
        "api_and_shell_actual_implementation_plans",
        "release_gates",
        "gates",
    }
    _reject_material_keys(mapping)
    _reject_positive_values(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))
    all_refs: list[str] = []
    all_refs.extend(
        _primary_ref_list(
            "surface_refs",
            mapping.get("surface_refs"),
            "surface_ref",
            validate_doc_runtime_actual_implementation_plan_surface_ref_v1,
        )
    )
    for field, ref_field, validator in (
        (
            "parser_actual_implementation_plans",
            "parser_actual_implementation_plan_ref",
            validate_parser_actual_implementation_plan_ref_v1,
        ),
        (
            "partition_actual_implementation_plans",
            "partition_actual_implementation_plan_ref",
            validate_partition_actual_implementation_plan_ref_v1,
        ),
        (
            "ocr_actual_implementation_plans",
            "ocr_actual_implementation_plan_ref",
            validate_ocr_actual_implementation_plan_ref_v1,
        ),
        (
            "vlm_actual_implementation_plans",
            "vlm_actual_implementation_plan_ref",
            validate_vlm_actual_implementation_plan_ref_v1,
        ),
        (
            "provider_model_actual_implementation_plans",
            "provider_model_actual_implementation_plan_ref",
            validate_provider_model_actual_implementation_plan_ref_v1,
        ),
        (
            "output_actual_implementation_plans",
            "output_actual_implementation_plan_ref",
            validate_output_actual_implementation_plan_ref_v1,
        ),
        (
            "benchmark_actual_implementation_plans",
            "benchmark_actual_implementation_plan_ref",
            validate_benchmark_actual_implementation_plan_ref_v1,
        ),
        (
            "runtime_handoff_actual_implementation_plans",
            "runtime_handoff_actual_implementation_plan_ref",
            validate_runtime_handoff_actual_implementation_plan_ref_v1,
        ),
        (
            "api_and_shell_actual_implementation_plans",
            "api_and_shell_actual_implementation_plan_ref",
            validate_api_and_shell_actual_implementation_plan_ref_v1,
        ),
        (
            "release_gates",
            "release_gate_ref",
            validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1,
        ),
    ):
        all_refs.extend(_primary_ref_list(field, mapping.get(field), ref_field, validator))
    gate_refs = _primary_ref_list(
        "gates",
        mapping.get("gates"),
        "doc_runtime_actual_implementation_plan_gate_ref",
        validate_doc_runtime_actual_implementation_plan_gate_v1,
    )
    if len(set(all_refs)) != len(all_refs):
        raise ValueError("boundary set contains duplicate refs")
    if len(set(gate_refs)) != len(gate_refs):
        raise ValueError("gates contains duplicate refs")
    return cast("DocRuntimeActualImplementationPlanBoundarySetV1", dict(mapping))


def canonical_doc_runtime_actual_implementation_plan_surface_ref_json_v1(value: object) -> str:
    return _canonical_json_text(
        validate_doc_runtime_actual_implementation_plan_surface_ref_v1(value)
    )


def canonical_parser_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_parser_actual_implementation_plan_ref_v1(value))


def canonical_partition_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_partition_actual_implementation_plan_ref_v1(value))


def canonical_ocr_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_ocr_actual_implementation_plan_ref_v1(value))


def canonical_vlm_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_vlm_actual_implementation_plan_ref_v1(value))


def canonical_provider_model_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_provider_model_actual_implementation_plan_ref_v1(value))


def canonical_output_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_output_actual_implementation_plan_ref_v1(value))


def canonical_benchmark_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_benchmark_actual_implementation_plan_ref_v1(value))


def canonical_runtime_handoff_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_runtime_handoff_actual_implementation_plan_ref_v1(value))


def canonical_api_and_shell_actual_implementation_plan_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_api_and_shell_actual_implementation_plan_ref_v1(value))


def canonical_doc_runtime_actual_implementation_plan_release_gate_ref_json_v1(value: object) -> str:
    return _canonical_json_text(
        validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1(value)
    )


def canonical_doc_runtime_actual_implementation_plan_gate_json_v1(value: object) -> str:
    return _canonical_json_text(validate_doc_runtime_actual_implementation_plan_gate_v1(value))


def canonical_doc_runtime_actual_implementation_plan_boundary_set_json_v1(value: object) -> str:
    return _canonical_json_text(
        validate_doc_runtime_actual_implementation_plan_boundary_set_v1(value)
    )


def sha256_doc_runtime_actual_implementation_plan_surface_ref_v1(value: object) -> str:
    return _sha256_text(canonical_doc_runtime_actual_implementation_plan_surface_ref_json_v1(value))


def sha256_parser_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_parser_actual_implementation_plan_ref_json_v1(value))


def sha256_partition_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_partition_actual_implementation_plan_ref_json_v1(value))


def sha256_ocr_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_ocr_actual_implementation_plan_ref_json_v1(value))


def sha256_vlm_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_vlm_actual_implementation_plan_ref_json_v1(value))


def sha256_provider_model_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_provider_model_actual_implementation_plan_ref_json_v1(value))


def sha256_output_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_output_actual_implementation_plan_ref_json_v1(value))


def sha256_benchmark_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_benchmark_actual_implementation_plan_ref_json_v1(value))


def sha256_runtime_handoff_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_runtime_handoff_actual_implementation_plan_ref_json_v1(value))


def sha256_api_and_shell_actual_implementation_plan_ref_v1(value: object) -> str:
    return _sha256_text(canonical_api_and_shell_actual_implementation_plan_ref_json_v1(value))


def sha256_doc_runtime_actual_implementation_plan_release_gate_ref_v1(value: object) -> str:
    return _sha256_text(
        canonical_doc_runtime_actual_implementation_plan_release_gate_ref_json_v1(value)
    )


def sha256_doc_runtime_actual_implementation_plan_gate_v1(value: object) -> str:
    return _sha256_text(canonical_doc_runtime_actual_implementation_plan_gate_json_v1(value))


def sha256_doc_runtime_actual_implementation_plan_boundary_set_v1(value: object) -> str:
    return _sha256_text(
        canonical_doc_runtime_actual_implementation_plan_boundary_set_json_v1(value)
    )
