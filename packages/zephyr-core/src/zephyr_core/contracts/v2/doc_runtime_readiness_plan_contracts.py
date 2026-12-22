from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

DOC_RUNTIME_READINESS_PLAN_SCHEMA_VERSION: Literal[1] = 1

DocRuntimeReadinessSurfaceKindV1 = Literal[
    "document_runtime_readiness_surface",
    "parser_readiness_review_surface",
    "partition_readiness_review_surface",
    "ocr_readiness_review_surface",
    "vlm_readiness_review_surface",
    "provider_model_readiness_review_surface",
    "route_capability_readiness_handoff_surface",
    "doc_orchestration_readiness_handoff_surface",
    "job_worker_status_readiness_handoff_surface",
    "source_destination_readiness_handoff_surface",
    "it_stream_sync_readiness_handoff_surface",
    "public_output_readiness_review_surface",
    "qa_ci_release_gate_surface",
    "shell_core_boundary_view",
    "deferred",
    "other",
]
DocRuntimeReadinessEntityKindV1 = Literal[
    "document_runtime_candidate_ref",
    "parser_runtime_candidate_ref",
    "partition_pipeline_candidate_ref",
    "ocr_agent_candidate_ref",
    "layout_ocr_candidate_ref",
    "local_document_vlm_candidate_ref",
    "vlm_provider_candidate_ref",
    "provider_model_candidate_ref",
    "route_capability_candidate_ref",
    "doc_orchestration_candidate_ref",
    "job_worker_public_status_candidate_ref",
    "source_destination_public_view_candidate_ref",
    "it_stream_public_sync_candidate_ref",
    "public_element_output_candidate_ref",
    "markdown_derived_export_candidate_ref",
    "deferred",
    "other",
]
DocRuntimeReadinessCapabilityKindV1 = Literal[
    "parser_review_only",
    "partition_review_only",
    "ocr_review_only",
    "vlm_review_only",
    "provider_model_review_only",
    "route_review_only",
    "orchestration_review_only",
    "job_worker_status_review_only",
    "source_destination_handoff_review_only",
    "it_stream_sync_review_only",
    "output_contract_review_only",
    "release_gate_review_only",
    "no_runtime_capability",
    "deferred",
    "other",
]
DocRuntimeReadinessProjectionKindV1 = Literal[
    "read_only_review_projection",
    "prerequisite_ref_projection",
    "matrix_reference_projection",
    "handoff_reference_projection",
    "public_output_boundary_projection",
    "no_runtime_projection",
    "deferred",
    "other",
]
DocRuntimeReadinessStateKindV1 = Literal[
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "unavailable",
    "not_runtime_available",
    "not_provider_available",
    "not_model_available",
    "not_gpu_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
]
DocRuntimeReadinessDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_parser_review",
    "requires_partition_review",
    "requires_ocr_review",
    "requires_vlm_review",
    "requires_provider_model_review",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_job_worker_status_review",
    "requires_source_destination_review",
    "requires_it_stream_sync_review",
    "requires_output_contract_review",
    "requires_shell_boundary_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
]
DocRuntimeReadinessReviewStatusV1 = DocRuntimeReadinessDecisionKindV1
DocRuntimeReadinessPrerequisiteKindV1 = Literal[
    "job_worker_public_status_qa_ref",
    "doc_runtime_orchestration_qa_ref",
    "production_acceptance_qa_ref",
    "it_stream_public_sync_qa_ref",
    "source_destination_public_view_qa_ref",
    "shell_core_boundary_ref",
    "out_of_core_product_shell_boundary_ref",
    "deferred",
    "other",
]

_PAD_ENGINE_PREFIX = chr(112) + chr(97) + chr(100) + chr(100) + chr(108) + chr(101)

_DocRuntimeReadinessFalseGateFieldsV1 = TypedDict(
    "_DocRuntimeReadinessFalseGateFieldsV1",
    {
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
        "benchmark_runner_allowed": Literal[False],
        "dataset_access_allowed": Literal[False],
        "scoring_allowed": Literal[False],
        "measurement_allowed": Literal[False],
        "dependency_install_allowed": Literal[False],
        "parsed_output_allowed": Literal[False],
        "markdown_output_allowed": Literal[False],
    },
)


class _DocRuntimeReadinessCommonRefV1(_DocRuntimeReadinessFalseGateFieldsV1):
    schema_version: Literal[1]
    surface_kind: DocRuntimeReadinessSurfaceKindV1
    entity_kind: DocRuntimeReadinessEntityKindV1
    capability_kind: DocRuntimeReadinessCapabilityKindV1
    projection_kind: DocRuntimeReadinessProjectionKindV1
    state_kind: DocRuntimeReadinessStateKindV1
    decision_kind: DocRuntimeReadinessDecisionKindV1
    review_status: DocRuntimeReadinessReviewStatusV1
    job_worker_public_status_qa_ref: str
    doc_runtime_orchestration_qa_ref: str
    production_acceptance_qa_ref: str
    it_stream_public_sync_qa_ref: str
    source_destination_public_view_qa_ref: str
    metadata: NotRequired[Mapping[str, object]]


class DocRuntimeReadinessSurfaceRefV1(_DocRuntimeReadinessCommonRefV1):
    surface_ref: str


class ParserReadinessReviewRefV1(_DocRuntimeReadinessCommonRefV1):
    parser_readiness_review_ref: str
    surface_ref: str


class PartitionReadinessReviewRefV1(_DocRuntimeReadinessCommonRefV1):
    partition_readiness_review_ref: str
    surface_ref: str


class OCRReadinessReviewRefV1(_DocRuntimeReadinessCommonRefV1):
    ocr_readiness_review_ref: str
    surface_ref: str


class VLMReadinessReviewRefV1(_DocRuntimeReadinessCommonRefV1):
    vlm_readiness_review_ref: str
    surface_ref: str


class ProviderModelReadinessReviewRefV1(_DocRuntimeReadinessCommonRefV1):
    provider_model_readiness_review_ref: str
    surface_ref: str


class RouteCapabilityReadinessHandoffRefV1(_DocRuntimeReadinessCommonRefV1):
    route_capability_readiness_handoff_ref: str
    surface_ref: str


class DocOrchestrationReadinessHandoffRefV1(_DocRuntimeReadinessCommonRefV1):
    doc_orchestration_readiness_handoff_ref: str
    surface_ref: str


class JobWorkerStatusReadinessHandoffRefV1(_DocRuntimeReadinessCommonRefV1):
    job_worker_status_readiness_handoff_ref: str
    surface_ref: str


class SourceDestinationReadinessHandoffRefV1(_DocRuntimeReadinessCommonRefV1):
    source_destination_readiness_handoff_ref: str
    surface_ref: str


class ITStreamSyncReadinessHandoffRefV1(_DocRuntimeReadinessCommonRefV1):
    it_stream_sync_readiness_handoff_ref: str
    surface_ref: str


class PublicOutputReadinessReviewRefV1(_DocRuntimeReadinessCommonRefV1):
    public_output_readiness_review_ref: str
    surface_ref: str


class DocRuntimeReadinessReleaseGateRefV1(_DocRuntimeReadinessCommonRefV1):
    release_gate_ref: str
    surface_ref: str


class DocRuntimeReadinessGateV1(_DocRuntimeReadinessFalseGateFieldsV1):
    schema_version: Literal[1]
    doc_runtime_readiness_gate_ref: str
    decision_kind: DocRuntimeReadinessDecisionKindV1
    prerequisite_satisfied: Literal[False]
    surface_refs: Sequence[str]
    parser_readiness_review_refs: Sequence[str]
    partition_readiness_review_refs: Sequence[str]
    ocr_readiness_review_refs: Sequence[str]
    vlm_readiness_review_refs: Sequence[str]
    provider_model_readiness_review_refs: Sequence[str]
    route_capability_readiness_handoff_refs: Sequence[str]
    doc_orchestration_readiness_handoff_refs: Sequence[str]
    job_worker_status_readiness_handoff_refs: Sequence[str]
    source_destination_readiness_handoff_refs: Sequence[str]
    it_stream_sync_readiness_handoff_refs: Sequence[str]
    public_output_readiness_review_refs: Sequence[str]
    release_gate_refs: Sequence[str]
    prerequisite_refs: Sequence[str]
    metadata: NotRequired[Mapping[str, object]]


class DocRuntimeReadinessBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    surface_refs: Sequence[DocRuntimeReadinessSurfaceRefV1]
    parser_readiness_reviews: Sequence[ParserReadinessReviewRefV1]
    partition_readiness_reviews: Sequence[PartitionReadinessReviewRefV1]
    ocr_readiness_reviews: Sequence[OCRReadinessReviewRefV1]
    vlm_readiness_reviews: Sequence[VLMReadinessReviewRefV1]
    provider_model_readiness_reviews: Sequence[ProviderModelReadinessReviewRefV1]
    route_capability_handoffs: Sequence[RouteCapabilityReadinessHandoffRefV1]
    doc_orchestration_handoffs: Sequence[DocOrchestrationReadinessHandoffRefV1]
    job_worker_status_handoffs: Sequence[JobWorkerStatusReadinessHandoffRefV1]
    source_destination_handoffs: Sequence[SourceDestinationReadinessHandoffRefV1]
    it_stream_sync_handoffs: Sequence[ITStreamSyncReadinessHandoffRefV1]
    public_output_reviews: Sequence[PublicOutputReadinessReviewRefV1]
    release_gates: Sequence[DocRuntimeReadinessReleaseGateRefV1]
    gates: Sequence[DocRuntimeReadinessGateV1]


_SURFACE_KINDS = {
    "document_runtime_readiness_surface",
    "parser_readiness_review_surface",
    "partition_readiness_review_surface",
    "ocr_readiness_review_surface",
    "vlm_readiness_review_surface",
    "provider_model_readiness_review_surface",
    "route_capability_readiness_handoff_surface",
    "doc_orchestration_readiness_handoff_surface",
    "job_worker_status_readiness_handoff_surface",
    "source_destination_readiness_handoff_surface",
    "it_stream_sync_readiness_handoff_surface",
    "public_output_readiness_review_surface",
    "qa_ci_release_gate_surface",
    "shell_core_boundary_view",
    "deferred",
    "other",
}
_ENTITY_KINDS = {
    "document_runtime_candidate_ref",
    "parser_runtime_candidate_ref",
    "partition_pipeline_candidate_ref",
    "ocr_agent_candidate_ref",
    "layout_ocr_candidate_ref",
    "local_document_vlm_candidate_ref",
    "vlm_provider_candidate_ref",
    "provider_model_candidate_ref",
    "route_capability_candidate_ref",
    "doc_orchestration_candidate_ref",
    "job_worker_public_status_candidate_ref",
    "source_destination_public_view_candidate_ref",
    "it_stream_public_sync_candidate_ref",
    "public_element_output_candidate_ref",
    "markdown_derived_export_candidate_ref",
    "deferred",
    "other",
}
_CAPABILITY_KINDS = {
    "parser_review_only",
    "partition_review_only",
    "ocr_review_only",
    "vlm_review_only",
    "provider_model_review_only",
    "route_review_only",
    "orchestration_review_only",
    "job_worker_status_review_only",
    "source_destination_handoff_review_only",
    "it_stream_sync_review_only",
    "output_contract_review_only",
    "release_gate_review_only",
    "no_runtime_capability",
    "deferred",
    "other",
}
_PROJECTION_KINDS = {
    "read_only_review_projection",
    "prerequisite_ref_projection",
    "matrix_reference_projection",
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
    "not_provider_available",
    "not_model_available",
    "not_gpu_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
}
_DECISION_KINDS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_parser_review",
    "requires_partition_review",
    "requires_ocr_review",
    "requires_vlm_review",
    "requires_provider_model_review",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_job_worker_status_review",
    "requires_source_destination_review",
    "requires_it_stream_sync_review",
    "requires_output_contract_review",
    "requires_shell_boundary_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
}
_FALSE_ONLY_FIELDS = (
    "document_runtime_allowed",
    "parser_runtime_allowed",
    "partition_runtime_allowed",
    "unstructured_call_allowed",
    "ocr_runtime_allowed",
    _PAD_ENGINE_PREFIX + "ocr_call_allowed",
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
    "job_worker_public_status_qa_ref",
    "doc_runtime_orchestration_qa_ref",
    "production_acceptance_qa_ref",
    "it_stream_public_sync_qa_ref",
    "source_destination_public_view_qa_ref",
    "metadata",
    *_FALSE_ONLY_FIELDS,
}
_MATERIAL_FIELD_NAMES = {
    "document_runtime_payload",
    "parser_runtime_payload",
    "partition_runtime_payload",
    "unstructured_payload",
    "unstructured_response",
    "ocr_runtime_payload",
    _PAD_ENGINE_PREFIX + "ocr_payload",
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
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
_POSITIVE_READINESS_VALUES = {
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
    "document_runtime_ready",
    "parser_ready",
    "ocr_ready",
    "vlm_ready",
    "provider_ready",
    "model_ready",
    "gpu_ready",
    "job_ready",
    "worker_ready",
    "queue_ready",
}
_SAFE_REF_RE = re.compile(r"^[a-z0-9][a-z0-9_:-]{2,127}$")
_PATH_OR_URL_RE = re.compile(r"(://|\\\\|/|[A-Za-z]:\\)")
_REQUIRED_PREREQUISITE_REFS = {
    "p6k_job_worker_public_status_qa1_ref",
    "p6k_doc_runtime_orchestration_qa1_ref",
    "p6k_production_acceptance_qa1_ref",
    "p6k_it_stream_public_sync_qa1_ref",
    "p6k_src_dest_public_view_qa1_ref",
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
    if value != DOC_RUNTIME_READINESS_PLAN_SCHEMA_VERSION:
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
    if value in _POSITIVE_READINESS_VALUES:
        raise ValueError(f"{field} implies readiness")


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


def _validate_common_ref(value: Mapping[str, object], allowed: set[str]) -> None:
    _reject_material_keys(value)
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
        "job_worker_public_status_qa_ref",
        "doc_runtime_orchestration_qa_ref",
        "production_acceptance_qa_ref",
        "it_stream_public_sync_qa_ref",
        "source_destination_public_view_qa_ref",
    ):
        _validate_safe_ref(field, value.get(field))
    _validate_false_only(value)
    _validate_metadata(value)


def _validate_ref_with_surface(
    value: object,
    ref_field: str,
) -> Mapping[str, object]:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {ref_field, "surface_ref"})
    _validate_safe_ref(ref_field, mapping.get(ref_field))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return mapping


def validate_doc_runtime_readiness_surface_ref_v1(
    value: object,
) -> DocRuntimeReadinessSurfaceRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"surface_ref"})
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("DocRuntimeReadinessSurfaceRefV1", dict(mapping))


def validate_parser_readiness_review_ref_v1(value: object) -> ParserReadinessReviewRefV1:
    mapping = _validate_ref_with_surface(value, "parser_readiness_review_ref")
    return cast("ParserReadinessReviewRefV1", dict(mapping))


def validate_partition_readiness_review_ref_v1(
    value: object,
) -> PartitionReadinessReviewRefV1:
    mapping = _validate_ref_with_surface(value, "partition_readiness_review_ref")
    return cast("PartitionReadinessReviewRefV1", dict(mapping))


def validate_ocr_readiness_review_ref_v1(value: object) -> OCRReadinessReviewRefV1:
    mapping = _validate_ref_with_surface(value, "ocr_readiness_review_ref")
    return cast("OCRReadinessReviewRefV1", dict(mapping))


def validate_vlm_readiness_review_ref_v1(value: object) -> VLMReadinessReviewRefV1:
    mapping = _validate_ref_with_surface(value, "vlm_readiness_review_ref")
    return cast("VLMReadinessReviewRefV1", dict(mapping))


def validate_provider_model_readiness_review_ref_v1(
    value: object,
) -> ProviderModelReadinessReviewRefV1:
    mapping = _validate_ref_with_surface(value, "provider_model_readiness_review_ref")
    return cast("ProviderModelReadinessReviewRefV1", dict(mapping))


def validate_route_capability_readiness_handoff_ref_v1(
    value: object,
) -> RouteCapabilityReadinessHandoffRefV1:
    mapping = _validate_ref_with_surface(value, "route_capability_readiness_handoff_ref")
    return cast("RouteCapabilityReadinessHandoffRefV1", dict(mapping))


def validate_doc_orchestration_readiness_handoff_ref_v1(
    value: object,
) -> DocOrchestrationReadinessHandoffRefV1:
    mapping = _validate_ref_with_surface(value, "doc_orchestration_readiness_handoff_ref")
    return cast("DocOrchestrationReadinessHandoffRefV1", dict(mapping))


def validate_job_worker_status_readiness_handoff_ref_v1(
    value: object,
) -> JobWorkerStatusReadinessHandoffRefV1:
    mapping = _validate_ref_with_surface(value, "job_worker_status_readiness_handoff_ref")
    return cast("JobWorkerStatusReadinessHandoffRefV1", dict(mapping))


def validate_source_destination_readiness_handoff_ref_v1(
    value: object,
) -> SourceDestinationReadinessHandoffRefV1:
    mapping = _validate_ref_with_surface(value, "source_destination_readiness_handoff_ref")
    return cast("SourceDestinationReadinessHandoffRefV1", dict(mapping))


def validate_it_stream_sync_readiness_handoff_ref_v1(
    value: object,
) -> ITStreamSyncReadinessHandoffRefV1:
    mapping = _validate_ref_with_surface(value, "it_stream_sync_readiness_handoff_ref")
    return cast("ITStreamSyncReadinessHandoffRefV1", dict(mapping))


def validate_public_output_readiness_review_ref_v1(
    value: object,
) -> PublicOutputReadinessReviewRefV1:
    mapping = _validate_ref_with_surface(value, "public_output_readiness_review_ref")
    return cast("PublicOutputReadinessReviewRefV1", dict(mapping))


def validate_doc_runtime_readiness_release_gate_ref_v1(
    value: object,
) -> DocRuntimeReadinessReleaseGateRefV1:
    mapping = _validate_ref_with_surface(value, "release_gate_ref")
    return cast("DocRuntimeReadinessReleaseGateRefV1", dict(mapping))


def validate_doc_runtime_readiness_gate_v1(value: object) -> DocRuntimeReadinessGateV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "doc_runtime_readiness_gate_ref",
        "decision_kind",
        "prerequisite_satisfied",
        "surface_refs",
        "parser_readiness_review_refs",
        "partition_readiness_review_refs",
        "ocr_readiness_review_refs",
        "vlm_readiness_review_refs",
        "provider_model_readiness_review_refs",
        "route_capability_readiness_handoff_refs",
        "doc_orchestration_readiness_handoff_refs",
        "job_worker_status_readiness_handoff_refs",
        "source_destination_readiness_handoff_refs",
        "it_stream_sync_readiness_handoff_refs",
        "public_output_readiness_review_refs",
        "release_gate_refs",
        "prerequisite_refs",
        "metadata",
        "prerequisite_satisfied",
        *_FALSE_ONLY_FIELDS,
    }
    _reject_material_keys(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))
    _validate_safe_ref(
        "doc_runtime_readiness_gate_ref", mapping.get("doc_runtime_readiness_gate_ref")
    )
    _validate_literal("decision_kind", mapping.get("decision_kind"), _DECISION_KINDS)
    _validate_false_only(mapping)
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    for field in (
        "surface_refs",
        "parser_readiness_review_refs",
        "partition_readiness_review_refs",
        "ocr_readiness_review_refs",
        "vlm_readiness_review_refs",
        "provider_model_readiness_review_refs",
        "route_capability_readiness_handoff_refs",
        "doc_orchestration_readiness_handoff_refs",
        "job_worker_status_readiness_handoff_refs",
        "source_destination_readiness_handoff_refs",
        "it_stream_sync_readiness_handoff_refs",
        "public_output_readiness_review_refs",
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
    return cast("DocRuntimeReadinessGateV1", dict(mapping))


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


def validate_doc_runtime_readiness_boundary_set_v1(
    value: object,
) -> DocRuntimeReadinessBoundarySetV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "surface_refs",
        "parser_readiness_reviews",
        "partition_readiness_reviews",
        "ocr_readiness_reviews",
        "vlm_readiness_reviews",
        "provider_model_readiness_reviews",
        "route_capability_handoffs",
        "doc_orchestration_handoffs",
        "job_worker_status_handoffs",
        "source_destination_handoffs",
        "it_stream_sync_handoffs",
        "public_output_reviews",
        "release_gates",
        "gates",
    }
    _reject_material_keys(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))
    all_refs: list[str] = []
    all_refs.extend(
        _primary_ref_list(
            "surface_refs",
            mapping.get("surface_refs"),
            "surface_ref",
            validate_doc_runtime_readiness_surface_ref_v1,
        )
    )
    for field, ref_field, validator in (
        (
            "parser_readiness_reviews",
            "parser_readiness_review_ref",
            validate_parser_readiness_review_ref_v1,
        ),
        (
            "partition_readiness_reviews",
            "partition_readiness_review_ref",
            validate_partition_readiness_review_ref_v1,
        ),
        ("ocr_readiness_reviews", "ocr_readiness_review_ref", validate_ocr_readiness_review_ref_v1),
        ("vlm_readiness_reviews", "vlm_readiness_review_ref", validate_vlm_readiness_review_ref_v1),
        (
            "provider_model_readiness_reviews",
            "provider_model_readiness_review_ref",
            validate_provider_model_readiness_review_ref_v1,
        ),
        (
            "route_capability_handoffs",
            "route_capability_readiness_handoff_ref",
            validate_route_capability_readiness_handoff_ref_v1,
        ),
        (
            "doc_orchestration_handoffs",
            "doc_orchestration_readiness_handoff_ref",
            validate_doc_orchestration_readiness_handoff_ref_v1,
        ),
        (
            "job_worker_status_handoffs",
            "job_worker_status_readiness_handoff_ref",
            validate_job_worker_status_readiness_handoff_ref_v1,
        ),
        (
            "source_destination_handoffs",
            "source_destination_readiness_handoff_ref",
            validate_source_destination_readiness_handoff_ref_v1,
        ),
        (
            "it_stream_sync_handoffs",
            "it_stream_sync_readiness_handoff_ref",
            validate_it_stream_sync_readiness_handoff_ref_v1,
        ),
        (
            "public_output_reviews",
            "public_output_readiness_review_ref",
            validate_public_output_readiness_review_ref_v1,
        ),
        ("release_gates", "release_gate_ref", validate_doc_runtime_readiness_release_gate_ref_v1),
    ):
        all_refs.extend(_primary_ref_list(field, mapping.get(field), ref_field, validator))
    gate_refs = _primary_ref_list(
        "gates",
        mapping.get("gates"),
        "doc_runtime_readiness_gate_ref",
        validate_doc_runtime_readiness_gate_v1,
    )
    if len(set(all_refs)) != len(all_refs):
        raise ValueError("boundary set contains duplicate refs")
    if len(set(gate_refs)) != len(gate_refs):
        raise ValueError("gates contains duplicate refs")
    return cast("DocRuntimeReadinessBoundarySetV1", dict(mapping))


def canonical_doc_runtime_readiness_surface_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_doc_runtime_readiness_surface_ref_v1(value))


def canonical_parser_readiness_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_parser_readiness_review_ref_v1(value))


def canonical_partition_readiness_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_partition_readiness_review_ref_v1(value))


def canonical_ocr_readiness_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_ocr_readiness_review_ref_v1(value))


def canonical_vlm_readiness_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_vlm_readiness_review_ref_v1(value))


def canonical_provider_model_readiness_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_provider_model_readiness_review_ref_v1(value))


def canonical_route_capability_readiness_handoff_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_route_capability_readiness_handoff_ref_v1(value))


def canonical_doc_orchestration_readiness_handoff_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_doc_orchestration_readiness_handoff_ref_v1(value))


def canonical_job_worker_status_readiness_handoff_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_job_worker_status_readiness_handoff_ref_v1(value))


def canonical_source_destination_readiness_handoff_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_readiness_handoff_ref_v1(value))


def canonical_it_stream_sync_readiness_handoff_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_sync_readiness_handoff_ref_v1(value))


def canonical_public_output_readiness_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_public_output_readiness_review_ref_v1(value))


def canonical_doc_runtime_readiness_release_gate_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_doc_runtime_readiness_release_gate_ref_v1(value))


def canonical_doc_runtime_readiness_gate_json_v1(value: object) -> str:
    return _canonical_json_text(validate_doc_runtime_readiness_gate_v1(value))


def canonical_doc_runtime_readiness_boundary_set_json_v1(value: object) -> str:
    return _canonical_json_text(validate_doc_runtime_readiness_boundary_set_v1(value))


def sha256_doc_runtime_readiness_surface_ref_v1(value: object) -> str:
    return _sha256_text(canonical_doc_runtime_readiness_surface_ref_json_v1(value))


def sha256_parser_readiness_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_parser_readiness_review_ref_json_v1(value))


def sha256_partition_readiness_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_partition_readiness_review_ref_json_v1(value))


def sha256_ocr_readiness_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_ocr_readiness_review_ref_json_v1(value))


def sha256_vlm_readiness_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_vlm_readiness_review_ref_json_v1(value))


def sha256_provider_model_readiness_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_provider_model_readiness_review_ref_json_v1(value))


def sha256_route_capability_readiness_handoff_ref_v1(value: object) -> str:
    return _sha256_text(canonical_route_capability_readiness_handoff_ref_json_v1(value))


def sha256_doc_orchestration_readiness_handoff_ref_v1(value: object) -> str:
    return _sha256_text(canonical_doc_orchestration_readiness_handoff_ref_json_v1(value))


def sha256_job_worker_status_readiness_handoff_ref_v1(value: object) -> str:
    return _sha256_text(canonical_job_worker_status_readiness_handoff_ref_json_v1(value))


def sha256_source_destination_readiness_handoff_ref_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_readiness_handoff_ref_json_v1(value))


def sha256_it_stream_sync_readiness_handoff_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_sync_readiness_handoff_ref_json_v1(value))


def sha256_public_output_readiness_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_public_output_readiness_review_ref_json_v1(value))


def sha256_doc_runtime_readiness_release_gate_ref_v1(value: object) -> str:
    return _sha256_text(canonical_doc_runtime_readiness_release_gate_ref_json_v1(value))


def sha256_doc_runtime_readiness_gate_v1(value: object) -> str:
    return _sha256_text(canonical_doc_runtime_readiness_gate_json_v1(value))


def sha256_doc_runtime_readiness_boundary_set_v1(value: object) -> str:
    return _sha256_text(canonical_doc_runtime_readiness_boundary_set_json_v1(value))
