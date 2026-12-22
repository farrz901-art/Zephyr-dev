from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION: Literal[1] = 1

JobWorkerPublicStatusSurfaceKindV1 = Literal[
    "pipeline_public_status_surface",
    "job_public_status_surface",
    "worker_public_status_surface",
    "cache_public_status_surface",
    "backpressure_public_status_surface",
    "retry_dlq_visibility_review_surface",
    "status_manifest_view",
    "status_projection_view",
    "job_worker_handoff_view",
    "release_gate_view",
    "shell_core_boundary_view",
    "deferred",
    "other",
]
JobWorkerPublicStatusEntityKindV1 = Literal[
    "pipeline_status_ref",
    "job_status_ref",
    "job_attempt_status_ref",
    "worker_status_ref",
    "worker_pool_status_ref",
    "cache_status_ref",
    "backpressure_status_ref",
    "retry_status_ref",
    "dlq_status_ref",
    "visibility_timeout_status_ref",
    "redacted_status_ref",
    "anonymized_status_ref",
    "deferred",
    "other",
]
JobWorkerPublicStatusProjectionKindV1 = Literal[
    "read_only_status_projection",
    "manifest_projection",
    "matrix_reference_projection",
    "handoff_reference_projection",
    "no_runtime_projection",
    "deferred",
    "other",
]
JobWorkerPublicStatusStateKindV1 = Literal[
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "unavailable",
    "not_runtime_available",
    "not_worker_available",
    "not_queue_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
]
JobWorkerPublicStatusVisibilityKindV1 = Literal[
    "internal_public_contract_only",
    "shell_visible_future",
    "api_visible_future",
    "artifact_manifest_visible_future",
    "redacted_public_view",
    "no_external_visibility",
    "deferred",
    "other",
]
JobWorkerPublicStatusReleaseGateKindV1 = Literal[
    "status_surface_review_required",
    "job_boundary_review_required",
    "worker_boundary_review_required",
    "cache_boundary_review_required",
    "backpressure_boundary_review_required",
    "retry_dlq_review_required",
    "visibility_review_required",
    "schema_review_required",
    "backward_compatibility_review_required",
    "qa_review_required",
    "ci_review_required",
    "shell_core_boundary_review_required",
    "deferred",
    "other",
]
JobWorkerPublicStatusDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_status_review",
    "requires_job_boundary_review",
    "requires_worker_boundary_review",
    "requires_cache_boundary_review",
    "requires_backpressure_boundary_review",
    "requires_retry_dlq_review",
    "requires_visibility_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
]
JobWorkerPublicStatusReviewStatusV1 = Literal[
    "planned", "review_required", "blocked", "deferred", "other"
]
JobWorkerPublicStatusPrerequisiteKindV1 = Literal[
    "it_stream_public_sync_matrix_ref",
    "it_stream_public_sync_qa_ref",
    "source_destination_public_view_matrix_ref",
    "source_destination_public_view_qa_ref",
    "plat_public_contract_matrix1_ref",
    "plat_public_contract_matrix2_ref",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "production_acceptance_matrix_ref",
    "shell_core_boundary_ref",
    "out_of_core_product_shell_boundary_ref",
    "deferred",
    "other",
]


class _JobWorkerPublicStatusFalseGateFieldsV1(TypedDict):
    pipeline_runtime_allowed: Literal[False]
    job_runtime_allowed: Literal[False]
    worker_runtime_allowed: Literal[False]
    worker_pool_runtime_allowed: Literal[False]
    queue_runtime_allowed: Literal[False]
    scheduler_runtime_allowed: Literal[False]
    cache_runtime_allowed: Literal[False]
    backpressure_runtime_allowed: Literal[False]
    retry_executor_allowed: Literal[False]
    replay_executor_allowed: Literal[False]
    dlq_runtime_allowed: Literal[False]
    visibility_timeout_runtime_allowed: Literal[False]
    it_stream_runtime_allowed: Literal[False]
    sync_runtime_allowed: Literal[False]
    stream_processor_allowed: Literal[False]
    event_bus_allowed: Literal[False]
    message_queue_allowed: Literal[False]
    source_runtime_allowed: Literal[False]
    destination_runtime_allowed: Literal[False]
    connector_runtime_allowed: Literal[False]
    connector_execution_allowed: Literal[False]
    source_ingestion_allowed: Literal[False]
    destination_write_allowed: Literal[False]
    plat_shell_runtime_allowed: Literal[False]
    public_api_runtime_allowed: Literal[False]
    http_route_allowed: Literal[False]
    graphql_route_allowed: Literal[False]
    web_ui_allowed: Literal[False]
    dashboard_allowed: Literal[False]
    account_runtime_allowed: Literal[False]
    tenant_runtime_allowed: Literal[False]
    billing_runtime_allowed: Literal[False]
    commercial_runtime_allowed: Literal[False]
    auth_runtime_allowed: Literal[False]
    credential_access_allowed: Literal[False]
    route_runtime_allowed: Literal[False]
    orchestration_runtime_allowed: Literal[False]
    production_acceptance_runtime_allowed: Literal[False]
    benchmark_runner_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_connection_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    parsed_output_allowed: Literal[False]
    markdown_output_allowed: Literal[False]


class _JobWorkerPublicStatusCommonRefV1(_JobWorkerPublicStatusFalseGateFieldsV1):
    schema_version: Literal[1]
    surface_kind: JobWorkerPublicStatusSurfaceKindV1
    entity_kind: JobWorkerPublicStatusEntityKindV1
    projection_kind: JobWorkerPublicStatusProjectionKindV1
    state_kind: JobWorkerPublicStatusStateKindV1
    visibility_kind: JobWorkerPublicStatusVisibilityKindV1
    decision_kind: JobWorkerPublicStatusDecisionKindV1
    review_status: JobWorkerPublicStatusReviewStatusV1
    it_stream_public_sync_matrix_ref: str
    it_stream_public_sync_qa_ref: str
    source_destination_public_view_matrix_ref: str
    source_destination_public_view_qa_ref: str
    plat_public_contract_matrix1_ref: str
    plat_public_contract_matrix2_ref: str
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    production_acceptance_matrix_ref: str
    metadata: NotRequired[Mapping[str, object]]


class JobWorkerPublicStatusSurfaceRefV1(_JobWorkerPublicStatusCommonRefV1):
    surface_ref: str


class PipelinePublicStatusRefV1(_JobWorkerPublicStatusCommonRefV1):
    pipeline_status_ref: str
    surface_ref: str


class JobPublicStatusRefV1(_JobWorkerPublicStatusCommonRefV1):
    job_status_ref: str
    pipeline_status_ref: str
    surface_ref: str


class WorkerPublicStatusRefV1(_JobWorkerPublicStatusCommonRefV1):
    worker_status_ref: str
    surface_ref: str


class CachePublicStatusRefV1(_JobWorkerPublicStatusCommonRefV1):
    cache_status_ref: str
    surface_ref: str


class BackpressurePublicStatusRefV1(_JobWorkerPublicStatusCommonRefV1):
    backpressure_status_ref: str
    surface_ref: str


class RetryDlqPublicStatusReviewRefV1(_JobWorkerPublicStatusCommonRefV1):
    retry_dlq_review_ref: str
    surface_ref: str


class JobWorkerStatusManifestRefV1(_JobWorkerPublicStatusCommonRefV1):
    status_manifest_ref: str
    surface_ref: str
    pipeline_status_refs: Sequence[str]
    job_status_refs: Sequence[str]
    worker_status_refs: Sequence[str]


class JobWorkerStatusProjectionRefV1(_JobWorkerPublicStatusCommonRefV1):
    status_projection_ref: str
    surface_ref: str
    status_manifest_refs: Sequence[str]


class JobWorkerPublicStatusReleaseGateRefV1(_JobWorkerPublicStatusCommonRefV1):
    release_gate_ref: str
    surface_ref: str
    release_gate_kind: JobWorkerPublicStatusReleaseGateKindV1


class JobWorkerPublicStatusGateV1(_JobWorkerPublicStatusFalseGateFieldsV1):
    schema_version: Literal[1]
    job_worker_public_status_gate_ref: str
    decision_kind: JobWorkerPublicStatusDecisionKindV1
    prerequisite_satisfied: Literal[False]
    surface_refs: Sequence[str]
    pipeline_status_refs: Sequence[str]
    job_status_refs: Sequence[str]
    worker_status_refs: Sequence[str]
    cache_status_refs: Sequence[str]
    backpressure_status_refs: Sequence[str]
    retry_dlq_review_refs: Sequence[str]
    status_manifest_refs: Sequence[str]
    status_projection_refs: Sequence[str]
    release_gate_refs: Sequence[str]
    prerequisite_refs: Sequence[str]
    metadata: NotRequired[Mapping[str, object]]


class JobWorkerPublicStatusBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    surface_refs: Sequence[JobWorkerPublicStatusSurfaceRefV1]
    pipeline_statuses: Sequence[PipelinePublicStatusRefV1]
    job_statuses: Sequence[JobPublicStatusRefV1]
    worker_statuses: Sequence[WorkerPublicStatusRefV1]
    cache_statuses: Sequence[CachePublicStatusRefV1]
    backpressure_statuses: Sequence[BackpressurePublicStatusRefV1]
    retry_dlq_reviews: Sequence[RetryDlqPublicStatusReviewRefV1]
    status_manifests: Sequence[JobWorkerStatusManifestRefV1]
    status_projections: Sequence[JobWorkerStatusProjectionRefV1]
    release_gates: Sequence[JobWorkerPublicStatusReleaseGateRefV1]
    gates: Sequence[JobWorkerPublicStatusGateV1]


_SURFACE_KINDS = {
    "pipeline_public_status_surface",
    "job_public_status_surface",
    "worker_public_status_surface",
    "cache_public_status_surface",
    "backpressure_public_status_surface",
    "retry_dlq_visibility_review_surface",
    "status_manifest_view",
    "status_projection_view",
    "job_worker_handoff_view",
    "release_gate_view",
    "shell_core_boundary_view",
    "deferred",
    "other",
}
_ENTITY_KINDS = {
    "pipeline_status_ref",
    "job_status_ref",
    "job_attempt_status_ref",
    "worker_status_ref",
    "worker_pool_status_ref",
    "cache_status_ref",
    "backpressure_status_ref",
    "retry_status_ref",
    "dlq_status_ref",
    "visibility_timeout_status_ref",
    "redacted_status_ref",
    "anonymized_status_ref",
    "deferred",
    "other",
}
_PROJECTION_KINDS = {
    "read_only_status_projection",
    "manifest_projection",
    "matrix_reference_projection",
    "handoff_reference_projection",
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
    "not_worker_available",
    "not_queue_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
}
_VISIBILITY_KINDS = {
    "internal_public_contract_only",
    "shell_visible_future",
    "api_visible_future",
    "artifact_manifest_visible_future",
    "redacted_public_view",
    "no_external_visibility",
    "deferred",
    "other",
}
_RELEASE_GATE_KINDS = {
    "status_surface_review_required",
    "job_boundary_review_required",
    "worker_boundary_review_required",
    "cache_boundary_review_required",
    "backpressure_boundary_review_required",
    "retry_dlq_review_required",
    "visibility_review_required",
    "schema_review_required",
    "backward_compatibility_review_required",
    "qa_review_required",
    "ci_review_required",
    "shell_core_boundary_review_required",
    "deferred",
    "other",
}
_DECISION_KINDS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_status_review",
    "requires_job_boundary_review",
    "requires_worker_boundary_review",
    "requires_cache_boundary_review",
    "requires_backpressure_boundary_review",
    "requires_retry_dlq_review",
    "requires_visibility_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
}
_REVIEW_STATUSES = {"planned", "review_required", "blocked", "deferred", "other"}
_FALSE_ONLY_FIELDS = (
    "pipeline_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "worker_pool_runtime_allowed",
    "queue_runtime_allowed",
    "scheduler_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "retry_executor_allowed",
    "replay_executor_allowed",
    "dlq_runtime_allowed",
    "visibility_timeout_runtime_allowed",
    "it_stream_runtime_allowed",
    "sync_runtime_allowed",
    "stream_processor_allowed",
    "event_bus_allowed",
    "message_queue_allowed",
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
    "route_runtime_allowed",
    "orchestration_runtime_allowed",
    "production_acceptance_runtime_allowed",
    "benchmark_runner_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
)
_COMMON_REF_KEYS = {
    "schema_version",
    "surface_kind",
    "entity_kind",
    "projection_kind",
    "state_kind",
    "visibility_kind",
    "decision_kind",
    "review_status",
    "it_stream_public_sync_matrix_ref",
    "it_stream_public_sync_qa_ref",
    "source_destination_public_view_matrix_ref",
    "source_destination_public_view_qa_ref",
    "plat_public_contract_matrix1_ref",
    "plat_public_contract_matrix2_ref",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "production_acceptance_matrix_ref",
    "metadata",
    *_FALSE_ONLY_FIELDS,
}
_MATERIAL_FIELD_NAMES = {
    "pipeline_runtime_payload",
    "job_payload",
    "job_runtime_payload",
    "worker_payload",
    "worker_runtime_payload",
    "worker_pool_payload",
    "queue_payload",
    "queue_runtime_payload",
    "scheduler_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "retry_executor_payload",
    "replay_executor_payload",
    "dlq_payload",
    "visibility_timeout_payload",
    "runtime_status_payload",
    "heartbeat_payload",
    "it_stream_runtime_payload",
    "sync_runtime_payload",
    "stream_payload",
    "stream_processor_payload",
    "event_bus_payload",
    "message_queue_payload",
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
    "source_document_payload",
    "destination_artifact_payload",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "model_output",
    "provider_response",
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "route_execution_payload",
    "orchestration_runtime_config",
    "production_acceptance_runtime_payload",
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "api_key",
    "token",
    "secret",
    "credential",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
_POSITIVE_DECISION_VALUES = {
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
    "connector_ready",
    "job_ready",
    "worker_ready",
    "queue_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_SAFE_REF_RE = re.compile(r"^[a-z0-9][a-z0-9_:-]{2,127}$")
_PATH_OR_URL_RE = re.compile(r"(://|\\\\|/|[A-Za-z]:\\)")
_REQUIRED_PREREQUISITE_REFS = {
    "p6k_it_stream_public_sync1_matrix_ref",
    "p6k_it_stream_public_sync_qa1_ref",
    "p6k_src_dest_public_view1_matrix_ref",
    "p6k_src_dest_public_view_qa1_ref",
    "p6k_plat_public_contract1_matrix_ref",
    "p6k_plat_public_contract2_matrix_ref",
    "p6k_route_capability1_matrix_ref",
    "p6k_doc_runtime_orchestration1_matrix_ref",
    "p6k_production_acceptance1_matrix_ref",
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
    if value != JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION:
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
    if value in _POSITIVE_DECISION_VALUES:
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
    _validate_literal("projection_kind", value.get("projection_kind"), _PROJECTION_KINDS)
    _validate_literal("state_kind", value.get("state_kind"), _STATE_KINDS)
    _validate_literal("visibility_kind", value.get("visibility_kind"), _VISIBILITY_KINDS)
    _validate_literal("decision_kind", value.get("decision_kind"), _DECISION_KINDS)
    _validate_literal("review_status", value.get("review_status"), _REVIEW_STATUSES)
    for field in (
        "it_stream_public_sync_matrix_ref",
        "it_stream_public_sync_qa_ref",
        "source_destination_public_view_matrix_ref",
        "source_destination_public_view_qa_ref",
        "plat_public_contract_matrix1_ref",
        "plat_public_contract_matrix2_ref",
        "route_capability_matrix_ref",
        "doc_runtime_orchestration_matrix_ref",
        "production_acceptance_matrix_ref",
    ):
        _validate_safe_ref(field, value.get(field))
    _validate_false_only(value)
    _validate_metadata(value)


def _ensure_unique(field: str, refs: Sequence[str]) -> None:
    if len(set(refs)) != len(refs):
        raise ValueError(f"{field} contains duplicate refs")


def validate_job_worker_public_status_surface_ref_v1(
    value: object,
) -> JobWorkerPublicStatusSurfaceRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"surface_ref"})
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("JobWorkerPublicStatusSurfaceRefV1", dict(mapping))


def validate_pipeline_public_status_ref_v1(value: object) -> PipelinePublicStatusRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"pipeline_status_ref", "surface_ref"})
    _validate_safe_ref("pipeline_status_ref", mapping.get("pipeline_status_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("PipelinePublicStatusRefV1", dict(mapping))


def validate_job_public_status_ref_v1(value: object) -> JobPublicStatusRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS | {"job_status_ref", "pipeline_status_ref", "surface_ref"},
    )
    _validate_safe_ref("job_status_ref", mapping.get("job_status_ref"))
    _validate_safe_ref("pipeline_status_ref", mapping.get("pipeline_status_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("JobPublicStatusRefV1", dict(mapping))


def validate_worker_public_status_ref_v1(value: object) -> WorkerPublicStatusRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"worker_status_ref", "surface_ref"})
    _validate_safe_ref("worker_status_ref", mapping.get("worker_status_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("WorkerPublicStatusRefV1", dict(mapping))


def validate_cache_public_status_ref_v1(value: object) -> CachePublicStatusRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"cache_status_ref", "surface_ref"})
    _validate_safe_ref("cache_status_ref", mapping.get("cache_status_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("CachePublicStatusRefV1", dict(mapping))


def validate_backpressure_public_status_ref_v1(
    value: object,
) -> BackpressurePublicStatusRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"backpressure_status_ref", "surface_ref"})
    _validate_safe_ref("backpressure_status_ref", mapping.get("backpressure_status_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("BackpressurePublicStatusRefV1", dict(mapping))


def validate_retry_dlq_public_status_review_ref_v1(
    value: object,
) -> RetryDlqPublicStatusReviewRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"retry_dlq_review_ref", "surface_ref"})
    _validate_safe_ref("retry_dlq_review_ref", mapping.get("retry_dlq_review_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("RetryDlqPublicStatusReviewRefV1", dict(mapping))


def validate_job_worker_status_manifest_ref_v1(value: object) -> JobWorkerStatusManifestRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS
        | {
            "status_manifest_ref",
            "surface_ref",
            "pipeline_status_refs",
            "job_status_refs",
            "worker_status_refs",
        },
    )
    _validate_safe_ref("status_manifest_ref", mapping.get("status_manifest_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_ref_list("pipeline_status_refs", mapping.get("pipeline_status_refs"))
    _validate_ref_list("job_status_refs", mapping.get("job_status_refs"))
    _validate_ref_list("worker_status_refs", mapping.get("worker_status_refs"))
    return cast("JobWorkerStatusManifestRefV1", dict(mapping))


def validate_job_worker_status_projection_ref_v1(value: object) -> JobWorkerStatusProjectionRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS | {"status_projection_ref", "surface_ref", "status_manifest_refs"},
    )
    _validate_safe_ref("status_projection_ref", mapping.get("status_projection_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_ref_list("status_manifest_refs", mapping.get("status_manifest_refs"))
    return cast("JobWorkerStatusProjectionRefV1", dict(mapping))


def validate_job_worker_public_status_release_gate_ref_v1(
    value: object,
) -> JobWorkerPublicStatusReleaseGateRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping, _COMMON_REF_KEYS | {"release_gate_ref", "surface_ref", "release_gate_kind"}
    )
    _validate_literal("release_gate_kind", mapping.get("release_gate_kind"), _RELEASE_GATE_KINDS)
    _validate_safe_ref("release_gate_ref", mapping.get("release_gate_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("JobWorkerPublicStatusReleaseGateRefV1", dict(mapping))


def validate_job_worker_public_status_gate_v1(value: object) -> JobWorkerPublicStatusGateV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "job_worker_public_status_gate_ref",
        "decision_kind",
        "prerequisite_satisfied",
        "surface_refs",
        "pipeline_status_refs",
        "job_status_refs",
        "worker_status_refs",
        "cache_status_refs",
        "backpressure_status_refs",
        "retry_dlq_review_refs",
        "status_manifest_refs",
        "status_projection_refs",
        "release_gate_refs",
        "prerequisite_refs",
        "metadata",
        *_FALSE_ONLY_FIELDS,
    }
    _reject_material_keys(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))
    _validate_safe_ref(
        "job_worker_public_status_gate_ref", mapping.get("job_worker_public_status_gate_ref")
    )
    _validate_literal("decision_kind", mapping.get("decision_kind"), _DECISION_KINDS)
    _validate_false_only(mapping)
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    for field in (
        "surface_refs",
        "pipeline_status_refs",
        "job_status_refs",
        "worker_status_refs",
        "cache_status_refs",
        "backpressure_status_refs",
        "retry_dlq_review_refs",
        "status_manifest_refs",
        "status_projection_refs",
        "release_gate_refs",
    ):
        _validate_ref_list(field, mapping.get(field))
    prerequisites = set(_validate_ref_list("prerequisite_refs", mapping.get("prerequisite_refs")))
    missing = _REQUIRED_PREREQUISITE_REFS - prerequisites
    if missing:
        raise ValueError(f"missing prerequisite refs: {sorted(missing)}")
    _validate_metadata(mapping)
    return cast("JobWorkerPublicStatusGateV1", dict(mapping))


def validate_job_worker_public_status_boundary_set_v1(
    value: object,
) -> JobWorkerPublicStatusBoundarySetV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "surface_refs",
        "pipeline_statuses",
        "job_statuses",
        "worker_statuses",
        "cache_statuses",
        "backpressure_statuses",
        "retry_dlq_reviews",
        "status_manifests",
        "status_projections",
        "release_gates",
        "gates",
    }
    _reject_material_keys(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))
    surfaces = [
        validate_job_worker_public_status_surface_ref_v1(item)
        for item in _require_sequence("surface_refs", mapping.get("surface_refs"))
    ]
    pipelines = [
        validate_pipeline_public_status_ref_v1(item)
        for item in _require_sequence("pipeline_statuses", mapping.get("pipeline_statuses"))
    ]
    jobs = [
        validate_job_public_status_ref_v1(item)
        for item in _require_sequence("job_statuses", mapping.get("job_statuses"))
    ]
    workers = [
        validate_worker_public_status_ref_v1(item)
        for item in _require_sequence("worker_statuses", mapping.get("worker_statuses"))
    ]
    caches = [
        validate_cache_public_status_ref_v1(item)
        for item in _require_sequence("cache_statuses", mapping.get("cache_statuses"))
    ]
    backpressures = [
        validate_backpressure_public_status_ref_v1(item)
        for item in _require_sequence("backpressure_statuses", mapping.get("backpressure_statuses"))
    ]
    retry_reviews = [
        validate_retry_dlq_public_status_review_ref_v1(item)
        for item in _require_sequence("retry_dlq_reviews", mapping.get("retry_dlq_reviews"))
    ]
    manifests = [
        validate_job_worker_status_manifest_ref_v1(item)
        for item in _require_sequence("status_manifests", mapping.get("status_manifests"))
    ]
    projections = [
        validate_job_worker_status_projection_ref_v1(item)
        for item in _require_sequence("status_projections", mapping.get("status_projections"))
    ]
    releases = [
        validate_job_worker_public_status_release_gate_ref_v1(item)
        for item in _require_sequence("release_gates", mapping.get("release_gates"))
    ]
    gates = [
        validate_job_worker_public_status_gate_v1(item)
        for item in _require_sequence("gates", mapping.get("gates"))
    ]
    refs_by_field = {
        "surface_refs": [item["surface_ref"] for item in surfaces],
        "pipeline_status_refs": [item["pipeline_status_ref"] for item in pipelines],
        "job_status_refs": [item["job_status_ref"] for item in jobs],
        "worker_status_refs": [item["worker_status_ref"] for item in workers],
        "cache_status_refs": [item["cache_status_ref"] for item in caches],
        "backpressure_status_refs": [item["backpressure_status_ref"] for item in backpressures],
        "retry_dlq_review_refs": [item["retry_dlq_review_ref"] for item in retry_reviews],
        "status_manifest_refs": [item["status_manifest_ref"] for item in manifests],
        "status_projection_refs": [item["status_projection_ref"] for item in projections],
        "release_gate_refs": [item["release_gate_ref"] for item in releases],
    }
    for field, refs in refs_by_field.items():
        _ensure_unique(field, refs)
    for gate in gates:
        gate_mapping = cast("Mapping[str, object]", gate)
        for field, refs in refs_by_field.items():
            gate_refs = set(_validate_ref_list(field, gate_mapping.get(field)))
            missing = set(refs) - gate_refs
            if missing:
                raise ValueError(f"gate missing {field}: {sorted(missing)}")
    return cast("JobWorkerPublicStatusBoundarySetV1", dict(mapping))


def canonical_job_worker_public_status_surface_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_job_worker_public_status_surface_ref_v1(value))


def canonical_pipeline_public_status_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_pipeline_public_status_ref_v1(value))


def canonical_job_public_status_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_job_public_status_ref_v1(value))


def canonical_worker_public_status_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_worker_public_status_ref_v1(value))


def canonical_cache_public_status_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_cache_public_status_ref_v1(value))


def canonical_backpressure_public_status_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_backpressure_public_status_ref_v1(value))


def canonical_retry_dlq_public_status_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_retry_dlq_public_status_review_ref_v1(value))


def canonical_job_worker_status_manifest_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_job_worker_status_manifest_ref_v1(value))


def canonical_job_worker_status_projection_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_job_worker_status_projection_ref_v1(value))


def canonical_job_worker_public_status_release_gate_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_job_worker_public_status_release_gate_ref_v1(value))


def canonical_job_worker_public_status_gate_json_v1(value: object) -> str:
    return _canonical_json_text(validate_job_worker_public_status_gate_v1(value))


def canonical_job_worker_public_status_boundary_set_json_v1(value: object) -> str:
    return _canonical_json_text(validate_job_worker_public_status_boundary_set_v1(value))


def sha256_job_worker_public_status_surface_ref_v1(value: object) -> str:
    return _sha256_text(canonical_job_worker_public_status_surface_ref_json_v1(value))


def sha256_pipeline_public_status_ref_v1(value: object) -> str:
    return _sha256_text(canonical_pipeline_public_status_ref_json_v1(value))


def sha256_job_public_status_ref_v1(value: object) -> str:
    return _sha256_text(canonical_job_public_status_ref_json_v1(value))


def sha256_worker_public_status_ref_v1(value: object) -> str:
    return _sha256_text(canonical_worker_public_status_ref_json_v1(value))


def sha256_cache_public_status_ref_v1(value: object) -> str:
    return _sha256_text(canonical_cache_public_status_ref_json_v1(value))


def sha256_backpressure_public_status_ref_v1(value: object) -> str:
    return _sha256_text(canonical_backpressure_public_status_ref_json_v1(value))


def sha256_retry_dlq_public_status_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_retry_dlq_public_status_review_ref_json_v1(value))


def sha256_job_worker_status_manifest_ref_v1(value: object) -> str:
    return _sha256_text(canonical_job_worker_status_manifest_ref_json_v1(value))


def sha256_job_worker_status_projection_ref_v1(value: object) -> str:
    return _sha256_text(canonical_job_worker_status_projection_ref_json_v1(value))


def sha256_job_worker_public_status_release_gate_ref_v1(value: object) -> str:
    return _sha256_text(canonical_job_worker_public_status_release_gate_ref_json_v1(value))


def sha256_job_worker_public_status_gate_v1(value: object) -> str:
    return _sha256_text(canonical_job_worker_public_status_gate_json_v1(value))


def sha256_job_worker_public_status_boundary_set_v1(value: object) -> str:
    return _sha256_text(canonical_job_worker_public_status_boundary_set_json_v1(value))
