from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

IT_STREAM_PUBLIC_SYNC_PLAN_SCHEMA_VERSION: Literal[1] = 1

ItStreamPublicSyncSurfaceKindV1 = Literal[
    "it_stream_public_sync_surface",
    "structured_sync_identity_view",
    "sync_batch_view",
    "sync_item_view",
    "source_destination_handoff_view",
    "sync_manifest_view",
    "sync_status_projection_view",
    "ordering_review_view",
    "idempotency_review_view",
    "retry_replay_review_view",
    "visibility_review_view",
    "release_gate_view",
    "shell_core_boundary_view",
    "deferred",
    "other",
]
ItStreamPublicSyncIdentityKindV1 = Literal[
    "sync_surface_identity_ref",
    "sync_batch_identity_ref",
    "sync_item_identity_ref",
    "source_handoff_identity_ref",
    "destination_handoff_identity_ref",
    "source_destination_join_identity_ref",
    "redacted_sync_identity_ref",
    "anonymized_sync_identity_ref",
    "deferred",
    "other",
]
ItStreamPublicSyncProjectionKindV1 = Literal[
    "read_only_sync_projection",
    "read_only_status_projection",
    "manifest_projection",
    "matrix_reference_projection",
    "handoff_reference_projection",
    "no_runtime_projection",
    "deferred",
    "other",
]
ItStreamPublicSyncStatusKindV1 = Literal[
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "unavailable",
    "not_runtime_available",
    "not_connector_available",
    "not_stream_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
]
ItStreamPublicSyncOrderingKindV1 = Literal[
    "ordering_review_required",
    "idempotency_review_required",
    "replay_review_required",
    "retry_review_required",
    "dedupe_review_required",
    "consistency_review_required",
    "no_runtime_ordering",
    "deferred",
    "other",
]
ItStreamPublicSyncRetryKindV1 = Literal[
    "retry_policy_review_required",
    "replay_policy_review_required",
    "dead_letter_review_required",
    "visibility_timeout_review_required",
    "backpressure_review_required",
    "no_runtime_retry",
    "deferred",
    "other",
]
ItStreamPublicSyncVisibilityKindV1 = Literal[
    "internal_public_contract_only",
    "shell_visible_future",
    "api_visible_future",
    "artifact_manifest_visible_future",
    "redacted_public_view",
    "no_external_visibility",
    "deferred",
    "other",
]
ItStreamPublicSyncReleaseGateKindV1 = Literal[
    "sync_surface_review_required",
    "source_destination_handoff_review_required",
    "ordering_review_required",
    "idempotency_review_required",
    "retry_replay_review_required",
    "visibility_review_required",
    "schema_review_required",
    "backward_compatibility_review_required",
    "qa_review_required",
    "ci_review_required",
    "shell_core_boundary_review_required",
    "deferred",
    "other",
]
ItStreamPublicSyncDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_sync_review",
    "requires_source_destination_handoff_review",
    "requires_ordering_review",
    "requires_idempotency_review",
    "requires_retry_review",
    "requires_visibility_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
]
ItStreamPublicSyncReviewStatusV1 = Literal[
    "planned", "review_required", "blocked", "deferred", "other"
]
ItStreamPublicSyncPrerequisiteKindV1 = Literal[
    "source_destination_public_view_matrix_ref",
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


class _ItStreamPublicSyncFalseGateFieldsV1(TypedDict):
    it_stream_runtime_allowed: Literal[False]
    sync_runtime_allowed: Literal[False]
    stream_processor_allowed: Literal[False]
    event_bus_allowed: Literal[False]
    message_queue_allowed: Literal[False]
    scheduler_allowed: Literal[False]
    retry_executor_allowed: Literal[False]
    replay_executor_allowed: Literal[False]
    source_runtime_allowed: Literal[False]
    destination_runtime_allowed: Literal[False]
    connector_runtime_allowed: Literal[False]
    connector_execution_allowed: Literal[False]
    source_ingestion_allowed: Literal[False]
    destination_write_allowed: Literal[False]
    workflow_runtime_allowed: Literal[False]
    job_runtime_allowed: Literal[False]
    worker_runtime_allowed: Literal[False]
    cache_runtime_allowed: Literal[False]
    backpressure_runtime_allowed: Literal[False]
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


class _ItStreamPublicSyncCommonRefV1(_ItStreamPublicSyncFalseGateFieldsV1):
    schema_version: Literal[1]
    surface_kind: ItStreamPublicSyncSurfaceKindV1
    identity_kind: ItStreamPublicSyncIdentityKindV1
    projection_kind: ItStreamPublicSyncProjectionKindV1
    status_kind: ItStreamPublicSyncStatusKindV1
    ordering_kind: ItStreamPublicSyncOrderingKindV1
    retry_kind: ItStreamPublicSyncRetryKindV1
    visibility_kind: ItStreamPublicSyncVisibilityKindV1
    decision_kind: ItStreamPublicSyncDecisionKindV1
    review_status: ItStreamPublicSyncReviewStatusV1
    source_destination_public_view_matrix_ref: str
    plat_public_contract_matrix1_ref: str
    plat_public_contract_matrix2_ref: str
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    production_acceptance_matrix_ref: str
    metadata: NotRequired[Mapping[str, object]]


class ItStreamPublicSyncSurfaceRefV1(_ItStreamPublicSyncCommonRefV1):
    surface_ref: str


class ItStreamStructuredSyncIdentityRefV1(_ItStreamPublicSyncCommonRefV1):
    sync_identity_ref: str
    surface_ref: str


class ItStreamSyncBatchRefV1(_ItStreamPublicSyncCommonRefV1):
    sync_batch_ref: str
    sync_identity_ref: str
    surface_ref: str


class ItStreamSyncItemRefV1(_ItStreamPublicSyncCommonRefV1):
    sync_item_ref: str
    sync_batch_ref: str
    surface_ref: str


class ItStreamSourceDestinationHandoffRefV1(_ItStreamPublicSyncCommonRefV1):
    handoff_ref: str
    surface_ref: str
    source_destination_identity_refs: Sequence[str]


class ItStreamSyncManifestRefV1(_ItStreamPublicSyncCommonRefV1):
    sync_manifest_ref: str
    surface_ref: str
    sync_batch_refs: Sequence[str]
    sync_item_refs: Sequence[str]


class ItStreamSyncStatusProjectionRefV1(_ItStreamPublicSyncCommonRefV1):
    sync_status_projection_ref: str
    surface_ref: str
    sync_batch_refs: Sequence[str]


class ItStreamOrderingReviewRefV1(_ItStreamPublicSyncCommonRefV1):
    ordering_review_ref: str
    surface_ref: str


class ItStreamIdempotencyReviewRefV1(_ItStreamPublicSyncCommonRefV1):
    idempotency_review_ref: str
    surface_ref: str


class ItStreamRetryReviewRefV1(_ItStreamPublicSyncCommonRefV1):
    retry_review_ref: str
    surface_ref: str


class ItStreamPublicSyncReleaseGateRefV1(_ItStreamPublicSyncCommonRefV1):
    release_gate_ref: str
    surface_ref: str
    release_gate_kind: ItStreamPublicSyncReleaseGateKindV1


class ItStreamPublicSyncGateV1(_ItStreamPublicSyncFalseGateFieldsV1):
    schema_version: Literal[1]
    it_stream_public_sync_gate_ref: str
    decision_kind: ItStreamPublicSyncDecisionKindV1
    prerequisite_satisfied: Literal[False]
    surface_refs: Sequence[str]
    sync_identity_refs: Sequence[str]
    sync_batch_refs: Sequence[str]
    sync_item_refs: Sequence[str]
    handoff_refs: Sequence[str]
    sync_manifest_refs: Sequence[str]
    sync_status_projection_refs: Sequence[str]
    ordering_review_refs: Sequence[str]
    idempotency_review_refs: Sequence[str]
    retry_review_refs: Sequence[str]
    release_gate_refs: Sequence[str]
    prerequisite_refs: Sequence[str]
    metadata: NotRequired[Mapping[str, object]]


class ItStreamPublicSyncBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    surface_refs: Sequence[ItStreamPublicSyncSurfaceRefV1]
    sync_identities: Sequence[ItStreamStructuredSyncIdentityRefV1]
    sync_batches: Sequence[ItStreamSyncBatchRefV1]
    sync_items: Sequence[ItStreamSyncItemRefV1]
    handoffs: Sequence[ItStreamSourceDestinationHandoffRefV1]
    sync_manifests: Sequence[ItStreamSyncManifestRefV1]
    status_projections: Sequence[ItStreamSyncStatusProjectionRefV1]
    ordering_reviews: Sequence[ItStreamOrderingReviewRefV1]
    idempotency_reviews: Sequence[ItStreamIdempotencyReviewRefV1]
    retry_reviews: Sequence[ItStreamRetryReviewRefV1]
    release_gates: Sequence[ItStreamPublicSyncReleaseGateRefV1]
    gates: Sequence[ItStreamPublicSyncGateV1]


_SURFACE_KINDS = {
    "it_stream_public_sync_surface",
    "structured_sync_identity_view",
    "sync_batch_view",
    "sync_item_view",
    "source_destination_handoff_view",
    "sync_manifest_view",
    "sync_status_projection_view",
    "ordering_review_view",
    "idempotency_review_view",
    "retry_replay_review_view",
    "visibility_review_view",
    "release_gate_view",
    "shell_core_boundary_view",
    "deferred",
    "other",
}
_IDENTITY_KINDS = {
    "sync_surface_identity_ref",
    "sync_batch_identity_ref",
    "sync_item_identity_ref",
    "source_handoff_identity_ref",
    "destination_handoff_identity_ref",
    "source_destination_join_identity_ref",
    "redacted_sync_identity_ref",
    "anonymized_sync_identity_ref",
    "deferred",
    "other",
}
_PROJECTION_KINDS = {
    "read_only_sync_projection",
    "read_only_status_projection",
    "manifest_projection",
    "matrix_reference_projection",
    "handoff_reference_projection",
    "no_runtime_projection",
    "deferred",
    "other",
}
_STATUS_KINDS = {
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "unavailable",
    "not_runtime_available",
    "not_connector_available",
    "not_stream_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
}
_ORDERING_KINDS = {
    "ordering_review_required",
    "idempotency_review_required",
    "replay_review_required",
    "retry_review_required",
    "dedupe_review_required",
    "consistency_review_required",
    "no_runtime_ordering",
    "deferred",
    "other",
}
_RETRY_KINDS = {
    "retry_policy_review_required",
    "replay_policy_review_required",
    "dead_letter_review_required",
    "visibility_timeout_review_required",
    "backpressure_review_required",
    "no_runtime_retry",
    "deferred",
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
    "sync_surface_review_required",
    "source_destination_handoff_review_required",
    "ordering_review_required",
    "idempotency_review_required",
    "retry_replay_review_required",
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
    "requires_sync_review",
    "requires_source_destination_handoff_review",
    "requires_ordering_review",
    "requires_idempotency_review",
    "requires_retry_review",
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
    "it_stream_runtime_allowed",
    "sync_runtime_allowed",
    "stream_processor_allowed",
    "event_bus_allowed",
    "message_queue_allowed",
    "scheduler_allowed",
    "retry_executor_allowed",
    "replay_executor_allowed",
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "connector_runtime_allowed",
    "connector_execution_allowed",
    "source_ingestion_allowed",
    "destination_write_allowed",
    "workflow_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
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
    "identity_kind",
    "projection_kind",
    "status_kind",
    "ordering_kind",
    "retry_kind",
    "visibility_kind",
    "decision_kind",
    "review_status",
    "source_destination_public_view_matrix_ref",
    "plat_public_contract_matrix1_ref",
    "plat_public_contract_matrix2_ref",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "production_acceptance_matrix_ref",
    "metadata",
    *_FALSE_ONLY_FIELDS,
}
_MATERIAL_FIELD_NAMES = {
    "it_stream_runtime_payload",
    "sync_runtime_payload",
    "stream_processor_payload",
    "event_bus_payload",
    "message_queue_payload",
    "scheduler_payload",
    "retry_executor_payload",
    "replay_executor_payload",
    "ordering_execution_payload",
    "idempotency_execution_payload",
    "source_connector_payload",
    "destination_connector_payload",
    "connector_execution_payload",
    "source_ingestion_payload",
    "destination_write_payload",
    "workflow_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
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
    "stream_ready",
    "sync_ready",
    "worker_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_SECRET_MARKERS = ("api_key", "token", "secret", "credential")
_SAFE_REF_RE = re.compile(r"^[a-z0-9][a-z0-9_:-]{2,127}$")
_PATH_OR_URL_RE = re.compile(r"(://|\\\\|/|[A-Za-z]:\\)")
_REQUIRED_PREREQUISITE_REFS = {
    "p6k_src_dest_public_view1_matrix_ref",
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
    if value != IT_STREAM_PUBLIC_SYNC_PLAN_SCHEMA_VERSION:
        raise ValueError("unsupported schema_version")


def _validate_safe_ref(field: str, value: object) -> str:
    if not isinstance(value, str) or not _SAFE_REF_RE.fullmatch(value):
        raise ValueError(f"{field} must be a safe opaque ref")
    if _PATH_OR_URL_RE.search(value):
        raise ValueError(f"{field} must not contain paths or URLs")
    return value


def _validate_ref_list(field: str, value: object) -> list[str]:
    refs = [_validate_safe_ref(field, item) for item in _require_sequence(field, value)]
    if len(set(refs)) != len(refs):
        raise ValueError(f"{field} must not contain duplicates")
    return refs


def _validate_literal(field: str, value: object, allowed: set[str]) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string literal")
    if value in _POSITIVE_DECISION_VALUES:
        raise ValueError(f"{field} must not imply approval or readiness")
    if value not in allowed:
        raise ValueError(f"unsupported {field}: {value}")
    return value


def _contains_secret_like(value: str) -> bool:
    normalized = value.lower()
    return any(marker in normalized for marker in _SECRET_MARKERS)


def _is_forbidden_key(key: str) -> bool:
    if key in _FALSE_ONLY_FIELDS:
        return False
    return key in _MATERIAL_FIELD_NAMES or _contains_secret_like(key)


def _find_forbidden_nested_key(value: object) -> str | None:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        for key, nested in mapping.items():
            if isinstance(key, str) and _is_forbidden_key(key):
                return key
            found = _find_forbidden_nested_key(nested)
            if found is not None:
                return found
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            found = _find_forbidden_nested_key(nested)
            if found is not None:
                return found
    elif isinstance(value, str) and _PATH_OR_URL_RE.search(value):
        return value
    return None


def _reject_material_keys(value: Mapping[str, object]) -> None:
    for key in value:
        if _is_forbidden_key(key):
            raise ValueError(f"material or secret field is not allowed: {key}")
    for key, nested in value.items():
        found = _find_forbidden_nested_key(nested)
        if found is not None:
            raise ValueError(f"material or secret nested field is not allowed: {key}.{found}")


def _validate_allowed_keys(value: Mapping[str, object], allowed: set[str]) -> None:
    unexpected = set(value) - allowed
    if unexpected:
        raise ValueError(f"unsupported fields: {sorted(unexpected)}")


def _validate_false_only(value: Mapping[str, object]) -> None:
    for field in _FALSE_ONLY_FIELDS:
        if value.get(field) is not False:
            raise ValueError(f"{field} must be false")
    if value.get("prerequisite_satisfied", False) is not False:
        raise ValueError("prerequisite_satisfied must be false when present")


def _validate_metadata(value: Mapping[str, object]) -> None:
    metadata = value.get("metadata")
    if metadata is None:
        return
    if not isinstance(metadata, Mapping):
        raise ValueError("metadata must be a mapping when present")
    _reject_material_keys(cast("Mapping[str, object]", metadata))


def _validate_common_ref(value: Mapping[str, object], allowed: set[str]) -> None:
    _reject_material_keys(value)
    _validate_allowed_keys(value, allowed)
    _validate_schema_version(value.get("schema_version"))
    _validate_literal("surface_kind", value.get("surface_kind"), _SURFACE_KINDS)
    _validate_literal("identity_kind", value.get("identity_kind"), _IDENTITY_KINDS)
    _validate_literal("projection_kind", value.get("projection_kind"), _PROJECTION_KINDS)
    _validate_literal("status_kind", value.get("status_kind"), _STATUS_KINDS)
    _validate_literal("ordering_kind", value.get("ordering_kind"), _ORDERING_KINDS)
    _validate_literal("retry_kind", value.get("retry_kind"), _RETRY_KINDS)
    _validate_literal("visibility_kind", value.get("visibility_kind"), _VISIBILITY_KINDS)
    _validate_literal("decision_kind", value.get("decision_kind"), _DECISION_KINDS)
    _validate_literal("review_status", value.get("review_status"), _REVIEW_STATUSES)
    for field in (
        "source_destination_public_view_matrix_ref",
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


def validate_it_stream_public_sync_surface_ref_v1(value: object) -> ItStreamPublicSyncSurfaceRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"surface_ref"})
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("ItStreamPublicSyncSurfaceRefV1", dict(mapping))


def validate_it_stream_structured_sync_identity_ref_v1(
    value: object,
) -> ItStreamStructuredSyncIdentityRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"sync_identity_ref", "surface_ref"})
    _validate_safe_ref("sync_identity_ref", mapping.get("sync_identity_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("ItStreamStructuredSyncIdentityRefV1", dict(mapping))


def validate_it_stream_sync_batch_ref_v1(value: object) -> ItStreamSyncBatchRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS | {"sync_batch_ref", "sync_identity_ref", "surface_ref"},
    )
    _validate_safe_ref("sync_batch_ref", mapping.get("sync_batch_ref"))
    _validate_safe_ref("sync_identity_ref", mapping.get("sync_identity_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("ItStreamSyncBatchRefV1", dict(mapping))


def validate_it_stream_sync_item_ref_v1(value: object) -> ItStreamSyncItemRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS | {"sync_item_ref", "sync_batch_ref", "surface_ref"},
    )
    _validate_safe_ref("sync_item_ref", mapping.get("sync_item_ref"))
    _validate_safe_ref("sync_batch_ref", mapping.get("sync_batch_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("ItStreamSyncItemRefV1", dict(mapping))


def validate_it_stream_source_destination_handoff_ref_v1(
    value: object,
) -> ItStreamSourceDestinationHandoffRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS | {"handoff_ref", "surface_ref", "source_destination_identity_refs"},
    )
    _validate_safe_ref("handoff_ref", mapping.get("handoff_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_ref_list(
        "source_destination_identity_refs", mapping.get("source_destination_identity_refs")
    )
    return cast("ItStreamSourceDestinationHandoffRefV1", dict(mapping))


def validate_it_stream_sync_manifest_ref_v1(value: object) -> ItStreamSyncManifestRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS
        | {"sync_manifest_ref", "surface_ref", "sync_batch_refs", "sync_item_refs"},
    )
    _validate_safe_ref("sync_manifest_ref", mapping.get("sync_manifest_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_ref_list("sync_batch_refs", mapping.get("sync_batch_refs"))
    _validate_ref_list("sync_item_refs", mapping.get("sync_item_refs"))
    return cast("ItStreamSyncManifestRefV1", dict(mapping))


def validate_it_stream_sync_status_projection_ref_v1(
    value: object,
) -> ItStreamSyncStatusProjectionRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS | {"sync_status_projection_ref", "surface_ref", "sync_batch_refs"},
    )
    _validate_safe_ref("sync_status_projection_ref", mapping.get("sync_status_projection_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_ref_list("sync_batch_refs", mapping.get("sync_batch_refs"))
    return cast("ItStreamSyncStatusProjectionRefV1", dict(mapping))


def validate_it_stream_ordering_review_ref_v1(value: object) -> ItStreamOrderingReviewRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"ordering_review_ref", "surface_ref"})
    _validate_safe_ref("ordering_review_ref", mapping.get("ordering_review_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("ItStreamOrderingReviewRefV1", dict(mapping))


def validate_it_stream_idempotency_review_ref_v1(
    value: object,
) -> ItStreamIdempotencyReviewRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"idempotency_review_ref", "surface_ref"})
    _validate_safe_ref("idempotency_review_ref", mapping.get("idempotency_review_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("ItStreamIdempotencyReviewRefV1", dict(mapping))


def validate_it_stream_retry_review_ref_v1(value: object) -> ItStreamRetryReviewRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"retry_review_ref", "surface_ref"})
    _validate_safe_ref("retry_review_ref", mapping.get("retry_review_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("ItStreamRetryReviewRefV1", dict(mapping))


def validate_it_stream_public_sync_release_gate_ref_v1(
    value: object,
) -> ItStreamPublicSyncReleaseGateRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping, _COMMON_REF_KEYS | {"release_gate_ref", "surface_ref", "release_gate_kind"}
    )
    _validate_safe_ref("release_gate_ref", mapping.get("release_gate_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_literal("release_gate_kind", mapping.get("release_gate_kind"), _RELEASE_GATE_KINDS)
    return cast("ItStreamPublicSyncReleaseGateRefV1", dict(mapping))


def validate_it_stream_public_sync_gate_v1(value: object) -> ItStreamPublicSyncGateV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "it_stream_public_sync_gate_ref",
        "decision_kind",
        "prerequisite_satisfied",
        "surface_refs",
        "sync_identity_refs",
        "sync_batch_refs",
        "sync_item_refs",
        "handoff_refs",
        "sync_manifest_refs",
        "sync_status_projection_refs",
        "ordering_review_refs",
        "idempotency_review_refs",
        "retry_review_refs",
        "release_gate_refs",
        "prerequisite_refs",
        "metadata",
        *_FALSE_ONLY_FIELDS,
    }
    _reject_material_keys(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))
    _validate_safe_ref(
        "it_stream_public_sync_gate_ref", mapping.get("it_stream_public_sync_gate_ref")
    )
    _validate_literal("decision_kind", mapping.get("decision_kind"), _DECISION_KINDS)
    _validate_false_only(mapping)
    prerequisite_refs = set(
        _validate_ref_list("prerequisite_refs", mapping.get("prerequisite_refs"))
    )
    missing = _REQUIRED_PREREQUISITE_REFS - prerequisite_refs
    if missing:
        raise ValueError(f"missing prerequisite refs: {sorted(missing)}")
    for field in (
        "surface_refs",
        "sync_identity_refs",
        "sync_batch_refs",
        "sync_item_refs",
        "handoff_refs",
        "sync_manifest_refs",
        "sync_status_projection_refs",
        "ordering_review_refs",
        "idempotency_review_refs",
        "retry_review_refs",
        "release_gate_refs",
    ):
        _validate_ref_list(field, mapping.get(field))
    _validate_metadata(mapping)
    return cast("ItStreamPublicSyncGateV1", dict(mapping))


def validate_it_stream_public_sync_boundary_set_v1(
    value: object,
) -> ItStreamPublicSyncBoundarySetV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "surface_refs",
        "sync_identities",
        "sync_batches",
        "sync_items",
        "handoffs",
        "sync_manifests",
        "status_projections",
        "ordering_reviews",
        "idempotency_reviews",
        "retry_reviews",
        "release_gates",
        "gates",
    }
    _reject_material_keys(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))

    surfaces = [
        validate_it_stream_public_sync_surface_ref_v1(item)
        for item in _require_sequence("surface_refs", mapping.get("surface_refs"))
    ]
    identities = [
        validate_it_stream_structured_sync_identity_ref_v1(item)
        for item in _require_sequence("sync_identities", mapping.get("sync_identities"))
    ]
    batches = [
        validate_it_stream_sync_batch_ref_v1(item)
        for item in _require_sequence("sync_batches", mapping.get("sync_batches"))
    ]
    items = [
        validate_it_stream_sync_item_ref_v1(item)
        for item in _require_sequence("sync_items", mapping.get("sync_items"))
    ]
    handoffs = [
        validate_it_stream_source_destination_handoff_ref_v1(item)
        for item in _require_sequence("handoffs", mapping.get("handoffs"))
    ]
    manifests = [
        validate_it_stream_sync_manifest_ref_v1(item)
        for item in _require_sequence("sync_manifests", mapping.get("sync_manifests"))
    ]
    statuses = [
        validate_it_stream_sync_status_projection_ref_v1(item)
        for item in _require_sequence("status_projections", mapping.get("status_projections"))
    ]
    ordering_reviews = [
        validate_it_stream_ordering_review_ref_v1(item)
        for item in _require_sequence("ordering_reviews", mapping.get("ordering_reviews"))
    ]
    idempotency_reviews = [
        validate_it_stream_idempotency_review_ref_v1(item)
        for item in _require_sequence("idempotency_reviews", mapping.get("idempotency_reviews"))
    ]
    retry_reviews = [
        validate_it_stream_retry_review_ref_v1(item)
        for item in _require_sequence("retry_reviews", mapping.get("retry_reviews"))
    ]
    release_gates = [
        validate_it_stream_public_sync_release_gate_ref_v1(item)
        for item in _require_sequence("release_gates", mapping.get("release_gates"))
    ]
    gates = [
        validate_it_stream_public_sync_gate_v1(item)
        for item in _require_sequence("gates", mapping.get("gates"))
    ]

    refs_by_field: dict[str, list[str]] = {
        "surface_refs": [item["surface_ref"] for item in surfaces],
        "sync_identity_refs": [item["sync_identity_ref"] for item in identities],
        "sync_batch_refs": [item["sync_batch_ref"] for item in batches],
        "sync_item_refs": [item["sync_item_ref"] for item in items],
        "handoff_refs": [item["handoff_ref"] for item in handoffs],
        "sync_manifest_refs": [item["sync_manifest_ref"] for item in manifests],
        "sync_status_projection_refs": [item["sync_status_projection_ref"] for item in statuses],
        "ordering_review_refs": [item["ordering_review_ref"] for item in ordering_reviews],
        "idempotency_review_refs": [item["idempotency_review_ref"] for item in idempotency_reviews],
        "retry_review_refs": [item["retry_review_ref"] for item in retry_reviews],
        "release_gate_refs": [item["release_gate_ref"] for item in release_gates],
    }
    for field, refs in refs_by_field.items():
        _ensure_unique(field, refs)
    for gate in gates:
        gate_mapping = cast("Mapping[str, object]", gate)
        for field, refs in refs_by_field.items():
            gate_refs = _validate_ref_list(field, gate_mapping.get(field))
            missing = set(refs) - set(gate_refs)
            if missing:
                raise ValueError(f"gate missing {field}: {sorted(missing)}")

    return cast("ItStreamPublicSyncBoundarySetV1", dict(mapping))


def canonical_it_stream_public_sync_surface_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_public_sync_surface_ref_v1(value))


def canonical_it_stream_structured_sync_identity_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_structured_sync_identity_ref_v1(value))


def canonical_it_stream_sync_batch_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_sync_batch_ref_v1(value))


def canonical_it_stream_sync_item_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_sync_item_ref_v1(value))


def canonical_it_stream_source_destination_handoff_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_source_destination_handoff_ref_v1(value))


def canonical_it_stream_sync_manifest_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_sync_manifest_ref_v1(value))


def canonical_it_stream_sync_status_projection_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_sync_status_projection_ref_v1(value))


def canonical_it_stream_ordering_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_ordering_review_ref_v1(value))


def canonical_it_stream_idempotency_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_idempotency_review_ref_v1(value))


def canonical_it_stream_retry_review_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_retry_review_ref_v1(value))


def canonical_it_stream_public_sync_release_gate_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_public_sync_release_gate_ref_v1(value))


def canonical_it_stream_public_sync_gate_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_public_sync_gate_v1(value))


def canonical_it_stream_public_sync_boundary_set_json_v1(value: object) -> str:
    return _canonical_json_text(validate_it_stream_public_sync_boundary_set_v1(value))


def sha256_it_stream_public_sync_surface_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_public_sync_surface_ref_json_v1(value))


def sha256_it_stream_structured_sync_identity_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_structured_sync_identity_ref_json_v1(value))


def sha256_it_stream_sync_batch_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_sync_batch_ref_json_v1(value))


def sha256_it_stream_sync_item_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_sync_item_ref_json_v1(value))


def sha256_it_stream_source_destination_handoff_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_source_destination_handoff_ref_json_v1(value))


def sha256_it_stream_sync_manifest_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_sync_manifest_ref_json_v1(value))


def sha256_it_stream_sync_status_projection_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_sync_status_projection_ref_json_v1(value))


def sha256_it_stream_ordering_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_ordering_review_ref_json_v1(value))


def sha256_it_stream_idempotency_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_idempotency_review_ref_json_v1(value))


def sha256_it_stream_retry_review_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_retry_review_ref_json_v1(value))


def sha256_it_stream_public_sync_release_gate_ref_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_public_sync_release_gate_ref_json_v1(value))


def sha256_it_stream_public_sync_gate_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_public_sync_gate_json_v1(value))


def sha256_it_stream_public_sync_boundary_set_v1(value: object) -> str:
    return _sha256_text(canonical_it_stream_public_sync_boundary_set_json_v1(value))
