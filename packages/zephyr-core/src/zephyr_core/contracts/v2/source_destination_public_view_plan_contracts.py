from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

SOURCE_DESTINATION_PUBLIC_VIEW_PLAN_SCHEMA_VERSION: Literal[1] = 1

SourceDestinationPublicViewSurfaceKindV1 = Literal[
    "source_identity_public_view",
    "destination_identity_public_view",
    "source_destination_identity_join_view",
    "source_projection_view",
    "destination_projection_view",
    "source_destination_status_view",
    "source_destination_artifact_link_view",
    "source_destination_manifest_view",
    "source_destination_release_gate",
    "shell_core_boundary_view",
    "deferred",
    "other",
]
SourceDestinationPublicViewIdentityKindV1 = Literal[
    "source_system_identity_ref",
    "source_collection_identity_ref",
    "source_document_identity_ref",
    "destination_system_identity_ref",
    "destination_collection_identity_ref",
    "destination_artifact_identity_ref",
    "source_destination_join_identity_ref",
    "anonymized_identity_ref",
    "redacted_identity_ref",
    "deferred",
    "other",
]
SourceDestinationPublicViewProjectionKindV1 = Literal[
    "read_only_identity_projection",
    "read_only_status_projection",
    "artifact_link_projection",
    "manifest_projection",
    "matrix_reference_projection",
    "no_runtime_projection",
    "deferred",
    "other",
]
SourceDestinationPublicViewStatusKindV1 = Literal[
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "unavailable",
    "not_runtime_available",
    "not_connector_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
]
SourceDestinationPublicViewVisibilityKindV1 = Literal[
    "internal_public_contract_only",
    "shell_visible_future",
    "api_visible_future",
    "artifact_manifest_visible_future",
    "redacted_public_view",
    "no_external_visibility",
    "deferred",
    "other",
]
SourceDestinationPublicViewReleaseGateKindV1 = Literal[
    "identity_review_required",
    "source_boundary_review_required",
    "destination_boundary_review_required",
    "artifact_link_review_required",
    "visibility_review_required",
    "schema_review_required",
    "backward_compatibility_review_required",
    "qa_review_required",
    "ci_review_required",
    "shell_core_boundary_review_required",
    "deferred",
    "other",
]
SourceDestinationPublicViewDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_identity_review",
    "requires_source_boundary_review",
    "requires_destination_boundary_review",
    "requires_artifact_link_review",
    "requires_visibility_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
]
SourceDestinationPublicViewReviewStatusV1 = Literal[
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "other",
]
SourceDestinationPublicViewPrerequisiteKindV1 = Literal[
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


class _SourceDestinationPublicViewFalseGateFieldsV1(TypedDict):
    source_runtime_allowed: Literal[False]
    destination_runtime_allowed: Literal[False]
    connector_runtime_allowed: Literal[False]
    connector_execution_allowed: Literal[False]
    source_ingestion_allowed: Literal[False]
    destination_write_allowed: Literal[False]
    sync_runtime_allowed: Literal[False]
    workflow_runtime_allowed: Literal[False]
    job_runtime_allowed: Literal[False]
    worker_runtime_allowed: Literal[False]
    cache_runtime_allowed: Literal[False]
    backpressure_runtime_allowed: Literal[False]
    it_stream_runtime_allowed: Literal[False]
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


class _SourceDestinationPublicViewCommonRefV1(_SourceDestinationPublicViewFalseGateFieldsV1):
    schema_version: Literal[1]
    surface_kind: SourceDestinationPublicViewSurfaceKindV1
    identity_kind: SourceDestinationPublicViewIdentityKindV1
    projection_kind: SourceDestinationPublicViewProjectionKindV1
    status_kind: SourceDestinationPublicViewStatusKindV1
    visibility_kind: SourceDestinationPublicViewVisibilityKindV1
    decision_kind: SourceDestinationPublicViewDecisionKindV1
    review_status: SourceDestinationPublicViewReviewStatusV1
    plat_public_contract_matrix1_ref: str
    plat_public_contract_matrix2_ref: str
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    production_acceptance_matrix_ref: str
    metadata: NotRequired[Mapping[str, object]]


class SourceDestinationPublicViewSurfaceRefV1(_SourceDestinationPublicViewCommonRefV1):
    surface_ref: str


class SourceIdentityPublicViewRefV1(_SourceDestinationPublicViewCommonRefV1):
    source_identity_ref: str
    surface_ref: str


class DestinationIdentityPublicViewRefV1(_SourceDestinationPublicViewCommonRefV1):
    destination_identity_ref: str
    surface_ref: str


class SourceDestinationIdentityJoinRefV1(_SourceDestinationPublicViewCommonRefV1):
    identity_join_ref: str
    surface_ref: str
    source_identity_refs: Sequence[str]
    destination_identity_refs: Sequence[str]


class SourceDestinationProjectionRefV1(_SourceDestinationPublicViewCommonRefV1):
    projection_ref: str
    surface_ref: str
    source_identity_refs: Sequence[str]
    destination_identity_refs: Sequence[str]


class SourceDestinationStatusViewRefV1(_SourceDestinationPublicViewCommonRefV1):
    status_view_ref: str
    surface_ref: str


class SourceDestinationArtifactLinkRefV1(_SourceDestinationPublicViewCommonRefV1):
    artifact_link_ref: str
    surface_ref: str
    source_identity_refs: Sequence[str]
    destination_identity_refs: Sequence[str]


class SourceDestinationReleaseGateRefV1(_SourceDestinationPublicViewCommonRefV1):
    release_gate_ref: str
    surface_ref: str
    release_gate_kind: SourceDestinationPublicViewReleaseGateKindV1


class SourceDestinationPublicViewGateV1(_SourceDestinationPublicViewFalseGateFieldsV1):
    schema_version: Literal[1]
    source_destination_public_view_gate_ref: str
    decision_kind: SourceDestinationPublicViewDecisionKindV1
    prerequisite_satisfied: Literal[False]
    surface_refs: Sequence[str]
    source_identity_refs: Sequence[str]
    destination_identity_refs: Sequence[str]
    identity_join_refs: Sequence[str]
    projection_refs: Sequence[str]
    status_view_refs: Sequence[str]
    artifact_link_refs: Sequence[str]
    release_gate_refs: Sequence[str]
    prerequisite_refs: Sequence[str]
    metadata: NotRequired[Mapping[str, object]]


class SourceDestinationPublicViewBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    surface_refs: Sequence[SourceDestinationPublicViewSurfaceRefV1]
    source_identity_views: Sequence[SourceIdentityPublicViewRefV1]
    destination_identity_views: Sequence[DestinationIdentityPublicViewRefV1]
    identity_joins: Sequence[SourceDestinationIdentityJoinRefV1]
    projections: Sequence[SourceDestinationProjectionRefV1]
    status_views: Sequence[SourceDestinationStatusViewRefV1]
    artifact_links: Sequence[SourceDestinationArtifactLinkRefV1]
    release_gates: Sequence[SourceDestinationReleaseGateRefV1]
    gates: Sequence[SourceDestinationPublicViewGateV1]


_SURFACE_KINDS = {
    "source_identity_public_view",
    "destination_identity_public_view",
    "source_destination_identity_join_view",
    "source_projection_view",
    "destination_projection_view",
    "source_destination_status_view",
    "source_destination_artifact_link_view",
    "source_destination_manifest_view",
    "source_destination_release_gate",
    "shell_core_boundary_view",
    "deferred",
    "other",
}
_IDENTITY_KINDS = {
    "source_system_identity_ref",
    "source_collection_identity_ref",
    "source_document_identity_ref",
    "destination_system_identity_ref",
    "destination_collection_identity_ref",
    "destination_artifact_identity_ref",
    "source_destination_join_identity_ref",
    "anonymized_identity_ref",
    "redacted_identity_ref",
    "deferred",
    "other",
}
_PROJECTION_KINDS = {
    "read_only_identity_projection",
    "read_only_status_projection",
    "artifact_link_projection",
    "manifest_projection",
    "matrix_reference_projection",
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
    "identity_review_required",
    "source_boundary_review_required",
    "destination_boundary_review_required",
    "artifact_link_review_required",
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
    "requires_identity_review",
    "requires_source_boundary_review",
    "requires_destination_boundary_review",
    "requires_artifact_link_review",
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
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "connector_runtime_allowed",
    "connector_execution_allowed",
    "source_ingestion_allowed",
    "destination_write_allowed",
    "sync_runtime_allowed",
    "workflow_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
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
    "visibility_kind",
    "decision_kind",
    "review_status",
    "plat_public_contract_matrix1_ref",
    "plat_public_contract_matrix2_ref",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "production_acceptance_matrix_ref",
    "metadata",
    *_FALSE_ONLY_FIELDS,
}
_MATERIAL_FIELD_NAMES = {
    "source_connector_payload",
    "destination_connector_payload",
    "connector_execution_payload",
    "source_ingestion_payload",
    "destination_write_payload",
    "sync_runtime_payload",
    "workflow_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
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
    "document_bytes",
    "document_text",
    "page_image",
    "page_images",
    "source_document_payload",
    "destination_artifact_payload",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "table_output",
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
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "file_path",
    "local_path",
    "endpoint_url",
    "download_url",
    "clone_url",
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
    "worker_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_SECRET_MARKERS = ("api_key", "token", "secret", "credential")
_SAFE_REF_RE = re.compile(r"^[a-z0-9][a-z0-9_:-]{2,127}$")
_PATH_OR_URL_RE = re.compile(r"(://|\\\\|/|[A-Za-z]:\\)")
_REQUIRED_PREREQUISITE_REFS = {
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


def _validate_schema_version(value: object) -> None:
    if value != SOURCE_DESTINATION_PUBLIC_VIEW_PLAN_SCHEMA_VERSION:
        raise ValueError("unsupported schema_version")


def _validate_safe_ref(field: str, value: object) -> str:
    if not isinstance(value, str) or not _SAFE_REF_RE.fullmatch(value):
        raise ValueError(f"{field} must be a safe opaque ref")
    if _PATH_OR_URL_RE.search(value):
        raise ValueError(f"{field} must not contain paths or URLs")
    return value


def _validate_literal(field: str, value: object, allowed: set[str]) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string literal")
    if value in _POSITIVE_DECISION_VALUES:
        raise ValueError(f"{field} must not imply approval or readiness")
    if value not in allowed:
        raise ValueError(f"unsupported {field}: {value}")
    return value


def _validate_allowed_keys(value: Mapping[str, object], allowed: set[str]) -> None:
    unexpected = set(value) - allowed
    if unexpected:
        raise ValueError(f"unsupported fields: {sorted(unexpected)}")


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
        sequence = cast("Sequence[object]", value)
        for nested in sequence:
            found = _find_forbidden_nested_key(nested)
            if found is not None:
                return found
    elif isinstance(value, str) and _PATH_OR_URL_RE.search(value):
        return value
    return None


def _contains_secret_like(value: str) -> bool:
    normalized = value.lower()
    return any(marker in normalized for marker in _SECRET_MARKERS)


def _is_forbidden_key(key: str) -> bool:
    if key in _FALSE_ONLY_FIELDS:
        return False
    return key in _MATERIAL_FIELD_NAMES or _contains_secret_like(key)


def _reject_material_keys(value: Mapping[str, object]) -> None:
    for key in value:
        if _is_forbidden_key(key):
            raise ValueError(f"material or secret field is not allowed: {key}")
    for key, nested in value.items():
        found = _find_forbidden_nested_key(nested)
        if found is not None:
            raise ValueError(f"material or secret nested field is not allowed: {key}.{found}")


def _validate_metadata(value: Mapping[str, object]) -> None:
    metadata = value.get("metadata")
    if metadata is None:
        return
    if not isinstance(metadata, Mapping):
        raise ValueError("metadata must be a mapping when present")
    _reject_material_keys(cast("Mapping[str, object]", metadata))


def _validate_false_only(value: Mapping[str, object]) -> None:
    for field in _FALSE_ONLY_FIELDS:
        if value.get(field) is not False:
            raise ValueError(f"{field} must be false")
    if value.get("prerequisite_satisfied", False) is not False:
        raise ValueError("prerequisite_satisfied must be false when present")


def _validate_ref_list(field: str, value: object) -> list[str]:
    if not isinstance(value, Sequence) or isinstance(value, str | bytes | bytearray):
        raise ValueError(f"{field} must be a sequence of refs")
    sequence = cast("Sequence[object]", value)
    refs = [_validate_safe_ref(field, item) for item in sequence]
    if not refs:
        raise ValueError(f"{field} must not be empty")
    if len(set(refs)) != len(refs):
        raise ValueError(f"{field} must not contain duplicates")
    return refs


def _ensure_unique(field: str, refs: Sequence[str]) -> None:
    if len(set(refs)) != len(refs):
        raise ValueError(f"{field} contains duplicate refs")


def _validate_common_ref(value: Mapping[str, object], allowed: set[str]) -> None:
    _reject_material_keys(value)
    _validate_allowed_keys(value, allowed)
    _validate_schema_version(value.get("schema_version"))
    _validate_literal("surface_kind", value.get("surface_kind"), _SURFACE_KINDS)
    _validate_literal("identity_kind", value.get("identity_kind"), _IDENTITY_KINDS)
    _validate_literal("projection_kind", value.get("projection_kind"), _PROJECTION_KINDS)
    _validate_literal("status_kind", value.get("status_kind"), _STATUS_KINDS)
    _validate_literal("visibility_kind", value.get("visibility_kind"), _VISIBILITY_KINDS)
    _validate_literal("decision_kind", value.get("decision_kind"), _DECISION_KINDS)
    _validate_literal("review_status", value.get("review_status"), _REVIEW_STATUSES)
    _validate_safe_ref(
        "plat_public_contract_matrix1_ref", value.get("plat_public_contract_matrix1_ref")
    )
    _validate_safe_ref(
        "plat_public_contract_matrix2_ref", value.get("plat_public_contract_matrix2_ref")
    )
    _validate_safe_ref("route_capability_matrix_ref", value.get("route_capability_matrix_ref"))
    _validate_safe_ref(
        "doc_runtime_orchestration_matrix_ref",
        value.get("doc_runtime_orchestration_matrix_ref"),
    )
    _validate_safe_ref(
        "production_acceptance_matrix_ref", value.get("production_acceptance_matrix_ref")
    )
    _validate_false_only(value)
    _validate_metadata(value)


def validate_source_destination_public_view_surface_ref_v1(
    value: object,
) -> SourceDestinationPublicViewSurfaceRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"surface_ref"})
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("SourceDestinationPublicViewSurfaceRefV1", dict(mapping))


def validate_source_identity_public_view_ref_v1(value: object) -> SourceIdentityPublicViewRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"source_identity_ref", "surface_ref"})
    _validate_safe_ref("source_identity_ref", mapping.get("source_identity_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("SourceIdentityPublicViewRefV1", dict(mapping))


def validate_destination_identity_public_view_ref_v1(
    value: object,
) -> DestinationIdentityPublicViewRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"destination_identity_ref", "surface_ref"})
    _validate_safe_ref("destination_identity_ref", mapping.get("destination_identity_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("DestinationIdentityPublicViewRefV1", dict(mapping))


def validate_source_destination_identity_join_ref_v1(
    value: object,
) -> SourceDestinationIdentityJoinRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS
        | {"identity_join_ref", "surface_ref", "source_identity_refs", "destination_identity_refs"},
    )
    _validate_safe_ref("identity_join_ref", mapping.get("identity_join_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_ref_list("source_identity_refs", mapping.get("source_identity_refs"))
    _validate_ref_list("destination_identity_refs", mapping.get("destination_identity_refs"))
    return cast("SourceDestinationIdentityJoinRefV1", dict(mapping))


def validate_source_destination_projection_ref_v1(
    value: object,
) -> SourceDestinationProjectionRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS
        | {"projection_ref", "surface_ref", "source_identity_refs", "destination_identity_refs"},
    )
    _validate_safe_ref("projection_ref", mapping.get("projection_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_ref_list("source_identity_refs", mapping.get("source_identity_refs"))
    _validate_ref_list("destination_identity_refs", mapping.get("destination_identity_refs"))
    return cast("SourceDestinationProjectionRefV1", dict(mapping))


def validate_source_destination_status_view_ref_v1(
    value: object,
) -> SourceDestinationStatusViewRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(mapping, _COMMON_REF_KEYS | {"status_view_ref", "surface_ref"})
    _validate_safe_ref("status_view_ref", mapping.get("status_view_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    return cast("SourceDestinationStatusViewRefV1", dict(mapping))


def validate_source_destination_artifact_link_ref_v1(
    value: object,
) -> SourceDestinationArtifactLinkRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping,
        _COMMON_REF_KEYS
        | {"artifact_link_ref", "surface_ref", "source_identity_refs", "destination_identity_refs"},
    )
    _validate_safe_ref("artifact_link_ref", mapping.get("artifact_link_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_ref_list("source_identity_refs", mapping.get("source_identity_refs"))
    _validate_ref_list("destination_identity_refs", mapping.get("destination_identity_refs"))
    return cast("SourceDestinationArtifactLinkRefV1", dict(mapping))


def validate_source_destination_release_gate_ref_v1(
    value: object,
) -> SourceDestinationReleaseGateRefV1:
    mapping = _require_mapping(value)
    _validate_common_ref(
        mapping, _COMMON_REF_KEYS | {"release_gate_ref", "surface_ref", "release_gate_kind"}
    )
    _validate_safe_ref("release_gate_ref", mapping.get("release_gate_ref"))
    _validate_safe_ref("surface_ref", mapping.get("surface_ref"))
    _validate_literal("release_gate_kind", mapping.get("release_gate_kind"), _RELEASE_GATE_KINDS)
    return cast("SourceDestinationReleaseGateRefV1", dict(mapping))


def validate_source_destination_public_view_gate_v1(
    value: object,
) -> SourceDestinationPublicViewGateV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "source_destination_public_view_gate_ref",
        "decision_kind",
        "prerequisite_satisfied",
        "surface_refs",
        "source_identity_refs",
        "destination_identity_refs",
        "identity_join_refs",
        "projection_refs",
        "status_view_refs",
        "artifact_link_refs",
        "release_gate_refs",
        "prerequisite_refs",
        "metadata",
        *_FALSE_ONLY_FIELDS,
    }
    _reject_material_keys(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))
    _validate_safe_ref(
        "source_destination_public_view_gate_ref",
        mapping.get("source_destination_public_view_gate_ref"),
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
        "source_identity_refs",
        "destination_identity_refs",
        "identity_join_refs",
        "projection_refs",
        "status_view_refs",
        "artifact_link_refs",
        "release_gate_refs",
    ):
        _validate_ref_list(field, mapping.get(field))
    _validate_metadata(mapping)
    return cast("SourceDestinationPublicViewGateV1", dict(mapping))


def validate_source_destination_public_view_boundary_set_v1(
    value: object,
) -> SourceDestinationPublicViewBoundarySetV1:
    mapping = _require_mapping(value)
    allowed = {
        "schema_version",
        "surface_refs",
        "source_identity_views",
        "destination_identity_views",
        "identity_joins",
        "projections",
        "status_views",
        "artifact_links",
        "release_gates",
        "gates",
    }
    _reject_material_keys(mapping)
    _validate_allowed_keys(mapping, allowed)
    _validate_schema_version(mapping.get("schema_version"))

    surfaces = [
        validate_source_destination_public_view_surface_ref_v1(item)
        for item in _require_sequence("surface_refs", mapping.get("surface_refs"))
    ]
    source_identities = [
        validate_source_identity_public_view_ref_v1(item)
        for item in _require_sequence("source_identity_views", mapping.get("source_identity_views"))
    ]
    destination_identities = [
        validate_destination_identity_public_view_ref_v1(item)
        for item in _require_sequence(
            "destination_identity_views",
            mapping.get("destination_identity_views"),
        )
    ]
    joins = [
        validate_source_destination_identity_join_ref_v1(item)
        for item in _require_sequence("identity_joins", mapping.get("identity_joins"))
    ]
    projections = [
        validate_source_destination_projection_ref_v1(item)
        for item in _require_sequence("projections", mapping.get("projections"))
    ]
    statuses = [
        validate_source_destination_status_view_ref_v1(item)
        for item in _require_sequence("status_views", mapping.get("status_views"))
    ]
    artifact_links = [
        validate_source_destination_artifact_link_ref_v1(item)
        for item in _require_sequence("artifact_links", mapping.get("artifact_links"))
    ]
    release_gates = [
        validate_source_destination_release_gate_ref_v1(item)
        for item in _require_sequence("release_gates", mapping.get("release_gates"))
    ]
    gates = [
        validate_source_destination_public_view_gate_v1(item)
        for item in _require_sequence("gates", mapping.get("gates"))
    ]

    refs_by_field: dict[str, list[str]] = {
        "surface_refs": [item["surface_ref"] for item in surfaces],
        "source_identity_refs": [item["source_identity_ref"] for item in source_identities],
        "destination_identity_refs": [
            item["destination_identity_ref"] for item in destination_identities
        ],
        "identity_join_refs": [item["identity_join_ref"] for item in joins],
        "projection_refs": [item["projection_ref"] for item in projections],
        "status_view_refs": [item["status_view_ref"] for item in statuses],
        "artifact_link_refs": [item["artifact_link_ref"] for item in artifact_links],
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

    return cast("SourceDestinationPublicViewBoundarySetV1", dict(mapping))


def _require_sequence(field: str, value: object) -> Sequence[object]:
    if not isinstance(value, Sequence) or isinstance(value, str | bytes | bytearray):
        raise ValueError(f"{field} must be a sequence")
    sequence = cast("Sequence[object]", value)
    if not sequence:
        raise ValueError(f"{field} must not be empty")
    return sequence


def canonical_source_destination_public_view_surface_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_public_view_surface_ref_v1(value))


def canonical_source_identity_public_view_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_identity_public_view_ref_v1(value))


def canonical_destination_identity_public_view_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_destination_identity_public_view_ref_v1(value))


def canonical_source_destination_identity_join_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_identity_join_ref_v1(value))


def canonical_source_destination_projection_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_projection_ref_v1(value))


def canonical_source_destination_status_view_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_status_view_ref_v1(value))


def canonical_source_destination_artifact_link_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_artifact_link_ref_v1(value))


def canonical_source_destination_release_gate_ref_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_release_gate_ref_v1(value))


def canonical_source_destination_public_view_gate_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_public_view_gate_v1(value))


def canonical_source_destination_public_view_boundary_set_json_v1(value: object) -> str:
    return _canonical_json_text(validate_source_destination_public_view_boundary_set_v1(value))


def sha256_source_destination_public_view_surface_ref_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_public_view_surface_ref_json_v1(value))


def sha256_source_identity_public_view_ref_v1(value: object) -> str:
    return _sha256_text(canonical_source_identity_public_view_ref_json_v1(value))


def sha256_destination_identity_public_view_ref_v1(value: object) -> str:
    return _sha256_text(canonical_destination_identity_public_view_ref_json_v1(value))


def sha256_source_destination_identity_join_ref_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_identity_join_ref_json_v1(value))


def sha256_source_destination_projection_ref_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_projection_ref_json_v1(value))


def sha256_source_destination_status_view_ref_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_status_view_ref_json_v1(value))


def sha256_source_destination_artifact_link_ref_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_artifact_link_ref_json_v1(value))


def sha256_source_destination_release_gate_ref_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_release_gate_ref_json_v1(value))


def sha256_source_destination_public_view_gate_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_public_view_gate_json_v1(value))


def sha256_source_destination_public_view_boundary_set_v1(value: object) -> str:
    return _sha256_text(canonical_source_destination_public_view_boundary_set_json_v1(value))
