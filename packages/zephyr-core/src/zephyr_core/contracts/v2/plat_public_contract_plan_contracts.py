from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, cast

PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION: Literal[1] = 1

PlatPublicContractSurfaceKindV1 = Literal[
    "public_contract",
    "public_job_view",
    "public_artifact_view",
    "route_capability_view",
    "doc_runtime_orchestration_view",
    "production_acceptance_view",
    "source_destination_identity_view",
    "pipeline_status_view",
    "job_status_view",
    "worker_status_view",
    "cache_status_view",
    "backpressure_status_view",
    "it_stream_structured_sync",
    "contract_versioning",
    "release_gate",
    "qa_ci_release_gate",
    "deferred",
    "other",
]
PlatPublicContractViewKindV1 = Literal[
    "read_only_public_view",
    "status_summary_view",
    "artifact_manifest_view",
    "identity_mapping_view",
    "matrix_reference_view",
    "structured_sync_view",
    "release_gate_view",
    "deferred",
    "other",
]
PlatPublicContractEntityKindV1 = Literal[
    "public_job",
    "public_artifact",
    "public_route_capability_matrix",
    "public_doc_orchestration_matrix",
    "public_production_acceptance_matrix",
    "public_source_identity",
    "public_destination_identity",
    "public_pipeline_status",
    "public_worker_status",
    "public_cache_status",
    "public_backpressure_status",
    "public_it_stream_sync",
    "public_release_gate",
    "deferred",
    "other",
]
PlatPublicContractStatusKindV1 = Literal[
    "planned",
    "review_required",
    "blocked",
    "deferred",
    "unavailable",
    "not_runtime_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
]
PlatPublicContractSyncKindV1 = Literal[
    "structured_sync_planning",
    "one_way_status_projection",
    "artifact_manifest_projection",
    "identity_projection",
    "matrix_ref_projection",
    "no_runtime_sync",
    "deferred",
    "other",
]
PlatPublicContractReleaseGateKindV1 = Literal[
    "contract_review_required",
    "qa_review_required",
    "ci_review_required",
    "schema_version_review_required",
    "backward_compatibility_review_required",
    "public_surface_review_required",
    "shell_core_boundary_review_required",
    "deferred",
    "other",
]
PlatPublicContractDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_contract_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
    "requires_identity_review",
    "requires_sync_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_acceptance_review",
    "other",
]
PlatPublicContractReviewStatusV1 = Literal[
    "planned",
    "review_required",
    "review_pending",
    "blocked",
    "deferred",
    "unknown",
]
PlatPublicContractPrerequisiteKindV1 = Literal[
    "route_capability_matrix_qa_passed",
    "doc_runtime_orchestration_matrix_qa_passed",
    "production_acceptance_matrix_qa_passed",
    "shell_core_boundary_review_required",
    "contract_version_review_required",
    "qa_ci_release_review_required",
    "deferred",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_SURFACE_KINDS = {
    "public_contract",
    "public_job_view",
    "public_artifact_view",
    "route_capability_view",
    "doc_runtime_orchestration_view",
    "production_acceptance_view",
    "source_destination_identity_view",
    "pipeline_status_view",
    "job_status_view",
    "worker_status_view",
    "cache_status_view",
    "backpressure_status_view",
    "it_stream_structured_sync",
    "contract_versioning",
    "release_gate",
    "qa_ci_release_gate",
    "deferred",
    "other",
}
_VIEW_KINDS = {
    "read_only_public_view",
    "status_summary_view",
    "artifact_manifest_view",
    "identity_mapping_view",
    "matrix_reference_view",
    "structured_sync_view",
    "release_gate_view",
    "deferred",
    "other",
}
_ENTITY_KINDS = {
    "public_job",
    "public_artifact",
    "public_route_capability_matrix",
    "public_doc_orchestration_matrix",
    "public_production_acceptance_matrix",
    "public_source_identity",
    "public_destination_identity",
    "public_pipeline_status",
    "public_worker_status",
    "public_cache_status",
    "public_backpressure_status",
    "public_it_stream_sync",
    "public_release_gate",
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
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "other",
}
_SYNC_KINDS = {
    "structured_sync_planning",
    "one_way_status_projection",
    "artifact_manifest_projection",
    "identity_projection",
    "matrix_ref_projection",
    "no_runtime_sync",
    "deferred",
    "other",
}
_RELEASE_GATE_KINDS = {
    "contract_review_required",
    "qa_review_required",
    "ci_review_required",
    "schema_version_review_required",
    "backward_compatibility_review_required",
    "public_surface_review_required",
    "shell_core_boundary_review_required",
    "deferred",
    "other",
}
_DECISION_KINDS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_contract_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
    "requires_identity_review",
    "requires_sync_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_acceptance_review",
    "other",
}
_REVIEW_STATUSES = {
    "planned",
    "review_required",
    "review_pending",
    "blocked",
    "deferred",
    "unknown",
}
_POSITIVE_LITERAL_VALUES = {
    "approved",
    "allowed",
    "enabled",
    "installed",
    "ready",
    "safe",
    "production_ready",
    "runtime_ready",
    "api_ready",
    "shell_ready",
    "release_ready",
    "public_ready",
    "contract_ready",
    "commercial_ready",
}
_POSITIVE_LITERAL_SUFFIXES = ("_approved", "_allowed", "_enabled", "_installed", "_ready", "_safe")
_NEGATIVE_LITERAL_EXCEPTIONS = {
    "not_runtime_available",
    "not_api_available",
    "not_shell_available",
    "not_release_ready",
    "route_capability_matrix_qa_passed",
    "doc_runtime_orchestration_matrix_qa_passed",
    "production_acceptance_matrix_qa_passed",
}
_FALSE_ONLY_KEYS = {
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
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "workflow_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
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
}
_COMMON_COMPONENT_KEYS = {
    "schema_version",
    "surface_kind",
    "view_kind",
    "entity_kind",
    "status_kind",
    "decision_kind",
    "review_status",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "production_acceptance_matrix_ref",
    *_FALSE_ONLY_KEYS,
    "metadata",
}
_SURFACE_KEYS = {*_COMMON_COMPONENT_KEYS, "surface_ref"}
_JOB_VIEW_KEYS = {*_COMMON_COMPONENT_KEYS, "job_view_ref", "surface_ref"}
_ARTIFACT_VIEW_KEYS = {*_COMMON_COMPONENT_KEYS, "artifact_view_ref", "surface_ref"}
_IDENTITY_VIEW_KEYS = {*_COMMON_COMPONENT_KEYS, "identity_view_ref", "surface_ref"}
_STATUS_VIEW_KEYS = {*_COMMON_COMPONENT_KEYS, "status_view_ref", "surface_ref"}
_SYNC_PLAN_KEYS = {*_COMMON_COMPONENT_KEYS, "sync_plan_ref", "surface_ref", "sync_kind"}
_RELEASE_GATE_KEYS = {
    *_COMMON_COMPONENT_KEYS,
    "release_gate_ref",
    "surface_ref",
    "release_gate_kind",
}
_GATE_KEYS = {
    "schema_version",
    "plat_public_contract_gate_ref",
    "decision_kind",
    *_FALSE_ONLY_KEYS,
    "prerequisite_satisfied",
    "surface_refs",
    "job_view_refs",
    "artifact_view_refs",
    "identity_view_refs",
    "status_view_refs",
    "sync_plan_refs",
    "release_gate_refs",
    "prerequisite_refs",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "surface_refs",
    "job_views",
    "artifact_views",
    "identity_views",
    "status_views",
    "sync_plans",
    "release_gates",
    "gates",
    "metadata",
}
_REF_KEYS = {
    "surface_ref",
    "job_view_ref",
    "artifact_view_ref",
    "identity_view_ref",
    "status_view_ref",
    "sync_plan_ref",
    "release_gate_ref",
    "plat_public_contract_gate_ref",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "production_acceptance_matrix_ref",
    "prerequisite_ref",
}
_SECRET_KEY_MARKERS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret",
    "credential",
    "password",
    "private_key",
    "bearer",
    "authorization",
}
_SECRET_VALUE_MARKERS = (
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret=",
    "token=",
    "private_key=",
    "access_token=",
)
_MATERIAL_KEYS = {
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
    "source_connector_runtime_payload",
    "destination_connector_runtime_payload",
    "workflow_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
    "route_execution_payload",
    "orchestration_runtime_config",
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_dataset_payload",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "latency_measurement",
    "memory_measurement",
    "gpu_measurement",
    "document_bytes",
    "document_text",
    "page_image",
    "page_images",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "table_output",
    "provider_response",
    "model_output",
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
    "machine_evidence",
}
_RAW_MATERIAL_KEYS = {"payload", "body", "data", "request", "response"}
_MACHINE_EVIDENCE_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "retry_decision",
    "machine_evidence",
    "Machine Evidence",
}


class _PlatPublicContractFalseGateFieldsV1(TypedDict):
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
    source_runtime_allowed: Literal[False]
    destination_runtime_allowed: Literal[False]
    workflow_runtime_allowed: Literal[False]
    job_runtime_allowed: Literal[False]
    worker_runtime_allowed: Literal[False]
    cache_runtime_allowed: Literal[False]
    backpressure_runtime_allowed: Literal[False]
    it_stream_runtime_allowed: Literal[False]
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


class _PlatPublicContractCommonRefV1(_PlatPublicContractFalseGateFieldsV1):
    schema_version: Literal[1]
    surface_kind: PlatPublicContractSurfaceKindV1
    view_kind: PlatPublicContractViewKindV1
    entity_kind: PlatPublicContractEntityKindV1
    status_kind: PlatPublicContractStatusKindV1
    decision_kind: PlatPublicContractDecisionKindV1
    review_status: PlatPublicContractReviewStatusV1
    route_capability_matrix_ref: str
    doc_runtime_orchestration_matrix_ref: str
    production_acceptance_matrix_ref: str
    metadata: NotRequired[dict[str, object]]


class PlatPublicContractSurfaceRefV1(_PlatPublicContractCommonRefV1):
    surface_ref: str


class PlatPublicContractJobViewRefV1(_PlatPublicContractCommonRefV1):
    job_view_ref: str
    surface_ref: str


class PlatPublicContractArtifactViewRefV1(_PlatPublicContractCommonRefV1):
    artifact_view_ref: str
    surface_ref: str


class PlatPublicContractIdentityViewRefV1(_PlatPublicContractCommonRefV1):
    identity_view_ref: str
    surface_ref: str


class PlatPublicContractStatusViewRefV1(_PlatPublicContractCommonRefV1):
    status_view_ref: str
    surface_ref: str


class PlatPublicContractSyncPlanRefV1(_PlatPublicContractCommonRefV1):
    sync_plan_ref: str
    surface_ref: str
    sync_kind: PlatPublicContractSyncKindV1


class PlatPublicContractReleaseGateRefV1(_PlatPublicContractCommonRefV1):
    release_gate_ref: str
    surface_ref: str
    release_gate_kind: PlatPublicContractReleaseGateKindV1


class PlatPublicContractGateV1(_PlatPublicContractFalseGateFieldsV1):
    schema_version: Literal[1]
    plat_public_contract_gate_ref: str
    decision_kind: PlatPublicContractDecisionKindV1
    prerequisite_satisfied: Literal[False]
    surface_refs: NotRequired[list[str]]
    job_view_refs: NotRequired[list[str]]
    artifact_view_refs: NotRequired[list[str]]
    identity_view_refs: NotRequired[list[str]]
    status_view_refs: NotRequired[list[str]]
    sync_plan_refs: NotRequired[list[str]]
    release_gate_refs: NotRequired[list[str]]
    prerequisite_refs: NotRequired[list[str]]
    metadata: NotRequired[dict[str, object]]


class PlatPublicContractBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    surface_refs: list[PlatPublicContractSurfaceRefV1]
    job_views: list[PlatPublicContractJobViewRefV1]
    artifact_views: list[PlatPublicContractArtifactViewRefV1]
    identity_views: list[PlatPublicContractIdentityViewRefV1]
    status_views: list[PlatPublicContractStatusViewRefV1]
    sync_plans: list[PlatPublicContractSyncPlanRefV1]
    release_gates: list[PlatPublicContractReleaseGateRefV1]
    gates: list[PlatPublicContractGateV1]
    metadata: NotRequired[dict[str, object]]


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_mapping(payload: object, *, field_name: str) -> Mapping[str, object]:
    if not isinstance(payload, Mapping):
        raise TypeError(f"{field_name} must be a mapping")
    return cast("Mapping[str, object]", payload)


def _validate_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_safe_ref(value: object, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    if not value.strip() or not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a path-safe ref")
    for marker in ("http://", "https://", "://", "/", "\\"):
        if marker in value:
            raise ValueError(f"{field_name} must not contain URLs or paths")
    return value


def _validate_literal(value: object, *, allowed: set[str], field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    lowered = value.lower()
    positive = lowered in _POSITIVE_LITERAL_VALUES or any(
        lowered.endswith(suffix) for suffix in _POSITIVE_LITERAL_SUFFIXES
    )
    if positive and lowered not in _NEGATIVE_LITERAL_EXCEPTIONS:
        raise ValueError(f"{field_name} must not imply PLAT public contract readiness")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _validate_allowed_keys(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    unknown = set(payload) - allowed_keys
    if unknown:
        raise ValueError(f"{field_name} contains unsupported keys: {', '.join(sorted(unknown))}")


def _reject_material_keys(payload: Mapping[str, object], *, field_name: str) -> None:
    material = sorted(set(payload) & (_MATERIAL_KEYS | _RAW_MATERIAL_KEYS))
    if material:
        raise ValueError(f"{field_name} must not contain PLAT/runtime material fields")
    evidence = sorted(set(payload) & _MACHINE_EVIDENCE_KEYS)
    if evidence:
        raise ValueError(f"{field_name} must not contain Machine Evidence fields")


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if any(marker in str(key).lower() for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        return any(marker in value.lower() for marker in _SECRET_VALUE_MARKERS)
    return False


def _find_forbidden_nested_key(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key)
            if (
                key_text in _MATERIAL_KEYS
                or key_text in _RAW_MATERIAL_KEYS
                or key_text in _MACHINE_EVIDENCE_KEYS
            ):
                return key_text
            nested = _find_forbidden_nested_key(item)
            if nested is not None:
                return nested
    elif isinstance(value, list):
        for item in cast("list[object]", value):
            nested = _find_forbidden_nested_key(item)
            if nested is not None:
                return nested
    return None


def _validate_metadata(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> dict[str, object] | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be a mapping when present")
    metadata = dict(cast("Mapping[str, object]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"{field_name} must not contain secret-like data")
    if _find_forbidden_nested_key(metadata) is not None:
        raise ValueError(f"{field_name} must not contain material fields")
    return metadata


def _validate_optional_refs(payload: Mapping[str, object], *, field_name: str) -> None:
    for key in sorted(_REF_KEYS & set(payload)):
        _validate_safe_ref(payload[key], field_name=f"{field_name}.{key}")


def _validate_common(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    _reject_material_keys(payload, field_name=field_name)
    _validate_allowed_keys(payload, allowed_keys=allowed_keys, field_name=field_name)
    _validate_schema_version(payload, field_name=field_name)
    _validate_optional_refs(payload, field_name=field_name)
    _validate_metadata(payload, "metadata", field_name=f"{field_name}.metadata")


def _validate_false_only(payload: Mapping[str, object]) -> None:
    for key in sorted(_FALSE_ONLY_KEYS):
        if payload.get(key) is not False:
            raise ValueError(f"{key} must be false")


def _validate_ref_list(value: object, *, field_name: str) -> list[str]:
    if not isinstance(value, Sequence) or isinstance(value, str):
        raise TypeError(f"{field_name} must be a list of refs")
    refs = [
        _validate_safe_ref(item, field_name=field_name) for item in cast("Sequence[object]", value)
    ]
    _ensure_unique(refs, field_name=field_name)
    return refs


def _ensure_unique(values: list[str], *, field_name: str) -> None:
    duplicates = sorted({value for value in values if values.count(value) > 1})
    if duplicates:
        raise ValueError(f"{field_name} values must be unique: {', '.join(duplicates)}")


def _validate_non_empty_list(value: object, field_name: str) -> list[object]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{field_name} must be a non-empty list")
    return cast("list[object]", value)


def _validate_public_contract_common_ref(mapping: Mapping[str, object], *, field_name: str) -> None:
    _validate_literal(
        mapping.get("surface_kind"), allowed=_SURFACE_KINDS, field_name="surface_kind"
    )
    _validate_literal(mapping.get("view_kind"), allowed=_VIEW_KINDS, field_name="view_kind")
    _validate_literal(mapping.get("entity_kind"), allowed=_ENTITY_KINDS, field_name="entity_kind")
    _validate_literal(mapping.get("status_kind"), allowed=_STATUS_KINDS, field_name="status_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_false_only(mapping)


def validate_plat_public_contract_surface_ref_v1(
    payload: object,
) -> PlatPublicContractSurfaceRefV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractSurfaceRefV1")
    _validate_common(
        mapping, allowed_keys=_SURFACE_KEYS, field_name="PlatPublicContractSurfaceRefV1"
    )
    _validate_safe_ref(mapping.get("surface_ref"), field_name="surface_ref")
    _validate_public_contract_common_ref(mapping, field_name="PlatPublicContractSurfaceRefV1")
    return cast("PlatPublicContractSurfaceRefV1", dict(mapping))


def validate_plat_public_contract_job_view_ref_v1(
    payload: object,
) -> PlatPublicContractJobViewRefV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractJobViewRefV1")
    _validate_common(
        mapping, allowed_keys=_JOB_VIEW_KEYS, field_name="PlatPublicContractJobViewRefV1"
    )
    _validate_safe_ref(mapping.get("job_view_ref"), field_name="job_view_ref")
    _validate_public_contract_common_ref(mapping, field_name="PlatPublicContractJobViewRefV1")
    return cast("PlatPublicContractJobViewRefV1", dict(mapping))


def validate_plat_public_contract_artifact_view_ref_v1(
    payload: object,
) -> PlatPublicContractArtifactViewRefV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractArtifactViewRefV1")
    _validate_common(
        mapping,
        allowed_keys=_ARTIFACT_VIEW_KEYS,
        field_name="PlatPublicContractArtifactViewRefV1",
    )
    _validate_safe_ref(mapping.get("artifact_view_ref"), field_name="artifact_view_ref")
    _validate_public_contract_common_ref(mapping, field_name="PlatPublicContractArtifactViewRefV1")
    return cast("PlatPublicContractArtifactViewRefV1", dict(mapping))


def validate_plat_public_contract_identity_view_ref_v1(
    payload: object,
) -> PlatPublicContractIdentityViewRefV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractIdentityViewRefV1")
    _validate_common(
        mapping,
        allowed_keys=_IDENTITY_VIEW_KEYS,
        field_name="PlatPublicContractIdentityViewRefV1",
    )
    _validate_safe_ref(mapping.get("identity_view_ref"), field_name="identity_view_ref")
    _validate_public_contract_common_ref(mapping, field_name="PlatPublicContractIdentityViewRefV1")
    return cast("PlatPublicContractIdentityViewRefV1", dict(mapping))


def validate_plat_public_contract_status_view_ref_v1(
    payload: object,
) -> PlatPublicContractStatusViewRefV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractStatusViewRefV1")
    _validate_common(
        mapping, allowed_keys=_STATUS_VIEW_KEYS, field_name="PlatPublicContractStatusViewRefV1"
    )
    _validate_safe_ref(mapping.get("status_view_ref"), field_name="status_view_ref")
    _validate_public_contract_common_ref(mapping, field_name="PlatPublicContractStatusViewRefV1")
    return cast("PlatPublicContractStatusViewRefV1", dict(mapping))


def validate_plat_public_contract_sync_plan_ref_v1(
    payload: object,
) -> PlatPublicContractSyncPlanRefV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractSyncPlanRefV1")
    _validate_common(
        mapping, allowed_keys=_SYNC_PLAN_KEYS, field_name="PlatPublicContractSyncPlanRefV1"
    )
    _validate_safe_ref(mapping.get("sync_plan_ref"), field_name="sync_plan_ref")
    _validate_literal(mapping.get("sync_kind"), allowed=_SYNC_KINDS, field_name="sync_kind")
    _validate_public_contract_common_ref(mapping, field_name="PlatPublicContractSyncPlanRefV1")
    return cast("PlatPublicContractSyncPlanRefV1", dict(mapping))


def validate_plat_public_contract_release_gate_ref_v1(
    payload: object,
) -> PlatPublicContractReleaseGateRefV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractReleaseGateRefV1")
    _validate_common(
        mapping,
        allowed_keys=_RELEASE_GATE_KEYS,
        field_name="PlatPublicContractReleaseGateRefV1",
    )
    _validate_safe_ref(mapping.get("release_gate_ref"), field_name="release_gate_ref")
    _validate_literal(
        mapping.get("release_gate_kind"),
        allowed=_RELEASE_GATE_KINDS,
        field_name="release_gate_kind",
    )
    _validate_public_contract_common_ref(mapping, field_name="PlatPublicContractReleaseGateRefV1")
    return cast("PlatPublicContractReleaseGateRefV1", dict(mapping))


def validate_plat_public_contract_gate_v1(payload: object) -> PlatPublicContractGateV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractGateV1")
    _validate_common(mapping, allowed_keys=_GATE_KEYS, field_name="PlatPublicContractGateV1")
    _validate_safe_ref(
        mapping.get("plat_public_contract_gate_ref"), field_name="plat_public_contract_gate_ref"
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_false_only(mapping)
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    for key in (
        "surface_refs",
        "job_view_refs",
        "artifact_view_refs",
        "identity_view_refs",
        "status_view_refs",
        "sync_plan_refs",
        "release_gate_refs",
        "prerequisite_refs",
    ):
        if key in mapping:
            _validate_ref_list(mapping[key], field_name=key)
    return cast("PlatPublicContractGateV1", dict(mapping))


def validate_plat_public_contract_boundary_set_v1(
    payload: object,
) -> PlatPublicContractBoundarySetV1:
    mapping = _require_mapping(payload, field_name="PlatPublicContractBoundarySetV1")
    _validate_common(
        mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="PlatPublicContractBoundarySetV1"
    )
    surfaces = [
        validate_plat_public_contract_surface_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("surface_refs"), "surface_refs")
    ]
    jobs = [
        validate_plat_public_contract_job_view_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("job_views"), "job_views")
    ]
    artifacts = [
        validate_plat_public_contract_artifact_view_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("artifact_views"), "artifact_views")
    ]
    identities = [
        validate_plat_public_contract_identity_view_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("identity_views"), "identity_views")
    ]
    statuses = [
        validate_plat_public_contract_status_view_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("status_views"), "status_views")
    ]
    syncs = [
        validate_plat_public_contract_sync_plan_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("sync_plans"), "sync_plans")
    ]
    releases = [
        validate_plat_public_contract_release_gate_ref_v1(item)
        for item in _validate_non_empty_list(mapping.get("release_gates"), "release_gates")
    ]
    gates = [
        validate_plat_public_contract_gate_v1(item)
        for item in _validate_non_empty_list(mapping.get("gates"), "gates")
    ]
    surface_refs = [item["surface_ref"] for item in surfaces]
    job_refs = [item["job_view_ref"] for item in jobs]
    artifact_refs = [item["artifact_view_ref"] for item in artifacts]
    identity_refs = [item["identity_view_ref"] for item in identities]
    status_refs = [item["status_view_ref"] for item in statuses]
    sync_refs = [item["sync_plan_ref"] for item in syncs]
    release_refs = [item["release_gate_ref"] for item in releases]
    _ensure_unique(surface_refs, field_name="surface_ref")
    _ensure_unique(job_refs, field_name="job_view_ref")
    _ensure_unique(artifact_refs, field_name="artifact_view_ref")
    _ensure_unique(identity_refs, field_name="identity_view_ref")
    _ensure_unique(status_refs, field_name="status_view_ref")
    _ensure_unique(sync_refs, field_name="sync_plan_ref")
    _ensure_unique(release_refs, field_name="release_gate_ref")
    _validate_component_surface_refs(
        [*jobs, *artifacts, *identities, *statuses, *syncs, *releases], set(surface_refs)
    )
    _validate_gate_refs(
        gates,
        set(surface_refs),
        set(job_refs),
        set(artifact_refs),
        set(identity_refs),
        set(status_refs),
        set(sync_refs),
        set(release_refs),
    )
    result = dict(mapping)
    result["surface_refs"] = surfaces
    result["job_views"] = jobs
    result["artifact_views"] = artifacts
    result["identity_views"] = identities
    result["status_views"] = statuses
    result["sync_plans"] = syncs
    result["release_gates"] = releases
    result["gates"] = gates
    return cast("PlatPublicContractBoundarySetV1", result)


def _validate_component_surface_refs(
    components: list[Mapping[str, object]], surface_refs: set[str]
) -> None:
    for item in components:
        if item["surface_ref"] not in surface_refs:
            raise ValueError("component surface_ref must reference a known surface")


def _validate_gate_refs(
    gates: list[PlatPublicContractGateV1],
    surface_refs: set[str],
    job_refs: set[str],
    artifact_refs: set[str],
    identity_refs: set[str],
    status_refs: set[str],
    sync_refs: set[str],
    release_refs: set[str],
) -> None:
    for gate in gates:
        for ref in gate.get("surface_refs", []):
            if ref not in surface_refs:
                raise ValueError("gate surface_refs must reference known surfaces")
        for ref in gate.get("job_view_refs", []):
            if ref not in job_refs:
                raise ValueError("gate job_view_refs must reference known job views")
        for ref in gate.get("artifact_view_refs", []):
            if ref not in artifact_refs:
                raise ValueError("gate artifact_view_refs must reference known artifact views")
        for ref in gate.get("identity_view_refs", []):
            if ref not in identity_refs:
                raise ValueError("gate identity_view_refs must reference known identity views")
        for ref in gate.get("status_view_refs", []):
            if ref not in status_refs:
                raise ValueError("gate status_view_refs must reference known status views")
        for ref in gate.get("sync_plan_refs", []):
            if ref not in sync_refs:
                raise ValueError("gate sync_plan_refs must reference known sync plans")
        for ref in gate.get("release_gate_refs", []):
            if ref not in release_refs:
                raise ValueError("gate release_gate_refs must reference known release gates")


def canonical_plat_public_contract_surface_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_surface_ref_v1(payload))


def canonical_plat_public_contract_job_view_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_job_view_ref_v1(payload))


def canonical_plat_public_contract_artifact_view_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_artifact_view_ref_v1(payload))


def canonical_plat_public_contract_identity_view_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_identity_view_ref_v1(payload))


def canonical_plat_public_contract_status_view_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_status_view_ref_v1(payload))


def canonical_plat_public_contract_sync_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_sync_plan_ref_v1(payload))


def canonical_plat_public_contract_release_gate_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_release_gate_ref_v1(payload))


def canonical_plat_public_contract_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_gate_v1(payload))


def canonical_plat_public_contract_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_plat_public_contract_boundary_set_v1(payload))


def sha256_plat_public_contract_surface_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_surface_ref_json_v1(payload))


def sha256_plat_public_contract_job_view_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_job_view_ref_json_v1(payload))


def sha256_plat_public_contract_artifact_view_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_artifact_view_ref_json_v1(payload))


def sha256_plat_public_contract_identity_view_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_identity_view_ref_json_v1(payload))


def sha256_plat_public_contract_status_view_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_status_view_ref_json_v1(payload))


def sha256_plat_public_contract_sync_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_sync_plan_ref_json_v1(payload))


def sha256_plat_public_contract_release_gate_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_release_gate_ref_json_v1(payload))


def sha256_plat_public_contract_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_gate_json_v1(payload))


def sha256_plat_public_contract_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_plat_public_contract_boundary_set_json_v1(payload))
