from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmRuntimePlanKindV1 = Literal[
    "package_planning",
    "worker_planning",
    "dependency_planning",
    "model_asset_planning",
    "environment_planning",
    "readiness_gate",
    "other",
]
VlmRuntimePackagePlanKindV1 = Literal[
    "future_package",
    "future_worker_package",
    "no_package_created",
    "deferred",
    "other",
]
VlmRuntimeDependencyPlanKindV1 = Literal[
    "model_framework_category",
    "inference_engine_category",
    "gpu_acceleration_category",
    "container_runtime_category",
    "document_preprocessing_category",
    "eval_tooling_category",
    "no_dependency_added",
    "deferred",
    "other",
]
VlmModelAssetPlanKindV1 = Literal[
    "model_weights_ref",
    "tokenizer_ref",
    "model_config_ref",
    "model_card_ref",
    "repo_identity_ref",
    "license_review_ref",
    "safety_review_ref",
    "redteam_plan_ref",
    "no_asset_downloaded",
    "deferred",
    "other",
]
VlmRuntimeEnvironmentPlanKindV1 = Literal[
    "local_cpu",
    "local_gpu",
    "container_cpu",
    "container_gpu",
    "k8s_cpu",
    "k8s_gpu",
    "remote_api",
    "disabled",
    "other",
]
VlmRuntimeReadinessDecisionKindV1 = Literal[
    "not_ready",
    "requires_runtime_review",
    "requires_dependency_review",
    "requires_model_asset_review",
    "requires_gpu_review",
    "requires_security_review",
    "blocked",
    "other",
]
VlmRuntimePlanReviewStatusV1 = Literal[
    "planned", "review_required", "review_pending", "blocked", "unknown"
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_RUNTIME_PLAN_KINDS = {
    "package_planning",
    "worker_planning",
    "dependency_planning",
    "model_asset_planning",
    "environment_planning",
    "readiness_gate",
    "other",
}
_PACKAGE_PLAN_KINDS = {
    "future_package",
    "future_worker_package",
    "no_package_created",
    "deferred",
    "other",
}
_DEPENDENCY_PLAN_KINDS = {
    "model_framework_category",
    "inference_engine_category",
    "gpu_acceleration_category",
    "container_runtime_category",
    "document_preprocessing_category",
    "eval_tooling_category",
    "no_dependency_added",
    "deferred",
    "other",
}
_MODEL_ASSET_PLAN_KINDS = {
    "model_weights_ref",
    "tokenizer_ref",
    "model_config_ref",
    "model_card_ref",
    "repo_identity_ref",
    "license_review_ref",
    "safety_review_ref",
    "redteam_plan_ref",
    "no_asset_downloaded",
    "deferred",
    "other",
}
_ENVIRONMENT_PLAN_KINDS = {
    "local_cpu",
    "local_gpu",
    "container_cpu",
    "container_gpu",
    "k8s_cpu",
    "k8s_gpu",
    "remote_api",
    "disabled",
    "other",
}
_READINESS_DECISION_KINDS = {
    "not_ready",
    "requires_runtime_review",
    "requires_dependency_review",
    "requires_model_asset_review",
    "requires_gpu_review",
    "requires_security_review",
    "blocked",
    "other",
}
_REVIEW_STATUSES = {"planned", "review_required", "review_pending", "blocked", "unknown"}
_PROHIBITED_POSITIVE_LITERAL_VALUES = {
    "ready",
    "approved",
    "enabled",
    "created",
    "downloaded",
    "installed",
    "executed",
    "passed",
    "safe",
    "production_ready",
}
_PROHIBITED_DECISION_MARKERS = (
    "approved",
    "enabled",
    "created",
    "downloaded",
    "installed",
    "executed",
    "passed",
    "safe",
    "production_ready",
)

_RUNTIME_PLAN_KEYS = {
    "schema_version",
    "runtime_plan_ref",
    "plan_kind",
    "review_status",
    "vlm_provider_ref",
    "model_card_ref",
    "license_review_ref",
    "safety_review_ref",
    "redteam_plan_ref",
    "metadata",
}
_PACKAGE_PLAN_KEYS = {
    "schema_version",
    "package_plan_ref",
    "package_plan_kind",
    "package_created",
    "future_package_ref",
    "worker_package_ref",
    "metadata",
}
_DEPENDENCY_PLAN_KEYS = {
    "schema_version",
    "dependency_plan_ref",
    "dependency_plan_kind",
    "dependency_added",
    "dependency_install_allowed",
    "dependency_category_ref",
    "review_ref",
    "metadata",
}
_MODEL_ASSET_PLAN_KEYS = {
    "schema_version",
    "model_asset_plan_ref",
    "asset_plan_kind",
    "model_asset_downloaded",
    "model_download_allowed",
    "model_card_ref",
    "repository_ref",
    "license_review_ref",
    "safety_review_ref",
    "metadata",
}
_ENVIRONMENT_PLAN_KEYS = {
    "schema_version",
    "environment_plan_ref",
    "environment_kind",
    "gpu_runtime_enabled",
    "network_allowed_by_default",
    "resource_profile_ref",
    "container_profile_ref",
    "k8s_profile_ref",
    "gpu_profile_ref",
    "provider_gate_ref",
    "metadata",
}
_READINESS_GATE_KEYS = {
    "schema_version",
    "readiness_gate_ref",
    "decision_kind",
    "runtime_ready",
    "package_creation_allowed",
    "dependency_install_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "provider_call_allowed",
    "eval_execution_allowed",
    "runtime_plan_ref",
    "package_plan_ref",
    "dependency_plan_ref",
    "model_asset_plan_ref",
    "environment_plan_ref",
    "safety_review_ref",
    "license_review_ref",
    "redteam_review_ref",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "runtime_plans",
    "readiness_gates",
    "package_plans",
    "dependency_plans",
    "model_asset_plans",
    "environment_plans",
    "metadata",
}
_REF_KEYS = {
    "runtime_plan_ref",
    "vlm_provider_ref",
    "model_card_ref",
    "license_review_ref",
    "safety_review_ref",
    "redteam_plan_ref",
    "package_plan_ref",
    "future_package_ref",
    "worker_package_ref",
    "dependency_plan_ref",
    "dependency_category_ref",
    "review_ref",
    "model_asset_plan_ref",
    "repository_ref",
    "environment_plan_ref",
    "resource_profile_ref",
    "container_profile_ref",
    "k8s_profile_ref",
    "gpu_profile_ref",
    "provider_gate_ref",
    "readiness_gate_ref",
    "redteam_review_ref",
}
_SECRET_KEY_MARKERS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "bearer",
    "authorization",
    "plaintext",
    "ciphertext",
    "key_material",
    "file_contents",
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
    "refresh_token=",
)
_RUNTIME_MATERIAL_KEYS = {
    "provider_response",
    "backend_request",
    "backend_response",
    "github_api_response",
    "huggingface_api_response",
    "model_card_markdown",
    "readme_text",
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "test_case_body",
    "expected_output",
    "actual_output",
    "eval_result_body",
    "eval_log",
    "document_text",
    "source_document_payload",
    "raw_document_payload",
    "package_source",
    "package_file",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "model_output",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "inference_result",
    "prompt_payload",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "weights_path",
    "resolved_credential",
    "resolved_secret",
    "safety_conclusion",
    "license_conclusion",
    "approval_result",
    "runtime_readiness_result",
}
_MACHINE_EVIDENCE_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
}
_UNKNOWN_RAW_MATERIAL_KEYS = {
    "payload",
    "data",
    "body",
    "request",
    "response",
    "model",
    "weights",
    "endpoint",
    "provider_payload",
    "runtime_payload",
    "package_payload",
    "dependency_payload",
    "asset_payload",
    "environment_payload",
}


class VlmRuntimePlanRefV1(TypedDict):
    schema_version: Literal[1]
    runtime_plan_ref: str
    plan_kind: VlmRuntimePlanKindV1
    review_status: VlmRuntimePlanReviewStatusV1
    vlm_provider_ref: NotRequired[str]
    model_card_ref: NotRequired[str]
    license_review_ref: NotRequired[str]
    safety_review_ref: NotRequired[str]
    redteam_plan_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRuntimePackagePlanRefV1(TypedDict):
    schema_version: Literal[1]
    package_plan_ref: str
    package_plan_kind: VlmRuntimePackagePlanKindV1
    package_created: Literal[False]
    future_package_ref: NotRequired[str]
    worker_package_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRuntimeDependencyPlanRefV1(TypedDict):
    schema_version: Literal[1]
    dependency_plan_ref: str
    dependency_plan_kind: VlmRuntimeDependencyPlanKindV1
    dependency_added: Literal[False]
    dependency_install_allowed: Literal[False]
    dependency_category_ref: NotRequired[str]
    review_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmModelAssetPlanRefV1(TypedDict):
    schema_version: Literal[1]
    model_asset_plan_ref: str
    asset_plan_kind: VlmModelAssetPlanKindV1
    model_asset_downloaded: Literal[False]
    model_download_allowed: Literal[False]
    model_card_ref: NotRequired[str]
    repository_ref: NotRequired[str]
    license_review_ref: NotRequired[str]
    safety_review_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRuntimeEnvironmentPlanRefV1(TypedDict):
    schema_version: Literal[1]
    environment_plan_ref: str
    environment_kind: VlmRuntimeEnvironmentPlanKindV1
    gpu_runtime_enabled: Literal[False]
    network_allowed_by_default: Literal[False]
    resource_profile_ref: NotRequired[str]
    container_profile_ref: NotRequired[str]
    k8s_profile_ref: NotRequired[str]
    gpu_profile_ref: NotRequired[str]
    provider_gate_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRuntimeReadinessGateV1(TypedDict):
    schema_version: Literal[1]
    readiness_gate_ref: str
    decision_kind: VlmRuntimeReadinessDecisionKindV1
    runtime_ready: Literal[False]
    package_creation_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    eval_execution_allowed: Literal[False]
    runtime_plan_ref: NotRequired[str]
    package_plan_ref: NotRequired[str]
    dependency_plan_ref: NotRequired[str]
    model_asset_plan_ref: NotRequired[str]
    environment_plan_ref: NotRequired[str]
    safety_review_ref: NotRequired[str]
    license_review_ref: NotRequired[str]
    redteam_review_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRuntimePlanBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    runtime_plans: list[VlmRuntimePlanRefV1]
    readiness_gates: list[VlmRuntimeReadinessGateV1]
    package_plans: NotRequired[list[VlmRuntimePackagePlanRefV1]]
    dependency_plans: NotRequired[list[VlmRuntimeDependencyPlanRefV1]]
    model_asset_plans: NotRequired[list[VlmModelAssetPlanRefV1]]
    environment_plans: NotRequired[list[VlmRuntimeEnvironmentPlanRefV1]]
    metadata: NotRequired[dict[str, object]]


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_mapping(payload: object, *, field_name: str) -> Mapping[str, object]:
    if not isinstance(payload, Mapping):
        raise TypeError(f"{field_name} must be a mapping")
    return cast("Mapping[str, object]", payload)


def _require_str(payload: Mapping[str, object], key: str, *, field_name: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty")
    return value


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a path-safe identifier")
    return value


def _validate_optional_safe_id(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when present")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty when present")
    return _validate_safe_id(value, field_name=field_name)


def _validate_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_allowed_keys(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    unknown_keys = set(payload) - allowed_keys
    if unknown_keys:
        raise ValueError(
            f"{field_name} contains unsupported top-level keys: {', '.join(sorted(unknown_keys))}"
        )


def _reject_raw_material_keys(payload: Mapping[str, object], *, field_name: str) -> None:
    present = sorted(set(payload) & (_UNKNOWN_RAW_MATERIAL_KEYS | _RUNTIME_MATERIAL_KEYS))
    if present:
        raise ValueError(
            f"{field_name} must not contain runtime or material fields: {', '.join(present)}"
        )
    machine_evidence = sorted(set(payload) & _MACHINE_EVIDENCE_KEYS)
    if machine_evidence:
        raise ValueError(
            f"{field_name} must not contain Machine Evidence payload fields: "
            f"{', '.join(machine_evidence)}"
        )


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
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _contains_forbidden_material_key(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key)
            if key_text in _RUNTIME_MATERIAL_KEYS or key_text in _MACHINE_EVIDENCE_KEYS:
                return key_text
            nested = _contains_forbidden_material_key(item)
            if nested is not None:
                return nested
        return None
    if isinstance(value, list):
        for item in cast("list[object]", value):
            nested = _contains_forbidden_material_key(item)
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
    forbidden_key = _contains_forbidden_material_key(metadata)
    if forbidden_key is not None:
        raise ValueError(f"{field_name} must not contain runtime/material field: {forbidden_key}")
    return metadata


def _validate_literal(value: object, *, allowed: set[str], field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    lowered = value.lower()
    positive_state = (
        lowered in _PROHIBITED_POSITIVE_LITERAL_VALUES
        or lowered.endswith("_approved")
        or lowered.endswith("_enabled")
        or lowered.endswith("_created")
        or lowered.endswith("_downloaded")
        or lowered.endswith("_installed")
        or lowered.endswith("_executed")
        or lowered.endswith("_passed")
        or lowered.endswith("_safe")
        or lowered == "runtime_ready"
        or lowered == "production_ready"
    )
    negative_exception = lowered in {
        "not_ready",
        "no_package_created",
        "no_dependency_added",
        "no_asset_downloaded",
    }
    if positive_state and not negative_exception:
        raise ValueError(f"{field_name} must not imply readiness, approval, or execution")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _validate_decision_kind(value: object) -> str:
    decision = _validate_literal(
        value, allowed=_READINESS_DECISION_KINDS, field_name="decision_kind"
    )
    lowered = decision.lower()
    if lowered != "not_ready" and any(marker in lowered for marker in _PROHIBITED_DECISION_MARKERS):
        raise ValueError("decision_kind must not imply readiness, approval, or execution")
    return decision


def _ensure_unique(values: list[str], *, field_name: str) -> None:
    duplicates = sorted({value for value in values if values.count(value) > 1})
    if duplicates:
        raise ValueError(f"{field_name} values must be unique: {', '.join(duplicates)}")


def _validate_common(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    _reject_raw_material_keys(payload, field_name=field_name)
    _validate_allowed_keys(payload, allowed_keys=allowed_keys, field_name=field_name)
    _validate_schema_version(payload, field_name=field_name)
    for key in sorted(_REF_KEYS & set(payload)):
        _validate_optional_safe_id(payload, key, field_name=f"{field_name}.{key}")
    _validate_metadata(payload, "metadata", field_name=f"{field_name}.metadata")


def validate_vlm_runtime_plan_ref_v1(payload: object) -> VlmRuntimePlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmRuntimePlanRefV1")
    _validate_common(mapping, allowed_keys=_RUNTIME_PLAN_KEYS, field_name="VlmRuntimePlanRefV1")
    _validate_literal(mapping.get("plan_kind"), allowed=_RUNTIME_PLAN_KINDS, field_name="plan_kind")
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_safe_id(
        _require_str(mapping, "runtime_plan_ref", field_name="runtime_plan_ref"),
        field_name="runtime_plan_ref",
    )
    return cast("VlmRuntimePlanRefV1", dict(mapping))


def validate_vlm_runtime_package_plan_ref_v1(
    payload: object,
) -> VlmRuntimePackagePlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmRuntimePackagePlanRefV1")
    _validate_common(
        mapping, allowed_keys=_PACKAGE_PLAN_KEYS, field_name="VlmRuntimePackagePlanRefV1"
    )
    _validate_literal(
        mapping.get("package_plan_kind"),
        allowed=_PACKAGE_PLAN_KINDS,
        field_name="package_plan_kind",
    )
    if mapping.get("package_created") is not False:
        raise ValueError("package_created must be false")
    _validate_safe_id(
        _require_str(mapping, "package_plan_ref", field_name="package_plan_ref"),
        field_name="package_plan_ref",
    )
    return cast("VlmRuntimePackagePlanRefV1", dict(mapping))


def validate_vlm_runtime_dependency_plan_ref_v1(
    payload: object,
) -> VlmRuntimeDependencyPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmRuntimeDependencyPlanRefV1")
    _validate_common(
        mapping,
        allowed_keys=_DEPENDENCY_PLAN_KEYS,
        field_name="VlmRuntimeDependencyPlanRefV1",
    )
    _validate_literal(
        mapping.get("dependency_plan_kind"),
        allowed=_DEPENDENCY_PLAN_KINDS,
        field_name="dependency_plan_kind",
    )
    if mapping.get("dependency_added") is not False:
        raise ValueError("dependency_added must be false")
    if mapping.get("dependency_install_allowed") is not False:
        raise ValueError("dependency_install_allowed must be false")
    _validate_safe_id(
        _require_str(mapping, "dependency_plan_ref", field_name="dependency_plan_ref"),
        field_name="dependency_plan_ref",
    )
    return cast("VlmRuntimeDependencyPlanRefV1", dict(mapping))


def validate_vlm_model_asset_plan_ref_v1(payload: object) -> VlmModelAssetPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmModelAssetPlanRefV1")
    _validate_common(
        mapping,
        allowed_keys=_MODEL_ASSET_PLAN_KEYS,
        field_name="VlmModelAssetPlanRefV1",
    )
    _validate_literal(
        mapping.get("asset_plan_kind"),
        allowed=_MODEL_ASSET_PLAN_KINDS,
        field_name="asset_plan_kind",
    )
    if mapping.get("model_asset_downloaded") is not False:
        raise ValueError("model_asset_downloaded must be false")
    if mapping.get("model_download_allowed") is not False:
        raise ValueError("model_download_allowed must be false")
    _validate_safe_id(
        _require_str(mapping, "model_asset_plan_ref", field_name="model_asset_plan_ref"),
        field_name="model_asset_plan_ref",
    )
    return cast("VlmModelAssetPlanRefV1", dict(mapping))


def validate_vlm_runtime_environment_plan_ref_v1(
    payload: object,
) -> VlmRuntimeEnvironmentPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmRuntimeEnvironmentPlanRefV1")
    _validate_common(
        mapping,
        allowed_keys=_ENVIRONMENT_PLAN_KEYS,
        field_name="VlmRuntimeEnvironmentPlanRefV1",
    )
    environment_kind = _validate_literal(
        mapping.get("environment_kind"),
        allowed=_ENVIRONMENT_PLAN_KINDS,
        field_name="environment_kind",
    )
    if mapping.get("gpu_runtime_enabled") is not False:
        raise ValueError("gpu_runtime_enabled must be false")
    if mapping.get("network_allowed_by_default") is not False:
        raise ValueError("network_allowed_by_default must be false")
    if environment_kind == "remote_api" and "provider_gate_ref" not in mapping:
        raise ValueError("remote_api environment requires provider_gate_ref")
    _validate_safe_id(
        _require_str(mapping, "environment_plan_ref", field_name="environment_plan_ref"),
        field_name="environment_plan_ref",
    )
    return cast("VlmRuntimeEnvironmentPlanRefV1", dict(mapping))


def validate_vlm_runtime_readiness_gate_v1(payload: object) -> VlmRuntimeReadinessGateV1:
    mapping = _require_mapping(payload, field_name="VlmRuntimeReadinessGateV1")
    _validate_common(
        mapping, allowed_keys=_READINESS_GATE_KEYS, field_name="VlmRuntimeReadinessGateV1"
    )
    _validate_decision_kind(mapping.get("decision_kind"))
    for key in (
        "runtime_ready",
        "package_creation_allowed",
        "dependency_install_allowed",
        "model_download_allowed",
        "gpu_runtime_allowed",
        "provider_call_allowed",
        "eval_execution_allowed",
    ):
        if mapping.get(key) is not False:
            raise ValueError(f"{key} must be false")
    _validate_safe_id(
        _require_str(mapping, "readiness_gate_ref", field_name="readiness_gate_ref"),
        field_name="readiness_gate_ref",
    )
    return cast("VlmRuntimeReadinessGateV1", dict(mapping))


def validate_vlm_runtime_plan_boundary_set_v1(payload: object) -> VlmRuntimePlanBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmRuntimePlanBoundarySetV1")
    _validate_common(
        mapping,
        allowed_keys=_BOUNDARY_SET_KEYS,
        field_name="VlmRuntimePlanBoundarySetV1",
    )

    runtime_plans_value = mapping.get("runtime_plans")
    if not isinstance(runtime_plans_value, list) or not runtime_plans_value:
        raise ValueError("runtime_plans must be a non-empty list")
    runtime_plans = [
        validate_vlm_runtime_plan_ref_v1(item) for item in cast("list[object]", runtime_plans_value)
    ]
    runtime_plan_refs = [item["runtime_plan_ref"] for item in runtime_plans]
    _ensure_unique(runtime_plan_refs, field_name="runtime_plan_ref")
    runtime_plan_ref_set = set(runtime_plan_refs)

    package_plans_value = mapping.get("package_plans", [])
    if not isinstance(package_plans_value, list):
        raise TypeError("package_plans must be a list when present")
    package_plans = [
        validate_vlm_runtime_package_plan_ref_v1(item)
        for item in cast("list[object]", package_plans_value)
    ]
    package_plan_refs = [item["package_plan_ref"] for item in package_plans]
    _ensure_unique(package_plan_refs, field_name="package_plan_ref")
    package_plan_ref_set = set(package_plan_refs)

    dependency_plans_value = mapping.get("dependency_plans", [])
    if not isinstance(dependency_plans_value, list):
        raise TypeError("dependency_plans must be a list when present")
    dependency_plans = [
        validate_vlm_runtime_dependency_plan_ref_v1(item)
        for item in cast("list[object]", dependency_plans_value)
    ]
    dependency_plan_refs = [item["dependency_plan_ref"] for item in dependency_plans]
    _ensure_unique(dependency_plan_refs, field_name="dependency_plan_ref")
    dependency_plan_ref_set = set(dependency_plan_refs)

    model_asset_plans_value = mapping.get("model_asset_plans", [])
    if not isinstance(model_asset_plans_value, list):
        raise TypeError("model_asset_plans must be a list when present")
    model_asset_plans = [
        validate_vlm_model_asset_plan_ref_v1(item)
        for item in cast("list[object]", model_asset_plans_value)
    ]
    model_asset_plan_refs = [item["model_asset_plan_ref"] for item in model_asset_plans]
    _ensure_unique(model_asset_plan_refs, field_name="model_asset_plan_ref")
    model_asset_plan_ref_set = set(model_asset_plan_refs)

    environment_plans_value = mapping.get("environment_plans", [])
    if not isinstance(environment_plans_value, list):
        raise TypeError("environment_plans must be a list when present")
    environment_plans = [
        validate_vlm_runtime_environment_plan_ref_v1(item)
        for item in cast("list[object]", environment_plans_value)
    ]
    environment_plan_refs = [item["environment_plan_ref"] for item in environment_plans]
    _ensure_unique(environment_plan_refs, field_name="environment_plan_ref")
    environment_plan_ref_set = set(environment_plan_refs)

    readiness_gates_value = mapping.get("readiness_gates")
    if not isinstance(readiness_gates_value, list) or not readiness_gates_value:
        raise ValueError("readiness_gates must be a non-empty list")
    readiness_gates = [
        validate_vlm_runtime_readiness_gate_v1(item)
        for item in cast("list[object]", readiness_gates_value)
    ]
    readiness_gate_refs = [item["readiness_gate_ref"] for item in readiness_gates]
    _ensure_unique(readiness_gate_refs, field_name="readiness_gate_ref")
    for gate in readiness_gates:
        if "runtime_plan_ref" in gate and gate["runtime_plan_ref"] not in runtime_plan_ref_set:
            raise ValueError("readiness gate runtime_plan_ref must exist in runtime_plans")
        if "package_plan_ref" in gate and gate["package_plan_ref"] not in package_plan_ref_set:
            raise ValueError("readiness gate package_plan_ref must exist in package_plans")
        if (
            "dependency_plan_ref" in gate
            and gate["dependency_plan_ref"] not in dependency_plan_ref_set
        ):
            raise ValueError("readiness gate dependency_plan_ref must exist in dependency_plans")
        if (
            "model_asset_plan_ref" in gate
            and gate["model_asset_plan_ref"] not in model_asset_plan_ref_set
        ):
            raise ValueError("readiness gate model_asset_plan_ref must exist in model_asset_plans")
        if (
            "environment_plan_ref" in gate
            and gate["environment_plan_ref"] not in environment_plan_ref_set
        ):
            raise ValueError("readiness gate environment_plan_ref must exist in environment_plans")

    return cast("VlmRuntimePlanBoundarySetV1", dict(mapping))


def canonical_vlm_runtime_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_runtime_plan_ref_v1(payload))


def canonical_vlm_runtime_package_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_runtime_package_plan_ref_v1(payload))


def canonical_vlm_runtime_dependency_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_runtime_dependency_plan_ref_v1(payload))


def canonical_vlm_model_asset_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_model_asset_plan_ref_v1(payload))


def canonical_vlm_runtime_environment_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_runtime_environment_plan_ref_v1(payload))


def canonical_vlm_runtime_readiness_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_runtime_readiness_gate_v1(payload))


def canonical_vlm_runtime_plan_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_runtime_plan_boundary_set_v1(payload))


def sha256_vlm_runtime_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_runtime_plan_ref_json_v1(payload))


def sha256_vlm_runtime_package_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_runtime_package_plan_ref_json_v1(payload))


def sha256_vlm_runtime_dependency_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_runtime_dependency_plan_ref_json_v1(payload))


def sha256_vlm_model_asset_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_model_asset_plan_ref_json_v1(payload))


def sha256_vlm_runtime_environment_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_runtime_environment_plan_ref_json_v1(payload))


def sha256_vlm_runtime_readiness_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_runtime_readiness_gate_json_v1(payload))


def sha256_vlm_runtime_plan_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_runtime_plan_boundary_set_json_v1(payload))
