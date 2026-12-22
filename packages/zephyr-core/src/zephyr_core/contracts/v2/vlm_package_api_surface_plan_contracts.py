from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_PACKAGE_API_SURFACE_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmPackageApiSurfaceKindV1 = Literal[
    "metadata_constants_current",
    "future_public_metadata_api",
    "future_runtime_api",
    "future_worker_api",
    "future_provider_adapter_api",
    "future_config_schema_api",
    "future_result_schema_api",
    "future_cli_api",
    "future_model_api",
    "future_gpu_api",
    "deferred",
    "other",
]
VlmPackageApiConsumerKindV1 = Literal[
    "zephyr_core_tests",
    "root_dev_workspace",
    "future_zephyr_core_contracts",
    "future_runtime_worker",
    "future_provider_adapter",
    "future_cli",
    "future_api_server",
    "future_external_consumer",
    "deferred",
    "other",
]
VlmPackageApiDecisionKindV1 = Literal[
    "not_exposed",
    "requires_api_review",
    "requires_import_review",
    "requires_dependency_review",
    "requires_runtime_review",
    "requires_provider_review",
    "requires_model_review",
    "requires_gpu_review",
    "blocked",
    "other",
]
VlmPackageApiReviewStatusV1 = Literal[
    "planned", "review_required", "review_pending", "blocked", "unknown"
]
VlmPackageApiPrerequisiteKindV1 = Literal[
    "import_exposure_qa_passed",
    "api_review_required",
    "dependency_review_required",
    "runtime_review_required",
    "provider_review_required",
    "model_review_required",
    "gpu_review_required",
    "safety_review_required",
    "deferred",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_SURFACE_KINDS = {
    "metadata_constants_current",
    "future_public_metadata_api",
    "future_runtime_api",
    "future_worker_api",
    "future_provider_adapter_api",
    "future_config_schema_api",
    "future_result_schema_api",
    "future_cli_api",
    "future_model_api",
    "future_gpu_api",
    "deferred",
    "other",
}
_CONSUMER_KINDS = {
    "zephyr_core_tests",
    "root_dev_workspace",
    "future_zephyr_core_contracts",
    "future_runtime_worker",
    "future_provider_adapter",
    "future_cli",
    "future_api_server",
    "future_external_consumer",
    "deferred",
    "other",
}
_DECISION_KINDS = {
    "not_exposed",
    "requires_api_review",
    "requires_import_review",
    "requires_dependency_review",
    "requires_runtime_review",
    "requires_provider_review",
    "requires_model_review",
    "requires_gpu_review",
    "blocked",
    "other",
}
_REVIEW_STATUSES = {"planned", "review_required", "review_pending", "blocked", "unknown"}
_PREREQUISITE_KINDS = {
    "import_exposure_qa_passed",
    "api_review_required",
    "dependency_review_required",
    "runtime_review_required",
    "provider_review_required",
    "model_review_required",
    "gpu_review_required",
    "safety_review_required",
    "deferred",
    "other",
}
_PROHIBITED_POSITIVE_LITERAL_VALUES = {
    "exposed",
    "approved",
    "ready",
    "enabled",
    "allowed",
    "safe",
    "passed",
    "production_ready",
    "runtime_ready",
    "api_ready",
    "api_exposed",
}
_PROHIBITED_LITERAL_SUFFIXES = (
    "_exposed",
    "_approved",
    "_ready",
    "_enabled",
    "_allowed",
    "_safe",
    "_passed",
)
_NEGATIVE_LITERAL_EXCEPTIONS = {"not_exposed", "import_exposure_qa_passed"}

_PLAN_KEYS = {
    "schema_version",
    "api_surface_plan_ref",
    "surface_kind",
    "consumer_kind",
    "decision_kind",
    "review_status",
    "package_api_exposed",
    "public_api_allowed",
    "runtime_api_allowed",
    "worker_api_allowed",
    "provider_api_allowed",
    "model_api_allowed",
    "gpu_api_allowed",
    "package_ref",
    "import_exposure_ref",
    "registration_ref",
    "metadata",
}
_PREREQUISITE_KEYS = {
    "schema_version",
    "api_prerequisite_ref",
    "prerequisite_kind",
    "prerequisite_satisfied",
    "api_surface_plan_ref",
    "review_ref",
    "package_ref",
    "metadata",
}
_GATE_KEYS = {
    "schema_version",
    "api_surface_gate_ref",
    "decision_kind",
    "package_api_allowed",
    "public_api_allowed",
    "runtime_api_allowed",
    "worker_api_allowed",
    "provider_api_allowed",
    "model_api_allowed",
    "gpu_api_allowed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
    "provider_call_allowed",
    "model_download_allowed",
    "api_surface_plan_ref",
    "prerequisite_refs",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "api_surface_plans",
    "api_surface_gates",
    "prerequisites",
    "metadata",
}
_REF_KEYS = {
    "api_surface_plan_ref",
    "api_surface_gate_ref",
    "api_prerequisite_ref",
    "package_ref",
    "import_exposure_ref",
    "registration_ref",
    "review_ref",
}
_PLAN_FALSE_ONLY_KEYS = {
    "package_api_exposed",
    "public_api_allowed",
    "runtime_api_allowed",
    "worker_api_allowed",
    "provider_api_allowed",
    "model_api_allowed",
    "gpu_api_allowed",
}
_PREREQUISITE_FALSE_ONLY_KEYS = {"prerequisite_satisfied"}
_GATE_FALSE_ONLY_KEYS = {
    "package_api_allowed",
    "public_api_allowed",
    "runtime_api_allowed",
    "worker_api_allowed",
    "provider_api_allowed",
    "model_api_allowed",
    "gpu_api_allowed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
    "provider_call_allowed",
    "model_download_allowed",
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
    "api_body",
    "package_api_body",
    "runtime_api_body",
    "worker_api_body",
    "provider_adapter_body",
    "model_api_body",
    "gpu_api_body",
    "import_statement",
    "runtime_import",
    "module_source",
    "package_source",
    "dependency_spec",
    "dependency_group_payload",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "resolved_credential",
    "resolved_secret",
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
    "api_payload",
    "surface_payload",
}


class VlmPackageApiSurfacePlanRefV1(TypedDict):
    schema_version: Literal[1]
    api_surface_plan_ref: str
    surface_kind: VlmPackageApiSurfaceKindV1
    consumer_kind: VlmPackageApiConsumerKindV1
    decision_kind: VlmPackageApiDecisionKindV1
    review_status: VlmPackageApiReviewStatusV1
    package_api_exposed: Literal[False]
    public_api_allowed: Literal[False]
    runtime_api_allowed: Literal[False]
    worker_api_allowed: Literal[False]
    provider_api_allowed: Literal[False]
    model_api_allowed: Literal[False]
    gpu_api_allowed: Literal[False]
    package_ref: NotRequired[str]
    import_exposure_ref: NotRequired[str]
    registration_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageApiPrerequisiteRefV1(TypedDict):
    schema_version: Literal[1]
    api_prerequisite_ref: str
    prerequisite_kind: VlmPackageApiPrerequisiteKindV1
    prerequisite_satisfied: Literal[False]
    api_surface_plan_ref: NotRequired[str]
    review_ref: NotRequired[str]
    package_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageApiSurfaceGateV1(TypedDict):
    schema_version: Literal[1]
    api_surface_gate_ref: str
    decision_kind: VlmPackageApiDecisionKindV1
    package_api_allowed: Literal[False]
    public_api_allowed: Literal[False]
    runtime_api_allowed: Literal[False]
    worker_api_allowed: Literal[False]
    provider_api_allowed: Literal[False]
    model_api_allowed: Literal[False]
    gpu_api_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    runtime_behavior_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    model_download_allowed: Literal[False]
    api_surface_plan_ref: NotRequired[str]
    prerequisite_refs: NotRequired[list[str]]
    metadata: NotRequired[dict[str, object]]


class VlmPackageApiSurfaceBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    api_surface_plans: list[VlmPackageApiSurfacePlanRefV1]
    api_surface_gates: list[VlmPackageApiSurfaceGateV1]
    prerequisites: NotRequired[list[VlmPackageApiPrerequisiteRefV1]]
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
    if payload.get("schema_version") != VLM_PACKAGE_API_SURFACE_PLAN_CONTRACT_SCHEMA_VERSION:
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
            f"{field_name} must not contain API, runtime, or material fields: {', '.join(present)}"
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
            if (
                key_text in _RUNTIME_MATERIAL_KEYS
                or key_text in _MACHINE_EVIDENCE_KEYS
                or key_text in _UNKNOWN_RAW_MATERIAL_KEYS
            ):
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
        raise ValueError(
            f"{field_name} must not contain API/runtime/material field: {forbidden_key}"
        )
    return metadata


def _validate_literal(value: object, *, allowed: set[str], field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    lowered = value.lower()
    positive_state = lowered in _PROHIBITED_POSITIVE_LITERAL_VALUES or any(
        lowered.endswith(suffix) for suffix in _PROHIBITED_LITERAL_SUFFIXES
    )
    if positive_state and lowered not in _NEGATIVE_LITERAL_EXCEPTIONS:
        raise ValueError(f"{field_name} must not imply API exposure, approval, or readiness")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _validate_decision_kind(value: object) -> str:
    decision = _validate_literal(value, allowed=_DECISION_KINDS, field_name="decision_kind")
    lowered = decision.lower()
    if lowered != "not_exposed" and any(
        marker in lowered
        for marker in (
            "exposed",
            "approved",
            "ready",
            "enabled",
            "allowed",
            "safe",
            "production_ready",
            "runtime_ready",
            "api_ready",
            "api_exposed",
        )
    ):
        raise ValueError("decision_kind must not imply API exposure, approval, or readiness")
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


def validate_vlm_package_api_surface_plan_ref_v1(
    payload: object,
) -> VlmPackageApiSurfacePlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageApiSurfacePlanRefV1")
    _validate_common(
        mapping,
        allowed_keys=_PLAN_KEYS,
        field_name="VlmPackageApiSurfacePlanRefV1",
    )
    _validate_literal(
        mapping.get("surface_kind"), allowed=_SURFACE_KINDS, field_name="surface_kind"
    )
    _validate_literal(
        mapping.get("consumer_kind"), allowed=_CONSUMER_KINDS, field_name="consumer_kind"
    )
    _validate_decision_kind(mapping.get("decision_kind"))
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    for key in sorted(_PLAN_FALSE_ONLY_KEYS):
        if mapping.get(key) is not False:
            raise ValueError(f"{key} must be false")
    _validate_safe_id(
        _require_str(mapping, "api_surface_plan_ref", field_name="api_surface_plan_ref"),
        field_name="api_surface_plan_ref",
    )
    return cast("VlmPackageApiSurfacePlanRefV1", dict(mapping))


def validate_vlm_package_api_prerequisite_ref_v1(
    payload: object,
) -> VlmPackageApiPrerequisiteRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageApiPrerequisiteRefV1")
    _validate_common(
        mapping,
        allowed_keys=_PREREQUISITE_KEYS,
        field_name="VlmPackageApiPrerequisiteRefV1",
    )
    _validate_literal(
        mapping.get("prerequisite_kind"),
        allowed=_PREREQUISITE_KINDS,
        field_name="prerequisite_kind",
    )
    for key in sorted(_PREREQUISITE_FALSE_ONLY_KEYS):
        if mapping.get(key) is not False:
            raise ValueError(f"{key} must be false")
    _validate_safe_id(
        _require_str(mapping, "api_prerequisite_ref", field_name="api_prerequisite_ref"),
        field_name="api_prerequisite_ref",
    )
    return cast("VlmPackageApiPrerequisiteRefV1", dict(mapping))


def validate_vlm_package_api_surface_gate_v1(
    payload: object,
) -> VlmPackageApiSurfaceGateV1:
    mapping = _require_mapping(payload, field_name="VlmPackageApiSurfaceGateV1")
    _validate_common(
        mapping,
        allowed_keys=_GATE_KEYS,
        field_name="VlmPackageApiSurfaceGateV1",
    )
    _validate_decision_kind(mapping.get("decision_kind"))
    for key in sorted(_GATE_FALSE_ONLY_KEYS):
        if mapping.get(key) is not False:
            raise ValueError(f"{key} must be false")
    if "prerequisite_refs" in mapping:
        refs = mapping["prerequisite_refs"]
        if not isinstance(refs, list):
            raise TypeError("prerequisite_refs must be a list when present")
        for ref in cast("list[object]", refs):
            if not isinstance(ref, str):
                raise TypeError("prerequisite_refs entries must be strings")
            _validate_safe_id(ref, field_name="prerequisite_refs")
    _validate_safe_id(
        _require_str(mapping, "api_surface_gate_ref", field_name="api_surface_gate_ref"),
        field_name="api_surface_gate_ref",
    )
    return cast("VlmPackageApiSurfaceGateV1", dict(mapping))


def validate_vlm_package_api_surface_boundary_set_v1(
    payload: object,
) -> VlmPackageApiSurfaceBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmPackageApiSurfaceBoundarySetV1")
    _validate_common(
        mapping,
        allowed_keys=_BOUNDARY_SET_KEYS,
        field_name="VlmPackageApiSurfaceBoundarySetV1",
    )

    plans_value = mapping.get("api_surface_plans")
    if not isinstance(plans_value, list) or not plans_value:
        raise ValueError("api_surface_plans must be a non-empty list")
    plans = [
        validate_vlm_package_api_surface_plan_ref_v1(item)
        for item in cast("list[object]", plans_value)
    ]
    plan_refs = [item["api_surface_plan_ref"] for item in plans]
    _ensure_unique(plan_refs, field_name="api_surface_plan_ref")
    plan_ref_set = set(plan_refs)

    prerequisites_value = mapping.get("prerequisites", [])
    if not isinstance(prerequisites_value, list):
        raise TypeError("prerequisites must be a list when present")
    prerequisites = [
        validate_vlm_package_api_prerequisite_ref_v1(item)
        for item in cast("list[object]", prerequisites_value)
    ]
    prerequisite_refs = [item["api_prerequisite_ref"] for item in prerequisites]
    _ensure_unique(prerequisite_refs, field_name="api_prerequisite_ref")
    prerequisite_ref_set = set(prerequisite_refs)
    for prerequisite in prerequisites:
        if (
            "api_surface_plan_ref" in prerequisite
            and prerequisite["api_surface_plan_ref"] not in plan_ref_set
        ):
            raise ValueError("prerequisite api_surface_plan_ref must exist in api_surface_plans")

    gates_value = mapping.get("api_surface_gates")
    if not isinstance(gates_value, list) or not gates_value:
        raise ValueError("api_surface_gates must be a non-empty list")
    gates = [
        validate_vlm_package_api_surface_gate_v1(item) for item in cast("list[object]", gates_value)
    ]
    gate_refs = [item["api_surface_gate_ref"] for item in gates]
    _ensure_unique(gate_refs, field_name="api_surface_gate_ref")
    for gate in gates:
        if "api_surface_plan_ref" in gate and gate["api_surface_plan_ref"] not in plan_ref_set:
            raise ValueError("gate api_surface_plan_ref must exist in api_surface_plans")
        for prerequisite_ref in gate.get("prerequisite_refs", []):
            if prerequisite_ref not in prerequisite_ref_set:
                raise ValueError("gate prerequisite_refs must exist in prerequisites")

    return cast("VlmPackageApiSurfaceBoundarySetV1", dict(mapping))


def canonical_vlm_package_api_surface_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_api_surface_plan_ref_v1(payload))


def canonical_vlm_package_api_prerequisite_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_api_prerequisite_ref_v1(payload))


def canonical_vlm_package_api_surface_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_api_surface_gate_v1(payload))


def canonical_vlm_package_api_surface_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_api_surface_boundary_set_v1(payload))


def sha256_vlm_package_api_surface_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_api_surface_plan_ref_json_v1(payload))


def sha256_vlm_package_api_prerequisite_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_api_prerequisite_ref_json_v1(payload))


def sha256_vlm_package_api_surface_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_api_surface_gate_json_v1(payload))


def sha256_vlm_package_api_surface_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_api_surface_boundary_set_json_v1(payload))
