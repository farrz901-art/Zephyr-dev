from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_PACKAGE_PROVIDER_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmPackageProviderKindV1 = Literal[
    "local_document_vlm_candidate",
    "remote_vlm_provider_candidate",
    "offline_stub_candidate",
    "deferred",
    "other",
]
VlmPackageProviderExecutionModeV1 = Literal[
    "deferred",
    "local_model_execution_deferred",
    "remote_provider_execution_deferred",
    "offline_stub_deferred",
    "other",
]
VlmPackageProviderCandidateKindV1 = Literal[
    "deepseek_ocr_candidate",
    "deepseek_ocr_2_candidate",
    "generic_local_document_vlm_candidate",
    "generic_remote_vlm_provider_candidate",
    "deferred",
]
VlmPackageProviderDecisionKindV1 = Literal[
    "not_created",
    "requires_provider_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_safety_review",
    "requires_routing_review",
    "blocked",
    "other",
]
VlmPackageProviderReviewStatusV1 = Literal[
    "planned", "review_required", "review_pending", "blocked", "unknown"
]
VlmPackageProviderPrerequisiteKindV1 = Literal[
    "runtime_skeleton_qa_passed",
    "provider_review_required",
    "dependency_review_required",
    "model_review_required",
    "gpu_review_required",
    "routing_review_required",
    "safety_review_required",
    "deferred",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_PROVIDER_KINDS = {
    "local_document_vlm_candidate",
    "remote_vlm_provider_candidate",
    "offline_stub_candidate",
    "deferred",
    "other",
}
_EXECUTION_MODES = {
    "deferred",
    "local_model_execution_deferred",
    "remote_provider_execution_deferred",
    "offline_stub_deferred",
    "other",
}
_CANDIDATE_KINDS = {
    "deepseek_ocr_candidate",
    "deepseek_ocr_2_candidate",
    "generic_local_document_vlm_candidate",
    "generic_remote_vlm_provider_candidate",
    "deferred",
}
_DECISION_KINDS = {
    "not_created",
    "requires_provider_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_safety_review",
    "requires_routing_review",
    "blocked",
    "other",
}
_REVIEW_STATUSES = {"planned", "review_required", "review_pending", "blocked", "unknown"}
_PREREQUISITE_KINDS = {
    "runtime_skeleton_qa_passed",
    "provider_review_required",
    "dependency_review_required",
    "model_review_required",
    "gpu_review_required",
    "routing_review_required",
    "safety_review_required",
    "deferred",
    "other",
}
_POSITIVE_LITERAL_VALUES = {
    "created",
    "approved",
    "ready",
    "enabled",
    "allowed",
    "connected",
    "downloaded",
    "safe",
    "passed",
    "production_ready",
    "provider_ready",
    "runtime_ready",
    "model_ready",
    "gpu_ready",
}
_POSITIVE_LITERAL_SUFFIXES = (
    "_created",
    "_approved",
    "_ready",
    "_enabled",
    "_allowed",
    "_connected",
    "_downloaded",
    "_safe",
    "_passed",
)
_NEGATIVE_LITERAL_EXCEPTIONS = {"not_created", "runtime_skeleton_qa_passed"}
_FALSE_ONLY_KEYS = {
    "provider_adapter_allowed",
    "provider_call_allowed",
    "local_model_connection_allowed",
    "remote_provider_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
}
_PLAN_KEYS = {
    "schema_version",
    "provider_plan_ref",
    "provider_kind",
    "execution_mode",
    "candidate_kind",
    "candidate_ref",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "package_ref",
    "runtime_skeleton_ref",
    "api_surface_ref",
    "metadata",
}
_PREREQUISITE_KEYS = {
    "schema_version",
    "provider_prerequisite_ref",
    "prerequisite_kind",
    "prerequisite_satisfied",
    "provider_plan_ref",
    "review_ref",
    "package_ref",
    "metadata",
}
_GATE_KEYS = {
    "schema_version",
    "provider_gate_ref",
    "decision_kind",
    *_FALSE_ONLY_KEYS,
    "provider_plan_ref",
    "prerequisite_refs",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "provider_plans",
    "provider_gates",
    "prerequisites",
    "metadata",
}
_REF_KEYS = {
    "provider_plan_ref",
    "provider_prerequisite_ref",
    "provider_gate_ref",
    "candidate_ref",
    "package_ref",
    "runtime_skeleton_ref",
    "api_surface_ref",
    "review_ref",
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
    "provider_adapter_body",
    "provider_call_body",
    "provider_response",
    "model_output",
    "vlm_output",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "tokenizer",
    "dependency_spec",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "provider_endpoint",
    "provider_sdk",
    "model_id",
    "model_binary",
    "model_config_payload",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
}
_RAW_MATERIAL_KEYS = {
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
    "provider_plan_payload",
    "provider_call_payload",
    "model_payload",
    "gpu_payload",
}
_MACHINE_EVIDENCE_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "machine_evidence",
}
_OCR_AGENT_PREFIX = "".join(chr(code) for code in (112, 97, 100, 100, 108, 101))
_OCR_AGENT_PROVIDER_MARKERS = (_OCR_AGENT_PREFIX + "ocr", _OCR_AGENT_PREFIX + "_ocr")


class VlmPackageProviderPlanRefV1(TypedDict):
    schema_version: Literal[1]
    provider_plan_ref: str
    provider_kind: VlmPackageProviderKindV1
    execution_mode: VlmPackageProviderExecutionModeV1
    candidate_kind: VlmPackageProviderCandidateKindV1
    candidate_ref: str
    decision_kind: VlmPackageProviderDecisionKindV1
    review_status: VlmPackageProviderReviewStatusV1
    provider_adapter_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    local_model_connection_allowed: Literal[False]
    remote_provider_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    runtime_behavior_allowed: Literal[False]
    package_ref: NotRequired[str]
    runtime_skeleton_ref: NotRequired[str]
    api_surface_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageProviderPrerequisiteRefV1(TypedDict):
    schema_version: Literal[1]
    provider_prerequisite_ref: str
    prerequisite_kind: VlmPackageProviderPrerequisiteKindV1
    prerequisite_satisfied: Literal[False]
    provider_plan_ref: NotRequired[str]
    review_ref: NotRequired[str]
    package_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageProviderGateV1(TypedDict):
    schema_version: Literal[1]
    provider_gate_ref: str
    decision_kind: VlmPackageProviderDecisionKindV1
    provider_adapter_allowed: Literal[False]
    provider_call_allowed: Literal[False]
    local_model_connection_allowed: Literal[False]
    remote_provider_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    dependency_install_allowed: Literal[False]
    runtime_behavior_allowed: Literal[False]
    provider_plan_ref: NotRequired[str]
    prerequisite_refs: NotRequired[list[str]]
    metadata: NotRequired[dict[str, object]]


class VlmPackageProviderBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    provider_plans: list[VlmPackageProviderPlanRefV1]
    provider_gates: list[VlmPackageProviderGateV1]
    prerequisites: NotRequired[list[VlmPackageProviderPrerequisiteRefV1]]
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
    if payload.get("schema_version") != VLM_PACKAGE_PROVIDER_PLAN_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_allowed_keys(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    unknown_keys = set(payload) - allowed_keys
    if unknown_keys:
        raise ValueError(
            f"{field_name} contains unsupported keys: {', '.join(sorted(unknown_keys))}"
        )


def _validate_safe_ref(value: object, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty")
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a path-safe ref")
    lowered = value.lower()
    if any(marker in lowered for marker in _OCR_AGENT_PROVIDER_MARKERS):
        raise ValueError("PaddleOCR must not be represented as a VLM provider candidate")
    for marker in ("http://", "https://", "://", "/", "\\"):
        if marker in value:
            raise ValueError(f"{field_name} must not contain URLs or local paths")
    return value


def _validate_optional_refs(payload: Mapping[str, object], *, field_name: str) -> None:
    for key in sorted(_REF_KEYS & set(payload)):
        _validate_safe_ref(payload[key], field_name=f"{field_name}.{key}")


def _validate_literal(value: object, *, allowed: set[str], field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string")
    lowered = value.lower()
    positive_state = lowered in _POSITIVE_LITERAL_VALUES or any(
        lowered.endswith(suffix) for suffix in _POSITIVE_LITERAL_SUFFIXES
    )
    if positive_state and lowered not in _NEGATIVE_LITERAL_EXCEPTIONS:
        raise ValueError(f"{field_name} must not imply provider/model/GPU readiness")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _reject_material_keys(payload: Mapping[str, object], *, field_name: str) -> None:
    material_keys = sorted(set(payload) & (_MATERIAL_KEYS | _RAW_MATERIAL_KEYS))
    if material_keys:
        raise ValueError(
            f"{field_name} must not contain provider/model/GPU material fields: "
            f"{', '.join(material_keys)}"
        )
    machine_evidence = sorted(set(payload) & _MACHINE_EVIDENCE_KEYS)
    if machine_evidence:
        raise ValueError(
            f"{field_name} must not contain Machine Evidence fields: {', '.join(machine_evidence)}"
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
        return None
    if isinstance(value, list):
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
    forbidden_key = _find_forbidden_nested_key(metadata)
    if forbidden_key is not None:
        raise ValueError(f"{field_name} must not contain material field: {forbidden_key}")
    return metadata


def _validate_common(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    _reject_material_keys(payload, field_name=field_name)
    _validate_allowed_keys(payload, allowed_keys=allowed_keys, field_name=field_name)
    _validate_schema_version(payload, field_name=field_name)
    _validate_optional_refs(payload, field_name=field_name)
    _validate_metadata(payload, "metadata", field_name=f"{field_name}.metadata")


def _validate_false_only(payload: Mapping[str, object], *, keys: set[str]) -> None:
    for key in sorted(keys):
        if payload.get(key) is not False:
            raise ValueError(f"{key} must be false")


def _ensure_unique(values: list[str], *, field_name: str) -> None:
    duplicates = sorted({value for value in values if values.count(value) > 1})
    if duplicates:
        raise ValueError(f"{field_name} values must be unique: {', '.join(duplicates)}")


def validate_vlm_package_provider_plan_ref_v1(payload: object) -> VlmPackageProviderPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageProviderPlanRefV1")
    _validate_common(mapping, allowed_keys=_PLAN_KEYS, field_name="VlmPackageProviderPlanRefV1")
    _validate_literal(
        mapping.get("provider_kind"), allowed=_PROVIDER_KINDS, field_name="provider_kind"
    )
    _validate_literal(
        mapping.get("execution_mode"), allowed=_EXECUTION_MODES, field_name="execution_mode"
    )
    _validate_literal(
        mapping.get("candidate_kind"), allowed=_CANDIDATE_KINDS, field_name="candidate_kind"
    )
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_safe_ref(mapping.get("provider_plan_ref"), field_name="provider_plan_ref")
    _validate_safe_ref(mapping.get("candidate_ref"), field_name="candidate_ref")
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    return cast("VlmPackageProviderPlanRefV1", dict(mapping))


def validate_vlm_package_provider_prerequisite_ref_v1(
    payload: object,
) -> VlmPackageProviderPrerequisiteRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageProviderPrerequisiteRefV1")
    _validate_common(
        mapping,
        allowed_keys=_PREREQUISITE_KEYS,
        field_name="VlmPackageProviderPrerequisiteRefV1",
    )
    _validate_literal(
        mapping.get("prerequisite_kind"),
        allowed=_PREREQUISITE_KINDS,
        field_name="prerequisite_kind",
    )
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    _validate_safe_ref(
        mapping.get("provider_prerequisite_ref"), field_name="provider_prerequisite_ref"
    )
    return cast("VlmPackageProviderPrerequisiteRefV1", dict(mapping))


def validate_vlm_package_provider_gate_v1(payload: object) -> VlmPackageProviderGateV1:
    mapping = _require_mapping(payload, field_name="VlmPackageProviderGateV1")
    _validate_common(mapping, allowed_keys=_GATE_KEYS, field_name="VlmPackageProviderGateV1")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_safe_ref(mapping.get("provider_gate_ref"), field_name="provider_gate_ref")
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    if "prerequisite_refs" in mapping:
        refs = mapping["prerequisite_refs"]
        if not isinstance(refs, list):
            raise TypeError("prerequisite_refs must be a list when present")
        for ref in cast("list[object]", refs):
            _validate_safe_ref(ref, field_name="prerequisite_refs")
    return cast("VlmPackageProviderGateV1", dict(mapping))


def validate_vlm_package_provider_boundary_set_v1(
    payload: object,
) -> VlmPackageProviderBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmPackageProviderBoundarySetV1")
    _validate_common(
        mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="VlmPackageProviderBoundarySetV1"
    )

    plans_value = mapping.get("provider_plans")
    if not isinstance(plans_value, list) or not plans_value:
        raise ValueError("provider_plans must be a non-empty list")
    plans = [
        validate_vlm_package_provider_plan_ref_v1(item)
        for item in cast("list[object]", plans_value)
    ]
    plan_refs = [plan["provider_plan_ref"] for plan in plans]
    _ensure_unique(plan_refs, field_name="provider_plan_ref")
    plan_ref_set = set(plan_refs)

    prerequisites_value = mapping.get("prerequisites", [])
    if not isinstance(prerequisites_value, list):
        raise TypeError("prerequisites must be a list when present")
    prerequisites = [
        validate_vlm_package_provider_prerequisite_ref_v1(item)
        for item in cast("list[object]", prerequisites_value)
    ]
    prerequisite_refs = [
        prerequisite["provider_prerequisite_ref"] for prerequisite in prerequisites
    ]
    _ensure_unique(prerequisite_refs, field_name="provider_prerequisite_ref")
    prerequisite_ref_set = set(prerequisite_refs)
    for prerequisite in prerequisites:
        if (
            "provider_plan_ref" in prerequisite
            and prerequisite["provider_plan_ref"] not in plan_ref_set
        ):
            raise ValueError("prerequisite provider_plan_ref must exist in provider_plans")

    gates_value = mapping.get("provider_gates")
    if not isinstance(gates_value, list) or not gates_value:
        raise ValueError("provider_gates must be a non-empty list")
    gates = [
        validate_vlm_package_provider_gate_v1(item) for item in cast("list[object]", gates_value)
    ]
    gate_refs = [gate["provider_gate_ref"] for gate in gates]
    _ensure_unique(gate_refs, field_name="provider_gate_ref")
    for gate in gates:
        if "provider_plan_ref" in gate and gate["provider_plan_ref"] not in plan_ref_set:
            raise ValueError("gate provider_plan_ref must exist in provider_plans")
        for prerequisite_ref in gate.get("prerequisite_refs", []):
            if prerequisite_ref not in prerequisite_ref_set:
                raise ValueError("gate prerequisite_refs must exist in prerequisites")

    return cast("VlmPackageProviderBoundarySetV1", dict(mapping))


def canonical_vlm_package_provider_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_provider_plan_ref_v1(payload))


def canonical_vlm_package_provider_prerequisite_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_provider_prerequisite_ref_v1(payload))


def canonical_vlm_package_provider_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_provider_gate_v1(payload))


def canonical_vlm_package_provider_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_provider_boundary_set_v1(payload))


def sha256_vlm_package_provider_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_provider_plan_ref_json_v1(payload))


def sha256_vlm_package_provider_prerequisite_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_provider_prerequisite_ref_json_v1(payload))


def sha256_vlm_package_provider_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_provider_gate_json_v1(payload))


def sha256_vlm_package_provider_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_provider_boundary_set_json_v1(payload))
