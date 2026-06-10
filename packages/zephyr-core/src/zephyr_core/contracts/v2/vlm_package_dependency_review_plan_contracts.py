from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmPackageDependencyCandidateKindV1 = Literal[
    "local_model_runtime_candidate",
    "remote_provider_sdk_candidate",
    "gpu_runtime_candidate",
    "tensor_runtime_candidate",
    "model_loading_candidate",
    "tokenizer_candidate",
    "document_vlm_candidate",
    "ocr_layout_candidate",
    "image_processing_candidate",
    "deferred",
    "other",
]
VlmPackageDependencyRiskKindV1 = Literal[
    "license_risk",
    "security_risk",
    "runtime_risk",
    "provider_risk",
    "model_risk",
    "gpu_risk",
    "ocr_layout_risk",
    "dependency_drift_risk",
    "deferred",
    "other",
]
VlmPackageDependencyDecisionKindV1 = Literal[
    "review_required",
    "blocked",
    "deferred",
    "requires_license_review",
    "requires_security_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_runtime_review",
    "other",
]
VlmPackageDependencyReviewStatusV1 = Literal[
    "planned",
    "review_required",
    "review_pending",
    "blocked",
    "deferred",
    "unknown",
]
VlmPackageDependencyPrerequisiteKindV1 = Literal[
    "provider_plan_qa_passed",
    "dependency_review_required",
    "license_review_required",
    "security_review_required",
    "provider_review_required",
    "model_review_required",
    "gpu_review_required",
    "runtime_review_required",
    "deferred",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_CANDIDATE_KINDS = {
    "local_model_runtime_candidate",
    "remote_provider_sdk_candidate",
    "gpu_runtime_candidate",
    "tensor_runtime_candidate",
    "model_loading_candidate",
    "tokenizer_candidate",
    "document_vlm_candidate",
    "ocr_layout_candidate",
    "image_processing_candidate",
    "deferred",
    "other",
}
_RISK_KINDS = {
    "license_risk",
    "security_risk",
    "runtime_risk",
    "provider_risk",
    "model_risk",
    "gpu_risk",
    "ocr_layout_risk",
    "dependency_drift_risk",
    "deferred",
    "other",
}
_DECISION_KINDS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_license_review",
    "requires_security_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_runtime_review",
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
_PREREQUISITE_KINDS = {
    "provider_plan_qa_passed",
    "dependency_review_required",
    "license_review_required",
    "security_review_required",
    "provider_review_required",
    "model_review_required",
    "gpu_review_required",
    "runtime_review_required",
    "deferred",
    "other",
}
_POSITIVE_LITERAL_VALUES = {
    "approved",
    "ready",
    "enabled",
    "allowed",
    "connected",
    "downloaded",
    "installed",
    "safe",
    "passed",
    "production_ready",
    "dependency_ready",
    "provider_ready",
    "runtime_ready",
    "model_ready",
    "gpu_ready",
}
_POSITIVE_LITERAL_SUFFIXES = (
    "_approved",
    "_ready",
    "_enabled",
    "_allowed",
    "_connected",
    "_downloaded",
    "_installed",
    "_safe",
    "_passed",
)
_NEGATIVE_LITERAL_EXCEPTIONS = {"provider_plan_qa_passed"}
_FALSE_ONLY_KEYS = {
    "dependency_install_allowed",
    "optional_dependency_allowed",
    "root_pyproject_change_allowed",
    "uv_lock_change_allowed",
    "package_pyproject_change_allowed",
    "provider_sdk_allowed",
    "local_model_runtime_allowed",
    "remote_provider_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "runtime_behavior_allowed",
}
_PLAN_KEYS = {
    "schema_version",
    "dependency_review_plan_ref",
    "candidate_kind",
    "candidate_ref",
    "risk_kind",
    "decision_kind",
    "review_status",
    *_FALSE_ONLY_KEYS,
    "package_ref",
    "provider_plan_ref",
    "runtime_skeleton_ref",
    "metadata",
}
_PREREQUISITE_KEYS = {
    "schema_version",
    "dependency_prerequisite_ref",
    "prerequisite_kind",
    "prerequisite_satisfied",
    "dependency_review_plan_ref",
    "review_ref",
    "package_ref",
    "metadata",
}
_GATE_KEYS = {
    "schema_version",
    "dependency_gate_ref",
    "decision_kind",
    *_FALSE_ONLY_KEYS,
    "dependency_review_plan_ref",
    "prerequisite_refs",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "dependency_review_plans",
    "dependency_gates",
    "prerequisites",
    "metadata",
}
_REF_KEYS = {
    "dependency_review_plan_ref",
    "dependency_prerequisite_ref",
    "dependency_gate_ref",
    "candidate_ref",
    "package_ref",
    "provider_plan_ref",
    "runtime_skeleton_ref",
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
    "dependency_spec",
    "optional_dependency_spec",
    "dependency_group_payload",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
    "provider_sdk_payload",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "tokenizer_bytes",
    "model_binary",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "provider_endpoint",
    "model_id",
    "gpu_runtime",
    "cuda_runtime",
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
    "dependency_review_payload",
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
_OCR_AGENT_MARKERS = (_OCR_AGENT_PREFIX + "ocr", _OCR_AGENT_PREFIX + "_ocr")
_DOCUMENT_VLM_REF_MARKERS = ("deepseek_ocr", "deepseek_ocr_2")


class VlmPackageDependencyReviewPlanRefV1(TypedDict):
    schema_version: Literal[1]
    dependency_review_plan_ref: str
    candidate_kind: VlmPackageDependencyCandidateKindV1
    candidate_ref: str
    risk_kind: VlmPackageDependencyRiskKindV1
    decision_kind: VlmPackageDependencyDecisionKindV1
    review_status: VlmPackageDependencyReviewStatusV1
    dependency_install_allowed: Literal[False]
    optional_dependency_allowed: Literal[False]
    root_pyproject_change_allowed: Literal[False]
    uv_lock_change_allowed: Literal[False]
    package_pyproject_change_allowed: Literal[False]
    provider_sdk_allowed: Literal[False]
    local_model_runtime_allowed: Literal[False]
    remote_provider_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    runtime_behavior_allowed: Literal[False]
    package_ref: NotRequired[str]
    provider_plan_ref: NotRequired[str]
    runtime_skeleton_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageDependencyPrerequisiteRefV1(TypedDict):
    schema_version: Literal[1]
    dependency_prerequisite_ref: str
    prerequisite_kind: VlmPackageDependencyPrerequisiteKindV1
    prerequisite_satisfied: Literal[False]
    dependency_review_plan_ref: NotRequired[str]
    review_ref: NotRequired[str]
    package_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmPackageDependencyGateV1(TypedDict):
    schema_version: Literal[1]
    dependency_gate_ref: str
    decision_kind: VlmPackageDependencyDecisionKindV1
    dependency_install_allowed: Literal[False]
    optional_dependency_allowed: Literal[False]
    root_pyproject_change_allowed: Literal[False]
    uv_lock_change_allowed: Literal[False]
    package_pyproject_change_allowed: Literal[False]
    provider_sdk_allowed: Literal[False]
    local_model_runtime_allowed: Literal[False]
    remote_provider_allowed: Literal[False]
    model_download_allowed: Literal[False]
    gpu_runtime_allowed: Literal[False]
    runtime_behavior_allowed: Literal[False]
    dependency_review_plan_ref: NotRequired[str]
    prerequisite_refs: NotRequired[list[str]]
    metadata: NotRequired[dict[str, object]]


class VlmPackageDependencyBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    dependency_review_plans: list[VlmPackageDependencyReviewPlanRefV1]
    dependency_gates: list[VlmPackageDependencyGateV1]
    prerequisites: NotRequired[list[VlmPackageDependencyPrerequisiteRefV1]]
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
    if payload.get("schema_version") != VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_CONTRACT_SCHEMA_VERSION:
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
        raise ValueError(f"{field_name} must not imply dependency/runtime/model/GPU readiness")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _reject_material_keys(payload: Mapping[str, object], *, field_name: str) -> None:
    material_keys = sorted(set(payload) & (_MATERIAL_KEYS | _RAW_MATERIAL_KEYS))
    if material_keys:
        raise ValueError(
            f"{field_name} must not contain dependency/runtime/model/GPU material fields: "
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


def _validate_candidate_scope(payload: Mapping[str, object]) -> None:
    candidate_kind = payload.get("candidate_kind")
    candidate_ref = payload.get("candidate_ref")
    if not isinstance(candidate_kind, str) or not isinstance(candidate_ref, str):
        return
    lowered_ref = candidate_ref.lower()
    if (
        any(marker in lowered_ref for marker in _DOCUMENT_VLM_REF_MARKERS)
        and candidate_kind != "document_vlm_candidate"
    ):
        raise ValueError("DeepSeek dependency review refs must stay document VLM scoped")
    if any(marker in lowered_ref for marker in _OCR_AGENT_MARKERS) and (
        candidate_kind != "ocr_layout_candidate" or "ocr_layout" not in lowered_ref
    ):
        raise ValueError("PaddleOCR must remain an OCR/Layout dependency review candidate")


def _ensure_unique(values: list[str], *, field_name: str) -> None:
    duplicates = sorted({value for value in values if values.count(value) > 1})
    if duplicates:
        raise ValueError(f"{field_name} values must be unique: {', '.join(duplicates)}")


def validate_vlm_package_dependency_review_plan_ref_v1(
    payload: object,
) -> VlmPackageDependencyReviewPlanRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageDependencyReviewPlanRefV1")
    _validate_common(
        mapping, allowed_keys=_PLAN_KEYS, field_name="VlmPackageDependencyReviewPlanRefV1"
    )
    _validate_literal(
        mapping.get("candidate_kind"), allowed=_CANDIDATE_KINDS, field_name="candidate_kind"
    )
    _validate_literal(mapping.get("risk_kind"), allowed=_RISK_KINDS, field_name="risk_kind")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_safe_ref(
        mapping.get("dependency_review_plan_ref"), field_name="dependency_review_plan_ref"
    )
    _validate_safe_ref(mapping.get("candidate_ref"), field_name="candidate_ref")
    _validate_candidate_scope(mapping)
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    return cast("VlmPackageDependencyReviewPlanRefV1", dict(mapping))


def validate_vlm_package_dependency_prerequisite_ref_v1(
    payload: object,
) -> VlmPackageDependencyPrerequisiteRefV1:
    mapping = _require_mapping(payload, field_name="VlmPackageDependencyPrerequisiteRefV1")
    _validate_common(
        mapping,
        allowed_keys=_PREREQUISITE_KEYS,
        field_name="VlmPackageDependencyPrerequisiteRefV1",
    )
    _validate_literal(
        mapping.get("prerequisite_kind"),
        allowed=_PREREQUISITE_KINDS,
        field_name="prerequisite_kind",
    )
    if mapping.get("prerequisite_satisfied") is not False:
        raise ValueError("prerequisite_satisfied must be false")
    _validate_safe_ref(
        mapping.get("dependency_prerequisite_ref"), field_name="dependency_prerequisite_ref"
    )
    return cast("VlmPackageDependencyPrerequisiteRefV1", dict(mapping))


def validate_vlm_package_dependency_gate_v1(payload: object) -> VlmPackageDependencyGateV1:
    mapping = _require_mapping(payload, field_name="VlmPackageDependencyGateV1")
    _validate_common(mapping, allowed_keys=_GATE_KEYS, field_name="VlmPackageDependencyGateV1")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    _validate_safe_ref(mapping.get("dependency_gate_ref"), field_name="dependency_gate_ref")
    _validate_false_only(mapping, keys=_FALSE_ONLY_KEYS)
    if "prerequisite_refs" in mapping:
        refs = mapping["prerequisite_refs"]
        if not isinstance(refs, list):
            raise TypeError("prerequisite_refs must be a list when present")
        for ref in cast("list[object]", refs):
            _validate_safe_ref(ref, field_name="prerequisite_refs")
    return cast("VlmPackageDependencyGateV1", dict(mapping))


def validate_vlm_package_dependency_boundary_set_v1(
    payload: object,
) -> VlmPackageDependencyBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmPackageDependencyBoundarySetV1")
    _validate_common(
        mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="VlmPackageDependencyBoundarySetV1"
    )

    plans_value = mapping.get("dependency_review_plans")
    if not isinstance(plans_value, list) or not plans_value:
        raise ValueError("dependency_review_plans must be a non-empty list")
    plans = [
        validate_vlm_package_dependency_review_plan_ref_v1(item)
        for item in cast("list[object]", plans_value)
    ]
    plan_refs = [plan["dependency_review_plan_ref"] for plan in plans]
    _ensure_unique(plan_refs, field_name="dependency_review_plan_ref")
    plan_ref_set = set(plan_refs)

    prerequisites_value = mapping.get("prerequisites", [])
    if not isinstance(prerequisites_value, list):
        raise TypeError("prerequisites must be a list when present")
    prerequisites = [
        validate_vlm_package_dependency_prerequisite_ref_v1(item)
        for item in cast("list[object]", prerequisites_value)
    ]
    prerequisite_refs = [
        prerequisite["dependency_prerequisite_ref"] for prerequisite in prerequisites
    ]
    _ensure_unique(prerequisite_refs, field_name="dependency_prerequisite_ref")
    prerequisite_ref_set = set(prerequisite_refs)
    for prerequisite in prerequisites:
        if (
            "dependency_review_plan_ref" in prerequisite
            and prerequisite["dependency_review_plan_ref"] not in plan_ref_set
        ):
            raise ValueError(
                "prerequisite dependency_review_plan_ref must exist in dependency_review_plans"
            )

    gates_value = mapping.get("dependency_gates")
    if not isinstance(gates_value, list) or not gates_value:
        raise ValueError("dependency_gates must be a non-empty list")
    gates = [
        validate_vlm_package_dependency_gate_v1(item) for item in cast("list[object]", gates_value)
    ]
    gate_refs = [gate["dependency_gate_ref"] for gate in gates]
    _ensure_unique(gate_refs, field_name="dependency_gate_ref")
    for gate in gates:
        if (
            "dependency_review_plan_ref" in gate
            and gate["dependency_review_plan_ref"] not in plan_ref_set
        ):
            raise ValueError(
                "gate dependency_review_plan_ref must exist in dependency_review_plans"
            )
        for prerequisite_ref in gate.get("prerequisite_refs", []):
            if prerequisite_ref not in prerequisite_ref_set:
                raise ValueError("gate prerequisite_refs must exist in prerequisites")

    return cast("VlmPackageDependencyBoundarySetV1", dict(mapping))


def canonical_vlm_package_dependency_review_plan_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_dependency_review_plan_ref_v1(payload))


def canonical_vlm_package_dependency_prerequisite_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_dependency_prerequisite_ref_v1(payload))


def canonical_vlm_package_dependency_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_dependency_gate_v1(payload))


def canonical_vlm_package_dependency_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_package_dependency_boundary_set_v1(payload))


def sha256_vlm_package_dependency_review_plan_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_dependency_review_plan_ref_json_v1(payload))


def sha256_vlm_package_dependency_prerequisite_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_dependency_prerequisite_ref_json_v1(payload))


def sha256_vlm_package_dependency_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_dependency_gate_json_v1(payload))


def sha256_vlm_package_dependency_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_package_dependency_boundary_set_json_v1(payload))
