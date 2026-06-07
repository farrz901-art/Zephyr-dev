from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_SAFETY_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmSafetyRiskKindV1 = Literal[
    "hallucination_risk",
    "prompt_injection_risk",
    "document_exfiltration_risk",
    "sensitive_data_exposure_risk",
    "unsafe_instruction_following_risk",
    "unverified_document_understanding_risk",
    "ocr_layout_confusion_risk",
    "privacy_review_required",
    "license_safety_interaction_review_required",
    "other",
]
VlmSafetyReviewStatusV1 = Literal[
    "review_required", "review_pending", "blocked", "unknown", "other"
]
VlmSafetyControlKindV1 = Literal[
    "human_review_required",
    "no_autonomous_action",
    "output_redaction_required",
    "public_event_payload_blocked",
    "prompt_injection_mitigation_required",
    "source_document_access_control_required",
    "audit_logging_required",
    "policy_review_required",
    "other",
]
VlmSafetyEvidenceKindV1 = Literal[
    "model_card_ref",
    "license_review_ref",
    "safety_policy_ref",
    "manual_review_ref",
    "risk_note_ref",
    "control_ref",
    "other",
]
VlmSafetyDecisionKindV1 = Literal[
    "not_reviewed",
    "requires_safety_review",
    "requires_policy_review",
    "blocked",
    "other",
]
VlmSafetySurfaceKindV1 = Literal[
    "local_document_vlm",
    "document_understanding",
    "model_card",
    "ocr_layout_handoff",
    "public_event",
    "artifact_boundary",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_RISK_KINDS = {
    "hallucination_risk",
    "prompt_injection_risk",
    "document_exfiltration_risk",
    "sensitive_data_exposure_risk",
    "unsafe_instruction_following_risk",
    "unverified_document_understanding_risk",
    "ocr_layout_confusion_risk",
    "privacy_review_required",
    "license_safety_interaction_review_required",
    "other",
}
_REVIEW_STATUSES = {"review_required", "review_pending", "blocked", "unknown", "other"}
_CONTROL_KINDS = {
    "human_review_required",
    "no_autonomous_action",
    "output_redaction_required",
    "public_event_payload_blocked",
    "prompt_injection_mitigation_required",
    "source_document_access_control_required",
    "audit_logging_required",
    "policy_review_required",
    "other",
}
_EVIDENCE_KINDS = {
    "model_card_ref",
    "license_review_ref",
    "safety_policy_ref",
    "manual_review_ref",
    "risk_note_ref",
    "control_ref",
    "other",
}
_DECISION_KINDS = {
    "not_reviewed",
    "requires_safety_review",
    "requires_policy_review",
    "blocked",
    "other",
}
_SURFACE_KINDS = {
    "local_document_vlm",
    "document_understanding",
    "model_card",
    "ocr_layout_handoff",
    "public_event",
    "artifact_boundary",
    "other",
}
_PROHIBITED_DECISION_MARKERS = ("approved", "certified", "production_ready", "runtime_ready")

_RISK_KEYS = {
    "schema_version",
    "risk_ref",
    "risk_kind",
    "review_status",
    "model_card_ref",
    "license_ref",
    "surface_ref",
    "evidence_ref",
    "metadata",
}
_CONTROL_KEYS = {
    "schema_version",
    "control_ref",
    "control_kind",
    "risk_ref",
    "evidence_ref",
    "metadata",
}
_EVIDENCE_KEYS = {
    "schema_version",
    "evidence_ref",
    "evidence_kind",
    "model_card_ref",
    "license_ref",
    "policy_ref",
    "metadata",
}
_SCOPE_KEYS = {
    "schema_version",
    "scope_ref",
    "surface_kind",
    "model_card_ref",
    "provider_ref",
    "runtime_profile_ref",
    "artifact_ref",
    "metadata",
}
_REVIEW_GATE_KEYS = {
    "schema_version",
    "review_gate_ref",
    "decision_kind",
    "safety_approved",
    "runtime_use_approved",
    "production_use_approved",
    "model_card_ref",
    "license_review_ref",
    "safety_review_ref",
    "policy_context_ref",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "risks",
    "review_gates",
    "controls",
    "evidence",
    "scopes",
    "metadata",
}
_REF_KEYS = {
    "risk_ref",
    "model_card_ref",
    "license_ref",
    "surface_ref",
    "evidence_ref",
    "control_ref",
    "policy_ref",
    "scope_ref",
    "provider_ref",
    "runtime_profile_ref",
    "artifact_ref",
    "review_gate_ref",
    "license_review_ref",
    "safety_review_ref",
    "policy_context_ref",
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
    "safety_report_body",
    "red_team_report_body",
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "document_text",
    "source_document_payload",
    "raw_document_payload",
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
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "weights_path",
    "resolved_credential",
    "resolved_secret",
    "safety_conclusion",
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
    "safety_payload",
    "policy_payload",
}


class VlmSafetyRiskRefV1(TypedDict):
    schema_version: Literal[1]
    risk_ref: str
    risk_kind: VlmSafetyRiskKindV1
    review_status: VlmSafetyReviewStatusV1
    model_card_ref: NotRequired[str]
    license_ref: NotRequired[str]
    surface_ref: NotRequired[str]
    evidence_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmSafetyControlRefV1(TypedDict):
    schema_version: Literal[1]
    control_ref: str
    control_kind: VlmSafetyControlKindV1
    risk_ref: NotRequired[str]
    evidence_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmSafetyEvidenceRefV1(TypedDict):
    schema_version: Literal[1]
    evidence_ref: str
    evidence_kind: VlmSafetyEvidenceKindV1
    model_card_ref: NotRequired[str]
    license_ref: NotRequired[str]
    policy_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmSafetyReviewScopeRefV1(TypedDict):
    schema_version: Literal[1]
    scope_ref: str
    surface_kind: VlmSafetySurfaceKindV1
    model_card_ref: NotRequired[str]
    provider_ref: NotRequired[str]
    runtime_profile_ref: NotRequired[str]
    artifact_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmSafetyReviewGateV1(TypedDict):
    schema_version: Literal[1]
    review_gate_ref: str
    decision_kind: VlmSafetyDecisionKindV1
    safety_approved: Literal[False]
    runtime_use_approved: Literal[False]
    production_use_approved: Literal[False]
    model_card_ref: NotRequired[str]
    license_review_ref: NotRequired[str]
    safety_review_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmSafetyBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    risks: list[VlmSafetyRiskRefV1]
    review_gates: list[VlmSafetyReviewGateV1]
    controls: NotRequired[list[VlmSafetyControlRefV1]]
    evidence: NotRequired[list[VlmSafetyEvidenceRefV1]]
    scopes: NotRequired[list[VlmSafetyReviewScopeRefV1]]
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
    if payload.get("schema_version") != VLM_SAFETY_CONTRACT_SCHEMA_VERSION:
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
    if any(marker in lowered for marker in _PROHIBITED_DECISION_MARKERS) or (
        lowered == "safe" or lowered.endswith("_safe") or "_safe_" in lowered
    ):
        raise ValueError(f"{field_name} must not imply approval or readiness")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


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


def validate_vlm_safety_risk_ref_v1(payload: object) -> VlmSafetyRiskRefV1:
    mapping = _require_mapping(payload, field_name="VlmSafetyRiskRefV1")
    _validate_common(mapping, allowed_keys=_RISK_KEYS, field_name="VlmSafetyRiskRefV1")
    _validate_literal(mapping.get("risk_kind"), allowed=_RISK_KINDS, field_name="risk_kind")
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_safe_id(
        _require_str(mapping, "risk_ref", field_name="risk_ref"),
        field_name="risk_ref",
    )
    return cast("VlmSafetyRiskRefV1", dict(mapping))


def validate_vlm_safety_control_ref_v1(payload: object) -> VlmSafetyControlRefV1:
    mapping = _require_mapping(payload, field_name="VlmSafetyControlRefV1")
    _validate_common(mapping, allowed_keys=_CONTROL_KEYS, field_name="VlmSafetyControlRefV1")
    _validate_literal(
        mapping.get("control_kind"), allowed=_CONTROL_KINDS, field_name="control_kind"
    )
    _validate_safe_id(
        _require_str(mapping, "control_ref", field_name="control_ref"),
        field_name="control_ref",
    )
    return cast("VlmSafetyControlRefV1", dict(mapping))


def validate_vlm_safety_evidence_ref_v1(payload: object) -> VlmSafetyEvidenceRefV1:
    mapping = _require_mapping(payload, field_name="VlmSafetyEvidenceRefV1")
    _validate_common(mapping, allowed_keys=_EVIDENCE_KEYS, field_name="VlmSafetyEvidenceRefV1")
    _validate_literal(
        mapping.get("evidence_kind"), allowed=_EVIDENCE_KINDS, field_name="evidence_kind"
    )
    _validate_safe_id(
        _require_str(mapping, "evidence_ref", field_name="evidence_ref"),
        field_name="evidence_ref",
    )
    return cast("VlmSafetyEvidenceRefV1", dict(mapping))


def validate_vlm_safety_review_scope_ref_v1(payload: object) -> VlmSafetyReviewScopeRefV1:
    mapping = _require_mapping(payload, field_name="VlmSafetyReviewScopeRefV1")
    _validate_common(mapping, allowed_keys=_SCOPE_KEYS, field_name="VlmSafetyReviewScopeRefV1")
    _validate_literal(
        mapping.get("surface_kind"), allowed=_SURFACE_KINDS, field_name="surface_kind"
    )
    _validate_safe_id(
        _require_str(mapping, "scope_ref", field_name="scope_ref"),
        field_name="scope_ref",
    )
    return cast("VlmSafetyReviewScopeRefV1", dict(mapping))


def validate_vlm_safety_review_gate_v1(payload: object) -> VlmSafetyReviewGateV1:
    mapping = _require_mapping(payload, field_name="VlmSafetyReviewGateV1")
    _validate_common(mapping, allowed_keys=_REVIEW_GATE_KEYS, field_name="VlmSafetyReviewGateV1")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    if mapping.get("safety_approved") is not False:
        raise ValueError("safety_approved must be false")
    if mapping.get("runtime_use_approved") is not False:
        raise ValueError("runtime_use_approved must be false")
    if mapping.get("production_use_approved") is not False:
        raise ValueError("production_use_approved must be false")
    _validate_safe_id(
        _require_str(mapping, "review_gate_ref", field_name="review_gate_ref"),
        field_name="review_gate_ref",
    )
    return cast("VlmSafetyReviewGateV1", dict(mapping))


def validate_vlm_safety_boundary_set_v1(payload: object) -> VlmSafetyBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmSafetyBoundarySetV1")
    _validate_common(mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="VlmSafetyBoundarySetV1")

    risks_value = mapping.get("risks")
    if not isinstance(risks_value, list) or not risks_value:
        raise ValueError("risks must be a non-empty list")
    risks = [validate_vlm_safety_risk_ref_v1(item) for item in cast("list[object]", risks_value)]
    risk_refs = [item["risk_ref"] for item in risks]
    _ensure_unique(risk_refs, field_name="risk_ref")
    risk_ref_set = set(risk_refs)

    review_gates_value = mapping.get("review_gates")
    if not isinstance(review_gates_value, list) or not review_gates_value:
        raise ValueError("review_gates must be a non-empty list")
    review_gates = [
        validate_vlm_safety_review_gate_v1(item)
        for item in cast("list[object]", review_gates_value)
    ]
    review_gate_refs = [item["review_gate_ref"] for item in review_gates]
    _ensure_unique(review_gate_refs, field_name="review_gate_ref")

    controls_value = mapping.get("controls", [])
    if not isinstance(controls_value, list):
        raise TypeError("controls must be a list when present")
    controls = [
        validate_vlm_safety_control_ref_v1(item) for item in cast("list[object]", controls_value)
    ]
    control_refs = [item["control_ref"] for item in controls]
    _ensure_unique(control_refs, field_name="control_ref")
    for control in controls:
        if "risk_ref" in control and control["risk_ref"] not in risk_ref_set:
            raise ValueError("control risk_ref must exist in risks")

    evidence_value = mapping.get("evidence", [])
    if not isinstance(evidence_value, list):
        raise TypeError("evidence must be a list when present")
    evidence = [
        validate_vlm_safety_evidence_ref_v1(item) for item in cast("list[object]", evidence_value)
    ]
    evidence_refs = [item["evidence_ref"] for item in evidence]
    _ensure_unique(evidence_refs, field_name="evidence_ref")

    scopes_value = mapping.get("scopes", [])
    if not isinstance(scopes_value, list):
        raise TypeError("scopes must be a list when present")
    scopes = [
        validate_vlm_safety_review_scope_ref_v1(item) for item in cast("list[object]", scopes_value)
    ]
    scope_refs = [item["scope_ref"] for item in scopes]
    _ensure_unique(scope_refs, field_name="scope_ref")

    return cast("VlmSafetyBoundarySetV1", dict(mapping))


def canonical_vlm_safety_risk_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_safety_risk_ref_v1(payload))


def canonical_vlm_safety_control_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_safety_control_ref_v1(payload))


def canonical_vlm_safety_evidence_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_safety_evidence_ref_v1(payload))


def canonical_vlm_safety_review_scope_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_safety_review_scope_ref_v1(payload))


def canonical_vlm_safety_review_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_safety_review_gate_v1(payload))


def canonical_vlm_safety_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_safety_boundary_set_v1(payload))


def sha256_vlm_safety_risk_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_safety_risk_ref_json_v1(payload))


def sha256_vlm_safety_control_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_safety_control_ref_json_v1(payload))


def sha256_vlm_safety_evidence_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_safety_evidence_ref_json_v1(payload))


def sha256_vlm_safety_review_scope_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_safety_review_scope_ref_json_v1(payload))


def sha256_vlm_safety_review_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_safety_review_gate_json_v1(payload))


def sha256_vlm_safety_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_safety_boundary_set_json_v1(payload))
