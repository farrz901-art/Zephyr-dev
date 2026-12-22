from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_LICENSE_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmLicenseFamilyV1 = Literal["mit", "apache_2_0", "unknown", "other"]
VlmLicenseSourceKindV1 = Literal[
    "repo_license_file",
    "repo_license_metadata",
    "model_card_license_field",
    "manual_reference",
    "other",
]
VlmLicenseReviewStatusV1 = Literal[
    "observed", "review_required", "review_pending", "blocked", "unknown"
]
VlmLicenseObligationKindV1 = Literal[
    "preserve_license_text",
    "preserve_copyright_notice",
    "include_notice_file",
    "state_changes",
    "patent_notice",
    "trademark_not_granted",
    "warranty_disclaimer",
    "other",
]
VlmLicenseRiskKindV1 = Literal[
    "license_text_unreviewed",
    "model_weights_terms_unclear",
    "third_party_dependency_terms_unknown",
    "attribution_required",
    "patent_terms_review_required",
    "trademark_terms_review_required",
    "commercial_use_review_required",
    "other",
]
VlmLicenseDecisionKindV1 = Literal[
    "not_reviewed", "requires_legal_review", "requires_policy_review", "blocked", "other"
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_LICENSE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_LICENSE_FAMILIES = {"mit", "apache_2_0", "unknown", "other"}
_SOURCE_KINDS = {
    "repo_license_file",
    "repo_license_metadata",
    "model_card_license_field",
    "manual_reference",
    "other",
}
_REVIEW_STATUSES = {"observed", "review_required", "review_pending", "blocked", "unknown"}
_OBLIGATION_KINDS = {
    "preserve_license_text",
    "preserve_copyright_notice",
    "include_notice_file",
    "state_changes",
    "patent_notice",
    "trademark_not_granted",
    "warranty_disclaimer",
    "other",
}
_RISK_KINDS = {
    "license_text_unreviewed",
    "model_weights_terms_unclear",
    "third_party_dependency_terms_unknown",
    "attribution_required",
    "patent_terms_review_required",
    "trademark_terms_review_required",
    "commercial_use_review_required",
    "other",
}
_DECISION_KINDS = {
    "not_reviewed",
    "requires_legal_review",
    "requires_policy_review",
    "blocked",
    "other",
}

_LICENSE_REFERENCE_KEYS = {
    "schema_version",
    "license_ref",
    "license_family",
    "source_kind",
    "review_status",
    "repository_ref",
    "model_card_ref",
    "source_ref",
    "observed_license_id_ref",
    "metadata",
}
_OBLIGATION_KEYS = {
    "schema_version",
    "obligation_ref",
    "license_ref",
    "obligation_kind",
    "evidence_ref",
    "metadata",
}
_RISK_NOTE_KEYS = {
    "schema_version",
    "risk_note_ref",
    "license_ref",
    "risk_kind",
    "severity_ref",
    "evidence_ref",
    "metadata",
}
_REVIEW_GATE_KEYS = {
    "schema_version",
    "review_gate_ref",
    "license_ref",
    "decision_kind",
    "license_approved",
    "commercial_use_approved",
    "reviewer_ref",
    "policy_context_ref",
    "legal_review_ref",
    "safety_review_ref",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "license_references",
    "review_gates",
    "obligations",
    "risk_notes",
    "metadata",
}
_REF_KEYS = {
    "license_ref",
    "repository_ref",
    "model_card_ref",
    "source_ref",
    "obligation_ref",
    "evidence_ref",
    "risk_note_ref",
    "severity_ref",
    "review_gate_ref",
    "reviewer_ref",
    "policy_context_ref",
    "legal_review_ref",
    "safety_review_ref",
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
    "license_text",
    "license_file_text",
    "legal_opinion",
    "legal_conclusion",
    "safety_conclusion",
    "approval_result",
    "model_card_markdown",
    "readme_text",
    "model_output",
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
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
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
    "license_payload",
    "legal_payload",
}


class VlmLicenseReferenceRefV1(TypedDict):
    schema_version: Literal[1]
    license_ref: str
    license_family: VlmLicenseFamilyV1
    source_kind: VlmLicenseSourceKindV1
    review_status: VlmLicenseReviewStatusV1
    repository_ref: NotRequired[str]
    model_card_ref: NotRequired[str]
    source_ref: NotRequired[str]
    observed_license_id_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmLicenseObligationRefV1(TypedDict):
    schema_version: Literal[1]
    obligation_ref: str
    license_ref: str
    obligation_kind: VlmLicenseObligationKindV1
    evidence_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmLicenseRiskNoteRefV1(TypedDict):
    schema_version: Literal[1]
    risk_note_ref: str
    license_ref: str
    risk_kind: VlmLicenseRiskKindV1
    severity_ref: NotRequired[str]
    evidence_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmLicenseReviewGateV1(TypedDict):
    schema_version: Literal[1]
    review_gate_ref: str
    license_ref: str
    decision_kind: VlmLicenseDecisionKindV1
    license_approved: Literal[False]
    commercial_use_approved: Literal[False]
    reviewer_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    legal_review_ref: NotRequired[str]
    safety_review_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmLicenseBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    license_references: list[VlmLicenseReferenceRefV1]
    review_gates: list[VlmLicenseReviewGateV1]
    obligations: NotRequired[list[VlmLicenseObligationRefV1]]
    risk_notes: NotRequired[list[VlmLicenseRiskNoteRefV1]]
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
    if payload.get("schema_version") != VLM_LICENSE_CONTRACT_SCHEMA_VERSION:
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
    if "approved" in value.lower():
        raise ValueError(f"{field_name} must not imply approval")
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _validate_observed_license_id(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when present")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty when present")
    if not _LICENSE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be an observed license identifier ref")
    if "approved" in value.lower():
        raise ValueError(f"{field_name} must not imply approval")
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


def validate_vlm_license_reference_ref_v1(payload: object) -> VlmLicenseReferenceRefV1:
    mapping = _require_mapping(payload, field_name="VlmLicenseReferenceRefV1")
    _validate_common(
        mapping, allowed_keys=_LICENSE_REFERENCE_KEYS, field_name="VlmLicenseReferenceRefV1"
    )
    _validate_literal(
        mapping.get("license_family"), allowed=_LICENSE_FAMILIES, field_name="license_family"
    )
    _validate_literal(mapping.get("source_kind"), allowed=_SOURCE_KINDS, field_name="source_kind")
    _validate_literal(
        mapping.get("review_status"), allowed=_REVIEW_STATUSES, field_name="review_status"
    )
    _validate_safe_id(
        _require_str(mapping, "license_ref", field_name="license_ref"),
        field_name="license_ref",
    )
    _validate_observed_license_id(
        mapping, "observed_license_id_ref", field_name="observed_license_id_ref"
    )
    return cast("VlmLicenseReferenceRefV1", dict(mapping))


def validate_vlm_license_obligation_ref_v1(payload: object) -> VlmLicenseObligationRefV1:
    mapping = _require_mapping(payload, field_name="VlmLicenseObligationRefV1")
    _validate_common(mapping, allowed_keys=_OBLIGATION_KEYS, field_name="VlmLicenseObligationRefV1")
    _validate_literal(
        mapping.get("obligation_kind"),
        allowed=_OBLIGATION_KINDS,
        field_name="obligation_kind",
    )
    _validate_safe_id(
        _require_str(mapping, "obligation_ref", field_name="obligation_ref"),
        field_name="obligation_ref",
    )
    _validate_safe_id(
        _require_str(mapping, "license_ref", field_name="license_ref"),
        field_name="license_ref",
    )
    return cast("VlmLicenseObligationRefV1", dict(mapping))


def validate_vlm_license_risk_note_ref_v1(payload: object) -> VlmLicenseRiskNoteRefV1:
    mapping = _require_mapping(payload, field_name="VlmLicenseRiskNoteRefV1")
    _validate_common(mapping, allowed_keys=_RISK_NOTE_KEYS, field_name="VlmLicenseRiskNoteRefV1")
    _validate_literal(mapping.get("risk_kind"), allowed=_RISK_KINDS, field_name="risk_kind")
    _validate_safe_id(
        _require_str(mapping, "risk_note_ref", field_name="risk_note_ref"),
        field_name="risk_note_ref",
    )
    _validate_safe_id(
        _require_str(mapping, "license_ref", field_name="license_ref"),
        field_name="license_ref",
    )
    return cast("VlmLicenseRiskNoteRefV1", dict(mapping))


def validate_vlm_license_review_gate_v1(payload: object) -> VlmLicenseReviewGateV1:
    mapping = _require_mapping(payload, field_name="VlmLicenseReviewGateV1")
    _validate_common(mapping, allowed_keys=_REVIEW_GATE_KEYS, field_name="VlmLicenseReviewGateV1")
    _validate_literal(
        mapping.get("decision_kind"), allowed=_DECISION_KINDS, field_name="decision_kind"
    )
    if mapping.get("license_approved") is not False:
        raise ValueError("license_approved must be false")
    if mapping.get("commercial_use_approved") is not False:
        raise ValueError("commercial_use_approved must be false")
    _validate_safe_id(
        _require_str(mapping, "review_gate_ref", field_name="review_gate_ref"),
        field_name="review_gate_ref",
    )
    _validate_safe_id(
        _require_str(mapping, "license_ref", field_name="license_ref"),
        field_name="license_ref",
    )
    return cast("VlmLicenseReviewGateV1", dict(mapping))


def validate_vlm_license_boundary_set_v1(payload: object) -> VlmLicenseBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmLicenseBoundarySetV1")
    _validate_common(mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="VlmLicenseBoundarySetV1")

    license_references_value = mapping.get("license_references")
    if not isinstance(license_references_value, list) or not license_references_value:
        raise ValueError("license_references must be a non-empty list")
    license_references = [
        validate_vlm_license_reference_ref_v1(item)
        for item in cast("list[object]", license_references_value)
    ]
    license_refs = [item["license_ref"] for item in license_references]
    _ensure_unique(license_refs, field_name="license_ref")
    license_ref_set = set(license_refs)

    review_gates_value = mapping.get("review_gates")
    if not isinstance(review_gates_value, list) or not review_gates_value:
        raise ValueError("review_gates must be a non-empty list")
    review_gates = [
        validate_vlm_license_review_gate_v1(item)
        for item in cast("list[object]", review_gates_value)
    ]
    review_gate_refs = [item["review_gate_ref"] for item in review_gates]
    _ensure_unique(review_gate_refs, field_name="review_gate_ref")
    for gate in review_gates:
        if gate["license_ref"] not in license_ref_set:
            raise ValueError("gate license_ref must exist in license_references")

    obligations_value = mapping.get("obligations", [])
    if not isinstance(obligations_value, list):
        raise TypeError("obligations must be a list when present")
    obligations = [
        validate_vlm_license_obligation_ref_v1(item)
        for item in cast("list[object]", obligations_value)
    ]
    obligation_refs = [item["obligation_ref"] for item in obligations]
    _ensure_unique(obligation_refs, field_name="obligation_ref")
    for obligation in obligations:
        if obligation["license_ref"] not in license_ref_set:
            raise ValueError("obligation license_ref must exist in license_references")

    risk_notes_value = mapping.get("risk_notes", [])
    if not isinstance(risk_notes_value, list):
        raise TypeError("risk_notes must be a list when present")
    risk_notes = [
        validate_vlm_license_risk_note_ref_v1(item)
        for item in cast("list[object]", risk_notes_value)
    ]
    risk_note_refs = [item["risk_note_ref"] for item in risk_notes]
    _ensure_unique(risk_note_refs, field_name="risk_note_ref")
    for risk_note in risk_notes:
        if risk_note["license_ref"] not in license_ref_set:
            raise ValueError("risk note license_ref must exist in license_references")

    return cast("VlmLicenseBoundarySetV1", dict(mapping))


def canonical_vlm_license_reference_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_license_reference_ref_v1(payload))


def canonical_vlm_license_obligation_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_license_obligation_ref_v1(payload))


def canonical_vlm_license_risk_note_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_license_risk_note_ref_v1(payload))


def canonical_vlm_license_review_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_license_review_gate_v1(payload))


def canonical_vlm_license_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_license_boundary_set_v1(payload))


def sha256_vlm_license_reference_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_license_reference_ref_json_v1(payload))


def sha256_vlm_license_obligation_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_license_obligation_ref_json_v1(payload))


def sha256_vlm_license_risk_note_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_license_risk_note_ref_json_v1(payload))


def sha256_vlm_license_review_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_license_review_gate_json_v1(payload))


def sha256_vlm_license_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_license_boundary_set_json_v1(payload))
