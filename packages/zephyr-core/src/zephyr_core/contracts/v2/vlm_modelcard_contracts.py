from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_MODELCARD_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmModelCardProviderFamilyV1 = Literal["deepseek_ocr_family", "local_document_vlm", "mock", "other"]
VlmModelCardSourceKindV1 = Literal[
    "github_repo",
    "arxiv_paper",
    "huggingface_model_card",
    "provider_model_card",
    "manual_reference",
    "other",
]
VlmModelCardVerificationStatusV1 = Literal[
    "verified_reference", "candidate_reference", "deferred", "blocked", "unknown"
]
VlmModelCardCapabilityClaimV1 = Literal[
    "local_document_vlm",
    "document_understanding",
    "vision_language",
    "ocr_like_decoding",
    "visual_token_compression",
    "other",
]
VlmModelCardRiskKindV1 = Literal[
    "hallucination_risk",
    "license_review_required",
    "hardware_requirement_unknown",
    "runtime_dependency_unknown",
    "model_size_unknown",
    "safety_review_required",
    "other",
]
VlmModelCardArtifactKindV1 = Literal[
    "repo_ref",
    "paper_ref",
    "model_card_ref",
    "license_ref",
    "weights_availability_ref",
    "capability_claim_ref",
    "risk_note_ref",
    "other",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_REPO_IDENTITY_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$")
_SHA256_PATTERN = re.compile(r"^[a-f0-9]{64}$")

_PROVIDER_FAMILIES = {"deepseek_ocr_family", "local_document_vlm", "mock", "other"}
_SOURCE_KINDS = {
    "github_repo",
    "arxiv_paper",
    "huggingface_model_card",
    "provider_model_card",
    "manual_reference",
    "other",
}
_VERIFICATION_STATUSES = {
    "verified_reference",
    "candidate_reference",
    "deferred",
    "blocked",
    "unknown",
}
_CAPABILITY_CLAIMS = {
    "local_document_vlm",
    "document_understanding",
    "vision_language",
    "ocr_like_decoding",
    "visual_token_compression",
    "other",
}
_RISK_KINDS = {
    "hallucination_risk",
    "license_review_required",
    "hardware_requirement_unknown",
    "runtime_dependency_unknown",
    "model_size_unknown",
    "safety_review_required",
    "other",
}
_ARTIFACT_KINDS = {
    "repo_ref",
    "paper_ref",
    "model_card_ref",
    "license_ref",
    "weights_availability_ref",
    "capability_claim_ref",
    "risk_note_ref",
    "other",
}

_REPOSITORY_REF_KEYS = {
    "schema_version",
    "repository_ref",
    "provider_family",
    "source_kind",
    "verification_status",
    "owner_ref",
    "repo_name_ref",
    "canonical_repo_ref",
    "paper_ref",
    "model_card_ref",
    "metadata",
}
_MODEL_CARD_REF_KEYS = {
    "schema_version",
    "model_card_ref",
    "provider_family",
    "verification_status",
    "display_name",
    "repository_ref",
    "paper_ref",
    "arxiv_ref",
    "model_family_ref",
    "metadata",
}
_CAPABILITY_CLAIM_KEYS = {
    "schema_version",
    "claim_ref",
    "model_card_ref",
    "capability_claim",
    "evidence_ref",
    "metric_ref",
    "metadata",
}
_RISK_NOTE_KEYS = {
    "schema_version",
    "risk_note_ref",
    "model_card_ref",
    "risk_kind",
    "severity_ref",
    "evidence_ref",
    "metadata",
}
_ARTIFACT_REF_KEYS = {
    "schema_version",
    "artifact_ref",
    "artifact_kind",
    "model_card_ref",
    "repository_ref",
    "sha256",
    "size_bytes",
    "metadata",
}
_IDENTITY_VERIFICATION_KEYS = {
    "schema_version",
    "verification_ref",
    "model_card",
    "repositories",
    "capability_claims",
    "risk_notes",
    "artifacts",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "identity_verifications",
    "metadata",
}
_REF_KEYS = {
    "repository_ref",
    "owner_ref",
    "repo_name_ref",
    "paper_ref",
    "model_card_ref",
    "arxiv_ref",
    "model_family_ref",
    "claim_ref",
    "evidence_ref",
    "metric_ref",
    "risk_note_ref",
    "severity_ref",
    "artifact_ref",
    "verification_ref",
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
    "vlm_payload",
    "document_payload",
}


class VlmModelRepositoryRefV1(TypedDict):
    schema_version: Literal[1]
    repository_ref: str
    provider_family: VlmModelCardProviderFamilyV1
    source_kind: VlmModelCardSourceKindV1
    verification_status: VlmModelCardVerificationStatusV1
    owner_ref: NotRequired[str]
    repo_name_ref: NotRequired[str]
    canonical_repo_ref: NotRequired[str]
    paper_ref: NotRequired[str]
    model_card_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmModelCardRefV1(TypedDict):
    schema_version: Literal[1]
    model_card_ref: str
    provider_family: VlmModelCardProviderFamilyV1
    verification_status: VlmModelCardVerificationStatusV1
    display_name: NotRequired[str]
    repository_ref: NotRequired[str]
    paper_ref: NotRequired[str]
    arxiv_ref: NotRequired[str]
    model_family_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmModelCapabilityClaimRefV1(TypedDict):
    schema_version: Literal[1]
    claim_ref: str
    model_card_ref: str
    capability_claim: VlmModelCardCapabilityClaimV1
    evidence_ref: NotRequired[str]
    metric_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmModelCardRiskNoteRefV1(TypedDict):
    schema_version: Literal[1]
    risk_note_ref: str
    model_card_ref: str
    risk_kind: VlmModelCardRiskKindV1
    severity_ref: NotRequired[str]
    evidence_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmModelCardArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_ref: str
    artifact_kind: VlmModelCardArtifactKindV1
    model_card_ref: NotRequired[str]
    repository_ref: NotRequired[str]
    sha256: NotRequired[str]
    size_bytes: NotRequired[int]
    metadata: NotRequired[dict[str, object]]


class VlmModelIdentityVerificationV1(TypedDict):
    schema_version: Literal[1]
    verification_ref: str
    model_card: VlmModelCardRefV1
    repositories: list[VlmModelRepositoryRefV1]
    capability_claims: list[VlmModelCapabilityClaimRefV1]
    risk_notes: NotRequired[list[VlmModelCardRiskNoteRefV1]]
    artifacts: NotRequired[list[VlmModelCardArtifactRefV1]]
    metadata: NotRequired[dict[str, object]]


class VlmModelCardBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    identity_verifications: list[VlmModelIdentityVerificationV1]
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


def _validate_repo_identity(value: str, *, field_name: str) -> str:
    if not _REPO_IDENTITY_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must be a repository identity ref")
    if "://" in value:
        raise ValueError(f"{field_name} must not be a URL")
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


def _validate_optional_non_empty_str(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string when present")
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty when present")
    return value


def _validate_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != VLM_MODELCARD_CONTRACT_SCHEMA_VERSION:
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
    if value not in allowed:
        raise ValueError(f"{field_name} has unsupported value: {value}")
    return value


def _validate_optional_sha256(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> str | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, str):
        raise TypeError(f"{field_name}.{key} must be a string when present")
    if not _SHA256_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name}.{key} must be lowercase 64 hex")
    return value


def _validate_optional_size_bytes(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> int | None:
    if key not in payload:
        return None
    value = payload[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field_name}.{key} must be an int when present")
    if value < 0:
        raise ValueError(f"{field_name}.{key} must be >= 0")
    return value


def _ensure_unique(values: list[str], *, field_name: str) -> None:
    duplicates = sorted({value for value in values if values.count(value) > 1})
    if duplicates:
        raise ValueError(f"{field_name} values must be unique: {', '.join(duplicates)}")


def _validate_common(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    _validate_allowed_keys(payload, allowed_keys=allowed_keys, field_name=field_name)
    _reject_raw_material_keys(payload, field_name=field_name)
    _validate_schema_version(payload, field_name=field_name)
    for key in sorted(_REF_KEYS & set(payload)):
        _validate_optional_safe_id(payload, key, field_name=f"{field_name}.{key}")
    _validate_metadata(payload, "metadata", field_name=f"{field_name}.metadata")


def validate_vlm_model_repository_ref_v1(payload: object) -> VlmModelRepositoryRefV1:
    mapping = _require_mapping(payload, field_name="VlmModelRepositoryRefV1")
    _validate_common(
        mapping, allowed_keys=_REPOSITORY_REF_KEYS, field_name="VlmModelRepositoryRefV1"
    )
    _validate_literal(
        mapping.get("provider_family"),
        allowed=_PROVIDER_FAMILIES,
        field_name="provider_family",
    )
    _validate_literal(mapping.get("source_kind"), allowed=_SOURCE_KINDS, field_name="source_kind")
    _validate_literal(
        mapping.get("verification_status"),
        allowed=_VERIFICATION_STATUSES,
        field_name="verification_status",
    )
    if "canonical_repo_ref" in mapping:
        canonical_repo_ref = mapping["canonical_repo_ref"]
        if not isinstance(canonical_repo_ref, str):
            raise TypeError("canonical_repo_ref must be a string when present")
        _validate_repo_identity(canonical_repo_ref, field_name="canonical_repo_ref")
    _validate_safe_id(
        _require_str(mapping, "repository_ref", field_name="repository_ref"),
        field_name="repository_ref",
    )
    return cast("VlmModelRepositoryRefV1", dict(mapping))


def validate_vlm_model_card_ref_v1(payload: object) -> VlmModelCardRefV1:
    mapping = _require_mapping(payload, field_name="VlmModelCardRefV1")
    _validate_common(mapping, allowed_keys=_MODEL_CARD_REF_KEYS, field_name="VlmModelCardRefV1")
    _validate_literal(
        mapping.get("provider_family"),
        allowed=_PROVIDER_FAMILIES,
        field_name="provider_family",
    )
    _validate_literal(
        mapping.get("verification_status"),
        allowed=_VERIFICATION_STATUSES,
        field_name="verification_status",
    )
    _validate_optional_non_empty_str(mapping, "display_name", field_name="display_name")
    _validate_safe_id(
        _require_str(mapping, "model_card_ref", field_name="model_card_ref"),
        field_name="model_card_ref",
    )
    return cast("VlmModelCardRefV1", dict(mapping))


def validate_vlm_model_capability_claim_ref_v1(
    payload: object,
) -> VlmModelCapabilityClaimRefV1:
    mapping = _require_mapping(payload, field_name="VlmModelCapabilityClaimRefV1")
    _validate_common(
        mapping, allowed_keys=_CAPABILITY_CLAIM_KEYS, field_name="VlmModelCapabilityClaimRefV1"
    )
    _validate_literal(
        mapping.get("capability_claim"),
        allowed=_CAPABILITY_CLAIMS,
        field_name="capability_claim",
    )
    _validate_safe_id(
        _require_str(mapping, "claim_ref", field_name="claim_ref"), field_name="claim_ref"
    )
    _validate_safe_id(
        _require_str(mapping, "model_card_ref", field_name="model_card_ref"),
        field_name="model_card_ref",
    )
    return cast("VlmModelCapabilityClaimRefV1", dict(mapping))


def validate_vlm_model_card_risk_note_ref_v1(payload: object) -> VlmModelCardRiskNoteRefV1:
    mapping = _require_mapping(payload, field_name="VlmModelCardRiskNoteRefV1")
    _validate_common(mapping, allowed_keys=_RISK_NOTE_KEYS, field_name="VlmModelCardRiskNoteRefV1")
    _validate_literal(mapping.get("risk_kind"), allowed=_RISK_KINDS, field_name="risk_kind")
    _validate_safe_id(
        _require_str(mapping, "risk_note_ref", field_name="risk_note_ref"),
        field_name="risk_note_ref",
    )
    _validate_safe_id(
        _require_str(mapping, "model_card_ref", field_name="model_card_ref"),
        field_name="model_card_ref",
    )
    return cast("VlmModelCardRiskNoteRefV1", dict(mapping))


def validate_vlm_model_card_artifact_ref_v1(payload: object) -> VlmModelCardArtifactRefV1:
    mapping = _require_mapping(payload, field_name="VlmModelCardArtifactRefV1")
    _validate_common(
        mapping, allowed_keys=_ARTIFACT_REF_KEYS, field_name="VlmModelCardArtifactRefV1"
    )
    _validate_literal(
        mapping.get("artifact_kind"), allowed=_ARTIFACT_KINDS, field_name="artifact_kind"
    )
    _validate_optional_sha256(mapping, "sha256", field_name="VlmModelCardArtifactRefV1")
    _validate_optional_size_bytes(mapping, "size_bytes", field_name="VlmModelCardArtifactRefV1")
    _validate_safe_id(
        _require_str(mapping, "artifact_ref", field_name="artifact_ref"),
        field_name="artifact_ref",
    )
    return cast("VlmModelCardArtifactRefV1", dict(mapping))


def validate_vlm_model_identity_verification_v1(
    payload: object,
) -> VlmModelIdentityVerificationV1:
    mapping = _require_mapping(payload, field_name="VlmModelIdentityVerificationV1")
    _validate_common(
        mapping,
        allowed_keys=_IDENTITY_VERIFICATION_KEYS,
        field_name="VlmModelIdentityVerificationV1",
    )
    model_card = validate_vlm_model_card_ref_v1(mapping.get("model_card"))
    model_card_ref = model_card["model_card_ref"]

    repositories_value = mapping.get("repositories")
    if not isinstance(repositories_value, list) or not repositories_value:
        raise ValueError("repositories must be a non-empty list")
    repositories = [
        validate_vlm_model_repository_ref_v1(item)
        for item in cast("list[object]", repositories_value)
    ]
    repository_refs = [item["repository_ref"] for item in repositories]
    _ensure_unique(repository_refs, field_name="repository_ref")
    repository_ref_set = set(repository_refs)

    capability_claims_value = mapping.get("capability_claims")
    if not isinstance(capability_claims_value, list) or not capability_claims_value:
        raise ValueError("capability_claims must be a non-empty list")
    capability_claims = [
        validate_vlm_model_capability_claim_ref_v1(item)
        for item in cast("list[object]", capability_claims_value)
    ]
    claim_refs = [item["claim_ref"] for item in capability_claims]
    _ensure_unique(claim_refs, field_name="claim_ref")
    for claim in capability_claims:
        if claim["model_card_ref"] != model_card_ref:
            raise ValueError("claim model_card_ref must match identity model_card")

    risk_notes_value = mapping.get("risk_notes", [])
    if not isinstance(risk_notes_value, list):
        raise TypeError("risk_notes must be a list when present")
    risk_notes = [
        validate_vlm_model_card_risk_note_ref_v1(item)
        for item in cast("list[object]", risk_notes_value)
    ]
    risk_note_refs = [item["risk_note_ref"] for item in risk_notes]
    _ensure_unique(risk_note_refs, field_name="risk_note_ref")
    for risk_note in risk_notes:
        if risk_note["model_card_ref"] != model_card_ref:
            raise ValueError("risk note model_card_ref must match identity model_card")

    artifacts_value = mapping.get("artifacts", [])
    if not isinstance(artifacts_value, list):
        raise TypeError("artifacts must be a list when present")
    artifacts = [
        validate_vlm_model_card_artifact_ref_v1(item)
        for item in cast("list[object]", artifacts_value)
    ]
    artifact_refs = [item["artifact_ref"] for item in artifacts]
    _ensure_unique(artifact_refs, field_name="artifact_ref")
    for artifact in artifacts:
        artifact_model_card_ref = artifact.get("model_card_ref")
        if artifact_model_card_ref is not None and artifact_model_card_ref != model_card_ref:
            raise ValueError("artifact model_card_ref must match identity model_card")
        artifact_repository_ref = artifact.get("repository_ref")
        if (
            artifact_repository_ref is not None
            and artifact_repository_ref not in repository_ref_set
        ):
            raise ValueError("artifact repository_ref must exist in repositories")

    _validate_safe_id(
        _require_str(mapping, "verification_ref", field_name="verification_ref"),
        field_name="verification_ref",
    )
    return cast("VlmModelIdentityVerificationV1", dict(mapping))


def validate_vlm_model_card_boundary_set_v1(payload: object) -> VlmModelCardBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmModelCardBoundarySetV1")
    _validate_common(
        mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="VlmModelCardBoundarySetV1"
    )
    identity_verifications_value = mapping.get("identity_verifications")
    if not isinstance(identity_verifications_value, list) or not identity_verifications_value:
        raise ValueError("identity_verifications must be a non-empty list")
    identity_verifications = [
        validate_vlm_model_identity_verification_v1(item)
        for item in cast("list[object]", identity_verifications_value)
    ]
    verification_refs = [item["verification_ref"] for item in identity_verifications]
    _ensure_unique(verification_refs, field_name="verification_ref")
    return cast("VlmModelCardBoundarySetV1", dict(mapping))


def canonical_vlm_model_repository_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_model_repository_ref_v1(payload))


def canonical_vlm_model_card_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_model_card_ref_v1(payload))


def canonical_vlm_model_capability_claim_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_model_capability_claim_ref_v1(payload))


def canonical_vlm_model_card_risk_note_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_model_card_risk_note_ref_v1(payload))


def canonical_vlm_model_card_artifact_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_model_card_artifact_ref_v1(payload))


def canonical_vlm_model_identity_verification_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_model_identity_verification_v1(payload))


def canonical_vlm_model_card_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_model_card_boundary_set_v1(payload))


def sha256_vlm_model_repository_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_model_repository_ref_json_v1(payload))


def sha256_vlm_model_card_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_model_card_ref_json_v1(payload))


def sha256_vlm_model_capability_claim_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_model_capability_claim_ref_json_v1(payload))


def sha256_vlm_model_card_risk_note_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_model_card_risk_note_ref_json_v1(payload))


def sha256_vlm_model_card_artifact_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_model_card_artifact_ref_json_v1(payload))


def sha256_vlm_model_identity_verification_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_model_identity_verification_json_v1(payload))


def sha256_vlm_model_card_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_model_card_boundary_set_json_v1(payload))
