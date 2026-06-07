from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, cast

VLM_PROVIDER_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

VlmProviderKindV1 = Literal[
    "local", "self_hosted", "local_document_vlm", "remote_api", "mock", "other"
]
VlmProviderLineV1 = Literal[
    "local_document_vlm", "document_understanding", "vision_language", "other"
]
VlmRuntimeProfileKindV1 = Literal[
    "local_cpu",
    "local_gpu",
    "linux_worker_cpu",
    "linux_worker_gpu",
    "container_cpu",
    "container_gpu",
    "remote_api",
    "disabled",
    "other",
]
VlmCapabilityKindV1 = Literal[
    "document_understanding",
    "page_understanding",
    "image_understanding",
    "table_understanding",
    "chart_understanding",
    "visual_question_answering",
    "local_document_vlm",
    "vision_language",
    "other",
]
VlmInputSurfaceV1 = Literal[
    "image_ref",
    "page_image_ref",
    "pdf_ref",
    "document_ref",
    "artifact_ref",
    "ocr_result_ref",
    "layout_result_ref",
    "other",
]
VlmOutputSurfaceV1 = Literal[
    "vlm_result_ref",
    "document_understanding_ref",
    "page_understanding_ref",
    "table_understanding_ref",
    "chart_understanding_ref",
    "artifact_ref",
    "other",
]
VlmProviderGateModeV1 = Literal[
    "disabled_by_default",
    "local_only",
    "explicit_enable_required",
    "blocked",
    "other",
]
VlmInvocationPolicyKindV1 = Literal[
    "offline_only",
    "local_only",
    "explicit_live_gate_required",
    "no_default_remote",
    "disabled",
    "other",
]
VlmArtifactKindV1 = Literal[
    "vlm_provider_manifest_ref",
    "vlm_capability_manifest_ref",
    "runtime_profile_ref",
    "vlm_result_ref",
    "document_understanding_ref",
    "model_card_ref",
    "weights_ref",
    "license_ref",
    "other",
]
VlmProviderStatusV1 = Literal["planned", "available", "disabled", "blocked", "unknown"]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_SHA256_PATTERN = re.compile(r"^[a-f0-9]{64}$")

_PROVIDER_KINDS = {"local", "self_hosted", "local_document_vlm", "remote_api", "mock", "other"}
_PROVIDER_LINES = {"local_document_vlm", "document_understanding", "vision_language", "other"}
_RUNTIME_PROFILES = {
    "local_cpu",
    "local_gpu",
    "linux_worker_cpu",
    "linux_worker_gpu",
    "container_cpu",
    "container_gpu",
    "remote_api",
    "disabled",
    "other",
}
_CAPABILITY_KINDS = {
    "document_understanding",
    "page_understanding",
    "image_understanding",
    "table_understanding",
    "chart_understanding",
    "visual_question_answering",
    "local_document_vlm",
    "vision_language",
    "other",
}
_INPUT_SURFACES = {
    "image_ref",
    "page_image_ref",
    "pdf_ref",
    "document_ref",
    "artifact_ref",
    "ocr_result_ref",
    "layout_result_ref",
    "other",
}
_OUTPUT_SURFACES = {
    "vlm_result_ref",
    "document_understanding_ref",
    "page_understanding_ref",
    "table_understanding_ref",
    "chart_understanding_ref",
    "artifact_ref",
    "other",
}
_GATE_MODES = {"disabled_by_default", "local_only", "explicit_enable_required", "blocked", "other"}
_POLICY_KINDS = {
    "offline_only",
    "local_only",
    "explicit_live_gate_required",
    "no_default_remote",
    "disabled",
    "other",
}
_ARTIFACT_KINDS = {
    "vlm_provider_manifest_ref",
    "vlm_capability_manifest_ref",
    "runtime_profile_ref",
    "vlm_result_ref",
    "document_understanding_ref",
    "model_card_ref",
    "weights_ref",
    "license_ref",
    "other",
}
_STATUSES = {"planned", "available", "disabled", "blocked", "unknown"}

_PROVIDER_REF_KEYS = {
    "schema_version",
    "vlm_provider_ref",
    "provider_kind",
    "provider_line",
    "status",
    "display_name",
    "provider_family_ref",
    "default_runtime_profile_ref",
    "credential_ref",
    "policy_context_ref",
    "workspace_ref",
    "actor_ref",
    "metadata",
}
_RUNTIME_PROFILE_KEYS = {
    "schema_version",
    "runtime_profile_ref",
    "runtime_profile",
    "network_allowed_by_default",
    "requires_provider_gate",
    "worker_profile_ref",
    "gpu_profile_ref",
    "container_profile_ref",
    "resource_profile_ref",
    "metadata",
}
_CAPABILITY_KEYS = {
    "schema_version",
    "capability_ref",
    "vlm_provider_ref",
    "capability_kind",
    "input_surfaces",
    "output_surfaces",
    "runtime_profile_refs",
    "model_ref",
    "artifact_refs",
    "metadata",
}
_PROVIDER_GATE_KEYS = {
    "schema_version",
    "gate_ref",
    "vlm_provider_ref",
    "gate_mode",
    "live_calls_allowed_by_default",
    "runtime_profile_ref",
    "credential_ref",
    "policy_context_ref",
    "approval_ref",
    "metadata",
}
_INVOCATION_POLICY_KEYS = {
    "schema_version",
    "invocation_policy_ref",
    "policy_kind",
    "default_remote_allowed",
    "provider_gate_ref",
    "runtime_profile_ref",
    "credential_ref",
    "policy_context_ref",
    "metadata",
}
_ARTIFACT_REF_KEYS = {
    "schema_version",
    "artifact_ref",
    "artifact_kind",
    "vlm_provider_ref",
    "model_ref",
    "runtime_profile_ref",
    "sha256",
    "size_bytes",
    "metadata",
}
_BOUNDARY_SET_KEYS = {
    "schema_version",
    "provider",
    "runtime_profiles",
    "capabilities",
    "provider_gates",
    "invocation_policies",
    "artifacts",
    "metadata",
}
_REF_KEYS = {
    "vlm_provider_ref",
    "provider_family_ref",
    "default_runtime_profile_ref",
    "credential_ref",
    "policy_context_ref",
    "workspace_ref",
    "actor_ref",
    "runtime_profile_ref",
    "worker_profile_ref",
    "gpu_profile_ref",
    "container_profile_ref",
    "resource_profile_ref",
    "capability_ref",
    "model_ref",
    "gate_ref",
    "approval_ref",
    "invocation_policy_ref",
    "provider_gate_ref",
    "artifact_ref",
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
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "page_understanding_payload",
    "table_understanding_payload",
    "model_output",
    "model_weights",
    "model_binary",
    "model_config_payload",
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
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "endpoint_url",
    "download_url",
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


class VlmProviderRefV1(TypedDict):
    schema_version: Literal[1]
    vlm_provider_ref: str
    provider_kind: VlmProviderKindV1
    provider_line: VlmProviderLineV1
    status: VlmProviderStatusV1
    display_name: NotRequired[str]
    provider_family_ref: NotRequired[str]
    default_runtime_profile_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    actor_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmRuntimeProfileRefV1(TypedDict):
    schema_version: Literal[1]
    runtime_profile_ref: str
    runtime_profile: VlmRuntimeProfileKindV1
    network_allowed_by_default: Literal[False]
    requires_provider_gate: bool
    worker_profile_ref: NotRequired[str]
    gpu_profile_ref: NotRequired[str]
    container_profile_ref: NotRequired[str]
    resource_profile_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmCapabilityRefV1(TypedDict):
    schema_version: Literal[1]
    capability_ref: str
    vlm_provider_ref: str
    capability_kind: VlmCapabilityKindV1
    input_surfaces: list[VlmInputSurfaceV1]
    output_surfaces: list[VlmOutputSurfaceV1]
    runtime_profile_refs: NotRequired[list[str]]
    model_ref: NotRequired[str]
    artifact_refs: NotRequired[list[str]]
    metadata: NotRequired[dict[str, object]]


class VlmProviderGateV1(TypedDict):
    schema_version: Literal[1]
    gate_ref: str
    vlm_provider_ref: str
    gate_mode: VlmProviderGateModeV1
    live_calls_allowed_by_default: Literal[False]
    runtime_profile_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    approval_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmInvocationPolicyRefV1(TypedDict):
    schema_version: Literal[1]
    invocation_policy_ref: str
    policy_kind: VlmInvocationPolicyKindV1
    default_remote_allowed: Literal[False]
    provider_gate_ref: NotRequired[str]
    runtime_profile_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    metadata: NotRequired[dict[str, object]]


class VlmArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_ref: str
    artifact_kind: VlmArtifactKindV1
    vlm_provider_ref: NotRequired[str]
    model_ref: NotRequired[str]
    runtime_profile_ref: NotRequired[str]
    sha256: NotRequired[str]
    size_bytes: NotRequired[int]
    metadata: NotRequired[dict[str, object]]


class VlmBoundarySetV1(TypedDict):
    schema_version: Literal[1]
    provider: VlmProviderRefV1
    runtime_profiles: list[VlmRuntimeProfileRefV1]
    capabilities: list[VlmCapabilityRefV1]
    provider_gates: NotRequired[list[VlmProviderGateV1]]
    invocation_policies: NotRequired[list[VlmInvocationPolicyRefV1]]
    artifacts: NotRequired[list[VlmArtifactRefV1]]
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
    if payload.get("schema_version") != VLM_PROVIDER_CONTRACT_SCHEMA_VERSION:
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


def _validate_bool_false(payload: Mapping[str, object], key: str, *, field_name: str) -> None:
    if payload.get(key) is not False:
        raise ValueError(f"{field_name}.{key} must be false")


def _validate_bool(payload: Mapping[str, object], key: str, *, field_name: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"{field_name}.{key} must be a bool")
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


def _validate_ref_list(
    payload: Mapping[str, object], key: str, *, field_name: str, required: bool = False
) -> list[str]:
    if key not in payload:
        if required:
            raise ValueError(f"{field_name}.{key} is required")
        return []
    value = payload[key]
    if not isinstance(value, list):
        raise TypeError(f"{field_name}.{key} must be a list")
    values = cast("list[object]", value)
    result: list[str] = []
    for index, item in enumerate(values):
        if not isinstance(item, str):
            raise TypeError(f"{field_name}.{key}[{index}] must be a string")
        result.append(_validate_safe_id(item, field_name=f"{field_name}.{key}[{index}]"))
    if required and not result:
        raise ValueError(f"{field_name}.{key} must be non-empty")
    return result


def _validate_literal_list(
    payload: Mapping[str, object],
    key: str,
    *,
    allowed: set[str],
    field_name: str,
) -> list[str]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"{field_name}.{key} must be a list")
    values = cast("list[object]", value)
    result: list[str] = []
    for index, item in enumerate(values):
        result.append(
            _validate_literal(item, allowed=allowed, field_name=f"{field_name}.{key}[{index}]")
        )
    if not result:
        raise ValueError(f"{field_name}.{key} must be non-empty")
    return result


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


def validate_vlm_provider_ref_v1(payload: object) -> VlmProviderRefV1:
    mapping = _require_mapping(payload, field_name="VlmProviderRefV1")
    _validate_common(mapping, allowed_keys=_PROVIDER_REF_KEYS, field_name="VlmProviderRefV1")
    _validate_literal(
        mapping.get("provider_kind"), allowed=_PROVIDER_KINDS, field_name="provider_kind"
    )
    _validate_literal(
        mapping.get("provider_line"), allowed=_PROVIDER_LINES, field_name="provider_line"
    )
    _validate_literal(mapping.get("status"), allowed=_STATUSES, field_name="status")
    _validate_optional_non_empty_str(mapping, "display_name", field_name="display_name")
    _validate_safe_id(
        _require_str(mapping, "vlm_provider_ref", field_name="vlm_provider_ref"),
        field_name="vlm_provider_ref",
    )
    return cast("VlmProviderRefV1", dict(mapping))


def validate_vlm_runtime_profile_ref_v1(payload: object) -> VlmRuntimeProfileRefV1:
    mapping = _require_mapping(payload, field_name="VlmRuntimeProfileRefV1")
    _validate_common(
        mapping, allowed_keys=_RUNTIME_PROFILE_KEYS, field_name="VlmRuntimeProfileRefV1"
    )
    runtime_profile = _validate_literal(
        mapping.get("runtime_profile"), allowed=_RUNTIME_PROFILES, field_name="runtime_profile"
    )
    _validate_bool_false(
        mapping,
        "network_allowed_by_default",
        field_name="VlmRuntimeProfileRefV1",
    )
    requires_gate = _validate_bool(
        mapping, "requires_provider_gate", field_name="VlmRuntimeProfileRefV1"
    )
    if runtime_profile == "remote_api" and not requires_gate:
        raise ValueError("remote_api runtime profile requires a provider gate")
    _validate_safe_id(
        _require_str(mapping, "runtime_profile_ref", field_name="runtime_profile_ref"),
        field_name="runtime_profile_ref",
    )
    return cast("VlmRuntimeProfileRefV1", dict(mapping))


def validate_vlm_capability_ref_v1(payload: object) -> VlmCapabilityRefV1:
    mapping = _require_mapping(payload, field_name="VlmCapabilityRefV1")
    _validate_common(mapping, allowed_keys=_CAPABILITY_KEYS, field_name="VlmCapabilityRefV1")
    _validate_literal(
        mapping.get("capability_kind"), allowed=_CAPABILITY_KINDS, field_name="capability_kind"
    )
    _validate_literal_list(
        mapping, "input_surfaces", allowed=_INPUT_SURFACES, field_name="VlmCapabilityRefV1"
    )
    _validate_literal_list(
        mapping, "output_surfaces", allowed=_OUTPUT_SURFACES, field_name="VlmCapabilityRefV1"
    )
    _validate_ref_list(mapping, "runtime_profile_refs", field_name="VlmCapabilityRefV1")
    _validate_ref_list(mapping, "artifact_refs", field_name="VlmCapabilityRefV1")
    _validate_safe_id(
        _require_str(mapping, "capability_ref", field_name="capability_ref"),
        field_name="capability_ref",
    )
    _validate_safe_id(
        _require_str(mapping, "vlm_provider_ref", field_name="vlm_provider_ref"),
        field_name="vlm_provider_ref",
    )
    return cast("VlmCapabilityRefV1", dict(mapping))


def validate_vlm_provider_gate_v1(payload: object) -> VlmProviderGateV1:
    mapping = _require_mapping(payload, field_name="VlmProviderGateV1")
    _validate_common(mapping, allowed_keys=_PROVIDER_GATE_KEYS, field_name="VlmProviderGateV1")
    _validate_literal(mapping.get("gate_mode"), allowed=_GATE_MODES, field_name="gate_mode")
    _validate_bool_false(
        mapping,
        "live_calls_allowed_by_default",
        field_name="VlmProviderGateV1",
    )
    _validate_safe_id(
        _require_str(mapping, "gate_ref", field_name="gate_ref"), field_name="gate_ref"
    )
    _validate_safe_id(
        _require_str(mapping, "vlm_provider_ref", field_name="vlm_provider_ref"),
        field_name="vlm_provider_ref",
    )
    return cast("VlmProviderGateV1", dict(mapping))


def validate_vlm_invocation_policy_ref_v1(payload: object) -> VlmInvocationPolicyRefV1:
    mapping = _require_mapping(payload, field_name="VlmInvocationPolicyRefV1")
    _validate_common(
        mapping, allowed_keys=_INVOCATION_POLICY_KEYS, field_name="VlmInvocationPolicyRefV1"
    )
    policy_kind = _validate_literal(
        mapping.get("policy_kind"), allowed=_POLICY_KINDS, field_name="policy_kind"
    )
    _validate_bool_false(mapping, "default_remote_allowed", field_name="VlmInvocationPolicyRefV1")
    if policy_kind == "explicit_live_gate_required" and "provider_gate_ref" not in mapping:
        raise ValueError("explicit_live_gate_required policy requires provider_gate_ref")
    _validate_safe_id(
        _require_str(mapping, "invocation_policy_ref", field_name="invocation_policy_ref"),
        field_name="invocation_policy_ref",
    )
    return cast("VlmInvocationPolicyRefV1", dict(mapping))


def validate_vlm_artifact_ref_v1(payload: object) -> VlmArtifactRefV1:
    mapping = _require_mapping(payload, field_name="VlmArtifactRefV1")
    _validate_common(mapping, allowed_keys=_ARTIFACT_REF_KEYS, field_name="VlmArtifactRefV1")
    _validate_literal(
        mapping.get("artifact_kind"), allowed=_ARTIFACT_KINDS, field_name="artifact_kind"
    )
    _validate_optional_sha256(mapping, "sha256", field_name="VlmArtifactRefV1")
    _validate_optional_size_bytes(mapping, "size_bytes", field_name="VlmArtifactRefV1")
    _validate_safe_id(
        _require_str(mapping, "artifact_ref", field_name="artifact_ref"), field_name="artifact_ref"
    )
    return cast("VlmArtifactRefV1", dict(mapping))


def validate_vlm_boundary_set_v1(payload: object) -> VlmBoundarySetV1:
    mapping = _require_mapping(payload, field_name="VlmBoundarySetV1")
    _validate_common(mapping, allowed_keys=_BOUNDARY_SET_KEYS, field_name="VlmBoundarySetV1")
    provider = validate_vlm_provider_ref_v1(mapping.get("provider"))
    provider_ref = provider["vlm_provider_ref"]

    runtime_profiles_value = mapping.get("runtime_profiles")
    if not isinstance(runtime_profiles_value, list) or not runtime_profiles_value:
        raise ValueError("runtime_profiles must be a non-empty list")
    runtime_profiles_items = cast("list[object]", runtime_profiles_value)
    runtime_profiles = [
        validate_vlm_runtime_profile_ref_v1(item) for item in runtime_profiles_items
    ]
    runtime_profile_refs = [item["runtime_profile_ref"] for item in runtime_profiles]
    _ensure_unique(runtime_profile_refs, field_name="runtime_profile_ref")
    runtime_profile_ref_set = set(runtime_profile_refs)

    capabilities_value = mapping.get("capabilities")
    if not isinstance(capabilities_value, list) or not capabilities_value:
        raise ValueError("capabilities must be a non-empty list")
    capabilities_items = cast("list[object]", capabilities_value)
    capabilities = [validate_vlm_capability_ref_v1(item) for item in capabilities_items]
    capability_refs = [item["capability_ref"] for item in capabilities]
    _ensure_unique(capability_refs, field_name="capability_ref")
    for capability in capabilities:
        if capability["vlm_provider_ref"] != provider_ref:
            raise ValueError("capability vlm_provider_ref must match boundary provider")
        for runtime_profile_ref in capability.get("runtime_profile_refs", []):
            if runtime_profile_ref not in runtime_profile_ref_set:
                raise ValueError("capability runtime_profile_ref must exist in runtime_profiles")

    gates_value = mapping.get("provider_gates", [])
    if not isinstance(gates_value, list):
        raise TypeError("provider_gates must be a list when present")
    gates_items = cast("list[object]", gates_value)
    gates = [validate_vlm_provider_gate_v1(item) for item in gates_items]
    gate_refs = [item["gate_ref"] for item in gates]
    _ensure_unique(gate_refs, field_name="gate_ref")
    gate_ref_set = set(gate_refs)
    for gate in gates:
        if gate["vlm_provider_ref"] != provider_ref:
            raise ValueError("gate vlm_provider_ref must match boundary provider")
        gate_runtime_profile_ref = gate.get("runtime_profile_ref")
        if (
            gate_runtime_profile_ref is not None
            and gate_runtime_profile_ref not in runtime_profile_ref_set
        ):
            raise ValueError("gate runtime_profile_ref must exist in runtime_profiles")

    has_remote_profile = any(item["runtime_profile"] == "remote_api" for item in runtime_profiles)
    if has_remote_profile and not gates:
        raise ValueError("remote_api runtime profile requires at least one provider gate")

    policies_value = mapping.get("invocation_policies", [])
    if not isinstance(policies_value, list):
        raise TypeError("invocation_policies must be a list when present")
    policies_items = cast("list[object]", policies_value)
    policies = [validate_vlm_invocation_policy_ref_v1(item) for item in policies_items]
    policy_refs = [item["invocation_policy_ref"] for item in policies]
    _ensure_unique(policy_refs, field_name="invocation_policy_ref")
    for policy in policies:
        gate_ref = policy.get("provider_gate_ref")
        if gate_ref is not None and gate_ref not in gate_ref_set:
            raise ValueError("policy provider_gate_ref must exist in provider_gates")
        policy_runtime_profile_ref = policy.get("runtime_profile_ref")
        if (
            policy_runtime_profile_ref is not None
            and policy_runtime_profile_ref not in runtime_profile_ref_set
        ):
            raise ValueError("policy runtime_profile_ref must exist in runtime_profiles")

    artifacts_value = mapping.get("artifacts", [])
    if not isinstance(artifacts_value, list):
        raise TypeError("artifacts must be a list when present")
    artifacts_items = cast("list[object]", artifacts_value)
    artifacts = [validate_vlm_artifact_ref_v1(item) for item in artifacts_items]
    artifact_refs = [item["artifact_ref"] for item in artifacts]
    _ensure_unique(artifact_refs, field_name="artifact_ref")
    for artifact in artifacts:
        artifact_provider_ref = artifact.get("vlm_provider_ref")
        if artifact_provider_ref is not None and artifact_provider_ref != provider_ref:
            raise ValueError("artifact vlm_provider_ref must match boundary provider")
        artifact_runtime_profile_ref = artifact.get("runtime_profile_ref")
        if (
            artifact_runtime_profile_ref is not None
            and artifact_runtime_profile_ref not in runtime_profile_ref_set
        ):
            raise ValueError("artifact runtime_profile_ref must exist in runtime_profiles")

    return cast("VlmBoundarySetV1", dict(mapping))


def canonical_vlm_provider_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_provider_ref_v1(payload))


def canonical_vlm_runtime_profile_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_runtime_profile_ref_v1(payload))


def canonical_vlm_capability_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_capability_ref_v1(payload))


def canonical_vlm_provider_gate_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_provider_gate_v1(payload))


def canonical_vlm_invocation_policy_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_invocation_policy_ref_v1(payload))


def canonical_vlm_artifact_ref_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_artifact_ref_v1(payload))


def canonical_vlm_boundary_set_json_v1(payload: object) -> str:
    return _canonical_json_text(validate_vlm_boundary_set_v1(payload))


def sha256_vlm_provider_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_provider_ref_json_v1(payload))


def sha256_vlm_runtime_profile_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_runtime_profile_ref_json_v1(payload))


def sha256_vlm_capability_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_capability_ref_json_v1(payload))


def sha256_vlm_provider_gate_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_provider_gate_json_v1(payload))


def sha256_vlm_invocation_policy_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_invocation_policy_ref_json_v1(payload))


def sha256_vlm_artifact_ref_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_artifact_ref_json_v1(payload))


def sha256_vlm_boundary_set_v1(payload: object) -> str:
    return _sha256_text(canonical_vlm_boundary_set_json_v1(payload))
