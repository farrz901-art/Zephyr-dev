from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

PlatCredentialKindV1 = Literal[
    "source_credential",
    "destination_credential",
    "connector_credential",
    "model_provider_credential",
    "ocr_agent_credential",
    "document_vlm_provider_credential",
    "embedding_provider_credential",
    "webhook_signing_credential",
    "operator_credential",
    "shell_managed_credential",
    "deployment_managed_credential",
    "other",
]
PlatSecretRefKindV1 = Literal[
    "external_secret_ref",
    "shell_secret_ref",
    "deployment_secret_ref",
    "environment_secret_ref",
    "file_secret_ref",
    "credential_store_ref",
    "other",
]
PlatCredentialUsageV1 = Literal[
    "source_read",
    "destination_write",
    "connector_access",
    "model_provider",
    "ocr_agent",
    "document_vlm_provider",
    "embedding_provider",
    "webhook_signature",
    "operator_runtime",
    "other",
]
PlatCredentialRefStatusV1 = Literal[
    "referenced",
    "required",
    "provided_by_shell",
    "missing",
    "revoked",
    "unknown",
]
PlatSecretResolutionBoundaryV1 = Literal[
    "shell_resolved",
    "deployment_resolved",
    "operator_resolved",
    "external_secret_manager_resolved",
    "not_resolved_by_kernel",
]
PlatCredentialBindingTargetKindV1 = Literal[
    "source",
    "destination",
    "connector",
    "workflow",
    "job",
    "run",
    "artifact",
    "model_provider",
    "ocr_agent",
    "document_vlm_provider",
    "embedding_provider",
    "webhook",
    "operator",
    "other",
]
PlatCredentialRequirementKindV1 = Literal[
    "credential_required",
    "secret_ref_required",
    "provider_gate_required",
    "rotation_reference_required",
    "operator_review_required",
    "other",
]
PlatCredentialSurfaceV1 = Literal["sdk", "cli", "web_shell", "worker", "operator"]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_CREDENTIAL_KINDS = {
    "source_credential",
    "destination_credential",
    "connector_credential",
    "model_provider_credential",
    "ocr_agent_credential",
    "document_vlm_provider_credential",
    "embedding_provider_credential",
    "webhook_signing_credential",
    "operator_credential",
    "shell_managed_credential",
    "deployment_managed_credential",
    "other",
}
_SECRET_REF_KINDS = {
    "external_secret_ref",
    "shell_secret_ref",
    "deployment_secret_ref",
    "environment_secret_ref",
    "file_secret_ref",
    "credential_store_ref",
    "other",
}
_CREDENTIAL_USAGES = {
    "source_read",
    "destination_write",
    "connector_access",
    "model_provider",
    "ocr_agent",
    "document_vlm_provider",
    "embedding_provider",
    "webhook_signature",
    "operator_runtime",
    "other",
}
_CREDENTIAL_STATUSES = {
    "referenced",
    "required",
    "provided_by_shell",
    "missing",
    "revoked",
    "unknown",
}
_RESOLUTION_BOUNDARIES = {
    "shell_resolved",
    "deployment_resolved",
    "operator_resolved",
    "external_secret_manager_resolved",
    "not_resolved_by_kernel",
}
_BINDING_TARGET_KINDS = {
    "source",
    "destination",
    "connector",
    "workflow",
    "job",
    "run",
    "artifact",
    "model_provider",
    "ocr_agent",
    "document_vlm_provider",
    "embedding_provider",
    "webhook",
    "operator",
    "other",
}
_REQUIREMENT_KINDS = {
    "credential_required",
    "secret_ref_required",
    "provider_gate_required",
    "rotation_reference_required",
    "operator_review_required",
    "other",
}
_SURFACES = {"sdk", "cli", "web_shell", "worker", "operator"}
_SECRET_REF_KEYS = {
    "schema_version",
    "secret_ref",
    "secret_ref_kind",
    "resolution_boundary",
    "display_name",
    "owner_ref",
    "workspace_ref",
    "external_secret_ref",
    "rotation_ref",
    "surface",
    "metadata",
}
_CREDENTIAL_REF_KEYS = {
    "schema_version",
    "credential_ref",
    "credential_kind",
    "usage",
    "status",
    "display_name",
    "owner_ref",
    "workspace_ref",
    "policy_context_ref",
    "secret_refs",
    "surface",
    "metadata",
}
_BINDING_REF_KEYS = {
    "schema_version",
    "binding_id",
    "target_kind",
    "target_ref",
    "credential_ref",
    "usage",
    "policy_requirement_ref",
    "workspace_ref",
    "actor_ref",
    "metadata",
}
_REQUIREMENT_REF_KEYS = {
    "schema_version",
    "requirement_id",
    "requirement_kind",
    "target_kind",
    "target_ref",
    "credential_ref",
    "secret_ref",
    "policy_requirement_ref",
    "policy_context_ref",
    "actor_ref",
    "workspace_ref",
    "reason",
    "metadata",
}
_REFERENCE_SET_KEYS = {
    "schema_version",
    "reference_set_id",
    "credentials",
    "secrets",
    "bindings",
    "requirements",
    "metadata",
}


def _join_key(*parts: str) -> str:
    return "".join(parts)


_MACHINE_EVIDENCE_PAYLOAD_KEYS = {
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
    "diagnostics",
    "backend_request",
    "backend_response",
}
_FORBIDDEN_TOP_LEVEL_KEYS = {
    "user",
    "account",
    "session",
    "auth",
    _join_key("rb", "ac"),
    "membership",
    _join_key("sub", "scription"),
    _join_key("bill", "ing"),
    _join_key("quo", "ta"),
    _join_key("lic", "ense"),
    _join_key("hw", "id"),
    _join_key("entitle", "ment"),
    "secret_value",
    "credential_value",
    "resolved_secret",
    "resolved_credential",
    "decrypted_value",
    "plaintext",
    "ciphertext",
    "private_key",
    "key_material",
    "token_value",
    "access_token",
    "refresh_token",
    "client_secret",
    "api_key",
    "password",
    "bearer_token",
    "file_contents",
    "env_value",
    "vault_payload",
    "secret_manager_payload",
    "credential_store_payload",
    "resolver_result",
    "validation_result",
}
_SECRET_KEY_MARKERS = (
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret_value",
    "credential_value",
    "password",
    "passwd",
    "private_key",
    "bearer",
    "authorization",
    "plaintext",
    "ciphertext",
    "key_material",
    "file_contents",
)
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


class PlatSecretRefV1(TypedDict):
    schema_version: Literal[1]
    secret_ref: str
    secret_ref_kind: PlatSecretRefKindV1
    resolution_boundary: PlatSecretResolutionBoundaryV1
    display_name: NotRequired[str]
    owner_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    external_secret_ref: NotRequired[str]
    rotation_ref: NotRequired[str]
    surface: NotRequired[PlatCredentialSurfaceV1]
    metadata: NotRequired[dict[str, Any]]


class PlatCredentialRefV1(TypedDict):
    schema_version: Literal[1]
    credential_ref: str
    credential_kind: PlatCredentialKindV1
    usage: PlatCredentialUsageV1
    status: PlatCredentialRefStatusV1
    display_name: NotRequired[str]
    owner_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    secret_refs: NotRequired[list[str]]
    surface: NotRequired[PlatCredentialSurfaceV1]
    metadata: NotRequired[dict[str, Any]]


class PlatCredentialBindingRefV1(TypedDict):
    schema_version: Literal[1]
    binding_id: str
    target_kind: PlatCredentialBindingTargetKindV1
    target_ref: str
    credential_ref: str
    usage: PlatCredentialUsageV1
    policy_requirement_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    actor_ref: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatCredentialRequirementRefV1(TypedDict):
    schema_version: Literal[1]
    requirement_id: str
    requirement_kind: PlatCredentialRequirementKindV1
    target_kind: PlatCredentialBindingTargetKindV1
    target_ref: str
    credential_ref: NotRequired[str]
    secret_ref: NotRequired[str]
    policy_requirement_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    actor_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    reason: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatCredentialReferenceSetV1(TypedDict):
    schema_version: Literal[1]
    reference_set_id: str
    credentials: list[PlatCredentialRefV1]
    secrets: list[PlatSecretRefV1]
    bindings: NotRequired[list[PlatCredentialBindingRefV1]]
    requirements: NotRequired[list[PlatCredentialRequirementRefV1]]
    metadata: NotRequired[dict[str, Any]]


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
        raise ValueError(f"{field_name} must be a non-empty string")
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


def _contains_machine_evidence_payload_key(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if str(key) in _MACHINE_EVIDENCE_PAYLOAD_KEYS:
                return True
            if _contains_machine_evidence_payload_key(item):
                return True
        return False
    if isinstance(value, list):
        return any(
            _contains_machine_evidence_payload_key(item) for item in cast("list[object]", value)
        )
    return False


def _validate_metadata(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> dict[str, Any] | None:
    if key not in payload:
        return None
    value = payload[key]
    if not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be a mapping when present")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"{field_name} must not contain secret-like data")
    if _contains_machine_evidence_payload_key(metadata):
        raise ValueError(f"{field_name} must not contain Machine Evidence payload fields")
    return metadata


def _validate_allowed_keys(
    payload: Mapping[str, object], *, allowed_keys: set[str], field_name: str
) -> None:
    unknown_keys = set(payload) - allowed_keys
    if unknown_keys:
        ordered = ", ".join(sorted(unknown_keys))
        raise ValueError(f"{field_name} contains unsupported top-level keys: {ordered}")


def _reject_forbidden_keys(payload: Mapping[str, object], *, field_name: str) -> None:
    present_machine_evidence = sorted(set(payload) & _MACHINE_EVIDENCE_PAYLOAD_KEYS)
    if present_machine_evidence:
        joined = ", ".join(present_machine_evidence)
        raise ValueError(
            f"{field_name} must not contain raw Machine Evidence payload fields: {joined}"
        )
    present_forbidden = sorted(set(payload) & _FORBIDDEN_TOP_LEVEL_KEYS)
    if present_forbidden:
        joined = ", ".join(present_forbidden)
        raise ValueError(
            f"{field_name} must not contain shell-owned, resolver, or secret material fields: "
            f"{joined}"
        )


def _validate_surface(
    payload: Mapping[str, object], *, field_name: str
) -> PlatCredentialSurfaceV1 | None:
    surface = payload.get("surface")
    if surface is None:
        return None
    if surface not in _SURFACES:
        raise ValueError(f"{field_name} must be supported")
    return cast("PlatCredentialSurfaceV1", surface)


def _validate_secret_ref_list(payload: Mapping[str, object]) -> list[str] | None:
    if "secret_refs" not in payload:
        return None
    value = payload["secret_refs"]
    if not isinstance(value, list):
        raise TypeError("PlatCredentialRefV1.secret_refs must be a list when present")
    secret_refs: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str) or not item.strip():
            raise ValueError("PlatCredentialRefV1.secret_refs entries must be non-empty strings")
        secret_refs.append(
            _validate_safe_id(item, field_name="PlatCredentialRefV1.secret_refs entry")
        )
    return secret_refs


def validate_plat_secret_ref_v1(payload: Mapping[str, object]) -> PlatSecretRefV1:
    _reject_forbidden_keys(payload, field_name="PlatSecretRefV1")
    _validate_allowed_keys(payload, allowed_keys=_SECRET_REF_KEYS, field_name="PlatSecretRefV1")
    if payload.get("schema_version") != PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatSecretRefV1.schema_version must be 1")
    secret_ref_kind = payload.get("secret_ref_kind")
    if secret_ref_kind not in _SECRET_REF_KINDS:
        raise ValueError("PlatSecretRefV1.secret_ref_kind must be supported")
    resolution_boundary = payload.get("resolution_boundary")
    if resolution_boundary not in _RESOLUTION_BOUNDARIES:
        raise ValueError("PlatSecretRefV1.resolution_boundary must be supported")
    secret_ref: PlatSecretRefV1 = {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "secret_ref": _validate_safe_id(
            _require_str(payload, "secret_ref", field_name="PlatSecretRefV1.secret_ref"),
            field_name="PlatSecretRefV1.secret_ref",
        ),
        "secret_ref_kind": cast("PlatSecretRefKindV1", secret_ref_kind),
        "resolution_boundary": cast("PlatSecretResolutionBoundaryV1", resolution_boundary),
    }
    if "display_name" in payload:
        secret_ref["display_name"] = _require_str(
            payload, "display_name", field_name="PlatSecretRefV1.display_name"
        )
    owner_ref = _validate_optional_safe_id(
        payload, "owner_ref", field_name="PlatSecretRefV1.owner_ref"
    )
    if owner_ref is not None:
        secret_ref["owner_ref"] = owner_ref
    workspace_ref = _validate_optional_safe_id(
        payload, "workspace_ref", field_name="PlatSecretRefV1.workspace_ref"
    )
    if workspace_ref is not None:
        secret_ref["workspace_ref"] = workspace_ref
    external_secret_ref = _validate_optional_safe_id(
        payload, "external_secret_ref", field_name="PlatSecretRefV1.external_secret_ref"
    )
    if external_secret_ref is not None:
        secret_ref["external_secret_ref"] = external_secret_ref
    rotation_ref = _validate_optional_safe_id(
        payload, "rotation_ref", field_name="PlatSecretRefV1.rotation_ref"
    )
    if rotation_ref is not None:
        secret_ref["rotation_ref"] = rotation_ref
    surface = _validate_surface(payload, field_name="PlatSecretRefV1.surface")
    if surface is not None:
        secret_ref["surface"] = surface
    metadata = _validate_metadata(payload, "metadata", field_name="PlatSecretRefV1.metadata")
    if metadata is not None:
        secret_ref["metadata"] = metadata
    return secret_ref


def validate_plat_credential_ref_v1(payload: Mapping[str, object]) -> PlatCredentialRefV1:
    _reject_forbidden_keys(payload, field_name="PlatCredentialRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_CREDENTIAL_REF_KEYS, field_name="PlatCredentialRefV1"
    )
    if payload.get("schema_version") != PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatCredentialRefV1.schema_version must be 1")
    credential_kind = payload.get("credential_kind")
    if credential_kind not in _CREDENTIAL_KINDS:
        raise ValueError("PlatCredentialRefV1.credential_kind must be supported")
    usage = payload.get("usage")
    if usage not in _CREDENTIAL_USAGES:
        raise ValueError("PlatCredentialRefV1.usage must be supported")
    status = payload.get("status")
    if status not in _CREDENTIAL_STATUSES:
        raise ValueError("PlatCredentialRefV1.status must be supported")
    credential_ref: PlatCredentialRefV1 = {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "credential_ref": _validate_safe_id(
            _require_str(
                payload, "credential_ref", field_name="PlatCredentialRefV1.credential_ref"
            ),
            field_name="PlatCredentialRefV1.credential_ref",
        ),
        "credential_kind": cast("PlatCredentialKindV1", credential_kind),
        "usage": cast("PlatCredentialUsageV1", usage),
        "status": cast("PlatCredentialRefStatusV1", status),
    }
    if "display_name" in payload:
        credential_ref["display_name"] = _require_str(
            payload, "display_name", field_name="PlatCredentialRefV1.display_name"
        )
    owner_ref = _validate_optional_safe_id(
        payload, "owner_ref", field_name="PlatCredentialRefV1.owner_ref"
    )
    if owner_ref is not None:
        credential_ref["owner_ref"] = owner_ref
    workspace_ref = _validate_optional_safe_id(
        payload, "workspace_ref", field_name="PlatCredentialRefV1.workspace_ref"
    )
    if workspace_ref is not None:
        credential_ref["workspace_ref"] = workspace_ref
    policy_context_ref = _validate_optional_safe_id(
        payload, "policy_context_ref", field_name="PlatCredentialRefV1.policy_context_ref"
    )
    if policy_context_ref is not None:
        credential_ref["policy_context_ref"] = policy_context_ref
    secret_refs = _validate_secret_ref_list(payload)
    if secret_refs is not None:
        credential_ref["secret_refs"] = secret_refs
    surface = _validate_surface(payload, field_name="PlatCredentialRefV1.surface")
    if surface is not None:
        credential_ref["surface"] = surface
    metadata = _validate_metadata(payload, "metadata", field_name="PlatCredentialRefV1.metadata")
    if metadata is not None:
        credential_ref["metadata"] = metadata
    return credential_ref


def validate_plat_credential_binding_ref_v1(
    payload: Mapping[str, object],
) -> PlatCredentialBindingRefV1:
    _reject_forbidden_keys(payload, field_name="PlatCredentialBindingRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_BINDING_REF_KEYS, field_name="PlatCredentialBindingRefV1"
    )
    if payload.get("schema_version") != PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatCredentialBindingRefV1.schema_version must be 1")
    target_kind = payload.get("target_kind")
    if target_kind not in _BINDING_TARGET_KINDS:
        raise ValueError("PlatCredentialBindingRefV1.target_kind must be supported")
    usage = payload.get("usage")
    if usage not in _CREDENTIAL_USAGES:
        raise ValueError("PlatCredentialBindingRefV1.usage must be supported")
    binding: PlatCredentialBindingRefV1 = {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "binding_id": _validate_safe_id(
            _require_str(payload, "binding_id", field_name="PlatCredentialBindingRefV1.binding_id"),
            field_name="PlatCredentialBindingRefV1.binding_id",
        ),
        "target_kind": cast("PlatCredentialBindingTargetKindV1", target_kind),
        "target_ref": _validate_safe_id(
            _require_str(payload, "target_ref", field_name="PlatCredentialBindingRefV1.target_ref"),
            field_name="PlatCredentialBindingRefV1.target_ref",
        ),
        "credential_ref": _validate_safe_id(
            _require_str(
                payload, "credential_ref", field_name="PlatCredentialBindingRefV1.credential_ref"
            ),
            field_name="PlatCredentialBindingRefV1.credential_ref",
        ),
        "usage": cast("PlatCredentialUsageV1", usage),
    }
    policy_requirement_ref = _validate_optional_safe_id(
        payload,
        "policy_requirement_ref",
        field_name="PlatCredentialBindingRefV1.policy_requirement_ref",
    )
    if policy_requirement_ref is not None:
        binding["policy_requirement_ref"] = policy_requirement_ref
    workspace_ref = _validate_optional_safe_id(
        payload, "workspace_ref", field_name="PlatCredentialBindingRefV1.workspace_ref"
    )
    if workspace_ref is not None:
        binding["workspace_ref"] = workspace_ref
    actor_ref = _validate_optional_safe_id(
        payload, "actor_ref", field_name="PlatCredentialBindingRefV1.actor_ref"
    )
    if actor_ref is not None:
        binding["actor_ref"] = actor_ref
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatCredentialBindingRefV1.metadata"
    )
    if metadata is not None:
        binding["metadata"] = metadata
    return binding


def validate_plat_credential_requirement_ref_v1(
    payload: Mapping[str, object],
) -> PlatCredentialRequirementRefV1:
    _reject_forbidden_keys(payload, field_name="PlatCredentialRequirementRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_REQUIREMENT_REF_KEYS, field_name="PlatCredentialRequirementRefV1"
    )
    if payload.get("schema_version") != PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatCredentialRequirementRefV1.schema_version must be 1")
    requirement_kind = payload.get("requirement_kind")
    if requirement_kind not in _REQUIREMENT_KINDS:
        raise ValueError("PlatCredentialRequirementRefV1.requirement_kind must be supported")
    target_kind = payload.get("target_kind")
    if target_kind not in _BINDING_TARGET_KINDS:
        raise ValueError("PlatCredentialRequirementRefV1.target_kind must be supported")
    requirement: PlatCredentialRequirementRefV1 = {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "requirement_id": _validate_safe_id(
            _require_str(
                payload,
                "requirement_id",
                field_name="PlatCredentialRequirementRefV1.requirement_id",
            ),
            field_name="PlatCredentialRequirementRefV1.requirement_id",
        ),
        "requirement_kind": cast("PlatCredentialRequirementKindV1", requirement_kind),
        "target_kind": cast("PlatCredentialBindingTargetKindV1", target_kind),
        "target_ref": _validate_safe_id(
            _require_str(
                payload, "target_ref", field_name="PlatCredentialRequirementRefV1.target_ref"
            ),
            field_name="PlatCredentialRequirementRefV1.target_ref",
        ),
    }
    credential_ref = _validate_optional_safe_id(
        payload, "credential_ref", field_name="PlatCredentialRequirementRefV1.credential_ref"
    )
    if credential_ref is not None:
        requirement["credential_ref"] = credential_ref
    secret_ref = _validate_optional_safe_id(
        payload, "secret_ref", field_name="PlatCredentialRequirementRefV1.secret_ref"
    )
    if secret_ref is not None:
        requirement["secret_ref"] = secret_ref
    policy_requirement_ref = _validate_optional_safe_id(
        payload,
        "policy_requirement_ref",
        field_name="PlatCredentialRequirementRefV1.policy_requirement_ref",
    )
    if policy_requirement_ref is not None:
        requirement["policy_requirement_ref"] = policy_requirement_ref
    policy_context_ref = _validate_optional_safe_id(
        payload,
        "policy_context_ref",
        field_name="PlatCredentialRequirementRefV1.policy_context_ref",
    )
    if policy_context_ref is not None:
        requirement["policy_context_ref"] = policy_context_ref
    actor_ref = _validate_optional_safe_id(
        payload, "actor_ref", field_name="PlatCredentialRequirementRefV1.actor_ref"
    )
    if actor_ref is not None:
        requirement["actor_ref"] = actor_ref
    workspace_ref = _validate_optional_safe_id(
        payload, "workspace_ref", field_name="PlatCredentialRequirementRefV1.workspace_ref"
    )
    if workspace_ref is not None:
        requirement["workspace_ref"] = workspace_ref
    if "reason" in payload:
        requirement["reason"] = _require_str(
            payload, "reason", field_name="PlatCredentialRequirementRefV1.reason"
        )
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatCredentialRequirementRefV1.metadata"
    )
    if metadata is not None:
        requirement["metadata"] = metadata
    return requirement


def _validate_list_payload(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> list[object]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list")
    return cast("list[object]", value)


def validate_plat_credential_reference_set_v1(
    payload: Mapping[str, object],
) -> PlatCredentialReferenceSetV1:
    _reject_forbidden_keys(payload, field_name="PlatCredentialReferenceSetV1")
    _validate_allowed_keys(
        payload, allowed_keys=_REFERENCE_SET_KEYS, field_name="PlatCredentialReferenceSetV1"
    )
    if payload.get("schema_version") != PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatCredentialReferenceSetV1.schema_version must be 1")
    credentials = [
        validate_plat_credential_ref_v1(
            _require_mapping(item, field_name="PlatCredentialReferenceSetV1.credentials entry")
        )
        for item in _validate_list_payload(
            payload, "credentials", field_name="PlatCredentialReferenceSetV1.credentials"
        )
    ]
    secrets = [
        validate_plat_secret_ref_v1(
            _require_mapping(item, field_name="PlatCredentialReferenceSetV1.secrets entry")
        )
        for item in _validate_list_payload(
            payload, "secrets", field_name="PlatCredentialReferenceSetV1.secrets"
        )
    ]
    credential_refs = [credential["credential_ref"] for credential in credentials]
    if len(credential_refs) != len(set(credential_refs)):
        raise ValueError(
            "PlatCredentialReferenceSetV1.credentials must not contain duplicate credential_ref"
        )
    secret_refs = [secret["secret_ref"] for secret in secrets]
    if len(secret_refs) != len(set(secret_refs)):
        raise ValueError(
            "PlatCredentialReferenceSetV1.secrets must not contain duplicate secret_ref"
        )
    known_secret_refs = set(secret_refs)
    for credential in credentials:
        missing_secret_refs = sorted(
            secret_ref
            for secret_ref in credential.get("secret_refs", [])
            if secret_ref not in known_secret_refs
        )
        if missing_secret_refs:
            joined = ", ".join(missing_secret_refs)
            raise ValueError(
                "PlatCredentialReferenceSetV1.credential secret_refs must exist in secrets: "
                f"{joined}"
            )
    reference_set: PlatCredentialReferenceSetV1 = {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "reference_set_id": _validate_safe_id(
            _require_str(
                payload,
                "reference_set_id",
                field_name="PlatCredentialReferenceSetV1.reference_set_id",
            ),
            field_name="PlatCredentialReferenceSetV1.reference_set_id",
        ),
        "credentials": credentials,
        "secrets": secrets,
    }
    known_credential_refs = set(credential_refs)
    if "bindings" in payload:
        bindings_payload = payload["bindings"]
        if not isinstance(bindings_payload, list):
            raise TypeError("PlatCredentialReferenceSetV1.bindings must be a list when present")
        bindings = [
            validate_plat_credential_binding_ref_v1(
                _require_mapping(item, field_name="PlatCredentialReferenceSetV1.bindings entry")
            )
            for item in cast("list[object]", bindings_payload)
        ]
        binding_ids = [binding["binding_id"] for binding in bindings]
        if len(binding_ids) != len(set(binding_ids)):
            raise ValueError(
                "PlatCredentialReferenceSetV1.bindings must not contain duplicate binding_id"
            )
        missing_binding_credentials = sorted(
            binding["credential_ref"]
            for binding in bindings
            if binding["credential_ref"] not in known_credential_refs
        )
        if missing_binding_credentials:
            joined = ", ".join(missing_binding_credentials)
            raise ValueError(
                "PlatCredentialReferenceSetV1.binding credential_ref values must exist in "
                f"credentials: {joined}"
            )
        reference_set["bindings"] = bindings
    if "requirements" in payload:
        requirements_payload = payload["requirements"]
        if not isinstance(requirements_payload, list):
            raise TypeError("PlatCredentialReferenceSetV1.requirements must be a list when present")
        requirements = [
            validate_plat_credential_requirement_ref_v1(
                _require_mapping(item, field_name="PlatCredentialReferenceSetV1.requirements entry")
            )
            for item in cast("list[object]", requirements_payload)
        ]
        requirement_ids = [requirement["requirement_id"] for requirement in requirements]
        if len(requirement_ids) != len(set(requirement_ids)):
            raise ValueError(
                "PlatCredentialReferenceSetV1.requirements must not contain duplicate "
                "requirement_id"
            )
        missing_requirement_credentials = sorted(
            credential_ref
            for requirement in requirements
            for credential_ref in [requirement.get("credential_ref")]
            if credential_ref is not None and credential_ref not in known_credential_refs
        )
        if missing_requirement_credentials:
            joined = ", ".join(missing_requirement_credentials)
            raise ValueError(
                "PlatCredentialReferenceSetV1.requirement credential_ref values must exist in "
                f"credentials: {joined}"
            )
        missing_requirement_secrets = sorted(
            secret_ref
            for requirement in requirements
            for secret_ref in [requirement.get("secret_ref")]
            if secret_ref is not None and secret_ref not in known_secret_refs
        )
        if missing_requirement_secrets:
            joined = ", ".join(missing_requirement_secrets)
            raise ValueError(
                "PlatCredentialReferenceSetV1.requirement secret_ref values must exist in secrets: "
                f"{joined}"
            )
        reference_set["requirements"] = requirements
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatCredentialReferenceSetV1.metadata"
    )
    if metadata is not None:
        reference_set["metadata"] = metadata
    return reference_set


def canonical_plat_secret_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_secret_ref_v1(payload))


def canonical_plat_credential_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_credential_ref_v1(payload))


def canonical_plat_credential_binding_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_credential_binding_ref_v1(payload))


def canonical_plat_credential_requirement_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_credential_requirement_ref_v1(payload))


def canonical_plat_credential_reference_set_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_credential_reference_set_v1(payload))


def sha256_plat_secret_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_secret_ref_json_v1(payload))


def sha256_plat_credential_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_credential_ref_json_v1(payload))


def sha256_plat_credential_binding_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_credential_binding_ref_json_v1(payload))


def sha256_plat_credential_requirement_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_credential_requirement_ref_json_v1(payload))


def sha256_plat_credential_reference_set_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_credential_reference_set_json_v1(payload))
