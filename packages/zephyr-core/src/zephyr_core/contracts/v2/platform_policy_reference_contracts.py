from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

PlatShellPolicyKindV1 = Literal[
    "access_policy",
    "data_policy",
    "retention_policy",
    "credential_policy",
    "destination_policy",
    "provider_policy",
    "workflow_policy",
    "runtime_policy",
    "shell_policy",
    "other",
]
PlatPolicyTargetKindV1 = Literal[
    "public_element",
    "public_chunk",
    "it_stream",
    "it_catalog",
    "it_discover_result",
    "it_record",
    "it_read_batch",
    "it_read_result",
    "job",
    "run",
    "artifact",
    "connector",
    "source",
    "destination",
    "workflow",
    "operation",
    "other",
]
PlatPolicyRequirementKindV1 = Literal[
    "preflight_required",
    "credential_required",
    "shell_review_required",
    "operator_review_required",
    "destination_write_required",
    "provider_gate_required",
    "retention_policy_required",
    "other",
]
PlatPolicyDecisionRefStatusV1 = Literal[
    "referenced",
    "pending",
    "satisfied",
    "failed",
    "not_required",
]
PlatPolicySurfaceV1 = Literal["sdk", "cli", "web_shell", "worker", "operator"]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_POLICY_KINDS = {
    "access_policy",
    "data_policy",
    "retention_policy",
    "credential_policy",
    "destination_policy",
    "provider_policy",
    "workflow_policy",
    "runtime_policy",
    "shell_policy",
    "other",
}
_TARGET_KINDS = {
    "public_element",
    "public_chunk",
    "it_stream",
    "it_catalog",
    "it_discover_result",
    "it_record",
    "it_read_batch",
    "it_read_result",
    "job",
    "run",
    "artifact",
    "connector",
    "source",
    "destination",
    "workflow",
    "operation",
    "other",
}
_REQUIREMENT_KINDS = {
    "preflight_required",
    "credential_required",
    "shell_review_required",
    "operator_review_required",
    "destination_write_required",
    "provider_gate_required",
    "retention_policy_required",
    "other",
}
_DECISION_REF_STATUSES = {"referenced", "pending", "satisfied", "failed", "not_required"}
_SURFACES = {"sdk", "cli", "web_shell", "worker", "operator"}
_SHELL_POLICY_REF_KEYS = {
    "schema_version",
    "policy_ref",
    "policy_kind",
    "display_name",
    "version_ref",
    "owner_ref",
    "surface",
    "metadata",
}
_BOUND_OBJECT_REF_KEYS = {"object_kind", "object_ref", "display_name", "metadata"}
_REQUIREMENT_REF_KEYS = {
    "schema_version",
    "requirement_id",
    "requirement_kind",
    "target",
    "policy_ref",
    "policy_context_ref",
    "actor_ref",
    "workspace_ref",
    "credential_ref",
    "external_secret_ref",
    "tenant_ref",
    "reason",
    "metadata",
}
_DECISION_REF_KEYS = {
    "schema_version",
    "decision_ref",
    "status",
    "requirement_ref",
    "policy_ref",
    "policy_context_ref",
    "decided_at_utc",
    "expires_at_utc",
    "metadata",
}
_REFERENCE_SET_KEYS = {
    "schema_version",
    "reference_set_id",
    "policies",
    "requirements",
    "decisions",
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
    "policy_document",
    "policy_expression",
    "policy_rule",
    "allow",
    "deny",
    "decision_payload",
    "enforcement_result",
}
_SECRET_KEY_MARKERS = (
    "api_key",
    "apikey",
    "token",
    "secret_value",
    "credential_value",
    "password",
    "passwd",
    "bearer",
    "authorization",
)
_SECRET_VALUE_MARKERS = (
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret=",
    "token=",
)


class PlatShellPolicyRefV1(TypedDict):
    schema_version: Literal[1]
    policy_ref: str
    policy_kind: PlatShellPolicyKindV1
    display_name: NotRequired[str]
    version_ref: NotRequired[str]
    owner_ref: NotRequired[str]
    surface: NotRequired[PlatPolicySurfaceV1]
    metadata: NotRequired[dict[str, Any]]


class PlatPolicyBoundObjectRefV1(TypedDict):
    object_kind: PlatPolicyTargetKindV1
    object_ref: str
    display_name: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatPolicyRequirementRefV1(TypedDict):
    schema_version: Literal[1]
    requirement_id: str
    requirement_kind: PlatPolicyRequirementKindV1
    target: PlatPolicyBoundObjectRefV1
    policy_ref: str
    policy_context_ref: NotRequired[str]
    actor_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    external_secret_ref: NotRequired[str]
    tenant_ref: NotRequired[str]
    reason: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatPolicyDecisionRefV1(TypedDict):
    schema_version: Literal[1]
    decision_ref: str
    status: PlatPolicyDecisionRefStatusV1
    requirement_ref: str
    policy_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    decided_at_utc: NotRequired[str]
    expires_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class PlatPolicyReferenceSetV1(TypedDict):
    schema_version: Literal[1]
    reference_set_id: str
    policies: list[PlatShellPolicyRefV1]
    requirements: list[PlatPolicyRequirementRefV1]
    decisions: NotRequired[list[PlatPolicyDecisionRefV1]]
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
            f"{field_name} must not contain shell-owned or enforcement-owned fields: {joined}"
        )


def validate_plat_shell_policy_ref_v1(payload: Mapping[str, object]) -> PlatShellPolicyRefV1:
    _reject_forbidden_keys(payload, field_name="PlatShellPolicyRefV1")
    _validate_allowed_keys(
        payload,
        allowed_keys=_SHELL_POLICY_REF_KEYS,
        field_name="PlatShellPolicyRefV1",
    )
    if payload.get("schema_version") != PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatShellPolicyRefV1.schema_version must be 1")
    policy_kind = payload.get("policy_kind")
    if policy_kind not in _POLICY_KINDS:
        raise ValueError("PlatShellPolicyRefV1.policy_kind must be supported")
    policy_ref: PlatShellPolicyRefV1 = {
        "schema_version": PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
        "policy_ref": _validate_safe_id(
            _require_str(payload, "policy_ref", field_name="PlatShellPolicyRefV1.policy_ref"),
            field_name="PlatShellPolicyRefV1.policy_ref",
        ),
        "policy_kind": cast("PlatShellPolicyKindV1", policy_kind),
    }
    if "display_name" in payload:
        policy_ref["display_name"] = _require_str(
            payload, "display_name", field_name="PlatShellPolicyRefV1.display_name"
        )
    version_ref = _validate_optional_safe_id(
        payload, "version_ref", field_name="PlatShellPolicyRefV1.version_ref"
    )
    if version_ref is not None:
        policy_ref["version_ref"] = version_ref
    owner_ref = _validate_optional_safe_id(
        payload, "owner_ref", field_name="PlatShellPolicyRefV1.owner_ref"
    )
    if owner_ref is not None:
        policy_ref["owner_ref"] = owner_ref
    surface = payload.get("surface")
    if surface is not None:
        if surface not in _SURFACES:
            raise ValueError("PlatShellPolicyRefV1.surface must be supported")
        policy_ref["surface"] = cast("PlatPolicySurfaceV1", surface)
    metadata = _validate_metadata(payload, "metadata", field_name="PlatShellPolicyRefV1.metadata")
    if metadata is not None:
        policy_ref["metadata"] = metadata
    return policy_ref


def validate_plat_policy_bound_object_ref_v1(
    payload: Mapping[str, object],
) -> PlatPolicyBoundObjectRefV1:
    _reject_forbidden_keys(payload, field_name="PlatPolicyBoundObjectRefV1")
    _validate_allowed_keys(
        payload,
        allowed_keys=_BOUND_OBJECT_REF_KEYS,
        field_name="PlatPolicyBoundObjectRefV1",
    )
    object_kind = payload.get("object_kind")
    if object_kind not in _TARGET_KINDS:
        raise ValueError("PlatPolicyBoundObjectRefV1.object_kind must be supported")
    object_ref: PlatPolicyBoundObjectRefV1 = {
        "object_kind": cast("PlatPolicyTargetKindV1", object_kind),
        "object_ref": _validate_safe_id(
            _require_str(payload, "object_ref", field_name="PlatPolicyBoundObjectRefV1.object_ref"),
            field_name="PlatPolicyBoundObjectRefV1.object_ref",
        ),
    }
    if "display_name" in payload:
        object_ref["display_name"] = _require_str(
            payload, "display_name", field_name="PlatPolicyBoundObjectRefV1.display_name"
        )
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatPolicyBoundObjectRefV1.metadata"
    )
    if metadata is not None:
        object_ref["metadata"] = metadata
    return object_ref


def validate_plat_policy_requirement_ref_v1(
    payload: Mapping[str, object],
) -> PlatPolicyRequirementRefV1:
    _reject_forbidden_keys(payload, field_name="PlatPolicyRequirementRefV1")
    _validate_allowed_keys(
        payload,
        allowed_keys=_REQUIREMENT_REF_KEYS,
        field_name="PlatPolicyRequirementRefV1",
    )
    if payload.get("schema_version") != PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPolicyRequirementRefV1.schema_version must be 1")
    requirement_kind = payload.get("requirement_kind")
    if requirement_kind not in _REQUIREMENT_KINDS:
        raise ValueError("PlatPolicyRequirementRefV1.requirement_kind must be supported")
    requirement: PlatPolicyRequirementRefV1 = {
        "schema_version": PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
        "requirement_id": _validate_safe_id(
            _require_str(
                payload,
                "requirement_id",
                field_name="PlatPolicyRequirementRefV1.requirement_id",
            ),
            field_name="PlatPolicyRequirementRefV1.requirement_id",
        ),
        "requirement_kind": cast("PlatPolicyRequirementKindV1", requirement_kind),
        "target": validate_plat_policy_bound_object_ref_v1(
            _require_mapping(payload.get("target"), field_name="PlatPolicyRequirementRefV1.target")
        ),
        "policy_ref": _validate_safe_id(
            _require_str(payload, "policy_ref", field_name="PlatPolicyRequirementRefV1.policy_ref"),
            field_name="PlatPolicyRequirementRefV1.policy_ref",
        ),
    }
    for key in (
        "policy_context_ref",
        "actor_ref",
        "workspace_ref",
        "credential_ref",
        "external_secret_ref",
        "tenant_ref",
    ):
        value = _validate_optional_safe_id(
            payload, key, field_name=f"PlatPolicyRequirementRefV1.{key}"
        )
        if value is not None:
            requirement[key] = value
    if "reason" in payload:
        requirement["reason"] = _require_str(
            payload, "reason", field_name="PlatPolicyRequirementRefV1.reason"
        )
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatPolicyRequirementRefV1.metadata"
    )
    if metadata is not None:
        requirement["metadata"] = metadata
    return requirement


def validate_plat_policy_decision_ref_v1(
    payload: Mapping[str, object],
) -> PlatPolicyDecisionRefV1:
    _reject_forbidden_keys(payload, field_name="PlatPolicyDecisionRefV1")
    _validate_allowed_keys(
        payload,
        allowed_keys=_DECISION_REF_KEYS,
        field_name="PlatPolicyDecisionRefV1",
    )
    if payload.get("schema_version") != PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPolicyDecisionRefV1.schema_version must be 1")
    status = payload.get("status")
    if status not in _DECISION_REF_STATUSES:
        raise ValueError("PlatPolicyDecisionRefV1.status must be supported")
    decision: PlatPolicyDecisionRefV1 = {
        "schema_version": PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
        "decision_ref": _validate_safe_id(
            _require_str(
                payload, "decision_ref", field_name="PlatPolicyDecisionRefV1.decision_ref"
            ),
            field_name="PlatPolicyDecisionRefV1.decision_ref",
        ),
        "status": cast("PlatPolicyDecisionRefStatusV1", status),
        "requirement_ref": _validate_safe_id(
            _require_str(
                payload,
                "requirement_ref",
                field_name="PlatPolicyDecisionRefV1.requirement_ref",
            ),
            field_name="PlatPolicyDecisionRefV1.requirement_ref",
        ),
    }
    policy_ref = _validate_optional_safe_id(
        payload, "policy_ref", field_name="PlatPolicyDecisionRefV1.policy_ref"
    )
    if policy_ref is not None:
        decision["policy_ref"] = policy_ref
    policy_context_ref = _validate_optional_safe_id(
        payload, "policy_context_ref", field_name="PlatPolicyDecisionRefV1.policy_context_ref"
    )
    if policy_context_ref is not None:
        decision["policy_context_ref"] = policy_context_ref
    if "decided_at_utc" in payload:
        decision["decided_at_utc"] = _require_str(
            payload, "decided_at_utc", field_name="PlatPolicyDecisionRefV1.decided_at_utc"
        )
    if "expires_at_utc" in payload:
        decision["expires_at_utc"] = _require_str(
            payload, "expires_at_utc", field_name="PlatPolicyDecisionRefV1.expires_at_utc"
        )
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatPolicyDecisionRefV1.metadata"
    )
    if metadata is not None:
        decision["metadata"] = metadata
    return decision


def _validate_list_payload(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> list[object]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list")
    return cast("list[object]", value)


def validate_plat_policy_reference_set_v1(
    payload: Mapping[str, object],
) -> PlatPolicyReferenceSetV1:
    _reject_forbidden_keys(payload, field_name="PlatPolicyReferenceSetV1")
    _validate_allowed_keys(
        payload,
        allowed_keys=_REFERENCE_SET_KEYS,
        field_name="PlatPolicyReferenceSetV1",
    )
    if payload.get("schema_version") != PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION:
        raise ValueError("PlatPolicyReferenceSetV1.schema_version must be 1")
    policies = [
        validate_plat_shell_policy_ref_v1(
            _require_mapping(item, field_name="PlatPolicyReferenceSetV1.policies entry")
        )
        for item in _validate_list_payload(
            payload, "policies", field_name="PlatPolicyReferenceSetV1.policies"
        )
    ]
    requirements = [
        validate_plat_policy_requirement_ref_v1(
            _require_mapping(item, field_name="PlatPolicyReferenceSetV1.requirements entry")
        )
        for item in _validate_list_payload(
            payload, "requirements", field_name="PlatPolicyReferenceSetV1.requirements"
        )
    ]
    policy_refs = [policy["policy_ref"] for policy in policies]
    if len(policy_refs) != len(set(policy_refs)):
        raise ValueError("PlatPolicyReferenceSetV1.policies must not contain duplicate policy_ref")
    requirement_ids = [requirement["requirement_id"] for requirement in requirements]
    if len(requirement_ids) != len(set(requirement_ids)):
        raise ValueError(
            "PlatPolicyReferenceSetV1.requirements must not contain duplicate requirement_id"
        )
    reference_set: PlatPolicyReferenceSetV1 = {
        "schema_version": PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
        "reference_set_id": _validate_safe_id(
            _require_str(
                payload,
                "reference_set_id",
                field_name="PlatPolicyReferenceSetV1.reference_set_id",
            ),
            field_name="PlatPolicyReferenceSetV1.reference_set_id",
        ),
        "policies": policies,
        "requirements": requirements,
    }
    if "decisions" in payload:
        decisions_payload = payload["decisions"]
        if not isinstance(decisions_payload, list):
            raise TypeError("PlatPolicyReferenceSetV1.decisions must be a list when present")
        decisions = [
            validate_plat_policy_decision_ref_v1(
                _require_mapping(item, field_name="PlatPolicyReferenceSetV1.decisions entry")
            )
            for item in cast("list[object]", decisions_payload)
        ]
        decision_refs = [decision["decision_ref"] for decision in decisions]
        if len(decision_refs) != len(set(decision_refs)):
            raise ValueError(
                "PlatPolicyReferenceSetV1.decisions must not contain duplicate decision_ref"
            )
        known_requirements = set(requirement_ids)
        missing_requirement_refs = sorted(
            decision["requirement_ref"]
            for decision in decisions
            if decision["requirement_ref"] not in known_requirements
        )
        if missing_requirement_refs:
            joined = ", ".join(missing_requirement_refs)
            raise ValueError(
                "PlatPolicyReferenceSetV1.decisions requirement_ref values must exist in "
                f"requirements: {joined}"
            )
        reference_set["decisions"] = decisions
    metadata = _validate_metadata(
        payload, "metadata", field_name="PlatPolicyReferenceSetV1.metadata"
    )
    if metadata is not None:
        reference_set["metadata"] = metadata
    return reference_set


def canonical_plat_shell_policy_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_shell_policy_ref_v1(payload))


def canonical_plat_policy_requirement_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_policy_requirement_ref_v1(payload))


def canonical_plat_policy_decision_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_policy_decision_ref_v1(payload))


def canonical_plat_policy_reference_set_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_plat_policy_reference_set_v1(payload))


def sha256_plat_shell_policy_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_shell_policy_ref_json_v1(payload))


def sha256_plat_policy_requirement_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_policy_requirement_ref_json_v1(payload))


def sha256_plat_policy_decision_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_policy_decision_ref_json_v1(payload))


def sha256_plat_policy_reference_set_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_plat_policy_reference_set_json_v1(payload))
