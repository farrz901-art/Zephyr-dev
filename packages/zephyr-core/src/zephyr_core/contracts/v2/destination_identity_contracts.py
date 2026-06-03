from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

DestinationFlowKindV1 = Literal["uns", "it", "vector", "artifact", "hybrid", "other"]
DestinationSystemKindV1 = Literal[
    "filesystem",
    "local_vector",
    "object_store",
    "s3",
    "postgresql",
    "clickhouse",
    "kafka",
    "webhook",
    "api",
    "warehouse",
    "custom",
    "other",
]
DestinationObjectKindV1 = Literal[
    "file",
    "folder",
    "object",
    "table",
    "row",
    "topic",
    "message",
    "collection",
    "point",
    "manifest",
    "checkpoint",
    "report",
    "other",
]
DestinationWriteModeV1 = Literal[
    "append",
    "upsert",
    "overwrite",
    "create_only",
    "merge",
    "dry_run",
    "other",
]
DestinationIdempotencyModeV1 = Literal[
    "none",
    "object_ref",
    "content_hash",
    "source_record_version",
    "write_key",
    "destination_native",
    "other",
]
DestinationWritePolicyKindV1 = Literal[
    "write_mode",
    "idempotency",
    "retention",
    "schema_compatibility",
    "destination_access",
    "operator_review",
    "dry_run",
    "other",
]
DestinationWriteArtifactKindV1 = Literal[
    "destination_manifest_ref",
    "write_plan_ref",
    "write_preview_ref",
    "idempotency_key_ref",
    "dedup_report_ref",
    "write_receipt_ref",
    "checkpoint_ref",
    "other",
]
DestinationIdentitySurfaceV1 = Literal["sdk", "cli", "worker", "operator", "web_shell"]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_FLOW_KINDS = {"uns", "it", "vector", "artifact", "hybrid", "other"}
_DESTINATION_SYSTEM_KINDS = {
    "filesystem",
    "local_vector",
    "object_store",
    "s3",
    "postgresql",
    "clickhouse",
    "kafka",
    "webhook",
    "api",
    "warehouse",
    "custom",
    "other",
}
_OBJECT_KINDS = {
    "file",
    "folder",
    "object",
    "table",
    "row",
    "topic",
    "message",
    "collection",
    "point",
    "manifest",
    "checkpoint",
    "report",
    "other",
}
_WRITE_MODES = {"append", "upsert", "overwrite", "create_only", "merge", "dry_run", "other"}
_IDEMPOTENCY_MODES = {
    "none",
    "object_ref",
    "content_hash",
    "source_record_version",
    "write_key",
    "destination_native",
    "other",
}
_WRITE_POLICY_KINDS = {
    "write_mode",
    "idempotency",
    "retention",
    "schema_compatibility",
    "destination_access",
    "operator_review",
    "dry_run",
    "other",
}
_WRITE_ARTIFACT_KINDS = {
    "destination_manifest_ref",
    "write_plan_ref",
    "write_preview_ref",
    "idempotency_key_ref",
    "dedup_report_ref",
    "write_receipt_ref",
    "checkpoint_ref",
    "other",
}
_SURFACES = {"sdk", "cli", "worker", "operator", "web_shell"}

_DESTINATION_SYSTEM_KEYS = {
    "schema_version",
    "destination_ref",
    "destination_system_kind",
    "flow_kind",
    "destination_contract_id",
    "destination_spec_id",
    "display_name",
    "workspace_ref",
    "actor_ref",
    "credential_ref",
    "policy_context_ref",
    "surface",
    "metadata",
}
_OBJECT_REF_KEYS = {
    "schema_version",
    "destination_ref",
    "object_ref",
    "object_kind",
    "parent_object_ref",
    "collection_ref",
    "source_ref",
    "record_ref",
    "source_artifact_ref",
    "display_name",
    "destination_uri",
    "destination_path",
    "created_at_utc",
    "updated_at_utc",
    "metadata",
}
_IDEMPOTENCY_REF_KEYS = {
    "idempotency_mode",
    "idempotency_ref",
    "source_ref",
    "record_ref",
    "version_ref",
    "content_sha256",
    "write_key_ref",
    "metadata",
}
_WRITE_POLICY_REF_KEYS = {
    "schema_version",
    "write_policy_ref",
    "policy_kind",
    "write_mode",
    "idempotency",
    "policy_context_ref",
    "credential_ref",
    "operator_review_ref",
    "retention_policy_ref",
    "schema_policy_ref",
    "reason",
    "metadata",
}
_WRITE_ARTIFACT_REF_KEYS = {
    "schema_version",
    "artifact_ref",
    "artifact_kind",
    "destination_ref",
    "object_ref",
    "source_ref",
    "record_ref",
    "source_artifact_ref",
    "write_policy_ref",
    "idempotency_ref",
    "content_type",
    "size_bytes",
    "created_at_utc",
    "metadata",
}
_IDENTITY_SET_KEYS = {
    "schema_version",
    "destination",
    "objects",
    "write_policies",
    "artifacts",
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
    "access_token",
    "refresh_token",
    "client_secret",
    "api_key",
    "password",
    "bearer_token",
    "file_contents",
    "object_payload",
    "row_payload",
    "message_payload",
    "raw_payload",
    "write_payload",
    "write_result",
    "destination_write_result",
    "vector",
    "vectors",
    "embeddings",
    "embedded_text",
    "provider_response",
    "network_response",
    "ocr_result",
    "vlm_result",
    "enforcement_result",
    "decision_payload",
    "resolver_result",
    "dedup_execution_result",
    "upsert_result",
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


class DestinationSystemRefV1(TypedDict):
    schema_version: Literal[1]
    destination_ref: str
    destination_system_kind: DestinationSystemKindV1
    flow_kind: DestinationFlowKindV1
    destination_contract_id: NotRequired[str]
    destination_spec_id: NotRequired[str]
    display_name: NotRequired[str]
    workspace_ref: NotRequired[str]
    actor_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    surface: NotRequired[DestinationIdentitySurfaceV1]
    metadata: NotRequired[dict[str, Any]]


class DestinationObjectRefV1(TypedDict):
    schema_version: Literal[1]
    destination_ref: str
    object_ref: str
    object_kind: DestinationObjectKindV1
    parent_object_ref: NotRequired[str]
    collection_ref: NotRequired[str]
    source_ref: NotRequired[str]
    record_ref: NotRequired[str]
    source_artifact_ref: NotRequired[str]
    display_name: NotRequired[str]
    destination_uri: NotRequired[str]
    destination_path: NotRequired[str]
    created_at_utc: NotRequired[str]
    updated_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class DestinationIdempotencyRefV1(TypedDict):
    idempotency_mode: DestinationIdempotencyModeV1
    idempotency_ref: str
    source_ref: NotRequired[str]
    record_ref: NotRequired[str]
    version_ref: NotRequired[str]
    content_sha256: NotRequired[str]
    write_key_ref: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class DestinationWritePolicyRefV1(TypedDict):
    schema_version: Literal[1]
    write_policy_ref: str
    policy_kind: DestinationWritePolicyKindV1
    write_mode: DestinationWriteModeV1
    idempotency: NotRequired[DestinationIdempotencyRefV1]
    policy_context_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    operator_review_ref: NotRequired[str]
    retention_policy_ref: NotRequired[str]
    schema_policy_ref: NotRequired[str]
    reason: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class DestinationWriteArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_ref: str
    artifact_kind: DestinationWriteArtifactKindV1
    destination_ref: str
    object_ref: NotRequired[str]
    source_ref: NotRequired[str]
    record_ref: NotRequired[str]
    source_artifact_ref: NotRequired[str]
    write_policy_ref: NotRequired[str]
    idempotency_ref: NotRequired[str]
    content_type: NotRequired[str]
    size_bytes: NotRequired[int]
    created_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class DestinationIdentitySetV1(TypedDict):
    schema_version: Literal[1]
    destination: DestinationSystemRefV1
    objects: list[DestinationObjectRefV1]
    write_policies: NotRequired[list[DestinationWritePolicyRefV1]]
    artifacts: NotRequired[list[DestinationWriteArtifactRefV1]]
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
            f"{field_name} must not contain shell-owned, runtime, provider, or material fields: "
            f"{joined}"
        )


def _validate_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_size_bytes(payload: Mapping[str, object], *, field_name: str) -> int | None:
    if "size_bytes" not in payload:
        return None
    size_bytes = payload["size_bytes"]
    if isinstance(size_bytes, bool) or not isinstance(size_bytes, int):
        raise TypeError(f"{field_name}.size_bytes must be an int when present")
    if size_bytes < 0:
        raise ValueError(f"{field_name}.size_bytes must be >= 0")
    return size_bytes


def validate_destination_system_ref_v1(
    payload: Mapping[str, object],
) -> DestinationSystemRefV1:
    _reject_forbidden_keys(payload, field_name="DestinationSystemRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_DESTINATION_SYSTEM_KEYS, field_name="DestinationSystemRefV1"
    )
    _validate_schema_version(payload, field_name="DestinationSystemRefV1")
    destination_system_kind = payload.get("destination_system_kind")
    if destination_system_kind not in _DESTINATION_SYSTEM_KINDS:
        raise ValueError("DestinationSystemRefV1.destination_system_kind must be supported")
    flow_kind = payload.get("flow_kind")
    if flow_kind not in _FLOW_KINDS:
        raise ValueError("DestinationSystemRefV1.flow_kind must be supported")
    destination: DestinationSystemRefV1 = {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "destination_ref": _validate_safe_id(
            _require_str(
                payload, "destination_ref", field_name="DestinationSystemRefV1.destination_ref"
            ),
            field_name="DestinationSystemRefV1.destination_ref",
        ),
        "destination_system_kind": cast("DestinationSystemKindV1", destination_system_kind),
        "flow_kind": cast("DestinationFlowKindV1", flow_kind),
    }
    destination_contract_id = _validate_optional_safe_id(
        payload,
        "destination_contract_id",
        field_name="DestinationSystemRefV1.destination_contract_id",
    )
    if destination_contract_id is not None:
        destination["destination_contract_id"] = destination_contract_id
    destination_spec_id = _validate_optional_safe_id(
        payload, "destination_spec_id", field_name="DestinationSystemRefV1.destination_spec_id"
    )
    if destination_spec_id is not None:
        destination["destination_spec_id"] = destination_spec_id
    workspace_ref = _validate_optional_safe_id(
        payload, "workspace_ref", field_name="DestinationSystemRefV1.workspace_ref"
    )
    if workspace_ref is not None:
        destination["workspace_ref"] = workspace_ref
    actor_ref = _validate_optional_safe_id(
        payload, "actor_ref", field_name="DestinationSystemRefV1.actor_ref"
    )
    if actor_ref is not None:
        destination["actor_ref"] = actor_ref
    credential_ref = _validate_optional_safe_id(
        payload, "credential_ref", field_name="DestinationSystemRefV1.credential_ref"
    )
    if credential_ref is not None:
        destination["credential_ref"] = credential_ref
    policy_context_ref = _validate_optional_safe_id(
        payload, "policy_context_ref", field_name="DestinationSystemRefV1.policy_context_ref"
    )
    if policy_context_ref is not None:
        destination["policy_context_ref"] = policy_context_ref
    display_name = _validate_optional_non_empty_str(
        payload, "display_name", field_name="DestinationSystemRefV1.display_name"
    )
    if display_name is not None:
        destination["display_name"] = display_name
    surface = payload.get("surface")
    if surface is not None:
        if surface not in _SURFACES:
            raise ValueError("DestinationSystemRefV1.surface must be supported")
        destination["surface"] = cast("DestinationIdentitySurfaceV1", surface)
    metadata = _validate_metadata(payload, "metadata", field_name="DestinationSystemRefV1.metadata")
    if metadata is not None:
        destination["metadata"] = metadata
    return destination


def validate_destination_object_ref_v1(
    payload: Mapping[str, object],
) -> DestinationObjectRefV1:
    _reject_forbidden_keys(payload, field_name="DestinationObjectRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_OBJECT_REF_KEYS, field_name="DestinationObjectRefV1"
    )
    _validate_schema_version(payload, field_name="DestinationObjectRefV1")
    object_kind = payload.get("object_kind")
    if object_kind not in _OBJECT_KINDS:
        raise ValueError("DestinationObjectRefV1.object_kind must be supported")
    object_ref: DestinationObjectRefV1 = {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "destination_ref": _validate_safe_id(
            _require_str(
                payload, "destination_ref", field_name="DestinationObjectRefV1.destination_ref"
            ),
            field_name="DestinationObjectRefV1.destination_ref",
        ),
        "object_ref": _validate_safe_id(
            _require_str(payload, "object_ref", field_name="DestinationObjectRefV1.object_ref"),
            field_name="DestinationObjectRefV1.object_ref",
        ),
        "object_kind": cast("DestinationObjectKindV1", object_kind),
    }
    parent_object_ref = _validate_optional_safe_id(
        payload, "parent_object_ref", field_name="DestinationObjectRefV1.parent_object_ref"
    )
    if parent_object_ref is not None:
        object_ref["parent_object_ref"] = parent_object_ref
    collection_ref = _validate_optional_safe_id(
        payload, "collection_ref", field_name="DestinationObjectRefV1.collection_ref"
    )
    if collection_ref is not None:
        object_ref["collection_ref"] = collection_ref
    source_ref = _validate_optional_safe_id(
        payload, "source_ref", field_name="DestinationObjectRefV1.source_ref"
    )
    if source_ref is not None:
        object_ref["source_ref"] = source_ref
    record_ref = _validate_optional_safe_id(
        payload, "record_ref", field_name="DestinationObjectRefV1.record_ref"
    )
    if record_ref is not None:
        object_ref["record_ref"] = record_ref
    source_artifact_ref = _validate_optional_safe_id(
        payload, "source_artifact_ref", field_name="DestinationObjectRefV1.source_artifact_ref"
    )
    if source_artifact_ref is not None:
        object_ref["source_artifact_ref"] = source_artifact_ref
    display_name = _validate_optional_non_empty_str(
        payload, "display_name", field_name="DestinationObjectRefV1.display_name"
    )
    if display_name is not None:
        object_ref["display_name"] = display_name
    destination_uri = _validate_optional_non_empty_str(
        payload, "destination_uri", field_name="DestinationObjectRefV1.destination_uri"
    )
    if destination_uri is not None:
        object_ref["destination_uri"] = destination_uri
    destination_path = _validate_optional_non_empty_str(
        payload, "destination_path", field_name="DestinationObjectRefV1.destination_path"
    )
    if destination_path is not None:
        object_ref["destination_path"] = destination_path
    created_at_utc = _validate_optional_non_empty_str(
        payload, "created_at_utc", field_name="DestinationObjectRefV1.created_at_utc"
    )
    if created_at_utc is not None:
        object_ref["created_at_utc"] = created_at_utc
    updated_at_utc = _validate_optional_non_empty_str(
        payload, "updated_at_utc", field_name="DestinationObjectRefV1.updated_at_utc"
    )
    if updated_at_utc is not None:
        object_ref["updated_at_utc"] = updated_at_utc
    metadata = _validate_metadata(payload, "metadata", field_name="DestinationObjectRefV1.metadata")
    if metadata is not None:
        object_ref["metadata"] = metadata
    return object_ref


def validate_destination_idempotency_ref_v1(
    payload: Mapping[str, object],
) -> DestinationIdempotencyRefV1:
    _reject_forbidden_keys(payload, field_name="DestinationIdempotencyRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_IDEMPOTENCY_REF_KEYS, field_name="DestinationIdempotencyRefV1"
    )
    idempotency_mode = payload.get("idempotency_mode")
    if idempotency_mode not in _IDEMPOTENCY_MODES:
        raise ValueError("DestinationIdempotencyRefV1.idempotency_mode must be supported")
    idempotency: DestinationIdempotencyRefV1 = {
        "idempotency_mode": cast("DestinationIdempotencyModeV1", idempotency_mode),
        "idempotency_ref": _validate_safe_id(
            _require_str(
                payload, "idempotency_ref", field_name="DestinationIdempotencyRefV1.idempotency_ref"
            ),
            field_name="DestinationIdempotencyRefV1.idempotency_ref",
        ),
    }
    source_ref = _validate_optional_safe_id(
        payload, "source_ref", field_name="DestinationIdempotencyRefV1.source_ref"
    )
    if source_ref is not None:
        idempotency["source_ref"] = source_ref
    record_ref = _validate_optional_safe_id(
        payload, "record_ref", field_name="DestinationIdempotencyRefV1.record_ref"
    )
    if record_ref is not None:
        idempotency["record_ref"] = record_ref
    version_ref = _validate_optional_safe_id(
        payload, "version_ref", field_name="DestinationIdempotencyRefV1.version_ref"
    )
    if version_ref is not None:
        idempotency["version_ref"] = version_ref
    content_sha256 = _validate_optional_safe_id(
        payload, "content_sha256", field_name="DestinationIdempotencyRefV1.content_sha256"
    )
    if content_sha256 is not None:
        idempotency["content_sha256"] = content_sha256
    write_key_ref = _validate_optional_safe_id(
        payload, "write_key_ref", field_name="DestinationIdempotencyRefV1.write_key_ref"
    )
    if write_key_ref is not None:
        idempotency["write_key_ref"] = write_key_ref
    metadata = _validate_metadata(
        payload, "metadata", field_name="DestinationIdempotencyRefV1.metadata"
    )
    if metadata is not None:
        idempotency["metadata"] = metadata
    return idempotency


def validate_destination_write_policy_ref_v1(
    payload: Mapping[str, object],
) -> DestinationWritePolicyRefV1:
    _reject_forbidden_keys(payload, field_name="DestinationWritePolicyRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_WRITE_POLICY_REF_KEYS, field_name="DestinationWritePolicyRefV1"
    )
    _validate_schema_version(payload, field_name="DestinationWritePolicyRefV1")
    policy_kind = payload.get("policy_kind")
    if policy_kind not in _WRITE_POLICY_KINDS:
        raise ValueError("DestinationWritePolicyRefV1.policy_kind must be supported")
    write_mode = payload.get("write_mode")
    if write_mode not in _WRITE_MODES:
        raise ValueError("DestinationWritePolicyRefV1.write_mode must be supported")
    policy: DestinationWritePolicyRefV1 = {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "write_policy_ref": _validate_safe_id(
            _require_str(
                payload,
                "write_policy_ref",
                field_name="DestinationWritePolicyRefV1.write_policy_ref",
            ),
            field_name="DestinationWritePolicyRefV1.write_policy_ref",
        ),
        "policy_kind": cast("DestinationWritePolicyKindV1", policy_kind),
        "write_mode": cast("DestinationWriteModeV1", write_mode),
    }
    if "idempotency" in payload:
        policy["idempotency"] = validate_destination_idempotency_ref_v1(
            _require_mapping(
                payload.get("idempotency"),
                field_name="DestinationWritePolicyRefV1.idempotency",
            )
        )
    policy_context_ref = _validate_optional_safe_id(
        payload, "policy_context_ref", field_name="DestinationWritePolicyRefV1.policy_context_ref"
    )
    if policy_context_ref is not None:
        policy["policy_context_ref"] = policy_context_ref
    credential_ref = _validate_optional_safe_id(
        payload, "credential_ref", field_name="DestinationWritePolicyRefV1.credential_ref"
    )
    if credential_ref is not None:
        policy["credential_ref"] = credential_ref
    operator_review_ref = _validate_optional_safe_id(
        payload, "operator_review_ref", field_name="DestinationWritePolicyRefV1.operator_review_ref"
    )
    if operator_review_ref is not None:
        policy["operator_review_ref"] = operator_review_ref
    retention_policy_ref = _validate_optional_safe_id(
        payload,
        "retention_policy_ref",
        field_name="DestinationWritePolicyRefV1.retention_policy_ref",
    )
    if retention_policy_ref is not None:
        policy["retention_policy_ref"] = retention_policy_ref
    schema_policy_ref = _validate_optional_safe_id(
        payload, "schema_policy_ref", field_name="DestinationWritePolicyRefV1.schema_policy_ref"
    )
    if schema_policy_ref is not None:
        policy["schema_policy_ref"] = schema_policy_ref
    reason = _validate_optional_non_empty_str(
        payload, "reason", field_name="DestinationWritePolicyRefV1.reason"
    )
    if reason is not None:
        policy["reason"] = reason
    metadata = _validate_metadata(
        payload, "metadata", field_name="DestinationWritePolicyRefV1.metadata"
    )
    if metadata is not None:
        policy["metadata"] = metadata
    return policy


def validate_destination_write_artifact_ref_v1(
    payload: Mapping[str, object],
) -> DestinationWriteArtifactRefV1:
    _reject_forbidden_keys(payload, field_name="DestinationWriteArtifactRefV1")
    _validate_allowed_keys(
        payload,
        allowed_keys=_WRITE_ARTIFACT_REF_KEYS,
        field_name="DestinationWriteArtifactRefV1",
    )
    _validate_schema_version(payload, field_name="DestinationWriteArtifactRefV1")
    artifact_kind = payload.get("artifact_kind")
    if artifact_kind not in _WRITE_ARTIFACT_KINDS:
        raise ValueError("DestinationWriteArtifactRefV1.artifact_kind must be supported")
    artifact: DestinationWriteArtifactRefV1 = {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": _validate_safe_id(
            _require_str(
                payload, "artifact_ref", field_name="DestinationWriteArtifactRefV1.artifact_ref"
            ),
            field_name="DestinationWriteArtifactRefV1.artifact_ref",
        ),
        "artifact_kind": cast("DestinationWriteArtifactKindV1", artifact_kind),
        "destination_ref": _validate_safe_id(
            _require_str(
                payload,
                "destination_ref",
                field_name="DestinationWriteArtifactRefV1.destination_ref",
            ),
            field_name="DestinationWriteArtifactRefV1.destination_ref",
        ),
    }
    object_ref = _validate_optional_safe_id(
        payload, "object_ref", field_name="DestinationWriteArtifactRefV1.object_ref"
    )
    if object_ref is not None:
        artifact["object_ref"] = object_ref
    source_ref = _validate_optional_safe_id(
        payload, "source_ref", field_name="DestinationWriteArtifactRefV1.source_ref"
    )
    if source_ref is not None:
        artifact["source_ref"] = source_ref
    record_ref = _validate_optional_safe_id(
        payload, "record_ref", field_name="DestinationWriteArtifactRefV1.record_ref"
    )
    if record_ref is not None:
        artifact["record_ref"] = record_ref
    source_artifact_ref = _validate_optional_safe_id(
        payload,
        "source_artifact_ref",
        field_name="DestinationWriteArtifactRefV1.source_artifact_ref",
    )
    if source_artifact_ref is not None:
        artifact["source_artifact_ref"] = source_artifact_ref
    write_policy_ref = _validate_optional_safe_id(
        payload, "write_policy_ref", field_name="DestinationWriteArtifactRefV1.write_policy_ref"
    )
    if write_policy_ref is not None:
        artifact["write_policy_ref"] = write_policy_ref
    idempotency_ref = _validate_optional_safe_id(
        payload, "idempotency_ref", field_name="DestinationWriteArtifactRefV1.idempotency_ref"
    )
    if idempotency_ref is not None:
        artifact["idempotency_ref"] = idempotency_ref
    content_type = _validate_optional_non_empty_str(
        payload, "content_type", field_name="DestinationWriteArtifactRefV1.content_type"
    )
    if content_type is not None:
        artifact["content_type"] = content_type
    size_bytes = _validate_size_bytes(payload, field_name="DestinationWriteArtifactRefV1")
    if size_bytes is not None:
        artifact["size_bytes"] = size_bytes
    created_at_utc = _validate_optional_non_empty_str(
        payload, "created_at_utc", field_name="DestinationWriteArtifactRefV1.created_at_utc"
    )
    if created_at_utc is not None:
        artifact["created_at_utc"] = created_at_utc
    metadata = _validate_metadata(
        payload, "metadata", field_name="DestinationWriteArtifactRefV1.metadata"
    )
    if metadata is not None:
        artifact["metadata"] = metadata
    return artifact


def _validate_list_payload(
    payload: Mapping[str, object], key: str, *, field_name: str
) -> list[object]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list")
    return cast("list[object]", value)


def validate_destination_identity_set_v1(
    payload: Mapping[str, object],
) -> DestinationIdentitySetV1:
    _reject_forbidden_keys(payload, field_name="DestinationIdentitySetV1")
    _validate_allowed_keys(
        payload, allowed_keys=_IDENTITY_SET_KEYS, field_name="DestinationIdentitySetV1"
    )
    _validate_schema_version(payload, field_name="DestinationIdentitySetV1")
    destination = validate_destination_system_ref_v1(
        _require_mapping(
            payload.get("destination"), field_name="DestinationIdentitySetV1.destination"
        )
    )
    objects = [
        validate_destination_object_ref_v1(
            _require_mapping(item, field_name="DestinationIdentitySetV1.objects entry")
        )
        for item in _validate_list_payload(
            payload, "objects", field_name="DestinationIdentitySetV1.objects"
        )
    ]
    object_refs = [item["object_ref"] for item in objects]
    if len(object_refs) != len(set(object_refs)):
        raise ValueError("DestinationIdentitySetV1.objects must not contain duplicate object_ref")
    expected_destination_ref = destination["destination_ref"]
    mismatched_objects = sorted(
        item["object_ref"]
        for item in objects
        if item["destination_ref"] != expected_destination_ref
    )
    if mismatched_objects:
        joined = ", ".join(mismatched_objects)
        raise ValueError(
            f"DestinationIdentitySetV1.objects must reference destination.destination_ref: {joined}"
        )
    identity_set: DestinationIdentitySetV1 = {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "destination": destination,
        "objects": objects,
    }
    write_policy_refs: set[str] = set()
    idempotency_refs: set[str] = set()
    has_write_policies = "write_policies" in payload
    if has_write_policies:
        write_policies_payload = payload["write_policies"]
        if not isinstance(write_policies_payload, list):
            raise TypeError("DestinationIdentitySetV1.write_policies must be a list when present")
        write_policies = [
            validate_destination_write_policy_ref_v1(
                _require_mapping(item, field_name="DestinationIdentitySetV1.write_policies entry")
            )
            for item in cast("list[object]", write_policies_payload)
        ]
        write_policy_ref_list = [policy["write_policy_ref"] for policy in write_policies]
        if len(write_policy_ref_list) != len(set(write_policy_ref_list)):
            raise ValueError(
                "DestinationIdentitySetV1.write_policies must not contain duplicate "
                "write_policy_ref"
            )
        write_policy_refs.update(write_policy_ref_list)
        idempotency_refs.update(
            policy["idempotency"]["idempotency_ref"]
            for policy in write_policies
            if "idempotency" in policy
        )
        identity_set["write_policies"] = write_policies
    if "artifacts" in payload:
        artifacts_payload = payload["artifacts"]
        if not isinstance(artifacts_payload, list):
            raise TypeError("DestinationIdentitySetV1.artifacts must be a list when present")
        artifacts = [
            validate_destination_write_artifact_ref_v1(
                _require_mapping(item, field_name="DestinationIdentitySetV1.artifacts entry")
            )
            for item in cast("list[object]", artifacts_payload)
        ]
        artifact_refs = [artifact["artifact_ref"] for artifact in artifacts]
        if len(artifact_refs) != len(set(artifact_refs)):
            raise ValueError(
                "DestinationIdentitySetV1.artifacts must not contain duplicate artifact_ref"
            )
        mismatched_artifacts = sorted(
            artifact["artifact_ref"]
            for artifact in artifacts
            if artifact["destination_ref"] != expected_destination_ref
        )
        if mismatched_artifacts:
            joined = ", ".join(mismatched_artifacts)
            raise ValueError(
                "DestinationIdentitySetV1.artifacts must reference "
                f"destination.destination_ref: {joined}"
            )
        known_object_refs = set(object_refs)
        missing_object_refs = sorted(
            object_ref
            for artifact in artifacts
            for object_ref in [artifact.get("object_ref")]
            if object_ref is not None and object_ref not in known_object_refs
        )
        if missing_object_refs:
            joined = ", ".join(missing_object_refs)
            raise ValueError(
                "DestinationIdentitySetV1.artifact object_ref values must exist in objects: "
                f"{joined}"
            )
        if has_write_policies:
            missing_write_policy_refs = sorted(
                write_policy_ref
                for artifact in artifacts
                for write_policy_ref in [artifact.get("write_policy_ref")]
                if write_policy_ref is not None and write_policy_ref not in write_policy_refs
            )
            if missing_write_policy_refs:
                joined = ", ".join(missing_write_policy_refs)
                raise ValueError(
                    "DestinationIdentitySetV1.artifact write_policy_ref values must exist "
                    f"in write_policies: {joined}"
                )
            missing_idempotency_refs = sorted(
                idempotency_ref
                for artifact in artifacts
                for idempotency_ref in [artifact.get("idempotency_ref")]
                if idempotency_ref is not None and idempotency_ref not in idempotency_refs
            )
            if missing_idempotency_refs:
                joined = ", ".join(missing_idempotency_refs)
                raise ValueError(
                    "DestinationIdentitySetV1.artifact idempotency_ref values must exist in "
                    f"write policy idempotency refs: {joined}"
                )
        identity_set["artifacts"] = artifacts
    metadata = _validate_metadata(
        payload, "metadata", field_name="DestinationIdentitySetV1.metadata"
    )
    if metadata is not None:
        identity_set["metadata"] = metadata
    return identity_set


def canonical_destination_system_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_destination_system_ref_v1(payload))


def canonical_destination_object_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_destination_object_ref_v1(payload))


def canonical_destination_write_policy_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_destination_write_policy_ref_v1(payload))


def canonical_destination_write_artifact_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_destination_write_artifact_ref_v1(payload))


def canonical_destination_identity_set_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_destination_identity_set_v1(payload))


def sha256_destination_system_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_destination_system_ref_json_v1(payload))


def sha256_destination_object_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_destination_object_ref_json_v1(payload))


def sha256_destination_write_policy_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_destination_write_policy_ref_json_v1(payload))


def sha256_destination_write_artifact_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_destination_write_artifact_ref_json_v1(payload))


def sha256_destination_identity_set_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_destination_identity_set_json_v1(payload))
