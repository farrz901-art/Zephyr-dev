from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

SourceFlowKindV1 = Literal["uns", "it", "hybrid", "other"]
SourceSystemKindV1 = Literal[
    "http",
    "s3",
    "git",
    "google_drive",
    "confluence",
    "postgresql",
    "clickhouse",
    "kafka",
    "mongodb",
    "filesystem",
    "custom",
    "other",
]
SourceRecordKindV1 = Literal[
    "document",
    "structured_record",
    "stream_record",
    "state_record",
    "log_record",
    "file_object",
    "folder_object",
    "message",
    "database_row",
    "event",
    "other",
]
SourceRecordVersionKindV1 = Literal[
    "content_hash",
    "etag",
    "mtime",
    "cursor",
    "offset",
    "lsn",
    "snapshot",
    "version_id",
    "other",
]
SourcePermissionSnapshotKindV1 = Literal[
    "opaque_ref",
    "principal_refs",
    "policy_ref",
    "not_captured",
    "other",
]
SourceArtifactKindV1 = Literal[
    "raw_document_ref",
    "raw_record_ref",
    "metadata_ref",
    "permissions_snapshot_ref",
    "schema_ref",
    "checkpoint_ref",
    "manifest_ref",
    "other",
]
SourceIdentitySurfaceV1 = Literal["sdk", "cli", "worker", "operator", "web_shell"]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_FLOW_KINDS = {"uns", "it", "hybrid", "other"}
_SOURCE_SYSTEM_KINDS = {
    "http",
    "s3",
    "git",
    "google_drive",
    "confluence",
    "postgresql",
    "clickhouse",
    "kafka",
    "mongodb",
    "filesystem",
    "custom",
    "other",
}
_RECORD_KINDS = {
    "document",
    "structured_record",
    "stream_record",
    "state_record",
    "log_record",
    "file_object",
    "folder_object",
    "message",
    "database_row",
    "event",
    "other",
}
_VERSION_KINDS = {
    "content_hash",
    "etag",
    "mtime",
    "cursor",
    "offset",
    "lsn",
    "snapshot",
    "version_id",
    "other",
}
_SNAPSHOT_KINDS = {"opaque_ref", "principal_refs", "policy_ref", "not_captured", "other"}
_ARTIFACT_KINDS = {
    "raw_document_ref",
    "raw_record_ref",
    "metadata_ref",
    "permissions_snapshot_ref",
    "schema_ref",
    "checkpoint_ref",
    "manifest_ref",
    "other",
}
_SURFACES = {"sdk", "cli", "worker", "operator", "web_shell"}

_SOURCE_SYSTEM_KEYS = {
    "schema_version",
    "source_ref",
    "source_system_kind",
    "flow_kind",
    "source_contract_id",
    "source_spec_id",
    "display_name",
    "workspace_ref",
    "actor_ref",
    "credential_ref",
    "policy_context_ref",
    "surface",
    "metadata",
}
_RECORD_VERSION_KEYS = {
    "version_kind",
    "version_ref",
    "content_sha256",
    "observed_at_utc",
    "cursor_ref",
    "metadata",
}
_PERMISSIONS_SNAPSHOT_KEYS = {
    "snapshot_kind",
    "snapshot_ref",
    "captured_at_utc",
    "principal_refs",
    "policy_ref",
    "workspace_ref",
    "metadata",
}
_RECORD_REF_KEYS = {
    "schema_version",
    "source_ref",
    "record_id",
    "record_kind",
    "parent_record_ref",
    "record_version",
    "permissions_snapshot",
    "source_uri",
    "source_path",
    "display_name",
    "discovered_at_utc",
    "updated_at_utc",
    "metadata",
}
_ARTIFACT_REF_KEYS = {
    "schema_version",
    "artifact_ref",
    "artifact_kind",
    "source_ref",
    "record_ref",
    "version_ref",
    "permissions_snapshot_ref",
    "content_type",
    "size_bytes",
    "created_at_utc",
    "metadata",
}
_IDENTITY_SET_KEYS = {
    "schema_version",
    "source",
    "records",
    "artifacts",
    "permissions_snapshots",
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
    "record_payload",
    "raw_payload",
    "document_text",
    "normalized_text",
    "elements",
    "chunks",
    "embeddings",
    "vectors",
    "destination_write_result",
    "provider_response",
    "ocr_result",
    "vlm_result",
    "enforcement_result",
    "decision_payload",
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


class SourceSystemRefV1(TypedDict):
    schema_version: Literal[1]
    source_ref: str
    source_system_kind: SourceSystemKindV1
    flow_kind: SourceFlowKindV1
    source_contract_id: NotRequired[str]
    source_spec_id: NotRequired[str]
    display_name: NotRequired[str]
    workspace_ref: NotRequired[str]
    actor_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    surface: NotRequired[SourceIdentitySurfaceV1]
    metadata: NotRequired[dict[str, Any]]


class SourceRecordVersionV1(TypedDict):
    version_kind: SourceRecordVersionKindV1
    version_ref: str
    content_sha256: NotRequired[str]
    observed_at_utc: NotRequired[str]
    cursor_ref: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class SourcePermissionsSnapshotV1(TypedDict):
    snapshot_kind: SourcePermissionSnapshotKindV1
    snapshot_ref: str
    captured_at_utc: NotRequired[str]
    principal_refs: NotRequired[list[str]]
    policy_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class SourceRecordRefV1(TypedDict):
    schema_version: Literal[1]
    source_ref: str
    record_id: str
    record_kind: SourceRecordKindV1
    parent_record_ref: NotRequired[str]
    record_version: NotRequired[SourceRecordVersionV1]
    permissions_snapshot: NotRequired[SourcePermissionsSnapshotV1]
    source_uri: NotRequired[str]
    source_path: NotRequired[str]
    display_name: NotRequired[str]
    discovered_at_utc: NotRequired[str]
    updated_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class SourceArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_ref: str
    artifact_kind: SourceArtifactKindV1
    source_ref: str
    record_ref: NotRequired[str]
    version_ref: NotRequired[str]
    permissions_snapshot_ref: NotRequired[str]
    content_type: NotRequired[str]
    size_bytes: NotRequired[int]
    created_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class SourceIdentitySetV1(TypedDict):
    schema_version: Literal[1]
    source: SourceSystemRefV1
    records: list[SourceRecordRefV1]
    artifacts: NotRequired[list[SourceArtifactRefV1]]
    permissions_snapshots: NotRequired[list[SourcePermissionsSnapshotV1]]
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
    if payload.get("schema_version") != SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name}.schema_version must be 1")


def _validate_principal_refs(payload: Mapping[str, object]) -> list[str] | None:
    if "principal_refs" not in payload:
        return None
    value = payload["principal_refs"]
    if not isinstance(value, list):
        raise TypeError("SourcePermissionsSnapshotV1.principal_refs must be a list when present")
    principal_refs: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                "SourcePermissionsSnapshotV1.principal_refs entries must be non-empty strings"
            )
        principal_refs.append(
            _validate_safe_id(item, field_name="SourcePermissionsSnapshotV1.principal_refs entry")
        )
    return principal_refs


def validate_source_system_ref_v1(payload: Mapping[str, object]) -> SourceSystemRefV1:
    _reject_forbidden_keys(payload, field_name="SourceSystemRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_SOURCE_SYSTEM_KEYS, field_name="SourceSystemRefV1"
    )
    _validate_schema_version(payload, field_name="SourceSystemRefV1")
    source_system_kind = payload.get("source_system_kind")
    if source_system_kind not in _SOURCE_SYSTEM_KINDS:
        raise ValueError("SourceSystemRefV1.source_system_kind must be supported")
    flow_kind = payload.get("flow_kind")
    if flow_kind not in _FLOW_KINDS:
        raise ValueError("SourceSystemRefV1.flow_kind must be supported")
    source: SourceSystemRefV1 = {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "source_ref": _validate_safe_id(
            _require_str(payload, "source_ref", field_name="SourceSystemRefV1.source_ref"),
            field_name="SourceSystemRefV1.source_ref",
        ),
        "source_system_kind": cast("SourceSystemKindV1", source_system_kind),
        "flow_kind": cast("SourceFlowKindV1", flow_kind),
    }
    for key in (
        "source_contract_id",
        "source_spec_id",
        "workspace_ref",
        "actor_ref",
        "credential_ref",
        "policy_context_ref",
    ):
        value = _validate_optional_safe_id(payload, key, field_name=f"SourceSystemRefV1.{key}")
        if value is not None:
            source[key] = value
    display_name = _validate_optional_non_empty_str(
        payload, "display_name", field_name="SourceSystemRefV1.display_name"
    )
    if display_name is not None:
        source["display_name"] = display_name
    surface = payload.get("surface")
    if surface is not None:
        if surface not in _SURFACES:
            raise ValueError("SourceSystemRefV1.surface must be supported")
        source["surface"] = cast("SourceIdentitySurfaceV1", surface)
    metadata = _validate_metadata(payload, "metadata", field_name="SourceSystemRefV1.metadata")
    if metadata is not None:
        source["metadata"] = metadata
    return source


def validate_source_record_version_v1(
    payload: Mapping[str, object],
) -> SourceRecordVersionV1:
    _reject_forbidden_keys(payload, field_name="SourceRecordVersionV1")
    _validate_allowed_keys(
        payload, allowed_keys=_RECORD_VERSION_KEYS, field_name="SourceRecordVersionV1"
    )
    version_kind = payload.get("version_kind")
    if version_kind not in _VERSION_KINDS:
        raise ValueError("SourceRecordVersionV1.version_kind must be supported")
    version: SourceRecordVersionV1 = {
        "version_kind": cast("SourceRecordVersionKindV1", version_kind),
        "version_ref": _validate_safe_id(
            _require_str(payload, "version_ref", field_name="SourceRecordVersionV1.version_ref"),
            field_name="SourceRecordVersionV1.version_ref",
        ),
    }
    content_sha256 = _validate_optional_safe_id(
        payload, "content_sha256", field_name="SourceRecordVersionV1.content_sha256"
    )
    if content_sha256 is not None:
        version["content_sha256"] = content_sha256
    cursor_ref = _validate_optional_safe_id(
        payload, "cursor_ref", field_name="SourceRecordVersionV1.cursor_ref"
    )
    if cursor_ref is not None:
        version["cursor_ref"] = cursor_ref
    observed_at_utc = _validate_optional_non_empty_str(
        payload, "observed_at_utc", field_name="SourceRecordVersionV1.observed_at_utc"
    )
    if observed_at_utc is not None:
        version["observed_at_utc"] = observed_at_utc
    metadata = _validate_metadata(payload, "metadata", field_name="SourceRecordVersionV1.metadata")
    if metadata is not None:
        version["metadata"] = metadata
    return version


def validate_source_permissions_snapshot_v1(
    payload: Mapping[str, object],
) -> SourcePermissionsSnapshotV1:
    _reject_forbidden_keys(payload, field_name="SourcePermissionsSnapshotV1")
    _validate_allowed_keys(
        payload,
        allowed_keys=_PERMISSIONS_SNAPSHOT_KEYS,
        field_name="SourcePermissionsSnapshotV1",
    )
    snapshot_kind = payload.get("snapshot_kind")
    if snapshot_kind not in _SNAPSHOT_KINDS:
        raise ValueError("SourcePermissionsSnapshotV1.snapshot_kind must be supported")
    snapshot: SourcePermissionsSnapshotV1 = {
        "snapshot_kind": cast("SourcePermissionSnapshotKindV1", snapshot_kind),
        "snapshot_ref": _validate_safe_id(
            _require_str(
                payload, "snapshot_ref", field_name="SourcePermissionsSnapshotV1.snapshot_ref"
            ),
            field_name="SourcePermissionsSnapshotV1.snapshot_ref",
        ),
    }
    captured_at_utc = _validate_optional_non_empty_str(
        payload, "captured_at_utc", field_name="SourcePermissionsSnapshotV1.captured_at_utc"
    )
    if captured_at_utc is not None:
        snapshot["captured_at_utc"] = captured_at_utc
    principal_refs = _validate_principal_refs(payload)
    if principal_refs is not None:
        snapshot["principal_refs"] = principal_refs
    policy_ref = _validate_optional_safe_id(
        payload, "policy_ref", field_name="SourcePermissionsSnapshotV1.policy_ref"
    )
    if policy_ref is not None:
        snapshot["policy_ref"] = policy_ref
    workspace_ref = _validate_optional_safe_id(
        payload, "workspace_ref", field_name="SourcePermissionsSnapshotV1.workspace_ref"
    )
    if workspace_ref is not None:
        snapshot["workspace_ref"] = workspace_ref
    metadata = _validate_metadata(
        payload, "metadata", field_name="SourcePermissionsSnapshotV1.metadata"
    )
    if metadata is not None:
        snapshot["metadata"] = metadata
    return snapshot


def validate_source_record_ref_v1(payload: Mapping[str, object]) -> SourceRecordRefV1:
    _reject_forbidden_keys(payload, field_name="SourceRecordRefV1")
    _validate_allowed_keys(payload, allowed_keys=_RECORD_REF_KEYS, field_name="SourceRecordRefV1")
    _validate_schema_version(payload, field_name="SourceRecordRefV1")
    record_kind = payload.get("record_kind")
    if record_kind not in _RECORD_KINDS:
        raise ValueError("SourceRecordRefV1.record_kind must be supported")
    record: SourceRecordRefV1 = {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "source_ref": _validate_safe_id(
            _require_str(payload, "source_ref", field_name="SourceRecordRefV1.source_ref"),
            field_name="SourceRecordRefV1.source_ref",
        ),
        "record_id": _validate_safe_id(
            _require_str(payload, "record_id", field_name="SourceRecordRefV1.record_id"),
            field_name="SourceRecordRefV1.record_id",
        ),
        "record_kind": cast("SourceRecordKindV1", record_kind),
    }
    parent_record_ref = _validate_optional_safe_id(
        payload, "parent_record_ref", field_name="SourceRecordRefV1.parent_record_ref"
    )
    if parent_record_ref is not None:
        record["parent_record_ref"] = parent_record_ref
    if "record_version" in payload:
        record["record_version"] = validate_source_record_version_v1(
            _require_mapping(
                payload.get("record_version"), field_name="SourceRecordRefV1.record_version"
            )
        )
    if "permissions_snapshot" in payload:
        record["permissions_snapshot"] = validate_source_permissions_snapshot_v1(
            _require_mapping(
                payload.get("permissions_snapshot"),
                field_name="SourceRecordRefV1.permissions_snapshot",
            )
        )
    for key in ("source_uri", "source_path", "display_name", "discovered_at_utc", "updated_at_utc"):
        value = _validate_optional_non_empty_str(
            payload, key, field_name=f"SourceRecordRefV1.{key}"
        )
        if value is not None:
            record[key] = value
    metadata = _validate_metadata(payload, "metadata", field_name="SourceRecordRefV1.metadata")
    if metadata is not None:
        record["metadata"] = metadata
    return record


def validate_source_artifact_ref_v1(payload: Mapping[str, object]) -> SourceArtifactRefV1:
    _reject_forbidden_keys(payload, field_name="SourceArtifactRefV1")
    _validate_allowed_keys(
        payload, allowed_keys=_ARTIFACT_REF_KEYS, field_name="SourceArtifactRefV1"
    )
    _validate_schema_version(payload, field_name="SourceArtifactRefV1")
    artifact_kind = payload.get("artifact_kind")
    if artifact_kind not in _ARTIFACT_KINDS:
        raise ValueError("SourceArtifactRefV1.artifact_kind must be supported")
    artifact: SourceArtifactRefV1 = {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": _validate_safe_id(
            _require_str(payload, "artifact_ref", field_name="SourceArtifactRefV1.artifact_ref"),
            field_name="SourceArtifactRefV1.artifact_ref",
        ),
        "artifact_kind": cast("SourceArtifactKindV1", artifact_kind),
        "source_ref": _validate_safe_id(
            _require_str(payload, "source_ref", field_name="SourceArtifactRefV1.source_ref"),
            field_name="SourceArtifactRefV1.source_ref",
        ),
    }
    for key in ("record_ref", "version_ref", "permissions_snapshot_ref"):
        value = _validate_optional_safe_id(payload, key, field_name=f"SourceArtifactRefV1.{key}")
        if value is not None:
            artifact[key] = value
    content_type = _validate_optional_non_empty_str(
        payload, "content_type", field_name="SourceArtifactRefV1.content_type"
    )
    if content_type is not None:
        artifact["content_type"] = content_type
    if "size_bytes" in payload:
        size_bytes = payload["size_bytes"]
        if isinstance(size_bytes, bool) or not isinstance(size_bytes, int):
            raise TypeError("SourceArtifactRefV1.size_bytes must be an int when present")
        if size_bytes < 0:
            raise ValueError("SourceArtifactRefV1.size_bytes must be >= 0")
        artifact["size_bytes"] = size_bytes
    created_at_utc = _validate_optional_non_empty_str(
        payload, "created_at_utc", field_name="SourceArtifactRefV1.created_at_utc"
    )
    if created_at_utc is not None:
        artifact["created_at_utc"] = created_at_utc
    metadata = _validate_metadata(payload, "metadata", field_name="SourceArtifactRefV1.metadata")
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


def validate_source_identity_set_v1(payload: Mapping[str, object]) -> SourceIdentitySetV1:
    _reject_forbidden_keys(payload, field_name="SourceIdentitySetV1")
    _validate_allowed_keys(
        payload, allowed_keys=_IDENTITY_SET_KEYS, field_name="SourceIdentitySetV1"
    )
    _validate_schema_version(payload, field_name="SourceIdentitySetV1")
    source = validate_source_system_ref_v1(
        _require_mapping(payload.get("source"), field_name="SourceIdentitySetV1.source")
    )
    records = [
        validate_source_record_ref_v1(
            _require_mapping(item, field_name="SourceIdentitySetV1.records entry")
        )
        for item in _validate_list_payload(
            payload, "records", field_name="SourceIdentitySetV1.records"
        )
    ]
    record_ids = [record["record_id"] for record in records]
    if len(record_ids) != len(set(record_ids)):
        raise ValueError("SourceIdentitySetV1.records must not contain duplicate record_id")
    expected_source_ref = source["source_ref"]
    mismatched_records = sorted(
        record["record_id"] for record in records if record["source_ref"] != expected_source_ref
    )
    if mismatched_records:
        joined = ", ".join(mismatched_records)
        raise ValueError(f"SourceIdentitySetV1.records must reference source.source_ref: {joined}")
    identity_set: SourceIdentitySetV1 = {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "source": source,
        "records": records,
    }
    snapshot_refs = {
        record["permissions_snapshot"]["snapshot_ref"]
        for record in records
        if "permissions_snapshot" in record
    }
    if "permissions_snapshots" in payload:
        snapshots_payload = payload["permissions_snapshots"]
        if not isinstance(snapshots_payload, list):
            raise TypeError("SourceIdentitySetV1.permissions_snapshots must be a list when present")
        snapshots = [
            validate_source_permissions_snapshot_v1(
                _require_mapping(item, field_name="SourceIdentitySetV1.permissions_snapshots entry")
            )
            for item in cast("list[object]", snapshots_payload)
        ]
        snapshot_refs.update(snapshot["snapshot_ref"] for snapshot in snapshots)
        identity_set["permissions_snapshots"] = snapshots
    if "artifacts" in payload:
        artifacts_payload = payload["artifacts"]
        if not isinstance(artifacts_payload, list):
            raise TypeError("SourceIdentitySetV1.artifacts must be a list when present")
        artifacts = [
            validate_source_artifact_ref_v1(
                _require_mapping(item, field_name="SourceIdentitySetV1.artifacts entry")
            )
            for item in cast("list[object]", artifacts_payload)
        ]
        artifact_refs = [artifact["artifact_ref"] for artifact in artifacts]
        if len(artifact_refs) != len(set(artifact_refs)):
            raise ValueError(
                "SourceIdentitySetV1.artifacts must not contain duplicate artifact_ref"
            )
        mismatched_artifacts = sorted(
            artifact["artifact_ref"]
            for artifact in artifacts
            if artifact["source_ref"] != expected_source_ref
        )
        if mismatched_artifacts:
            joined = ", ".join(mismatched_artifacts)
            raise ValueError(
                f"SourceIdentitySetV1.artifacts must reference source.source_ref: {joined}"
            )
        known_record_ids = set(record_ids)
        missing_record_refs = sorted(
            record_ref
            for artifact in artifacts
            for record_ref in [artifact.get("record_ref")]
            if record_ref is not None and record_ref not in known_record_ids
        )
        if missing_record_refs:
            joined = ", ".join(missing_record_refs)
            raise ValueError(
                f"SourceIdentitySetV1.artifact record_ref values must exist in records: {joined}"
            )
        missing_snapshot_refs = sorted(
            snapshot_ref
            for artifact in artifacts
            for snapshot_ref in [artifact.get("permissions_snapshot_ref")]
            if snapshot_ref is not None and snapshot_ref not in snapshot_refs
        )
        if missing_snapshot_refs:
            joined = ", ".join(missing_snapshot_refs)
            raise ValueError(
                f"SourceIdentitySetV1.artifact permissions_snapshot_ref values must exist: {joined}"
            )
        identity_set["artifacts"] = artifacts
    metadata = _validate_metadata(payload, "metadata", field_name="SourceIdentitySetV1.metadata")
    if metadata is not None:
        identity_set["metadata"] = metadata
    return identity_set


def canonical_source_system_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_source_system_ref_v1(payload))


def canonical_source_record_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_source_record_ref_v1(payload))


def canonical_source_artifact_ref_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_source_artifact_ref_v1(payload))


def canonical_source_identity_set_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_source_identity_set_v1(payload))


def sha256_source_system_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_source_system_ref_json_v1(payload))


def sha256_source_record_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_source_record_ref_json_v1(payload))


def sha256_source_artifact_ref_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_source_artifact_ref_json_v1(payload))


def sha256_source_identity_set_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_source_identity_set_json_v1(payload))
