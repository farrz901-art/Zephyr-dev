from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

RUN_INDEX_SCHEMA_VERSION: Literal[1] = 1
PACKAGE_INDEX_ENTRY_SCHEMA_VERSION: Literal[1] = 1
PACKAGE_VIEW_SCHEMA_VERSION: Literal[1] = 1


class PackageIndexEntryV1(TypedDict):
    schema_version: Literal[1]
    run_id: str
    package_id: str
    source_sha256: str
    manifest_sha256: str | None
    source_filename: str | None
    display_name: str
    safe_package_name: str
    flow_kind: str | None
    engine_name: str | None
    engine_backend: str | None
    profile: str | None
    strategy_identity: str | None
    status: str
    manifest_path: str
    human_view_path: str | None
    artifact_count: int
    primary_artifact_kinds: list[str]
    primary_outputs: list[str]
    created_at_utc: str | None
    metadata: NotRequired[dict[str, Any]]


class RunIndexV1(TypedDict):
    schema_version: Literal[1]
    run_id: str
    created_at_utc: str
    package_count: int
    success_count: int
    failed_count: int
    entries: list[PackageIndexEntryV1]
    package_index_path: str
    run_summary_path: str | None


class PackageViewArtifactSummaryV1(TypedDict, total=False):
    artifact_id: str
    artifact_kind: str
    role: str
    relative_path: str
    media_type: str | None
    size_bytes: int | None
    required: bool
    producer: str


class PackageViewMachineIdentityV1(TypedDict, total=False):
    package_id: str
    source_sha256: str
    manifest_sha256: str | None
    primary_artifact_id: str | None
    artifact_ids: list[str]


class PackageViewV1(TypedDict):
    schema_version: Literal[1]
    package_id: str
    display_name: str
    safe_package_name: str
    source_filename: str | None
    source_sha256: str
    flow_kind: str | None
    status: str
    manifest_path: str
    artifact_summary: list[PackageViewArtifactSummaryV1]
    primary_outputs: list[str]
    machine_identity: PackageViewMachineIdentityV1
    metadata: NotRequired[dict[str, Any]]


def _require_str(data: Mapping[str, object], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Run index field '{key}' must be a string")
    return value


def _require_optional_str(data: Mapping[str, object], key: str) -> str | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"Run index field '{key}' must be a string or null")
    return value


def _require_int(data: Mapping[str, object], key: str) -> int:
    value = data.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Run index field '{key}' must be an integer")
    return value


def _require_str_list(data: Mapping[str, object], key: str) -> list[str]:
    value = data.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Run index field '{key}' must be a list")
    items: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise TypeError(f"Run index field '{key}' entries must be strings")
        items.append(item)
    return items


def _require_optional_mapping(data: Mapping[str, object], key: str) -> dict[str, Any] | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Run index field '{key}' must be an object or null")
    return dict(cast("Mapping[str, Any]", value))


def validate_package_index_entry_v1(payload: Mapping[str, object]) -> PackageIndexEntryV1:
    schema_version = payload.get("schema_version")
    if schema_version != PACKAGE_INDEX_ENTRY_SCHEMA_VERSION:
        raise ValueError("Package index entry schema_version must be 1")
    entry: PackageIndexEntryV1 = {
        "schema_version": PACKAGE_INDEX_ENTRY_SCHEMA_VERSION,
        "run_id": _require_str(payload, "run_id"),
        "package_id": _require_str(payload, "package_id"),
        "source_sha256": _require_str(payload, "source_sha256"),
        "manifest_sha256": _require_optional_str(payload, "manifest_sha256"),
        "source_filename": _require_optional_str(payload, "source_filename"),
        "display_name": _require_str(payload, "display_name"),
        "safe_package_name": _require_str(payload, "safe_package_name"),
        "flow_kind": _require_optional_str(payload, "flow_kind"),
        "engine_name": _require_optional_str(payload, "engine_name"),
        "engine_backend": _require_optional_str(payload, "engine_backend"),
        "profile": _require_optional_str(payload, "profile"),
        "strategy_identity": _require_optional_str(payload, "strategy_identity"),
        "status": _require_str(payload, "status"),
        "manifest_path": _require_str(payload, "manifest_path"),
        "human_view_path": _require_optional_str(payload, "human_view_path"),
        "artifact_count": _require_int(payload, "artifact_count"),
        "primary_artifact_kinds": _require_str_list(payload, "primary_artifact_kinds"),
        "primary_outputs": _require_str_list(payload, "primary_outputs"),
        "created_at_utc": _require_optional_str(payload, "created_at_utc"),
    }
    metadata = _require_optional_mapping(payload, "metadata")
    if metadata is not None:
        entry["metadata"] = metadata
    return entry


def validate_run_index_v1(payload: Mapping[str, object]) -> RunIndexV1:
    schema_version = payload.get("schema_version")
    if schema_version != RUN_INDEX_SCHEMA_VERSION:
        raise ValueError("Run index schema_version must be 1")
    entries_obj = payload.get("entries")
    if not isinstance(entries_obj, list):
        raise TypeError("Run index field 'entries' must be a list")
    entries: list[PackageIndexEntryV1] = []
    for entry_obj in cast("list[object]", entries_obj):
        if not isinstance(entry_obj, Mapping):
            raise TypeError("Run index entries must be objects")
        entries.append(validate_package_index_entry_v1(cast("Mapping[str, object]", entry_obj)))
    return {
        "schema_version": RUN_INDEX_SCHEMA_VERSION,
        "run_id": _require_str(payload, "run_id"),
        "created_at_utc": _require_str(payload, "created_at_utc"),
        "package_count": _require_int(payload, "package_count"),
        "success_count": _require_int(payload, "success_count"),
        "failed_count": _require_int(payload, "failed_count"),
        "entries": entries,
        "package_index_path": _require_str(payload, "package_index_path"),
        "run_summary_path": _require_optional_str(payload, "run_summary_path"),
    }


def validate_package_view_v1(payload: Mapping[str, object]) -> PackageViewV1:
    schema_version = payload.get("schema_version")
    if schema_version != PACKAGE_VIEW_SCHEMA_VERSION:
        raise ValueError("Package view schema_version must be 1")
    artifact_summary_obj = payload.get("artifact_summary")
    if not isinstance(artifact_summary_obj, list):
        raise TypeError("Package view field 'artifact_summary' must be a list")
    machine_identity_obj = payload.get("machine_identity")
    if not isinstance(machine_identity_obj, Mapping):
        raise TypeError("Package view field 'machine_identity' must be an object")
    artifact_summary: list[PackageViewArtifactSummaryV1] = []
    for item_obj in cast("list[object]", artifact_summary_obj):
        if not isinstance(item_obj, Mapping):
            raise TypeError("Package view artifact summaries must be objects")
        item = cast("Mapping[str, object]", item_obj)
        summary: PackageViewArtifactSummaryV1 = {}
        artifact_id = item.get("artifact_id")
        if artifact_id is not None:
            if not isinstance(artifact_id, str):
                raise TypeError("Package view artifact_summary.artifact_id must be a string")
            summary["artifact_id"] = artifact_id
        artifact_kind = item.get("artifact_kind")
        if artifact_kind is not None:
            if not isinstance(artifact_kind, str):
                raise TypeError("Package view artifact_summary.artifact_kind must be a string")
            summary["artifact_kind"] = artifact_kind
        role = item.get("role")
        if role is not None:
            if not isinstance(role, str):
                raise TypeError("Package view artifact_summary.role must be a string")
            summary["role"] = role
        relative_path = item.get("relative_path")
        if relative_path is not None:
            if not isinstance(relative_path, str):
                raise TypeError("Package view artifact_summary.relative_path must be a string")
            summary["relative_path"] = relative_path
        media_type = item.get("media_type")
        if media_type is not None and not isinstance(media_type, str):
            raise TypeError("Package view artifact_summary.media_type must be a string or null")
        if media_type is not None:
            summary["media_type"] = media_type
        size_bytes = item.get("size_bytes")
        if size_bytes is not None:
            if not isinstance(size_bytes, int) or isinstance(size_bytes, bool):
                raise TypeError(
                    "Package view artifact_summary.size_bytes must be an integer or null"
                )
            summary["size_bytes"] = size_bytes
        required = item.get("required")
        if required is not None:
            if not isinstance(required, bool):
                raise TypeError("Package view artifact_summary.required must be a boolean")
            summary["required"] = required
        producer = item.get("producer")
        if producer is not None:
            if not isinstance(producer, str):
                raise TypeError("Package view artifact_summary.producer must be a string")
            summary["producer"] = producer
        artifact_summary.append(summary)
    machine_identity = cast(
        "PackageViewMachineIdentityV1",
        dict(cast("Mapping[str, object]", machine_identity_obj)),
    )
    view: PackageViewV1 = {
        "schema_version": PACKAGE_VIEW_SCHEMA_VERSION,
        "package_id": _require_str(payload, "package_id"),
        "display_name": _require_str(payload, "display_name"),
        "safe_package_name": _require_str(payload, "safe_package_name"),
        "source_filename": _require_optional_str(payload, "source_filename"),
        "source_sha256": _require_str(payload, "source_sha256"),
        "flow_kind": _require_optional_str(payload, "flow_kind"),
        "status": _require_str(payload, "status"),
        "manifest_path": _require_str(payload, "manifest_path"),
        "artifact_summary": artifact_summary,
        "primary_outputs": _require_str_list(payload, "primary_outputs"),
        "machine_identity": machine_identity,
    }
    metadata = _require_optional_mapping(payload, "metadata")
    if metadata is not None:
        view["metadata"] = metadata
    return view
