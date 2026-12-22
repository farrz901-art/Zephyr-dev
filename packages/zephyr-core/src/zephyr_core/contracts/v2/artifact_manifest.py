from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION: Literal[1] = 1
MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION: Literal[1] = 1
MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION: Literal[1] = 1
MINIMAL_ARTIFACT_MANIFEST_KIND: Literal["minimal_artifact_manifest_v1"] = (
    "minimal_artifact_manifest_v1"
)

MinimalArtifactVisibilityV1 = Literal["public", "operator", "internal", "evidence"]
MinimalArtifactHashStatusV1 = Literal["hashed", "missing", "not_hashed"]
MinimalArtifactProfileV1 = Literal["minimal", "operator", "golden", "debug", "benchmark"]

_VISIBILITY_VALUES: set[str] = {"public", "operator", "internal", "evidence"}
_HASH_STATUS_VALUES: set[str] = {"hashed", "missing", "not_hashed"}
_PROFILE_VALUES: set[str] = {"minimal", "operator", "golden", "debug", "benchmark"}
_SECRET_KEY_MARKERS = (
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret",
    "password",
    "passwd",
    "private_key",
    "bearer",
    "authorization",
)
_SECRET_VALUE_MARKERS = (
    "sk-",
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret=",
    "token=",
    "access_token=",
    "refresh_token=",
)


class MinimalArtifactSourceRefV1(TypedDict):
    schema_version: Literal[1]
    source_uri: str | None
    source_sha256: str | None
    source_id: str | None
    source_kind: str | None
    metadata: NotRequired[dict[str, Any]]


class MinimalArtifactDescriptorV1(TypedDict):
    schema_version: Literal[1]
    artifact_id: str
    artifact_kind: str
    path: str
    relative_path: str
    media_type: str | None
    visibility: MinimalArtifactVisibilityV1
    hash_status: MinimalArtifactHashStatusV1
    sha256: str | None
    size_bytes: int | None
    created: bool
    required: bool
    producer: str
    metadata: NotRequired[dict[str, Any]]


class MinimalArtifactManifestV1(TypedDict):
    schema_version: Literal[1]
    manifest_kind: Literal["minimal_artifact_manifest_v1"]
    run_id: str
    task_id: str
    flow_kind: str | None
    profile: MinimalArtifactProfileV1
    source_ref: MinimalArtifactSourceRefV1
    artifacts: list[MinimalArtifactDescriptorV1]
    manifest_sha256: str | None
    created_at_utc: str
    metadata: NotRequired[dict[str, Any]]


def _require_str(data: Mapping[str, object], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or value == "":
        raise TypeError(f"Minimal artifact manifest field '{key}' must be a non-empty string")
    return value


def _require_optional_str(data: Mapping[str, object], key: str) -> str | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"Minimal artifact manifest field '{key}' must be a string or null")
    return value


def _require_bool(data: Mapping[str, object], key: str) -> bool:
    value = data.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Minimal artifact manifest field '{key}' must be a boolean")
    return value


def _require_optional_int(data: Mapping[str, object], key: str) -> int | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Minimal artifact manifest field '{key}' must be an integer or null")
    if value < 0:
        raise ValueError(f"Minimal artifact manifest field '{key}' must be >= 0")
    return value


def _require_optional_mapping(data: Mapping[str, object], key: str) -> dict[str, Any] | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Minimal artifact manifest field '{key}' must be an object or null")
    return dict(cast("Mapping[str, Any]", value))


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if any(marker in key_text for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, tuple):
        return any(_contains_secret_like_data(item) for item in cast("tuple[object, ...]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _require_optional_metadata(
    data: Mapping[str, object], key: str, *, field_name: str
) -> dict[str, Any] | None:
    metadata = _require_optional_mapping(data, key)
    if metadata is not None and _contains_secret_like_data(metadata):
        raise ValueError(f"{field_name} must not contain secret-like data")
    return metadata


def _validate_sha256(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    if len(value) != 64 or any(ch not in "0123456789abcdef" for ch in value):
        raise ValueError(f"{field_name} must be a lowercase sha256 hex digest")
    return value


def _appears_absolute_local_path(value: str) -> bool:
    stripped = value.strip()
    if stripped.lower().startswith("file://"):
        return True
    if stripped.startswith("/") or stripped.startswith("\\"):
        return True
    return (
        len(stripped) >= 3
        and stripped[0].isalpha()
        and stripped[1] == ":"
        and stripped[2] in {"/", "\\"}
    )


def validate_minimal_artifact_source_ref_v1(
    payload: Mapping[str, object],
) -> MinimalArtifactSourceRefV1:
    if payload.get("schema_version") != MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION:
        raise ValueError("Minimal artifact source_ref schema_version must be 1")
    source_ref: MinimalArtifactSourceRefV1 = {
        "schema_version": MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
        "source_uri": _require_optional_str(payload, "source_uri"),
        "source_sha256": _validate_sha256(
            _require_optional_str(payload, "source_sha256"),
            field_name="MinimalArtifactSourceRefV1.source_sha256",
        ),
        "source_id": _require_optional_str(payload, "source_id"),
        "source_kind": _require_optional_str(payload, "source_kind"),
    }
    metadata = _require_optional_metadata(
        payload,
        "metadata",
        field_name="MinimalArtifactSourceRefV1.metadata",
    )
    if metadata is not None:
        source_ref["metadata"] = metadata
    return source_ref


def validate_minimal_artifact_descriptor_v1(
    payload: Mapping[str, object],
) -> MinimalArtifactDescriptorV1:
    if payload.get("schema_version") != MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION:
        raise ValueError("Minimal artifact descriptor schema_version must be 1")
    visibility = payload.get("visibility")
    if visibility not in _VISIBILITY_VALUES:
        raise ValueError("Minimal artifact descriptor visibility must be supported")
    hash_status = payload.get("hash_status")
    if hash_status not in _HASH_STATUS_VALUES:
        raise ValueError("Minimal artifact descriptor hash_status must be supported")

    sha256 = _validate_sha256(
        _require_optional_str(payload, "sha256"),
        field_name="MinimalArtifactDescriptorV1.sha256",
    )
    created = _require_bool(payload, "created")
    size_bytes = _require_optional_int(payload, "size_bytes")
    if hash_status == "hashed" and sha256 is None:
        raise ValueError("Minimal artifact descriptor sha256 is required when hash_status=hashed")
    if hash_status == "missing" and (created or sha256 is not None or size_bytes is not None):
        raise ValueError("Missing minimal artifact descriptors must not carry file hash facts")
    if hash_status == "not_hashed" and sha256 is not None:
        raise ValueError("Not-hashed minimal artifact descriptors must not carry sha256")

    path = _require_str(payload, "path")
    if visibility == "public" and _appears_absolute_local_path(path):
        raise ValueError("Public minimal artifact descriptor path must not be absolute local path")

    descriptor: MinimalArtifactDescriptorV1 = {
        "schema_version": MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION,
        "artifact_id": _require_str(payload, "artifact_id"),
        "artifact_kind": _require_str(payload, "artifact_kind"),
        "path": path,
        "relative_path": _require_str(payload, "relative_path"),
        "media_type": _require_optional_str(payload, "media_type"),
        "visibility": cast("MinimalArtifactVisibilityV1", visibility),
        "hash_status": cast("MinimalArtifactHashStatusV1", hash_status),
        "sha256": sha256,
        "size_bytes": size_bytes,
        "created": created,
        "required": _require_bool(payload, "required"),
        "producer": _require_str(payload, "producer"),
    }
    metadata = _require_optional_metadata(
        payload,
        "metadata",
        field_name="MinimalArtifactDescriptorV1.metadata",
    )
    if metadata is not None:
        descriptor["metadata"] = metadata
    return descriptor


def validate_minimal_artifact_manifest_v1(
    payload: Mapping[str, object],
) -> MinimalArtifactManifestV1:
    if payload.get("schema_version") != MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION:
        raise ValueError("Minimal artifact manifest schema_version must be 1")
    if payload.get("manifest_kind") != MINIMAL_ARTIFACT_MANIFEST_KIND:
        raise ValueError("Minimal artifact manifest_kind must be minimal_artifact_manifest_v1")
    profile = payload.get("profile")
    if profile not in _PROFILE_VALUES:
        raise ValueError("Minimal artifact manifest profile must be supported")

    source_ref_obj = payload.get("source_ref")
    if not isinstance(source_ref_obj, Mapping):
        raise TypeError("Minimal artifact manifest source_ref must be an object")
    artifacts_obj = payload.get("artifacts")
    if not isinstance(artifacts_obj, list):
        raise TypeError("Minimal artifact manifest artifacts must be a list")

    artifacts: list[MinimalArtifactDescriptorV1] = []
    artifact_ids: set[str] = set()
    for artifact_obj in cast("list[object]", artifacts_obj):
        if not isinstance(artifact_obj, Mapping):
            raise TypeError("Minimal artifact manifest artifact entries must be objects")
        artifact = validate_minimal_artifact_descriptor_v1(
            cast("Mapping[str, object]", artifact_obj)
        )
        if artifact["artifact_id"] in artifact_ids:
            raise ValueError("Minimal artifact manifest artifact_id values must be unique")
        artifact_ids.add(artifact["artifact_id"])
        artifacts.append(artifact)

    manifest: MinimalArtifactManifestV1 = {
        "schema_version": MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION,
        "manifest_kind": MINIMAL_ARTIFACT_MANIFEST_KIND,
        "run_id": _require_str(payload, "run_id"),
        "task_id": _require_str(payload, "task_id"),
        "flow_kind": _require_optional_str(payload, "flow_kind"),
        "profile": cast("MinimalArtifactProfileV1", profile),
        "source_ref": validate_minimal_artifact_source_ref_v1(
            cast("Mapping[str, object]", source_ref_obj)
        ),
        "artifacts": artifacts,
        "manifest_sha256": _validate_sha256(
            _require_optional_str(payload, "manifest_sha256"),
            field_name="MinimalArtifactManifestV1.manifest_sha256",
        ),
        "created_at_utc": _require_str(payload, "created_at_utc"),
    }
    metadata = _require_optional_metadata(
        payload,
        "metadata",
        field_name="MinimalArtifactManifestV1.metadata",
    )
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def canonical_minimal_artifact_manifest_json_v1(
    manifest: Mapping[str, object],
    *,
    pretty: bool = True,
) -> str:
    separators = None if pretty else (",", ":")
    indent = 2 if pretty else None
    return (
        json.dumps(
            manifest,
            ensure_ascii=False,
            sort_keys=True,
            indent=indent,
            separators=separators,
        )
        + "\n"
    )


def compute_minimal_artifact_manifest_sha256_v1(
    manifest: MinimalArtifactManifestV1,
) -> str:
    payload = dict(manifest)
    payload["manifest_sha256"] = None
    return hashlib.sha256(
        canonical_minimal_artifact_manifest_json_v1(
            cast("Mapping[str, object]", payload),
            pretty=True,
        ).encode("utf-8")
    ).hexdigest()


__all__ = [
    "MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION",
    "MINIMAL_ARTIFACT_MANIFEST_KIND",
    "MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION",
    "MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION",
    "MinimalArtifactDescriptorV1",
    "MinimalArtifactHashStatusV1",
    "MinimalArtifactManifestV1",
    "MinimalArtifactProfileV1",
    "MinimalArtifactSourceRefV1",
    "MinimalArtifactVisibilityV1",
    "canonical_minimal_artifact_manifest_json_v1",
    "compute_minimal_artifact_manifest_sha256_v1",
    "validate_minimal_artifact_descriptor_v1",
    "validate_minimal_artifact_manifest_v1",
    "validate_minimal_artifact_source_ref_v1",
]
