from __future__ import annotations

import hashlib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final, Literal, NotRequired, TypedDict, cast
from urllib.parse import urlparse

from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
    LocalFileArtifactV1,
    canonical_file_partition_json_v1,
    sha256_file_partition_text_v1,
    validate_local_file_artifact_v1,
)

LOCAL_SOURCE_ACQUISITION_SCHEMA_VERSION: Final = 1
LOCAL_SOURCE_ACQUISITION_PRODUCER: Final = "uns_stream.local_source_acquisition"

LocalSourceExcludedReasonV1 = Literal[
    "unsupported_extension",
    "hidden_file_excluded",
    "symlink_excluded",
    "directory_skipped",
]

_ALLOWED_EXTENSIONS: Final = {
    ".txt": "text/plain",
    ".md": "text/markdown",
    ".markdown": "text/markdown",
}
_SECRET_KEY_MARKERS: Final = (
    "api_key",
    "apikey",
    "token",
    "secret",
    "password",
    "passwd",
    "auth",
    "credential",
)
_SECRET_VALUE_MARKERS: Final = ("sk-", "bearer ", "authorization")
_FORBIDDEN_SCHEMES: Final = frozenset(
    {
        "http",
        "https",
        "s3",
        "gs",
        "gdrive",
        "confluence",
        "git",
        "ssh",
        "ftp",
        "ftps",
    }
)


class LocalSourceExcludedPathV1(TypedDict):
    path: str
    reason: LocalSourceExcludedReasonV1


class LocalFolderAcquisitionResultV1(TypedDict):
    schema_version: Literal[1]
    source_kind: Literal["local_folder"]
    root_identity_sha256: str
    root_path: str
    artifacts: list[LocalFileArtifactV1]
    excluded: list[LocalSourceExcludedPathV1]
    traversal_policy: dict[str, object]
    metadata: NotRequired[dict[str, Any]]


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast(Mapping[object, object], value).items():
            key_text = str(key).lower()
            if any(marker in key_text for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast(list[object], value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_KEY_MARKERS + _SECRET_VALUE_MARKERS)
    return False


def _safe_metadata(metadata: Mapping[str, Any] | None) -> dict[str, Any]:
    if metadata is None:
        return {}
    normalized = dict(metadata)
    if _contains_secret_like_data(normalized):
        raise ValueError("UNS local source metadata must not contain secret-like data")
    return normalized


def _path_string_has_traversal(path: str) -> bool:
    return any(part == ".." for part in path.replace("\\", "/").split("/"))


def _validate_no_scheme_or_traversal(path: str | Path) -> None:
    path_value = str(path)
    parsed = urlparse(path_value)
    windows_drive_path = (
        len(path_value) >= 3 and path_value[1] == ":" and path_value[2] in {"\\", "/"}
    )
    if parsed.scheme and not windows_drive_path:
        if parsed.scheme.lower() in _FORBIDDEN_SCHEMES:
            raise ValueError("UNS local source acquisition is credential-free local-only")
        raise ValueError("UNS local source acquisition path must not use a URL scheme")
    if _path_string_has_traversal(path_value):
        raise ValueError("UNS local source acquisition path traversal is not allowed")


def _resolve_existing_path(path: str | Path) -> Path:
    _validate_no_scheme_or_traversal(path)
    candidate = Path(path)
    if not candidate.exists():
        raise ValueError("UNS local source acquisition path does not exist")
    return candidate.resolve()


def _relative_posix_path(path: Path, *, root: Path) -> str:
    try:
        relative = path.relative_to(root)
    except ValueError as exc:
        raise ValueError("UNS local source acquisition cannot escape source root") from exc
    return relative.as_posix()


def _path_identity_sha256(*, relative_posix_path: str, source_root_identity: str) -> str:
    material = {
        "relative_posix_path": relative_posix_path,
        "source_root_identity": source_root_identity,
    }
    return sha256_file_partition_text_v1(canonical_file_partition_json_v1(material))


def _source_id_for_file(
    *,
    relative_posix_path: str,
    content_sha256: str,
    source_root_identity: str,
) -> str:
    material = {
        "content_sha256": content_sha256,
        "relative_posix_path": relative_posix_path,
        "source_kind": "local_file",
        "source_root_identity": source_root_identity,
    }
    return (
        "local_src_"
        + sha256_file_partition_text_v1(canonical_file_partition_json_v1(material))[:40]
    )


def _file_artifact_id(
    *,
    source_id: str,
    relative_posix_path: str,
    content_sha256: str,
    size_bytes: int,
) -> str:
    material = {
        "content_sha256": content_sha256,
        "relative_posix_path": relative_posix_path,
        "size_bytes": size_bytes,
        "source_id": source_id,
    }
    return "local_file_artifact_v1_" + sha256_file_partition_text_v1(
        canonical_file_partition_json_v1(material)
    )


def _validate_file_size(path: Path, *, max_bytes: int) -> int:
    size_bytes = path.stat().st_size
    if size_bytes <= 0:
        raise ValueError("UNS local source acquisition rejects zero-byte files")
    if size_bytes > max_bytes:
        raise ValueError(f"UNS local source acquisition file exceeds max_bytes={max_bytes}")
    return size_bytes


def _validate_text_bytes(path: Path, *, encoding: str) -> bytes:
    raw_bytes = path.read_bytes()
    if b"\x00" in raw_bytes:
        raise ValueError("UNS local source acquisition rejects binary-looking content")
    try:
        raw_bytes.decode(encoding)
    except UnicodeDecodeError as exc:
        raise ValueError("UNS local source acquisition requires valid UTF-8 text") from exc
    return raw_bytes


def _validate_extension(path: Path) -> str:
    extension = path.suffix.lower()
    if extension not in _ALLOWED_EXTENSIONS:
        raise ValueError("UNS local source acquisition supports only .txt, .md, and .markdown")
    return extension


def _is_hidden_relative_path(relative_posix_path: str) -> bool:
    return any(part.startswith(".") for part in relative_posix_path.split("/"))


def _folder_root_identity(root: Path) -> str:
    return sha256_file_partition_text_v1(root.resolve().name)


def _artifact_metadata(
    *,
    relative_posix_path: str,
    source_root_identity: str,
    user_metadata: Mapping[str, Any] | None,
) -> dict[str, Any]:
    metadata = {
        "producer": LOCAL_SOURCE_ACQUISITION_PRODUCER,
        "source_kind": "local_file",
        "relative_posix_path": relative_posix_path,
        "source_root_identity": source_root_identity,
        "path_visibility": "internal",
        "credential_free": True,
        "network_access": False,
    }
    metadata.update(_safe_metadata(user_metadata))
    return metadata


def build_local_file_source_artifact_v1(
    *,
    path: str | Path,
    source_root: str | Path | None = None,
    source_id: str | None = None,
    max_bytes: int = 5 * 1024 * 1024,
    encoding: str = "utf-8",
    metadata: Mapping[str, Any] | None = None,
) -> LocalFileArtifactV1:
    _validate_no_scheme_or_traversal(path)
    candidate_path = Path(path)
    if not candidate_path.exists():
        raise ValueError("UNS local source acquisition path does not exist")
    if candidate_path.is_symlink():
        raise ValueError("UNS local source acquisition does not follow symlink files")
    resolved_path = candidate_path.resolve()
    if resolved_path.is_dir():
        raise ValueError("UNS local source acquisition file path must not be a directory")
    root_path = (
        _resolve_existing_path(source_root) if source_root is not None else resolved_path.parent
    )
    if not root_path.is_dir():
        raise ValueError("UNS local source acquisition source_root must be a directory")
    relative_path = _relative_posix_path(resolved_path, root=root_path)
    extension = _validate_extension(resolved_path)
    size_bytes = _validate_file_size(resolved_path, max_bytes=max_bytes)
    raw_bytes = _validate_text_bytes(resolved_path, encoding=encoding)
    content_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    source_root_identity = _folder_root_identity(root_path)
    resolved_source_id = source_id or _source_id_for_file(
        relative_posix_path=relative_path,
        content_sha256=content_sha256,
        source_root_identity=source_root_identity,
    )
    artifact: LocalFileArtifactV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": "local_file_artifact",
        "file_artifact_id": _file_artifact_id(
            source_id=resolved_source_id,
            relative_posix_path=relative_path,
            content_sha256=content_sha256,
            size_bytes=size_bytes,
        ),
        "source_id": resolved_source_id,
        "filename": resolved_path.name,
        "stem": resolved_path.stem,
        "extension": extension,
        "media_type": _ALLOWED_EXTENSIONS[extension],
        "size_bytes": size_bytes,
        "content_sha256": content_sha256,
        "path": str(resolved_path),
        "path_identity_sha256": _path_identity_sha256(
            relative_posix_path=relative_path,
            source_root_identity=source_root_identity,
        ),
        "metadata": _artifact_metadata(
            relative_posix_path=relative_path,
            source_root_identity=source_root_identity,
            user_metadata=metadata,
        ),
    }
    return validate_local_file_artifact_v1(artifact)


def acquire_local_folder_artifacts_v1(
    *,
    root: str | Path,
    max_files: int = 100,
    max_bytes_per_file: int = 5 * 1024 * 1024,
    include_hidden: bool = False,
    follow_symlinks: bool = False,
    encoding: str = "utf-8",
    metadata: Mapping[str, Any] | None = None,
) -> LocalFolderAcquisitionResultV1:
    if max_files <= 0:
        raise ValueError("UNS local folder acquisition max_files must be > 0")
    if follow_symlinks:
        raise ValueError("UNS local folder acquisition symlink following is not supported")
    root_path = _resolve_existing_path(root)
    if not root_path.is_dir():
        raise ValueError("UNS local folder acquisition root must be a directory")
    root_identity = _folder_root_identity(root_path)
    candidates = sorted(
        root_path.rglob("*"),
        key=lambda item: _relative_posix_path(item, root=root_path),
    )
    artifacts: list[LocalFileArtifactV1] = []
    excluded: list[LocalSourceExcludedPathV1] = []
    for candidate in candidates:
        relative_path = _relative_posix_path(candidate, root=root_path)
        if candidate.is_symlink():
            excluded.append({"path": relative_path, "reason": "symlink_excluded"})
            continue
        if candidate.is_dir():
            excluded.append({"path": relative_path, "reason": "directory_skipped"})
            continue
        if not include_hidden and _is_hidden_relative_path(relative_path):
            excluded.append({"path": relative_path, "reason": "hidden_file_excluded"})
            continue
        if candidate.suffix.lower() not in _ALLOWED_EXTENSIONS:
            excluded.append({"path": relative_path, "reason": "unsupported_extension"})
            continue
        if len(artifacts) >= max_files:
            raise ValueError("UNS local folder acquisition exceeds max_files")
        artifacts.append(
            build_local_file_source_artifact_v1(
                path=candidate,
                source_root=root_path,
                max_bytes=max_bytes_per_file,
                encoding=encoding,
                metadata=metadata,
            )
        )

    result: LocalFolderAcquisitionResultV1 = {
        "schema_version": LOCAL_SOURCE_ACQUISITION_SCHEMA_VERSION,
        "source_kind": "local_folder",
        "root_identity_sha256": root_identity,
        "root_path": str(root_path),
        "artifacts": artifacts,
        "excluded": excluded,
        "traversal_policy": {
            "allowed_extensions": sorted(_ALLOWED_EXTENSIONS),
            "max_files": max_files,
            "max_bytes_per_file": max_bytes_per_file,
            "traversal_order": "relative_posix_path_ascending",
            "symlink_policy": "exclude_and_report",
            "hidden_file_policy": "exclude_and_report" if not include_hidden else "include",
            "network_access": False,
            "credential_free": True,
        },
    }
    safe_metadata = _safe_metadata(metadata)
    if safe_metadata:
        result["metadata"] = safe_metadata
    return result


def local_source_artifact_public_safe_summary_v1(
    artifact: LocalFileArtifactV1,
) -> dict[str, object]:
    validated = validate_local_file_artifact_v1(artifact)
    return {
        "source_id": validated["source_id"],
        "file_artifact_id": validated["file_artifact_id"],
        "filename": validated["filename"],
        "extension": validated["extension"],
        "media_type": validated["media_type"],
        "size_bytes": validated["size_bytes"],
        "content_sha256": validated["content_sha256"],
        "path_identity_sha256": validated["path_identity_sha256"],
    }


__all__ = [
    "LOCAL_SOURCE_ACQUISITION_PRODUCER",
    "LOCAL_SOURCE_ACQUISITION_SCHEMA_VERSION",
    "LocalFolderAcquisitionResultV1",
    "LocalSourceExcludedPathV1",
    "acquire_local_folder_artifacts_v1",
    "build_local_file_source_artifact_v1",
    "local_source_artifact_public_safe_summary_v1",
]
