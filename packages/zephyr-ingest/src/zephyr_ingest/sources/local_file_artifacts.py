from __future__ import annotations

import hashlib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlparse

from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
    LocalFileArtifactV1,
    canonical_file_partition_json_v1,
    sha256_file_partition_text_v1,
    validate_local_file_artifact_v1,
)

_ALLOWED_EXTENSIONS = {".txt": "text/plain", ".md": "text/markdown", ".markdown": "text/markdown"}
_REJECTED_EXTENSIONS = {
    ".pdf",
    ".png",
    ".jpg",
    ".jpeg",
    ".docx",
    ".xlsx",
    ".pptx",
    ".zip",
    ".parquet",
    ".sqlite",
}
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization")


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
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_KEY_MARKERS + _SECRET_VALUE_MARKERS)
    return False


def _safe_metadata(metadata: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if metadata is None:
        return None
    normalized = dict(metadata)
    if _contains_secret_like_data(normalized):
        raise ValueError("SRC2 local file artifact metadata must not contain secret-like data")
    return normalized


def _validate_path_string(path: str) -> None:
    parsed = urlparse(path)
    windows_drive_path = len(path) >= 3 and path[1] == ":" and path[2] in {"\\", "/"}
    if parsed.scheme and not windows_drive_path:
        raise ValueError("SRC2 local file artifact path must not use a URL scheme")
    normalized_parts = path.replace("\\", "/").split("/")
    if any(part == ".." for part in normalized_parts):
        raise ValueError("SRC2 local file artifact path traversal is not allowed")


def _resolve_local_path(path: str | Path) -> Path:
    path_value = str(path)
    _validate_path_string(path_value)
    candidate = Path(path_value)
    if any(part == ".." for part in candidate.parts):
        raise ValueError("SRC2 local file artifact path traversal is not allowed")
    if candidate.is_symlink():
        raise ValueError("SRC2 local file artifact symlink inputs are not supported")
    if candidate.is_dir():
        raise ValueError("SRC2 local file artifact directory paths are not supported")
    if not candidate.exists():
        raise ValueError("SRC2 local file artifact path does not exist")
    return candidate.resolve()


def _validate_extension(extension: str) -> str:
    lowered = extension.lower()
    if lowered in _REJECTED_EXTENSIONS:
        raise ValueError(f"SRC2 local file artifact does not support '{lowered}'")
    if lowered not in _ALLOWED_EXTENSIONS:
        raise ValueError("SRC2 local file artifact supports only .txt, .md, and .markdown")
    return lowered


def _validate_size(path: Path, *, max_bytes: int) -> int:
    size_bytes = path.stat().st_size
    if size_bytes <= 0:
        raise ValueError("SRC2 local file artifact input must not be empty")
    if size_bytes > max_bytes:
        raise ValueError(f"SRC2 local file artifact exceeds max_bytes={max_bytes}")
    return size_bytes


def _read_text_bytes(path: Path, *, encoding: str) -> tuple[bytes, str]:
    raw_bytes = path.read_bytes()
    if b"\x00" in raw_bytes:
        raise ValueError("SRC2 local file artifact binary-looking content is not supported")
    try:
        text = raw_bytes.decode(encoding)
    except UnicodeDecodeError as exc:
        raise ValueError("SRC2 local file artifact must be valid UTF-8 text") from exc
    return raw_bytes, text


def build_local_file_artifact_v1(
    *,
    path: str | Path,
    source_id: str,
    max_bytes: int = 5 * 1024 * 1024,
    encoding: str = "utf-8",
    metadata: Mapping[str, Any] | None = None,
) -> LocalFileArtifactV1:
    safe_metadata = _safe_metadata(metadata)
    resolved_path = _resolve_local_path(path)
    extension = _validate_extension(resolved_path.suffix)
    size_bytes = _validate_size(resolved_path, max_bytes=max_bytes)
    raw_bytes, _ = _read_text_bytes(resolved_path, encoding=encoding)
    content_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    filename = resolved_path.name
    stem = resolved_path.stem
    path_identity_sha256 = sha256_file_partition_text_v1(filename)
    identity_material = {
        "source_id": source_id,
        "filename": filename,
        "stem": stem,
        "extension": extension,
        "size_bytes": size_bytes,
        "content_sha256": content_sha256,
    }
    file_artifact_id = "local_file_artifact_v1_" + sha256_file_partition_text_v1(
        canonical_file_partition_json_v1(identity_material)
    )
    artifact: LocalFileArtifactV1 = {
        "schema_version": FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": "local_file_artifact",
        "file_artifact_id": file_artifact_id,
        "source_id": source_id,
        "filename": filename,
        "stem": stem,
        "extension": extension,
        "media_type": _ALLOWED_EXTENSIONS[extension],
        "size_bytes": size_bytes,
        "content_sha256": content_sha256,
        "path": str(resolved_path),
        "path_identity_sha256": path_identity_sha256,
    }
    if safe_metadata is not None:
        artifact["metadata"] = safe_metadata
    return validate_local_file_artifact_v1(artifact)


__all__ = ["build_local_file_artifact_v1"]
