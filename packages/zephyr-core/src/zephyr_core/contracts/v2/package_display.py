from __future__ import annotations

import re
import unicodedata
from pathlib import Path

SAFE_PACKAGE_NAME_MAX_LEN = 96
_WINDOWS_ILLEGAL_CHARS_PATTERN = re.compile(r'[<>:"/\\\\|?*]+')
_WHITESPACE_PATTERN = re.compile(r"\\s+")
_MULTI_UNDERSCORE_PATTERN = re.compile(r"_+")


def _normalize_filename_like(value: str | None) -> tuple[str, str]:
    if not value:
        return ("document", "document")
    name = Path(value).name.strip()
    if not name:
        return ("document", "document")
    suffix = Path(name).suffix.lstrip(".").strip().lower()
    stem = Path(name).stem.strip() or "document"
    kind = suffix or "document"
    return (stem, kind)


def _sanitize_segment(value: str, *, fallback: str) -> str:
    normalized = unicodedata.normalize("NFKC", value)
    normalized = "".join(ch for ch in normalized if ord(ch) >= 32)
    normalized = _WINDOWS_ILLEGAL_CHARS_PATTERN.sub("_", normalized)
    normalized = normalized.replace(" ", "_")
    normalized = _WHITESPACE_PATTERN.sub("_", normalized)
    normalized = normalized.replace(".", "_")
    normalized = _MULTI_UNDERSCORE_PATTERN.sub("_", normalized).strip("._- ")
    if not normalized:
        return fallback
    return normalized


def _short_package_id(package_id: str) -> str:
    if package_id.startswith("pkg_v1_"):
        digest = package_id.removeprefix("pkg_v1_")
        return f"pkg_{digest[:6]}"
    return _sanitize_segment(package_id, fallback="pkg")[:10]


def build_display_name_v1(
    *,
    source_filename: str | None,
    flow_kind: str | None,
    status: str,
    package_id: str,
) -> str:
    stem, kind = _normalize_filename_like(source_filename)
    flow = flow_kind or "flow"
    short_pkg = _short_package_id(package_id)
    return f"{stem}.{kind} [{flow}/{status}/{short_pkg}]"


def build_safe_package_name_v1(
    *,
    source_filename: str | None,
    flow_kind: str | None,
    status: str,
    package_id: str,
) -> str:
    stem, kind = _normalize_filename_like(source_filename)
    stem_segment = _sanitize_segment(stem, fallback="document")
    kind_segment = _sanitize_segment(kind, fallback="document")
    flow_segment = _sanitize_segment(flow_kind or "flow", fallback="flow")
    status_segment = _sanitize_segment(status, fallback="status")
    short_pkg = _short_package_id(package_id)
    base = f"{stem_segment}__{kind_segment}__{flow_segment}__{status_segment}__{short_pkg}"
    if len(base) <= SAFE_PACKAGE_NAME_MAX_LEN:
        return base
    overflow = len(base) - SAFE_PACKAGE_NAME_MAX_LEN
    trimmed_stem = stem_segment[:-overflow] if overflow < len(stem_segment) else "document"
    trimmed_stem = trimmed_stem.rstrip("_") or "document"
    candidate = f"{trimmed_stem}__{kind_segment}__{flow_segment}__{status_segment}__{short_pkg}"
    return candidate[:SAFE_PACKAGE_NAME_MAX_LEN].rstrip("_")
