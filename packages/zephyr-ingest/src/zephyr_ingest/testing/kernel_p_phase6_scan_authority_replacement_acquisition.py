from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import re
import shutil
import stat
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import BinaryIO, Final, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    ArchiveInspection,
    ArchiveLimits,
    Data01ValidationError,
    inspect_open_zip_safely,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_selector import (
    P6_Q01_SCAN_REPLACEMENT_DATASET_ID,
    P6_Q01_SCAN_REPLACEMENT_EVIDENCE_SHA256,
    P6_Q01_SCAN_REPLACEMENT_FILE_SHA256,
    P6_Q01_SCAN_REPLACEMENT_RECORD_ID,
    load_scan_authority_replacement_selector_v1,
)

P6_Q01_SCAN_REPLACEMENT_ACQUISITION_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ACQUISITION01"
)
P6_Q01_SCAN_REPLACEMENT_ACQUISITION_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_acquisition_v1"
)
P6_Q01_SCAN_REPLACEMENT_CORPUS_FILE_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_corpus_files_v1"
)
P6_Q01_SCAN_REPLACEMENT_PAGE_PAIR_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_page_pairs_v1"
)
P6_Q01_SCAN_REPLACEMENT_WORK_GROUP_MANIFEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_scan_authority_replacement_work_groups_v1"
)
P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT: Final[str] = r"E:\Zephyr_Runtime\benchmarks"

_QUARANTINE_RELATIVE_ROOT: Final[PurePosixPath] = PurePosixPath("quarantine/ocr-d-gt-vd-sbb/1")
_SOURCE_METADATA_DIRECTORY: Final[str] = "source_metadata"
_CORPUS_DIRECTORY: Final[str] = "corpus"
_EVIDENCE_DIRECTORY: Final[str] = "evidence"
_COPY_CHUNK_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_JSON_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_DOWNLOAD_ATTEMPTS: Final[int] = 4
_RETRY_DELAYS_SECONDS: Final[tuple[float, ...]] = (1.0, 2.0, 4.0)
_ALLOWED_DOWNLOAD_HOSTS: Final[frozenset[str]] = frozenset({"zenodo.org", "www.zenodo.org"})
_ARCHIVE_LIMITS: Final[ArchiveLimits] = ArchiveLimits(
    max_member_count=1_024,
    max_member_bytes=1024 * 1024 * 1024,
    max_total_uncompressed_bytes=32 * 1024 * 1024 * 1024,
    max_compression_ratio=1_000.0,
)
_EXPECTED_ALIAS_SOURCE: Final[str] = "glauanno_66072944X_Erster Teil I"
_EXPECTED_ALIAS_CORPUS: Final[str] = "glauanno_66072944X_Erster_Teil_I"
_PAGE_XML_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<work>[^/]+)/OCR-D-GT-PAGE_(?P<page>[0-9]{8})\.xml"
)
_IMAGE_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<work>[^/]+)/OCR-D-IMG/OCR-D-IMG_(?P<page>[0-9]{8})\.tif"
)
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_MD5_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{32}")
_EXPECTED_EVIDENCE_FILES: Final[tuple[str, ...]] = (
    "source_receipt.json",
    "archive_inspection.json",
    "corpus_file_manifest.json",
    "page_pair_manifest.json",
    "work_group_manifest.json",
)
_EXPECTED_PUBLISHED_FILES: Final[frozenset[str]] = frozenset(
    {
        "MappingDirectoryName-PPN.csv",
        "OCR-D-GT-VD-SBB-filelisting.csv",
        "OCR-D-GT-VD-SBB.md",
        "OCR-D-GT-VD-SBB.zip",
    }
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "scan_slice_authority_not_claimed",
    "scan_adapter_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class ScanAuthorityReplacementAcquisitionError(ValueError):
    """Raised when acquisition bytes or promoted evidence fail closed."""


class _RetryableDownloadError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class ScanAuthorityReplacementFileBinding:
    key: str
    size_bytes: int
    md5: str
    sha256: str
    download_url: str


@dataclass(frozen=True, slots=True)
class ScanAuthorityReplacementSourceBinding:
    dataset_id: str
    release_version: str
    record_id: int
    selector_semantic_sha256: str
    selector_file_sha256: str
    expected_file_listing_count: int
    expected_page_pair_count: int
    expected_work_group_count: int
    expected_alias_source: str
    expected_alias_corpus: str
    archive_limits: ArchiveLimits
    files: tuple[ScanAuthorityReplacementFileBinding, ...]

    def by_key(self, key: str) -> ScanAuthorityReplacementFileBinding:
        matches = tuple(item for item in self.files if item.key == key)
        if len(matches) != 1:
            raise ScanAuthorityReplacementAcquisitionError(
                f"source binding requires exactly one published file: {key}"
            )
        return matches[0]


@dataclass(frozen=True, slots=True)
class ScanAuthorityReplacementAcquisitionResult:
    destination: Path
    verified_archive_path: Path
    corpus_file_count: int
    page_pair_count: int
    work_group_count: int
    acquisition_manifest_sha256: str


def _canonical_json_bytes(value: Mapping[str, object]) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _reject_duplicate_object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ScanAuthorityReplacementAcquisitionError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _require_single_link_regular_file(value: os.stat_result, *, label: str) -> None:
    if not stat.S_ISREG(value.st_mode):
        raise ScanAuthorityReplacementAcquisitionError(f"{label} must be a regular file")
    if value.st_nlink != 1:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} must not be hard-linked")


def _exact_int(value: object, *, label: str) -> int:
    if type(value) is not int:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} must be an exact integer")
    return value


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value or value != value.strip():
        raise ScanAuthorityReplacementAcquisitionError(f"{label} must be a non-empty string")
    return value


def _mapping(value: object, *, label: str) -> Mapping[str, object]:
    if type(value) is not dict:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} must be an exact object")
    return cast("dict[str, object]", value)


def _sequence(value: object, *, label: str) -> Sequence[object]:
    if type(value) is not list:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} must be an exact array")
    return cast("list[object]", value)


def _validate_https_url(url: str, *, label: str) -> None:
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.scheme != "https"
        or parsed.hostname not in _ALLOWED_DOWNLOAD_HOSTS
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
    ):
        raise ScanAuthorityReplacementAcquisitionError(f"{label} is outside the pinned HTTPS host")


def _validate_binding(binding: ScanAuthorityReplacementSourceBinding) -> None:
    if (
        binding.dataset_id != P6_Q01_SCAN_REPLACEMENT_DATASET_ID
        or binding.release_version != "1"
        or binding.record_id != P6_Q01_SCAN_REPLACEMENT_RECORD_ID
        or binding.selector_semantic_sha256 != P6_Q01_SCAN_REPLACEMENT_EVIDENCE_SHA256
        or binding.selector_file_sha256 != P6_Q01_SCAN_REPLACEMENT_FILE_SHA256
        or binding.expected_file_listing_count != 696
        or binding.expected_page_pair_count != 348
        or binding.expected_work_group_count != 67
        or binding.expected_alias_source != _EXPECTED_ALIAS_SOURCE
        or binding.expected_alias_corpus != _EXPECTED_ALIAS_CORPUS
        or len(binding.files) != 4
    ):
        raise ScanAuthorityReplacementAcquisitionError("scan replacement source binding drifted")
    if frozenset(item.key for item in binding.files) != _EXPECTED_PUBLISHED_FILES:
        raise ScanAuthorityReplacementAcquisitionError("published file binding set drifted")
    for item in binding.files:
        if (
            not item.key
            or item.size_bytes <= 0
            or _MD5_RE.fullmatch(item.md5) is None
            or _SHA256_RE.fullmatch(item.sha256) is None
        ):
            raise ScanAuthorityReplacementAcquisitionError(
                f"published file binding is invalid: {item.key}"
            )
        _validate_https_url(item.download_url, label=f"download URL for {item.key}")
    if binding.archive_limits != _ARCHIVE_LIMITS:
        raise ScanAuthorityReplacementAcquisitionError("archive limits drifted")


def build_scan_authority_replacement_source_binding_v1() -> ScanAuthorityReplacementSourceBinding:
    selector = load_scan_authority_replacement_selector_v1()
    release = _mapping(selector["official_release"], label="official_release")
    metadata = _mapping(selector["metadata_scan"], label="metadata_scan")
    record_id = _exact_int(release.get("record_id"), label="official_release.record_id")
    api_base = f"https://zenodo.org/api/records/{record_id}/files"
    files: list[ScanAuthorityReplacementFileBinding] = []
    for index, item in enumerate(_sequence(selector["published_files"], label="published_files")):
        published = _mapping(item, label=f"published_files[{index}]")
        key = _string(published.get("key"), label=f"published_files[{index}].key")
        files.append(
            ScanAuthorityReplacementFileBinding(
                key=key,
                size_bytes=_exact_int(
                    published.get("size_bytes"), label=f"published_files[{index}].size_bytes"
                ),
                md5=_string(published.get("md5"), label=f"published_files[{index}].md5"),
                sha256=_string(published.get("sha256"), label=f"published_files[{index}].sha256"),
                download_url=f"{api_base}/{urllib.parse.quote(key, safe='')}/content",
            )
        )
    alias = _mapping(metadata.get("mapping_alias_mismatch"), label="mapping_alias_mismatch")
    binding = ScanAuthorityReplacementSourceBinding(
        dataset_id=P6_Q01_SCAN_REPLACEMENT_DATASET_ID,
        release_version="1",
        record_id=record_id,
        selector_semantic_sha256=P6_Q01_SCAN_REPLACEMENT_EVIDENCE_SHA256,
        selector_file_sha256=P6_Q01_SCAN_REPLACEMENT_FILE_SHA256,
        expected_file_listing_count=_exact_int(
            metadata.get("file_listing_row_count"), label="file_listing_row_count"
        ),
        expected_page_pair_count=_exact_int(
            metadata.get("full_page_pair_count"), label="full_page_pair_count"
        ),
        expected_work_group_count=_exact_int(
            metadata.get("work_group_count"), label="work_group_count"
        ),
        expected_alias_source=_string(alias.get("mapping_directory"), label="mapping alias source"),
        expected_alias_corpus=_string(
            alias.get("file_listing_directory"), label="mapping alias corpus"
        ),
        archive_limits=_ARCHIVE_LIMITS,
        files=tuple(files),
    )
    _validate_binding(binding)
    return binding


def _ensure_no_link_ancestors(path: Path, *, label: str) -> None:
    current = path
    while True:
        if _is_link_like(current):
            raise ScanAuthorityReplacementAcquisitionError(f"{label} contains a link component")
        if current.parent == current:
            return
        current = current.parent


def _validate_runtime_root(runtime_root: Path) -> Path:
    if os.name != "nt":
        raise ScanAuthorityReplacementAcquisitionError(
            "scan replacement runtime writes are authorized only on the Windows runtime plane"
        )
    expected = Path(os.path.abspath(P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT))
    actual = Path(os.path.abspath(runtime_root))
    if actual != expected:
        raise ScanAuthorityReplacementAcquisitionError(
            f"runtime root must be exactly {P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT}"
        )
    _ensure_no_link_ancestors(actual, label="runtime root")
    actual.mkdir(parents=True, exist_ok=True)
    _ensure_no_link_ancestors(actual, label="runtime root")
    return actual.resolve(strict=True)


def _ensure_no_link_components(path: Path, *, root: Path, label: str) -> None:
    try:
        relative = path.relative_to(root)
    except ValueError as exc:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} escapes runtime root") from exc
    current = root
    if _is_link_like(current) or not current.is_dir():
        raise ScanAuthorityReplacementAcquisitionError("runtime root must be a regular directory")
    for part in relative.parts:
        current /= part
        if (current.exists() or _is_link_like(current)) and _is_link_like(current):
            raise ScanAuthorityReplacementAcquisitionError(f"{label} traverses a link")


def _hash_open_regular_file(
    stream: BinaryIO,
    *,
    file_name: str,
    expected_size: int | None = None,
) -> tuple[os.stat_result, int, str, str]:
    md5 = hashlib.md5(usedforsecurity=False)
    sha256 = hashlib.sha256()
    size = 0
    try:
        opened = os.fstat(stream.fileno())
        _require_single_link_regular_file(opened, label=file_name)
        if expected_size is not None and opened.st_size != expected_size:
            raise ScanAuthorityReplacementAcquisitionError(f"file size drifted: {file_name}")
        stream.seek(0)
        while chunk := stream.read(_COPY_CHUNK_BYTES):
            size += len(chunk)
            md5.update(chunk)
            sha256.update(chunk)
        closed = os.fstat(stream.fileno())
    except ScanAuthorityReplacementAcquisitionError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"file cannot be hashed: {file_name}"
        ) from exc
    if (
        not os.path.samestat(opened, closed)
        or opened.st_size != closed.st_size
        or opened.st_mtime_ns != closed.st_mtime_ns
    ):
        raise ScanAuthorityReplacementAcquisitionError(f"file changed while hashing: {file_name}")
    stream.seek(0)
    return opened, size, md5.hexdigest(), sha256.hexdigest()


@contextmanager
def _open_bound_file(
    path: Path,
    binding: ScanAuthorityReplacementFileBinding,
) -> Iterator[BinaryIO]:
    if _is_link_like(path) or not path.is_file():
        raise ScanAuthorityReplacementAcquisitionError(f"expected a regular file: {path.name}")
    try:
        with path.open("rb") as stream:
            opened, size, md5, sha256 = _hash_open_regular_file(
                stream,
                file_name=path.name,
                expected_size=binding.size_bytes,
            )
            path_stat = path.stat()
            if not os.path.samestat(opened, path_stat):
                raise ScanAuthorityReplacementAcquisitionError(
                    f"file path identity drifted: {path.name}"
                )
            if (size, md5, sha256) != (binding.size_bytes, binding.md5, binding.sha256):
                raise ScanAuthorityReplacementAcquisitionError(
                    f"downloaded file identity drifted: {binding.key}"
                )
            yield stream
            closed = os.fstat(stream.fileno())
            final_path_stat = path.stat()
    except ScanAuthorityReplacementAcquisitionError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"bound file cannot be read: {binding.key}"
        ) from exc
    if (
        not os.path.samestat(opened, closed)
        or not os.path.samestat(closed, final_path_stat)
        or opened.st_size != closed.st_size
        or opened.st_mtime_ns != closed.st_mtime_ns
    ):
        raise ScanAuthorityReplacementAcquisitionError(
            f"bound file changed while open: {binding.key}"
        )


def _hash_regular_file(path: Path, *, expected_size: int | None = None) -> tuple[int, str, str]:
    if _is_link_like(path) or not path.is_file():
        raise ScanAuthorityReplacementAcquisitionError(f"expected a regular file: {path.name}")
    try:
        with path.open("rb") as stream:
            opened, size, md5, sha256 = _hash_open_regular_file(
                stream,
                file_name=path.name,
                expected_size=expected_size,
            )
            path_stat = path.stat()
    except ScanAuthorityReplacementAcquisitionError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"file cannot be hashed: {path.name}"
        ) from exc
    if not os.path.samestat(opened, path_stat):
        raise ScanAuthorityReplacementAcquisitionError(f"file path identity drifted: {path.name}")
    return size, md5, sha256


def _assert_bound_file(path: Path, binding: ScanAuthorityReplacementFileBinding) -> None:
    with _open_bound_file(path, binding):
        pass


@contextmanager
def _open_partial_for_append(
    partial: Path,
    binding: ScanAuthorityReplacementFileBinding,
) -> Iterator[tuple[BinaryIO, int]]:
    if _is_link_like(partial):
        raise ScanAuthorityReplacementAcquisitionError(
            f"partial download must not be linked: {binding.key}"
        )
    try:
        try:
            stream = partial.open("xb")
        except FileExistsError:
            stream = partial.open("ab")
    except OSError as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"partial download cannot be opened safely: {binding.key}"
        ) from exc
    try:
        try:
            opened = os.fstat(stream.fileno())
            _require_single_link_regular_file(opened, label=f"partial download {binding.key}")
            if _is_link_like(partial):
                raise ScanAuthorityReplacementAcquisitionError(
                    f"partial download must not be linked: {binding.key}"
                )
            path_stat = partial.stat()
            if not os.path.samestat(opened, path_stat):
                raise ScanAuthorityReplacementAcquisitionError(
                    f"partial download path identity drifted: {binding.key}"
                )
            if opened.st_size > binding.size_bytes:
                raise ScanAuthorityReplacementAcquisitionError(
                    f"partial download exceeds expected size: {binding.key}"
                )
        except ScanAuthorityReplacementAcquisitionError:
            raise
        except OSError as exc:
            raise ScanAuthorityReplacementAcquisitionError(
                f"partial download cannot be inspected safely: {binding.key}"
            ) from exc
        try:
            yield stream, opened.st_size
        finally:
            try:
                stream.flush()
                os.fsync(stream.fileno())
                closed = os.fstat(stream.fileno())
                if _is_link_like(partial):
                    raise ScanAuthorityReplacementAcquisitionError(
                        f"partial download became linked: {binding.key}"
                    )
                final_path_stat = partial.stat()
                _require_single_link_regular_file(closed, label=f"partial download {binding.key}")
                if (
                    not os.path.samestat(opened, closed)
                    or not os.path.samestat(closed, final_path_stat)
                    or closed.st_size > binding.size_bytes
                ):
                    raise ScanAuthorityReplacementAcquisitionError(
                        f"partial download changed identity: {binding.key}"
                    )
            except ScanAuthorityReplacementAcquisitionError:
                raise
            except OSError as exc:
                raise ScanAuthorityReplacementAcquisitionError(
                    f"partial download could not be persisted safely: {binding.key}"
                ) from exc
    finally:
        try:
            stream.close()
        except OSError as exc:
            raise ScanAuthorityReplacementAcquisitionError(
                f"partial download could not be closed safely: {binding.key}"
            ) from exc


def _download_once(
    binding: ScanAuthorityReplacementFileBinding,
    *,
    partial: Path,
    timeout_seconds: float,
) -> None:
    try:
        with _open_partial_for_append(partial, binding) as (stream, initial_size):
            size = initial_size
            if size == binding.size_bytes:
                return
            headers = {"User-Agent": "Zephyr-P6-Q01-Scan-Acquisition/1"}
            if size:
                headers["Range"] = f"bytes={size}-"
            request = urllib.request.Request(binding.download_url, headers=headers)
            with urllib.request.urlopen(request, timeout=timeout_seconds) as response:  # noqa: S310
                resolved_url = cast("str", response.geturl())
                _validate_https_url(resolved_url, label=f"resolved URL for {binding.key}")
                remaining = binding.size_bytes - size
                content_length = response.headers.get("Content-Length")
                if content_length is not None and int(content_length) != remaining:
                    raise ScanAuthorityReplacementAcquisitionError(
                        f"Content-Length drifted for {binding.key}"
                    )
                status = response.getcode()
                if size:
                    expected_range = f"bytes {size}-{binding.size_bytes - 1}/{binding.size_bytes}"
                    if status != 206 or response.headers.get("Content-Range") != expected_range:
                        raise ScanAuthorityReplacementAcquisitionError(
                            f"strict range resume was rejected for {binding.key}"
                        )
                elif status != 200:
                    raise ScanAuthorityReplacementAcquisitionError(
                        f"unexpected HTTP status for {binding.key}: {status}"
                    )
                while chunk := response.read(_COPY_CHUNK_BYTES):
                    size += len(chunk)
                    if size > binding.size_bytes:
                        raise ScanAuthorityReplacementAcquisitionError(
                            f"download exceeded expected size: {binding.key}"
                        )
                    try:
                        written = stream.write(chunk)
                    except OSError as exc:
                        raise ScanAuthorityReplacementAcquisitionError(
                            f"partial download write failed: {binding.key}"
                        ) from exc
                    if written != len(chunk):
                        raise ScanAuthorityReplacementAcquisitionError(
                            f"partial download write was incomplete: {binding.key}"
                        )
    except ScanAuthorityReplacementAcquisitionError:
        raise
    except urllib.error.HTTPError as exc:
        if exc.code in {408, 425, 429} or 500 <= exc.code <= 599:
            raise _RetryableDownloadError(f"retryable HTTP status for {binding.key}") from exc
        raise ScanAuthorityReplacementAcquisitionError(
            f"download returned HTTP status {exc.code}: {binding.key}"
        ) from exc
    except (OSError, urllib.error.URLError) as exc:
        raise _RetryableDownloadError(f"transient download failure: {binding.key}") from exc
    except ValueError as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"invalid download response: {binding.key}"
        ) from exc
    if size != binding.size_bytes:
        raise _RetryableDownloadError(f"truncated download: {binding.key}")


def _promote_complete_partial(
    binding: ScanAuthorityReplacementFileBinding,
    *,
    partial: Path,
    verified: Path,
) -> Path | None:
    if not (partial.exists() or _is_link_like(partial)):
        return None
    if _is_link_like(partial):
        raise ScanAuthorityReplacementAcquisitionError(
            f"partial download must not be linked: {binding.key}"
        )
    try:
        partial_stat = partial.stat()
    except OSError as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"partial download cannot be inspected: {binding.key}"
        ) from exc
    _require_single_link_regular_file(partial_stat, label=f"partial download {binding.key}")
    if partial_stat.st_size > binding.size_bytes:
        raise ScanAuthorityReplacementAcquisitionError(
            f"partial download exceeds expected size: {binding.key}"
        )
    if partial_stat.st_size < binding.size_bytes:
        return None
    with _open_partial_for_append(partial, binding) as (_stream, durable_size):
        if durable_size != binding.size_bytes:
            return None
    _assert_bound_file(partial, binding)
    try:
        partial.replace(verified)
    except OSError as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"verified download promotion failed: {binding.key}"
        ) from exc
    _assert_bound_file(verified, binding)
    return verified


def _download_bound_file(
    binding: ScanAuthorityReplacementFileBinding,
    *,
    quarantine: Path,
    timeout_seconds: float,
) -> Path:
    verified = quarantine / f"{binding.key}.verified"
    partial = quarantine / f".{binding.key}.partial"
    if verified.exists() or _is_link_like(verified):
        _assert_bound_file(verified, binding)
        return verified
    promoted = _promote_complete_partial(binding, partial=partial, verified=verified)
    if promoted is not None:
        return promoted
    for attempt in range(1, _MAX_DOWNLOAD_ATTEMPTS + 1):
        try:
            _download_once(binding, partial=partial, timeout_seconds=timeout_seconds)
            promoted = _promote_complete_partial(binding, partial=partial, verified=verified)
            if promoted is None:
                raise _RetryableDownloadError(f"truncated download: {binding.key}")
            return promoted
        except _RetryableDownloadError as exc:
            promoted = _promote_complete_partial(binding, partial=partial, verified=verified)
            if promoted is not None:
                return promoted
            if attempt == _MAX_DOWNLOAD_ATTEMPTS:
                raise ScanAuthorityReplacementAcquisitionError(
                    f"download failed after {attempt} attempts: {binding.key}"
                ) from exc
            time.sleep(_RETRY_DELAYS_SECONDS[attempt - 1])
        except ScanAuthorityReplacementAcquisitionError as exc:
            try:
                partial.unlink(missing_ok=True)
            except OSError as cleanup_exc:
                raise ScanAuthorityReplacementAcquisitionError(
                    f"failed partial could not be removed safely after {exc}: {binding.key}"
                ) from cleanup_exc
            raise
    raise AssertionError("unreachable download retry state")


def download_scan_authority_replacement_files_v1(
    *,
    runtime_root: Path = Path(P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT),
    timeout_seconds: float = 300.0,
) -> Mapping[str, Path]:
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ScanAuthorityReplacementAcquisitionError(
            "timeout_seconds must be finite and positive"
        )
    binding = build_scan_authority_replacement_source_binding_v1()
    root = _validate_runtime_root(runtime_root)
    quarantine = root.joinpath(*_QUARANTINE_RELATIVE_ROOT.parts)
    _ensure_no_link_components(quarantine, root=root, label="quarantine directory")
    quarantine.mkdir(parents=True, exist_ok=True)
    _ensure_no_link_components(quarantine, root=root, label="quarantine directory")
    return {
        item.key: _download_bound_file(
            item,
            quarantine=quarantine,
            timeout_seconds=timeout_seconds,
        )
        for item in binding.files
    }


def _read_bound_text(
    path: Path,
    binding: ScanAuthorityReplacementFileBinding,
) -> str:
    try:
        with _open_bound_file(path, binding) as stream:
            raw = stream.read(binding.size_bytes + 1)
        if len(raw) != binding.size_bytes:
            raise ScanAuthorityReplacementAcquisitionError(
                f"metadata file size drifted: {binding.key}"
            )
        return raw.decode("utf-8-sig")
    except (OSError, UnicodeDecodeError) as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"metadata file is not valid UTF-8: {binding.key}"
        ) from exc


def _copy_bound_file(
    source: Path,
    target: Path,
    binding: ScanAuthorityReplacementFileBinding,
) -> None:
    try:
        with _open_bound_file(source, binding) as source_stream, target.open("xb") as target_stream:
            shutil.copyfileobj(source_stream, target_stream, length=_COPY_CHUNK_BYTES)
            target_stream.flush()
            os.fsync(target_stream.fileno())
    except ScanAuthorityReplacementAcquisitionError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            f"bound metadata copy failed: {binding.key}"
        ) from exc
    _assert_bound_file(target, binding)


def _parse_file_listing(
    text: str,
    *,
    expected_count: int,
) -> tuple[str, ...]:
    reader = csv.DictReader(io.StringIO(text, newline=""))
    if reader.fieldnames != ["", "filename"]:
        raise ScanAuthorityReplacementAcquisitionError("file listing header drifted")
    paths: list[str] = []
    for expected_index, row in enumerate(reader, start=1):
        if row.get("") != str(expected_index):
            raise ScanAuthorityReplacementAcquisitionError("file listing row index drifted")
        path = _string(row.get("filename"), label=f"file listing row {expected_index}")
        if (
            PurePosixPath(path).as_posix() != path
            or path.startswith("/")
            or ".." in PurePosixPath(path).parts
        ):
            raise ScanAuthorityReplacementAcquisitionError("file listing contains an unsafe path")
        paths.append(path)
    if len(paths) != expected_count or len(paths) != len(set(paths)):
        raise ScanAuthorityReplacementAcquisitionError("file listing count or uniqueness drifted")
    return tuple(paths)


@dataclass(frozen=True, slots=True)
class _MappingRow:
    source_directory: str
    ppn: str
    source_url: str


def _parse_directory_mapping(text: str, *, expected_count: int) -> tuple[_MappingRow, ...]:
    expected_header = [
        "directory name in data publication",
        "PPN in the digitised collections of the Staatsbibliothek zu Berlin",
        "link to work in the digitised collections",
    ]
    reader = csv.DictReader(io.StringIO(text, newline=""))
    if reader.fieldnames != expected_header:
        raise ScanAuthorityReplacementAcquisitionError("directory mapping header drifted")
    rows: list[_MappingRow] = []
    for index, row in enumerate(reader, start=1):
        source_directory = _string(
            row.get(expected_header[0]), label=f"mapping row {index} directory"
        )
        ppn = _string(row.get(expected_header[1]), label=f"mapping row {index} PPN")
        source_url = _string(row.get(expected_header[2]), label=f"mapping row {index} URL")
        parsed = urllib.parse.urlsplit(source_url)
        if parsed.scheme != "https" or parsed.hostname != "digital.staatsbibliothek-berlin.de":
            raise ScanAuthorityReplacementAcquisitionError("mapping source URL drifted")
        if not ppn.startswith("PPN"):
            raise ScanAuthorityReplacementAcquisitionError("mapping PPN drifted")
        rows.append(_MappingRow(source_directory, ppn, source_url))
    if (
        len(rows) != expected_count
        or len({row.source_directory for row in rows}) != len(rows)
        or len({row.ppn for row in rows}) != len(rows)
    ):
        raise ScanAuthorityReplacementAcquisitionError(
            "directory mapping count or identity drifted"
        )
    return tuple(rows)


def _resolve_mapping(
    rows: Sequence[_MappingRow],
    *,
    listed_groups: frozenset[str],
    binding: ScanAuthorityReplacementSourceBinding,
) -> Mapping[str, _MappingRow]:
    resolved: dict[str, _MappingRow] = {}
    alias_count = 0
    for row in rows:
        corpus_directory = row.source_directory
        if row.source_directory == binding.expected_alias_source:
            corpus_directory = binding.expected_alias_corpus
            alias_count += 1
        if corpus_directory in resolved:
            raise ScanAuthorityReplacementAcquisitionError(
                "resolved work-group mapping is duplicated"
            )
        resolved[corpus_directory] = row
    if alias_count != 1 or frozenset(resolved) != listed_groups:
        raise ScanAuthorityReplacementAcquisitionError(
            "the pinned directory alias does not reconcile the work groups"
        )
    return resolved


def _load_source_metadata_facts(
    binding: ScanAuthorityReplacementSourceBinding,
    *,
    paths: Mapping[str, Path],
) -> tuple[tuple[str, ...], Mapping[str, _MappingRow]]:
    listing_text = _read_bound_text(
        paths["OCR-D-GT-VD-SBB-filelisting.csv"],
        binding.by_key("OCR-D-GT-VD-SBB-filelisting.csv"),
    )
    mapping_text = _read_bound_text(
        paths["MappingDirectoryName-PPN.csv"],
        binding.by_key("MappingDirectoryName-PPN.csv"),
    )
    listed_paths = _parse_file_listing(
        listing_text,
        expected_count=binding.expected_file_listing_count,
    )
    listed_groups = frozenset(PurePosixPath(path).parts[0] for path in listed_paths)
    mapping_rows = _parse_directory_mapping(
        mapping_text,
        expected_count=binding.expected_work_group_count,
    )
    return listed_paths, _resolve_mapping(
        mapping_rows,
        listed_groups=listed_groups,
        binding=binding,
    )


def _read_bound_archive_inventory(
    archive_path: Path,
    archive_binding: ScanAuthorityReplacementFileBinding,
    *,
    listed_paths: Sequence[str],
    limits: ArchiveLimits,
    extract_root: Path | None = None,
) -> tuple[ArchiveInspection, tuple[dict[str, object], ...]]:
    entries: list[dict[str, object]] = []
    try:
        with _open_bound_file(archive_path, archive_binding) as archive_stream:
            with zipfile.ZipFile(archive_stream) as archive:
                try:
                    inspection = inspect_open_zip_safely(archive, limits=limits)
                except Data01ValidationError as exc:
                    raise ScanAuthorityReplacementAcquisitionError(
                        f"archive safety inspection failed: {exc}"
                    ) from exc
                members = tuple(item for item in archive.infolist() if not item.is_dir())
                archive_paths = tuple(item.filename.rstrip("/") for item in members)
                if (
                    inspection.file_count != len(listed_paths)
                    or len(archive_paths) != len(set(archive_paths))
                    or frozenset(archive_paths) != frozenset(listed_paths)
                ):
                    raise ScanAuthorityReplacementAcquisitionError(
                        "archive members do not match the official file listing"
                    )
                for member in sorted(members, key=lambda value: value.filename):
                    relative = member.filename.rstrip("/")
                    target: Path | None = None
                    if extract_root is not None:
                        target = extract_root.joinpath(*PurePosixPath(relative).parts)
                        target.parent.mkdir(parents=True, exist_ok=True)
                    sha256 = hashlib.sha256()
                    size = 0
                    with archive.open(member, mode="r") as source:
                        if target is None:
                            while chunk := source.read(_COPY_CHUNK_BYTES):
                                size += len(chunk)
                                if size > member.file_size:
                                    raise ScanAuthorityReplacementAcquisitionError(
                                        f"archive member exceeded declared size: {relative}"
                                    )
                                sha256.update(chunk)
                        else:
                            with target.open("xb") as destination:
                                while chunk := source.read(_COPY_CHUNK_BYTES):
                                    size += len(chunk)
                                    if size > member.file_size:
                                        raise ScanAuthorityReplacementAcquisitionError(
                                            f"archive member exceeded declared size: {relative}"
                                        )
                                    sha256.update(chunk)
                                    destination.write(chunk)
                    if size != member.file_size:
                        raise ScanAuthorityReplacementAcquisitionError(
                            f"archive member was truncated: {relative}"
                        )
                    entries.append(
                        {
                            "path": relative,
                            "sha256": sha256.hexdigest(),
                            "size_bytes": size,
                        }
                    )
    except ScanAuthorityReplacementAcquisitionError:
        raise
    except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
        raise ScanAuthorityReplacementAcquisitionError(
            "verified archive cannot be inspected or extracted"
        ) from exc
    return inspection, tuple(entries)


def _inspection_payload(inspection: ArchiveInspection) -> dict[str, object]:
    return {
        "archive_kind": inspection.archive_kind,
        "file_count": inspection.file_count,
        "member_count": inspection.member_count,
        "schema_version": "kernel_p_phase6_scan_archive_inspection_v1",
        "total_uncompressed_bytes": inspection.total_uncompressed_bytes,
    }


def _source_receipt_payload(
    binding: ScanAuthorityReplacementSourceBinding,
    paths: Mapping[str, Path],
) -> dict[str, object]:
    files: list[dict[str, object]] = []
    for item in sorted(binding.files, key=lambda value: value.key):
        path = paths[item.key]
        _assert_bound_file(path, item)
        files.append(
            {
                "download_url": item.download_url,
                "key": item.key,
                "md5": item.md5,
                "sha256": item.sha256,
                "size_bytes": item.size_bytes,
            }
        )
    return {
        "dataset_id": binding.dataset_id,
        "files": files,
        "record_id": binding.record_id,
        "release_version": binding.release_version,
        "schema_version": "kernel_p_phase6_scan_source_receipt_v1",
        "selector_file_sha256": binding.selector_file_sha256,
        "selector_semantic_sha256": binding.selector_semantic_sha256,
    }


def _write_json(path: Path, value: Mapping[str, object]) -> None:
    path.write_bytes(_canonical_json_bytes(value))


def _manifest_hash(path: Path) -> str:
    _, _, sha256 = _hash_regular_file(path)
    return sha256


def _extract_and_build_manifests(
    binding: ScanAuthorityReplacementSourceBinding,
    *,
    paths: Mapping[str, Path],
    staging: Path,
    retrieved_at: datetime,
) -> ScanAuthorityReplacementAcquisitionResult:
    archive_binding = binding.by_key("OCR-D-GT-VD-SBB.zip")
    archive_path = paths[archive_binding.key]
    listed_paths, resolved_mapping = _load_source_metadata_facts(binding, paths=paths)
    listed_groups = frozenset(PurePosixPath(path).parts[0] for path in listed_paths)

    corpus_root = staging / _CORPUS_DIRECTORY
    corpus_root.mkdir()
    inspection, corpus_entry_values = _read_bound_archive_inventory(
        archive_path,
        archive_binding,
        listed_paths=listed_paths,
        limits=binding.archive_limits,
        extract_root=corpus_root,
    )
    corpus_entries = list(corpus_entry_values)

    page_items: dict[tuple[str, str], dict[str, str]] = {}
    for entry in corpus_entries:
        relative = cast("str", entry["path"])
        xml_match = _PAGE_XML_RE.fullmatch(relative)
        image_match = _IMAGE_RE.fullmatch(relative)
        if (xml_match is None) == (image_match is None):
            raise ScanAuthorityReplacementAcquisitionError(
                f"unexpected corpus member shape: {relative}"
            )
        match = xml_match or image_match
        assert match is not None
        identity = (match.group("work"), match.group("page"))
        side = "page_xml_path" if xml_match is not None else "image_path"
        pair = page_items.setdefault(identity, {})
        if side in pair:
            raise ScanAuthorityReplacementAcquisitionError("duplicate page-pair side")
        pair[side] = relative
    if len(page_items) != binding.expected_page_pair_count or any(
        frozenset(item) != frozenset({"image_path", "page_xml_path"})
        for item in page_items.values()
    ):
        raise ScanAuthorityReplacementAcquisitionError("page image/XML pairing drifted")

    pair_entries: list[dict[str, object]] = []
    group_pages: dict[str, list[str]] = {group: [] for group in listed_groups}
    for (work, page), pair in sorted(page_items.items()):
        pair_entries.append(
            {
                "image_path": pair["image_path"],
                "page_id": page,
                "page_xml_path": pair["page_xml_path"],
                "work_group": work,
            }
        )
        group_pages[work].append(page)
    work_entries: list[dict[str, object]] = []
    for corpus_directory in sorted(group_pages):
        row = resolved_mapping[corpus_directory]
        pages = sorted(group_pages[corpus_directory])
        if not pages:
            raise ScanAuthorityReplacementAcquisitionError("work group contains no paired pages")
        work_entries.append(
            {
                "alias_applied": row.source_directory != corpus_directory,
                "corpus_directory": corpus_directory,
                "page_count": len(pages),
                "page_ids": pages,
                "ppn": row.ppn,
                "source_directory": row.source_directory,
                "source_url": row.source_url,
            }
        )
    if len(work_entries) != binding.expected_work_group_count:
        raise ScanAuthorityReplacementAcquisitionError("work-group manifest count drifted")

    source_metadata = staging / _SOURCE_METADATA_DIRECTORY
    source_metadata.mkdir()
    for item in binding.files:
        if item.key.endswith(".zip"):
            continue
        target = source_metadata / item.key
        _copy_bound_file(paths[item.key], target, item)

    evidence = staging / _EVIDENCE_DIRECTORY
    evidence.mkdir()
    _write_json(evidence / "source_receipt.json", _source_receipt_payload(binding, paths))
    _write_json(evidence / "archive_inspection.json", _inspection_payload(inspection))
    _write_json(
        evidence / "corpus_file_manifest.json",
        {
            "dataset_id": binding.dataset_id,
            "file_count": len(corpus_entries),
            "files": corpus_entries,
            "schema_version": P6_Q01_SCAN_REPLACEMENT_CORPUS_FILE_MANIFEST_SCHEMA,
        },
    )
    _write_json(
        evidence / "page_pair_manifest.json",
        {
            "dataset_id": binding.dataset_id,
            "page_pair_count": len(pair_entries),
            "pairs": pair_entries,
            "schema_version": P6_Q01_SCAN_REPLACEMENT_PAGE_PAIR_MANIFEST_SCHEMA,
        },
    )
    _write_json(
        evidence / "work_group_manifest.json",
        {
            "alias_reconciliation": {
                "corpus_directory": binding.expected_alias_corpus,
                "source_directory": binding.expected_alias_source,
                "status": "explicitly_reconciled",
            },
            "dataset_id": binding.dataset_id,
            "schema_version": P6_Q01_SCAN_REPLACEMENT_WORK_GROUP_MANIFEST_SCHEMA,
            "work_group_count": len(work_entries),
            "work_groups": work_entries,
        },
    )
    evidence_hashes = {name: _manifest_hash(evidence / name) for name in _EXPECTED_EVIDENCE_FILES}
    if retrieved_at.tzinfo is None:
        raise ScanAuthorityReplacementAcquisitionError("retrieved_at must be timezone-aware")
    acquisition_payload = {
        "archive_runtime_relative_path": (
            _QUARANTINE_RELATIVE_ROOT / f"{archive_binding.key}.verified"
        ).as_posix(),
        "archive_sha256": archive_binding.sha256,
        "archive_size_bytes": archive_binding.size_bytes,
        "corpus_file_count": len(corpus_entries),
        "dataset_id": binding.dataset_id,
        "evidence_sha256": evidence_hashes,
        "gate_id": P6_Q01_SCAN_REPLACEMENT_ACQUISITION_GATE_ID,
        "nonclaims": list(_NONCLAIMS),
        "page_pair_count": len(pair_entries),
        "record_id": binding.record_id,
        "retrieved_at": retrieved_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "schema_version": P6_Q01_SCAN_REPLACEMENT_ACQUISITION_SCHEMA,
        "selector_file_sha256": binding.selector_file_sha256,
        "selector_semantic_sha256": binding.selector_semantic_sha256,
        "work_group_count": len(work_entries),
    }
    acquisition_path = staging / "acquisition_manifest.json"
    _write_json(acquisition_path, acquisition_payload)
    return ScanAuthorityReplacementAcquisitionResult(
        destination=staging,
        verified_archive_path=archive_path,
        corpus_file_count=len(corpus_entries),
        page_pair_count=len(pair_entries),
        work_group_count=len(work_entries),
        acquisition_manifest_sha256=_manifest_hash(acquisition_path),
    )


def _read_regular_file_bytes(
    path: Path,
    *,
    label: str,
    max_bytes: int,
) -> tuple[bytes, str]:
    if _is_link_like(path) or not path.is_file():
        raise ScanAuthorityReplacementAcquisitionError(f"{label} must be a regular file")
    try:
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            _require_single_link_regular_file(opened, label=label)
            if opened.st_size > max_bytes:
                raise ScanAuthorityReplacementAcquisitionError(
                    f"{label} exceeds its bounded regular-file contract"
                )
            raw = stream.read(max_bytes + 1)
            closed = os.fstat(stream.fileno())
            path_stat = path.stat()
    except ScanAuthorityReplacementAcquisitionError:
        raise
    except OSError as exc:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} cannot be read") from exc
    if (
        len(raw) > max_bytes
        or len(raw) != opened.st_size
        or not os.path.samestat(opened, closed)
        or not os.path.samestat(closed, path_stat)
        or opened.st_size != closed.st_size
        or opened.st_mtime_ns != closed.st_mtime_ns
    ):
        raise ScanAuthorityReplacementAcquisitionError(f"{label} changed while reading")
    return raw, hashlib.sha256(raw).hexdigest()


def _load_json(
    path: Path,
    *,
    label: str,
    expected_sha256: str | None = None,
) -> Mapping[str, object]:
    raw, observed_sha256 = _read_regular_file_bytes(
        path,
        label=label,
        max_bytes=_MAX_JSON_BYTES,
    )
    if expected_sha256 is not None and observed_sha256 != expected_sha256:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} hash drifted")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_object_pairs)
    except ScanAuthorityReplacementAcquisitionError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} is not valid JSON") from exc
    payload = _mapping(value, label=label)
    if raw != _canonical_json_bytes(payload):
        raise ScanAuthorityReplacementAcquisitionError(f"{label} is not canonical JSON")
    return payload


def _assert_exact_keys(
    value: Mapping[str, object], expected: frozenset[str], *, label: str
) -> None:
    if frozenset(value) != expected:
        raise ScanAuthorityReplacementAcquisitionError(f"{label} keys drifted")


def _validate_retrieved_at(value: object) -> None:
    text = _string(value, label="retrieved_at")
    if not text.endswith("Z"):
        raise ScanAuthorityReplacementAcquisitionError("retrieved_at must be UTC")
    try:
        parsed = datetime.fromisoformat(text.removesuffix("Z") + "+00:00")
    except ValueError as exc:
        raise ScanAuthorityReplacementAcquisitionError("retrieved_at is invalid") from exc
    if parsed.utcoffset() != UTC.utcoffset(parsed):
        raise ScanAuthorityReplacementAcquisitionError("retrieved_at must be UTC")


def _expected_source_receipt_payload(
    binding: ScanAuthorityReplacementSourceBinding,
) -> dict[str, object]:
    return {
        "dataset_id": binding.dataset_id,
        "files": [
            {
                "download_url": item.download_url,
                "key": item.key,
                "md5": item.md5,
                "sha256": item.sha256,
                "size_bytes": item.size_bytes,
            }
            for item in sorted(binding.files, key=lambda value: value.key)
        ],
        "record_id": binding.record_id,
        "release_version": binding.release_version,
        "schema_version": "kernel_p_phase6_scan_source_receipt_v1",
        "selector_file_sha256": binding.selector_file_sha256,
        "selector_semantic_sha256": binding.selector_semantic_sha256,
    }


def _scan_regular_files(root: Path, *, label: str) -> set[str]:
    if _is_link_like(root) or not root.is_dir():
        raise ScanAuthorityReplacementAcquisitionError(f"{label} must be a regular directory")
    files: set[str] = set()
    for path in root.rglob("*"):
        if _is_link_like(path):
            raise ScanAuthorityReplacementAcquisitionError(f"{label} contains a link")
        path_stat = path.stat()
        if path.is_dir():
            if not stat.S_ISDIR(path_stat.st_mode):
                raise ScanAuthorityReplacementAcquisitionError(
                    f"{label} contains a non-directory container"
                )
            continue
        if not path.is_file() or not stat.S_ISREG(path_stat.st_mode):
            raise ScanAuthorityReplacementAcquisitionError(f"{label} contains a special file")
        _require_single_link_regular_file(
            path_stat,
            label=f"{label} entry {path.relative_to(root).as_posix()}",
        )
        files.add(path.relative_to(root).as_posix())
    return files


def _validate_archive_inspection(
    value: Mapping[str, object],
    *,
    binding: ScanAuthorityReplacementSourceBinding,
) -> None:
    _assert_exact_keys(
        value,
        frozenset(
            {
                "archive_kind",
                "file_count",
                "member_count",
                "schema_version",
                "total_uncompressed_bytes",
            }
        ),
        label="archive inspection",
    )
    file_count = _exact_int(value.get("file_count"), label="archive inspection file_count")
    member_count = _exact_int(value.get("member_count"), label="archive inspection member_count")
    total_bytes = _exact_int(
        value.get("total_uncompressed_bytes"),
        label="archive inspection total_uncompressed_bytes",
    )
    if (
        value.get("schema_version") != "kernel_p_phase6_scan_archive_inspection_v1"
        or value.get("archive_kind") != "zip"
        or file_count != binding.expected_file_listing_count
        or not file_count <= member_count <= binding.archive_limits.max_member_count
        or not 0 < total_bytes <= binding.archive_limits.max_total_uncompressed_bytes
    ):
        raise ScanAuthorityReplacementAcquisitionError("archive inspection facts drifted")


def _validate_pair_manifest(
    value: Mapping[str, object],
    *,
    binding: ScanAuthorityReplacementSourceBinding,
    corpus_paths: set[str],
) -> tuple[set[tuple[str, str]], Mapping[str, tuple[str, ...]]]:
    _assert_exact_keys(
        value,
        frozenset({"dataset_id", "page_pair_count", "pairs", "schema_version"}),
        label="page-pair manifest",
    )
    pairs = _sequence(value.get("pairs"), label="page pairs")
    if (
        value.get("schema_version") != P6_Q01_SCAN_REPLACEMENT_PAGE_PAIR_MANIFEST_SCHEMA
        or value.get("dataset_id") != binding.dataset_id
        or _exact_int(value.get("page_pair_count"), label="page_pair_count") != len(pairs)
        or len(pairs) != binding.expected_page_pair_count
    ):
        raise ScanAuthorityReplacementAcquisitionError("page-pair manifest binding drifted")
    identities: set[tuple[str, str]] = set()
    ordered_identities: list[tuple[str, str]] = []
    group_pages: dict[str, list[str]] = {}
    referenced_paths: set[str] = set()
    for index, item in enumerate(pairs):
        pair = _mapping(item, label=f"page pairs[{index}]")
        _assert_exact_keys(
            pair,
            frozenset({"image_path", "page_id", "page_xml_path", "work_group"}),
            label=f"page pairs[{index}]",
        )
        work = _string(pair.get("work_group"), label=f"page pairs[{index}].work_group")
        page = _string(pair.get("page_id"), label=f"page pairs[{index}].page_id")
        image_path = _string(pair.get("image_path"), label=f"page pairs[{index}].image_path")
        xml_path = _string(pair.get("page_xml_path"), label=f"page pairs[{index}].page_xml_path")
        image_match = _IMAGE_RE.fullmatch(image_path)
        xml_match = _PAGE_XML_RE.fullmatch(xml_path)
        if (
            image_match is None
            or xml_match is None
            or image_match.group("work") != work
            or xml_match.group("work") != work
            or image_match.group("page") != page
            or xml_match.group("page") != page
            or image_path not in corpus_paths
            or xml_path not in corpus_paths
        ):
            raise ScanAuthorityReplacementAcquisitionError("page-pair reference drifted")
        identity = (work, page)
        if identity in identities:
            raise ScanAuthorityReplacementAcquisitionError("page-pair identity is duplicated")
        identities.add(identity)
        ordered_identities.append(identity)
        group_pages.setdefault(work, []).append(page)
        referenced_paths.update({image_path, xml_path})
    if ordered_identities != sorted(ordered_identities):
        raise ScanAuthorityReplacementAcquisitionError("page-pair canonical order drifted")
    if referenced_paths != corpus_paths:
        raise ScanAuthorityReplacementAcquisitionError("page-pair references are not closed")
    return identities, {group: tuple(sorted(pages)) for group, pages in sorted(group_pages.items())}


def _validate_work_group_manifest(
    value: Mapping[str, object],
    *,
    binding: ScanAuthorityReplacementSourceBinding,
    expected_group_pages: Mapping[str, tuple[str, ...]],
    expected_mapping: Mapping[str, _MappingRow],
) -> int:
    _assert_exact_keys(
        value,
        frozenset(
            {
                "alias_reconciliation",
                "dataset_id",
                "schema_version",
                "work_group_count",
                "work_groups",
            }
        ),
        label="work-group manifest",
    )
    alias = _mapping(value.get("alias_reconciliation"), label="alias reconciliation")
    if alias != {
        "corpus_directory": binding.expected_alias_corpus,
        "source_directory": binding.expected_alias_source,
        "status": "explicitly_reconciled",
    }:
        raise ScanAuthorityReplacementAcquisitionError("alias reconciliation drifted")
    groups = _sequence(value.get("work_groups"), label="work groups")
    count = _exact_int(value.get("work_group_count"), label="work_group_count")
    if (
        value.get("schema_version") != P6_Q01_SCAN_REPLACEMENT_WORK_GROUP_MANIFEST_SCHEMA
        or value.get("dataset_id") != binding.dataset_id
        or count != len(groups)
        or count != binding.expected_work_group_count
    ):
        raise ScanAuthorityReplacementAcquisitionError("work-group manifest binding drifted")
    observed: dict[str, tuple[str, ...]] = {}
    observed_order: list[str] = []
    alias_count = 0
    ppns: set[str] = set()
    for index, item in enumerate(groups):
        group = _mapping(item, label=f"work groups[{index}]")
        _assert_exact_keys(
            group,
            frozenset(
                {
                    "alias_applied",
                    "corpus_directory",
                    "page_count",
                    "page_ids",
                    "ppn",
                    "source_directory",
                    "source_url",
                }
            ),
            label=f"work groups[{index}]",
        )
        corpus_directory = _string(
            group.get("corpus_directory"), label=f"work groups[{index}].corpus_directory"
        )
        source_directory = _string(
            group.get("source_directory"), label=f"work groups[{index}].source_directory"
        )
        ppn = _string(group.get("ppn"), label=f"work groups[{index}].ppn")
        source_url = _string(group.get("source_url"), label=f"work groups[{index}].source_url")
        alias_applied = group.get("alias_applied")
        if type(alias_applied) is not bool:
            raise ScanAuthorityReplacementAcquisitionError("alias_applied must be boolean")
        pages = tuple(
            _string(page, label=f"work groups[{index}].page_ids")
            for page in _sequence(group.get("page_ids"), label=f"work groups[{index}].page_ids")
        )
        expected_row = expected_mapping.get(corpus_directory)
        if (
            _exact_int(group.get("page_count"), label=f"work groups[{index}].page_count")
            != len(pages)
            or pages != tuple(sorted(set(pages)))
            or ppn in ppns
            or expected_row is None
        ):
            raise ScanAuthorityReplacementAcquisitionError("work-group facts drifted")
        expected_alias = corpus_directory == binding.expected_alias_corpus
        assert expected_row is not None
        if (
            alias_applied is not expected_alias
            or source_directory != expected_row.source_directory
            or ppn != expected_row.ppn
            or source_url != expected_row.source_url
        ):
            raise ScanAuthorityReplacementAcquisitionError("work-group alias binding drifted")
        alias_count += int(alias_applied)
        ppns.add(ppn)
        if corpus_directory in observed:
            raise ScanAuthorityReplacementAcquisitionError("work group is duplicated")
        observed[corpus_directory] = pages
        observed_order.append(corpus_directory)
    if (
        alias_count != 1
        or observed_order != sorted(observed_order)
        or observed != dict(expected_group_pages)
        or frozenset(observed) != frozenset(expected_mapping)
    ):
        raise ScanAuthorityReplacementAcquisitionError("work-group page closure drifted")
    return count


def _verify_scan_authority_replacement_acquisition(
    destination: Path,
    *,
    binding: ScanAuthorityReplacementSourceBinding,
) -> ScanAuthorityReplacementAcquisitionResult:
    source_binding = binding
    _validate_binding(source_binding)
    root = _validate_runtime_root(Path(P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT))
    expected_destination = root.joinpath(*_QUARANTINE_RELATIVE_ROOT.parts, "acquired")
    lexical_destination = Path(os.path.abspath(destination))
    if lexical_destination != expected_destination:
        raise ScanAuthorityReplacementAcquisitionError(
            "acquisition destination is not the bound external runtime path"
        )
    _ensure_no_link_ancestors(lexical_destination, label="acquisition destination")
    _ensure_no_link_components(
        lexical_destination,
        root=root,
        label="acquisition destination",
    )
    destination = lexical_destination
    if _is_link_like(destination) or not destination.is_dir():
        raise ScanAuthorityReplacementAcquisitionError(
            "acquisition destination must be a directory"
        )
    acquisition_path = destination / "acquisition_manifest.json"
    acquisition = _load_json(acquisition_path, label="acquisition manifest")
    _assert_exact_keys(
        acquisition,
        frozenset(
            {
                "archive_runtime_relative_path",
                "archive_sha256",
                "archive_size_bytes",
                "corpus_file_count",
                "dataset_id",
                "evidence_sha256",
                "gate_id",
                "nonclaims",
                "page_pair_count",
                "record_id",
                "retrieved_at",
                "schema_version",
                "selector_file_sha256",
                "selector_semantic_sha256",
                "work_group_count",
            }
        ),
        label="acquisition manifest",
    )
    archive_binding = source_binding.by_key("OCR-D-GT-VD-SBB.zip")
    if (
        acquisition.get("schema_version") != P6_Q01_SCAN_REPLACEMENT_ACQUISITION_SCHEMA
        or acquisition.get("gate_id") != P6_Q01_SCAN_REPLACEMENT_ACQUISITION_GATE_ID
        or acquisition.get("dataset_id") != source_binding.dataset_id
        or acquisition.get("record_id") != source_binding.record_id
        or acquisition.get("selector_semantic_sha256") != source_binding.selector_semantic_sha256
        or acquisition.get("selector_file_sha256") != source_binding.selector_file_sha256
        or acquisition.get("nonclaims") != list(_NONCLAIMS)
        or acquisition.get("archive_runtime_relative_path")
        != (_QUARANTINE_RELATIVE_ROOT / f"{archive_binding.key}.verified").as_posix()
        or acquisition.get("archive_sha256") != archive_binding.sha256
        or acquisition.get("archive_size_bytes") != archive_binding.size_bytes
    ):
        raise ScanAuthorityReplacementAcquisitionError("acquisition manifest binding drifted")
    _validate_retrieved_at(acquisition.get("retrieved_at"))
    evidence_hashes = _mapping(acquisition.get("evidence_sha256"), label="evidence_sha256")
    if frozenset(evidence_hashes) != frozenset(_EXPECTED_EVIDENCE_FILES):
        raise ScanAuthorityReplacementAcquisitionError("acquisition evidence set drifted")
    evidence_root = destination / _EVIDENCE_DIRECTORY
    if _scan_regular_files(evidence_root, label="evidence directory") != set(
        _EXPECTED_EVIDENCE_FILES
    ):
        raise ScanAuthorityReplacementAcquisitionError("evidence output closure drifted")
    evidence_payloads: dict[str, Mapping[str, object]] = {}
    for name in _EXPECTED_EVIDENCE_FILES:
        expected = _string(evidence_hashes.get(name), label=f"evidence_sha256.{name}")
        if _SHA256_RE.fullmatch(expected) is None:
            raise ScanAuthorityReplacementAcquisitionError(f"evidence manifest drifted: {name}")
        evidence_payloads[name] = _load_json(
            evidence_root / name,
            label=name,
            expected_sha256=expected,
        )

    source_receipt = evidence_payloads["source_receipt.json"]
    if source_receipt != _expected_source_receipt_payload(source_binding):
        raise ScanAuthorityReplacementAcquisitionError("source receipt binding drifted")
    metadata_root = destination / _SOURCE_METADATA_DIRECTORY
    metadata_paths = _scan_regular_files(metadata_root, label="source metadata directory")
    expected_metadata_paths = {
        item.key for item in source_binding.files if not item.key.endswith(".zip")
    }
    if metadata_paths != expected_metadata_paths:
        raise ScanAuthorityReplacementAcquisitionError("source metadata closure drifted")
    source_metadata_files = {
        item.key: metadata_root / item.key
        for item in source_binding.files
        if not item.key.endswith(".zip")
    }
    for source_file in source_binding.files:
        if source_file.key.endswith(".zip"):
            continue
        _assert_bound_file(source_metadata_files[source_file.key], source_file)
    listed_paths, resolved_mapping = _load_source_metadata_facts(
        source_binding,
        paths=source_metadata_files,
    )
    archive_path = destination.parent / f"{archive_binding.key}.verified"
    derived_inspection, archive_entries = _read_bound_archive_inventory(
        archive_path,
        archive_binding,
        listed_paths=listed_paths,
        limits=source_binding.archive_limits,
    )

    archive_inspection = evidence_payloads["archive_inspection.json"]
    _validate_archive_inspection(archive_inspection, binding=source_binding)
    if archive_inspection != _inspection_payload(derived_inspection):
        raise ScanAuthorityReplacementAcquisitionError(
            "archive inspection differs from the verified archive"
        )

    corpus_manifest = evidence_payloads["corpus_file_manifest.json"]
    _assert_exact_keys(
        corpus_manifest,
        frozenset({"dataset_id", "file_count", "files", "schema_version"}),
        label="corpus file manifest",
    )
    files = _sequence(corpus_manifest.get("files"), label="corpus files")
    if (
        corpus_manifest.get("schema_version") != P6_Q01_SCAN_REPLACEMENT_CORPUS_FILE_MANIFEST_SCHEMA
        or corpus_manifest.get("dataset_id") != source_binding.dataset_id
        or _exact_int(corpus_manifest.get("file_count"), label="corpus file_count") != len(files)
        or files != list(archive_entries)
    ):
        raise ScanAuthorityReplacementAcquisitionError(
            "corpus file manifest differs from the verified archive"
        )
    expected_paths: set[str] = set()
    for index, raw_entry in enumerate(files):
        entry = _mapping(raw_entry, label=f"corpus files[{index}]")
        _assert_exact_keys(
            entry,
            frozenset({"path", "sha256", "size_bytes"}),
            label=f"corpus files[{index}]",
        )
        relative = _string(entry.get("path"), label=f"corpus files[{index}].path")
        relative_path = PurePosixPath(relative)
        if (
            relative_path.as_posix() != relative
            or relative.startswith("/")
            or ".." in relative_path.parts
            or relative in expected_paths
        ):
            raise ScanAuthorityReplacementAcquisitionError("corpus file manifest has duplicates")
        expected_paths.add(relative)
        path = destination.joinpath(_CORPUS_DIRECTORY, *relative_path.parts)
        size, _, sha256 = _hash_regular_file(
            path,
            expected_size=_exact_int(entry.get("size_bytes"), label=f"corpus files[{index}].size"),
        )
        if size != entry.get("size_bytes") or sha256 != entry.get("sha256"):
            raise ScanAuthorityReplacementAcquisitionError(f"corpus file drifted: {relative}")
    actual_paths = _scan_regular_files(destination / _CORPUS_DIRECTORY, label="corpus directory")
    if actual_paths != expected_paths:
        raise ScanAuthorityReplacementAcquisitionError("corpus output closure drifted")
    if len(files) != source_binding.expected_file_listing_count:
        raise ScanAuthorityReplacementAcquisitionError("corpus file count drifted")

    pair_manifest = evidence_payloads["page_pair_manifest.json"]
    work_manifest = evidence_payloads["work_group_manifest.json"]
    pair_identities, group_pages = _validate_pair_manifest(
        pair_manifest,
        binding=source_binding,
        corpus_paths=expected_paths,
    )
    pair_count = len(pair_identities)
    work_count = _validate_work_group_manifest(
        work_manifest,
        binding=source_binding,
        expected_group_pages=group_pages,
        expected_mapping=resolved_mapping,
    )
    if (
        pair_count != source_binding.expected_page_pair_count
        or work_count != source_binding.expected_work_group_count
        or acquisition.get("corpus_file_count") != len(files)
        or acquisition.get("page_pair_count") != pair_count
        or acquisition.get("work_group_count") != work_count
    ):
        raise ScanAuthorityReplacementAcquisitionError("acquisition count closure drifted")

    for path in destination.iterdir():
        if _is_link_like(path):
            raise ScanAuthorityReplacementAcquisitionError("acquisition top level contains a link")
    expected_top_files = {"acquisition_manifest.json"}
    actual_top_files = {path.name for path in destination.iterdir() if path.is_file()}
    actual_directories = {path.name for path in destination.iterdir() if path.is_dir()}
    if actual_top_files != expected_top_files or actual_directories != {
        _CORPUS_DIRECTORY,
        _EVIDENCE_DIRECTORY,
        _SOURCE_METADATA_DIRECTORY,
    }:
        raise ScanAuthorityReplacementAcquisitionError("acquisition top-level closure drifted")
    return ScanAuthorityReplacementAcquisitionResult(
        destination=destination,
        verified_archive_path=archive_path,
        corpus_file_count=len(files),
        page_pair_count=pair_count,
        work_group_count=work_count,
        acquisition_manifest_sha256=_manifest_hash(acquisition_path),
    )


def verify_scan_authority_replacement_acquisition_v1(
    destination: Path,
) -> ScanAuthorityReplacementAcquisitionResult:
    return _verify_scan_authority_replacement_acquisition(
        destination,
        binding=build_scan_authority_replacement_source_binding_v1(),
    )


def materialize_scan_authority_replacement_files_v1(
    *,
    runtime_root: Path = Path(P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT),
    retrieved_at: datetime | None = None,
) -> ScanAuthorityReplacementAcquisitionResult:
    binding = build_scan_authority_replacement_source_binding_v1()
    _validate_binding(binding)
    root = _validate_runtime_root(runtime_root)
    quarantine = root.joinpath(*_QUARANTINE_RELATIVE_ROOT.parts)
    _ensure_no_link_components(quarantine, root=root, label="quarantine directory")
    if _is_link_like(quarantine) or not quarantine.is_dir():
        raise ScanAuthorityReplacementAcquisitionError(
            "quarantine directory must already contain verified source files"
        )
    paths = {item.key: quarantine / f"{item.key}.verified" for item in binding.files}
    for item in binding.files:
        _assert_bound_file(paths[item.key], item)
    destination = quarantine / "acquired"
    _ensure_no_link_components(destination, root=root, label="acquisition destination")
    if destination.exists() or _is_link_like(destination):
        return _verify_scan_authority_replacement_acquisition(destination, binding=binding)
    staging = Path(tempfile.mkdtemp(prefix=".scan-acquisition-", dir=quarantine))
    try:
        result = _extract_and_build_manifests(
            binding,
            paths=paths,
            staging=staging,
            retrieved_at=retrieved_at or datetime.now(UTC),
        )
        staging.replace(destination)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    verified = _verify_scan_authority_replacement_acquisition(destination, binding=binding)
    if (
        verified.corpus_file_count != result.corpus_file_count
        or verified.page_pair_count != result.page_pair_count
        or verified.work_group_count != result.work_group_count
        or verified.acquisition_manifest_sha256 != result.acquisition_manifest_sha256
    ):
        raise ScanAuthorityReplacementAcquisitionError("promoted acquisition verification drifted")
    return verified


def acquire_scan_authority_replacement_v1(
    *,
    runtime_root: Path = Path(P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT),
    timeout_seconds: float = 300.0,
) -> ScanAuthorityReplacementAcquisitionResult:
    root = _validate_runtime_root(runtime_root)
    download_scan_authority_replacement_files_v1(
        runtime_root=root,
        timeout_seconds=timeout_seconds,
    )
    return materialize_scan_authority_replacement_files_v1(runtime_root=root)


__all__ = [
    "P6_Q01_SCAN_REPLACEMENT_ACQUISITION_GATE_ID",
    "P6_Q01_SCAN_REPLACEMENT_ACQUISITION_SCHEMA",
    "P6_Q01_SCAN_REPLACEMENT_RUNTIME_ROOT",
    "ScanAuthorityReplacementAcquisitionError",
    "ScanAuthorityReplacementAcquisitionResult",
    "ScanAuthorityReplacementFileBinding",
    "ScanAuthorityReplacementSourceBinding",
    "acquire_scan_authority_replacement_v1",
    "build_scan_authority_replacement_source_binding_v1",
    "download_scan_authority_replacement_files_v1",
    "materialize_scan_authority_replacement_files_v1",
    "verify_scan_authority_replacement_acquisition_v1",
]
