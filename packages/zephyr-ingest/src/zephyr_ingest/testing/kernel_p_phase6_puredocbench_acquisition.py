from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import shutil
import stat
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Buffer, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Final, cast

from zephyr_ingest.testing.kernel_p_phase6_puredocbench_terms_selector import (
    P6_Q01_PUREDOCBENCH_DATASET_ID,
    P6_Q01_PUREDOCBENCH_HF_REVISION,
)

P6_Q01_PUREDOCBENCH_ACQUISITION_SCHEMA: Final[str] = "kernel_p_phase6_puredocbench_acquisition_v1"
P6_Q01_PUREDOCBENCH_ACQUISITION_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ACQUISITION01"
)
P6_Q01_PUREDOCBENCH_PARTS_ROOT: Final[str] = (
    r"D:\Zephyr_Runtime-P\benchmarks\quarantine\puredocbench\1.0\parts"
)
P6_Q01_PUREDOCBENCH_CORPUS_ROOT: Final[str] = (
    r"E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\corpus"
)
P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT: Final[str] = (
    r"E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\evidence"
)
P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH: Final[Path] = (
    Path(__file__).resolve().parents[5]
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_puredocbench_acquisition_receipt.json"
)

_ARCHIVE_ROOT: Final[str] = "puredocbench-v1.0"
_MANIFEST_REL: Final[PurePosixPath] = PurePosixPath("manifests/release_manifest_1475.csv")
_EXPECTED_ARCHIVE_SHA256: Final[str] = (
    "598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524"
)
_EXPECTED_MANIFEST_NORMALIZED_SHA256: Final[str] = (
    "1b99b3bb37deeefca8b53c72871448cee6fe4a35aa3ad361108d2ce349abd195"
)
_EXPECTED_MANIFEST_RAW_SHA256: Final[str] = (
    "ab1f61b6a1b23eb310f53f4555f8ab0bcbacc53df9ec7a6f276ec611718faaf7"
)
_EXPECTED_PAGE_COUNT: Final[int] = 1_475
_COPY_CHUNK_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_MANIFEST_BYTES: Final[int] = 2 * 1024 * 1024
_MAX_MEMBERS: Final[int] = 20_000
_MAX_DOWNLOAD_ATTEMPTS: Final[int] = 4
_RESERVE_BYTES: Final[int] = 8 * 1024**3
_ALLOWED_DATA_DIRECTORIES: Final[frozenset[str]] = frozenset({"gt", "html", "images", "manifests"})
_ROOT_METADATA_FILES: Final[frozenset[str]] = frozenset(
    {
        "DATASET_CARD.md",
        "LICENSE",
        "README.md",
        "croissant.json",
        "dataset-metadata.json",
        "dataset-metadata.template.json",
        "datasets-metadata.json",
        "release_file_manifest_sha256.txt",
    }
)
_EXPECTED_ARCHIVE_MEMBER_COUNT: Final[int] = 7_772
_EXPECTED_ARCHIVE_REGULAR_FILE_COUNT: Final[int] = 7_384
_EXPECTED_ARCHIVE_DIRECTORY_COUNT: Final[int] = 388
_EXPECTED_EXTRACTED_SIZE_BYTES: Final[int] = 37_597_189_853
_EXPECTED_PINNED_EVIDENCE_SHA256: Final[Mapping[str, str]] = {
    "archive_inventory.json": "32c529fef668243a9d8a891d97b026e0795d3067e30f2876ae5135a9f5ff0a78",
    "archive_metadata.json": "b01352d0d264ccca5789213714d3ee93b7bd73c0bebc487bd472401e3b212fe7",
    "source_groups.json": "6d594cf9ba93309d02bd5431db75334f49175eeb87c5a2ce6f122cc89ef4ff62",
}
_ALLOWED_DOWNLOAD_HOSTS: Final[frozenset[str]] = frozenset({"huggingface.co"})
_ALLOWED_DOWNLOAD_HOST_SUFFIXES: Final[tuple[str, ...]] = (
    ".huggingface.co",
    ".hf.co",
)
_REQUIRED_MANIFEST_COLUMNS: Final[frozenset[str]] = frozenset(
    {"page_id", "gt_rel", "html_rel", "clean_rel", "digital_rel", "real_rel"}
)
_BASE_EVIDENCE_NAMES: Final[tuple[str, ...]] = (
    "acquisition_receipt.json",
    "archive_metadata.json",
    "archive_inventory.json",
    "source_groups.json",
)
_COMPLETE_EVIDENCE_NAMES: Final[tuple[str, ...]] = (
    *_BASE_EVIDENCE_NAMES,
    "cleanup_receipt.json",
)
_CLEANUP_INTENT_NAME: Final[str] = ".cleanup_intent.json"
_EVIDENCE_JSON_LIMITS: Final[Mapping[str, int]] = {
    "acquisition_receipt.json": 64_000,
    "archive_metadata.json": 64_000,
    "archive_inventory.json": 64_000,
    "cleanup_receipt.json": 64_000,
    "source_groups.json": 8_000_000,
}
_CLEANUP_INTENT_MAX_BYTES: Final[int] = 64_000
_NONCLAIMS: Final[tuple[str, ...]] = (
    "clean_slice_authority_not_claimed",
    "degraded_slice_authority_not_claimed",
    "digital_degradation_as_real_degradation_not_claimed",
    "evaluation_role_membership_not_claimed",
    "sealed_holdout_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "threshold_calibration_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class PureDocBenchAcquisitionError(ValueError):
    """Raised when the pinned acquisition cannot be completed safely."""


class _RetryableDownloadError(RuntimeError):
    pass


@dataclass(frozen=True)
class PureDocBenchArchivePart:
    name: str
    size_bytes: int
    sha256: str

    @property
    def download_url(self) -> str:
        quoted = urllib.parse.quote(self.name, safe="")
        return (
            "https://huggingface.co/datasets/zhihengli-casia/puredocbench/resolve/"
            f"{P6_Q01_PUREDOCBENCH_HF_REVISION}/{quoted}?download=true"
        )


@dataclass(frozen=True)
class PureDocBenchArchiveInventory:
    archive_sha256: str
    archive_size_bytes: int
    member_count: int
    regular_file_count: int
    directory_count: int
    extracted_size_bytes: int
    relative_paths: tuple[str, ...]


@dataclass(frozen=True)
class PureDocBenchAcquisitionLayout:
    parts_root: Path
    corpus_root: Path
    evidence_root: Path


@dataclass(frozen=True)
class PureDocBenchAcquisitionResult:
    corpus_root: Path
    evidence_root: Path
    page_count: int
    source_file_count: int
    archive_sha256: str
    deleted_archive_bytes: int


@dataclass(frozen=True)
class PureDocBenchAcquisitionVerification:
    corpus_file_count: int
    corpus_size_bytes: int
    source_group_count: int
    archive_sha256: str
    cleanup_complete: bool


@dataclass(frozen=True)
class _CanonicalJsonSnapshot:
    value: Mapping[str, object]
    size_bytes: int
    sha256: str


@dataclass(frozen=True)
class _ManifestSnapshot:
    text: str
    size_bytes: int
    raw_sha256: str
    normalized_sha256: str


@dataclass(frozen=True)
class _EvidenceSnapshot:
    files: Mapping[str, _CanonicalJsonSnapshot]

    def value(self, name: str) -> Mapping[str, object]:
        snapshot = self.files.get(name)
        if snapshot is None:
            raise PureDocBenchAcquisitionError(f"required evidence file is missing: {name}")
        return snapshot.value


_PARTS: Final[tuple[PureDocBenchArchivePart, ...]] = (
    PureDocBenchArchivePart(
        "pdb_full.tar.part-000",
        4_089_446_400,
        "9ebd7bec847c232c5d1aca391f24954683f5f82f8a7ca27056529370b9772a2f",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-001",
        4_089_446_400,
        "f9f3db9c5c46ea5903f0c514ce786e91210e5218f449e3d9e5afe37b796184e2",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-002",
        4_089_446_400,
        "7c6d0c8e08811c088dc0acd4d59a3389a5a3de2ef0a81eba7c58f40f989a8b90",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-003",
        4_089_446_400,
        "31778157b2aa21734712810bfd56460e97ae3d9c5b93adb7fc3752622345138e",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-004",
        4_089_446_400,
        "faa6b856e871746ff88d1904702124cf8832954e6e2b8d9c38603d04ca093da7",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-005",
        4_089_446_400,
        "97b1723189eff6475ed36d53e195acd8d63392761682c3025320adda8ca352e3",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-006",
        4_089_446_400,
        "5ccdde19c0094cd02b3c318857651a7f658833190f746afe95db809f3ab67d23",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-007",
        4_089_446_400,
        "179849c360dd90a763c35c5cc85d28a2d3f964899b8f33e0fab6b564b70c5551",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-008",
        4_089_446_400,
        "89643737968651246b88e79560e71cdaaebf8280131c466c410580ca63893bbe",
    ),
    PureDocBenchArchivePart(
        "pdb_full.tar.part-009",
        802_099_200,
        "2db230331214356efbdb4be97e3e15528ed92c17259e1dd063dbfb126c5aa84d",
    ),
)


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _sha256_file(path: Path, *, expected_size: int | None = None) -> tuple[int, str]:
    if path.is_symlink() or path.is_junction() or not path.is_file():
        raise PureDocBenchAcquisitionError(f"expected a regular file: {path.name}")
    digest = hashlib.sha256()
    size = 0
    try:
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1:
                raise PureDocBenchAcquisitionError(f"unsafe regular file: {path.name}")
            if expected_size is not None and opened.st_size != expected_size:
                raise PureDocBenchAcquisitionError(f"file size drifted: {path.name}")
            while chunk := stream.read(_COPY_CHUNK_BYTES):
                size += len(chunk)
                digest.update(chunk)
            closed = os.fstat(stream.fileno())
        current = path.stat()
    except PureDocBenchAcquisitionError:
        raise
    except OSError as exc:
        raise PureDocBenchAcquisitionError(f"cannot hash file: {path.name}") from exc
    if not os.path.samestat(opened, closed) or not os.path.samestat(closed, current):
        raise PureDocBenchAcquisitionError(f"file identity drifted: {path.name}")
    return size, digest.hexdigest()


def _validate_url(url: str) -> None:
    parsed = urllib.parse.urlsplit(url)
    host = (parsed.hostname or "").lower()
    if (
        parsed.scheme != "https"
        or parsed.username is not None
        or parsed.password is not None
        or not (
            host in _ALLOWED_DOWNLOAD_HOSTS
            or any(host.endswith(suffix) for suffix in _ALLOWED_DOWNLOAD_HOST_SUFFIXES)
        )
    ):
        raise PureDocBenchAcquisitionError("download resolved outside the pinned HTTPS host set")


def _assert_part(path: Path, part: PureDocBenchArchivePart) -> None:
    size, sha256 = _sha256_file(path, expected_size=part.size_bytes)
    if (size, sha256) != (part.size_bytes, part.sha256):
        raise PureDocBenchAcquisitionError(f"archive part identity drifted: {part.name}")


def _download_part_once(part: PureDocBenchArchivePart, partial: Path, *, timeout: float) -> None:
    if partial.is_symlink() or partial.is_junction():
        raise PureDocBenchAcquisitionError(f"partial download is linked: {part.name}")
    partial.parent.mkdir(parents=True, exist_ok=True)
    try:
        with partial.open("ab") as stream:
            initial = stream.tell()
            if initial > part.size_bytes:
                raise PureDocBenchAcquisitionError(f"partial download is oversized: {part.name}")
            if initial == part.size_bytes:
                return
            headers = {"User-Agent": "Zephyr-P6-Q01-PureDocBench-Acquisition/1"}
            if initial:
                headers["Range"] = f"bytes={initial}-"
            request = urllib.request.Request(part.download_url, headers=headers)
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
                _validate_url(cast("str", response.geturl()))
                status = response.getcode()
                remaining = part.size_bytes - initial
                content_length = response.headers.get("Content-Length")
                if content_length is not None and int(content_length) != remaining:
                    raise PureDocBenchAcquisitionError(f"Content-Length drifted: {part.name}")
                if initial:
                    expected_range = f"bytes {initial}-{part.size_bytes - 1}/{part.size_bytes}"
                    if status != 206 or response.headers.get("Content-Range") != expected_range:
                        raise PureDocBenchAcquisitionError(
                            f"server rejected strict range resume: {part.name}"
                        )
                if not initial and status != 200:
                    raise PureDocBenchAcquisitionError(
                        f"unexpected HTTP status {status}: {part.name}"
                    )
                size = initial
                while chunk := response.read(_COPY_CHUNK_BYTES):
                    size += len(chunk)
                    if size > part.size_bytes:
                        raise PureDocBenchAcquisitionError(
                            f"download exceeded expected size: {part.name}"
                        )
                    if stream.write(chunk) != len(chunk):
                        raise PureDocBenchAcquisitionError(
                            f"partial write was incomplete: {part.name}"
                        )
            stream.flush()
            os.fsync(stream.fileno())
        if size != part.size_bytes:
            raise _RetryableDownloadError(part.name)
    except PureDocBenchAcquisitionError:
        raise
    except urllib.error.HTTPError as exc:
        if exc.code in {408, 425, 429} or 500 <= exc.code <= 599:
            raise _RetryableDownloadError(part.name) from exc
        raise PureDocBenchAcquisitionError(
            f"download returned HTTP {exc.code}: {part.name}"
        ) from exc
    except (OSError, urllib.error.URLError) as exc:
        raise _RetryableDownloadError(part.name) from exc


def download_puredocbench_archive_part_v1(
    part: PureDocBenchArchivePart, root: Path, *, timeout: float
) -> Path:
    verified = root / f"{part.name}.verified"
    partial = root / f".{part.name}.partial"
    if verified.exists():
        _assert_part(verified, part)
        return verified
    for attempt in range(_MAX_DOWNLOAD_ATTEMPTS):
        try:
            _download_part_once(part, partial, timeout=timeout)
            size, sha256 = _sha256_file(partial, expected_size=part.size_bytes)
            if (size, sha256) != (part.size_bytes, part.sha256):
                partial.unlink()
                raise PureDocBenchAcquisitionError(f"downloaded part checksum drifted: {part.name}")
            partial.replace(verified)
            _assert_part(verified, part)
            return verified
        except _RetryableDownloadError as exc:
            if attempt + 1 == _MAX_DOWNLOAD_ATTEMPTS:
                raise PureDocBenchAcquisitionError(
                    f"download retry budget exhausted: {part.name}"
                ) from exc
            time.sleep(2**attempt)
    raise AssertionError("unreachable")


class _SplitPartReader(io.RawIOBase):
    def __init__(self, paths: Sequence[Path]) -> None:
        super().__init__()
        self._paths = tuple(paths)
        self._index = 0
        self._stream: io.BufferedReader | None = None

    def readable(self) -> bool:
        return True

    def _advance(self) -> bool:
        if self._stream is not None:
            self._stream.close()
            self._stream = None
        if self._index >= len(self._paths):
            return False
        path = self._paths[self._index]
        self._index += 1
        if path.is_symlink() or path.is_junction() or not path.is_file():
            raise PureDocBenchAcquisitionError(f"unsafe archive part: {path.name}")
        self._stream = path.open("rb")
        return True

    def readinto(self, buffer: Buffer) -> int:
        view = memoryview(buffer).cast("B")
        total = 0
        while total < len(view):
            if self._stream is None and not self._advance():
                break
            assert self._stream is not None
            count = self._stream.readinto(view[total:])
            if count == 0:
                self._advance()
                continue
            total += count
        return total

    def close(self) -> None:
        if self._stream is not None:
            self._stream.close()
            self._stream = None
        super().close()


class _HashingReader(io.RawIOBase):
    def __init__(self, raw: _SplitPartReader) -> None:
        super().__init__()
        self._raw = raw
        self.digest = hashlib.sha256()
        self.size = 0

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Buffer) -> int:
        count = self._raw.readinto(buffer)
        if count:
            chunk = memoryview(buffer).cast("B")[:count]
            self.digest.update(chunk)
            self.size += count
        return count

    def close(self) -> None:
        self._raw.close()
        super().close()


def _safe_member_path(name: str, *, archive_root: str) -> PurePosixPath:
    if "\\" in name or "\x00" in name:
        raise PureDocBenchAcquisitionError("tar member contains an unsafe separator")
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts or not path.parts:
        raise PureDocBenchAcquisitionError(f"tar member escapes archive root: {name}")
    if path.parts[0] != archive_root:
        raise PureDocBenchAcquisitionError(f"unexpected tar root: {name}")
    if len(path.parts) > 1:
        top_level = path.parts[1]
        metadata_file = len(path.parts) == 2 and top_level in _ROOT_METADATA_FILES
        data_member = top_level in _ALLOWED_DATA_DIRECTORIES
        if not metadata_file and not data_member:
            raise PureDocBenchAcquisitionError(f"unexpected top-level member: {name}")
    return path


def inspect_puredocbench_split_tar_v1(
    paths: Sequence[Path],
    *,
    expected_archive_sha256: str,
    archive_root: str,
) -> PureDocBenchArchiveInventory:
    relative_paths: list[str] = []
    seen: set[str] = set()
    regular_files = 0
    directories = 0
    extracted_bytes = 0
    with _HashingReader(_SplitPartReader(paths)) as hashed:
        buffered = io.BufferedReader(hashed, buffer_size=_COPY_CHUNK_BYTES)
        try:
            with tarfile.open(fileobj=buffered, mode="r|") as archive:
                for member in archive:
                    path = _safe_member_path(member.name, archive_root=archive_root)
                    normalized = path.as_posix().rstrip("/")
                    if normalized in seen:
                        raise PureDocBenchAcquisitionError(f"duplicate tar member: {normalized}")
                    seen.add(normalized)
                    if len(seen) > _MAX_MEMBERS:
                        raise PureDocBenchAcquisitionError("tar member limit exceeded")
                    if member.isdir():
                        directories += 1
                    elif member.isreg():
                        regular_files += 1
                        extracted_bytes += member.size
                    else:
                        raise PureDocBenchAcquisitionError(
                            f"non-regular tar member rejected: {normalized}"
                        )
                    relative_paths.append(normalized)
            while buffered.read(_COPY_CHUNK_BYTES):
                pass
        except (tarfile.TarError, OSError) as exc:
            raise PureDocBenchAcquisitionError("split tar cannot be inspected") from exc
        finally:
            buffered.close()
        observed_sha256 = hashed.digest.hexdigest()
        observed_size = hashed.size
    if observed_sha256 != expected_archive_sha256:
        raise PureDocBenchAcquisitionError("reconstructed archive SHA256 drifted")
    return PureDocBenchArchiveInventory(
        archive_sha256=observed_sha256,
        archive_size_bytes=observed_size,
        member_count=len(seen),
        regular_file_count=regular_files,
        directory_count=directories,
        extracted_size_bytes=extracted_bytes,
        relative_paths=tuple(relative_paths),
    )


def extract_puredocbench_split_tar_v1(
    paths: Sequence[Path],
    *,
    staging_root: Path,
    archive_root: str,
) -> Mapping[str, tuple[int, str]]:
    if staging_root.exists() or staging_root.is_symlink() or staging_root.is_junction():
        raise PureDocBenchAcquisitionError("staging root must not pre-exist")
    staging_root.mkdir(parents=True)
    hashes: dict[str, tuple[int, str]] = {}
    try:
        with _SplitPartReader(paths) as raw:
            buffered = io.BufferedReader(raw, buffer_size=_COPY_CHUNK_BYTES)
            with tarfile.open(fileobj=buffered, mode="r|") as archive:
                for member in archive:
                    relative = _safe_member_path(member.name, archive_root=archive_root)
                    target = staging_root.joinpath(*relative.parts)
                    if member.isdir():
                        target.mkdir(parents=True, exist_ok=True)
                        continue
                    if not member.isreg():
                        raise PureDocBenchAcquisitionError(
                            f"non-regular tar member rejected: {member.name}"
                        )
                    target.parent.mkdir(parents=True, exist_ok=True)
                    source = archive.extractfile(member)
                    if source is None:
                        raise PureDocBenchAcquisitionError(
                            f"tar member has no readable content: {member.name}"
                        )
                    digest = hashlib.sha256()
                    written = 0
                    with target.open("xb") as output:
                        while chunk := source.read(_COPY_CHUNK_BYTES):
                            written += len(chunk)
                            if written > member.size:
                                raise PureDocBenchAcquisitionError(
                                    f"tar member exceeded declared size: {member.name}"
                                )
                            digest.update(chunk)
                            if output.write(chunk) != len(chunk):
                                raise PureDocBenchAcquisitionError(
                                    f"tar member write was incomplete: {member.name}"
                                )
                        output.flush()
                        os.fsync(output.fileno())
                    if written != member.size:
                        raise PureDocBenchAcquisitionError(
                            f"tar member was truncated: {member.name}"
                        )
                    hashes[relative.as_posix()] = (written, digest.hexdigest())
        return hashes
    except Exception:
        shutil.rmtree(staging_root, ignore_errors=True)
        raise


def _safe_manifest_rel(value: str, *, label: str) -> PurePosixPath:
    if not value or "\\" in value or "\x00" in value:
        raise PureDocBenchAcquisitionError(f"unsafe {label}")
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts:
        raise PureDocBenchAcquisitionError(f"unsafe {label}")
    return path


def _load_manifest_snapshot(path: Path) -> _ManifestSnapshot:
    if path.is_symlink() or path.is_junction() or not path.is_file():
        raise PureDocBenchAcquisitionError("release manifest must be a regular file")
    try:
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1:
                raise PureDocBenchAcquisitionError("release manifest is unsafe")
            raw = stream.read(_MAX_MANIFEST_BYTES + 1)
            closed = os.fstat(stream.fileno())
        current = path.stat()
    except PureDocBenchAcquisitionError:
        raise
    except OSError as exc:
        raise PureDocBenchAcquisitionError("release manifest cannot be read") from exc
    if len(raw) > _MAX_MANIFEST_BYTES:
        raise PureDocBenchAcquisitionError("release manifest exceeds the size limit")
    if (
        not os.path.samestat(opened, closed)
        or not os.path.samestat(closed, current)
        or opened.st_size != len(raw)
        or closed.st_size != len(raw)
        or current.st_size != len(raw)
    ):
        raise PureDocBenchAcquisitionError("release manifest identity drifted")
    try:
        text = raw.decode("utf-8")
    except UnicodeError as exc:
        raise PureDocBenchAcquisitionError("release manifest cannot be read") from exc
    normalized = text.replace("\r\n", "\n").replace("\r", "\n").encode("utf-8")
    return _ManifestSnapshot(
        text=text,
        size_bytes=len(raw),
        raw_sha256=hashlib.sha256(raw).hexdigest(),
        normalized_sha256=hashlib.sha256(normalized).hexdigest(),
    )


def _revalidate_manifest_snapshot(path: Path, expected: _ManifestSnapshot) -> None:
    if _load_manifest_snapshot(path) != expected:
        raise PureDocBenchAcquisitionError("release manifest drifted during verification")


def validate_puredocbench_release_manifest_v1(
    release_root: Path,
    *,
    extracted_hashes: Mapping[str, tuple[int, str]],
    archive_root: str,
    manifest_rel: PurePosixPath,
    expected_page_count: int,
    expected_manifest_sha256: str,
) -> tuple[Mapping[str, object], ...]:
    manifest_path = release_root.joinpath(*manifest_rel.parts)
    manifest = _load_manifest_snapshot(manifest_path)
    if manifest.normalized_sha256 != expected_manifest_sha256:
        raise PureDocBenchAcquisitionError("release manifest SHA256 drifted")
    try:
        stream = io.StringIO(manifest.text, newline="")
        reader = csv.DictReader(stream)
        if reader.fieldnames is None or not _REQUIRED_MANIFEST_COLUMNS.issubset(reader.fieldnames):
            raise PureDocBenchAcquisitionError("release manifest columns drifted")
        rows = list(reader)
    except PureDocBenchAcquisitionError:
        raise
    except (csv.Error, OSError, UnicodeError) as exc:
        raise PureDocBenchAcquisitionError("release manifest cannot be parsed") from exc
    if len(rows) != expected_page_count:
        raise PureDocBenchAcquisitionError("release manifest page count drifted")
    groups: list[Mapping[str, object]] = []
    seen_pages: set[str] = set()
    seen_paths: dict[str, set[str]] = {
        "gt": set(),
        "html": set(),
        "clean": set(),
        "digital_degraded": set(),
        "real_degraded": set(),
    }
    for row in rows:
        page_id = row["page_id"]
        if page_id in seen_pages:
            raise PureDocBenchAcquisitionError(f"duplicate page_id: {page_id}")
        seen_pages.add(page_id)
        bindings = {
            "gt": PurePosixPath("gt") / _safe_manifest_rel(row["gt_rel"], label="gt_rel"),
            "html": PurePosixPath("html") / _safe_manifest_rel(row["html_rel"], label="html_rel"),
            "clean": PurePosixPath("images/clean")
            / _safe_manifest_rel(row["clean_rel"], label="clean_rel"),
            "digital_degraded": PurePosixPath("images/digital_degraded")
            / _safe_manifest_rel(row["digital_rel"], label="digital_rel"),
            "real_degraded": PurePosixPath("images/real_degraded")
            / _safe_manifest_rel(row["real_rel"], label="real_rel"),
        }
        files: dict[str, object] = {}
        for kind, relative in bindings.items():
            if relative.as_posix() in seen_paths[kind]:
                raise PureDocBenchAcquisitionError(
                    f"duplicate {kind} source path: {relative.as_posix()}"
                )
            seen_paths[kind].add(relative.as_posix())
            archive_relative = PurePosixPath(archive_root) / relative
            identity = extracted_hashes.get(archive_relative.as_posix())
            path = release_root.joinpath(*relative.parts)
            if identity is None or not path.is_file() or path.is_symlink() or path.is_junction():
                raise PureDocBenchAcquisitionError(
                    f"manifest source file is missing or unsafe: {relative.as_posix()}"
                )
            files[kind] = {
                "path": relative.as_posix(),
                "size_bytes": identity[0],
                "sha256": identity[1],
            }
        gt_path = release_root.joinpath(*bindings["gt"].parts)
        try:
            gt = json.loads(gt_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError, UnicodeError) as exc:
            raise PureDocBenchAcquisitionError(
                f"GT JSON is invalid: {bindings['gt'].as_posix()}"
            ) from exc
        if not isinstance(gt, dict):
            raise PureDocBenchAcquisitionError("GT JSON must be an object")
        gt_mapping = cast("Mapping[str, object]", gt)
        layout_value = gt_mapping.get("layout_dets")
        if not isinstance(layout_value, list):
            raise PureDocBenchAcquisitionError("GT JSON lacks layout_dets")
        if not isinstance(gt_mapping.get("page_info"), dict):
            raise PureDocBenchAcquisitionError("GT JSON lacks page_info")
        layout_dets = cast("list[object]", layout_value)
        for expected_anno_id, item in enumerate(layout_dets):
            if not isinstance(item, dict):
                raise PureDocBenchAcquisitionError("GT layout item must be an object")
            annotation = cast("Mapping[str, object]", item)
            anno_id = annotation.get("anno_id")
            if type(anno_id) is not int or anno_id != expected_anno_id:
                raise PureDocBenchAcquisitionError("GT anno_id sequence drifted")
        groups.append({"page_id": page_id, "files": files})
    if any(len(paths) != expected_page_count for paths in seen_paths.values()):
        raise PureDocBenchAcquisitionError("release track path counts drifted")
    return tuple(groups)


def _write_json(path: Path, value: object) -> str:
    payload = _canonical_json_bytes(value)
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.partial")
    if partial.exists() or partial.is_symlink() or partial.is_junction():
        if partial.is_symlink() or partial.is_junction() or not partial.is_file():
            raise PureDocBenchAcquisitionError(f"unsafe stale JSON partial: {partial.name}")
        partial.unlink()
    with partial.open("xb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    partial.replace(path)
    return hashlib.sha256(payload).hexdigest()


def _validate_authorized_layout(layout: PureDocBenchAcquisitionLayout) -> None:
    if os.name != "nt":
        raise PureDocBenchAcquisitionError("authorized PureDocBench acquisition is Windows-only")
    expected = PureDocBenchAcquisitionLayout(
        parts_root=Path(P6_Q01_PUREDOCBENCH_PARTS_ROOT),
        corpus_root=Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT),
        evidence_root=Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT),
    )
    for actual, required, label in (
        (layout.parts_root, expected.parts_root, "parts_root"),
        (layout.corpus_root, expected.corpus_root, "corpus_root"),
        (layout.evidence_root, expected.evidence_root, "evidence_root"),
    ):
        if actual.resolve(strict=False) != required.resolve(strict=False):
            raise PureDocBenchAcquisitionError(f"{label} is not the authorized runtime path")
    if layout.parts_root.drive.casefold() == layout.corpus_root.drive.casefold():
        raise PureDocBenchAcquisitionError("parts and corpus must remain on separate volumes")


def _storage_preflight(layout: PureDocBenchAcquisitionLayout) -> None:
    layout.parts_root.mkdir(parents=True, exist_ok=True)
    layout.corpus_root.parent.mkdir(parents=True, exist_ok=True)
    combined = layout.parts_root / "pdb_full.tar"
    if combined.exists() or combined.is_symlink() or combined.is_junction():
        raise PureDocBenchAcquisitionError("combined archive is forbidden")
    missing = sum(
        part.size_bytes
        for part in _PARTS
        if not (layout.parts_root / f"{part.name}.verified").exists()
    )
    archive_bytes = sum(part.size_bytes for part in _PARTS)
    if shutil.disk_usage(layout.parts_root).free < missing + _RESERVE_BYTES:
        raise PureDocBenchAcquisitionError("parts volume lacks required free space")
    if shutil.disk_usage(layout.corpus_root.parent).free < archive_bytes + _RESERVE_BYTES:
        raise PureDocBenchAcquisitionError("corpus volume lacks required free space")


def cleanup_puredocbench_verified_parts_v1(
    paths: Sequence[Path],
    *,
    parts_root: Path,
    allow_already_deleted: bool = False,
) -> int:
    deleted = 0
    root = parts_root.resolve(strict=True)
    for path in paths:
        if path.parent.resolve(strict=True) != root:
            raise PureDocBenchAcquisitionError("cleanup target escaped parts root")
    expected = {path.name for path in paths}
    observed = {item.name for item in parts_root.iterdir()}
    if (allow_already_deleted and not observed.issubset(expected)) or (
        not allow_already_deleted and observed != expected
    ):
        raise PureDocBenchAcquisitionError("archive cleanup set does not match verified parts")
    for path in paths:
        if allow_already_deleted and not path.exists():
            continue
        if path.is_symlink() or path.is_junction() or not path.is_file():
            raise PureDocBenchAcquisitionError(f"cleanup target is unsafe: {path.name}")
        size = path.stat().st_size
        path.unlink()
        deleted += size
    leftovers = sorted(item.name for item in parts_root.iterdir())
    if leftovers:
        raise PureDocBenchAcquisitionError("archive cleanup left part files behind")
    return deleted


def _cleanup_receipt_payload(*, deleted_archive_bytes: int) -> Mapping[str, object]:
    return {
        "schema_version": "kernel_p_phase6_puredocbench_archive_cleanup_v1",
        "deleted_part_count": len(_PARTS),
        "deleted_archive_bytes": deleted_archive_bytes,
        "parts_remaining": 0,
        "combined_archive_materialized": False,
        "corpus_promoted": True,
    }


def _validate_cleanup_receipt(value: Mapping[str, object]) -> None:
    expected = _cleanup_receipt_payload(
        deleted_archive_bytes=sum(part.size_bytes for part in _PARTS)
    )
    if value != expected:
        raise PureDocBenchAcquisitionError("cleanup receipt drifted")


def _validate_base_evidence_snapshot(evidence: _EvidenceSnapshot) -> None:
    if any(
        evidence.files[name].sha256 != expected_sha256
        for name, expected_sha256 in _EXPECTED_PINNED_EVIDENCE_SHA256.items()
    ):
        raise PureDocBenchAcquisitionError("pinned evidence commitment drifted")
    receipt = evidence.value("acquisition_receipt.json")
    expected_receipt_keys = {
        "schema_version",
        "gate_id",
        "dataset_id",
        "hf_revision",
        "acquired_at",
        "archive_sha256",
        "archive_size_bytes",
        "archive_inventory_sha256",
        "archive_metadata_sha256",
        "source_groups_sha256",
        "source_group_count",
        "source_file_count",
        "combined_archive_materialized",
        "authority_granted",
        "provider_executed",
        "nonclaims",
    }
    if set(receipt) != expected_receipt_keys:
        raise PureDocBenchAcquisitionError("acquisition receipt keys drifted")
    expected_scalars: Mapping[str, object] = {
        "schema_version": P6_Q01_PUREDOCBENCH_ACQUISITION_SCHEMA,
        "gate_id": P6_Q01_PUREDOCBENCH_ACQUISITION_GATE_ID,
        "dataset_id": P6_Q01_PUREDOCBENCH_DATASET_ID,
        "hf_revision": P6_Q01_PUREDOCBENCH_HF_REVISION,
        "archive_sha256": _EXPECTED_ARCHIVE_SHA256,
        "archive_size_bytes": sum(part.size_bytes for part in _PARTS),
        "archive_inventory_sha256": _EXPECTED_PINNED_EVIDENCE_SHA256["archive_inventory.json"],
        "archive_metadata_sha256": _EXPECTED_PINNED_EVIDENCE_SHA256["archive_metadata.json"],
        "source_groups_sha256": _EXPECTED_PINNED_EVIDENCE_SHA256["source_groups.json"],
        "source_group_count": _EXPECTED_PAGE_COUNT,
        "source_file_count": _EXPECTED_PAGE_COUNT * 5,
        "combined_archive_materialized": False,
        "authority_granted": False,
        "provider_executed": False,
        "nonclaims": list(_NONCLAIMS),
    }
    if any(receipt.get(key) != value for key, value in expected_scalars.items()) or not isinstance(
        receipt.get("acquired_at"), str
    ):
        raise PureDocBenchAcquisitionError("acquisition receipt facts drifted")
    inventory = evidence.value("archive_inventory.json")
    expected_inventory_keys = {
        "schema_version",
        "archive_sha256",
        "archive_size_bytes",
        "member_count",
        "regular_file_count",
        "directory_count",
        "extracted_size_bytes",
    }
    if set(inventory) != expected_inventory_keys or any(
        inventory.get(key) != value
        for key, value in {
            "schema_version": "kernel_p_phase6_puredocbench_archive_inventory_v1",
            "archive_sha256": _EXPECTED_ARCHIVE_SHA256,
            "archive_size_bytes": sum(part.size_bytes for part in _PARTS),
            "member_count": _EXPECTED_ARCHIVE_MEMBER_COUNT,
            "regular_file_count": _EXPECTED_ARCHIVE_REGULAR_FILE_COUNT,
            "directory_count": _EXPECTED_ARCHIVE_DIRECTORY_COUNT,
            "extracted_size_bytes": _EXPECTED_EXTRACTED_SIZE_BYTES,
        }.items()
    ):
        raise PureDocBenchAcquisitionError("archive inventory facts drifted")
    metadata = evidence.value("archive_metadata.json")
    metadata_files = _exact_mapping(metadata.get("files"), label="archive metadata files")
    if (
        set(metadata) != {"schema_version", "file_count", "files"}
        or metadata.get("schema_version") != "kernel_p_phase6_puredocbench_archive_metadata_v1"
        or metadata.get("file_count") != len(_ROOT_METADATA_FILES)
        or set(metadata_files) != set(_ROOT_METADATA_FILES)
    ):
        raise PureDocBenchAcquisitionError("archive metadata facts drifted")
    groups = evidence.value("source_groups.json")
    source_groups = _exact_sequence(groups.get("source_groups"), label="source_groups")
    if set(groups) != {"schema_version", "dataset_id", "source_group_count", "source_groups"} or (
        groups.get("schema_version") != "kernel_p_phase6_puredocbench_source_groups_v1"
        or groups.get("dataset_id") != P6_Q01_PUREDOCBENCH_DATASET_ID
        or groups.get("source_group_count") != _EXPECTED_PAGE_COUNT
        or len(source_groups) != _EXPECTED_PAGE_COUNT
    ):
        raise PureDocBenchAcquisitionError("source group evidence facts drifted")


def _cleanup_intent_payload(evidence: _EvidenceSnapshot) -> Mapping[str, object]:
    return {
        "schema_version": "kernel_p_phase6_puredocbench_cleanup_intent_v1",
        "archive_sha256": _EXPECTED_ARCHIVE_SHA256,
        "evidence_sha256": {name: evidence.files[name].sha256 for name in _BASE_EVIDENCE_NAMES},
        "parts": [
            {"name": part.name, "size_bytes": part.size_bytes, "sha256": part.sha256}
            for part in _PARTS
        ],
    }


def _load_and_validate_cleanup_intent(
    path: Path,
    *,
    evidence: _EvidenceSnapshot,
) -> _CanonicalJsonSnapshot:
    snapshot = _load_canonical_json_snapshot(path, max_bytes=_CLEANUP_INTENT_MAX_BYTES)
    if snapshot.value != _cleanup_intent_payload(evidence):
        raise PureDocBenchAcquisitionError("cleanup intent drifted")
    return snapshot


def _remove_cleanup_intent(path: Path, snapshot: _CanonicalJsonSnapshot) -> None:
    _revalidate_json_snapshot(path, snapshot, max_bytes=_CLEANUP_INTENT_MAX_BYTES)
    try:
        path.unlink()
    except OSError as exc:
        raise PureDocBenchAcquisitionError("cleanup intent cannot be removed") from exc


def _revalidate_base_evidence_snapshot(
    evidence_root: Path,
    evidence: _EvidenceSnapshot,
) -> None:
    for name in _BASE_EVIDENCE_NAMES:
        _revalidate_json_snapshot(
            evidence_root / name,
            evidence.files[name],
            max_bytes=_EVIDENCE_JSON_LIMITS[name],
        )


def _revalidate_complete_evidence_snapshot(
    evidence_root: Path,
    evidence: _EvidenceSnapshot,
) -> None:
    for name in _COMPLETE_EVIDENCE_NAMES:
        _revalidate_json_snapshot(
            evidence_root / name,
            evidence.files[name],
            max_bytes=_EVIDENCE_JSON_LIMITS[name],
        )


def _prepare_cleanup_intent(
    *,
    evidence_root: Path,
    evidence: _EvidenceSnapshot,
    parts_root: Path,
    part_paths: Sequence[Path],
) -> _CanonicalJsonSnapshot:
    intent_path = evidence_root / _CLEANUP_INTENT_NAME
    if intent_path.exists():
        intent = _load_and_validate_cleanup_intent(intent_path, evidence=evidence)
    else:
        expected_names = {path.name for path in part_paths}
        observed_names = {path.name for path in parts_root.iterdir()}
        if observed_names != expected_names:
            raise PureDocBenchAcquisitionError(
                "archive parts are missing without a valid cleanup intent"
            )
        for path, part in zip(part_paths, _PARTS, strict=True):
            _assert_part(path, part)
        _write_json(intent_path, _cleanup_intent_payload(evidence))
        intent = _load_and_validate_cleanup_intent(intent_path, evidence=evidence)
    _revalidate_base_evidence_snapshot(evidence_root, evidence)
    return intent


def _promote_directory(source: Path, target: Path) -> None:
    source.replace(target)


def _require_empty_safe_parts_root(parts_root: Path) -> None:
    if (
        parts_root.is_symlink()
        or parts_root.is_junction()
        or not parts_root.is_dir()
        or any(parts_root.iterdir())
    ):
        raise PureDocBenchAcquisitionError("archive part cleanup is incomplete or unsafe")


def _promoted_acquisition_result(
    *,
    active: PureDocBenchAcquisitionLayout,
    evidence: _EvidenceSnapshot,
) -> PureDocBenchAcquisitionResult:
    _validate_base_evidence_snapshot(evidence)
    acquisition_receipt = evidence.value("acquisition_receipt.json")
    archive_sha256 = _exact_string(
        acquisition_receipt.get("archive_sha256"), label="archive_sha256"
    )
    if archive_sha256 != _EXPECTED_ARCHIVE_SHA256:
        raise PureDocBenchAcquisitionError("promoted archive identity drifted")
    _verify_promoted_corpus(
        corpus_root=active.corpus_root,
        groups_payload=evidence.value("source_groups.json"),
        metadata_payload=evidence.value("archive_metadata.json"),
        expected_corpus_size=None,
    )
    return PureDocBenchAcquisitionResult(
        corpus_root=active.corpus_root,
        evidence_root=active.evidence_root,
        page_count=_EXPECTED_PAGE_COUNT,
        source_file_count=_EXPECTED_PAGE_COUNT * 5,
        archive_sha256=archive_sha256,
        deleted_archive_bytes=sum(part.size_bytes for part in _PARTS),
    )


def _resume_promoted_acquisition(
    *,
    active: PureDocBenchAcquisitionLayout,
    corpus_staging: Path,
    evidence_staging: Path,
) -> PureDocBenchAcquisitionResult | None:
    corpus_exists = active.corpus_root.exists()
    evidence_exists = active.evidence_root.exists()
    if not corpus_exists and not evidence_exists:
        return None
    if evidence_exists and not corpus_exists:
        raise PureDocBenchAcquisitionError("evidence exists without its promoted corpus")
    if not evidence_exists:
        evidence = _load_evidence_snapshot(
            evidence_staging,
            require_cleanup=False,
            require_exact_file_set=True,
        )
        _promoted_acquisition_result(active=active, evidence=evidence)
        _promote_directory(evidence_staging, active.evidence_root)
    if corpus_staging.exists():
        try:
            corpus_staging.rmdir()
        except OSError as exc:
            raise PureDocBenchAcquisitionError("stale corpus staging root is not empty") from exc
    evidence = _load_evidence_snapshot(
        active.evidence_root,
        require_cleanup=False,
        require_exact_file_set=False,
    )
    result = _promoted_acquisition_result(active=active, evidence=evidence)
    cleanup_path = active.evidence_root / "cleanup_receipt.json"
    intent_path = active.evidence_root / _CLEANUP_INTENT_NAME
    if cleanup_path.exists():
        allowed_after_cleanup = set(_COMPLETE_EVIDENCE_NAMES) | {_CLEANUP_INTENT_NAME}
        if _scan_regular_files(active.evidence_root, max_nodes=32) - allowed_after_cleanup:
            raise PureDocBenchAcquisitionError("unexpected evidence file blocks cleanup recovery")
        complete = _load_evidence_snapshot(
            active.evidence_root,
            require_cleanup=True,
            require_exact_file_set=not intent_path.exists(),
        )
        _validate_base_evidence_snapshot(complete)
        if any(complete.files[name] != evidence.files[name] for name in _BASE_EVIDENCE_NAMES):
            raise PureDocBenchAcquisitionError("evidence drifted during cleanup recovery")
        _validate_cleanup_receipt(complete.value("cleanup_receipt.json"))
        _require_empty_safe_parts_root(active.parts_root)
        if intent_path.exists():
            intent = _load_and_validate_cleanup_intent(intent_path, evidence=evidence)
            _remove_cleanup_intent(intent_path, intent)
        final = _load_evidence_snapshot(
            active.evidence_root,
            require_cleanup=True,
            require_exact_file_set=True,
        )
        _validate_base_evidence_snapshot(final)
        _validate_cleanup_receipt(final.value("cleanup_receipt.json"))
        if final != complete:
            raise PureDocBenchAcquisitionError("evidence drifted during cleanup recovery")
        return result
    allowed_before_cleanup = set(_BASE_EVIDENCE_NAMES) | {
        _CLEANUP_INTENT_NAME,
        ".cleanup_receipt.json.partial",
    }
    if _scan_regular_files(active.evidence_root, max_nodes=32) - allowed_before_cleanup:
        raise PureDocBenchAcquisitionError("unexpected evidence file blocks cleanup recovery")
    part_paths = tuple(active.parts_root / f"{part.name}.verified" for part in _PARTS)
    intent = _prepare_cleanup_intent(
        evidence_root=active.evidence_root,
        evidence=evidence,
        parts_root=active.parts_root,
        part_paths=part_paths,
    )
    cleanup_puredocbench_verified_parts_v1(
        part_paths,
        parts_root=active.parts_root,
        allow_already_deleted=True,
    )
    _write_json(
        cleanup_path,
        _cleanup_receipt_payload(deleted_archive_bytes=sum(part.size_bytes for part in _PARTS)),
    )
    _revalidate_base_evidence_snapshot(active.evidence_root, evidence)
    _remove_cleanup_intent(intent_path, intent)
    complete = _load_evidence_snapshot(
        active.evidence_root,
        require_cleanup=True,
        require_exact_file_set=True,
    )
    _validate_base_evidence_snapshot(complete)
    if any(complete.files[name] != evidence.files[name] for name in _BASE_EVIDENCE_NAMES):
        raise PureDocBenchAcquisitionError("evidence drifted during cleanup recovery")
    _validate_cleanup_receipt(complete.value("cleanup_receipt.json"))
    return result


def acquire_puredocbench_v1(
    *,
    layout: PureDocBenchAcquisitionLayout | None = None,
    timeout_seconds: float = 300.0,
) -> PureDocBenchAcquisitionResult:
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise PureDocBenchAcquisitionError("timeout_seconds must be finite and positive")
    active = layout or PureDocBenchAcquisitionLayout(
        parts_root=Path(P6_Q01_PUREDOCBENCH_PARTS_ROOT),
        corpus_root=Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT),
        evidence_root=Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT),
    )
    _validate_authorized_layout(active)
    corpus_staging = active.corpus_root.with_name(f".{active.corpus_root.name}.staging")
    evidence_staging = active.evidence_root.with_name(f".{active.evidence_root.name}.staging")
    resumed = _resume_promoted_acquisition(
        active=active,
        corpus_staging=corpus_staging,
        evidence_staging=evidence_staging,
    )
    if resumed is not None:
        return resumed
    _storage_preflight(active)
    part_paths = tuple(
        download_puredocbench_archive_part_v1(part, active.parts_root, timeout=timeout_seconds)
        for part in _PARTS
    )
    for path, part in zip(part_paths, _PARTS, strict=True):
        _assert_part(path, part)
    inventory = inspect_puredocbench_split_tar_v1(
        part_paths,
        expected_archive_sha256=_EXPECTED_ARCHIVE_SHA256,
        archive_root=_ARCHIVE_ROOT,
    )
    if evidence_staging.exists():
        raise PureDocBenchAcquisitionError("evidence staging root must not pre-exist")
    try:
        extracted = extract_puredocbench_split_tar_v1(
            part_paths,
            staging_root=corpus_staging,
            archive_root=_ARCHIVE_ROOT,
        )
        release_root = corpus_staging / _ARCHIVE_ROOT
        groups = validate_puredocbench_release_manifest_v1(
            release_root,
            extracted_hashes=extracted,
            archive_root=_ARCHIVE_ROOT,
            manifest_rel=_MANIFEST_REL,
            expected_page_count=_EXPECTED_PAGE_COUNT,
            expected_manifest_sha256=_EXPECTED_MANIFEST_NORMALIZED_SHA256,
        )
        expected_extracted_paths = {(PurePosixPath(_ARCHIVE_ROOT) / _MANIFEST_REL).as_posix()}
        metadata_files: dict[str, object] = {}
        for name in sorted(_ROOT_METADATA_FILES):
            archive_relative = (PurePosixPath(_ARCHIVE_ROOT) / name).as_posix()
            identity = extracted.get(archive_relative)
            if identity is None:
                raise PureDocBenchAcquisitionError(f"required archive metadata is missing: {name}")
            expected_extracted_paths.add(archive_relative)
            metadata_files[name] = {
                "size_bytes": identity[0],
                "sha256": identity[1],
            }
        for group in groups:
            files = cast("Mapping[str, object]", group["files"])
            for value in files.values():
                descriptor = cast("Mapping[str, object]", value)
                relative = _safe_manifest_rel(
                    cast("str", descriptor["path"]), label="source group path"
                )
                expected_extracted_paths.add((PurePosixPath(_ARCHIVE_ROOT) / relative).as_posix())
        if set(extracted) != expected_extracted_paths:
            raise PureDocBenchAcquisitionError(
                "extracted regular-file set differs from release manifest accounting"
            )
        evidence_staging.mkdir(parents=True)
        inventory_sha = _write_json(
            evidence_staging / "archive_inventory.json",
            {
                "schema_version": "kernel_p_phase6_puredocbench_archive_inventory_v1",
                "archive_sha256": inventory.archive_sha256,
                "archive_size_bytes": inventory.archive_size_bytes,
                "member_count": inventory.member_count,
                "regular_file_count": inventory.regular_file_count,
                "directory_count": inventory.directory_count,
                "extracted_size_bytes": inventory.extracted_size_bytes,
            },
        )
        groups_sha = _write_json(
            evidence_staging / "source_groups.json",
            {
                "schema_version": "kernel_p_phase6_puredocbench_source_groups_v1",
                "dataset_id": P6_Q01_PUREDOCBENCH_DATASET_ID,
                "source_group_count": len(groups),
                "source_groups": groups,
            },
        )
        metadata_sha = _write_json(
            evidence_staging / "archive_metadata.json",
            {
                "schema_version": "kernel_p_phase6_puredocbench_archive_metadata_v1",
                "file_count": len(metadata_files),
                "files": metadata_files,
            },
        )
        acquired_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        _write_json(
            evidence_staging / "acquisition_receipt.json",
            {
                "schema_version": P6_Q01_PUREDOCBENCH_ACQUISITION_SCHEMA,
                "gate_id": P6_Q01_PUREDOCBENCH_ACQUISITION_GATE_ID,
                "dataset_id": P6_Q01_PUREDOCBENCH_DATASET_ID,
                "hf_revision": P6_Q01_PUREDOCBENCH_HF_REVISION,
                "acquired_at": acquired_at,
                "archive_sha256": inventory.archive_sha256,
                "archive_size_bytes": inventory.archive_size_bytes,
                "archive_inventory_sha256": inventory_sha,
                "archive_metadata_sha256": metadata_sha,
                "source_groups_sha256": groups_sha,
                "source_group_count": len(groups),
                "source_file_count": len(groups) * 5,
                "combined_archive_materialized": False,
                "authority_granted": False,
                "provider_executed": False,
                "nonclaims": _NONCLAIMS,
            },
        )
        _promote_directory(release_root, active.corpus_root)
        try:
            corpus_staging.rmdir()
            _promote_directory(evidence_staging, active.evidence_root)
        except Exception:
            if active.corpus_root.exists() and not active.evidence_root.exists():
                corpus_staging.mkdir(exist_ok=True)
                _promote_directory(active.corpus_root, corpus_staging / _ARCHIVE_ROOT)
            raise
    except Exception:
        if not active.corpus_root.exists():
            shutil.rmtree(corpus_staging, ignore_errors=True)
        if not active.evidence_root.exists():
            shutil.rmtree(evidence_staging, ignore_errors=True)
        raise
    for path, part in zip(part_paths, _PARTS, strict=True):
        _assert_part(path, part)
    evidence = _load_evidence_snapshot(
        active.evidence_root,
        require_cleanup=False,
        require_exact_file_set=True,
    )
    _validate_base_evidence_snapshot(evidence)
    intent_path = active.evidence_root / _CLEANUP_INTENT_NAME
    intent = _prepare_cleanup_intent(
        evidence_root=active.evidence_root,
        evidence=evidence,
        parts_root=active.parts_root,
        part_paths=part_paths,
    )
    cleanup_puredocbench_verified_parts_v1(part_paths, parts_root=active.parts_root)
    deleted = sum(part.size_bytes for part in _PARTS)
    _write_json(
        active.evidence_root / "cleanup_receipt.json",
        _cleanup_receipt_payload(deleted_archive_bytes=deleted),
    )
    _revalidate_base_evidence_snapshot(active.evidence_root, evidence)
    _remove_cleanup_intent(intent_path, intent)
    complete = _load_evidence_snapshot(
        active.evidence_root,
        require_cleanup=True,
        require_exact_file_set=True,
    )
    _validate_base_evidence_snapshot(complete)
    _validate_cleanup_receipt(complete.value("cleanup_receipt.json"))
    return PureDocBenchAcquisitionResult(
        corpus_root=active.corpus_root,
        evidence_root=active.evidence_root,
        page_count=len(groups),
        source_file_count=len(groups) * 5,
        archive_sha256=inventory.archive_sha256,
        deleted_archive_bytes=deleted,
    )


def _reject_duplicate_json_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise PureDocBenchAcquisitionError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _stable_file_identity(before: os.stat_result, after: os.stat_result) -> bool:
    return (
        os.path.samestat(before, after)
        and before.st_mode == after.st_mode
        and before.st_nlink == after.st_nlink
        and before.st_size == after.st_size
        and before.st_mtime_ns == after.st_mtime_ns
        and before.st_ctime_ns == after.st_ctime_ns
    )


def _load_canonical_json_snapshot(path: Path, *, max_bytes: int) -> _CanonicalJsonSnapshot:
    try:
        path_before = path.lstat()
        if not stat.S_ISREG(path_before.st_mode) or path_before.st_nlink != 1:
            raise PureDocBenchAcquisitionError(
                f"control JSON must be a single-link regular file: {path.name}"
            )
        with path.open("rb") as stream:
            opened_before = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened_before.st_mode) or opened_before.st_nlink != 1:
                raise PureDocBenchAcquisitionError(
                    f"control JSON must be a single-link regular file: {path.name}"
                )
            if opened_before.st_size > max_bytes:
                raise PureDocBenchAcquisitionError(f"control JSON exceeds size limit: {path.name}")
            payload = stream.read(max_bytes + 1)
            opened_after = os.fstat(stream.fileno())
        path_after = path.lstat()
    except PureDocBenchAcquisitionError:
        raise
    except OSError as exc:
        raise PureDocBenchAcquisitionError(f"control JSON is invalid: {path.name}") from exc
    if (
        len(payload) > max_bytes
        or not _stable_file_identity(opened_before, opened_after)
        or not _stable_file_identity(path_before, path_after)
        or not os.path.samestat(opened_before, path_before)
        or not os.path.samestat(opened_after, path_after)
    ):
        raise PureDocBenchAcquisitionError(f"control JSON identity drifted: {path.name}")
    try:
        value = json.loads(payload, object_pairs_hook=_reject_duplicate_json_keys)
    except (json.JSONDecodeError, UnicodeError) as exc:
        raise PureDocBenchAcquisitionError(f"control JSON is invalid: {path.name}") from exc
    if not isinstance(value, dict):
        raise PureDocBenchAcquisitionError(f"control JSON must be an object: {path.name}")
    mapping = cast("Mapping[str, object]", value)
    if payload != _canonical_json_bytes(mapping):
        raise PureDocBenchAcquisitionError(f"control JSON is not canonical: {path.name}")
    return _CanonicalJsonSnapshot(
        value=mapping,
        size_bytes=len(payload),
        sha256=hashlib.sha256(payload).hexdigest(),
    )


def _load_evidence_snapshot(
    evidence_root: Path,
    *,
    require_cleanup: bool,
    require_exact_file_set: bool,
) -> _EvidenceSnapshot:
    names = _COMPLETE_EVIDENCE_NAMES if require_cleanup else _BASE_EVIDENCE_NAMES
    if evidence_root.is_symlink() or evidence_root.is_junction() or not evidence_root.is_dir():
        raise PureDocBenchAcquisitionError("evidence root is unsafe")
    if require_exact_file_set:
        observed = _scan_regular_files(evidence_root, max_nodes=32)
        if observed != set(names):
            raise PureDocBenchAcquisitionError("evidence file set drifted")
    return _EvidenceSnapshot(
        files={
            name: _load_canonical_json_snapshot(
                evidence_root / name,
                max_bytes=_EVIDENCE_JSON_LIMITS[name],
            )
            for name in names
        }
    )


def _revalidate_json_snapshot(
    path: Path, snapshot: _CanonicalJsonSnapshot, *, max_bytes: int
) -> None:
    if _load_canonical_json_snapshot(path, max_bytes=max_bytes) != snapshot:
        raise PureDocBenchAcquisitionError(f"control JSON drifted during verification: {path.name}")


def _exact_mapping(value: object, *, label: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise PureDocBenchAcquisitionError(f"{label} must be an object")
    return cast("Mapping[str, object]", value)


def _exact_sequence(value: object, *, label: str) -> Sequence[object]:
    if not isinstance(value, list):
        raise PureDocBenchAcquisitionError(f"{label} must be an array")
    return cast("Sequence[object]", value)


def _exact_string(value: object, *, label: str) -> str:
    if not isinstance(value, str):
        raise PureDocBenchAcquisitionError(f"{label} must be a string")
    return value


def _exact_int(value: object, *, label: str) -> int:
    if type(value) is not int:
        raise PureDocBenchAcquisitionError(f"{label} must be an integer")
    return value


def _scan_regular_files(root: Path, *, max_nodes: int = _MAX_MEMBERS) -> set[str]:
    if root.is_symlink() or root.is_junction() or not root.is_dir():
        raise PureDocBenchAcquisitionError("promoted corpus root is unsafe")
    observed: set[str] = set()
    pending: list[tuple[Path, PurePosixPath]] = [(root, PurePosixPath())]
    nodes = 0
    while pending:
        directory, relative = pending.pop()
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    nodes += 1
                    if nodes > max_nodes:
                        raise PureDocBenchAcquisitionError("promoted corpus node limit exceeded")
                    child_relative = relative / entry.name
                    if entry.is_symlink():
                        raise PureDocBenchAcquisitionError(
                            f"promoted corpus contains a link: {child_relative.as_posix()}"
                        )
                    if entry.is_dir(follow_symlinks=False):
                        pending.append((Path(entry.path), child_relative))
                    elif entry.is_file(follow_symlinks=False):
                        observed.add(child_relative.as_posix())
                    else:
                        raise PureDocBenchAcquisitionError(
                            f"promoted corpus contains a special node: {child_relative.as_posix()}"
                        )
        except PureDocBenchAcquisitionError:
            raise
        except OSError as exc:
            raise PureDocBenchAcquisitionError("promoted corpus cannot be scanned") from exc
    return observed


def _build_repository_receipt_from_snapshot(
    *,
    evidence: _EvidenceSnapshot,
    corpus_file_count: int,
    corpus_size: int,
    source_group_count: int,
) -> Mapping[str, object]:
    acquisition_receipt = evidence.value("acquisition_receipt.json")
    cleanup_receipt = evidence.value("cleanup_receipt.json")
    return {
        "schema_version": "kernel_p_phase6_puredocbench_acquisition_receipt_v1",
        "gate_id": P6_Q01_PUREDOCBENCH_ACQUISITION_GATE_ID,
        "dataset_id": P6_Q01_PUREDOCBENCH_DATASET_ID,
        "hf_revision": P6_Q01_PUREDOCBENCH_HF_REVISION,
        "archive_sha256": _exact_string(
            acquisition_receipt.get("archive_sha256"), label="archive_sha256"
        ),
        "corpus_file_count": corpus_file_count,
        "corpus_size_bytes": corpus_size,
        "source_group_count": source_group_count,
        "deleted_archive_bytes": _exact_int(
            cleanup_receipt.get("deleted_archive_bytes"), label="deleted_archive_bytes"
        ),
        "evidence_sha256": {name: evidence.files[name].sha256 for name in _COMPLETE_EVIDENCE_NAMES},
        "authority_granted": False,
        "provider_executed": False,
    }


def build_puredocbench_repository_receipt_v1(
    *,
    corpus_root: Path = Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT),
    evidence_root: Path = Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT),
    parts_root: Path = Path(P6_Q01_PUREDOCBENCH_PARTS_ROOT),
) -> Mapping[str, object]:
    evidence = _load_evidence_snapshot(
        evidence_root,
        require_cleanup=True,
        require_exact_file_set=True,
    )
    _validate_base_evidence_snapshot(evidence)
    _validate_cleanup_receipt(evidence.value("cleanup_receipt.json"))
    _require_empty_safe_parts_root(parts_root)
    corpus_file_count, corpus_size, source_group_count = _verify_promoted_corpus(
        corpus_root=corpus_root,
        groups_payload=evidence.value("source_groups.json"),
        metadata_payload=evidence.value("archive_metadata.json"),
        expected_corpus_size=None,
    )
    _revalidate_complete_evidence_snapshot(evidence_root, evidence)
    _require_empty_safe_parts_root(parts_root)
    return _build_repository_receipt_from_snapshot(
        evidence=evidence,
        corpus_file_count=corpus_file_count,
        corpus_size=corpus_size,
        source_group_count=source_group_count,
    )


def _verify_promoted_corpus(
    *,
    corpus_root: Path,
    groups_payload: Mapping[str, object],
    metadata_payload: Mapping[str, object],
    expected_corpus_size: int | None,
) -> tuple[int, int, int]:
    groups = _exact_sequence(groups_payload.get("source_groups"), label="source_groups")
    if len(groups) != _EXPECTED_PAGE_COUNT:
        raise PureDocBenchAcquisitionError("source group count drifted")
    metadata_files = _exact_mapping(metadata_payload.get("files"), label="archive metadata files")
    if set(metadata_files) != set(_ROOT_METADATA_FILES):
        raise PureDocBenchAcquisitionError("archive metadata file set drifted")
    expected_paths = {_MANIFEST_REL.as_posix()}
    corpus_size = 0
    for name, descriptor_value in metadata_files.items():
        descriptor = _exact_mapping(descriptor_value, label="archive metadata descriptor")
        if set(descriptor) != {"sha256", "size_bytes"}:
            raise PureDocBenchAcquisitionError("archive metadata descriptor keys drifted")
        expected_size = _exact_int(
            descriptor.get("size_bytes"), label="archive metadata size_bytes"
        )
        expected_sha = _exact_string(descriptor.get("sha256"), label="archive metadata sha256")
        size, sha256 = _sha256_file(corpus_root / name, expected_size=expected_size)
        if (size, sha256) != (expected_size, expected_sha):
            raise PureDocBenchAcquisitionError("archive metadata identity drifted")
        expected_paths.add(name)
        corpus_size += size
    for group_value in groups:
        group = _exact_mapping(group_value, label="source group")
        files = _exact_mapping(group.get("files"), label="source group files")
        if set(files) != {"gt", "html", "clean", "digital_degraded", "real_degraded"}:
            raise PureDocBenchAcquisitionError("source group file kinds drifted")
        for descriptor_value in files.values():
            descriptor = _exact_mapping(descriptor_value, label="source descriptor")
            if set(descriptor) != {"path", "sha256", "size_bytes"}:
                raise PureDocBenchAcquisitionError("source descriptor keys drifted")
            relative = _safe_manifest_rel(
                _exact_string(descriptor.get("path"), label="source path"),
                label="source path",
            )
            relative_text = relative.as_posix()
            if relative_text in expected_paths:
                raise PureDocBenchAcquisitionError("duplicate source path in evidence")
            expected_paths.add(relative_text)
            expected_size = _exact_int(descriptor.get("size_bytes"), label="source size_bytes")
            expected_sha = _exact_string(descriptor.get("sha256"), label="source sha256")
            size, sha256 = _sha256_file(
                corpus_root.joinpath(*relative.parts), expected_size=expected_size
            )
            if (size, sha256) != (expected_size, expected_sha):
                raise PureDocBenchAcquisitionError("promoted source identity drifted")
            corpus_size += size
    manifest_path = corpus_root.joinpath(*_MANIFEST_REL.parts)
    manifest = _load_manifest_snapshot(manifest_path)
    corpus_size += manifest.size_bytes
    if manifest.raw_sha256 != _EXPECTED_MANIFEST_RAW_SHA256:
        raise PureDocBenchAcquisitionError("promoted release manifest raw SHA256 drifted")
    if manifest.normalized_sha256 != _EXPECTED_MANIFEST_NORMALIZED_SHA256:
        raise PureDocBenchAcquisitionError("promoted release manifest drifted")
    if _scan_regular_files(corpus_root) != expected_paths:
        raise PureDocBenchAcquisitionError("promoted corpus file set drifted")
    _revalidate_manifest_snapshot(manifest_path, manifest)
    if corpus_size != _EXPECTED_EXTRACTED_SIZE_BYTES:
        raise PureDocBenchAcquisitionError("promoted corpus pinned byte count drifted")
    if expected_corpus_size is not None and corpus_size != expected_corpus_size:
        raise PureDocBenchAcquisitionError("promoted corpus byte count drifted")
    return len(expected_paths), corpus_size, len(groups)


def verify_puredocbench_acquisition_v1() -> PureDocBenchAcquisitionVerification:
    corpus_root = Path(P6_Q01_PUREDOCBENCH_CORPUS_ROOT)
    evidence_root = Path(P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT)
    receipt_snapshot = _load_canonical_json_snapshot(
        P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH,
        max_bytes=64_000,
    )
    receipt = receipt_snapshot.value
    evidence = _load_evidence_snapshot(
        evidence_root,
        require_cleanup=True,
        require_exact_file_set=True,
    )
    _validate_base_evidence_snapshot(evidence)
    _validate_cleanup_receipt(evidence.value("cleanup_receipt.json"))
    corpus_file_count, corpus_size, source_group_count = _verify_promoted_corpus(
        corpus_root=corpus_root,
        groups_payload=evidence.value("source_groups.json"),
        metadata_payload=evidence.value("archive_metadata.json"),
        expected_corpus_size=_exact_int(
            receipt.get("corpus_size_bytes"), label="corpus_size_bytes"
        ),
    )
    observed_receipt = _build_repository_receipt_from_snapshot(
        evidence=evidence,
        corpus_file_count=corpus_file_count,
        corpus_size=corpus_size,
        source_group_count=source_group_count,
    )
    if receipt != observed_receipt:
        raise PureDocBenchAcquisitionError("repository acquisition receipt drifted")
    parts_root = Path(P6_Q01_PUREDOCBENCH_PARTS_ROOT)
    _require_empty_safe_parts_root(parts_root)
    for name, snapshot in evidence.files.items():
        _revalidate_json_snapshot(
            evidence_root / name,
            snapshot,
            max_bytes=_EVIDENCE_JSON_LIMITS[name],
        )
    _revalidate_json_snapshot(
        P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH,
        receipt_snapshot,
        max_bytes=64_000,
    )
    return PureDocBenchAcquisitionVerification(
        corpus_file_count=corpus_file_count,
        corpus_size_bytes=corpus_size,
        source_group_count=source_group_count,
        archive_sha256=_EXPECTED_ARCHIVE_SHA256,
        cleanup_complete=True,
    )


__all__ = [
    "P6_Q01_PUREDOCBENCH_ACQUISITION_GATE_ID",
    "P6_Q01_PUREDOCBENCH_ACQUISITION_RECEIPT_PATH",
    "P6_Q01_PUREDOCBENCH_ACQUISITION_SCHEMA",
    "P6_Q01_PUREDOCBENCH_CORPUS_ROOT",
    "P6_Q01_PUREDOCBENCH_EVIDENCE_ROOT",
    "P6_Q01_PUREDOCBENCH_PARTS_ROOT",
    "PureDocBenchAcquisitionError",
    "PureDocBenchAcquisitionLayout",
    "PureDocBenchAcquisitionResult",
    "PureDocBenchAcquisitionVerification",
    "acquire_puredocbench_v1",
    "build_puredocbench_repository_receipt_v1",
    "cleanup_puredocbench_verified_parts_v1",
    "download_puredocbench_archive_part_v1",
    "extract_puredocbench_split_tar_v1",
    "inspect_puredocbench_split_tar_v1",
    "validate_puredocbench_release_manifest_v1",
    "verify_puredocbench_acquisition_v1",
]
