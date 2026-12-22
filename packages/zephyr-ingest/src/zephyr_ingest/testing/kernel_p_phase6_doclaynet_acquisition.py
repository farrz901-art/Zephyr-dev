from __future__ import annotations

import hashlib
import http.client
import json
import os
import re
import shutil
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import BinaryIO, Final, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_EXTERNAL_RUNTIME_ROOT,
    DATA01_REPOSITORY_ROOT,
    Data01ValidationError,
    DatasetEntry,
    RemoteFile,
    assert_acquisition_authorized,
    build_acquisition_manifest_payload,
    build_file_manifest_payload,
    hash_file,
    inspect_open_zip_safely,
    validate_doclaynet_source_binding_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_doclaynet_selector import (
    DocLayNetSelection,
    build_doclaynet_validation_test_selection_v1,
    collect_doclaynet_validation_test_required_paths_v1,
    write_doclaynet_selection_manifest_v1,
)

DOCLAYNET_CHECKSUM_CANDIDATE_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_doclaynet_checksum_candidate_v1"
)
DOCLAYNET_ACQUISITION_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_doclaynet_selected_acquisition_v1"
)
DOCLAYNET_SELECTED_FILE_MANIFEST_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_doclaynet_selected_file_manifest_v1"
)

_ETAG_RE: Final[re.Pattern[str]] = re.compile(r"([0-9a-f]{32})-([1-9][0-9]{0,5})")
_COPY_CHUNK_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_MULTIPART_COUNT: Final[int] = 10_000
_QUARANTINE_RELATIVE_ROOT: Final[PurePosixPath] = PurePosixPath("quarantine/doclaynet/1.0.0")
_NONCLAIMS: Final[tuple[str, ...]] = (
    "upstream_published_sha256_not_claimed",
    "benchmark_quality_authority_not_claimed",
    "model_quality_not_claimed",
    "production_readiness_not_claimed",
    "Phase6_complete_not_claimed",
)


@dataclass(frozen=True, slots=True)
class DocLayNetUpstreamObservation:
    archive_url: str
    archive_name: str
    content_length: int
    source_etag: str
    last_modified: str
    multipart_part_count: int
    multipart_part_size_bytes: int
    final_part_size_bytes: int

    def part_size(self, index: int) -> int:
        if not 1 <= index <= self.multipart_part_count:
            raise Data01ValidationError("DocLayNet multipart index is out of range")
        if index == self.multipart_part_count:
            return self.final_part_size_bytes
        return self.multipart_part_size_bytes

    def to_payload(self) -> dict[str, object]:
        return {
            "archive_name": self.archive_name,
            "archive_url": self.archive_url,
            "content_length": self.content_length,
            "final_part_size_bytes": self.final_part_size_bytes,
            "last_modified": self.last_modified,
            "multipart_part_count": self.multipart_part_count,
            "multipart_part_size_bytes": self.multipart_part_size_bytes,
            "source_etag": self.source_etag,
        }


@dataclass(frozen=True, slots=True)
class DocLayNetChecksumCandidate:
    archive_path: Path
    manifest_path: Path
    archive_size: int
    archive_sha256: str
    recomputed_source_etag: str
    observation: DocLayNetUpstreamObservation


@dataclass(frozen=True, slots=True)
class DocLayNetAcquisitionResult:
    destination: Path
    verified_archive_path: Path
    selection: DocLayNetSelection


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _canonical_json_bytes(value: Mapping[str, object]) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _normalize_etag(value: str | None, *, label: str) -> str:
    if value is None:
        raise Data01ValidationError(f"{label} is missing")
    normalized = value.strip().strip('"').lower()
    if _ETAG_RE.fullmatch(normalized) is None:
        raise Data01ValidationError(f"{label} is not a multipart ETag")
    return normalized


def _parse_positive_header(value: str | None, *, label: str) -> int:
    if value is None or not value.isdecimal():
        raise Data01ValidationError(f"{label} is missing or invalid")
    parsed = int(value)
    if parsed <= 0:
        raise Data01ValidationError(f"{label} must be positive")
    return parsed


def _validate_doclaynet_dataset(dataset: DatasetEntry, *, require_sha256: bool) -> None:
    validate_doclaynet_source_binding_v1(dataset)
    source = dataset.manifest_source
    if (
        source.kind != "direct_archive"
        or source.archive_url is None
        or source.archive_name is None
        or source.source_etag is None
        or source.archive_limits is None
        or dataset.expected_size_bytes is None
    ):
        raise Data01ValidationError("DocLayNet lacks pinned direct-archive identity facts")
    if require_sha256 and source.archive_sha256 is None:
        raise Data01ValidationError("DocLayNet has no pinned archive SHA256")


def _validate_runtime_root(runtime_root: Path) -> Path:
    if os.name != "nt":
        raise Data01ValidationError(
            "DocLayNet runtime writes are authorized only on the Windows E: runtime plane"
        )
    expected = Path(DATA01_EXTERNAL_RUNTIME_ROOT).resolve(strict=False)
    actual = runtime_root.resolve(strict=False)
    if actual != expected:
        raise Data01ValidationError(
            f"DocLayNet runtime root must be exactly {DATA01_EXTERNAL_RUNTIME_ROOT}"
        )
    repository_root = DATA01_REPOSITORY_ROOT.resolve(strict=True)
    if actual.is_relative_to(repository_root):
        raise Data01ValidationError("DocLayNet runtime assets must remain outside the repository")
    runtime_root.mkdir(parents=True, exist_ok=True)
    if _is_link_like(runtime_root):
        raise Data01ValidationError("DocLayNet runtime root must not be a link")
    return runtime_root.resolve(strict=True)


def _ensure_no_link_components(path: Path, *, root: Path, label: str) -> None:
    try:
        relative = path.relative_to(root)
    except ValueError as exc:
        raise Data01ValidationError(f"{label} escapes the DocLayNet runtime root") from exc
    current = root
    for part in relative.parts:
        current /= part
        if current.exists() and _is_link_like(current):
            raise Data01ValidationError(f"{label} contains a link component: {part}")


def _validate_part_directory(
    parts: Path,
    *,
    observation: DocLayNetUpstreamObservation,
) -> None:
    expected_names = {
        f"{index:04d}.part" for index in range(1, observation.multipart_part_count + 1)
    }
    actual_names: set[str] = set()
    for entry in parts.iterdir():
        actual_names.add(entry.name)
        if _is_link_like(entry) or not entry.is_file():
            raise Data01ValidationError(
                f"DocLayNet quarantine part entry must be a regular file: {entry.name}"
            )
        if entry.name not in expected_names:
            continue
        index = int(entry.stem)
        if entry.stat().st_size > observation.part_size(index):
            raise Data01ValidationError(
                f"DocLayNet quarantine part exceeds its expected size: {entry.name}"
            )
    unexpected = actual_names - expected_names
    if unexpected:
        raise Data01ValidationError(
            f"unexpected DocLayNet quarantine part entries: {sorted(unexpected)}"
        )


def _part_url(archive_url: str, *, index: int) -> str:
    parsed = urllib.parse.urlsplit(archive_url)
    if parsed.query or parsed.fragment:
        raise Data01ValidationError("DocLayNet archive URL must not contain query or fragment data")
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, f"partNumber={index}", "")
    )


def _head(
    url: str,
    *,
    timeout_seconds: float,
    expected_archive_url: str,
    expected_status: int,
) -> tuple[int, str, str, int | None]:
    request = urllib.request.Request(
        url,
        method="HEAD",
        headers={
            "User-Agent": "Zephyr-DATA01-DocLayNet/1",
            "x-amz-checksum-mode": "ENABLED",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            if cast("int", response.status) != expected_status:
                raise Data01ValidationError(f"DocLayNet HEAD did not return HTTP {expected_status}")
            resolved = urllib.parse.urlsplit(cast("str", response.geturl()))
            expected = urllib.parse.urlsplit(expected_archive_url)
            requested = urllib.parse.urlsplit(url)
            if (
                resolved.scheme != "https"
                or resolved.netloc != expected.netloc
                or resolved.path != expected.path
                or resolved.query != requested.query
                or resolved.fragment
            ):
                raise Data01ValidationError("DocLayNet HEAD redirected outside the pinned object")
            content_length = _parse_positive_header(
                response.headers.get("Content-Length"),
                label="DocLayNet Content-Length",
            )
            etag = _normalize_etag(
                response.headers.get("ETag"),
                label="DocLayNet ETag",
            )
            last_modified = response.headers.get("Last-Modified")
            if last_modified is None or not last_modified.strip():
                raise Data01ValidationError("DocLayNet Last-Modified is missing")
            raw_part_count = response.headers.get("x-amz-mp-parts-count")
            part_count = (
                _parse_positive_header(raw_part_count, label="DocLayNet multipart count")
                if raw_part_count is not None
                else None
            )
    except Data01ValidationError:
        raise
    except (OSError, ValueError, urllib.error.URLError) as exc:
        raise Data01ValidationError("DocLayNet upstream identity request failed") from exc
    return content_length, etag, last_modified, part_count


def observe_doclaynet_upstream_v1(
    dataset: DatasetEntry,
    *,
    timeout_seconds: float = 60.0,
) -> DocLayNetUpstreamObservation:
    _validate_doclaynet_dataset(
        dataset,
        require_sha256=dataset.manifest_source.archive_sha256 is not None,
    )
    source = dataset.manifest_source
    assert source.archive_url is not None
    assert source.archive_name is not None
    assert source.source_etag is not None
    assert dataset.expected_size_bytes is not None

    content_length, etag, last_modified, part_count_header = _head(
        source.archive_url,
        timeout_seconds=timeout_seconds,
        expected_archive_url=source.archive_url,
        expected_status=200,
    )
    expected_etag = _normalize_etag(source.source_etag, label="pinned DocLayNet source_etag")
    if content_length != dataset.expected_size_bytes:
        raise Data01ValidationError("DocLayNet upstream size drifted")
    if etag != expected_etag:
        raise Data01ValidationError("DocLayNet upstream ETag drifted")
    match = _ETAG_RE.fullmatch(etag)
    assert match is not None
    part_count = int(match.group(2))
    if part_count_header != part_count or part_count > _MAX_MULTIPART_COUNT:
        raise Data01ValidationError("DocLayNet multipart count drifted")

    first_size, first_etag, first_modified, first_count = _head(
        _part_url(source.archive_url, index=1),
        timeout_seconds=timeout_seconds,
        expected_archive_url=source.archive_url,
        expected_status=206,
    )
    final_size, final_etag, final_modified, final_count = _head(
        _part_url(source.archive_url, index=part_count),
        timeout_seconds=timeout_seconds,
        expected_archive_url=source.archive_url,
        expected_status=206,
    )
    if (
        first_etag != etag
        or final_etag != etag
        or first_modified != last_modified
        or final_modified != last_modified
        or first_count != part_count
        or final_count != part_count
    ):
        raise Data01ValidationError("DocLayNet multipart identity facts are inconsistent")
    if first_size * (part_count - 1) + final_size != content_length:
        raise Data01ValidationError("DocLayNet multipart sizes do not match the archive size")
    return DocLayNetUpstreamObservation(
        archive_url=source.archive_url,
        archive_name=source.archive_name,
        content_length=content_length,
        source_etag=etag,
        last_modified=last_modified,
        multipart_part_count=part_count,
        multipart_part_size_bytes=first_size,
        final_part_size_bytes=final_size,
    )


def _download_doclaynet_part_once(
    *,
    observation: DocLayNetUpstreamObservation,
    index: int,
    target: Path,
    timeout_seconds: float,
) -> None:
    expected_size = observation.part_size(index)
    existing_size = 0
    target_exists = target.exists() or _is_link_like(target)
    if target_exists:
        if _is_link_like(target) or not target.is_file():
            raise Data01ValidationError("DocLayNet quarantine part must be a regular file")
        existing_size = target.stat().st_size
        if existing_size > expected_size:
            raise Data01ValidationError("DocLayNet quarantine part exceeds its expected size")
        if existing_size == expected_size:
            return

    absolute_start = (index - 1) * observation.multipart_part_size_bytes + existing_size
    absolute_end = (index - 1) * observation.multipart_part_size_bytes + expected_size - 1
    request = urllib.request.Request(
        observation.archive_url,
        headers={
            "User-Agent": "Zephyr-DATA01-DocLayNet/1",
            "Range": f"bytes={absolute_start}-{absolute_end}",
            "If-Match": f'"{observation.source_etag}"',
        },
    )
    remaining = expected_size - existing_size
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            if cast("int", response.status) != 206:
                raise Data01ValidationError("DocLayNet ranged download did not return HTTP 206")
            resolved = urllib.parse.urlsplit(cast("str", response.geturl()))
            expected = urllib.parse.urlsplit(observation.archive_url)
            if (
                resolved.scheme != "https"
                or resolved.netloc != expected.netloc
                or resolved.path != expected.path
                or resolved.query
                or resolved.fragment
            ):
                raise Data01ValidationError(
                    "DocLayNet ranged download redirected outside the pinned object"
                )
            response_etag = _normalize_etag(
                response.headers.get("ETag"),
                label="DocLayNet ranged response ETag",
            )
            if response_etag != observation.source_etag:
                raise Data01ValidationError("DocLayNet ranged response ETag drifted")
            content_length = _parse_positive_header(
                response.headers.get("Content-Length"),
                label="DocLayNet ranged Content-Length",
            )
            if content_length != remaining:
                raise Data01ValidationError("DocLayNet ranged Content-Length drifted")
            content_range = response.headers.get("Content-Range")
            expected_range = f"bytes {absolute_start}-{absolute_end}/{observation.content_length}"
            if content_range != expected_range:
                raise Data01ValidationError("DocLayNet Content-Range drifted")
            mode = "ab" if target_exists else "xb"
            downloaded = 0
            with target.open(mode) as stream:
                while chunk := response.read(_COPY_CHUNK_BYTES):
                    downloaded += len(chunk)
                    if downloaded > remaining:
                        raise Data01ValidationError(
                            "DocLayNet ranged payload exceeds its expected size"
                        )
                    stream.write(chunk)
    except Data01ValidationError:
        raise
    except (OSError, ValueError, http.client.IncompleteRead, urllib.error.URLError) as exc:
        raise Data01ValidationError(f"DocLayNet part {index} download failed") from exc
    if downloaded != remaining or target.stat().st_size != expected_size:
        raise Data01ValidationError(f"DocLayNet part {index} is incomplete")


def download_doclaynet_part_v1(
    *,
    observation: DocLayNetUpstreamObservation,
    index: int,
    target: Path,
    timeout_seconds: float,
    max_attempts: int = 5,
    retry_delay_seconds: float = 1.0,
) -> None:
    if not 1 <= max_attempts <= 10:
        raise Data01ValidationError("DocLayNet part download attempts must be between 1 and 10")
    if not 0.0 <= retry_delay_seconds <= 60.0:
        raise Data01ValidationError("DocLayNet retry delay must be between 0 and 60 seconds")
    for attempt in range(1, max_attempts + 1):
        try:
            _download_doclaynet_part_once(
                observation=observation,
                index=index,
                target=target,
                timeout_seconds=timeout_seconds,
            )
            return
        except Data01ValidationError as exc:
            retryable = str(exc).endswith("download failed") or str(exc).endswith("is incomplete")
            if not retryable or attempt == max_attempts:
                raise
            time.sleep(min(retry_delay_seconds * (2 ** (attempt - 1)), 15.0))


def hash_doclaynet_archive_identity_v1(
    archive_path: Path,
    *,
    observation: DocLayNetUpstreamObservation,
) -> tuple[int, str, str]:
    if _is_link_like(archive_path) or not archive_path.is_file():
        raise Data01ValidationError("DocLayNet archive candidate must be a regular file")
    try:
        with archive_path.open("rb") as stream:
            return _hash_doclaynet_archive_stream_identity_v1(
                stream,
                observation=observation,
            )
    except Data01ValidationError:
        raise
    except OSError as exc:
        raise Data01ValidationError("DocLayNet archive candidate cannot be read") from exc


def _hash_doclaynet_archive_stream_identity_v1(
    stream: BinaryIO,
    *,
    observation: DocLayNetUpstreamObservation,
) -> tuple[int, str, str]:
    sha256 = hashlib.sha256()
    part_digests: list[bytes] = []
    size = 0
    try:
        stream.seek(0)
        for index in range(1, observation.multipart_part_count + 1):
            remaining = observation.part_size(index)
            part_md5 = hashlib.md5(usedforsecurity=False)
            while remaining:
                chunk = stream.read(min(_COPY_CHUNK_BYTES, remaining))
                if not chunk:
                    raise Data01ValidationError("DocLayNet archive candidate is truncated")
                remaining -= len(chunk)
                size += len(chunk)
                sha256.update(chunk)
                part_md5.update(chunk)
            part_digests.append(part_md5.digest())
        if stream.read(1):
            raise Data01ValidationError("DocLayNet archive candidate exceeds its expected size")
    except Data01ValidationError:
        raise
    except OSError as exc:
        raise Data01ValidationError("DocLayNet archive candidate cannot be read") from exc
    aggregate = hashlib.md5(b"".join(part_digests), usedforsecurity=False).hexdigest()
    multipart_etag = f"{aggregate}-{observation.multipart_part_count}"
    return size, sha256.hexdigest(), multipart_etag


def _assert_expected_doclaynet_archive_identity(
    dataset: DatasetEntry,
    *,
    size: int,
    sha256: str,
    recomputed_etag: str,
) -> None:
    source = dataset.manifest_source
    if (
        size != dataset.expected_size_bytes
        or sha256 != source.archive_sha256
        or recomputed_etag != source.source_etag
    ):
        raise Data01ValidationError("DocLayNet verified archive identity drifted")


def _assert_open_archive_path_identity(archive_path: Path, stream: BinaryIO) -> None:
    if _is_link_like(archive_path) or not archive_path.is_file():
        raise Data01ValidationError("DocLayNet verified archive path identity drifted")
    try:
        path_stat = archive_path.stat()
        stream_stat = os.fstat(stream.fileno())
    except OSError as exc:
        raise Data01ValidationError(
            "DocLayNet verified archive identity cannot be inspected"
        ) from exc
    if not os.path.samestat(path_stat, stream_stat):
        raise Data01ValidationError("DocLayNet verified archive path identity drifted")


def _checksum_candidate_payload(
    *,
    observation: DocLayNetUpstreamObservation,
    archive_size: int,
    archive_sha256: str,
    retrieved_at: datetime,
) -> dict[str, object]:
    if retrieved_at.tzinfo is None:
        raise Data01ValidationError("DocLayNet checksum candidate time must be timezone-aware")
    return {
        "archive_sha256": archive_sha256,
        "archive_size": archive_size,
        "dataset_id": "doclaynet",
        "nonclaims": list(_NONCLAIMS),
        "observation": observation.to_payload(),
        "recomputed_source_etag": observation.source_etag,
        "retrieved_at": retrieved_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "schema_version": DOCLAYNET_CHECKSUM_CANDIDATE_SCHEMA_VERSION,
        "sha256_authority": (
            "locally_computed_twice_and_bound_to_first_party_https_multipart_etag"
        ),
        "upstream_published_sha256": None,
    }


def _write_atomic_json(target: Path, payload: Mapping[str, object]) -> None:
    staging = target.with_name(f".{target.name}.staging")
    if staging.exists() or _is_link_like(staging):
        raise Data01ValidationError(f"stale atomic JSON staging file exists: {staging.name}")
    try:
        with staging.open("xb") as stream:
            stream.write(_canonical_json_bytes(payload))
            stream.flush()
            os.fsync(stream.fileno())
        staging.replace(target)
    except Exception:
        staging.unlink(missing_ok=True)
        raise


def _verify_existing_checksum_candidate(
    *,
    candidate: Path,
    manifest: Path,
    observation: DocLayNetUpstreamObservation,
) -> DocLayNetChecksumCandidate:
    size, first_sha256, recomputed_etag = hash_doclaynet_archive_identity_v1(
        candidate,
        observation=observation,
    )
    second_size, second_sha256 = hash_file(candidate)
    if (
        size != observation.content_length
        or recomputed_etag != observation.source_etag
        or (second_size, second_sha256) != (size, first_sha256)
    ):
        raise Data01ValidationError(
            "existing DocLayNet checksum candidate failed identity revalidation"
        )
    if manifest.exists() or _is_link_like(manifest):
        if _is_link_like(manifest) or not manifest.is_file():
            raise Data01ValidationError(
                "DocLayNet checksum candidate manifest must be a regular file"
            )
        try:
            manifest_bytes = manifest.read_bytes()
            raw_payload = json.loads(manifest_bytes)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise Data01ValidationError("DocLayNet checksum candidate manifest is invalid") from exc
        if not isinstance(raw_payload, dict):
            raise Data01ValidationError("DocLayNet checksum candidate manifest must be an object")
        payload = cast("dict[str, object]", raw_payload)
        retrieved_at_value = payload.get("retrieved_at")
        if not isinstance(retrieved_at_value, str) or not retrieved_at_value.endswith("Z"):
            raise Data01ValidationError(
                "DocLayNet checksum candidate manifest has invalid retrieved_at"
            )
        try:
            retrieved_at = datetime.fromisoformat(retrieved_at_value.removesuffix("Z") + "+00:00")
        except ValueError as exc:
            raise Data01ValidationError(
                "DocLayNet checksum candidate manifest has invalid retrieved_at"
            ) from exc
        expected_payload = _checksum_candidate_payload(
            observation=observation,
            archive_size=size,
            archive_sha256=first_sha256,
            retrieved_at=retrieved_at,
        )
        if payload != expected_payload or manifest_bytes != _canonical_json_bytes(expected_payload):
            raise Data01ValidationError(
                "DocLayNet checksum candidate manifest does not match the archive"
            )
    else:
        _write_atomic_json(
            manifest,
            _checksum_candidate_payload(
                observation=observation,
                archive_size=size,
                archive_sha256=first_sha256,
                retrieved_at=datetime.now(UTC),
            ),
        )
    return DocLayNetChecksumCandidate(
        archive_path=candidate,
        manifest_path=manifest,
        archive_size=size,
        archive_sha256=first_sha256,
        recomputed_source_etag=recomputed_etag,
        observation=observation,
    )


def bootstrap_doclaynet_checksum_candidate_v1(
    dataset: DatasetEntry,
    *,
    runtime_root: Path,
    max_workers: int = 8,
    timeout_seconds: float = 300.0,
    cleanup_parts: bool = True,
) -> DocLayNetChecksumCandidate:
    _validate_doclaynet_dataset(dataset, require_sha256=False)
    pinned_sha256 = dataset.manifest_source.archive_sha256
    if pinned_sha256 is not None:
        assert_acquisition_authorized(dataset)
    if not 1 <= max_workers <= 32:
        raise Data01ValidationError("DocLayNet download worker count must be between 1 and 32")
    root = _validate_runtime_root(runtime_root)
    observation = observe_doclaynet_upstream_v1(dataset, timeout_seconds=timeout_seconds)
    quarantine = root.joinpath(*_QUARANTINE_RELATIVE_ROOT.parts)
    _ensure_no_link_components(quarantine, root=root, label="DocLayNet quarantine directory")
    quarantine.mkdir(parents=True, exist_ok=True)
    _ensure_no_link_components(quarantine, root=root, label="DocLayNet quarantine directory")
    assembling = quarantine / f".{observation.archive_name}.assembling"
    candidate = quarantine / f"{observation.archive_name}.candidate"
    manifest = quarantine / "checksum_candidate.json"
    if assembling.exists() or _is_link_like(assembling):
        raise Data01ValidationError("stale DocLayNet archive assembly file exists")
    if candidate.exists() or _is_link_like(candidate):
        if _is_link_like(candidate) or not candidate.is_file():
            raise Data01ValidationError("DocLayNet archive candidate must be a regular file")
        result = _verify_existing_checksum_candidate(
            candidate=candidate,
            manifest=manifest,
            observation=observation,
        )
        if pinned_sha256 is not None and result.archive_sha256 != pinned_sha256:
            raise Data01ValidationError("DocLayNet archive SHA256 does not match the pinned value")
        if cleanup_parts:
            stale_parts = quarantine / "parts"
            if stale_parts.exists():
                if _is_link_like(stale_parts) or not stale_parts.is_dir():
                    raise Data01ValidationError(
                        "DocLayNet quarantine parts must be a regular directory"
                    )
                _validate_part_directory(stale_parts, observation=observation)
                shutil.rmtree(stale_parts)
        return result

    parts = quarantine / "parts"
    parts.mkdir(exist_ok=True)
    if _is_link_like(parts):
        raise Data01ValidationError("DocLayNet quarantine parts directory must not be a link")
    _validate_part_directory(parts, observation=observation)

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [
            executor.submit(
                download_doclaynet_part_v1,
                observation=observation,
                index=index,
                target=parts / f"{index:04d}.part",
                timeout_seconds=timeout_seconds,
            )
            for index in range(1, observation.multipart_part_count + 1)
        ]
        try:
            for future in as_completed(futures):
                future.result()
        except Exception:
            for future in futures:
                future.cancel()
            raise

    try:
        with assembling.open("xb") as target:
            for index in range(1, observation.multipart_part_count + 1):
                part = parts / f"{index:04d}.part"
                with part.open("rb") as source:
                    shutil.copyfileobj(source, target, length=_COPY_CHUNK_BYTES)
            target.flush()
            os.fsync(target.fileno())
        size, first_sha256, recomputed_etag = hash_doclaynet_archive_identity_v1(
            assembling,
            observation=observation,
        )
        if size != observation.content_length or recomputed_etag != observation.source_etag:
            raise Data01ValidationError(
                "DocLayNet archive candidate does not match the official multipart identity"
            )
        second_size, second_sha256 = hash_file(assembling)
        if (second_size, second_sha256) != (size, first_sha256):
            raise Data01ValidationError("DocLayNet archive SHA256 did not reproduce")
        if pinned_sha256 is not None and first_sha256 != pinned_sha256:
            raise Data01ValidationError("DocLayNet archive SHA256 does not match the pinned value")
        assembling.replace(candidate)
        _write_atomic_json(
            manifest,
            _checksum_candidate_payload(
                observation=observation,
                archive_size=size,
                archive_sha256=first_sha256,
                retrieved_at=datetime.now(UTC),
            ),
        )
    except Exception:
        assembling.unlink(missing_ok=True)
        raise
    if cleanup_parts:
        shutil.rmtree(parts)
    return DocLayNetChecksumCandidate(
        archive_path=candidate,
        manifest_path=manifest,
        archive_size=size,
        archive_sha256=first_sha256,
        recomputed_source_etag=recomputed_etag,
        observation=observation,
    )


def _extract_zip_member(
    archive: zipfile.ZipFile,
    *,
    member: zipfile.ZipInfo,
    target: Path,
) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with archive.open(member, mode="r") as source, target.open("xb") as destination:
        shutil.copyfileobj(source, destination, length=_COPY_CHUNK_BYTES)


def _select_doclaynet_archive_members(
    archive: zipfile.ZipFile,
    *,
    selected_root: Path,
    dataset: DatasetEntry,
) -> DocLayNetSelection:
    limits = dataset.manifest_source.archive_limits
    assert limits is not None
    inspection = inspect_open_zip_safely(archive, limits=limits)
    if inspection.archive_kind != "zip":
        raise Data01ValidationError("DocLayNet core archive must be ZIP")
    selected_root.mkdir(parents=True)
    members = {
        member.filename.rstrip("/"): member for member in archive.infolist() if not member.is_dir()
    }
    for annotation_path in ("COCO/val.json", "COCO/test.json"):
        member = members.get(annotation_path)
        if member is None:
            raise Data01ValidationError(
                f"DocLayNet archive lacks required member: {annotation_path}"
            )
        _extract_zip_member(
            archive,
            member=member,
            target=selected_root.joinpath(*PurePosixPath(annotation_path).parts),
        )
    (selected_root / "PNG").mkdir()
    required_paths = collect_doclaynet_validation_test_required_paths_v1(selected_root)
    for relative_path in required_paths:
        if relative_path.startswith("COCO/"):
            continue
        member = members.get(relative_path)
        if member is None:
            raise Data01ValidationError(f"DocLayNet archive lacks selected member: {relative_path}")
        _extract_zip_member(
            archive,
            member=member,
            target=selected_root.joinpath(*PurePosixPath(relative_path).parts),
        )
    return build_doclaynet_validation_test_selection_v1(selected_root)


def _extract_bound_doclaynet_selection(
    archive_path: Path,
    *,
    selected_root: Path,
    dataset: DatasetEntry,
    observation: DocLayNetUpstreamObservation,
) -> tuple[DocLayNetSelection, int, str, str]:
    try:
        with archive_path.open("rb") as stream:
            _assert_open_archive_path_identity(archive_path, stream)
            size, sha256, recomputed_etag = _hash_doclaynet_archive_stream_identity_v1(
                stream,
                observation=observation,
            )
            _assert_expected_doclaynet_archive_identity(
                dataset,
                size=size,
                sha256=sha256,
                recomputed_etag=recomputed_etag,
            )
            stream.seek(0)
            with zipfile.ZipFile(stream) as archive:
                selection = _select_doclaynet_archive_members(
                    archive,
                    selected_root=selected_root,
                    dataset=dataset,
                )
            repeated_identity = _hash_doclaynet_archive_stream_identity_v1(
                stream,
                observation=observation,
            )
            if repeated_identity != (size, sha256, recomputed_etag):
                raise Data01ValidationError(
                    "DocLayNet verified archive changed during selected extraction"
                )
            _assert_open_archive_path_identity(archive_path, stream)
    except Data01ValidationError:
        raise
    except (OSError, zipfile.BadZipFile) as exc:
        raise Data01ValidationError("DocLayNet verified archive cannot be extracted") from exc
    return selection, size, sha256, recomputed_etag


def _selected_file_manifest_payload(selection: DocLayNetSelection) -> dict[str, object]:
    files = [
        {
            "path": item.path,
            "sha256": item.sha256,
            "size": item.size,
            "split": item.split,
        }
        for item in selection.annotation_files
    ] + [
        {
            "path": item.path,
            "sha256": item.sha256,
            "size": item.size,
            "split": item.split,
        }
        for item in selection.selected_images
    ]
    return {
        "canonical_selection_sha256": selection.canonical_selection_sha256,
        "dataset_id": "doclaynet",
        "files": sorted(files, key=lambda item: cast("str", item["path"])),
        "schema_version": DOCLAYNET_SELECTED_FILE_MANIFEST_SCHEMA_VERSION,
        "selected_file_count": len(files),
        "selected_total_bytes": sum(cast("int", item["size"]) for item in files),
    }


def acquire_doclaynet_selected_dataset_v1(
    dataset: DatasetEntry,
    *,
    runtime_root: Path,
    timeout_seconds: float = 60.0,
) -> DocLayNetAcquisitionResult:
    _validate_doclaynet_dataset(dataset, require_sha256=True)
    assert_acquisition_authorized(dataset)
    root = _validate_runtime_root(runtime_root)
    observation = observe_doclaynet_upstream_v1(dataset, timeout_seconds=timeout_seconds)
    source = dataset.manifest_source
    assert source.archive_name is not None
    assert source.archive_sha256 is not None
    quarantine = root.joinpath(*_QUARANTINE_RELATIVE_ROOT.parts)
    _ensure_no_link_components(
        quarantine,
        root=root,
        label="DocLayNet quarantine directory",
    )
    candidate = quarantine / f"{source.archive_name}.candidate"
    verified = quarantine / f"{source.archive_name}.verified"
    if not (verified.exists() or _is_link_like(verified)) and not (
        candidate.exists() or _is_link_like(candidate)
    ):
        bootstrap_doclaynet_checksum_candidate_v1(
            dataset,
            runtime_root=root,
            timeout_seconds=timeout_seconds,
        )
    _ensure_no_link_components(
        quarantine,
        root=root,
        label="DocLayNet quarantine directory",
    )
    if _is_link_like(quarantine) or not quarantine.is_dir():
        raise Data01ValidationError("DocLayNet quarantine directory must be a regular directory")
    archive_path = verified if verified.exists() else candidate
    if archive_path == candidate:
        size, sha256, recomputed_etag = hash_doclaynet_archive_identity_v1(
            archive_path,
            observation=observation,
        )
        _assert_expected_doclaynet_archive_identity(
            dataset,
            size=size,
            sha256=sha256,
            recomputed_etag=recomputed_etag,
        )
        candidate.replace(verified)
        archive_path = verified

    destination = root.joinpath(*PurePosixPath(dataset.external_relative_path).parts)
    _ensure_no_link_components(
        destination,
        root=root,
        label="DocLayNet selected destination",
    )
    if destination.exists() or _is_link_like(destination):
        raise Data01ValidationError("DocLayNet selected destination already exists")
    destination.parent.mkdir(parents=True, exist_ok=True)
    _ensure_no_link_components(
        destination.parent,
        root=root,
        label="DocLayNet selected destination parent",
    )
    staging = Path(tempfile.mkdtemp(prefix=".doclaynet-selected-data01-", dir=destination.parent))
    try:
        selected_root = staging / "selected"
        selection, size, sha256, recomputed_etag = _extract_bound_doclaynet_selection(
            archive_path,
            selected_root=selected_root,
            dataset=dataset,
            observation=observation,
        )
        evidence = staging / "evidence"
        evidence.mkdir()
        write_doclaynet_selection_manifest_v1(
            selected_root,
            target=evidence / "doclaynet_selection.json",
        )
        archive_file = RemoteFile(
            path=source.archive_name,
            size=size,
            sha256=sha256,
        )
        (evidence / "source_archive_manifest.json").write_bytes(
            _canonical_json_bytes(build_file_manifest_payload(dataset, (archive_file,)))
        )
        (evidence / "selected_file_manifest.json").write_bytes(
            _canonical_json_bytes(_selected_file_manifest_payload(selection))
        )
        acquisition_payload = build_acquisition_manifest_payload(
            dataset,
            (archive_file,),
            retrieved_at=datetime.now(UTC),
        )
        acquisition_payload = {
            **acquisition_payload,
            "doclaynet_selected_closure": {
                "archive_runtime_relative_path": verified.relative_to(root).as_posix(),
                "archive_source_etag": recomputed_etag,
                "canonical_selection_sha256": selection.canonical_selection_sha256,
                "selected_image_count": len(selection.selected_images),
                "selected_splits": ["validation", "test"],
                "train_extracted": False,
            },
            "schema_version": DOCLAYNET_ACQUISITION_SCHEMA_VERSION,
        }
        (staging / "acquisition_manifest.json").write_bytes(
            _canonical_json_bytes(acquisition_payload)
        )
        staging.replace(destination)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return DocLayNetAcquisitionResult(
        destination=destination,
        verified_archive_path=archive_path,
        selection=selection,
    )


__all__ = [
    "DOCLAYNET_ACQUISITION_SCHEMA_VERSION",
    "DOCLAYNET_CHECKSUM_CANDIDATE_SCHEMA_VERSION",
    "DOCLAYNET_SELECTED_FILE_MANIFEST_SCHEMA_VERSION",
    "DocLayNetAcquisitionResult",
    "DocLayNetChecksumCandidate",
    "DocLayNetUpstreamObservation",
    "acquire_doclaynet_selected_dataset_v1",
    "bootstrap_doclaynet_checksum_candidate_v1",
    "download_doclaynet_part_v1",
    "hash_doclaynet_archive_identity_v1",
    "observe_doclaynet_upstream_v1",
]
