from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Final

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_REPOSITORY_ROOT,
    Data01ValidationError,
    DatasetEntry,
    RemoteFile,
    assert_acquisition_authorized,
    build_acquisition_manifest_payload,
    build_file_manifest_payload,
    load_data01_registry,
    validate_acquired_files,
    verify_huggingface_upstream,
    verify_materialized_dataset_at_path_v1,
)

P6_Q01_CLOUD_CORD_DATASET_ID: Final[str] = "cord-v2"
P6_Q01_CLOUD_CORD_REPOSITORY_ID: Final[str] = "naver-clova-ix/cord-v2"
P6_Q01_CLOUD_CORD_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
P6_Q01_CLOUD_CORD_FILE_COUNT: Final[int] = 6
P6_Q01_CLOUD_CORD_SIZE_BYTES: Final[int] = 2_307_284_272
P6_Q01_CLOUD_CORD_FILE_MANIFEST_SHA256: Final[str] = (
    "fbe3786f627248993ee4e8de3a283bfcbd8620a917406bb7e3b279957dbc0f78"
)

_CONTROL_FILES: Final[frozenset[str]] = frozenset(
    {"acquisition_manifest.json", "file_manifest.json"}
)
_COPY_CHUNK_BYTES: Final[int] = 1024 * 1024
_DOWNLOAD_ATTEMPTS: Final[int] = 3


class P6Q01CloudCordAcquisitionError(RuntimeError):
    """Raised when the bounded Linux CORD acquisition cannot complete safely."""


class _CloudDownloadTransportError(P6Q01CloudCordAcquisitionError):
    pass


def _canonical_json_bytes(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode()


def _is_link_like(path: Path) -> bool:
    return path.is_symlink() or path.is_junction()


def _assert_no_link_components(path: Path) -> None:
    current = Path(path.anchor)
    for part in path.parts[1:]:
        current /= part
        if (current.exists() or current.is_symlink()) and _is_link_like(current):
            raise P6Q01CloudCordAcquisitionError(
                "cloud corpus runtime path must not contain symlink or junction components"
            )


def _validate_linux_runtime_root(runtime_root: Path, *, create: bool) -> Path:
    if not sys.platform.startswith("linux"):
        raise P6Q01CloudCordAcquisitionError(
            "cloud CORD acquisition is authorized only on a Linux runtime plane"
        )
    if not runtime_root.is_absolute():
        raise P6Q01CloudCordAcquisitionError("cloud corpus runtime root must be absolute")
    _assert_no_link_components(runtime_root)
    if not runtime_root.exists() and not create:
        raise P6Q01CloudCordAcquisitionError("cloud corpus runtime root is missing")
    if runtime_root.exists() and (not runtime_root.is_dir() or _is_link_like(runtime_root)):
        raise P6Q01CloudCordAcquisitionError(
            "cloud corpus runtime root must be a regular directory"
        )
    if create:
        runtime_root.mkdir(parents=True, exist_ok=True)
    resolved = runtime_root.resolve(strict=True)
    try:
        resolved.relative_to(DATA01_REPOSITORY_ROOT.resolve(strict=True))
    except ValueError:
        return resolved
    raise P6Q01CloudCordAcquisitionError(
        "cloud corpus runtime assets must not be written inside the repository"
    )


def _trusted_cord_dataset() -> DatasetEntry:
    dataset = load_data01_registry().by_id(P6_Q01_CLOUD_CORD_DATASET_ID)
    if (
        dataset.repository_id != P6_Q01_CLOUD_CORD_REPOSITORY_ID
        or dataset.revision_or_release != P6_Q01_CLOUD_CORD_REVISION
        or dataset.expected_file_count != P6_Q01_CLOUD_CORD_FILE_COUNT
        or dataset.expected_size_bytes != P6_Q01_CLOUD_CORD_SIZE_BYTES
        or dataset.file_manifest_sha256 != P6_Q01_CLOUD_CORD_FILE_MANIFEST_SHA256
        or dataset.external_relative_path != f"cord/v2/{P6_Q01_CLOUD_CORD_REVISION}"
    ):
        raise P6Q01CloudCordAcquisitionError("trusted CORD cloud identity drifted")
    assert_acquisition_authorized(dataset)
    return dataset


def _dataset_destination(*, runtime_root: Path, dataset: DatasetEntry, create_root: bool) -> Path:
    root = _validate_linux_runtime_root(runtime_root, create=create_root)
    destination = root.joinpath(*PurePosixPath(dataset.external_relative_path).parts)
    resolved = destination.resolve(strict=False)
    try:
        resolved.relative_to(root)
    except ValueError as exc:
        raise P6Q01CloudCordAcquisitionError(
            "cloud CORD destination escapes the runtime root"
        ) from exc
    return resolved


def _download_cloud_file_once(
    *, url: str, target: Path, expected: RemoteFile, timeout_seconds: float
) -> None:
    digest = hashlib.sha256()
    size = 0
    request = urllib.request.Request(url, headers={"User-Agent": "Zephyr-P6-Q01-CORD/1"})
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            with target.open("xb") as stream:
                while chunk := response.read(_COPY_CHUNK_BYTES):
                    size += len(chunk)
                    if size > expected.size:
                        raise P6Q01CloudCordAcquisitionError(
                            f"cloud CORD download exceeds declared size: {expected.path}"
                        )
                    digest.update(chunk)
                    stream.write(chunk)
                stream.flush()
                os.fsync(stream.fileno())
    except P6Q01CloudCordAcquisitionError:
        raise
    except (OSError, TimeoutError, urllib.error.URLError) as exc:
        raise _CloudDownloadTransportError(f"cloud CORD download failed: {expected.path}") from exc
    if size != expected.size or digest.hexdigest() != expected.sha256:
        raise P6Q01CloudCordAcquisitionError(
            f"cloud CORD download hash/size drifted: {expected.path}"
        )


def _download_cloud_file(
    *, url: str, target: Path, expected: RemoteFile, timeout_seconds: float
) -> None:
    for attempt in range(_DOWNLOAD_ATTEMPTS):
        target.unlink(missing_ok=True)
        try:
            _download_cloud_file_once(
                url=url,
                target=target,
                expected=expected,
                timeout_seconds=timeout_seconds,
            )
            return
        except _CloudDownloadTransportError:
            target.unlink(missing_ok=True)
            if attempt + 1 == _DOWNLOAD_ATTEMPTS:
                raise
        except P6Q01CloudCordAcquisitionError:
            target.unlink(missing_ok=True)
            raise
    raise AssertionError("unreachable cloud CORD download retry state")


def _write_control(path: Path, payload: object) -> None:
    with path.open("xb") as stream:
        stream.write(_canonical_json_bytes(payload))
        stream.flush()
        os.fsync(stream.fileno())


def _acquire_cloud_huggingface_selection(
    dataset: DatasetEntry,
    *,
    runtime_root: Path,
    timeout_seconds: float,
) -> dict[str, object]:
    source = dataset.manifest_source
    if source.kind != "huggingface_revision" or source.download_base_url is None:
        raise P6Q01CloudCordAcquisitionError("CORD has no pinned Hugging Face download source")
    destination = _dataset_destination(
        runtime_root=runtime_root,
        dataset=dataset,
        create_root=True,
    )
    destination.parent.mkdir(parents=True, exist_ok=True)
    _assert_no_link_components(destination.parent)
    if destination.exists() or _is_link_like(destination):
        raise P6Q01CloudCordAcquisitionError("cloud CORD destination already exists")

    lock_path = destination.parent / f".{dataset.dataset_id}.cloud-acquisition.lock"
    lock_descriptor: int | None = None
    staging: Path | None = None
    try:
        lock_descriptor = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        if destination.exists() or _is_link_like(destination):
            raise P6Q01CloudCordAcquisitionError("cloud CORD destination already exists")
        files = verify_huggingface_upstream(dataset, timeout_seconds=timeout_seconds)
        staging = Path(
            tempfile.mkdtemp(prefix=f".{dataset.dataset_id}.cloud-", dir=destination.parent)
        )
        for expected in files:
            target = staging.joinpath(*PurePosixPath(expected.path).parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            remote_path = urllib.parse.quote(expected.path, safe="/")
            url = f"{source.download_base_url.rstrip('/')}/{remote_path}?download=true"
            _download_cloud_file(
                url=url,
                target=target,
                expected=expected,
                timeout_seconds=timeout_seconds,
            )
        validate_acquired_files(staging, files)
        _write_control(staging / "file_manifest.json", build_file_manifest_payload(dataset, files))
        _write_control(
            staging / "acquisition_manifest.json",
            build_acquisition_manifest_payload(dataset, files, retrieved_at=datetime.now(UTC)),
        )
        validate_acquired_files(staging, files, allowed_control_files=_CONTROL_FILES)
        verify_materialized_dataset_at_path_v1(dataset, destination=staging)
        staging.replace(destination)
        staging = None
        return verify_materialized_dataset_at_path_v1(dataset, destination=destination)
    except FileExistsError as exc:
        raise P6Q01CloudCordAcquisitionError(
            "another cloud CORD acquisition owns the destination"
        ) from exc
    except Data01ValidationError as exc:
        raise P6Q01CloudCordAcquisitionError(
            "cloud CORD acquisition failed DATA01 contract validation"
        ) from exc
    except OSError as exc:
        raise P6Q01CloudCordAcquisitionError("cloud CORD filesystem operation failed") from exc
    finally:
        if lock_descriptor is not None:
            try:
                os.close(lock_descriptor)
                lock_path.unlink(missing_ok=True)
            except OSError as exc:
                raise P6Q01CloudCordAcquisitionError(
                    "cloud CORD acquisition lock cleanup failed"
                ) from exc
        if staging is not None:
            shutil.rmtree(staging, ignore_errors=True)


def acquire_p6_q01_cloud_cord_v2(
    *, runtime_root: Path, timeout_seconds: float = 300.0
) -> dict[str, object]:
    """Acquire the frozen six-file CORD selection on an external Linux cloud plane."""

    if timeout_seconds <= 0:
        raise P6Q01CloudCordAcquisitionError("cloud CORD timeout must be positive")
    return _acquire_cloud_huggingface_selection(
        _trusted_cord_dataset(),
        runtime_root=runtime_root,
        timeout_seconds=timeout_seconds,
    )


def verify_p6_q01_cloud_cord_v2(*, runtime_root: Path) -> dict[str, object]:
    """Revalidate the cloud CORD materialization without network access."""

    dataset = _trusted_cord_dataset()
    destination = _dataset_destination(
        runtime_root=runtime_root,
        dataset=dataset,
        create_root=False,
    )
    try:
        return verify_materialized_dataset_at_path_v1(dataset, destination=destination)
    except Data01ValidationError as exc:
        raise P6Q01CloudCordAcquisitionError(
            "cloud CORD materialization failed DATA01 contract validation"
        ) from exc


__all__ = [
    "P6_Q01_CLOUD_CORD_DATASET_ID",
    "P6_Q01_CLOUD_CORD_FILE_COUNT",
    "P6_Q01_CLOUD_CORD_FILE_MANIFEST_SHA256",
    "P6_Q01_CLOUD_CORD_REPOSITORY_ID",
    "P6_Q01_CLOUD_CORD_REVISION",
    "P6_Q01_CLOUD_CORD_SIZE_BYTES",
    "P6Q01CloudCordAcquisitionError",
    "acquire_p6_q01_cloud_cord_v2",
    "verify_p6_q01_cloud_cord_v2",
]
