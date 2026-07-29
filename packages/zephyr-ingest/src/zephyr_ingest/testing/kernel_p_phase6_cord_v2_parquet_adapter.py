from __future__ import annotations

import ctypes
import hashlib
import json
import os
import re
import stat
import subprocess
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from ctypes import wintypes
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePosixPath
from types import TracebackType
from typing import IO, Callable, Final, Literal, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_DEFAULT_REGISTRY_PATH,
    Data01ValidationError,
    RemoteFile,
    build_acquisition_manifest_payload,
    build_file_manifest_payload,
    load_data01_registry,
    validate_declared_file_manifest,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    P6_Q01_DATA01_CORD_ADAPTER_ID,
    P6_Q01_DATA01_CORD_SELECTOR_ID,
    P6_Q01_DATA01_REGISTRY_PATH,
    OcrCaseCandidateV1,
    build_ocr_selection_manifest_v1,
    select_ocr_cases_v1,
    validate_ocr_selection_manifest_payload_v1,
)

CordAdapterOperation = Literal["development_inventory", "release_holdout_inventory"]

P6_Q01_ADAPTER01_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-ADAPTER01"
P6_Q01_ADAPTER01_PROFILE_ID: Final[str] = "p6-q01-cord-v2-pyarrow25-py312-v3"
P6_Q01_ADAPTER01_PROFILE_SCHEMA: Final[str] = "kernel_p_phase6_cord_v2_adapter_runtime_profile_v3"
P6_Q01_ADAPTER01_MANIFEST_SCHEMA: Final[str] = "kernel_p_phase6_cord_v2_adapter_manifest_v1"
P6_Q01_ADAPTER01_REQUEST_SCHEMA: Final[str] = "kernel_p_phase6_cord_v2_adapter_request_v1"
P6_Q01_ADAPTER01_WORKER_RESULT_SCHEMA: Final[str] = (
    "kernel_p_phase6_cord_v2_adapter_worker_result_v1"
)
P6_Q01_ADAPTER01_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_Q01_ADAPTER01_PROFILE_PATH: Final[Path] = (
    P6_Q01_ADAPTER01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_cord_v2_adapter_runtime_profile.json"
)
P6_Q01_ADAPTER01_WORKER_PATH: Final[Path] = (
    P6_Q01_ADAPTER01_REPOSITORY_ROOT / "tools" / "_kernel_p_phase6_cord_v2_parquet_worker.py"
)
P6_Q01_ADAPTER01_DATASET_ID: Final[str] = "cord-v2"
P6_Q01_ADAPTER01_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
P6_Q01_ADAPTER01_WORKER_SHA256: Final[str] = (
    "7fa3585f1b7defeddab90561388a667fbab3af2e22b5e68699fa8c1452bfec0c"
)

_EXPECTED_RUNTIME_PYTHON_RELATIVE_PATH: Final[str] = (
    "benchmark/p6-q01-cord-v2-parquet-v1/py312-pyarrow25.0.0/Scripts/python.exe"
)
_EXPECTED_PYTHON_HOME_RELATIVE_PATH: Final[str] = (
    "benchmark/p6-q01-cord-v2-parquet-v1/py312-pyarrow25.0.0/python-home"
)
_EXPECTED_PYTHON_VERSION: Final[str] = "3.12.6"
_EXPECTED_PYTHON_SHA256: Final[str] = (
    "3470f7919170d235d7e6079691462c4b217745ec67ee612e745730e46d98f238"
)
_EXPECTED_PYVENV_CONFIG_SHA256: Final[str] = (
    "a326e33ef9f9744c24978c7081a73845eea483fb75669871c589092793f6a418"
)
_EXPECTED_RUNTIME_BUNDLE_FILE_COUNT: Final[int] = 827
_EXPECTED_RUNTIME_BUNDLE_SHA256: Final[str] = (
    "cb262c0d94036465acd831cc7ccd2dde67913106978d8474676534ecba720007"
)
_EXPECTED_PYTHON_HOME_FILE_COUNT: Final[int] = 50
_EXPECTED_PYTHON_HOME_SHA256: Final[str] = (
    "4527db4e1a2f1b99857cedbb0c4b42fa0e64f1f01d2fbc53b4f4986a765b8ce7"
)
_PYTHON_HOME_INTEGRITY_POLICY: Final[str] = (
    "complete_single_link_file_closure_with_parent_read_lease_v1"
)
_RUNTIME_BUNDLE_INTEGRITY_POLICY: Final[str] = (
    "complete_single_link_content_closure_with_parent_read_lease_v1"
)
_NETWORK_POLICY: Final[str] = "python_audit_and_fixed_local_volume_only_v2"
_EXPECTED_PYARROW_VERSION: Final[str] = "25.0.0"
_EXPECTED_PYARROW_RECORD_SHA256: Final[str] = (
    "ab1cc71e4314cb7f43570ad03e1792755fa44a08d575a7e24e2c3d2b52ec874c"
)
_EXPECTED_DISTRIBUTION_INVENTORY_SHA256: Final[str] = (
    "0831239ff984d8230fcd2546ba0704759bb9d68b82fe0694f8809eda8f13619a"
)
_EXPECTED_WHEEL_FILENAME: Final[str] = "pyarrow-25.0.0-cp312-cp312-win_amd64.whl"
_EXPECTED_WHEEL_SHA256: Final[str] = (
    "3f356afe61186395c861d5cd63dc21ff7d5fa335012a4668d979257df7fea0f5"
)
_MAX_CONTROL_BYTES: Final[int] = 1_000_000
_MAX_PYTHON_HOME_FILES: Final[int] = 1_000
_MAX_PYTHON_HOME_BYTES: Final[int] = 500_000_000
_MAX_RUNTIME_LEASE_FILES: Final[int] = 10_000
_MAX_WORKER_OUTPUT_BYTES: Final[int] = 4_000_000
_MAX_WORKER_STDERR_BYTES: Final[int] = 16_384
_MAX_CASES: Final[int] = 100_000
_WORKER_TIMEOUT_SECONDS: Final[float] = 1_800.0
_WINDOWS_DRIVE_FIXED: Final[int] = 3
_WINDOWS_GENERIC_READ: Final[int] = 0x80000000
_WINDOWS_FILE_SHARE_READ: Final[int] = 0x00000001
_WINDOWS_OPEN_EXISTING: Final[int] = 3
_WINDOWS_INVALID_HANDLE_VALUE: Final[int | None] = ctypes.c_void_p(-1).value
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_GIT_OBJECT_RE: Final[re.Pattern[str]] = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "holdout_evaluated_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "numeric_dense_slice_coverage_not_claimed",
    "ocr_provider_quality_not_claimed",
    "ocr_release_authority_ready_not_claimed",
    "phase6_complete_not_claimed",
    "production_readiness_not_claimed",
    "thresholds_frozen_not_claimed",
)


class CordV2ParquetAdapterValidationError(ValueError):
    """Raised when the CORD adapter control or evidence boundary is invalid."""


class CordV2ParquetAdapterExecutionError(RuntimeError):
    """Raised when the isolated CORD adapter worker fails closed."""


@dataclass(slots=True)
class _RuntimeReadLease:
    runtime_root: Path
    relative_paths: tuple[str, ...]
    closure_sha256: str
    handles: tuple[int, ...]
    close_handle: Callable[..., object]
    closed: bool = False

    def assert_unchanged(self) -> None:
        if self.closed:
            raise CordV2ParquetAdapterValidationError("adapter runtime lease is closed")
        if _runtime_bundle_file_inventory(self.runtime_root) != self.relative_paths:
            raise CordV2ParquetAdapterValidationError(
                "adapter runtime file inventory changed while leased"
            )

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        failed = False
        for handle in reversed(self.handles):
            try:
                closed = bool(self.close_handle(ctypes.c_void_p(handle)))
            except (OSError, TypeError, ValueError):
                failed = True
            else:
                failed = failed or not closed
        if failed:
            raise CordV2ParquetAdapterExecutionError("adapter runtime lease could not be released")

    def __enter__(self) -> _RuntimeReadLease:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        del exc, traceback
        try:
            self.close()
        except CordV2ParquetAdapterExecutionError:
            if exc_type is None:
                raise


@dataclass(frozen=True, slots=True)
class CordAdapterDistributionV1:
    name: str
    version: str
    record_sha256: str


@dataclass(frozen=True, slots=True)
class CordAdapterRuntimeProfileV1:
    profile_id: str
    runtime_python_relative_path: str
    runtime_bundle_file_count: int
    runtime_bundle_sha256: str
    python_home_relative_path: str
    python_home_file_count: int
    python_home_sha256: str
    python_version: str
    python_sha256: str
    pyvenv_config_sha256: str
    pyarrow_version: str
    distribution_inventory: tuple[CordAdapterDistributionV1, ...]
    distribution_inventory_sha256: str
    worker_source_ref: str
    worker_source_sha256: str
    profile_sha256: str

    def runtime_facts(self) -> dict[str, object]:
        return {
            "bytecode_disabled": True,
            "distribution_inventory": [
                {
                    "name": item.name,
                    "record_sha256": item.record_sha256,
                    "version": item.version,
                }
                for item in self.distribution_inventory
            ],
            "distribution_inventory_sha256": self.distribution_inventory_sha256,
            "distribution_integrity_verified": True,
            "fixed_local_volume_verified": True,
            "isolated_mode": True,
            "local_filesystem_only": True,
            "network_audit_hook_installed": True,
            "network_boundary": _NETWORK_POLICY,
            "pyarrow_version": self.pyarrow_version,
            "python_home_file_count": self.python_home_file_count,
            "python_home_integrity_verified": True,
            "python_home_sha256": self.python_home_sha256,
            "python_sha256": self.python_sha256,
            "python_version": self.python_version,
            "pyvenv_config_sha256": self.pyvenv_config_sha256,
            "runtime_bundle_file_count": self.runtime_bundle_file_count,
            "runtime_bundle_integrity_verified": True,
            "runtime_bundle_sha256": self.runtime_bundle_sha256,
            "runtime_file_read_lease_verified": True,
            "site_import_disabled": True,
        }


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise CordV2ParquetAdapterValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _read_bounded_json(path: Path, *, label: str) -> tuple[dict[str, object], bytes]:
    if path.is_symlink():
        raise CordV2ParquetAdapterValidationError(f"{label} cannot be a symlink")
    try:
        resolved = path.resolve(strict=True)
        file_stat = resolved.stat()
        if (
            not stat.S_ISREG(file_stat.st_mode)
            or file_stat.st_nlink != 1
            or file_stat.st_size > _MAX_CONTROL_BYTES
        ):
            raise CordV2ParquetAdapterValidationError(
                f"{label} must be a bounded single-link regular file"
            )
        raw = resolved.read_bytes()
    except OSError as exc:
        raise CordV2ParquetAdapterValidationError(f"{label} cannot be read") from exc
    if not raw or len(raw) > _MAX_CONTROL_BYTES:
        raise CordV2ParquetAdapterValidationError(f"{label} has an invalid byte size")
    try:
        value = cast(
            "object",
            json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CordV2ParquetAdapterValidationError(f"{label} is not strict UTF-8 JSON") from exc
    if type(value) is not dict:
        raise CordV2ParquetAdapterValidationError(f"{label} must be an exact JSON object")
    return cast("dict[str, object]", value), raw


def _exact_keys(
    value: Mapping[str, object],
    expected: frozenset[str],
    *,
    label: str,
) -> None:
    if frozenset(value) != expected:
        raise CordV2ParquetAdapterValidationError(f"{label} keys are invalid")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value:
        raise CordV2ParquetAdapterValidationError(f"{label} must be a non-empty string")
    return value


def _sha256(value: object, *, label: str) -> str:
    raw = _string(value, label=label)
    if _SHA256_RE.fullmatch(raw) is None:
        raise CordV2ParquetAdapterValidationError(f"{label} must be lowercase SHA-256")
    return raw


def _integer(value: object, *, label: str, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise CordV2ParquetAdapterValidationError(f"{label} is outside its integer bounds")
    return value


def _safe_ref(value: object, *, label: str) -> str:
    raw = _string(value, label=label)
    parsed = PurePosixPath(raw)
    if (
        len(raw) > 512
        or "\\" in raw
        or ":" in raw
        or parsed.is_absolute()
        or any(part in {"", ".", ".."} for part in parsed.parts)
    ):
        raise CordV2ParquetAdapterValidationError(f"{label} must be a safe relative ref")
    return raw


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink() or current.is_junction():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _windows_api(
    name: str,
    argtypes: tuple[object, ...],
    restype: object,
) -> Callable[..., object]:
    win_dll_factory = cast(
        "Callable[..., object] | None",
        getattr(ctypes, "WinDLL", None),
    )
    if win_dll_factory is None:
        raise CordV2ParquetAdapterValidationError("Windows runtime lease API is unavailable")
    try:
        kernel32 = win_dll_factory("kernel32", use_last_error=True)
        function = getattr(kernel32, name, None)
    except (OSError, TypeError, ValueError) as exc:
        raise CordV2ParquetAdapterValidationError(
            "Windows runtime lease API is unavailable"
        ) from exc
    if not callable(function):
        raise CordV2ParquetAdapterValidationError("Windows runtime lease API is unavailable")
    setattr(function, "argtypes", list(argtypes))
    setattr(function, "restype", restype)
    return function


def _windows_drive_type(path: Path) -> int | None:
    if os.name != "nt":
        return None
    anchor = path.anchor
    if not anchor:
        return None
    get_drive_type = _windows_api(
        "GetDriveTypeW",
        (wintypes.LPCWSTR,),
        wintypes.UINT,
    )
    try:
        raw = get_drive_type(anchor)
    except (OSError, TypeError, ValueError) as exc:
        raise CordV2ParquetAdapterValidationError(
            "adapter filesystem volume cannot be classified"
        ) from exc
    if not isinstance(raw, int):
        raise CordV2ParquetAdapterValidationError("adapter filesystem volume cannot be classified")
    return raw


def _is_forbidden_network_or_device_path(path: Path) -> bool:
    normalized = str(path).replace("/", "\\")
    if normalized.startswith(("\\\\", "\\?\\", "\\.\\")):
        return True
    drive_type = _windows_drive_type(path)
    return drive_type is not None and drive_type != _WINDOWS_DRIVE_FIXED


def _runtime_bundle_file_inventory(root: Path) -> tuple[str, ...]:
    if (
        _is_forbidden_network_or_device_path(root)
        or _path_has_link_component(root)
        or not root.is_dir()
    ):
        raise CordV2ParquetAdapterValidationError("adapter runtime bundle is invalid")
    entries: list[str] = []
    seen: set[str] = set()
    for current_raw, directory_names, file_names in os.walk(root, followlinks=False):
        current = Path(current_raw)
        directory_names.sort(key=str.casefold)
        file_names.sort(key=str.casefold)
        for directory_name in directory_names:
            directory = current / directory_name
            if directory.is_symlink() or directory.is_junction():
                raise CordV2ParquetAdapterValidationError(
                    "adapter runtime bundle contains a linked directory"
                )
        for file_name in file_names:
            path = current / file_name
            if path.is_symlink() or path.is_junction():
                raise CordV2ParquetAdapterValidationError(
                    "adapter runtime bundle contains a linked file"
                )
            file_stat = path.stat()
            if not stat.S_ISREG(file_stat.st_mode) or file_stat.st_nlink != 1:
                raise CordV2ParquetAdapterValidationError(
                    "adapter runtime bundle file is not single-link regular"
                )
            relative_path = path.relative_to(root).as_posix()
            parsed = PurePosixPath(relative_path)
            folded = relative_path.casefold()
            if (
                not relative_path
                or "\\" in relative_path
                or parsed.is_absolute()
                or any(part in {"", ".", ".."} for part in parsed.parts)
                or folded in seen
            ):
                raise CordV2ParquetAdapterValidationError("adapter runtime bundle path is invalid")
            seen.add(folded)
            entries.append(relative_path)
            if len(entries) > _MAX_RUNTIME_LEASE_FILES:
                raise CordV2ParquetAdapterValidationError(
                    "adapter runtime bundle exceeds its file bound"
                )
    if not entries:
        raise CordV2ParquetAdapterValidationError("adapter runtime bundle is empty")
    entries.sort(key=str.casefold)
    return tuple(entries)


def _runtime_bundle_content_closure(
    root: Path,
    *,
    relative_paths: tuple[str, ...] | None = None,
) -> tuple[int, str]:
    paths = relative_paths or _runtime_bundle_file_inventory(root)
    entries: list[dict[str, object]] = []
    for relative_path in paths:
        path = root.joinpath(*PurePosixPath(relative_path).parts)
        before = path.stat()
        sha256 = _sha256_file(path)
        after = path.stat()
        if (
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
            before.st_ctime_ns,
            before.st_nlink,
        ) != (
            after.st_ino,
            after.st_size,
            after.st_mtime_ns,
            after.st_ctime_ns,
            after.st_nlink,
        ):
            raise CordV2ParquetAdapterValidationError(
                "adapter runtime bundle changed during verification"
            )
        entries.append(
            {
                "path": relative_path,
                "sha256": sha256,
                "size_bytes": before.st_size,
            }
        )
    return len(entries), hashlib.sha256(_canonical_json_bytes(entries)).hexdigest()


def inspect_cord_adapter_runtime_bundle_closure_v1(root: Path) -> tuple[int, str]:
    """Return the exact file-count and content digest for an adapter runtime bundle."""
    return _runtime_bundle_content_closure(root)


def acquire_cord_adapter_runtime_read_lease_v1(
    *,
    runtime_python: Path,
    worker_path: Path,
    expected_file_count: int,
    expected_closure_sha256: str,
) -> _RuntimeReadLease:
    """Hold read-only Windows handles for the complete adapter runtime execution."""
    if os.name != "nt":
        raise CordV2ParquetAdapterValidationError("adapter runtime read lease requires Windows")
    runtime_root = runtime_python.parent.parent.resolve(strict=True)
    relative_paths = _runtime_bundle_file_inventory(runtime_root)
    create_file = _windows_api(
        "CreateFileW",
        (
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.c_void_p,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ),
        wintypes.HANDLE,
    )
    close_handle = _windows_api(
        "CloseHandle",
        (wintypes.HANDLE,),
        wintypes.BOOL,
    )
    paths = (worker_path.resolve(strict=True),) + tuple(
        runtime_root.joinpath(*PurePosixPath(item).parts) for item in relative_paths
    )
    handles: list[int] = []
    try:
        for path in paths:
            raw_handle = create_file(
                str(path),
                _WINDOWS_GENERIC_READ,
                _WINDOWS_FILE_SHARE_READ,
                None,
                _WINDOWS_OPEN_EXISTING,
                0,
                None,
            )
            if (
                not isinstance(raw_handle, int)
                or raw_handle <= 0
                or raw_handle == _WINDOWS_INVALID_HANDLE_VALUE
            ):
                raise CordV2ParquetAdapterValidationError(
                    "adapter runtime file lease could not be acquired"
                )
            handles.append(raw_handle)
        lease = _RuntimeReadLease(
            runtime_root=runtime_root,
            relative_paths=relative_paths,
            closure_sha256="",
            handles=tuple(handles),
            close_handle=close_handle,
        )
        lease.assert_unchanged()
        file_count, closure_sha256 = _runtime_bundle_content_closure(
            runtime_root,
            relative_paths=relative_paths,
        )
        if file_count != expected_file_count or closure_sha256 != expected_closure_sha256:
            raise CordV2ParquetAdapterValidationError("adapter runtime bundle closure drifted")
        lease.closure_sha256 = closure_sha256
        return lease
    except BaseException as setup_exc:
        failed = False
        for handle in reversed(handles):
            try:
                closed = bool(close_handle(ctypes.c_void_p(handle)))
            except (OSError, TypeError, ValueError):
                failed = True
            else:
                failed = failed or not closed
        if failed:
            raise CordV2ParquetAdapterExecutionError(
                "adapter runtime lease cleanup failed"
            ) from setup_exc
        raise


def _python_home_inventory(root: Path) -> tuple[int, str]:
    if (
        _is_forbidden_network_or_device_path(root)
        or _path_has_link_component(root)
        or not root.is_dir()
    ):
        raise CordV2ParquetAdapterValidationError("adapter Python home is invalid")
    entries: list[dict[str, object]] = []
    seen: set[str] = set()
    total_bytes = 0
    for current_raw, directory_names, file_names in os.walk(root, followlinks=False):
        current = Path(current_raw)
        directory_names.sort(key=str.casefold)
        file_names.sort(key=str.casefold)
        for directory_name in directory_names:
            directory = current / directory_name
            if directory.is_symlink() or directory.is_junction():
                raise CordV2ParquetAdapterValidationError(
                    "adapter Python home contains a linked directory"
                )
        for file_name in file_names:
            path = current / file_name
            if path.is_symlink() or path.is_junction():
                raise CordV2ParquetAdapterValidationError(
                    "adapter Python home contains a linked file"
                )
            before = path.stat()
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                raise CordV2ParquetAdapterValidationError(
                    "adapter Python home file is not single-link regular"
                )
            relative_path = path.relative_to(root).as_posix()
            parsed = PurePosixPath(relative_path)
            folded = relative_path.casefold()
            if (
                not relative_path
                or "\\" in relative_path
                or parsed.is_absolute()
                or any(part in {"", ".", ".."} for part in parsed.parts)
                or folded in seen
            ):
                raise CordV2ParquetAdapterValidationError("adapter Python home path is invalid")
            seen.add(folded)
            total_bytes += before.st_size
            if len(entries) >= _MAX_PYTHON_HOME_FILES or total_bytes > _MAX_PYTHON_HOME_BYTES:
                raise CordV2ParquetAdapterValidationError(
                    "adapter Python home closure exceeds its bounds"
                )
            sha256 = _sha256_file(path)
            after = path.stat()
            if (
                before.st_ino,
                before.st_size,
                before.st_mtime_ns,
                before.st_ctime_ns,
                before.st_nlink,
            ) != (
                after.st_ino,
                after.st_size,
                after.st_mtime_ns,
                after.st_ctime_ns,
                after.st_nlink,
            ):
                raise CordV2ParquetAdapterValidationError(
                    "adapter Python home changed during verification"
                )
            entries.append(
                {
                    "path": relative_path,
                    "sha256": sha256,
                    "size_bytes": before.st_size,
                }
            )
    if not entries:
        raise CordV2ParquetAdapterValidationError("adapter Python home is empty")
    entries.sort(key=lambda item: cast("str", item["path"]).casefold())
    return len(entries), hashlib.sha256(_canonical_json_bytes(entries)).hexdigest()


def inspect_cord_adapter_python_home_closure_v1(root: Path) -> tuple[int, str]:
    """Return the exact file-count and content digest for a dedicated Python home."""
    return _python_home_inventory(root)


def _sha256_file(path: Path, *, maximum: int | None = None) -> str:
    try:
        if path.is_symlink():
            raise CordV2ParquetAdapterValidationError("file cannot be a symlink")
        resolved = path.resolve(strict=True)
        file_stat = resolved.stat()
        if not stat.S_ISREG(file_stat.st_mode) or file_stat.st_nlink != 1:
            raise CordV2ParquetAdapterValidationError("file must be a single-link regular file")
        if maximum is not None and file_stat.st_size > maximum:
            raise CordV2ParquetAdapterValidationError("file exceeds its byte limit")
        digest = hashlib.sha256()
        with resolved.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
    except OSError as exc:
        raise CordV2ParquetAdapterValidationError("file cannot be hashed") from exc
    return digest.hexdigest()


def load_cord_adapter_runtime_profile_v1(
    path: Path = P6_Q01_ADAPTER01_PROFILE_PATH,
) -> CordAdapterRuntimeProfileV1:
    payload, raw = _read_bounded_json(path, label="CORD adapter runtime profile")
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_id",
                "dependency_wheel",
                "distribution_inventory",
                "distribution_integrity_policy",
                "distribution_inventory_sha256",
                "network_policy",
                "profile_id",
                "pyarrow_version",
                "python_home_file_count",
                "python_home_integrity_policy",
                "python_home_relative_path",
                "python_home_sha256",
                "python_invocation_flags",
                "python_sha256",
                "python_version",
                "pyvenv_config_sha256",
                "revision",
                "runtime_bundle_file_count",
                "runtime_bundle_integrity_policy",
                "runtime_bundle_sha256",
                "runtime_python_relative_path",
                "schema_version",
                "worker_source_ref",
                "worker_source_sha256",
            }
        ),
        label="CORD adapter runtime profile",
    )
    if (
        payload["schema_version"] != P6_Q01_ADAPTER01_PROFILE_SCHEMA
        or payload["revision"] != "3"
        or payload["adapter_id"] != P6_Q01_DATA01_CORD_ADAPTER_ID
        or payload["profile_id"] != P6_Q01_ADAPTER01_PROFILE_ID
        or payload["network_policy"] != _NETWORK_POLICY
        or payload["distribution_integrity_policy"] != "wheel_record_full_file_verification_v1"
        or payload["python_home_integrity_policy"] != _PYTHON_HOME_INTEGRITY_POLICY
        or payload["runtime_bundle_integrity_policy"] != _RUNTIME_BUNDLE_INTEGRITY_POLICY
        or payload["python_invocation_flags"] != ["-I", "-S", "-B"]
    ):
        raise CordV2ParquetAdapterValidationError("CORD adapter profile identity drifted")
    wheel = payload["dependency_wheel"]
    if type(wheel) is not dict:
        raise CordV2ParquetAdapterValidationError("dependency wheel must be an exact object")
    wheel_payload = cast("dict[str, object]", wheel)
    _exact_keys(
        wheel_payload,
        frozenset({"filename", "sha256"}),
        label="dependency wheel",
    )
    if (
        wheel_payload["filename"] != _EXPECTED_WHEEL_FILENAME
        or wheel_payload["sha256"] != _EXPECTED_WHEEL_SHA256
    ):
        raise CordV2ParquetAdapterValidationError("dependency wheel identity drifted")
    distributions_value = payload["distribution_inventory"]
    if type(distributions_value) is not list:
        raise CordV2ParquetAdapterValidationError("distribution inventory drifted")
    distributions = cast("list[object]", distributions_value)
    if len(distributions) != 1:
        raise CordV2ParquetAdapterValidationError("distribution inventory drifted")
    distribution = distributions[0]
    if type(distribution) is not dict:
        raise CordV2ParquetAdapterValidationError(
            "distribution inventory item must be an exact object"
        )
    distribution_payload = cast("dict[str, object]", distribution)
    _exact_keys(
        distribution_payload,
        frozenset({"name", "record_sha256", "version"}),
        label="distribution inventory item",
    )
    identity = CordAdapterDistributionV1(
        name=_string(distribution_payload["name"], label="distribution.name"),
        version=_string(distribution_payload["version"], label="distribution.version"),
        record_sha256=_sha256(
            distribution_payload["record_sha256"],
            label="distribution.record_sha256",
        ),
    )
    runtime_python_relative_path = _safe_ref(
        payload["runtime_python_relative_path"],
        label="runtime_python_relative_path",
    )
    python_home_relative_path = _safe_ref(
        payload["python_home_relative_path"],
        label="python_home_relative_path",
    )
    worker_source_ref = _safe_ref(payload["worker_source_ref"], label="worker_source_ref")
    profile = CordAdapterRuntimeProfileV1(
        profile_id=_string(payload["profile_id"], label="profile_id"),
        runtime_python_relative_path=runtime_python_relative_path,
        runtime_bundle_file_count=_integer(
            payload["runtime_bundle_file_count"],
            label="runtime_bundle_file_count",
            minimum=1,
            maximum=_MAX_RUNTIME_LEASE_FILES,
        ),
        runtime_bundle_sha256=_sha256(
            payload["runtime_bundle_sha256"],
            label="runtime_bundle_sha256",
        ),
        python_home_relative_path=python_home_relative_path,
        python_home_file_count=_integer(
            payload["python_home_file_count"],
            label="python_home_file_count",
            minimum=1,
            maximum=_MAX_PYTHON_HOME_FILES,
        ),
        python_home_sha256=_sha256(
            payload["python_home_sha256"],
            label="python_home_sha256",
        ),
        python_version=_string(payload["python_version"], label="python_version"),
        python_sha256=_sha256(payload["python_sha256"], label="python_sha256"),
        pyvenv_config_sha256=_sha256(
            payload["pyvenv_config_sha256"],
            label="pyvenv_config_sha256",
        ),
        pyarrow_version=_string(payload["pyarrow_version"], label="pyarrow_version"),
        distribution_inventory=(identity,),
        distribution_inventory_sha256=_sha256(
            payload["distribution_inventory_sha256"],
            label="distribution_inventory_sha256",
        ),
        worker_source_ref=worker_source_ref,
        worker_source_sha256=_sha256(
            payload["worker_source_sha256"],
            label="worker_source_sha256",
        ),
        profile_sha256=hashlib.sha256(raw).hexdigest(),
    )
    expected = (
        P6_Q01_ADAPTER01_PROFILE_ID,
        _EXPECTED_RUNTIME_PYTHON_RELATIVE_PATH,
        _EXPECTED_RUNTIME_BUNDLE_FILE_COUNT,
        _EXPECTED_RUNTIME_BUNDLE_SHA256,
        _EXPECTED_PYTHON_HOME_RELATIVE_PATH,
        _EXPECTED_PYTHON_HOME_FILE_COUNT,
        _EXPECTED_PYTHON_HOME_SHA256,
        _EXPECTED_PYTHON_VERSION,
        _EXPECTED_PYTHON_SHA256,
        _EXPECTED_PYVENV_CONFIG_SHA256,
        _EXPECTED_PYARROW_VERSION,
        (
            CordAdapterDistributionV1(
                "pyarrow",
                _EXPECTED_PYARROW_VERSION,
                _EXPECTED_PYARROW_RECORD_SHA256,
            ),
        ),
        _EXPECTED_DISTRIBUTION_INVENTORY_SHA256,
        "tools/_kernel_p_phase6_cord_v2_parquet_worker.py",
        P6_Q01_ADAPTER01_WORKER_SHA256,
    )
    actual = (
        profile.profile_id,
        profile.runtime_python_relative_path,
        profile.runtime_bundle_file_count,
        profile.runtime_bundle_sha256,
        profile.python_home_relative_path,
        profile.python_home_file_count,
        profile.python_home_sha256,
        profile.python_version,
        profile.python_sha256,
        profile.pyvenv_config_sha256,
        profile.pyarrow_version,
        profile.distribution_inventory,
        profile.distribution_inventory_sha256,
        profile.worker_source_ref,
        profile.worker_source_sha256,
    )
    if actual != expected:
        raise CordV2ParquetAdapterValidationError("CORD adapter closed profile drifted")
    worker_path = P6_Q01_ADAPTER01_REPOSITORY_ROOT / profile.worker_source_ref
    if (
        worker_path != P6_Q01_ADAPTER01_WORKER_PATH
        or _sha256_file(worker_path, maximum=1_000_000) != profile.worker_source_sha256
    ):
        raise CordV2ParquetAdapterValidationError("CORD adapter worker source drifted")
    return profile


def _parse_control_file_manifest(
    corpus_root: Path,
) -> tuple[tuple[RemoteFile, ...], str, str]:
    dataset = load_data01_registry().by_id(P6_Q01_ADAPTER01_DATASET_ID)
    payload, raw = _read_bounded_json(
        corpus_root / "file_manifest.json",
        label="CORD file manifest",
    )
    _exact_keys(
        payload,
        frozenset(
            {
                "dataset_id",
                "file_manifest_sha256",
                "files",
                "revision_or_release",
                "schema_version",
            }
        ),
        label="CORD file manifest",
    )
    files_value = payload["files"]
    if type(files_value) is not list:
        raise CordV2ParquetAdapterValidationError("CORD file manifest files must be an array")
    raw_files = cast("list[object]", files_value)
    files: list[RemoteFile] = []
    for index, value in enumerate(raw_files):
        if type(value) is not dict:
            raise CordV2ParquetAdapterValidationError(
                "CORD file manifest entry must be an exact object"
            )
        item = cast("dict[str, object]", value)
        _exact_keys(
            item,
            frozenset({"path", "sha256", "size"}),
            label=f"CORD file manifest files[{index}]",
        )
        files.append(
            RemoteFile(
                path=_safe_ref(item["path"], label=f"files[{index}].path"),
                sha256=_sha256(item["sha256"], label=f"files[{index}].sha256"),
                size=_integer(
                    item["size"],
                    label=f"files[{index}].size",
                    minimum=1,
                    maximum=4_000_000_000,
                ),
            )
        )
    file_tuple = tuple(files)
    try:
        validate_declared_file_manifest(dataset, file_tuple)
        if payload != build_file_manifest_payload(dataset, file_tuple):
            raise CordV2ParquetAdapterValidationError("CORD file manifest drifted")
    except Data01ValidationError as exc:
        raise CordV2ParquetAdapterValidationError("CORD file manifest drifted") from exc
    acquisition_payload, acquisition_raw = _read_bounded_json(
        corpus_root / "acquisition_manifest.json",
        label="CORD acquisition manifest",
    )
    retrieved_at_raw = _string(
        acquisition_payload.get("retrieved_at"),
        label="CORD acquisition manifest retrieved_at",
    )
    try:
        retrieved_at = datetime.fromisoformat(retrieved_at_raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise CordV2ParquetAdapterValidationError(
            "CORD acquisition manifest retrieved_at is invalid"
        ) from exc
    try:
        expected_acquisition = build_acquisition_manifest_payload(
            dataset,
            file_tuple,
            retrieved_at=retrieved_at,
        )
    except Data01ValidationError as exc:
        raise CordV2ParquetAdapterValidationError("CORD acquisition manifest drifted") from exc
    if acquisition_payload != expected_acquisition:
        raise CordV2ParquetAdapterValidationError("CORD acquisition manifest drifted")
    return (
        file_tuple,
        hashlib.sha256(raw).hexdigest(),
        hashlib.sha256(acquisition_raw).hexdigest(),
    )


def _validate_external_root(path: Path, *, label: str) -> Path:
    if (
        not path.is_absolute()
        or _is_forbidden_network_or_device_path(path)
        or _path_has_link_component(path)
    ):
        raise CordV2ParquetAdapterValidationError(f"{label} is invalid")
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise CordV2ParquetAdapterValidationError(f"{label} is unavailable") from exc
    if not resolved.is_dir():
        raise CordV2ParquetAdapterValidationError(f"{label} must be a directory")
    return resolved


def _python_home_for_runtime(
    runtime_python: Path,
    *,
    external_runtime_root: Path,
    profile: CordAdapterRuntimeProfileV1,
) -> Path:
    expected_home = external_runtime_root / profile.python_home_relative_path
    resolved_expected_home = _validate_external_root(
        expected_home,
        label="adapter Python home",
    )
    pyvenv_config = runtime_python.parent.parent / "pyvenv.cfg"
    try:
        raw = pyvenv_config.read_bytes()
        text = raw.decode("utf-8")
    except (OSError, UnicodeError) as exc:
        raise CordV2ParquetAdapterValidationError("adapter pyvenv identity is unavailable") from exc
    home_lines = tuple(
        line.partition("=")[2].strip()
        for line in text.splitlines()
        if line.partition("=")[0].strip().casefold() == "home"
    )
    if len(home_lines) != 1:
        raise CordV2ParquetAdapterValidationError("adapter pyvenv home is invalid")
    configured_home = Path(home_lines[0])
    if (
        not configured_home.is_absolute()
        or _is_forbidden_network_or_device_path(configured_home)
        or _path_has_link_component(configured_home)
    ):
        raise CordV2ParquetAdapterValidationError("adapter pyvenv home is invalid")
    try:
        resolved_configured_home = configured_home.resolve(strict=True)
    except OSError as exc:
        raise CordV2ParquetAdapterValidationError("adapter pyvenv home is unavailable") from exc
    if resolved_configured_home != resolved_expected_home:
        raise CordV2ParquetAdapterValidationError("adapter pyvenv home drifted")
    return resolved_expected_home


def _validate_python_runtime_closure(
    runtime_python: Path,
    *,
    external_runtime_root: Path,
    profile: CordAdapterRuntimeProfileV1,
) -> None:
    python_home = _python_home_for_runtime(
        runtime_python,
        external_runtime_root=external_runtime_root,
        profile=profile,
    )
    file_count, closure_sha256 = inspect_cord_adapter_python_home_closure_v1(python_home)
    if file_count != profile.python_home_file_count or closure_sha256 != profile.python_home_sha256:
        raise CordV2ParquetAdapterValidationError("adapter Python home closure drifted")


def _runtime_python(
    external_runtime_root: Path,
    *,
    profile: CordAdapterRuntimeProfileV1,
) -> Path:
    root = _validate_external_root(external_runtime_root, label="adapter runtime root")
    python = root / profile.runtime_python_relative_path
    if _path_has_link_component(python):
        raise CordV2ParquetAdapterValidationError("adapter runtime Python traverses a link")
    try:
        resolved = python.resolve(strict=True)
        if not resolved.is_relative_to(root) or not resolved.is_file():
            raise CordV2ParquetAdapterValidationError("adapter runtime Python is invalid")
    except OSError as exc:
        raise CordV2ParquetAdapterValidationError("adapter runtime Python is unavailable") from exc
    if _sha256_file(resolved) != profile.python_sha256:
        raise CordV2ParquetAdapterValidationError("adapter runtime Python identity drifted")
    pyvenv_config = resolved.parent.parent / "pyvenv.cfg"
    if _sha256_file(pyvenv_config, maximum=4096) != profile.pyvenv_config_sha256:
        raise CordV2ParquetAdapterValidationError("adapter pyvenv identity drifted")
    _python_home_for_runtime(
        resolved,
        external_runtime_root=root,
        profile=profile,
    )
    return resolved


def _selected_files(
    files: Sequence[RemoteFile],
    *,
    operation: CordAdapterOperation,
) -> tuple[tuple[RemoteFile, str], ...]:
    selected: list[tuple[RemoteFile, str]] = []
    for item in files:
        name = PurePosixPath(item.path).name
        source_split = name.split("-", maxsplit=1)[0]
        if source_split not in {"train", "validation", "test"}:
            raise CordV2ParquetAdapterValidationError("CORD source split is invalid")
        if (operation == "development_inventory" and source_split in {"train", "validation"}) or (
            operation == "release_holdout_inventory" and source_split == "test"
        ):
            selected.append((item, source_split))
    expected_splits = {"train", "validation"} if operation == "development_inventory" else {"test"}
    if {item[1] for item in selected} != expected_splits:
        raise CordV2ParquetAdapterValidationError(
            "CORD operation does not resolve its exact split inventory"
        )
    return tuple(selected)


def _read_stream_bounded(
    stream: IO[bytes],
    *,
    maximum: int,
    label: str,
    process: subprocess.Popen[bytes],
) -> bytes:
    chunks: list[bytes] = []
    total = 0
    try:
        while True:
            chunk = stream.read(min(65_536, maximum + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > maximum:
                with suppress(OSError):
                    process.kill()
                raise CordV2ParquetAdapterExecutionError(f"{label} exceeded its byte limit")
            chunks.append(chunk)
    finally:
        stream.close()
    return b"".join(chunks)


def _worker_environment(work_root: Path, *, runtime_python: Path) -> dict[str, str]:
    environment: dict[str, str] = {
        "HF_HUB_OFFLINE": "1",
        "PATH": str(runtime_python.parent),
        "PYTHONHASHSEED": "0",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONNOUSERSITE": "1",
        "PYTHONUTF8": "1",
        "TEMP": str(work_root),
        "TMP": str(work_root),
        "TRANSFORMERS_OFFLINE": "1",
        "ZEPHYR_NETWORK_POLICY": _NETWORK_POLICY,
    }
    for name in ("COMSPEC", "PATHEXT", "SYSTEMDRIVE", "SYSTEMROOT", "WINDIR"):
        value = os.environ.get(name)
        if value is not None:
            environment[name] = value
    return environment


def _invoke_worker(
    *,
    runtime_python: Path,
    request: Mapping[str, object],
    work_root: Path,
) -> bytes:
    encoded = _canonical_json_bytes(request)
    if len(encoded) > 64_000:
        raise CordV2ParquetAdapterValidationError("adapter request exceeds its byte limit")
    try:
        process = subprocess.Popen(
            (
                str(runtime_python),
                "-I",
                "-S",
                "-B",
                str(P6_Q01_ADAPTER01_WORKER_PATH),
            ),
            cwd=P6_Q01_ADAPTER01_REPOSITORY_ROOT,
            env=_worker_environment(work_root, runtime_python=runtime_python),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except OSError as exc:
        raise CordV2ParquetAdapterExecutionError("adapter worker is unavailable") from exc
    if process.stdin is None or process.stdout is None or process.stderr is None:
        with suppress(OSError):
            process.kill()
        process.wait()
        raise CordV2ParquetAdapterExecutionError("adapter worker pipes are unavailable")
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="cord-adapter") as executor:
        stdout_future = executor.submit(
            _read_stream_bounded,
            process.stdout,
            maximum=_MAX_WORKER_OUTPUT_BYTES,
            label="adapter stdout",
            process=process,
        )
        stderr_future = executor.submit(
            _read_stream_bounded,
            process.stderr,
            maximum=_MAX_WORKER_STDERR_BYTES,
            label="adapter stderr",
            process=process,
        )
        try:
            process.stdin.write(encoded)
            process.stdin.close()
            returncode = process.wait(timeout=_WORKER_TIMEOUT_SECONDS)
        except (OSError, subprocess.TimeoutExpired) as exc:
            with suppress(OSError):
                process.kill()
            process.wait()
            raise CordV2ParquetAdapterExecutionError("adapter worker failed or timed out") from exc
        stdout = stdout_future.result()
        stderr = stderr_future.result()
    if returncode != 0 or stderr:
        raise CordV2ParquetAdapterExecutionError("adapter worker rejected the source")
    return stdout


def _worker_candidate(value: object, *, index: int) -> OcrCaseCandidateV1:
    if type(value) is not dict:
        raise CordV2ParquetAdapterValidationError("worker candidate must be an exact object")
    payload = cast("dict[str, object]", value)
    _exact_keys(
        payload,
        frozenset(
            {
                "dataset_id",
                "ground_truth_sha256",
                "input_sha256",
                "revision_or_release",
                "slice_ids",
                "source_case_ref",
                "source_split",
            }
        ),
        label=f"worker candidates[{index}]",
    )
    slices = payload["slice_ids"]
    if type(slices) is not list or slices != ["receipt"]:
        raise CordV2ParquetAdapterValidationError("worker candidate slices drifted")
    return OcrCaseCandidateV1(
        dataset_id=_string(payload["dataset_id"], label="candidate.dataset_id"),
        revision_or_release=_string(
            payload["revision_or_release"],
            label="candidate.revision_or_release",
        ),
        source_split=_string(payload["source_split"], label="candidate.source_split"),
        source_case_ref=_safe_ref(
            payload["source_case_ref"],
            label="candidate.source_case_ref",
        ),
        input_sha256=_sha256(payload["input_sha256"], label="candidate.input_sha256"),
        ground_truth_sha256=_sha256(
            payload["ground_truth_sha256"],
            label="candidate.ground_truth_sha256",
        ),
        slice_ids=("receipt",),
    )


def _candidate_payload(candidate: OcrCaseCandidateV1) -> dict[str, object]:
    return {
        "dataset_id": candidate.dataset_id,
        "ground_truth_sha256": candidate.ground_truth_sha256,
        "input_sha256": candidate.input_sha256,
        "revision_or_release": candidate.revision_or_release,
        "slice_ids": list(candidate.slice_ids),
        "source_case_ref": candidate.source_case_ref,
        "source_split": candidate.source_split,
    }


def _decode_worker_result(
    raw: bytes,
    *,
    operation: CordAdapterOperation,
    profile: CordAdapterRuntimeProfileV1,
    selected_files: Sequence[tuple[RemoteFile, str]],
) -> tuple[tuple[OcrCaseCandidateV1, ...], list[dict[str, object]], str]:
    if not raw or len(raw) > _MAX_WORKER_OUTPUT_BYTES:
        raise CordV2ParquetAdapterValidationError("adapter worker output has invalid size")
    try:
        value = cast(
            "object",
            json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CordV2ParquetAdapterValidationError(
            "adapter worker output is not strict UTF-8 JSON"
        ) from exc
    if type(value) is not dict:
        raise CordV2ParquetAdapterValidationError("adapter worker output must be an object")
    payload = cast("dict[str, object]", value)
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_id",
                "candidate_count",
                "candidate_set_sha256",
                "candidates",
                "dataset_id",
                "file_observations",
                "operation",
                "profile_id",
                "revision_or_release",
                "runtime_facts",
                "schema_version",
            }
        ),
        label="adapter worker result",
    )
    if (
        payload["schema_version"] != P6_Q01_ADAPTER01_WORKER_RESULT_SCHEMA
        or payload["adapter_id"] != P6_Q01_DATA01_CORD_ADAPTER_ID
        or payload["dataset_id"] != P6_Q01_ADAPTER01_DATASET_ID
        or payload["revision_or_release"] != P6_Q01_ADAPTER01_REVISION
        or payload["profile_id"] != profile.profile_id
        or payload["operation"] != operation
        or payload["runtime_facts"] != profile.runtime_facts()
    ):
        raise CordV2ParquetAdapterValidationError("adapter worker result identity drifted")
    candidates_value = payload["candidates"]
    if type(candidates_value) is not list:
        raise CordV2ParquetAdapterValidationError("adapter candidate inventory is invalid")
    raw_candidates = cast("list[object]", candidates_value)
    if not 1 <= len(raw_candidates) <= _MAX_CASES:
        raise CordV2ParquetAdapterValidationError("adapter candidate inventory is invalid")
    candidates = tuple(
        _worker_candidate(item, index=index) for index, item in enumerate(raw_candidates)
    )
    if payload["candidate_count"] != len(candidates):
        raise CordV2ParquetAdapterValidationError("adapter candidate count drifted")
    refs = tuple(item.source_case_ref for item in candidates)
    if len(refs) != len(set(refs)):
        raise CordV2ParquetAdapterValidationError("adapter candidates must be unique")
    candidate_payloads = [_candidate_payload(item) for item in candidates]
    candidate_set_sha256 = hashlib.sha256(_canonical_json_bytes(candidate_payloads)).hexdigest()
    if payload["candidate_set_sha256"] != candidate_set_sha256:
        raise CordV2ParquetAdapterValidationError("adapter candidate set hash drifted")
    observations_value = payload["file_observations"]
    if type(observations_value) is not list:
        raise CordV2ParquetAdapterValidationError("adapter file observations are invalid")
    observations = cast("list[object]", observations_value)
    if len(observations) != len(selected_files):
        raise CordV2ParquetAdapterValidationError("adapter file observation count drifted")
    normalized_observations: list[dict[str, object]] = []
    for index, (value, expected) in enumerate(zip(observations, selected_files, strict=True)):
        if type(value) is not dict:
            raise CordV2ParquetAdapterValidationError(
                "adapter file observation must be an exact object"
            )
        observation = cast("dict[str, object]", value)
        _exact_keys(
            observation,
            frozenset(
                {
                    "parquet_schema_sha256",
                    "path",
                    "row_count",
                    "sha256",
                    "size_bytes",
                    "source_split",
                }
            ),
            label=f"file observations[{index}]",
        )
        source_file, source_split = expected
        if (
            observation["path"] != source_file.path
            or observation["sha256"] != source_file.sha256
            or observation["size_bytes"] != source_file.size
            or observation["source_split"] != source_split
        ):
            raise CordV2ParquetAdapterValidationError("adapter file observation drifted")
        _sha256(
            observation["parquet_schema_sha256"],
            label="file observation schema SHA",
        )
        _integer(
            observation["row_count"],
            label="file observation row count",
            minimum=1,
            maximum=_MAX_CASES,
        )
        normalized_observations.append(dict(observation))
    if sum(cast("int", item["row_count"]) for item in normalized_observations) != len(candidates):
        raise CordV2ParquetAdapterValidationError("adapter file row totals drifted")
    expected_refs = tuple(
        f"{observation['path']}#row={row_index}"
        for observation in normalized_observations
        for row_index in range(cast("int", observation["row_count"]))
    )
    if refs != expected_refs:
        raise CordV2ParquetAdapterValidationError(
            "adapter candidates do not match manifest file-local row order"
        )
    return candidates, normalized_observations, candidate_set_sha256


def _validate_cord_v2_parquet_adapter_manifest_structure_v1(
    payload: Mapping[str, object],
    *,
    corpus_root: Path,
) -> dict[str, object]:
    if type(payload) is not dict:
        raise CordV2ParquetAdapterValidationError("adapter manifest must be an exact JSON object")
    manifest = cast("dict[str, object]", payload)
    _exact_keys(
        manifest,
        frozenset(
            {
                "acquisition_manifest_sha256",
                "adapter_id",
                "adapter_manifest_sha256",
                "authority_registry_sha256",
                "candidate_count",
                "candidate_set_sha256",
                "candidates",
                "data01_registry_sha256",
                "dataset_id",
                "file_manifest_control_sha256",
                "file_manifest_sha256",
                "file_observations",
                "gate_id",
                "ground_truth_persisted",
                "holdout_authorization_sha256",
                "input_bytes_persisted",
                "nonclaims",
                "operation",
                "profile_id",
                "profile_sha256",
                "public_artifact_allowed",
                "revision_or_release",
                "schema_version",
                "selection_manifests",
                "test_holdout_accessed",
                "worker_source_sha256",
            }
        ),
        label="adapter manifest",
    )
    profile = load_cord_adapter_runtime_profile_v1()
    dataset = load_data01_registry().by_id(P6_Q01_ADAPTER01_DATASET_ID)
    if (
        manifest["schema_version"] != P6_Q01_ADAPTER01_MANIFEST_SCHEMA
        or manifest["gate_id"] != P6_Q01_ADAPTER01_GATE_ID
        or manifest["adapter_id"] != P6_Q01_DATA01_CORD_ADAPTER_ID
        or manifest["dataset_id"] != P6_Q01_ADAPTER01_DATASET_ID
        or manifest["revision_or_release"] != P6_Q01_ADAPTER01_REVISION
        or manifest["operation"] != "development_inventory"
        or manifest["profile_id"] != profile.profile_id
        or manifest["profile_sha256"] != profile.profile_sha256
        or manifest["worker_source_sha256"] != profile.worker_source_sha256
        or manifest["file_manifest_sha256"] != dataset.file_manifest_sha256
        or manifest["holdout_authorization_sha256"] is not None
        or manifest["ground_truth_persisted"] is not False
        or manifest["input_bytes_persisted"] is not False
        or manifest["public_artifact_allowed"] is not False
        or manifest["test_holdout_accessed"] is not False
        or manifest["nonclaims"] != list(_EXPECTED_NONCLAIMS)
    ):
        raise CordV2ParquetAdapterValidationError("adapter manifest policy drifted")
    resolved_corpus_root = _validate_external_root(corpus_root, label="CORD corpus root")
    files, file_manifest_control_sha256, acquisition_manifest_sha256 = _parse_control_file_manifest(
        resolved_corpus_root
    )
    selected_files = _selected_files(files, operation="development_inventory")
    if (
        manifest["file_manifest_control_sha256"] != file_manifest_control_sha256
        or manifest["acquisition_manifest_sha256"] != acquisition_manifest_sha256
        or manifest["authority_registry_sha256"]
        != _sha256_file(P6_Q01_DATA01_REGISTRY_PATH, maximum=_MAX_CONTROL_BYTES)
        or manifest["data01_registry_sha256"]
        != _sha256_file(DATA01_DEFAULT_REGISTRY_PATH, maximum=_MAX_CONTROL_BYTES)
    ):
        raise CordV2ParquetAdapterValidationError("adapter manifest control binding drifted")
    observations_value = manifest["file_observations"]
    if type(observations_value) is not list:
        raise CordV2ParquetAdapterValidationError("adapter manifest file observations are invalid")
    observations = cast("list[object]", observations_value)
    if len(observations) != len(selected_files):
        raise CordV2ParquetAdapterValidationError("adapter manifest file observation count drifted")
    expected_refs: list[str] = []
    total_rows = 0
    for index, (value, expected) in enumerate(zip(observations, selected_files, strict=True)):
        if type(value) is not dict:
            raise CordV2ParquetAdapterValidationError(
                "adapter manifest file observation must be an exact object"
            )
        observation = cast("dict[str, object]", value)
        _exact_keys(
            observation,
            frozenset(
                {
                    "parquet_schema_sha256",
                    "path",
                    "row_count",
                    "sha256",
                    "size_bytes",
                    "source_split",
                }
            ),
            label=f"adapter manifest file observations[{index}]",
        )
        source_file, source_split = expected
        row_count = _integer(
            observation["row_count"],
            label=f"file observations[{index}].row_count",
            minimum=1,
            maximum=_MAX_CASES,
        )
        if (
            observation["path"] != source_file.path
            or observation["sha256"] != source_file.sha256
            or observation["size_bytes"] != source_file.size
            or observation["source_split"] != source_split
        ):
            raise CordV2ParquetAdapterValidationError("adapter manifest file observation drifted")
        _sha256(
            observation["parquet_schema_sha256"],
            label=f"file observations[{index}].parquet_schema_sha256",
        )
        expected_refs.extend(
            f"{source_file.path}#row={row_index}" for row_index in range(row_count)
        )
        total_rows += row_count
    candidates_value = manifest["candidates"]
    if type(candidates_value) is not list:
        raise CordV2ParquetAdapterValidationError("adapter manifest candidates are invalid")
    raw_candidates = cast("list[object]", candidates_value)
    candidates = tuple(
        _worker_candidate(item, index=index) for index, item in enumerate(raw_candidates)
    )
    if (
        not candidates
        or len(candidates) != total_rows
        or manifest["candidate_count"] != len(candidates)
        or tuple(item.source_case_ref for item in candidates) != tuple(expected_refs)
    ):
        raise CordV2ParquetAdapterValidationError("adapter manifest candidate inventory drifted")
    candidate_payloads = [_candidate_payload(item) for item in candidates]
    candidate_set_sha256 = hashlib.sha256(_canonical_json_bytes(candidate_payloads)).hexdigest()
    if manifest["candidate_set_sha256"] != candidate_set_sha256:
        raise CordV2ParquetAdapterValidationError("adapter manifest candidate set hash drifted")
    by_ref = {item.source_case_ref: item for item in candidates}
    if len(by_ref) != len(candidates):
        raise CordV2ParquetAdapterValidationError("adapter manifest contains duplicate candidates")
    selections_value = manifest["selection_manifests"]
    if type(selections_value) is not list:
        raise CordV2ParquetAdapterValidationError("adapter manifest selection inventory is invalid")
    raw_selections = cast("list[object]", selections_value)
    if len(raw_selections) != 2:
        raise CordV2ParquetAdapterValidationError("adapter manifest selection inventory drifted")
    expected_roles = ("calibration", "candidate")
    for index, (selection_value, expected_role) in enumerate(
        zip(raw_selections, expected_roles, strict=True)
    ):
        if type(selection_value) is not dict:
            raise CordV2ParquetAdapterValidationError(
                "adapter selection manifest must be an exact object"
            )
        selection = validate_ocr_selection_manifest_payload_v1(
            cast("dict[str, object]", selection_value)
        )
        if selection["evaluation_role"] != expected_role:
            raise CordV2ParquetAdapterValidationError("adapter selection role drifted")
        selected_cases = cast("list[object]", selection["cases"])
        for case_value in selected_cases:
            case = cast("dict[str, object]", case_value)
            source_ref = cast("str", case["source_case_ref"])
            candidate = by_ref.get(source_ref)
            if candidate is None or (
                case["input_sha256"],
                case["ground_truth_sha256"],
                case["source_split"],
            ) != (
                candidate.input_sha256,
                candidate.ground_truth_sha256,
                candidate.source_split,
            ):
                raise CordV2ParquetAdapterValidationError(
                    f"adapter selection case binding drifted at index {index}"
                )
    seal = _sha256(
        manifest["adapter_manifest_sha256"],
        label="adapter_manifest_sha256",
    )
    unsigned = dict(manifest)
    del unsigned["adapter_manifest_sha256"]
    if seal != hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest():
        raise CordV2ParquetAdapterValidationError("adapter manifest seal drifted")
    return dict(manifest)


def run_cord_v2_parquet_adapter_v1(
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    operation: CordAdapterOperation = "development_inventory",
    calibration_limit: int = 100,
    candidate_limit: int = 100,
    holdout_limit: int = 100,
    holdout_authorization_path: Path | None = None,
) -> dict[str, object]:
    if operation != "development_inventory":
        raise CordV2ParquetAdapterValidationError(
            "CORD test holdout is not authorized by ADAPTER01"
        )
    if holdout_authorization_path is not None:
        raise CordV2ParquetAdapterValidationError(
            "development operation cannot receive holdout authorization"
        )
    del holdout_limit
    profile = load_cord_adapter_runtime_profile_v1()
    resolved_runtime_root = _validate_external_root(
        external_runtime_root,
        label="adapter runtime root",
    )
    runtime_python = _runtime_python(resolved_runtime_root, profile=profile)
    _validate_python_runtime_closure(
        runtime_python,
        external_runtime_root=resolved_runtime_root,
        profile=profile,
    )
    resolved_corpus_root = _validate_external_root(corpus_root, label="CORD corpus root")
    dataset = load_data01_registry().by_id(P6_Q01_ADAPTER01_DATASET_ID)
    expected_corpus_root = Path(dataset.external_relative_path)
    if len(resolved_corpus_root.parts) < len(expected_corpus_root.parts) or tuple(
        part.casefold() for part in resolved_corpus_root.parts[-len(expected_corpus_root.parts) :]
    ) != tuple(part.casefold() for part in expected_corpus_root.parts):
        raise CordV2ParquetAdapterValidationError("CORD corpus root identity drifted")
    resolved_work_root = _validate_external_root(work_root, label="adapter work root")
    if resolved_work_root == resolved_corpus_root or resolved_work_root.is_relative_to(
        resolved_corpus_root
    ):
        raise CordV2ParquetAdapterValidationError("adapter work root cannot be inside corpus")
    files, file_manifest_control_sha256, acquisition_manifest_sha256 = _parse_control_file_manifest(
        resolved_corpus_root
    )
    selected_files = _selected_files(files, operation=operation)
    authorization_sha256 = None
    request: dict[str, object] = {
        "adapter_id": P6_Q01_DATA01_CORD_ADAPTER_ID,
        "corpus_root": str(resolved_corpus_root),
        "dataset_id": P6_Q01_ADAPTER01_DATASET_ID,
        "files": [
            {
                "path": item.path,
                "sha256": item.sha256,
                "size_bytes": item.size,
                "source_split": source_split,
            }
            for item, source_split in selected_files
        ],
        "holdout_authorization_sha256": authorization_sha256,
        "max_rows": _MAX_CASES,
        "operation": operation,
        "profile_id": profile.profile_id,
        "revision_or_release": P6_Q01_ADAPTER01_REVISION,
        "schema_version": P6_Q01_ADAPTER01_REQUEST_SCHEMA,
    }
    raw = b""
    with acquire_cord_adapter_runtime_read_lease_v1(
        runtime_python=runtime_python,
        worker_path=P6_Q01_ADAPTER01_WORKER_PATH,
        expected_file_count=profile.runtime_bundle_file_count,
        expected_closure_sha256=profile.runtime_bundle_sha256,
    ) as runtime_lease:
        locked_profile = load_cord_adapter_runtime_profile_v1()
        locked_runtime_python = _runtime_python(
            resolved_runtime_root,
            profile=locked_profile,
        )
        if locked_profile != profile or locked_runtime_python != runtime_python:
            raise CordV2ParquetAdapterValidationError(
                "adapter runtime identity changed before worker launch"
            )
        _validate_python_runtime_closure(
            runtime_python,
            external_runtime_root=resolved_runtime_root,
            profile=profile,
        )
        raw = _invoke_worker(
            runtime_python=runtime_python,
            request=request,
            work_root=resolved_work_root,
        )
        _validate_python_runtime_closure(
            runtime_python,
            external_runtime_root=resolved_runtime_root,
            profile=profile,
        )
        runtime_lease.assert_unchanged()
    candidates, file_observations, candidate_set_sha256 = _decode_worker_result(
        raw,
        operation=operation,
        profile=profile,
        selected_files=selected_files,
    )
    selection_manifests: list[dict[str, object]] = []
    limits = {
        "train": _integer(
            calibration_limit,
            label="calibration_limit",
            minimum=1,
            maximum=_MAX_CASES,
        ),
        "validation": _integer(
            candidate_limit,
            label="candidate_limit",
            minimum=1,
            maximum=_MAX_CASES,
        ),
    }
    roles = {"train": "calibration", "validation": "candidate"}
    for source_split in ("train", "validation"):
        split_candidates = tuple(item for item in candidates if item.source_split == source_split)
        selected = select_ocr_cases_v1(
            split_candidates,
            dataset_id=P6_Q01_ADAPTER01_DATASET_ID,
            evaluation_role=cast("Literal['calibration', 'candidate']", roles[source_split]),
            purpose="development",
            limit=min(limits[source_split], len(split_candidates)),
        )
        selection_manifests.append(
            build_ocr_selection_manifest_v1(
                selected,
                selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
            )
        )
    authority_registry_sha256 = _sha256_file(
        P6_Q01_DATA01_REGISTRY_PATH,
        maximum=_MAX_CONTROL_BYTES,
    )
    data01_registry_sha256 = _sha256_file(
        DATA01_DEFAULT_REGISTRY_PATH,
        maximum=_MAX_CONTROL_BYTES,
    )
    manifest: dict[str, object] = {
        "acquisition_manifest_sha256": acquisition_manifest_sha256,
        "adapter_id": P6_Q01_DATA01_CORD_ADAPTER_ID,
        "authority_registry_sha256": authority_registry_sha256,
        "candidate_count": len(candidates),
        "candidate_set_sha256": candidate_set_sha256,
        "candidates": [_candidate_payload(item) for item in candidates],
        "data01_registry_sha256": data01_registry_sha256,
        "dataset_id": P6_Q01_ADAPTER01_DATASET_ID,
        "file_manifest_control_sha256": file_manifest_control_sha256,
        "file_manifest_sha256": dataset.file_manifest_sha256,
        "file_observations": file_observations,
        "gate_id": P6_Q01_ADAPTER01_GATE_ID,
        "ground_truth_persisted": False,
        "holdout_authorization_sha256": authorization_sha256,
        "input_bytes_persisted": False,
        "nonclaims": list(_EXPECTED_NONCLAIMS),
        "operation": operation,
        "profile_id": profile.profile_id,
        "profile_sha256": profile.profile_sha256,
        "public_artifact_allowed": False,
        "revision_or_release": P6_Q01_ADAPTER01_REVISION,
        "schema_version": P6_Q01_ADAPTER01_MANIFEST_SCHEMA,
        "selection_manifests": selection_manifests,
        "test_holdout_accessed": False,
        "worker_source_sha256": profile.worker_source_sha256,
    }
    manifest["adapter_manifest_sha256"] = hashlib.sha256(
        _canonical_json_bytes(manifest)
    ).hexdigest()
    return _validate_cord_v2_parquet_adapter_manifest_structure_v1(
        manifest,
        corpus_root=resolved_corpus_root,
    )


def validate_cord_v2_parquet_adapter_manifest_v1(
    payload: Mapping[str, object],
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
) -> dict[str, object]:
    """Rebuild and compare persisted evidence using the current locked worker."""
    manifest = _validate_cord_v2_parquet_adapter_manifest_structure_v1(
        payload,
        corpus_root=corpus_root,
    )
    selections = cast("list[dict[str, object]]", manifest["selection_manifests"])
    calibration_limit = _integer(
        selections[0]["case_count"],
        label="calibration selection case_count",
        minimum=1,
        maximum=_MAX_CASES,
    )
    candidate_limit = _integer(
        selections[1]["case_count"],
        label="candidate selection case_count",
        minimum=1,
        maximum=_MAX_CASES,
    )
    rebuilt = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
        calibration_limit=calibration_limit,
        candidate_limit=candidate_limit,
    )
    if rebuilt != manifest:
        raise CordV2ParquetAdapterValidationError(
            "persisted adapter manifest does not match locked worker reconstruction"
        )
    return manifest


def write_cord_v2_parquet_adapter_manifest_v1(
    output_path: Path,
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    operation: CordAdapterOperation = "development_inventory",
    calibration_limit: int = 100,
    candidate_limit: int = 100,
    holdout_limit: int = 100,
    holdout_authorization_path: Path | None = None,
) -> Path:
    if output_path.is_symlink():
        raise CordV2ParquetAdapterValidationError("adapter output cannot be a symlink")
    parent = output_path.parent
    parent.mkdir(parents=True, exist_ok=True)
    if _path_has_link_component(parent):
        raise CordV2ParquetAdapterValidationError("adapter output parent traverses a link")
    if output_path.exists():
        raise CordV2ParquetAdapterValidationError("adapter output already exists")
    manifest = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
        operation=operation,
        calibration_limit=calibration_limit,
        candidate_limit=candidate_limit,
        holdout_limit=holdout_limit,
        holdout_authorization_path=holdout_authorization_path,
    )
    temporary = output_path.with_suffix(f"{output_path.suffix}.tmp")
    if temporary.exists() or temporary.is_symlink():
        raise CordV2ParquetAdapterValidationError("adapter output staging path exists")
    try:
        temporary.write_bytes(_canonical_json_bytes(manifest))
        temporary.replace(output_path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return output_path


__all__ = [
    "P6_Q01_ADAPTER01_GATE_ID",
    "P6_Q01_ADAPTER01_MANIFEST_SCHEMA",
    "P6_Q01_ADAPTER01_PROFILE_ID",
    "P6_Q01_ADAPTER01_PROFILE_PATH",
    "CordAdapterRuntimeProfileV1",
    "CordV2ParquetAdapterExecutionError",
    "CordV2ParquetAdapterValidationError",
    "acquire_cord_adapter_runtime_read_lease_v1",
    "inspect_cord_adapter_python_home_closure_v1",
    "inspect_cord_adapter_runtime_bundle_closure_v1",
    "load_cord_adapter_runtime_profile_v1",
    "run_cord_v2_parquet_adapter_v1",
    "validate_cord_v2_parquet_adapter_manifest_v1",
    "write_cord_v2_parquet_adapter_manifest_v1",
]
