from __future__ import annotations

import ctypes
import errno
import hashlib
import importlib.metadata
import json
import os
import re
import stat
import sys
from base64 import urlsafe_b64encode
from collections.abc import Mapping
from csv import reader as csv_reader
from ctypes import wintypes
from pathlib import Path, PurePosixPath
from typing import Callable, Final, cast

_RUNTIME_SITE_PACKAGES: Final[Path] = (
    Path(sys.executable).resolve().parent.parent / "Lib" / "site-packages"
)
_PYTHON_VERSION: Final[str] = "3.12.6"
_PYTHON_SHA256: Final[str] = "3470f7919170d235d7e6079691462c4b217745ec67ee612e745730e46d98f238"
_PYVENV_CONFIG_SHA256: Final[str] = (
    "a326e33ef9f9744c24978c7081a73845eea483fb75669871c589092793f6a418"
)
_RUNTIME_BUNDLE_FILE_COUNT: Final[int] = 827
_RUNTIME_BUNDLE_SHA256: Final[str] = (
    "cb262c0d94036465acd831cc7ccd2dde67913106978d8474676534ecba720007"
)
_PYTHON_HOME_FILE_COUNT: Final[int] = 50
_PYTHON_HOME_SHA256: Final[str] = "4527db4e1a2f1b99857cedbb0c4b42fa0e64f1f01d2fbc53b4f4986a765b8ce7"
_PYARROW_VERSION: Final[str] = "25.0.0"
_PYARROW_RECORD_SHA256: Final[str] = (
    "ab1cc71e4314cb7f43570ad03e1792755fa44a08d575a7e24e2c3d2b52ec874c"
)
_DISTRIBUTION_INVENTORY_SHA256: Final[str] = (
    "0831239ff984d8230fcd2546ba0704759bb9d68b82fe0694f8809eda8f13619a"
)
_NETWORK_POLICY: Final[str] = "python_audit_and_fixed_local_volume_only_v2"
_MAX_PYTHON_HOME_FILES: Final[int] = 1_000
_MAX_PYTHON_HOME_BYTES: Final[int] = 500_000_000
_MAX_RUNTIME_BUNDLE_FILES: Final[int] = 10_000
_WINDOWS_DRIVE_FIXED: Final[int] = 3


def _bootstrap_path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink() or current.is_junction():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _bootstrap_sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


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
        raise RuntimeError("CORD adapter Windows volume API is unavailable")
    try:
        kernel32 = win_dll_factory("kernel32", use_last_error=True)
        function = getattr(kernel32, name, None)
    except (OSError, TypeError, ValueError) as exc:
        raise RuntimeError("CORD adapter Windows volume API is unavailable") from exc
    if not callable(function):
        raise RuntimeError("CORD adapter Windows volume API is unavailable")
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
    raw = get_drive_type(anchor)
    if not isinstance(raw, int):
        raise RuntimeError("CORD adapter filesystem volume cannot be classified")
    return raw


def _is_forbidden_network_or_device_path(path: Path) -> bool:
    normalized = str(path).replace("/", "\\")
    if normalized.startswith(("\\\\", "\\?\\", "\\.\\")):
        return True
    drive_type = _windows_drive_type(path)
    return drive_type is not None and drive_type != _WINDOWS_DRIVE_FIXED


def _bootstrap_assert_file_read_lease(path: Path) -> None:
    try:
        descriptor = os.open(path, os.O_WRONLY)
    except OSError as exc:
        winerror = getattr(exc, "winerror", None)
        if exc.errno in {errno.EACCES, errno.EPERM} or winerror in {5, 32}:
            return
        raise RuntimeError("CORD adapter runtime file lease cannot be verified") from exc
    os.close(descriptor)
    raise RuntimeError("CORD adapter runtime file is writable during worker execution")


def _bootstrap_python_home_inventory(root: Path) -> tuple[int, str, tuple[Path, ...]]:
    if (
        _is_forbidden_network_or_device_path(root)
        or _bootstrap_path_has_link_component(root)
        or not root.is_dir()
    ):
        raise RuntimeError("CORD adapter Python home is invalid")
    entries: list[dict[str, object]] = []
    paths: list[Path] = []
    seen: set[str] = set()
    total_bytes = 0
    for current_raw, directory_names, file_names in os.walk(root, followlinks=False):
        current = Path(current_raw)
        directory_names.sort(key=str.casefold)
        file_names.sort(key=str.casefold)
        for directory_name in directory_names:
            directory = current / directory_name
            if directory.is_symlink() or directory.is_junction():
                raise RuntimeError("CORD adapter Python home contains a linked directory")
        for file_name in file_names:
            path = current / file_name
            if path.is_symlink() or path.is_junction():
                raise RuntimeError("CORD adapter Python home contains a linked file")
            before = path.stat()
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                raise RuntimeError("CORD adapter Python home file is invalid")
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
                raise RuntimeError("CORD adapter Python home path is invalid")
            seen.add(folded)
            total_bytes += before.st_size
            if len(entries) >= _MAX_PYTHON_HOME_FILES or total_bytes > _MAX_PYTHON_HOME_BYTES:
                raise RuntimeError("CORD adapter Python home exceeds its bounds")
            sha256 = _bootstrap_sha256_file(path)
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
                raise RuntimeError("CORD adapter Python home changed during verification")
            entries.append(
                {
                    "path": relative_path,
                    "sha256": sha256,
                    "size_bytes": before.st_size,
                }
            )
            paths.append(path.resolve(strict=True))
    entries.sort(key=lambda item: cast("str", item["path"]).casefold())
    digest = hashlib.sha256(
        (
            json.dumps(entries, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode()
    ).hexdigest()
    return len(entries), digest, tuple(paths)


def _bootstrap_runtime_bundle_content_closure(root: Path) -> tuple[int, str]:
    entries: list[dict[str, object]] = []
    for current_raw, directory_names, file_names in os.walk(root, followlinks=False):
        current = Path(current_raw)
        directory_names.sort(key=str.casefold)
        file_names.sort(key=str.casefold)
        for directory_name in directory_names:
            directory = current / directory_name
            if directory.is_symlink() or directory.is_junction():
                raise RuntimeError("CORD adapter runtime bundle contains a linked directory")
        for file_name in file_names:
            path = current / file_name
            if path.is_symlink() or path.is_junction():
                raise RuntimeError("CORD adapter runtime bundle contains a linked file")
            before = path.stat()
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                raise RuntimeError("CORD adapter runtime bundle file is invalid")
            relative_path = path.relative_to(root).as_posix()
            parsed = PurePosixPath(relative_path)
            if (
                not relative_path
                or "\\" in relative_path
                or parsed.is_absolute()
                or any(part in {"", ".", ".."} for part in parsed.parts)
            ):
                raise RuntimeError("CORD adapter runtime bundle path is invalid")
            entries.append(
                {
                    "path": relative_path,
                    "sha256": _bootstrap_sha256_file(path),
                    "size_bytes": before.st_size,
                }
            )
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
                raise RuntimeError("CORD adapter runtime bundle changed during verification")
            if len(entries) > _MAX_RUNTIME_BUNDLE_FILES:
                raise RuntimeError("CORD adapter runtime bundle exceeds its file bound")
    entries.sort(key=lambda item: cast("str", item["path"]).casefold())
    digest = hashlib.sha256(
        (
            json.dumps(entries, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode()
    ).hexdigest()
    return len(entries), digest


def _bootstrap_runtime_integrity() -> tuple[int, str, int, str]:
    if not sys.flags.isolated or not sys.flags.no_site or not sys.flags.dont_write_bytecode:
        raise RuntimeError("CORD adapter worker isolation flags are invalid")
    if os.environ.get("ZEPHYR_NETWORK_POLICY") != _NETWORK_POLICY:
        raise RuntimeError("CORD adapter network policy is invalid")
    python = Path(sys.executable)
    if _is_forbidden_network_or_device_path(python) or _bootstrap_path_has_link_component(python):
        raise RuntimeError("CORD adapter Python traverses a link")
    resolved_python = python.resolve(strict=True)
    if (
        ".".join(str(item) for item in sys.version_info[:3]) != _PYTHON_VERSION
        or _bootstrap_sha256_file(resolved_python) != _PYTHON_SHA256
    ):
        raise RuntimeError("CORD adapter Python identity drifted")
    pyvenv_config = resolved_python.parent.parent / "pyvenv.cfg"
    pyvenv_stat = pyvenv_config.stat()
    if (
        _bootstrap_path_has_link_component(pyvenv_config)
        or not stat.S_ISREG(pyvenv_stat.st_mode)
        or pyvenv_stat.st_nlink != 1
        or _bootstrap_sha256_file(pyvenv_config.resolve(strict=True)) != _PYVENV_CONFIG_SHA256
    ):
        raise RuntimeError("CORD adapter pyvenv identity drifted")
    try:
        pyvenv_text = pyvenv_config.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise RuntimeError("CORD adapter pyvenv cannot be read") from exc
    home_lines = tuple(
        line.partition("=")[2].strip()
        for line in pyvenv_text.splitlines()
        if line.partition("=")[0].strip().casefold() == "home"
    )
    if len(home_lines) != 1:
        raise RuntimeError("CORD adapter pyvenv home is invalid")
    python_home = Path(home_lines[0])
    expected_python_home = resolved_python.parent.parent / "python-home"
    if (
        not python_home.is_absolute()
        or _is_forbidden_network_or_device_path(python_home)
        or _bootstrap_path_has_link_component(python_home)
        or python_home.resolve(strict=True) != expected_python_home.resolve(strict=True)
        or Path(sys.base_prefix).resolve(strict=True) != expected_python_home.resolve(strict=True)
    ):
        raise RuntimeError("CORD adapter Python home drifted")
    expected_sys_path = (
        expected_python_home / "python312.zip",
        expected_python_home / "DLLs",
        expected_python_home / "Lib",
        expected_python_home,
    )
    observed_sys_path = tuple(str(Path(item).resolve(strict=False)).casefold() for item in sys.path)
    if observed_sys_path != tuple(
        str(item.resolve(strict=False)).casefold() for item in expected_sys_path
    ):
        raise RuntimeError("CORD adapter Python search path drifted")
    (
        python_home_file_count,
        python_home_sha256,
        python_home_paths,
    ) = _bootstrap_python_home_inventory(expected_python_home.resolve(strict=True))
    if (
        python_home_file_count != _PYTHON_HOME_FILE_COUNT
        or python_home_sha256 != _PYTHON_HOME_SHA256
    ):
        raise RuntimeError("CORD adapter Python home closure drifted")

    site_packages = _RUNTIME_SITE_PACKAGES
    if _bootstrap_path_has_link_component(site_packages):
        raise RuntimeError("CORD adapter site-packages traverses a link")
    resolved_site_packages = site_packages.resolve(strict=True)
    if not resolved_site_packages.is_dir():
        raise RuntimeError("CORD adapter site-packages is invalid")
    records = tuple(resolved_site_packages.glob("pyarrow-*.dist-info/RECORD"))
    if len(records) != 1:
        raise RuntimeError("CORD adapter PyArrow RECORD inventory drifted")
    record = records[0]
    if _bootstrap_sha256_file(record) != _PYARROW_RECORD_SHA256:
        raise RuntimeError("CORD adapter PyArrow RECORD identity drifted")

    with record.open("r", encoding="utf-8", newline="") as stream:
        rows = tuple(csv_reader(stream))
    if not 1 <= len(rows) <= 10_000:
        raise RuntimeError("CORD adapter PyArrow RECORD row count is invalid")
    registered_files: set[str] = set()
    for row in rows:
        if len(row) != 3:
            raise RuntimeError("CORD adapter PyArrow RECORD row is invalid")
        relative_path, hash_spec, size_spec = row
        parsed = PurePosixPath(relative_path)
        if (
            not relative_path
            or "\\" in relative_path
            or parsed.is_absolute()
            or any(part in {"", ".", ".."} for part in parsed.parts)
            or relative_path.casefold() in registered_files
        ):
            raise RuntimeError("CORD adapter PyArrow RECORD path is invalid")
        registered_files.add(relative_path.casefold())
        unresolved = resolved_site_packages / relative_path
        if _bootstrap_path_has_link_component(unresolved):
            raise RuntimeError("CORD adapter distribution path traverses a link")
        target = unresolved.resolve(strict=True)
        target_stat = target.stat()
        if (
            not target.is_relative_to(resolved_site_packages)
            or not stat.S_ISREG(target_stat.st_mode)
            or target_stat.st_nlink != 1
        ):
            raise RuntimeError("CORD adapter distribution file is invalid")
        if target == record:
            if hash_spec or size_spec:
                raise RuntimeError("CORD adapter RECORD self-entry is invalid")
            continue
        if not hash_spec.startswith("sha256=") or not size_spec.isascii():
            raise RuntimeError("CORD adapter distribution integrity field is invalid")
        expected_size = int(size_spec)
        if expected_size < 0 or target_stat.st_size != expected_size:
            raise RuntimeError("CORD adapter distribution file size drifted")
        digest = hashlib.sha256()
        with target.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
        observed = urlsafe_b64encode(digest.digest()).rstrip(b"=").decode("ascii")
        if hash_spec != f"sha256={observed}":
            raise RuntimeError("CORD adapter distribution file hash drifted")

    actual_files: set[str] = set()
    site_package_paths: list[Path] = []
    for entry in resolved_site_packages.rglob("*"):
        if entry.is_symlink() or entry.is_junction():
            raise RuntimeError("CORD adapter site-packages contains a link")
        if entry.is_file():
            entry_stat = entry.stat()
            if not stat.S_ISREG(entry_stat.st_mode) or entry_stat.st_nlink != 1:
                raise RuntimeError("CORD adapter site-packages file is invalid")
            actual_files.add(entry.relative_to(resolved_site_packages).as_posix().casefold())
            site_package_paths.append(entry.resolve(strict=True))
    if actual_files != registered_files:
        raise RuntimeError("CORD adapter site-packages file closure drifted")
    worker_path = Path(__file__).resolve(strict=True)
    if (
        _is_forbidden_network_or_device_path(expected_python_home)
        or _is_forbidden_network_or_device_path(resolved_site_packages)
        or _is_forbidden_network_or_device_path(worker_path)
        or _bootstrap_path_has_link_component(worker_path)
    ):
        raise RuntimeError("CORD adapter runtime is not on fixed local volumes")
    lease_paths = (
        resolved_python,
        pyvenv_config.resolve(strict=True),
        worker_path,
        *python_home_paths,
        *site_package_paths,
    )
    for leased_path in lease_paths:
        _bootstrap_assert_file_read_lease(leased_path)
    runtime_bundle_file_count, runtime_bundle_sha256 = _bootstrap_runtime_bundle_content_closure(
        resolved_python.parent.parent
    )
    if (
        runtime_bundle_file_count != _RUNTIME_BUNDLE_FILE_COUNT
        or runtime_bundle_sha256 != _RUNTIME_BUNDLE_SHA256
    ):
        raise RuntimeError("CORD adapter runtime bundle closure drifted")
    return (
        python_home_file_count,
        python_home_sha256,
        runtime_bundle_file_count,
        runtime_bundle_sha256,
    )


def _deny_network_audit(event: str, _arguments: tuple[object, ...]) -> None:
    if event.startswith("socket."):
        raise PermissionError("CORD adapter network access is forbidden")


def _install_and_verify_network_audit_hook() -> None:
    sys.addaudithook(_deny_network_audit)
    import socket

    candidate: socket.socket | None = None
    try:
        candidate = socket.socket()
    except PermissionError:
        return
    finally:
        if candidate is not None:
            candidate.close()
    raise RuntimeError("CORD adapter network audit hook is ineffective")


try:
    (
        _OBSERVED_PYTHON_HOME_FILE_COUNT,
        _OBSERVED_PYTHON_HOME_SHA256,
        _OBSERVED_RUNTIME_BUNDLE_FILE_COUNT,
        _OBSERVED_RUNTIME_BUNDLE_SHA256,
    ) = _bootstrap_runtime_integrity()
    _install_and_verify_network_audit_hook()
except (OSError, RuntimeError, UnicodeError, ValueError):
    sys.stderr.write("cord_v2_adapter_runtime_rejected\n")
    raise SystemExit(2) from None

sys.path.insert(0, str(_RUNTIME_SITE_PACKAGES))

# External code is importable only after the standard-library bootstrap closes its file inventory.
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

_REQUEST_SCHEMA: Final[str] = "kernel_p_phase6_cord_v2_adapter_request_v1"
_RESULT_SCHEMA: Final[str] = "kernel_p_phase6_cord_v2_adapter_worker_result_v1"
_ADAPTER_ID: Final[str] = "p6-q01-cord-v2-parquet-ocr-v1"
_DATASET_ID: Final[str] = "cord-v2"
_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
_PROFILE_ID: Final[str] = "p6-q01-cord-v2-pyarrow25-py312-v3"
_MAX_REQUEST_BYTES: Final[int] = 64_000
_MAX_FILES: Final[int] = 8
_MAX_ROWS: Final[int] = 100_000
_MAX_GROUND_TRUTH_BYTES: Final[int] = 4_000_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_CORD_FILE_RE: Final[re.Pattern[str]] = re.compile(
    r"data/(train|validation|test)-[a-zA-Z0-9-]+\.parquet"
)


class _WorkerValidationError(ValueError):
    pass


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _WorkerValidationError("duplicate JSON key")
        result[key] = value
    return result


def _decode_object(raw: bytes, *, label: str, maximum: int) -> dict[str, object]:
    if not raw or len(raw) > maximum:
        raise _WorkerValidationError(f"{label} has an invalid byte size")
    try:
        value = cast(
            "object",
            json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise _WorkerValidationError(f"{label} is not strict UTF-8 JSON") from exc
    if type(value) is not dict:
        raise _WorkerValidationError(f"{label} must be an exact JSON object")
    return cast("dict[str, object]", value)


def _exact_keys(
    value: Mapping[str, object],
    expected: frozenset[str],
    *,
    label: str,
) -> None:
    if frozenset(value) != expected:
        raise _WorkerValidationError(f"{label} keys are invalid")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value:
        raise _WorkerValidationError(f"{label} must be a non-empty string")
    return value


def _sha256(value: object, *, label: str) -> str:
    raw = _string(value, label=label)
    if _SHA256_RE.fullmatch(raw) is None:
        raise _WorkerValidationError(f"{label} must be lowercase SHA-256")
    return raw


def _integer(value: object, *, label: str, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise _WorkerValidationError(f"{label} is outside its integer bounds")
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
        raise _WorkerValidationError(f"{label} must be a safe relative reference")
    return raw


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha256_file(stream: object) -> str:
    if not hasattr(stream, "read"):
        raise _WorkerValidationError("source stream is invalid")
    digest = hashlib.sha256()
    while True:
        chunk = stream.read(1024 * 1024)
        if not chunk:
            break
        if type(chunk) is not bytes:
            raise _WorkerValidationError("source stream returned invalid bytes")
        digest.update(chunk)
    return digest.hexdigest()


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink() or current.is_junction():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _distribution_record_path(distribution: importlib.metadata.Distribution) -> Path:
    root = Path(distribution.locate_file(""))
    candidates = tuple(
        path
        for path in root.glob("*.dist-info/RECORD")
        if path.parent.name.lower().startswith("pyarrow-")
    )
    if len(candidates) != 1:
        raise _WorkerValidationError("PyArrow RECORD identity is unavailable")
    return candidates[0]


def _verify_distribution_record(record: Path) -> None:
    distribution_root = record.parent.parent.resolve(strict=True)
    seen: set[str] = set()
    try:
        with record.open("r", encoding="utf-8", newline="") as stream:
            rows = tuple(csv_reader(stream))
    except (OSError, UnicodeError) as exc:
        raise _WorkerValidationError("PyArrow RECORD cannot be read") from exc
    if not 1 <= len(rows) <= 10_000:
        raise _WorkerValidationError("PyArrow RECORD entry count is invalid")
    for row in rows:
        if len(row) != 3:
            raise _WorkerValidationError("PyArrow RECORD row is invalid")
        relative_path, hash_spec, size_spec = row
        parsed = PurePosixPath(relative_path)
        if (
            not relative_path
            or "\\" in relative_path
            or parsed.is_absolute()
            or any(part in {"", ".", ".."} for part in parsed.parts)
            or relative_path.casefold() in seen
        ):
            raise _WorkerValidationError("PyArrow RECORD path is invalid")
        seen.add(relative_path.casefold())
        target = (distribution_root / relative_path).resolve(strict=True)
        if (
            not target.is_relative_to(distribution_root)
            or _path_has_link_component(target)
            or not target.is_file()
        ):
            raise _WorkerValidationError("PyArrow distribution file is invalid")
        if target == record:
            if hash_spec or size_spec:
                raise _WorkerValidationError("PyArrow RECORD self-entry is invalid")
            continue
        if not hash_spec.startswith("sha256=") or not size_spec.isascii():
            raise _WorkerValidationError("PyArrow RECORD integrity field is invalid")
        try:
            expected_size = int(size_spec)
        except ValueError as exc:
            raise _WorkerValidationError("PyArrow RECORD size is invalid") from exc
        if expected_size < 0 or target.stat().st_size != expected_size:
            raise _WorkerValidationError("PyArrow distribution file size drifted")
        with target.open("rb") as stream:
            digest = hashlib.sha256()
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
        observed = urlsafe_b64encode(digest.digest()).rstrip(b"=").decode("ascii")
        if hash_spec != f"sha256={observed}":
            raise _WorkerValidationError("PyArrow distribution file hash drifted")


def _runtime_facts() -> dict[str, object]:
    python = Path(sys.executable).resolve(strict=True)
    pyvenv_config = python.parent.parent / "pyvenv.cfg"
    distributions = tuple(importlib.metadata.distributions(path=[str(_RUNTIME_SITE_PACKAGES)]))
    inventory: list[dict[str, str]] = []
    for distribution in distributions:
        name = (distribution.metadata.get("Name") or "").lower()
        if not name:
            raise _WorkerValidationError("runtime distribution identity is invalid")
        record = _distribution_record_path(distribution)
        _verify_distribution_record(record)
        inventory.append(
            {
                "name": name,
                "record_sha256": hashlib.sha256(record.read_bytes()).hexdigest(),
                "version": distribution.version,
            }
        )
    inventory.sort(key=lambda item: item["name"])
    facts: dict[str, object] = {
        "bytecode_disabled": True,
        "distribution_inventory": inventory,
        "distribution_inventory_sha256": hashlib.sha256(
            _canonical_json_bytes(inventory)
        ).hexdigest(),
        "distribution_integrity_verified": True,
        "fixed_local_volume_verified": True,
        "isolated_mode": True,
        "local_filesystem_only": True,
        "network_audit_hook_installed": True,
        "network_boundary": _NETWORK_POLICY,
        "pyarrow_version": pa.__version__,
        "python_home_file_count": _OBSERVED_PYTHON_HOME_FILE_COUNT,
        "python_home_integrity_verified": True,
        "python_home_sha256": _OBSERVED_PYTHON_HOME_SHA256,
        "python_sha256": hashlib.sha256(python.read_bytes()).hexdigest(),
        "python_version": ".".join(str(item) for item in sys.version_info[:3]),
        "pyvenv_config_sha256": hashlib.sha256(pyvenv_config.read_bytes()).hexdigest(),
        "runtime_bundle_file_count": _OBSERVED_RUNTIME_BUNDLE_FILE_COUNT,
        "runtime_bundle_integrity_verified": True,
        "runtime_bundle_sha256": _OBSERVED_RUNTIME_BUNDLE_SHA256,
        "runtime_file_read_lease_verified": True,
        "site_import_disabled": True,
    }
    expected: dict[str, object] = {
        "bytecode_disabled": True,
        "distribution_inventory": [
            {
                "name": "pyarrow",
                "record_sha256": _PYARROW_RECORD_SHA256,
                "version": _PYARROW_VERSION,
            }
        ],
        "distribution_inventory_sha256": _DISTRIBUTION_INVENTORY_SHA256,
        "distribution_integrity_verified": True,
        "fixed_local_volume_verified": True,
        "isolated_mode": True,
        "local_filesystem_only": True,
        "network_audit_hook_installed": True,
        "network_boundary": _NETWORK_POLICY,
        "pyarrow_version": _PYARROW_VERSION,
        "python_home_file_count": _PYTHON_HOME_FILE_COUNT,
        "python_home_integrity_verified": True,
        "python_home_sha256": _PYTHON_HOME_SHA256,
        "python_sha256": _PYTHON_SHA256,
        "python_version": _PYTHON_VERSION,
        "pyvenv_config_sha256": _PYVENV_CONFIG_SHA256,
        "runtime_bundle_file_count": _RUNTIME_BUNDLE_FILE_COUNT,
        "runtime_bundle_integrity_verified": True,
        "runtime_bundle_sha256": _RUNTIME_BUNDLE_SHA256,
        "runtime_file_read_lease_verified": True,
        "site_import_disabled": True,
    }
    if facts != expected:
        raise _WorkerValidationError("external adapter runtime identity drifted")
    return facts


def _ground_truth_text(raw: object) -> str:
    encoded = _string(raw, label="ground_truth").encode("utf-8")
    payload = _decode_object(
        encoded,
        label="ground_truth",
        maximum=_MAX_GROUND_TRUTH_BYTES,
    )
    _exact_keys(
        payload,
        frozenset({"dontcare", "gt_parse", "meta", "repeating_symbol", "roi", "valid_line"}),
        label="ground_truth",
    )
    lines_value = payload["valid_line"]
    if type(lines_value) is not list:
        raise _WorkerValidationError("ground_truth.valid_line must be an exact JSON array")
    canonical_lines: list[str] = []
    text_count = 0
    for line_index, line_value in enumerate(lines_value):
        if type(line_value) is not dict:
            raise _WorkerValidationError("ground_truth valid line must be an exact object")
        line = cast("dict[str, object]", line_value)
        _exact_keys(
            line,
            frozenset({"category", "group_id", "sub_group_id", "words"}),
            label=f"ground_truth.valid_line[{line_index}]",
        )
        words_value = line["words"]
        if type(words_value) is not list:
            raise _WorkerValidationError("ground_truth words must be an exact JSON array")
        words: list[str] = []
        for word_index, word_value in enumerate(words_value):
            if type(word_value) is not dict:
                raise _WorkerValidationError("ground_truth word must be an exact object")
            word = cast("dict[str, object]", word_value)
            _exact_keys(
                word,
                frozenset({"is_key", "quad", "row_id", "text"}),
                label=f"ground_truth.valid_line[{line_index}].words[{word_index}]",
            )
            text = word["text"]
            if type(text) is not str:
                raise _WorkerValidationError("ground_truth word text must be a string")
            if "\x00" in text or "\r" in text or "\n" in text:
                raise _WorkerValidationError("ground_truth word text contains control structure")
            words.append(text)
            if text:
                text_count += 1
        canonical_lines.append(" ".join(words))
    if text_count == 0:
        raise _WorkerValidationError("ground_truth contains no OCR text")
    return "\n".join(canonical_lines)


def _validate_schema(schema: pa.Schema) -> None:
    if schema.names != ["image", "ground_truth"]:
        raise _WorkerValidationError("CORD Parquet column inventory drifted")
    image_type = schema.field("image").type
    ground_truth_type = schema.field("ground_truth").type
    if str(image_type) != "struct<bytes: binary, path: string>" or not pa.types.is_string(
        ground_truth_type
    ):
        raise _WorkerValidationError("CORD Parquet schema drifted")


def _file_entry(value: object, *, index: int) -> tuple[str, str, int, str]:
    if type(value) is not dict:
        raise _WorkerValidationError("file entry must be an exact JSON object")
    payload = cast("dict[str, object]", value)
    _exact_keys(
        payload,
        frozenset({"path", "sha256", "size_bytes", "source_split"}),
        label=f"files[{index}]",
    )
    relative_path = _safe_ref(payload["path"], label=f"files[{index}].path")
    match = _CORD_FILE_RE.fullmatch(relative_path)
    if match is None:
        raise _WorkerValidationError("file entry is not an authorized CORD Parquet ref")
    source_split = _string(payload["source_split"], label=f"files[{index}].source_split")
    if source_split != match.group(1):
        raise _WorkerValidationError("file entry split does not match its path")
    return (
        relative_path,
        _sha256(payload["sha256"], label=f"files[{index}].sha256"),
        _integer(
            payload["size_bytes"],
            label=f"files[{index}].size_bytes",
            minimum=1,
            maximum=4_000_000_000,
        ),
        source_split,
    )


def _parse_request(raw: bytes) -> dict[str, object]:
    payload = _decode_object(raw, label="adapter request", maximum=_MAX_REQUEST_BYTES)
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_id",
                "corpus_root",
                "dataset_id",
                "files",
                "holdout_authorization_sha256",
                "max_rows",
                "operation",
                "profile_id",
                "revision_or_release",
                "schema_version",
            }
        ),
        label="adapter request",
    )
    if (
        payload["schema_version"] != _REQUEST_SCHEMA
        or payload["adapter_id"] != _ADAPTER_ID
        or payload["dataset_id"] != _DATASET_ID
        or payload["revision_or_release"] != _REVISION
        or payload["profile_id"] != _PROFILE_ID
    ):
        raise _WorkerValidationError("adapter request identity drifted")
    operation = _string(payload["operation"], label="operation")
    if operation != "development_inventory":
        raise _WorkerValidationError("adapter operation is not authorized")
    corpus_root_raw = _string(payload["corpus_root"], label="corpus_root")
    corpus_root = Path(corpus_root_raw)
    if (
        not corpus_root.is_absolute()
        or _is_forbidden_network_or_device_path(corpus_root)
        or _path_has_link_component(corpus_root)
        or not corpus_root.resolve(strict=True).is_dir()
    ):
        raise _WorkerValidationError("corpus root is invalid")
    files_value = payload["files"]
    if type(files_value) is not list or not 1 <= len(files_value) <= _MAX_FILES:
        raise _WorkerValidationError("adapter file inventory is invalid")
    entries = tuple(_file_entry(item, index=index) for index, item in enumerate(files_value))
    if tuple(item[0] for item in entries) != tuple(sorted(item[0] for item in entries)):
        raise _WorkerValidationError("adapter file inventory is not ordered")
    if len({item[0] for item in entries}) != len(entries):
        raise _WorkerValidationError("adapter file inventory contains duplicates")
    actual_splits = frozenset(item[3] for item in entries)
    authorization = payload["holdout_authorization_sha256"]
    if actual_splits != {"train", "validation"} or authorization is not None:
        raise _WorkerValidationError("development operation cannot access holdout")
    return {
        "corpus_root": corpus_root.resolve(strict=True),
        "entries": entries,
        "max_rows": _integer(
            payload["max_rows"],
            label="max_rows",
            minimum=1,
            maximum=_MAX_ROWS,
        ),
        "operation": operation,
    }


def _inventory(request: Mapping[str, object]) -> dict[str, object]:
    corpus_root = cast("Path", request["corpus_root"])
    entries = cast("tuple[tuple[str, str, int, str], ...]", request["entries"])
    max_rows = cast("int", request["max_rows"])
    operation = cast("str", request["operation"])
    candidates: list[dict[str, object]] = []
    file_observations: list[dict[str, object]] = []
    total_rows = 0
    for relative_path, expected_sha256, expected_size, source_split in entries:
        path = corpus_root / relative_path
        if _path_has_link_component(path):
            raise _WorkerValidationError("CORD source file cannot traverse links")
        resolved = path.resolve(strict=True)
        if not resolved.is_relative_to(corpus_root) or not resolved.is_file():
            raise _WorkerValidationError("CORD source file escapes its corpus root")
        stat_before = resolved.stat()
        if stat_before.st_size != expected_size:
            raise _WorkerValidationError("CORD source file size drifted")
        with resolved.open("rb") as stream:
            observed_sha256 = _sha256_file(stream)
            if observed_sha256 != expected_sha256:
                raise _WorkerValidationError("CORD source file hash drifted")
            stream.seek(0)
            parquet = pq.ParquetFile(stream)
            _validate_schema(parquet.schema_arrow)
            row_count = parquet.metadata.num_rows
            if row_count <= 0 or total_rows + row_count > max_rows:
                raise _WorkerValidationError("CORD row inventory exceeds its bounds")
            file_row_index = 0
            for batch in parquet.iter_batches(
                batch_size=8,
                columns=["image", "ground_truth"],
                use_threads=False,
            ):
                for row in batch.to_pylist():
                    if type(row) is not dict or frozenset(row) != {"image", "ground_truth"}:
                        raise _WorkerValidationError("CORD row shape drifted")
                    image = row["image"]
                    if type(image) is not dict or frozenset(image) != {"bytes", "path"}:
                        raise _WorkerValidationError("CORD image shape drifted")
                    image_payload = cast("dict[str, object]", image)
                    image_bytes = image_payload["bytes"]
                    image_path = image_payload["path"]
                    if type(image_bytes) is not bytes or not image_bytes:
                        raise _WorkerValidationError("CORD image bytes are invalid")
                    if image_path is not None and type(image_path) is not str:
                        raise _WorkerValidationError("CORD image path field is invalid")
                    ground_truth = _ground_truth_text(row["ground_truth"])
                    candidates.append(
                        {
                            "dataset_id": _DATASET_ID,
                            "ground_truth_sha256": hashlib.sha256(
                                ground_truth.encode("utf-8")
                            ).hexdigest(),
                            "input_sha256": hashlib.sha256(image_bytes).hexdigest(),
                            "revision_or_release": _REVISION,
                            "slice_ids": ["receipt"],
                            "source_case_ref": f"{relative_path}#row={file_row_index}",
                            "source_split": source_split,
                        }
                    )
                    file_row_index += 1
            if file_row_index != row_count:
                raise _WorkerValidationError("CORD decoded row count drifted")
        stat_after = resolved.stat()
        if (
            stat_after.st_size != stat_before.st_size
            or stat_after.st_mtime_ns != stat_before.st_mtime_ns
            or stat_after.st_ctime_ns != stat_before.st_ctime_ns
        ):
            raise _WorkerValidationError("CORD source file changed during adaptation")
        total_rows += row_count
        file_observations.append(
            {
                "parquet_schema_sha256": hashlib.sha256(
                    str(parquet.schema_arrow).encode("utf-8")
                ).hexdigest(),
                "path": relative_path,
                "row_count": row_count,
                "sha256": observed_sha256,
                "size_bytes": expected_size,
                "source_split": source_split,
            }
        )
    source_refs = [cast("str", item["source_case_ref"]) for item in candidates]
    if len(source_refs) != len(set(source_refs)):
        raise _WorkerValidationError("CORD adapter produced duplicate case refs")
    return {
        "adapter_id": _ADAPTER_ID,
        "candidate_count": len(candidates),
        "candidate_set_sha256": hashlib.sha256(_canonical_json_bytes(candidates)).hexdigest(),
        "candidates": candidates,
        "dataset_id": _DATASET_ID,
        "file_observations": file_observations,
        "operation": operation,
        "profile_id": _PROFILE_ID,
        "revision_or_release": _REVISION,
        "runtime_facts": _runtime_facts(),
        "schema_version": _RESULT_SCHEMA,
    }


def main() -> int:
    try:
        request = _parse_request(sys.stdin.buffer.read(_MAX_REQUEST_BYTES + 1))
        result = _inventory(request)
        sys.stdout.buffer.write(_canonical_json_bytes(result))
    except (OSError, ValueError, TypeError, pa.ArrowException):
        sys.stderr.write("cord_v2_adapter_worker_rejected\n")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
