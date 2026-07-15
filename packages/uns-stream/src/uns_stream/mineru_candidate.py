"""Flow-local MinerU2.5-Pro candidate adapter for Kernel-P Phase5."""

from __future__ import annotations

import ctypes
import hashlib
import json
import math
import os
import re
import signal
import subprocess
import tempfile
import threading
import time
from ctypes import wintypes
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Callable, Final, Mapping, cast

MINERU_DISTRIBUTION: Final[str] = "mineru"
MINERU_REQUIRED_VERSION: Final[str] = "3.4.0"
MINERU_INFERENCE_ENGINE: Final[str] = "lmdeploy"
MINERU_INFERENCE_ENGINE_REQUIRED_VERSION: Final[str] = "0.11.1"
MINERU_TORCH_REQUIRED_VERSION: Final[str] = "2.8.0+cu128"
MINERU_TORCHVISION_REQUIRED_VERSION: Final[str] = "0.23.0+cu128"
MINERU_TORCH_CUDA_BUILD_REQUIRED_VERSION: Final[str] = "12.8"
MINERU_CUDA_TOOLKIT_REQUIRED_VERSION: Final[str] = "11.8.0"
MINERU_MODEL_PROFILE: Final[str] = "mineru2.5-pro-2605-1.2b-local-vlm-engine"
MINERU_MODEL_ID: Final[str] = "OpenDataLab/MinerU2.5-Pro-2605-1.2B"
MINERU_MODEL_REVISION: Final[str] = "master"
MINERU_LICENSE_ID: Final[str] = "LicenseRef-MinerU-Open-Source-License"
MINERU_CONFIG_ENV: Final[str] = "ZEPHYR_MINERU_CONFIG_PATH"
MINERU_MODEL_ROOT_ENV: Final[str] = "ZEPHYR_MINERU_MODEL_ROOT"
MINERU_RUNTIME_PYTHON_ENV: Final[str] = "ZEPHYR_MINERU_RUNTIME_PYTHON"
MINERU_TEMP_ROOT_ENV: Final[str] = "ZEPHYR_MINERU_TEMP_ROOT"
MINERU_CUDA_TOOLKIT_ROOT_ENV: Final[str] = "ZEPHYR_MINERU_CUDA_TOOLKIT_ROOT"

# Generated from the reviewed external MinerU2.5-Pro-2605 model tree.
MINERU_APPROVED_MODEL_TREE_SHA256: Final[str] = (
    "5b732a152c424fc1479ac37ad10a4c10e15b6ad77adab5329c1fe6e68d3fbed2"
)

_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_WORKER_ENV_NAMES: Final[frozenset[str]] = frozenset(
    {
        "LANG",
        "LC_ALL",
        "NUMBER_OF_PROCESSORS",
        "PROCESSOR_ARCHITECTURE",
        "SYSTEMDRIVE",
        "SYSTEMROOT",
        "WINDIR",
    }
)
_WORKER_TUNING_ENV_NAMES: Final[frozenset[str]] = frozenset(
    {
        "MKL_NUM_THREADS",
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
    }
)
_REQUIRED_MODEL_FILES: Final[tuple[str, ...]] = (
    "config.json",
    "generation_config.json",
    "model.safetensors",
    "preprocessor_config.json",
    "tokenizer.json",
    "tokenizer_config.json",
)
_REQUIRED_CUDA_DLLS: Final[tuple[str, ...]] = (
    "cublas64_11.dll",
    "cublasLt64_11.dll",
    "cudart64_110.dll",
    "nvrtc64_112_0.dll",
    "nvrtc-builtins64_118.dll",
)
_WORKER_START_TOKEN: Final[bytes] = b"ZEPHYR_MINERU_START_V1\n"
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: Final[int] = 9
_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: Final[int] = 0x00002000
_PROCESS_TERMINATE: Final[int] = 0x0001
_PROCESS_SET_QUOTA: Final[int] = 0x0100


class _JobObjectBasicLimitInformation(ctypes.Structure):
    _fields_ = (
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    )


class _IoCounters(ctypes.Structure):
    _fields_ = (
        ("ReadOperationCount", ctypes.c_uint64),
        ("WriteOperationCount", ctypes.c_uint64),
        ("OtherOperationCount", ctypes.c_uint64),
        ("ReadTransferCount", ctypes.c_uint64),
        ("WriteTransferCount", ctypes.c_uint64),
        ("OtherTransferCount", ctypes.c_uint64),
    )


class _JobObjectExtendedLimitInformation(ctypes.Structure):
    _fields_ = (
        ("BasicLimitInformation", _JobObjectBasicLimitInformation),
        ("IoInfo", _IoCounters),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    )


class MineruDependencyMissingError(RuntimeError):
    """Raised when the exact external MinerU runtime is unavailable."""


class MineruDependencyProbeTimeoutError(MineruDependencyMissingError):
    """Raised when the isolated dependency probe exhausts its elapsed-time budget."""


class MineruModelAssetsMissingError(RuntimeError):
    """Raised when the configured external model assets are unavailable."""


class MineruModelAssetsValidationError(ValueError):
    """Raised when the external model/config plane fails closed validation."""


class MineruExecutionError(RuntimeError):
    """Raised when the isolated MinerU worker fails without private diagnostics."""


class MineruTimeoutError(MineruExecutionError):
    """Raised when the isolated MinerU worker exceeds its hard timeout."""


class MineruProcessTreeTerminationError(MineruExecutionError):
    """Raised when fail-closed worker process-tree cancellation cannot be completed."""


class _MineruWorkerStartError(OSError):
    """Raised when the worker process could not be created."""


@dataclass(slots=True)
class _WorkerLaunchState:
    process: subprocess.Popen[bytes] | None = None
    error: BaseException | None = None
    begin_launch: threading.Event = dataclass_field(default_factory=threading.Event)
    cancel_launch: threading.Event = dataclass_field(default_factory=threading.Event)
    launch_complete: threading.Event = dataclass_field(default_factory=threading.Event)
    launch_authorized: bool = False


@dataclass(frozen=True, slots=True)
class _WorkerLaunchResult:
    deferred_error: BaseException | None
    timed_out: bool


@dataclass(frozen=True, slots=True)
class _WindowsJobApi:
    create_job: Callable[..., object]
    set_information: Callable[..., object]
    open_process: Callable[..., object]
    assign_process: Callable[..., object]
    terminate_job: Callable[..., object]
    close_handle: Callable[..., object]


@dataclass(frozen=True, slots=True)
class _WindowsProcessJob:
    handle: int
    api: _WindowsJobApi

    def terminate(self) -> None:
        try:
            terminated = bool(self.api.terminate_job(ctypes.c_void_p(self.handle), 1))
        except Exception as exc:
            raise MineruProcessTreeTerminationError(
                "MinerU Windows process-tree cancellation failed"
            ) from exc
        if not terminated:
            raise MineruProcessTreeTerminationError(
                "MinerU Windows process-tree cancellation failed"
            )

    def close(self) -> None:
        _close_windows_handle(self.handle, close_handle=self.api.close_handle)


@dataclass(frozen=True, slots=True)
class MineruModelAssets:
    """Validated external runtime and model assets for one registered profile."""

    runtime_python: Path
    cuda_toolkit_root: Path
    config_path: Path
    model_root: Path
    config_sha256: str
    model_tree_sha256: str


@dataclass(frozen=True, slots=True)
class MineruCandidateBlock:
    """Normalized, untrusted block produced by MinerU."""

    block_index: int
    page_index: int
    block_kind: str
    text: str
    bbox: tuple[float, float, float, float] | None
    exact_content_status: str = "unverified_exact_content"


@dataclass(frozen=True, slots=True)
class MineruRuntimeProfile:
    """Exact external runtime facts observed inside the isolated worker."""

    provider_version: str
    inference_engine: str
    inference_engine_version: str
    torch_version: str
    torchvision_version: str
    torch_cuda_build_version: str
    cuda_toolkit_version: str
    cuda_runtime_operational: bool
    cuda_device_count: int
    cuda_device_index: int
    cuda_device_name: str
    cuda_device_capability: tuple[int, int]


@dataclass(frozen=True, slots=True)
class MineruInvocationResult:
    """Bounded normalized output from one isolated MinerU invocation."""

    blocks: tuple[MineruCandidateBlock, ...]
    page_count: int
    raw_output_sha256: str
    provider_version: str
    runtime_profile: MineruRuntimeProfile


def resolve_mineru_runtime_python_v1(
    runtime_python: Path | None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve an explicit external Python interpreter with no repository fallback."""

    return _resolve_external_path(
        runtime_python,
        env_name=MINERU_RUNTIME_PYTHON_ENV,
        kind="runtime Python",
        environ=environ,
        require_file=True,
    )


def resolve_mineru_model_root_v1(
    model_root: Path | None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve the pre-provisioned external model root."""

    return _resolve_external_path(
        model_root,
        env_name=MINERU_MODEL_ROOT_ENV,
        kind="model root",
        environ=environ,
        require_file=False,
    )


def resolve_mineru_cuda_toolkit_root_v1(
    cuda_toolkit_root: Path | None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve and validate the explicitly registered Windows CUDA toolkit root."""

    env = os.environ if environ is None else environ
    configured_path = cuda_toolkit_root
    if configured_path is None:
        raw = env.get(MINERU_CUDA_TOOLKIT_ROOT_ENV)
        configured_path = Path(raw) if raw else None
    if configured_path is not None and configured_path.is_symlink():
        raise MineruModelAssetsValidationError("MinerU CUDA toolkit root cannot be a symlink")
    resolved = _resolve_external_path(
        configured_path,
        env_name=MINERU_CUDA_TOOLKIT_ROOT_ENV,
        kind="CUDA toolkit root",
        environ=env,
        require_file=False,
    )
    _validate_cuda_toolkit_root(resolved)
    return resolved


def resolve_mineru_config_path_v1(
    config_path: Path | None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve the sanitized external MinerU configuration file."""

    return _resolve_external_path(
        config_path,
        env_name=MINERU_CONFIG_ENV,
        kind="config path",
        environ=environ,
        require_file=True,
    )


def resolve_mineru_temp_root_v1(
    temp_root: Path | None,
    *,
    model_root: Path,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve an external temporary root without HOME or repository fallback."""

    env = os.environ if environ is None else environ
    configured = temp_root
    if configured is None:
        raw = env.get(MINERU_TEMP_ROOT_ENV)
        configured = Path(raw) if raw else model_root.parent / "runtime-tmp"
    if not configured.is_absolute():
        raise MineruModelAssetsValidationError("MinerU temp root must be absolute")
    resolved = configured.expanduser().resolve()
    resolved.mkdir(parents=True, exist_ok=True)
    return resolved


def probe_mineru_dependency_v1(
    runtime_python: Path,
    *,
    cuda_toolkit_root: Path,
    temp_root: Path | None = None,
    timeout_ms: int = 120_000,
) -> str:
    """Probe the exact external distribution through the same isolated worker protocol."""

    worker_path = _worker_path()
    _validate_cuda_toolkit_root(cuda_toolkit_root)
    probe_root = temp_root or runtime_python.parent.parent / "runtime-tmp"
    probe_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=probe_root,
        prefix="zephyr-mineru-probe-",
    ) as raw_dir:
        result_path = Path(raw_dir) / "probe.json"
        command = [
            str(runtime_python),
            "-S",
            str(worker_path),
            "--probe",
            "--result-path",
            str(result_path),
            "--max-output-bytes",
            "4096",
        ]
        try:
            returncode = _run_worker_process(
                command,
                input_bytes=b"",
                timeout_seconds=timeout_ms / 1000,
                cwd=Path(raw_dir),
                env=_worker_environment(
                    Path(raw_dir),
                    config_path=None,
                    runtime_python=runtime_python,
                    cuda_toolkit_root=cuda_toolkit_root,
                ),
            )
            payload = _read_worker_payload(result_path, max_output_bytes=4096)
        except subprocess.TimeoutExpired as exc:
            raise MineruDependencyProbeTimeoutError("MinerU dependency probe timed out") from exc
        except MineruProcessTreeTerminationError:
            raise
        except (OSError, MineruExecutionError) as exc:
            raise MineruDependencyMissingError("MinerU external runtime probe failed") from exc
    if returncode != 0 or payload.get("ok") is not True:
        raise MineruDependencyMissingError("MinerU external runtime probe failed")
    try:
        runtime_profile = _parse_runtime_profile(payload.get("runtime_profile"))
    except MineruExecutionError as exc:
        raise MineruDependencyMissingError(
            "MinerU external runtime profile is not registered"
        ) from exc
    if payload.get("provider_version") != runtime_profile.provider_version:
        raise MineruDependencyMissingError("MinerU external runtime profile is inconsistent")
    return runtime_profile.provider_version


def validate_mineru_model_assets_v1(
    *,
    runtime_python: Path,
    cuda_toolkit_root: Path,
    config_path: Path,
    model_root: Path,
) -> MineruModelAssets:
    """Validate a sanitized config and code-approved local model tree."""

    _validate_cuda_toolkit_root(cuda_toolkit_root)
    for name in _REQUIRED_MODEL_FILES:
        path = model_root / name
        if not path.is_file() or path.is_symlink():
            raise MineruModelAssetsMissingError(f"registered MinerU model file is missing: {name}")
    try:
        decoded: object = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MineruModelAssetsValidationError("MinerU config is unreadable") from exc
    if not isinstance(decoded, dict):
        raise MineruModelAssetsValidationError("MinerU config must be an object")
    config = cast("dict[object, object]", decoded)
    if set(config) != {"config_version", "models-dir"}:
        raise MineruModelAssetsValidationError(
            "MinerU config must use the closed local-only schema"
        )
    if config.get("config_version") != "1.3.2":
        raise MineruModelAssetsValidationError("MinerU config version is not registered")
    models_dir = config.get("models-dir")
    if not isinstance(models_dir, dict):
        raise MineruModelAssetsValidationError("MinerU config models-dir is invalid")
    typed_models_dir = cast("dict[object, object]", models_dir)
    if set(typed_models_dir) != {"pipeline", "vlm"}:
        raise MineruModelAssetsValidationError("MinerU config models-dir fields are invalid")
    configured_vlm = typed_models_dir.get("vlm")
    if not isinstance(configured_vlm, str):
        raise MineruModelAssetsValidationError("MinerU config VLM model path is invalid")
    if Path(configured_vlm).expanduser().resolve() != model_root:
        raise MineruModelAssetsValidationError(
            "MinerU config does not bind the registered model root"
        )
    if typed_models_dir.get("pipeline") != "":
        raise MineruModelAssetsValidationError("MinerU pipeline model path must remain disabled")
    tree_hash = sha256_directory_tree_v1(model_root)
    if tree_hash != MINERU_APPROVED_MODEL_TREE_SHA256:
        raise MineruModelAssetsValidationError("MinerU model tree is not code-approved")
    return MineruModelAssets(
        runtime_python=runtime_python,
        cuda_toolkit_root=cuda_toolkit_root,
        config_path=config_path,
        model_root=model_root,
        config_sha256=_sha256_bytes(config_path.read_bytes()),
        model_tree_sha256=tree_hash,
    )


@dataclass(frozen=True, slots=True)
class MineruCandidateAdapter:
    """Run one bounded local document through a killable MinerU subprocess."""

    assets: MineruModelAssets
    temp_root: Path

    def invoke(
        self,
        document_bytes: bytes,
        *,
        media_type: str,
        start_page: int,
        end_page_exclusive: int,
        timeout_ms: int,
        max_input_bytes: int,
        max_pages: int,
        max_blocks: int,
        max_text_chars: int,
        max_output_bytes: int,
    ) -> MineruInvocationResult:
        """Invoke the registered local-only VLM profile and normalize its output."""

        _validate_invoke_bounds(
            document_bytes=document_bytes,
            media_type=media_type,
            start_page=start_page,
            end_page_exclusive=end_page_exclusive,
            timeout_ms=timeout_ms,
            max_input_bytes=max_input_bytes,
            max_pages=max_pages,
            max_blocks=max_blocks,
            max_text_chars=max_text_chars,
            max_output_bytes=max_output_bytes,
        )
        config_bytes = _validate_invocation_assets(self.assets)
        self.temp_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.temp_root, prefix="p5-g03-") as raw_dir:
            work_dir = Path(raw_dir)
            result_path = work_dir / "result.json"
            isolated_config_path = work_dir / "mineru.local.json"
            isolated_config_path.write_bytes(config_bytes)
            command = [
                str(self.assets.runtime_python),
                "-S",
                str(_worker_path()),
                "--result-path",
                str(result_path),
                "--work-dir",
                str(work_dir / "work"),
                "--media-type",
                media_type,
                "--start-page",
                str(start_page),
                "--end-page-exclusive",
                str(end_page_exclusive),
                "--max-input-bytes",
                str(max_input_bytes),
                "--max-pages",
                str(max_pages),
                "--max-blocks",
                str(max_blocks),
                "--max-text-chars",
                str(max_text_chars),
                "--max-output-bytes",
                str(max_output_bytes),
            ]
            try:
                returncode = _run_worker_process(
                    command,
                    input_bytes=document_bytes,
                    timeout_seconds=timeout_ms / 1000,
                    cwd=work_dir,
                    env=_worker_environment(
                        work_dir,
                        config_path=isolated_config_path,
                        runtime_python=self.assets.runtime_python,
                        cuda_toolkit_root=self.assets.cuda_toolkit_root,
                    ),
                )
            except subprocess.TimeoutExpired as exc:
                raise MineruTimeoutError("MinerU isolated worker timed out") from exc
            except _MineruWorkerStartError as exc:
                raise MineruExecutionError("MinerU isolated worker could not start") from exc
            except OSError as exc:
                raise MineruExecutionError("MinerU isolated worker communication failed") from exc
            payload = _read_worker_payload(result_path, max_output_bytes=max_output_bytes)
        try:
            _validate_cuda_toolkit_root(self.assets.cuda_toolkit_root)
        except MineruModelAssetsValidationError as exc:
            raise MineruExecutionError("MinerU CUDA toolkit changed during execution") from exc
        _validate_model_tree_unchanged(self.assets)
        if returncode != 0 or payload.get("ok") is not True:
            error_type = payload.get("error_type")
            safe_error = error_type if isinstance(error_type, str) else "UnknownWorkerError"
            if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", safe_error):
                safe_error = "UnknownWorkerError"
            raise MineruExecutionError(f"MinerU isolated worker failed ({safe_error})")
        return _parse_invocation_result(
            payload,
            start_page=start_page,
            end_page_exclusive=end_page_exclusive,
            max_pages=max_pages,
            max_blocks=max_blocks,
            max_text_chars=max_text_chars,
        )


def sha256_directory_tree_v1(root: Path) -> str:
    """Hash relative paths, sizes, and content hashes for one immutable model tree."""

    if not root.is_dir():
        raise MineruModelAssetsMissingError("MinerU model root is missing")
    digest = hashlib.sha256()
    nodes = tuple(root.rglob("*"))
    if any(path.is_symlink() for path in nodes):
        raise MineruModelAssetsValidationError("MinerU model tree cannot contain symlinks")
    files = sorted((path for path in nodes if path.is_file()), key=_relative_sort_key(root))
    if not files:
        raise MineruModelAssetsMissingError("MinerU model root is empty")
    for path in files:
        relative = path.relative_to(root).as_posix()
        content_hash = _sha256_file(path)
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        digest.update(str(path.stat().st_size).encode("ascii"))
        digest.update(b"\0")
        digest.update(content_hash.encode("ascii"))
        digest.update(b"\n")
    return digest.hexdigest()


def _relative_sort_key(root: Path):
    def key(path: Path) -> str:
        return path.relative_to(root).as_posix()

    return key


def _resolve_external_path(
    configured: Path | None,
    *,
    env_name: str,
    kind: str,
    environ: Mapping[str, str] | None,
    require_file: bool,
) -> Path:
    env = os.environ if environ is None else environ
    path = configured
    if path is None:
        raw = env.get(env_name)
        path = Path(raw) if raw else None
    if path is None:
        raise MineruModelAssetsMissingError(f"MinerU {kind} must be explicitly configured")
    if not path.is_absolute():
        raise MineruModelAssetsValidationError(f"MinerU {kind} must be absolute")
    resolved = path.expanduser().resolve()
    exists = resolved.is_file() if require_file else resolved.is_dir()
    if not exists:
        raise MineruModelAssetsMissingError(f"MinerU {kind} is missing")
    return resolved


def _validate_invoke_bounds(
    *,
    document_bytes: bytes,
    media_type: str,
    start_page: int,
    end_page_exclusive: int,
    timeout_ms: int,
    max_input_bytes: int,
    max_pages: int,
    max_blocks: int,
    max_text_chars: int,
    max_output_bytes: int,
) -> None:
    for field, value in (
        ("timeout_ms", timeout_ms),
        ("max_input_bytes", max_input_bytes),
        ("max_pages", max_pages),
        ("max_blocks", max_blocks),
        ("max_text_chars", max_text_chars),
        ("max_output_bytes", max_output_bytes),
    ):
        if type(value) is not int or value <= 0:
            raise MineruExecutionError(f"{field} must be a positive integer")
    if media_type not in {"application/pdf", "image/jpeg", "image/png"}:
        raise MineruExecutionError("MinerU media type is not registered")
    if len(document_bytes) > max_input_bytes:
        raise MineruExecutionError("MinerU input exceeds max_input_bytes")
    if (
        type(start_page) is not int
        or type(end_page_exclusive) is not int
        or start_page < 0
        or end_page_exclusive <= start_page
        or end_page_exclusive - start_page > max_pages
    ):
        raise MineruExecutionError("MinerU page window is invalid")


def _parse_invocation_result(
    payload: Mapping[object, object],
    *,
    start_page: int,
    end_page_exclusive: int,
    max_pages: int,
    max_blocks: int,
    max_text_chars: int,
) -> MineruInvocationResult:
    provider_version = payload.get("provider_version")
    runtime_profile = _parse_runtime_profile(payload.get("runtime_profile"))
    page_count = payload.get("page_count")
    raw_output_sha256 = payload.get("raw_output_sha256")
    raw_blocks = payload.get("blocks")
    if provider_version != runtime_profile.provider_version:
        raise MineruExecutionError("MinerU worker version is not registered")
    page_window_count = end_page_exclusive - start_page
    if (
        type(page_count) is not int
        or not 0 <= page_count <= page_window_count
        or page_count > max_pages
    ):
        raise MineruExecutionError("MinerU worker page_count is invalid")
    if not isinstance(raw_output_sha256, str) or not _SHA256_RE.fullmatch(raw_output_sha256):
        raise MineruExecutionError("MinerU worker output hash is invalid")
    if not isinstance(raw_blocks, list):
        raise MineruExecutionError("MinerU worker blocks are invalid")
    typed_raw_blocks = cast("list[object]", raw_blocks)
    if len(typed_raw_blocks) > max_blocks:
        raise MineruExecutionError("MinerU worker blocks are invalid")
    blocks: list[MineruCandidateBlock] = []
    text_char_count = 0
    for expected_index, value in enumerate(typed_raw_blocks):
        if not isinstance(value, dict):
            raise MineruExecutionError("MinerU worker block is invalid")
        block = cast("dict[object, object]", value)
        block_index = block.get("block_index")
        page_index = block.get("page_index")
        block_kind = block.get("block_kind")
        text = block.get("text")
        exact_status = block.get("exact_content_status")
        if (
            block_index != expected_index
            or type(page_index) is not int
            or not start_page <= page_index < start_page + page_count
            or not isinstance(block_kind, str)
            or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", block_kind)
            or not isinstance(text, str)
            or exact_status != "unverified_exact_content"
        ):
            raise MineruExecutionError("MinerU worker block fields are invalid")
        text_char_count += len(text)
        if text_char_count > max_text_chars:
            raise MineruExecutionError("MinerU worker text exceeds max_text_chars")
        blocks.append(
            MineruCandidateBlock(
                block_index=expected_index,
                page_index=page_index,
                block_kind=block_kind,
                text=text,
                bbox=_parse_bbox(block.get("bbox")),
            )
        )
    return MineruInvocationResult(
        blocks=tuple(blocks),
        page_count=page_count,
        raw_output_sha256=raw_output_sha256,
        provider_version=runtime_profile.provider_version,
        runtime_profile=runtime_profile,
    )


def _parse_runtime_profile(value: object) -> MineruRuntimeProfile:
    if not isinstance(value, dict):
        raise MineruExecutionError("MinerU worker runtime profile is invalid")
    profile = cast("dict[object, object]", value)
    expected_fields = {
        "provider_version",
        "inference_engine",
        "inference_engine_version",
        "torch_version",
        "torchvision_version",
        "torch_cuda_build_version",
        "cuda_toolkit_version",
        "cuda_runtime_operational",
        "cuda_device_count",
        "cuda_device_index",
        "cuda_device_name",
        "cuda_device_capability",
    }
    if set(profile) != expected_fields:
        raise MineruExecutionError("MinerU worker runtime profile fields are invalid")
    expected_values = {
        "provider_version": MINERU_REQUIRED_VERSION,
        "inference_engine": MINERU_INFERENCE_ENGINE,
        "inference_engine_version": MINERU_INFERENCE_ENGINE_REQUIRED_VERSION,
        "torch_version": MINERU_TORCH_REQUIRED_VERSION,
        "torchvision_version": MINERU_TORCHVISION_REQUIRED_VERSION,
        "torch_cuda_build_version": MINERU_TORCH_CUDA_BUILD_REQUIRED_VERSION,
        "cuda_toolkit_version": MINERU_CUDA_TOOLKIT_REQUIRED_VERSION,
        "cuda_runtime_operational": True,
    }
    for field, expected in expected_values.items():
        observed = profile.get(field)
        if observed != expected or type(observed) is not type(expected):
            raise MineruExecutionError("MinerU worker runtime profile is not registered")
    cuda_device_count = profile.get("cuda_device_count")
    cuda_device_index = profile.get("cuda_device_index")
    cuda_device_name = profile.get("cuda_device_name")
    cuda_device_capability = profile.get("cuda_device_capability")
    if not isinstance(cuda_device_capability, list):
        raise MineruExecutionError("MinerU worker CUDA device profile is invalid")
    typed_capability_values = cast("list[object]", cuda_device_capability)
    if (
        type(cuda_device_count) is not int
        or not 1 <= cuda_device_count <= 64
        or type(cuda_device_index) is not int
        or not 0 <= cuda_device_index < cuda_device_count
        or not isinstance(cuda_device_name, str)
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 ._()+-]{0,127}", cuda_device_name)
        or len(typed_capability_values) != 2
        or any(type(part) is not int or not 0 <= part <= 99 for part in typed_capability_values)
    ):
        raise MineruExecutionError("MinerU worker CUDA device profile is invalid")
    typed_capability = cast("list[int]", typed_capability_values)
    return MineruRuntimeProfile(
        provider_version=MINERU_REQUIRED_VERSION,
        inference_engine=MINERU_INFERENCE_ENGINE,
        inference_engine_version=MINERU_INFERENCE_ENGINE_REQUIRED_VERSION,
        torch_version=MINERU_TORCH_REQUIRED_VERSION,
        torchvision_version=MINERU_TORCHVISION_REQUIRED_VERSION,
        torch_cuda_build_version=MINERU_TORCH_CUDA_BUILD_REQUIRED_VERSION,
        cuda_toolkit_version=MINERU_CUDA_TOOLKIT_REQUIRED_VERSION,
        cuda_runtime_operational=True,
        cuda_device_count=cuda_device_count,
        cuda_device_index=cuda_device_index,
        cuda_device_name=cuda_device_name,
        cuda_device_capability=(typed_capability[0], typed_capability[1]),
    )


def _parse_bbox(value: object) -> tuple[float, float, float, float] | None:
    if value is None:
        return None
    if not isinstance(value, list):
        raise MineruExecutionError("MinerU worker bbox is invalid")
    typed_value = cast("list[object]", value)
    if len(typed_value) != 4:
        raise MineruExecutionError("MinerU worker bbox is invalid")
    coordinates: list[float] = []
    for coordinate in typed_value:
        if (
            isinstance(coordinate, bool)
            or not isinstance(coordinate, (int, float))
            or not math.isfinite(float(coordinate))
            or not 0.0 <= float(coordinate) <= 1000.0
        ):
            raise MineruExecutionError("MinerU worker bbox coordinate is invalid")
        coordinates.append(float(coordinate))
    x0, y0, x1, y1 = coordinates
    if x1 < x0 or y1 < y0:
        raise MineruExecutionError("MinerU worker bbox order is invalid")
    return (x0, y0, x1, y1)


def _read_worker_payload(path: Path, *, max_output_bytes: int) -> Mapping[object, object]:
    try:
        if path.stat().st_size > max_output_bytes:
            raise MineruExecutionError("MinerU worker output exceeds max_output_bytes")
        decoded: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MineruExecutionError("MinerU worker result is unavailable") from exc
    if not isinstance(decoded, dict):
        raise MineruExecutionError("MinerU worker result must be an object")
    return cast("Mapping[object, object]", decoded)


def _run_worker_process(
    command: list[str],
    *,
    input_bytes: bytes,
    timeout_seconds: float,
    cwd: Path,
    env: Mapping[str, str],
) -> int:
    deadline = time.monotonic() + timeout_seconds
    windows_api = _prepare_process_tree_cancellation_v1()
    creationflags = 0x00000200 if os.name == "nt" else 0
    launch_state = _WorkerLaunchState()
    process: subprocess.Popen[bytes] | None = None
    windows_job: _WindowsProcessJob | None = None
    cleanup_already_owned = False
    try:
        try:
            launch = _launch_worker_process(
                command,
                state=launch_state,
                creationflags=creationflags,
                cwd=cwd,
                env=env,
                deadline=deadline,
            )
        except OSError as exc:
            raise _MineruWorkerStartError("MinerU worker process could not start") from exc
        process = launch_state.process
        if launch.deferred_error is not None:
            raise launch.deferred_error
        if launch.timed_out:
            raise subprocess.TimeoutExpired(command, timeout_seconds)
        if process is None:
            raise MineruExecutionError("MinerU worker launch completed without a process")
        if windows_api is not None:
            windows_job = _create_windows_process_job(process, api=windows_api)
        remaining_timeout = deadline - time.monotonic()
        if remaining_timeout <= 0:
            raise subprocess.TimeoutExpired(command, timeout_seconds)
        process.communicate(input=_WORKER_START_TOKEN + input_bytes, timeout=remaining_timeout)
        if windows_job is not None:
            try:
                _finalize_windows_process_job(process, job=windows_job)
            except MineruProcessTreeTerminationError:
                cleanup_already_owned = True
                raise
            cleanup_already_owned = True
        else:
            _terminate_process_tree(process)
            cleanup_already_owned = True
        return process.returncode
    except BaseException as execution_error:
        cleanup_errors = _settle_worker_launch(launch_state)
        if process is None:
            process = launch_state.process
        if process is None or cleanup_already_owned:
            if cleanup_errors:
                raise MineruProcessTreeTerminationError(
                    "MinerU worker launch settlement failed"
                ) from BaseExceptionGroup(
                    "MinerU worker execution and launch settlement failures",
                    [execution_error, *cleanup_errors],
                )
            raise
        try:
            if windows_api is not None and windows_job is None:
                # The worker cannot pass its start-token barrier before Job assignment.
                _kill_root_process(process)
            else:
                _terminate_process_tree(process, windows_job=windows_job)
        except BaseException as exc:
            cleanup_errors.append(exc)
        if windows_job is not None:
            try:
                _finalize_windows_process_job(process, job=windows_job)
            except BaseException as exc:
                cleanup_errors.append(exc)
        if cleanup_errors:
            raise MineruProcessTreeTerminationError(
                "MinerU worker execution cleanup failed"
            ) from BaseExceptionGroup(
                "MinerU worker execution and cleanup failures",
                [execution_error, *cleanup_errors],
            )
        raise


def _launch_worker_process(
    command: list[str],
    *,
    state: _WorkerLaunchState,
    creationflags: int,
    cwd: Path,
    env: Mapping[str, str],
    deadline: float,
) -> _WorkerLaunchResult:
    def _launch() -> None:
        state.begin_launch.wait()
        if state.cancel_launch.is_set():
            state.launch_complete.set()
            return
        try:
            state.process = subprocess.Popen(
                command,
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=creationflags,
                start_new_session=os.name != "nt",
                cwd=cwd,
                env=env,
            )
        except BaseException as exc:
            state.error = exc
        finally:
            state.launch_complete.set()

    launch_thread = threading.Thread(
        target=_launch,
        name="zephyr-mineru-worker-launch",
        daemon=True,
    )
    deferred_errors: list[BaseException] = []
    timed_out = False
    try:
        launch_thread.start()
        state.launch_authorized = True
        state.begin_launch.set()
        wait_errors, timed_out = _wait_for_worker_launch(
            state.launch_complete,
            deadline=deadline,
        )
        deferred_errors.extend(wait_errors)
    except BaseException as exc:
        state.cancel_launch.set()
        state.begin_launch.set()
        if not state.launch_authorized:
            raise
        deferred_errors.append(exc)
        wait_errors, timed_out = _wait_for_worker_launch(
            state.launch_complete,
            deadline=deadline,
        )
        deferred_errors.extend(wait_errors)

    if timed_out:
        deferred_errors.extend(_settle_worker_launch(state))

    if state.error is not None:
        if deferred_errors:
            raise deferred_errors[0] from state.error
        if timed_out:
            return _WorkerLaunchResult(deferred_error=None, timed_out=True)
        raise state.error
    if state.process is None and not timed_out:
        if deferred_errors:
            raise deferred_errors[0]
        raise MineruExecutionError("MinerU worker launch completed without a process")
    deferred_error: BaseException | None = None
    if len(deferred_errors) == 1:
        deferred_error = deferred_errors[0]
    elif deferred_errors:
        deferred_error = BaseExceptionGroup(
            "MinerU worker launch was interrupted more than once",
            deferred_errors,
        )
    return _WorkerLaunchResult(deferred_error=deferred_error, timed_out=timed_out)


def _wait_for_worker_launch(
    launch_complete: threading.Event,
    *,
    deadline: float | None,
) -> tuple[list[BaseException], bool]:
    deferred_errors: list[BaseException] = []
    while not launch_complete.is_set():
        timeout: float | None = None
        if deadline is not None:
            timeout = deadline - time.monotonic()
            if timeout <= 0:
                return deferred_errors, True
        try:
            completed = launch_complete.wait(timeout=timeout)
        except BaseException as exc:
            deferred_errors.append(exc)
        else:
            if not completed:
                return deferred_errors, True
    return deferred_errors, False


def _settle_worker_launch(state: _WorkerLaunchState) -> list[BaseException]:
    """Resolve launch ownership before an execution exception can escape."""

    deferred_errors: list[BaseException] = []
    for event in (state.cancel_launch, state.begin_launch):
        while not event.is_set():
            try:
                event.set()
            except BaseException as exc:
                deferred_errors.append(exc)
    if state.launch_authorized:
        wait_errors, _ = _wait_for_worker_launch(state.launch_complete, deadline=None)
        deferred_errors.extend(wait_errors)
    return deferred_errors


def _finalize_windows_process_job(
    process: subprocess.Popen[bytes],
    *,
    job: _WindowsProcessJob,
) -> None:
    try:
        job.close()
    except MineruProcessTreeTerminationError as close_error:
        cleanup_errors: list[BaseException] = []
        for cleanup in (job.terminate, job.close, lambda: _kill_root_process(process)):
            try:
                cleanup()
            except BaseException as exc:
                cleanup_errors.append(exc)
        cause: BaseException = close_error
        if cleanup_errors:
            cause = BaseExceptionGroup(
                "MinerU Windows Job finalization failures",
                [close_error, *cleanup_errors],
            )
        raise MineruProcessTreeTerminationError(
            "MinerU Windows process-tree finalization failed"
        ) from cause


def _terminate_process_tree(
    process: subprocess.Popen[bytes],
    *,
    windows_job: _WindowsProcessJob | None = None,
) -> None:
    if os.name == "nt":
        if windows_job is None:
            _kill_root_process(process)
            raise MineruProcessTreeTerminationError(
                "MinerU Windows process-tree cancellation job is unavailable"
            )
        try:
            windows_job.terminate()
        except MineruProcessTreeTerminationError:
            _kill_root_process(process)
            raise
    else:
        kill_process_group = cast(
            "Callable[[int, int], None] | None",
            getattr(os, "killpg", None),
        )
        kill_signal = cast("int | None", getattr(signal, "SIGKILL", None))
        if kill_process_group is None or kill_signal is None:
            _kill_root_process(process)
            raise MineruProcessTreeTerminationError(
                "MinerU POSIX process-group cancellation is unavailable"
            )
        try:
            kill_process_group(process.pid, kill_signal)
        except ProcessLookupError:
            pass
        except OSError as exc:
            _kill_root_process(process)
            raise MineruProcessTreeTerminationError(
                "MinerU POSIX process-group cancellation failed"
            ) from exc
    try:
        process.wait(timeout=5)
    except (OSError, subprocess.TimeoutExpired) as exc:
        _kill_root_process(process)
        raise MineruProcessTreeTerminationError(
            "MinerU worker did not exit after process-tree cancellation"
        ) from exc


def _kill_root_process(process: subprocess.Popen[bytes]) -> None:
    try:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise MineruProcessTreeTerminationError(
            "MinerU worker root process could not be terminated"
        ) from exc


def _worker_environment(
    temp_root: Path,
    *,
    config_path: Path | None,
    runtime_python: Path,
    cuda_toolkit_root: Path,
) -> dict[str, str]:
    environment = {
        key: value
        for key, value in os.environ.items()
        if key.upper() in _WORKER_ENV_NAMES or key.upper() in _WORKER_TUNING_ENV_NAMES
    }
    runtime_temp = str(temp_root.expanduser().resolve())
    for key in (
        "APPDATA",
        "HF_HOME",
        "HOME",
        "HUGGINGFACE_HUB_CACHE",
        "LOCALAPPDATA",
        "MODELSCOPE_CACHE",
        "TEMP",
        "TMP",
        "TMPDIR",
        "TORCH_HOME",
        "USERPROFILE",
        "XDG_CACHE_HOME",
    ):
        environment[key] = runtime_temp
    environment.update(
        {
            "CUDA_PATH": str(cuda_toolkit_root),
            "HF_HUB_OFFLINE": "1",
            "MINERU_MODEL_SOURCE": "local",
            "PATH": _trusted_worker_path(runtime_python),
            "PYTHONIOENCODING": "utf-8",
            "PYTHONUTF8": "1",
            "TOKENIZERS_PARALLELISM": "false",
            "TRANSFORMERS_OFFLINE": "1",
            "VIRTUAL_ENV": str(runtime_python.parent.parent),
        }
    )
    if config_path is not None:
        environment["MINERU_TOOLS_CONFIG_JSON"] = str(config_path)
    return environment


def _trusted_worker_path(runtime_python: Path) -> str:
    return str(runtime_python.parent)


def validate_mineru_process_tree_cancellation_v1() -> None:
    """Fail closed unless this host exposes the registered tree-cancellation primitive."""

    _prepare_process_tree_cancellation_v1()


def _prepare_process_tree_cancellation_v1() -> _WindowsJobApi | None:
    if os.name == "nt":
        api = _resolve_windows_job_api()
        job = _create_windows_kill_on_close_job(api=api)
        job.close()
        return api
    if not callable(getattr(os, "killpg", None)) or getattr(signal, "SIGKILL", None) is None:
        raise MineruProcessTreeTerminationError(
            "MinerU POSIX process-group cancellation is unavailable"
        )
    return None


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
        raise MineruProcessTreeTerminationError("Windows Job Object API is unavailable")
    try:
        kernel32 = win_dll_factory("kernel32", use_last_error=True)
        function = getattr(kernel32, name, None)
    except (OSError, TypeError, ValueError) as exc:
        raise MineruProcessTreeTerminationError("Windows Job Object API is unavailable") from exc
    if not callable(function):
        raise MineruProcessTreeTerminationError("Windows Job Object API is unavailable")
    setattr(function, "argtypes", list(argtypes))
    setattr(function, "restype", restype)
    return function


def _resolve_windows_job_api() -> _WindowsJobApi:
    return _WindowsJobApi(
        create_job=_windows_api(
            "CreateJobObjectW",
            (ctypes.c_void_p, ctypes.c_wchar_p),
            ctypes.c_void_p,
        ),
        set_information=_windows_api(
            "SetInformationJobObject",
            (ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD),
            wintypes.BOOL,
        ),
        open_process=_windows_api(
            "OpenProcess",
            (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD),
            ctypes.c_void_p,
        ),
        assign_process=_windows_api(
            "AssignProcessToJobObject",
            (ctypes.c_void_p, ctypes.c_void_p),
            wintypes.BOOL,
        ),
        terminate_job=_windows_api(
            "TerminateJobObject",
            (ctypes.c_void_p, wintypes.UINT),
            wintypes.BOOL,
        ),
        close_handle=_windows_api(
            "CloseHandle",
            (ctypes.c_void_p,),
            wintypes.BOOL,
        ),
    )


def _create_windows_kill_on_close_job(*, api: _WindowsJobApi) -> _WindowsProcessJob:
    try:
        raw_handle = api.create_job(None, None)
    except Exception as exc:
        raise MineruProcessTreeTerminationError("Windows Job Object could not be created") from exc
    if not isinstance(raw_handle, int) or raw_handle <= 0:
        raise MineruProcessTreeTerminationError("Windows Job Object could not be created")
    job = _WindowsProcessJob(handle=raw_handle, api=api)
    limits = _JobObjectExtendedLimitInformation()
    limits.BasicLimitInformation.LimitFlags = _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    try:
        configured = bool(
            api.set_information(
                ctypes.c_void_p(job.handle),
                _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                ctypes.byref(limits),
                ctypes.sizeof(limits),
            )
        )
    except BaseException as setup_exc:
        try:
            job.close()
        except MineruProcessTreeTerminationError as cleanup_exc:
            raise cleanup_exc from setup_exc
        if isinstance(setup_exc, Exception):
            raise MineruProcessTreeTerminationError(
                "Windows Job Object policy could not be set"
            ) from setup_exc
        raise
    if not configured:
        job.close()
        raise MineruProcessTreeTerminationError("Windows Job Object policy could not be set")
    return job


def _create_windows_process_job(
    process: subprocess.Popen[bytes],
    *,
    api: _WindowsJobApi,
) -> _WindowsProcessJob:
    job: _WindowsProcessJob | None = None
    raw_process_handle: int | None = None
    assignment_attempted = False
    try:
        job = _create_windows_kill_on_close_job(api=api)
        try:
            raw_handle = api.open_process(
                _PROCESS_TERMINATE | _PROCESS_SET_QUOTA,
                False,
                process.pid,
            )
        except Exception as exc:
            raise MineruProcessTreeTerminationError(
                "MinerU Windows worker process handle could not be opened"
            ) from exc
        if not isinstance(raw_handle, int) or raw_handle <= 0:
            raise MineruProcessTreeTerminationError(
                "MinerU Windows worker process handle could not be opened"
            )
        raw_process_handle = raw_handle
        assignment_attempted = True
        try:
            assigned = bool(
                api.assign_process(
                    ctypes.c_void_p(job.handle),
                    ctypes.c_void_p(raw_process_handle),
                )
            )
        except Exception as exc:
            raise MineruProcessTreeTerminationError(
                "MinerU Windows worker could not join the cancellation job"
            ) from exc
        if not assigned:
            raise MineruProcessTreeTerminationError(
                "MinerU Windows worker could not join the cancellation job"
            )
        _close_windows_handle(raw_process_handle, close_handle=api.close_handle)
        raw_process_handle = None
        return job
    except BaseException as acquisition_exc:
        try:
            _rollback_windows_process_job(
                process,
                job=job,
                raw_process_handle=raw_process_handle,
                assignment_attempted=assignment_attempted,
                api=api,
            )
        except MineruProcessTreeTerminationError as rollback_exc:
            raise rollback_exc from acquisition_exc
        raise


def _rollback_windows_process_job(
    process: subprocess.Popen[bytes],
    *,
    job: _WindowsProcessJob | None,
    raw_process_handle: int | None,
    assignment_attempted: bool,
    api: _WindowsJobApi,
) -> None:
    failures: list[BaseException] = []
    if assignment_attempted and job is not None:
        try:
            job.terminate()
        except BaseException as exc:
            failures.append(exc)
    if raw_process_handle is not None:
        try:
            _close_windows_handle(raw_process_handle, close_handle=api.close_handle)
        except BaseException as exc:
            failures.append(exc)
    if job is not None:
        try:
            job.close()
        except BaseException as exc:
            failures.append(exc)
    try:
        _kill_root_process(process)
    except BaseException as exc:
        failures.append(exc)
    if failures:
        raise MineruProcessTreeTerminationError(
            "MinerU Windows worker acquisition rollback could not be completed"
        ) from failures[0]


def _close_windows_handle(
    handle: int,
    *,
    close_handle: Callable[..., object],
) -> None:
    try:
        closed = bool(close_handle(ctypes.c_void_p(handle)))
    except Exception as exc:
        raise MineruProcessTreeTerminationError("Windows handle could not be closed") from exc
    if not closed:
        raise MineruProcessTreeTerminationError("Windows handle could not be closed")


def _validate_cuda_toolkit_root(root: Path) -> None:
    if not root.is_absolute() or root.is_symlink() or not root.is_dir():
        raise MineruModelAssetsValidationError("MinerU CUDA toolkit root is invalid")
    bin_dir = root / "bin"
    version_path = root / "version.json"
    if bin_dir.is_symlink() or not bin_dir.is_dir():
        raise MineruModelAssetsValidationError("MinerU CUDA toolkit bin directory is invalid")
    if version_path.is_symlink() or not version_path.is_file():
        raise MineruModelAssetsValidationError("MinerU CUDA toolkit version is unavailable")
    try:
        decoded: object = json.loads(version_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MineruModelAssetsValidationError("MinerU CUDA toolkit version is unreadable") from exc
    if not isinstance(decoded, dict):
        raise MineruModelAssetsValidationError("MinerU CUDA toolkit version is invalid")
    cuda = cast("dict[object, object]", decoded).get("cuda")
    if (
        not isinstance(cuda, dict)
        or cast("dict[object, object]", cuda).get("version") != MINERU_CUDA_TOOLKIT_REQUIRED_VERSION
    ):
        raise MineruModelAssetsValidationError("MinerU CUDA toolkit version is not registered")
    for name in _REQUIRED_CUDA_DLLS:
        dll = bin_dir / name
        if dll.is_symlink() or not dll.is_file():
            raise MineruModelAssetsValidationError("MinerU CUDA toolkit DLL set is incomplete")


def _validate_invocation_assets(assets: MineruModelAssets) -> bytes:
    try:
        config_bytes = assets.config_path.read_bytes()
    except OSError as exc:
        raise MineruExecutionError("MinerU validated config became unavailable") from exc
    if _sha256_bytes(config_bytes) != assets.config_sha256:
        raise MineruExecutionError("MinerU validated config changed before execution")
    try:
        _validate_cuda_toolkit_root(assets.cuda_toolkit_root)
    except MineruModelAssetsValidationError as exc:
        raise MineruExecutionError("MinerU CUDA toolkit became unavailable") from exc
    _validate_model_tree_unchanged(assets)
    return config_bytes


def _validate_model_tree_unchanged(assets: MineruModelAssets) -> None:
    try:
        observed = sha256_directory_tree_v1(assets.model_root)
    except (MineruModelAssetsMissingError, MineruModelAssetsValidationError) as exc:
        raise MineruExecutionError("MinerU validated model tree became unavailable") from exc
    if observed != assets.model_tree_sha256:
        raise MineruExecutionError("MinerU validated model tree changed during execution")


def _worker_path() -> Path:
    return Path(__file__).resolve().parent / "_internal" / "mineru_candidate_worker.py"


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


__all__ = [
    "MINERU_APPROVED_MODEL_TREE_SHA256",
    "MINERU_CONFIG_ENV",
    "MINERU_CUDA_TOOLKIT_REQUIRED_VERSION",
    "MINERU_CUDA_TOOLKIT_ROOT_ENV",
    "MINERU_DISTRIBUTION",
    "MINERU_INFERENCE_ENGINE",
    "MINERU_INFERENCE_ENGINE_REQUIRED_VERSION",
    "MINERU_LICENSE_ID",
    "MINERU_MODEL_ID",
    "MINERU_MODEL_PROFILE",
    "MINERU_MODEL_REVISION",
    "MINERU_MODEL_ROOT_ENV",
    "MINERU_REQUIRED_VERSION",
    "MINERU_RUNTIME_PYTHON_ENV",
    "MINERU_TEMP_ROOT_ENV",
    "MINERU_TORCH_CUDA_BUILD_REQUIRED_VERSION",
    "MINERU_TORCH_REQUIRED_VERSION",
    "MINERU_TORCHVISION_REQUIRED_VERSION",
    "MineruCandidateAdapter",
    "MineruCandidateBlock",
    "MineruDependencyMissingError",
    "MineruDependencyProbeTimeoutError",
    "MineruExecutionError",
    "MineruInvocationResult",
    "MineruModelAssets",
    "MineruModelAssetsMissingError",
    "MineruModelAssetsValidationError",
    "MineruProcessTreeTerminationError",
    "MineruRuntimeProfile",
    "MineruTimeoutError",
    "probe_mineru_dependency_v1",
    "resolve_mineru_config_path_v1",
    "resolve_mineru_cuda_toolkit_root_v1",
    "resolve_mineru_model_root_v1",
    "resolve_mineru_runtime_python_v1",
    "resolve_mineru_temp_root_v1",
    "sha256_directory_tree_v1",
    "validate_mineru_process_tree_cancellation_v1",
    "validate_mineru_model_assets_v1",
]
