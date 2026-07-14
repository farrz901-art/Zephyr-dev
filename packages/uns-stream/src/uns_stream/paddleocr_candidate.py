"""Flow-local PP-OCRv5 candidate adapter for Kernel-P Phase5.

The adapter requires pre-provisioned model directories. It never downloads
models, selects a GPU, or promotes OCR text to a public/truth surface.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from types import MappingProxyType
from typing import Final, Mapping, cast

PADDLEOCR_V5_DISTRIBUTION: Final[str] = "paddleocr"
PADDLEOCR_V5_REQUIRED_VERSION: Final[str] = "3.5.0"
PADDLEOCR_V5_ENGINE_DISTRIBUTION: Final[str] = "paddlepaddle"
PADDLEOCR_V5_ENGINE_REQUIRED_VERSION: Final[str] = "3.3.1"
PADDLEOCR_V5_PROFILE: Final[str] = "ppocrv5-server-cpu-offline"
PADDLEOCR_V5_DETECTION_MODEL: Final[str] = "PP-OCRv5_server_det"
PADDLEOCR_V5_RECOGNITION_MODEL: Final[str] = "PP-OCRv5_server_rec"
PADDLEOCR_V5_MODEL_MANIFEST_FILENAME: Final[str] = "model-manifest.json"
PADDLEOCR_V5_MODEL_ROOT_ENV: Final[str] = "ZEPHYR_PADDLEOCR_MODEL_ROOT"
PADDLEOCR_V5_TEMP_ROOT_ENV: Final[str] = "ZEPHYR_PADDLEOCR_TEMP_ROOT"
PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256: Final[str] = (
    "e453e7d4ad030f3c2aead276c8d5945e37d095f8181baf756a5e3478099f2d04"
)
PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256: Final[str] = (
    "90b783a27472aab69d9b13b057feb39455fb5c090a006c68deb91de74e8868c3"
)

_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_WORKER_ENV_NAMES: Final[frozenset[str]] = frozenset(
    {
        "COMSPEC",
        "LANG",
        "LC_ALL",
        "NUMBER_OF_PROCESSORS",
        "PATH",
        "PATHEXT",
        "PROCESSOR_ARCHITECTURE",
        "SYSTEMDRIVE",
        "SYSTEMROOT",
        "VIRTUAL_ENV",
        "WINDIR",
    }
)
_WORKER_ENV_PREFIXES: Final[tuple[str, ...]] = (
    "MKL_",
    "OMP_",
    "OPENBLAS_",
)


class PaddleOcrV5DependencyMissingError(RuntimeError):
    """Raised when the exact dependency-gated PaddleOCR runtime is unavailable."""


class PaddleOcrV5ModelAssetsMissingError(RuntimeError):
    """Raised when explicitly provisioned PP-OCRv5 model assets are absent."""


class PaddleOcrV5ModelAssetsValidationError(ValueError):
    """Raised when provisioned PP-OCRv5 assets fail integrity checks."""


class PaddleOcrV5ExecutionError(RuntimeError):
    """Raised when the isolated PaddleOCR worker fails without leaking internals."""


class PaddleOcrV5TimeoutError(PaddleOcrV5ExecutionError):
    """Raised when the isolated PaddleOCR worker exceeds its hard timeout."""


@dataclass(frozen=True, slots=True)
class PaddleOcrV5ModelAssets:
    """Validated external model assets used by the local PP-OCRv5 adapter."""

    model_root: Path
    detection_model_dir: Path
    recognition_model_dir: Path
    manifest_sha256: str
    detection_tree_sha256: str
    recognition_tree_sha256: str


@dataclass(frozen=True, slots=True)
class PaddleOcrV5Block:
    """Normalized OCR candidate block retained on evidence-only surfaces."""

    block_index: int
    text: str
    confidence: float
    polygon: tuple[tuple[int, int], ...]


@dataclass(frozen=True, slots=True)
class PaddleOcrV5InvocationResult:
    """Normalized output from one isolated local PP-OCRv5 invocation."""

    blocks: tuple[PaddleOcrV5Block, ...]
    raw_output_sha256: str


def probe_paddleocr_v5_dependency_v1() -> str:
    """Return the exact PaddleOCR version after checking its inference engine."""

    try:
        observed = version(PADDLEOCR_V5_DISTRIBUTION)
        observed_engine = version(PADDLEOCR_V5_ENGINE_DISTRIBUTION)
    except PackageNotFoundError as exc:
        raise PaddleOcrV5DependencyMissingError(
            "PaddleOCR PP-OCRv5 optional dependency is not installed"
        ) from exc
    if (
        observed != PADDLEOCR_V5_REQUIRED_VERSION
        or observed_engine != PADDLEOCR_V5_ENGINE_REQUIRED_VERSION
    ):
        raise PaddleOcrV5DependencyMissingError(
            "PaddleOCR PP-OCRv5 dependency version is not the registered version"
        )
    return observed


def resolve_paddleocr_v5_model_root_v1(
    model_root: Path | None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve an explicit external model root without a home/repository fallback."""

    env = os.environ if environ is None else environ
    configured = model_root
    if configured is None:
        raw = env.get(PADDLEOCR_V5_MODEL_ROOT_ENV)
        configured = Path(raw) if raw else None
    if configured is None:
        raise PaddleOcrV5ModelAssetsMissingError(
            f"model root must be configured with {PADDLEOCR_V5_MODEL_ROOT_ENV} or config"
        )
    if not configured.is_absolute():
        raise PaddleOcrV5ModelAssetsValidationError("model root must be an absolute path")
    return configured.expanduser().resolve()


def resolve_paddleocr_v5_temp_root_v1(
    temp_root: Path | None,
    *,
    model_root: Path,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve an explicit runtime temp root on the same external runtime plane."""

    env = os.environ if environ is None else environ
    configured = temp_root
    if configured is None:
        raw = env.get(PADDLEOCR_V5_TEMP_ROOT_ENV)
        configured = Path(raw) if raw else model_root.parent / "runtime-tmp"
    if not configured.is_absolute():
        raise PaddleOcrV5ModelAssetsValidationError("runtime temp root must be absolute")
    resolved = configured.expanduser().resolve()
    resolved.mkdir(parents=True, exist_ok=True)
    return resolved


def build_paddleocr_v5_model_manifest_v1(model_root: Path) -> dict[str, object]:
    """Build an integrity manifest for already-provisioned PP-OCRv5 assets."""

    root = model_root.expanduser().resolve()
    detection_dir = root / "server-det"
    recognition_dir = root / "server-rec"
    return {
        "schema_version": 1,
        "profile": PADDLEOCR_V5_PROFILE,
        "paddleocr_version": PADDLEOCR_V5_REQUIRED_VERSION,
        "paddlepaddle_version": PADDLEOCR_V5_ENGINE_REQUIRED_VERSION,
        "license_id": "Apache-2.0",
        "download_performed_by_runtime": False,
        "detection": {
            "model_name": PADDLEOCR_V5_DETECTION_MODEL,
            "relative_path": "server-det",
            "tree_sha256": _sha256_directory_tree(detection_dir),
        },
        "recognition": {
            "model_name": PADDLEOCR_V5_RECOGNITION_MODEL,
            "relative_path": "server-rec",
            "tree_sha256": _sha256_directory_tree(recognition_dir),
        },
    }


def write_paddleocr_v5_model_manifest_v1(model_root: Path) -> Path:
    """Write an integrity manifest beside explicitly provisioned model assets."""

    root = model_root.expanduser().resolve()
    payload = build_paddleocr_v5_model_manifest_v1(root)
    path = root / PADDLEOCR_V5_MODEL_MANIFEST_FILENAME
    _atomic_write_json(path, payload)
    return path


def validate_paddleocr_v5_model_assets_v1(model_root: Path) -> PaddleOcrV5ModelAssets:
    """Validate profile, paths, and tree hashes for pre-provisioned model assets."""

    root = model_root.expanduser().resolve()
    manifest_path = root / PADDLEOCR_V5_MODEL_MANIFEST_FILENAME
    if not manifest_path.is_file():
        raise PaddleOcrV5ModelAssetsMissingError("PP-OCRv5 model manifest is missing")
    try:
        decoded: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PaddleOcrV5ModelAssetsValidationError(
            "PP-OCRv5 model manifest is unreadable"
        ) from exc
    if not isinstance(decoded, dict):
        raise PaddleOcrV5ModelAssetsValidationError("PP-OCRv5 model manifest must be an object")
    payload = cast("dict[object, object]", decoded)
    _require_exact(payload, "schema_version", 1)
    _require_exact(payload, "profile", PADDLEOCR_V5_PROFILE)
    _require_exact(payload, "paddleocr_version", PADDLEOCR_V5_REQUIRED_VERSION)
    _require_exact(payload, "paddlepaddle_version", PADDLEOCR_V5_ENGINE_REQUIRED_VERSION)
    _require_exact(payload, "license_id", "Apache-2.0")
    _require_exact(payload, "download_performed_by_runtime", False)
    detection = _require_mapping(payload, "detection")
    recognition = _require_mapping(payload, "recognition")
    detection_dir, detection_hash = _validate_model_entry(
        root=root,
        entry=detection,
        expected_name=PADDLEOCR_V5_DETECTION_MODEL,
        expected_relative_path="server-det",
    )
    recognition_dir, recognition_hash = _validate_model_entry(
        root=root,
        entry=recognition,
        expected_name=PADDLEOCR_V5_RECOGNITION_MODEL,
        expected_relative_path="server-rec",
    )
    manifest_hash = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    return PaddleOcrV5ModelAssets(
        model_root=root,
        detection_model_dir=detection_dir,
        recognition_model_dir=recognition_dir,
        manifest_sha256=manifest_hash,
        detection_tree_sha256=detection_hash,
        recognition_tree_sha256=recognition_hash,
    )


@dataclass(frozen=True, slots=True)
class PaddleOcrV5Adapter:
    """Exact registered adapter executing PP-OCRv5 in a killable subprocess."""

    assets: PaddleOcrV5ModelAssets
    temp_root: Path

    def invoke(
        self,
        image_bytes: bytes,
        *,
        timeout_ms: int,
        max_input_bytes: int,
        max_blocks: int,
        max_text_chars: int,
        max_output_bytes: int,
    ) -> PaddleOcrV5InvocationResult:
        for field, value in (
            ("timeout_ms", timeout_ms),
            ("max_input_bytes", max_input_bytes),
            ("max_blocks", max_blocks),
            ("max_text_chars", max_text_chars),
            ("max_output_bytes", max_output_bytes),
        ):
            if type(value) is not int or value <= 0:
                raise PaddleOcrV5ExecutionError(f"{field} must be a positive integer")
        if len(image_bytes) > max_input_bytes:
            raise PaddleOcrV5ExecutionError("PP-OCRv5 worker input exceeds max_input_bytes")

        self.temp_root.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            dir=self.temp_root,
            prefix="p5-g02-result-",
            suffix=".json",
            delete=False,
        ) as handle:
            result_path = Path(handle.name)
        command = [
            sys.executable,
            "-m",
            "uns_stream._internal.paddleocr_v5_worker",
            "--detection-model-dir",
            str(self.assets.detection_model_dir),
            "--recognition-model-dir",
            str(self.assets.recognition_model_dir),
            "--temp-root",
            str(self.temp_root),
            "--result-path",
            str(result_path),
            "--max-input-bytes",
            str(max_input_bytes),
            "--max-blocks",
            str(max_blocks),
            "--max-text-chars",
            str(max_text_chars),
            "--max-output-bytes",
            str(max_output_bytes),
        ]
        try:
            try:
                completed = subprocess.run(
                    command,
                    input=image_bytes,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=False,
                    timeout=timeout_ms / 1000,
                    env=_worker_environment(self.temp_root),
                )
            except subprocess.TimeoutExpired as exc:
                raise PaddleOcrV5TimeoutError("PP-OCRv5 isolated worker timed out") from exc
            worker_output = _read_bounded_worker_result(
                result_path, max_output_bytes=max_output_bytes
            )
            if completed.returncode != 0:
                error_type = _bounded_worker_error_type(worker_output)
                raise PaddleOcrV5ExecutionError(f"PP-OCRv5 isolated worker failed ({error_type})")
            try:
                decoded: object = json.loads(worker_output.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise PaddleOcrV5ExecutionError("PP-OCRv5 worker returned invalid output") from exc
            return _parse_worker_result(decoded, max_blocks=max_blocks)
        finally:
            result_path.unlink(missing_ok=True)


def _parse_worker_result(value: object, *, max_blocks: int) -> PaddleOcrV5InvocationResult:
    if not isinstance(value, dict):
        raise PaddleOcrV5ExecutionError("PP-OCRv5 worker output must be an object")
    payload = cast("dict[object, object]", value)
    if payload.get("ok") is not True:
        raise PaddleOcrV5ExecutionError("PP-OCRv5 worker reported a bounded failure")
    raw_blocks = payload.get("blocks")
    if not isinstance(raw_blocks, list):
        raise PaddleOcrV5ExecutionError("PP-OCRv5 worker blocks are invalid")
    typed_raw_blocks = cast("list[object]", raw_blocks)
    if len(typed_raw_blocks) > max_blocks:
        raise PaddleOcrV5ExecutionError("PP-OCRv5 worker exceeded max_blocks")
    blocks: list[PaddleOcrV5Block] = []
    for expected_index, raw_block in enumerate(typed_raw_blocks):
        if not isinstance(raw_block, dict):
            raise PaddleOcrV5ExecutionError("PP-OCRv5 worker block is invalid")
        block = cast("dict[object, object]", raw_block)
        text = block.get("text")
        confidence = block.get("confidence")
        polygon = block.get("polygon")
        if (
            not isinstance(text, str)
            or isinstance(confidence, bool)
            or not isinstance(confidence, (int, float))
            or not math.isfinite(float(confidence))
            or not 0.0 <= float(confidence) <= 1.0
        ):
            raise PaddleOcrV5ExecutionError("PP-OCRv5 worker block fields are invalid")
        blocks.append(
            PaddleOcrV5Block(
                block_index=expected_index,
                text=text,
                confidence=float(confidence),
                polygon=_parse_polygon(polygon),
            )
        )
    normalized = [
        {
            "block_index": block.block_index,
            "text": block.text,
            "confidence": block.confidence,
            "polygon": [list(point) for point in block.polygon],
        }
        for block in blocks
    ]
    return PaddleOcrV5InvocationResult(
        blocks=tuple(blocks),
        raw_output_sha256=_sha256_json(normalized),
    )


def _bounded_worker_error_type(stdout: bytes) -> str:
    try:
        decoded: object = json.loads(stdout.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return "UnknownWorkerError"
    if not isinstance(decoded, dict):
        return "UnknownWorkerError"
    error_type = cast("dict[object, object]", decoded).get("error_type")
    if not isinstance(error_type, str) or not re.fullmatch(
        r"[A-Za-z][A-Za-z0-9_]{0,63}", error_type
    ):
        return "UnknownWorkerError"
    return error_type


def _read_bounded_worker_result(path: Path, *, max_output_bytes: int) -> bytes:
    try:
        if path.stat().st_size > max_output_bytes:
            raise PaddleOcrV5ExecutionError("PP-OCRv5 worker output exceeds max_output_bytes")
        return path.read_bytes()
    except OSError as exc:
        raise PaddleOcrV5ExecutionError("PP-OCRv5 worker result is unavailable") from exc


def _worker_environment(temp_root: Path) -> dict[str, str]:
    environment = {
        key: value
        for key, value in os.environ.items()
        if key.upper() in _WORKER_ENV_NAMES or key.upper().startswith(_WORKER_ENV_PREFIXES)
    }
    runtime_temp = str(temp_root.expanduser().resolve())
    for key in (
        "APPDATA",
        "HOME",
        "LOCALAPPDATA",
        "PADDLE_HOME",
        "TEMP",
        "TMP",
        "TMPDIR",
        "USERPROFILE",
        "XDG_CACHE_HOME",
    ):
        environment[key] = runtime_temp
    environment.update(
        {
            "CUDA_VISIBLE_DEVICES": "",
            "NO_PROXY": "*",
            "PADDLE_PDX_DISABLE_MODEL_SOURCE_CHECK": "True",
            "PYTHONIOENCODING": "utf-8",
            "PYTHONUTF8": "1",
        }
    )
    return environment


def _parse_polygon(value: object) -> tuple[tuple[int, int], ...]:
    if not isinstance(value, list):
        raise PaddleOcrV5ExecutionError("PP-OCRv5 block polygon is invalid")
    points: list[tuple[int, int]] = []
    for raw_point in cast("list[object]", value):
        if not isinstance(raw_point, list):
            raise PaddleOcrV5ExecutionError("PP-OCRv5 block polygon point is invalid")
        coordinates = cast("list[object]", raw_point)
        if len(coordinates) != 2:
            raise PaddleOcrV5ExecutionError("PP-OCRv5 block polygon point is invalid")
        x, y = coordinates
        if isinstance(x, bool) or not isinstance(x, int):
            raise PaddleOcrV5ExecutionError("PP-OCRv5 block polygon x is invalid")
        if isinstance(y, bool) or not isinstance(y, int):
            raise PaddleOcrV5ExecutionError("PP-OCRv5 block polygon y is invalid")
        points.append((x, y))
    if len(points) != 4:
        raise PaddleOcrV5ExecutionError("PP-OCRv5 block polygon must contain four points")
    return tuple(points)


def _validate_model_entry(
    *,
    root: Path,
    entry: Mapping[object, object],
    expected_name: str,
    expected_relative_path: str,
) -> tuple[Path, str]:
    _require_exact(entry, "model_name", expected_name)
    _require_exact(entry, "relative_path", expected_relative_path)
    expected_hash = entry.get("tree_sha256")
    if not isinstance(expected_hash, str) or not _SHA256_RE.fullmatch(expected_hash):
        raise PaddleOcrV5ModelAssetsValidationError("model tree_sha256 is invalid")
    model_dir = (root / expected_relative_path).resolve()
    try:
        model_dir.relative_to(root)
    except ValueError as exc:
        raise PaddleOcrV5ModelAssetsValidationError("model directory escapes model root") from exc
    observed_hash = _sha256_directory_tree(model_dir)
    if observed_hash != expected_hash:
        raise PaddleOcrV5ModelAssetsValidationError("model directory hash does not match manifest")
    return model_dir, observed_hash


def _sha256_directory_tree(path: Path) -> str:
    if not path.is_dir():
        raise PaddleOcrV5ModelAssetsMissingError("required PP-OCRv5 model directory is missing")
    digest = hashlib.sha256()
    files = sorted((item for item in path.rglob("*") if item.is_file()), key=lambda p: p.as_posix())
    if not files:
        raise PaddleOcrV5ModelAssetsMissingError("required PP-OCRv5 model directory is empty")
    for item in files:
        if item.is_symlink():
            raise PaddleOcrV5ModelAssetsValidationError("model assets must not contain symlinks")
        relative = item.relative_to(path).as_posix()
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        with item.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
        digest.update(b"\0")
    return digest.hexdigest()


def _require_mapping(payload: Mapping[object, object], field: str) -> Mapping[object, object]:
    value = payload.get(field)
    if not isinstance(value, dict):
        raise PaddleOcrV5ModelAssetsValidationError(f"model manifest {field} is invalid")
    return MappingProxyType(cast("dict[object, object]", value))


def _require_exact(payload: Mapping[object, object], field: str, expected: object) -> None:
    value = payload.get(field)
    if value != expected or type(value) is not type(expected):
        raise PaddleOcrV5ModelAssetsValidationError(f"model manifest {field} is invalid")


def _atomic_write_json(path: Path, payload: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    tmp_path.replace(path)


def _sha256_json(value: object) -> str:
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


__all__ = [
    "PADDLEOCR_V5_DETECTION_MODEL",
    "PADDLEOCR_V5_DISTRIBUTION",
    "PADDLEOCR_V5_ENGINE_DISTRIBUTION",
    "PADDLEOCR_V5_ENGINE_REQUIRED_VERSION",
    "PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256",
    "PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256",
    "PADDLEOCR_V5_MODEL_MANIFEST_FILENAME",
    "PADDLEOCR_V5_MODEL_ROOT_ENV",
    "PADDLEOCR_V5_PROFILE",
    "PADDLEOCR_V5_RECOGNITION_MODEL",
    "PADDLEOCR_V5_REQUIRED_VERSION",
    "PADDLEOCR_V5_TEMP_ROOT_ENV",
    "PaddleOcrV5Adapter",
    "PaddleOcrV5Block",
    "PaddleOcrV5DependencyMissingError",
    "PaddleOcrV5ExecutionError",
    "PaddleOcrV5InvocationResult",
    "PaddleOcrV5ModelAssets",
    "PaddleOcrV5ModelAssetsMissingError",
    "PaddleOcrV5ModelAssetsValidationError",
    "PaddleOcrV5TimeoutError",
    "build_paddleocr_v5_model_manifest_v1",
    "probe_paddleocr_v5_dependency_v1",
    "resolve_paddleocr_v5_model_root_v1",
    "resolve_paddleocr_v5_temp_root_v1",
    "validate_paddleocr_v5_model_assets_v1",
    "write_paddleocr_v5_model_manifest_v1",
]
