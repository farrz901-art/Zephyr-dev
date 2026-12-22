from __future__ import annotations

import hashlib
import json
import math
import os
import re
import shutil
import stat
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path, PurePosixPath
from typing import IO, Final, cast

import uns_stream
from uns_stream import paddleocr_candidate as paddleocr_candidate_module
from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    PADDLEOCR_V5_DETECTION_MODEL,
    PADDLEOCR_V5_ENGINE_REQUIRED_VERSION,
    PADDLEOCR_V5_PROFILE,
    PADDLEOCR_V5_RECOGNITION_MODEL,
    PADDLEOCR_V5_REQUIRED_VERSION,
    PaddleOcrV5ModelAssetsMissingError,
    PaddleOcrV5ModelAssetsValidationError,
    validate_paddleocr_v5_model_assets_v1,
)
from zephyr_ingest._internal import p5_paddleocr_candidate as p5_paddleocr_module
from zephyr_ingest._internal import p5_provider_gate as p5_provider_gate_module
from zephyr_ingest._internal.p5_paddleocr_candidate import (
    P5_PADDLEOCR_PROVIDER_ID,
    P5PaddleOcrRequest,
    enabled_p5_paddleocr_gate_config_v1,
    run_p5_paddleocr_candidate_v1,
    validate_p5_paddleocr_result_binding_v1,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateExecutionError,
    P5ProviderGateResult,
    P5ProviderGateTimeoutError,
    P5ProviderGateValidationError,
    to_json_safe_p5_provider_payload_v1,
)
from zephyr_ingest.testing import (
    kernel_p_phase6_cord_v2_parquet_adapter as cord_adapter_module,
)
from zephyr_ingest.testing import (
    kernel_p_phase6_ocr_corpus_authority as ocr_corpus_authority_module,
)
from zephyr_ingest.testing import p5_ocr_benchmark as ocr_metric_module
from zephyr_ingest.testing.kernel_p_phase6_cord_v2_parquet_adapter import (
    P6_Q01_ADAPTER01_WORKER_PATH,
    acquire_cord_adapter_runtime_read_lease_v1,
    inspect_cord_adapter_python_home_closure_v1,
    inspect_cord_adapter_runtime_bundle_closure_v1,
    load_cord_adapter_runtime_profile_v1,
    run_cord_v2_parquet_adapter_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    validate_ocr_selection_manifest_payload_v1,
)
from zephyr_ingest.testing.p5_ocr_benchmark import compute_ocr_text_metrics_v1

P6_Q01_PROVIDER01_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-PROVIDER01"
P6_Q01_PROVIDER01_REPORT_SCHEMA: Final[str] = "kernel_p_phase6_q01_provider_observed_baseline_v3"
P6_Q01_PROVIDER01_COMPARISON_SCHEMA: Final[str] = (
    "kernel_p_phase6_q01_provider_reproduction_comparison_v1"
)
P6_Q01_PROVIDER01_MATERIALIZER_REQUEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_q01_provider_materialize_request_v1"
)
P6_Q01_PROVIDER01_MATERIALIZER_RESULT_SCHEMA: Final[str] = (
    "kernel_p_phase6_q01_provider_materialize_result_v1"
)
P6_Q01_PROVIDER01_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_Q01_PROVIDER01_MATERIALIZER_PATH: Final[Path] = (
    P6_Q01_PROVIDER01_REPOSITORY_ROOT
    / "tools"
    / "_kernel_p_phase6_cord_v2_provider_materializer.py"
)
P6_Q01_PROVIDER01_MATERIALIZER_SHA256: Final[str] = (
    "ab869b6a6b549c856354168f4d56fe11460920820a7ef5035134c9bb78c853be"
)
P6_Q01_PROVIDER01_DATASET_ID: Final[str] = "cord-v2"
P6_Q01_PROVIDER01_DATASET_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
P6_Q01_PROVIDER01_DEFAULT_REPETITIONS: Final[int] = 3

_MAX_REPORT_BYTES: Final[int] = 8 * 1024 * 1024
_MAX_COMPARISON_BYTES: Final[int] = 16 * 1024 * 1024
_MAX_MATERIALIZER_REQUEST_BYTES: Final[int] = 64_000
_MAX_MATERIALIZER_OUTPUT_BYTES: Final[int] = 64_000
_MAX_MATERIALIZER_STDERR_BYTES: Final[int] = 4_096
_MATERIALIZER_TIMEOUT_SECONDS: Final[int] = 180
_MAX_CASES_PER_ROLE: Final[int] = 4
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_CASE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^cord-v2-[0-9a-f]{24}$")
_ABSOLUTE_PATH_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:[A-Za-z]:\\\\|\\\\\\\\|/(?:home|Users|var|tmp)/)"
)
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "complete_mandatory_ocr_slice_authority_not_claimed",
    "cross_run_provider_determinism_not_claimed",
    "cord_test_holdout_evaluated_not_claimed",
    "external_supervisor_attestation_not_claimed",
    "historical_runtime_attestation_not_claimed",
    "latency_authority_not_claimed",
    "mineru_comparison_not_claimed",
    "ocr_provider_promotion_not_claimed",
    "ocr_provider_quality_not_claimed",
    "phase6_complete_not_claimed",
    "production_readiness_not_claimed",
    "provider_thresholds_frozen_not_claimed",
)
_EXPECTED_COMPARISON_NONCLAIMS: Final[tuple[str, ...]] = (
    "comparison_not_historical_runtime_attestation",
    "cross_run_observation_equality_not_required",
    "external_supervisor_attestation_not_claimed",
    "ocr_provider_quality_not_claimed",
    "phase6_complete_not_claimed",
    "production_readiness_not_claimed",
)


class P6Q01ProviderBaselineValidationError(ValueError):
    """Raised when provider baseline control or evidence data is invalid."""


class P6Q01ProviderBaselineExecutionError(RuntimeError):
    """Raised when the locked materializer cannot execute."""


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=True,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_file(path: Path, *, maximum: int | None = None) -> str:
    digest = hashlib.sha256()
    total = 0
    try:
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                total += len(chunk)
                if maximum is not None and total > maximum:
                    raise P6Q01ProviderBaselineValidationError("source file exceeds its byte limit")
                digest.update(chunk)
    except OSError as exc:
        raise P6Q01ProviderBaselineValidationError("source file cannot be read") from exc
    return digest.hexdigest()


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise P6Q01ProviderBaselineValidationError(f"{label} keys drifted")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or value == "" or "\x00" in value:
        raise P6Q01ProviderBaselineValidationError(f"{label} is invalid")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise P6Q01ProviderBaselineValidationError(f"{label} is invalid")
    return text


def _integer(value: object, *, label: str, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise P6Q01ProviderBaselineValidationError(f"{label} is invalid")
    return value


def _float(value: object, *, label: str, minimum: float = 0.0) -> float:
    if type(value) is not float or not math.isfinite(value) or value < minimum:
        raise P6Q01ProviderBaselineValidationError(f"{label} is invalid")
    return value


def _plain_object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise P6Q01ProviderBaselineValidationError(f"{label} must be a plain object")
    return cast("dict[str, object]", value)


def _plain_list(value: object, *, label: str, maximum: int) -> list[object]:
    if type(value) is not list or len(cast("list[object]", value)) > maximum:
        raise P6Q01ProviderBaselineValidationError(f"{label} must be a bounded plain array")
    return cast("list[object]", value)


def _regular_directory(path: Path, *, label: str) -> Path:
    try:
        resolved = path.resolve(strict=True)
        path_stat = path.lstat()
    except OSError as exc:
        raise P6Q01ProviderBaselineValidationError(f"{label} cannot be resolved") from exc
    if (
        path.is_symlink()
        or path.is_junction()
        or not stat.S_ISDIR(path_stat.st_mode)
        or _path_has_link_component(resolved)
    ):
        raise P6Q01ProviderBaselineValidationError(f"{label} is invalid")
    return resolved


def _path_has_link_component(path: Path) -> bool:
    current = path
    while True:
        if current.is_symlink() or current.is_junction():
            return True
        parent = current.parent
        if parent == current:
            return False
        current = parent


def _reject_duplicate_json_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise P6Q01ProviderBaselineValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _stable_open_file_identity(before: os.stat_result, after: os.stat_result) -> bool:
    return (
        os.path.samestat(before, after)
        and before.st_mode == after.st_mode
        and before.st_nlink == after.st_nlink
        and before.st_size == after.st_size
        and before.st_mtime_ns == after.st_mtime_ns
        and before.st_ctime_ns == after.st_ctime_ns
    )


def _same_path_file_identity(opened: os.stat_result, observed: os.stat_result) -> bool:
    return (
        os.path.samestat(opened, observed)
        and opened.st_mode == observed.st_mode
        and opened.st_nlink == observed.st_nlink
        and opened.st_size == observed.st_size
    )


def _bounded_evidence_file_opener(path: str, flags: int) -> int:
    for flag_name in (
        "O_BINARY",
        "O_CLOEXEC",
        "O_NOINHERIT",
        "O_NOCTTY",
        "O_NOFOLLOW",
        "O_NONBLOCK",
    ):
        flag = getattr(os, flag_name, None)
        if type(flag) is int:
            flags |= flag
    return os.open(path, flags)


def _load_bounded_regular_json_object(
    path: Path,
    *,
    maximum: int,
    label: str,
) -> dict[str, object]:
    if ".." in path.parts:
        raise P6Q01ProviderBaselineValidationError(f"{label} path boundary is invalid")
    try:
        unresolved = path.absolute()
    except OSError as exc:
        raise P6Q01ProviderBaselineValidationError(f"{label} file is unavailable") from exc
    if _path_has_link_component(unresolved):
        raise P6Q01ProviderBaselineValidationError(f"{label} path traverses a link")
    try:
        path_stat_before = unresolved.lstat()
        if not stat.S_ISREG(path_stat_before.st_mode) or path_stat_before.st_nlink != 1:
            raise P6Q01ProviderBaselineValidationError(
                f"{label} must be a bounded single-link regular file"
            )
        if path_stat_before.st_size > maximum:
            raise P6Q01ProviderBaselineValidationError(f"{label} file exceeds its byte limit")
        resolved_before = unresolved.resolve(strict=True)
        with open(unresolved, "rb", opener=_bounded_evidence_file_opener) as stream:
            opened_stat_before = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened_stat_before.st_mode) or opened_stat_before.st_nlink != 1:
                raise P6Q01ProviderBaselineValidationError(
                    f"{label} must be a bounded single-link regular file"
                )
            if opened_stat_before.st_size > maximum:
                raise P6Q01ProviderBaselineValidationError(f"{label} file exceeds its byte limit")
            encoded = stream.read(maximum + 1)
            opened_stat_after = os.fstat(stream.fileno())
        path_stat_after = unresolved.lstat()
        resolved_after = unresolved.resolve(strict=True)
    except OSError as exc:
        raise P6Q01ProviderBaselineValidationError(f"{label} file is unreadable") from exc
    if (
        _path_has_link_component(unresolved)
        or not stat.S_ISREG(path_stat_before.st_mode)
        or path_stat_before.st_nlink != 1
        or not stat.S_ISREG(path_stat_after.st_mode)
        or path_stat_after.st_nlink != 1
        or not _stable_open_file_identity(opened_stat_before, opened_stat_after)
        or not _same_path_file_identity(opened_stat_before, path_stat_before)
        or not _same_path_file_identity(opened_stat_after, path_stat_after)
        or resolved_before != resolved_after
    ):
        raise P6Q01ProviderBaselineValidationError(f"{label} path identity drifted while read")
    if not encoded or len(encoded) > maximum:
        raise P6Q01ProviderBaselineValidationError(f"{label} file exceeds its byte limit")
    try:
        decoded: object = json.loads(
            encoded.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_json_keys,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise P6Q01ProviderBaselineValidationError(f"{label} file is unreadable") from exc
    return _plain_object(decoded, label=f"persisted {label}")


def _safe_relative_ref(value: object, *, label: str) -> str:
    raw = _string(value, label=label)
    pure = PurePosixPath(raw)
    if (
        "\\" in raw
        or ":" in raw
        or pure.is_absolute()
        or any(part in {"", ".", ".."} for part in pure.parts)
        or pure.as_posix() != raw
    ):
        raise P6Q01ProviderBaselineValidationError(f"{label} is invalid")
    return raw


def _selected_cases(
    adapter_manifest: Mapping[str, object],
) -> tuple[dict[str, object], ...]:
    raw_manifests = _plain_list(
        adapter_manifest.get("selection_manifests"),
        label="adapter selection_manifests",
        maximum=2,
    )
    if len(raw_manifests) != 2:
        raise P6Q01ProviderBaselineValidationError(
            "provider baseline requires calibration and candidate selections"
        )
    selected: list[dict[str, object]] = []
    observed_roles: set[str] = set()
    for raw_manifest in raw_manifests:
        manifest = validate_ocr_selection_manifest_payload_v1(raw_manifest)
        role = _string(manifest["evaluation_role"], label="selection evaluation_role")
        source_split = _string(manifest["source_split"], label="selection source_split")
        expected_split = {"calibration": "train", "candidate": "validation"}.get(role)
        if expected_split is None or source_split != expected_split:
            raise P6Q01ProviderBaselineValidationError(
                "provider baseline selection attempted holdout or mismatched split access"
            )
        observed_roles.add(role)
        for raw_case in _plain_list(
            manifest["cases"],
            label=f"{role} selection cases",
            maximum=_MAX_CASES_PER_ROLE,
        ):
            case = _plain_object(raw_case, label=f"{role} selection case")
            if (
                case.get("dataset_id") != P6_Q01_PROVIDER01_DATASET_ID
                or case.get("revision_or_release") != P6_Q01_PROVIDER01_DATASET_REVISION
                or case.get("evaluation_role") != role
                or case.get("source_split") != source_split
                or case.get("slice_ids") != ["receipt"]
            ):
                raise P6Q01ProviderBaselineValidationError(
                    "provider baseline case exceeds the accepted CORD receipt authority"
                )
            case_id = _string(case.get("case_id"), label="selected case_id")
            if _CASE_ID_RE.fullmatch(case_id) is None:
                raise P6Q01ProviderBaselineValidationError("selected case_id is invalid")
            selected.append(
                {
                    "case_id": case_id,
                    "evaluation_role": role,
                    "ground_truth_sha256": _sha256(
                        case.get("ground_truth_sha256"),
                        label="selected ground_truth_sha256",
                    ),
                    "input_sha256": _sha256(
                        case.get("input_sha256"),
                        label="selected input_sha256",
                    ),
                    "slice_ids": ["receipt"],
                    "source_case_ref": _safe_relative_ref(
                        case.get("source_case_ref"),
                        label="selected source_case_ref",
                    ),
                    "source_split": source_split,
                }
            )
    if observed_roles != {"calibration", "candidate"}:
        raise P6Q01ProviderBaselineValidationError(
            "provider baseline selection roles are incomplete"
        )
    selected.sort(key=lambda item: cast("str", item["case_id"]))
    case_ids = tuple(cast("str", item["case_id"]) for item in selected)
    if len(case_ids) != len(set(case_ids)):
        raise P6Q01ProviderBaselineValidationError("provider baseline cases are duplicated")
    return tuple(selected)


def _selected_files(
    adapter_manifest: Mapping[str, object],
    *,
    cases: Sequence[Mapping[str, object]],
) -> tuple[dict[str, object], ...]:
    required_paths = {
        cast("str", case["source_case_ref"]).split("#row=", maxsplit=1)[0] for case in cases
    }
    observations = _plain_list(
        adapter_manifest.get("file_observations"),
        label="adapter file_observations",
        maximum=5,
    )
    selected: list[dict[str, object]] = []
    for raw in observations:
        item = _plain_object(raw, label="adapter file observation")
        relative_path = _safe_relative_ref(item.get("path"), label="adapter file path")
        if relative_path not in required_paths:
            continue
        source_split = _string(item.get("source_split"), label="adapter file source_split")
        if source_split not in {"train", "validation"}:
            raise P6Q01ProviderBaselineValidationError(
                "provider baseline file inventory contains holdout data"
            )
        selected.append(
            {
                "path": relative_path,
                "sha256": _sha256(item.get("sha256"), label="adapter file sha256"),
                "size_bytes": _integer(
                    item.get("size_bytes"),
                    label="adapter file size_bytes",
                    minimum=1,
                    maximum=1_000_000_000,
                ),
                "source_split": source_split,
            }
        )
    selected.sort(key=lambda item: cast("str", item["path"]))
    if {cast("str", item["path"]) for item in selected} != required_paths:
        raise P6Q01ProviderBaselineValidationError("provider baseline file inventory is incomplete")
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
                raise P6Q01ProviderBaselineExecutionError(f"{label} exceeded its byte limit")
            chunks.append(chunk)
    finally:
        stream.close()
    return b"".join(chunks)


def _materializer_environment(work_root: Path, *, runtime_python: Path) -> dict[str, str]:
    result = {
        "HF_HUB_OFFLINE": "1",
        "PATH": str(runtime_python.parent),
        "PYTHONHASHSEED": "0",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONNOUSERSITE": "1",
        "PYTHONUTF8": "1",
        "TEMP": str(work_root),
        "TMP": str(work_root),
        "TRANSFORMERS_OFFLINE": "1",
        "ZEPHYR_NETWORK_POLICY": "python_audit_and_fixed_local_volume_only_v2",
    }
    for name in ("COMSPEC", "PATHEXT", "SYSTEMDRIVE", "SYSTEMROOT", "WINDIR"):
        value = os.environ.get(name)
        if value is not None:
            result[name] = value
    return result


def _invoke_materializer(
    *,
    runtime_python: Path,
    work_root: Path,
    request: Mapping[str, object],
) -> bytes:
    encoded = _canonical_json_bytes(request)
    if len(encoded) > _MAX_MATERIALIZER_REQUEST_BYTES:
        raise P6Q01ProviderBaselineValidationError("materializer request exceeds its limit")
    try:
        process = subprocess.Popen(
            (
                str(runtime_python),
                "-I",
                "-S",
                "-B",
                str(P6_Q01_PROVIDER01_MATERIALIZER_PATH),
            ),
            cwd=P6_Q01_PROVIDER01_REPOSITORY_ROOT,
            env=_materializer_environment(work_root, runtime_python=runtime_python),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except OSError as exc:
        raise P6Q01ProviderBaselineExecutionError(
            "CORD provider materializer is unavailable"
        ) from exc
    if process.stdin is None or process.stdout is None or process.stderr is None:
        with suppress(OSError):
            process.kill()
        process.wait()
        raise P6Q01ProviderBaselineExecutionError(
            "CORD provider materializer pipes are unavailable"
        )
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="q01-provider") as executor:
        stdout_future = executor.submit(
            _read_stream_bounded,
            process.stdout,
            maximum=_MAX_MATERIALIZER_OUTPUT_BYTES,
            label="materializer stdout",
            process=process,
        )
        stderr_future = executor.submit(
            _read_stream_bounded,
            process.stderr,
            maximum=_MAX_MATERIALIZER_STDERR_BYTES,
            label="materializer stderr",
            process=process,
        )
        try:
            process.stdin.write(encoded)
            process.stdin.close()
            returncode = process.wait(timeout=_MATERIALIZER_TIMEOUT_SECONDS)
        except (OSError, subprocess.TimeoutExpired) as exc:
            with suppress(OSError):
                process.kill()
            process.wait()
            raise P6Q01ProviderBaselineExecutionError(
                "CORD provider materializer failed or timed out"
            ) from exc
        stdout = stdout_future.result()
        stderr = stderr_future.result()
    if returncode != 0 or stderr:
        prefix = b"cord_v2_provider_materializer_rejected:"
        diagnostic_lines = tuple(line.strip() for line in stderr.splitlines())
        own_diagnostics = tuple(line for line in diagnostic_lines if line.startswith(prefix))
        if len(own_diagnostics) == 1:
            reason = own_diagnostics[0].removeprefix(prefix).decode("ascii", errors="strict")
            if not reason or len(reason) > 160 or not reason.isascii():
                raise P6Q01ProviderBaselineExecutionError(
                    "CORD provider materializer returned invalid diagnostics"
                )
            raise P6Q01ProviderBaselineExecutionError(
                f"CORD provider materializer rejected the source: {reason}"
            )
        if b"cord_v2_adapter_runtime_rejected" in diagnostic_lines:
            raise P6Q01ProviderBaselineExecutionError(
                "CORD provider materializer rejected the source: adapter_runtime_bootstrap"
            )
        exception_categories = (
            (b"ModuleNotFoundError", "module_import"),
            (b"AttributeError", "attribute"),
            (b"PermissionError", "permission"),
            (b"FileNotFoundError", "file_not_found"),
            (b"UnicodeError", "unicode"),
            (b"Traceback", "unclassified_traceback"),
        )
        for marker, category in exception_categories:
            if marker in stderr:
                raise P6Q01ProviderBaselineExecutionError(
                    f"CORD provider materializer rejected the source: {category}"
                )
        raise P6Q01ProviderBaselineExecutionError("CORD provider materializer rejected the source")
    return stdout


def _decode_materializer_result(
    raw: bytes,
    *,
    cases: Sequence[Mapping[str, object]],
) -> tuple[dict[str, object], ...]:
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise P6Q01ProviderBaselineExecutionError(
            "CORD provider materializer returned invalid JSON"
        ) from exc
    payload = _plain_object(value, label="materializer result")
    _exact_keys(
        payload,
        frozenset(
            {
                "case_count",
                "cases",
                "dataset_id",
                "gate_id",
                "network_accessed",
                "profile_id",
                "revision_or_release",
                "schema_version",
                "test_holdout_accessed",
            }
        ),
        label="materializer result",
    )
    if (
        payload["schema_version"] != P6_Q01_PROVIDER01_MATERIALIZER_RESULT_SCHEMA
        or payload["gate_id"] != P6_Q01_PROVIDER01_GATE_ID
        or payload["dataset_id"] != P6_Q01_PROVIDER01_DATASET_ID
        or payload["revision_or_release"] != P6_Q01_PROVIDER01_DATASET_REVISION
        or payload["network_accessed"] is not False
        or payload["test_holdout_accessed"] is not False
        or payload["case_count"] != len(cases)
    ):
        raise P6Q01ProviderBaselineExecutionError("materializer result identity drifted")
    raw_cases = _plain_list(payload["cases"], label="materializer cases", maximum=8)
    expected = {cast("str", item["case_id"]): item for item in cases}
    observations: list[dict[str, object]] = []
    for raw_case in raw_cases:
        item = _plain_object(raw_case, label="materializer case")
        _exact_keys(
            item,
            frozenset(
                {
                    "case_id",
                    "ground_truth_ref",
                    "ground_truth_sha256",
                    "ground_truth_size_bytes",
                    "input_ref",
                    "input_sha256",
                    "input_size_bytes",
                    "source_case_ref",
                    "source_split",
                }
            ),
            label="materializer case",
        )
        case_id = _string(item["case_id"], label="materializer case_id")
        selected = expected.get(case_id)
        if selected is None:
            raise P6Q01ProviderBaselineExecutionError("materializer returned an unknown case")
        for field in (
            "ground_truth_sha256",
            "input_sha256",
            "source_case_ref",
            "source_split",
        ):
            if item[field] != selected[field]:
                raise P6Q01ProviderBaselineExecutionError(f"materializer case {field} drifted")
        observations.append(
            {
                **item,
                "ground_truth_ref": _safe_relative_ref(
                    item["ground_truth_ref"],
                    label="materializer ground_truth_ref",
                ),
                "input_ref": _safe_relative_ref(
                    item["input_ref"],
                    label="materializer input_ref",
                ),
            }
        )
    observations.sort(key=lambda item: cast("str", item["case_id"]))
    if tuple(item["case_id"] for item in observations) != tuple(sorted(expected)):
        raise P6Q01ProviderBaselineExecutionError("materializer case set drifted")
    return tuple(observations)


def _materialize_selected_cases(
    *,
    adapter_manifest: Mapping[str, object],
    cases: Sequence[Mapping[str, object]],
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    output_root: Path,
) -> tuple[dict[str, object], ...]:
    profile = load_cord_adapter_runtime_profile_v1()
    if (
        _sha256_file(P6_Q01_PROVIDER01_MATERIALIZER_PATH, maximum=1_000_000)
        != P6_Q01_PROVIDER01_MATERIALIZER_SHA256
    ):
        raise P6Q01ProviderBaselineValidationError("provider materializer source drifted")
    runtime_python = external_runtime_root.joinpath(
        *PurePosixPath(profile.runtime_python_relative_path).parts
    ).resolve(strict=True)
    runtime_bundle = runtime_python.parent.parent
    python_home = external_runtime_root.joinpath(
        *PurePosixPath(profile.python_home_relative_path).parts
    )
    files = _selected_files(adapter_manifest, cases=cases)
    request: dict[str, object] = {
        "cases": [
            {
                "case_id": item["case_id"],
                "ground_truth_sha256": item["ground_truth_sha256"],
                "input_sha256": item["input_sha256"],
                "source_case_ref": item["source_case_ref"],
                "source_split": item["source_split"],
            }
            for item in cases
        ],
        "corpus_root": str(corpus_root),
        "dataset_id": P6_Q01_PROVIDER01_DATASET_ID,
        "files": list(files),
        "gate_id": P6_Q01_PROVIDER01_GATE_ID,
        "output_root": str(output_root),
        "profile_id": profile.profile_id,
        "revision_or_release": P6_Q01_PROVIDER01_DATASET_REVISION,
        "schema_version": P6_Q01_PROVIDER01_MATERIALIZER_REQUEST_SCHEMA,
        "work_root": str(work_root),
    }
    raw = b""
    with acquire_cord_adapter_runtime_read_lease_v1(
        runtime_python=runtime_python,
        worker_path=P6_Q01_ADAPTER01_WORKER_PATH,
        expected_file_count=profile.runtime_bundle_file_count,
        expected_closure_sha256=profile.runtime_bundle_sha256,
    ) as adapter_lease:
        with acquire_cord_adapter_runtime_read_lease_v1(
            runtime_python=runtime_python,
            worker_path=P6_Q01_PROVIDER01_MATERIALIZER_PATH,
            expected_file_count=profile.runtime_bundle_file_count,
            expected_closure_sha256=profile.runtime_bundle_sha256,
        ) as materializer_lease:
            if inspect_cord_adapter_runtime_bundle_closure_v1(runtime_bundle) != (
                profile.runtime_bundle_file_count,
                profile.runtime_bundle_sha256,
            ) or inspect_cord_adapter_python_home_closure_v1(python_home) != (
                profile.python_home_file_count,
                profile.python_home_sha256,
            ):
                raise P6Q01ProviderBaselineValidationError(
                    "provider materializer runtime closure drifted"
                )
            raw = _invoke_materializer(
                runtime_python=runtime_python,
                work_root=work_root,
                request=request,
            )
            materializer_lease.assert_unchanged()
        adapter_lease.assert_unchanged()
    return _decode_materializer_result(raw, cases=cases)


def _read_private_file(
    root: Path,
    relative_ref: object,
    *,
    expected_sha256: object,
    expected_size: object,
    maximum: int,
    label: str,
) -> bytes:
    relative = _safe_relative_ref(relative_ref, label=f"{label} ref")
    path = root.joinpath(*PurePosixPath(relative).parts)
    try:
        resolved = path.resolve(strict=True)
        path_stat = path.lstat()
    except OSError as exc:
        raise P6Q01ProviderBaselineExecutionError(f"{label} is unavailable") from exc
    if (
        not resolved.is_relative_to(root)
        or path.is_symlink()
        or path.is_junction()
        or not stat.S_ISREG(path_stat.st_mode)
        or path_stat.st_nlink != 1
    ):
        raise P6Q01ProviderBaselineExecutionError(f"{label} boundary is invalid")
    size = _integer(expected_size, label=f"{label} size", minimum=1, maximum=maximum)
    try:
        data = resolved.read_bytes()
    except OSError as exc:
        raise P6Q01ProviderBaselineExecutionError(f"{label} cannot be read") from exc
    if len(data) != size or _sha256_bytes(data) != _sha256(
        expected_sha256,
        label=f"{label} sha256",
    ):
        raise P6Q01ProviderBaselineExecutionError(f"{label} content drifted")
    return data


def _prediction_text(
    result: P5ProviderGateResult, request: P5PaddleOcrRequest
) -> tuple[
    str,
    dict[str, object],
    dict[str, object],
]:
    try:
        validate_p5_paddleocr_result_binding_v1(request=request, result=result)
        candidate = to_json_safe_p5_provider_payload_v1(result.candidate_payload)
        evidence = to_json_safe_p5_provider_payload_v1(result.evidence_payload)
    except P5ProviderGateValidationError as exc:
        raise P6Q01ProviderBaselineExecutionError(
            "PP-OCRv5 result failed its accepted binding"
        ) from exc
    blocks = _plain_list(candidate.get("blocks"), label="PP-OCRv5 blocks", maximum=20_000)
    text_parts: list[str] = []
    for raw_block in blocks:
        block = _plain_object(raw_block, label="PP-OCRv5 block")
        text = block.get("text")
        if type(text) is not str or "\x00" in text or len(text) > 1_000_000:
            raise P6Q01ProviderBaselineValidationError("PP-OCRv5 block text is invalid")
        text_parts.append(text)
    return "\n".join(text_parts), candidate, evidence


def _validated_provider_identity(model_root: Path) -> dict[str, object]:
    try:
        assets = validate_paddleocr_v5_model_assets_v1(model_root)
    except (PaddleOcrV5ModelAssetsMissingError, PaddleOcrV5ModelAssetsValidationError) as exc:
        raise P6Q01ProviderBaselineValidationError(
            "approved PP-OCRv5 model assets are invalid"
        ) from exc
    if (
        assets.detection_tree_sha256 != PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256
        or assets.recognition_tree_sha256 != PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256
    ):
        raise P6Q01ProviderBaselineValidationError("approved PP-OCRv5 model identity drifted")
    return {
        "detection_model": PADDLEOCR_V5_DETECTION_MODEL,
        "detection_tree_sha256": assets.detection_tree_sha256,
        "model_manifest_sha256": assets.manifest_sha256,
        "paddleocr_version": PADDLEOCR_V5_REQUIRED_VERSION,
        "paddlepaddle_version": PADDLEOCR_V5_ENGINE_REQUIRED_VERSION,
        "provider_id": P5_PADDLEOCR_PROVIDER_ID,
        "provider_profile": PADDLEOCR_V5_PROFILE,
        "recognition_model": PADDLEOCR_V5_RECOGNITION_MODEL,
        "recognition_tree_sha256": assets.recognition_tree_sha256,
    }


def _assert_provider_identity_unchanged(
    model_root: Path,
    *,
    expected: Mapping[str, object],
) -> None:
    if _validated_provider_identity(model_root) != expected:
        raise P6Q01ProviderBaselineValidationError(
            "approved PP-OCRv5 model closure changed during provider execution"
        )


def _run_observations(
    *,
    cases: Sequence[Mapping[str, object]],
    materialized: Sequence[Mapping[str, object]],
    private_root: Path,
    model_root: Path,
    temp_root: Path,
    repetitions: int,
    timeout_ms: int,
) -> tuple[list[dict[str, object]], dict[str, object]]:
    by_id = {cast("str", item["case_id"]): item for item in materialized}
    provider_identity = _validated_provider_identity(model_root)
    config = enabled_p5_paddleocr_gate_config_v1(
        model_root=model_root,
        temp_root=temp_root,
        timeout_ms=timeout_ms,
    )
    case_reports: list[dict[str, object]] = []
    for case in cases:
        case_id = cast("str", case["case_id"])
        private = by_id.get(case_id)
        if private is None:
            raise P6Q01ProviderBaselineExecutionError("materialized case is missing")
        image_bytes = _read_private_file(
            private_root,
            private["input_ref"],
            expected_sha256=case["input_sha256"],
            expected_size=private["input_size_bytes"],
            maximum=64 * 1024 * 1024,
            label=f"{case_id} input",
        )
        truth_bytes = _read_private_file(
            private_root,
            private["ground_truth_ref"],
            expected_sha256=case["ground_truth_sha256"],
            expected_size=private["ground_truth_size_bytes"],
            maximum=4 * 1024 * 1024,
            label=f"{case_id} ground truth",
        )
        try:
            truth = truth_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise P6Q01ProviderBaselineExecutionError(
                "materialized ground truth is not UTF-8"
            ) from exc
        suffix = case_id.removeprefix("cord-v2-")
        repeat_reports: list[dict[str, object]] = []
        for repeat_index in range(repetitions):
            request = P5PaddleOcrRequest(
                request_id=f"req-q01-{suffix}-{repeat_index}",
                image_bytes=image_bytes,
                source_ref=f"source:q01-{suffix}",
                artifact_ref=f"artifact:q01-{suffix}",
                task_ref=f"task:q01-{suffix}",
                page_index=0,
            )
            _assert_provider_identity_unchanged(model_root, expected=provider_identity)
            repeat_report: dict[str, object]
            try:
                try:
                    result = run_p5_paddleocr_candidate_v1(config=config, request=request)
                    prediction, candidate, evidence = _prediction_text(result, request)
                    metrics = compute_ocr_text_metrics_v1(truth, prediction)
                    status = "empty" if prediction == "" else "processed"
                    models = _plain_object(evidence.get("models"), label="provider models")
                    observed_identity = {
                        "detection_model": models.get("detection"),
                        "detection_tree_sha256": models.get("detection_tree_sha256"),
                        "model_manifest_sha256": models.get("model_manifest_sha256"),
                        "paddleocr_version": evidence.get("paddleocr_version"),
                        "paddlepaddle_version": evidence.get("paddlepaddle_version"),
                        "provider_id": evidence.get("provider_id"),
                        "provider_profile": evidence.get("provider_profile"),
                        "recognition_model": models.get("recognition"),
                        "recognition_tree_sha256": models.get("recognition_tree_sha256"),
                    }
                    if provider_identity != observed_identity:
                        raise P6Q01ProviderBaselineExecutionError(
                            "PP-OCRv5 provider identity drifted across cases"
                        )
                    repeat_report = {
                        "block_count": len(
                            _plain_list(
                                candidate["blocks"],
                                label="candidate blocks",
                                maximum=20_000,
                            )
                        ),
                        "metrics": metrics,
                        "prediction_text_sha256": _sha256_bytes(prediction.encode()),
                        "raw_output_sha256": _sha256(
                            evidence.get("raw_output_sha256"),
                            label="provider raw_output_sha256",
                        ),
                        "repeat_index": repeat_index,
                        "status": status,
                    }
                except P5ProviderGateTimeoutError:
                    repeat_report = {
                        "block_count": 0,
                        "metrics": None,
                        "prediction_text_sha256": None,
                        "raw_output_sha256": None,
                        "repeat_index": repeat_index,
                        "status": "timeout",
                    }
                except (P5ProviderGateExecutionError, P5ProviderGateValidationError):
                    repeat_report = {
                        "block_count": 0,
                        "metrics": None,
                        "prediction_text_sha256": None,
                        "raw_output_sha256": None,
                        "repeat_index": repeat_index,
                        "status": "failed",
                    }
            finally:
                _assert_provider_identity_unchanged(model_root, expected=provider_identity)
            repeat_report["model_closure_verified"] = True
            repeat_report["model_manifest_sha256"] = provider_identity["model_manifest_sha256"]
            repeat_reports.append(repeat_report)
        stable_payloads = {
            _canonical_json_bytes(
                {
                    "metrics": item["metrics"],
                    "prediction_text_sha256": item["prediction_text_sha256"],
                    "raw_output_sha256": item["raw_output_sha256"],
                    "status": item["status"],
                }
            )
            for item in repeat_reports
        }
        case_reports.append(
            {
                "case_id": case_id,
                "evaluation_role": case["evaluation_role"],
                "ground_truth_sha256": case["ground_truth_sha256"],
                "input_sha256": case["input_sha256"],
                "processed_output_repeat_deterministic": (
                    len(stable_payloads) == 1
                    and all(item["status"] == "processed" for item in repeat_reports)
                ),
                "repeat_outcome_stable": len(stable_payloads) == 1,
                "repeats": repeat_reports,
                "slice_ids": case["slice_ids"],
                "source_case_ref": case["source_case_ref"],
                "source_split": case["source_split"],
            }
        )
    _assert_provider_identity_unchanged(model_root, expected=provider_identity)
    return case_reports, provider_identity


def _aggregate(case_reports: Sequence[Mapping[str, object]]) -> dict[str, object]:
    all_repeats: list[dict[str, object]] = []
    evaluated_case_count = 0
    processed_case_count = 0
    for case in case_reports:
        repeats = cast("list[dict[str, object]]", case["repeats"])
        all_repeats.extend(repeats)
        statuses = {cast("str", item["status"]) for item in repeats}
        evaluated_case_count += int(bool(statuses & {"empty", "processed"}))
        processed_case_count += int("processed" in statuses)
    evaluated = [item for item in all_repeats if item["status"] in {"empty", "processed"}]
    total_chars = 0
    total_char_errors = 0
    total_words = 0
    total_word_errors = 0
    total_reference_numbers = 0
    total_prediction_numbers = 0
    total_numeric_matches = 0
    numeric_applicable = 0
    numeric_exact = 0
    for item in evaluated:
        metrics = cast("dict[str, object]", item["metrics"])
        total_chars += cast("int", metrics["reference_character_count"])
        total_char_errors += cast("int", metrics["character_error_count"])
        total_words += cast("int", metrics["reference_word_count"])
        total_word_errors += cast("int", metrics["word_error_count"])
        reference_numbers = cast("int", metrics["reference_numeric_token_count"])
        prediction_numbers = cast("int", metrics["prediction_numeric_token_count"])
        total_reference_numbers += reference_numbers
        total_prediction_numbers += prediction_numbers
        total_numeric_matches += cast("int", metrics["numeric_exact_token_match_count"])
        if reference_numbers > 0 or prediction_numbers > 0:
            numeric_applicable += 1
            numeric_exact += int(cast("bool", metrics["numeric_sequence_exact_match"]))
    numeric_denominator = max(total_reference_numbers, total_prediction_numbers)
    repeat_count = len(all_repeats)
    empty_repeat_count = sum(item["status"] == "empty" for item in all_repeats)
    failed_repeat_count = sum(item["status"] == "failed" for item in all_repeats)
    timeout_repeat_count = sum(item["status"] == "timeout" for item in all_repeats)
    return {
        "case_count": len(case_reports),
        "cer": None if total_chars == 0 else round(total_char_errors / total_chars, 12),
        "character_error_count": total_char_errors,
        "empty_output_rate": round(empty_repeat_count / repeat_count, 12),
        "empty_repeat_count": empty_repeat_count,
        "evaluated_case_count": evaluated_case_count,
        "failure_rate": round(failed_repeat_count / repeat_count, 12),
        "failed_repeat_count": failed_repeat_count,
        "numeric_exact_token_rate": (
            None
            if numeric_denominator == 0
            else round(total_numeric_matches / numeric_denominator, 12)
        ),
        "numeric_sequence_exact_case_rate": (
            None if numeric_applicable == 0 else round(numeric_exact / numeric_applicable, 12)
        ),
        "processed_case_count": processed_case_count,
        "provider_execution_success_rate": round(
            sum(item["status"] in {"empty", "processed"} for item in all_repeats) / repeat_count,
            12,
        ),
        "reference_character_count": total_chars,
        "reference_numeric_token_count": total_reference_numbers,
        "reference_word_count": total_words,
        "repeat_count": repeat_count,
        "processed_output_deterministic_case_count": sum(
            cast("bool", item["processed_output_repeat_deterministic"]) for item in case_reports
        ),
        "repeat_outcome_stable_case_count": sum(
            cast("bool", item["repeat_outcome_stable"]) for item in case_reports
        ),
        "timeout_rate": round(timeout_repeat_count / repeat_count, 12),
        "timeout_repeat_count": timeout_repeat_count,
        "wer": None if total_words == 0 else round(total_word_errors / total_words, 12),
        "word_error_count": total_word_errors,
    }


def _source_binding_payload() -> dict[str, object]:
    paddle_worker = (
        Path(uns_stream.__file__).resolve().parent / "_internal" / "paddleocr_v5_worker.py"
    )
    return {
        "adapter_control_source_sha256": _sha256_file(
            Path(cord_adapter_module.__file__),
            maximum=2_000_000,
        ),
        "adapter_worker_sha256": _sha256_file(P6_Q01_ADAPTER01_WORKER_PATH),
        "corpus_authority_source_sha256": _sha256_file(
            Path(ocr_corpus_authority_module.__file__),
            maximum=2_000_000,
        ),
        "materializer_source_sha256": _sha256_file(
            P6_Q01_PROVIDER01_MATERIALIZER_PATH,
            maximum=1_000_000,
        ),
        "metric_source_sha256": _sha256_file(
            Path(ocr_metric_module.__file__),
            maximum=2_000_000,
        ),
        "p5_provider_source_sha256": _sha256_file(
            Path(p5_paddleocr_module.__file__),
            maximum=2_000_000,
        ),
        "p5_provider_gate_source_sha256": _sha256_file(
            Path(p5_provider_gate_module.__file__),
            maximum=2_000_000,
        ),
        "paddle_adapter_source_sha256": _sha256_file(
            Path(paddleocr_candidate_module.__file__),
            maximum=2_000_000,
        ),
        "paddle_worker_source_sha256": _sha256_file(
            paddle_worker,
            maximum=1_000_000,
        ),
        "provider01_source_sha256": _sha256_file(Path(__file__), maximum=2_000_000),
    }


def run_p6_q01_provider_baseline_v1(
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    model_root: Path,
    temp_root: Path,
    calibration_limit: int = 1,
    candidate_limit: int = 1,
    repetitions: int = P6_Q01_PROVIDER01_DEFAULT_REPETITIONS,
    timeout_ms: int = 120_000,
) -> dict[str, object]:
    """Run a bounded development-only PP-OCRv5 baseline on selected CORD cases."""

    calibration_limit = _integer(
        calibration_limit,
        label="calibration_limit",
        minimum=1,
        maximum=_MAX_CASES_PER_ROLE,
    )
    candidate_limit = _integer(
        candidate_limit,
        label="candidate_limit",
        minimum=1,
        maximum=_MAX_CASES_PER_ROLE,
    )
    repetitions = _integer(repetitions, label="repetitions", minimum=3, maximum=5)
    timeout_ms = _integer(timeout_ms, label="timeout_ms", minimum=1_000, maximum=300_000)
    corpus_root = _regular_directory(corpus_root, label="CORD corpus root")
    external_runtime_root = _regular_directory(
        external_runtime_root,
        label="adapter runtime root",
    )
    work_root = _regular_directory(work_root, label="provider work root")
    model_root = _regular_directory(model_root, label="PP-OCRv5 model root")
    temp_root = _regular_directory(temp_root, label="PP-OCRv5 temp root")
    adapter_manifest = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
        calibration_limit=calibration_limit,
        candidate_limit=candidate_limit,
    )
    if (
        adapter_manifest.get("test_holdout_accessed") is not False
        or adapter_manifest.get("ground_truth_persisted") is not False
        or adapter_manifest.get("input_bytes_persisted") is not False
    ):
        raise P6Q01ProviderBaselineValidationError("accepted development adapter boundary drifted")
    cases = _selected_cases(adapter_manifest)
    private_root = Path(tempfile.mkdtemp(prefix="p6-q01-provider01-", dir=work_root)).resolve(
        strict=True
    )
    try:
        materialized = _materialize_selected_cases(
            adapter_manifest=adapter_manifest,
            cases=cases,
            corpus_root=corpus_root,
            external_runtime_root=external_runtime_root,
            work_root=work_root,
            output_root=private_root,
        )
        case_reports, provider_identity = _run_observations(
            cases=cases,
            materialized=materialized,
            private_root=private_root,
            model_root=model_root,
            temp_root=temp_root,
            repetitions=repetitions,
            timeout_ms=timeout_ms,
        )
    finally:
        shutil.rmtree(private_root, ignore_errors=False)
    aggregate = _aggregate(case_reports)
    execution_passed = (
        aggregate["processed_case_count"] == aggregate["case_count"]
        and aggregate["processed_output_deterministic_case_count"] == aggregate["case_count"]
        and aggregate["empty_repeat_count"] == 0
        and aggregate["failed_repeat_count"] == 0
        and aggregate["timeout_repeat_count"] == 0
    )
    selections = cast("list[dict[str, object]]", adapter_manifest["selection_manifests"])
    report: dict[str, object] = {
        "adapter_binding": {
            "adapter_manifest_sha256": adapter_manifest["adapter_manifest_sha256"],
            "authority_registry_sha256": adapter_manifest["authority_registry_sha256"],
            "candidate_set_sha256": adapter_manifest["candidate_set_sha256"],
            "data01_registry_sha256": adapter_manifest["data01_registry_sha256"],
            "selection_manifest_sha256": [item["selection_manifest_sha256"] for item in selections],
        },
        "aggregate": aggregate,
        "cases": case_reports,
        "dataset": {
            "dataset_id": P6_Q01_PROVIDER01_DATASET_ID,
            "evaluation_roles": ["calibration", "candidate"],
            "revision_or_release": P6_Q01_PROVIDER01_DATASET_REVISION,
            "slice_ids": ["receipt"],
            "test_holdout_accessed": False,
        },
        "execution_status": (
            "observed_runtime_pass" if execution_passed else "observed_runtime_failed"
        ),
        "gate_id": P6_Q01_PROVIDER01_GATE_ID,
        "metric_contract": {
            "cer": "levenshtein_char_errors_divided_by_reference_characters",
            "normalization": "unicode_nfkc_whitespace_collapse_v1",
            "numeric_exact_token_rate": (
                "multiset_exact_matches_divided_by_max_reference_or_prediction_numeric_tokens"
            ),
            "numeric_sequence_exact_case_rate": (
                "exact_ordered_numeric_sequence_cases_divided_by_numeric_applicable_cases"
            ),
            "wer": "levenshtein_word_errors_divided_by_reference_words",
        },
        "nonclaims": list(_EXPECTED_NONCLAIMS),
        "private_material": {
            "ground_truth_text_persisted_in_report": False,
            "input_bytes_persisted_in_report": False,
            "ocr_text_persisted_in_report": False,
            "private_materializer_output_removed": True,
            "runtime_absolute_paths_persisted": False,
        },
        "provider": provider_identity,
        "quality_gate_status": "metrics_only_no_acceptance_threshold",
        "release_readiness": "blocked",
        "repetitions": repetitions,
        "schema_version": P6_Q01_PROVIDER01_REPORT_SCHEMA,
        "source_bindings": _source_binding_payload(),
        "thresholds_defined": False,
        "timeout_ms": timeout_ms,
    }
    report["report_sha256"] = _sha256_bytes(_canonical_json_bytes(report))
    return validate_p6_q01_provider_baseline_report_v1(report)


def build_p6_q01_provider_baseline_from_materialized_cases_v1(
    *,
    adapter_binding: Mapping[str, object],
    cases: Sequence[Mapping[str, object]],
    materialized: Sequence[Mapping[str, object]],
    private_root: Path,
    model_root: Path,
    temp_root: Path,
    repetitions: int = P6_Q01_PROVIDER01_DEFAULT_REPETITIONS,
    timeout_ms: int = 120_000,
) -> dict[str, object]:
    """Run metrics over hash-bound CORD cases and consume their private directory."""

    private_root = _regular_directory(private_root, label="materialized case root")
    try:
        repetitions = _integer(repetitions, label="repetitions", minimum=3, maximum=5)
        timeout_ms = _integer(timeout_ms, label="timeout_ms", minimum=1_000, maximum=300_000)
        model_root = _regular_directory(model_root, label="PP-OCRv5 model root")
        temp_root = _regular_directory(temp_root, label="PP-OCRv5 temp root")
        normalized_binding = dict(adapter_binding)
        _validate_adapter_binding(normalized_binding)
        case_reports, provider_identity = _run_observations(
            cases=cases,
            materialized=materialized,
            private_root=private_root,
            model_root=model_root,
            temp_root=temp_root,
            repetitions=repetitions,
            timeout_ms=timeout_ms,
        )
    finally:
        shutil.rmtree(private_root, ignore_errors=False)
    aggregate = _aggregate(case_reports)
    execution_passed = (
        aggregate["processed_case_count"] == aggregate["case_count"]
        and aggregate["processed_output_deterministic_case_count"] == aggregate["case_count"]
        and aggregate["empty_repeat_count"] == 0
        and aggregate["failed_repeat_count"] == 0
        and aggregate["timeout_repeat_count"] == 0
    )
    report: dict[str, object] = {
        "adapter_binding": normalized_binding,
        "aggregate": aggregate,
        "cases": case_reports,
        "dataset": {
            "dataset_id": P6_Q01_PROVIDER01_DATASET_ID,
            "evaluation_roles": ["calibration", "candidate"],
            "revision_or_release": P6_Q01_PROVIDER01_DATASET_REVISION,
            "slice_ids": ["receipt"],
            "test_holdout_accessed": False,
        },
        "execution_status": (
            "observed_runtime_pass" if execution_passed else "observed_runtime_failed"
        ),
        "gate_id": P6_Q01_PROVIDER01_GATE_ID,
        "metric_contract": {
            "cer": "levenshtein_char_errors_divided_by_reference_characters",
            "normalization": "unicode_nfkc_whitespace_collapse_v1",
            "numeric_exact_token_rate": (
                "multiset_exact_matches_divided_by_max_reference_or_prediction_numeric_tokens"
            ),
            "numeric_sequence_exact_case_rate": (
                "exact_ordered_numeric_sequence_cases_divided_by_numeric_applicable_cases"
            ),
            "wer": "levenshtein_word_errors_divided_by_reference_words",
        },
        "nonclaims": list(_EXPECTED_NONCLAIMS),
        "private_material": {
            "ground_truth_text_persisted_in_report": False,
            "input_bytes_persisted_in_report": False,
            "ocr_text_persisted_in_report": False,
            "private_materializer_output_removed": True,
            "runtime_absolute_paths_persisted": False,
        },
        "provider": provider_identity,
        "quality_gate_status": "metrics_only_no_acceptance_threshold",
        "release_readiness": "blocked",
        "repetitions": repetitions,
        "schema_version": P6_Q01_PROVIDER01_REPORT_SCHEMA,
        "source_bindings": _source_binding_payload(),
        "thresholds_defined": False,
        "timeout_ms": timeout_ms,
    }
    report["report_sha256"] = _sha256_bytes(_canonical_json_bytes(report))
    return validate_p6_q01_provider_baseline_report_v1(report)


def _validate_metric_payload(value: object) -> dict[str, object]:
    metrics = _plain_object(value, label="provider repeat metrics")
    _exact_keys(
        metrics,
        frozenset(
            {
                "cer",
                "character_error_count",
                "numeric_exact_token_match_count",
                "numeric_exact_token_rate",
                "numeric_sequence_exact_match",
                "prediction_character_count",
                "prediction_numeric_token_count",
                "prediction_word_count",
                "reference_character_count",
                "reference_numeric_token_count",
                "reference_word_count",
                "wer",
                "word_error_count",
            }
        ),
        label="provider repeat metrics",
    )
    reference_characters = _integer(
        metrics["reference_character_count"],
        label="metrics reference_character_count",
        minimum=1,
        maximum=10_000_000,
    )
    prediction_characters = _integer(
        metrics["prediction_character_count"],
        label="metrics prediction_character_count",
        minimum=0,
        maximum=10_000_000,
    )
    character_errors = _integer(
        metrics["character_error_count"],
        label="metrics character_error_count",
        minimum=0,
        maximum=20_000_000,
    )
    reference_words = _integer(
        metrics["reference_word_count"],
        label="metrics reference_word_count",
        minimum=1,
        maximum=2_000_000,
    )
    prediction_words = _integer(
        metrics["prediction_word_count"],
        label="metrics prediction_word_count",
        minimum=0,
        maximum=2_000_000,
    )
    word_errors = _integer(
        metrics["word_error_count"],
        label="metrics word_error_count",
        minimum=0,
        maximum=4_000_000,
    )
    reference_numbers = _integer(
        metrics["reference_numeric_token_count"],
        label="metrics reference_numeric_token_count",
        minimum=0,
        maximum=2_000_000,
    )
    prediction_numbers = _integer(
        metrics["prediction_numeric_token_count"],
        label="metrics prediction_numeric_token_count",
        minimum=0,
        maximum=2_000_000,
    )
    numeric_matches = _integer(
        metrics["numeric_exact_token_match_count"],
        label="metrics numeric_exact_token_match_count",
        minimum=0,
        maximum=2_000_000,
    )
    cer = _float(metrics["cer"], label="metrics cer")
    wer = _float(metrics["wer"], label="metrics wer")
    if cer != round(character_errors / reference_characters, 12) or wer != round(
        word_errors / reference_words, 12
    ):
        raise P6Q01ProviderBaselineValidationError("provider metric rate drifted")
    if numeric_matches > min(reference_numbers, prediction_numbers):
        raise P6Q01ProviderBaselineValidationError("provider numeric match count drifted")
    numeric_denominator = max(reference_numbers, prediction_numbers)
    expected_numeric_rate = (
        None if numeric_denominator == 0 else round(numeric_matches / numeric_denominator, 12)
    )
    numeric_rate = metrics["numeric_exact_token_rate"]
    if numeric_rate is not None:
        numeric_rate = _float(
            numeric_rate,
            label="metrics numeric_exact_token_rate",
        )
        if numeric_rate > 1.0:
            raise P6Q01ProviderBaselineValidationError("provider numeric exact rate drifted")
    if numeric_rate != expected_numeric_rate:
        raise P6Q01ProviderBaselineValidationError("provider numeric exact rate drifted")
    sequence_exact = metrics["numeric_sequence_exact_match"]
    if type(sequence_exact) is not bool or (
        sequence_exact and reference_numbers != prediction_numbers
    ):
        raise P6Q01ProviderBaselineValidationError("provider numeric sequence fact drifted")
    if prediction_characters == 0 and prediction_words != 0:
        raise P6Q01ProviderBaselineValidationError("provider prediction count drifted")
    return metrics


def _validate_adapter_binding(value: object) -> None:
    binding = _plain_object(value, label="provider adapter binding")
    _exact_keys(
        binding,
        frozenset(
            {
                "adapter_manifest_sha256",
                "authority_registry_sha256",
                "candidate_set_sha256",
                "data01_registry_sha256",
                "selection_manifest_sha256",
            }
        ),
        label="provider adapter binding",
    )
    for field in (
        "adapter_manifest_sha256",
        "authority_registry_sha256",
        "candidate_set_sha256",
        "data01_registry_sha256",
    ):
        _sha256(binding[field], label=f"provider adapter {field}")
    selection_hashes = _plain_list(
        binding["selection_manifest_sha256"],
        label="provider adapter selection hashes",
        maximum=2,
    )
    if len(selection_hashes) != 2:
        raise P6Q01ProviderBaselineValidationError("provider adapter selection binding drifted")
    parsed = [_sha256(value, label="provider adapter selection hash") for value in selection_hashes]
    if len(set(parsed)) != 2:
        raise P6Q01ProviderBaselineValidationError("provider adapter selection binding drifted")


def _validate_provider_identity(value: object) -> None:
    provider = _plain_object(value, label="provider identity")
    _exact_keys(
        provider,
        frozenset(
            {
                "detection_model",
                "detection_tree_sha256",
                "model_manifest_sha256",
                "paddleocr_version",
                "paddlepaddle_version",
                "provider_id",
                "provider_profile",
                "recognition_model",
                "recognition_tree_sha256",
            }
        ),
        label="provider identity",
    )
    expected = {
        "detection_model": PADDLEOCR_V5_DETECTION_MODEL,
        "detection_tree_sha256": PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
        "paddleocr_version": PADDLEOCR_V5_REQUIRED_VERSION,
        "paddlepaddle_version": PADDLEOCR_V5_ENGINE_REQUIRED_VERSION,
        "provider_id": P5_PADDLEOCR_PROVIDER_ID,
        "provider_profile": PADDLEOCR_V5_PROFILE,
        "recognition_model": PADDLEOCR_V5_RECOGNITION_MODEL,
        "recognition_tree_sha256": PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    }
    if any(provider.get(field) != expected_value for field, expected_value in expected.items()):
        raise P6Q01ProviderBaselineValidationError("provider identity drifted")
    _sha256(provider["model_manifest_sha256"], label="provider model_manifest_sha256")


def _validate_source_bindings(value: object) -> None:
    bindings = _plain_object(value, label="provider source bindings")
    expected_keys = frozenset(
        {
            "adapter_control_source_sha256",
            "adapter_worker_sha256",
            "corpus_authority_source_sha256",
            "materializer_source_sha256",
            "metric_source_sha256",
            "p5_provider_gate_source_sha256",
            "p5_provider_source_sha256",
            "paddle_adapter_source_sha256",
            "paddle_worker_source_sha256",
            "provider01_source_sha256",
        }
    )
    _exact_keys(bindings, expected_keys, label="provider source bindings")
    for field in expected_keys:
        _sha256(bindings[field], label=f"provider source binding {field}")
    if bindings != _source_binding_payload():
        raise P6Q01ProviderBaselineValidationError("provider current-source binding drifted")


def _validate_metric_contract(value: object) -> None:
    expected = {
        "cer": "levenshtein_char_errors_divided_by_reference_characters",
        "normalization": "unicode_nfkc_whitespace_collapse_v1",
        "numeric_exact_token_rate": (
            "multiset_exact_matches_divided_by_max_reference_or_prediction_numeric_tokens"
        ),
        "numeric_sequence_exact_case_rate": (
            "exact_ordered_numeric_sequence_cases_divided_by_numeric_applicable_cases"
        ),
        "wer": "levenshtein_word_errors_divided_by_reference_words",
    }
    if _plain_object(value, label="provider metric contract") != expected:
        raise P6Q01ProviderBaselineValidationError("provider metric contract drifted")


def validate_p6_q01_provider_baseline_report_v1(
    payload: Mapping[str, object],
) -> dict[str, object]:
    """Validate report structure, current-source bindings, and cross-field consistency."""

    report = dict(payload)
    _exact_keys(
        report,
        frozenset(
            {
                "adapter_binding",
                "aggregate",
                "cases",
                "dataset",
                "execution_status",
                "gate_id",
                "metric_contract",
                "nonclaims",
                "private_material",
                "provider",
                "quality_gate_status",
                "release_readiness",
                "repetitions",
                "report_sha256",
                "schema_version",
                "source_bindings",
                "thresholds_defined",
                "timeout_ms",
            }
        ),
        label="provider report",
    )
    if (
        report["schema_version"] != P6_Q01_PROVIDER01_REPORT_SCHEMA
        or report["gate_id"] != P6_Q01_PROVIDER01_GATE_ID
        or report["quality_gate_status"] != "metrics_only_no_acceptance_threshold"
        or report["release_readiness"] != "blocked"
        or report["thresholds_defined"] is not False
        or report["nonclaims"] != list(_EXPECTED_NONCLAIMS)
    ):
        raise P6Q01ProviderBaselineValidationError("provider report policy drifted")
    if report["execution_status"] not in {
        "observed_runtime_failed",
        "observed_runtime_pass",
    }:
        raise P6Q01ProviderBaselineValidationError("provider execution status drifted")
    repetitions = _integer(
        report["repetitions"],
        label="provider report repetitions",
        minimum=3,
        maximum=5,
    )
    _integer(
        report["timeout_ms"],
        label="provider report timeout_ms",
        minimum=1_000,
        maximum=300_000,
    )
    _validate_adapter_binding(report["adapter_binding"])
    _validate_metric_contract(report["metric_contract"])
    _validate_source_bindings(report["source_bindings"])
    dataset = _plain_object(report["dataset"], label="provider report dataset")
    _exact_keys(
        dataset,
        frozenset(
            {
                "dataset_id",
                "evaluation_roles",
                "revision_or_release",
                "slice_ids",
                "test_holdout_accessed",
            }
        ),
        label="provider report dataset",
    )
    if (
        dataset.get("dataset_id") != P6_Q01_PROVIDER01_DATASET_ID
        or dataset.get("revision_or_release") != P6_Q01_PROVIDER01_DATASET_REVISION
        or dataset.get("evaluation_roles") != ["calibration", "candidate"]
        or dataset.get("slice_ids") != ["receipt"]
        or dataset.get("test_holdout_accessed") is not False
    ):
        raise P6Q01ProviderBaselineValidationError("provider report dataset drifted")
    private = _plain_object(report["private_material"], label="provider private material")
    if private != {
        "ground_truth_text_persisted_in_report": False,
        "input_bytes_persisted_in_report": False,
        "ocr_text_persisted_in_report": False,
        "private_materializer_output_removed": True,
        "runtime_absolute_paths_persisted": False,
    }:
        raise P6Q01ProviderBaselineValidationError("provider private-material policy drifted")
    cases = _plain_list(report["cases"], label="provider report cases", maximum=8)
    if len(cases) < 2:
        raise P6Q01ProviderBaselineValidationError("provider report case set is incomplete")
    roles: set[str] = set()
    case_ids: set[str] = set()
    case_refs: set[str] = set()
    validated_cases: list[dict[str, object]] = []
    for raw_case in cases:
        case = _plain_object(raw_case, label="provider report case")
        _exact_keys(
            case,
            frozenset(
                {
                    "case_id",
                    "evaluation_role",
                    "ground_truth_sha256",
                    "input_sha256",
                    "processed_output_repeat_deterministic",
                    "repeat_outcome_stable",
                    "repeats",
                    "slice_ids",
                    "source_case_ref",
                    "source_split",
                }
            ),
            label="provider report case",
        )
        case_id = _string(case["case_id"], label="provider case case_id")
        if _CASE_ID_RE.fullmatch(case_id) is None or case_id in case_ids:
            raise P6Q01ProviderBaselineValidationError("provider case identity drifted")
        case_ids.add(case_id)
        role = _string(case.get("evaluation_role"), label="provider case evaluation_role")
        if role not in {"calibration", "candidate"}:
            raise P6Q01ProviderBaselineValidationError("provider report attempted holdout access")
        source_split = _string(case["source_split"], label="provider case source_split")
        if source_split != {"calibration": "train", "candidate": "validation"}[role]:
            raise P6Q01ProviderBaselineValidationError("provider case split role drifted")
        roles.add(role)
        _sha256(case.get("input_sha256"), label="provider case input_sha256")
        _sha256(
            case.get("ground_truth_sha256"),
            label="provider case ground_truth_sha256",
        )
        source_ref = _safe_relative_ref(
            case.get("source_case_ref"),
            label="provider case source_case_ref",
        )
        if source_ref in case_refs or not source_ref.startswith(f"data/{source_split}-"):
            raise P6Q01ProviderBaselineValidationError("provider case source ref drifted")
        case_refs.add(source_ref)
        if case["slice_ids"] != ["receipt"]:
            raise P6Q01ProviderBaselineValidationError("provider case slice drifted")
        if (
            type(case["processed_output_repeat_deterministic"]) is not bool
            or type(case["repeat_outcome_stable"]) is not bool
        ):
            raise P6Q01ProviderBaselineValidationError("provider repeat stability fact drifted")
        repeats = _plain_list(
            case.get("repeats"),
            label="provider case repeats",
            maximum=5,
        )
        if len(repeats) != repetitions:
            raise P6Q01ProviderBaselineValidationError("provider repeat count drifted")
        stable_payloads: set[bytes] = set()
        for repeat_index, raw_repeat in enumerate(repeats):
            repeat = _plain_object(raw_repeat, label="provider repeat")
            _exact_keys(
                repeat,
                frozenset(
                    {
                        "block_count",
                        "metrics",
                        "model_closure_verified",
                        "model_manifest_sha256",
                        "prediction_text_sha256",
                        "raw_output_sha256",
                        "repeat_index",
                        "status",
                    }
                ),
                label="provider repeat",
            )
            if repeat.get("repeat_index") != repeat_index:
                raise P6Q01ProviderBaselineValidationError("provider repeat order drifted")
            if repeat["model_closure_verified"] is not True or repeat[
                "model_manifest_sha256"
            ] != _plain_object(report["provider"], label="provider identity").get(
                "model_manifest_sha256"
            ):
                raise P6Q01ProviderBaselineValidationError("provider repeat model closure drifted")
            block_count = _integer(
                repeat["block_count"],
                label="provider repeat block_count",
                minimum=0,
                maximum=20_000,
            )
            status = _string(repeat.get("status"), label="provider repeat status")
            if status not in {"empty", "failed", "processed", "timeout"}:
                raise P6Q01ProviderBaselineValidationError("provider repeat status drifted")
            if status in {"processed", "empty"}:
                _sha256(
                    repeat.get("prediction_text_sha256"),
                    label="provider prediction_text_sha256",
                )
                _sha256(
                    repeat.get("raw_output_sha256"),
                    label="provider raw_output_sha256",
                )
                metrics = _validate_metric_payload(repeat.get("metrics"))
                if (status == "empty" and metrics["prediction_character_count"] != 0) or (
                    status == "processed"
                    and (
                        block_count == 0 or cast("int", metrics["prediction_character_count"]) == 0
                    )
                ):
                    raise P6Q01ProviderBaselineValidationError(
                        "provider repeat status evidence drifted"
                    )
            elif (
                any(
                    repeat.get(field) is not None
                    for field in ("metrics", "prediction_text_sha256", "raw_output_sha256")
                )
                or block_count != 0
            ):
                raise P6Q01ProviderBaselineValidationError(
                    "failed provider repeat carries success evidence"
                )
            stable_payloads.add(
                _canonical_json_bytes(
                    {
                        "metrics": repeat["metrics"],
                        "prediction_text_sha256": repeat["prediction_text_sha256"],
                        "raw_output_sha256": repeat["raw_output_sha256"],
                        "status": status,
                    }
                )
            )
        expected_outcome_stable = len(stable_payloads) == 1
        expected_processed_deterministic = expected_outcome_stable and all(
            cast("dict[str, object]", item)["status"] == "processed" for item in repeats
        )
        if (
            case["repeat_outcome_stable"] is not expected_outcome_stable
            or case["processed_output_repeat_deterministic"] is not expected_processed_deterministic
        ):
            raise P6Q01ProviderBaselineValidationError("provider repeat stability fact drifted")
        validated_cases.append(case)
    if roles != {"calibration", "candidate"}:
        raise P6Q01ProviderBaselineValidationError("provider report roles are incomplete")
    _validate_provider_identity(report["provider"])
    aggregate = _plain_object(report["aggregate"], label="provider aggregate")
    recomputed_aggregate = _aggregate(validated_cases)
    if aggregate != recomputed_aggregate:
        raise P6Q01ProviderBaselineValidationError("provider aggregate drifted")
    expected_execution_status = (
        "observed_runtime_pass"
        if (
            aggregate["processed_case_count"] == aggregate["case_count"]
            and aggregate["processed_output_deterministic_case_count"] == aggregate["case_count"]
            and aggregate["empty_repeat_count"] == 0
            and aggregate["failed_repeat_count"] == 0
            and aggregate["timeout_repeat_count"] == 0
        )
        else "observed_runtime_failed"
    )
    if report["execution_status"] != expected_execution_status:
        raise P6Q01ProviderBaselineValidationError("provider execution status drifted")
    serialized = _canonical_json_bytes(report)
    if len(serialized) > _MAX_REPORT_BYTES or _ABSOLUTE_PATH_RE.search(serialized.decode()):
        raise P6Q01ProviderBaselineValidationError(
            "provider report leaks an absolute path or exceeds its limit"
        )
    seal = _sha256(report["report_sha256"], label="provider report_sha256")
    unsigned = dict(report)
    del unsigned["report_sha256"]
    if seal != _sha256_bytes(_canonical_json_bytes(unsigned)):
        raise P6Q01ProviderBaselineValidationError("provider report seal drifted")
    return report


def _report_control_plane_payload(report: Mapping[str, object]) -> dict[str, object]:
    cases = cast("list[dict[str, object]]", report["cases"])
    return {
        "adapter_binding": report["adapter_binding"],
        "case_bindings": [
            {
                "case_id": case["case_id"],
                "evaluation_role": case["evaluation_role"],
                "ground_truth_sha256": case["ground_truth_sha256"],
                "input_sha256": case["input_sha256"],
                "slice_ids": case["slice_ids"],
                "source_case_ref": case["source_case_ref"],
                "source_split": case["source_split"],
            }
            for case in cases
        ],
        "dataset": report["dataset"],
        "gate_id": report["gate_id"],
        "metric_contract": report["metric_contract"],
        "nonclaims": report["nonclaims"],
        "private_material": report["private_material"],
        "provider": report["provider"],
        "quality_gate_status": report["quality_gate_status"],
        "release_readiness": report["release_readiness"],
        "repetitions": report["repetitions"],
        "schema_version": report["schema_version"],
        "source_bindings": report["source_bindings"],
        "thresholds_defined": report["thresholds_defined"],
        "timeout_ms": report["timeout_ms"],
    }


def _report_observation_payload(report: Mapping[str, object]) -> dict[str, object]:
    cases = cast("list[dict[str, object]]", report["cases"])
    return {
        "aggregate": report["aggregate"],
        "case_observations": [
            {
                "case_id": case["case_id"],
                "processed_output_repeat_deterministic": case[
                    "processed_output_repeat_deterministic"
                ],
                "repeat_outcome_stable": case["repeat_outcome_stable"],
                "repeats": case["repeats"],
            }
            for case in cases
        ],
        "execution_status": report["execution_status"],
    }


def _report_changed_fields(
    baseline: Mapping[str, object],
    current: Mapping[str, object],
) -> list[str]:
    return sorted(
        field
        for field in baseline
        if field != "report_sha256" and baseline[field] != current[field]
    )


def _build_reproduction_comparison(
    *,
    baseline: Mapping[str, object],
    current: Mapping[str, object],
) -> dict[str, object]:
    return validate_p6_q01_provider_reproduction_comparison_v1(
        _build_reproduction_comparison_unvalidated(baseline=baseline, current=current)
    )


def validate_p6_q01_provider_reproduction_comparison_v1(
    payload: Mapping[str, object],
) -> dict[str, object]:
    """Validate a closed comparison without treating runtime drift as evidence forgery."""

    comparison = dict(payload)
    _exact_keys(
        comparison,
        frozenset(
            {
                "baseline_control_sha256",
                "baseline_observation_sha256",
                "baseline_report",
                "changed_top_level_fields",
                "comparison_sha256",
                "comparison_status",
                "control_plane_match",
                "current_control_sha256",
                "current_observation_sha256",
                "current_report",
                "gate_id",
                "nonclaims",
                "observation_match",
                "schema_version",
            }
        ),
        label="provider reproduction comparison",
    )
    if (
        comparison["schema_version"] != P6_Q01_PROVIDER01_COMPARISON_SCHEMA
        or comparison["gate_id"] != P6_Q01_PROVIDER01_GATE_ID
        or comparison["nonclaims"] != list(_EXPECTED_COMPARISON_NONCLAIMS)
    ):
        raise P6Q01ProviderBaselineValidationError("provider comparison policy drifted")
    baseline = validate_p6_q01_provider_baseline_report_v1(
        _plain_object(comparison["baseline_report"], label="baseline provider report")
    )
    current = validate_p6_q01_provider_baseline_report_v1(
        _plain_object(comparison["current_report"], label="current provider report")
    )
    expected = _build_reproduction_comparison_unvalidated(baseline=baseline, current=current)
    if comparison != expected:
        raise P6Q01ProviderBaselineValidationError("provider comparison closure drifted")
    serialized = _canonical_json_bytes(comparison)
    if len(serialized) > _MAX_COMPARISON_BYTES or _ABSOLUTE_PATH_RE.search(serialized.decode()):
        raise P6Q01ProviderBaselineValidationError(
            "provider comparison leaks an absolute path or exceeds its limit"
        )
    return comparison


def _build_reproduction_comparison_unvalidated(
    *,
    baseline: Mapping[str, object],
    current: Mapping[str, object],
) -> dict[str, object]:
    baseline_control_sha256 = _sha256_bytes(
        _canonical_json_bytes(_report_control_plane_payload(baseline))
    )
    current_control_sha256 = _sha256_bytes(
        _canonical_json_bytes(_report_control_plane_payload(current))
    )
    baseline_observation_sha256 = _sha256_bytes(
        _canonical_json_bytes(_report_observation_payload(baseline))
    )
    current_observation_sha256 = _sha256_bytes(
        _canonical_json_bytes(_report_observation_payload(current))
    )
    control_plane_match = baseline_control_sha256 == current_control_sha256
    observation_match = baseline_observation_sha256 == current_observation_sha256
    status = (
        "control_plane_drifted"
        if not control_plane_match
        else (
            "exact_observation_reproduction"
            if observation_match
            else "controls_match_observations_drifted"
        )
    )
    comparison: dict[str, object] = {
        "baseline_control_sha256": baseline_control_sha256,
        "baseline_observation_sha256": baseline_observation_sha256,
        "baseline_report": dict(baseline),
        "changed_top_level_fields": _report_changed_fields(baseline, current),
        "comparison_status": status,
        "control_plane_match": control_plane_match,
        "current_control_sha256": current_control_sha256,
        "current_observation_sha256": current_observation_sha256,
        "current_report": dict(current),
        "gate_id": P6_Q01_PROVIDER01_GATE_ID,
        "nonclaims": list(_EXPECTED_COMPARISON_NONCLAIMS),
        "observation_match": observation_match,
        "schema_version": P6_Q01_PROVIDER01_COMPARISON_SCHEMA,
    }
    comparison["comparison_sha256"] = _sha256_bytes(_canonical_json_bytes(comparison))
    return comparison


def compare_persisted_p6_q01_provider_baseline_report_v1(
    payload: Mapping[str, object],
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    model_root: Path,
    temp_root: Path,
) -> dict[str, object]:
    """Re-execute the locked protocol and separate control truth from observation drift."""

    report = validate_p6_q01_provider_baseline_report_v1(payload)
    cases = cast("list[dict[str, object]]", report["cases"])
    calibration_limit = sum(item["evaluation_role"] == "calibration" for item in cases)
    candidate_limit = sum(item["evaluation_role"] == "candidate" for item in cases)
    current = run_p6_q01_provider_baseline_v1(
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
        model_root=model_root,
        temp_root=temp_root,
        calibration_limit=calibration_limit,
        candidate_limit=candidate_limit,
        repetitions=cast("int", report["repetitions"]),
        timeout_ms=cast("int", report["timeout_ms"]),
    )
    return _build_reproduction_comparison(baseline=report, current=current)


def revalidate_persisted_p6_q01_provider_baseline_report_v1(
    payload: Mapping[str, object],
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    model_root: Path,
    temp_root: Path,
) -> dict[str, object]:
    """Compatibility alias returning the explicit reproduction comparison artifact."""

    return compare_persisted_p6_q01_provider_baseline_report_v1(
        payload,
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
        model_root=model_root,
        temp_root=temp_root,
    )


def load_p6_q01_provider_baseline_report_v1(report_path: Path) -> dict[str, object]:
    """Load one bounded regular report file before validating its complete closure."""

    return validate_p6_q01_provider_baseline_report_v1(
        _load_bounded_regular_json_object(
            report_path,
            maximum=_MAX_REPORT_BYTES,
            label="provider report",
        )
    )


def load_p6_q01_provider_reproduction_comparison_v1(
    comparison_path: Path,
) -> dict[str, object]:
    """Load one bounded regular comparison file before validating its complete closure."""

    return validate_p6_q01_provider_reproduction_comparison_v1(
        _load_bounded_regular_json_object(
            comparison_path,
            maximum=_MAX_COMPARISON_BYTES,
            label="provider comparison",
        )
    )


def _write_new_json_artifact(
    output_path: Path,
    *,
    payload: Mapping[str, object],
    label: str,
) -> Path:
    if output_path.exists() or output_path.is_symlink():
        raise P6Q01ProviderBaselineValidationError(f"{label} output already exists")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if _path_has_link_component(output_path.parent):
        raise P6Q01ProviderBaselineValidationError(f"{label} parent traverses a link")
    encoded = json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n"
    temporary = output_path.with_suffix(output_path.suffix + ".tmp")
    if temporary.exists() or temporary.is_symlink():
        raise P6Q01ProviderBaselineValidationError(f"{label} staging path already exists")
    try:
        temporary.write_text(encoded, encoding="utf-8")
        temporary.replace(output_path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return output_path


def write_p6_q01_provider_reproduction_comparison_v1(
    output_path: Path,
    *,
    baseline_report_path: Path,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    model_root: Path,
    temp_root: Path,
) -> Path:
    """Persist a new observation comparison without rewriting the baseline report."""

    baseline = load_p6_q01_provider_baseline_report_v1(baseline_report_path)
    comparison = compare_persisted_p6_q01_provider_baseline_report_v1(
        baseline,
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
        model_root=model_root,
        temp_root=temp_root,
    )
    return _write_new_json_artifact(
        output_path,
        payload=comparison,
        label="provider comparison",
    )


def write_p6_q01_provider_baseline_report_v1(
    output_path: Path,
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    model_root: Path,
    temp_root: Path,
    calibration_limit: int = 1,
    candidate_limit: int = 1,
    repetitions: int = P6_Q01_PROVIDER01_DEFAULT_REPETITIONS,
    timeout_ms: int = 120_000,
) -> Path:
    """Run PROVIDER01 and atomically persist its closed metrics-only report."""

    report = run_p6_q01_provider_baseline_v1(
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
        model_root=model_root,
        temp_root=temp_root,
        calibration_limit=calibration_limit,
        candidate_limit=candidate_limit,
        repetitions=repetitions,
        timeout_ms=timeout_ms,
    )
    return _write_new_json_artifact(output_path, payload=report, label="provider report")


__all__ = [
    "P6_Q01_PROVIDER01_COMPARISON_SCHEMA",
    "P6_Q01_PROVIDER01_DEFAULT_REPETITIONS",
    "P6_Q01_PROVIDER01_GATE_ID",
    "P6_Q01_PROVIDER01_MATERIALIZER_PATH",
    "P6_Q01_PROVIDER01_REPORT_SCHEMA",
    "P6Q01ProviderBaselineExecutionError",
    "P6Q01ProviderBaselineValidationError",
    "build_p6_q01_provider_baseline_from_materialized_cases_v1",
    "compare_persisted_p6_q01_provider_baseline_report_v1",
    "load_p6_q01_provider_baseline_report_v1",
    "load_p6_q01_provider_reproduction_comparison_v1",
    "revalidate_persisted_p6_q01_provider_baseline_report_v1",
    "run_p6_q01_provider_baseline_v1",
    "validate_p6_q01_provider_baseline_report_v1",
    "validate_p6_q01_provider_reproduction_comparison_v1",
    "write_p6_q01_provider_baseline_report_v1",
    "write_p6_q01_provider_reproduction_comparison_v1",
]
