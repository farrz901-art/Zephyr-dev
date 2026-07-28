from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path
from typing import IO, Final, cast

_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[1]
_CANDIDATE_REF: Final[str] = "tools/kernel_p_phase6_benchmark_authority.py"
_SUPERVISOR_REF: Final[str] = "tools/kernel_p_phase6_benchmark_authority_supervisor.py"
_CI_WORKFLOW_REF: Final[str] = ".github/workflows/ci.yml"
_AUTHORITY_MODULE_REF: Final[str] = (
    "packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_benchmark_authority.py"
)
_OCR_AUTHORITY_MODULE_REF: Final[str] = (
    "packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_ocr_benchmark_authority.py"
)
_CANDIDATE_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_candidate_result_v1"
_SUPERVISOR_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_supervisor_attestation_v1"
_CANDIDATE_INVOCATION_MODE: Final[str] = "checked_in_isolated_cli_candidate_v1"
_CANDIDATE_AUTHORITY_STATUS: Final[str] = "external_supervisor_attestation_required"
_SUPERVISED_AUTHORITY_STATUS: Final[str] = "external_supervisor_validated_v1"
_PYTHON_API_AUTHORITY_STATUS: Final[str] = "not_release_authoritative"
_CANDIDATE_PASS_EXIT_CODE: Final[int] = 3
_OCR_BOUNDARY_BENCHMARK_ID: Final[str] = "p6-q01-ocr-authority-boundary"
_OCR_BOUNDARY_EXECUTOR_ID: Final[str] = "p6-q01-ocr-authority-boundary-v1"
_OCR_BOUNDARY_THRESHOLD_SET_ID: Final[str] = "p6-q01-ocr-authority-boundary-v1"
_OCR_BOUNDARY_CORPUS_IDS: Final[tuple[str, ...]] = ("p6-q01-ocr-authority-fixture",)
_MAX_GIT_OUTPUT_BYTES: Final[int] = 8_000_000
_MAX_SOURCE_BYTES: Final[int] = 4_000_000
_MAX_RESULT_BYTES: Final[int] = 1_000_000
_MAX_STDERR_BYTES: Final[int] = 65_536
_MAX_RESULT_ITEMS: Final[int] = 4_096
_GIT_TIMEOUT_SECONDS: Final[float] = 30.0
_CANDIDATE_TIMEOUT_SECONDS: Final[float] = 86_400.0
_GIT_OBJECT_RE: Final[re.Pattern[str]] = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_EXPECTED_AUTHORITY_SCOPE_BY_OPERATION: Final[dict[str, tuple[str, ...]]] = {
    "run_single": ("framework_conformance_only",),
    "verify_single": ("framework_conformance_only",),
    "run_comparison": ("framework_conformance_only",),
    "verify_comparison": ("framework_conformance_only",),
    "run_ocr_boundary": ("ocr_authority_boundary_only",),
    "verify_ocr_boundary": ("ocr_authority_boundary_only",),
}
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "provider_quality_not_claimed",
    "parser_quality_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)

_SUMMARY_KEYS: Final[frozenset[str]] = frozenset(
    {
        "authority_scope",
        "code_sha",
        "corpus_count",
        "corpus_ids",
        "metric_count",
        "metric_registry_sha256",
        "nonclaims",
        "threshold_set_count",
        "threshold_set_sha256",
    }
)
_INVOCATION_KEYS: Final[frozenset[str]] = frozenset(
    {
        "evaluation_status",
        "invocation_mode",
        "operation",
        "python_api_authority_status",
        "release_authority_status",
        "schema_version",
    }
)
_SINGLE_KEYS: Final[frozenset[str]] = frozenset(
    {
        "artifact_binding_count",
        "authority_artifacts",
        "bundle_sha256",
        "comparison_comparable",
        "dirty_worktree_state",
        "observation_kind",
        "release_decision",
        "report_sha256",
        "threshold_passed",
    }
)
_COMPARISON_KEYS: Final[frozenset[str]] = frozenset(
    {
        "baseline_bundle_sha256",
        "candidate_bundle_sha256",
        "comparison_authority_bundle_sha256",
        "comparison_comparable",
        "comparison_regression_metric_refs",
        "comparison_sha256",
        "release_decision",
    }
)
_OCR_BOUNDARY_KEYS: Final[frozenset[str]] = frozenset(
    {
        "benchmark_id",
        "executor_id",
        "private_runtime_context_sha256",
        "run_id",
        "threshold_set_id",
    }
)
_ACTION_TO_OPERATION: Final[dict[str, str]] = {
    "--selftest-output": "run_single",
    "--verify-output": "verify_single",
    "--selftest-comparison-output": "run_comparison",
    "--verify-comparison-output": "verify_comparison",
    "--ocr-boundary-output": "run_ocr_boundary",
    "--verify-ocr-boundary-output": "verify_ocr_boundary",
}


class SupervisorValidationError(ValueError):
    """Raised when candidate execution cannot establish supervised release evidence."""


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise SupervisorValidationError(f"candidate result contains duplicate key: {key}")
        result[key] = value
    return result


def _decode_json_object(raw: bytes) -> dict[str, object]:
    if len(raw) > _MAX_RESULT_BYTES:
        raise SupervisorValidationError("candidate result exceeds its byte limit")
    try:
        value = cast(
            "object",
            json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SupervisorValidationError("candidate result must be strict UTF-8 JSON") from exc
    if not isinstance(value, dict):
        raise SupervisorValidationError("candidate result must be a JSON object")
    return cast("dict[str, object]", value)


def _expect_string(value: object, *, label: str) -> str:
    if not isinstance(value, str):
        raise SupervisorValidationError(f"{label} must be a string")
    return value


def _expect_exact_keys(
    value: Mapping[str, object],
    *,
    expected: frozenset[str],
) -> None:
    actual = frozenset(value)
    if actual != expected:
        raise SupervisorValidationError(
            f"candidate result keys are invalid; missing={sorted(expected - actual)}, "
            f"extra={sorted(actual - expected)}"
        )


def _expect_sha256(value: object, *, label: str) -> str:
    raw = _expect_string(value, label=label)
    if _SHA256_RE.fullmatch(raw) is None:
        raise SupervisorValidationError(f"{label} must be lowercase SHA-256")
    return raw


def _expect_bool(value: object, *, label: str) -> bool:
    if not isinstance(value, bool):
        raise SupervisorValidationError(f"{label} must be a boolean")
    return value


def _expect_int(
    value: object,
    *,
    label: str,
    minimum: int = 0,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise SupervisorValidationError(f"{label} must be an integer >= {minimum}")
    return value


def _expect_string_list(
    value: object,
    *,
    label: str,
    allow_empty: bool = False,
) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise SupervisorValidationError(f"{label} must be a list")
    if len(value) > _MAX_RESULT_ITEMS or (not value and not allow_empty):
        raise SupervisorValidationError(f"{label} has an invalid item count")
    result = tuple(_expect_string(item, label=f"{label}[]") for item in value)
    if len(result) != len(set(result)):
        raise SupervisorValidationError(f"{label} contains duplicate values")
    return result


def _expect_safe_ref(value: object, *, label: str) -> str:
    raw = _expect_string(value, label=label)
    if (
        not raw
        or "\\" in raw
        or raw.startswith("/")
        or "\x00" in raw
        or any(part in ("", ".", "..") for part in raw.split("/"))
        or re.match(r"^[A-Za-z]:", raw) is not None
    ):
        raise SupervisorValidationError(f"{label} must be a safe relative reference")
    return raw


def _read_stream_bounded(
    stream: IO[bytes],
    *,
    maximum_bytes: int,
    label: str,
    process: subprocess.Popen[bytes],
) -> bytes:
    chunks: list[bytes] = []
    total = 0
    try:
        while True:
            chunk = stream.read(min(65_536, maximum_bytes + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > maximum_bytes:
                with suppress(OSError):
                    process.kill()
                raise SupervisorValidationError(f"{label} exceeds its byte limit")
            chunks.append(chunk)
    finally:
        stream.close()
    return b"".join(chunks)


def _run_bounded_process(
    *,
    command: Sequence[str],
    cwd: Path,
    stdout_limit: int,
    stderr_limit: int,
    timeout: float,
    label: str,
) -> subprocess.CompletedProcess[bytes]:
    try:
        process = subprocess.Popen(
            tuple(command),
            cwd=cwd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except OSError as exc:
        raise SupervisorValidationError(f"{label} is unavailable") from exc
    if process.stdout is None or process.stderr is None:
        with suppress(OSError):
            process.kill()
        process.wait()
        raise SupervisorValidationError(f"{label} has no bounded output pipes")
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="benchmark-supervisor") as pool:
        stdout_future = pool.submit(
            _read_stream_bounded,
            process.stdout,
            maximum_bytes=stdout_limit,
            label=f"{label} stdout",
            process=process,
        )
        stderr_future = pool.submit(
            _read_stream_bounded,
            process.stderr,
            maximum_bytes=stderr_limit,
            label=f"{label} stderr",
            process=process,
        )
        try:
            returncode = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            with suppress(OSError):
                process.kill()
            process.wait()
            raise SupervisorValidationError(f"{label} timed out") from exc
        stdout = stdout_future.result()
        stderr = stderr_future.result()
    return subprocess.CompletedProcess(
        args=tuple(command),
        returncode=returncode,
        stdout=stdout,
        stderr=stderr,
    )


def _git_bytes(*args: str, maximum_bytes: int = _MAX_GIT_OUTPUT_BYTES) -> bytes:
    completed = _run_bounded_process(
        command=("git", *args),
        cwd=_REPOSITORY_ROOT,
        stdout_limit=maximum_bytes,
        stderr_limit=_MAX_STDERR_BYTES,
        timeout=_GIT_TIMEOUT_SECONDS,
        label="supervisor Git validation",
    )
    if completed.returncode != 0 or completed.stderr:
        raise SupervisorValidationError(f"supervisor Git validation failed: {' '.join(args)}")
    return completed.stdout


def _read_bounded_source(path: Path, *, label: str) -> bytes:
    if path.is_symlink():
        raise SupervisorValidationError(f"{label} cannot be a symlink")
    try:
        resolved = path.resolve(strict=True)
        if not resolved.is_file() or resolved.stat().st_size > _MAX_SOURCE_BYTES:
            raise SupervisorValidationError(f"{label} must be a bounded regular file")
        with resolved.open("rb") as stream:
            raw = stream.read(_MAX_SOURCE_BYTES + 1)
    except OSError as exc:
        raise SupervisorValidationError(f"{label} cannot be read") from exc
    if len(raw) > _MAX_SOURCE_BYTES:
        raise SupervisorValidationError(f"{label} exceeds its byte limit")
    return raw


def _validate_checked_in_source(*, source_ref: str) -> None:
    path = _REPOSITORY_ROOT / source_ref
    _git_bytes("ls-files", "--error-unmatch", "--", source_ref)
    head_source = _git_bytes(
        "show",
        f"HEAD:{source_ref}",
        maximum_bytes=_MAX_SOURCE_BYTES,
    )
    if _read_bounded_source(path, label=source_ref) != head_source:
        raise SupervisorValidationError(f"{source_ref} differs from the HEAD blob")


def _validate_release_environment(*, expected_head: str) -> None:
    if _GIT_OBJECT_RE.fullmatch(expected_head) is None:
        raise SupervisorValidationError("expected HEAD must be a Git object ID")
    actual_head = _git_bytes("rev-parse", "HEAD").decode("ascii").strip()
    if actual_head != expected_head:
        raise SupervisorValidationError("expected HEAD does not match the checked-out revision")
    dirty = _git_bytes("status", "--porcelain=v1", "-z", "--untracked-files=all")
    try:
        dirty_entries = tuple(item.decode("utf-8") for item in dirty.split(b"\0") if item)
    except UnicodeDecodeError as exc:
        raise SupervisorValidationError("dirty worktree paths must be UTF-8") from exc
    runtime_dirty = tuple(
        entry for entry in dirty_entries if not entry[3:].replace("\\", "/").startswith("docs/")
    )
    if runtime_dirty:
        raise SupervisorValidationError(
            "supervisor rejects runtime-relevant dirty source: " + ", ".join(runtime_dirty[:8])
        )
    for source_ref in (
        _CANDIDATE_REF,
        _SUPERVISOR_REF,
        _AUTHORITY_MODULE_REF,
        _OCR_AUTHORITY_MODULE_REF,
        _CI_WORKFLOW_REF,
    ):
        _validate_checked_in_source(source_ref=source_ref)


def validate_candidate_result_v1(
    *,
    raw: bytes,
    expected_operation: str,
    expected_head: str,
    candidate_exit_code: int,
    expected_private_runtime_context_sha256: str | None = None,
) -> dict[str, object]:
    payload = _decode_json_object(raw)
    operation = _expect_string(payload.get("operation"), label="candidate.operation")
    if operation != expected_operation:
        raise SupervisorValidationError("candidate operation does not match supervisor request")
    expected_keys = _SUMMARY_KEYS | _INVOCATION_KEYS
    if operation in ("run_single", "verify_single", "run_ocr_boundary", "verify_ocr_boundary"):
        expected_keys |= _SINGLE_KEYS
        if operation in ("run_ocr_boundary", "verify_ocr_boundary"):
            expected_keys |= _OCR_BOUNDARY_KEYS
    elif operation in ("run_comparison", "verify_comparison"):
        expected_keys |= _COMPARISON_KEYS
    else:
        raise SupervisorValidationError("candidate operation is not release-evaluable")
    _expect_exact_keys(payload, expected=expected_keys)
    if payload["schema_version"] != _CANDIDATE_SCHEMA:
        raise SupervisorValidationError("candidate result schema is unsupported")
    if payload["invocation_mode"] != _CANDIDATE_INVOCATION_MODE:
        raise SupervisorValidationError("candidate invocation mode is invalid")
    if payload["release_authority_status"] != _CANDIDATE_AUTHORITY_STATUS:
        raise SupervisorValidationError("candidate authority status is invalid")
    if payload["python_api_authority_status"] != _PYTHON_API_AUTHORITY_STATUS:
        raise SupervisorValidationError("candidate Python API authority status is invalid")
    code_sha = _expect_string(payload["code_sha"], label="candidate.code_sha")
    if code_sha != expected_head:
        raise SupervisorValidationError("candidate code SHA does not match expected HEAD")
    release_decision = _expect_string(
        payload["release_decision"],
        label="candidate.release_decision",
    )
    if release_decision not in ("pass", "fail"):
        raise SupervisorValidationError("candidate release decision is invalid")
    if payload["evaluation_status"] != release_decision:
        raise SupervisorValidationError("candidate evaluation status is inconsistent")
    expected_exit_code = _CANDIDATE_PASS_EXIT_CODE if release_decision == "pass" else 1
    if candidate_exit_code != expected_exit_code:
        raise SupervisorValidationError("candidate exit code is inconsistent with its decision")
    authority_scope = _expect_string_list(
        payload["authority_scope"],
        label="candidate.authority_scope",
    )
    expected_authority_scope = _EXPECTED_AUTHORITY_SCOPE_BY_OPERATION.get(operation)
    if expected_authority_scope is None or authority_scope != expected_authority_scope:
        raise SupervisorValidationError("candidate authority scope is invalid")
    if operation in ("run_ocr_boundary", "verify_ocr_boundary"):
        expected_context_sha256 = _expect_sha256(
            expected_private_runtime_context_sha256,
            label="supervisor.expected_private_runtime_context_sha256",
        )
        observed_context_sha256 = _expect_sha256(
            payload["private_runtime_context_sha256"],
            label="candidate.private_runtime_context_sha256",
        )
        if observed_context_sha256 != expected_context_sha256:
            raise SupervisorValidationError(
                "candidate private runtime context differs from supervisor binding"
            )
    elif expected_private_runtime_context_sha256 is not None:
        raise SupervisorValidationError(
            "private runtime context is not allowed for the selected operation"
        )
    corpus_count = _expect_int(payload["corpus_count"], label="candidate.corpus_count", minimum=1)
    corpus_ids = _expect_string_list(payload["corpus_ids"], label="candidate.corpus_ids")
    if corpus_count != len(corpus_ids):
        raise SupervisorValidationError("candidate corpus count is inconsistent")
    if operation in ("run_ocr_boundary", "verify_ocr_boundary"):
        if corpus_ids != _OCR_BOUNDARY_CORPUS_IDS:
            raise SupervisorValidationError("OCR authority candidate corpus identity drifted")
        if (
            _expect_string(payload["benchmark_id"], label="candidate.benchmark_id")
            != _OCR_BOUNDARY_BENCHMARK_ID
        ):
            raise SupervisorValidationError("OCR authority candidate benchmark identity drifted")
        if (
            _expect_string(
                payload["run_id"],
                label="candidate.run_id",
            )
            != f"ocr-authority-boundary-{expected_head[:12]}"
        ):
            raise SupervisorValidationError("OCR authority candidate run identity drifted")
        if (
            _expect_string(payload["executor_id"], label="candidate.executor_id")
            != _OCR_BOUNDARY_EXECUTOR_ID
        ):
            raise SupervisorValidationError("OCR authority candidate executor identity drifted")
        if (
            _expect_string(payload["threshold_set_id"], label="candidate.threshold_set_id")
            != _OCR_BOUNDARY_THRESHOLD_SET_ID
        ):
            raise SupervisorValidationError("OCR authority candidate threshold identity drifted")
    _expect_int(payload["metric_count"], label="candidate.metric_count", minimum=1)
    threshold_set_count = _expect_int(
        payload["threshold_set_count"],
        label="candidate.threshold_set_count",
        minimum=1,
    )
    threshold_set_sha256 = _expect_string_list(
        payload["threshold_set_sha256"],
        label="candidate.threshold_set_sha256",
    )
    if threshold_set_count != len(threshold_set_sha256):
        raise SupervisorValidationError("candidate threshold-set count is inconsistent")
    for index, value in enumerate(threshold_set_sha256):
        _expect_sha256(value, label=f"candidate.threshold_set_sha256[{index}]")
    nonclaims = _expect_string_list(payload["nonclaims"], label="candidate.nonclaims")
    if nonclaims != _EXPECTED_NONCLAIMS:
        raise SupervisorValidationError("candidate nonclaims are invalid")
    for key in (
        "metric_registry_sha256",
        "bundle_sha256",
        "report_sha256",
        "baseline_bundle_sha256",
        "candidate_bundle_sha256",
        "comparison_authority_bundle_sha256",
        "comparison_sha256",
    ):
        if key in payload:
            _expect_sha256(payload[key], label=f"candidate.{key}")
    if operation in (
        "run_single",
        "verify_single",
        "run_ocr_boundary",
        "verify_ocr_boundary",
    ):
        _validate_single_result_semantics(payload, release_decision=release_decision)
    else:
        _validate_comparison_result_semantics(payload, release_decision=release_decision)
    return payload


def _validate_single_result_semantics(
    payload: Mapping[str, object],
    *,
    release_decision: str,
) -> None:
    _expect_int(
        payload["artifact_binding_count"],
        label="candidate.artifact_binding_count",
    )
    authority_artifacts = _expect_string_list(
        payload["authority_artifacts"],
        label="candidate.authority_artifacts",
    )
    for index, value in enumerate(authority_artifacts):
        _expect_safe_ref(value, label=f"candidate.authority_artifacts[{index}]")
    if payload["comparison_comparable"] is not None:
        raise SupervisorValidationError("single candidate comparison_comparable must be null")
    if payload["dirty_worktree_state"] not in ("clean", "dirty"):
        raise SupervisorValidationError("candidate dirty worktree state is invalid")
    if payload["observation_kind"] != "observed_runtime":
        raise SupervisorValidationError("candidate observation kind is not release-authoritative")
    threshold_passed = _expect_bool(
        payload["threshold_passed"],
        label="candidate.threshold_passed",
    )
    if release_decision == "pass" and not threshold_passed:
        raise SupervisorValidationError("candidate pass is inconsistent with failed thresholds")


def _validate_comparison_result_semantics(
    payload: Mapping[str, object],
    *,
    release_decision: str,
) -> None:
    comparable = _expect_bool(
        payload["comparison_comparable"],
        label="candidate.comparison_comparable",
    )
    raw_refs = payload["comparison_regression_metric_refs"]
    if not isinstance(raw_refs, list) or len(raw_refs) > _MAX_RESULT_ITEMS:
        raise SupervisorValidationError(
            "candidate comparison regression refs must be a bounded list"
        )
    refs: list[tuple[str, str]] = []
    for index, value in enumerate(raw_refs):
        if not isinstance(value, dict):
            raise SupervisorValidationError(
                f"candidate comparison regression refs[{index}] must be an object"
            )
        ref = cast("dict[str, object]", value)
        _expect_exact_keys(ref, expected=frozenset({"metric_id", "slice_id"}))
        refs.append(
            (
                _expect_string(
                    ref["slice_id"],
                    label=f"candidate.comparison_regression_metric_refs[{index}].slice_id",
                ),
                _expect_string(
                    ref["metric_id"],
                    label=f"candidate.comparison_regression_metric_refs[{index}].metric_id",
                ),
            )
        )
    if len(refs) != len(set(refs)):
        raise SupervisorValidationError("candidate comparison regression refs contain duplicates")
    if release_decision == "pass" and (not comparable or refs):
        raise SupervisorValidationError(
            "candidate comparison pass is inconsistent with comparison evidence"
        )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Supervise a checked-in P6-G04A benchmark candidate process."
    )
    parser.add_argument("--expected-head", required=True)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--selftest-output", type=Path)
    action.add_argument("--verify-output", type=Path)
    action.add_argument("--selftest-comparison-output", type=Path)
    action.add_argument("--verify-comparison-output", type=Path)
    action.add_argument("--ocr-boundary-output", type=Path)
    action.add_argument("--verify-ocr-boundary-output", type=Path)
    parser.add_argument("--private-runtime-config", type=Path)
    parser.add_argument("--json", action="store_true")
    return parser


def _selected_action(args: argparse.Namespace) -> tuple[str, Path]:
    for action, operation in _ACTION_TO_OPERATION.items():
        attribute = action[2:].replace("-", "_")
        value = getattr(args, attribute)
        if isinstance(value, Path):
            return operation, value.resolve()
    raise SupervisorValidationError("supervisor action selection is invalid")


def _private_runtime_context_sha256(path: Path) -> str:
    if path.is_symlink():
        raise SupervisorValidationError("private runtime context cannot be a symlink")
    try:
        resolved = path.resolve(strict=True)
        stat = resolved.stat()
    except OSError as exc:
        raise SupervisorValidationError("private runtime context cannot be resolved") from exc
    if not resolved.is_file() or stat.st_size <= 0 or stat.st_size > 262_144:
        raise SupervisorValidationError(
            "private runtime context must be a bounded non-empty regular file"
        )
    digest = hashlib.sha256()
    size_bytes = 0
    try:
        with resolved.open("rb") as stream:
            while chunk := stream.read(65_536):
                size_bytes += len(chunk)
                if size_bytes > 262_144:
                    raise SupervisorValidationError(
                        "private runtime context exceeds its size limit"
                    )
                digest.update(chunk)
    except OSError as exc:
        raise SupervisorValidationError("private runtime context cannot be read") from exc
    if size_bytes != stat.st_size:
        raise SupervisorValidationError("private runtime context changed while being read")
    return digest.hexdigest()


def _supervise(
    *,
    expected_head: str,
    operation: str,
    action_path: Path,
    private_runtime_config: Path | None,
) -> dict[str, object]:
    action = next(key for key, value in _ACTION_TO_OPERATION.items() if value == operation)
    candidate_path = (_REPOSITORY_ROOT / _CANDIDATE_REF).resolve(strict=True)
    expected_context_sha256: str | None = None
    command = [
        sys.executable,
        "-I",
        str(candidate_path),
        action,
        str(action_path),
        "--json",
    ]
    if operation in ("run_ocr_boundary", "verify_ocr_boundary"):
        if private_runtime_config is None:
            raise SupervisorValidationError(
                "OCR authority operation requires --private-runtime-config"
            )
        expected_context_sha256 = _private_runtime_context_sha256(private_runtime_config)
        command.extend(
            (
                "--private-runtime-config",
                str(private_runtime_config.resolve(strict=True)),
            )
        )
    elif private_runtime_config is not None:
        raise SupervisorValidationError(
            "private runtime config is only valid for OCR authority operations"
        )
    completed = _run_bounded_process(
        command=tuple(command),
        cwd=_REPOSITORY_ROOT,
        stdout_limit=_MAX_RESULT_BYTES,
        stderr_limit=_MAX_STDERR_BYTES,
        timeout=_CANDIDATE_TIMEOUT_SECONDS,
        label="benchmark authority candidate",
    )
    if completed.stderr:
        raise SupervisorValidationError("candidate emitted unexpected stderr")
    payload = validate_candidate_result_v1(
        raw=completed.stdout,
        expected_operation=operation,
        expected_head=expected_head,
        candidate_exit_code=completed.returncode,
        expected_private_runtime_context_sha256=expected_context_sha256,
    )
    release_decision = cast("str", payload["release_decision"])
    result: dict[str, object] = {
        "candidate_exit_code": completed.returncode,
        "candidate_result_sha256": hashlib.sha256(completed.stdout).hexdigest(),
        "expected_head_sha": expected_head,
        "operation": operation,
        "release_authority_status": _SUPERVISED_AUTHORITY_STATUS,
        "release_decision": release_decision,
        "schema_version": _SUPERVISOR_SCHEMA,
    }
    if expected_context_sha256 is not None:
        result["private_runtime_context_sha256"] = expected_context_sha256
    return result


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = _build_parser().parse_args(argv)
        expected_head = cast("str", args.expected_head)
        _validate_release_environment(expected_head=expected_head)
        operation, action_path = _selected_action(args)
        result = _supervise(
            expected_head=expected_head,
            operation=operation,
            action_path=action_path,
            private_runtime_config=(
                args.private_runtime_config
                if isinstance(args.private_runtime_config, Path)
                else None
            ),
        )
    except (OSError, subprocess.SubprocessError, SupervisorValidationError) as exc:
        print(f"benchmark authority supervision failed: {exc}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(result, ensure_ascii=True, indent=2, sort_keys=True))
    else:
        print("Kernel-P-Phase6 P6-G04A supervised benchmark authority")
        print(f"operation: {result['operation']}")
        print(f"release_decision: {result['release_decision']}")
        print(f"release_authority_status: {result['release_authority_status']}")
    return 0 if result["release_decision"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
