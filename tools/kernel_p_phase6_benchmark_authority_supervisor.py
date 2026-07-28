from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Final, cast

_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[1]
_CANDIDATE_REF: Final[str] = "tools/kernel_p_phase6_benchmark_authority.py"
_SUPERVISOR_REF: Final[str] = "tools/kernel_p_phase6_benchmark_authority_supervisor.py"
_CI_WORKFLOW_REF: Final[str] = ".github/workflows/ci.yml"
_AUTHORITY_MODULE_REF: Final[str] = (
    "packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_benchmark_authority.py"
)
_CANDIDATE_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_candidate_result_v1"
_SUPERVISOR_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_supervisor_attestation_v1"
_CANDIDATE_INVOCATION_MODE: Final[str] = "checked_in_isolated_cli_candidate_v1"
_CANDIDATE_AUTHORITY_STATUS: Final[str] = "external_supervisor_attestation_required"
_SUPERVISED_AUTHORITY_STATUS: Final[str] = "external_supervisor_validated_v1"
_PYTHON_API_AUTHORITY_STATUS: Final[str] = "not_release_authoritative"
_CANDIDATE_PASS_EXIT_CODE: Final[int] = 3
_MAX_GIT_OUTPUT_BYTES: Final[int] = 8_000_000
_MAX_SOURCE_BYTES: Final[int] = 4_000_000
_MAX_RESULT_BYTES: Final[int] = 1_000_000
_CANDIDATE_TIMEOUT_SECONDS: Final[float] = 86_400.0
_GIT_OBJECT_RE: Final[re.Pattern[str]] = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")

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
_ACTION_TO_OPERATION: Final[dict[str, str]] = {
    "--selftest-output": "run_single",
    "--verify-output": "verify_single",
    "--selftest-comparison-output": "run_comparison",
    "--verify-comparison-output": "verify_comparison",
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


def _git_bytes(*args: str, maximum_bytes: int = _MAX_GIT_OUTPUT_BYTES) -> bytes:
    try:
        completed = subprocess.run(
            ("git", *args),
            cwd=_REPOSITORY_ROOT,
            check=False,
            capture_output=True,
        )
    except OSError as exc:
        raise SupervisorValidationError("supervisor Git validation is unavailable") from exc
    if completed.returncode != 0 or len(completed.stdout) > maximum_bytes:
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
        _CI_WORKFLOW_REF,
    ):
        _validate_checked_in_source(source_ref=source_ref)


def validate_candidate_result_v1(
    *,
    raw: bytes,
    expected_operation: str,
    expected_head: str,
    candidate_exit_code: int,
) -> dict[str, object]:
    payload = _decode_json_object(raw)
    operation = _expect_string(payload.get("operation"), label="candidate.operation")
    if operation != expected_operation:
        raise SupervisorValidationError("candidate operation does not match supervisor request")
    expected_keys = _SUMMARY_KEYS | _INVOCATION_KEYS
    if operation in ("run_single", "verify_single"):
        expected_keys |= _SINGLE_KEYS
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
    return payload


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
    parser.add_argument("--json", action="store_true")
    return parser


def _selected_action(args: argparse.Namespace) -> tuple[str, Path]:
    for action, operation in _ACTION_TO_OPERATION.items():
        attribute = action[2:].replace("-", "_")
        value = getattr(args, attribute)
        if isinstance(value, Path):
            return operation, value.resolve()
    raise SupervisorValidationError("supervisor action selection is invalid")


def _supervise(
    *,
    expected_head: str,
    operation: str,
    action_path: Path,
) -> dict[str, object]:
    action = next(key for key, value in _ACTION_TO_OPERATION.items() if value == operation)
    candidate_path = (_REPOSITORY_ROOT / _CANDIDATE_REF).resolve(strict=True)
    completed = subprocess.run(
        (
            sys.executable,
            "-I",
            str(candidate_path),
            action,
            str(action_path),
            "--json",
        ),
        cwd=_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        timeout=_CANDIDATE_TIMEOUT_SECONDS,
    )
    if completed.stderr:
        raise SupervisorValidationError("candidate emitted unexpected stderr")
    payload = validate_candidate_result_v1(
        raw=completed.stdout,
        expected_operation=operation,
        expected_head=expected_head,
        candidate_exit_code=completed.returncode,
    )
    release_decision = cast("str", payload["release_decision"])
    return {
        "candidate_exit_code": completed.returncode,
        "candidate_result_sha256": hashlib.sha256(completed.stdout).hexdigest(),
        "expected_head_sha": expected_head,
        "operation": operation,
        "release_authority_status": _SUPERVISED_AUTHORITY_STATUS,
        "release_decision": release_decision,
        "schema_version": _SUPERVISOR_SCHEMA,
    }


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
