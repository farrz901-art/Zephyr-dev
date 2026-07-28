from __future__ import annotations
import __future__

import ast
import hashlib
import inspect
import json
import os
import re
import subprocess
import sys
import time
import tracemalloc
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path, PurePosixPath, PureWindowsPath
from tempfile import TemporaryDirectory
from threading import Lock
from types import CodeType
from typing import Final, Literal, Protocol, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_DEFAULT_REGISTRY_PATH,
    load_data01_registry,
)

ObservationKind = Literal["observed_runtime", "fixture", "simulated", "imported"]
EvaluationRole = Literal["baseline", "candidate", "holdout", "fixture"]
CaseStatus = Literal["processed", "failed", "skipped", "timeout", "oom"]
MetricDirection = Literal["minimize", "maximize"]
MetricAggregation = Literal["mean", "ratio", "sum", "max"]
ThresholdOperator = Literal["lte", "gte", "eq"]
DirtyWorktreePolicy = Literal["require_clean", "record_dirty"]
DirtyWorktreeState = Literal["clean", "dirty"]
RawEvidencePolicy = Literal["hashes_and_refs_only", "internal_bounded"]
ReleaseDecisionStatus = Literal["pass", "fail"]
ArtifactEvidenceClass = Literal["output", "evidence"]

P6_G04A_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-G04A"
P6_G04A_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_G04A_METRIC_REGISTRY_PATH: Final[Path] = (
    P6_G04A_REPOSITORY_ROOT / "benchmarks" / "registry" / "kernel_p_phase6_metric_registry.json"
)
P6_G04A_THRESHOLD_REGISTRY_PATH: Final[Path] = (
    P6_G04A_REPOSITORY_ROOT / "benchmarks" / "registry" / "kernel_p_phase6_threshold_registry.json"
)
P6_G04A_THRESHOLD_REGISTRY_REF: Final[str] = (
    "benchmarks/registry/kernel_p_phase6_threshold_registry.json"
)
P6_G04A_AUTHORITY_MODULE_PATH: Final[Path] = Path(__file__).resolve()
P6_G04A_AUTHORITY_MODULE_REF: Final[str] = P6_G04A_AUTHORITY_MODULE_PATH.relative_to(
    P6_G04A_REPOSITORY_ROOT
).as_posix()
P6_G04A_RELEASE_AUTHORITY_CLI_REF: Final[str] = "tools/kernel_p_phase6_benchmark_authority.py"
P6_G04A_CANDIDATE_RESULT_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_candidate_result_v1"
P6_G04A_CANDIDATE_PASS_EXIT_CODE: Final[int] = 3
P6_G04A_CLI_INVOCATION_MODE: Final[str] = "checked_in_isolated_cli_candidate_v1"
P6_G04A_LOCAL_AUTHORITY_STATUS: Final[str] = "external_supervisor_attestation_required"
P6_G04A_PYTHON_API_AUTHORITY_STATUS: Final[str] = "not_release_authoritative"
P6_G04A_METRIC_REGISTRY_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_metric_registry_v1"
P6_G04A_THRESHOLD_REGISTRY_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_threshold_registry_v1"
P6_G04A_RUN_MANIFEST_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_run_manifest_v1"
P6_G04A_QUALITY_REPORT_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_quality_report_v1"
P6_G04A_COMPARISON_REPORT_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_comparison_report_v2"
P6_G04A_RELEASE_DECISION_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_release_decision_v1"
P6_G04A_COMPARISON_RELEASE_DECISION_SCHEMA: Final[str] = (
    "kernel_p_phase6_benchmark_comparison_release_decision_v2"
)
P6_G04A_AUTHORITY_BUNDLE_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_authority_bundle_v1"
P6_G04A_COMPARISON_AUTHORITY_BUNDLE_SCHEMA: Final[str] = (
    "kernel_p_phase6_benchmark_comparison_authority_bundle_v1"
)
P6_G04A_FRAMEWORK_EXECUTOR_ID: Final[str] = "p6-g04a-framework-selftest-v1"
P6_G04A_FRAMEWORK_EXECUTOR_REVISION: Final[str] = "1"
P6_Q01_OCR_BOUNDARY_EXECUTOR_ID: Final[str] = "p6-q01-ocr-authority-boundary-v1"
P6_Q01_OCR_BOUNDARY_EXECUTOR_REVISION: Final[str] = "1"
P6_Q01_OCR_BOUNDARY_AUTHORITY_SCOPE: Final[str] = "ocr_authority_boundary_only"
P6_Q01_OCR_BOUNDARY_BENCHMARK_ID: Final[str] = "p6-q01-ocr-authority-boundary"
P6_Q01_OCR_BOUNDARY_THRESHOLD_SET_ID: Final[str] = "p6-q01-ocr-authority-boundary-v1"
P6_Q01_OCR_BOUNDARY_CONTEXT_ID: Final[str] = "p6-q01-ocr-runtime"
P6_Q01_OCR_BOUNDARY_CONTEXT_REVISION: Final[str] = "1"
P6_Q01_OCR_AUTHORITY_MODULE_REF: Final[str] = (
    "packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_ocr_benchmark_authority.py"
)

_MAX_JSON_BYTES: Final[int] = 4_000_000
_MAX_CASES: Final[int] = 100_000
_MAX_METRICS: Final[int] = 512
_MAX_SLICES: Final[int] = 512
_MAX_ARTIFACT_REFS: Final[int] = 512
_MAX_ARTIFACT_TREE_ENTRIES: Final[int] = 1_024
_MAX_GIT_OUTPUT_BYTES: Final[int] = 8_000_000
_MAX_SOURCE_FILE_BYTES: Final[int] = 4_000_000
_MAX_PRIVATE_RUNTIME_CONTEXT_BYTES: Final[int] = 262_144
_MAX_DIRTY_PATHS: Final[int] = 4_096
_MAX_DIRTY_TOTAL_BYTES: Final[int] = 32_000_000
_MAX_CASE_MANIFEST_BYTES: Final[int] = 512_000_000
_MAX_CASE_MANIFEST_LINE_BYTES: Final[int] = 262_144
_ISOLATED_AUTHORITY_WORKER_ARGUMENT: Final[str] = "--isolated-authority-worker-v1"
_ISOLATED_AUTHORITY_WORKER_TIMEOUT_SECONDS: Final[float] = 86_400.0
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_GIT_OBJECT_RE: Final[re.Pattern[str]] = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9][a-z0-9._:-]{0,127}")
_SAFE_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+:-]{0,127}")
_SECRET_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:^|[._:/\\-])"
    r"(?:api[_-]?key|authorization|cookie|password|private[_-]?key|secret|token)"
    r"(?:$|[._:/\\-])",
    re.IGNORECASE,
)
_RUNTIME_MEASUREMENT_LOCK: Final[Lock] = Lock()
_NONCLAIMS: Final[tuple[str, ...]] = (
    "provider_quality_not_claimed",
    "parser_quality_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class BenchmarkAuthorityValidationError(ValueError):
    """Raised when benchmark authority facts are incomplete, unsafe, or inconsistent."""


def _canonical_json_bytes(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _sha256_payload(value: object) -> str:
    return hashlib.sha256(_canonical_json_bytes(value)).hexdigest()


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise BenchmarkAuthorityValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _decode_json_object(raw: bytes, *, label: str) -> dict[str, object]:
    if len(raw) > _MAX_JSON_BYTES:
        raise BenchmarkAuthorityValidationError(f"{label} exceeds the JSON size limit")
    try:
        decoded = raw.decode("utf-8")
        payload = cast(
            "object",
            json.loads(decoded, object_pairs_hook=_reject_duplicate_keys),
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BenchmarkAuthorityValidationError(f"{label} must be strict UTF-8 JSON") from exc
    if not isinstance(payload, dict):
        raise BenchmarkAuthorityValidationError(f"{label} must be a JSON object")
    return cast("dict[str, object]", payload)


def _read_json_object(path: Path, *, label: str) -> tuple[dict[str, object], bytes]:
    if path.is_symlink():
        raise BenchmarkAuthorityValidationError(f"{label} cannot be a symlink")
    try:
        if not path.is_file():
            raise BenchmarkAuthorityValidationError(f"{label} must be a regular file")
        if path.stat().st_size > _MAX_JSON_BYTES:
            raise BenchmarkAuthorityValidationError(f"{label} exceeds the JSON size limit")
        with path.open("rb") as stream:
            raw = stream.read(_MAX_JSON_BYTES + 1)
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(f"{label} cannot be read: {path}") from exc
    if len(raw) > _MAX_JSON_BYTES:
        raise BenchmarkAuthorityValidationError(f"{label} exceeds the JSON size limit")
    return _decode_json_object(raw, label=label), raw


def _read_regular_file_bounded(
    path: Path,
    *,
    label: str,
    maximum_bytes: int,
) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise BenchmarkAuthorityValidationError(f"{label} must be a regular non-symlink file")
    try:
        if path.stat().st_size > maximum_bytes:
            raise BenchmarkAuthorityValidationError(f"{label} exceeds its size limit")
        with path.open("rb") as stream:
            raw = stream.read(maximum_bytes + 1)
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(f"{label} cannot be read") from exc
    if len(raw) > maximum_bytes:
        raise BenchmarkAuthorityValidationError(f"{label} exceeds its size limit")
    return raw


def _git_bytes(*args: str, maximum_bytes: int = _MAX_GIT_OUTPUT_BYTES) -> bytes:
    process: subprocess.Popen[bytes] | None = None
    try:
        process = subprocess.Popen(
            ("git", *args),
            cwd=P6_G04A_REPOSITORY_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        if process.stdout is None:
            raise BenchmarkAuthorityValidationError("git authority check has no stdout")
        raw = process.stdout.read(maximum_bytes + 1)
        if len(raw) > maximum_bytes:
            process.kill()
            process.wait()
            raise BenchmarkAuthorityValidationError(
                f"git authority output exceeds its size limit: {' '.join(args)}"
            )
        if process.wait() != 0:
            raise BenchmarkAuthorityValidationError(
                f"git threshold/source authority check failed: {' '.join(args)}"
            )
        return raw
    except (OSError, subprocess.SubprocessError) as exc:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait()
        raise BenchmarkAuthorityValidationError(
            f"git threshold/source authority check failed: {' '.join(args)}"
        ) from exc


def _git_path_tuple(raw: bytes, *, label: str) -> tuple[str, ...]:
    try:
        paths = tuple(sorted(item.decode("utf-8") for item in raw.split(b"\0") if item))
    except UnicodeDecodeError as exc:
        raise BenchmarkAuthorityValidationError(f"{label} paths must be UTF-8") from exc
    if len(paths) > _MAX_DIRTY_PATHS:
        raise BenchmarkAuthorityValidationError(f"{label} exceeds the dirty-path limit")
    for path in paths:
        _validate_safe_ref(path, label=f"{label} path")
    return paths


def _dirty_worktree_paths_v1() -> tuple[str, ...]:
    tracked = _git_path_tuple(
        _git_bytes(
            "diff",
            "--name-only",
            "-z",
            "HEAD",
            maximum_bytes=_MAX_GIT_OUTPUT_BYTES,
        ),
        label="dirty tracked source",
    )
    untracked = _git_path_tuple(
        _git_bytes(
            "ls-files",
            "--others",
            "--exclude-standard",
            "-z",
            maximum_bytes=_MAX_GIT_OUTPUT_BYTES,
        ),
        label="dirty untracked source",
    )
    paths = tuple(sorted({*tracked, *untracked}))
    if len(paths) > _MAX_DIRTY_PATHS:
        raise BenchmarkAuthorityValidationError("worktree exceeds the dirty-path limit")
    return paths


def _require_release_eligible_worktree_v1() -> None:
    ineligible = tuple(path for path in _dirty_worktree_paths_v1() if not path.startswith("docs/"))
    if ineligible:
        raise BenchmarkAuthorityValidationError(
            "release authority rejects runtime-relevant dirty source: " + ", ".join(ineligible[:8])
        )


def _code_constant_payload(value: object) -> object:
    if isinstance(value, CodeType):
        return {"kind": "code", "value": _semantic_code_payload(value)}
    if value is None:
        return {"kind": "none"}
    if value is Ellipsis:
        return {"kind": "ellipsis"}
    if isinstance(value, bool):
        return {"kind": "bool", "value": value}
    if isinstance(value, int):
        return {"kind": "int", "value": str(value)}
    if isinstance(value, float):
        return {"kind": "float", "value": value.hex()}
    if isinstance(value, complex):
        return {
            "imag": value.imag.hex(),
            "kind": "complex",
            "real": value.real.hex(),
        }
    if isinstance(value, str):
        return {"kind": "str", "value": value}
    if isinstance(value, bytes):
        return {"kind": "bytes", "value": value.hex()}
    if isinstance(value, tuple):
        tuple_items = cast("tuple[object, ...]", value)
        return {
            "kind": "tuple",
            "value": [_code_constant_payload(item) for item in tuple_items],
        }
    if isinstance(value, frozenset):
        frozenset_items = cast("frozenset[object]", value)
        encoded = tuple(
            sorted(_canonical_json_bytes(_code_constant_payload(item)) for item in frozenset_items)
        )
        return {
            "kind": "frozenset",
            "value": [item.decode("utf-8") for item in encoded],
        }
    raise BenchmarkAuthorityValidationError(
        f"registered executor contains an unsupported code constant: {type(value).__name__}"
    )


def _semantic_code_payload(code: CodeType) -> dict[str, object]:
    return {
        "argcount": code.co_argcount,
        "cellvars": list(code.co_cellvars),
        "code": code.co_code.hex(),
        "consts": [_code_constant_payload(item) for item in code.co_consts],
        "exceptiontable": code.co_exceptiontable.hex(),
        "flags": code.co_flags,
        "freevars": list(code.co_freevars),
        "kwonlyargcount": code.co_kwonlyargcount,
        "name": code.co_name,
        "names": list(code.co_names),
        "nlocals": code.co_nlocals,
        "posonlyargcount": code.co_posonlyargcount,
        "qualname": code.co_qualname,
        "stacksize": code.co_stacksize,
        "varnames": list(code.co_varnames),
    }


def _semantic_code_sha256(code: CodeType) -> str:
    return _sha256_payload(_semantic_code_payload(code))


def _trusted_head_function_code_v1(
    *,
    source_ref: str,
    function_name: str,
) -> tuple[bytes, CodeType]:
    source_bytes = _git_bytes(
        "show",
        f"HEAD:{source_ref}",
        maximum_bytes=_MAX_SOURCE_FILE_BYTES,
    )
    try:
        source = source_bytes.decode("utf-8")
        tree = ast.parse(source, filename=source_ref)
    except (UnicodeDecodeError, SyntaxError) as exc:
        raise BenchmarkAuthorityValidationError(
            "registered executor HEAD source is not valid UTF-8 Python"
        ) from exc
    matches = tuple(
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function_name
    )
    if len(matches) != 1 or isinstance(matches[0], ast.AsyncFunctionDef):
        raise BenchmarkAuthorityValidationError(
            "registered executor HEAD source must contain one top-level function"
        )
    function_node = matches[0]
    if (
        function_node.decorator_list
        or function_node.args.defaults
        or any(default is not None for default in function_node.args.kw_defaults)
    ):
        raise BenchmarkAuthorityValidationError(
            "registered executor HEAD function cannot use decorators or defaults"
        )
    future_node = ast.ImportFrom(
        module="__future__",
        names=[ast.alias(name="annotations")],
        level=0,
    )
    module = ast.fix_missing_locations(
        ast.Module(body=[future_node, function_node], type_ignores=[])
    )
    namespace: dict[str, object] = {"__name__": __name__}
    try:
        compiled = compile(
            module,
            P6_G04A_AUTHORITY_MODULE_REF,
            "exec",
            flags=__future__.annotations.compiler_flag,
            dont_inherit=True,
        )
        exec(compiled, namespace)
    except (SyntaxError, TypeError) as exc:
        raise BenchmarkAuthorityValidationError(
            "registered executor HEAD function cannot be compiled"
        ) from exc
    trusted = namespace.get(function_name)
    if not inspect.isfunction(trusted):
        raise BenchmarkAuthorityValidationError(
            "registered executor HEAD function did not compile to a function"
        )
    return source_bytes, trusted.__code__


def _expect_exact_keys(
    value: Mapping[str, object],
    *,
    expected: frozenset[str],
    label: str,
) -> None:
    actual = frozenset(value)
    if actual != expected:
        raise BenchmarkAuthorityValidationError(
            f"{label} keys are invalid; missing={sorted(expected - actual)}, "
            f"extra={sorted(actual - expected)}"
        )


def _expect_string(
    value: object,
    *,
    label: str,
    maximum: int = 512,
) -> str:
    if not isinstance(value, str) or value == "" or len(value) > maximum:
        raise BenchmarkAuthorityValidationError(f"{label} must be a non-empty bounded string")
    return value


def _expect_identifier(value: object, *, label: str) -> str:
    result = _expect_string(value, label=label, maximum=128)
    if _IDENTIFIER_RE.fullmatch(result) is None:
        raise BenchmarkAuthorityValidationError(f"{label} must be a safe identifier")
    return result


def _expect_version(value: object, *, label: str) -> str:
    result = _expect_string(value, label=label, maximum=128)
    if _SAFE_VERSION_RE.fullmatch(result) is None:
        raise BenchmarkAuthorityValidationError(f"{label} must be a safe version")
    return result


def _expect_sha256(value: object, *, label: str) -> str:
    result = _expect_string(value, label=label, maximum=64)
    if _SHA256_RE.fullmatch(result) is None:
        raise BenchmarkAuthorityValidationError(f"{label} must be a lowercase SHA-256")
    return result


def _expect_bool(value: object, *, label: str) -> bool:
    if not isinstance(value, bool):
        raise BenchmarkAuthorityValidationError(f"{label} must be a boolean")
    return value


def _expect_git_object_id(value: object, *, label: str) -> str:
    if not isinstance(value, str) or _GIT_OBJECT_RE.fullmatch(value) is None:
        raise BenchmarkAuthorityValidationError(
            f"{label} must be a lowercase 40- or 64-character git object ID"
        )
    return value


def _expect_int(
    value: object,
    *,
    label: str,
    minimum: int = 0,
    maximum: int = 1_000_000_000_000,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise BenchmarkAuthorityValidationError(f"{label} must be a bounded integer")
    return value


def _expect_float(value: object, *, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise BenchmarkAuthorityValidationError(f"{label} must be numeric")
    result = float(value)
    if result != result or result in (float("inf"), float("-inf")):
        raise BenchmarkAuthorityValidationError(f"{label} must be finite")
    return result


def _expect_list(value: object, *, label: str, maximum: int) -> list[object]:
    if not isinstance(value, list):
        raise BenchmarkAuthorityValidationError(f"{label} must be a bounded list")
    result = cast("list[object]", value)
    if len(result) > maximum:
        raise BenchmarkAuthorityValidationError(f"{label} must be a bounded list")
    return result


def _expect_object(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise BenchmarkAuthorityValidationError(f"{label} must be an object")
    return cast("dict[str, object]", value)


def _expect_optional_float(value: object, *, label: str) -> float | None:
    return None if value is None else _expect_float(value, label=label)


def _expect_optional_string(value: object, *, label: str) -> str | None:
    return None if value is None else _expect_string(value, label=label, maximum=1000)


def _expect_string_tuple(
    value: object,
    *,
    label: str,
    maximum: int,
    identifiers: bool = False,
) -> tuple[str, ...]:
    raw = _expect_list(value, label=label, maximum=maximum)
    parsed = tuple(
        _expect_identifier(item, label=f"{label}[{index}]")
        if identifiers
        else _expect_string(item, label=f"{label}[{index}]")
        for index, item in enumerate(raw)
    )
    if len(set(parsed)) != len(parsed):
        raise BenchmarkAuthorityValidationError(f"{label} contains duplicates")
    return parsed


def _validate_safe_ref(value: str, *, label: str) -> None:
    if len(value) > 512 or _SECRET_RE.search(value) is not None:
        raise BenchmarkAuthorityValidationError(f"{label} is unsafe")
    windows = PureWindowsPath(value)
    posix = PurePosixPath(value)
    if (
        windows.is_absolute()
        or posix.is_absolute()
        or windows.drive != ""
        or ".." in windows.parts
        or ".." in posix.parts
        or "\\" in value
    ):
        raise BenchmarkAuthorityValidationError(
            f"{label} is unsafe; a relative non-traversing reference is required"
        )


def _validated_refs(values: Sequence[str], *, label: str) -> tuple[str, ...]:
    result = tuple(values)
    if len(result) > _MAX_ARTIFACT_REFS or len(set(result)) != len(result):
        raise BenchmarkAuthorityValidationError(f"{label} must be bounded and unique")
    for index, value in enumerate(result):
        _validate_safe_ref(value, label=f"{label}[{index}]")
    return result


def _scan_regular_file_refs_bounded(root: Path, *, label: str) -> tuple[str, ...]:
    if root.is_symlink() or not root.is_dir():
        raise BenchmarkAuthorityValidationError(f"{label} must be a regular directory")
    pending = [root]
    files: list[str] = []
    entry_count = 0
    while pending:
        directory = pending.pop()
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    entry_count += 1
                    if entry_count > _MAX_ARTIFACT_TREE_ENTRIES:
                        raise BenchmarkAuthorityValidationError(
                            f"{label} exceeds the bounded filesystem-entry limit"
                        )
                    if entry.is_symlink():
                        raise BenchmarkAuthorityValidationError(f"{label} contains a symlink")
                    path = Path(entry.path)
                    if entry.is_dir(follow_symlinks=False):
                        pending.append(path)
                    elif entry.is_file(follow_symlinks=False):
                        if len(files) >= _MAX_ARTIFACT_REFS:
                            raise BenchmarkAuthorityValidationError(
                                f"{label} exceeds the bounded artifact-file limit"
                            )
                        files.append(path.relative_to(root).as_posix())
                    else:
                        raise BenchmarkAuthorityValidationError(
                            f"{label} contains an unsupported filesystem entry"
                        )
        except OSError as exc:
            raise BenchmarkAuthorityValidationError(f"{label} cannot be enumerated") from exc
    return tuple(sorted(files))


def _bind_authority_file(
    *,
    authority_root: Path,
    relative_path: str,
) -> BenchmarkAuthorityFileBindingV1:
    _validate_safe_ref(relative_path, label="authority file ref")
    target = authority_root / relative_path
    if target.is_symlink() or not target.is_file():
        raise BenchmarkAuthorityValidationError(
            f"authority file is missing, not regular, or a symlink: {relative_path}"
        )
    resolved = target.resolve(strict=True)
    try:
        resolved.relative_to(authority_root)
    except ValueError as exc:
        raise BenchmarkAuthorityValidationError(
            f"authority file escapes authority root: {relative_path}"
        ) from exc
    digest = hashlib.sha256()
    size_bytes = 0
    with resolved.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size_bytes += len(chunk)
            if size_bytes > _MAX_JSON_BYTES:
                raise BenchmarkAuthorityValidationError(
                    f"authority file exceeds the JSON size limit: {relative_path}"
                )
    return BenchmarkAuthorityFileBindingV1(
        relative_path=relative_path,
        sha256=digest.hexdigest(),
        size_bytes=size_bytes,
    )


def _prepare_empty_artifact_root(path: Path) -> Path:
    if path.is_symlink():
        raise BenchmarkAuthorityValidationError("benchmark artifact_root cannot be a symlink")
    if path.exists():
        if not path.is_dir():
            raise BenchmarkAuthorityValidationError("benchmark artifact_root must be a directory")
        if any(path.iterdir()):
            raise BenchmarkAuthorityValidationError(
                "benchmark artifact_root must be empty to reject stale evidence"
            )
    else:
        path.mkdir(parents=True)
    return path.resolve(strict=True)


def _bind_observed_artifact(
    *,
    artifact_root: Path,
    relative_path: str,
    artifact_class: ArtifactEvidenceClass,
    case_id: str,
) -> BenchmarkArtifactBindingV1:
    _validate_safe_ref(relative_path, label="observed artifact ref")
    expected_prefix = f"cases/{case_id}/"
    if not relative_path.startswith(expected_prefix):
        raise BenchmarkAuthorityValidationError(
            f"case {case_id} artifact must stay under {expected_prefix}"
        )
    relative_parts = PurePosixPath(relative_path).parts
    target = artifact_root
    for part in relative_parts:
        target /= part
        if target.is_symlink():
            raise BenchmarkAuthorityValidationError(
                f"observed artifact path contains a symlink: {relative_path}"
            )
    if target.is_symlink() or not target.is_file():
        raise BenchmarkAuthorityValidationError(
            f"observed artifact is missing, not regular, or a symlink: {relative_path}"
        )
    resolved = target.resolve(strict=True)
    try:
        resolved.relative_to(artifact_root)
    except ValueError as exc:
        raise BenchmarkAuthorityValidationError(
            f"observed artifact escapes artifact_root: {relative_path}"
        ) from exc
    digest = hashlib.sha256()
    size_bytes = 0
    with resolved.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
            size_bytes += len(chunk)
    return BenchmarkArtifactBindingV1(
        relative_path=relative_path,
        artifact_class=artifact_class,
        sha256=digest.hexdigest(),
        size_bytes=size_bytes,
    )


def _validate_identifier(value: str, *, label: str) -> None:
    _expect_identifier(value, label=label)


def _validate_version(value: str, *, label: str) -> None:
    _expect_version(value, label=label)


def _validate_sha256(value: str, *, label: str) -> None:
    _expect_sha256(value, label=label)


def _validate_git_object_id(value: str, *, label: str) -> None:
    _expect_git_object_id(value, label=label)


@dataclass(frozen=True, slots=True)
class BenchmarkCorpusRefV1:
    dataset_id: str
    revision_or_release: str
    file_manifest_sha256: str
    splits: tuple[str, ...]
    selection_filter: tuple[str, ...]
    adapter_version: str
    public_artifact_allowed: bool
    known_contamination: tuple[str, ...]

    def __post_init__(self) -> None:
        _validate_identifier(self.dataset_id, label="corpus.dataset_id")
        _validate_version(self.revision_or_release, label="corpus.revision_or_release")
        _validate_sha256(self.file_manifest_sha256, label="corpus.file_manifest_sha256")
        if not self.splits or len(set(self.splits)) != len(self.splits):
            raise BenchmarkAuthorityValidationError("corpus splits must be non-empty and unique")
        if not self.selection_filter:
            raise BenchmarkAuthorityValidationError("corpus selection_filter must be non-empty")
        _validate_version(self.adapter_version, label="corpus.adapter_version")
        if not self.known_contamination:
            raise BenchmarkAuthorityValidationError("corpus contamination facts are required")

    def to_payload(self) -> dict[str, object]:
        return {
            "adapter_version": self.adapter_version,
            "dataset_id": self.dataset_id,
            "file_manifest_sha256": self.file_manifest_sha256,
            "known_contamination": list(self.known_contamination),
            "public_artifact_allowed": self.public_artifact_allowed,
            "revision_or_release": self.revision_or_release,
            "selection_filter": list(self.selection_filter),
            "splits": list(self.splits),
        }


@dataclass(frozen=True, slots=True)
class BenchmarkCaseRefV1:
    case_id: str
    corpus_id: str
    corpus_split: str
    evaluation_role: EvaluationRole
    slice_ids: tuple[str, ...]
    input_sha256: str
    ground_truth_sha256: str
    mandatory: bool = True

    def __post_init__(self) -> None:
        _validate_identifier(self.case_id, label="case.case_id")
        _validate_identifier(self.corpus_id, label="case.corpus_id")
        _validate_identifier(self.corpus_split, label="case.corpus_split")
        if self.evaluation_role not in ("baseline", "candidate", "holdout", "fixture"):
            raise BenchmarkAuthorityValidationError("case evaluation_role is invalid")
        if not self.slice_ids or len(set(self.slice_ids)) != len(self.slice_ids):
            raise BenchmarkAuthorityValidationError("case slice_ids must be non-empty and unique")
        for slice_id in self.slice_ids:
            _validate_identifier(slice_id, label="case.slice_id")
        _validate_sha256(self.input_sha256, label="case.input_sha256")
        _validate_sha256(self.ground_truth_sha256, label="case.ground_truth_sha256")

    def to_payload(self) -> dict[str, object]:
        return {
            "case_id": self.case_id,
            "corpus_id": self.corpus_id,
            "corpus_split": self.corpus_split,
            "evaluation_role": self.evaluation_role,
            "ground_truth_sha256": self.ground_truth_sha256,
            "input_sha256": self.input_sha256,
            "mandatory": self.mandatory,
            "slice_ids": list(self.slice_ids),
        }


@dataclass(frozen=True, slots=True)
class BenchmarkRuntimeProfileV1:
    profile_id: str
    provider_id: str
    provider_version: str
    model_id: str
    model_revision: str
    runtime_id: str
    runtime_version: str
    device: str
    os_name: str
    os_version: str
    python_version: str
    cpu: str
    gpu: str
    ram_mb: int
    vram_mb: int
    deterministic_settings: tuple[str, ...]
    library_versions: tuple[str, ...]

    def __post_init__(self) -> None:
        for label, value in (
            ("profile_id", self.profile_id),
            ("provider_id", self.provider_id),
            ("model_id", self.model_id),
            ("runtime_id", self.runtime_id),
        ):
            _validate_identifier(value, label=f"runtime_profile.{label}")
        for label, value in (
            ("provider_version", self.provider_version),
            ("model_revision", self.model_revision),
            ("runtime_version", self.runtime_version),
            ("os_name", self.os_name),
            ("os_version", self.os_version),
            ("python_version", self.python_version),
        ):
            _validate_version(value, label=f"runtime_profile.{label}")
        for label, value in (("device", self.device), ("cpu", self.cpu), ("gpu", self.gpu)):
            if _SECRET_RE.search(value) is not None or len(value) > 256:
                raise BenchmarkAuthorityValidationError(f"runtime_profile.{label} is unsafe")
        if self.ram_mb < 0 or self.vram_mb < 0:
            raise BenchmarkAuthorityValidationError("runtime memory facts cannot be negative")
        if not self.deterministic_settings or not self.library_versions:
            raise BenchmarkAuthorityValidationError(
                "runtime deterministic settings and library versions are required"
            )
        for value in (*self.deterministic_settings, *self.library_versions):
            if len(value) > 256 or _SECRET_RE.search(value) is not None:
                raise BenchmarkAuthorityValidationError("runtime profile facts are unsafe")

    def to_payload(self) -> dict[str, object]:
        return {
            "cpu": self.cpu,
            "deterministic_settings": list(self.deterministic_settings),
            "device": self.device,
            "gpu": self.gpu,
            "library_versions": list(self.library_versions),
            "model_id": self.model_id,
            "model_revision": self.model_revision,
            "os_name": self.os_name,
            "os_version": self.os_version,
            "profile_id": self.profile_id,
            "provider_id": self.provider_id,
            "provider_version": self.provider_version,
            "python_version": self.python_version,
            "ram_mb": self.ram_mb,
            "runtime_id": self.runtime_id,
            "runtime_version": self.runtime_version,
            "vram_mb": self.vram_mb,
        }

    @property
    def sha256(self) -> str:
        return _sha256_payload(self.to_payload())


@dataclass(frozen=True, slots=True)
class BenchmarkSourceIdentityV1:
    code_sha: str
    dependency_lock_sha256: str
    dirty_worktree_policy: DirtyWorktreePolicy
    dirty_worktree_state: DirtyWorktreeState
    dirty_worktree_sha256: str | None

    def __post_init__(self) -> None:
        _validate_git_object_id(self.code_sha, label="source_identity.code_sha")
        _validate_sha256(
            self.dependency_lock_sha256,
            label="source_identity.dependency_lock_sha256",
        )
        if self.dirty_worktree_policy not in ("require_clean", "record_dirty"):
            raise BenchmarkAuthorityValidationError("dirty worktree policy is invalid")
        if self.dirty_worktree_state not in ("clean", "dirty"):
            raise BenchmarkAuthorityValidationError("dirty worktree state is invalid")
        if self.dirty_worktree_policy == "require_clean" and self.dirty_worktree_state != "clean":
            raise BenchmarkAuthorityValidationError("require_clean rejects dirty source")
        if self.dirty_worktree_state == "dirty":
            if self.dirty_worktree_policy != "record_dirty" or self.dirty_worktree_sha256 is None:
                raise BenchmarkAuthorityValidationError("dirty source requires a recorded digest")
            _validate_sha256(
                self.dirty_worktree_sha256,
                label="source_identity.dirty_worktree_sha256",
            )
        elif self.dirty_worktree_sha256 is not None:
            raise BenchmarkAuthorityValidationError("clean source cannot carry a dirty digest")

    def to_payload(self) -> dict[str, object]:
        return {
            "code_sha": self.code_sha,
            "dependency_lock_sha256": self.dependency_lock_sha256,
            "dirty_worktree_policy": self.dirty_worktree_policy,
            "dirty_worktree_sha256": self.dirty_worktree_sha256,
            "dirty_worktree_state": self.dirty_worktree_state,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkPrivateRuntimeContextBindingV1:
    context_id: str
    revision: str
    config_sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        _validate_identifier(self.context_id, label="runtime_context.context_id")
        _validate_version(self.revision, label="runtime_context.revision")
        _validate_sha256(self.config_sha256, label="runtime_context.config_sha256")
        if self.size_bytes <= 0 or self.size_bytes > _MAX_PRIVATE_RUNTIME_CONTEXT_BYTES:
            raise BenchmarkAuthorityValidationError(
                "private runtime context size is outside its bounded contract"
            )

    def to_payload(self) -> dict[str, object]:
        return {
            "config_sha256": self.config_sha256,
            "context_id": self.context_id,
            "revision": self.revision,
            "size_bytes": self.size_bytes,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkPrivateRuntimeContextV1:
    binding: BenchmarkPrivateRuntimeContextBindingV1
    config_path: Path

    def __post_init__(self) -> None:
        if self.config_path.is_symlink():
            raise BenchmarkAuthorityValidationError("private runtime context cannot be a symlink")
        try:
            resolved = self.config_path.resolve(strict=True)
            stat = resolved.stat()
        except OSError as exc:
            raise BenchmarkAuthorityValidationError(
                "private runtime context cannot be resolved"
            ) from exc
        if not resolved.is_file() or stat.st_size != self.binding.size_bytes:
            raise BenchmarkAuthorityValidationError("private runtime context file binding drifted")
        raw = _read_regular_file_bounded(
            resolved,
            label="private runtime context",
            maximum_bytes=_MAX_PRIVATE_RUNTIME_CONTEXT_BYTES,
        )
        if len(raw) != self.binding.size_bytes:
            raise BenchmarkAuthorityValidationError("private runtime context file binding drifted")
        digest = hashlib.sha256(raw).hexdigest()
        if digest != self.binding.config_sha256:
            raise BenchmarkAuthorityValidationError(
                "private runtime context content binding drifted"
            )
        object.__setattr__(self, "config_path", resolved)


def load_private_runtime_context_v1(
    *,
    config_path: Path,
    context_id: str,
    revision: str,
) -> BenchmarkPrivateRuntimeContextV1:
    _validate_identifier(context_id, label="runtime_context.context_id")
    _validate_version(revision, label="runtime_context.revision")
    if config_path.is_symlink():
        raise BenchmarkAuthorityValidationError("private runtime context cannot be a symlink")
    try:
        resolved = config_path.resolve(strict=True)
        stat = resolved.stat()
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "private runtime context cannot be resolved"
        ) from exc
    if (
        not resolved.is_file()
        or stat.st_size <= 0
        or stat.st_size > _MAX_PRIVATE_RUNTIME_CONTEXT_BYTES
    ):
        raise BenchmarkAuthorityValidationError(
            "private runtime context must be a bounded non-empty regular file"
        )
    raw = _read_regular_file_bounded(
        resolved,
        label="private runtime context",
        maximum_bytes=_MAX_PRIVATE_RUNTIME_CONTEXT_BYTES,
    )
    if len(raw) != stat.st_size:
        raise BenchmarkAuthorityValidationError("private runtime context changed while being read")
    binding = BenchmarkPrivateRuntimeContextBindingV1(
        context_id=context_id,
        revision=revision,
        config_sha256=hashlib.sha256(raw).hexdigest(),
        size_bytes=len(raw),
    )
    return BenchmarkPrivateRuntimeContextV1(binding=binding, config_path=resolved)


@dataclass(frozen=True, slots=True)
class BenchmarkExecutorBindingV1:
    executor_id: str
    revision: str
    module: str
    qualname: str
    source_ref: str
    source_sha256: str
    code_sha256: str
    private_runtime_context: BenchmarkPrivateRuntimeContextBindingV1 | None = None

    def __post_init__(self) -> None:
        _validate_identifier(self.executor_id, label="executor_binding.executor_id")
        _validate_version(self.revision, label="executor_binding.revision")
        if (
            self.module == ""
            or len(self.module) > 256
            or any(
                part == "" or _IDENTIFIER_RE.fullmatch(part) is None
                for part in self.module.split(".")
            )
        ):
            raise BenchmarkAuthorityValidationError("executor binding module is invalid")
        if (
            self.qualname == ""
            or len(self.qualname) > 256
            or "<" in self.qualname
            or ">" in self.qualname
            or _SECRET_RE.search(self.qualname) is not None
        ):
            raise BenchmarkAuthorityValidationError("executor binding qualname is unsafe")
        _validate_safe_ref(self.source_ref, label="executor_binding.source_ref")
        _validate_sha256(self.source_sha256, label="executor_binding.source_sha256")
        _validate_sha256(self.code_sha256, label="executor_binding.code_sha256")

    def to_payload(self) -> dict[str, object]:
        return {
            "code_sha256": self.code_sha256,
            "executor_id": self.executor_id,
            "module": self.module,
            "qualname": self.qualname,
            "revision": self.revision,
            "source_ref": self.source_ref,
            "source_sha256": self.source_sha256,
            "private_runtime_context": (
                None
                if self.private_runtime_context is None
                else self.private_runtime_context.to_payload()
            ),
        }


def build_repository_source_identity_v1() -> BenchmarkSourceIdentityV1:
    code_sha = _git_bytes("rev-parse", "HEAD").decode("ascii").strip()
    dependency_lock_sha256 = hashlib.sha256(
        _read_regular_file_bounded(
            P6_G04A_REPOSITORY_ROOT / "uv.lock",
            label="dependency lock",
            maximum_bytes=_MAX_SOURCE_FILE_BYTES,
        )
    ).hexdigest()
    status = _git_bytes("status", "--porcelain=v1", "-z", "--untracked-files=all")
    if not status:
        return BenchmarkSourceIdentityV1(
            code_sha=code_sha,
            dependency_lock_sha256=dependency_lock_sha256,
            dirty_worktree_policy="require_clean",
            dirty_worktree_state="clean",
            dirty_worktree_sha256=None,
        )
    digest = hashlib.sha256()
    digest.update(status)
    digest.update(
        _git_bytes(
            "diff",
            "--binary",
            "HEAD",
            maximum_bytes=_MAX_DIRTY_TOTAL_BYTES,
        )
    )
    untracked = _git_path_tuple(
        _git_bytes(
            "ls-files",
            "--others",
            "--exclude-standard",
            "-z",
            maximum_bytes=_MAX_GIT_OUTPUT_BYTES,
        ),
        label="dirty untracked source",
    )
    total_untracked_bytes = 0
    for relative_path in untracked:
        path = P6_G04A_REPOSITORY_ROOT / relative_path
        raw = _read_regular_file_bounded(
            path,
            label=f"dirty untracked source {relative_path}",
            maximum_bytes=_MAX_SOURCE_FILE_BYTES,
        )
        total_untracked_bytes += len(raw)
        if total_untracked_bytes > _MAX_DIRTY_TOTAL_BYTES:
            raise BenchmarkAuthorityValidationError(
                "dirty untracked source exceeds the total byte limit"
            )
        digest.update(relative_path.encode("utf-8"))
        digest.update(raw)
    return BenchmarkSourceIdentityV1(
        code_sha=code_sha,
        dependency_lock_sha256=dependency_lock_sha256,
        dirty_worktree_policy="record_dirty",
        dirty_worktree_state="dirty",
        dirty_worktree_sha256=digest.hexdigest(),
    )


def validate_benchmark_candidate_cli_v1(
    *,
    source_path: Path,
    isolated_process: bool,
) -> str:
    expected_path = P6_G04A_REPOSITORY_ROOT / P6_G04A_RELEASE_AUTHORITY_CLI_REF
    if not isolated_process:
        raise BenchmarkAuthorityValidationError(
            "benchmark candidate CLI must run under Python isolated mode"
        )
    for path, label in (
        (source_path, "CLI source"),
        (expected_path, "expected CLI source"),
    ):
        if path.is_symlink():
            raise BenchmarkAuthorityValidationError(
                f"benchmark candidate {label} cannot be a symlink"
            )
    try:
        resolved_source = source_path.resolve(strict=True)
        resolved_expected = expected_path.resolve(strict=True)
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "benchmark candidate CLI source cannot be resolved"
        ) from exc
    if resolved_source != resolved_expected:
        raise BenchmarkAuthorityValidationError(
            "benchmark candidate requires the fixed checked-in CLI source"
        )
    _git_bytes(
        "ls-files",
        "--error-unmatch",
        "--",
        P6_G04A_RELEASE_AUTHORITY_CLI_REF,
    )
    head_source = _git_bytes(
        "show",
        f"HEAD:{P6_G04A_RELEASE_AUTHORITY_CLI_REF}",
        maximum_bytes=_MAX_SOURCE_FILE_BYTES,
    )
    current_source = _read_regular_file_bounded(
        resolved_source,
        label="benchmark candidate CLI source",
        maximum_bytes=_MAX_SOURCE_FILE_BYTES,
    )
    if current_source != head_source:
        raise BenchmarkAuthorityValidationError(
            "benchmark candidate CLI source differs from the HEAD blob"
        )
    return P6_G04A_CLI_INVOCATION_MODE


@dataclass(frozen=True, slots=True)
class BenchmarkArtifactBindingV1:
    relative_path: str
    artifact_class: ArtifactEvidenceClass
    sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        _validate_safe_ref(self.relative_path, label="artifact_binding.relative_path")
        if self.artifact_class not in ("output", "evidence"):
            raise BenchmarkAuthorityValidationError("artifact binding class is invalid")
        _validate_sha256(self.sha256, label="artifact_binding.sha256")
        if self.size_bytes < 0:
            raise BenchmarkAuthorityValidationError("artifact binding size cannot be negative")

    def to_payload(self) -> dict[str, object]:
        return {
            "artifact_class": self.artifact_class,
            "relative_path": self.relative_path,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkMetricDefinitionV1:
    metric_id: str
    revision: str
    unit: str
    direction: MetricDirection
    aggregation: MetricAggregation
    hard_gate: bool
    minimum_value: float | None
    maximum_value: float | None
    description: str

    def __post_init__(self) -> None:
        _validate_identifier(self.metric_id, label="metric.metric_id")
        _validate_version(self.revision, label="metric.revision")
        _validate_identifier(self.unit, label="metric.unit")
        if self.direction not in ("minimize", "maximize"):
            raise BenchmarkAuthorityValidationError("metric direction is invalid")
        if self.aggregation not in ("mean", "ratio", "sum", "max"):
            raise BenchmarkAuthorityValidationError("metric aggregation is invalid")
        if (
            self.minimum_value is not None
            and self.maximum_value is not None
            and self.minimum_value > self.maximum_value
        ):
            raise BenchmarkAuthorityValidationError("metric value bounds are invalid")
        for label, value in (
            ("minimum_value", self.minimum_value),
            ("maximum_value", self.maximum_value),
        ):
            if value is not None:
                _expect_float(value, label=f"metric.{label}")
        if self.description == "" or len(self.description) > 1000:
            raise BenchmarkAuthorityValidationError("metric description is invalid")

    def validate_value(self, value: float) -> None:
        if value != value or value in (float("inf"), float("-inf")):
            raise BenchmarkAuthorityValidationError(f"{self.metric_id} must be finite")
        if self.minimum_value is not None and value < self.minimum_value:
            raise BenchmarkAuthorityValidationError(f"{self.metric_id} is below its minimum")
        if self.maximum_value is not None and value > self.maximum_value:
            raise BenchmarkAuthorityValidationError(f"{self.metric_id} exceeds its maximum")

    def to_payload(self) -> dict[str, object]:
        return {
            "aggregation": self.aggregation,
            "description": self.description,
            "direction": self.direction,
            "hard_gate": self.hard_gate,
            "maximum_value": self.maximum_value,
            "metric_id": self.metric_id,
            "minimum_value": self.minimum_value,
            "revision": self.revision,
            "unit": self.unit,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkMetricRegistryV1:
    registry_id: str
    revision: str
    metrics: tuple[BenchmarkMetricDefinitionV1, ...]
    nonclaims: tuple[str, ...]
    registry_sha256: str
    source_path: Path | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        _validate_identifier(self.registry_id, label="metric_registry.registry_id")
        _validate_version(self.revision, label="metric_registry.revision")
        metric_ids = tuple(metric.metric_id for metric in self.metrics)
        if (
            not metric_ids
            or metric_ids != tuple(sorted(metric_ids))
            or len(metric_ids) != len(set(metric_ids))
        ):
            raise BenchmarkAuthorityValidationError(
                "metric registry metrics must be non-empty, unique, and deterministically ordered"
            )
        if not self.nonclaims or len(self.nonclaims) != len(set(self.nonclaims)):
            raise BenchmarkAuthorityValidationError(
                "metric registry nonclaims must be non-empty and unique"
            )
        _validate_sha256(self.registry_sha256, label="metric_registry.registry_sha256")

    def by_id(self, metric_id: str) -> BenchmarkMetricDefinitionV1:
        for metric in self.metrics:
            if metric.metric_id == metric_id:
                return metric
        raise BenchmarkAuthorityValidationError(f"unknown benchmark metric: {metric_id}")


@dataclass(frozen=True, slots=True)
class BenchmarkThresholdRuleV1:
    metric_id: str
    operator: ThresholdOperator
    value: float
    mandatory_slices: tuple[str, ...]
    hard_gate: bool

    def __post_init__(self) -> None:
        _validate_identifier(self.metric_id, label="threshold.metric_id")
        if self.operator not in ("lte", "gte", "eq"):
            raise BenchmarkAuthorityValidationError("threshold operator is invalid")
        if not self.mandatory_slices or len(set(self.mandatory_slices)) != len(
            self.mandatory_slices
        ):
            raise BenchmarkAuthorityValidationError(
                "threshold mandatory_slices must be non-empty and unique"
            )
        for slice_id in self.mandatory_slices:
            _validate_identifier(slice_id, label="threshold.mandatory_slice")
        _expect_float(self.value, label="threshold.value")

    def passes(self, observed: float) -> bool:
        if self.operator == "lte":
            return observed <= self.value
        if self.operator == "gte":
            return observed >= self.value
        return observed == self.value

    def to_payload(self) -> dict[str, object]:
        return {
            "hard_gate": self.hard_gate,
            "mandatory_slices": list(self.mandatory_slices),
            "metric_id": self.metric_id,
            "operator": self.operator,
            "value": self.value,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkThresholdSetV1:
    threshold_set_id: str
    revision: str
    status: Literal["frozen"]
    authority_scope: str
    evaluation_role: EvaluationRole
    metric_registry_sha256: str
    case_set_sha256: str
    allowed_runtime_profile_sha256: str
    frozen_before_code_sha: str
    rules: tuple[BenchmarkThresholdRuleV1, ...]
    max_failed_cases: int
    max_skipped_cases: int
    max_timeout_cases: int
    max_oom_cases: int
    change_reason: str
    historical_distribution_ref: str
    regression_impact: str
    nonclaims: tuple[str, ...]
    threshold_set_sha256: str

    def __post_init__(self) -> None:
        _validate_identifier(self.threshold_set_id, label="threshold_set.id")
        _validate_version(self.revision, label="threshold_set.revision")
        if self.status != "frozen":
            raise BenchmarkAuthorityValidationError("threshold set must be frozen")
        _validate_identifier(self.authority_scope, label="threshold_set.authority_scope")
        if self.evaluation_role not in ("baseline", "candidate", "holdout", "fixture"):
            raise BenchmarkAuthorityValidationError("threshold evaluation role is invalid")
        for label, value in (
            ("metric_registry_sha256", self.metric_registry_sha256),
            ("case_set_sha256", self.case_set_sha256),
            ("allowed_runtime_profile_sha256", self.allowed_runtime_profile_sha256),
            ("threshold_set_sha256", self.threshold_set_sha256),
        ):
            _validate_sha256(value, label=f"threshold_set.{label}")
        _validate_git_object_id(
            self.frozen_before_code_sha,
            label="threshold_set.frozen_before_code_sha",
        )
        if not self.rules:
            raise BenchmarkAuthorityValidationError("threshold rules cannot be empty")
        metric_ids = [rule.metric_id for rule in self.rules]
        if len(set(metric_ids)) != len(metric_ids):
            raise BenchmarkAuthorityValidationError("threshold rules contain duplicate metrics")
        for cap in (
            self.max_failed_cases,
            self.max_skipped_cases,
            self.max_timeout_cases,
            self.max_oom_cases,
        ):
            if cap < 0:
                raise BenchmarkAuthorityValidationError("threshold status caps cannot be negative")
        for governance_fact in (
            self.change_reason,
            self.historical_distribution_ref,
            self.regression_impact,
        ):
            if governance_fact == "" or len(governance_fact) > 1000:
                raise BenchmarkAuthorityValidationError("threshold governance facts are required")
        if self.threshold_set_sha256 != _sha256_payload(self.identity_payload()):
            raise BenchmarkAuthorityValidationError("threshold set semantic SHA256 drifted")

    def identity_payload(self) -> dict[str, object]:
        return {
            "allowed_runtime_profile_sha256": self.allowed_runtime_profile_sha256,
            "authority_scope": self.authority_scope,
            "case_set_sha256": self.case_set_sha256,
            "change_reason": self.change_reason,
            "evaluation_role": self.evaluation_role,
            "frozen_before_code_sha": self.frozen_before_code_sha,
            "historical_distribution_ref": self.historical_distribution_ref,
            "max_failed_cases": self.max_failed_cases,
            "max_oom_cases": self.max_oom_cases,
            "max_skipped_cases": self.max_skipped_cases,
            "max_timeout_cases": self.max_timeout_cases,
            "metric_registry_sha256": self.metric_registry_sha256,
            "nonclaims": list(self.nonclaims),
            "regression_impact": self.regression_impact,
            "revision": self.revision,
            "rules": [rule.to_payload() for rule in self.rules],
            "status": self.status,
            "threshold_set_id": self.threshold_set_id,
        }

    def frozen_definition_payload(self) -> dict[str, object]:
        return {
            key: value
            for key, value in self.identity_payload().items()
            if key != "frozen_before_code_sha"
        }


@dataclass(frozen=True, slots=True)
class BenchmarkMetricObservationV1:
    metric_id: str
    value: float
    numerator: float | None = None
    denominator: float | None = None

    def __post_init__(self) -> None:
        _validate_identifier(self.metric_id, label="metric_observation.metric_id")
        _expect_float(self.value, label="metric_observation.value")
        if self.numerator is not None:
            _expect_float(self.numerator, label="metric_observation.numerator")
        if self.denominator is not None:
            _expect_float(self.denominator, label="metric_observation.denominator")

    def to_payload(self) -> dict[str, object]:
        return {
            "denominator": self.denominator,
            "metric_id": self.metric_id,
            "numerator": self.numerator,
            "value": self.value,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkCaseObservationV1:
    status: CaseStatus
    metrics: tuple[BenchmarkMetricObservationV1, ...]
    artifact_size_bytes: int
    output_refs: tuple[str, ...]
    evidence_refs: tuple[str, ...]
    failure_reason: str | None = None

    def __post_init__(self) -> None:
        if self.status not in ("processed", "failed", "skipped", "timeout", "oom"):
            raise BenchmarkAuthorityValidationError("case observation status is invalid")
        if self.artifact_size_bytes < 0:
            raise BenchmarkAuthorityValidationError("case artifact size cannot be negative")
        _validated_refs(self.output_refs, label="case.output_refs")
        _validated_refs(self.evidence_refs, label="case.evidence_refs")
        if self.status == "processed" and self.failure_reason is not None:
            raise BenchmarkAuthorityValidationError("processed case cannot carry a failure reason")
        if self.status != "processed" and (
            self.failure_reason is None or self.failure_reason == ""
        ):
            raise BenchmarkAuthorityValidationError("non-processed case requires a failure reason")
        metric_ids = [metric.metric_id for metric in self.metrics]
        if len(metric_ids) != len(set(metric_ids)):
            raise BenchmarkAuthorityValidationError("case observation has duplicate metrics")


@dataclass(frozen=True, slots=True)
class BenchmarkRunManifestV1:
    benchmark_id: str
    run_id: str
    observation_kind: ObservationKind
    evaluation_role: EvaluationRole
    source_identity: BenchmarkSourceIdentityV1
    corpus_refs: tuple[BenchmarkCorpusRefV1, ...]
    case_refs: tuple[BenchmarkCaseRefV1, ...]
    runtime_profile: BenchmarkRuntimeProfileV1
    executor_binding: BenchmarkExecutorBindingV1 | None
    metric_registry_sha256: str
    threshold_set_id: str
    threshold_revision: str
    threshold_set_sha256: str
    raw_evidence_policy: RawEvidencePolicy
    artifact_refs: tuple[str, ...]
    artifact_bindings: tuple[BenchmarkArtifactBindingV1, ...]
    nonclaims: tuple[str, ...]
    run_manifest_sha256: str

    def __post_init__(self) -> None:
        _validate_identifier(self.benchmark_id, label="run_manifest.benchmark_id")
        _validate_identifier(self.run_id, label="run_manifest.run_id")
        if self.observation_kind not in ("observed_runtime", "fixture", "simulated", "imported"):
            raise BenchmarkAuthorityValidationError("run manifest observation_kind is invalid")
        if self.evaluation_role not in ("baseline", "candidate", "holdout", "fixture"):
            raise BenchmarkAuthorityValidationError("run manifest evaluation_role is invalid")
        _validate_sha256(
            self.metric_registry_sha256,
            label="run_manifest.metric_registry_sha256",
        )
        _validate_identifier(self.threshold_set_id, label="run_manifest.threshold_set_id")
        _validate_version(self.threshold_revision, label="run_manifest.threshold_revision")
        _validate_sha256(
            self.threshold_set_sha256,
            label="run_manifest.threshold_set_sha256",
        )
        if self.raw_evidence_policy not in ("hashes_and_refs_only", "internal_bounded"):
            raise BenchmarkAuthorityValidationError("run manifest raw evidence policy is invalid")
        if self.artifact_refs != tuple(sorted(self.artifact_refs)):
            raise BenchmarkAuthorityValidationError(
                "run manifest artifact refs must use deterministic ordering"
            )
        _validated_refs(self.artifact_refs, label="run_manifest.artifact_refs")
        binding_refs = tuple(binding.relative_path for binding in self.artifact_bindings)
        if binding_refs != self.artifact_refs:
            raise BenchmarkAuthorityValidationError(
                "run manifest artifact bindings must match sorted artifact refs"
            )
        if self.nonclaims != _NONCLAIMS:
            raise BenchmarkAuthorityValidationError("run manifest nonclaims drifted")
        _validate_sha256(self.run_manifest_sha256, label="run_manifest.run_manifest_sha256")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "artifact_bindings": [binding.to_payload() for binding in self.artifact_bindings],
            "artifact_refs": list(self.artifact_refs),
            "benchmark_id": self.benchmark_id,
            "case_refs": [case.to_payload() for case in self.case_refs],
            "corpus_refs": [corpus.to_payload() for corpus in self.corpus_refs],
            "evaluation_role": self.evaluation_role,
            "executor_binding": (
                None if self.executor_binding is None else self.executor_binding.to_payload()
            ),
            "metric_registry_sha256": self.metric_registry_sha256,
            "nonclaims": list(self.nonclaims),
            "observation_kind": self.observation_kind,
            "raw_evidence_policy": self.raw_evidence_policy,
            "run_id": self.run_id,
            "runtime_profile": self.runtime_profile.to_payload(),
            "schema_version": P6_G04A_RUN_MANIFEST_SCHEMA,
            "source_identity": self.source_identity.to_payload(),
            "threshold_revision": self.threshold_revision,
            "threshold_set_id": self.threshold_set_id,
            "threshold_set_sha256": self.threshold_set_sha256,
        }

    def to_payload(self) -> dict[str, object]:
        return {
            **self.payload_without_hash(),
            "run_manifest_sha256": self.run_manifest_sha256,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkCaseResultV1:
    case_ref: BenchmarkCaseRefV1
    status: CaseStatus
    metrics: tuple[BenchmarkMetricObservationV1, ...]
    latency_ms: float
    peak_memory_mb: float
    artifact_size_bytes: int
    output_refs: tuple[str, ...]
    evidence_refs: tuple[str, ...]
    failure_reason: str | None

    def __post_init__(self) -> None:
        if self.status not in ("processed", "failed", "skipped", "timeout", "oom"):
            raise BenchmarkAuthorityValidationError("case result status is invalid")
        latency_ms = _expect_float(self.latency_ms, label="case_result.latency_ms")
        peak_memory_mb = _expect_float(self.peak_memory_mb, label="case_result.peak_memory_mb")
        if latency_ms < 0 or peak_memory_mb < 0 or self.artifact_size_bytes < 0:
            raise BenchmarkAuthorityValidationError("case result resource facts cannot be negative")
        _validated_refs(self.output_refs, label="case_result.output_refs")
        _validated_refs(self.evidence_refs, label="case_result.evidence_refs")
        if self.status == "processed" and self.failure_reason is not None:
            raise BenchmarkAuthorityValidationError("processed case result cannot carry failure")
        if self.status != "processed" and (
            self.failure_reason is None or self.failure_reason == ""
        ):
            raise BenchmarkAuthorityValidationError("non-processed case result requires failure")
        metric_ids = tuple(metric.metric_id for metric in self.metrics)
        if len(metric_ids) != len(set(metric_ids)):
            raise BenchmarkAuthorityValidationError("case result contains duplicate metrics")

    def to_payload(self) -> dict[str, object]:
        return {
            "artifact_size_bytes": self.artifact_size_bytes,
            "case_ref": self.case_ref.to_payload(),
            "evidence_refs": list(self.evidence_refs),
            "failure_reason": self.failure_reason,
            "latency_ms": self.latency_ms,
            "metrics": [metric.to_payload() for metric in self.metrics],
            "output_refs": list(self.output_refs),
            "peak_memory_mb": self.peak_memory_mb,
            "status": self.status,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkMetricAggregateV1:
    metric_id: str
    value: float
    macro_value: float
    micro_value: float
    case_count: int
    numerator_sum: float | None
    denominator_sum: float | None

    def __post_init__(self) -> None:
        _validate_identifier(self.metric_id, label="metric_aggregate.metric_id")
        for label, value in (
            ("value", self.value),
            ("macro_value", self.macro_value),
            ("micro_value", self.micro_value),
        ):
            _expect_float(value, label=f"metric_aggregate.{label}")
        if self.case_count < 0:
            raise BenchmarkAuthorityValidationError(
                "metric aggregate case_count cannot be negative"
            )
        if self.numerator_sum is not None:
            _expect_float(self.numerator_sum, label="metric_aggregate.numerator_sum")
        if self.denominator_sum is not None:
            _expect_float(self.denominator_sum, label="metric_aggregate.denominator_sum")

    def to_payload(self) -> dict[str, object]:
        return {
            "case_count": self.case_count,
            "denominator_sum": self.denominator_sum,
            "macro_value": self.macro_value,
            "metric_id": self.metric_id,
            "micro_value": self.micro_value,
            "numerator_sum": self.numerator_sum,
            "value": self.value,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkSliceResultV1:
    slice_id: str
    input_count: int
    processed_count: int
    failed_count: int
    skipped_count: int
    timeout_count: int
    oom_count: int
    metrics: tuple[BenchmarkMetricAggregateV1, ...]

    def __post_init__(self) -> None:
        _validate_identifier(self.slice_id, label="slice_result.slice_id")
        counts = (
            self.input_count,
            self.processed_count,
            self.failed_count,
            self.skipped_count,
            self.timeout_count,
            self.oom_count,
        )
        if any(count < 0 for count in counts):
            raise BenchmarkAuthorityValidationError("slice result counts cannot be negative")
        if sum(counts[1:]) != self.input_count:
            raise BenchmarkAuthorityValidationError("slice result status counts are inconsistent")
        metric_ids = tuple(metric.metric_id for metric in self.metrics)
        if len(metric_ids) != len(set(metric_ids)):
            raise BenchmarkAuthorityValidationError("slice result contains duplicate metrics")

    def to_payload(self) -> dict[str, object]:
        return {
            "failed_count": self.failed_count,
            "input_count": self.input_count,
            "metrics": [metric.to_payload() for metric in self.metrics],
            "oom_count": self.oom_count,
            "processed_count": self.processed_count,
            "skipped_count": self.skipped_count,
            "slice_id": self.slice_id,
            "timeout_count": self.timeout_count,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkThresholdEvaluationV1:
    metric_id: str
    slice_id: str
    observed_value: float | None
    operator: ThresholdOperator
    threshold_value: float
    hard_gate: bool
    passed: bool
    failure_reason: str | None

    def __post_init__(self) -> None:
        _validate_identifier(self.metric_id, label="threshold_evaluation.metric_id")
        _validate_identifier(self.slice_id, label="threshold_evaluation.slice_id")
        if self.observed_value is not None:
            _expect_float(self.observed_value, label="threshold_evaluation.observed_value")
        if self.operator not in ("lte", "gte", "eq"):
            raise BenchmarkAuthorityValidationError("threshold evaluation operator is invalid")
        _expect_float(self.threshold_value, label="threshold_evaluation.threshold_value")
        if self.passed and self.failure_reason is not None:
            raise BenchmarkAuthorityValidationError(
                "passing threshold evaluation cannot carry failure"
            )
        if not self.passed and (self.failure_reason is None or self.failure_reason == ""):
            raise BenchmarkAuthorityValidationError(
                "failed threshold evaluation requires failure reason"
            )

    def to_payload(self) -> dict[str, object]:
        return {
            "failure_reason": self.failure_reason,
            "hard_gate": self.hard_gate,
            "metric_id": self.metric_id,
            "observed_value": self.observed_value,
            "operator": self.operator,
            "passed": self.passed,
            "slice_id": self.slice_id,
            "threshold_value": self.threshold_value,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkQualityReportV1:
    run_manifest: BenchmarkRunManifestV1
    case_results: tuple[BenchmarkCaseResultV1, ...]
    slice_results: tuple[BenchmarkSliceResultV1, ...]
    threshold_evaluations: tuple[BenchmarkThresholdEvaluationV1, ...]
    input_count: int
    processed_count: int
    failed_count: int
    skipped_count: int
    timeout_count: int
    oom_count: int
    total_latency_ms: float
    throughput_cases_per_second: float | None
    peak_memory_mb: float
    artifact_size_bytes: int
    threshold_passed: bool
    failure_reasons: tuple[str, ...]
    report_sha256: str
    observed_artifact_root: Path | None = field(
        default=None,
        repr=False,
        compare=False,
    )

    def __post_init__(self) -> None:
        counts = (
            self.input_count,
            self.processed_count,
            self.failed_count,
            self.skipped_count,
            self.timeout_count,
            self.oom_count,
        )
        if any(count < 0 for count in counts):
            raise BenchmarkAuthorityValidationError("quality report counts cannot be negative")
        for label, value in (
            ("total_latency_ms", self.total_latency_ms),
            ("peak_memory_mb", self.peak_memory_mb),
        ):
            observed = _expect_float(value, label=f"quality_report.{label}")
            if observed < 0:
                raise BenchmarkAuthorityValidationError(
                    "quality report runtime facts cannot be negative"
                )
        if self.throughput_cases_per_second is not None:
            throughput = _expect_float(
                self.throughput_cases_per_second,
                label="quality_report.throughput_cases_per_second",
            )
            if throughput < 0:
                raise BenchmarkAuthorityValidationError(
                    "quality report throughput cannot be negative"
                )
        if self.artifact_size_bytes < 0:
            raise BenchmarkAuthorityValidationError(
                "quality report artifact size cannot be negative"
            )
        _validate_sha256(self.report_sha256, label="quality_report.report_sha256")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "artifact_size_bytes": self.artifact_size_bytes,
            "case_results": [result.to_payload() for result in self.case_results],
            "failed_count": self.failed_count,
            "failure_reasons": list(self.failure_reasons),
            "input_count": self.input_count,
            "nonclaims": list(_NONCLAIMS),
            "oom_count": self.oom_count,
            "peak_memory_mb": self.peak_memory_mb,
            "processed_count": self.processed_count,
            "run_manifest": self.run_manifest.to_payload(),
            "schema_version": P6_G04A_QUALITY_REPORT_SCHEMA,
            "skipped_count": self.skipped_count,
            "slice_results": [result.to_payload() for result in self.slice_results],
            "threshold_evaluations": [
                evaluation.to_payload() for evaluation in self.threshold_evaluations
            ],
            "threshold_passed": self.threshold_passed,
            "throughput_cases_per_second": self.throughput_cases_per_second,
            "timeout_count": self.timeout_count,
            "total_latency_ms": self.total_latency_ms,
        }

    def to_payload(self) -> dict[str, object]:
        return {**self.payload_without_hash(), "report_sha256": self.report_sha256}


@dataclass(frozen=True, slots=True)
class BenchmarkComparisonReportV1:
    baseline_report_sha256: str
    candidate_report_sha256: str
    metric_deltas: tuple[tuple[str, str, float], ...]
    comparable: bool
    reasons: tuple[str, ...]
    comparison_sha256: str

    def __post_init__(self) -> None:
        _validate_sha256(
            self.baseline_report_sha256,
            label="comparison.baseline_report_sha256",
        )
        _validate_sha256(
            self.candidate_report_sha256,
            label="comparison.candidate_report_sha256",
        )
        metric_refs = tuple((slice_id, metric_id) for slice_id, metric_id, _ in self.metric_deltas)
        if metric_refs != tuple(sorted(metric_refs)) or len(metric_refs) != len(set(metric_refs)):
            raise BenchmarkAuthorityValidationError(
                "comparison slice/metric deltas must be deterministically ordered and unique"
            )
        for slice_id, metric_id, delta in self.metric_deltas:
            _validate_identifier(slice_id, label="comparison.slice_id")
            _validate_identifier(metric_id, label="comparison.metric_id")
            _expect_float(delta, label="comparison.delta")
        _validate_sha256(self.comparison_sha256, label="comparison.comparison_sha256")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "baseline_report_sha256": self.baseline_report_sha256,
            "candidate_report_sha256": self.candidate_report_sha256,
            "comparable": self.comparable,
            "metric_deltas": [
                {"delta": delta, "metric_id": metric_id, "slice_id": slice_id}
                for slice_id, metric_id, delta in self.metric_deltas
            ],
            "reasons": list(self.reasons),
            "schema_version": P6_G04A_COMPARISON_REPORT_SCHEMA,
        }

    def to_payload(self) -> dict[str, object]:
        return {
            **self.payload_without_hash(),
            "comparison_sha256": self.comparison_sha256,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkReleaseDecisionV1:
    benchmark_id: str
    run_id: str
    report_sha256: str
    threshold_set_id: str
    threshold_revision: str
    threshold_set_sha256: str
    status: ReleaseDecisionStatus
    release_blocking: bool
    failure_reasons: tuple[str, ...]
    nonclaims: tuple[str, ...]
    decision_sha256: str

    def __post_init__(self) -> None:
        _validate_identifier(self.benchmark_id, label="release_decision.benchmark_id")
        _validate_identifier(self.run_id, label="release_decision.run_id")
        _validate_sha256(self.report_sha256, label="release_decision.report_sha256")
        _validate_identifier(
            self.threshold_set_id,
            label="release_decision.threshold_set_id",
        )
        _validate_version(
            self.threshold_revision,
            label="release_decision.threshold_revision",
        )
        _validate_sha256(
            self.threshold_set_sha256,
            label="release_decision.threshold_set_sha256",
        )
        if self.status not in ("pass", "fail") or not self.release_blocking:
            raise BenchmarkAuthorityValidationError(
                "release decision must be release-blocking with a valid status"
            )
        if self.status == "pass" and self.failure_reasons:
            raise BenchmarkAuthorityValidationError(
                "passing release decision cannot carry failure reasons"
            )
        if self.status == "fail" and not self.failure_reasons:
            raise BenchmarkAuthorityValidationError(
                "failed release decision requires failure reasons"
            )
        if self.nonclaims != _NONCLAIMS:
            raise BenchmarkAuthorityValidationError("release decision nonclaims drifted")
        _validate_sha256(self.decision_sha256, label="release_decision.decision_sha256")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "benchmark_id": self.benchmark_id,
            "failure_reasons": list(self.failure_reasons),
            "nonclaims": list(self.nonclaims),
            "release_blocking": self.release_blocking,
            "report_sha256": self.report_sha256,
            "run_id": self.run_id,
            "schema_version": P6_G04A_RELEASE_DECISION_SCHEMA,
            "status": self.status,
            "threshold_revision": self.threshold_revision,
            "threshold_set_id": self.threshold_set_id,
            "threshold_set_sha256": self.threshold_set_sha256,
        }

    def to_payload(self) -> dict[str, object]:
        return {**self.payload_without_hash(), "decision_sha256": self.decision_sha256}


@dataclass(frozen=True, slots=True)
class BenchmarkComparisonReleaseDecisionV1:
    baseline_decision_sha256: str
    candidate_decision_sha256: str
    comparison_sha256: str
    status: ReleaseDecisionStatus
    release_blocking: bool
    regression_metric_refs: tuple[tuple[str, str], ...]
    failure_reasons: tuple[str, ...]
    nonclaims: tuple[str, ...]
    decision_sha256: str

    def __post_init__(self) -> None:
        for label, value in (
            ("baseline_decision_sha256", self.baseline_decision_sha256),
            ("candidate_decision_sha256", self.candidate_decision_sha256),
            ("comparison_sha256", self.comparison_sha256),
            ("decision_sha256", self.decision_sha256),
        ):
            _validate_sha256(value, label=f"comparison_release_decision.{label}")
        if self.regression_metric_refs != tuple(sorted(self.regression_metric_refs)) or len(
            self.regression_metric_refs
        ) != len(set(self.regression_metric_refs)):
            raise BenchmarkAuthorityValidationError(
                "comparison regression slice/metric refs must be unique and ordered"
            )
        for slice_id, metric_id in self.regression_metric_refs:
            _validate_identifier(
                slice_id,
                label="comparison_release_decision.regression_slice_id",
            )
            _validate_identifier(
                metric_id,
                label="comparison_release_decision.regression_metric_id",
            )
        if self.status not in ("pass", "fail") or not self.release_blocking:
            raise BenchmarkAuthorityValidationError(
                "comparison release decision must be release-blocking"
            )
        if self.status == "pass" and (self.failure_reasons or self.regression_metric_refs):
            raise BenchmarkAuthorityValidationError(
                "passing comparison release decision cannot carry failures"
            )
        if self.status == "fail" and not self.failure_reasons:
            raise BenchmarkAuthorityValidationError(
                "failed comparison release decision requires failure reasons"
            )
        if self.nonclaims != _NONCLAIMS:
            raise BenchmarkAuthorityValidationError("comparison release decision nonclaims drifted")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "baseline_decision_sha256": self.baseline_decision_sha256,
            "candidate_decision_sha256": self.candidate_decision_sha256,
            "comparison_sha256": self.comparison_sha256,
            "failure_reasons": list(self.failure_reasons),
            "nonclaims": list(self.nonclaims),
            "regression_metric_refs": [
                {"metric_id": metric_id, "slice_id": slice_id}
                for slice_id, metric_id in self.regression_metric_refs
            ],
            "release_blocking": self.release_blocking,
            "schema_version": P6_G04A_COMPARISON_RELEASE_DECISION_SCHEMA,
            "status": self.status,
        }

    def to_payload(self) -> dict[str, object]:
        return {
            **self.payload_without_hash(),
            "decision_sha256": self.decision_sha256,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkAuthorityFileBindingV1:
    relative_path: str
    sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        _validate_safe_ref(self.relative_path, label="authority_file.relative_path")
        _validate_sha256(self.sha256, label="authority_file.sha256")
        if self.size_bytes < 0:
            raise BenchmarkAuthorityValidationError("authority file size cannot be negative")

    def to_payload(self) -> dict[str, object]:
        return {
            "relative_path": self.relative_path,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
        }


@dataclass(frozen=True, slots=True)
class BenchmarkAuthorityBundleV1:
    artifact_root_ref: str
    authority_root_ref: str
    authority_files: tuple[BenchmarkAuthorityFileBindingV1, ...]
    source_identity: BenchmarkSourceIdentityV1
    metric_registry_sha256: str
    threshold_set_sha256: str
    report_sha256: str
    decision_sha256: str
    comparison_sha256: str | None
    nonclaims: tuple[str, ...]
    bundle_sha256: str

    def __post_init__(self) -> None:
        if self.artifact_root_ref != "observed" or self.authority_root_ref != "authority":
            raise BenchmarkAuthorityValidationError(
                "authority bundle must use the fixed observed/authority topology"
            )
        paths = tuple(item.relative_path for item in self.authority_files)
        if (
            not paths
            or len(paths) > 4
            or paths != tuple(sorted(paths))
            or len(paths) != len(set(paths))
        ):
            raise BenchmarkAuthorityValidationError(
                "authority bundle file bindings must be bounded, unique, and ordered"
            )
        for label, value in (
            ("metric_registry_sha256", self.metric_registry_sha256),
            ("threshold_set_sha256", self.threshold_set_sha256),
            ("report_sha256", self.report_sha256),
            ("decision_sha256", self.decision_sha256),
            ("bundle_sha256", self.bundle_sha256),
        ):
            _validate_sha256(value, label=f"authority_bundle.{label}")
        if self.comparison_sha256 is not None:
            _validate_sha256(
                self.comparison_sha256,
                label="authority_bundle.comparison_sha256",
            )
        if self.nonclaims != _NONCLAIMS:
            raise BenchmarkAuthorityValidationError("authority bundle nonclaims drifted")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "artifact_root_ref": self.artifact_root_ref,
            "authority_files": [item.to_payload() for item in self.authority_files],
            "authority_root_ref": self.authority_root_ref,
            "comparison_sha256": self.comparison_sha256,
            "decision_sha256": self.decision_sha256,
            "metric_registry_sha256": self.metric_registry_sha256,
            "nonclaims": list(self.nonclaims),
            "report_sha256": self.report_sha256,
            "schema_version": P6_G04A_AUTHORITY_BUNDLE_SCHEMA,
            "source_identity": self.source_identity.to_payload(),
            "threshold_set_sha256": self.threshold_set_sha256,
        }

    def to_payload(self) -> dict[str, object]:
        return {**self.payload_without_hash(), "bundle_sha256": self.bundle_sha256}


@dataclass(frozen=True, slots=True)
class BenchmarkAuthorityBundleResultV1:
    report: BenchmarkQualityReportV1
    decision: BenchmarkReleaseDecisionV1
    comparison: BenchmarkComparisonReportV1 | None
    bundle: BenchmarkAuthorityBundleV1
    written_paths: tuple[Path, ...]


@dataclass(frozen=True, slots=True)
class BenchmarkComparisonAuthorityBundleV1:
    baseline_bundle_sha256: str
    candidate_bundle_sha256: str
    comparison_file: BenchmarkAuthorityFileBindingV1
    comparison_decision_file: BenchmarkAuthorityFileBindingV1
    comparison_sha256: str
    comparison_decision_sha256: str
    nonclaims: tuple[str, ...]
    bundle_sha256: str

    def __post_init__(self) -> None:
        for label, value in (
            ("baseline_bundle_sha256", self.baseline_bundle_sha256),
            ("candidate_bundle_sha256", self.candidate_bundle_sha256),
            ("comparison_sha256", self.comparison_sha256),
            ("comparison_decision_sha256", self.comparison_decision_sha256),
            ("bundle_sha256", self.bundle_sha256),
        ):
            _validate_sha256(value, label=f"comparison_authority_bundle.{label}")
        if self.comparison_file.relative_path != "benchmark_comparison_report.json":
            raise BenchmarkAuthorityValidationError(
                "comparison authority bundle must bind the fixed comparison report"
            )
        if (
            self.comparison_decision_file.relative_path
            != "benchmark_comparison_release_decision.json"
        ):
            raise BenchmarkAuthorityValidationError(
                "comparison authority bundle must bind the fixed comparison decision"
            )
        if self.nonclaims != _NONCLAIMS:
            raise BenchmarkAuthorityValidationError("comparison authority bundle nonclaims drifted")

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "baseline_bundle_sha256": self.baseline_bundle_sha256,
            "candidate_bundle_sha256": self.candidate_bundle_sha256,
            "comparison_decision_file": self.comparison_decision_file.to_payload(),
            "comparison_decision_sha256": self.comparison_decision_sha256,
            "comparison_file": self.comparison_file.to_payload(),
            "comparison_sha256": self.comparison_sha256,
            "nonclaims": list(self.nonclaims),
            "schema_version": P6_G04A_COMPARISON_AUTHORITY_BUNDLE_SCHEMA,
        }

    def to_payload(self) -> dict[str, object]:
        return {**self.payload_without_hash(), "bundle_sha256": self.bundle_sha256}


@dataclass(frozen=True, slots=True)
class BenchmarkComparisonAuthorityBundleResultV1:
    baseline: BenchmarkAuthorityBundleResultV1
    candidate: BenchmarkAuthorityBundleResultV1
    comparison: BenchmarkComparisonReportV1
    decision: BenchmarkComparisonReleaseDecisionV1
    bundle: BenchmarkComparisonAuthorityBundleV1
    written_paths: tuple[Path, ...]


def _require_loaded_metric_registry(metric_registry: BenchmarkMetricRegistryV1) -> None:
    source_path = metric_registry.source_path
    if source_path is None:
        raise BenchmarkAuthorityValidationError(
            "metric registry lacks loader-owned source authority"
        )
    try:
        resolved_source = source_path.resolve(strict=True)
        source_ref = resolved_source.relative_to(P6_G04A_REPOSITORY_ROOT).as_posix()
    except (OSError, ValueError) as exc:
        raise BenchmarkAuthorityValidationError(
            "metric registry source must be a repository-owned regular file"
        ) from exc
    if source_path.is_symlink() or not resolved_source.is_file():
        raise BenchmarkAuthorityValidationError(
            "metric registry source must be a repository-owned regular file"
        )
    _git_bytes("ls-files", "--error-unmatch", "--", source_ref)
    rebound = load_metric_registry_v1(resolved_source)
    if rebound != metric_registry:
        raise BenchmarkAuthorityValidationError(
            "metric registry drifted from its loader-owned source bytes"
        )


BenchmarkCaseExecutor = Callable[[BenchmarkCaseRefV1, Path], BenchmarkCaseObservationV1]
BenchmarkPrivateContextCaseExecutor = Callable[
    [BenchmarkCaseRefV1, Path, BenchmarkPrivateRuntimeContextV1],
    BenchmarkCaseObservationV1,
]


def load_data01_corpus_refs_v1(
    path: Path = DATA01_DEFAULT_REGISTRY_PATH,
) -> tuple[BenchmarkCorpusRefV1, ...]:
    registry = load_data01_registry(path)
    corpus_refs: list[BenchmarkCorpusRefV1] = []
    for dataset in registry.datasets:
        if dataset.file_manifest_sha256 is None:
            raise BenchmarkAuthorityValidationError(
                f"DATA01 corpus {dataset.dataset_id} has no immutable file manifest"
            )
        corpus_refs.append(
            BenchmarkCorpusRefV1(
                dataset_id=dataset.dataset_id,
                revision_or_release=dataset.revision_or_release,
                file_manifest_sha256=dataset.file_manifest_sha256,
                splits=dataset.splits,
                selection_filter=dataset.selection_filter,
                adapter_version=dataset.adapter_version,
                public_artifact_allowed=dataset.public_artifact_allowed,
                known_contamination=dataset.known_contamination,
            )
        )
    return tuple(corpus_refs)


def _metric_from_payload(value: object, *, index: int) -> BenchmarkMetricDefinitionV1:
    if not isinstance(value, dict):
        raise BenchmarkAuthorityValidationError(f"metrics[{index}] must be an object")
    payload = cast("dict[str, object]", value)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "aggregation",
                "description",
                "direction",
                "hard_gate",
                "maximum_value",
                "metric_id",
                "minimum_value",
                "revision",
                "unit",
            }
        ),
        label=f"metrics[{index}]",
    )
    direction = _expect_string(payload["direction"], label=f"metrics[{index}].direction")
    aggregation = _expect_string(payload["aggregation"], label=f"metrics[{index}].aggregation")
    minimum_raw = payload["minimum_value"]
    maximum_raw = payload["maximum_value"]
    return BenchmarkMetricDefinitionV1(
        metric_id=_expect_identifier(payload["metric_id"], label=f"metrics[{index}].metric_id"),
        revision=_expect_version(payload["revision"], label=f"metrics[{index}].revision"),
        unit=_expect_identifier(payload["unit"], label=f"metrics[{index}].unit"),
        direction=cast("MetricDirection", direction),
        aggregation=cast("MetricAggregation", aggregation),
        hard_gate=_expect_bool(payload["hard_gate"], label=f"metrics[{index}].hard_gate"),
        minimum_value=(
            None
            if minimum_raw is None
            else _expect_float(minimum_raw, label=f"metrics[{index}].minimum_value")
        ),
        maximum_value=(
            None
            if maximum_raw is None
            else _expect_float(maximum_raw, label=f"metrics[{index}].maximum_value")
        ),
        description=_expect_string(
            payload["description"],
            label=f"metrics[{index}].description",
            maximum=1000,
        ),
    )


def load_metric_registry_v1(
    path: Path = P6_G04A_METRIC_REGISTRY_PATH,
) -> BenchmarkMetricRegistryV1:
    if path.is_symlink():
        raise BenchmarkAuthorityValidationError("benchmark metric registry cannot be a symlink")
    try:
        resolved_path = path.resolve(strict=True)
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "benchmark metric registry source cannot be resolved"
        ) from exc
    if not resolved_path.is_file():
        raise BenchmarkAuthorityValidationError(
            "benchmark metric registry source must be a regular file"
        )
    payload, raw = _read_json_object(resolved_path, label="benchmark metric registry")
    _expect_exact_keys(
        payload,
        expected=frozenset({"metrics", "nonclaims", "registry_id", "revision", "schema_version"}),
        label="benchmark metric registry",
    )
    if payload["schema_version"] != P6_G04A_METRIC_REGISTRY_SCHEMA:
        raise BenchmarkAuthorityValidationError("metric registry schema_version is invalid")
    raw_metrics = _expect_list(payload["metrics"], label="metrics", maximum=_MAX_METRICS)
    metrics = tuple(
        _metric_from_payload(value, index=index) for index, value in enumerate(raw_metrics)
    )
    if not metrics or len({metric.metric_id for metric in metrics}) != len(metrics):
        raise BenchmarkAuthorityValidationError("metric registry IDs must be non-empty and unique")
    nonclaims = _expect_string_tuple(
        payload["nonclaims"],
        label="metric registry.nonclaims",
        maximum=64,
        identifiers=True,
    )
    return BenchmarkMetricRegistryV1(
        registry_id=_expect_identifier(
            payload["registry_id"],
            label="metric registry.registry_id",
        ),
        revision=_expect_version(payload["revision"], label="metric registry.revision"),
        metrics=metrics,
        nonclaims=nonclaims,
        registry_sha256=hashlib.sha256(raw).hexdigest(),
        source_path=resolved_path,
    )


def _threshold_rule_from_payload(value: object, *, index: int) -> BenchmarkThresholdRuleV1:
    if not isinstance(value, dict):
        raise BenchmarkAuthorityValidationError(f"threshold rules[{index}] must be an object")
    payload = cast("dict[str, object]", value)
    _expect_exact_keys(
        payload,
        expected=frozenset({"hard_gate", "mandatory_slices", "metric_id", "operator", "value"}),
        label=f"threshold rules[{index}]",
    )
    operator = _expect_string(payload["operator"], label=f"threshold rules[{index}].operator")
    return BenchmarkThresholdRuleV1(
        metric_id=_expect_identifier(
            payload["metric_id"], label=f"threshold rules[{index}].metric_id"
        ),
        operator=cast("ThresholdOperator", operator),
        value=_expect_float(payload["value"], label=f"threshold rules[{index}].value"),
        mandatory_slices=_expect_string_tuple(
            payload["mandatory_slices"],
            label=f"threshold rules[{index}].mandatory_slices",
            maximum=_MAX_SLICES,
            identifiers=True,
        ),
        hard_gate=_expect_bool(payload["hard_gate"], label=f"threshold rules[{index}].hard_gate"),
    )


def _threshold_set_from_payload(
    value: object,
    *,
    index: int,
    metric_registry: BenchmarkMetricRegistryV1,
) -> BenchmarkThresholdSetV1:
    if not isinstance(value, dict):
        raise BenchmarkAuthorityValidationError(f"threshold_sets[{index}] must be an object")
    payload = cast("dict[str, object]", value)
    expected_keys = frozenset(
        {
            "allowed_runtime_profile_sha256",
            "authority_scope",
            "case_set_sha256",
            "change_reason",
            "evaluation_role",
            "frozen_before_code_sha",
            "historical_distribution_ref",
            "max_failed_cases",
            "max_oom_cases",
            "max_skipped_cases",
            "max_timeout_cases",
            "metric_registry_sha256",
            "nonclaims",
            "regression_impact",
            "revision",
            "rules",
            "status",
            "threshold_set_id",
            "threshold_set_sha256",
        }
    )
    _expect_exact_keys(payload, expected=expected_keys, label=f"threshold_sets[{index}]")
    raw_rules = _expect_list(
        payload["rules"],
        label=f"threshold_sets[{index}].rules",
        maximum=_MAX_METRICS,
    )
    rules = tuple(
        _threshold_rule_from_payload(rule, index=rule_index)
        for rule_index, rule in enumerate(raw_rules)
    )
    for rule in rules:
        metric = metric_registry.by_id(rule.metric_id)
        if metric.hard_gate != rule.hard_gate:
            raise BenchmarkAuthorityValidationError(
                f"threshold hard-gate drift for {rule.metric_id}"
            )
        metric.validate_value(rule.value)
    evaluation_role = _expect_string(
        payload["evaluation_role"],
        label=f"threshold_sets[{index}].evaluation_role",
    )
    status = _expect_string(payload["status"], label=f"threshold_sets[{index}].status")
    result = BenchmarkThresholdSetV1(
        threshold_set_id=_expect_identifier(
            payload["threshold_set_id"],
            label=f"threshold_sets[{index}].threshold_set_id",
        ),
        revision=_expect_version(payload["revision"], label=f"threshold_sets[{index}].revision"),
        status=cast("Literal['frozen']", status),
        authority_scope=_expect_identifier(
            payload["authority_scope"],
            label=f"threshold_sets[{index}].authority_scope",
        ),
        evaluation_role=cast("EvaluationRole", evaluation_role),
        metric_registry_sha256=_expect_sha256(
            payload["metric_registry_sha256"],
            label=f"threshold_sets[{index}].metric_registry_sha256",
        ),
        case_set_sha256=_expect_sha256(
            payload["case_set_sha256"],
            label=f"threshold_sets[{index}].case_set_sha256",
        ),
        allowed_runtime_profile_sha256=_expect_sha256(
            payload["allowed_runtime_profile_sha256"],
            label=f"threshold_sets[{index}].allowed_runtime_profile_sha256",
        ),
        frozen_before_code_sha=_expect_git_object_id(
            payload["frozen_before_code_sha"],
            label=f"threshold_sets[{index}].frozen_before_code_sha",
        ),
        rules=rules,
        max_failed_cases=_expect_int(
            payload["max_failed_cases"],
            label=f"threshold_sets[{index}].max_failed_cases",
        ),
        max_skipped_cases=_expect_int(
            payload["max_skipped_cases"],
            label=f"threshold_sets[{index}].max_skipped_cases",
        ),
        max_timeout_cases=_expect_int(
            payload["max_timeout_cases"],
            label=f"threshold_sets[{index}].max_timeout_cases",
        ),
        max_oom_cases=_expect_int(
            payload["max_oom_cases"],
            label=f"threshold_sets[{index}].max_oom_cases",
        ),
        change_reason=_expect_string(
            payload["change_reason"],
            label=f"threshold_sets[{index}].change_reason",
            maximum=1000,
        ),
        historical_distribution_ref=_expect_string(
            payload["historical_distribution_ref"],
            label=f"threshold_sets[{index}].historical_distribution_ref",
            maximum=1000,
        ),
        regression_impact=_expect_string(
            payload["regression_impact"],
            label=f"threshold_sets[{index}].regression_impact",
            maximum=1000,
        ),
        nonclaims=_expect_string_tuple(
            payload["nonclaims"],
            label=f"threshold_sets[{index}].nonclaims",
            maximum=64,
            identifiers=True,
        ),
        threshold_set_sha256=_expect_sha256(
            payload["threshold_set_sha256"],
            label=f"threshold_sets[{index}].threshold_set_sha256",
        ),
    )
    if result.metric_registry_sha256 != metric_registry.registry_sha256:
        raise BenchmarkAuthorityValidationError("threshold set metric registry binding drifted")
    if result.threshold_set_sha256 != _sha256_payload(result.identity_payload()):
        raise BenchmarkAuthorityValidationError("threshold set semantic SHA256 drifted")
    return result


def load_threshold_registry_v1(
    *,
    path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    metric_registry: BenchmarkMetricRegistryV1,
) -> tuple[BenchmarkThresholdSetV1, ...]:
    _require_loaded_metric_registry(metric_registry)
    payload, _ = _read_json_object(path, label="benchmark threshold registry")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {"nonclaims", "registry_id", "revision", "schema_version", "threshold_sets"}
        ),
        label="benchmark threshold registry",
    )
    if payload["schema_version"] != P6_G04A_THRESHOLD_REGISTRY_SCHEMA:
        raise BenchmarkAuthorityValidationError("threshold registry schema_version is invalid")
    _expect_identifier(payload["registry_id"], label="threshold registry.registry_id")
    _expect_version(payload["revision"], label="threshold registry.revision")
    _expect_string_tuple(
        payload["nonclaims"],
        label="threshold registry.nonclaims",
        maximum=64,
        identifiers=True,
    )
    raw_sets = _expect_list(
        payload["threshold_sets"],
        label="threshold registry.threshold_sets",
        maximum=128,
    )
    sets = tuple(
        _threshold_set_from_payload(value, index=index, metric_registry=metric_registry)
        for index, value in enumerate(raw_sets)
    )
    if not sets or len({item.threshold_set_id for item in sets}) != len(sets):
        raise BenchmarkAuthorityValidationError("threshold set IDs must be non-empty and unique")
    return sets


def _validate_threshold_freeze_provenance(
    *,
    threshold_set: BenchmarkThresholdSetV1,
    metric_registry: BenchmarkMetricRegistryV1,
    evaluated_code_sha: str,
) -> None:
    if evaluated_code_sha == threshold_set.frozen_before_code_sha:
        raise BenchmarkAuthorityValidationError(
            "thresholds were not frozen before the evaluated code revision"
        )
    try:
        ancestry = subprocess.run(
            (
                "git",
                "merge-base",
                "--is-ancestor",
                threshold_set.frozen_before_code_sha,
                evaluated_code_sha,
            ),
            cwd=P6_G04A_REPOSITORY_ROOT,
            check=False,
            capture_output=True,
        )
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "git threshold ancestry verification is unavailable"
        ) from exc
    if ancestry.returncode != 0:
        raise BenchmarkAuthorityValidationError(
            "threshold freeze revision is not an ancestor of the evaluated code"
        )
    historical_raw = _git_bytes(
        "show",
        f"{threshold_set.frozen_before_code_sha}:{P6_G04A_THRESHOLD_REGISTRY_REF}",
    )
    historical_registry = _decode_json_object(
        historical_raw,
        label="historical benchmark threshold registry",
    )
    _expect_exact_keys(
        historical_registry,
        expected=frozenset(
            {"nonclaims", "registry_id", "revision", "schema_version", "threshold_sets"}
        ),
        label="historical benchmark threshold registry",
    )
    if historical_registry["schema_version"] != P6_G04A_THRESHOLD_REGISTRY_SCHEMA:
        raise BenchmarkAuthorityValidationError(
            "historical threshold registry schema is incompatible"
        )
    historical_sets = _expect_list(
        historical_registry["threshold_sets"],
        label="historical threshold registry.threshold_sets",
        maximum=128,
    )
    parsed_sets = tuple(
        _threshold_set_from_payload(value, index=index, metric_registry=metric_registry)
        for index, value in enumerate(historical_sets)
    )
    matching = tuple(
        candidate
        for candidate in parsed_sets
        if candidate.threshold_set_id == threshold_set.threshold_set_id
        and candidate.revision == threshold_set.revision
    )
    if len(matching) != 1:
        raise BenchmarkAuthorityValidationError(
            "frozen threshold definition is absent or ambiguous at the freeze revision"
        )
    if matching[0].frozen_definition_payload() != threshold_set.frozen_definition_payload():
        raise BenchmarkAuthorityValidationError(
            "active threshold definition differs from the historically frozen definition"
        )


def benchmark_case_set_sha256_v1(cases: Sequence[BenchmarkCaseRefV1]) -> str:
    ordered = tuple(cases)
    if not ordered or len(ordered) > _MAX_CASES:
        raise BenchmarkAuthorityValidationError("benchmark case set must be non-empty and bounded")
    case_ids = [case.case_id for case in ordered]
    if len(case_ids) != len(set(case_ids)):
        raise BenchmarkAuthorityValidationError("benchmark case set contains duplicate IDs")
    if case_ids != sorted(case_ids):
        raise BenchmarkAuthorityValidationError(
            "benchmark cases must use deterministic ID ordering"
        )
    return _sha256_payload([case.to_payload() for case in ordered])


def _canonical_corpus_authority_v1() -> dict[str, BenchmarkCorpusRefV1]:
    from zephyr_ingest.testing.kernel_p_phase6_ocr_benchmark_authority import (
        p6_q01_ocr_authority_boundary_corpus_v1,
    )

    refs = (
        *load_data01_corpus_refs_v1(),
        framework_selftest_corpus_v1(),
        p6_q01_ocr_authority_boundary_corpus_v1(),
    )
    by_id = {ref.dataset_id: ref for ref in refs}
    if len(by_id) != len(refs):
        raise BenchmarkAuthorityValidationError(
            "canonical corpus authority contains duplicate dataset IDs"
        )
    return by_id


def _validate_run_inputs(
    *,
    corpus_refs: Sequence[BenchmarkCorpusRefV1],
    cases: Sequence[BenchmarkCaseRefV1],
    runtime_profile: BenchmarkRuntimeProfileV1,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
) -> None:
    _require_loaded_metric_registry(metric_registry)
    canonical_corpora = _canonical_corpus_authority_v1()
    for corpus in corpus_refs:
        if canonical_corpora.get(corpus.dataset_id) != corpus:
            raise BenchmarkAuthorityValidationError(
                f"corpus {corpus.dataset_id} drifted from canonical corpus authority"
            )
    corpus_ids = {corpus.dataset_id for corpus in corpus_refs}
    if not corpus_ids:
        raise BenchmarkAuthorityValidationError("benchmark corpus refs cannot be empty")
    if len(corpus_ids) != len(tuple(corpus_refs)):
        raise BenchmarkAuthorityValidationError("benchmark corpus refs contain duplicates")
    referenced_corpus_ids = {case.corpus_id for case in cases}
    if corpus_ids != referenced_corpus_ids:
        raise BenchmarkAuthorityValidationError(
            "benchmark corpus refs must exactly match case-referenced corpora"
        )
    for case in cases:
        if case.corpus_id not in corpus_ids:
            raise BenchmarkAuthorityValidationError(
                f"case {case.case_id} references unknown corpus {case.corpus_id}"
            )
        selected_corpus = next(
            corpus for corpus in corpus_refs if corpus.dataset_id == case.corpus_id
        )
        if case.corpus_split not in selected_corpus.splits:
            raise BenchmarkAuthorityValidationError(
                f"case {case.case_id} references an unauthorized corpus split"
            )
        if case.evaluation_role != threshold_set.evaluation_role:
            raise BenchmarkAuthorityValidationError(
                "baseline, candidate, holdout, and fixture cases cannot be mixed"
            )
    if benchmark_case_set_sha256_v1(cases) != threshold_set.case_set_sha256:
        raise BenchmarkAuthorityValidationError(
            "benchmark case set drifted from the frozen threshold set"
        )
    if runtime_profile.sha256 != threshold_set.allowed_runtime_profile_sha256:
        raise BenchmarkAuthorityValidationError(
            "runtime/provider/model profile drifted from the frozen threshold set"
        )
    if metric_registry.registry_sha256 != threshold_set.metric_registry_sha256:
        raise BenchmarkAuthorityValidationError("metric registry drifted from threshold authority")


def _validate_registered_authority_profile_v1(
    *,
    executor_binding: BenchmarkExecutorBindingV1,
    benchmark_id: str,
    run_id: str,
    source_identity: BenchmarkSourceIdentityV1,
    corpus_refs: Sequence[BenchmarkCorpusRefV1],
    cases: Sequence[BenchmarkCaseRefV1],
    runtime_profile: BenchmarkRuntimeProfileV1,
    threshold_set: BenchmarkThresholdSetV1,
    raw_evidence_policy: RawEvidencePolicy,
) -> None:
    if executor_binding.executor_id != P6_Q01_OCR_BOUNDARY_EXECUTOR_ID:
        return
    from zephyr_ingest.testing.kernel_p_phase6_ocr_benchmark_authority import (
        p6_q01_ocr_authority_boundary_cases_v1,
        p6_q01_ocr_authority_boundary_corpus_v1,
        p6_q01_ocr_authority_boundary_runtime_profile_v1,
    )

    expected_run_id = f"ocr-authority-boundary-{source_identity.code_sha[:12]}"
    if benchmark_id != P6_Q01_OCR_BOUNDARY_BENCHMARK_ID:
        raise BenchmarkAuthorityValidationError("OCR authority boundary benchmark identity drifted")
    if run_id != expected_run_id:
        raise BenchmarkAuthorityValidationError("OCR authority boundary run identity drifted")
    if tuple(corpus_refs) != (p6_q01_ocr_authority_boundary_corpus_v1(),):
        raise BenchmarkAuthorityValidationError(
            "OCR authority boundary must use its exact closed corpus"
        )
    if tuple(cases) != p6_q01_ocr_authority_boundary_cases_v1():
        raise BenchmarkAuthorityValidationError(
            "OCR authority boundary must use its exact closed case set"
        )
    if runtime_profile != p6_q01_ocr_authority_boundary_runtime_profile_v1():
        raise BenchmarkAuthorityValidationError("OCR authority boundary runtime profile drifted")
    if (
        threshold_set.threshold_set_id != P6_Q01_OCR_BOUNDARY_THRESHOLD_SET_ID
        or threshold_set.authority_scope != P6_Q01_OCR_BOUNDARY_AUTHORITY_SCOPE
    ):
        raise BenchmarkAuthorityValidationError(
            "OCR authority boundary threshold identity or scope drifted"
        )
    if raw_evidence_policy != "hashes_and_refs_only":
        raise BenchmarkAuthorityValidationError(
            "OCR authority boundary raw evidence policy drifted"
        )
    private_context = executor_binding.private_runtime_context
    if (
        private_context is None
        or private_context.context_id != P6_Q01_OCR_BOUNDARY_CONTEXT_ID
        or private_context.revision != P6_Q01_OCR_BOUNDARY_CONTEXT_REVISION
    ):
        raise BenchmarkAuthorityValidationError(
            "OCR authority boundary private runtime context identity drifted"
        )


def _validate_registered_report_profile_v1(
    report: BenchmarkQualityReportV1,
    *,
    threshold_set: BenchmarkThresholdSetV1,
) -> None:
    executor_binding = report.run_manifest.executor_binding
    if executor_binding is None:
        return
    _validate_registered_authority_profile_v1(
        executor_binding=executor_binding,
        benchmark_id=report.run_manifest.benchmark_id,
        run_id=report.run_manifest.run_id,
        source_identity=report.run_manifest.source_identity,
        corpus_refs=report.run_manifest.corpus_refs,
        cases=report.run_manifest.case_refs,
        runtime_profile=report.run_manifest.runtime_profile,
        threshold_set=threshold_set,
        raw_evidence_policy=report.run_manifest.raw_evidence_policy,
    )


def _validate_observation_metrics(
    observation: BenchmarkCaseObservationV1,
    *,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
) -> None:
    if observation.status != "processed":
        if observation.metrics:
            raise BenchmarkAuthorityValidationError(
                "failed, skipped, timeout, or OOM cases cannot carry success metrics"
            )
        return
    values_by_id = {metric.metric_id: metric for metric in observation.metrics}
    required_ids = {rule.metric_id for rule in threshold_set.rules}
    if frozenset(values_by_id) != frozenset(required_ids):
        raise BenchmarkAuthorityValidationError(
            "processed case must report every frozen threshold metric exactly once"
        )
    for metric_id, observed in values_by_id.items():
        definition = metric_registry.by_id(metric_id)
        definition.validate_value(observed.value)
        if definition.aggregation == "ratio":
            if (
                observed.numerator is None
                or observed.denominator is None
                or observed.denominator <= 0
                or observed.numerator < 0
            ):
                raise BenchmarkAuthorityValidationError(
                    f"ratio metric {metric_id} requires bounded counts"
                )
            expected = observed.numerator / observed.denominator
            if abs(expected - observed.value) > 1e-12:
                raise BenchmarkAuthorityValidationError(
                    f"ratio metric {metric_id} value does not match counts"
                )
        elif observed.numerator is not None or observed.denominator is not None:
            raise BenchmarkAuthorityValidationError(
                f"non-ratio metric {metric_id} cannot carry ratio counts"
            )


def _aggregate_metrics(
    case_results: Sequence[BenchmarkCaseResultV1],
    *,
    metric_registry: BenchmarkMetricRegistryV1,
) -> tuple[BenchmarkMetricAggregateV1, ...]:
    processed = [result for result in case_results if result.status == "processed"]
    metrics: list[BenchmarkMetricAggregateV1] = []
    for definition in metric_registry.metrics:
        observations = [
            metric
            for result in processed
            for metric in result.metrics
            if metric.metric_id == definition.metric_id
        ]
        if not observations:
            continue
        values = [item.value for item in observations]
        numerator_sum: float | None = None
        denominator_sum: float | None = None
        macro_value = sum(values) / len(values)
        if definition.aggregation == "mean":
            micro_value = macro_value
        elif definition.aggregation == "sum":
            micro_value = sum(values)
        elif definition.aggregation == "max":
            micro_value = max(values)
        else:
            numerator_sum = sum(cast("float", item.numerator) for item in observations)
            denominator_sum = sum(cast("float", item.denominator) for item in observations)
            if denominator_sum <= 0:
                raise BenchmarkAuthorityValidationError(
                    f"ratio metric {definition.metric_id} has no denominator"
                )
            micro_value = numerator_sum / denominator_sum
        definition.validate_value(macro_value)
        definition.validate_value(micro_value)
        metrics.append(
            BenchmarkMetricAggregateV1(
                metric_id=definition.metric_id,
                value=round(micro_value, 12),
                macro_value=round(macro_value, 12),
                micro_value=round(micro_value, 12),
                case_count=len(observations),
                numerator_sum=numerator_sum,
                denominator_sum=denominator_sum,
            )
        )
    return tuple(metrics)


def _build_slice_result(
    slice_id: str,
    case_results: Sequence[BenchmarkCaseResultV1],
    *,
    metric_registry: BenchmarkMetricRegistryV1,
) -> BenchmarkSliceResultV1:
    selected = tuple(
        case_results
        if slice_id == "all"
        else (result for result in case_results if slice_id in result.case_ref.slice_ids)
    )
    return BenchmarkSliceResultV1(
        slice_id=slice_id,
        input_count=len(selected),
        processed_count=sum(result.status == "processed" for result in selected),
        failed_count=sum(result.status == "failed" for result in selected),
        skipped_count=sum(result.status == "skipped" for result in selected),
        timeout_count=sum(result.status == "timeout" for result in selected),
        oom_count=sum(result.status == "oom" for result in selected),
        metrics=_aggregate_metrics(selected, metric_registry=metric_registry),
    )


def _evaluate_thresholds(
    *,
    slices: Sequence[BenchmarkSliceResultV1],
    threshold_set: BenchmarkThresholdSetV1,
) -> tuple[BenchmarkThresholdEvaluationV1, ...]:
    by_slice = {result.slice_id: result for result in slices}
    evaluations: list[BenchmarkThresholdEvaluationV1] = []
    for rule in threshold_set.rules:
        for slice_id in rule.mandatory_slices:
            result = by_slice.get(slice_id)
            aggregate = (
                next(
                    (metric for metric in result.metrics if metric.metric_id == rule.metric_id),
                    None,
                )
                if result is not None
                else None
            )
            observed = aggregate.value if aggregate is not None else None
            passed = observed is not None and rule.passes(observed)
            reason = None
            if observed is None:
                reason = f"mandatory slice or metric missing: {slice_id}/{rule.metric_id}"
            elif not passed:
                reason = (
                    f"threshold failed: {slice_id}/{rule.metric_id} "
                    f"{observed} not {rule.operator} {rule.value}"
                )
            evaluations.append(
                BenchmarkThresholdEvaluationV1(
                    metric_id=rule.metric_id,
                    slice_id=slice_id,
                    observed_value=observed,
                    operator=rule.operator,
                    threshold_value=rule.value,
                    hard_gate=rule.hard_gate,
                    passed=passed,
                    failure_reason=reason,
                )
            )
    return tuple(evaluations)


def _execute_case_with_runner_observation(
    *,
    executor: BenchmarkCaseExecutor,
    case: BenchmarkCaseRefV1,
    case_output_dir: Path,
) -> tuple[BenchmarkCaseObservationV1, float, float]:
    with _RUNTIME_MEASUREMENT_LOCK:
        if tracemalloc.is_tracing():
            raise BenchmarkAuthorityValidationError(
                "runner-owned memory observation requires exclusive tracemalloc ownership"
            )
        tracemalloc.start()
        started_ns = time.perf_counter_ns()
        try:
            observed = executor(case, case_output_dir)
            elapsed_ns = time.perf_counter_ns() - started_ns
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    return (
        observed,
        round(elapsed_ns / 1_000_000, 12),
        round(peak_bytes / (1024 * 1024), 12),
    )


def run_observed_benchmark_v1(
    *,
    benchmark_id: str,
    run_id: str,
    source_identity: BenchmarkSourceIdentityV1,
    corpus_refs: Sequence[BenchmarkCorpusRefV1],
    cases: Sequence[BenchmarkCaseRefV1],
    runtime_profile: BenchmarkRuntimeProfileV1,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
    executor: BenchmarkCaseExecutor,
    artifact_root: Path,
    raw_evidence_policy: RawEvidencePolicy = "hashes_and_refs_only",
    executor_binding: BenchmarkExecutorBindingV1 | None = None,
) -> BenchmarkQualityReportV1:
    _validate_identifier(benchmark_id, label="benchmark_id")
    _validate_identifier(run_id, label="run_id")
    if raw_evidence_policy not in ("hashes_and_refs_only", "internal_bounded"):
        raise BenchmarkAuthorityValidationError("raw evidence policy is invalid")
    ordered_corpora = tuple(corpus_refs)
    ordered_cases = tuple(cases)
    _validate_run_inputs(
        corpus_refs=ordered_corpora,
        cases=ordered_cases,
        runtime_profile=runtime_profile,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    resolved_artifact_root = _prepare_empty_artifact_root(artifact_root)
    observations: list[BenchmarkCaseResultV1] = []
    artifact_refs: list[str] = []
    artifact_bindings: list[BenchmarkArtifactBindingV1] = []
    for case in ordered_cases:
        case_output_dir = resolved_artifact_root / "cases" / case.case_id
        case_output_dir.mkdir(parents=True)
        observed, measured_latency_ms, measured_peak_memory_mb = (
            _execute_case_with_runner_observation(
                executor=executor,
                case=case,
                case_output_dir=case_output_dir,
            )
        )
        _validate_observation_metrics(
            observed,
            metric_registry=metric_registry,
            threshold_set=threshold_set,
        )
        case_refs = (*observed.output_refs, *observed.evidence_refs)
        if len(case_refs) != len(set(case_refs)):
            raise BenchmarkAuthorityValidationError(
                f"case {case.case_id} must use unique artifact refs"
            )
        artifact_refs.extend(observed.output_refs)
        artifact_refs.extend(observed.evidence_refs)
        case_artifact_bindings = [
            _bind_observed_artifact(
                artifact_root=resolved_artifact_root,
                relative_path=relative_path,
                artifact_class="output",
                case_id=case.case_id,
            )
            for relative_path in observed.output_refs
        ]
        case_artifact_bindings.extend(
            _bind_observed_artifact(
                artifact_root=resolved_artifact_root,
                relative_path=relative_path,
                artifact_class="evidence",
                case_id=case.case_id,
            )
            for relative_path in observed.evidence_refs
        )
        if observed.artifact_size_bytes != sum(
            binding.size_bytes for binding in case_artifact_bindings
        ):
            raise BenchmarkAuthorityValidationError(
                f"case {case.case_id} artifact size does not match observed files"
            )
        artifact_bindings.extend(case_artifact_bindings)
        observations.append(
            BenchmarkCaseResultV1(
                case_ref=case,
                status=observed.status,
                metrics=tuple(sorted(observed.metrics, key=lambda item: item.metric_id)),
                latency_ms=measured_latency_ms,
                peak_memory_mb=measured_peak_memory_mb,
                artifact_size_bytes=observed.artifact_size_bytes,
                output_refs=observed.output_refs,
                evidence_refs=observed.evidence_refs,
                failure_reason=observed.failure_reason,
            )
        )
    if len(artifact_refs) != len(set(artifact_refs)):
        raise BenchmarkAuthorityValidationError(
            "case outputs and evidence must use unique artifact refs"
        )
    registered_refs = _validated_refs(
        tuple(sorted(artifact_refs)),
        label="run artifact_refs",
    )
    actual_refs = _scan_regular_file_refs_bounded(
        resolved_artifact_root,
        label="observed artifact root",
    )
    if actual_refs != registered_refs:
        raise BenchmarkAuthorityValidationError(
            "observed artifact root contains missing or unregistered output"
        )
    final_artifact_bindings = tuple(
        _bind_observed_artifact(
            artifact_root=resolved_artifact_root,
            relative_path=relative_path,
            artifact_class=cast("ArtifactEvidenceClass", artifact_class),
            case_id=result.case_ref.case_id,
        )
        for result in observations
        for artifact_class, refs in (
            ("output", result.output_refs),
            ("evidence", result.evidence_refs),
        )
        for relative_path in refs
    )
    if final_artifact_bindings != tuple(artifact_bindings):
        raise BenchmarkAuthorityValidationError(
            "observed artifacts changed after their initial runner binding"
        )
    artifact_bindings = list(final_artifact_bindings)
    manifest_seed = BenchmarkRunManifestV1(
        benchmark_id=benchmark_id,
        run_id=run_id,
        observation_kind="observed_runtime",
        evaluation_role=threshold_set.evaluation_role,
        source_identity=source_identity,
        corpus_refs=ordered_corpora,
        case_refs=ordered_cases,
        runtime_profile=runtime_profile,
        executor_binding=(
            _registered_executor_binding_for_callable(executor)
            if executor_binding is None
            else executor_binding
        ),
        metric_registry_sha256=metric_registry.registry_sha256,
        threshold_set_id=threshold_set.threshold_set_id,
        threshold_revision=threshold_set.revision,
        threshold_set_sha256=threshold_set.threshold_set_sha256,
        raw_evidence_policy=raw_evidence_policy,
        artifact_refs=registered_refs,
        artifact_bindings=tuple(
            sorted(artifact_bindings, key=lambda binding: binding.relative_path)
        ),
        nonclaims=_NONCLAIMS,
        run_manifest_sha256="0" * 64,
    )
    run_manifest = replace(
        manifest_seed,
        run_manifest_sha256=_sha256_payload(manifest_seed.payload_without_hash()),
    )
    case_results = tuple(observations)
    slice_ids = sorted(
        {"all", *(slice_id for case in ordered_cases for slice_id in case.slice_ids)}
    )
    slice_results = tuple(
        _build_slice_result(
            slice_id,
            case_results,
            metric_registry=metric_registry,
        )
        for slice_id in slice_ids
    )
    evaluations = _evaluate_thresholds(slices=slice_results, threshold_set=threshold_set)
    counts = {
        status: sum(result.status == status for result in case_results)
        for status in ("processed", "failed", "skipped", "timeout", "oom")
    }
    failure_reasons = [
        evaluation.failure_reason
        for evaluation in evaluations
        if not evaluation.passed and evaluation.failure_reason is not None
    ]
    for status, cap in (
        ("failed", threshold_set.max_failed_cases),
        ("skipped", threshold_set.max_skipped_cases),
        ("timeout", threshold_set.max_timeout_cases),
        ("oom", threshold_set.max_oom_cases),
    ):
        if counts[status] > cap:
            failure_reasons.append(f"{status} case count {counts[status]} exceeds frozen cap {cap}")
    total_latency_ms = round(sum(result.latency_ms for result in case_results), 12)
    throughput = (
        round(counts["processed"] / (total_latency_ms / 1000), 12) if total_latency_ms > 0 else None
    )
    report_seed = BenchmarkQualityReportV1(
        run_manifest=run_manifest,
        case_results=case_results,
        slice_results=slice_results,
        threshold_evaluations=evaluations,
        input_count=len(case_results),
        processed_count=counts["processed"],
        failed_count=counts["failed"],
        skipped_count=counts["skipped"],
        timeout_count=counts["timeout"],
        oom_count=counts["oom"],
        total_latency_ms=total_latency_ms,
        throughput_cases_per_second=throughput,
        peak_memory_mb=max((result.peak_memory_mb for result in case_results), default=0.0),
        artifact_size_bytes=sum(result.artifact_size_bytes for result in case_results),
        threshold_passed=not failure_reasons,
        failure_reasons=tuple(failure_reasons),
        report_sha256="0" * 64,
        observed_artifact_root=None,
    )
    report_sha256 = _sha256_payload(report_seed.payload_without_hash())
    return replace(
        report_seed,
        report_sha256=report_sha256,
        observed_artifact_root=resolved_artifact_root,
    )


def _validate_report_consistency(
    report: BenchmarkQualityReportV1,
    *,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
) -> None:
    _validate_run_inputs(
        corpus_refs=report.run_manifest.corpus_refs,
        cases=report.run_manifest.case_refs,
        runtime_profile=report.run_manifest.runtime_profile,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    case_results = report.case_results
    if tuple(result.case_ref for result in case_results) != report.run_manifest.case_refs:
        raise BenchmarkAuthorityValidationError(
            "quality report cases drifted from the run manifest"
        )
    for result in case_results:
        metric_ids = tuple(metric.metric_id for metric in result.metrics)
        if metric_ids != tuple(sorted(metric_ids)):
            raise BenchmarkAuthorityValidationError(
                "quality report case metrics must use deterministic ordering"
            )
        observation = BenchmarkCaseObservationV1(
            status=result.status,
            metrics=result.metrics,
            artifact_size_bytes=result.artifact_size_bytes,
            output_refs=result.output_refs,
            evidence_refs=result.evidence_refs,
            failure_reason=result.failure_reason,
        )
        _validate_observation_metrics(
            observation,
            metric_registry=metric_registry,
            threshold_set=threshold_set,
        )
    counts = {
        status: sum(result.status == status for result in case_results)
        for status in ("processed", "failed", "skipped", "timeout", "oom")
    }
    if (
        report.input_count != len(case_results)
        or report.processed_count != counts["processed"]
        or report.failed_count != counts["failed"]
        or report.skipped_count != counts["skipped"]
        or report.timeout_count != counts["timeout"]
        or report.oom_count != counts["oom"]
    ):
        raise BenchmarkAuthorityValidationError("quality report status counts are inconsistent")
    expected_refs = tuple(
        sorted(
            ref for result in case_results for ref in (*result.output_refs, *result.evidence_refs)
        )
    )
    bindings = report.run_manifest.artifact_bindings
    binding_refs = tuple(binding.relative_path for binding in bindings)
    if (
        len(expected_refs) != len(set(expected_refs))
        or expected_refs != report.run_manifest.artifact_refs
        or binding_refs != expected_refs
    ):
        raise BenchmarkAuthorityValidationError(
            "quality report artifact refs and bindings are inconsistent"
        )
    expected_classes = {
        ref: artifact_class
        for result in case_results
        for artifact_class, refs in (
            ("output", result.output_refs),
            ("evidence", result.evidence_refs),
        )
        for ref in refs
    }
    if any(
        binding.artifact_class != expected_classes[binding.relative_path] for binding in bindings
    ):
        raise BenchmarkAuthorityValidationError(
            "quality report artifact visibility classes are inconsistent"
        )
    result_artifact_size = sum(result.artifact_size_bytes for result in case_results)
    binding_artifact_size = sum(binding.size_bytes for binding in bindings)
    if not (report.artifact_size_bytes == result_artifact_size == binding_artifact_size):
        raise BenchmarkAuthorityValidationError("quality report artifact sizes are inconsistent")
    total_latency_ms = round(sum(result.latency_ms for result in case_results), 12)
    expected_throughput = (
        round(counts["processed"] / (total_latency_ms / 1000), 12) if total_latency_ms > 0 else None
    )
    if (
        report.total_latency_ms != total_latency_ms
        or report.throughput_cases_per_second != expected_throughput
        or report.peak_memory_mb
        != max((result.peak_memory_mb for result in case_results), default=0.0)
    ):
        raise BenchmarkAuthorityValidationError(
            "quality report runtime observations are inconsistent"
        )
    expected_slice_ids = sorted(
        {
            "all",
            *(slice_id for result in case_results for slice_id in result.case_ref.slice_ids),
        }
    )
    expected_slices = tuple(
        _build_slice_result(
            slice_id,
            case_results,
            metric_registry=metric_registry,
        )
        for slice_id in expected_slice_ids
    )
    if report.slice_results != expected_slices:
        raise BenchmarkAuthorityValidationError(
            "quality report slice aggregates are inconsistent with case results"
        )
    expected_evaluations = _evaluate_thresholds(
        slices=expected_slices,
        threshold_set=threshold_set,
    )
    if report.threshold_evaluations != expected_evaluations:
        raise BenchmarkAuthorityValidationError(
            "quality report threshold evaluations are inconsistent"
        )
    expected_failures = [
        evaluation.failure_reason
        for evaluation in expected_evaluations
        if not evaluation.passed and evaluation.failure_reason is not None
    ]
    for status, cap in (
        ("failed", threshold_set.max_failed_cases),
        ("skipped", threshold_set.max_skipped_cases),
        ("timeout", threshold_set.max_timeout_cases),
        ("oom", threshold_set.max_oom_cases),
    ):
        if counts[status] > cap:
            expected_failures.append(
                f"{status} case count {counts[status]} exceeds frozen cap {cap}"
            )
    if report.failure_reasons != tuple(expected_failures) or report.threshold_passed != (
        not expected_failures
    ):
        raise BenchmarkAuthorityValidationError(
            "quality report release-gate outcome is inconsistent"
        )


def _validate_report_artifact_root(report: BenchmarkQualityReportV1) -> None:
    artifact_root = report.observed_artifact_root
    if artifact_root is None:
        raise BenchmarkAuthorityValidationError("report lacks runner-owned artifact-root authority")
    if artifact_root.is_symlink() or not artifact_root.is_dir():
        raise BenchmarkAuthorityValidationError(
            "runner-owned artifact root is missing, not a directory, or a symlink"
        )
    try:
        resolved_root = artifact_root.resolve(strict=True)
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "runner-owned artifact root cannot be resolved"
        ) from exc
    actual_refs = _scan_regular_file_refs_bounded(
        resolved_root,
        label="runner-owned artifact root",
    )
    if actual_refs != report.run_manifest.artifact_refs:
        raise BenchmarkAuthorityValidationError(
            "runner-owned artifact root drifted from registered artifact refs"
        )
    rebound = tuple(
        sorted(
            (
                _bind_observed_artifact(
                    artifact_root=resolved_root,
                    relative_path=relative_path,
                    artifact_class=cast("ArtifactEvidenceClass", artifact_class),
                    case_id=result.case_ref.case_id,
                )
                for result in report.case_results
                for artifact_class, refs in (
                    ("output", result.output_refs),
                    ("evidence", result.evidence_refs),
                )
                for relative_path in refs
            ),
            key=lambda binding: binding.relative_path,
        )
    )
    if rebound != report.run_manifest.artifact_bindings:
        raise BenchmarkAuthorityValidationError(
            "runner-owned artifacts changed after report construction"
        )


def _case_result_reexecution_payload(result: BenchmarkCaseResultV1) -> dict[str, object]:
    payload = result.to_payload()
    payload.pop("latency_ms")
    payload.pop("peak_memory_mb")
    return payload


def _report_reexecution_payload(report: BenchmarkQualityReportV1) -> dict[str, object]:
    return {
        "artifact_size_bytes": report.artifact_size_bytes,
        "case_results": [
            _case_result_reexecution_payload(result) for result in report.case_results
        ],
        "failed_count": report.failed_count,
        "failure_reasons": list(report.failure_reasons),
        "input_count": report.input_count,
        "oom_count": report.oom_count,
        "processed_count": report.processed_count,
        "run_manifest": report.run_manifest.to_payload(),
        "skipped_count": report.skipped_count,
        "slice_results": [result.to_payload() for result in report.slice_results],
        "threshold_evaluations": [
            evaluation.to_payload() for evaluation in report.threshold_evaluations
        ],
        "threshold_passed": report.threshold_passed,
        "timeout_count": report.timeout_count,
    }


def _reexecute_registered_report_v1(
    report: BenchmarkQualityReportV1,
    *,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
    private_runtime_context_path: Path | None,
) -> None:
    binding = report.run_manifest.executor_binding
    _require_registered_executor_binding_v1(binding)
    if binding is None:
        raise BenchmarkAuthorityValidationError(
            "observed report lacks a registered executor binding"
        )
    expected_binding, executor = _resolve_registered_executor_v1(
        binding.executor_id,
        private_runtime_context_path=private_runtime_context_path,
    )
    if expected_binding != binding:
        raise BenchmarkAuthorityValidationError(
            "private runtime context differs from the persisted executor binding"
        )
    with TemporaryDirectory(prefix="zephyr-benchmark-authority-replay-") as temporary_root:
        replay = run_observed_benchmark_v1(
            benchmark_id=report.run_manifest.benchmark_id,
            run_id=report.run_manifest.run_id,
            source_identity=report.run_manifest.source_identity,
            corpus_refs=report.run_manifest.corpus_refs,
            cases=report.run_manifest.case_refs,
            runtime_profile=report.run_manifest.runtime_profile,
            metric_registry=metric_registry,
            threshold_set=threshold_set,
            executor=executor,
            artifact_root=Path(temporary_root) / "observed",
            raw_evidence_policy=report.run_manifest.raw_evidence_policy,
            executor_binding=expected_binding,
        )
        if _report_reexecution_payload(replay) != _report_reexecution_payload(report):
            raise BenchmarkAuthorityValidationError(
                "persisted benchmark report differs from registered executor re-execution"
            )


def _validate_observed_report_authority(
    report: BenchmarkQualityReportV1,
    *,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
) -> None:
    _validate_report_consistency(
        report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    _require_registered_executor_binding_v1(report.run_manifest.executor_binding)
    _validate_registered_report_profile_v1(report, threshold_set=threshold_set)
    _require_release_eligible_worktree_v1()
    current_source_identity = build_repository_source_identity_v1()
    if report.run_manifest.source_identity != current_source_identity:
        raise BenchmarkAuthorityValidationError(
            "report source identity drifted from the current repository state"
        )
    _validate_report_artifact_root(report)


def build_benchmark_release_decision_v1(
    *,
    report: BenchmarkQualityReportV1,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
) -> BenchmarkReleaseDecisionV1:
    failures = list(report.failure_reasons)
    try:
        _validate_report_consistency(
            report,
            metric_registry=metric_registry,
            threshold_set=threshold_set,
        )
    except BenchmarkAuthorityValidationError as exc:
        failures.append(str(exc))
    try:
        _require_registered_executor_binding_v1(report.run_manifest.executor_binding)
    except BenchmarkAuthorityValidationError as exc:
        failures.append(str(exc))
    try:
        _validate_registered_report_profile_v1(report, threshold_set=threshold_set)
    except BenchmarkAuthorityValidationError as exc:
        failures.append(str(exc))
    try:
        _require_release_eligible_worktree_v1()
    except BenchmarkAuthorityValidationError as exc:
        failures.append(str(exc))
    try:
        if report.run_manifest.source_identity != build_repository_source_identity_v1():
            raise BenchmarkAuthorityValidationError(
                "report source identity drifted from the current repository state"
            )
    except BenchmarkAuthorityValidationError as exc:
        failures.append(str(exc))
    try:
        _validate_report_artifact_root(report)
    except BenchmarkAuthorityValidationError as exc:
        failures.append(str(exc))
    if report.run_manifest.observation_kind != "observed_runtime":
        failures.append("imported, fixture, or simulated report is not release eligible")
    if report.report_sha256 != _sha256_payload(report.payload_without_hash()):
        failures.append("quality report content seal is invalid")
    if report.run_manifest.run_manifest_sha256 != _sha256_payload(
        report.run_manifest.payload_without_hash()
    ):
        failures.append("run manifest content seal is invalid")
    if report.run_manifest.threshold_set_sha256 != threshold_set.threshold_set_sha256:
        failures.append("threshold set changed after benchmark execution")
    if (
        report.run_manifest.threshold_set_id != threshold_set.threshold_set_id
        or report.run_manifest.threshold_revision != threshold_set.revision
    ):
        failures.append("threshold set identity changed after benchmark execution")
    if report.run_manifest.metric_registry_sha256 != threshold_set.metric_registry_sha256:
        failures.append("metric registry changed after benchmark execution")
    try:
        _validate_threshold_freeze_provenance(
            threshold_set=threshold_set,
            metric_registry=metric_registry,
            evaluated_code_sha=report.run_manifest.source_identity.code_sha,
        )
    except BenchmarkAuthorityValidationError as exc:
        failures.append(str(exc))
    if report.run_manifest.runtime_profile.sha256 != threshold_set.allowed_runtime_profile_sha256:
        failures.append("runtime/provider/model profile drifted from threshold authority")
    binding = report.run_manifest.executor_binding
    expected_scope = (
        "framework_conformance_only"
        if binding is not None and binding.executor_id == P6_G04A_FRAMEWORK_EXECUTOR_ID
        else P6_Q01_OCR_BOUNDARY_AUTHORITY_SCOPE
        if binding is not None and binding.executor_id == P6_Q01_OCR_BOUNDARY_EXECUTOR_ID
        else None
    )
    if expected_scope is None or threshold_set.authority_scope != expected_scope:
        failures.append("benchmark authority scope is not registered for the executor")
    if not report.threshold_passed and not failures:
        failures.append("quality report failed frozen thresholds")
    status: ReleaseDecisionStatus = "fail" if failures else "pass"
    seed = BenchmarkReleaseDecisionV1(
        benchmark_id=report.run_manifest.benchmark_id,
        run_id=report.run_manifest.run_id,
        report_sha256=report.report_sha256,
        threshold_set_id=threshold_set.threshold_set_id,
        threshold_revision=threshold_set.revision,
        threshold_set_sha256=threshold_set.threshold_set_sha256,
        status=status,
        release_blocking=True,
        failure_reasons=tuple(failures),
        nonclaims=_NONCLAIMS,
        decision_sha256="0" * 64,
    )
    return replace(
        seed,
        decision_sha256=_sha256_payload(seed.payload_without_hash()),
    )


def build_benchmark_comparison_report_v1(
    *,
    baseline: BenchmarkQualityReportV1,
    candidate: BenchmarkQualityReportV1,
) -> BenchmarkComparisonReportV1:
    reasons: list[str] = []
    baseline_manifest = baseline.run_manifest
    candidate_manifest = candidate.run_manifest
    if baseline_manifest.benchmark_id != candidate_manifest.benchmark_id:
        reasons.append("benchmark identities differ")
    if [item.to_payload() for item in baseline_manifest.corpus_refs] != [
        item.to_payload() for item in candidate_manifest.corpus_refs
    ]:
        reasons.append("corpus identities differ")
    if [item.to_payload() for item in baseline_manifest.case_refs] != [
        item.to_payload() for item in candidate_manifest.case_refs
    ]:
        reasons.append("case identities differ")
    if baseline_manifest.metric_registry_sha256 != candidate_manifest.metric_registry_sha256:
        reasons.append("metric registries differ")
    baseline_slices = {item.slice_id: item for item in baseline.slice_results}
    candidate_slices = {item.slice_id: item for item in candidate.slice_results}
    if frozenset(baseline_slices) != frozenset(candidate_slices):
        reasons.append("slice sets differ")
    deltas: list[tuple[str, str, float]] = []
    for slice_id in sorted(set(baseline_slices) & set(candidate_slices)):
        baseline_metrics = {
            item.metric_id: item.value for item in baseline_slices[slice_id].metrics
        }
        candidate_metrics = {
            item.metric_id: item.value for item in candidate_slices[slice_id].metrics
        }
        if frozenset(baseline_metrics) != frozenset(candidate_metrics):
            reasons.append(f"metric sets differ for slice {slice_id}")
        deltas.extend(
            (
                slice_id,
                metric_id,
                round(candidate_metrics[metric_id] - baseline_metrics[metric_id], 12),
            )
            for metric_id in sorted(set(baseline_metrics) & set(candidate_metrics))
        )
    seed = BenchmarkComparisonReportV1(
        baseline_report_sha256=baseline.report_sha256,
        candidate_report_sha256=candidate.report_sha256,
        metric_deltas=tuple(deltas),
        comparable=not reasons,
        reasons=tuple(reasons),
        comparison_sha256="0" * 64,
    )
    return BenchmarkComparisonReportV1(
        baseline_report_sha256=seed.baseline_report_sha256,
        candidate_report_sha256=seed.candidate_report_sha256,
        metric_deltas=seed.metric_deltas,
        comparable=seed.comparable,
        reasons=seed.reasons,
        comparison_sha256=_sha256_payload(seed.payload_without_hash()),
    )


def build_benchmark_comparison_release_decision_v1(
    *,
    comparison: BenchmarkComparisonReportV1,
    baseline_decision: BenchmarkReleaseDecisionV1,
    candidate_decision: BenchmarkReleaseDecisionV1,
    metric_registry: BenchmarkMetricRegistryV1,
) -> BenchmarkComparisonReleaseDecisionV1:
    _require_loaded_metric_registry(metric_registry)
    failures: list[str] = []
    if comparison.comparison_sha256 != _sha256_payload(comparison.payload_without_hash()):
        failures.append("comparison report content seal is invalid")
    if baseline_decision.decision_sha256 != _sha256_payload(
        baseline_decision.payload_without_hash()
    ):
        failures.append("baseline release decision content seal is invalid")
    if candidate_decision.decision_sha256 != _sha256_payload(
        candidate_decision.payload_without_hash()
    ):
        failures.append("candidate release decision content seal is invalid")
    if comparison.baseline_report_sha256 != baseline_decision.report_sha256:
        failures.append("baseline comparison/report decision binding drifted")
    if comparison.candidate_report_sha256 != candidate_decision.report_sha256:
        failures.append("candidate comparison/report decision binding drifted")
    if baseline_decision.status != "pass":
        failures.append("baseline authority decision failed")
    if candidate_decision.status != "pass":
        failures.append("candidate authority decision failed")
    if not comparison.comparable:
        failures.append(
            "baseline and candidate reports are not comparable: " + ", ".join(comparison.reasons)
        )
    metric_ids_by_slice: dict[str, list[str]] = {}
    for slice_id, metric_id, _ in comparison.metric_deltas:
        metric_ids_by_slice.setdefault(slice_id, []).append(metric_id)
    expected_metric_ids = tuple(metric.metric_id for metric in metric_registry.metrics)
    if not metric_ids_by_slice:
        failures.append("comparison contains no slice metrics")
    for slice_id, metric_ids in sorted(metric_ids_by_slice.items()):
        if tuple(metric_ids) != expected_metric_ids:
            failures.append(
                f"comparison metric set drifted from the metric registry for slice {slice_id}"
            )
    regressions: list[tuple[str, str]] = []
    for slice_id, metric_id, delta in comparison.metric_deltas:
        metric = metric_registry.by_id(metric_id)
        if (metric.direction == "maximize" and delta < 0) or (
            metric.direction == "minimize" and delta > 0
        ):
            regressions.append((slice_id, metric_id))
            failures.append(
                "regression detected for "
                f"{slice_id}/{metric_id}: direction={metric.direction}, delta={delta}"
            )
    seed = BenchmarkComparisonReleaseDecisionV1(
        baseline_decision_sha256=baseline_decision.decision_sha256,
        candidate_decision_sha256=candidate_decision.decision_sha256,
        comparison_sha256=comparison.comparison_sha256,
        status="fail" if failures else "pass",
        release_blocking=True,
        regression_metric_refs=tuple(sorted(regressions)),
        failure_reasons=tuple(failures),
        nonclaims=_NONCLAIMS,
        decision_sha256="0" * 64,
    )
    return replace(
        seed,
        decision_sha256=_sha256_payload(seed.payload_without_hash()),
    )


def _parse_corpus_ref_payload(value: object, *, label: str) -> BenchmarkCorpusRefV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "adapter_version",
                "dataset_id",
                "file_manifest_sha256",
                "known_contamination",
                "public_artifact_allowed",
                "revision_or_release",
                "selection_filter",
                "splits",
            }
        ),
        label=label,
    )
    return BenchmarkCorpusRefV1(
        dataset_id=_expect_identifier(payload["dataset_id"], label=f"{label}.dataset_id"),
        revision_or_release=_expect_version(
            payload["revision_or_release"],
            label=f"{label}.revision_or_release",
        ),
        file_manifest_sha256=_expect_sha256(
            payload["file_manifest_sha256"],
            label=f"{label}.file_manifest_sha256",
        ),
        splits=_expect_string_tuple(
            payload["splits"],
            label=f"{label}.splits",
            maximum=128,
            identifiers=True,
        ),
        selection_filter=_expect_string_tuple(
            payload["selection_filter"],
            label=f"{label}.selection_filter",
            maximum=512,
        ),
        adapter_version=_expect_version(
            payload["adapter_version"],
            label=f"{label}.adapter_version",
        ),
        public_artifact_allowed=_expect_bool(
            payload["public_artifact_allowed"],
            label=f"{label}.public_artifact_allowed",
        ),
        known_contamination=_expect_string_tuple(
            payload["known_contamination"],
            label=f"{label}.known_contamination",
            maximum=128,
        ),
    )


def _parse_case_ref_payload(value: object, *, label: str) -> BenchmarkCaseRefV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "case_id",
                "corpus_id",
                "corpus_split",
                "evaluation_role",
                "ground_truth_sha256",
                "input_sha256",
                "mandatory",
                "slice_ids",
            }
        ),
        label=label,
    )
    role = _expect_string(payload["evaluation_role"], label=f"{label}.evaluation_role")
    return BenchmarkCaseRefV1(
        case_id=_expect_identifier(payload["case_id"], label=f"{label}.case_id"),
        corpus_id=_expect_identifier(payload["corpus_id"], label=f"{label}.corpus_id"),
        corpus_split=_expect_identifier(
            payload["corpus_split"],
            label=f"{label}.corpus_split",
        ),
        evaluation_role=cast("EvaluationRole", role),
        slice_ids=_expect_string_tuple(
            payload["slice_ids"],
            label=f"{label}.slice_ids",
            maximum=_MAX_SLICES,
            identifiers=True,
        ),
        input_sha256=_expect_sha256(
            payload["input_sha256"],
            label=f"{label}.input_sha256",
        ),
        ground_truth_sha256=_expect_sha256(
            payload["ground_truth_sha256"],
            label=f"{label}.ground_truth_sha256",
        ),
        mandatory=_expect_bool(payload["mandatory"], label=f"{label}.mandatory"),
    )


def _parse_runtime_profile_payload(
    value: object,
    *,
    label: str,
) -> BenchmarkRuntimeProfileV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "cpu",
                "deterministic_settings",
                "device",
                "gpu",
                "library_versions",
                "model_id",
                "model_revision",
                "os_name",
                "os_version",
                "profile_id",
                "provider_id",
                "provider_version",
                "python_version",
                "ram_mb",
                "runtime_id",
                "runtime_version",
                "vram_mb",
            }
        ),
        label=label,
    )
    return BenchmarkRuntimeProfileV1(
        profile_id=_expect_identifier(payload["profile_id"], label=f"{label}.profile_id"),
        provider_id=_expect_identifier(
            payload["provider_id"],
            label=f"{label}.provider_id",
        ),
        provider_version=_expect_version(
            payload["provider_version"],
            label=f"{label}.provider_version",
        ),
        model_id=_expect_identifier(payload["model_id"], label=f"{label}.model_id"),
        model_revision=_expect_version(
            payload["model_revision"],
            label=f"{label}.model_revision",
        ),
        runtime_id=_expect_identifier(payload["runtime_id"], label=f"{label}.runtime_id"),
        runtime_version=_expect_version(
            payload["runtime_version"],
            label=f"{label}.runtime_version",
        ),
        device=_expect_string(payload["device"], label=f"{label}.device", maximum=256),
        os_name=_expect_version(payload["os_name"], label=f"{label}.os_name"),
        os_version=_expect_version(payload["os_version"], label=f"{label}.os_version"),
        python_version=_expect_version(
            payload["python_version"],
            label=f"{label}.python_version",
        ),
        cpu=_expect_string(payload["cpu"], label=f"{label}.cpu", maximum=256),
        gpu=_expect_string(payload["gpu"], label=f"{label}.gpu", maximum=256),
        ram_mb=_expect_int(payload["ram_mb"], label=f"{label}.ram_mb"),
        vram_mb=_expect_int(payload["vram_mb"], label=f"{label}.vram_mb"),
        deterministic_settings=_expect_string_tuple(
            payload["deterministic_settings"],
            label=f"{label}.deterministic_settings",
            maximum=128,
        ),
        library_versions=_expect_string_tuple(
            payload["library_versions"],
            label=f"{label}.library_versions",
            maximum=512,
        ),
    )


def _parse_source_identity_payload(
    value: object,
    *,
    label: str,
) -> BenchmarkSourceIdentityV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "code_sha",
                "dependency_lock_sha256",
                "dirty_worktree_policy",
                "dirty_worktree_sha256",
                "dirty_worktree_state",
            }
        ),
        label=label,
    )
    policy = _expect_string(
        payload["dirty_worktree_policy"],
        label=f"{label}.dirty_worktree_policy",
    )
    state = _expect_string(
        payload["dirty_worktree_state"],
        label=f"{label}.dirty_worktree_state",
    )
    dirty_sha = payload["dirty_worktree_sha256"]
    return BenchmarkSourceIdentityV1(
        code_sha=_expect_git_object_id(payload["code_sha"], label=f"{label}.code_sha"),
        dependency_lock_sha256=_expect_sha256(
            payload["dependency_lock_sha256"],
            label=f"{label}.dependency_lock_sha256",
        ),
        dirty_worktree_policy=cast("DirtyWorktreePolicy", policy),
        dirty_worktree_state=cast("DirtyWorktreeState", state),
        dirty_worktree_sha256=(
            None
            if dirty_sha is None
            else _expect_sha256(dirty_sha, label=f"{label}.dirty_worktree_sha256")
        ),
    )


def _parse_artifact_binding_payload(
    value: object,
    *,
    label: str,
) -> BenchmarkArtifactBindingV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset({"artifact_class", "relative_path", "sha256", "size_bytes"}),
        label=label,
    )
    artifact_class = _expect_string(
        payload["artifact_class"],
        label=f"{label}.artifact_class",
    )
    return BenchmarkArtifactBindingV1(
        relative_path=_expect_string(
            payload["relative_path"],
            label=f"{label}.relative_path",
        ),
        artifact_class=cast("ArtifactEvidenceClass", artifact_class),
        sha256=_expect_sha256(payload["sha256"], label=f"{label}.sha256"),
        size_bytes=_expect_int(payload["size_bytes"], label=f"{label}.size_bytes"),
    )


def _parse_executor_binding_payload(
    value: object,
    *,
    label: str,
) -> BenchmarkExecutorBindingV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "code_sha256",
                "executor_id",
                "module",
                "qualname",
                "revision",
                "source_ref",
                "source_sha256",
                "private_runtime_context",
            }
        ),
        label=label,
    )
    raw_context = payload["private_runtime_context"]
    context_binding: BenchmarkPrivateRuntimeContextBindingV1 | None = None
    if raw_context is not None:
        context_payload = _expect_object(
            raw_context,
            label=f"{label}.private_runtime_context",
        )
        _expect_exact_keys(
            context_payload,
            expected=frozenset(
                {
                    "config_sha256",
                    "context_id",
                    "revision",
                    "size_bytes",
                }
            ),
            label=f"{label}.private_runtime_context",
        )
        context_binding = BenchmarkPrivateRuntimeContextBindingV1(
            context_id=_expect_identifier(
                context_payload["context_id"],
                label=f"{label}.private_runtime_context.context_id",
            ),
            revision=_expect_version(
                context_payload["revision"],
                label=f"{label}.private_runtime_context.revision",
            ),
            config_sha256=_expect_sha256(
                context_payload["config_sha256"],
                label=f"{label}.private_runtime_context.config_sha256",
            ),
            size_bytes=_expect_int(
                context_payload["size_bytes"],
                label=f"{label}.private_runtime_context.size_bytes",
                minimum=1,
                maximum=_MAX_PRIVATE_RUNTIME_CONTEXT_BYTES,
            ),
        )
    return BenchmarkExecutorBindingV1(
        executor_id=_expect_identifier(
            payload["executor_id"],
            label=f"{label}.executor_id",
        ),
        revision=_expect_version(payload["revision"], label=f"{label}.revision"),
        module=_expect_string(payload["module"], label=f"{label}.module"),
        qualname=_expect_string(payload["qualname"], label=f"{label}.qualname"),
        source_ref=_expect_string(payload["source_ref"], label=f"{label}.source_ref"),
        source_sha256=_expect_sha256(
            payload["source_sha256"],
            label=f"{label}.source_sha256",
        ),
        code_sha256=_expect_sha256(
            payload["code_sha256"],
            label=f"{label}.code_sha256",
        ),
        private_runtime_context=context_binding,
    )


def _parse_run_manifest_payload(value: object) -> BenchmarkRunManifestV1:
    manifest = _expect_object(value, label="benchmark run manifest")
    _expect_exact_keys(
        manifest,
        expected=frozenset(
            {
                "artifact_bindings",
                "artifact_refs",
                "benchmark_id",
                "case_refs",
                "corpus_refs",
                "evaluation_role",
                "executor_binding",
                "metric_registry_sha256",
                "nonclaims",
                "observation_kind",
                "raw_evidence_policy",
                "run_id",
                "run_manifest_sha256",
                "runtime_profile",
                "schema_version",
                "source_identity",
                "threshold_revision",
                "threshold_set_id",
                "threshold_set_sha256",
            }
        ),
        label="benchmark run manifest",
    )
    if manifest["schema_version"] != P6_G04A_RUN_MANIFEST_SCHEMA:
        raise BenchmarkAuthorityValidationError("run manifest schema_version is invalid")
    corpus_values = _expect_list(
        manifest["corpus_refs"],
        label="run_manifest.corpus_refs",
        maximum=128,
    )
    case_values = _expect_list(
        manifest["case_refs"],
        label="run_manifest.case_refs",
        maximum=_MAX_CASES,
    )
    binding_values = _expect_list(
        manifest["artifact_bindings"],
        label="run_manifest.artifact_bindings",
        maximum=1024,
    )
    observation_kind = _expect_string(
        manifest["observation_kind"],
        label="run_manifest.observation_kind",
    )
    evaluation_role = _expect_string(
        manifest["evaluation_role"],
        label="run_manifest.evaluation_role",
    )
    raw_evidence_policy = _expect_string(
        manifest["raw_evidence_policy"],
        label="run_manifest.raw_evidence_policy",
    )
    raw_executor_binding = manifest["executor_binding"]
    parsed = BenchmarkRunManifestV1(
        benchmark_id=_expect_identifier(
            manifest["benchmark_id"],
            label="run_manifest.benchmark_id",
        ),
        run_id=_expect_identifier(manifest["run_id"], label="run_manifest.run_id"),
        observation_kind=cast("ObservationKind", observation_kind),
        evaluation_role=cast("EvaluationRole", evaluation_role),
        source_identity=_parse_source_identity_payload(
            manifest["source_identity"],
            label="run_manifest.source_identity",
        ),
        corpus_refs=tuple(
            _parse_corpus_ref_payload(value, label=f"run_manifest.corpus_refs[{index}]")
            for index, value in enumerate(corpus_values)
        ),
        case_refs=tuple(
            _parse_case_ref_payload(value, label=f"run_manifest.case_refs[{index}]")
            for index, value in enumerate(case_values)
        ),
        runtime_profile=_parse_runtime_profile_payload(
            manifest["runtime_profile"],
            label="run_manifest.runtime_profile",
        ),
        executor_binding=(
            None
            if raw_executor_binding is None
            else _parse_executor_binding_payload(
                raw_executor_binding,
                label="run_manifest.executor_binding",
            )
        ),
        metric_registry_sha256=_expect_sha256(
            manifest["metric_registry_sha256"],
            label="run_manifest.metric_registry_sha256",
        ),
        threshold_set_id=_expect_identifier(
            manifest["threshold_set_id"],
            label="run_manifest.threshold_set_id",
        ),
        threshold_revision=_expect_version(
            manifest["threshold_revision"],
            label="run_manifest.threshold_revision",
        ),
        threshold_set_sha256=_expect_sha256(
            manifest["threshold_set_sha256"],
            label="run_manifest.threshold_set_sha256",
        ),
        raw_evidence_policy=cast("RawEvidencePolicy", raw_evidence_policy),
        artifact_refs=_expect_string_tuple(
            manifest["artifact_refs"],
            label="run_manifest.artifact_refs",
            maximum=1024,
        ),
        artifact_bindings=tuple(
            _parse_artifact_binding_payload(
                value,
                label=f"run_manifest.artifact_bindings[{index}]",
            )
            for index, value in enumerate(binding_values)
        ),
        nonclaims=_expect_string_tuple(
            manifest["nonclaims"],
            label="run_manifest.nonclaims",
            maximum=64,
            identifiers=True,
        ),
        run_manifest_sha256=_expect_sha256(
            manifest["run_manifest_sha256"],
            label="run_manifest.run_manifest_sha256",
        ),
    )
    if parsed.run_manifest_sha256 != _sha256_payload(parsed.payload_without_hash()):
        raise BenchmarkAuthorityValidationError("run manifest content seal is invalid")
    return parsed


def _parse_metric_observation_payload(
    value: object,
    *,
    label: str,
) -> BenchmarkMetricObservationV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset({"denominator", "metric_id", "numerator", "value"}),
        label=label,
    )
    return BenchmarkMetricObservationV1(
        metric_id=_expect_identifier(payload["metric_id"], label=f"{label}.metric_id"),
        value=_expect_float(payload["value"], label=f"{label}.value"),
        numerator=_expect_optional_float(
            payload["numerator"],
            label=f"{label}.numerator",
        ),
        denominator=_expect_optional_float(
            payload["denominator"],
            label=f"{label}.denominator",
        ),
    )


def _parse_case_result_payload(value: object, *, label: str) -> BenchmarkCaseResultV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "artifact_size_bytes",
                "case_ref",
                "evidence_refs",
                "failure_reason",
                "latency_ms",
                "metrics",
                "output_refs",
                "peak_memory_mb",
                "status",
            }
        ),
        label=label,
    )
    metrics = _expect_list(payload["metrics"], label=f"{label}.metrics", maximum=_MAX_METRICS)
    status = _expect_string(payload["status"], label=f"{label}.status")
    return BenchmarkCaseResultV1(
        case_ref=_parse_case_ref_payload(payload["case_ref"], label=f"{label}.case_ref"),
        status=cast("CaseStatus", status),
        metrics=tuple(
            _parse_metric_observation_payload(item, label=f"{label}.metrics[{index}]")
            for index, item in enumerate(metrics)
        ),
        latency_ms=_expect_float(payload["latency_ms"], label=f"{label}.latency_ms"),
        peak_memory_mb=_expect_float(
            payload["peak_memory_mb"],
            label=f"{label}.peak_memory_mb",
        ),
        artifact_size_bytes=_expect_int(
            payload["artifact_size_bytes"],
            label=f"{label}.artifact_size_bytes",
        ),
        output_refs=_expect_string_tuple(
            payload["output_refs"],
            label=f"{label}.output_refs",
            maximum=512,
        ),
        evidence_refs=_expect_string_tuple(
            payload["evidence_refs"],
            label=f"{label}.evidence_refs",
            maximum=512,
        ),
        failure_reason=_expect_optional_string(
            payload["failure_reason"],
            label=f"{label}.failure_reason",
        ),
    )


def _parse_metric_aggregate_payload(
    value: object,
    *,
    label: str,
) -> BenchmarkMetricAggregateV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "case_count",
                "denominator_sum",
                "macro_value",
                "metric_id",
                "micro_value",
                "numerator_sum",
                "value",
            }
        ),
        label=label,
    )
    return BenchmarkMetricAggregateV1(
        metric_id=_expect_identifier(payload["metric_id"], label=f"{label}.metric_id"),
        value=_expect_float(payload["value"], label=f"{label}.value"),
        macro_value=_expect_float(payload["macro_value"], label=f"{label}.macro_value"),
        micro_value=_expect_float(payload["micro_value"], label=f"{label}.micro_value"),
        case_count=_expect_int(payload["case_count"], label=f"{label}.case_count"),
        numerator_sum=_expect_optional_float(
            payload["numerator_sum"],
            label=f"{label}.numerator_sum",
        ),
        denominator_sum=_expect_optional_float(
            payload["denominator_sum"],
            label=f"{label}.denominator_sum",
        ),
    )


def _parse_slice_result_payload(value: object, *, label: str) -> BenchmarkSliceResultV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "failed_count",
                "input_count",
                "metrics",
                "oom_count",
                "processed_count",
                "skipped_count",
                "slice_id",
                "timeout_count",
            }
        ),
        label=label,
    )
    metrics = _expect_list(payload["metrics"], label=f"{label}.metrics", maximum=_MAX_METRICS)
    return BenchmarkSliceResultV1(
        slice_id=_expect_identifier(payload["slice_id"], label=f"{label}.slice_id"),
        input_count=_expect_int(payload["input_count"], label=f"{label}.input_count"),
        processed_count=_expect_int(
            payload["processed_count"],
            label=f"{label}.processed_count",
        ),
        failed_count=_expect_int(payload["failed_count"], label=f"{label}.failed_count"),
        skipped_count=_expect_int(
            payload["skipped_count"],
            label=f"{label}.skipped_count",
        ),
        timeout_count=_expect_int(
            payload["timeout_count"],
            label=f"{label}.timeout_count",
        ),
        oom_count=_expect_int(payload["oom_count"], label=f"{label}.oom_count"),
        metrics=tuple(
            _parse_metric_aggregate_payload(item, label=f"{label}.metrics[{index}]")
            for index, item in enumerate(metrics)
        ),
    )


def _parse_threshold_evaluation_payload(
    value: object,
    *,
    label: str,
) -> BenchmarkThresholdEvaluationV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "failure_reason",
                "hard_gate",
                "metric_id",
                "observed_value",
                "operator",
                "passed",
                "slice_id",
                "threshold_value",
            }
        ),
        label=label,
    )
    operator = _expect_string(payload["operator"], label=f"{label}.operator")
    return BenchmarkThresholdEvaluationV1(
        metric_id=_expect_identifier(payload["metric_id"], label=f"{label}.metric_id"),
        slice_id=_expect_identifier(payload["slice_id"], label=f"{label}.slice_id"),
        observed_value=_expect_optional_float(
            payload["observed_value"],
            label=f"{label}.observed_value",
        ),
        operator=cast("ThresholdOperator", operator),
        threshold_value=_expect_float(
            payload["threshold_value"],
            label=f"{label}.threshold_value",
        ),
        hard_gate=_expect_bool(payload["hard_gate"], label=f"{label}.hard_gate"),
        passed=_expect_bool(payload["passed"], label=f"{label}.passed"),
        failure_reason=_expect_optional_string(
            payload["failure_reason"],
            label=f"{label}.failure_reason",
        ),
    )


def _parse_quality_report_payload(payload: Mapping[str, object]) -> BenchmarkQualityReportV1:
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "artifact_size_bytes",
                "case_results",
                "failed_count",
                "failure_reasons",
                "input_count",
                "nonclaims",
                "oom_count",
                "peak_memory_mb",
                "processed_count",
                "report_sha256",
                "run_manifest",
                "schema_version",
                "skipped_count",
                "slice_results",
                "threshold_evaluations",
                "threshold_passed",
                "throughput_cases_per_second",
                "timeout_count",
                "total_latency_ms",
            }
        ),
        label="benchmark quality report",
    )
    if payload["schema_version"] != P6_G04A_QUALITY_REPORT_SCHEMA:
        raise BenchmarkAuthorityValidationError("quality report schema_version is invalid")
    case_values = _expect_list(
        payload["case_results"],
        label="quality_report.case_results",
        maximum=_MAX_CASES,
    )
    slice_values = _expect_list(
        payload["slice_results"],
        label="quality_report.slice_results",
        maximum=_MAX_SLICES,
    )
    evaluation_values = _expect_list(
        payload["threshold_evaluations"],
        label="quality_report.threshold_evaluations",
        maximum=_MAX_METRICS * _MAX_SLICES,
    )
    report = BenchmarkQualityReportV1(
        run_manifest=_parse_run_manifest_payload(payload["run_manifest"]),
        case_results=tuple(
            _parse_case_result_payload(value, label=f"quality_report.case_results[{index}]")
            for index, value in enumerate(case_values)
        ),
        slice_results=tuple(
            _parse_slice_result_payload(value, label=f"quality_report.slice_results[{index}]")
            for index, value in enumerate(slice_values)
        ),
        threshold_evaluations=tuple(
            _parse_threshold_evaluation_payload(
                value,
                label=f"quality_report.threshold_evaluations[{index}]",
            )
            for index, value in enumerate(evaluation_values)
        ),
        input_count=_expect_int(payload["input_count"], label="quality_report.input_count"),
        processed_count=_expect_int(
            payload["processed_count"],
            label="quality_report.processed_count",
        ),
        failed_count=_expect_int(payload["failed_count"], label="quality_report.failed_count"),
        skipped_count=_expect_int(payload["skipped_count"], label="quality_report.skipped_count"),
        timeout_count=_expect_int(payload["timeout_count"], label="quality_report.timeout_count"),
        oom_count=_expect_int(payload["oom_count"], label="quality_report.oom_count"),
        total_latency_ms=_expect_float(
            payload["total_latency_ms"],
            label="quality_report.total_latency_ms",
        ),
        throughput_cases_per_second=_expect_optional_float(
            payload["throughput_cases_per_second"],
            label="quality_report.throughput_cases_per_second",
        ),
        peak_memory_mb=_expect_float(
            payload["peak_memory_mb"],
            label="quality_report.peak_memory_mb",
        ),
        artifact_size_bytes=_expect_int(
            payload["artifact_size_bytes"],
            label="quality_report.artifact_size_bytes",
        ),
        threshold_passed=_expect_bool(
            payload["threshold_passed"],
            label="quality_report.threshold_passed",
        ),
        failure_reasons=_expect_string_tuple(
            payload["failure_reasons"],
            label="quality_report.failure_reasons",
            maximum=_MAX_METRICS * _MAX_SLICES,
        ),
        report_sha256=_expect_sha256(
            payload["report_sha256"],
            label="quality_report.report_sha256",
        ),
        observed_artifact_root=None,
    )
    nonclaims = _expect_string_tuple(
        payload["nonclaims"],
        label="quality_report.nonclaims",
        maximum=64,
        identifiers=True,
    )
    if nonclaims != _NONCLAIMS:
        raise BenchmarkAuthorityValidationError("quality report nonclaims drifted")
    if report.report_sha256 != _sha256_payload(report.payload_without_hash()):
        raise BenchmarkAuthorityValidationError("quality report content seal is invalid")
    if report.run_manifest.observation_kind != "observed_runtime":
        raise BenchmarkAuthorityValidationError(
            "fixture, simulated, or imported report cannot claim observed-runtime authority"
        )
    return report


def validate_quality_report_payload_v1(
    payload: Mapping[str, object],
    *,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
) -> None:
    report = _parse_quality_report_payload(payload)
    _validate_report_consistency(
        report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )


def _parse_comparison_report_payload(
    value: object,
) -> BenchmarkComparisonReportV1:
    payload = _expect_object(value, label="benchmark comparison report")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "baseline_report_sha256",
                "candidate_report_sha256",
                "comparable",
                "comparison_sha256",
                "metric_deltas",
                "reasons",
                "schema_version",
            }
        ),
        label="benchmark comparison report",
    )
    if payload["schema_version"] != P6_G04A_COMPARISON_REPORT_SCHEMA:
        raise BenchmarkAuthorityValidationError("comparison report schema_version is invalid")
    raw_deltas = _expect_list(
        payload["metric_deltas"],
        label="comparison.metric_deltas",
        maximum=_MAX_METRICS * _MAX_SLICES,
    )
    deltas: list[tuple[str, str, float]] = []
    for index, value_item in enumerate(raw_deltas):
        item = _expect_object(value_item, label=f"comparison.metric_deltas[{index}]")
        _expect_exact_keys(
            item,
            expected=frozenset({"delta", "metric_id", "slice_id"}),
            label=f"comparison.metric_deltas[{index}]",
        )
        deltas.append(
            (
                _expect_identifier(
                    item["slice_id"],
                    label=f"comparison.metric_deltas[{index}].slice_id",
                ),
                _expect_identifier(
                    item["metric_id"],
                    label=f"comparison.metric_deltas[{index}].metric_id",
                ),
                _expect_float(
                    item["delta"],
                    label=f"comparison.metric_deltas[{index}].delta",
                ),
            )
        )
    comparison = BenchmarkComparisonReportV1(
        baseline_report_sha256=_expect_sha256(
            payload["baseline_report_sha256"],
            label="comparison.baseline_report_sha256",
        ),
        candidate_report_sha256=_expect_sha256(
            payload["candidate_report_sha256"],
            label="comparison.candidate_report_sha256",
        ),
        metric_deltas=tuple(deltas),
        comparable=_expect_bool(payload["comparable"], label="comparison.comparable"),
        reasons=_expect_string_tuple(
            payload["reasons"],
            label="comparison.reasons",
            maximum=64,
        ),
        comparison_sha256=_expect_sha256(
            payload["comparison_sha256"],
            label="comparison.comparison_sha256",
        ),
    )
    if comparison.comparison_sha256 != _sha256_payload(comparison.payload_without_hash()):
        raise BenchmarkAuthorityValidationError("comparison report content seal is invalid")
    return comparison


def _parse_release_decision_payload(value: object) -> BenchmarkReleaseDecisionV1:
    payload = _expect_object(value, label="benchmark release decision")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "benchmark_id",
                "decision_sha256",
                "failure_reasons",
                "nonclaims",
                "release_blocking",
                "report_sha256",
                "run_id",
                "schema_version",
                "status",
                "threshold_revision",
                "threshold_set_id",
                "threshold_set_sha256",
            }
        ),
        label="benchmark release decision",
    )
    if payload["schema_version"] != P6_G04A_RELEASE_DECISION_SCHEMA:
        raise BenchmarkAuthorityValidationError("release decision schema_version is invalid")
    status = _expect_string(payload["status"], label="release_decision.status")
    decision = BenchmarkReleaseDecisionV1(
        benchmark_id=_expect_identifier(
            payload["benchmark_id"],
            label="release_decision.benchmark_id",
        ),
        run_id=_expect_identifier(payload["run_id"], label="release_decision.run_id"),
        report_sha256=_expect_sha256(
            payload["report_sha256"],
            label="release_decision.report_sha256",
        ),
        threshold_set_id=_expect_identifier(
            payload["threshold_set_id"],
            label="release_decision.threshold_set_id",
        ),
        threshold_revision=_expect_version(
            payload["threshold_revision"],
            label="release_decision.threshold_revision",
        ),
        threshold_set_sha256=_expect_sha256(
            payload["threshold_set_sha256"],
            label="release_decision.threshold_set_sha256",
        ),
        status=cast("ReleaseDecisionStatus", status),
        release_blocking=_expect_bool(
            payload["release_blocking"],
            label="release_decision.release_blocking",
        ),
        failure_reasons=_expect_string_tuple(
            payload["failure_reasons"],
            label="release_decision.failure_reasons",
            maximum=_MAX_METRICS * _MAX_SLICES,
        ),
        nonclaims=_expect_string_tuple(
            payload["nonclaims"],
            label="release_decision.nonclaims",
            maximum=64,
            identifiers=True,
        ),
        decision_sha256=_expect_sha256(
            payload["decision_sha256"],
            label="release_decision.decision_sha256",
        ),
    )
    if decision.decision_sha256 != _sha256_payload(decision.payload_without_hash()):
        raise BenchmarkAuthorityValidationError("release decision content seal is invalid")
    return decision


def _parse_comparison_release_decision_payload(
    value: object,
) -> BenchmarkComparisonReleaseDecisionV1:
    payload = _expect_object(value, label="benchmark comparison release decision")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "baseline_decision_sha256",
                "candidate_decision_sha256",
                "comparison_sha256",
                "decision_sha256",
                "failure_reasons",
                "nonclaims",
                "regression_metric_refs",
                "release_blocking",
                "schema_version",
                "status",
            }
        ),
        label="benchmark comparison release decision",
    )
    if payload["schema_version"] != P6_G04A_COMPARISON_RELEASE_DECISION_SCHEMA:
        raise BenchmarkAuthorityValidationError(
            "comparison release decision schema_version is invalid"
        )
    status = _expect_string(
        payload["status"],
        label="comparison_release_decision.status",
    )
    regression_metric_refs: list[tuple[str, str]] = []
    for index, value_item in enumerate(
        _expect_list(
            payload["regression_metric_refs"],
            label="comparison_release_decision.regression_metric_refs",
            maximum=_MAX_METRICS * _MAX_SLICES,
        )
    ):
        item = _expect_object(
            value_item,
            label=f"comparison_release_decision.regression_metric_refs[{index}]",
        )
        _expect_exact_keys(
            item,
            expected=frozenset({"metric_id", "slice_id"}),
            label=f"comparison_release_decision.regression_metric_refs[{index}]",
        )
        regression_metric_refs.append(
            (
                _expect_identifier(
                    item["slice_id"],
                    label=f"comparison_release_decision.regression_metric_refs[{index}].slice_id",
                ),
                _expect_identifier(
                    item["metric_id"],
                    label=f"comparison_release_decision.regression_metric_refs[{index}].metric_id",
                ),
            )
        )
    decision = BenchmarkComparisonReleaseDecisionV1(
        baseline_decision_sha256=_expect_sha256(
            payload["baseline_decision_sha256"],
            label="comparison_release_decision.baseline_decision_sha256",
        ),
        candidate_decision_sha256=_expect_sha256(
            payload["candidate_decision_sha256"],
            label="comparison_release_decision.candidate_decision_sha256",
        ),
        comparison_sha256=_expect_sha256(
            payload["comparison_sha256"],
            label="comparison_release_decision.comparison_sha256",
        ),
        status=cast("ReleaseDecisionStatus", status),
        release_blocking=_expect_bool(
            payload["release_blocking"],
            label="comparison_release_decision.release_blocking",
        ),
        regression_metric_refs=tuple(regression_metric_refs),
        failure_reasons=_expect_string_tuple(
            payload["failure_reasons"],
            label="comparison_release_decision.failure_reasons",
            maximum=_MAX_METRICS * _MAX_SLICES + 8,
        ),
        nonclaims=_expect_string_tuple(
            payload["nonclaims"],
            label="comparison_release_decision.nonclaims",
            maximum=64,
            identifiers=True,
        ),
        decision_sha256=_expect_sha256(
            payload["decision_sha256"],
            label="comparison_release_decision.decision_sha256",
        ),
    )
    if decision.decision_sha256 != _sha256_payload(decision.payload_without_hash()):
        raise BenchmarkAuthorityValidationError(
            "comparison release decision content seal is invalid"
        )
    return decision


def _parse_authority_file_binding_payload(
    value: object,
    *,
    label: str,
) -> BenchmarkAuthorityFileBindingV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset({"relative_path", "sha256", "size_bytes"}),
        label=label,
    )
    return BenchmarkAuthorityFileBindingV1(
        relative_path=_expect_string(payload["relative_path"], label=f"{label}.relative_path"),
        sha256=_expect_sha256(payload["sha256"], label=f"{label}.sha256"),
        size_bytes=_expect_int(payload["size_bytes"], label=f"{label}.size_bytes"),
    )


def _parse_authority_bundle_payload(value: object) -> BenchmarkAuthorityBundleV1:
    payload = _expect_object(value, label="benchmark authority bundle")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "artifact_root_ref",
                "authority_files",
                "authority_root_ref",
                "bundle_sha256",
                "comparison_sha256",
                "decision_sha256",
                "metric_registry_sha256",
                "nonclaims",
                "report_sha256",
                "schema_version",
                "source_identity",
                "threshold_set_sha256",
            }
        ),
        label="benchmark authority bundle",
    )
    if payload["schema_version"] != P6_G04A_AUTHORITY_BUNDLE_SCHEMA:
        raise BenchmarkAuthorityValidationError("authority bundle schema_version is invalid")
    raw_files = _expect_list(
        payload["authority_files"],
        label="authority_bundle.authority_files",
        maximum=4,
    )
    comparison_sha = payload["comparison_sha256"]
    bundle = BenchmarkAuthorityBundleV1(
        artifact_root_ref=_expect_string(
            payload["artifact_root_ref"],
            label="authority_bundle.artifact_root_ref",
        ),
        authority_root_ref=_expect_string(
            payload["authority_root_ref"],
            label="authority_bundle.authority_root_ref",
        ),
        authority_files=tuple(
            _parse_authority_file_binding_payload(
                item,
                label=f"authority_bundle.authority_files[{index}]",
            )
            for index, item in enumerate(raw_files)
        ),
        source_identity=_parse_source_identity_payload(
            payload["source_identity"],
            label="authority_bundle.source_identity",
        ),
        metric_registry_sha256=_expect_sha256(
            payload["metric_registry_sha256"],
            label="authority_bundle.metric_registry_sha256",
        ),
        threshold_set_sha256=_expect_sha256(
            payload["threshold_set_sha256"],
            label="authority_bundle.threshold_set_sha256",
        ),
        report_sha256=_expect_sha256(
            payload["report_sha256"],
            label="authority_bundle.report_sha256",
        ),
        decision_sha256=_expect_sha256(
            payload["decision_sha256"],
            label="authority_bundle.decision_sha256",
        ),
        comparison_sha256=(
            None
            if comparison_sha is None
            else _expect_sha256(
                comparison_sha,
                label="authority_bundle.comparison_sha256",
            )
        ),
        nonclaims=_expect_string_tuple(
            payload["nonclaims"],
            label="authority_bundle.nonclaims",
            maximum=64,
            identifiers=True,
        ),
        bundle_sha256=_expect_sha256(
            payload["bundle_sha256"],
            label="authority_bundle.bundle_sha256",
        ),
    )
    if bundle.bundle_sha256 != _sha256_payload(bundle.payload_without_hash()):
        raise BenchmarkAuthorityValidationError("authority bundle content seal is invalid")
    return bundle


def _parse_comparison_authority_bundle_payload(
    value: object,
) -> BenchmarkComparisonAuthorityBundleV1:
    payload = _expect_object(value, label="benchmark comparison authority bundle")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "baseline_bundle_sha256",
                "bundle_sha256",
                "candidate_bundle_sha256",
                "comparison_decision_file",
                "comparison_decision_sha256",
                "comparison_file",
                "comparison_sha256",
                "nonclaims",
                "schema_version",
            }
        ),
        label="benchmark comparison authority bundle",
    )
    if payload["schema_version"] != P6_G04A_COMPARISON_AUTHORITY_BUNDLE_SCHEMA:
        raise BenchmarkAuthorityValidationError(
            "comparison authority bundle schema_version is invalid"
        )
    bundle = BenchmarkComparisonAuthorityBundleV1(
        baseline_bundle_sha256=_expect_sha256(
            payload["baseline_bundle_sha256"],
            label="comparison_authority_bundle.baseline_bundle_sha256",
        ),
        candidate_bundle_sha256=_expect_sha256(
            payload["candidate_bundle_sha256"],
            label="comparison_authority_bundle.candidate_bundle_sha256",
        ),
        comparison_decision_file=_parse_authority_file_binding_payload(
            payload["comparison_decision_file"],
            label="comparison_authority_bundle.comparison_decision_file",
        ),
        comparison_decision_sha256=_expect_sha256(
            payload["comparison_decision_sha256"],
            label="comparison_authority_bundle.comparison_decision_sha256",
        ),
        comparison_file=_parse_authority_file_binding_payload(
            payload["comparison_file"],
            label="comparison_authority_bundle.comparison_file",
        ),
        comparison_sha256=_expect_sha256(
            payload["comparison_sha256"],
            label="comparison_authority_bundle.comparison_sha256",
        ),
        nonclaims=_expect_string_tuple(
            payload["nonclaims"],
            label="comparison_authority_bundle.nonclaims",
            maximum=64,
            identifiers=True,
        ),
        bundle_sha256=_expect_sha256(
            payload["bundle_sha256"],
            label="comparison_authority_bundle.bundle_sha256",
        ),
    )
    if bundle.bundle_sha256 != _sha256_payload(bundle.payload_without_hash()):
        raise BenchmarkAuthorityValidationError(
            "comparison authority bundle content seal is invalid"
        )
    return bundle


def _write_benchmark_authority_payloads_v1(
    *,
    output_dir: Path,
    report: BenchmarkQualityReportV1,
    decision: BenchmarkReleaseDecisionV1,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
    comparison: BenchmarkComparisonReportV1 | None = None,
    comparison_baseline: BenchmarkQualityReportV1 | None = None,
    comparison_candidate: BenchmarkQualityReportV1 | None = None,
) -> tuple[Path, ...]:
    if output_dir.is_symlink():
        raise BenchmarkAuthorityValidationError("benchmark output_dir cannot be a symlink")
    output_dir.mkdir(parents=True, exist_ok=True)
    if not output_dir.is_dir():
        raise BenchmarkAuthorityValidationError("benchmark output_dir must be a directory")
    if any(output_dir.iterdir()):
        raise BenchmarkAuthorityValidationError(
            "benchmark output_dir must be empty to reject stale authority artifacts"
        )
    validate_quality_report_payload_v1(
        report.to_payload(),
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    _validate_observed_report_authority(
        report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    if decision.report_sha256 != report.report_sha256:
        raise BenchmarkAuthorityValidationError("release decision references another report")
    expected_decision = build_benchmark_release_decision_v1(
        report=report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    if decision != expected_decision:
        raise BenchmarkAuthorityValidationError(
            "release decision is not the runner-derived current-source decision"
        )
    if (
        decision.threshold_set_id != threshold_set.threshold_set_id
        or decision.threshold_revision != threshold_set.revision
        or decision.threshold_set_sha256 != threshold_set.threshold_set_sha256
    ):
        raise BenchmarkAuthorityValidationError("release decision references another threshold set")
    _validate_report_consistency(
        report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    payloads: list[tuple[str, object]] = [
        ("benchmark_run_manifest.json", report.run_manifest.to_payload()),
        ("benchmark_quality_report.json", report.to_payload()),
        ("benchmark_release_decision.json", decision.to_payload()),
    ]
    if comparison is not None:
        if comparison_baseline is None or comparison_candidate is None:
            raise BenchmarkAuthorityValidationError(
                "benchmark comparison requires both authoritative source reports"
            )
        _validate_observed_report_authority(
            comparison_baseline,
            metric_registry=metric_registry,
            threshold_set=threshold_set,
        )
        _validate_observed_report_authority(
            comparison_candidate,
            metric_registry=metric_registry,
            threshold_set=threshold_set,
        )
        expected_comparison = build_benchmark_comparison_report_v1(
            baseline=comparison_baseline,
            candidate=comparison_candidate,
        )
        if comparison != expected_comparison:
            raise BenchmarkAuthorityValidationError(
                "benchmark comparison is not derived from its authoritative reports"
            )
        if report not in (comparison_baseline, comparison_candidate):
            raise BenchmarkAuthorityValidationError(
                "benchmark comparison does not reference the written report"
            )
        payloads.append(("benchmark_comparison_report.json", comparison.to_payload()))
    elif comparison_baseline is not None or comparison_candidate is not None:
        raise BenchmarkAuthorityValidationError(
            "comparison source reports require a comparison artifact"
        )
    if decision.decision_sha256 != _sha256_payload(decision.payload_without_hash()):
        raise BenchmarkAuthorityValidationError(
            "benchmark release decision content seal is invalid"
        )
    paths: list[Path] = []
    for filename, payload in payloads:
        target = output_dir / filename
        try:
            with target.open("xb") as stream:
                stream.write(_canonical_json_bytes(payload))
                stream.flush()
                os.fsync(stream.fileno())
        except FileExistsError as exc:
            raise BenchmarkAuthorityValidationError(
                f"benchmark authority artifact already exists: {filename}"
            ) from exc
        except OSError as exc:
            raise BenchmarkAuthorityValidationError(
                f"benchmark authority artifact cannot be written: {filename}"
            ) from exc
        paths.append(target)
    return tuple(paths)


def _select_threshold_set_v1(
    *,
    threshold_sets: Sequence[BenchmarkThresholdSetV1],
    threshold_set_id: str | None,
    threshold_set_sha256: str | None = None,
) -> BenchmarkThresholdSetV1:
    matching = tuple(
        item
        for item in threshold_sets
        if (threshold_set_id is None or item.threshold_set_id == threshold_set_id)
        and (threshold_set_sha256 is None or item.threshold_set_sha256 == threshold_set_sha256)
    )
    if len(matching) != 1:
        raise BenchmarkAuthorityValidationError(
            "benchmark authority requires one unambiguous frozen threshold set"
        )
    return matching[0]


def _prepare_new_authority_output_root(output_root: Path) -> tuple[Path, Path, Path]:
    if output_root.is_symlink() or output_root.exists():
        raise BenchmarkAuthorityValidationError(
            "benchmark authority output_root must be a new non-symlink path"
        )
    output_root.mkdir(parents=True)
    resolved_root = output_root.resolve(strict=True)
    observed_root = resolved_root / "observed"
    authority_root = resolved_root / "authority"
    observed_root.mkdir()
    authority_root.mkdir()
    return resolved_root, observed_root, authority_root


def _validate_authority_output_topology(output_root: Path) -> tuple[Path, Path, Path]:
    if output_root.is_symlink() or not output_root.is_dir():
        raise BenchmarkAuthorityValidationError(
            "benchmark authority output_root must be a regular directory"
        )
    resolved_root = output_root.resolve(strict=True)
    try:
        with os.scandir(resolved_root) as entries:
            top_level = tuple(sorted(entry.name for entry in entries))
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "benchmark authority output_root cannot be enumerated"
        ) from exc
    if top_level != ("authority", "observed"):
        raise BenchmarkAuthorityValidationError("benchmark authority output_root topology drifted")
    observed_root = resolved_root / "observed"
    authority_root = resolved_root / "authority"
    for path, label in (
        (observed_root, "observed"),
        (authority_root, "authority"),
    ):
        if path.is_symlink() or not path.is_dir():
            raise BenchmarkAuthorityValidationError(
                f"benchmark authority {label} root must be a regular directory"
            )
    return resolved_root, observed_root, authority_root


def _run_and_write_benchmark_authority_in_process_v1(
    *,
    output_root: Path,
    benchmark_id: str,
    run_id: str,
    corpus_refs: Sequence[BenchmarkCorpusRefV1],
    cases: Sequence[BenchmarkCaseRefV1],
    runtime_profile: BenchmarkRuntimeProfileV1,
    executor_id: str,
    private_runtime_context_path: Path | None = None,
    threshold_set_id: str | None = None,
    metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
    threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
) -> BenchmarkAuthorityBundleResultV1:
    executor_binding, executor = _resolve_registered_executor_v1(
        executor_id,
        private_runtime_context_path=private_runtime_context_path,
    )
    resolved_threshold_set_id = (
        "p6-g04a-framework-conformance-v1"
        if threshold_set_id is None and executor_id == P6_G04A_FRAMEWORK_EXECUTOR_ID
        else P6_Q01_OCR_BOUNDARY_THRESHOLD_SET_ID
        if threshold_set_id is None and executor_id == P6_Q01_OCR_BOUNDARY_EXECUTOR_ID
        else threshold_set_id
    )
    metric_registry = load_metric_registry_v1(metric_registry_path)
    threshold_sets = load_threshold_registry_v1(
        path=threshold_registry_path,
        metric_registry=metric_registry,
    )
    threshold_set = _select_threshold_set_v1(
        threshold_sets=threshold_sets,
        threshold_set_id=resolved_threshold_set_id,
    )
    source_identity = build_repository_source_identity_v1()
    _validate_registered_authority_profile_v1(
        executor_binding=executor_binding,
        benchmark_id=benchmark_id,
        run_id=run_id,
        source_identity=source_identity,
        corpus_refs=corpus_refs,
        cases=cases,
        runtime_profile=runtime_profile,
        threshold_set=threshold_set,
        raw_evidence_policy="hashes_and_refs_only",
    )
    _, observed_root, authority_root = _prepare_new_authority_output_root(output_root)
    report = run_observed_benchmark_v1(
        benchmark_id=benchmark_id,
        run_id=run_id,
        source_identity=source_identity,
        corpus_refs=corpus_refs,
        cases=cases,
        runtime_profile=runtime_profile,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
        executor=executor,
        artifact_root=observed_root,
        executor_binding=executor_binding,
    )
    decision = build_benchmark_release_decision_v1(
        report=report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    written = _write_benchmark_authority_payloads_v1(
        output_dir=authority_root,
        report=report,
        decision=decision,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    authority_files = tuple(
        sorted(
            (
                _bind_authority_file(
                    authority_root=authority_root,
                    relative_path=path.name,
                )
                for path in written
            ),
            key=lambda item: item.relative_path,
        )
    )
    bundle_seed = BenchmarkAuthorityBundleV1(
        artifact_root_ref="observed",
        authority_root_ref="authority",
        authority_files=authority_files,
        source_identity=report.run_manifest.source_identity,
        metric_registry_sha256=metric_registry.registry_sha256,
        threshold_set_sha256=threshold_set.threshold_set_sha256,
        report_sha256=report.report_sha256,
        decision_sha256=decision.decision_sha256,
        comparison_sha256=None,
        nonclaims=_NONCLAIMS,
        bundle_sha256="0" * 64,
    )
    bundle = replace(
        bundle_seed,
        bundle_sha256=_sha256_payload(bundle_seed.payload_without_hash()),
    )
    bundle_path = authority_root / "benchmark_authority_bundle.json"
    try:
        with bundle_path.open("xb") as stream:
            stream.write(_canonical_json_bytes(bundle.to_payload()))
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "benchmark authority bundle cannot be written"
        ) from exc
    return _verify_benchmark_authority_bundle_in_process_v1(
        output_root=output_root,
        metric_registry_path=metric_registry_path,
        threshold_registry_path=threshold_registry_path,
        private_runtime_context_path=private_runtime_context_path,
    )


def _verify_benchmark_authority_bundle_in_process_v1(
    *,
    output_root: Path,
    metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
    threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    private_runtime_context_path: Path | None = None,
) -> BenchmarkAuthorityBundleResultV1:
    _, observed_root, authority_root = _validate_authority_output_topology(output_root)
    bundle_payload, _ = _read_json_object(
        authority_root / "benchmark_authority_bundle.json",
        label="benchmark authority bundle",
    )
    bundle = _parse_authority_bundle_payload(bundle_payload)
    expected_authority_refs = tuple(
        sorted(
            (
                "benchmark_authority_bundle.json",
                *(item.relative_path for item in bundle.authority_files),
            )
        )
    )
    actual_authority_refs = _scan_regular_file_refs_bounded(
        authority_root,
        label="benchmark authority root",
    )
    if actual_authority_refs != expected_authority_refs:
        raise BenchmarkAuthorityValidationError(
            "benchmark authority root contains missing or unregistered files"
        )
    rebound_authority_files = tuple(
        sorted(
            (
                _bind_authority_file(
                    authority_root=authority_root,
                    relative_path=item.relative_path,
                )
                for item in bundle.authority_files
            ),
            key=lambda item: item.relative_path,
        )
    )
    if rebound_authority_files != bundle.authority_files:
        raise BenchmarkAuthorityValidationError(
            "benchmark authority files changed after bundle construction"
        )
    metric_registry = load_metric_registry_v1(metric_registry_path)
    threshold_set = _select_threshold_set_v1(
        threshold_sets=load_threshold_registry_v1(
            path=threshold_registry_path,
            metric_registry=metric_registry,
        ),
        threshold_set_id=None,
        threshold_set_sha256=bundle.threshold_set_sha256,
    )
    if metric_registry.registry_sha256 != bundle.metric_registry_sha256:
        raise BenchmarkAuthorityValidationError("authority bundle metric registry binding drifted")
    report_payload, _ = _read_json_object(
        authority_root / "benchmark_quality_report.json",
        label="benchmark quality report",
    )
    report = replace(
        _parse_quality_report_payload(report_payload),
        observed_artifact_root=observed_root,
    )
    _validate_observed_report_authority(
        report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    _reexecute_registered_report_v1(
        report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
        private_runtime_context_path=private_runtime_context_path,
    )
    run_manifest_payload, _ = _read_json_object(
        authority_root / "benchmark_run_manifest.json",
        label="benchmark run manifest",
    )
    if run_manifest_payload != report.run_manifest.to_payload():
        raise BenchmarkAuthorityValidationError(
            "persisted run manifest differs from the quality report"
        )
    decision_payload, _ = _read_json_object(
        authority_root / "benchmark_release_decision.json",
        label="benchmark release decision",
    )
    decision = _parse_release_decision_payload(decision_payload)
    expected_decision = build_benchmark_release_decision_v1(
        report=report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    if decision != expected_decision:
        raise BenchmarkAuthorityValidationError(
            "persisted release decision is not current-source derived"
        )
    comparison: BenchmarkComparisonReportV1 | None = None
    comparison_path = authority_root / "benchmark_comparison_report.json"
    if bundle.comparison_sha256 is not None:
        comparison_payload, _ = _read_json_object(
            comparison_path,
            label="benchmark comparison report",
        )
        comparison = _parse_comparison_report_payload(comparison_payload)
        expected_comparison = build_benchmark_comparison_report_v1(
            baseline=report,
            candidate=report,
        )
        if comparison != expected_comparison:
            raise BenchmarkAuthorityValidationError(
                "persisted comparison is not derived from the bundled report"
            )
    elif comparison_path.exists():
        raise BenchmarkAuthorityValidationError(
            "unregistered comparison report exists in authority bundle"
        )
    if (
        bundle.source_identity != report.run_manifest.source_identity
        or bundle.report_sha256 != report.report_sha256
        or bundle.decision_sha256 != decision.decision_sha256
        or bundle.comparison_sha256
        != (None if comparison is None else comparison.comparison_sha256)
    ):
        raise BenchmarkAuthorityValidationError("authority bundle semantic bindings drifted")
    return BenchmarkAuthorityBundleResultV1(
        report=report,
        decision=decision,
        comparison=comparison,
        bundle=bundle,
        written_paths=tuple(authority_root / ref for ref in actual_authority_refs),
    )


def _prepare_new_comparison_authority_root(output_root: Path) -> Path:
    if output_root.is_symlink() or output_root.exists():
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison output_root must be a new non-symlink path"
        )
    output_root.mkdir(parents=True)
    return output_root.resolve(strict=True)


def _validate_comparison_authority_topology(output_root: Path) -> tuple[Path, Path]:
    if output_root.is_symlink() or not output_root.is_dir():
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison output_root must be a regular directory"
        )
    resolved_root = output_root.resolve(strict=True)
    try:
        with os.scandir(resolved_root) as entries:
            top_level = tuple(sorted(entry.name for entry in entries))
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison output_root cannot be enumerated"
        ) from exc
    if top_level != ("baseline", "candidate", "comparison"):
        raise BenchmarkAuthorityValidationError("benchmark comparison output_root topology drifted")
    comparison_root = resolved_root / "comparison"
    if comparison_root.is_symlink() or not comparison_root.is_dir():
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison artifact root must be a regular directory"
        )
    return resolved_root, comparison_root


def _run_and_write_benchmark_comparison_authority_in_process_v1(
    *,
    output_root: Path,
    benchmark_id: str,
    baseline_run_id: str,
    candidate_run_id: str,
    corpus_refs: Sequence[BenchmarkCorpusRefV1],
    cases: Sequence[BenchmarkCaseRefV1],
    baseline_runtime_profile: BenchmarkRuntimeProfileV1,
    candidate_runtime_profile: BenchmarkRuntimeProfileV1,
    baseline_executor_id: str,
    candidate_executor_id: str,
    baseline_threshold_set_id: str | None = None,
    candidate_threshold_set_id: str | None = None,
    metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
    threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
) -> BenchmarkComparisonAuthorityBundleResultV1:
    if baseline_run_id == candidate_run_id:
        raise BenchmarkAuthorityValidationError(
            "baseline and candidate comparison run IDs must differ"
        )
    resolved_root = _prepare_new_comparison_authority_root(output_root)
    baseline = _run_and_write_benchmark_authority_in_process_v1(
        output_root=resolved_root / "baseline",
        benchmark_id=benchmark_id,
        run_id=baseline_run_id,
        corpus_refs=corpus_refs,
        cases=cases,
        runtime_profile=baseline_runtime_profile,
        executor_id=baseline_executor_id,
        threshold_set_id=baseline_threshold_set_id,
        metric_registry_path=metric_registry_path,
        threshold_registry_path=threshold_registry_path,
    )
    candidate = _run_and_write_benchmark_authority_in_process_v1(
        output_root=resolved_root / "candidate",
        benchmark_id=benchmark_id,
        run_id=candidate_run_id,
        corpus_refs=corpus_refs,
        cases=cases,
        runtime_profile=candidate_runtime_profile,
        executor_id=candidate_executor_id,
        threshold_set_id=candidate_threshold_set_id,
        metric_registry_path=metric_registry_path,
        threshold_registry_path=threshold_registry_path,
    )
    comparison = build_benchmark_comparison_report_v1(
        baseline=baseline.report,
        candidate=candidate.report,
    )
    metric_registry = load_metric_registry_v1(metric_registry_path)
    comparison_decision = build_benchmark_comparison_release_decision_v1(
        comparison=comparison,
        baseline_decision=baseline.decision,
        candidate_decision=candidate.decision,
        metric_registry=metric_registry,
    )
    comparison_root = resolved_root / "comparison"
    comparison_root.mkdir()
    comparison_path = comparison_root / "benchmark_comparison_report.json"
    try:
        with comparison_path.open("xb") as stream:
            stream.write(_canonical_json_bytes(comparison.to_payload()))
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison report cannot be written"
        ) from exc
    comparison_decision_path = comparison_root / "benchmark_comparison_release_decision.json"
    try:
        with comparison_decision_path.open("xb") as stream:
            stream.write(_canonical_json_bytes(comparison_decision.to_payload()))
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison release decision cannot be written"
        ) from exc
    comparison_binding = _bind_authority_file(
        authority_root=comparison_root,
        relative_path=comparison_path.name,
    )
    comparison_decision_binding = _bind_authority_file(
        authority_root=comparison_root,
        relative_path=comparison_decision_path.name,
    )
    bundle_seed = BenchmarkComparisonAuthorityBundleV1(
        baseline_bundle_sha256=baseline.bundle.bundle_sha256,
        candidate_bundle_sha256=candidate.bundle.bundle_sha256,
        comparison_file=comparison_binding,
        comparison_decision_file=comparison_decision_binding,
        comparison_sha256=comparison.comparison_sha256,
        comparison_decision_sha256=comparison_decision.decision_sha256,
        nonclaims=_NONCLAIMS,
        bundle_sha256="0" * 64,
    )
    bundle = replace(
        bundle_seed,
        bundle_sha256=_sha256_payload(bundle_seed.payload_without_hash()),
    )
    bundle_path = comparison_root / "benchmark_comparison_authority_bundle.json"
    try:
        with bundle_path.open("xb") as stream:
            stream.write(_canonical_json_bytes(bundle.to_payload()))
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison authority bundle cannot be written"
        ) from exc
    return _verify_benchmark_comparison_authority_bundle_in_process_v1(
        output_root=resolved_root,
        metric_registry_path=metric_registry_path,
        threshold_registry_path=threshold_registry_path,
    )


def _verify_benchmark_comparison_authority_bundle_in_process_v1(
    *,
    output_root: Path,
    metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
    threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
) -> BenchmarkComparisonAuthorityBundleResultV1:
    resolved_root, comparison_root = _validate_comparison_authority_topology(output_root)
    actual_comparison_refs = _scan_regular_file_refs_bounded(
        comparison_root,
        label="benchmark comparison authority root",
    )
    if actual_comparison_refs != (
        "benchmark_comparison_authority_bundle.json",
        "benchmark_comparison_release_decision.json",
        "benchmark_comparison_report.json",
    ):
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison authority root contains missing or unregistered files"
        )
    bundle_payload, _ = _read_json_object(
        comparison_root / "benchmark_comparison_authority_bundle.json",
        label="benchmark comparison authority bundle",
    )
    bundle = _parse_comparison_authority_bundle_payload(bundle_payload)
    rebound_comparison_file = _bind_authority_file(
        authority_root=comparison_root,
        relative_path=bundle.comparison_file.relative_path,
    )
    if rebound_comparison_file != bundle.comparison_file:
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison report changed after bundle construction"
        )
    rebound_comparison_decision_file = _bind_authority_file(
        authority_root=comparison_root,
        relative_path=bundle.comparison_decision_file.relative_path,
    )
    if rebound_comparison_decision_file != bundle.comparison_decision_file:
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison release decision changed after bundle construction"
        )
    baseline = _verify_benchmark_authority_bundle_in_process_v1(
        output_root=resolved_root / "baseline",
        metric_registry_path=metric_registry_path,
        threshold_registry_path=threshold_registry_path,
    )
    candidate = _verify_benchmark_authority_bundle_in_process_v1(
        output_root=resolved_root / "candidate",
        metric_registry_path=metric_registry_path,
        threshold_registry_path=threshold_registry_path,
    )
    comparison_payload, _ = _read_json_object(
        comparison_root / "benchmark_comparison_report.json",
        label="benchmark comparison report",
    )
    comparison = _parse_comparison_report_payload(comparison_payload)
    expected_comparison = build_benchmark_comparison_report_v1(
        baseline=baseline.report,
        candidate=candidate.report,
    )
    if comparison != expected_comparison:
        raise BenchmarkAuthorityValidationError(
            "persisted comparison is not derived from authoritative baseline and candidate reports"
        )
    comparison_decision_payload, _ = _read_json_object(
        comparison_root / "benchmark_comparison_release_decision.json",
        label="benchmark comparison release decision",
    )
    comparison_decision = _parse_comparison_release_decision_payload(comparison_decision_payload)
    metric_registry = load_metric_registry_v1(metric_registry_path)
    expected_comparison_decision = build_benchmark_comparison_release_decision_v1(
        comparison=comparison,
        baseline_decision=baseline.decision,
        candidate_decision=candidate.decision,
        metric_registry=metric_registry,
    )
    if comparison_decision != expected_comparison_decision:
        raise BenchmarkAuthorityValidationError(
            "persisted comparison release decision is not current-source derived"
        )
    if (
        bundle.baseline_bundle_sha256 != baseline.bundle.bundle_sha256
        or bundle.candidate_bundle_sha256 != candidate.bundle.bundle_sha256
        or bundle.comparison_sha256 != comparison.comparison_sha256
        or bundle.comparison_decision_sha256 != comparison_decision.decision_sha256
    ):
        raise BenchmarkAuthorityValidationError(
            "benchmark comparison authority semantic bindings drifted"
        )
    return BenchmarkComparisonAuthorityBundleResultV1(
        baseline=baseline,
        candidate=candidate,
        comparison=comparison,
        decision=comparison_decision,
        bundle=bundle,
        written_paths=tuple(comparison_root / ref for ref in actual_comparison_refs),
    )


def _worker_path(value: object, *, label: str) -> Path:
    raw = _expect_string(value, label=label)
    if not raw or len(raw) > 4_096:
        raise BenchmarkAuthorityValidationError(f"{label} is invalid")
    return Path(raw)


def _worker_optional_identifier(value: object, *, label: str) -> str | None:
    if value is None:
        return None
    return _expect_identifier(value, label=label)


def _worker_optional_path(value: object, *, label: str) -> Path | None:
    if value is None:
        return None
    return _worker_path(value, label=label)


def _canonical_json_line_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=True,
            separators=(",", ":"),
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")


def _write_worker_case_manifest_v1(
    path: Path,
    *,
    cases: Sequence[BenchmarkCaseRefV1],
) -> tuple[int, str]:
    if not cases or len(cases) > _MAX_CASES:
        raise BenchmarkAuthorityValidationError("worker case manifest count is invalid")
    digest = hashlib.sha256()
    total_bytes = 0
    try:
        with path.open("xb") as stream:
            for case in cases:
                raw = _canonical_json_line_bytes(case.to_payload())
                if len(raw) > _MAX_CASE_MANIFEST_LINE_BYTES:
                    raise BenchmarkAuthorityValidationError(
                        "worker case manifest line exceeds its size limit"
                    )
                total_bytes += len(raw)
                if total_bytes > _MAX_CASE_MANIFEST_BYTES:
                    raise BenchmarkAuthorityValidationError(
                        "worker case manifest exceeds its total size limit"
                    )
                stream.write(raw)
                digest.update(raw)
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise BenchmarkAuthorityValidationError("worker case manifest cannot be written") from exc
    return len(cases), digest.hexdigest()


def _read_worker_case_manifest_v1(
    path: Path,
    *,
    expected_count: int,
    expected_sha256: str,
) -> tuple[BenchmarkCaseRefV1, ...]:
    if path.is_symlink():
        raise BenchmarkAuthorityValidationError("worker case manifest cannot be a symlink")
    try:
        resolved = path.resolve(strict=True)
        if not resolved.is_file() or resolved.stat().st_size > _MAX_CASE_MANIFEST_BYTES:
            raise BenchmarkAuthorityValidationError(
                "worker case manifest must be a bounded regular file"
            )
    except OSError as exc:
        raise BenchmarkAuthorityValidationError("worker case manifest cannot be resolved") from exc
    cases: list[BenchmarkCaseRefV1] = []
    digest = hashlib.sha256()
    total_bytes = 0
    try:
        with resolved.open("rb") as stream:
            while True:
                raw = stream.readline(_MAX_CASE_MANIFEST_LINE_BYTES + 1)
                if not raw:
                    break
                if len(raw) > _MAX_CASE_MANIFEST_LINE_BYTES or not raw.endswith(b"\n"):
                    raise BenchmarkAuthorityValidationError(
                        "worker case manifest contains an invalid bounded JSONL row"
                    )
                total_bytes += len(raw)
                if total_bytes > _MAX_CASE_MANIFEST_BYTES:
                    raise BenchmarkAuthorityValidationError(
                        "worker case manifest exceeds its total size limit"
                    )
                if len(cases) >= _MAX_CASES:
                    raise BenchmarkAuthorityValidationError(
                        "worker case manifest exceeds the case-count limit"
                    )
                digest.update(raw)
                cases.append(
                    _parse_case_ref_payload(
                        _decode_json_object(raw, label=f"worker.cases[{len(cases)}]"),
                        label=f"worker.cases[{len(cases)}]",
                    )
                )
    except OSError as exc:
        raise BenchmarkAuthorityValidationError("worker case manifest cannot be read") from exc
    if len(cases) != expected_count or digest.hexdigest() != expected_sha256:
        raise BenchmarkAuthorityValidationError(
            "worker case manifest count or content binding drifted"
        )
    return tuple(cases)


def _worker_corpus_refs(value: object) -> tuple[BenchmarkCorpusRefV1, ...]:
    return tuple(
        _parse_corpus_ref_payload(item, label=f"worker.corpus_refs[{index}]")
        for index, item in enumerate(
            _expect_list(value, label="worker.corpus_refs", maximum=_MAX_CASES)
        )
    )


def _worker_case_refs(payload: Mapping[str, object]) -> tuple[BenchmarkCaseRefV1, ...]:
    return _read_worker_case_manifest_v1(
        _worker_path(
            payload["case_manifest_path"],
            label="worker.case_manifest_path",
        ),
        expected_count=_expect_int(
            payload["case_manifest_count"],
            label="worker.case_manifest_count",
            minimum=1,
            maximum=_MAX_CASES,
        ),
        expected_sha256=_expect_sha256(
            payload["case_manifest_sha256"],
            label="worker.case_manifest_sha256",
        ),
    )


def _run_isolated_authority_operation_v1(payload: Mapping[str, object]) -> None:
    operation = _expect_string(payload.get("operation"), label="worker.operation")
    output_root = _worker_path(payload.get("output_root"), label="worker.output_root")
    metric_registry_path = _worker_path(
        payload.get("metric_registry_path"),
        label="worker.metric_registry_path",
    )
    threshold_registry_path = _worker_path(
        payload.get("threshold_registry_path"),
        label="worker.threshold_registry_path",
    )
    if operation == "run_single":
        _expect_exact_keys(
            payload,
            expected=frozenset(
                {
                    "benchmark_id",
                    "case_manifest_count",
                    "case_manifest_path",
                    "case_manifest_sha256",
                    "corpus_refs",
                    "executor_id",
                    "metric_registry_path",
                    "operation",
                    "output_root",
                    "private_runtime_context_path",
                    "run_id",
                    "runtime_profile",
                    "threshold_registry_path",
                    "threshold_set_id",
                }
            ),
            label="isolated authority run request",
        )
        _run_and_write_benchmark_authority_in_process_v1(
            output_root=output_root,
            benchmark_id=_expect_identifier(
                payload["benchmark_id"],
                label="worker.benchmark_id",
            ),
            run_id=_expect_identifier(payload["run_id"], label="worker.run_id"),
            corpus_refs=_worker_corpus_refs(payload["corpus_refs"]),
            cases=_worker_case_refs(payload),
            runtime_profile=_parse_runtime_profile_payload(
                payload["runtime_profile"],
                label="worker.runtime_profile",
            ),
            executor_id=_expect_identifier(payload["executor_id"], label="worker.executor_id"),
            private_runtime_context_path=_worker_optional_path(
                payload["private_runtime_context_path"],
                label="worker.private_runtime_context_path",
            ),
            threshold_set_id=_worker_optional_identifier(
                payload["threshold_set_id"],
                label="worker.threshold_set_id",
            ),
            metric_registry_path=metric_registry_path,
            threshold_registry_path=threshold_registry_path,
        )
        return
    if operation == "verify_single":
        _expect_exact_keys(
            payload,
            expected=frozenset(
                {
                    "metric_registry_path",
                    "operation",
                    "output_root",
                    "private_runtime_context_path",
                    "threshold_registry_path",
                }
            ),
            label="isolated authority verify request",
        )
        _verify_benchmark_authority_bundle_in_process_v1(
            output_root=output_root,
            metric_registry_path=metric_registry_path,
            threshold_registry_path=threshold_registry_path,
            private_runtime_context_path=_worker_optional_path(
                payload["private_runtime_context_path"],
                label="worker.private_runtime_context_path",
            ),
        )
        return
    if operation == "run_comparison":
        _expect_exact_keys(
            payload,
            expected=frozenset(
                {
                    "baseline_executor_id",
                    "baseline_run_id",
                    "baseline_runtime_profile",
                    "baseline_threshold_set_id",
                    "benchmark_id",
                    "candidate_executor_id",
                    "candidate_run_id",
                    "candidate_runtime_profile",
                    "candidate_threshold_set_id",
                    "case_manifest_count",
                    "case_manifest_path",
                    "case_manifest_sha256",
                    "corpus_refs",
                    "metric_registry_path",
                    "operation",
                    "output_root",
                    "threshold_registry_path",
                }
            ),
            label="isolated comparison run request",
        )
        _run_and_write_benchmark_comparison_authority_in_process_v1(
            output_root=output_root,
            benchmark_id=_expect_identifier(
                payload["benchmark_id"],
                label="worker.benchmark_id",
            ),
            baseline_run_id=_expect_identifier(
                payload["baseline_run_id"],
                label="worker.baseline_run_id",
            ),
            candidate_run_id=_expect_identifier(
                payload["candidate_run_id"],
                label="worker.candidate_run_id",
            ),
            corpus_refs=_worker_corpus_refs(payload["corpus_refs"]),
            cases=_worker_case_refs(payload),
            baseline_runtime_profile=_parse_runtime_profile_payload(
                payload["baseline_runtime_profile"],
                label="worker.baseline_runtime_profile",
            ),
            candidate_runtime_profile=_parse_runtime_profile_payload(
                payload["candidate_runtime_profile"],
                label="worker.candidate_runtime_profile",
            ),
            baseline_executor_id=_expect_identifier(
                payload["baseline_executor_id"],
                label="worker.baseline_executor_id",
            ),
            candidate_executor_id=_expect_identifier(
                payload["candidate_executor_id"],
                label="worker.candidate_executor_id",
            ),
            baseline_threshold_set_id=_worker_optional_identifier(
                payload["baseline_threshold_set_id"],
                label="worker.baseline_threshold_set_id",
            ),
            candidate_threshold_set_id=_worker_optional_identifier(
                payload["candidate_threshold_set_id"],
                label="worker.candidate_threshold_set_id",
            ),
            metric_registry_path=metric_registry_path,
            threshold_registry_path=threshold_registry_path,
        )
        return
    if operation == "verify_comparison":
        _expect_exact_keys(
            payload,
            expected=frozenset(
                {
                    "metric_registry_path",
                    "operation",
                    "output_root",
                    "threshold_registry_path",
                }
            ),
            label="isolated comparison verify request",
        )
        _verify_benchmark_comparison_authority_bundle_in_process_v1(
            output_root=output_root,
            metric_registry_path=metric_registry_path,
            threshold_registry_path=threshold_registry_path,
        )
        return
    raise BenchmarkAuthorityValidationError(
        f"isolated authority operation is not supported: {operation}"
    )


def _isolated_authority_worker_main_v1() -> int:
    raw = sys.stdin.buffer.read(_MAX_JSON_BYTES + 1)
    try:
        payload = _decode_json_object(raw, label="isolated authority worker request")
        _run_isolated_authority_operation_v1(payload)
    except (BenchmarkAuthorityValidationError, OSError, ValueError) as exc:
        message = str(exc).replace("\r", " ").replace("\n", " ")[:2_000]
        sys.stderr.write(message + "\n")
        return 2
    sys.stdout.buffer.write(b'{"status":"ok"}\n')
    return 0


class _IsolatedAuthorityWorkerInvokerV1(Protocol):
    def __call__(
        self,
        payload: Mapping[str, object],
        *,
        cases: Sequence[BenchmarkCaseRefV1] | None = None,
    ) -> None: ...


class _RunBenchmarkAuthorityOperationV1(Protocol):
    def __call__(
        self,
        *,
        output_root: Path,
        benchmark_id: str,
        run_id: str,
        corpus_refs: Sequence[BenchmarkCorpusRefV1],
        cases: Sequence[BenchmarkCaseRefV1],
        runtime_profile: BenchmarkRuntimeProfileV1,
        executor_id: str,
        private_runtime_context_path: Path | None = None,
        threshold_set_id: str | None = None,
        metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
        threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    ) -> BenchmarkAuthorityBundleResultV1: ...


class _VerifyBenchmarkAuthorityOperationV1(Protocol):
    def __call__(
        self,
        *,
        output_root: Path,
        private_runtime_context_path: Path | None = None,
        metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
        threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    ) -> BenchmarkAuthorityBundleResultV1: ...


class _RunBenchmarkComparisonAuthorityOperationV1(Protocol):
    def __call__(
        self,
        *,
        output_root: Path,
        benchmark_id: str,
        baseline_run_id: str,
        candidate_run_id: str,
        corpus_refs: Sequence[BenchmarkCorpusRefV1],
        cases: Sequence[BenchmarkCaseRefV1],
        baseline_runtime_profile: BenchmarkRuntimeProfileV1,
        candidate_runtime_profile: BenchmarkRuntimeProfileV1,
        baseline_executor_id: str,
        candidate_executor_id: str,
        baseline_threshold_set_id: str | None = None,
        candidate_threshold_set_id: str | None = None,
        metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
        threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    ) -> BenchmarkComparisonAuthorityBundleResultV1: ...


class _VerifyBenchmarkComparisonAuthorityOperationV1(Protocol):
    def __call__(
        self,
        *,
        output_root: Path,
        metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
        threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    ) -> BenchmarkComparisonAuthorityBundleResultV1: ...


def _build_isolated_authority_worker_invoker_v1() -> _IsolatedAuthorityWorkerInvokerV1:
    worker_entrypoint = _isolated_authority_worker_main_v1
    if (
        worker_entrypoint.__module__ != __name__
        or worker_entrypoint.__name__ != "_isolated_authority_worker_main_v1"
    ):
        raise BenchmarkAuthorityValidationError(
            "isolated benchmark authority worker entrypoint identity drifted"
        )
    trusted_run = subprocess.run
    trusted_pipe = subprocess.PIPE
    trusted_subprocess_error = subprocess.SubprocessError
    trusted_executable = sys.executable
    trusted_repository_root = P6_G04A_REPOSITORY_ROOT
    trusted_encode = _canonical_json_bytes
    trusted_manifest_writer = _write_worker_case_manifest_v1
    trusted_temporary_directory = TemporaryDirectory
    trusted_timeout = _ISOLATED_AUTHORITY_WORKER_TIMEOUT_SECONDS
    validation_error = BenchmarkAuthorityValidationError
    command = (
        trusted_executable,
        "-I",
        "-c",
        "from zephyr_ingest.testing.kernel_p_phase6_benchmark_authority "
        "import _isolated_authority_worker_main_v1 as _w; raise SystemExit(_w())",
    )

    def invoke(
        payload: Mapping[str, object],
        *,
        cases: Sequence[BenchmarkCaseRefV1] | None = None,
    ) -> None:
        request = dict(payload)
        if cases is None:
            execute(request)
            return
        with trusted_temporary_directory(
            prefix="zephyr-benchmark-authority-request-"
        ) as temporary_root:
            manifest_path = Path(temporary_root) / "cases.jsonl"
            case_count, case_manifest_sha256 = trusted_manifest_writer(
                manifest_path,
                cases=cases,
            )
            request.update(
                {
                    "case_manifest_count": case_count,
                    "case_manifest_path": str(manifest_path.resolve(strict=True)),
                    "case_manifest_sha256": case_manifest_sha256,
                }
            )
            execute(request)

    def execute(request: Mapping[str, object]) -> None:
        try:
            completed = trusted_run(
                command,
                cwd=trusted_repository_root,
                input=trusted_encode(request),
                stdout=trusted_pipe,
                stderr=trusted_pipe,
                check=False,
                timeout=trusted_timeout,
            )
        except (OSError, trusted_subprocess_error) as exc:
            raise validation_error("isolated benchmark authority worker is unavailable") from exc
        if completed.returncode != 0:
            detail = completed.stderr[:2_000].decode("utf-8", errors="replace").strip()
            raise validation_error(
                "isolated benchmark authority worker rejected the operation"
                + (f": {detail}" if detail else "")
            )
        if completed.stdout != b'{"status":"ok"}\n':
            raise validation_error(
                "isolated benchmark authority worker returned an invalid acknowledgement"
            )

    return invoke


_invoke_isolated_authority_worker_v1 = _build_isolated_authority_worker_invoker_v1()


def _bind_public_authority_operations_v1() -> tuple[
    _RunBenchmarkAuthorityOperationV1,
    _VerifyBenchmarkAuthorityOperationV1,
    _RunBenchmarkComparisonAuthorityOperationV1,
    _VerifyBenchmarkComparisonAuthorityOperationV1,
]:
    invoke_worker = _invoke_isolated_authority_worker_v1
    verify_single_in_process = _verify_benchmark_authority_bundle_in_process_v1
    verify_comparison_in_process = _verify_benchmark_comparison_authority_bundle_in_process_v1

    def run_single(
        *,
        output_root: Path,
        benchmark_id: str,
        run_id: str,
        corpus_refs: Sequence[BenchmarkCorpusRefV1],
        cases: Sequence[BenchmarkCaseRefV1],
        runtime_profile: BenchmarkRuntimeProfileV1,
        executor_id: str,
        private_runtime_context_path: Path | None = None,
        threshold_set_id: str | None = None,
        metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
        threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    ) -> BenchmarkAuthorityBundleResultV1:
        invoke_worker(
            {
                "benchmark_id": benchmark_id,
                "corpus_refs": [item.to_payload() for item in corpus_refs],
                "executor_id": executor_id,
                "metric_registry_path": str(metric_registry_path.resolve()),
                "operation": "run_single",
                "output_root": str(output_root.resolve()),
                "private_runtime_context_path": (
                    None
                    if private_runtime_context_path is None
                    else str(private_runtime_context_path.resolve())
                ),
                "run_id": run_id,
                "runtime_profile": runtime_profile.to_payload(),
                "threshold_registry_path": str(threshold_registry_path.resolve()),
                "threshold_set_id": threshold_set_id,
            },
            cases=cases,
        )
        return verify_single_in_process(
            output_root=output_root,
            metric_registry_path=metric_registry_path,
            threshold_registry_path=threshold_registry_path,
            private_runtime_context_path=private_runtime_context_path,
        )

    def verify_single(
        *,
        output_root: Path,
        private_runtime_context_path: Path | None = None,
        metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
        threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    ) -> BenchmarkAuthorityBundleResultV1:
        invoke_worker(
            {
                "metric_registry_path": str(metric_registry_path.resolve()),
                "operation": "verify_single",
                "output_root": str(output_root.resolve()),
                "private_runtime_context_path": (
                    None
                    if private_runtime_context_path is None
                    else str(private_runtime_context_path.resolve())
                ),
                "threshold_registry_path": str(threshold_registry_path.resolve()),
            }
        )
        return verify_single_in_process(
            output_root=output_root,
            metric_registry_path=metric_registry_path,
            threshold_registry_path=threshold_registry_path,
            private_runtime_context_path=private_runtime_context_path,
        )

    def run_comparison(
        *,
        output_root: Path,
        benchmark_id: str,
        baseline_run_id: str,
        candidate_run_id: str,
        corpus_refs: Sequence[BenchmarkCorpusRefV1],
        cases: Sequence[BenchmarkCaseRefV1],
        baseline_runtime_profile: BenchmarkRuntimeProfileV1,
        candidate_runtime_profile: BenchmarkRuntimeProfileV1,
        baseline_executor_id: str,
        candidate_executor_id: str,
        baseline_threshold_set_id: str | None = None,
        candidate_threshold_set_id: str | None = None,
        metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
        threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    ) -> BenchmarkComparisonAuthorityBundleResultV1:
        invoke_worker(
            {
                "baseline_executor_id": baseline_executor_id,
                "baseline_run_id": baseline_run_id,
                "baseline_runtime_profile": baseline_runtime_profile.to_payload(),
                "baseline_threshold_set_id": baseline_threshold_set_id,
                "benchmark_id": benchmark_id,
                "candidate_executor_id": candidate_executor_id,
                "candidate_run_id": candidate_run_id,
                "candidate_runtime_profile": candidate_runtime_profile.to_payload(),
                "candidate_threshold_set_id": candidate_threshold_set_id,
                "corpus_refs": [item.to_payload() for item in corpus_refs],
                "metric_registry_path": str(metric_registry_path.resolve()),
                "operation": "run_comparison",
                "output_root": str(output_root.resolve()),
                "threshold_registry_path": str(threshold_registry_path.resolve()),
            },
            cases=cases,
        )
        return verify_comparison_in_process(
            output_root=output_root,
            metric_registry_path=metric_registry_path,
            threshold_registry_path=threshold_registry_path,
        )

    def verify_comparison(
        *,
        output_root: Path,
        metric_registry_path: Path = P6_G04A_METRIC_REGISTRY_PATH,
        threshold_registry_path: Path = P6_G04A_THRESHOLD_REGISTRY_PATH,
    ) -> BenchmarkComparisonAuthorityBundleResultV1:
        invoke_worker(
            {
                "metric_registry_path": str(metric_registry_path.resolve()),
                "operation": "verify_comparison",
                "output_root": str(output_root.resolve()),
                "threshold_registry_path": str(threshold_registry_path.resolve()),
            }
        )
        return verify_comparison_in_process(
            output_root=output_root,
            metric_registry_path=metric_registry_path,
            threshold_registry_path=threshold_registry_path,
        )

    run_single.__name__ = "run_and_write_benchmark_authority_v1"
    run_single.__qualname__ = run_single.__name__
    run_single.__doc__ = (
        "Build and verify a benchmark bundle as a diagnostic Python helper. "
        "Release authority requires external supervisor attestation."
    )
    verify_single.__name__ = "verify_benchmark_authority_bundle_v1"
    verify_single.__qualname__ = verify_single.__name__
    verify_single.__doc__ = (
        "Verify a benchmark bundle as a diagnostic Python helper. "
        "Release authority requires external supervisor attestation."
    )
    run_comparison.__name__ = "run_and_write_benchmark_comparison_authority_v1"
    run_comparison.__qualname__ = run_comparison.__name__
    run_comparison.__doc__ = (
        "Build and verify a benchmark comparison as a diagnostic Python helper. "
        "Release authority requires external supervisor attestation."
    )
    verify_comparison.__name__ = "verify_benchmark_comparison_authority_bundle_v1"
    verify_comparison.__qualname__ = verify_comparison.__name__
    verify_comparison.__doc__ = (
        "Verify a benchmark comparison as a diagnostic Python helper. "
        "Release authority requires external supervisor attestation."
    )
    return run_single, verify_single, run_comparison, verify_comparison


(
    run_and_write_benchmark_authority_v1,
    verify_benchmark_authority_bundle_v1,
    run_and_write_benchmark_comparison_authority_v1,
    verify_benchmark_comparison_authority_bundle_v1,
) = _bind_public_authority_operations_v1()


def framework_selftest_corpus_v1() -> BenchmarkCorpusRefV1:
    return BenchmarkCorpusRefV1(
        dataset_id="framework-fixture",
        revision_or_release="1.0.0",
        file_manifest_sha256=hashlib.sha256(b"p6-g04a-framework-fixture-v1").hexdigest(),
        splits=("fixture",),
        selection_filter=("case-basic", "case-difficult"),
        adapter_version="p6-g04a-framework-fixture-v1",
        public_artifact_allowed=False,
        known_contamination=("synthetic framework fixture is not provider quality evidence",),
    )


def framework_selftest_cases_v1() -> tuple[BenchmarkCaseRefV1, ...]:
    return (
        BenchmarkCaseRefV1(
            case_id="case-basic",
            corpus_id="framework-fixture",
            corpus_split="fixture",
            evaluation_role="fixture",
            slice_ids=("integrity", "easy"),
            input_sha256=hashlib.sha256(b"case-basic-input").hexdigest(),
            ground_truth_sha256=hashlib.sha256(b"case-basic-truth").hexdigest(),
        ),
        BenchmarkCaseRefV1(
            case_id="case-difficult",
            corpus_id="framework-fixture",
            corpus_split="fixture",
            evaluation_role="fixture",
            slice_ids=("integrity", "difficult"),
            input_sha256=hashlib.sha256(b"case-difficult-input").hexdigest(),
            ground_truth_sha256=hashlib.sha256(b"case-difficult-truth").hexdigest(),
        ),
    )


def framework_selftest_runtime_profile_v1() -> BenchmarkRuntimeProfileV1:
    return BenchmarkRuntimeProfileV1(
        profile_id="p6-g04a-framework-selftest",
        provider_id="zephyr-framework",
        provider_version="1.0.0",
        model_id="none",
        model_revision="none",
        runtime_id="python-local",
        runtime_version="3.12",
        device="cpu",
        os_name="portable",
        os_version="bounded",
        python_version="3.12",
        cpu="portable-cpu",
        gpu="none",
        ram_mb=0,
        vram_mb=0,
        deterministic_settings=("fixed-case-order=true", "volatile-time-excluded=true"),
        library_versions=("zephyr-benchmark-authority=1",),
    )


def framework_selftest_executor_v1(
    case: BenchmarkCaseRefV1,
    case_output_dir: Path,
) -> BenchmarkCaseObservationV1:
    score = 0.95 if case.case_id == "case-basic" else 0.9
    result_ref = f"cases/{case.case_id}/result.json"
    evidence_ref = f"cases/{case.case_id}/evidence.json"
    result_size = (case_output_dir / "result.json").write_bytes(
        _canonical_json_bytes(
            {
                "case_id": case.case_id,
                "ground_truth_sha256": case.ground_truth_sha256,
                "score": score,
            }
        )
    )
    evidence_size = (case_output_dir / "evidence.json").write_bytes(
        _canonical_json_bytes(
            {
                "case_id": case.case_id,
                "input_sha256": case.input_sha256,
                "observation_kind": "observed_runtime",
            }
        )
    )
    return BenchmarkCaseObservationV1(
        status="processed",
        metrics=(
            BenchmarkMetricObservationV1(
                metric_id="framework.artifact_invalid_count",
                value=0.0,
            ),
            BenchmarkMetricObservationV1(
                metric_id="framework.case_integrity_rate",
                value=1.0,
                numerator=1.0,
                denominator=1.0,
            ),
            BenchmarkMetricObservationV1(
                metric_id="framework.score",
                value=score,
            ),
            BenchmarkMetricObservationV1(
                metric_id="framework.secret_leak_count",
                value=0.0,
            ),
        ),
        artifact_size_bytes=result_size + evidence_size,
        output_refs=(result_ref,),
        evidence_refs=(evidence_ref,),
    )


def _build_registered_executor_binding_v1(
    *,
    executor_id: str,
    revision: str,
    executor: BenchmarkCaseExecutor | BenchmarkPrivateContextCaseExecutor,
    expected_module: str,
    expected_qualname: str,
    source_ref: str,
    source_path: Path,
    private_runtime_context: BenchmarkPrivateRuntimeContextBindingV1 | None,
) -> BenchmarkExecutorBindingV1:
    if not inspect.isfunction(executor):
        raise BenchmarkAuthorityValidationError(
            "registered benchmark executor must be a plain Python function"
        )
    if (
        executor.__module__ != expected_module
        or executor.__qualname__ != expected_qualname
        or executor.__closure__ is not None
        or executor.__defaults__ is not None
        or executor.__kwdefaults__ not in (None, {})
    ):
        raise BenchmarkAuthorityValidationError(
            "registered benchmark executor callable identity drifted"
        )
    source_name = inspect.getsourcefile(executor)
    if source_name is None:
        raise BenchmarkAuthorityValidationError("registered benchmark executor has no source file")
    try:
        actual_source_path = Path(source_name).resolve(strict=True)
        code_path = Path(executor.__code__.co_filename).resolve(strict=True)
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "registered benchmark executor source cannot be resolved"
        ) from exc
    try:
        resolved_expected_source = source_path.resolve(strict=True)
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "registered benchmark executor expected source cannot be resolved"
        ) from exc
    if actual_source_path != resolved_expected_source or code_path != resolved_expected_source:
        raise BenchmarkAuthorityValidationError(
            "registered benchmark executor must originate from its registered source"
        )
    _git_bytes("ls-files", "--error-unmatch", "--", source_ref)
    head_source, trusted_code = _trusted_head_function_code_v1(
        source_ref=source_ref,
        function_name=expected_qualname,
    )
    current_source = _read_regular_file_bounded(
        actual_source_path,
        label="registered benchmark executor source",
        maximum_bytes=_MAX_SOURCE_FILE_BYTES,
    )
    if current_source != head_source:
        raise BenchmarkAuthorityValidationError(
            "registered benchmark executor source differs from the HEAD blob"
        )
    trusted_code_sha256 = _semantic_code_sha256(trusted_code)
    if _semantic_code_sha256(executor.__code__) != trusted_code_sha256:
        raise BenchmarkAuthorityValidationError(
            "registered benchmark executor code differs from the HEAD function"
        )
    return BenchmarkExecutorBindingV1(
        executor_id=executor_id,
        revision=revision,
        module=executor.__module__,
        qualname=executor.__qualname__,
        source_ref=source_ref,
        source_sha256=hashlib.sha256(head_source).hexdigest(),
        code_sha256=trusted_code_sha256,
        private_runtime_context=private_runtime_context,
    )


def _registered_executor_source_binding_v1(
    executor_id: str,
    *,
    private_runtime_context: BenchmarkPrivateRuntimeContextBindingV1 | None,
) -> tuple[
    BenchmarkExecutorBindingV1,
    BenchmarkCaseExecutor | BenchmarkPrivateContextCaseExecutor,
]:
    _validate_identifier(executor_id, label="executor_id")
    if executor_id == P6_G04A_FRAMEWORK_EXECUTOR_ID:
        if private_runtime_context is not None:
            raise BenchmarkAuthorityValidationError(
                "framework executor cannot receive a private runtime context"
            )
        framework_executor = framework_selftest_executor_v1
        binding = _build_registered_executor_binding_v1(
            executor_id=P6_G04A_FRAMEWORK_EXECUTOR_ID,
            revision=P6_G04A_FRAMEWORK_EXECUTOR_REVISION,
            executor=framework_executor,
            expected_module=__name__,
            expected_qualname="framework_selftest_executor_v1",
            source_ref=P6_G04A_AUTHORITY_MODULE_REF,
            source_path=P6_G04A_AUTHORITY_MODULE_PATH,
            private_runtime_context=None,
        )
        return binding, framework_executor
    if executor_id == P6_Q01_OCR_BOUNDARY_EXECUTOR_ID:
        if private_runtime_context is None:
            raise BenchmarkAuthorityValidationError(
                "OCR authority executor requires a private runtime context"
            )
        if (
            private_runtime_context.context_id != P6_Q01_OCR_BOUNDARY_CONTEXT_ID
            or private_runtime_context.revision != P6_Q01_OCR_BOUNDARY_CONTEXT_REVISION
        ):
            raise BenchmarkAuthorityValidationError(
                "OCR authority private runtime context identity drifted"
            )
        from zephyr_ingest.testing.kernel_p_phase6_ocr_benchmark_authority import (
            p6_q01_ocr_authority_boundary_executor_v1,
        )

        ocr_executor = p6_q01_ocr_authority_boundary_executor_v1
        source_path = P6_G04A_REPOSITORY_ROOT / P6_Q01_OCR_AUTHORITY_MODULE_REF
        binding = _build_registered_executor_binding_v1(
            executor_id=P6_Q01_OCR_BOUNDARY_EXECUTOR_ID,
            revision=P6_Q01_OCR_BOUNDARY_EXECUTOR_REVISION,
            executor=ocr_executor,
            expected_module=("zephyr_ingest.testing.kernel_p_phase6_ocr_benchmark_authority"),
            expected_qualname="p6_q01_ocr_authority_boundary_executor_v1",
            source_ref=P6_Q01_OCR_AUTHORITY_MODULE_REF,
            source_path=source_path,
            private_runtime_context=private_runtime_context,
        )
        return binding, ocr_executor
    raise BenchmarkAuthorityValidationError(f"benchmark executor is not registered: {executor_id}")


def _resolve_registered_executor_v1(
    executor_id: str,
    *,
    private_runtime_context_path: Path | None,
) -> tuple[BenchmarkExecutorBindingV1, BenchmarkCaseExecutor]:
    private_context: BenchmarkPrivateRuntimeContextV1 | None = None
    if executor_id == P6_Q01_OCR_BOUNDARY_EXECUTOR_ID:
        if private_runtime_context_path is None:
            raise BenchmarkAuthorityValidationError(
                "OCR authority executor requires a private runtime context path"
            )
        private_context = load_private_runtime_context_v1(
            config_path=private_runtime_context_path,
            context_id=P6_Q01_OCR_BOUNDARY_CONTEXT_ID,
            revision=P6_Q01_OCR_BOUNDARY_CONTEXT_REVISION,
        )
    elif private_runtime_context_path is not None:
        raise BenchmarkAuthorityValidationError(
            "private runtime context was supplied to an executor that does not accept it"
        )
    binding, registered = _registered_executor_source_binding_v1(
        executor_id,
        private_runtime_context=(None if private_context is None else private_context.binding),
    )
    if private_context is None:
        return binding, cast("BenchmarkCaseExecutor", registered)
    contextual_executor = cast("BenchmarkPrivateContextCaseExecutor", registered)

    def execute_with_private_context(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        return contextual_executor(case, case_output_dir, private_context)

    return binding, execute_with_private_context


def _registered_executor_binding_for_callable(
    executor: BenchmarkCaseExecutor,
) -> BenchmarkExecutorBindingV1 | None:
    binding, registered = _resolve_registered_executor_v1(
        P6_G04A_FRAMEWORK_EXECUTOR_ID,
        private_runtime_context_path=None,
    )
    return binding if executor is registered else None


def _require_registered_executor_binding_v1(
    binding: BenchmarkExecutorBindingV1 | None,
) -> None:
    if binding is None:
        raise BenchmarkAuthorityValidationError(
            "observed report lacks a registered executor binding"
        )
    expected, _ = _registered_executor_source_binding_v1(
        binding.executor_id,
        private_runtime_context=binding.private_runtime_context,
    )
    if binding != expected:
        raise BenchmarkAuthorityValidationError(
            "observed report executor binding drifted from registered source"
        )


def build_framework_selftest_source_identity_v1() -> BenchmarkSourceIdentityV1:
    return build_repository_source_identity_v1()


__all__ = [
    "BenchmarkAuthorityValidationError",
    "BenchmarkAuthorityBundleResultV1",
    "BenchmarkAuthorityBundleV1",
    "BenchmarkAuthorityFileBindingV1",
    "BenchmarkArtifactBindingV1",
    "BenchmarkCaseObservationV1",
    "BenchmarkCaseRefV1",
    "BenchmarkCaseResultV1",
    "BenchmarkComparisonReportV1",
    "BenchmarkComparisonReleaseDecisionV1",
    "BenchmarkComparisonAuthorityBundleResultV1",
    "BenchmarkComparisonAuthorityBundleV1",
    "BenchmarkCorpusRefV1",
    "BenchmarkExecutorBindingV1",
    "BenchmarkMetricDefinitionV1",
    "BenchmarkMetricObservationV1",
    "BenchmarkMetricRegistryV1",
    "BenchmarkPrivateRuntimeContextBindingV1",
    "BenchmarkPrivateRuntimeContextV1",
    "BenchmarkQualityReportV1",
    "BenchmarkReleaseDecisionV1",
    "BenchmarkRunManifestV1",
    "BenchmarkRuntimeProfileV1",
    "BenchmarkSliceResultV1",
    "BenchmarkSourceIdentityV1",
    "BenchmarkThresholdRuleV1",
    "BenchmarkThresholdSetV1",
    "P6_G04A_CANDIDATE_PASS_EXIT_CODE",
    "P6_G04A_CANDIDATE_RESULT_SCHEMA",
    "P6_G04A_GATE_ID",
    "P6_G04A_CLI_INVOCATION_MODE",
    "P6_G04A_FRAMEWORK_EXECUTOR_ID",
    "P6_G04A_LOCAL_AUTHORITY_STATUS",
    "P6_G04A_METRIC_REGISTRY_PATH",
    "P6_G04A_PYTHON_API_AUTHORITY_STATUS",
    "P6_G04A_RELEASE_AUTHORITY_CLI_REF",
    "P6_G04A_REPOSITORY_ROOT",
    "P6_G04A_THRESHOLD_REGISTRY_PATH",
    "P6_Q01_OCR_BOUNDARY_AUTHORITY_SCOPE",
    "P6_Q01_OCR_BOUNDARY_BENCHMARK_ID",
    "P6_Q01_OCR_BOUNDARY_CONTEXT_ID",
    "P6_Q01_OCR_BOUNDARY_CONTEXT_REVISION",
    "P6_Q01_OCR_BOUNDARY_EXECUTOR_ID",
    "P6_Q01_OCR_BOUNDARY_THRESHOLD_SET_ID",
    "benchmark_case_set_sha256_v1",
    "build_benchmark_comparison_report_v1",
    "build_benchmark_comparison_release_decision_v1",
    "build_benchmark_release_decision_v1",
    "build_framework_selftest_source_identity_v1",
    "build_repository_source_identity_v1",
    "framework_selftest_cases_v1",
    "framework_selftest_corpus_v1",
    "framework_selftest_executor_v1",
    "framework_selftest_runtime_profile_v1",
    "load_data01_corpus_refs_v1",
    "load_metric_registry_v1",
    "load_private_runtime_context_v1",
    "load_threshold_registry_v1",
    "run_observed_benchmark_v1",
    "run_and_write_benchmark_authority_v1",
    "run_and_write_benchmark_comparison_authority_v1",
    "validate_benchmark_candidate_cli_v1",
    "validate_quality_report_payload_v1",
    "verify_benchmark_authority_bundle_v1",
    "verify_benchmark_comparison_authority_bundle_v1",
]
