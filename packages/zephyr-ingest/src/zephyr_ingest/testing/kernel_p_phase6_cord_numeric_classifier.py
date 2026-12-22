from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, cast

from zephyr_ingest.testing.kernel_p_phase6_cord_v2_parquet_adapter import (
    P6_Q01_ADAPTER01_REPOSITORY_ROOT,
    acquire_cord_adapter_runtime_read_lease_v1,
    load_cord_adapter_runtime_profile_v1,
    run_cord_v2_parquet_adapter_v1,
)

NumericDevelopmentRole = Literal["calibration", "candidate"]

P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-CORD-NUMERIC-CLASSIFIER01"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_ID: Final[str] = "cord_numeric_dense_gt_unicode_v1"
P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_SCHEMA: Final[str] = (
    "kernel_p_phase6_cord_numeric_classifier_policy_v1"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_REQUEST_SCHEMA: Final[str] = (
    "kernel_p_phase6_cord_numeric_classifier_request_v1"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_RESULT_SCHEMA: Final[str] = (
    "kernel_p_phase6_cord_numeric_classifier_worker_result_v1"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_SCHEMA: Final[str] = (
    "kernel_p_phase6_cord_numeric_classifier_development_evidence_v1"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_DATASET_ID: Final[str] = "cord-v2"
P6_Q01_CORD_NUMERIC_CLASSIFIER_REVISION: Final[str] = "7f0115a4b758a71d6473b8d085751692da2fef98"
P6_Q01_CORD_NUMERIC_CLASSIFIER_ROOT: Final[Path] = P6_Q01_ADAPTER01_REPOSITORY_ROOT
P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH: Final[Path] = (
    P6_Q01_CORD_NUMERIC_CLASSIFIER_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_cord_numeric_dense_classifier_policy.json"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH: Final[Path] = (
    P6_Q01_CORD_NUMERIC_CLASSIFIER_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_cord_numeric_dense_development_evidence.json"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_PATH: Final[Path] = (
    P6_Q01_CORD_NUMERIC_CLASSIFIER_ROOT
    / "tools"
    / "_kernel_p_phase6_cord_numeric_classifier_worker.py"
)
_PINNED_CORD_ADAPTER_WORKER_PATH: Final[Path] = (
    P6_Q01_CORD_NUMERIC_CLASSIFIER_ROOT / "tools" / "_kernel_p_phase6_cord_v2_parquet_worker.py"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_SHA256: Final[str] = (
    "5a951145041e3f38171d06bda02b9aaf066ec2447dc87d325a869c2f51fc918e"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_SHA256: Final[str] = (
    "9e6c89094dfd809135a635f48031810de353db38f0239ee46835457995a14ee0"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_FILE_SHA256: Final[str] = (
    "2ef74f721bb2c14e6f9051c9dbc636096c5e652078780cbf152e71802982e0b7"
)
P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_SHA256: Final[str] = (
    "382e191aa489999b79e74fbe9de681fdc6dad2c27e33f06cb07c85ec7a2f84b7"
)

_MAX_CONTROL_BYTES: Final[int] = 4_000_000
_MAX_CASES: Final[int] = 100_000
_WORKER_TIMEOUT_SECONDS: Final[float] = 1_800.0
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_SELECTION_SEED_SHA256: Final[str] = (
    "47290003641fd51a18e20daab345a3456097561e471e6ca041574f11049cd15d"
)
_SELECTION_LIMIT: Final[int] = 25
_EXPECTED_ADAPTER_BINDING: Final[dict[str, object]] = {
    "adapter_id": "p6-q01-cord-v2-parquet-ocr-v1",
    "adapter_manifest_sha256": "c92a7e4b0b40434c2fd4af967d8cdc2975f3d4e5a60e860da716d7ef5d099adf",
    "candidate_count": 900,
    "candidate_set_sha256": "83f0409308abedc02a574777e4fef8a44706802df6c467b4813c57d4e3aadda1",
    "corpus_file_manifest_sha256": (
        "fbe3786f627248993ee4e8de3a283bfcbd8620a917406bb7e3b279957dbc0f78"
    ),
    "profile_id": "p6-q01-cord-v2-pyarrow25-py312-v3",
    "profile_sha256": "44ed9499337b8e8f23e7f71c34abe16c1b14cc56e3ca1c10430f2acf433cabcc",
}
_EXPECTED_ROLE_COUNTS: Final[dict[tuple[str, str], tuple[int, int, int]]] = {
    ("calibration", "train"): (800, 298, 25),
    ("candidate", "validation"): (100, 31, 25),
}
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "holdout_membership_not_claimed",
    "holdout_evaluated_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "numeric_dense_slice_authority_not_claimed",
    "ocr_provider_executed_not_claimed",
    "ocr_provider_quality_not_claimed",
    "provider_thresholds_frozen_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class CordNumericClassifierValidationError(ValueError):
    """Raised when numeric classifier policy or evidence violates its closed boundary."""


class CordNumericClassifierExecutionError(RuntimeError):
    """Raised when the isolated numeric classifier worker fails closed."""


@dataclass(frozen=True, slots=True)
class CordNumericClassifierPolicyV1:
    policy_sha256: str
    minimum_alphanumeric_characters: int
    minimum_numeric_character_ratio_basis_points: int
    minimum_numeric_characters: int
    minimum_numeric_token_ratio_basis_points: int
    minimum_numeric_tokens: int
    minimum_tokens: int

    def classify(self, statistics: CordNumericStatisticsV1) -> bool:
        return (
            statistics.alphanumeric_character_count >= self.minimum_alphanumeric_characters
            and statistics.numeric_character_ratio_basis_points
            >= self.minimum_numeric_character_ratio_basis_points
            and statistics.numeric_character_count >= self.minimum_numeric_characters
            and statistics.numeric_token_ratio_basis_points
            >= self.minimum_numeric_token_ratio_basis_points
            and statistics.numeric_token_count >= self.minimum_numeric_tokens
            and statistics.token_count >= self.minimum_tokens
        )


@dataclass(frozen=True, slots=True)
class CordNumericStatisticsV1:
    alphanumeric_character_count: int
    numeric_character_count: int
    numeric_character_ratio_basis_points: int
    numeric_token_count: int
    numeric_token_ratio_basis_points: int
    token_count: int
    classified_numeric_dense: bool


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_file(path: Path, *, maximum: int = _MAX_CONTROL_BYTES) -> str:
    try:
        stat_before = path.stat()
        if (
            not path.is_file()
            or path.is_symlink()
            or path.is_junction()
            or stat_before.st_size <= 0
            or stat_before.st_size > maximum
        ):
            raise CordNumericClassifierValidationError("classifier control file is invalid")
        raw = path.read_bytes()
        stat_after = path.stat()
    except OSError as exc:
        raise CordNumericClassifierValidationError(
            "classifier control file is unavailable"
        ) from exc
    if (
        len(raw) != stat_before.st_size
        or stat_after.st_size != stat_before.st_size
        or stat_after.st_mtime_ns != stat_before.st_mtime_ns
        or stat_after.st_ctime_ns != stat_before.st_ctime_ns
    ):
        raise CordNumericClassifierValidationError("classifier control file changed while read")
    return _sha256_bytes(raw)


def _object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise CordNumericClassifierValidationError(f"{label} must be an exact object")
    return cast("dict[str, object]", value)


def _exact_keys(value: Mapping[str, object], expected: frozenset[str], *, label: str) -> None:
    if frozenset(value) != expected:
        raise CordNumericClassifierValidationError(f"{label} must be an exact object")


def _string(value: object, *, label: str) -> str:
    if type(value) is not str or not value:
        raise CordNumericClassifierValidationError(f"{label} must be a non-empty string")
    return value


def _integer(value: object, *, label: str, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise CordNumericClassifierValidationError(f"{label} is outside its integer bounds")
    return value


def _sha256(value: object, *, label: str) -> str:
    text = _string(value, label=label)
    if _SHA256_RE.fullmatch(text) is None:
        raise CordNumericClassifierValidationError(f"{label} must be lowercase SHA256")
    return text


def _read_json(path: Path, *, label: str) -> tuple[dict[str, object], bytes]:
    try:
        stat_before = path.stat()
        if (
            not path.is_file()
            or path.is_symlink()
            or path.is_junction()
            or stat_before.st_size <= 0
            or stat_before.st_size > _MAX_CONTROL_BYTES
        ):
            raise CordNumericClassifierValidationError(f"{label} is invalid")
        raw = path.read_bytes()
        value = json.loads(raw)
        stat_after = path.stat()
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise CordNumericClassifierValidationError(f"{label} cannot be read") from exc
    if (
        len(raw) != stat_before.st_size
        or stat_after.st_size != stat_before.st_size
        or stat_after.st_mtime_ns != stat_before.st_mtime_ns
        or stat_after.st_ctime_ns != stat_before.st_ctime_ns
    ):
        raise CordNumericClassifierValidationError(f"{label} changed while read")
    return _object(value, label=label), raw


def _string_list(value: object, *, label: str) -> tuple[str, ...]:
    if type(value) is not list:
        raise CordNumericClassifierValidationError(f"{label} must be an exact array")
    values = cast("list[object]", value)
    items = tuple(_string(item, label=f"{label}[{index}]") for index, item in enumerate(values))
    if not items or len(items) != len(set(items)):
        raise CordNumericClassifierValidationError(f"{label} must be non-empty and unique")
    return items


def load_cord_numeric_classifier_policy_v1(
    path: Path = P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH,
) -> CordNumericClassifierPolicyV1:
    payload, raw = _read_json(path, label="CORD numeric classifier policy")
    _exact_keys(
        payload,
        frozenset(
            {
                "classifier_policy_id",
                "dataset_id",
                "evidence_kind",
                "forbidden_evidence_kinds",
                "gate_id",
                "holdout_policy",
                "normalization",
                "numeric_character_definition",
                "ratio_rounding",
                "revision",
                "revision_or_release",
                "role_bindings",
                "schema_version",
                "selection_policy",
                "slice_id",
                "thresholds",
                "tokenization",
            }
        ),
        label="CORD numeric classifier policy",
    )
    policy_sha256 = _sha256_bytes(raw)
    if (
        policy_sha256 != P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_SHA256
        or payload["schema_version"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_SCHEMA
        or payload["revision"] != "1"
        or payload["gate_id"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID
        or payload["classifier_policy_id"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_ID
        or payload["dataset_id"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_DATASET_ID
        or payload["revision_or_release"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_REVISION
        or payload["slice_id"] != "numeric_dense"
        or payload["evidence_kind"] != "ground_truth_numeric_statistics"
        or payload["normalization"] != "unicode_nfkc"
        or payload["numeric_character_definition"] != "unicode_decimal_character"
        or payload["ratio_rounding"] != "floor_integer_basis_points"
        or payload["tokenization"] != "unicode_whitespace_nonempty_tokens"
        or _string_list(
            payload["forbidden_evidence_kinds"],
            label="forbidden_evidence_kinds",
        )
        != ("provider_error", "provider_numeric_output", "provider_output")
    ):
        raise CordNumericClassifierValidationError("CORD numeric classifier policy drifted")
    holdout = _object(payload["holdout_policy"], label="holdout_policy")
    _exact_keys(
        holdout,
        frozenset({"access_allowed", "authorized_roles", "source_split", "status"}),
        label="holdout_policy",
    )
    if (
        holdout["access_allowed"] is not False
        or holdout["source_split"] != "test"
        or holdout["status"] != "not_authorized"
        or _string_list(holdout["authorized_roles"], label="holdout_policy.authorized_roles")
        != ("calibration", "candidate")
    ):
        raise CordNumericClassifierValidationError("CORD holdout policy drifted")
    roles_value = payload["role_bindings"]
    if type(roles_value) is not list or roles_value != [
        {"evaluation_role": "calibration", "source_split": "train"},
        {"evaluation_role": "candidate", "source_split": "validation"},
    ]:
        raise CordNumericClassifierValidationError("CORD development role bindings drifted")
    selection = _object(payload["selection_policy"], label="selection_policy")
    _exact_keys(
        selection,
        frozenset(
            {
                "ground_truth_content_used_for_positive_classification",
                "ground_truth_content_used_for_ranking",
                "maximum_selected_cases_per_role",
                "rank_fields",
                "seed_sha256",
                "selector_id",
            }
        ),
        label="selection_policy",
    )
    if (
        selection["ground_truth_content_used_for_positive_classification"] is not True
        or selection["ground_truth_content_used_for_ranking"] is not False
        or selection["maximum_selected_cases_per_role"] != _SELECTION_LIMIT
        or selection["seed_sha256"] != _SELECTION_SEED_SHA256
        or selection["selector_id"] != "cord-numeric-dense-positive-sha256-rank-v1"
        or _string_list(selection["rank_fields"], label="selection_policy.rank_fields")
        != (
            "seed_sha256",
            "dataset_id",
            "revision_or_release",
            "source_split",
            "source_case_ref",
            "input_sha256",
        )
    ):
        raise CordNumericClassifierValidationError("CORD numeric selection policy drifted")
    thresholds = _object(payload["thresholds"], label="thresholds")
    _exact_keys(
        thresholds,
        frozenset(
            {
                "minimum_alphanumeric_characters",
                "minimum_numeric_character_ratio_basis_points",
                "minimum_numeric_characters",
                "minimum_numeric_token_ratio_basis_points",
                "minimum_numeric_tokens",
                "minimum_tokens",
                "required_predicates",
            }
        ),
        label="thresholds",
    )
    policy = CordNumericClassifierPolicyV1(
        policy_sha256=policy_sha256,
        minimum_alphanumeric_characters=_integer(
            thresholds["minimum_alphanumeric_characters"],
            label="minimum_alphanumeric_characters",
            minimum=1,
            maximum=10_000,
        ),
        minimum_numeric_character_ratio_basis_points=_integer(
            thresholds["minimum_numeric_character_ratio_basis_points"],
            label="minimum_numeric_character_ratio_basis_points",
            minimum=1,
            maximum=10_000,
        ),
        minimum_numeric_characters=_integer(
            thresholds["minimum_numeric_characters"],
            label="minimum_numeric_characters",
            minimum=1,
            maximum=10_000,
        ),
        minimum_numeric_token_ratio_basis_points=_integer(
            thresholds["minimum_numeric_token_ratio_basis_points"],
            label="minimum_numeric_token_ratio_basis_points",
            minimum=1,
            maximum=10_000,
        ),
        minimum_numeric_tokens=_integer(
            thresholds["minimum_numeric_tokens"],
            label="minimum_numeric_tokens",
            minimum=1,
            maximum=10_000,
        ),
        minimum_tokens=_integer(
            thresholds["minimum_tokens"],
            label="minimum_tokens",
            minimum=1,
            maximum=10_000,
        ),
    )
    if thresholds["required_predicates"] != "all" or (
        policy.minimum_alphanumeric_characters,
        policy.minimum_numeric_character_ratio_basis_points,
        policy.minimum_numeric_characters,
        policy.minimum_numeric_token_ratio_basis_points,
        policy.minimum_numeric_tokens,
        policy.minimum_tokens,
    ) != (32, 2_000, 24, 3_000, 12, 12):
        raise CordNumericClassifierValidationError("CORD numeric thresholds drifted")
    return policy


def classify_canonical_ground_truth_v1(text: str) -> CordNumericStatisticsV1:
    if type(text) is not str or not text:
        raise CordNumericClassifierValidationError("ground truth text must be non-empty")
    import unicodedata

    normalized = unicodedata.normalize("NFKC", text)
    tokens = tuple(token for token in normalized.split() if token)
    numeric_token_count = sum(any(character.isdecimal() for character in token) for token in tokens)
    numeric_character_count = sum(character.isdecimal() for character in normalized)
    alphanumeric_character_count = sum(character.isalnum() for character in normalized)
    token_ratio = 0 if not tokens else numeric_token_count * 10_000 // len(tokens)
    character_ratio = (
        0
        if alphanumeric_character_count == 0
        else numeric_character_count * 10_000 // alphanumeric_character_count
    )
    policy = load_cord_numeric_classifier_policy_v1()
    provisional = CordNumericStatisticsV1(
        alphanumeric_character_count=alphanumeric_character_count,
        numeric_character_count=numeric_character_count,
        numeric_character_ratio_basis_points=character_ratio,
        numeric_token_count=numeric_token_count,
        numeric_token_ratio_basis_points=token_ratio,
        token_count=len(tokens),
        classified_numeric_dense=False,
    )
    return CordNumericStatisticsV1(
        alphanumeric_character_count=provisional.alphanumeric_character_count,
        numeric_character_count=provisional.numeric_character_count,
        numeric_character_ratio_basis_points=provisional.numeric_character_ratio_basis_points,
        numeric_token_count=provisional.numeric_token_count,
        numeric_token_ratio_basis_points=provisional.numeric_token_ratio_basis_points,
        token_count=provisional.token_count,
        classified_numeric_dense=policy.classify(provisional),
    )


def _worker_environment(work_root: Path, *, runtime_python: Path) -> dict[str, str]:
    environment = {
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
            environment[name] = value
    return environment


def _invoke_classifier_worker(
    *,
    runtime_python: Path,
    request: Mapping[str, object],
    work_root: Path,
) -> bytes:
    encoded = _canonical_json_bytes(request)
    if len(encoded) > 64_000:
        raise CordNumericClassifierValidationError("classifier request exceeds its byte limit")
    try:
        completed = subprocess.run(
            (
                str(runtime_python),
                "-I",
                "-S",
                "-B",
                str(P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_PATH),
            ),
            cwd=P6_Q01_CORD_NUMERIC_CLASSIFIER_ROOT,
            env=_worker_environment(work_root, runtime_python=runtime_python),
            input=encoded,
            capture_output=True,
            check=False,
            timeout=_WORKER_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise CordNumericClassifierExecutionError(
            "CORD numeric classifier worker is unavailable"
        ) from exc
    if (
        completed.returncode != 0
        or completed.stderr
        or not completed.stdout
        or len(completed.stdout) > _MAX_CONTROL_BYTES
    ):
        raise CordNumericClassifierExecutionError("CORD numeric classifier worker rejected input")
    return completed.stdout


def _statistics(value: object, *, label: str) -> CordNumericStatisticsV1:
    payload = _object(value, label=label)
    _exact_keys(
        payload,
        frozenset(
            {
                "alphanumeric_character_count",
                "classified_numeric_dense",
                "numeric_character_count",
                "numeric_character_ratio_basis_points",
                "numeric_token_count",
                "numeric_token_ratio_basis_points",
                "token_count",
            }
        ),
        label=label,
    )
    classified = payload["classified_numeric_dense"]
    if type(classified) is not bool:
        raise CordNumericClassifierValidationError(f"{label}.classified must be boolean")
    result = CordNumericStatisticsV1(
        alphanumeric_character_count=_integer(
            payload["alphanumeric_character_count"],
            label=f"{label}.alphanumeric_character_count",
            minimum=1,
            maximum=1_000_000,
        ),
        numeric_character_count=_integer(
            payload["numeric_character_count"],
            label=f"{label}.numeric_character_count",
            minimum=0,
            maximum=1_000_000,
        ),
        numeric_character_ratio_basis_points=_integer(
            payload["numeric_character_ratio_basis_points"],
            label=f"{label}.numeric_character_ratio_basis_points",
            minimum=0,
            maximum=10_000,
        ),
        numeric_token_count=_integer(
            payload["numeric_token_count"],
            label=f"{label}.numeric_token_count",
            minimum=0,
            maximum=1_000_000,
        ),
        numeric_token_ratio_basis_points=_integer(
            payload["numeric_token_ratio_basis_points"],
            label=f"{label}.numeric_token_ratio_basis_points",
            minimum=0,
            maximum=10_000,
        ),
        token_count=_integer(
            payload["token_count"],
            label=f"{label}.token_count",
            minimum=1,
            maximum=1_000_000,
        ),
        classified_numeric_dense=classified,
    )
    if (
        result.numeric_character_count > result.alphanumeric_character_count
        or result.numeric_token_count > result.token_count
        or result.numeric_character_ratio_basis_points
        != result.numeric_character_count * 10_000 // result.alphanumeric_character_count
        or result.numeric_token_ratio_basis_points
        != result.numeric_token_count * 10_000 // result.token_count
    ):
        raise CordNumericClassifierValidationError(f"{label} ratio arithmetic drifted")
    return result


def _rank_case(case: Mapping[str, object]) -> str:
    encoded = "\0".join(
        (
            _SELECTION_SEED_SHA256,
            cast("str", case["dataset_id"]),
            cast("str", case["revision_or_release"]),
            cast("str", case["source_split"]),
            cast("str", case["source_case_ref"]),
            cast("str", case["input_sha256"]),
        )
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


def _validate_worker_result(
    raw: bytes,
    *,
    adapter_manifest: Mapping[str, object],
    policy: CordNumericClassifierPolicyV1,
) -> tuple[tuple[dict[str, object], ...], str]:
    try:
        value = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise CordNumericClassifierValidationError("classifier worker output is invalid") from exc
    payload = _object(value, label="classifier worker result")
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_candidate_set_sha256",
                "case_count",
                "case_set_sha256",
                "cases",
                "dataset_id",
                "ground_truth_persisted",
                "holdout_accessed",
                "operation",
                "policy_id",
                "provider_executed",
                "revision_or_release",
                "role_counts",
                "schema_version",
            }
        ),
        label="classifier worker result",
    )
    if (
        payload["schema_version"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_RESULT_SCHEMA
        or payload["dataset_id"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_DATASET_ID
        or payload["revision_or_release"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_REVISION
        or payload["policy_id"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_ID
        or payload["operation"] != "development_inventory"
        or payload["ground_truth_persisted"] is not False
        or payload["holdout_accessed"] is not False
        or payload["provider_executed"] is not False
        or payload["adapter_candidate_set_sha256"] != adapter_manifest["candidate_set_sha256"]
    ):
        raise CordNumericClassifierValidationError("classifier worker identity drifted")
    cases_value = payload["cases"]
    if type(cases_value) is not list:
        raise CordNumericClassifierValidationError("classifier cases must be an exact array")
    case_items = cast("list[object]", cases_value)
    case_count = _integer(
        payload["case_count"],
        label="case_count",
        minimum=1,
        maximum=_MAX_CASES,
    )
    if len(case_items) != case_count:
        raise CordNumericClassifierValidationError("classifier case count drifted")
    adapter_candidates_value = adapter_manifest["candidates"]
    if type(adapter_candidates_value) is not list:
        raise CordNumericClassifierValidationError("adapter candidate inventory is invalid")
    adapter_candidate_items = cast("list[object]", adapter_candidates_value)
    expected = {
        cast("str", _object(item, label="adapter candidate")["source_case_ref"]): _object(
            item,
            label="adapter candidate",
        )
        for item in adapter_candidate_items
    }
    if len(expected) != len(adapter_candidate_items) or len(expected) != case_count:
        raise CordNumericClassifierValidationError("adapter candidate identity is not unique")
    cases: list[dict[str, object]] = []
    seen: set[str] = set()
    for index, item in enumerate(case_items):
        case = _object(item, label=f"cases[{index}]")
        _exact_keys(
            case,
            frozenset(
                {
                    "dataset_id",
                    "ground_truth_sha256",
                    "input_sha256",
                    "numeric_statistics",
                    "revision_or_release",
                    "source_case_ref",
                    "source_split",
                }
            ),
            label=f"cases[{index}]",
        )
        source_ref = _string(case["source_case_ref"], label=f"cases[{index}].source_case_ref")
        if source_ref in seen or source_ref not in expected:
            raise CordNumericClassifierValidationError("classifier case identity drifted")
        seen.add(source_ref)
        candidate = expected[source_ref]
        if (
            case["dataset_id"] != candidate["dataset_id"]
            or case["revision_or_release"] != candidate["revision_or_release"]
            or case["source_split"] != candidate["source_split"]
            or case["source_split"] not in {"train", "validation"}
            or _sha256(case["input_sha256"], label=f"cases[{index}].input_sha256")
            != candidate["input_sha256"]
            or _sha256(
                case["ground_truth_sha256"],
                label=f"cases[{index}].ground_truth_sha256",
            )
            != candidate["ground_truth_sha256"]
        ):
            raise CordNumericClassifierValidationError("classifier case binding drifted")
        statistics = _statistics(
            case["numeric_statistics"],
            label=f"cases[{index}].numeric_statistics",
        )
        if statistics.classified_numeric_dense != policy.classify(statistics):
            raise CordNumericClassifierValidationError("classifier result violates frozen policy")
        cases.append(case)
    if seen != set(expected):
        raise CordNumericClassifierValidationError("classifier omitted adapter candidates")
    case_set_sha256 = _sha256(payload["case_set_sha256"], label="case_set_sha256")
    if case_set_sha256 != _sha256_bytes(_canonical_json_bytes(cases)):
        raise CordNumericClassifierValidationError("classifier case set seal drifted")
    if payload["case_count"] != adapter_manifest["candidate_count"]:
        raise CordNumericClassifierValidationError("classifier and adapter counts diverged")
    role_counts = _object(payload["role_counts"], label="role_counts")
    _exact_keys(role_counts, frozenset({"train", "validation"}), label="role_counts")
    for split in ("train", "validation"):
        counts = _object(role_counts[split], label=f"role_counts.{split}")
        _exact_keys(
            counts,
            frozenset({"positive_count", "total_count"}),
            label=f"role_counts.{split}",
        )
        expected_total = sum(case["source_split"] == split for case in cases)
        expected_positive = sum(
            case["source_split"] == split
            and _object(case["numeric_statistics"], label="numeric_statistics")[
                "classified_numeric_dense"
            ]
            is True
            for case in cases
        )
        if counts != {"positive_count": expected_positive, "total_count": expected_total}:
            raise CordNumericClassifierValidationError("classifier role counts drifted")
    return tuple(cases), case_set_sha256


def _selected_case_payloads(
    cases: Sequence[Mapping[str, object]],
    *,
    role: NumericDevelopmentRole,
    source_split: str,
) -> tuple[dict[str, object], ...]:
    positives = [
        case
        for case in cases
        if case["source_split"] == source_split
        and _object(case["numeric_statistics"], label="numeric_statistics")[
            "classified_numeric_dense"
        ]
        is True
    ]
    ranked = sorted((_rank_case(case), case) for case in positives)
    selected: list[dict[str, object]] = []
    for rank_sha256, case in ranked[:_SELECTION_LIMIT]:
        selected.append(
            {
                "case_id": f"cord-v2-numeric-{rank_sha256[:24]}",
                "dataset_id": case["dataset_id"],
                "evaluation_role": role,
                "ground_truth_sha256": case["ground_truth_sha256"],
                "input_sha256": case["input_sha256"],
                "numeric_statistics": case["numeric_statistics"],
                "revision_or_release": case["revision_or_release"],
                "selector_rank_sha256": rank_sha256,
                "slice_ids": ["numeric_dense", "receipt"],
                "source_case_ref": case["source_case_ref"],
                "source_split": source_split,
            }
        )
    return tuple(selected)


def run_cord_numeric_classifier_v1(
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
) -> dict[str, object]:
    policy = load_cord_numeric_classifier_policy_v1()
    if _sha256_file(P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_PATH) != (
        P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_SHA256
    ):
        raise CordNumericClassifierValidationError("numeric classifier worker source drifted")
    adapter_manifest = run_cord_v2_parquet_adapter_v1(
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
    )
    profile = load_cord_adapter_runtime_profile_v1()
    runtime_python = (
        external_runtime_root.resolve(strict=True) / profile.runtime_python_relative_path
    ).resolve(strict=True)
    file_observations_value = adapter_manifest["file_observations"]
    if type(file_observations_value) is not list:
        raise CordNumericClassifierValidationError("adapter file observations are invalid")
    file_observations = cast("list[object]", file_observations_value)
    files = [
        {
            "path": item["path"],
            "sha256": item["sha256"],
            "size_bytes": item["size_bytes"],
            "source_split": item["source_split"],
        }
        for raw_item in file_observations
        for item in (_object(raw_item, label="adapter file observation"),)
    ]
    policy_payload, _ = _read_json(
        P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH,
        label="CORD numeric classifier policy",
    )
    worker_policy = {
        "classifier_policy_id": policy_payload["classifier_policy_id"],
        "minimum_alphanumeric_characters": policy.minimum_alphanumeric_characters,
        "minimum_numeric_character_ratio_basis_points": (
            policy.minimum_numeric_character_ratio_basis_points
        ),
        "minimum_numeric_characters": policy.minimum_numeric_characters,
        "minimum_numeric_token_ratio_basis_points": (
            policy.minimum_numeric_token_ratio_basis_points
        ),
        "minimum_numeric_tokens": policy.minimum_numeric_tokens,
        "minimum_tokens": policy.minimum_tokens,
        "normalization": policy_payload["normalization"],
        "numeric_character_definition": policy_payload["numeric_character_definition"],
        "ratio_rounding": policy_payload["ratio_rounding"],
        "tokenization": policy_payload["tokenization"],
    }
    request = {
        "adapter_candidate_set_sha256": adapter_manifest["candidate_set_sha256"],
        "corpus_root": str(corpus_root.resolve(strict=True)),
        "dataset_id": P6_Q01_CORD_NUMERIC_CLASSIFIER_DATASET_ID,
        "files": files,
        "holdout_authorization_sha256": None,
        "operation": "development_inventory",
        "policy": worker_policy,
        "revision_or_release": P6_Q01_CORD_NUMERIC_CLASSIFIER_REVISION,
        "schema_version": P6_Q01_CORD_NUMERIC_CLASSIFIER_REQUEST_SCHEMA,
    }
    with acquire_cord_adapter_runtime_read_lease_v1(
        runtime_python=runtime_python,
        worker_path=P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_PATH,
        expected_file_count=profile.runtime_bundle_file_count,
        expected_closure_sha256=profile.runtime_bundle_sha256,
    ) as runtime_lease:
        # Bind the verified bytes to the worker file held by the execution lease.
        if _sha256_file(P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_PATH) != (
            P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_SHA256
        ):
            raise CordNumericClassifierValidationError("numeric classifier worker source drifted")
        with acquire_cord_adapter_runtime_read_lease_v1(
            runtime_python=runtime_python,
            worker_path=_PINNED_CORD_ADAPTER_WORKER_PATH,
            expected_file_count=profile.runtime_bundle_file_count,
            expected_closure_sha256=profile.runtime_bundle_sha256,
        ) as adapter_worker_lease:
            raw = _invoke_classifier_worker(
                runtime_python=runtime_python,
                request=request,
                work_root=work_root,
            )
            adapter_worker_lease.assert_unchanged()
        runtime_lease.assert_unchanged()
    cases, case_set_sha256 = _validate_worker_result(
        raw,
        adapter_manifest=adapter_manifest,
        policy=policy,
    )
    roles: list[dict[str, object]] = []
    for role, split in (("calibration", "train"), ("candidate", "validation")):
        selected = _selected_case_payloads(
            cases,
            role=cast("NumericDevelopmentRole", role),
            source_split=split,
        )
        positives = tuple(
            case
            for case in cases
            if case["source_split"] == split
            and _object(case["numeric_statistics"], label="numeric_statistics")[
                "classified_numeric_dense"
            ]
            is True
        )
        if not positives:
            raise CordNumericClassifierValidationError(
                f"CORD {role} role has no numeric-dense positive cases"
            )
        roles.append(
            {
                "evaluation_role": role,
                "positive_case_set_sha256": _sha256_bytes(
                    _canonical_json_bytes(
                        [
                            {
                                "ground_truth_sha256": item["ground_truth_sha256"],
                                "input_sha256": item["input_sha256"],
                                "source_case_ref": item["source_case_ref"],
                            }
                            for item in positives
                        ]
                    )
                ),
                "positive_count": len(positives),
                "selected_case_count": len(selected),
                "selected_case_set_sha256": _sha256_bytes(_canonical_json_bytes(selected)),
                "selected_cases": list(selected),
                "source_split": split,
                "total_count": sum(item["source_split"] == split for item in cases),
            }
        )
    evidence: dict[str, object] = {
        "adapter_binding": {
            "adapter_id": adapter_manifest["adapter_id"],
            "adapter_manifest_sha256": adapter_manifest["adapter_manifest_sha256"],
            "candidate_count": adapter_manifest["candidate_count"],
            "candidate_set_sha256": adapter_manifest["candidate_set_sha256"],
            "corpus_file_manifest_sha256": adapter_manifest["file_manifest_sha256"],
            "profile_id": adapter_manifest["profile_id"],
            "profile_sha256": adapter_manifest["profile_sha256"],
        },
        "classification_case_count": len(cases),
        "classification_case_set_sha256": case_set_sha256,
        "classifier_policy_id": P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_ID,
        "dataset_id": P6_Q01_CORD_NUMERIC_CLASSIFIER_DATASET_ID,
        "development_roles_have_positive_cases": True,
        "gate_id": P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID,
        "ground_truth_persisted": False,
        "holdout_accessed": False,
        "nonclaims": list(_EXPECTED_NONCLAIMS),
        "operation": "development_inventory",
        "policy_path": (
            "benchmarks/registry/kernel_p_phase6_cord_numeric_dense_classifier_policy.json"
        ),
        "policy_sha256": policy.policy_sha256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "revision_or_release": P6_Q01_CORD_NUMERIC_CLASSIFIER_REVISION,
        "roles": roles,
        "schema_version": P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_SCHEMA,
        "slice_id": "numeric_dense",
        "worker_source_sha256": P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_SHA256,
    }
    evidence["evidence_sha256"] = _sha256_bytes(_canonical_json_bytes(evidence))
    return validate_cord_numeric_classifier_evidence_v1(evidence)


def validate_cord_numeric_classifier_evidence_v1(
    value: Mapping[str, object],
) -> dict[str, object]:
    payload = dict(value)
    _exact_keys(
        payload,
        frozenset(
            {
                "adapter_binding",
                "classification_case_count",
                "classification_case_set_sha256",
                "classifier_policy_id",
                "dataset_id",
                "development_roles_have_positive_cases",
                "evidence_sha256",
                "gate_id",
                "ground_truth_persisted",
                "holdout_accessed",
                "nonclaims",
                "operation",
                "policy_path",
                "policy_sha256",
                "provider_executed",
                "public_artifact_allowed",
                "revision_or_release",
                "roles",
                "schema_version",
                "slice_id",
                "worker_source_sha256",
            }
        ),
        label="CORD numeric classifier evidence",
    )
    policy = load_cord_numeric_classifier_policy_v1()
    if (
        payload["schema_version"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_SCHEMA
        or payload["gate_id"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID
        or payload["dataset_id"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_DATASET_ID
        or payload["revision_or_release"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_REVISION
        or payload["classifier_policy_id"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_ID
        or payload["policy_sha256"] != policy.policy_sha256
        or payload["worker_source_sha256"] != P6_Q01_CORD_NUMERIC_CLASSIFIER_WORKER_SHA256
        or payload["slice_id"] != "numeric_dense"
        or payload["operation"] != "development_inventory"
        or payload["development_roles_have_positive_cases"] is not True
        or payload["ground_truth_persisted"] is not False
        or payload["holdout_accessed"] is not False
        or payload["provider_executed"] is not False
        or payload["public_artifact_allowed"] is not False
        or _string_list(payload["nonclaims"], label="nonclaims") != _EXPECTED_NONCLAIMS
    ):
        raise CordNumericClassifierValidationError("CORD numeric classifier evidence drifted")
    adapter = _object(payload["adapter_binding"], label="adapter_binding")
    _exact_keys(
        adapter,
        frozenset(
            {
                "adapter_id",
                "adapter_manifest_sha256",
                "candidate_count",
                "candidate_set_sha256",
                "corpus_file_manifest_sha256",
                "profile_id",
                "profile_sha256",
            }
        ),
        label="adapter_binding",
    )
    candidate_count = _integer(
        adapter["candidate_count"],
        label="adapter_binding.candidate_count",
        minimum=1,
        maximum=_MAX_CASES,
    )
    _sha256(adapter["adapter_manifest_sha256"], label="adapter_manifest_sha256")
    _sha256(adapter["candidate_set_sha256"], label="candidate_set_sha256")
    _sha256(
        adapter["corpus_file_manifest_sha256"],
        label="corpus_file_manifest_sha256",
    )
    _sha256(adapter["profile_sha256"], label="profile_sha256")
    if (
        adapter != _EXPECTED_ADAPTER_BINDING
        or _integer(
            payload["classification_case_count"],
            label="classification_case_count",
            minimum=1,
            maximum=_MAX_CASES,
        )
        != candidate_count
        or payload["classification_case_set_sha256"]
        != "b68833a34cd4f547367141c6db82e0c507012d7c2d7fac410541981589dc1b04"
    ):
        raise CordNumericClassifierValidationError("CORD adapter evidence binding drifted")
    _sha256(payload["classification_case_set_sha256"], label="classification_case_set_sha256")
    roles_value = payload["roles"]
    if type(roles_value) is not list:
        raise CordNumericClassifierValidationError("CORD numeric role evidence drifted")
    role_items = cast("list[object]", roles_value)
    if len(role_items) != 2:
        raise CordNumericClassifierValidationError("CORD numeric role evidence drifted")
    observed_roles: list[tuple[str, str]] = []
    total_count = 0
    for index, item in enumerate(role_items):
        role = _object(item, label=f"roles[{index}]")
        _exact_keys(
            role,
            frozenset(
                {
                    "evaluation_role",
                    "positive_case_set_sha256",
                    "positive_count",
                    "selected_case_count",
                    "selected_case_set_sha256",
                    "selected_cases",
                    "source_split",
                    "total_count",
                }
            ),
            label=f"roles[{index}]",
        )
        evaluation_role = _string(
            role["evaluation_role"],
            label=f"roles[{index}].evaluation_role",
        )
        source_split = _string(role["source_split"], label=f"roles[{index}].source_split")
        observed_roles.append((evaluation_role, source_split))
        positive_count = _integer(
            role["positive_count"],
            label=f"roles[{index}].positive_count",
            minimum=1,
            maximum=_MAX_CASES,
        )
        role_total = _integer(
            role["total_count"],
            label=f"roles[{index}].total_count",
            minimum=positive_count,
            maximum=_MAX_CASES,
        )
        total_count += role_total
        selected_value = role["selected_cases"]
        if type(selected_value) is not list:
            raise CordNumericClassifierValidationError("selected cases must be an exact array")
        selected_items = cast("list[object]", selected_value)
        selected_count = _integer(
            role["selected_case_count"],
            label=f"roles[{index}].selected_case_count",
            minimum=1,
            maximum=_SELECTION_LIMIT,
        )
        if selected_count != len(selected_items) or selected_count != min(
            positive_count,
            _SELECTION_LIMIT,
        ):
            raise CordNumericClassifierValidationError("selected numeric case count drifted")
        expected_counts = _EXPECTED_ROLE_COUNTS.get((evaluation_role, source_split))
        if expected_counts != (role_total, positive_count, selected_count):
            raise CordNumericClassifierValidationError("CORD numeric role counts drifted")
        _sha256(role["positive_case_set_sha256"], label="positive_case_set_sha256")
        selected_set_sha256 = _sha256(
            role["selected_case_set_sha256"],
            label="selected_case_set_sha256",
        )
        if selected_set_sha256 != _sha256_bytes(_canonical_json_bytes(selected_items)):
            raise CordNumericClassifierValidationError("selected numeric case seal drifted")
        for case_index, raw_case in enumerate(selected_items):
            case = _object(raw_case, label=f"roles[{index}].selected_cases[{case_index}]")
            _exact_keys(
                case,
                frozenset(
                    {
                        "case_id",
                        "dataset_id",
                        "evaluation_role",
                        "ground_truth_sha256",
                        "input_sha256",
                        "numeric_statistics",
                        "revision_or_release",
                        "selector_rank_sha256",
                        "slice_ids",
                        "source_case_ref",
                        "source_split",
                    }
                ),
                label=f"roles[{index}].selected_cases[{case_index}]",
            )
            statistics = _statistics(
                case.get("numeric_statistics"),
                label=f"roles[{index}].selected_cases[{case_index}].numeric_statistics",
            )
            if (
                statistics.classified_numeric_dense is not True
                or policy.classify(statistics) is not True
                or case.get("evaluation_role") != evaluation_role
                or case.get("source_split") != source_split
                or case.get("slice_ids") != ["numeric_dense", "receipt"]
                or case.get("dataset_id") != P6_Q01_CORD_NUMERIC_CLASSIFIER_DATASET_ID
                or case.get("revision_or_release") != P6_Q01_CORD_NUMERIC_CLASSIFIER_REVISION
            ):
                raise CordNumericClassifierValidationError("selected numeric case drifted")
            rank = _rank_case(case)
            if (
                case.get("selector_rank_sha256") != rank
                or case.get("case_id") != f"cord-v2-numeric-{rank[:24]}"
            ):
                raise CordNumericClassifierValidationError("selected numeric rank drifted")
            _sha256(case.get("input_sha256"), label="selected.input_sha256")
            _sha256(case.get("ground_truth_sha256"), label="selected.ground_truth_sha256")
    if observed_roles != [("calibration", "train"), ("candidate", "validation")]:
        raise CordNumericClassifierValidationError("CORD numeric role order drifted")
    if total_count != candidate_count:
        raise CordNumericClassifierValidationError("CORD numeric role totals drifted")
    seal = _sha256(payload["evidence_sha256"], label="evidence_sha256")
    unsigned = dict(payload)
    del unsigned["evidence_sha256"]
    if (
        seal != _sha256_bytes(_canonical_json_bytes(unsigned))
        or seal != P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_SHA256
    ):
        raise CordNumericClassifierValidationError("CORD numeric evidence seal drifted")
    return payload


def load_cord_numeric_classifier_evidence_v1(
    path: Path = P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH,
) -> dict[str, object]:
    payload, raw = _read_json(path, label="CORD numeric classifier evidence")
    if (
        path == P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH
        and _sha256_bytes(raw) != P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_FILE_SHA256
    ):
        raise CordNumericClassifierValidationError("checked-in numeric evidence bytes drifted")
    return validate_cord_numeric_classifier_evidence_v1(payload)


def write_cord_numeric_classifier_evidence_v1(
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
    output_path: Path = P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH,
) -> Path:
    evidence = run_cord_numeric_classifier_v1(
        corpus_root=corpus_root,
        external_runtime_root=external_runtime_root,
        work_root=work_root,
    )
    if output_path.exists() or output_path.is_symlink():
        raise CordNumericClassifierValidationError("classifier evidence output already exists")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_suffix(f"{output_path.suffix}.tmp")
    if temporary.exists() or temporary.is_symlink():
        raise CordNumericClassifierValidationError("classifier evidence staging path exists")
    try:
        temporary.write_bytes(_canonical_json_bytes(evidence))
        temporary.replace(output_path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return output_path


__all__ = [
    "P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH",
    "P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID",
    "P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH",
    "CordNumericClassifierExecutionError",
    "CordNumericClassifierValidationError",
    "CordNumericStatisticsV1",
    "classify_canonical_ground_truth_v1",
    "load_cord_numeric_classifier_evidence_v1",
    "load_cord_numeric_classifier_policy_v1",
    "run_cord_numeric_classifier_v1",
    "validate_cord_numeric_classifier_evidence_v1",
    "write_cord_numeric_classifier_evidence_v1",
]
