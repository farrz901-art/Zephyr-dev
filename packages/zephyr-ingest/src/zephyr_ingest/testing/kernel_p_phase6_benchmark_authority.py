from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Final, Literal, cast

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
P6_G04A_METRIC_REGISTRY_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_metric_registry_v1"
P6_G04A_THRESHOLD_REGISTRY_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_threshold_registry_v1"
P6_G04A_RUN_MANIFEST_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_run_manifest_v1"
P6_G04A_QUALITY_REPORT_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_quality_report_v1"
P6_G04A_COMPARISON_REPORT_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_comparison_report_v1"
P6_G04A_RELEASE_DECISION_SCHEMA: Final[str] = "kernel_p_phase6_benchmark_release_decision_v1"

_MAX_JSON_BYTES: Final[int] = 4_000_000
_MAX_CASES: Final[int] = 100_000
_MAX_METRICS: Final[int] = 512
_MAX_SLICES: Final[int] = 512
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
_OBSERVED_RUNTIME_AUTHORITY: Final[object] = object()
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


def _read_json_object(path: Path, *, label: str) -> tuple[dict[str, object], bytes]:
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(f"{label} cannot be read: {path}") from exc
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
    return cast("dict[str, object]", payload), raw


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
    if len(result) > 512 or len(set(result)) != len(result):
        raise BenchmarkAuthorityValidationError(f"{label} must be bounded and unique")
    for index, value in enumerate(result):
        _validate_safe_ref(value, label=f"{label}[{index}]")
    return result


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
    target = artifact_root.joinpath(*PurePosixPath(relative_path).parts)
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


@dataclass(frozen=True, slots=True)
class BenchmarkMetricObservationV1:
    metric_id: str
    value: float
    numerator: float | None = None
    denominator: float | None = None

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
    latency_ms: float
    peak_memory_mb: float
    artifact_size_bytes: int
    output_refs: tuple[str, ...]
    evidence_refs: tuple[str, ...]
    failure_reason: str | None = None

    def __post_init__(self) -> None:
        if self.status not in ("processed", "failed", "skipped", "timeout", "oom"):
            raise BenchmarkAuthorityValidationError("case observation status is invalid")
        latency_ms = _expect_float(self.latency_ms, label="case.latency_ms")
        peak_memory_mb = _expect_float(self.peak_memory_mb, label="case.peak_memory_mb")
        if latency_ms < 0 or peak_memory_mb < 0 or self.artifact_size_bytes < 0:
            raise BenchmarkAuthorityValidationError("case resource observations cannot be negative")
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
    metric_registry_sha256: str
    threshold_set_id: str
    threshold_revision: str
    threshold_set_sha256: str
    raw_evidence_policy: RawEvidencePolicy
    artifact_refs: tuple[str, ...]
    artifact_bindings: tuple[BenchmarkArtifactBindingV1, ...]
    nonclaims: tuple[str, ...]
    run_manifest_sha256: str

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "artifact_bindings": [binding.to_payload() for binding in self.artifact_bindings],
            "artifact_refs": list(self.artifact_refs),
            "benchmark_id": self.benchmark_id,
            "case_refs": [case.to_payload() for case in self.case_refs],
            "corpus_refs": [corpus.to_payload() for corpus in self.corpus_refs],
            "evaluation_role": self.evaluation_role,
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
    runtime_authority_token: object | None = field(default=None, repr=False, compare=False)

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
    metric_deltas: tuple[tuple[str, float], ...]
    comparable: bool
    reasons: tuple[str, ...]
    comparison_sha256: str

    def payload_without_hash(self) -> dict[str, object]:
        return {
            "baseline_report_sha256": self.baseline_report_sha256,
            "candidate_report_sha256": self.candidate_report_sha256,
            "comparable": self.comparable,
            "metric_deltas": [
                {"delta": delta, "metric_id": metric_id} for metric_id, delta in self.metric_deltas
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


BenchmarkCaseExecutor = Callable[[BenchmarkCaseRefV1, Path], BenchmarkCaseObservationV1]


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
    payload, raw = _read_json_object(path, label="benchmark metric registry")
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
        registry_id=_expect_identifier(payload["registry_id"], label="metric registry.registry_id"),
        revision=_expect_version(payload["revision"], label="metric registry.revision"),
        metrics=metrics,
        nonclaims=nonclaims,
        registry_sha256=hashlib.sha256(raw).hexdigest(),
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


def _validate_run_inputs(
    *,
    corpus_refs: Sequence[BenchmarkCorpusRefV1],
    cases: Sequence[BenchmarkCaseRefV1],
    runtime_profile: BenchmarkRuntimeProfileV1,
    metric_registry: BenchmarkMetricRegistryV1,
    threshold_set: BenchmarkThresholdSetV1,
) -> None:
    corpus_ids = {corpus.dataset_id for corpus in corpus_refs}
    if not corpus_ids:
        raise BenchmarkAuthorityValidationError("benchmark corpus refs cannot be empty")
    if len(corpus_ids) != len(tuple(corpus_refs)):
        raise BenchmarkAuthorityValidationError("benchmark corpus refs contain duplicates")
    for case in cases:
        if case.corpus_id not in corpus_ids:
            raise BenchmarkAuthorityValidationError(
                f"case {case.case_id} references unknown corpus {case.corpus_id}"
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
        observed = executor(case, case_output_dir)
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
                latency_ms=observed.latency_ms,
                peak_memory_mb=observed.peak_memory_mb,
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
    actual_refs = tuple(
        sorted(
            path.relative_to(resolved_artifact_root).as_posix()
            for path in resolved_artifact_root.rglob("*")
            if path.is_file()
        )
    )
    if actual_refs != registered_refs:
        raise BenchmarkAuthorityValidationError(
            "observed artifact root contains missing or unregistered output"
        )
    manifest_seed = BenchmarkRunManifestV1(
        benchmark_id=benchmark_id,
        run_id=run_id,
        observation_kind="observed_runtime",
        evaluation_role=threshold_set.evaluation_role,
        source_identity=source_identity,
        corpus_refs=ordered_corpora,
        case_refs=ordered_cases,
        runtime_profile=runtime_profile,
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
        runtime_authority_token=_OBSERVED_RUNTIME_AUTHORITY,
    )
    return replace(
        report_seed,
        report_sha256=_sha256_payload(report_seed.payload_without_hash()),
    )


def _validate_report_consistency(
    report: BenchmarkQualityReportV1,
    *,
    threshold_set: BenchmarkThresholdSetV1,
) -> None:
    case_results = report.case_results
    if tuple(result.case_ref for result in case_results) != report.run_manifest.case_refs:
        raise BenchmarkAuthorityValidationError(
            "quality report cases drifted from the run manifest"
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
    expected_evaluations = _evaluate_thresholds(
        slices=report.slice_results,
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


def build_benchmark_release_decision_v1(
    *,
    report: BenchmarkQualityReportV1,
    threshold_set: BenchmarkThresholdSetV1,
    expected_code_sha: str,
    expected_dependency_lock_sha256: str,
) -> BenchmarkReleaseDecisionV1:
    _validate_git_object_id(expected_code_sha, label="expected_code_sha")
    _validate_sha256(
        expected_dependency_lock_sha256,
        label="expected_dependency_lock_sha256",
    )
    failures = list(report.failure_reasons)
    try:
        _validate_report_consistency(report, threshold_set=threshold_set)
    except BenchmarkAuthorityValidationError as exc:
        failures.append(str(exc))
    if report.runtime_authority_token is not _OBSERVED_RUNTIME_AUTHORITY:
        failures.append("report lacks runner-owned observed-runtime authority")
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
    if report.run_manifest.source_identity.code_sha != expected_code_sha:
        failures.append("stale code SHA cannot provide current-source evidence")
    if report.run_manifest.source_identity.code_sha == threshold_set.frozen_before_code_sha:
        failures.append("thresholds were not frozen before the evaluated code revision")
    if (
        report.run_manifest.source_identity.dependency_lock_sha256
        != expected_dependency_lock_sha256
    ):
        failures.append("dependency lock SHA drifted from benchmark evidence")
    if report.run_manifest.runtime_profile.sha256 != threshold_set.allowed_runtime_profile_sha256:
        failures.append("runtime/provider/model profile drifted from threshold authority")
    if threshold_set.authority_scope != "framework_conformance_only":
        failures.append("G04A cannot qualify provider quality")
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
    if baseline_manifest.threshold_set_sha256 != candidate_manifest.threshold_set_sha256:
        reasons.append("threshold sets differ")
    baseline_all = next(item for item in baseline.slice_results if item.slice_id == "all")
    candidate_all = next(item for item in candidate.slice_results if item.slice_id == "all")
    baseline_metrics = {item.metric_id: item.value for item in baseline_all.metrics}
    candidate_metrics = {item.metric_id: item.value for item in candidate_all.metrics}
    if frozenset(baseline_metrics) != frozenset(candidate_metrics):
        reasons.append("aggregate metric sets differ")
    deltas = tuple(
        (metric_id, round(candidate_metrics[metric_id] - baseline_metrics[metric_id], 12))
        for metric_id in sorted(set(baseline_metrics) & set(candidate_metrics))
    )
    seed = BenchmarkComparisonReportV1(
        baseline_report_sha256=baseline.report_sha256,
        candidate_report_sha256=candidate.report_sha256,
        metric_deltas=deltas,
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


def validate_quality_report_payload_v1(payload: Mapping[str, object]) -> None:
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
    digest = _expect_sha256(payload["report_sha256"], label="quality report.report_sha256")
    identity = {key: value for key, value in payload.items() if key != "report_sha256"}
    if digest != _sha256_payload(identity):
        raise BenchmarkAuthorityValidationError("quality report content seal is invalid")
    run_manifest = payload["run_manifest"]
    if not isinstance(run_manifest, dict):
        raise BenchmarkAuthorityValidationError("quality report run_manifest must be an object")
    manifest = cast("dict[str, object]", run_manifest)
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
    manifest_digest = _expect_sha256(
        manifest["run_manifest_sha256"],
        label="run_manifest.run_manifest_sha256",
    )
    manifest_identity = {
        key: value for key, value in manifest.items() if key != "run_manifest_sha256"
    }
    if manifest_digest != _sha256_payload(manifest_identity):
        raise BenchmarkAuthorityValidationError("run manifest content seal is invalid")
    if manifest["observation_kind"] != "observed_runtime":
        raise BenchmarkAuthorityValidationError(
            "fixture, simulated, or imported report cannot claim observed-runtime authority"
        )


def write_benchmark_authority_artifacts_v1(
    *,
    output_dir: Path,
    report: BenchmarkQualityReportV1,
    decision: BenchmarkReleaseDecisionV1,
    threshold_set: BenchmarkThresholdSetV1,
    comparison: BenchmarkComparisonReportV1 | None = None,
) -> tuple[Path, ...]:
    if output_dir.is_symlink():
        raise BenchmarkAuthorityValidationError("benchmark output_dir cannot be a symlink")
    output_dir.mkdir(parents=True, exist_ok=True)
    if not output_dir.is_dir():
        raise BenchmarkAuthorityValidationError("benchmark output_dir must be a directory")
    validate_quality_report_payload_v1(report.to_payload())
    if decision.report_sha256 != report.report_sha256:
        raise BenchmarkAuthorityValidationError("release decision references another report")
    if (
        decision.threshold_set_id != threshold_set.threshold_set_id
        or decision.threshold_revision != threshold_set.revision
        or decision.threshold_set_sha256 != threshold_set.threshold_set_sha256
    ):
        raise BenchmarkAuthorityValidationError("release decision references another threshold set")
    _validate_report_consistency(report, threshold_set=threshold_set)
    payloads: list[tuple[str, object]] = [
        ("benchmark_run_manifest.json", report.run_manifest.to_payload()),
        ("benchmark_quality_report.json", report.to_payload()),
        ("benchmark_release_decision.json", decision.to_payload()),
    ]
    if comparison is not None:
        if comparison.comparison_sha256 != _sha256_payload(comparison.payload_without_hash()):
            raise BenchmarkAuthorityValidationError(
                "benchmark comparison report content seal is invalid"
            )
        if (
            comparison.baseline_report_sha256 != report.report_sha256
            and comparison.candidate_report_sha256 != report.report_sha256
        ):
            raise BenchmarkAuthorityValidationError(
                "benchmark comparison does not reference the written report"
            )
        payloads.append(("benchmark_comparison_report.json", comparison.to_payload()))
    if decision.decision_sha256 != _sha256_payload(decision.payload_without_hash()):
        raise BenchmarkAuthorityValidationError(
            "benchmark release decision content seal is invalid"
        )
    paths: list[Path] = []
    for filename, payload in payloads:
        target = output_dir / filename
        if target.exists():
            raise BenchmarkAuthorityValidationError(
                f"benchmark authority artifact already exists: {filename}"
            )
        target.write_bytes(_canonical_json_bytes(payload))
        paths.append(target)
    return tuple(paths)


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
        latency_ms=10.0,
        peak_memory_mb=1.0,
        artifact_size_bytes=result_size + evidence_size,
        output_refs=(result_ref,),
        evidence_refs=(evidence_ref,),
    )


def build_framework_selftest_source_identity_v1() -> BenchmarkSourceIdentityV1:
    return BenchmarkSourceIdentityV1(
        code_sha="1" * 64,
        dependency_lock_sha256="2" * 64,
        dirty_worktree_policy="require_clean",
        dirty_worktree_state="clean",
        dirty_worktree_sha256=None,
    )


__all__ = [
    "BenchmarkAuthorityValidationError",
    "BenchmarkArtifactBindingV1",
    "BenchmarkCaseObservationV1",
    "BenchmarkCaseRefV1",
    "BenchmarkCaseResultV1",
    "BenchmarkComparisonReportV1",
    "BenchmarkCorpusRefV1",
    "BenchmarkMetricDefinitionV1",
    "BenchmarkMetricObservationV1",
    "BenchmarkMetricRegistryV1",
    "BenchmarkQualityReportV1",
    "BenchmarkReleaseDecisionV1",
    "BenchmarkRunManifestV1",
    "BenchmarkRuntimeProfileV1",
    "BenchmarkSliceResultV1",
    "BenchmarkSourceIdentityV1",
    "BenchmarkThresholdRuleV1",
    "BenchmarkThresholdSetV1",
    "P6_G04A_GATE_ID",
    "P6_G04A_METRIC_REGISTRY_PATH",
    "P6_G04A_REPOSITORY_ROOT",
    "P6_G04A_THRESHOLD_REGISTRY_PATH",
    "benchmark_case_set_sha256_v1",
    "build_benchmark_comparison_report_v1",
    "build_benchmark_release_decision_v1",
    "build_framework_selftest_source_identity_v1",
    "framework_selftest_cases_v1",
    "framework_selftest_corpus_v1",
    "framework_selftest_executor_v1",
    "framework_selftest_runtime_profile_v1",
    "load_data01_corpus_refs_v1",
    "load_metric_registry_v1",
    "load_threshold_registry_v1",
    "run_observed_benchmark_v1",
    "validate_quality_report_payload_v1",
    "write_benchmark_authority_artifacts_v1",
]
