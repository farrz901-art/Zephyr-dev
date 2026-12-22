from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Final, Literal, TypeVar, cast

from zephyr_ingest.testing.kernel_p_phase6_data01 import (
    DATA01_DEFAULT_REGISTRY_PATH,
    DatasetEntry,
    load_data01_registry,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority_reconciliation import (
    P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256,
    P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH,
    load_ocr_slice_authority_reconciliation_v1,
)

OcrAuthorityClass = Literal[
    "bounded_release_authority_candidate",
    "restricted_research_reference_only",
    "metric_domain_excluded",
]
OcrEvaluationRole = Literal["calibration", "candidate", "holdout"]
OcrGroundTruthAccess = Literal[
    "development_visible",
    "evaluation_visible",
    "sealed_release_only",
]
OcrSelectionPurpose = Literal["development", "release_evaluation"]

P6_Q01_DATA01_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-DATA01"
P6_Q01_DATA01_SCHEMA_VERSION: Final[str] = "kernel_p_phase6_ocr_corpus_authority_registry_v7"
P6_Q01_DATA01_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_Q01_DATA01_REGISTRY_PATH: Final[Path] = (
    P6_Q01_DATA01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ocr_corpus_authority.json"
)
P6_Q01_DATA01_AUTHORITY_STATUS: Final[str] = (
    "blocked_pending_slice_coverage_and_provider_evaluation"
)
P6_Q01_DATA01_CORD_SELECTOR_ID: Final[str] = "p6-q01-cord-v2-sha256-rank-v1"
P6_Q01_DATA01_CORD_ADAPTER_ID: Final[str] = "p6-q01-cord-v2-parquet-ocr-v1"
P6_Q01_DATA01_SELECTION_SCHEMA_VERSION: Final[str] = "kernel_p_phase6_ocr_case_selection_v1"
P6_Q01_DATA01_CORD_SELECTOR_SEED_SHA256: Final[str] = (
    "80e416314bc4302f21798fe8e7239927ddacab954b54655542ab923b6c011099"
)

_MAX_REGISTRY_BYTES: Final[int] = 1_000_000
_MAX_ITEMS: Final[int] = 256
_MAX_CASES: Final[int] = 100_000
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9][a-z0-9._:-]{0,127}")
_T = TypeVar("_T")
_EXPECTED_DATASET_IDS: Final[frozenset[str]] = frozenset(
    {"cord-v2", "doclaynet", "omnidocbench", "pubtables1m"}
)
_EXPECTED_NONCLAIMS: Final[frozenset[str]] = frozenset(
    {
        "holdout_evaluated_not_claimed",
        "mandatory_slice_coverage_complete_not_claimed",
        "ocr_provider_quality_not_claimed",
        "ocr_release_authority_ready_not_claimed",
        "adapter_quality_not_claimed",
        "phase6_complete_not_claimed",
        "production_readiness_not_claimed",
        "thresholds_frozen_not_claimed",
    }
)
_EXPECTED_REQUIRED_SLICES: Final[tuple[str, ...]] = (
    "clean",
    "degraded",
    "scan",
    "receipt",
    "chinese",
    "english",
    "numeric_dense",
    "mixed_language",
)
_EXPECTED_CORD_METRIC_FAMILIES: Final[tuple[str, ...]] = (
    "receipt_ocr_cer",
    "receipt_ocr_wer",
    "numeric_exact_match",
)
_EXPECTED_CORD_CLAIM_SCOPES: Final[tuple[str, ...]] = ("receipt_ocr_on_pinned_cord_v2",)
_EXPECTED_CORD_SELECTION_SLICES: Final[frozenset[str]] = frozenset({"receipt"})
P6_Q01_DATA01_LEGACY_REVISION4_AUTHORITY_REGISTRY_SHA256: Final[str] = (
    "2d42f4f9f78b7b2b26d9dd74dcf955b285dcba5fdf9ea2e01990a74ba234ae3f"
)
_EXPECTED_COVERED_SLICES: Final[tuple[str, ...]] = ("clean", "degraded", "scan", "receipt")
_EXPECTED_UNCOVERED_SLICES: Final[tuple[str, ...]] = (
    "chinese",
    "english",
    "numeric_dense",
    "mixed_language",
)


class OcrCorpusAuthorityValidationError(ValueError):
    """Raised when the P6-Q01 DATA01 authority boundary is invalid."""


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise OcrCorpusAuthorityValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _read_json_object(path: Path, *, label: str) -> tuple[dict[str, object], bytes]:
    try:
        resolved = path.resolve(strict=True)
        path_stat = path.lstat()
    except OSError as exc:
        raise OcrCorpusAuthorityValidationError(f"{label} cannot be resolved") from exc
    if (
        path.is_symlink()
        or path.is_junction()
        or not stat.S_ISREG(path_stat.st_mode)
        or path_stat.st_nlink != 1
    ):
        raise OcrCorpusAuthorityValidationError(f"{label} must be a single-link regular file")
    try:
        with resolved.open("rb") as stream:
            opened_stat = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened_stat.st_mode) or opened_stat.st_nlink != 1:
                raise OcrCorpusAuthorityValidationError(
                    f"{label} must be a single-link regular file"
                )
            raw = stream.read(_MAX_REGISTRY_BYTES + 1)
        current_stat = path.lstat()
    except OSError as exc:
        raise OcrCorpusAuthorityValidationError(f"{label} cannot be read") from exc
    if (
        path.is_symlink()
        or path.is_junction()
        or not stat.S_ISREG(current_stat.st_mode)
        or current_stat.st_nlink != 1
        or not os.path.samestat(opened_stat, current_stat)
    ):
        raise OcrCorpusAuthorityValidationError(f"{label} path identity drifted while read")
    if not raw or len(raw) > _MAX_REGISTRY_BYTES:
        raise OcrCorpusAuthorityValidationError(f"{label} has an invalid byte size")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise OcrCorpusAuthorityValidationError(f"{label} must be valid UTF-8 JSON") from exc
    if type(value) is not dict:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a plain JSON object")
    return cast("dict[str, object]", value), raw


def _expect_exact_keys(
    value: Mapping[str, object],
    *,
    expected: frozenset[str],
    label: str,
) -> None:
    actual = frozenset(value)
    if actual != expected:
        missing = sorted(expected - actual)
        unexpected = sorted(actual - expected)
        raise OcrCorpusAuthorityValidationError(
            f"{label} keys drifted; missing={missing}, unexpected={unexpected}"
        )


def _expect_object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a plain JSON object")
    return cast("dict[str, object]", value)


def _expect_list(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a plain JSON array")
    result = cast("list[object]", value)
    if len(result) > _MAX_ITEMS:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a bounded array")
    return result


def _expect_case_list(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a plain JSON array")
    result = cast("list[object]", value)
    if not result or len(result) > _MAX_CASES:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a bounded non-empty array")
    return result


def _expect_string(value: object, *, label: str) -> str:
    if type(value) is not str:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a plain JSON string")
    result = value
    if not result or len(result) > 512:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a bounded non-empty string")
    return result


def _expect_identifier(value: object, *, label: str) -> str:
    result = _expect_string(value, label=label)
    if _IDENTIFIER_RE.fullmatch(result) is None:
        raise OcrCorpusAuthorityValidationError(f"{label} must be an identifier")
    return result


def _expect_sha256(value: object, *, label: str) -> str:
    result = _expect_string(value, label=label)
    if _SHA256_RE.fullmatch(result) is None:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a lowercase SHA256")
    return result


def _expect_bool(value: object, *, label: str) -> bool:
    if type(value) is not bool:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a plain JSON boolean")
    return value


def _expect_int(value: object, *, label: str, minimum: int, maximum: int) -> int:
    if type(value) is not int:
        raise OcrCorpusAuthorityValidationError(f"{label} must be a plain JSON integer")
    result = value
    if result < minimum or result > maximum:
        raise OcrCorpusAuthorityValidationError(f"{label} is outside its allowed range")
    return result


def _snapshot_bounded_sequence(
    values: Sequence[_T],
    *,
    label: str,
    maximum: int,
) -> tuple[_T, ...]:
    snapshot: list[_T] = []
    for item in values:
        if len(snapshot) >= maximum:
            raise OcrCorpusAuthorityValidationError(f"{label} is oversized")
        snapshot.append(item)
    if not snapshot:
        raise OcrCorpusAuthorityValidationError(f"{label} cannot be empty")
    return tuple(snapshot)


def _expect_evaluation_role(value: object, *, label: str) -> OcrEvaluationRole:
    result = _expect_identifier(value, label=label)
    if result == "calibration":
        return "calibration"
    if result == "candidate":
        return "candidate"
    if result == "holdout":
        return "holdout"
    raise OcrCorpusAuthorityValidationError(f"{label} is invalid")


def _expect_ground_truth_access(value: object, *, label: str) -> OcrGroundTruthAccess:
    result = _expect_identifier(value, label=label)
    if result == "development_visible":
        return "development_visible"
    if result == "evaluation_visible":
        return "evaluation_visible"
    if result == "sealed_release_only":
        return "sealed_release_only"
    raise OcrCorpusAuthorityValidationError(f"{label} is invalid")


def _expect_authority_class(value: object, *, label: str) -> OcrAuthorityClass:
    result = _expect_identifier(value, label=label)
    if result == "bounded_release_authority_candidate":
        return "bounded_release_authority_candidate"
    if result == "restricted_research_reference_only":
        return "restricted_research_reference_only"
    if result == "metric_domain_excluded":
        return "metric_domain_excluded"
    raise OcrCorpusAuthorityValidationError(f"{label} is invalid")


def _expect_string_tuple(
    value: object,
    *,
    label: str,
    identifiers: bool = False,
    allow_empty: bool = False,
) -> tuple[str, ...]:
    raw = _expect_list(value, label=label)
    parsed = tuple(
        (
            _expect_identifier(item, label=f"{label}[{index}]")
            if identifiers
            else _expect_string(item, label=f"{label}[{index}]")
        )
        for index, item in enumerate(raw)
    )
    if (not parsed and not allow_empty) or len(set(parsed)) != len(parsed):
        raise OcrCorpusAuthorityValidationError(f"{label} must be non-empty and unique")
    return parsed


def _validate_safe_case_ref(value: str) -> None:
    _expect_string(value, label="source_case_ref")
    posix = PurePosixPath(value)
    windows = PureWindowsPath(value)
    if (
        len(value) > 512
        or any(ord(character) < 32 for character in value)
        or ":" in value
        or "\\" in value
        or posix.is_absolute()
        or windows.is_absolute()
        or bool(windows.drive)
        or windows.is_reserved()
        or any(part in ("", ".", "..") for part in posix.parts)
    ):
        raise OcrCorpusAuthorityValidationError("source_case_ref must be a safe relative ref")


@dataclass(frozen=True, slots=True)
class OcrData01BindingV1:
    revision_or_release: str
    file_manifest_sha256: str
    adapter_version: str
    splits: tuple[str, ...]
    selection_filter: tuple[str, ...]
    license_id: str
    commercial_use_allowed: bool
    public_artifact_allowed: bool

    def validate_against(self, dataset: DatasetEntry) -> None:
        expected = (
            dataset.revision_or_release,
            dataset.file_manifest_sha256,
            dataset.adapter_version,
            dataset.splits,
            dataset.selection_filter,
            dataset.license_id,
            dataset.commercial_use_allowed,
            dataset.public_artifact_allowed,
        )
        actual = (
            self.revision_or_release,
            self.file_manifest_sha256,
            self.adapter_version,
            self.splits,
            self.selection_filter,
            self.license_id,
            self.commercial_use_allowed,
            self.public_artifact_allowed,
        )
        if actual != expected:
            raise OcrCorpusAuthorityValidationError(
                f"OCR authority DATA01 binding drifted for {dataset.dataset_id}"
            )


@dataclass(frozen=True, slots=True)
class OcrSplitBindingV1:
    source_split: str
    evaluation_role: OcrEvaluationRole
    ground_truth_access: OcrGroundTruthAccess
    selector_id: str


@dataclass(frozen=True, slots=True)
class OcrCorpusPolicyV1:
    dataset_id: str
    authority_class: OcrAuthorityClass
    data01_binding: OcrData01BindingV1
    intended_metric_families: tuple[str, ...]
    allowed_claim_scopes: tuple[str, ...]
    split_bindings: tuple[OcrSplitBindingV1, ...]

    def split_for_role(self, role: OcrEvaluationRole) -> OcrSplitBindingV1:
        for binding in self.split_bindings:
            if binding.evaluation_role == role:
                return binding
        raise OcrCorpusAuthorityValidationError(
            f"{self.dataset_id} has no split for evaluation role {role}"
        )


@dataclass(frozen=True, slots=True)
class OcrSelectorPolicyV1:
    selector_id: str
    algorithm: str
    seed_sha256: str
    rank_fields: tuple[str, ...]
    tie_breaker: str
    maximum_cases: int
    ground_truth_content_used_for_selection: bool


@dataclass(frozen=True, slots=True)
class OcrExternalAdapterDecisionV1:
    adapter_id: str
    dataset_id: str
    format: str
    execution_plane: str
    runtime_dependency: str
    dependency_policy: str
    implementation_status: str
    runtime_profile_id: str
    runtime_profile_sha256: str
    worker_source_sha256: str
    repository_dependency_change_allowed: bool
    source_truth_mutation_allowed: bool
    required_output_fields: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class OcrCoverageV1:
    required_slices: tuple[str, ...]
    covered_release_candidate_slices: tuple[str, ...]
    uncovered_release_slices: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class OcrSupplementalAuthorityBindingV2:
    dataset_id: str
    evidence_contract_id: str
    authority_path: str
    authority_file_sha256: str
    authority_semantic_sha256: str
    authorized_slices: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class OcrCorpusAuthorityRegistryV1:
    schema_version: str
    gate_id: str
    revision: str
    data01_registry_sha256: str
    authority_status: str
    corpora: tuple[OcrCorpusPolicyV1, ...]
    selectors: tuple[OcrSelectorPolicyV1, ...]
    external_adapter_decisions: tuple[OcrExternalAdapterDecisionV1, ...]
    supplemental_authorities: tuple[OcrSupplementalAuthorityBindingV2, ...]
    coverage: OcrCoverageV1
    nonclaims: tuple[str, ...]

    def corpus(self, dataset_id: str) -> OcrCorpusPolicyV1:
        for corpus in self.corpora:
            if corpus.dataset_id == dataset_id:
                return corpus
        raise OcrCorpusAuthorityValidationError(f"unknown OCR authority corpus: {dataset_id}")

    def supplemental_dataset(self, dataset_id: str) -> OcrSupplementalAuthorityBindingV2:
        for binding in self.supplemental_authorities:
            if binding.dataset_id == dataset_id:
                return binding
        raise OcrCorpusAuthorityValidationError(
            f"unknown supplemental OCR authority dataset: {dataset_id}"
        )

    def authority_dataset(
        self, dataset_id: str
    ) -> OcrCorpusPolicyV1 | OcrSupplementalAuthorityBindingV2:
        for corpus in self.corpora:
            if (
                corpus.dataset_id == dataset_id
                and corpus.authority_class == "bounded_release_authority_candidate"
            ):
                return corpus
        return self.supplemental_dataset(dataset_id)

    def authorized_slices_for_dataset(self, dataset_id: str) -> tuple[str, ...]:
        authority = self.authority_dataset(dataset_id)
        if type(authority) is OcrCorpusPolicyV1:
            if authority.dataset_id == "cord-v2":
                return tuple(
                    slice_id
                    for slice_id in _EXPECTED_REQUIRED_SLICES
                    if slice_id in _EXPECTED_CORD_SELECTION_SLICES
                )
            raise OcrCorpusAuthorityValidationError(
                f"OCR authority corpus has no slice resolver: {dataset_id}"
            )
        if type(authority) is OcrSupplementalAuthorityBindingV2:
            return authority.authorized_slices
        raise OcrCorpusAuthorityValidationError(
            f"unsupported OCR authority dataset shape: {dataset_id}"
        )

    def selector(self, selector_id: str) -> OcrSelectorPolicyV1:
        for selector in self.selectors:
            if selector.selector_id == selector_id:
                return selector
        raise OcrCorpusAuthorityValidationError(f"unknown OCR selector: {selector_id}")


@dataclass(frozen=True, slots=True)
class OcrCaseCandidateV1:
    dataset_id: str
    revision_or_release: str
    source_split: str
    source_case_ref: str
    input_sha256: str
    ground_truth_sha256: str
    slice_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        if type(self) is not OcrCaseCandidateV1:
            raise OcrCorpusAuthorityValidationError("candidate must be an exact OcrCaseCandidateV1")
        if type(self.slice_ids) is not tuple:
            raise OcrCorpusAuthorityValidationError(
                "candidate.slice_ids must be an exact builtin tuple"
            )
        _expect_identifier(self.dataset_id, label="candidate.dataset_id")
        _expect_string(self.revision_or_release, label="candidate.revision_or_release")
        _expect_identifier(self.source_split, label="candidate.source_split")
        _validate_safe_case_ref(self.source_case_ref)
        _expect_sha256(self.input_sha256, label="candidate.input_sha256")
        _expect_sha256(self.ground_truth_sha256, label="candidate.ground_truth_sha256")
        if (
            not self.slice_ids
            or len(self.slice_ids) > _MAX_ITEMS
            or len(set(self.slice_ids)) != len(self.slice_ids)
        ):
            raise OcrCorpusAuthorityValidationError(
                "candidate.slice_ids must be bounded, non-empty, and unique"
            )
        for index, slice_id in enumerate(self.slice_ids):
            _expect_identifier(slice_id, label=f"candidate.slice_ids[{index}]")


@dataclass(frozen=True, slots=True)
class OcrSelectedCaseV1:
    case_id: str
    dataset_id: str
    revision_or_release: str
    source_split: str
    source_case_ref: str
    evaluation_role: OcrEvaluationRole
    input_sha256: str
    ground_truth_sha256: str
    slice_ids: tuple[str, ...]
    selector_rank_sha256: str

    def __post_init__(self) -> None:
        if type(self) is not OcrSelectedCaseV1:
            raise OcrCorpusAuthorityValidationError(
                "selected case must be an exact OcrSelectedCaseV1"
            )
        if type(self.slice_ids) is not tuple:
            raise OcrCorpusAuthorityValidationError(
                "selected.slice_ids must be an exact builtin tuple"
            )
        _expect_identifier(self.case_id, label="selected.case_id")
        _expect_identifier(self.dataset_id, label="selected.dataset_id")
        _expect_string(self.revision_or_release, label="selected.revision_or_release")
        _expect_identifier(self.source_split, label="selected.source_split")
        _validate_safe_case_ref(self.source_case_ref)
        _expect_evaluation_role(self.evaluation_role, label="selected.evaluation_role")
        _expect_sha256(self.input_sha256, label="selected.input_sha256")
        _expect_sha256(self.ground_truth_sha256, label="selected.ground_truth_sha256")
        _expect_sha256(self.selector_rank_sha256, label="selected.selector_rank_sha256")
        if (
            not self.slice_ids
            or len(self.slice_ids) > _MAX_ITEMS
            or len(set(self.slice_ids)) != len(self.slice_ids)
        ):
            raise OcrCorpusAuthorityValidationError(
                "selected.slice_ids must be bounded, non-empty, and unique"
            )
        for index, slice_id in enumerate(self.slice_ids):
            _expect_identifier(slice_id, label=f"selected.slice_ids[{index}]")

    def to_payload(self) -> dict[str, object]:
        return _selected_case_payload_v1(self)


def _selected_case_payload_v1(selected: OcrSelectedCaseV1) -> dict[str, object]:
    return {
        "case_id": selected.case_id,
        "dataset_id": selected.dataset_id,
        "evaluation_role": selected.evaluation_role,
        "ground_truth_sha256": selected.ground_truth_sha256,
        "input_sha256": selected.input_sha256,
        "revision_or_release": selected.revision_or_release,
        "selector_rank_sha256": selected.selector_rank_sha256,
        "slice_ids": list(selected.slice_ids),
        "source_case_ref": selected.source_case_ref,
        "source_split": selected.source_split,
    }


def _snapshot_candidate_cases_v1(
    values: Sequence[OcrCaseCandidateV1],
    *,
    maximum: int,
) -> tuple[OcrCaseCandidateV1, ...]:
    raw_snapshot = _snapshot_bounded_sequence(
        values,
        label="candidate inventory",
        maximum=maximum,
    )
    normalized: list[OcrCaseCandidateV1] = []
    for index, item in enumerate(raw_snapshot):
        if type(item) is not OcrCaseCandidateV1:
            raise OcrCorpusAuthorityValidationError(
                f"candidate inventory[{index}] must be an exact OcrCaseCandidateV1"
            )
        if type(item.slice_ids) is not tuple:
            raise OcrCorpusAuthorityValidationError(
                f"candidate inventory[{index}].slice_ids must be an exact builtin tuple"
            )
        normalized.append(
            OcrCaseCandidateV1(
                dataset_id=item.dataset_id,
                revision_or_release=item.revision_or_release,
                source_split=item.source_split,
                source_case_ref=item.source_case_ref,
                input_sha256=item.input_sha256,
                ground_truth_sha256=item.ground_truth_sha256,
                slice_ids=item.slice_ids,
            )
        )
    return tuple(normalized)


def _snapshot_selected_cases_v1(
    values: Sequence[OcrSelectedCaseV1],
) -> tuple[OcrSelectedCaseV1, ...]:
    raw_snapshot = _snapshot_bounded_sequence(
        values,
        label="selection manifest",
        maximum=_MAX_CASES,
    )
    normalized: list[OcrSelectedCaseV1] = []
    for index, item in enumerate(raw_snapshot):
        if type(item) is not OcrSelectedCaseV1:
            raise OcrCorpusAuthorityValidationError(
                f"selection manifest[{index}] must be an exact OcrSelectedCaseV1"
            )
        if type(item.slice_ids) is not tuple:
            raise OcrCorpusAuthorityValidationError(
                f"selection manifest[{index}].slice_ids must be an exact builtin tuple"
            )
        normalized.append(
            OcrSelectedCaseV1(
                case_id=item.case_id,
                dataset_id=item.dataset_id,
                revision_or_release=item.revision_or_release,
                source_split=item.source_split,
                source_case_ref=item.source_case_ref,
                evaluation_role=item.evaluation_role,
                input_sha256=item.input_sha256,
                ground_truth_sha256=item.ground_truth_sha256,
                slice_ids=item.slice_ids,
                selector_rank_sha256=item.selector_rank_sha256,
            )
        )
    return tuple(normalized)


def _parse_data01_binding(value: object, *, label: str) -> OcrData01BindingV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "adapter_version",
                "commercial_use_allowed",
                "file_manifest_sha256",
                "license_id",
                "public_artifact_allowed",
                "revision_or_release",
                "selection_filter",
                "splits",
            }
        ),
        label=label,
    )
    return OcrData01BindingV1(
        revision_or_release=_expect_string(
            payload["revision_or_release"], label=f"{label}.revision_or_release"
        ),
        file_manifest_sha256=_expect_sha256(
            payload["file_manifest_sha256"], label=f"{label}.file_manifest_sha256"
        ),
        adapter_version=_expect_string(
            payload["adapter_version"], label=f"{label}.adapter_version"
        ),
        splits=_expect_string_tuple(payload["splits"], label=f"{label}.splits", identifiers=True),
        selection_filter=_expect_string_tuple(
            payload["selection_filter"], label=f"{label}.selection_filter"
        ),
        license_id=_expect_string(payload["license_id"], label=f"{label}.license_id"),
        commercial_use_allowed=_expect_bool(
            payload["commercial_use_allowed"], label=f"{label}.commercial_use_allowed"
        ),
        public_artifact_allowed=_expect_bool(
            payload["public_artifact_allowed"], label=f"{label}.public_artifact_allowed"
        ),
    )


def _parse_split_binding(value: object, *, label: str) -> OcrSplitBindingV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {"evaluation_role", "ground_truth_access", "selector_id", "source_split"}
        ),
        label=label,
    )
    return OcrSplitBindingV1(
        source_split=_expect_identifier(payload["source_split"], label=f"{label}.source_split"),
        evaluation_role=_expect_evaluation_role(
            payload["evaluation_role"], label=f"{label}.evaluation_role"
        ),
        ground_truth_access=_expect_ground_truth_access(
            payload["ground_truth_access"], label=f"{label}.ground_truth_access"
        ),
        selector_id=_expect_identifier(payload["selector_id"], label=f"{label}.selector_id"),
    )


def _parse_corpus(value: object, *, label: str) -> OcrCorpusPolicyV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "allowed_claim_scopes",
                "authority_class",
                "data01_binding",
                "dataset_id",
                "intended_metric_families",
                "split_bindings",
            }
        ),
        label=label,
    )
    split_bindings = tuple(
        _parse_split_binding(item, label=f"{label}.split_bindings[{index}]")
        for index, item in enumerate(
            _expect_list(payload["split_bindings"], label=f"{label}.split_bindings")
        )
    )
    return OcrCorpusPolicyV1(
        dataset_id=_expect_identifier(payload["dataset_id"], label=f"{label}.dataset_id"),
        authority_class=_expect_authority_class(
            payload["authority_class"], label=f"{label}.authority_class"
        ),
        data01_binding=_parse_data01_binding(
            payload["data01_binding"], label=f"{label}.data01_binding"
        ),
        intended_metric_families=_expect_string_tuple(
            payload["intended_metric_families"],
            label=f"{label}.intended_metric_families",
            identifiers=True,
            allow_empty=True,
        ),
        allowed_claim_scopes=_expect_string_tuple(
            payload["allowed_claim_scopes"],
            label=f"{label}.allowed_claim_scopes",
            identifiers=True,
            allow_empty=True,
        ),
        split_bindings=split_bindings,
    )


def _parse_selector(value: object, *, label: str) -> OcrSelectorPolicyV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "algorithm",
                "ground_truth_content_used_for_selection",
                "maximum_cases",
                "rank_fields",
                "seed_sha256",
                "selector_id",
                "tie_breaker",
            }
        ),
        label=label,
    )
    return OcrSelectorPolicyV1(
        selector_id=_expect_identifier(payload["selector_id"], label=f"{label}.selector_id"),
        algorithm=_expect_identifier(payload["algorithm"], label=f"{label}.algorithm"),
        seed_sha256=_expect_sha256(payload["seed_sha256"], label=f"{label}.seed_sha256"),
        rank_fields=_expect_string_tuple(
            payload["rank_fields"], label=f"{label}.rank_fields", identifiers=True
        ),
        tie_breaker=_expect_identifier(payload["tie_breaker"], label=f"{label}.tie_breaker"),
        maximum_cases=_expect_int(
            payload["maximum_cases"],
            label=f"{label}.maximum_cases",
            minimum=1,
            maximum=_MAX_CASES,
        ),
        ground_truth_content_used_for_selection=_expect_bool(
            payload["ground_truth_content_used_for_selection"],
            label=f"{label}.ground_truth_content_used_for_selection",
        ),
    )


def _parse_adapter(value: object, *, label: str) -> OcrExternalAdapterDecisionV1:
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "adapter_id",
                "dataset_id",
                "dependency_policy",
                "execution_plane",
                "format",
                "implementation_status",
                "repository_dependency_change_allowed",
                "required_output_fields",
                "runtime_dependency",
                "runtime_profile_id",
                "runtime_profile_sha256",
                "source_truth_mutation_allowed",
                "worker_source_sha256",
            }
        ),
        label=label,
    )
    return OcrExternalAdapterDecisionV1(
        adapter_id=_expect_identifier(payload["adapter_id"], label=f"{label}.adapter_id"),
        dataset_id=_expect_identifier(payload["dataset_id"], label=f"{label}.dataset_id"),
        format=_expect_identifier(payload["format"], label=f"{label}.format"),
        execution_plane=_expect_identifier(
            payload["execution_plane"], label=f"{label}.execution_plane"
        ),
        runtime_dependency=_expect_identifier(
            payload["runtime_dependency"], label=f"{label}.runtime_dependency"
        ),
        dependency_policy=_expect_identifier(
            payload["dependency_policy"], label=f"{label}.dependency_policy"
        ),
        implementation_status=_expect_identifier(
            payload["implementation_status"], label=f"{label}.implementation_status"
        ),
        runtime_profile_id=_expect_identifier(
            payload["runtime_profile_id"], label=f"{label}.runtime_profile_id"
        ),
        runtime_profile_sha256=_expect_sha256(
            payload["runtime_profile_sha256"], label=f"{label}.runtime_profile_sha256"
        ),
        worker_source_sha256=_expect_sha256(
            payload["worker_source_sha256"], label=f"{label}.worker_source_sha256"
        ),
        repository_dependency_change_allowed=_expect_bool(
            payload["repository_dependency_change_allowed"],
            label=f"{label}.repository_dependency_change_allowed",
        ),
        source_truth_mutation_allowed=_expect_bool(
            payload["source_truth_mutation_allowed"],
            label=f"{label}.source_truth_mutation_allowed",
        ),
        required_output_fields=_expect_string_tuple(
            payload["required_output_fields"],
            label=f"{label}.required_output_fields",
            identifiers=True,
        ),
    )


def _parse_coverage(value: object) -> OcrCoverageV1:
    payload = _expect_object(value, label="coverage")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "covered_release_candidate_slices",
                "required_slices",
                "uncovered_release_slices",
            }
        ),
        label="coverage",
    )
    return OcrCoverageV1(
        required_slices=_expect_string_tuple(
            payload["required_slices"], label="coverage.required_slices", identifiers=True
        ),
        covered_release_candidate_slices=_expect_string_tuple(
            payload["covered_release_candidate_slices"],
            label="coverage.covered_release_candidate_slices",
            identifiers=True,
        ),
        uncovered_release_slices=_expect_string_tuple(
            payload["uncovered_release_slices"],
            label="coverage.uncovered_release_slices",
            identifiers=True,
        ),
    )


def _parse_supplemental_authority(
    value: object, *, index: int
) -> OcrSupplementalAuthorityBindingV2:
    label = f"supplemental_authorities[{index}]"
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "dataset_id",
                "evidence_contract_id",
                "authority_path",
                "authority_file_sha256",
                "authority_semantic_sha256",
                "authorized_slices",
            }
        ),
        label=label,
    )
    return OcrSupplementalAuthorityBindingV2(
        dataset_id=_expect_identifier(payload["dataset_id"], label=f"{label}.dataset_id"),
        evidence_contract_id=_expect_identifier(
            payload["evidence_contract_id"], label=f"{label}.evidence_contract_id"
        ),
        authority_path=_expect_string(payload["authority_path"], label=f"{label}.authority_path"),
        authority_file_sha256=_expect_sha256(
            payload["authority_file_sha256"], label=f"{label}.authority_file_sha256"
        ),
        authority_semantic_sha256=_expect_sha256(
            payload["authority_semantic_sha256"],
            label=f"{label}.authority_semantic_sha256",
        ),
        authorized_slices=_expect_string_tuple(
            payload["authorized_slices"],
            label=f"{label}.authorized_slices",
            identifiers=True,
        ),
    )


def _validate_closed_policy(registry: OcrCorpusAuthorityRegistryV1) -> None:
    if registry.schema_version != P6_Q01_DATA01_SCHEMA_VERSION:
        raise OcrCorpusAuthorityValidationError("OCR corpus authority schema drifted")
    if registry.gate_id != P6_Q01_DATA01_GATE_ID or registry.revision != "7":
        raise OcrCorpusAuthorityValidationError("OCR corpus authority gate identity drifted")
    if registry.authority_status != P6_Q01_DATA01_AUTHORITY_STATUS:
        raise OcrCorpusAuthorityValidationError("OCR corpus authority status is not fail-closed")
    if frozenset(registry.nonclaims) != _EXPECTED_NONCLAIMS:
        raise OcrCorpusAuthorityValidationError("OCR corpus authority nonclaims drifted")
    if len(registry.corpora) != len(_EXPECTED_DATASET_IDS):
        raise OcrCorpusAuthorityValidationError("OCR corpus authority corpus count drifted")
    corpus_ids = tuple(item.dataset_id for item in registry.corpora)
    if frozenset(corpus_ids) != _EXPECTED_DATASET_IDS or len(set(corpus_ids)) != len(corpus_ids):
        raise OcrCorpusAuthorityValidationError("OCR corpus authority corpus ids drifted")

    data01_payload, data01_raw = _read_json_object(
        DATA01_DEFAULT_REGISTRY_PATH, label="DATA01 registry"
    )
    del data01_payload
    if hashlib.sha256(data01_raw).hexdigest() != registry.data01_registry_sha256:
        raise OcrCorpusAuthorityValidationError("bound DATA01 registry bytes drifted")
    data01_registry = load_data01_registry()
    for corpus in registry.corpora:
        corpus.data01_binding.validate_against(data01_registry.by_id(corpus.dataset_id))

    expected_supplemental = (
        (
            "ocr-d-gt-vd-sbb",
            "ocrd_scan_authority_v1",
            "benchmarks/registry/kernel_p_phase6_ocr_slice_authority_reconciliation.json",
            P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256,
            "76c2783a2876f63bdc41a4f41c2192a894614511d7473c7fa8ea82020581addc",
            ("scan",),
        ),
        (
            "puredocbench-v1.0",
            "puredocbench_slice_authority_receipt_v1",
            "benchmarks/registry/kernel_p_phase6_puredocbench_slice_authority_receipt.json",
            "07564f3dbd1a36849fcedc5cbd58986ec59efc4c9626e7332b96b3180abab385",
            "6ba64bbc4be2f47457907d2d36c04646f5870769f2c21e15a8b867bbc9cb6532",
            ("clean", "degraded"),
        ),
    )
    actual_supplemental = tuple(
        (
            binding.dataset_id,
            binding.evidence_contract_id,
            binding.authority_path,
            binding.authority_file_sha256,
            binding.authority_semantic_sha256,
            binding.authorized_slices,
        )
        for binding in registry.supplemental_authorities
    )
    if actual_supplemental != expected_supplemental:
        raise OcrCorpusAuthorityValidationError("supplemental OCR authority bindings drifted")
    reconciliation = load_ocr_slice_authority_reconciliation_v1()
    decision = _expect_object(reconciliation["decision"], label="reconciliation.decision")
    scan = _expect_object(reconciliation["scan_authority"], label="reconciliation.scan_authority")
    puredoc = _expect_object(
        reconciliation["puredocbench_authority"],
        label="reconciliation.puredocbench_authority",
    )
    if (
        scan.get("dataset_id") != registry.supplemental_authorities[0].dataset_id
        or puredoc.get("dataset_id") != "puredocbench-v1.0"
        or puredoc.get("supported_dataset_slices") != ["clean", "degraded"]
        or puredoc.get("authority_receipt_sha256")
        != registry.supplemental_authorities[1].authority_semantic_sha256
        or decision.get("authorized_slices") != list(_EXPECTED_COVERED_SLICES)
        or P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH.name
        != PurePosixPath(registry.supplemental_authorities[0].authority_path).name
    ):
        raise OcrCorpusAuthorityValidationError("supplemental OCR authority content drifted")

    resolved_coverage = frozenset(
        slice_id
        for dataset_id in (
            "cord-v2",
            *(item.dataset_id for item in registry.supplemental_authorities),
        )
        for slice_id in registry.authorized_slices_for_dataset(dataset_id)
    )
    if resolved_coverage != frozenset(_EXPECTED_COVERED_SLICES):
        raise OcrCorpusAuthorityValidationError("OCR authority resolver coverage drifted")

    expected_classes: Mapping[str, OcrAuthorityClass] = {
        "cord-v2": "bounded_release_authority_candidate",
        "omnidocbench": "restricted_research_reference_only",
        "doclaynet": "metric_domain_excluded",
        "pubtables1m": "metric_domain_excluded",
    }
    for corpus in registry.corpora:
        if corpus.authority_class != expected_classes[corpus.dataset_id]:
            raise OcrCorpusAuthorityValidationError(
                f"OCR authority class drifted for {corpus.dataset_id}"
            )
        if corpus.dataset_id != "cord-v2" and (
            corpus.split_bindings or corpus.intended_metric_families or corpus.allowed_claim_scopes
        ):
            raise OcrCorpusAuthorityValidationError(
                f"{corpus.dataset_id} cannot carry OCR release-authority policy"
            )

    cord = registry.corpus("cord-v2")
    expected_split_policy = (
        ("train", "calibration", "development_visible"),
        ("validation", "candidate", "evaluation_visible"),
        ("test", "holdout", "sealed_release_only"),
    )
    actual_split_policy = tuple(
        (
            binding.source_split,
            binding.evaluation_role,
            binding.ground_truth_access,
        )
        for binding in cord.split_bindings
    )
    if actual_split_policy != expected_split_policy:
        raise OcrCorpusAuthorityValidationError("CORD split isolation policy drifted")
    if any(
        binding.selector_id != P6_Q01_DATA01_CORD_SELECTOR_ID for binding in cord.split_bindings
    ):
        raise OcrCorpusAuthorityValidationError("CORD split selector binding drifted")
    if (
        cord.intended_metric_families != _EXPECTED_CORD_METRIC_FAMILIES
        or cord.allowed_claim_scopes != _EXPECTED_CORD_CLAIM_SCOPES
    ):
        raise OcrCorpusAuthorityValidationError("CORD metric or claim scope drifted")
    if len({item.source_split for item in cord.split_bindings}) != len(cord.split_bindings):
        raise OcrCorpusAuthorityValidationError("CORD source splits overlap")
    if len({item.evaluation_role for item in cord.split_bindings}) != len(cord.split_bindings):
        raise OcrCorpusAuthorityValidationError("CORD evaluation roles overlap")

    if len(registry.selectors) != 1:
        raise OcrCorpusAuthorityValidationError("OCR selector inventory drifted")
    selector = registry.selector(P6_Q01_DATA01_CORD_SELECTOR_ID)
    if (
        selector.algorithm != "sha256_rank_v1"
        or selector.rank_fields
        != (
            "dataset_id",
            "revision_or_release",
            "source_split",
            "source_case_ref",
            "input_sha256",
        )
        or selector.tie_breaker != "source_case_ref_utf8"
        or selector.seed_sha256 != P6_Q01_DATA01_CORD_SELECTOR_SEED_SHA256
        or selector.maximum_cases != _MAX_CASES
        or selector.ground_truth_content_used_for_selection
    ):
        raise OcrCorpusAuthorityValidationError("OCR selector policy drifted")

    if len(registry.external_adapter_decisions) != 1:
        raise OcrCorpusAuthorityValidationError("OCR external adapter inventory drifted")
    adapter = registry.external_adapter_decisions[0]
    if (
        adapter.adapter_id != P6_Q01_DATA01_CORD_ADAPTER_ID
        or adapter.dataset_id != "cord-v2"
        or adapter.format != "parquet"
        or adapter.execution_plane != "external_benchmark_runtime"
        or adapter.runtime_dependency != "pyarrow"
        or adapter.dependency_policy != "separate_locked_external_runtime_profile_required"
        or adapter.implementation_status != "implemented_external_profile_bound"
        or adapter.runtime_profile_id != "p6-q01-cord-v2-pyarrow25-py312-v3"
        or adapter.runtime_profile_sha256
        != "44ed9499337b8e8f23e7f71c34abe16c1b14cc56e3ca1c10430f2acf433cabcc"
        or adapter.worker_source_sha256
        != "7fa3585f1b7defeddab90561388a667fbab3af2e22b5e68699fa8c1452bfec0c"
        or adapter.repository_dependency_change_allowed
        or adapter.source_truth_mutation_allowed
        or adapter.required_output_fields
        != (
            "dataset_id",
            "revision_or_release",
            "source_split",
            "source_case_ref",
            "input_sha256",
            "ground_truth_sha256",
            "slice_ids",
        )
    ):
        raise OcrCorpusAuthorityValidationError("CORD external Parquet adapter decision drifted")

    coverage = registry.coverage
    if coverage.required_slices != _EXPECTED_REQUIRED_SLICES:
        raise OcrCorpusAuthorityValidationError("OCR required slice policy drifted")
    if coverage.covered_release_candidate_slices != _EXPECTED_COVERED_SLICES:
        raise OcrCorpusAuthorityValidationError("OCR covered slice policy drifted")
    if coverage.uncovered_release_slices != _EXPECTED_UNCOVERED_SLICES:
        raise OcrCorpusAuthorityValidationError("OCR uncovered slice policy drifted")
    covered = frozenset(coverage.covered_release_candidate_slices)
    uncovered = frozenset(coverage.uncovered_release_slices)
    if covered & uncovered or covered | uncovered != frozenset(coverage.required_slices):
        raise OcrCorpusAuthorityValidationError("OCR slice coverage partition is invalid")
    if not uncovered:
        raise OcrCorpusAuthorityValidationError("OCR release coverage cannot be marked complete")


def load_ocr_corpus_authority_registry_v1(
    path: Path = P6_Q01_DATA01_REGISTRY_PATH,
) -> OcrCorpusAuthorityRegistryV1:
    payload, _ = _read_json_object(path, label="P6-Q01 DATA01 registry")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "authority_status",
                "corpora",
                "coverage",
                "data01_registry_sha256",
                "external_adapter_decisions",
                "gate_id",
                "nonclaims",
                "revision",
                "schema_version",
                "selectors",
                "supplemental_authorities",
            }
        ),
        label="P6-Q01 DATA01 registry",
    )
    registry = OcrCorpusAuthorityRegistryV1(
        schema_version=_expect_identifier(
            payload["schema_version"], label="registry.schema_version"
        ),
        gate_id=_expect_string(payload["gate_id"], label="registry.gate_id"),
        revision=_expect_string(payload["revision"], label="registry.revision"),
        data01_registry_sha256=_expect_sha256(
            payload["data01_registry_sha256"], label="registry.data01_registry_sha256"
        ),
        authority_status=_expect_identifier(
            payload["authority_status"], label="registry.authority_status"
        ),
        corpora=tuple(
            _parse_corpus(item, label=f"registry.corpora[{index}]")
            for index, item in enumerate(_expect_list(payload["corpora"], label="registry.corpora"))
        ),
        selectors=tuple(
            _parse_selector(item, label=f"registry.selectors[{index}]")
            for index, item in enumerate(
                _expect_list(payload["selectors"], label="registry.selectors")
            )
        ),
        external_adapter_decisions=tuple(
            _parse_adapter(item, label=f"registry.external_adapter_decisions[{index}]")
            for index, item in enumerate(
                _expect_list(
                    payload["external_adapter_decisions"],
                    label="registry.external_adapter_decisions",
                )
            )
        ),
        supplemental_authorities=tuple(
            _parse_supplemental_authority(item, index=index)
            for index, item in enumerate(
                _expect_list(payload["supplemental_authorities"], label="supplemental_authorities")
            )
        ),
        coverage=_parse_coverage(payload["coverage"]),
        nonclaims=_expect_string_tuple(
            payload["nonclaims"], label="registry.nonclaims", identifiers=True
        ),
    )
    _validate_closed_policy(registry)
    return registry


def load_ocr_dataset_authority_binding_v2(
    dataset_id: str,
) -> OcrCorpusPolicyV1 | OcrSupplementalAuthorityBindingV2:
    """Resolve one release-candidate dataset through the canonical authority registry."""
    return load_ocr_corpus_authority_registry_v1().authority_dataset(dataset_id)


def _load_checked_in_authority_v1(
    supplied: OcrCorpusAuthorityRegistryV1 | None = None,
) -> tuple[OcrCorpusAuthorityRegistryV1, str]:
    _, raw_before = _read_json_object(
        P6_Q01_DATA01_REGISTRY_PATH,
        label="checked-in P6-Q01 DATA01 registry",
    )
    checked_in = load_ocr_corpus_authority_registry_v1()
    _, raw_after = _read_json_object(
        P6_Q01_DATA01_REGISTRY_PATH,
        label="checked-in P6-Q01 DATA01 registry",
    )
    if raw_before != raw_after:
        raise OcrCorpusAuthorityValidationError(
            "checked-in P6-Q01 DATA01 registry changed while read"
        )
    if supplied is not None:
        _validate_closed_policy(supplied)
        if supplied != checked_in:
            raise OcrCorpusAuthorityValidationError(
                "supplied OCR authority must equal the checked-in closed policy"
            )
    return checked_in, hashlib.sha256(raw_before).hexdigest()


def _selector_rank(
    candidate: OcrCaseCandidateV1,
    *,
    selector: OcrSelectorPolicyV1,
) -> str:
    payload = "\0".join(
        (
            selector.seed_sha256,
            candidate.dataset_id,
            candidate.revision_or_release,
            candidate.source_split,
            candidate.source_case_ref,
            candidate.input_sha256,
        )
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def _canonical_json_sha256(value: object) -> str:
    encoded = (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


def _selector_policy_payload(selector: OcrSelectorPolicyV1) -> dict[str, object]:
    return {
        "algorithm": selector.algorithm,
        "ground_truth_content_used_for_selection": (
            selector.ground_truth_content_used_for_selection
        ),
        "maximum_cases": selector.maximum_cases,
        "rank_fields": list(selector.rank_fields),
        "seed_sha256": selector.seed_sha256,
        "selector_id": selector.selector_id,
        "tie_breaker": selector.tie_breaker,
    }


def _validate_selected_case_against_authority(
    selected: OcrSelectedCaseV1,
    *,
    authority: OcrCorpusAuthorityRegistryV1,
    selector: OcrSelectorPolicyV1,
) -> None:
    corpus = authority.corpus(selected.dataset_id)
    if corpus.authority_class != "bounded_release_authority_candidate":
        raise OcrCorpusAuthorityValidationError(
            "selected case corpus is not an OCR release-authority candidate"
        )
    binding = corpus.split_for_role(selected.evaluation_role)
    if (
        selected.revision_or_release != corpus.data01_binding.revision_or_release
        or selected.source_split != binding.source_split
        or binding.selector_id != selector.selector_id
    ):
        raise OcrCorpusAuthorityValidationError(
            "selected case identity does not match the checked-in corpus policy"
        )
    selected_slices = frozenset(selected.slice_ids)
    if "receipt" not in selected_slices or not selected_slices <= _EXPECTED_CORD_SELECTION_SLICES:
        raise OcrCorpusAuthorityValidationError(
            "selected case slices exceed the bounded CORD OCR authority"
        )
    candidate = OcrCaseCandidateV1(
        dataset_id=selected.dataset_id,
        revision_or_release=selected.revision_or_release,
        source_split=selected.source_split,
        source_case_ref=selected.source_case_ref,
        input_sha256=selected.input_sha256,
        ground_truth_sha256=selected.ground_truth_sha256,
        slice_ids=selected.slice_ids,
    )
    expected_rank = _selector_rank(candidate, selector=selector)
    expected_case_id = f"{selected.dataset_id}-{expected_rank[:24]}"
    if selected.selector_rank_sha256 != expected_rank or selected.case_id != expected_case_id:
        raise OcrCorpusAuthorityValidationError(
            "selected case id or selector rank does not match the frozen selector"
        )


def select_ocr_cases_v1(
    candidates: Sequence[OcrCaseCandidateV1],
    *,
    dataset_id: str,
    evaluation_role: OcrEvaluationRole,
    purpose: OcrSelectionPurpose,
    limit: int,
    registry: OcrCorpusAuthorityRegistryV1 | None = None,
) -> tuple[OcrSelectedCaseV1, ...]:
    authority, _ = _load_checked_in_authority_v1(registry)
    corpus = authority.corpus(dataset_id)
    if corpus.authority_class != "bounded_release_authority_candidate":
        raise OcrCorpusAuthorityValidationError(
            f"{dataset_id} is not an OCR release-authority candidate"
        )
    binding = corpus.split_for_role(evaluation_role)
    if evaluation_role == "holdout" and purpose != "release_evaluation":
        raise OcrCorpusAuthorityValidationError(
            "holdout selection is restricted to release_evaluation"
        )
    if evaluation_role != "holdout" and purpose != "development":
        raise OcrCorpusAuthorityValidationError(
            "calibration and candidate selection require development purpose"
        )
    selector = authority.selector(binding.selector_id)
    selected_limit = _expect_int(
        limit,
        label="selector.limit",
        minimum=1,
        maximum=selector.maximum_cases,
    )
    candidate_snapshot = _snapshot_candidate_cases_v1(
        candidates,
        maximum=selector.maximum_cases,
    )

    ranked: list[tuple[str, OcrCaseCandidateV1]] = []
    source_refs: set[str] = set()
    for candidate in candidate_snapshot:
        if (
            candidate.dataset_id != corpus.dataset_id
            or candidate.revision_or_release != corpus.data01_binding.revision_or_release
            or candidate.source_split != binding.source_split
        ):
            raise OcrCorpusAuthorityValidationError(
                "candidate identity does not match the selected corpus split"
            )
        if candidate.source_case_ref in source_refs:
            raise OcrCorpusAuthorityValidationError("duplicate source_case_ref")
        candidate_slices = frozenset(candidate.slice_ids)
        if (
            "receipt" not in candidate_slices
            or not candidate_slices <= _EXPECTED_CORD_SELECTION_SLICES
        ):
            raise OcrCorpusAuthorityValidationError(
                "candidate slices exceed the bounded CORD OCR authority"
            )
        source_refs.add(candidate.source_case_ref)
        ranked.append((_selector_rank(candidate, selector=selector), candidate))
    ranked.sort(key=lambda item: (item[0], item[1].source_case_ref))

    selected: list[OcrSelectedCaseV1] = []
    for rank_sha256, candidate in ranked[:selected_limit]:
        case_id = f"{candidate.dataset_id}-{rank_sha256[:24]}"
        selected.append(
            OcrSelectedCaseV1(
                case_id=case_id,
                dataset_id=candidate.dataset_id,
                revision_or_release=candidate.revision_or_release,
                source_split=candidate.source_split,
                source_case_ref=candidate.source_case_ref,
                evaluation_role=evaluation_role,
                input_sha256=candidate.input_sha256,
                ground_truth_sha256=candidate.ground_truth_sha256,
                slice_ids=candidate.slice_ids,
                selector_rank_sha256=rank_sha256,
            )
        )
    return tuple(selected)


def build_ocr_selection_manifest_v1(
    selected: Sequence[OcrSelectedCaseV1],
    *,
    selector_id: str,
) -> dict[str, object]:
    if selector_id != P6_Q01_DATA01_CORD_SELECTOR_ID:
        raise OcrCorpusAuthorityValidationError("selection manifest selector is not authorized")
    authority, authority_registry_sha256 = _load_checked_in_authority_v1()
    selector = authority.selector(selector_id)
    selected_snapshot = _snapshot_selected_cases_v1(selected)
    for item in selected_snapshot:
        _validate_selected_case_against_authority(
            item,
            authority=authority,
            selector=selector,
        )
    roles = {item.evaluation_role for item in selected_snapshot}
    datasets = {item.dataset_id for item in selected_snapshot}
    splits = {item.source_split for item in selected_snapshot}
    if len(roles) != 1 or len(datasets) != 1 or len(splits) != 1:
        raise OcrCorpusAuthorityValidationError(
            "selection manifest cannot mix datasets, splits, or evaluation roles"
        )
    expected_order = sorted(
        selected_snapshot,
        key=lambda item: (item.selector_rank_sha256, item.source_case_ref),
    )
    if list(selected_snapshot) != expected_order:
        raise OcrCorpusAuthorityValidationError(
            "selection manifest cases are not in selector order"
        )
    case_ids = [item.case_id for item in selected_snapshot]
    source_refs = [item.source_case_ref for item in selected_snapshot]
    if len(set(case_ids)) != len(case_ids) or len(set(source_refs)) != len(source_refs):
        raise OcrCorpusAuthorityValidationError("selection manifest contains duplicate cases")
    cases = [_selected_case_payload_v1(item) for item in selected_snapshot]
    case_set_sha256 = _canonical_json_sha256(cases)
    corpus = authority.corpus(next(iter(datasets)))
    manifest: dict[str, object] = {
        "authority_gate_id": authority.gate_id,
        "authority_registry_sha256": authority_registry_sha256,
        "case_count": len(cases),
        "case_set_sha256": case_set_sha256,
        "cases": cases,
        "corpus_file_manifest_sha256": corpus.data01_binding.file_manifest_sha256,
        "corpus_revision_or_release": corpus.data01_binding.revision_or_release,
        "data01_registry_sha256": authority.data01_registry_sha256,
        "dataset_id": next(iter(datasets)),
        "evaluation_role": next(iter(roles)),
        "schema_version": P6_Q01_DATA01_SELECTION_SCHEMA_VERSION,
        "selector_id": selector_id,
        "selector_policy_sha256": _canonical_json_sha256(_selector_policy_payload(selector)),
        "source_split": next(iter(splits)),
    }
    manifest["selection_manifest_sha256"] = _canonical_json_sha256(manifest)
    return manifest


def _parse_selected_case_payload(value: object, *, index: int) -> OcrSelectedCaseV1:
    label = f"selection_manifest.cases[{index}]"
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "case_id",
                "dataset_id",
                "evaluation_role",
                "ground_truth_sha256",
                "input_sha256",
                "revision_or_release",
                "selector_rank_sha256",
                "slice_ids",
                "source_case_ref",
                "source_split",
            }
        ),
        label=label,
    )
    return OcrSelectedCaseV1(
        case_id=_expect_identifier(payload["case_id"], label=f"{label}.case_id"),
        dataset_id=_expect_identifier(payload["dataset_id"], label=f"{label}.dataset_id"),
        revision_or_release=_expect_string(
            payload["revision_or_release"],
            label=f"{label}.revision_or_release",
        ),
        source_split=_expect_identifier(
            payload["source_split"],
            label=f"{label}.source_split",
        ),
        source_case_ref=_expect_string(
            payload["source_case_ref"],
            label=f"{label}.source_case_ref",
        ),
        evaluation_role=_expect_evaluation_role(
            payload["evaluation_role"],
            label=f"{label}.evaluation_role",
        ),
        input_sha256=_expect_sha256(
            payload["input_sha256"],
            label=f"{label}.input_sha256",
        ),
        ground_truth_sha256=_expect_sha256(
            payload["ground_truth_sha256"],
            label=f"{label}.ground_truth_sha256",
        ),
        slice_ids=_expect_string_tuple(
            payload["slice_ids"],
            label=f"{label}.slice_ids",
            identifiers=True,
        ),
        selector_rank_sha256=_expect_sha256(
            payload["selector_rank_sha256"],
            label=f"{label}.selector_rank_sha256",
        ),
    )


def validate_ocr_selection_manifest_payload_v1(
    value: object,
) -> dict[str, object]:
    payload = _expect_object(value, label="selection_manifest")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "authority_gate_id",
                "authority_registry_sha256",
                "case_count",
                "case_set_sha256",
                "cases",
                "corpus_file_manifest_sha256",
                "corpus_revision_or_release",
                "data01_registry_sha256",
                "dataset_id",
                "evaluation_role",
                "schema_version",
                "selection_manifest_sha256",
                "selector_id",
                "selector_policy_sha256",
                "source_split",
            }
        ),
        label="selection_manifest",
    )
    if (
        _expect_identifier(payload["schema_version"], label="selection_manifest.schema_version")
        != P6_Q01_DATA01_SELECTION_SCHEMA_VERSION
    ):
        raise OcrCorpusAuthorityValidationError("selection manifest schema drifted")
    if (
        _expect_string(payload["authority_gate_id"], label="selection_manifest.authority_gate_id")
        != P6_Q01_DATA01_GATE_ID
    ):
        raise OcrCorpusAuthorityValidationError("selection manifest authority gate drifted")
    _expect_sha256(
        payload["authority_registry_sha256"],
        label="selection_manifest.authority_registry_sha256",
    )
    _expect_sha256(
        payload["data01_registry_sha256"],
        label="selection_manifest.data01_registry_sha256",
    )
    _expect_sha256(
        payload["corpus_file_manifest_sha256"],
        label="selection_manifest.corpus_file_manifest_sha256",
    )
    _expect_string(
        payload["corpus_revision_or_release"],
        label="selection_manifest.corpus_revision_or_release",
    )
    _expect_identifier(payload["dataset_id"], label="selection_manifest.dataset_id")
    _expect_evaluation_role(
        payload["evaluation_role"],
        label="selection_manifest.evaluation_role",
    )
    _expect_identifier(payload["source_split"], label="selection_manifest.source_split")
    _expect_sha256(
        payload["case_set_sha256"],
        label="selection_manifest.case_set_sha256",
    )
    _expect_sha256(
        payload["selector_policy_sha256"],
        label="selection_manifest.selector_policy_sha256",
    )
    _expect_sha256(
        payload["selection_manifest_sha256"],
        label="selection_manifest.selection_manifest_sha256",
    )
    selector_id = _expect_identifier(
        payload["selector_id"],
        label="selection_manifest.selector_id",
    )
    cases_payload = _expect_case_list(payload["cases"], label="selection_manifest.cases")
    case_count = _expect_int(
        payload["case_count"],
        label="selection_manifest.case_count",
        minimum=1,
        maximum=_MAX_CASES,
    )
    if case_count != len(cases_payload):
        raise OcrCorpusAuthorityValidationError("selection manifest case count drifted")
    selected = tuple(
        _parse_selected_case_payload(item, index=index) for index, item in enumerate(cases_payload)
    )
    expected = build_ocr_selection_manifest_v1(selected, selector_id=selector_id)
    legacy_expected = dict(expected)
    legacy_expected["authority_registry_sha256"] = (
        P6_Q01_DATA01_LEGACY_REVISION4_AUTHORITY_REGISTRY_SHA256
    )
    legacy_expected_without_seal = dict(legacy_expected)
    del legacy_expected_without_seal["selection_manifest_sha256"]
    legacy_expected["selection_manifest_sha256"] = _canonical_json_sha256(
        legacy_expected_without_seal
    )
    if payload != expected and payload != legacy_expected:
        raise OcrCorpusAuthorityValidationError(
            "selection manifest does not match checked-in authority or content"
        )
    return dict(payload)


__all__ = [
    "P6_Q01_DATA01_AUTHORITY_STATUS",
    "P6_Q01_DATA01_CORD_ADAPTER_ID",
    "P6_Q01_DATA01_CORD_SELECTOR_ID",
    "P6_Q01_DATA01_GATE_ID",
    "P6_Q01_DATA01_LEGACY_REVISION4_AUTHORITY_REGISTRY_SHA256",
    "P6_Q01_DATA01_REGISTRY_PATH",
    "P6_Q01_DATA01_SELECTION_SCHEMA_VERSION",
    "OcrCaseCandidateV1",
    "OcrCorpusPolicyV1",
    "OcrCorpusAuthorityRegistryV1",
    "OcrCorpusAuthorityValidationError",
    "OcrSupplementalAuthorityBindingV2",
    "OcrSelectedCaseV1",
    "build_ocr_selection_manifest_v1",
    "load_ocr_corpus_authority_registry_v1",
    "load_ocr_dataset_authority_binding_v2",
    "select_ocr_cases_v1",
    "validate_ocr_selection_manifest_payload_v1",
]
