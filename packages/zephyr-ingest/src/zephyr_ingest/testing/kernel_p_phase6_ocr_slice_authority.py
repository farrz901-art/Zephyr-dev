from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, cast

from zephyr_ingest.testing.kernel_p_phase6_cord_v2_parquet_adapter import (
    CordV2ParquetAdapterValidationError,
    validate_cord_v2_parquet_adapter_manifest_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    P6_Q01_DATA01_LEGACY_REVISION4_AUTHORITY_REGISTRY_SHA256,
    P6_Q01_DATA01_REGISTRY_PATH,
    OcrCorpusAuthorityValidationError,
    OcrCorpusPolicyV1,
    OcrSupplementalAuthorityBindingV2,
    load_ocr_corpus_authority_registry_v1,
    load_ocr_dataset_authority_binding_v2,
    validate_ocr_selection_manifest_payload_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority_reconciliation import (
    P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256,
    load_ocr_slice_authority_reconciliation_v1,
)

OcrSliceAxis = Literal[
    "acquisition_quality",
    "acquisition_mode",
    "document_domain",
    "language",
    "content_risk",
]
OcrSliceCoverageStatus = Literal[
    "authorized_bounded_candidate",
    "blocked_pending_authority_data",
]

P6_Q01_SLICE01_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION01"
P6_Q01_SLICE_REGISTRY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION02-HF01"
)
P6_Q01_SLICE01_SCHEMA_VERSION: Final[str] = "kernel_p_phase6_ocr_slice_authority_registry_v7"
P6_Q01_SLICE01_LABEL_MANIFEST_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_ocr_slice_label_manifest_v1"
)
P6_Q01_SLICE01_EVIDENCE_RECORD_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_ocr_slice_private_evidence_v1"
)
P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_ocr_slice_role_count_manifest_v1"
)
P6_Q01_SLICE01_AUTHORITY_STATUS: Final[str] = "contract_defined_coverage_incomplete"
P6_Q01_SLICE01_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_Q01_SLICE01_REGISTRY_PATH: Final[Path] = (
    P6_Q01_SLICE01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ocr_slice_authority.json"
)
P6_Q01_SLICE01_CASE_MEMBERSHIP_SCHEMA_VERSION: Final[str] = (
    "kernel_p_phase6_ocr_slice_case_membership_authority_v1"
)
_LEGACY_CASE_MEMBERSHIP_AUTHORITY_GATE_ID: Final[str] = (
    "Kernel-P-Phase6-P6-Q01-SLICE01-CONTRACT01-HF03"
)
P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH: Final[Path] = (
    P6_Q01_SLICE01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ocr_slice_case_membership.json"
)

_HISTORICAL_NEWSPAPERS_DATASET_ID: Final[str] = "historical-newspapers-ground-truth-v1"
_HISTORICAL_NEWSPAPERS_ROLE_DECISION_SHA256: Final[str] = (
    "4491b5dccfe848f51525ea201bae5c5bdeb5da4dfe2cc65854e387062eac3e5b"
)

_MAX_REGISTRY_BYTES: Final[int] = 256_000
_MAX_SOURCE_EVIDENCE_BYTES: Final[int] = 1_000_000
_MAX_ITEMS: Final[int] = 128
_MAX_CASES: Final[int] = 100_000
_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9][a-z0-9._:-]{0,127}")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{64}")
_REQUIRED_SLICES: Final[tuple[str, ...]] = (
    "clean",
    "degraded",
    "scan",
    "receipt",
    "chinese",
    "english",
    "numeric_dense",
    "mixed_language",
)
_AUTHORIZED_SLICES: Final[tuple[str, ...]] = ("clean", "degraded", "scan", "receipt")
_BLOCKED_SLICES: Final[tuple[str, ...]] = (
    "chinese",
    "english",
    "numeric_dense",
    "mixed_language",
)
_REQUIRED_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate", "holdout")
_EXPECTED_NONCLAIMS: Final[tuple[str, ...]] = (
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_quality_not_claimed",
    "ocr_provider_promotion_not_claimed",
    "thresholds_frozen_not_claimed",
    "holdout_evaluated_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)
_LABEL_MANIFEST_FIELDS: Final[tuple[str, ...]] = (
    "schema_version",
    "authority_gate_id",
    "slice_authority_registry_sha256",
    "corpus_authority_registry_sha256",
    "slice_policy_sha256",
    "selection_manifest_sha256",
    "selection_case_set_sha256",
    "dataset_id",
    "revision_or_release",
    "evaluation_role",
    "source_split",
    "case_count",
    "cases",
    "case_set_sha256",
    "label_manifest_sha256",
)
_LABEL_CASE_FIELDS: Final[tuple[str, ...]] = (
    "case_id",
    "source_case_ref",
    "input_sha256",
    "ground_truth_sha256",
    "slice_labels",
)
_LABEL_EVIDENCE_FIELDS: Final[tuple[str, ...]] = (
    "slice_id",
    "evidence_kind",
    "evidence_ref_sha256",
    "classifier_policy_id",
)
_PRIVATE_EVIDENCE_RECORD_FIELDS: Final[tuple[str, ...]] = (
    "schema_version",
    "authority_gate_id",
    "case_id",
    "dataset_id",
    "revision_or_release",
    "evaluation_role",
    "source_split",
    "source_case_ref",
    "input_sha256",
    "ground_truth_sha256",
    "slice_id",
    "evidence_kind",
    "classifier_policy_id",
    "evidence_source_kind",
    "evidence_source_sha256",
)
_ROLE_COUNT_FIELDS: Final[tuple[str, ...]] = (
    "slice_id",
    "dataset_id",
    "evaluation_role",
    "case_count",
    "slice_authority_registry_sha256",
    "corpus_authority_registry_sha256",
    "slice_policy_sha256",
    "selection_manifest_sha256",
    "label_manifest_sha256",
)
_ROLE_COUNT_MANIFEST_FIELDS: Final[tuple[str, ...]] = (
    "schema_version",
    "authority_gate_id",
    "slice_authority_registry_sha256",
    "corpus_authority_registry_sha256",
    "slice_policy_sha256",
    "selection_manifest_sha256",
    "label_manifest_sha256",
    "dataset_id",
    "evaluation_role",
    "counts",
    "count_set_sha256",
    "role_count_manifest_sha256",
)
_MUTUALLY_EXCLUSIVE_SLICE_SETS: Final[tuple[tuple[str, ...], ...]] = (
    ("clean", "degraded"),
    ("chinese", "english", "mixed_language"),
)
_PUBLIC_FORBIDDEN_FIELDS: Final[tuple[str, ...]] = (
    "absolute_path",
    "api_key",
    "authorization",
    "cookie",
    "ground_truth_text",
    "password",
    "private_key",
    "provider_output",
    "provider_response",
    "raw_backend_evidence",
    "secret",
    "token",
)
_CASE_MEMBERSHIP_AUTHORITY_RELATIVE_PATH: Final[str] = (
    "benchmarks/registry/kernel_p_phase6_ocr_slice_case_membership.json"
)
_CASE_MEMBERSHIP_REGISTRY_SHA256: Final[str] = (
    "106f36d0ff4d808499cfb7c18ec4d24ab2c96a6102cfc28788307e8b127e269b"
)
_CASE_MEMBERSHIP_AUTHORITY_SHA256: Final[str] = (
    "574fbf0da21452c953931117dd2566c988b99c762ca1af68e5f5a73091f1847b"
)
_CASE_MEMBERSHIP_SOURCE_EVIDENCE_SHA256: Final[str] = (
    "6ad0db863642d613c891787377358505e3c117ad52f279ceb58e21512b0b783f"
)
_CASE_MEMBERSHIP_ADAPTER_MANIFEST_SHA256: Final[str] = (
    "22422945e127f45661e4a9d05093ea0ac1af9cf47d6823f5b57aa09a776ad672"
)
_CASE_MEMBERSHIP_CANDIDATE_SET_SHA256: Final[str] = (
    "83f0409308abedc02a574777e4fef8a44706802df6c467b4813c57d4e3aadda1"
)
_CASE_MEMBERSHIP_CORPUS_FILE_MANIFEST_SHA256: Final[str] = (
    "fbe3786f627248993ee4e8de3a283bfcbd8620a917406bb7e3b279957dbc0f78"
)
_CASE_MEMBERSHIP_PROFILE_SHA256: Final[str] = (
    "44ed9499337b8e8f23e7f71c34abe16c1b14cc56e3ca1c10430f2acf433cabcc"
)
_CASE_MEMBERSHIP_CASE_SET_SHA256: Final[str] = (
    "beb615d7894dd76b16713336223c2ba100936139426492ca4d0ea6f8d17f5117"
)
_CASE_MEMBERSHIP_EVIDENCE_SOURCE_KIND: Final[str] = "cord_adapter_case_membership_authority"
_CASE_MEMBERSHIP_ROLES: Final[tuple[str, ...]] = ("calibration", "candidate")
_CASE_MEMBERSHIP_NONCLAIMS: Final[tuple[str, ...]] = (
    "holdout_membership_not_claimed",
    "mandatory_slice_coverage_complete_not_claimed",
    "ocr_provider_quality_not_claimed",
    "production_readiness_not_claimed",
    "phase6_complete_not_claimed",
)


class OcrSliceAuthorityValidationError(ValueError):
    """Raised when the P6-Q01 slice authority contract is invalid."""


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise OcrSliceAuthorityValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _read_json_object(
    path: Path,
    *,
    label: str,
    maximum: int = _MAX_REGISTRY_BYTES,
) -> tuple[dict[str, object], bytes]:
    try:
        resolved = path.resolve(strict=True)
        path_stat = path.lstat()
    except OSError as exc:
        raise OcrSliceAuthorityValidationError(f"{label} cannot be resolved") from exc
    if (
        path.is_symlink()
        or path.is_junction()
        or not stat.S_ISREG(path_stat.st_mode)
        or path_stat.st_nlink != 1
    ):
        raise OcrSliceAuthorityValidationError(f"{label} must be a single-link regular file")
    try:
        with resolved.open("rb") as stream:
            opened_stat = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened_stat.st_mode) or opened_stat.st_nlink != 1:
                raise OcrSliceAuthorityValidationError(
                    f"{label} must be a single-link regular file"
                )
            raw = stream.read(maximum + 1)
        current_stat = path.lstat()
    except OSError as exc:
        raise OcrSliceAuthorityValidationError(f"{label} cannot be read") from exc
    if (
        path.is_symlink()
        or path.is_junction()
        or not stat.S_ISREG(current_stat.st_mode)
        or current_stat.st_nlink != 1
        or not os.path.samestat(opened_stat, current_stat)
    ):
        raise OcrSliceAuthorityValidationError(f"{label} path identity drifted while read")
    if not raw or len(raw) > maximum:
        raise OcrSliceAuthorityValidationError(f"{label} has an invalid byte size")
    try:
        value = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise OcrSliceAuthorityValidationError(f"{label} must be valid UTF-8 JSON") from exc
    if type(value) is not dict:
        raise OcrSliceAuthorityValidationError(f"{label} must be a plain JSON object")
    return cast("dict[str, object]", value), raw


def _expect_exact_keys(
    value: Mapping[str, object],
    *,
    expected: frozenset[str],
    label: str,
) -> None:
    actual = frozenset(value)
    if actual != expected:
        raise OcrSliceAuthorityValidationError(
            f"{label} keys drifted; "
            f"missing={sorted(expected - actual)}, unexpected={sorted(actual - expected)}"
        )


def _expect_object(value: object, *, label: str) -> dict[str, object]:
    if type(value) is not dict:
        raise OcrSliceAuthorityValidationError(f"{label} must be a plain JSON object")
    return cast("dict[str, object]", value)


def _expect_list(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise OcrSliceAuthorityValidationError(f"{label} must be a plain JSON array")
    result = cast("list[object]", value)
    if not result or len(result) > _MAX_ITEMS:
        raise OcrSliceAuthorityValidationError(f"{label} must be bounded and non-empty")
    return result


def _expect_case_list(value: object, *, label: str) -> list[object]:
    if type(value) is not list:
        raise OcrSliceAuthorityValidationError(f"{label} must be a plain JSON array")
    result = cast("list[object]", value)
    if not result or len(result) > _MAX_CASES:
        raise OcrSliceAuthorityValidationError(f"{label} must be a bounded non-empty case array")
    return result


def _expect_string(value: object, *, label: str) -> str:
    if type(value) is not str:
        raise OcrSliceAuthorityValidationError(f"{label} must be a plain JSON string")
    result = value
    if not result or len(result) > 512:
        raise OcrSliceAuthorityValidationError(f"{label} must be bounded and non-empty")
    return result


def _expect_identifier(value: object, *, label: str) -> str:
    result = _expect_string(value, label=label)
    if _IDENTIFIER_RE.fullmatch(result) is None:
        raise OcrSliceAuthorityValidationError(f"{label} must be an identifier")
    return result


def _expect_sha256(value: object, *, label: str) -> str:
    result = _expect_string(value, label=label)
    if _SHA256_RE.fullmatch(result) is None:
        raise OcrSliceAuthorityValidationError(f"{label} must be a lowercase SHA256")
    return result


def _expect_bool(value: object, *, label: str) -> bool:
    if type(value) is not bool:
        raise OcrSliceAuthorityValidationError(f"{label} must be a plain JSON boolean")
    return value


def _expect_int(value: object, *, label: str, minimum: int, maximum: int) -> int:
    if type(value) is not int:
        raise OcrSliceAuthorityValidationError(f"{label} must be a plain JSON integer")
    result = value
    if result < minimum or result > maximum:
        raise OcrSliceAuthorityValidationError(f"{label} is outside its allowed range")
    return result


def _canonical_json_sha256(value: object) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=True,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _canonical_json_file_bytes(value: object) -> bytes:
    return (
        json.dumps(
            value,
            ensure_ascii=True,
            separators=(",", ":"),
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")


def _expect_string_tuple(
    value: object,
    *,
    label: str,
    identifiers: bool = True,
) -> tuple[str, ...]:
    items = _expect_list(value, label=label)
    result = tuple(
        (
            _expect_identifier(item, label=f"{label}[{index}]")
            if identifiers
            else _expect_string(item, label=f"{label}[{index}]")
        )
        for index, item in enumerate(items)
    )
    if len(result) != len(set(result)):
        raise OcrSliceAuthorityValidationError(f"{label} must contain unique values")
    return result


def _expect_string_tuple_groups(
    value: object,
    *,
    label: str,
) -> tuple[tuple[str, ...], ...]:
    groups = _expect_list(value, label=label)
    result = tuple(
        _expect_string_tuple(group, label=f"{label}[{index}]") for index, group in enumerate(groups)
    )
    if any(len(group) < 2 for group in result) or len(result) != len(set(result)):
        raise OcrSliceAuthorityValidationError(
            f"{label} must contain unique groups with at least two slice ids"
        )
    return result


def _expect_axis(value: object, *, label: str) -> OcrSliceAxis:
    result = _expect_identifier(value, label=label)
    if result not in {
        "acquisition_quality",
        "acquisition_mode",
        "document_domain",
        "language",
        "content_risk",
    }:
        raise OcrSliceAuthorityValidationError(f"{label} is unsupported")
    return cast("OcrSliceAxis", result)


def _expect_coverage_status(value: object, *, label: str) -> OcrSliceCoverageStatus:
    result = _expect_identifier(value, label=label)
    if result not in {"authorized_bounded_candidate", "blocked_pending_authority_data"}:
        raise OcrSliceAuthorityValidationError(f"{label} is unsupported")
    return cast("OcrSliceCoverageStatus", result)


@dataclass(frozen=True, slots=True)
class OcrSliceDefinitionV1:
    slice_id: str
    axis: OcrSliceAxis
    definition: str
    allowed_positive_evidence_kinds: tuple[str, ...]
    forbidden_evidence_kinds: tuple[str, ...]
    classifier_policy_id: str
    coverage_status: OcrSliceCoverageStatus
    authorized_dataset_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class OcrSliceCaseMembershipBindingV1:
    authority_path: str
    registry_sha256: str
    authority_sha256: str
    source_evidence_sha256: str
    adapter_manifest_sha256: str
    corpus_file_manifest_sha256: str
    authorized_evaluation_roles: tuple[str, ...]
    holdout_membership_status: str


@dataclass(frozen=True, slots=True)
class OcrSliceReconciliationBindingV1:
    authority_path: str
    authority_sha256: str
    authorized_dataset_ids: tuple[str, ...]
    authorized_slices: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class OcrSliceCaseMembershipCaseV1:
    case_id: str
    dataset_id: str
    revision_or_release: str
    evaluation_role: str
    source_split: str
    source_case_ref: str
    input_sha256: str
    ground_truth_sha256: str
    slice_ids: tuple[str, ...]
    selector_rank_sha256: str
    selection_manifest_sha256: str

    def identity(self) -> tuple[object, ...]:
        return (
            self.case_id,
            self.dataset_id,
            self.revision_or_release,
            self.evaluation_role,
            self.source_split,
            self.source_case_ref,
            self.input_sha256,
            self.ground_truth_sha256,
            self.slice_ids,
        )


@dataclass(frozen=True, slots=True)
class OcrSliceCaseMembershipAuthorityV1:
    schema_version: str
    authority_gate_id: str
    dataset_id: str
    revision_or_release: str
    source_evidence_ref: str
    source_evidence_sha256: str
    adapter_id: str
    adapter_manifest_sha256: str
    profile_id: str
    profile_sha256: str
    candidate_count: int
    candidate_set_sha256: str
    corpus_file_manifest_sha256: str
    membership_case_count: int
    membership_case_set_sha256: str
    membership_authority_sha256: str
    cases: tuple[OcrSliceCaseMembershipCaseV1, ...]
    nonclaims: tuple[str, ...]

    def resolve(
        self,
        *,
        case_id: str,
        evaluation_role: str,
    ) -> OcrSliceCaseMembershipCaseV1:
        matches = tuple(
            case
            for case in self.cases
            if case.case_id == case_id and case.evaluation_role == evaluation_role
        )
        if len(matches) != 1:
            raise OcrSliceAuthorityValidationError(
                f"case {case_id} is not uniquely present in checked-in membership authority"
            )
        return matches[0]


@dataclass(frozen=True, slots=True)
class OcrSliceLabelPolicyV1:
    multi_label: bool
    provider_output_may_influence_labels: bool
    provider_failure_may_influence_labels: bool
    slice_labels_frozen_before_provider_evaluation: bool
    development_ground_truth_derived_labels_allowed: bool
    sealed_holdout_ground_truth_access_allowed: bool
    holdout_labels_precomputed_and_sealed_required: bool
    ground_truth_text_persisted_in_public_manifest: bool
    synthetic_degraded_satisfies_real_degraded: bool
    unlabeled_means_clean: bool
    label_manifest_required_fields: tuple[str, ...]
    label_case_required_fields: tuple[str, ...]
    label_evidence_required_fields: tuple[str, ...]
    private_evidence_record_required_fields: tuple[str, ...]
    role_count_required_fields: tuple[str, ...]
    role_count_manifest_required_fields: tuple[str, ...]
    supported_evidence_source_kinds: tuple[str, ...]
    mutually_exclusive_slice_sets: tuple[tuple[str, ...], ...]
    public_manifest_forbidden_fields: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class OcrSliceCoverageContractV1:
    required_slices: tuple[str, ...]
    authorized_slices: tuple[str, ...]
    blocked_slices: tuple[str, ...]
    required_roles: tuple[str, ...]
    minimum_counts_status: str
    minimum_count_rule: str
    missing_mandatory_slice_blocks_promotion: bool
    aggregate_may_mask_slice_failure: bool
    per_slice_counts_required: bool
    selection_and_label_manifest_hashes_required: bool
    case_level_labels_hash_only: bool
    holdout_count_visibility: str


@dataclass(frozen=True, slots=True)
class OcrSliceAuthorityRegistryV1:
    schema_version: str
    gate_id: str
    revision: str
    authority_status: str
    case_membership_authority: OcrSliceCaseMembershipBindingV1
    supplemental_authority: OcrSliceReconciliationBindingV1
    corpus_authority_registry_sha256: str
    slice_definitions: tuple[OcrSliceDefinitionV1, ...]
    label_policy: OcrSliceLabelPolicyV1
    coverage_contract: OcrSliceCoverageContractV1
    nonclaims: tuple[str, ...]

    def __post_init__(self) -> None:
        if type(self) is not OcrSliceAuthorityRegistryV1:
            raise OcrSliceAuthorityValidationError(
                "registry must be an exact OcrSliceAuthorityRegistryV1"
            )
        if (
            type(self.slice_definitions) is not tuple
            or type(self.case_membership_authority) is not OcrSliceCaseMembershipBindingV1
            or type(self.supplemental_authority) is not OcrSliceReconciliationBindingV1
            or type(self.label_policy) is not OcrSliceLabelPolicyV1
            or type(self.coverage_contract) is not OcrSliceCoverageContractV1
            or type(self.nonclaims) is not tuple
            or any(type(item) is not OcrSliceDefinitionV1 for item in self.slice_definitions)
        ):
            raise OcrSliceAuthorityValidationError(
                "registry must use exact immutable slice authority shapes"
            )
        _validate_closed_policy(self)

    def slice(self, slice_id: str) -> OcrSliceDefinitionV1:
        for definition in self.slice_definitions:
            if definition.slice_id == slice_id:
                return definition
        raise OcrSliceAuthorityValidationError(f"unknown OCR slice: {slice_id}")


@dataclass(frozen=True, slots=True)
class OcrDatasetSliceAuthorityResolutionV2:
    dataset_id: str
    authorized_slices: tuple[str, ...]
    evidence_contract_id: str
    authority_path: str
    authority_file_sha256: str
    authority_semantic_sha256: str
    corpus_authority_registry_sha256: str
    slice_authority_registry_sha256: str
    slice_policy_sha256: str


@dataclass(frozen=True, slots=True)
class OcrSliceLabelEvidenceV1:
    slice_id: str
    evidence_kind: str
    evidence_ref_sha256: str
    classifier_policy_id: str

    def __post_init__(self) -> None:
        if type(self) is not OcrSliceLabelEvidenceV1:
            raise OcrSliceAuthorityValidationError(
                "slice label evidence must be an exact OcrSliceLabelEvidenceV1"
            )
        _expect_identifier(self.slice_id, label="slice_label.slice_id")
        _expect_identifier(self.evidence_kind, label="slice_label.evidence_kind")
        _expect_sha256(self.evidence_ref_sha256, label="slice_label.evidence_ref_sha256")
        _expect_identifier(
            self.classifier_policy_id,
            label="slice_label.classifier_policy_id",
        )


@dataclass(frozen=True, slots=True)
class OcrSlicePrivateEvidenceRecordV1:
    case_id: str
    dataset_id: str
    revision_or_release: str
    evaluation_role: str
    source_split: str
    source_case_ref: str
    input_sha256: str
    ground_truth_sha256: str
    slice_id: str
    evidence_kind: str
    classifier_policy_id: str
    evidence_source_kind: str
    evidence_source_sha256: str

    def __post_init__(self) -> None:
        if type(self) is not OcrSlicePrivateEvidenceRecordV1:
            raise OcrSliceAuthorityValidationError(
                "private evidence must be an exact OcrSlicePrivateEvidenceRecordV1"
            )
        _expect_identifier(self.case_id, label="private_evidence.case_id")
        _expect_identifier(self.dataset_id, label="private_evidence.dataset_id")
        _expect_string(
            self.revision_or_release,
            label="private_evidence.revision_or_release",
        )
        if self.evaluation_role not in _REQUIRED_ROLES:
            raise OcrSliceAuthorityValidationError(
                "private_evidence.evaluation_role is unsupported"
            )
        _expect_identifier(self.source_split, label="private_evidence.source_split")
        _expect_string(self.source_case_ref, label="private_evidence.source_case_ref")
        _expect_sha256(self.input_sha256, label="private_evidence.input_sha256")
        _expect_sha256(
            self.ground_truth_sha256,
            label="private_evidence.ground_truth_sha256",
        )
        _expect_identifier(self.slice_id, label="private_evidence.slice_id")
        _expect_identifier(self.evidence_kind, label="private_evidence.evidence_kind")
        _expect_identifier(
            self.classifier_policy_id,
            label="private_evidence.classifier_policy_id",
        )
        _expect_identifier(
            self.evidence_source_kind,
            label="private_evidence.evidence_source_kind",
        )
        _expect_sha256(
            self.evidence_source_sha256,
            label="private_evidence.evidence_source_sha256",
        )


@dataclass(frozen=True, slots=True)
class OcrSliceLabeledCaseV1:
    case_id: str
    dataset_id: str
    revision_or_release: str
    source_split: str
    source_case_ref: str
    evaluation_role: str
    input_sha256: str
    ground_truth_sha256: str
    slice_labels: tuple[OcrSliceLabelEvidenceV1, ...]

    def __post_init__(self) -> None:
        if type(self) is not OcrSliceLabeledCaseV1:
            raise OcrSliceAuthorityValidationError(
                "labeled case must be an exact OcrSliceLabeledCaseV1"
            )
        if type(self.slice_labels) is not tuple or any(
            type(item) is not OcrSliceLabelEvidenceV1 for item in self.slice_labels
        ):
            raise OcrSliceAuthorityValidationError(
                "labeled case slice_labels must contain exact immutable evidence shapes"
            )
        _expect_identifier(self.case_id, label="labeled_case.case_id")
        _expect_identifier(self.dataset_id, label="labeled_case.dataset_id")
        _expect_string(
            self.revision_or_release,
            label="labeled_case.revision_or_release",
        )
        _expect_identifier(self.source_split, label="labeled_case.source_split")
        _expect_string(self.source_case_ref, label="labeled_case.source_case_ref")
        if self.evaluation_role not in _REQUIRED_ROLES:
            raise OcrSliceAuthorityValidationError("labeled_case.evaluation_role is unsupported")
        _expect_sha256(self.input_sha256, label="labeled_case.input_sha256")
        _expect_sha256(
            self.ground_truth_sha256,
            label="labeled_case.ground_truth_sha256",
        )
        if not self.slice_labels or len(self.slice_labels) > len(_REQUIRED_SLICES):
            raise OcrSliceAuthorityValidationError(
                "labeled case slice_labels must be bounded and non-empty"
            )


def _parse_slice_definition(value: object, *, index: int) -> OcrSliceDefinitionV1:
    label = f"slice_definitions[{index}]"
    payload = _expect_object(value, label=label)
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "allowed_positive_evidence_kinds",
                "authorized_dataset_ids",
                "axis",
                "classifier_policy_id",
                "coverage_status",
                "definition",
                "forbidden_evidence_kinds",
                "slice_id",
            }
        ),
        label=label,
    )
    authorized_dataset_ids_raw = payload["authorized_dataset_ids"]
    if type(authorized_dataset_ids_raw) is not list:
        raise OcrSliceAuthorityValidationError(
            f"{label}.authorized_dataset_ids must be a plain JSON array"
        )
    authorized_dataset_ids = tuple(
        _expect_identifier(item, label=f"{label}.authorized_dataset_ids[{item_index}]")
        for item_index, item in enumerate(cast("list[object]", authorized_dataset_ids_raw))
    )
    if len(authorized_dataset_ids) > _MAX_ITEMS or len(authorized_dataset_ids) != len(
        set(authorized_dataset_ids)
    ):
        raise OcrSliceAuthorityValidationError(
            f"{label}.authorized_dataset_ids must be bounded and unique"
        )
    return OcrSliceDefinitionV1(
        slice_id=_expect_identifier(payload["slice_id"], label=f"{label}.slice_id"),
        axis=_expect_axis(payload["axis"], label=f"{label}.axis"),
        definition=_expect_string(payload["definition"], label=f"{label}.definition"),
        allowed_positive_evidence_kinds=_expect_string_tuple(
            payload["allowed_positive_evidence_kinds"],
            label=f"{label}.allowed_positive_evidence_kinds",
        ),
        forbidden_evidence_kinds=_expect_string_tuple(
            payload["forbidden_evidence_kinds"],
            label=f"{label}.forbidden_evidence_kinds",
        ),
        classifier_policy_id=_expect_identifier(
            payload["classifier_policy_id"],
            label=f"{label}.classifier_policy_id",
        ),
        coverage_status=_expect_coverage_status(
            payload["coverage_status"], label=f"{label}.coverage_status"
        ),
        authorized_dataset_ids=authorized_dataset_ids,
    )


def _parse_label_policy(value: object) -> OcrSliceLabelPolicyV1:
    payload = _expect_object(value, label="label_policy")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "development_ground_truth_derived_labels_allowed",
                "ground_truth_text_persisted_in_public_manifest",
                "holdout_labels_precomputed_and_sealed_required",
                "label_case_required_fields",
                "label_evidence_required_fields",
                "label_manifest_required_fields",
                "multi_label",
                "mutually_exclusive_slice_sets",
                "private_evidence_record_required_fields",
                "provider_failure_may_influence_labels",
                "provider_output_may_influence_labels",
                "public_manifest_forbidden_fields",
                "role_count_manifest_required_fields",
                "role_count_required_fields",
                "sealed_holdout_ground_truth_access_allowed",
                "slice_labels_frozen_before_provider_evaluation",
                "supported_evidence_source_kinds",
                "synthetic_degraded_satisfies_real_degraded",
                "unlabeled_means_clean",
            }
        ),
        label="label_policy",
    )
    return OcrSliceLabelPolicyV1(
        multi_label=_expect_bool(payload["multi_label"], label="label_policy.multi_label"),
        provider_output_may_influence_labels=_expect_bool(
            payload["provider_output_may_influence_labels"],
            label="label_policy.provider_output_may_influence_labels",
        ),
        provider_failure_may_influence_labels=_expect_bool(
            payload["provider_failure_may_influence_labels"],
            label="label_policy.provider_failure_may_influence_labels",
        ),
        slice_labels_frozen_before_provider_evaluation=_expect_bool(
            payload["slice_labels_frozen_before_provider_evaluation"],
            label="label_policy.slice_labels_frozen_before_provider_evaluation",
        ),
        development_ground_truth_derived_labels_allowed=_expect_bool(
            payload["development_ground_truth_derived_labels_allowed"],
            label="label_policy.development_ground_truth_derived_labels_allowed",
        ),
        sealed_holdout_ground_truth_access_allowed=_expect_bool(
            payload["sealed_holdout_ground_truth_access_allowed"],
            label="label_policy.sealed_holdout_ground_truth_access_allowed",
        ),
        holdout_labels_precomputed_and_sealed_required=_expect_bool(
            payload["holdout_labels_precomputed_and_sealed_required"],
            label="label_policy.holdout_labels_precomputed_and_sealed_required",
        ),
        ground_truth_text_persisted_in_public_manifest=_expect_bool(
            payload["ground_truth_text_persisted_in_public_manifest"],
            label="label_policy.ground_truth_text_persisted_in_public_manifest",
        ),
        synthetic_degraded_satisfies_real_degraded=_expect_bool(
            payload["synthetic_degraded_satisfies_real_degraded"],
            label="label_policy.synthetic_degraded_satisfies_real_degraded",
        ),
        unlabeled_means_clean=_expect_bool(
            payload["unlabeled_means_clean"], label="label_policy.unlabeled_means_clean"
        ),
        label_manifest_required_fields=_expect_string_tuple(
            payload["label_manifest_required_fields"],
            label="label_policy.label_manifest_required_fields",
        ),
        label_case_required_fields=_expect_string_tuple(
            payload["label_case_required_fields"],
            label="label_policy.label_case_required_fields",
        ),
        label_evidence_required_fields=_expect_string_tuple(
            payload["label_evidence_required_fields"],
            label="label_policy.label_evidence_required_fields",
        ),
        private_evidence_record_required_fields=_expect_string_tuple(
            payload["private_evidence_record_required_fields"],
            label="label_policy.private_evidence_record_required_fields",
        ),
        role_count_required_fields=_expect_string_tuple(
            payload["role_count_required_fields"],
            label="label_policy.role_count_required_fields",
        ),
        role_count_manifest_required_fields=_expect_string_tuple(
            payload["role_count_manifest_required_fields"],
            label="label_policy.role_count_manifest_required_fields",
        ),
        supported_evidence_source_kinds=_expect_string_tuple(
            payload["supported_evidence_source_kinds"],
            label="label_policy.supported_evidence_source_kinds",
        ),
        mutually_exclusive_slice_sets=_expect_string_tuple_groups(
            payload["mutually_exclusive_slice_sets"],
            label="label_policy.mutually_exclusive_slice_sets",
        ),
        public_manifest_forbidden_fields=_expect_string_tuple(
            payload["public_manifest_forbidden_fields"],
            label="label_policy.public_manifest_forbidden_fields",
        ),
    )


def _parse_case_membership_binding(value: object) -> OcrSliceCaseMembershipBindingV1:
    payload = _expect_object(value, label="case_membership_authority")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "adapter_manifest_sha256",
                "authorized_evaluation_roles",
                "authority_path",
                "authority_sha256",
                "corpus_file_manifest_sha256",
                "holdout_membership_status",
                "registry_sha256",
                "source_evidence_sha256",
            }
        ),
        label="case_membership_authority",
    )
    return OcrSliceCaseMembershipBindingV1(
        authority_path=_expect_string(
            payload["authority_path"],
            label="case_membership_authority.authority_path",
        ),
        registry_sha256=_expect_sha256(
            payload["registry_sha256"],
            label="case_membership_authority.registry_sha256",
        ),
        authority_sha256=_expect_sha256(
            payload["authority_sha256"],
            label="case_membership_authority.authority_sha256",
        ),
        source_evidence_sha256=_expect_sha256(
            payload["source_evidence_sha256"],
            label="case_membership_authority.source_evidence_sha256",
        ),
        adapter_manifest_sha256=_expect_sha256(
            payload["adapter_manifest_sha256"],
            label="case_membership_authority.adapter_manifest_sha256",
        ),
        corpus_file_manifest_sha256=_expect_sha256(
            payload["corpus_file_manifest_sha256"],
            label="case_membership_authority.corpus_file_manifest_sha256",
        ),
        authorized_evaluation_roles=_expect_string_tuple(
            payload["authorized_evaluation_roles"],
            label="case_membership_authority.authorized_evaluation_roles",
        ),
        holdout_membership_status=_expect_identifier(
            payload["holdout_membership_status"],
            label="case_membership_authority.holdout_membership_status",
        ),
    )


def _parse_supplemental_authority(value: object) -> OcrSliceReconciliationBindingV1:
    payload = _expect_object(value, label="supplemental_authority")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "authority_path",
                "authority_sha256",
                "authorized_dataset_ids",
                "authorized_slices",
            }
        ),
        label="supplemental_authority",
    )
    return OcrSliceReconciliationBindingV1(
        authority_path=_expect_string(
            payload["authority_path"], label="supplemental_authority.authority_path"
        ),
        authority_sha256=_expect_sha256(
            payload["authority_sha256"], label="supplemental_authority.authority_sha256"
        ),
        authorized_dataset_ids=_expect_string_tuple(
            payload["authorized_dataset_ids"],
            label="supplemental_authority.authorized_dataset_ids",
        ),
        authorized_slices=_expect_string_tuple(
            payload["authorized_slices"], label="supplemental_authority.authorized_slices"
        ),
    )


def _parse_coverage_contract(value: object) -> OcrSliceCoverageContractV1:
    payload = _expect_object(value, label="coverage_contract")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "aggregate_may_mask_slice_failure",
                "authorized_slices",
                "blocked_slices",
                "case_level_labels_hash_only",
                "holdout_count_visibility",
                "minimum_count_rule",
                "minimum_counts_status",
                "missing_mandatory_slice_blocks_promotion",
                "per_slice_counts_required",
                "required_roles",
                "required_slices",
                "selection_and_label_manifest_hashes_required",
            }
        ),
        label="coverage_contract",
    )
    return OcrSliceCoverageContractV1(
        required_slices=_expect_string_tuple(
            payload["required_slices"], label="coverage_contract.required_slices"
        ),
        authorized_slices=_expect_string_tuple(
            payload["authorized_slices"], label="coverage_contract.authorized_slices"
        ),
        blocked_slices=_expect_string_tuple(
            payload["blocked_slices"], label="coverage_contract.blocked_slices"
        ),
        required_roles=_expect_string_tuple(
            payload["required_roles"], label="coverage_contract.required_roles"
        ),
        minimum_counts_status=_expect_identifier(
            payload["minimum_counts_status"],
            label="coverage_contract.minimum_counts_status",
        ),
        minimum_count_rule=_expect_identifier(
            payload["minimum_count_rule"], label="coverage_contract.minimum_count_rule"
        ),
        missing_mandatory_slice_blocks_promotion=_expect_bool(
            payload["missing_mandatory_slice_blocks_promotion"],
            label="coverage_contract.missing_mandatory_slice_blocks_promotion",
        ),
        aggregate_may_mask_slice_failure=_expect_bool(
            payload["aggregate_may_mask_slice_failure"],
            label="coverage_contract.aggregate_may_mask_slice_failure",
        ),
        per_slice_counts_required=_expect_bool(
            payload["per_slice_counts_required"],
            label="coverage_contract.per_slice_counts_required",
        ),
        selection_and_label_manifest_hashes_required=_expect_bool(
            payload["selection_and_label_manifest_hashes_required"],
            label="coverage_contract.selection_and_label_manifest_hashes_required",
        ),
        case_level_labels_hash_only=_expect_bool(
            payload["case_level_labels_hash_only"],
            label="coverage_contract.case_level_labels_hash_only",
        ),
        holdout_count_visibility=_expect_identifier(
            payload["holdout_count_visibility"],
            label="coverage_contract.holdout_count_visibility",
        ),
    )


def _expected_slice_policies() -> Mapping[str, tuple[object, ...]]:
    return {
        "clean": (
            "acquisition_quality",
            "puredocbench-publisher-track-and-real-chain-v1",
            "authorized_bounded_candidate",
            ("puredocbench-v1.0",),
            (
                "independent_quality_annotation",
                "frozen_image_measurement_profile",
                "publisher_clean_track_and_pinned_release_manifest",
            ),
            ("provider_output", "provider_error", "absence_of_degraded_label"),
        ),
        "degraded": (
            "acquisition_quality",
            "puredocbench-publisher-track-and-real-chain-v1",
            "authorized_bounded_candidate",
            ("puredocbench-v1.0",),
            (
                "independent_quality_annotation",
                "frozen_image_measurement_profile",
                "publisher_real_capture_chain_metadata",
            ),
            ("provider_output", "provider_error", "synthetic_only_evidence"),
        ),
        "scan": (
            "acquisition_mode",
            "scan-authority-replacement-source-provenance-v1",
            "authorized_bounded_candidate",
            ("ocr-d-gt-vd-sbb",),
            ("source_acquisition_metadata", "independent_document_annotation"),
            ("provider_output", "provider_error", "image_failure_heuristic_only"),
        ),
        "receipt": (
            "document_domain",
            "cord_v2_receipt_native_v1",
            "authorized_bounded_candidate",
            ("cord-v2",),
            ("corpus_native_domain_label", "independent_document_annotation"),
            ("provider_output", "provider_error", "text_content_heuristic_only"),
        ),
        "chinese": (
            "language",
            "chinese_v1_pending_data_gate",
            "blocked_pending_authority_data",
            (),
            ("ground_truth_script_statistics", "independent_language_annotation"),
            ("provider_output", "provider_language_detection", "provider_error"),
        ),
        "english": (
            "language",
            "english_v1_pending_data_gate",
            "blocked_pending_authority_data",
            (),
            ("ground_truth_script_statistics", "independent_language_annotation"),
            ("provider_output", "provider_language_detection", "provider_error"),
        ),
        "numeric_dense": (
            "content_risk",
            "numeric_dense_v1_pending_data_gate",
            "blocked_pending_authority_data",
            (),
            ("ground_truth_numeric_statistics", "independent_content_annotation"),
            ("provider_output", "provider_numeric_output", "provider_error"),
        ),
        "mixed_language": (
            "language",
            "mixed_language_v1_pending_data_gate",
            "blocked_pending_authority_data",
            (),
            ("ground_truth_script_statistics", "independent_language_annotation"),
            ("provider_output", "provider_language_detection", "provider_error"),
        ),
    }


def _expected_slice_definitions() -> Mapping[str, str]:
    return {
        "clean": (
            "independently evidenced high-quality input under a frozen measurement or annotation "
            "profile; absence of degradation is insufficient"
        ),
        "degraded": (
            "real degraded input established by independent annotation or a frozen pre-provider "
            "image measurement profile"
        ),
        "scan": (
            "raster scan input established by source acquisition provenance or independent "
            "document annotation"
        ),
        "receipt": (
            "receipt-domain input established by corpus-native domain identity or independent "
            "document annotation"
        ),
        "chinese": (
            "predominantly Chinese single-language input that does not satisfy mixed-language "
            "criteria, classified from ground-truth script statistics or independent language "
            "annotation under a frozen policy"
        ),
        "english": (
            "predominantly English single-language input that does not satisfy mixed-language "
            "criteria, classified from ground-truth script statistics or independent language "
            "annotation under a frozen policy"
        ),
        "numeric_dense": (
            "numeric-dense input classified from reference-side numeric statistics or independent "
            "content annotation under a frozen policy"
        ),
        "mixed_language": (
            "mixed-language input where multiple language or script groups satisfy a frozen "
            "reference-side minimum-presence policy"
        ),
    }


def _load_case_membership_authority_v1(
    path: Path,
) -> tuple[OcrSliceCaseMembershipAuthorityV1, bytes, dict[str, object]]:
    payload, raw = _read_json_object(path, label="P6-Q01 slice case membership authority")
    if hashlib.sha256(raw).hexdigest() != _CASE_MEMBERSHIP_REGISTRY_SHA256:
        raise OcrSliceAuthorityValidationError("slice case membership registry bytes drifted")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "adapter_evidence",
                "authority_gate_id",
                "dataset_id",
                "membership_authority_sha256",
                "membership_case_count",
                "membership_case_set_sha256",
                "nonclaims",
                "revision_or_release",
                "schema_version",
                "selection_manifests",
            }
        ),
        label="slice case membership authority",
    )
    adapter = _expect_object(payload["adapter_evidence"], label="adapter_evidence")
    _expect_exact_keys(
        adapter,
        expected=frozenset(
            {
                "adapter_id",
                "adapter_manifest_sha256",
                "candidate_count",
                "candidate_set_sha256",
                "corpus_file_manifest_sha256",
                "profile_id",
                "profile_sha256",
                "source_evidence_ref",
                "source_evidence_sha256",
            }
        ),
        label="adapter_evidence",
    )
    adapter_id = _expect_identifier(adapter["adapter_id"], label="adapter_evidence.adapter_id")
    adapter_manifest_sha256 = _expect_sha256(
        adapter["adapter_manifest_sha256"],
        label="adapter_evidence.adapter_manifest_sha256",
    )
    candidate_count = _expect_int(
        adapter["candidate_count"],
        label="adapter_evidence.candidate_count",
        minimum=1,
        maximum=_MAX_CASES,
    )
    candidate_set_sha256 = _expect_sha256(
        adapter["candidate_set_sha256"],
        label="adapter_evidence.candidate_set_sha256",
    )
    corpus_file_manifest_sha256 = _expect_sha256(
        adapter["corpus_file_manifest_sha256"],
        label="adapter_evidence.corpus_file_manifest_sha256",
    )
    profile_id = _expect_identifier(
        adapter["profile_id"],
        label="adapter_evidence.profile_id",
    )
    profile_sha256 = _expect_sha256(
        adapter["profile_sha256"],
        label="adapter_evidence.profile_sha256",
    )
    source_evidence_ref = _expect_string(
        adapter["source_evidence_ref"],
        label="adapter_evidence.source_evidence_ref",
    )
    source_evidence_sha256 = _expect_sha256(
        adapter["source_evidence_sha256"],
        label="adapter_evidence.source_evidence_sha256",
    )
    if (
        adapter_id != "p6-q01-cord-v2-parquet-ocr-v1"
        or adapter_manifest_sha256 != _CASE_MEMBERSHIP_ADAPTER_MANIFEST_SHA256
        or candidate_count != 900
        or candidate_set_sha256 != _CASE_MEMBERSHIP_CANDIDATE_SET_SHA256
        or corpus_file_manifest_sha256 != _CASE_MEMBERSHIP_CORPUS_FILE_MANIFEST_SHA256
        or profile_id != "p6-q01-cord-v2-pyarrow25-py312-v3"
        or profile_sha256 != _CASE_MEMBERSHIP_PROFILE_SHA256
        or source_evidence_ref != "p6-q01-adapter01/hf03-slice-membership-development.json"
        or source_evidence_sha256 != _CASE_MEMBERSHIP_SOURCE_EVIDENCE_SHA256
    ):
        raise OcrSliceAuthorityValidationError("CORD membership adapter evidence drifted")

    selection_values = _expect_list(
        payload["selection_manifests"],
        label="slice case membership selection_manifests",
    )
    if len(selection_values) != len(_CASE_MEMBERSHIP_ROLES):
        raise OcrSliceAuthorityValidationError("slice case membership selection inventory drifted")
    cases: list[OcrSliceCaseMembershipCaseV1] = []
    case_rows: list[dict[str, object]] = []
    seen_case_keys: set[tuple[str, str]] = set()
    for index, (selection_value, expected_role) in enumerate(
        zip(selection_values, _CASE_MEMBERSHIP_ROLES, strict=True)
    ):
        try:
            selection = validate_ocr_selection_manifest_payload_v1(selection_value)
        except OcrCorpusAuthorityValidationError as exc:
            raise OcrSliceAuthorityValidationError(
                f"slice case membership selection {index} is invalid"
            ) from exc
        if (
            selection["dataset_id"] != "cord-v2"
            or selection["evaluation_role"] != expected_role
            or selection["corpus_revision_or_release"] != "7f0115a4b758a71d6473b8d085751692da2fef98"
            or selection["corpus_file_manifest_sha256"]
            != _CASE_MEMBERSHIP_CORPUS_FILE_MANIFEST_SHA256
            or selection["case_count"] != 1
        ):
            raise OcrSliceAuthorityValidationError("slice case membership selection policy drifted")
        selection_sha256 = _expect_sha256(
            selection["selection_manifest_sha256"],
            label=f"selection_manifests[{index}].selection_manifest_sha256",
        )
        for case_value in _expect_case_list(
            selection["cases"],
            label=f"selection_manifests[{index}].cases",
        ):
            case = _expect_object(
                case_value,
                label=f"selection_manifests[{index}].case",
            )
            membership_case = OcrSliceCaseMembershipCaseV1(
                case_id=_expect_identifier(case["case_id"], label="membership_case.case_id"),
                dataset_id=_expect_identifier(
                    case["dataset_id"],
                    label="membership_case.dataset_id",
                ),
                revision_or_release=_expect_string(
                    case["revision_or_release"],
                    label="membership_case.revision_or_release",
                ),
                evaluation_role=_expect_identifier(
                    case["evaluation_role"],
                    label="membership_case.evaluation_role",
                ),
                source_split=_expect_identifier(
                    case["source_split"],
                    label="membership_case.source_split",
                ),
                source_case_ref=_expect_string(
                    case["source_case_ref"],
                    label="membership_case.source_case_ref",
                ),
                input_sha256=_expect_sha256(
                    case["input_sha256"],
                    label="membership_case.input_sha256",
                ),
                ground_truth_sha256=_expect_sha256(
                    case["ground_truth_sha256"],
                    label="membership_case.ground_truth_sha256",
                ),
                slice_ids=tuple(
                    _expect_identifier(item, label="membership_case.slice_id")
                    for item in _expect_list(
                        case["slice_ids"],
                        label="membership_case.slice_ids",
                    )
                ),
                selector_rank_sha256=_expect_sha256(
                    case["selector_rank_sha256"],
                    label="membership_case.selector_rank_sha256",
                ),
                selection_manifest_sha256=selection_sha256,
            )
            case_key = (membership_case.case_id, membership_case.evaluation_role)
            if case_key in seen_case_keys:
                raise OcrSliceAuthorityValidationError(
                    "slice case membership contains duplicate cases"
                )
            seen_case_keys.add(case_key)
            cases.append(membership_case)
            case_rows.append(
                {
                    "case": dict(case),
                    "evaluation_role": expected_role,
                    "selection_manifest_sha256": selection_sha256,
                }
            )

    membership_case_count = _expect_int(
        payload["membership_case_count"],
        label="slice case membership membership_case_count",
        minimum=1,
        maximum=_MAX_CASES,
    )
    membership_case_set_sha256 = _expect_sha256(
        payload["membership_case_set_sha256"],
        label="slice case membership membership_case_set_sha256",
    )
    if (
        membership_case_count != len(cases)
        or membership_case_set_sha256 != _canonical_json_sha256(case_rows)
        or membership_case_set_sha256 != _CASE_MEMBERSHIP_CASE_SET_SHA256
    ):
        raise OcrSliceAuthorityValidationError("slice case membership case set drifted")

    membership_authority_sha256 = _expect_sha256(
        payload["membership_authority_sha256"],
        label="slice case membership membership_authority_sha256",
    )
    unsigned = dict(payload)
    del unsigned["membership_authority_sha256"]
    if (
        membership_authority_sha256 != _canonical_json_sha256(unsigned)
        or membership_authority_sha256 != _CASE_MEMBERSHIP_AUTHORITY_SHA256
    ):
        raise OcrSliceAuthorityValidationError("slice case membership authority seal drifted")
    nonclaims = _expect_string_tuple(
        payload["nonclaims"],
        label="slice case membership nonclaims",
    )
    authority = OcrSliceCaseMembershipAuthorityV1(
        schema_version=_expect_identifier(
            payload["schema_version"],
            label="slice case membership schema_version",
        ),
        authority_gate_id=_expect_string(
            payload["authority_gate_id"],
            label="slice case membership authority_gate_id",
        ),
        dataset_id=_expect_identifier(
            payload["dataset_id"],
            label="slice case membership dataset_id",
        ),
        revision_or_release=_expect_string(
            payload["revision_or_release"],
            label="slice case membership revision_or_release",
        ),
        source_evidence_ref=source_evidence_ref,
        source_evidence_sha256=source_evidence_sha256,
        adapter_id=adapter_id,
        adapter_manifest_sha256=adapter_manifest_sha256,
        profile_id=profile_id,
        profile_sha256=profile_sha256,
        candidate_count=candidate_count,
        candidate_set_sha256=candidate_set_sha256,
        corpus_file_manifest_sha256=corpus_file_manifest_sha256,
        membership_case_count=membership_case_count,
        membership_case_set_sha256=membership_case_set_sha256,
        membership_authority_sha256=membership_authority_sha256,
        cases=tuple(cases),
        nonclaims=nonclaims,
    )
    if (
        authority.schema_version != P6_Q01_SLICE01_CASE_MEMBERSHIP_SCHEMA_VERSION
        or authority.authority_gate_id != _LEGACY_CASE_MEMBERSHIP_AUTHORITY_GATE_ID
        or authority.dataset_id != "cord-v2"
        or authority.revision_or_release != "7f0115a4b758a71d6473b8d085751692da2fef98"
        or authority.nonclaims != _CASE_MEMBERSHIP_NONCLAIMS
    ):
        raise OcrSliceAuthorityValidationError("slice case membership authority drifted")
    return authority, raw, payload


def load_ocr_slice_case_membership_authority_v1(
    path: Path = P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH,
) -> OcrSliceCaseMembershipAuthorityV1:
    authority, _, _ = _load_case_membership_authority_v1(path)
    return authority


def load_ocr_slice_case_membership_selection_v1(
    evaluation_role: str,
    *,
    path: Path = P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH,
) -> dict[str, object]:
    if evaluation_role not in _CASE_MEMBERSHIP_ROLES:
        raise OcrSliceAuthorityValidationError(
            f"evaluation role {evaluation_role} has no checked-in case membership"
        )
    _, _, payload = _load_case_membership_authority_v1(path)
    for selection_value in _expect_list(
        payload["selection_manifests"],
        label="slice case membership selection_manifests",
    ):
        selection = validate_ocr_selection_manifest_payload_v1(selection_value)
        if selection["evaluation_role"] == evaluation_role:
            return cast(
                "dict[str, object]",
                json.loads(json.dumps(selection, ensure_ascii=True)),
            )
    raise OcrSliceAuthorityValidationError(
        f"evaluation role {evaluation_role} has no checked-in case membership"
    )


def validate_ocr_slice_case_membership_source_v1(
    source_evidence_path: Path,
    *,
    corpus_root: Path,
    external_runtime_root: Path,
    work_root: Path,
) -> OcrSliceCaseMembershipAuthorityV1:
    source_payload, source_raw = _read_json_object(
        source_evidence_path,
        label="CORD membership source evidence",
        maximum=_MAX_SOURCE_EVIDENCE_BYTES,
    )
    if hashlib.sha256(source_raw).hexdigest() != _CASE_MEMBERSHIP_SOURCE_EVIDENCE_SHA256:
        raise OcrSliceAuthorityValidationError("CORD membership source evidence bytes drifted")
    try:
        validated_source = validate_cord_v2_parquet_adapter_manifest_v1(
            source_payload,
            corpus_root=corpus_root,
            external_runtime_root=external_runtime_root,
            work_root=work_root,
        )
    except CordV2ParquetAdapterValidationError as exc:
        raise OcrSliceAuthorityValidationError(
            "CORD membership source evidence failed locked adapter reconstruction"
        ) from exc
    authority, _, authority_payload = _load_case_membership_authority_v1(
        P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH
    )
    adapter = _expect_object(
        authority_payload["adapter_evidence"],
        label="adapter_evidence",
    )
    if (
        validated_source["adapter_manifest_sha256"] != authority.adapter_manifest_sha256
        or validated_source["candidate_count"] != authority.candidate_count
        or validated_source["candidate_set_sha256"] != authority.candidate_set_sha256
        or validated_source["file_manifest_sha256"] != authority.corpus_file_manifest_sha256
        or validated_source["profile_id"] != authority.profile_id
        or validated_source["profile_sha256"] != authority.profile_sha256
        or validated_source["selection_manifests"] != authority_payload["selection_manifests"]
        or adapter["source_evidence_sha256"] != hashlib.sha256(source_raw).hexdigest()
    ):
        raise OcrSliceAuthorityValidationError(
            "checked-in membership authority does not match reconstructed adapter evidence"
        )
    return authority


def _validate_historical_newspapers_role_blocker_v1(
    *,
    slice_definitions: tuple[OcrSliceDefinitionV1, ...],
    membership_authority: OcrSliceCaseMembershipAuthorityV1,
) -> None:
    from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_role_authority import (
        P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH,
        HistoricalNewspapersRoleAuthorityValidationError,
        validate_historical_newspapers_role_authority_decision_v1,
    )

    try:
        payload, raw = _read_json_object(
            P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH,
            label="Historical Newspapers role-authority blocker",
        )
        if raw != _canonical_json_file_bytes(payload):
            raise OcrSliceAuthorityValidationError(
                "Historical Newspapers role-authority blocker is not canonical JSON"
            )
        decision = validate_historical_newspapers_role_authority_decision_v1(payload)
    except (
        OcrSliceAuthorityValidationError,
        HistoricalNewspapersRoleAuthorityValidationError,
    ) as exc:
        raise OcrSliceAuthorityValidationError(
            "Historical Newspapers role-authority blocker failed validation"
        ) from exc
    role = _expect_object(
        decision["role_authority"],
        label="Historical Newspapers role-authority blocker.role_authority",
    )
    if (
        decision["dataset_id"] != _HISTORICAL_NEWSPAPERS_DATASET_ID
        or decision["decision_sha256"] != _HISTORICAL_NEWSPAPERS_ROLE_DECISION_SHA256
        or role.get("status") != "blocked_missing_authoritative_document_work_identity"
        or role.get("release_slice_authority") != "blocked"
        or role.get("assigned_case_count") != 0
        or role.get("page_level_random_split_allowed") is not False
    ):
        raise OcrSliceAuthorityValidationError(
            "Historical Newspapers role-authority blocker drifted"
        )
    if (
        membership_authority.dataset_id == _HISTORICAL_NEWSPAPERS_DATASET_ID
        or any(
            case.dataset_id == _HISTORICAL_NEWSPAPERS_DATASET_ID
            for case in membership_authority.cases
        )
        or any(
            _HISTORICAL_NEWSPAPERS_DATASET_ID in definition.authorized_dataset_ids
            for definition in slice_definitions
        )
    ):
        raise OcrSliceAuthorityValidationError(
            "OCR slice authority conflicts with the Historical Newspapers role blocker"
        )


def _validate_closed_policy(registry: OcrSliceAuthorityRegistryV1) -> None:
    if (
        registry.schema_version != P6_Q01_SLICE01_SCHEMA_VERSION
        or registry.gate_id != P6_Q01_SLICE_REGISTRY_GATE_ID
        or registry.revision != "7"
    ):
        raise OcrSliceAuthorityValidationError("OCR slice authority identity drifted")
    if registry.authority_status != P6_Q01_SLICE01_AUTHORITY_STATUS:
        raise OcrSliceAuthorityValidationError("OCR slice authority status is not fail-closed")

    _, corpus_registry_raw = _read_json_object(
        P6_Q01_DATA01_REGISTRY_PATH, label="P6-Q01 corpus authority registry"
    )
    if hashlib.sha256(corpus_registry_raw).hexdigest() != registry.corpus_authority_registry_sha256:
        raise OcrSliceAuthorityValidationError("bound OCR corpus authority bytes drifted")
    corpus_registry = load_ocr_corpus_authority_registry_v1()
    membership_binding = registry.case_membership_authority
    expected_membership_binding = (
        _CASE_MEMBERSHIP_AUTHORITY_RELATIVE_PATH,
        _CASE_MEMBERSHIP_REGISTRY_SHA256,
        _CASE_MEMBERSHIP_AUTHORITY_SHA256,
        _CASE_MEMBERSHIP_SOURCE_EVIDENCE_SHA256,
        _CASE_MEMBERSHIP_ADAPTER_MANIFEST_SHA256,
        _CASE_MEMBERSHIP_CORPUS_FILE_MANIFEST_SHA256,
        _CASE_MEMBERSHIP_ROLES,
        "not_authorized",
    )
    actual_membership_binding = (
        membership_binding.authority_path,
        membership_binding.registry_sha256,
        membership_binding.authority_sha256,
        membership_binding.source_evidence_sha256,
        membership_binding.adapter_manifest_sha256,
        membership_binding.corpus_file_manifest_sha256,
        membership_binding.authorized_evaluation_roles,
        membership_binding.holdout_membership_status,
    )
    if actual_membership_binding != expected_membership_binding:
        raise OcrSliceAuthorityValidationError("OCR slice case membership binding drifted")
    supplemental = registry.supplemental_authority
    if (
        supplemental.authority_path
        != "benchmarks/registry/kernel_p_phase6_ocr_slice_authority_reconciliation.json"
        or supplemental.authority_sha256 != P6_Q01_SLICE_AUTHORITY_RECONCILIATION_FILE_SHA256
        or supplemental.authorized_dataset_ids != ("ocr-d-gt-vd-sbb",)
        or supplemental.authorized_slices != ("scan",)
    ):
        raise OcrSliceAuthorityValidationError("OCR supplemental slice authority binding drifted")
    reconciliation = load_ocr_slice_authority_reconciliation_v1()
    decision = _expect_object(reconciliation["decision"], label="reconciliation.decision")
    if (
        decision.get("authorized_slices") != list(_AUTHORIZED_SLICES)
        or decision.get("blocked_slices") != list(_BLOCKED_SLICES)
        or decision.get("mandatory_slice_coverage_complete") is not False
    ):
        raise OcrSliceAuthorityValidationError("OCR supplemental slice authority content drifted")
    membership_authority, membership_raw, _ = _load_case_membership_authority_v1(
        P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH
    )
    if (
        hashlib.sha256(membership_raw).hexdigest() != membership_binding.registry_sha256
        or membership_authority.membership_authority_sha256 != membership_binding.authority_sha256
        or membership_authority.source_evidence_sha256 != membership_binding.source_evidence_sha256
        or membership_authority.adapter_manifest_sha256
        != membership_binding.adapter_manifest_sha256
        or membership_authority.corpus_file_manifest_sha256
        != membership_binding.corpus_file_manifest_sha256
    ):
        raise OcrSliceAuthorityValidationError("bound OCR case membership authority drifted")

    slice_ids = tuple(item.slice_id for item in registry.slice_definitions)
    if slice_ids != _REQUIRED_SLICES or len(slice_ids) != len(set(slice_ids)):
        raise OcrSliceAuthorityValidationError("OCR slice definition inventory drifted")
    expected_policies = _expected_slice_policies()
    expected_definitions = _expected_slice_definitions()
    for definition in registry.slice_definitions:
        if definition.definition != expected_definitions[definition.slice_id]:
            raise OcrSliceAuthorityValidationError(
                f"OCR slice definition drifted for {definition.slice_id}"
            )
        expected = expected_policies[definition.slice_id]
        actual = (
            definition.axis,
            definition.classifier_policy_id,
            definition.coverage_status,
            definition.authorized_dataset_ids,
            definition.allowed_positive_evidence_kinds,
            definition.forbidden_evidence_kinds,
        )
        if actual != expected:
            raise OcrSliceAuthorityValidationError(
                f"OCR slice policy drifted for {definition.slice_id}"
            )
        if any(
            evidence in definition.allowed_positive_evidence_kinds
            for evidence in definition.forbidden_evidence_kinds
        ):
            raise OcrSliceAuthorityValidationError(
                f"OCR slice evidence policy overlaps for {definition.slice_id}"
            )

    authorized_by_dataset: dict[str, tuple[str, ...]] = {}
    for definition in registry.slice_definitions:
        for dataset_id in definition.authorized_dataset_ids:
            authorized_by_dataset.setdefault(dataset_id, ())
            authorized_by_dataset[dataset_id] = (
                *authorized_by_dataset[dataset_id],
                definition.slice_id,
            )
    for dataset_id, slice_ids in authorized_by_dataset.items():
        if corpus_registry.authorized_slices_for_dataset(dataset_id) != slice_ids:
            raise OcrSliceAuthorityValidationError(
                f"OCR corpus/slice authority binding drifted for {dataset_id}"
            )

    label_policy = registry.label_policy
    expected_label_flags = (
        True,
        False,
        False,
        True,
        True,
        False,
        True,
        False,
        False,
        False,
    )
    actual_label_flags = (
        label_policy.multi_label,
        label_policy.provider_output_may_influence_labels,
        label_policy.provider_failure_may_influence_labels,
        label_policy.slice_labels_frozen_before_provider_evaluation,
        label_policy.development_ground_truth_derived_labels_allowed,
        label_policy.sealed_holdout_ground_truth_access_allowed,
        label_policy.holdout_labels_precomputed_and_sealed_required,
        label_policy.ground_truth_text_persisted_in_public_manifest,
        label_policy.synthetic_degraded_satisfies_real_degraded,
        label_policy.unlabeled_means_clean,
    )
    if actual_label_flags != expected_label_flags:
        raise OcrSliceAuthorityValidationError("OCR slice label policy drifted")
    if (
        label_policy.label_manifest_required_fields != _LABEL_MANIFEST_FIELDS
        or label_policy.label_case_required_fields != _LABEL_CASE_FIELDS
        or label_policy.label_evidence_required_fields != _LABEL_EVIDENCE_FIELDS
        or label_policy.private_evidence_record_required_fields != _PRIVATE_EVIDENCE_RECORD_FIELDS
        or label_policy.role_count_required_fields != _ROLE_COUNT_FIELDS
        or label_policy.role_count_manifest_required_fields != _ROLE_COUNT_MANIFEST_FIELDS
        or label_policy.supported_evidence_source_kinds != (_CASE_MEMBERSHIP_EVIDENCE_SOURCE_KIND,)
        or label_policy.mutually_exclusive_slice_sets != _MUTUALLY_EXCLUSIVE_SLICE_SETS
        or label_policy.public_manifest_forbidden_fields != _PUBLIC_FORBIDDEN_FIELDS
    ):
        raise OcrSliceAuthorityValidationError("OCR slice manifest field policy drifted")

    coverage = registry.coverage_contract
    if (
        coverage.required_slices != _REQUIRED_SLICES
        or coverage.authorized_slices != _AUTHORIZED_SLICES
        or coverage.blocked_slices != _BLOCKED_SLICES
        or coverage.required_roles != _REQUIRED_ROLES
        or coverage.minimum_counts_status != "pending_dataset_authority_gates"
        or coverage.minimum_count_rule != "positive_for_each_required_role_before_promotion"
        or not coverage.missing_mandatory_slice_blocks_promotion
        or coverage.aggregate_may_mask_slice_failure
        or not coverage.per_slice_counts_required
        or not coverage.selection_and_label_manifest_hashes_required
        or not coverage.case_level_labels_hash_only
        or coverage.holdout_count_visibility != "count_and_hash_only_before_release_authorization"
    ):
        raise OcrSliceAuthorityValidationError("OCR slice coverage contract drifted")
    if (
        frozenset(coverage.authorized_slices) & frozenset(coverage.blocked_slices)
        or frozenset(coverage.authorized_slices) | frozenset(coverage.blocked_slices)
        != frozenset(coverage.required_slices)
        or not coverage.blocked_slices
    ):
        raise OcrSliceAuthorityValidationError("OCR slice coverage partition is invalid")
    if registry.nonclaims != _EXPECTED_NONCLAIMS:
        raise OcrSliceAuthorityValidationError("OCR slice authority nonclaims drifted")
    _validate_historical_newspapers_role_blocker_v1(
        slice_definitions=registry.slice_definitions,
        membership_authority=membership_authority,
    )


def load_ocr_slice_authority_registry_v1(
    path: Path = P6_Q01_SLICE01_REGISTRY_PATH,
) -> OcrSliceAuthorityRegistryV1:
    payload, _ = _read_json_object(path, label="P6-Q01 SLICE01 registry")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "authority_status",
                "case_membership_authority",
                "corpus_authority_registry_sha256",
                "coverage_contract",
                "gate_id",
                "label_policy",
                "nonclaims",
                "revision",
                "schema_version",
                "slice_definitions",
                "supplemental_authority",
            }
        ),
        label="P6-Q01 SLICE01 registry",
    )
    registry = OcrSliceAuthorityRegistryV1(
        schema_version=_expect_identifier(
            payload["schema_version"], label="registry.schema_version"
        ),
        gate_id=_expect_string(payload["gate_id"], label="registry.gate_id"),
        revision=_expect_string(payload["revision"], label="registry.revision"),
        authority_status=_expect_identifier(
            payload["authority_status"], label="registry.authority_status"
        ),
        case_membership_authority=_parse_case_membership_binding(
            payload["case_membership_authority"]
        ),
        supplemental_authority=_parse_supplemental_authority(payload["supplemental_authority"]),
        corpus_authority_registry_sha256=_expect_sha256(
            payload["corpus_authority_registry_sha256"],
            label="registry.corpus_authority_registry_sha256",
        ),
        slice_definitions=tuple(
            _parse_slice_definition(item, index=index)
            for index, item in enumerate(
                _expect_list(payload["slice_definitions"], label="registry.slice_definitions")
            )
        ),
        label_policy=_parse_label_policy(payload["label_policy"]),
        coverage_contract=_parse_coverage_contract(payload["coverage_contract"]),
        nonclaims=_expect_string_tuple(payload["nonclaims"], label="registry.nonclaims"),
    )
    return registry


def validate_ocr_slice_assignment_v1(slice_ids: tuple[str, ...]) -> tuple[str, ...]:
    if type(slice_ids) is not tuple:
        raise OcrSliceAuthorityValidationError("slice assignment must be an exact builtin tuple")
    if (
        not slice_ids
        or len(slice_ids) > len(_REQUIRED_SLICES)
        or len(slice_ids) != len(set(slice_ids))
    ):
        raise OcrSliceAuthorityValidationError(
            "slice assignment must be bounded, non-empty, and unique"
        )
    unknown = frozenset(slice_ids) - frozenset(_REQUIRED_SLICES)
    if unknown:
        raise OcrSliceAuthorityValidationError(
            f"slice assignment contains unknown slices: {sorted(unknown)}"
        )
    assignment = frozenset(slice_ids)
    for exclusive_set in _MUTUALLY_EXCLUSIVE_SLICE_SETS:
        conflicts = assignment & frozenset(exclusive_set)
        if len(conflicts) > 1:
            raise OcrSliceAuthorityValidationError(
                f"slice assignment contains mutually exclusive labels: {sorted(conflicts)}"
            )
    return tuple(slice_id for slice_id in _REQUIRED_SLICES if slice_id in assignment)


def _snapshot_labeled_cases_v1(
    values: Sequence[OcrSliceLabeledCaseV1],
) -> tuple[OcrSliceLabeledCaseV1, ...]:
    snapshot: list[OcrSliceLabeledCaseV1] = []
    for item in values:
        if len(snapshot) >= _MAX_CASES:
            raise OcrSliceAuthorityValidationError("slice label manifest is oversized")
        if type(item) is not OcrSliceLabeledCaseV1:
            raise OcrSliceAuthorityValidationError(
                "slice label manifest must contain exact OcrSliceLabeledCaseV1 values"
            )
        if type(item.slice_labels) is not tuple or any(
            type(label) is not OcrSliceLabelEvidenceV1 for label in item.slice_labels
        ):
            raise OcrSliceAuthorityValidationError(
                "slice label manifest must use exact immutable evidence shapes"
            )
        labels = tuple(
            OcrSliceLabelEvidenceV1(
                slice_id=label.slice_id,
                evidence_kind=label.evidence_kind,
                evidence_ref_sha256=label.evidence_ref_sha256,
                classifier_policy_id=label.classifier_policy_id,
            )
            for label in item.slice_labels
        )
        snapshot.append(
            OcrSliceLabeledCaseV1(
                case_id=item.case_id,
                dataset_id=item.dataset_id,
                revision_or_release=item.revision_or_release,
                source_split=item.source_split,
                source_case_ref=item.source_case_ref,
                evaluation_role=item.evaluation_role,
                input_sha256=item.input_sha256,
                ground_truth_sha256=item.ground_truth_sha256,
                slice_labels=labels,
            )
        )
    if not snapshot:
        raise OcrSliceAuthorityValidationError("slice label manifest cannot be empty")
    return tuple(snapshot)


def _snapshot_private_evidence_v1(
    values: Sequence[OcrSlicePrivateEvidenceRecordV1],
) -> tuple[OcrSlicePrivateEvidenceRecordV1, ...]:
    snapshot: list[OcrSlicePrivateEvidenceRecordV1] = []
    for item in values:
        if len(snapshot) >= _MAX_CASES * len(_REQUIRED_SLICES):
            raise OcrSliceAuthorityValidationError("private evidence inventory is oversized")
        if type(item) is not OcrSlicePrivateEvidenceRecordV1:
            raise OcrSliceAuthorityValidationError(
                "private evidence inventory must contain exact "
                "OcrSlicePrivateEvidenceRecordV1 values"
            )
        snapshot.append(
            OcrSlicePrivateEvidenceRecordV1(
                case_id=item.case_id,
                dataset_id=item.dataset_id,
                revision_or_release=item.revision_or_release,
                evaluation_role=item.evaluation_role,
                source_split=item.source_split,
                source_case_ref=item.source_case_ref,
                input_sha256=item.input_sha256,
                ground_truth_sha256=item.ground_truth_sha256,
                slice_id=item.slice_id,
                evidence_kind=item.evidence_kind,
                classifier_policy_id=item.classifier_policy_id,
                evidence_source_kind=item.evidence_source_kind,
                evidence_source_sha256=item.evidence_source_sha256,
            )
        )
    if not snapshot:
        raise OcrSliceAuthorityValidationError("private evidence inventory cannot be empty")
    return tuple(snapshot)


def _slice_policy_payload_v1(registry_payload: Mapping[str, object]) -> dict[str, object]:
    return {
        "case_membership_authority": registry_payload["case_membership_authority"],
        "coverage_contract": registry_payload["coverage_contract"],
        "gate_id": registry_payload["gate_id"],
        "label_policy": registry_payload["label_policy"],
        "revision": registry_payload["revision"],
        "schema_version": registry_payload["schema_version"],
        "slice_definitions": registry_payload["slice_definitions"],
    }


def _load_checked_in_slice_authority_v1() -> tuple[OcrSliceAuthorityRegistryV1, str, str]:
    registry = load_ocr_slice_authority_registry_v1()
    payload, raw = _read_json_object(
        P6_Q01_SLICE01_REGISTRY_PATH,
        label="P6-Q01 SLICE01 registry",
    )
    return (
        registry,
        hashlib.sha256(raw).hexdigest(),
        _canonical_json_sha256(_slice_policy_payload_v1(payload)),
    )


def load_ocr_slice_authority_binding_v1() -> tuple[OcrSliceAuthorityRegistryV1, str, str]:
    """Return the validated registry with its exact registry and policy seals."""
    return _load_checked_in_slice_authority_v1()


def resolve_ocr_dataset_slice_authority_v2(
    dataset_id: str,
) -> OcrDatasetSliceAuthorityResolutionV2:
    """Resolve current dataset authority while preserving source-specific evidence contracts."""
    try:
        authority = load_ocr_dataset_authority_binding_v2(dataset_id)
    except OcrCorpusAuthorityValidationError as exc:
        raise OcrSliceAuthorityValidationError(
            f"dataset is not an OCR authority dataset: {dataset_id}"
        ) from exc
    registry, registry_sha256, policy_sha256 = load_ocr_slice_authority_binding_v1()
    authorized_slices = tuple(
        definition.slice_id
        for definition in registry.slice_definitions
        if dataset_id in definition.authorized_dataset_ids
    )
    if type(authority) is OcrCorpusPolicyV1:
        if authority.dataset_id != "cord-v2" or authorized_slices != ("receipt",):
            raise OcrSliceAuthorityValidationError(
                f"built-in OCR dataset authority is not resolvable: {dataset_id}"
            )
        membership = registry.case_membership_authority
        evidence_contract_id = "cord_case_membership_authority_v1"
        authority_path = membership.authority_path
        authority_file_sha256 = membership.registry_sha256
        authority_semantic_sha256 = membership.authority_sha256
    elif type(authority) is OcrSupplementalAuthorityBindingV2:
        if authority.authorized_slices != authorized_slices:
            raise OcrSliceAuthorityValidationError(
                f"supplemental OCR dataset authority is not resolvable: {dataset_id}"
            )
        evidence_contract_id = authority.evidence_contract_id
        authority_path = authority.authority_path
        authority_file_sha256 = authority.authority_file_sha256
        authority_semantic_sha256 = authority.authority_semantic_sha256
    else:
        raise OcrSliceAuthorityValidationError(
            f"unsupported OCR dataset authority resolution: {dataset_id}"
        )
    return OcrDatasetSliceAuthorityResolutionV2(
        dataset_id=dataset_id,
        authorized_slices=authorized_slices,
        evidence_contract_id=evidence_contract_id,
        authority_path=authority_path,
        authority_file_sha256=authority_file_sha256,
        authority_semantic_sha256=authority_semantic_sha256,
        corpus_authority_registry_sha256=registry.corpus_authority_registry_sha256,
        slice_authority_registry_sha256=registry_sha256,
        slice_policy_sha256=policy_sha256,
    )


def _slice_label_payload_v1(label: OcrSliceLabelEvidenceV1) -> dict[str, object]:
    return {
        "classifier_policy_id": label.classifier_policy_id,
        "evidence_kind": label.evidence_kind,
        "evidence_ref_sha256": label.evidence_ref_sha256,
        "slice_id": label.slice_id,
    }


def _private_evidence_record_payload_v1(
    record: OcrSlicePrivateEvidenceRecordV1,
) -> dict[str, object]:
    return {
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "case_id": record.case_id,
        "classifier_policy_id": record.classifier_policy_id,
        "dataset_id": record.dataset_id,
        "evaluation_role": record.evaluation_role,
        "evidence_kind": record.evidence_kind,
        "evidence_source_kind": record.evidence_source_kind,
        "evidence_source_sha256": record.evidence_source_sha256,
        "ground_truth_sha256": record.ground_truth_sha256,
        "input_sha256": record.input_sha256,
        "revision_or_release": record.revision_or_release,
        "schema_version": P6_Q01_SLICE01_EVIDENCE_RECORD_SCHEMA_VERSION,
        "slice_id": record.slice_id,
        "source_case_ref": record.source_case_ref,
        "source_split": record.source_split,
    }


def build_ocr_slice_label_evidence_v1(
    record: OcrSlicePrivateEvidenceRecordV1,
) -> OcrSliceLabelEvidenceV1:
    if type(record) is not OcrSlicePrivateEvidenceRecordV1:
        raise OcrSliceAuthorityValidationError(
            "label evidence requires an exact private evidence record"
        )
    return OcrSliceLabelEvidenceV1(
        slice_id=record.slice_id,
        evidence_kind=record.evidence_kind,
        evidence_ref_sha256=_canonical_json_sha256(_private_evidence_record_payload_v1(record)),
        classifier_policy_id=record.classifier_policy_id,
    )


def _labeled_case_payload_v1(case: OcrSliceLabeledCaseV1) -> dict[str, object]:
    return {
        "case_id": case.case_id,
        "ground_truth_sha256": case.ground_truth_sha256,
        "input_sha256": case.input_sha256,
        "slice_labels": [_slice_label_payload_v1(label) for label in case.slice_labels],
        "source_case_ref": case.source_case_ref,
    }


def _resolve_selected_case_membership(
    selected_case: Mapping[str, object],
    *,
    selection_manifest: Mapping[str, object],
    membership_authority: OcrSliceCaseMembershipAuthorityV1,
) -> OcrSliceCaseMembershipCaseV1:
    case_id = _expect_identifier(selected_case["case_id"], label="selected_case.case_id")
    evaluation_role = _expect_identifier(
        selected_case["evaluation_role"],
        label="selected_case.evaluation_role",
    )
    membership_case = membership_authority.resolve(
        case_id=case_id,
        evaluation_role=evaluation_role,
    )
    selected_identity = (
        case_id,
        _expect_identifier(selected_case["dataset_id"], label="selected_case.dataset_id"),
        _expect_string(
            selected_case["revision_or_release"],
            label="selected_case.revision_or_release",
        ),
        evaluation_role,
        _expect_identifier(
            selected_case["source_split"],
            label="selected_case.source_split",
        ),
        _expect_string(
            selected_case["source_case_ref"],
            label="selected_case.source_case_ref",
        ),
        _expect_sha256(selected_case["input_sha256"], label="selected_case.input_sha256"),
        _expect_sha256(
            selected_case["ground_truth_sha256"],
            label="selected_case.ground_truth_sha256",
        ),
        tuple(
            _expect_identifier(item, label=f"selected_case.slice_ids[{index}]")
            for index, item in enumerate(
                _expect_list(selected_case["slice_ids"], label="selected_case.slice_ids")
            )
        ),
    )
    selection_manifest_sha256 = _expect_sha256(
        selection_manifest["selection_manifest_sha256"],
        label="selection_manifest.selection_manifest_sha256",
    )
    if (
        membership_case.identity() != selected_identity
        or membership_case.selection_manifest_sha256 != selection_manifest_sha256
    ):
        raise OcrSliceAuthorityValidationError(
            f"case {case_id} does not match checked-in adapter membership evidence"
        )
    return membership_case


def build_ocr_slice_private_receipt_evidence_v1(
    selection_manifest_payload: object,
) -> tuple[OcrSlicePrivateEvidenceRecordV1, ...]:
    try:
        selection = validate_ocr_selection_manifest_payload_v1(selection_manifest_payload)
    except OcrCorpusAuthorityValidationError as exc:
        raise OcrSliceAuthorityValidationError(
            "receipt evidence selection authority is invalid"
        ) from exc
    membership_authority = load_ocr_slice_case_membership_authority_v1()
    records: list[OcrSlicePrivateEvidenceRecordV1] = []
    for case_value in _expect_case_list(
        selection["cases"],
        label="selection_manifest.cases",
    ):
        case = _expect_object(case_value, label="selection_manifest.case")
        membership_case = _resolve_selected_case_membership(
            case,
            selection_manifest=selection,
            membership_authority=membership_authority,
        )
        if membership_case.slice_ids != ("receipt",):
            raise OcrSliceAuthorityValidationError(
                f"case {membership_case.case_id} is not a receipt-only membership case"
            )
        records.append(
            OcrSlicePrivateEvidenceRecordV1(
                case_id=membership_case.case_id,
                dataset_id=membership_case.dataset_id,
                revision_or_release=membership_case.revision_or_release,
                evaluation_role=membership_case.evaluation_role,
                source_split=membership_case.source_split,
                source_case_ref=membership_case.source_case_ref,
                input_sha256=membership_case.input_sha256,
                ground_truth_sha256=membership_case.ground_truth_sha256,
                slice_id="receipt",
                evidence_kind="corpus_native_domain_label",
                classifier_policy_id="cord_v2_receipt_native_v1",
                evidence_source_kind=_CASE_MEMBERSHIP_EVIDENCE_SOURCE_KIND,
                evidence_source_sha256=membership_authority.membership_authority_sha256,
            )
        )
    if not records:
        raise OcrSliceAuthorityValidationError("receipt evidence selection cannot be empty")
    return tuple(records)


def _validate_labeled_case_against_selection(
    case: OcrSliceLabeledCaseV1,
    *,
    selected_case: Mapping[str, object],
    selection_manifest: Mapping[str, object],
    registry: OcrSliceAuthorityRegistryV1,
    membership_authority: OcrSliceCaseMembershipAuthorityV1,
    evidence_by_key: Mapping[
        tuple[str, str],
        OcrSlicePrivateEvidenceRecordV1,
    ],
) -> None:
    membership_case = _resolve_selected_case_membership(
        selected_case,
        selection_manifest=selection_manifest,
        membership_authority=membership_authority,
    )
    expected_identity = (
        selected_case["case_id"],
        selected_case["dataset_id"],
        selected_case["revision_or_release"],
        selected_case["source_split"],
        selected_case["source_case_ref"],
        selected_case["evaluation_role"],
        selected_case["input_sha256"],
        selected_case["ground_truth_sha256"],
    )
    actual_identity = (
        case.case_id,
        case.dataset_id,
        case.revision_or_release,
        case.source_split,
        case.source_case_ref,
        case.evaluation_role,
        case.input_sha256,
        case.ground_truth_sha256,
    )
    if actual_identity != expected_identity:
        raise OcrSliceAuthorityValidationError(
            f"labeled case {case.case_id} does not match the sealed selection case"
        )
    label_ids = tuple(label.slice_id for label in case.slice_labels)
    canonical_label_ids = validate_ocr_slice_assignment_v1(label_ids)
    if label_ids != canonical_label_ids:
        raise OcrSliceAuthorityValidationError(
            f"labeled case {case.case_id} slice labels are not in canonical order"
        )
    selected_slice_ids = tuple(
        _expect_identifier(item, label=f"selected_case.slice_ids[{index}]")
        for index, item in enumerate(
            _expect_list(selected_case["slice_ids"], label="selected_case.slice_ids")
        )
    )
    canonical_selected_slice_ids = validate_ocr_slice_assignment_v1(selected_slice_ids)
    if canonical_label_ids != canonical_selected_slice_ids:
        raise OcrSliceAuthorityValidationError(
            f"labeled case {case.case_id} does not preserve the sealed slice assignment"
        )
    for label in case.slice_labels:
        definition = registry.slice(label.slice_id)
        if (
            definition.coverage_status != "authorized_bounded_candidate"
            or case.dataset_id not in definition.authorized_dataset_ids
        ):
            raise OcrSliceAuthorityValidationError(
                f"slice {label.slice_id} is not authorized for dataset {case.dataset_id}"
            )
        if (
            label.evidence_kind not in definition.allowed_positive_evidence_kinds
            or label.evidence_kind in definition.forbidden_evidence_kinds
        ):
            raise OcrSliceAuthorityValidationError(
                f"slice {label.slice_id} evidence kind is not authorized"
            )
        if label.classifier_policy_id != definition.classifier_policy_id:
            raise OcrSliceAuthorityValidationError(
                f"slice {label.slice_id} classifier policy drifted"
            )
        evidence_key = (case.case_id, label.slice_id)
        try:
            private_evidence = evidence_by_key[evidence_key]
        except KeyError as exc:
            raise OcrSliceAuthorityValidationError(
                f"slice {label.slice_id} has no private evidence record"
            ) from exc
        evidence_identity = (
            private_evidence.case_id,
            private_evidence.dataset_id,
            private_evidence.revision_or_release,
            private_evidence.evaluation_role,
            private_evidence.source_split,
            private_evidence.source_case_ref,
            private_evidence.input_sha256,
            private_evidence.ground_truth_sha256,
            private_evidence.slice_id,
            private_evidence.evidence_kind,
            private_evidence.classifier_policy_id,
        )
        expected_evidence_identity = (
            case.case_id,
            case.dataset_id,
            case.revision_or_release,
            case.evaluation_role,
            case.source_split,
            case.source_case_ref,
            case.input_sha256,
            case.ground_truth_sha256,
            label.slice_id,
            label.evidence_kind,
            label.classifier_policy_id,
        )
        if evidence_identity != expected_evidence_identity:
            raise OcrSliceAuthorityValidationError(
                f"slice {label.slice_id} private evidence identity drifted"
            )
        if (
            private_evidence.evidence_source_kind != _CASE_MEMBERSHIP_EVIDENCE_SOURCE_KIND
            or private_evidence.evidence_source_sha256
            != membership_authority.membership_authority_sha256
            or private_evidence.evidence_kind != "corpus_native_domain_label"
            or membership_case.identity()
            != (
                private_evidence.case_id,
                private_evidence.dataset_id,
                private_evidence.revision_or_release,
                private_evidence.evaluation_role,
                private_evidence.source_split,
                private_evidence.source_case_ref,
                private_evidence.input_sha256,
                private_evidence.ground_truth_sha256,
                (private_evidence.slice_id,),
            )
        ):
            raise OcrSliceAuthorityValidationError(
                f"slice {label.slice_id} private evidence resolver is not authorized"
            )
        expected_label = build_ocr_slice_label_evidence_v1(private_evidence)
        if label != expected_label:
            raise OcrSliceAuthorityValidationError(
                f"slice {label.slice_id} evidence reference does not resolve"
            )


def build_ocr_slice_label_manifest_v1(
    cases: Sequence[OcrSliceLabeledCaseV1],
    *,
    selection_manifest_payload: object,
    private_evidence_records: Sequence[OcrSlicePrivateEvidenceRecordV1],
) -> dict[str, object]:
    try:
        selection = validate_ocr_selection_manifest_payload_v1(selection_manifest_payload)
    except OcrCorpusAuthorityValidationError as exc:
        raise OcrSliceAuthorityValidationError(
            "slice label manifest selection authority is invalid"
        ) from exc
    registry, registry_sha256, policy_sha256 = _load_checked_in_slice_authority_v1()
    membership_authority = load_ocr_slice_case_membership_authority_v1()
    if selection["authority_registry_sha256"] not in (
        registry.corpus_authority_registry_sha256,
        P6_Q01_DATA01_LEGACY_REVISION4_AUTHORITY_REGISTRY_SHA256,
    ):
        raise OcrSliceAuthorityValidationError(
            "slice and selection corpus authority bindings do not match"
        )
    case_snapshot = _snapshot_labeled_cases_v1(cases)
    evidence_snapshot = _snapshot_private_evidence_v1(private_evidence_records)
    evidence_by_key: dict[tuple[str, str], OcrSlicePrivateEvidenceRecordV1] = {}
    for record in evidence_snapshot:
        key = (record.case_id, record.slice_id)
        if key in evidence_by_key:
            raise OcrSliceAuthorityValidationError(
                f"duplicate private evidence record for case={key[0]}, slice={key[1]}"
            )
        evidence_by_key[key] = record
    expected_evidence_keys = {
        (case.case_id, label.slice_id) for case in case_snapshot for label in case.slice_labels
    }
    if frozenset(evidence_by_key) != frozenset(expected_evidence_keys):
        raise OcrSliceAuthorityValidationError(
            "private evidence inventory has missing or unreferenced records"
        )
    selected_cases = _expect_case_list(
        selection["cases"],
        label="selection_manifest.cases",
    )
    if len(case_snapshot) != len(selected_cases):
        raise OcrSliceAuthorityValidationError(
            "slice label manifest case count does not match selection"
        )
    for case, selected_case_raw in zip(case_snapshot, selected_cases, strict=True):
        selected_case = _expect_object(selected_case_raw, label="selection_manifest.case")
        _validate_labeled_case_against_selection(
            case,
            selected_case=selected_case,
            selection_manifest=selection,
            registry=registry,
            membership_authority=membership_authority,
            evidence_by_key=evidence_by_key,
        )

    cases_payload = [_labeled_case_payload_v1(case) for case in case_snapshot]
    manifest: dict[str, object] = {
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "case_count": len(cases_payload),
        "case_set_sha256": _canonical_json_sha256(cases_payload),
        "cases": cases_payload,
        "corpus_authority_registry_sha256": registry.corpus_authority_registry_sha256,
        "dataset_id": selection["dataset_id"],
        "evaluation_role": selection["evaluation_role"],
        "revision_or_release": selection["corpus_revision_or_release"],
        "schema_version": P6_Q01_SLICE01_LABEL_MANIFEST_SCHEMA_VERSION,
        "selection_case_set_sha256": selection["case_set_sha256"],
        "selection_manifest_sha256": selection["selection_manifest_sha256"],
        "slice_authority_registry_sha256": registry_sha256,
        "slice_policy_sha256": policy_sha256,
        "source_split": selection["source_split"],
    }
    manifest["label_manifest_sha256"] = _canonical_json_sha256(manifest)
    return manifest


def _parse_slice_label_payload(
    value: object,
    *,
    case_index: int,
    label_index: int,
) -> OcrSliceLabelEvidenceV1:
    label = f"slice_label_manifest.cases[{case_index}].slice_labels[{label_index}]"
    payload = _expect_object(value, label=label)
    _expect_exact_keys(payload, expected=frozenset(_LABEL_EVIDENCE_FIELDS), label=label)
    return OcrSliceLabelEvidenceV1(
        slice_id=_expect_identifier(payload["slice_id"], label=f"{label}.slice_id"),
        evidence_kind=_expect_identifier(
            payload["evidence_kind"],
            label=f"{label}.evidence_kind",
        ),
        evidence_ref_sha256=_expect_sha256(
            payload["evidence_ref_sha256"],
            label=f"{label}.evidence_ref_sha256",
        ),
        classifier_policy_id=_expect_identifier(
            payload["classifier_policy_id"],
            label=f"{label}.classifier_policy_id",
        ),
    )


def _parse_labeled_case_payload(
    value: object,
    *,
    index: int,
    manifest: Mapping[str, object],
) -> OcrSliceLabeledCaseV1:
    label = f"slice_label_manifest.cases[{index}]"
    payload = _expect_object(value, label=label)
    _expect_exact_keys(payload, expected=frozenset(_LABEL_CASE_FIELDS), label=label)
    labels = tuple(
        _parse_slice_label_payload(item, case_index=index, label_index=label_index)
        for label_index, item in enumerate(
            _expect_list(payload["slice_labels"], label=f"{label}.slice_labels")
        )
    )
    return OcrSliceLabeledCaseV1(
        case_id=_expect_identifier(payload["case_id"], label=f"{label}.case_id"),
        dataset_id=_expect_identifier(
            manifest["dataset_id"],
            label="slice_label_manifest.dataset_id",
        ),
        revision_or_release=_expect_string(
            manifest["revision_or_release"],
            label="slice_label_manifest.revision_or_release",
        ),
        source_split=_expect_identifier(
            manifest["source_split"],
            label="slice_label_manifest.source_split",
        ),
        source_case_ref=_expect_string(
            payload["source_case_ref"],
            label=f"{label}.source_case_ref",
        ),
        evaluation_role=_expect_identifier(
            manifest["evaluation_role"],
            label="slice_label_manifest.evaluation_role",
        ),
        input_sha256=_expect_sha256(
            payload["input_sha256"],
            label=f"{label}.input_sha256",
        ),
        ground_truth_sha256=_expect_sha256(
            payload["ground_truth_sha256"],
            label=f"{label}.ground_truth_sha256",
        ),
        slice_labels=labels,
    )


def validate_ocr_slice_label_manifest_payload_v1(
    value: object,
    *,
    selection_manifest_payload: object,
    private_evidence_records: Sequence[OcrSlicePrivateEvidenceRecordV1],
) -> dict[str, object]:
    payload = _expect_object(value, label="slice_label_manifest")
    _expect_exact_keys(
        payload,
        expected=frozenset(_LABEL_MANIFEST_FIELDS),
        label="slice_label_manifest",
    )
    if (
        _expect_identifier(
            payload["schema_version"],
            label="slice_label_manifest.schema_version",
        )
        != P6_Q01_SLICE01_LABEL_MANIFEST_SCHEMA_VERSION
    ):
        raise OcrSliceAuthorityValidationError("slice label manifest schema drifted")
    if (
        _expect_string(
            payload["authority_gate_id"],
            label="slice_label_manifest.authority_gate_id",
        )
        != P6_Q01_SLICE01_GATE_ID
    ):
        raise OcrSliceAuthorityValidationError("slice label manifest authority gate drifted")
    for field in (
        "slice_authority_registry_sha256",
        "corpus_authority_registry_sha256",
        "slice_policy_sha256",
        "selection_manifest_sha256",
        "selection_case_set_sha256",
        "case_set_sha256",
        "label_manifest_sha256",
    ):
        _expect_sha256(payload[field], label=f"slice_label_manifest.{field}")
    cases_payload = _expect_case_list(
        payload["cases"],
        label="slice_label_manifest.cases",
    )
    case_count = _expect_int(
        payload["case_count"],
        label="slice_label_manifest.case_count",
        minimum=1,
        maximum=_MAX_CASES,
    )
    if case_count != len(cases_payload):
        raise OcrSliceAuthorityValidationError("slice label manifest case count drifted")
    cases = tuple(
        _parse_labeled_case_payload(item, index=index, manifest=payload)
        for index, item in enumerate(cases_payload)
    )
    expected = build_ocr_slice_label_manifest_v1(
        cases,
        selection_manifest_payload=selection_manifest_payload,
        private_evidence_records=private_evidence_records,
    )
    if payload != expected:
        raise OcrSliceAuthorityValidationError(
            "slice label manifest does not match checked-in authority or sealed selection"
        )
    return dict(payload)


def build_ocr_slice_role_count_manifest_v1(
    label_manifest_payload: object,
    *,
    selection_manifest_payload: object,
    private_evidence_records: Sequence[OcrSlicePrivateEvidenceRecordV1],
) -> dict[str, object]:
    label_manifest = validate_ocr_slice_label_manifest_payload_v1(
        label_manifest_payload,
        selection_manifest_payload=selection_manifest_payload,
        private_evidence_records=private_evidence_records,
    )
    counts_by_slice = cast("dict[str, int]", dict.fromkeys(_REQUIRED_SLICES, 0))
    for case_raw in _expect_case_list(
        label_manifest["cases"],
        label="slice_label_manifest.cases",
    ):
        case = _expect_object(case_raw, label="slice_label_manifest.case")
        for label_raw in _expect_list(
            case["slice_labels"],
            label="slice_label_manifest.case.slice_labels",
        ):
            label = _expect_object(
                label_raw,
                label="slice_label_manifest.case.slice_label",
            )
            slice_id = _expect_identifier(
                label["slice_id"],
                label="slice_label_manifest.case.slice_label.slice_id",
            )
            counts_by_slice[slice_id] += 1
    count_rows = [
        {
            "case_count": counts_by_slice[slice_id],
            "corpus_authority_registry_sha256": label_manifest["corpus_authority_registry_sha256"],
            "dataset_id": label_manifest["dataset_id"],
            "evaluation_role": label_manifest["evaluation_role"],
            "label_manifest_sha256": label_manifest["label_manifest_sha256"],
            "selection_manifest_sha256": label_manifest["selection_manifest_sha256"],
            "slice_authority_registry_sha256": label_manifest["slice_authority_registry_sha256"],
            "slice_id": slice_id,
            "slice_policy_sha256": label_manifest["slice_policy_sha256"],
        }
        for slice_id in _REQUIRED_SLICES
    ]
    manifest: dict[str, object] = {
        "authority_gate_id": P6_Q01_SLICE01_GATE_ID,
        "corpus_authority_registry_sha256": label_manifest["corpus_authority_registry_sha256"],
        "count_set_sha256": _canonical_json_sha256(count_rows),
        "counts": count_rows,
        "dataset_id": label_manifest["dataset_id"],
        "evaluation_role": label_manifest["evaluation_role"],
        "label_manifest_sha256": label_manifest["label_manifest_sha256"],
        "schema_version": P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION,
        "selection_manifest_sha256": label_manifest["selection_manifest_sha256"],
        "slice_authority_registry_sha256": label_manifest["slice_authority_registry_sha256"],
        "slice_policy_sha256": label_manifest["slice_policy_sha256"],
    }
    manifest["role_count_manifest_sha256"] = _canonical_json_sha256(manifest)
    return manifest


def _validate_role_count_row(value: object, *, index: int) -> None:
    label = f"slice_role_count_manifest.counts[{index}]"
    payload = _expect_object(value, label=label)
    _expect_exact_keys(payload, expected=frozenset(_ROLE_COUNT_FIELDS), label=label)
    _expect_identifier(payload["slice_id"], label=f"{label}.slice_id")
    _expect_identifier(payload["dataset_id"], label=f"{label}.dataset_id")
    role = _expect_identifier(payload["evaluation_role"], label=f"{label}.evaluation_role")
    if role not in _REQUIRED_ROLES:
        raise OcrSliceAuthorityValidationError(f"{label}.evaluation_role is unsupported")
    _expect_int(
        payload["case_count"],
        label=f"{label}.case_count",
        minimum=0,
        maximum=_MAX_CASES,
    )
    for field in (
        "slice_authority_registry_sha256",
        "corpus_authority_registry_sha256",
        "slice_policy_sha256",
        "selection_manifest_sha256",
        "label_manifest_sha256",
    ):
        _expect_sha256(payload[field], label=f"{label}.{field}")


def validate_ocr_slice_role_count_manifest_shape_v1(value: object) -> dict[str, object]:
    """Validate the shared role-count envelope without assuming a corpus adapter."""
    payload = _expect_object(value, label="slice_role_count_manifest")
    _expect_exact_keys(
        payload,
        expected=frozenset(_ROLE_COUNT_MANIFEST_FIELDS),
        label="slice_role_count_manifest",
    )
    if (
        _expect_identifier(
            payload["schema_version"],
            label="slice_role_count_manifest.schema_version",
        )
        != P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION
    ):
        raise OcrSliceAuthorityValidationError("slice role-count manifest schema drifted")
    if (
        _expect_string(
            payload["authority_gate_id"],
            label="slice_role_count_manifest.authority_gate_id",
        )
        != P6_Q01_SLICE01_GATE_ID
    ):
        raise OcrSliceAuthorityValidationError("slice role-count manifest authority gate drifted")
    _expect_identifier(payload["dataset_id"], label="slice_role_count_manifest.dataset_id")
    role = _expect_identifier(
        payload["evaluation_role"],
        label="slice_role_count_manifest.evaluation_role",
    )
    if role not in _REQUIRED_ROLES:
        raise OcrSliceAuthorityValidationError(
            "slice_role_count_manifest.evaluation_role is unsupported"
        )
    for field in (
        "slice_authority_registry_sha256",
        "corpus_authority_registry_sha256",
        "slice_policy_sha256",
        "selection_manifest_sha256",
        "label_manifest_sha256",
        "count_set_sha256",
        "role_count_manifest_sha256",
    ):
        _expect_sha256(payload[field], label=f"slice_role_count_manifest.{field}")
    rows = _expect_list(payload["counts"], label="slice_role_count_manifest.counts")
    for index, row in enumerate(rows):
        _validate_role_count_row(row, index=index)
    return dict(payload)


def validate_ocr_slice_role_count_manifest_payload_v1(
    value: object,
    *,
    label_manifest_payload: object,
    selection_manifest_payload: object,
    private_evidence_records: Sequence[OcrSlicePrivateEvidenceRecordV1],
) -> dict[str, object]:
    payload = validate_ocr_slice_role_count_manifest_shape_v1(value)
    expected = build_ocr_slice_role_count_manifest_v1(
        label_manifest_payload,
        selection_manifest_payload=selection_manifest_payload,
        private_evidence_records=private_evidence_records,
    )
    if payload != expected:
        raise OcrSliceAuthorityValidationError(
            "slice role-count manifest does not match its validated label evidence"
        )
    return dict(payload)


__all__ = [
    "P6_Q01_SLICE01_AUTHORITY_STATUS",
    "P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH",
    "P6_Q01_SLICE01_CASE_MEMBERSHIP_SCHEMA_VERSION",
    "P6_Q01_SLICE01_EVIDENCE_RECORD_SCHEMA_VERSION",
    "P6_Q01_SLICE01_GATE_ID",
    "P6_Q01_SLICE01_LABEL_MANIFEST_SCHEMA_VERSION",
    "P6_Q01_SLICE01_REGISTRY_PATH",
    "P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION",
    "P6_Q01_SLICE01_SCHEMA_VERSION",
    "P6_Q01_SLICE_REGISTRY_GATE_ID",
    "OcrSliceAuthorityRegistryV1",
    "OcrSliceAuthorityValidationError",
    "OcrDatasetSliceAuthorityResolutionV2",
    "OcrSliceCaseMembershipAuthorityV1",
    "OcrSliceCaseMembershipBindingV1",
    "OcrSliceCaseMembershipCaseV1",
    "OcrSliceCoverageContractV1",
    "OcrSliceDefinitionV1",
    "OcrSliceLabelEvidenceV1",
    "OcrSliceLabelPolicyV1",
    "OcrSliceLabeledCaseV1",
    "OcrSlicePrivateEvidenceRecordV1",
    "build_ocr_slice_label_evidence_v1",
    "build_ocr_slice_label_manifest_v1",
    "build_ocr_slice_private_receipt_evidence_v1",
    "build_ocr_slice_role_count_manifest_v1",
    "load_ocr_slice_authority_binding_v1",
    "load_ocr_slice_authority_registry_v1",
    "resolve_ocr_dataset_slice_authority_v2",
    "load_ocr_slice_case_membership_authority_v1",
    "load_ocr_slice_case_membership_selection_v1",
    "validate_ocr_slice_assignment_v1",
    "validate_ocr_slice_case_membership_source_v1",
    "validate_ocr_slice_label_manifest_payload_v1",
    "validate_ocr_slice_role_count_manifest_payload_v1",
    "validate_ocr_slice_role_count_manifest_shape_v1",
]
