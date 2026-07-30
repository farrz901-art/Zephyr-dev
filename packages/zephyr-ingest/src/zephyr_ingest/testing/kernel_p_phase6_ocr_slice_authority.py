from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, cast

from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    P6_Q01_DATA01_REGISTRY_PATH,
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

P6_Q01_SLICE01_GATE_ID: Final[str] = "Kernel-P-Phase6-P6-Q01-SLICE01-CONTRACT01"
P6_Q01_SLICE01_SCHEMA_VERSION: Final[str] = "kernel_p_phase6_ocr_slice_authority_registry_v1"
P6_Q01_SLICE01_AUTHORITY_STATUS: Final[str] = "contract_defined_coverage_incomplete"
P6_Q01_SLICE01_REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[5]
P6_Q01_SLICE01_REGISTRY_PATH: Final[Path] = (
    P6_Q01_SLICE01_REPOSITORY_ROOT
    / "benchmarks"
    / "registry"
    / "kernel_p_phase6_ocr_slice_authority.json"
)

_MAX_REGISTRY_BYTES: Final[int] = 256_000
_MAX_ITEMS: Final[int] = 128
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
_AUTHORIZED_SLICES: Final[tuple[str, ...]] = ("receipt",)
_BLOCKED_SLICES: Final[tuple[str, ...]] = (
    "clean",
    "degraded",
    "scan",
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
    "dataset_id",
    "revision_or_release",
    "evaluation_role",
    "source_split",
    "source_case_ref",
    "input_sha256",
    "ground_truth_sha256",
    "slice_ids",
    "label_evidence_refs",
    "classifier_policy_ids",
)
_ROLE_COUNT_FIELDS: Final[tuple[str, ...]] = (
    "slice_id",
    "dataset_id",
    "evaluation_role",
    "case_count",
    "selection_manifest_sha256",
    "label_manifest_sha256",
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


class OcrSliceAuthorityValidationError(ValueError):
    """Raised when the P6-Q01 slice authority contract is invalid."""


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise OcrSliceAuthorityValidationError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _read_json_object(path: Path, *, label: str) -> tuple[dict[str, object], bytes]:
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
            raw = stream.read(_MAX_REGISTRY_BYTES + 1)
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
    if not raw or len(raw) > _MAX_REGISTRY_BYTES:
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
    role_count_required_fields: tuple[str, ...]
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
    corpus_authority_registry_sha256: str
    slice_definitions: tuple[OcrSliceDefinitionV1, ...]
    label_policy: OcrSliceLabelPolicyV1
    coverage_contract: OcrSliceCoverageContractV1
    nonclaims: tuple[str, ...]

    def slice(self, slice_id: str) -> OcrSliceDefinitionV1:
        for definition in self.slice_definitions:
            if definition.slice_id == slice_id:
                return definition
        raise OcrSliceAuthorityValidationError(f"unknown OCR slice: {slice_id}")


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
                "label_manifest_required_fields",
                "multi_label",
                "provider_failure_may_influence_labels",
                "provider_output_may_influence_labels",
                "public_manifest_forbidden_fields",
                "role_count_required_fields",
                "sealed_holdout_ground_truth_access_allowed",
                "slice_labels_frozen_before_provider_evaluation",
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
        role_count_required_fields=_expect_string_tuple(
            payload["role_count_required_fields"],
            label="label_policy.role_count_required_fields",
        ),
        public_manifest_forbidden_fields=_expect_string_tuple(
            payload["public_manifest_forbidden_fields"],
            label="label_policy.public_manifest_forbidden_fields",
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
            "clean_v1_pending_data_gate",
            "blocked_pending_authority_data",
            (),
            ("independent_quality_annotation", "frozen_image_measurement_profile"),
            ("provider_output", "provider_error", "absence_of_degraded_label"),
        ),
        "degraded": (
            "acquisition_quality",
            "degraded_v1_pending_data_gate",
            "blocked_pending_authority_data",
            (),
            ("independent_quality_annotation", "frozen_image_measurement_profile"),
            ("provider_output", "provider_error", "synthetic_only_evidence"),
        ),
        "scan": (
            "acquisition_mode",
            "scan_v1_pending_data_gate",
            "blocked_pending_authority_data",
            (),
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
            "Chinese-script input classified from ground-truth script statistics or independent "
            "language annotation under a frozen policy"
        ),
        "english": (
            "English-language input classified from ground-truth script statistics or independent "
            "language annotation under a frozen policy"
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


def _validate_closed_policy(registry: OcrSliceAuthorityRegistryV1) -> None:
    if (
        registry.schema_version != P6_Q01_SLICE01_SCHEMA_VERSION
        or registry.gate_id != P6_Q01_SLICE01_GATE_ID
        or registry.revision != "1"
    ):
        raise OcrSliceAuthorityValidationError("OCR slice authority identity drifted")
    if registry.authority_status != P6_Q01_SLICE01_AUTHORITY_STATUS:
        raise OcrSliceAuthorityValidationError("OCR slice authority status is not fail-closed")

    _, corpus_registry_raw = _read_json_object(
        P6_Q01_DATA01_REGISTRY_PATH, label="P6-Q01 corpus authority registry"
    )
    if hashlib.sha256(corpus_registry_raw).hexdigest() != registry.corpus_authority_registry_sha256:
        raise OcrSliceAuthorityValidationError("bound OCR corpus authority bytes drifted")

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
        or label_policy.role_count_required_fields != _ROLE_COUNT_FIELDS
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


def load_ocr_slice_authority_registry_v1(
    path: Path = P6_Q01_SLICE01_REGISTRY_PATH,
) -> OcrSliceAuthorityRegistryV1:
    payload, _ = _read_json_object(path, label="P6-Q01 SLICE01 registry")
    _expect_exact_keys(
        payload,
        expected=frozenset(
            {
                "authority_status",
                "corpus_authority_registry_sha256",
                "coverage_contract",
                "gate_id",
                "label_policy",
                "nonclaims",
                "revision",
                "schema_version",
                "slice_definitions",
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
    _validate_closed_policy(registry)
    return registry


__all__ = [
    "P6_Q01_SLICE01_AUTHORITY_STATUS",
    "P6_Q01_SLICE01_GATE_ID",
    "P6_Q01_SLICE01_REGISTRY_PATH",
    "P6_Q01_SLICE01_SCHEMA_VERSION",
    "OcrSliceAuthorityRegistryV1",
    "OcrSliceAuthorityValidationError",
    "OcrSliceCoverageContractV1",
    "OcrSliceDefinitionV1",
    "OcrSliceLabelPolicyV1",
    "load_ocr_slice_authority_registry_v1",
]
