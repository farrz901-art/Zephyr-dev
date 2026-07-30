from __future__ import annotations

import json
import os
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    P6_Q01_SLICE01_AUTHORITY_STATUS,
    P6_Q01_SLICE01_GATE_ID,
    P6_Q01_SLICE01_REGISTRY_PATH,
    OcrSliceAuthorityValidationError,
    load_ocr_slice_authority_registry_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _registry_payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(P6_Q01_SLICE01_REGISTRY_PATH.read_text(encoding="utf-8")),
    )


def _write_registry(tmp_path: Path, payload: dict[str, object]) -> Path:
    path = tmp_path / "ocr-slice-authority.json"
    path.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return path


def _slice_payload(payload: dict[str, object], slice_id: str) -> dict[str, object]:
    definitions = cast("list[dict[str, object]]", payload["slice_definitions"])
    return next(item for item in definitions if item["slice_id"] == slice_id)


def test_registry_freezes_multidimensional_mandatory_slice_taxonomy() -> None:
    registry = load_ocr_slice_authority_registry_v1()

    assert registry.gate_id == P6_Q01_SLICE01_GATE_ID
    assert registry.authority_status == P6_Q01_SLICE01_AUTHORITY_STATUS
    assert tuple(item.slice_id for item in registry.slice_definitions) == (
        "clean",
        "degraded",
        "scan",
        "receipt",
        "chinese",
        "english",
        "numeric_dense",
        "mixed_language",
    )
    assert registry.label_policy.multi_label is True
    assert registry.slice("clean").axis == "acquisition_quality"
    assert registry.slice("scan").axis == "acquisition_mode"
    assert registry.slice("receipt").axis == "document_domain"
    assert registry.slice("chinese").axis == "language"
    assert registry.slice("numeric_dense").axis == "content_risk"


def test_registry_preserves_one_authorized_and_seven_blocked_slices() -> None:
    registry = load_ocr_slice_authority_registry_v1()
    coverage = registry.coverage_contract

    assert coverage.authorized_slices == ("receipt",)
    assert coverage.blocked_slices == (
        "clean",
        "degraded",
        "scan",
        "chinese",
        "english",
        "numeric_dense",
        "mixed_language",
    )
    assert registry.slice("receipt").coverage_status == "authorized_bounded_candidate"
    assert registry.slice("receipt").authorized_dataset_ids == ("cord-v2",)
    assert all(
        registry.slice(slice_id).coverage_status == "blocked_pending_authority_data"
        and not registry.slice(slice_id).authorized_dataset_ids
        for slice_id in coverage.blocked_slices
    )
    assert coverage.missing_mandatory_slice_blocks_promotion is True
    assert coverage.aggregate_may_mask_slice_failure is False


def test_registry_forbids_provider_derived_and_inferred_clean_labels() -> None:
    policy = load_ocr_slice_authority_registry_v1().label_policy

    assert policy.provider_output_may_influence_labels is False
    assert policy.provider_failure_may_influence_labels is False
    assert policy.slice_labels_frozen_before_provider_evaluation is True
    assert policy.unlabeled_means_clean is False
    assert "absence_of_degraded_label" in (
        load_ocr_slice_authority_registry_v1().slice("clean").forbidden_evidence_kinds
    )


def test_registry_forbids_synthetic_only_degraded_authority() -> None:
    registry = load_ocr_slice_authority_registry_v1()

    assert registry.label_policy.synthetic_degraded_satisfies_real_degraded is False
    assert "synthetic_only_evidence" in registry.slice("degraded").forbidden_evidence_kinds
    assert registry.slice("degraded").allowed_positive_evidence_kinds == (
        "independent_quality_annotation",
        "frozen_image_measurement_profile",
    )


def test_registry_freezes_hash_only_holdout_and_role_count_boundary() -> None:
    registry = load_ocr_slice_authority_registry_v1()
    label_policy = registry.label_policy
    coverage = registry.coverage_contract

    assert label_policy.sealed_holdout_ground_truth_access_allowed is False
    assert label_policy.holdout_labels_precomputed_and_sealed_required is True
    assert label_policy.ground_truth_text_persisted_in_public_manifest is False
    assert coverage.case_level_labels_hash_only is True
    assert coverage.holdout_count_visibility == ("count_and_hash_only_before_release_authorization")
    assert coverage.required_roles == ("calibration", "candidate", "holdout")
    assert label_policy.role_count_required_fields == (
        "slice_id",
        "dataset_id",
        "evaluation_role",
        "case_count",
        "selection_manifest_sha256",
        "label_manifest_sha256",
    )


def test_registry_blocks_private_and_provider_material_from_public_manifest() -> None:
    policy = load_ocr_slice_authority_registry_v1().label_policy

    assert policy.public_manifest_forbidden_fields == (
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
    assert "ground_truth_sha256" in policy.label_manifest_required_fields
    assert "label_evidence_refs" in policy.label_manifest_required_fields
    assert "classifier_policy_ids" in policy.label_manifest_required_fields


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("provider_output_may_influence_labels", True),
        ("provider_failure_may_influence_labels", True),
        ("slice_labels_frozen_before_provider_evaluation", False),
        ("sealed_holdout_ground_truth_access_allowed", True),
        ("holdout_labels_precomputed_and_sealed_required", False),
        ("ground_truth_text_persisted_in_public_manifest", True),
        ("synthetic_degraded_satisfies_real_degraded", True),
        ("unlabeled_means_clean", True),
    ],
)
def test_registry_rejects_label_policy_elevation(
    tmp_path: Path,
    field: str,
    value: bool,
) -> None:
    payload = _registry_payload()
    policy = cast("dict[str, object]", payload["label_policy"])
    policy[field] = value

    with pytest.raises(OcrSliceAuthorityValidationError, match="label policy drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_slice_coverage_elevation(tmp_path: Path) -> None:
    payload = _registry_payload()
    chinese = _slice_payload(payload, "chinese")
    chinese["coverage_status"] = "authorized_bounded_candidate"
    chinese["authorized_dataset_ids"] = ["cord-v2"]

    with pytest.raises(OcrSliceAuthorityValidationError, match="slice policy drifted for chinese"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    coverage = cast("dict[str, object]", payload["coverage_contract"])
    coverage["authorized_slices"] = ["receipt", "chinese"]
    coverage["blocked_slices"] = [
        "clean",
        "degraded",
        "scan",
        "english",
        "numeric_dense",
        "mixed_language",
    ]
    with pytest.raises(OcrSliceAuthorityValidationError, match="coverage contract drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_provider_evidence_or_definition_drift(tmp_path: Path) -> None:
    payload = _registry_payload()
    numeric = _slice_payload(payload, "numeric_dense")
    numeric["allowed_positive_evidence_kinds"] = ["provider_numeric_output"]

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="slice policy drifted for numeric_dense",
    ):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    clean = _slice_payload(payload, "clean")
    clean["definition"] = "anything not explicitly marked degraded"
    with pytest.raises(OcrSliceAuthorityValidationError, match="slice definition drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_aggregate_masking_and_missing_slice_relaxation(tmp_path: Path) -> None:
    payload = _registry_payload()
    coverage = cast("dict[str, object]", payload["coverage_contract"])
    coverage["aggregate_may_mask_slice_failure"] = True

    with pytest.raises(OcrSliceAuthorityValidationError, match="coverage contract drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    coverage = cast("dict[str, object]", payload["coverage_contract"])
    coverage["missing_mandatory_slice_blocks_promotion"] = False
    with pytest.raises(OcrSliceAuthorityValidationError, match="coverage contract drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_taxonomy_reorder_unknown_keys_and_nonclaims(tmp_path: Path) -> None:
    payload = _registry_payload()
    definitions = cast("list[dict[str, object]]", payload["slice_definitions"])
    definitions[0], definitions[1] = definitions[1], definitions[0]
    with pytest.raises(OcrSliceAuthorityValidationError, match="inventory drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    payload["quality_ready"] = True
    with pytest.raises(OcrSliceAuthorityValidationError, match="keys drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    payload["nonclaims"] = ["phase6_complete_not_claimed"]
    with pytest.raises(OcrSliceAuthorityValidationError, match="nonclaims drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_corpus_authority_binding_drift(tmp_path: Path) -> None:
    payload = _registry_payload()
    payload["corpus_authority_registry_sha256"] = "0" * 64

    with pytest.raises(OcrSliceAuthorityValidationError, match="corpus authority bytes drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))


def test_registry_rejects_duplicate_keys_links_and_oversized_input(tmp_path: Path) -> None:
    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"a","schema_version":"b"}\n', encoding="utf-8")
    with pytest.raises(OcrSliceAuthorityValidationError, match="duplicate JSON key"):
        load_ocr_slice_authority_registry_v1(duplicate)

    source = _write_registry(tmp_path, _registry_payload())
    hardlink = tmp_path / "hardlink.json"
    try:
        os.link(source, hardlink)
    except OSError:
        pass
    else:
        with pytest.raises(OcrSliceAuthorityValidationError, match="single-link regular file"):
            load_ocr_slice_authority_registry_v1(hardlink)

    symlink = tmp_path / "symlink.json"
    try:
        symlink.symlink_to(source)
    except OSError:
        pass
    else:
        with pytest.raises(OcrSliceAuthorityValidationError, match="single-link regular file"):
            load_ocr_slice_authority_registry_v1(symlink)

    oversized = tmp_path / "oversized.json"
    oversized.write_bytes(b"{" + b" " * 256_001 + b"}")
    with pytest.raises(OcrSliceAuthorityValidationError, match="invalid byte size"):
        load_ocr_slice_authority_registry_v1(oversized)


def test_registry_keeps_quality_promotion_and_phase6_nonclaims() -> None:
    registry = load_ocr_slice_authority_registry_v1()

    assert registry.nonclaims == (
        "mandatory_slice_coverage_complete_not_claimed",
        "ocr_provider_quality_not_claimed",
        "ocr_provider_promotion_not_claimed",
        "thresholds_frozen_not_claimed",
        "holdout_evaluated_not_claimed",
        "production_readiness_not_claimed",
        "phase6_complete_not_claimed",
    )
