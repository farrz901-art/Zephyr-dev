from __future__ import annotations

import hashlib
import json
import os
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    P6_Q01_DATA01_CORD_SELECTOR_ID,
    OcrCaseCandidateV1,
    build_ocr_selection_manifest_v1,
    select_ocr_cases_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    P6_Q01_SLICE01_AUTHORITY_STATUS,
    P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH,
    P6_Q01_SLICE01_CASE_MEMBERSHIP_SCHEMA_VERSION,
    P6_Q01_SLICE01_EVIDENCE_RECORD_SCHEMA_VERSION,
    P6_Q01_SLICE01_GATE_ID,
    P6_Q01_SLICE01_LABEL_MANIFEST_SCHEMA_VERSION,
    P6_Q01_SLICE01_REGISTRY_PATH,
    P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION,
    P6_Q01_SLICE_REGISTRY_GATE_ID,
    OcrSliceAuthorityRegistryV1,
    OcrSliceAuthorityValidationError,
    OcrSliceDefinitionV1,
    OcrSliceLabeledCaseV1,
    OcrSlicePrivateEvidenceRecordV1,
    build_ocr_slice_label_evidence_v1,
    build_ocr_slice_label_manifest_v1,
    build_ocr_slice_private_receipt_evidence_v1,
    build_ocr_slice_role_count_manifest_v1,
    load_ocr_slice_authority_registry_v1,
    load_ocr_slice_case_membership_authority_v1,
    load_ocr_slice_case_membership_selection_v1,
    resolve_ocr_dataset_slice_authority_v2,
    validate_ocr_slice_assignment_v1,
    validate_ocr_slice_case_membership_source_v1,
    validate_ocr_slice_label_manifest_payload_v1,
    validate_ocr_slice_role_count_manifest_payload_v1,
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


def _membership_payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH.read_text(encoding="utf-8")),
    )


def _write_membership(tmp_path: Path, payload: dict[str, object]) -> Path:
    path = tmp_path / "ocr-slice-case-membership.json"
    path.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return path


def _slice_payload(payload: dict[str, object], slice_id: str) -> dict[str, object]:
    definitions = cast("list[dict[str, object]]", payload["slice_definitions"])
    return next(item for item in definitions if item["slice_id"] == slice_id)


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def test_current_dataset_authority_resolver_is_exact_and_source_specific() -> None:
    cord = resolve_ocr_dataset_slice_authority_v2("cord-v2")
    scan = resolve_ocr_dataset_slice_authority_v2("ocr-d-gt-vd-sbb")
    puredoc = resolve_ocr_dataset_slice_authority_v2("puredocbench-v1.0")

    assert (cord.authorized_slices, cord.evidence_contract_id) == (
        ("receipt",),
        "cord_case_membership_authority_v1",
    )
    assert (scan.authorized_slices, scan.evidence_contract_id) == (
        ("scan",),
        "ocrd_scan_authority_v1",
    )
    assert (puredoc.authorized_slices, puredoc.evidence_contract_id) == (
        ("clean", "degraded"),
        "puredocbench_slice_authority_receipt_v1",
    )
    assert puredoc.authority_path.endswith(
        "kernel_p_phase6_puredocbench_slice_authority_receipt.json"
    )
    assert puredoc.authority_file_sha256 == (
        "07564f3dbd1a36849fcedc5cbd58986ec59efc4c9626e7332b96b3180abab385"
    )
    assert puredoc.authority_semantic_sha256 == (
        "6ba64bbc4be2f47457907d2d36c04646f5870769f2c21e15a8b867bbc9cb6532"
    )
    assert (
        len(
            {
                cord.corpus_authority_registry_sha256,
                scan.corpus_authority_registry_sha256,
                puredoc.corpus_authority_registry_sha256,
            }
        )
        == 1
    )
    assert (
        len(
            {
                cord.slice_authority_registry_sha256,
                scan.slice_authority_registry_sha256,
                puredoc.slice_authority_registry_sha256,
            }
        )
        == 1
    )
    assert (
        len(
            {
                cord.slice_policy_sha256,
                scan.slice_policy_sha256,
                puredoc.slice_policy_sha256,
            }
        )
        == 1
    )


def test_current_dataset_authority_resolver_rejects_non_authoritative_dataset() -> None:
    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="not an OCR authority dataset",
    ):
        resolve_ocr_dataset_slice_authority_v2("doclaynet")


def _selection_labeled_case_and_evidence() -> tuple[
    dict[str, object],
    OcrSliceLabeledCaseV1,
    OcrSlicePrivateEvidenceRecordV1,
]:
    selection_manifest = load_ocr_slice_case_membership_selection_v1("candidate")
    selected_cases = cast("list[dict[str, object]]", selection_manifest["cases"])
    selected = selected_cases[0]
    evidence = build_ocr_slice_private_receipt_evidence_v1(selection_manifest)[0]
    labeled_case = OcrSliceLabeledCaseV1(
        case_id=cast("str", selected["case_id"]),
        dataset_id=cast("str", selected["dataset_id"]),
        revision_or_release=cast("str", selected["revision_or_release"]),
        source_split=cast("str", selected["source_split"]),
        source_case_ref=cast("str", selected["source_case_ref"]),
        evaluation_role=cast("str", selected["evaluation_role"]),
        input_sha256=cast("str", selected["input_sha256"]),
        ground_truth_sha256=cast("str", selected["ground_truth_sha256"]),
        slice_labels=(build_ocr_slice_label_evidence_v1(evidence),),
    )
    return selection_manifest, labeled_case, evidence


def _json_clone(value: dict[str, object]) -> dict[str, object]:
    return cast("dict[str, object]", json.loads(json.dumps(value)))


def test_registry_freezes_multidimensional_mandatory_slice_taxonomy() -> None:
    registry = load_ocr_slice_authority_registry_v1()

    assert registry.gate_id == P6_Q01_SLICE_REGISTRY_GATE_ID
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
    assert registry.label_policy.mutually_exclusive_slice_sets == (
        ("clean", "degraded"),
        ("chinese", "english", "mixed_language"),
    )
    assert registry.slice("clean").axis == "acquisition_quality"
    assert registry.slice("scan").axis == "acquisition_mode"
    assert registry.slice("receipt").axis == "document_domain"
    assert registry.slice("chinese").axis == "language"
    assert registry.slice("numeric_dense").axis == "content_risk"


def test_registry_reconciles_quality_scan_and_receipt_slices() -> None:
    registry = load_ocr_slice_authority_registry_v1()
    coverage = registry.coverage_contract

    assert coverage.authorized_slices == ("clean", "degraded", "scan", "receipt")
    assert coverage.blocked_slices == (
        "chinese",
        "english",
        "numeric_dense",
        "mixed_language",
    )
    assert registry.slice("receipt").coverage_status == "authorized_bounded_candidate"
    assert registry.slice("receipt").authorized_dataset_ids == ("cord-v2",)
    assert registry.slice("scan").coverage_status == "authorized_bounded_candidate"
    assert registry.slice("scan").authorized_dataset_ids == ("ocr-d-gt-vd-sbb",)
    assert registry.slice("clean").coverage_status == "authorized_bounded_candidate"
    assert registry.slice("clean").authorized_dataset_ids == ("puredocbench-v1.0",)
    assert registry.slice("degraded").coverage_status == "authorized_bounded_candidate"
    assert registry.slice("degraded").authorized_dataset_ids == ("puredocbench-v1.0",)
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
        "publisher_real_capture_chain_metadata",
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
        "slice_authority_registry_sha256",
        "corpus_authority_registry_sha256",
        "slice_policy_sha256",
        "selection_manifest_sha256",
        "label_manifest_sha256",
    )
    assert label_policy.role_count_manifest_required_fields == (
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
    assert "slice_authority_registry_sha256" in policy.label_manifest_required_fields
    assert "corpus_authority_registry_sha256" in policy.label_manifest_required_fields
    assert "slice_policy_sha256" in policy.label_manifest_required_fields
    assert policy.label_case_required_fields == (
        "case_id",
        "source_case_ref",
        "input_sha256",
        "ground_truth_sha256",
        "slice_labels",
    )
    assert policy.label_evidence_required_fields == (
        "slice_id",
        "evidence_kind",
        "evidence_ref_sha256",
        "classifier_policy_id",
    )
    assert policy.private_evidence_record_required_fields == (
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
    assert policy.supported_evidence_source_kinds == ("cord_adapter_case_membership_authority",)


def test_registry_language_definitions_match_mutual_exclusion_policy() -> None:
    registry = load_ocr_slice_authority_registry_v1()

    assert "does not satisfy mixed-language criteria" in registry.slice("chinese").definition
    assert "does not satisfy mixed-language criteria" in registry.slice("english").definition
    assert "multiple language or script groups" in registry.slice("mixed_language").definition


def test_checked_in_case_membership_is_real_adapter_derived_and_holdout_closed() -> None:
    registry = load_ocr_slice_authority_registry_v1()
    binding = registry.case_membership_authority
    authority = load_ocr_slice_case_membership_authority_v1()

    assert P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH.is_file()
    assert authority.schema_version == P6_Q01_SLICE01_CASE_MEMBERSHIP_SCHEMA_VERSION
    assert authority.adapter_manifest_sha256 == binding.adapter_manifest_sha256
    assert authority.membership_authority_sha256 == binding.authority_sha256
    assert authority.source_evidence_sha256 == binding.source_evidence_sha256
    assert authority.corpus_file_manifest_sha256 == binding.corpus_file_manifest_sha256
    assert authority.candidate_count == 900
    assert authority.membership_case_count == 2
    assert tuple(case.evaluation_role for case in authority.cases) == (
        "calibration",
        "candidate",
    )
    assert binding.authorized_evaluation_roles == ("calibration", "candidate")
    assert binding.holdout_membership_status == "not_authorized"
    with pytest.raises(OcrSliceAuthorityValidationError, match="no checked-in case membership"):
        load_ocr_slice_case_membership_selection_v1("holdout")


def test_registry_rejects_case_membership_binding_drift(tmp_path: Path) -> None:
    payload = _registry_payload()
    binding = cast("dict[str, object]", payload["case_membership_authority"])
    binding["adapter_manifest_sha256"] = "0" * 64

    with pytest.raises(OcrSliceAuthorityValidationError, match="membership binding drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))


def test_case_membership_source_rejects_unapproved_evidence_bytes(tmp_path: Path) -> None:
    source = tmp_path / "adapter-evidence.json"
    source.write_text('{"adapter_manifest_sha256":"' + "0" * 64 + '"}\n', encoding="utf-8")

    with pytest.raises(OcrSliceAuthorityValidationError, match="source evidence bytes drifted"):
        validate_ocr_slice_case_membership_source_v1(
            source,
            corpus_root=tmp_path,
            external_runtime_root=tmp_path,
            work_root=tmp_path,
        )


@pytest.mark.auth_local_real
def test_real_case_membership_source_reconstructs_checked_in_authority(
    tmp_path: Path,
) -> None:
    corpus_root_raw = os.environ.get("ZEPHYR_P6_Q01_CORD_CORPUS_ROOT")
    runtime_root_raw = os.environ.get("ZEPHYR_P6_Q01_ADAPTER_RUNTIME_ROOT")
    source_evidence_raw = os.environ.get("ZEPHYR_P6_Q01_SLICE_MEMBERSHIP_EVIDENCE_PATH")
    if corpus_root_raw is None or runtime_root_raw is None or source_evidence_raw is None:
        pytest.skip("real slice membership proof requires explicit external runtime opt-in")

    authority = validate_ocr_slice_case_membership_source_v1(
        Path(source_evidence_raw),
        corpus_root=Path(corpus_root_raw),
        external_runtime_root=Path(runtime_root_raw),
        work_root=tmp_path,
    )

    assert authority == load_ocr_slice_case_membership_authority_v1()
    assert authority.membership_case_count == 2
    assert tuple(case.evaluation_role for case in authority.cases) == (
        "calibration",
        "candidate",
    )


@pytest.mark.parametrize(
    "tamper",
    ["source_evidence_sha256", "membership_authority_sha256", "source_case_ref", "unknown_key"],
)
def test_case_membership_authority_rejects_content_or_schema_tamper(
    tmp_path: Path,
    tamper: str,
) -> None:
    payload = _membership_payload()
    if tamper == "source_evidence_sha256":
        adapter = cast("dict[str, object]", payload["adapter_evidence"])
        adapter["source_evidence_sha256"] = "0" * 64
    elif tamper == "membership_authority_sha256":
        payload["membership_authority_sha256"] = "0" * 64
    elif tamper == "source_case_ref":
        selections = cast("list[dict[str, object]]", payload["selection_manifests"])
        cases = cast("list[dict[str, object]]", selections[1]["cases"])
        cases[0]["source_case_ref"] = (
            "data/validation-00000-of-00001-cc3c5779fe22e8ca.parquet#row=999999999"
        )
    else:
        payload["trusted"] = True

    with pytest.raises(OcrSliceAuthorityValidationError):
        load_ocr_slice_case_membership_authority_v1(_write_membership(tmp_path, payload))


def test_case_membership_authority_rejects_whitespace_byte_drift(tmp_path: Path) -> None:
    path = tmp_path / "ocr-slice-case-membership.json"
    path.write_bytes(P6_Q01_SLICE01_CASE_MEMBERSHIP_PATH.read_bytes() + b"\n")

    with pytest.raises(OcrSliceAuthorityValidationError, match="registry bytes drifted"):
        load_ocr_slice_case_membership_authority_v1(path)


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
    coverage["authorized_slices"] = ["clean", "degraded", "scan", "receipt", "chinese"]
    coverage["blocked_slices"] = [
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


def test_registry_rejects_private_evidence_or_role_count_policy_drift(
    tmp_path: Path,
) -> None:
    payload = _registry_payload()
    policy = cast("dict[str, object]", payload["label_policy"])
    policy["supported_evidence_source_kinds"] = ["provider_output"]
    with pytest.raises(OcrSliceAuthorityValidationError, match="manifest field policy drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    policy = cast("dict[str, object]", payload["label_policy"])
    fields = cast("list[str]", policy["private_evidence_record_required_fields"])
    fields.remove("evidence_source_sha256")
    with pytest.raises(OcrSliceAuthorityValidationError, match="manifest field policy drifted"):
        load_ocr_slice_authority_registry_v1(_write_registry(tmp_path, payload))

    payload = _registry_payload()
    policy = cast("dict[str, object]", payload["label_policy"])
    role_fields = cast("list[str]", policy["role_count_manifest_required_fields"])
    role_fields.remove("role_count_manifest_sha256")
    with pytest.raises(OcrSliceAuthorityValidationError, match="manifest field policy drifted"):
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


@pytest.mark.parametrize(
    "slice_ids",
    [
        ("clean", "degraded"),
        ("chinese", "english"),
        ("chinese", "mixed_language"),
        ("english", "mixed_language"),
    ],
)
def test_slice_assignment_rejects_same_axis_conflicts(
    slice_ids: tuple[str, ...],
) -> None:
    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="mutually exclusive labels",
    ):
        validate_ocr_slice_assignment_v1(slice_ids)


def test_slice_assignment_allows_explicit_cross_axis_multi_labels() -> None:
    assert validate_ocr_slice_assignment_v1(
        ("degraded", "scan", "receipt", "chinese", "numeric_dense")
    ) == ("degraded", "scan", "receipt", "chinese", "numeric_dense")
    assert validate_ocr_slice_assignment_v1(("receipt", "scan")) == (
        "scan",
        "receipt",
    )


def test_label_manifest_binds_selection_slice_corpus_policy_and_case_seals() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()

    payload = build_ocr_slice_label_manifest_v1(
        (labeled_case,),
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )

    assert payload["schema_version"] == P6_Q01_SLICE01_LABEL_MANIFEST_SCHEMA_VERSION
    assert payload["authority_gate_id"] == P6_Q01_SLICE01_GATE_ID
    assert payload["selection_manifest_sha256"] == selection["selection_manifest_sha256"]
    assert payload["selection_case_set_sha256"] == selection["case_set_sha256"]
    assert payload["corpus_authority_registry_sha256"] == (
        load_ocr_slice_authority_registry_v1().corpus_authority_registry_sha256
    )
    assert payload["corpus_authority_registry_sha256"] != selection["authority_registry_sha256"]
    assert (
        payload["slice_authority_registry_sha256"]
        == hashlib.sha256(P6_Q01_SLICE01_REGISTRY_PATH.read_bytes()).hexdigest()
    )
    assert all(
        len(cast("str", payload[field])) == 64
        for field in (
            "slice_policy_sha256",
            "case_set_sha256",
            "label_manifest_sha256",
        )
    )
    encoded = json.dumps(payload, ensure_ascii=True, sort_keys=True)
    assert "receipt-ground-truth" not in encoded
    assert "provider_output" not in encoded
    assert (
        validate_ocr_slice_label_manifest_payload_v1(
            payload,
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )
        == payload
    )


@pytest.mark.parametrize("tamper", ["source_ref", "input_sha256", "ground_truth_sha256"])
def test_label_manifest_rejects_selection_case_absent_from_adapter_membership(
    tamper: str,
) -> None:
    valid_selection = load_ocr_slice_case_membership_selection_v1("candidate")
    valid_case = cast("list[dict[str, object]]", valid_selection["cases"])[0]
    source_case_ref = cast("str", valid_case["source_case_ref"])
    input_sha256 = cast("str", valid_case["input_sha256"])
    ground_truth_sha256 = cast("str", valid_case["ground_truth_sha256"])
    if tamper == "source_ref":
        source_case_ref = "data/validation-00000-of-00001-cc3c5779fe22e8ca.parquet#row=999999999"
    elif tamper == "input_sha256":
        input_sha256 = _sha("fabricated-input-not-in-corpus")
    else:
        ground_truth_sha256 = _sha("fabricated-ground-truth-not-in-corpus")
    candidate = OcrCaseCandidateV1(
        dataset_id="cord-v2",
        revision_or_release=cast("str", valid_case["revision_or_release"]),
        source_split="validation",
        source_case_ref=source_case_ref,
        input_sha256=input_sha256,
        ground_truth_sha256=ground_truth_sha256,
        slice_ids=("receipt",),
    )
    selected = select_ocr_cases_v1(
        (candidate,),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )[0]
    selection = build_ocr_selection_manifest_v1(
        (selected,),
        selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
    )
    authority = load_ocr_slice_case_membership_authority_v1()
    evidence = OcrSlicePrivateEvidenceRecordV1(
        case_id=selected.case_id,
        dataset_id=selected.dataset_id,
        revision_or_release=selected.revision_or_release,
        source_split=selected.source_split,
        source_case_ref=selected.source_case_ref,
        evaluation_role=selected.evaluation_role,
        input_sha256=selected.input_sha256,
        ground_truth_sha256=selected.ground_truth_sha256,
        slice_id="receipt",
        evidence_kind="corpus_native_domain_label",
        classifier_policy_id="cord_v2_receipt_native_v1",
        evidence_source_kind="cord_adapter_case_membership_authority",
        evidence_source_sha256=authority.membership_authority_sha256,
    )
    labeled_case = OcrSliceLabeledCaseV1(
        case_id=selected.case_id,
        dataset_id=selected.dataset_id,
        revision_or_release=selected.revision_or_release,
        source_split=selected.source_split,
        source_case_ref=selected.source_case_ref,
        evaluation_role=selected.evaluation_role,
        input_sha256=selected.input_sha256,
        ground_truth_sha256=selected.ground_truth_sha256,
        slice_labels=(build_ocr_slice_label_evidence_v1(evidence),),
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="checked-in (adapter membership evidence|membership authority)",
    ):
        build_ocr_slice_label_manifest_v1(
            (labeled_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )


def test_private_evidence_record_derives_ref_and_stays_out_of_public_manifest() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()

    payload = build_ocr_slice_label_manifest_v1(
        (labeled_case,),
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )
    encoded = json.dumps(payload, ensure_ascii=True, sort_keys=True)

    assert P6_Q01_SLICE01_EVIDENCE_RECORD_SCHEMA_VERSION not in encoded
    assert evidence.evidence_source_kind not in encoded
    assert evidence.evidence_source_sha256 not in encoded
    assert labeled_case.slice_labels[0].evidence_ref_sha256 != "0" * 64
    assert build_ocr_slice_label_evidence_v1(evidence) == labeled_case.slice_labels[0]


def test_label_manifest_rejects_unresolved_all_zero_evidence_ref() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    forged_label = replace(
        labeled_case.slice_labels[0],
        evidence_ref_sha256="0" * 64,
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="evidence reference does not resolve",
    ):
        build_ocr_slice_label_manifest_v1(
            (replace(labeled_case, slice_labels=(forged_label,)),),
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("input_sha256", "0" * 64, "private evidence identity drifted"),
        (
            "evidence_source_kind",
            "provider_output",
            "private evidence resolver is not authorized",
        ),
        (
            "evidence_source_sha256",
            "0" * 64,
            "private evidence resolver is not authorized",
        ),
    ],
)
def test_label_manifest_rejects_private_evidence_identity_or_resolver_drift(
    field: str,
    value: str,
    message: str,
) -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    forged_evidence = replace(evidence, **{field: value})
    forged_case = replace(
        labeled_case,
        slice_labels=(build_ocr_slice_label_evidence_v1(forged_evidence),),
    )

    with pytest.raises(OcrSliceAuthorityValidationError, match=message):
        build_ocr_slice_label_manifest_v1(
            (forged_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(forged_evidence,),
        )


def test_label_manifest_rejects_missing_duplicate_or_unreferenced_private_evidence() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()

    with pytest.raises(OcrSliceAuthorityValidationError, match="cannot be empty"):
        build_ocr_slice_label_manifest_v1(
            (labeled_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(),
        )
    with pytest.raises(OcrSliceAuthorityValidationError, match="duplicate private evidence"):
        build_ocr_slice_label_manifest_v1(
            (labeled_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(evidence, evidence),
        )
    unreferenced = replace(
        evidence,
        case_id="cord-v2-unreferenced",
    )
    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="missing or unreferenced",
    ):
        build_ocr_slice_label_manifest_v1(
            (labeled_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(evidence, unreferenced),
        )


def test_unimplemented_independent_annotation_resolver_fails_closed() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    annotation = replace(
        evidence,
        evidence_kind="independent_document_annotation",
        evidence_source_kind="independent_annotation_manifest",
        evidence_source_sha256=_sha("private-annotation-manifest"),
    )
    labeled_case = replace(
        labeled_case,
        slice_labels=(build_ocr_slice_label_evidence_v1(annotation),),
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="private evidence resolver is not authorized",
    ):
        build_ocr_slice_label_manifest_v1(
            (labeled_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(annotation,),
        )


def test_role_count_manifest_is_derived_from_validated_label_evidence() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    label_manifest = build_ocr_slice_label_manifest_v1(
        (labeled_case,),
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )

    payload = build_ocr_slice_role_count_manifest_v1(
        label_manifest,
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )
    rows = cast("list[dict[str, object]]", payload["counts"])
    counts = {cast("str", row["slice_id"]): row["case_count"] for row in rows}

    assert payload["schema_version"] == P6_Q01_SLICE01_ROLE_COUNT_SCHEMA_VERSION
    assert tuple(counts) == (
        "clean",
        "degraded",
        "scan",
        "receipt",
        "chinese",
        "english",
        "numeric_dense",
        "mixed_language",
    )
    assert counts["receipt"] == 1
    assert all(counts[slice_id] == 0 for slice_id in counts if slice_id != "receipt")
    assert (
        validate_ocr_slice_role_count_manifest_payload_v1(
            payload,
            label_manifest_payload=label_manifest,
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )
        == payload
    )


@pytest.mark.parametrize(
    "target",
    ["case_count", "count_set_sha256", "role_count_manifest_sha256"],
)
def test_role_count_manifest_rejects_count_or_seal_tamper(target: str) -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    label_manifest = build_ocr_slice_label_manifest_v1(
        (labeled_case,),
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )
    valid = build_ocr_slice_role_count_manifest_v1(
        label_manifest,
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )
    forged = _json_clone(valid)
    if target == "case_count":
        rows = cast("list[dict[str, object]]", forged["counts"])
        receipt = next(row for row in rows if row["slice_id"] == "receipt")
        receipt["case_count"] = 0
    else:
        forged[target] = "0" * 64

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="does not match its validated label evidence",
    ):
        validate_ocr_slice_role_count_manifest_payload_v1(
            forged,
            label_manifest_payload=label_manifest,
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("evidence_kind", "provider_output", "evidence kind is not authorized"),
        (
            "classifier_policy_id",
            "forged_receipt_policy_v1",
            "classifier policy drifted",
        ),
    ],
)
def test_label_manifest_rejects_provider_or_classifier_derived_labels(
    field: str,
    value: str,
    message: str,
) -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    label = labeled_case.slice_labels[0]
    forged_label = replace(label, **{field: value})
    forged_case = replace(labeled_case, slice_labels=(forged_label,))

    with pytest.raises(OcrSliceAuthorityValidationError, match=message):
        build_ocr_slice_label_manifest_v1(
            (forged_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )


def test_label_manifest_rejects_blocked_or_selection_mismatched_slice() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    english_evidence = replace(
        evidence,
        slice_id="english",
        evidence_kind="ground_truth_script_statistics",
        classifier_policy_id="english_v1_pending_data_gate",
    )
    forged_case = replace(
        labeled_case,
        slice_labels=(build_ocr_slice_label_evidence_v1(english_evidence),),
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="sealed slice assignment",
    ):
        build_ocr_slice_label_manifest_v1(
            (forged_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(english_evidence,),
        )


def test_label_manifest_rejects_contradictory_slice_assignment_before_authority() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    clean_evidence = replace(
        evidence,
        slice_id="clean",
        evidence_kind="independent_quality_annotation",
        classifier_policy_id="clean_v1_pending_data_gate",
    )
    degraded_evidence = replace(
        evidence,
        slice_id="degraded",
        evidence_kind="independent_quality_annotation",
        classifier_policy_id="degraded_v1_pending_data_gate",
    )
    forged_case = replace(
        labeled_case,
        slice_labels=(
            build_ocr_slice_label_evidence_v1(clean_evidence),
            build_ocr_slice_label_evidence_v1(degraded_evidence),
        ),
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="mutually exclusive labels",
    ):
        build_ocr_slice_label_manifest_v1(
            (forged_case,),
            selection_manifest_payload=selection,
            private_evidence_records=(clean_evidence, degraded_evidence),
        )


@pytest.mark.parametrize(
    "field",
    [
        "slice_authority_registry_sha256",
        "corpus_authority_registry_sha256",
        "slice_policy_sha256",
        "selection_manifest_sha256",
        "selection_case_set_sha256",
        "case_set_sha256",
        "label_manifest_sha256",
    ],
)
def test_label_manifest_rejects_forged_or_stale_seals(field: str) -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    valid = build_ocr_slice_label_manifest_v1(
        (labeled_case,),
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )
    forged = _json_clone(valid)
    forged[field] = "0" * 64

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="does not match checked-in authority or sealed selection",
    ):
        validate_ocr_slice_label_manifest_payload_v1(
            forged,
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )


def test_label_manifest_rejects_case_identity_tamper_and_nested_unknown_fields() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    valid = build_ocr_slice_label_manifest_v1(
        (labeled_case,),
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )
    tampered = _json_clone(valid)
    cases = cast("list[dict[str, object]]", tampered["cases"])
    cases[0]["input_sha256"] = "0" * 64
    with pytest.raises(OcrSliceAuthorityValidationError, match="sealed selection case"):
        validate_ocr_slice_label_manifest_payload_v1(
            tampered,
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )

    unknown = _json_clone(valid)
    unknown_cases = cast("list[dict[str, object]]", unknown["cases"])
    labels = cast("list[dict[str, object]]", unknown_cases[0]["slice_labels"])
    labels[0]["provider_output"] = "forged"
    with pytest.raises(OcrSliceAuthorityValidationError, match="keys drifted"):
        validate_ocr_slice_label_manifest_payload_v1(
            unknown,
            selection_manifest_payload=selection,
            private_evidence_records=(evidence,),
        )


def test_label_manifest_rejects_stale_selection_manifest() -> None:
    selection, labeled_case, evidence = _selection_labeled_case_and_evidence()
    valid = build_ocr_slice_label_manifest_v1(
        (labeled_case,),
        selection_manifest_payload=selection,
        private_evidence_records=(evidence,),
    )
    stale_selection = _json_clone(selection)
    stale_selection["selection_manifest_sha256"] = "0" * 64

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="selection authority is invalid",
    ):
        validate_ocr_slice_label_manifest_payload_v1(
            valid,
            selection_manifest_payload=stale_selection,
            private_evidence_records=(evidence,),
        )


def test_direct_registry_construction_cannot_bypass_closed_policy() -> None:
    registry = load_ocr_slice_authority_registry_v1()

    with pytest.raises(OcrSliceAuthorityValidationError, match="identity drifted"):
        replace(registry, revision="forged")

    with pytest.raises(OcrSliceAuthorityValidationError, match="exact immutable"):
        OcrSliceAuthorityRegistryV1(
            schema_version=registry.schema_version,
            gate_id=registry.gate_id,
            revision=registry.revision,
            authority_status=registry.authority_status,
            case_membership_authority=registry.case_membership_authority,
            supplemental_authority=registry.supplemental_authority,
            corpus_authority_registry_sha256=registry.corpus_authority_registry_sha256,
            slice_definitions=cast(
                "tuple[OcrSliceDefinitionV1, ...]",
                [*registry.slice_definitions],
            ),
            label_policy=registry.label_policy,
            coverage_contract=registry.coverage_contract,
            nonclaims=registry.nonclaims,
        )
