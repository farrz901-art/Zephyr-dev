from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import kernel_p_phase6_ocr_scan_slice_authority as scan_authority
from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    OcrCorpusAuthorityValidationError,
    load_ocr_corpus_authority_registry_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_scan_slice_authority import (
    OcrScanSliceAuthorityValidationError,
    build_ocr_scan_selection_manifest_v1,
    build_ocr_scan_slice_authority_bundle_v1,
    validate_ocr_scan_role_count_manifest_v1,
    validate_ocr_scan_selection_manifest_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_role_authority import (
    P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256,
    run_scan_authority_replacement_role_authority_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _case(*, ordinal: int, role: str) -> dict[str, object]:
    group_ref = f"work:{_sha(f'group-{role}-{ordinal}')[:32]}"
    return {
        "assignment_rank_sha256": _sha(f"assignment-{role}-{ordinal}"),
        "case_id": f"ocrd-sbb-{_sha(f'case-{role}-{ordinal}')[:24]}",
        "case_rank_sha256": _sha(f"case-rank-{role}-{ordinal}"),
        "evaluation_role": role,
        "ground_truth_sha256": _sha(f"ground-truth-{role}-{ordinal}"),
        "input_sha256": _sha(f"input-{role}-{ordinal}"),
        "page_xml_sha256": _sha(f"page-xml-{role}-{ordinal}"),
        "slice_ids": ["scan"],
        "source_case_ref": f"{group_ref}:page:{ordinal:08d}",
        "work_group_ref": group_ref,
    }


def _synthetic_role_manifest() -> dict[str, object]:
    development_cases = [
        _case(ordinal=0, role="calibration"),
        _case(ordinal=1, role="calibration"),
        _case(ordinal=2, role="candidate"),
        _case(ordinal=3, role="candidate"),
        _case(ordinal=4, role="candidate"),
    ]
    manifest: dict[str, object] = {
        "adapter_binding": {
            "adapter_manifest_sha256": _sha("adapter-manifest"),
        },
        "assignment": {
            "role_case_counts": {
                "calibration": 2,
                "candidate": 3,
                "holdout": 2,
            },
        },
        "dataset_id": "ocr-d-gt-vd-sbb",
        "development_membership": {
            "case_count": 5,
            "case_set_sha256": _sha("development-case-set"),
            "cases": development_cases,
        },
        "ground_truth_content_persisted": False,
        "holdout_commitment": {
            "case_count": 2,
            "case_set_sha256": _sha("holdout-case-set"),
            "group_count": 1,
            "group_set_sha256": _sha("holdout-group-set"),
            "membership_persisted": False,
        },
        "policy_sha256": P6_Q01_SCAN_REPLACEMENT_ROLE_AUTHORITY_POLICY_SHA256,
        "provider_executed": False,
        "public_artifact_allowed": False,
        "release_version": "1",
        "source_verified": True,
    }
    manifest["manifest_sha256"] = _sha("role-manifest")
    return manifest


@pytest.fixture
def synthetic_role_manifest(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[dict[str, object], list[Mapping[str, object]]]:
    manifest = _synthetic_role_manifest()
    calls: list[Mapping[str, object]] = []

    def _validate(value: Mapping[str, object]) -> dict[str, object]:
        calls.append(value)
        return dict(value)

    monkeypatch.setattr(
        scan_authority,
        "validate_scan_authority_replacement_role_authority_manifest_v1",
        _validate,
    )
    return manifest, calls


def test_corpus_registry_exposes_scan_only_through_supplemental_lookup() -> None:
    registry = load_ocr_corpus_authority_registry_v1()

    supplemental = registry.supplemental_dataset("ocr-d-gt-vd-sbb")

    assert supplemental.authorized_dataset_ids == ("ocr-d-gt-vd-sbb",)
    assert supplemental.authorized_slices == ("scan",)
    with pytest.raises(OcrCorpusAuthorityValidationError, match="unknown OCR authority corpus"):
        registry.corpus("ocr-d-gt-vd-sbb")
    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="unknown supplemental OCR authority dataset",
    ):
        registry.supplemental_dataset("cord-v2")


def test_scan_bundle_projects_development_membership_and_sealed_holdout(
    synthetic_role_manifest: tuple[dict[str, object], list[Mapping[str, object]]],
) -> None:
    role_manifest, validator_calls = synthetic_role_manifest

    bundle = build_ocr_scan_slice_authority_bundle_v1(role_manifest)
    selections = cast("list[dict[str, object]]", bundle["selection_manifests"])
    labels = cast("list[dict[str, object]]", bundle["label_manifests"])
    counts = cast("dict[str, object]", bundle["role_count_manifest"])

    assert [item["evaluation_role"] for item in selections] == ["calibration", "candidate"]
    assert [item["case_count"] for item in selections] == [2, 3]
    assert [item["case_count"] for item in labels] == [2, 3]
    assert all(item["artifact_visibility"] == "internal" for item in selections)
    assert all(item["public_artifact_allowed"] is False for item in selections)
    assert all(item["artifact_visibility"] == "evidence" for item in labels)
    assert all(item["public_safe"] is True for item in labels)
    count_rows = cast("list[dict[str, object]]", counts["counts"])
    assert [(row["evaluation_role"], row["case_count"]) for row in count_rows] == [
        ("calibration", 2),
        ("candidate", 3),
        ("holdout", 2),
    ]
    assert count_rows[-1]["evidence_status"] == "commitment_only_no_case_list"
    assert counts["holdout_membership_persisted"] is False
    assert counts["ground_truth_content_accessed"] is False
    assert counts["provider_executed"] is False
    assert counts["artifact_visibility"] == "evidence"
    assert counts["public_safe"] is True
    assert validator_calls

    public_labels = json.dumps(labels, sort_keys=True)
    for selection in selections:
        for case in cast("list[dict[str, object]]", selection["cases"]):
            assert cast("str", case["source_case_ref"]) not in public_labels
            assert cast("str", case["work_group_ref"]) not in public_labels
    assert "ground_truth_text" not in public_labels
    assert "provider_output" not in public_labels

    assert (
        validate_ocr_scan_role_count_manifest_v1(
            counts,
            label_manifests=labels,
            selection_manifests=selections,
            role_authority_manifest=role_manifest,
        )
        == counts
    )


def test_scan_selection_rejects_holdout_membership_projection(
    synthetic_role_manifest: tuple[dict[str, object], list[Mapping[str, object]]],
) -> None:
    role_manifest, _ = synthetic_role_manifest

    with pytest.raises(
        OcrScanSliceAuthorityValidationError,
        match="available only for development roles",
    ):
        build_ocr_scan_selection_manifest_v1(role_manifest, evaluation_role="holdout")


def test_scan_selection_rejects_case_or_seal_tamper(
    synthetic_role_manifest: tuple[dict[str, object], list[Mapping[str, object]]],
) -> None:
    role_manifest, _ = synthetic_role_manifest
    selection = build_ocr_scan_selection_manifest_v1(
        role_manifest,
        evaluation_role="candidate",
    )
    tampered = cast("dict[str, object]", json.loads(json.dumps(selection)))
    cases = cast("list[dict[str, object]]", tampered["cases"])
    cases[0]["input_sha256"] = "0" * 64

    with pytest.raises(
        OcrScanSliceAuthorityValidationError,
        match="does not match role authority",
    ):
        validate_ocr_scan_selection_manifest_v1(
            tampered,
            role_authority_manifest=role_manifest,
        )


def test_scan_consumer_requires_upstream_role_manifest_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest = _synthetic_role_manifest()

    def _reject(_: Mapping[str, object]) -> dict[str, object]:
        raise ValueError("invalid upstream role authority")

    monkeypatch.setattr(
        scan_authority,
        "validate_scan_authority_replacement_role_authority_manifest_v1",
        _reject,
    )

    with pytest.raises(
        OcrScanSliceAuthorityValidationError,
        match="role-authority manifest is invalid",
    ):
        build_ocr_scan_slice_authority_bundle_v1(manifest)


@pytest.mark.auth_local_real
def test_real_scan_role_authority_is_consumable_by_canonical_supplement() -> None:
    raw_root = os.environ.get("ZEPHYR_P6_Q01_SCAN_AUTHORITY_REPLACEMENT_ROOT")
    if raw_root is None:
        pytest.skip("scan authority replacement root is not configured")
    manifest = run_scan_authority_replacement_role_authority_v1(acquisition_root=Path(raw_root))

    bundle = build_ocr_scan_slice_authority_bundle_v1(manifest)
    selections = cast("list[dict[str, object]]", bundle["selection_manifests"])
    counts = cast("dict[str, object]", bundle["role_count_manifest"])
    count_rows = cast("list[dict[str, object]]", counts["counts"])

    assert [item["case_count"] for item in selections] == [75, 188]
    assert [item["case_count"] for item in count_rows] == [75, 188, 85]
    assert count_rows[-1]["evidence_status"] == "commitment_only_no_case_list"
    assert counts["provider_executed"] is False
