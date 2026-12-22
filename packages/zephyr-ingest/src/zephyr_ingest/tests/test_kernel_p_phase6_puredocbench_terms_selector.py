from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_puredocbench_terms_selector as selector_module
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_terms_selector import (
    P6_Q01_PUREDOCBENCH_DATASET_ID,
    P6_Q01_PUREDOCBENCH_GITHUB_COMMIT,
    P6_Q01_PUREDOCBENCH_HF_REVISION,
    P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_EVIDENCE_SHA256,
    P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_FILE_SHA256,
    P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_GATE_ID,
    P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_PATH,
    P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_SCHEMA,
    PureDocBenchAcquisitionNotAuthorizedError,
    PureDocBenchTermsSelectorValidationError,
    assert_puredocbench_acquisition_authorized_v1,
    load_puredocbench_terms_selector_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _payload() -> dict[str, object]:
    value = json.loads(P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_PATH.read_bytes())
    assert type(value) is dict
    return cast("dict[str, object]", value)


def _reseal(payload: dict[str, object]) -> str:
    unsigned = dict(payload)
    del unsigned["evidence_sha256"]
    seal = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()
    payload["evidence_sha256"] = seal
    return seal


def _write_payload(tmp_path: Path, payload: dict[str, object]) -> Path:
    path = tmp_path / "puredocbench-selector.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _validate_resealed(
    monkeypatch: pytest.MonkeyPatch,
    payload: dict[str, object],
) -> None:
    seal = _reseal(payload)
    monkeypatch.setattr(
        selector_module,
        "P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_EVIDENCE_SHA256",
        seal,
    )
    selector_module.validate_puredocbench_terms_selector_v1(payload)


def _claim_corpus_download(payload: dict[str, object]) -> None:
    payload["corpus_downloaded"] = True


def _claim_clean_authority(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["authority_effect"])["clean_authority_granted"] = True


def _authorize_acquisition(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["acquisition"])["authorized"] = True


def _assign_roles(payload: dict[str, object]) -> None:
    roles = cast("dict[str, object]", payload["role_readiness"])
    roles["assigned_role_group_count"] = 1
    roles["role_assignment_status"] = "assigned"


def _include_screenshot_in_real_degraded(payload: dict[str, object]) -> None:
    degraded = cast("list[dict[str, object]]", payload["slice_candidates"])[1]
    degraded["candidate_source_group_count"] = 1_475
    degraded["excluded_source_group_count"] = 0


def _replace_physical_evidence_with_digital(payload: dict[str, object]) -> None:
    degraded = cast("list[dict[str, object]]", payload["slice_candidates"])[1]
    degraded["evidence_kind"] = "publisher_digital_degraded_track"


def _use_float_page_count(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["manifest_scan"])["official_page_count"] = 1_475.0


def _use_bool_part_count(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["distribution"])["full_archive_part_count"] = True


def _metadata_receipt(payload: dict[str, object]) -> dict[str, object]:
    distribution = cast("dict[str, object]", payload["distribution"])
    return cast("list[dict[str, object]]", distribution["metadata_receipts"])[0]


def _replace_metadata_receipt_path(payload: dict[str, object]) -> None:
    _metadata_receipt(payload)["path"] = "forged/source.txt"


def _replace_metadata_receipt_sha256(payload: dict[str, object]) -> None:
    _metadata_receipt(payload)["sha256"] = "f" * 64


def _replace_metadata_receipt_size(payload: dict[str, object]) -> None:
    _metadata_receipt(payload)["size_bytes"] = 1


def _replace_observed_at(payload: dict[str, object]) -> None:
    payload["observed_at"] = "not-a-date"


def test_checked_in_selector_is_revision_and_terms_bound() -> None:
    selector = load_puredocbench_terms_selector_v1()
    dataset = cast("dict[str, object]", selector["dataset"])
    sources = cast("dict[str, dict[str, object]]", selector["official_sources"])
    terms = cast("dict[str, object]", selector["terms"])

    assert selector["schema_version"] == P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_SCHEMA
    assert selector["gate_id"] == P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_GATE_ID
    assert selector["decision"] == "selected_pending_acquisition"
    assert dataset["dataset_id"] == P6_Q01_PUREDOCBENCH_DATASET_ID
    assert sources["github"]["commit_sha"] == P6_Q01_PUREDOCBENCH_GITHUB_COMMIT
    assert sources["huggingface"]["revision_sha"] == P6_Q01_PUREDOCBENCH_HF_REVISION
    assert terms["dataset_assets_license_id"] == "CC-BY-4.0"
    assert terms["commercial_use_allowed"] is True
    assert terms["source_document_status"] == "synthetically_generated_not_scraped"


def test_distribution_receipts_bind_parts_gt_and_metadata() -> None:
    selector = load_puredocbench_terms_selector_v1()
    distribution = cast("dict[str, object]", selector["distribution"])
    parts = cast("list[dict[str, object]]", distribution["full_archive_parts"])
    receipts = cast("list[dict[str, object]]", distribution["metadata_receipts"])
    gt_archive = cast("dict[str, object]", distribution["gt_archive"])

    assert distribution["full_archive_part_count"] == 10
    assert distribution["full_archive_part_bytes"] == 37_607_116_800
    assert distribution["huggingface_file_count"] == 26
    assert distribution["huggingface_file_bytes"] == 37_616_140_862
    assert len(parts) == 10
    assert sum(cast("int", part["size_bytes"]) for part in parts) == 37_607_116_800
    assert parts[0]["sha256"] == (
        "9ebd7bec847c232c5d1aca391f24954683f5f82f8a7ca27056529370b9772a2f"
    )
    assert parts[-1]["size_bytes"] == 802_099_200
    assert len(receipts) == 13
    assert len({cast("str", receipt["path"]) for receipt in receipts}) == 13
    assert gt_archive["version"] == "2026-07-28"
    assert gt_archive["sha256"] == (
        "b598cb8daee6602d3254078d74a735c988a7ecbe26a9d2bfa5251a993f406bb8"
    )


def test_manifest_scan_preserves_track_alignment_and_line_ending_receipts() -> None:
    selector = load_puredocbench_terms_selector_v1()
    scan = cast("dict[str, object]", selector["manifest_scan"])

    assert scan["official_page_count"] == scan["unique_page_id_count"] == 1_475
    assert scan["source_group_count"] == 1_475
    assert scan["official_image_count"] == 4_425
    for key in (
        "gt_path_count",
        "html_path_count",
        "clean_path_count",
        "digital_degraded_path_count",
        "real_degraded_path_count",
        "page_info_match_count",
    ):
        assert scan[key] == 1_475
    assert scan["unmatched_track_path_count"] == 0
    assert scan["github_manifest_sha256"] != scan["hf_manifest_sha256"]
    assert scan["line_ending_difference_only"] is True
    assert scan["normalized_manifest_sha256"] == scan["github_manifest_sha256"]


def test_degraded_candidate_excludes_synthetic_only_track_and_screenshot_cases() -> None:
    selector = load_puredocbench_terms_selector_v1()
    scan = cast("dict[str, object]", selector["manifest_scan"])
    candidates = {
        candidate["slice_id"]: candidate
        for candidate in cast("list[dict[str, object]]", selector["slice_candidates"])
    }

    assert candidates["clean"]["candidate_source_group_count"] == 1_475
    assert candidates["clean"]["authority_source_group_count"] == 0
    assert candidates["degraded"]["candidate_source_group_count"] == 1_275
    assert candidates["degraded"]["excluded_source_group_count"] == 200
    assert candidates["degraded"]["excluded_real_chain_label"] == "screenshot_compressed"
    assert candidates["degraded"]["eligible_real_chain_count"] == 30
    assert candidates["degraded"]["evidence_kind"] == (
        "publisher_physical_or_capture_chain_metadata"
    )
    assert scan["physical_capture_real_degraded_count"] == 1_275
    assert scan["screenshot_compressed_excluded_count"] == 200
    assert candidates["degraded"]["authority_source_group_count"] == 0


def test_role_readiness_groups_track_siblings_and_subcategories_atomically() -> None:
    selector = load_puredocbench_terms_selector_v1()
    roles = cast("dict[str, object]", selector["role_readiness"])

    assert roles == {
        "assigned_role_group_count": 0,
        "available_source_group_count": 1_475,
        "conservative_role_group_count": 66,
        "holdout_membership_disclosed": False,
        "page_level_random_split_allowed": False,
        "required_roles": ["calibration", "candidate", "holdout"],
        "role_assignment_status": "not_authorized",
        "role_group_key": "subcategory",
        "source_alignment_key": "page_id",
        "subcategory_atomic_assignment_required": True,
        "track_siblings_must_share_role": True,
    }


def test_selector_remains_non_authorizing_after_later_reconciliation() -> None:
    selector = load_puredocbench_terms_selector_v1()
    effect = cast("dict[str, object]", selector["authority_effect"])
    authority = load_ocr_slice_authority_registry_v1()

    assert effect == {
        "clean_authority_granted": False,
        "degraded_authority_granted": False,
        "main_slice_authority_changed": False,
    }
    assert authority.coverage_contract.authorized_slices == (
        "clean",
        "degraded",
        "scan",
        "receipt",
    )
    assert authority.slice("clean").authorized_dataset_ids == ("puredocbench-v1.0",)
    assert authority.slice("degraded").authorized_dataset_ids == ("puredocbench-v1.0",)


def test_selector_does_not_download_assign_holdout_or_execute_provider() -> None:
    selector = load_puredocbench_terms_selector_v1()
    acquisition = cast("dict[str, object]", selector["acquisition"])
    roles = cast("dict[str, object]", selector["role_readiness"])

    assert selector["corpus_downloaded"] is False
    assert selector["provider_executed"] is False
    assert acquisition["authorized"] is False
    assert acquisition["full_archive_parts_downloaded"] == 0
    assert roles["assigned_role_group_count"] == 0
    assert roles["holdout_membership_disclosed"] is False
    with pytest.raises(
        PureDocBenchAcquisitionNotAuthorizedError,
        match="requires a separate authorized acquisition gate",
    ):
        assert_puredocbench_acquisition_authorized_v1()


@pytest.mark.parametrize(
    "mutator",
    [
        _claim_corpus_download,
        _claim_clean_authority,
        _authorize_acquisition,
        _assign_roles,
        _include_screenshot_in_real_degraded,
        _replace_physical_evidence_with_digital,
        _use_float_page_count,
        _use_bool_part_count,
    ],
)
def test_resealed_overclaims_type_drift_and_degradation_substitution_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
    mutator: Callable[[dict[str, object]], None],
) -> None:
    payload = deepcopy(_payload())
    mutator(payload)
    with pytest.raises(PureDocBenchTermsSelectorValidationError):
        _validate_resealed(monkeypatch, payload)


def test_revision_license_and_manifest_tamper_are_rejected_after_resealing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mutations: tuple[tuple[str, Callable[[dict[str, object]], None]], ...] = (
        (
            "revision",
            lambda payload: cast("dict[str, dict[str, object]]", payload["official_sources"])[
                "huggingface"
            ].__setitem__("revision_sha", "f" * 40),
        ),
        (
            "license",
            lambda payload: cast("dict[str, object]", payload["terms"]).__setitem__(
                "dataset_assets_license_id", "unknown"
            ),
        ),
        (
            "manifest",
            lambda payload: cast("dict[str, object]", payload["manifest_scan"]).__setitem__(
                "normalized_manifest_sha256", "f" * 64
            ),
        ),
    )
    for _, mutator in mutations:
        payload = deepcopy(_payload())
        mutator(payload)
        with pytest.raises(PureDocBenchTermsSelectorValidationError):
            _validate_resealed(monkeypatch, payload)


@pytest.mark.parametrize(
    "mutator",
    [
        _replace_metadata_receipt_path,
        _replace_metadata_receipt_sha256,
        _replace_metadata_receipt_size,
        _replace_observed_at,
    ],
)
def test_metadata_receipt_and_observation_drift_are_rejected_after_resealing(
    monkeypatch: pytest.MonkeyPatch,
    mutator: Callable[[dict[str, object]], None],
) -> None:
    payload = deepcopy(_payload())
    mutator(payload)
    with pytest.raises(PureDocBenchTermsSelectorValidationError):
        _validate_resealed(monkeypatch, payload)


def test_duplicate_unknown_and_linked_selector_files_are_rejected(tmp_path: Path) -> None:
    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"a","schema_version":"b"}', encoding="utf-8")
    with pytest.raises(PureDocBenchTermsSelectorValidationError, match="duplicate JSON key"):
        load_puredocbench_terms_selector_v1(duplicate)

    payload = _payload()
    payload["provider_output"] = {}
    _reseal(payload)
    with pytest.raises(PureDocBenchTermsSelectorValidationError, match="keys drifted"):
        load_puredocbench_terms_selector_v1(_write_payload(tmp_path, payload))

    source = _write_payload(tmp_path, _payload())
    hardlink = tmp_path / "hardlink.json"
    os.link(source, hardlink)
    with pytest.raises(
        PureDocBenchTermsSelectorValidationError,
        match="single-link regular file",
    ):
        load_puredocbench_terms_selector_v1(hardlink)


def test_checked_in_file_and_semantic_seals_are_exact() -> None:
    raw = P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_PATH.read_bytes()
    selector = _payload()
    unsigned = dict(selector)
    del unsigned["evidence_sha256"]

    assert hashlib.sha256(raw).hexdigest() == P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_FILE_SHA256
    assert hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest() == (
        P6_Q01_PUREDOCBENCH_TERMS_SELECTOR_EVIDENCE_SHA256
    )
