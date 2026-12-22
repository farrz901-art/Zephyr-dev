from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_selector as selector_module
from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_role_authority import (
    load_historical_newspapers_role_authority_decision_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_scan_authority_replacement_selector import (
    P6_Q01_SCAN_REPLACEMENT_DATASET_ID,
    P6_Q01_SCAN_REPLACEMENT_EVIDENCE_SHA256,
    P6_Q01_SCAN_REPLACEMENT_FILE_SHA256,
    P6_Q01_SCAN_REPLACEMENT_GATE_ID,
    P6_Q01_SCAN_REPLACEMENT_PATH,
    P6_Q01_SCAN_REPLACEMENT_RECORD_ID,
    P6_Q01_SCAN_REPLACEMENT_SCHEMA,
    ScanAuthorityReplacementAcquisitionNotAuthorizedError,
    ScanAuthorityReplacementSelectorValidationError,
    assert_scan_authority_replacement_acquisition_authorized_v1,
    load_scan_authority_replacement_selector_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _payload() -> dict[str, object]:
    value = json.loads(P6_Q01_SCAN_REPLACEMENT_PATH.read_bytes())
    assert type(value) is dict
    return cast("dict[str, object]", value)


def _reseal(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    unsigned.pop("evidence_sha256", None)
    payload["evidence_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()


def _write_payload(tmp_path: Path, payload: dict[str, object]) -> Path:
    path = tmp_path / "scan-replacement-selector.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _claim_authority(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["authority_effect"])["scan_authority_granted"] = True


def _claim_corpus_download(payload: dict[str, object]) -> None:
    payload["corpus_downloaded"] = True


def _claim_local_archive_verification(payload: dict[str, object]) -> None:
    files = cast("list[dict[str, object]]", payload["published_files"])
    next(item for item in files if item["key"] == "OCR-D-GT-VD-SBB.zip")["sha256_status"] = (
        "verified_from_local_acquisition"
    )


def _assign_holdout(payload: dict[str, object]) -> None:
    roles = cast("dict[str, object]", payload["role_readiness"])
    roles["assigned_document_group_count"] = 1
    roles["holdout_membership_disclosed"] = True


def _erase_mapping_anomaly(payload: dict[str, object]) -> None:
    scan = cast("dict[str, object]", payload["metadata_scan"])
    cast("dict[str, object]", scan["mapping_alias_mismatch"])["count"] = 0


def _misstate_archive_count(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["metadata_scan"])["corpus_archive_count"] = 4


def _misstate_source_work_rights(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["dataset"])["source_work_rights_statement"] = "CC-BY-4.0"


def _use_float_published_file_count(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["metadata_scan"])["published_file_count"] = 4.0


def _use_float_metadata_file_count(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["metadata_scan"])["metadata_file_count"] = 3.0


def _use_bool_corpus_archive_count(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["metadata_scan"])["corpus_archive_count"] = True


def _use_float_release_record_id(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["official_release"])["record_id"] = 17_395_956.0


def _use_bool_alias_count(payload: dict[str, object]) -> None:
    scan = cast("dict[str, object]", payload["metadata_scan"])
    cast("dict[str, object]", scan["mapping_alias_mismatch"])["count"] = True


def _use_float_archive_size(payload: dict[str, object]) -> None:
    files = cast("list[dict[str, object]]", payload["published_files"])
    next(item for item in files if item["key"] == "OCR-D-GT-VD-SBB.zip")["size_bytes"] = (
        796_742_989.0
    )


def _use_bool_assigned_group_count(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["role_readiness"])["assigned_document_group_count"] = False


def test_checked_in_selector_is_release_bound_and_fail_closed() -> None:
    selector = load_scan_authority_replacement_selector_v1()
    dataset = cast("dict[str, object]", selector["dataset"])
    release = cast("dict[str, object]", selector["official_release"])

    assert selector["schema_version"] == P6_Q01_SCAN_REPLACEMENT_SCHEMA
    assert selector["gate_id"] == P6_Q01_SCAN_REPLACEMENT_GATE_ID
    assert selector["decision"] == "selected_pending_acquisition"
    assert selector["corpus_downloaded"] is False
    assert dataset["dataset_id"] == P6_Q01_SCAN_REPLACEMENT_DATASET_ID
    assert dataset["license_id"] == "CC-BY-4.0"
    assert dataset["source_work_rights_statement"] == "Public-Domain-Mark-1.0"
    assert "source_work_license" not in dataset
    assert release["record_id"] == P6_Q01_SCAN_REPLACEMENT_RECORD_ID
    assert release["doi"] == "10.5281/zenodo.17395956"
    assert release["api_revision"] == 6


def test_metadata_scan_proves_full_page_pairs_and_work_groups() -> None:
    selector = load_scan_authority_replacement_selector_v1()
    scan = cast("dict[str, object]", selector["metadata_scan"])
    alias = cast("dict[str, object]", scan["mapping_alias_mismatch"])

    assert scan["mapping_row_count"] == 67
    assert scan["published_file_count"] == 4
    assert scan["metadata_file_count"] == 3
    assert scan["corpus_archive_count"] == 1
    assert "archive_file_count" not in scan
    assert scan["file_listing_row_count"] == 696
    assert scan["work_group_count"] == 67
    assert scan["full_page_pair_count"] == 348
    assert scan["page_xml_count"] == scan["tif_count"] == 348
    assert scan["unbalanced_image_truth_pair_count"] == 0
    assert scan["min_pages_per_work"] == 4
    assert scan["max_pages_per_work"] == 49
    assert alias == {
        "count": 1,
        "file_listing_directory": "glauanno_66072944X_Erster_Teil_I",
        "mapping_directory": "glauanno_66072944X_Erster Teil I",
        "status": "must_be_explicitly_reconciled_by_acquisition_gate",
    }


def test_published_file_receipts_separate_metadata_from_unacquired_corpus() -> None:
    selector = load_scan_authority_replacement_selector_v1()
    files = {
        item["key"]: item for item in cast("list[dict[str, object]]", selector["published_files"])
    }

    assert files["MappingDirectoryName-PPN.csv"]["sha256"] == (
        "12aa8100c7d8ac59dfbd73ef37e5e885f3c69084a5cf23904dd002aa3909be73"
    )
    assert files["OCR-D-GT-VD-SBB-filelisting.csv"]["sha256"] == (
        "4b507166903a056dea985e60a21b23ab55140e52bc3faaa35a9c932b3522831f"
    )
    assert files["OCR-D-GT-VD-SBB.md"]["sha256"] == (
        "d4273e972766569a0701b719b08823f053eb111b1231525ebd2d84f2deb6be7c"
    )
    archive = files["OCR-D-GT-VD-SBB.zip"]
    assert archive["size_bytes"] == 796_742_989
    assert archive["sha256"] == ("19490ee8b2f945d44bbbca053f931c0e18678513838f486184e4a325c3223975")
    assert archive["sha256_status"] == (
        "publisher_datasheet_only_pending_local_acquisition_verification"
    )


@pytest.mark.parametrize(
    ("mutator", "message"),
    [
        (_misstate_archive_count, "metadata scan counts drifted"),
        (_misstate_source_work_rights, "selected dataset binding drifted"),
        (_use_float_published_file_count, "published_file_count must be an exact integer"),
        (_use_float_metadata_file_count, "metadata_file_count must be an exact integer"),
        (_use_bool_corpus_archive_count, "corpus_archive_count must be an exact integer"),
        (_use_float_release_record_id, "official_release.record_id must be an exact integer"),
        (_use_bool_alias_count, "mapping_alias_mismatch.count must be an exact integer"),
        (_use_float_archive_size, "published_files\\[3\\].size_bytes must be an exact integer"),
        (_use_bool_assigned_group_count, "assigned_document_group_count must be an exact integer"),
    ],
)
def test_resealed_semantic_and_integer_type_drift_are_rejected_directly(
    monkeypatch: pytest.MonkeyPatch,
    mutator: Callable[[dict[str, object]], None],
    message: str,
) -> None:
    payload = deepcopy(_payload())
    mutator(payload)
    _reseal(payload)
    monkeypatch.setattr(
        selector_module,
        "P6_Q01_SCAN_REPLACEMENT_EVIDENCE_SHA256",
        payload["evidence_sha256"],
    )

    with pytest.raises(ScanAuthorityReplacementSelectorValidationError, match=message):
        selector_module.validate_scan_authority_replacement_selector_v1(payload)


def test_selection_does_not_assign_roles_or_grant_authority_by_itself() -> None:
    selector = load_scan_authority_replacement_selector_v1()
    roles = cast("dict[str, object]", selector["role_readiness"])
    authority_effect = cast("dict[str, object]", selector["authority_effect"])
    current_authority = load_ocr_slice_authority_registry_v1()

    assert roles["available_document_group_count"] == 67
    assert roles["assigned_document_group_count"] == 0
    assert roles["page_level_random_split_allowed"] is False
    assert roles["document_group_split_required"] is True
    assert roles["holdout_membership_disclosed"] is False
    assert authority_effect == {
        "historical_newspapers_blocker_bypassed": False,
        "main_slice_authority_changed": False,
        "scan_authority_granted": False,
    }
    assert "scan" in current_authority.coverage_contract.authorized_slices
    assert "scan" not in current_authority.coverage_contract.blocked_slices
    assert current_authority.slice("scan").authorized_dataset_ids == ("ocr-d-gt-vd-sbb",)


def test_historical_blocker_remains_real_and_dataset_scoped() -> None:
    decision = load_historical_newspapers_role_authority_decision_v1()
    role_authority = cast("dict[str, object]", decision["role_authority"])
    next_evidence = cast("dict[str, object]", decision["decision"])["required_next_evidence"]

    assert role_authority["release_slice_authority"] == "blocked"
    assert role_authority["assigned_case_count"] == 0
    assert role_authority["page_level_random_split_allowed"] is False
    assert "or_replacement_scan_corpus_with_source_group_and_role_authority" in cast(
        "list[str]", next_evidence
    )


def test_scan_only_selector_cannot_authorize_acquisition() -> None:
    with pytest.raises(
        ScanAuthorityReplacementAcquisitionNotAuthorizedError,
        match="requires a separate gate",
    ):
        assert_scan_authority_replacement_acquisition_authorized_v1()


@pytest.mark.parametrize(
    "mutator",
    [
        _claim_authority,
        _claim_corpus_download,
        _claim_local_archive_verification,
        _assign_holdout,
        _erase_mapping_anomaly,
    ],
)
def test_resealed_overclaims_and_evidence_inventions_are_rejected(
    tmp_path: Path,
    mutator: Callable[[dict[str, object]], None],
) -> None:
    payload = deepcopy(_payload())
    mutator(payload)
    _reseal(payload)

    with pytest.raises(ScanAuthorityReplacementSelectorValidationError):
        load_scan_authority_replacement_selector_v1(_write_payload(tmp_path, payload))


def test_duplicate_keys_unknown_fields_and_linked_controls_are_rejected(
    tmp_path: Path,
) -> None:
    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"a","schema_version":"b"}', encoding="utf-8")
    with pytest.raises(
        ScanAuthorityReplacementSelectorValidationError,
        match="duplicate JSON key",
    ):
        load_scan_authority_replacement_selector_v1(duplicate)

    payload = _payload()
    payload["provider_output"] = {}
    _reseal(payload)
    with pytest.raises(
        ScanAuthorityReplacementSelectorValidationError,
        match="keys drifted",
    ):
        load_scan_authority_replacement_selector_v1(_write_payload(tmp_path, payload))

    source = _write_payload(tmp_path, _payload())
    hardlink = tmp_path / "hardlink.json"
    os.link(source, hardlink)
    with pytest.raises(
        ScanAuthorityReplacementSelectorValidationError,
        match="single-link regular file",
    ):
        load_scan_authority_replacement_selector_v1(hardlink)


def test_checked_in_file_and_semantic_seals_are_exact() -> None:
    raw = P6_Q01_SCAN_REPLACEMENT_PATH.read_bytes()
    selector = _payload()
    unsigned = dict(selector)
    del unsigned["evidence_sha256"]

    assert hashlib.sha256(raw).hexdigest() == P6_Q01_SCAN_REPLACEMENT_FILE_SHA256
    assert hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest() == (
        P6_Q01_SCAN_REPLACEMENT_EVIDENCE_SHA256
    )
