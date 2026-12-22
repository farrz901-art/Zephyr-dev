from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import (
    kernel_p_phase6_historical_newspapers_gt_role_authority as role_authority,
)
from zephyr_ingest.testing import kernel_p_phase6_ocr_slice_authority as slice_authority
from zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_role_authority import (
    HistoricalNewspapersRoleAuthorityValidationError,
    build_historical_newspapers_role_authority_decision_v1,
    inspect_historical_newspapers_grouping_evidence_v1,
    load_historical_newspapers_role_authority_decision_v1,
    validate_historical_newspapers_role_authority_decision_v1,
    verify_historical_newspapers_role_authority_decision_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    OcrSliceAuthorityValidationError,
    load_ocr_slice_authority_registry_v1,
)


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _forged_partial_adapter_manifest() -> dict[str, object]:
    return {
        "adapter_id": "p6-q01-historical-newspapers-pagexml-v2",
        "adapter_manifest_sha256": (
            "e1a730280bbdc7f60e9fcdec84ad89db0f82c6aac48e2844edf7518d9461f62b"
        ),
        "case_count": 50,
        "case_set_sha256": ("e5eace0986f9e85e62d4b8cf4e7f8071402ada0ebbb5078fb792876990e78150"),
        "cases": [{"evaluation_role": None} for _ in range(50)],
        "dataset_id": "historical-newspapers-ground-truth-v1",
        "ground_truth_content_persisted": False,
        "manifest_sha256": ("e1a730280bbdc7f60e9fcdec84ad89db0f82c6aac48e2844edf7518d9461f62b"),
        "provider_executed": False,
        "public_artifact_allowed": False,
        "role_assignment": {
            "assigned_case_count": 0,
            "assignment_status": "blocked_missing_document_group_identity",
            "page_level_random_split_allowed": False,
            "required_roles": ["calibration", "candidate", "holdout"],
            "unassigned_case_count": 50,
        },
    }


def _write_page_xml_corpus(
    tmp_path: Path,
    *,
    declared_grouping_key: str | None = None,
) -> Path:
    source_root = tmp_path / "historical-newspapers"
    page_xml_root = source_root / "page_xml"
    page_xml_root.mkdir(parents=True)
    metadata_item = (
        ""
        if declared_grouping_key is None
        else f'<MetadataItem name="{declared_grouping_key}" value="opaque"/>'
    )
    for index in range(50):
        payload = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<PcGts xmlns="http://schema.primaresearch.org/PAGE/gts/pagecontent/2010-03-19">'
            "<Metadata><Creator>editor</Creator><Created>2020</Created>"
            f"<LastChange>2020</LastChange><Comments>verified</Comments>{metadata_item}"
            "</Metadata>"
            f'<Page imageFilename="{index:08d}.tif" imageHeight="10" imageWidth="10"/>'
            "</PcGts>"
        )
        (page_xml_root / f"pc-{index:08d}.xml").write_text(payload, encoding="utf-8")
    return source_root


def _reseal(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    unsigned.pop("decision_sha256", None)
    payload["decision_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()


def test_checked_in_decision_fail_closes_role_authority() -> None:
    decision = load_historical_newspapers_role_authority_decision_v1()
    grouping = cast("dict[str, object]", decision["grouping_evidence"])
    role = cast("dict[str, object]", decision["role_authority"])

    assert grouping["grouping_status"] == "absent_from_accepted_cc0_release"
    assert grouping["accepted_grouping_fields"] == []
    assert grouping["declared_metadata_keys_reviewed"] == []
    assert grouping["grouping_candidate_fields"] == []
    assert grouping["metadata_attribute_fields_reviewed"] == []
    assert grouping["metadata_inventory_sha256"] == (
        "c89909566ea07020b5805435402bc99457b79f15c5a16617eeac57c54706dca9"
    )
    assert grouping["reviewed_page_count"] == 50
    assert grouping["trusted_document_group_field"] is None
    assert role == {
        "assigned_case_count": 0,
        "page_level_random_split_allowed": False,
        "release_slice_authority": "blocked",
        "required_roles": ["calibration", "candidate", "holdout"],
        "role_counts": {"calibration": 0, "candidate": 0, "holdout": 0},
        "status": "blocked_missing_authoritative_document_work_identity",
        "unassigned_case_count": 50,
    }
    assert decision["provider_executed"] is False
    assert decision["ground_truth_content_persisted"] is False
    assert decision["public_artifact_allowed"] is False


def test_claimed_adapter_seals_cannot_replace_full_manifest_validation() -> None:
    decision = load_historical_newspapers_role_authority_decision_v1()
    grouping = cast("dict[str, object]", decision["grouping_evidence"])

    with pytest.raises(
        HistoricalNewspapersRoleAuthorityValidationError,
        match="failed strict validation",
    ):
        build_historical_newspapers_role_authority_decision_v1(
            _forged_partial_adapter_manifest(),
            grouping_evidence=grouping,
        )


def test_grouping_inventory_is_machine_derived_and_deterministic(tmp_path: Path) -> None:
    source_root = _write_page_xml_corpus(tmp_path)

    first = inspect_historical_newspapers_grouping_evidence_v1(source_root=source_root)
    second = inspect_historical_newspapers_grouping_evidence_v1(source_root=source_root)

    assert first == second
    assert first["reviewed_page_count"] == 50
    assert first["declared_metadata_keys_reviewed"] == []
    assert first["grouping_candidate_fields"] == []
    assert first["metadata_attribute_fields_reviewed"] == []
    assert first["page_xml_metadata_fields_reviewed"] == [
        "Comments",
        "Created",
        "Creator",
        "LastChange",
        "imageFilename",
        "imageHeight",
        "imageWidth",
    ]


@pytest.mark.parametrize("grouping_key", ["issue", "issue_id", "publication", "work_id"])
def test_declared_grouping_key_cannot_be_silently_classified_as_absent(
    tmp_path: Path,
    grouping_key: str,
) -> None:
    source_root = _write_page_xml_corpus(
        tmp_path,
        declared_grouping_key=grouping_key,
    )

    evidence = inspect_historical_newspapers_grouping_evidence_v1(source_root=source_root)

    assert evidence["declared_metadata_keys_reviewed"] == [grouping_key]
    assert evidence["grouping_candidate_fields"] == [grouping_key]
    assert evidence != cast(
        "dict[str, object]",
        load_historical_newspapers_role_authority_decision_v1()["grouping_evidence"],
    )


def test_grouping_inventory_rejects_symlinked_source_root(tmp_path: Path) -> None:
    source_root = _write_page_xml_corpus(tmp_path / "source")
    link = tmp_path / "linked-source"
    try:
        link.symlink_to(source_root, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(
        HistoricalNewspapersRoleAuthorityValidationError,
        match="grouping source is invalid",
    ):
        inspect_historical_newspapers_grouping_evidence_v1(source_root=link)


def test_role_authority_rejects_historical_dataset_authorization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = load_ocr_slice_authority_registry_v1()
    definitions = tuple(
        replace(
            definition,
            coverage_status="authorized_bounded_candidate",
            authorized_dataset_ids=("historical-newspapers-ground-truth-v1",),
        )
        if definition.slice_id == "scan"
        else definition
        for definition in registry.slice_definitions
    )

    class _RegistryWithHistoricalAuthorization:
        slice_definitions = definitions

    monkeypatch.setattr(
        role_authority,
        "load_ocr_slice_authority_registry_v1",
        _RegistryWithHistoricalAuthorization,
    )

    with pytest.raises(
        HistoricalNewspapersRoleAuthorityValidationError,
        match="must remain blocked",
    ):
        load_historical_newspapers_role_authority_decision_v1()


def test_role_authority_adds_no_historical_rejection_for_replacement_dataset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = load_ocr_slice_authority_registry_v1()
    definitions = tuple(
        replace(
            definition,
            coverage_status="authorized_bounded_candidate",
            authorized_dataset_ids=("replacement-scan-corpus-v1",),
        )
        if definition.slice_id == "scan"
        else definition
        for definition in registry.slice_definitions
    )

    class _RegistryWithReplacementAuthorization:
        slice_definitions = definitions

    monkeypatch.setattr(
        role_authority,
        "load_ocr_slice_authority_registry_v1",
        _RegistryWithReplacementAuthorization,
    )

    decision = load_historical_newspapers_role_authority_decision_v1()

    assert decision["dataset_id"] == "historical-newspapers-ground-truth-v1"


def test_slice_authority_keeps_historical_blocked_after_replacement_authorization() -> None:
    registry = load_ocr_slice_authority_registry_v1()
    scan = next(
        definition for definition in registry.slice_definitions if definition.slice_id == "scan"
    )

    assert scan.coverage_status == "authorized_bounded_candidate"
    assert scan.authorized_dataset_ids == ("ocr-d-gt-vd-sbb",)


def test_slice_authority_rejects_missing_role_decision(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        role_authority,
        "P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH",
        tmp_path / "missing-role-decision.json",
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="role-authority blocker failed validation",
    ):
        load_ocr_slice_authority_registry_v1()


def test_slice_authority_rejects_tampered_role_decision(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = load_historical_newspapers_role_authority_decision_v1()
    role = cast("dict[str, object]", payload["role_authority"])
    role["release_slice_authority"] = "authorized"
    _reseal(payload)
    path = tmp_path / "tampered-role-decision.json"
    path.write_bytes(_canonical_json_bytes(payload))
    monkeypatch.setattr(
        role_authority,
        "P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH",
        path,
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="role-authority blocker failed validation",
    ):
        load_ocr_slice_authority_registry_v1()


def test_slice_authority_rejects_noncanonical_role_decision(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    payload = load_historical_newspapers_role_authority_decision_v1()
    path = tmp_path / "noncanonical-role-decision.json"
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    monkeypatch.setattr(
        role_authority,
        "P6_Q01_HISTORICAL_NEWSPAPERS_ROLE_AUTHORITY_PATH",
        path,
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="role-authority blocker failed validation",
    ):
        load_ocr_slice_authority_registry_v1()


def test_slice_authority_binds_expected_role_decision_seal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        slice_authority,
        "_HISTORICAL_NEWSPAPERS_ROLE_DECISION_SHA256",
        "0" * 64,
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="role-authority blocker drifted",
    ):
        load_ocr_slice_authority_registry_v1()


def test_historical_blocker_is_dataset_scoped_for_replacement_scan() -> None:
    registry = load_ocr_slice_authority_registry_v1()
    membership = slice_authority.load_ocr_slice_case_membership_authority_v1()
    definitions = tuple(
        replace(
            definition,
            coverage_status="authorized_bounded_candidate",
            authorized_dataset_ids=("replacement-scan-corpus-v1",),
        )
        if definition.slice_id == "scan"
        else definition
        for definition in registry.slice_definitions
    )

    blocker = cast(
        "Callable[..., None]",
        getattr(slice_authority, "_validate_historical_newspapers_role_blocker_v1"),
    )
    blocker(
        slice_definitions=definitions,
        membership_authority=membership,
    )


def test_historical_blocker_rejects_historical_case_membership() -> None:
    registry = load_ocr_slice_authority_registry_v1()
    membership = slice_authority.load_ocr_slice_case_membership_authority_v1()
    historical_case = replace(
        membership.cases[0],
        dataset_id="historical-newspapers-ground-truth-v1",
    )
    blocker = cast(
        "Callable[..., None]",
        getattr(slice_authority, "_validate_historical_newspapers_role_blocker_v1"),
    )

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="conflicts with the Historical Newspapers role blocker",
    ):
        blocker(
            slice_definitions=registry.slice_definitions,
            membership_authority=replace(membership, cases=(historical_case,)),
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("page_level_random_split_allowed", True),
        ("release_slice_authority", "authorized"),
        ("assigned_case_count", 1),
    ],
)
def test_resealed_role_authority_overclaim_is_rejected(
    field: str,
    value: object,
) -> None:
    payload = load_historical_newspapers_role_authority_decision_v1()
    role = cast("dict[str, object]", payload["role_authority"])
    role[field] = value
    _reseal(payload)

    with pytest.raises(
        HistoricalNewspapersRoleAuthorityValidationError,
        match="content drifted",
    ):
        validate_historical_newspapers_role_authority_decision_v1(payload)


def test_resealed_replacement_requirement_removal_is_rejected() -> None:
    payload = load_historical_newspapers_role_authority_decision_v1()
    decision = cast("dict[str, object]", payload["decision"])
    decision["required_next_evidence"] = []
    _reseal(payload)

    with pytest.raises(
        HistoricalNewspapersRoleAuthorityValidationError,
        match="content drifted",
    ):
        validate_historical_newspapers_role_authority_decision_v1(payload)


def test_decision_is_public_safe_hash_only_control_evidence() -> None:
    serialized = _canonical_json_bytes(
        load_historical_newspapers_role_authority_decision_v1()
    ).decode()

    assert "E:\\" not in serialized
    assert "provider_response" not in serialized
    assert "api_key" not in serialized
    assert "password" not in serialized
    assert '"cases"' not in serialized
    assert '"ground_truth_content_persisted":false' in serialized


@pytest.mark.auth_local_real
def test_real_historical_newspapers_role_authority_revalidates() -> None:
    root = os.environ.get("ZEPHYR_P6_Q01_HISTORICAL_NEWSPAPERS_GT_ROOT")
    if root is None:
        pytest.skip("real Historical Newspapers authority proof requires explicit opt-in")

    decision = verify_historical_newspapers_role_authority_decision_v1(source_root=Path(root))

    role = cast("dict[str, object]", decision["role_authority"])
    assert role["assigned_case_count"] == 0
    assert role["release_slice_authority"] == "blocked"
