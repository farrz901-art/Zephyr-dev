from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
    resolve_ocr_dataset_slice_authority_v2,
)
from zephyr_ingest.testing.kernel_p_phase6_ocrd_terms_selector import (
    P6_Q01_OCRD_DOCUMENT_GROUPS_SHA256,
    P6_Q01_OCRD_RELEASE_COMMIT,
    P6_Q01_OCRD_RELEASE_TAG,
    P6_Q01_OCRD_TERMS_SELECTOR_EVIDENCE_SHA256,
    P6_Q01_OCRD_TERMS_SELECTOR_FILE_SHA256,
    P6_Q01_OCRD_TERMS_SELECTOR_GATE_ID,
    P6_Q01_OCRD_TERMS_SELECTOR_PATH,
    P6_Q01_OCRD_TERMS_SELECTOR_SCHEMA,
    OcrdAcquisitionNotAuthorizedError,
    OcrdTermsSelectorValidationError,
    assert_ocrd_acquisition_authorized_v2,
    load_ocrd_terms_selector_decision_v2,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _payload() -> dict[str, object]:
    value = json.loads(P6_Q01_OCRD_TERMS_SELECTOR_PATH.read_bytes())
    assert type(value) is dict
    return cast("dict[str, object]", value)


def _reseal(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    del unsigned["evidence_sha256"]
    payload["evidence_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()


def _write_payload(tmp_path: Path, payload: dict[str, object]) -> Path:
    path = tmp_path / "ocrd-decision.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _authorize_acquisition(payload: dict[str, object]) -> None:
    payload["acquisition_authorized"] = True


def _authorize_commercial_use(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["terms"])["commercial_use_allowed"] = True


def _assign_roles(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["role_assignment"])["assignment_status"] = "assigned"


def _remove_image_rights_blocker(payload: dict[str, object]) -> None:
    cast("list[str]", payload["blockers"]).remove("image_rights_per_asset_unresolved")


def _rewrite_notice_source_to_mutable_branch(payload: dict[str, object]) -> None:
    sources = cast("dict[str, object]", payload["official_sources"])
    receipt = cast("dict[str, object]", sources["data_notice_receipt"])
    receipt["source_url"] = (
        "https://raw.githubusercontent.com/OCR-D/ocrd-website/master/site/en/data.md"
    )


def _promote_enforcement_scope(payload: dict[str, object]) -> None:
    enforcement = cast("dict[str, object]", payload["acquisition_enforcement"])
    enforcement["scope"] = "repository_wide"
    enforcement["repository_acquisition_callsite_present"] = True


def test_checked_in_ocrd_decision_is_release_and_source_bound() -> None:
    decision = load_ocrd_terms_selector_decision_v2()
    release = cast("dict[str, object]", decision["release"])
    sources = cast("dict[str, object]", decision["official_sources"])
    metadata_asset = cast("dict[str, object]", release["metadata_asset"])

    assert decision["schema_version"] == P6_Q01_OCRD_TERMS_SELECTOR_SCHEMA
    assert decision["gate_id"] == P6_Q01_OCRD_TERMS_SELECTOR_GATE_ID
    assert release["tag_name"] == P6_Q01_OCRD_RELEASE_TAG
    assert release["tag_commit_sha"] == P6_Q01_OCRD_RELEASE_COMMIT
    assert release["release_id"] == 168024534
    assert release["asset_count"] == 70
    assert release["corpus_archive_count"] == 68
    assert release["corpus_archive_bytes"] == 1_636_163_418
    assert metadata_asset["sha256"] == (
        "39e87d04d9547282105dc9af30f2a4b8aa5bb36d8a4bf4ce561aaac762695451"
    )
    assert sources["license_file_sha256"] == (
        "187442db4df3afd21f2f0525739fd4beac28a62daaba3ee8d3533f60e7c33ec7"
    )
    assert sources["metadata_file_sha256"] == (
        "27251c614129c31c1175d4e0505323438683cd8609feb57ede448ac8e956be13"
    )


def test_official_data_notice_has_immutable_source_receipt() -> None:
    decision = load_ocrd_terms_selector_decision_v2()
    sources = cast("dict[str, object]", decision["official_sources"])
    receipt = cast("dict[str, object]", sources["data_notice_receipt"])

    assert receipt == {
        "blob_sha": "d93c6f07198a896104b22d6569e8f5ae9739b604",
        "commit_sha": "c1f6439c6f2e02f6388a2f46785bbaa2499191ba",
        "ground_truth_license_statement": "CC-BY-SA",
        "image_rights_caveat": ("different_licenses_may_exist_contact_project_or_owning_library"),
        "path": "site/en/data.md",
        "rendered_url": "https://ocr-d.de/en/data.html",
        "repository_url": "https://github.com/OCR-D/ocrd-website",
        "sha256": "156d68c157d1213a7b974ab99c2a8a93b4961dcfbb6513e62dbf86204f686d9a",
        "size_bytes": 3463,
        "source_url": (
            "https://raw.githubusercontent.com/OCR-D/ocrd-website/"
            "c1f6439c6f2e02f6388a2f46785bbaa2499191ba/site/en/data.md"
        ),
    }
    assert "/master/" not in cast("str", receipt["source_url"])
    assert "/main/" not in cast("str", receipt["source_url"])


def test_acquisition_enforcement_remains_helper_level() -> None:
    decision = load_ocrd_terms_selector_decision_v2()

    assert decision["acquisition_enforcement"] == {
        "bypass_test_required_before_integration": True,
        "future_integration_gate": "Kernel-P-Phase6-P6-Q01-OCRD-ACQUISITION01",
        "repository_acquisition_callsite_present": False,
        "required_before_download": True,
        "scope": "helper_level",
    }
    assert "repository_wide_acquisition_enforcement_not_claimed" in cast(
        "list[str]", decision["nonclaims"]
    )


def test_document_group_inventory_is_complete_and_exposes_release_mismatch() -> None:
    decision = load_ocrd_terms_selector_decision_v2()
    groups = cast("list[dict[str, object]]", decision["document_groups"])
    archives = [group for group in groups if group["archive_name"] is not None]
    language_counts: dict[str, int] = {}
    for group in groups:
        for language in cast("list[str]", group["languages"]):
            language_counts[language] = language_counts.get(language, 0) + 1

    assert len(groups) == 69
    assert len(archives) == 68
    assert sum(cast("int", group["page_count"]) for group in groups) == 217
    assert sum(cast("int", group["archive_size_bytes"]) for group in archives) == (1_636_163_418)
    assert language_counts == {"deu": 57, "ger": 2, "lat": 10}
    assert [group["document_id"] for group in groups if group["archive_name"] is None] == [
        "kant_aufklaerung_1784"
    ]
    assert hashlib.sha256(_canonical_json_bytes(groups)).hexdigest() == (
        P6_Q01_OCRD_DOCUMENT_GROUPS_SHA256
    )


def test_slice_inventory_preserves_positive_evidence_boundary() -> None:
    decision = load_ocrd_terms_selector_decision_v2()
    slices = {
        item["slice_id"]: item
        for item in cast("list[dict[str, object]]", decision["slice_inventory"])
    }

    assert slices["scan"]["positive_document_group_count"] == 68
    assert slices["scan"]["authority_document_group_count"] == 0
    assert slices["scan"]["status"] == ("candidate_blocked_by_image_rights_and_archive_checksums")
    for slice_id in ("degraded", "clean", "english", "mixed_language"):
        assert slices[slice_id]["positive_document_group_count"] == 0
        assert slices[slice_id]["authority_document_group_count"] == 0
    assert slices["clean"]["status"] == "blocked_absence_must_not_be_inferred_as_clean"
    assert decision["main_slice_authority_changed"] is False


def test_terms_and_archive_integrity_fail_closed() -> None:
    decision = load_ocrd_terms_selector_decision_v2()
    terms = cast("dict[str, object]", decision["terms"])
    groups = cast("list[dict[str, object]]", decision["document_groups"])
    blockers = cast("list[str]", decision["blockers"])

    assert terms["license_id"] == "CC-BY-SA-4.0"
    assert terms["image_rights_status"] == (
        "unresolved_official_notice_requires_separate_clearance"
    )
    assert terms["acquisition_allowed"] is False
    assert all(group["archive_sha256"] is None for group in groups)
    assert "image_rights_per_asset_unresolved" in blockers
    assert "corpus_archive_sha256_not_published" in blockers

    with pytest.raises(
        OcrdAcquisitionNotAuthorizedError,
        match="image_rights_per_asset_unresolved",
    ):
        assert_ocrd_acquisition_authorized_v2()


def test_selector_does_not_assign_roles_or_access_provider_or_corpus() -> None:
    decision = load_ocrd_terms_selector_decision_v2()
    role = cast("dict[str, object]", decision["role_assignment"])

    assert role == {
        "assigned_document_group_count": 0,
        "assignment_status": "not_authorized",
        "holdout_membership_disclosed": False,
        "overlap_check_status": "not_applicable_until_authorized",
    }
    assert decision["corpus_downloaded"] is False
    assert decision["metadata_asset_persisted"] is False
    assert decision["metadata_only_scan"] is True
    assert decision["provider_executed"] is False


def test_ocrd_terms_do_not_block_independent_scan_reconciliation() -> None:
    authority = load_ocr_slice_authority_registry_v1()
    coverage = authority.coverage_contract
    ocrd = resolve_ocr_dataset_slice_authority_v2("ocr-d-gt-vd-sbb")

    assert coverage.authorized_slices == ("clean", "degraded", "scan", "receipt")
    assert coverage.blocked_slices == (
        "chinese",
        "english",
        "numeric_dense",
        "mixed_language",
    )
    assert authority.slice("scan").authorized_dataset_ids == ("ocr-d-gt-vd-sbb",)
    assert (ocrd.authorized_slices, ocrd.evidence_contract_id) == (
        ("scan",),
        "ocrd_scan_authority_v1",
    )


@pytest.mark.parametrize(
    ("mutator", "error"),
    [
        (
            _authorize_acquisition,
            "decision boundary drifted",
        ),
        (
            _authorize_commercial_use,
            "terms decision drifted",
        ),
        (
            _assign_roles,
            "role assignment drifted",
        ),
        (
            _remove_image_rights_blocker,
            "blockers drifted",
        ),
        (
            _rewrite_notice_source_to_mutable_branch,
            "data notice receipt drifted",
        ),
        (
            _promote_enforcement_scope,
            "acquisition enforcement scope drifted",
        ),
    ],
)
def test_policy_overclaims_are_rejected_after_resealing(
    tmp_path: Path,
    mutator: Callable[[dict[str, object]], None],
    error: str,
) -> None:
    payload = _payload()
    mutator(payload)
    _reseal(payload)

    with pytest.raises(OcrdTermsSelectorValidationError, match=error):
        load_ocrd_terms_selector_decision_v2(_write_payload(tmp_path, payload))


def test_document_inventory_tamper_is_rejected_after_resealing(tmp_path: Path) -> None:
    payload = deepcopy(_payload())
    groups = cast("list[dict[str, object]]", payload["document_groups"])
    groups[0]["languages"] = ["eng"]
    _reseal(payload)

    with pytest.raises(
        OcrdTermsSelectorValidationError,
        match="document-group inventory drifted",
    ):
        load_ocrd_terms_selector_decision_v2(_write_payload(tmp_path, payload))


def test_duplicate_keys_and_unknown_fields_are_rejected(tmp_path: Path) -> None:
    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"a","schema_version":"b"}', encoding="utf-8")
    with pytest.raises(OcrdTermsSelectorValidationError, match="duplicate JSON key"):
        load_ocrd_terms_selector_decision_v2(duplicate)

    payload = _payload()
    payload["provider_result"] = {}
    _reseal(payload)
    with pytest.raises(OcrdTermsSelectorValidationError, match="must be an exact object"):
        load_ocrd_terms_selector_decision_v2(_write_payload(tmp_path, payload))


def test_linked_and_oversized_decision_files_are_rejected(tmp_path: Path) -> None:
    source = _write_payload(tmp_path, _payload())
    hardlink = tmp_path / "hardlink.json"
    os.link(source, hardlink)
    with pytest.raises(OcrdTermsSelectorValidationError, match="file is invalid"):
        load_ocrd_terms_selector_decision_v2(hardlink)

    symlink = tmp_path / "symlink.json"
    try:
        symlink.symlink_to(source)
    except OSError:
        pass
    else:
        with pytest.raises(OcrdTermsSelectorValidationError, match="file is invalid"):
            load_ocrd_terms_selector_decision_v2(symlink)

    oversized = tmp_path / "oversized.json"
    oversized.write_bytes(b" " * (2 * 1024 * 1024 + 1))
    with pytest.raises(OcrdTermsSelectorValidationError, match="file is invalid"):
        load_ocrd_terms_selector_decision_v2(oversized)


def test_checked_in_file_and_evidence_seals_are_exact() -> None:
    raw = P6_Q01_OCRD_TERMS_SELECTOR_PATH.read_bytes()
    decision = _payload()
    unsigned = dict(decision)
    del unsigned["evidence_sha256"]

    assert hashlib.sha256(raw).hexdigest() == P6_Q01_OCRD_TERMS_SELECTOR_FILE_SHA256
    assert hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest() == (
        P6_Q01_OCRD_TERMS_SELECTOR_EVIDENCE_SHA256
    )
