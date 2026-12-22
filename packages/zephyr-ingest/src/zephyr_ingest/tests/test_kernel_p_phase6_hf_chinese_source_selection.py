from __future__ import annotations

import hashlib
import json
import os
from copy import deepcopy
from pathlib import Path
from typing import Callable, cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_hf_chinese_source_selection as selection_module
from zephyr_ingest.testing.kernel_p_phase6_chinese_authority_source import (
    load_chinese_authority_source_policy_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_hf_chinese_source_selection import (
    P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID,
    P6_Q01_HF_CHINESE_PRIMARY_REVISION,
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256,
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256,
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_PATH,
    HfChineseSourceSelectionValidationError,
    load_hf_chinese_source_selection_v1,
    validate_hf_chinese_source_selection_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
)


def _payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(P6_Q01_HF_CHINESE_SOURCE_SELECTION_PATH.read_bytes()),
    )


def _canonical(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _validate_resealed(monkeypatch: pytest.MonkeyPatch, payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    unsigned.pop("evidence_sha256", None)
    evidence = hashlib.sha256(_canonical(unsigned)).hexdigest()
    payload["evidence_sha256"] = evidence
    monkeypatch.setattr(
        selection_module,
        "P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256",
        evidence,
    )
    validate_hf_chinese_source_selection_v1(payload)


def test_primary_source_is_pinned_and_metadata_audited() -> None:
    selection = load_hf_chinese_source_selection_v1()
    candidates = cast("dict[str, dict[str, object]]", selection["candidates"])
    primary = candidates["primary"]
    audit = cast("dict[str, object]", primary["schema_audit"])
    inventory = cast("dict[str, object]", primary["file_inventory"])
    access = cast("dict[str, object]", primary["access"])

    assert primary["repository_id"] == P6_Q01_HF_CHINESE_PRIMARY_REPOSITORY_ID
    assert primary["revision_sha"] == P6_Q01_HF_CHINESE_PRIMARY_REVISION
    assert primary["decision"] == "selected_for_controlled_acquisition_and_adapter_audit"
    assert audit["row_count"] == 2000
    assert audit["zh_language_label_row_count"] == 1000
    assert audit["unique_pdf_name_count"] == 2000
    assert audit["duplicate_pdf_name_count"] == 0
    assert audit["language_classifier_diagnostic_status"] == (
        "not_executed_pending_frozen_normalization"
    )
    assert audit["language_labels_are_authority_labels"] is False
    assert "zh_han_dominant_feasibility_count" not in audit
    assert "zh_mixed_script_feasibility_count" not in audit
    assert inventory["total_bytes"] == 661_074_673
    assert access["dataset_card_source_statement"] == "sampled_from_private_document_datasets"
    assert access["redistribution_authority_claimed"] is False


def test_source_grouping_is_feasible_but_not_authorized() -> None:
    selection = load_hf_chinese_source_selection_v1()
    primary = cast(
        "dict[str, object]",
        cast("dict[str, object]", selection["candidates"])["primary"],
    )
    roles = cast("dict[str, object]", primary["role_feasibility"])

    assert roles["source_group_count"] == 853
    assert roles["zh_source_group_count"] == 445
    assert roles["cross_language_candidate_group_count"] == 12
    assert roles["group_pattern_failure_count"] == 0
    assert roles["grouping_status"] == "candidate_pending_archive_and_adapter_validation"
    assert roles["assigned_role_group_count"] == 0
    assert roles["holdout_membership_disclosed"] is False


def test_secondary_and_rejected_candidates_keep_bounded_roles() -> None:
    selection = load_hf_chinese_source_selection_v1()
    candidates = cast("dict[str, dict[str, object]]", selection["candidates"])

    assert candidates["secondary"]["repository_id"] == "calfa-ai/chiknowpo"
    assert candidates["secondary"]["limitation"] == (
        "historical_line_level_htr_does_not_replace_modern_full_page_document_authority"
    )
    assert candidates["rejected_primary"]["repository_id"] == "SWHL/ChineseOCRBench"
    assert candidates["rejected_primary"]["reason"] == (
        "qa_answer_labels_are_not_complete_page_transcription_ground_truth"
    )


def test_source_selection_does_not_promote_chinese_authority() -> None:
    selection = load_hf_chinese_source_selection_v1()
    effect = cast("dict[str, object]", selection["authority_effect"])
    authority = load_ocr_slice_authority_registry_v1()

    assert all(value is False for value in effect.values())
    assert authority.slice("chinese").authorized_dataset_ids == ()
    assert "chinese" not in authority.coverage_contract.authorized_slices
    nonclaims = cast("list[str]", selection["nonclaims"])
    assert "chinese_slice_authority_not_claimed" in nonclaims
    assert "ocrflux_upstream_document_redistribution_not_claimed" in nonclaims
    assert selection["next_gate"] == (
        "Kernel-P-Phase6-P6-Q01-HF-CHINESE-TERMS-SOURCE-POLICY-RECONCILIATION01"
    )


def test_public_hf_lane_does_not_silently_supersede_private_source_policy() -> None:
    selection = load_hf_chinese_source_selection_v1()
    policy = load_chinese_authority_source_policy_v1()
    receipt = cast("dict[str, object]", policy["receipt_contract"])
    source = cast("dict[str, object]", policy["source_policy"])

    assert "Apache-2.0" not in cast("list[str]", receipt["allowed_license_ids"])
    assert source["source_scope"] == "rights_cleared_private_chinese_document_corpus"
    assert "public_hf_terms_source_policy_reconciliation_not_completed" in cast(
        "list[str]", selection["blockers"]
    )


def _authorize(payload: dict[str, object]) -> None:
    cast("dict[str, object]", payload["authority_effect"])["chinese_slice_authorized"] = True


def _assign_roles(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    roles = cast("dict[str, object]", candidates["primary"]["role_feasibility"])
    roles["assigned_role_group_count"] = 445


def _drift_revision(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    candidates["primary"]["revision_sha"] = "a" * 40


def _remove_blocker(payload: dict[str, object]) -> None:
    blockers = cast("list[str]", payload["blockers"])
    blockers.remove("chinese_vs_mixed_language_classifier_not_frozen")


def _claim_redistribution(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    access = cast("dict[str, object]", candidates["primary"]["access"])
    access["redistribution_authority_claimed"] = True


def _drift_archive_hash(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    inventory = cast("dict[str, object]", candidates["primary"]["file_inventory"])
    archive = cast("dict[str, object]", inventory["pdf_archive"])
    archive["lfs_sha256"] = "a" * 64


def _drift_data_hash(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    inventory = cast("dict[str, object]", candidates["primary"]["file_inventory"])
    data = cast("dict[str, object]", inventory["data_jsonl"])
    data["sha256"] = "b" * 64


def _add_nested_unknown(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    access = cast("dict[str, object]", candidates["primary"]["access"])
    access["provider_output"] = "allowed"


def _drift_secondary_revision(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    candidates["secondary"]["revision_sha"] = "c" * 40


def _drift_license(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    access = cast("dict[str, object]", candidates["primary"]["access"])
    access["license_declaration"] = "unknown"


def _drift_source_statement(payload: dict[str, object]) -> None:
    candidates = cast("dict[str, dict[str, object]]", payload["candidates"])
    access = cast("dict[str, object]", candidates["primary"]["access"])
    access["dataset_card_source_statement"] = "rights_cleared_public_documents"


@pytest.mark.parametrize(
    "mutator",
    [
        _authorize,
        _assign_roles,
        _drift_revision,
        _remove_blocker,
        _claim_redistribution,
        _drift_archive_hash,
        _drift_data_hash,
        _add_nested_unknown,
        _drift_secondary_revision,
        _drift_license,
        _drift_source_statement,
    ],
)
def test_resealed_overclaim_and_boundary_drift_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
    mutator: Callable[[dict[str, object]], None],
) -> None:
    payload = deepcopy(_payload())
    mutator(payload)
    with pytest.raises(HfChineseSourceSelectionValidationError):
        _validate_resealed(monkeypatch, payload)


def test_unknown_duplicate_and_linked_files_are_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    unknown_payload = _payload()
    unknown_payload["raw_provider_output"] = {}
    unknown = tmp_path / "unknown.json"
    unknown.write_text(json.dumps(unknown_payload), encoding="utf-8")
    monkeypatch.setattr(
        selection_module,
        "P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256",
        hashlib.sha256(unknown.read_bytes()).hexdigest(),
    )
    with pytest.raises(HfChineseSourceSelectionValidationError, match="keys drifted"):
        load_hf_chinese_source_selection_v1(unknown)

    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"a","schema_version":"b"}', encoding="utf-8")
    monkeypatch.setattr(
        selection_module,
        "P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256",
        hashlib.sha256(duplicate.read_bytes()).hexdigest(),
    )
    with pytest.raises(HfChineseSourceSelectionValidationError, match="duplicate JSON key"):
        load_hf_chinese_source_selection_v1(duplicate)

    source = tmp_path / "source.json"
    source.write_bytes(P6_Q01_HF_CHINESE_SOURCE_SELECTION_PATH.read_bytes())
    linked = tmp_path / "linked.json"
    os.link(source, linked)
    with pytest.raises(HfChineseSourceSelectionValidationError, match="single-link"):
        load_hf_chinese_source_selection_v1(linked)


def test_checked_in_file_and_semantic_seals_are_exact() -> None:
    raw = P6_Q01_HF_CHINESE_SOURCE_SELECTION_PATH.read_bytes()
    payload = _payload()
    unsigned = dict(payload)
    del unsigned["evidence_sha256"]

    assert hashlib.sha256(raw).hexdigest() == P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256
    assert hashlib.sha256(_canonical(unsigned)).hexdigest() == (
        P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256
    )
