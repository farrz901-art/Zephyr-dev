from __future__ import annotations

import hashlib
import json
import os
from copy import deepcopy
from pathlib import Path
from typing import Callable, cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_ccocrv2_terms_selector as selector_module
from zephyr_ingest.testing.kernel_p_phase6_ccocrv2_terms_selector import (
    P6_Q01_CCOCRV2_GITHUB_COMMIT,
    P6_Q01_CCOCRV2_HF_REVISION,
    P6_Q01_CCOCRV2_TERMS_SELECTOR_EVIDENCE_SHA256,
    P6_Q01_CCOCRV2_TERMS_SELECTOR_FILE_SHA256,
    P6_Q01_CCOCRV2_TERMS_SELECTOR_PATH,
    Ccocrv2AcquisitionNotAuthorizedError,
    Ccocrv2TermsSelectorValidationError,
    assert_ccocrv2_acquisition_authorized_v1,
    load_ccocrv2_terms_selector_v1,
    validate_ccocrv2_terms_selector_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
)


def _payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(P6_Q01_CCOCRV2_TERMS_SELECTOR_PATH.read_bytes()),
    )


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _validate_resealed(
    monkeypatch: pytest.MonkeyPatch,
    payload: dict[str, object],
) -> None:
    unsigned = dict(payload)
    unsigned.pop("evidence_sha256", None)
    evidence = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()
    payload["evidence_sha256"] = evidence
    monkeypatch.setattr(
        selector_module,
        "P6_Q01_CCOCRV2_TERMS_SELECTOR_EVIDENCE_SHA256",
        evidence,
    )
    validate_ccocrv2_terms_selector_v1(payload)


def _claim_asset_rights(payload: dict[str, object]) -> None:
    terms = cast("dict[str, object]", payload["terms"])
    terms["dataset_asset_license_status"] = "resolved"
    terms["redistribution_authorized"] = True


def _authorize_acquisition(payload: dict[str, object]) -> None:
    acquisition = cast("dict[str, object]", payload["acquisition"])
    acquisition["authorized"] = True
    acquisition["corpus_downloaded"] = True


def _include_qa_as_transcription(payload: dict[str, object]) -> None:
    task_scope = cast("dict[str, object]", payload["task_scope"])
    task_scope["eligible_subtasks"] = [
        "recognition/multi_lingual_recognition",
        "recognition/natural_scene_recognition",
        "qa/dashboards_numeric_qa",
    ]


def _allow_provider_output(payload: dict[str, object]) -> None:
    policy = cast("dict[str, object]", payload["selector_policy"])
    policy["provider_output_allowed"] = True
    payload["provider_executed"] = True


def _claim_authority(payload: dict[str, object]) -> None:
    effect = cast("dict[str, object]", payload["authority_effect"])
    effect["chinese_authority_granted"] = True
    effect["main_slice_authority_changed"] = True


def _assign_roles(payload: dict[str, object]) -> None:
    roles = cast("dict[str, object]", payload["role_readiness"])
    roles["assigned_role_group_count"] = 1_790
    roles["holdout_membership_disclosed"] = True
    roles["role_assignment_status"] = "authorized"


def _accept_image_hash_as_source_group(payload: dict[str, object]) -> None:
    roles = cast("dict[str, object]", payload["role_readiness"])
    roles["image_hashes_are_sufficient_source_groups"] = True
    roles["source_document_grouping_status"] = "resolved"


def test_checked_in_selector_pins_official_revisions_and_inventory() -> None:
    selector = load_ccocrv2_terms_selector_v1()
    sources = cast("dict[str, dict[str, object]]", selector["official_sources"])
    inventory = cast("dict[str, object]", selector["inventory"])
    recognition = cast("dict[str, object]", inventory["recognition"])

    assert sources["huggingface"]["revision_sha"] == P6_Q01_CCOCRV2_HF_REVISION
    assert sources["github"]["commit_sha"] == P6_Q01_CCOCRV2_GITHUB_COMMIT
    assert inventory["all_file_count"] == 21_307
    assert inventory["all_size_bytes"] == 5_189_952_242
    assert inventory["all_inventory_sha256"] == (
        "5b744a2c0d77ee70befdba1389db3252fe4aacddee44e9b853175224b6ee2426"
    )
    assert recognition["fully_paired_stem_count"] == 1_790
    assert recognition["answer_count"] == recognition["question_count"] == 1_790
    assert recognition["image_unique_lfs_sha256_count"] == 1_790
    assert recognition["image_hash_overlap_outside_recognition_count"] == 0


def test_terms_fail_closed_on_aggregate_mit_label_and_software_license() -> None:
    selector = load_ccocrv2_terms_selector_v1()
    terms = cast("dict[str, object]", selector["terms"])
    acquisition = cast("dict[str, object]", selector["acquisition"])

    assert terms == {
        "dataset_asset_license_status": "unresolved",
        "github_license_id": "MIT",
        "github_license_scope": "software_and_associated_documentation_only",
        "huggingface_card_license_declaration": "mit",
        "huggingface_license_status": "aggregate_metadata_label_without_standalone_data_license",
        "per_asset_provenance_manifest_present": False,
        "redistribution_authorized": False,
        "terms_status": "blocked_not_eligible_for_acquisition",
    }
    assert acquisition["authorized"] is False
    assert acquisition["corpus_downloaded"] is False
    with pytest.raises(Ccocrv2AcquisitionNotAuthorizedError, match="per-asset rights"):
        assert_ccocrv2_acquisition_authorized_v1()


def test_only_recognition_answers_are_canonical_transcription_candidates() -> None:
    selector = load_ccocrv2_terms_selector_v1()
    scope = cast("dict[str, object]", selector["task_scope"])

    assert scope["eligible_subtasks"] == [
        "recognition/multi_lingual_recognition",
        "recognition/natural_scene_recognition",
    ]
    assert scope["excluded_task_roots"] == {
        "extraction": "structured_key_information_answer_not_canonical_transcription",
        "grounding": "coordinate_or_object_grounding_answer_not_canonical_transcription",
        "parsing": "structured_document_parse_not_canonical_transcription",
        "qa": "question_answer_not_canonical_transcription",
    }
    assert scope["recognition_answer_status"] == (
        "canonical_transcription_candidate_pending_asset_audit"
    )


def test_selector_policies_are_ground_truth_only_and_authority_neutral() -> None:
    selector = load_ccocrv2_terms_selector_v1()
    policy = cast("dict[str, object]", selector["selector_policy"])
    chinese = cast("dict[str, object]", policy["chinese"])
    english = cast("dict[str, object]", policy["english"])
    mixed = cast("dict[str, object]", policy["mixed_language"])
    numeric = cast("dict[str, object]", policy["numeric_dense"])

    assert policy["eligible_answer_root"] == "recognition"
    assert policy["ground_truth_field"] == "answer"
    assert policy["provider_output_allowed"] is False
    assert chinese["directory_label_hint_count"] == 190
    assert english["directory_label_hint_count"] == 20
    assert chinese["authority_positive_count"] == 0
    assert english["authority_positive_count"] == 0
    assert mixed["authority_positive_count"] == 0
    assert numeric["authority_positive_count"] == 0


def test_source_grouping_and_main_authority_remain_unresolved() -> None:
    selector = load_ccocrv2_terms_selector_v1()
    roles = cast("dict[str, object]", selector["role_readiness"])
    effect = cast("dict[str, object]", selector["authority_effect"])
    authority = load_ocr_slice_authority_registry_v1()

    assert roles["image_hash_group_count"] == 1_790
    assert roles["image_hashes_are_sufficient_source_groups"] is False
    assert roles["required_group_key"] == ("image_lfs_sha256_plus_upstream_source_document_id")
    assert roles["assigned_role_group_count"] == 0
    assert roles["holdout_membership_disclosed"] is False
    assert all(value is False for value in effect.values())
    assert authority.coverage_contract.authorized_slices == (
        "clean",
        "degraded",
        "scan",
        "receipt",
    )
    for slice_id in ("chinese", "english", "numeric_dense", "mixed_language"):
        assert authority.slice(slice_id).authorized_dataset_ids == ()


@pytest.mark.parametrize(
    "mutator",
    [
        _claim_asset_rights,
        _authorize_acquisition,
        _include_qa_as_transcription,
        _allow_provider_output,
        _claim_authority,
        _assign_roles,
        _accept_image_hash_as_source_group,
    ],
)
def test_resealed_rights_scope_and_authority_overclaims_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
    mutator: Callable[[dict[str, object]], None],
) -> None:
    payload = deepcopy(_payload())
    mutator(payload)
    with pytest.raises(Ccocrv2TermsSelectorValidationError):
        _validate_resealed(monkeypatch, payload)


def test_unknown_duplicate_and_linked_selector_files_are_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _payload()
    payload["provider_output"] = {}
    unknown = tmp_path / "unknown.json"
    unknown.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(Ccocrv2TermsSelectorValidationError, match="file seal"):
        load_ccocrv2_terms_selector_v1(unknown)

    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"a","schema_version":"b"}', encoding="utf-8")
    monkeypatch_file_hash = hashlib.sha256(duplicate.read_bytes()).hexdigest()
    monkeypatch.setattr(
        selector_module,
        "P6_Q01_CCOCRV2_TERMS_SELECTOR_FILE_SHA256",
        monkeypatch_file_hash,
    )
    with pytest.raises(Ccocrv2TermsSelectorValidationError, match="duplicate JSON key"):
        load_ccocrv2_terms_selector_v1(duplicate)

    source = tmp_path / "source.json"
    source.write_bytes(P6_Q01_CCOCRV2_TERMS_SELECTOR_PATH.read_bytes())
    linked = tmp_path / "linked.json"
    os.link(source, linked)
    with pytest.raises(Ccocrv2TermsSelectorValidationError, match="single-link regular file"):
        load_ccocrv2_terms_selector_v1(linked)


def test_checked_in_file_and_semantic_seals_are_exact() -> None:
    raw = P6_Q01_CCOCRV2_TERMS_SELECTOR_PATH.read_bytes()
    selector = _payload()
    unsigned = dict(selector)
    del unsigned["evidence_sha256"]

    assert hashlib.sha256(raw).hexdigest() == P6_Q01_CCOCRV2_TERMS_SELECTOR_FILE_SHA256
    assert hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest() == (
        P6_Q01_CCOCRV2_TERMS_SELECTOR_EVIDENCE_SHA256
    )
