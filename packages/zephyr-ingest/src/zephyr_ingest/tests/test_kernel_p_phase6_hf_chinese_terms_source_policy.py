from __future__ import annotations

import hashlib
import json
import os
from copy import deepcopy
from pathlib import Path
from typing import Callable, cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_hf_chinese_terms_source_policy as policy_module
from zephyr_ingest.testing.kernel_p_phase6_chinese_authority_source import (
    P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256,
    load_chinese_authority_source_policy_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_hf_chinese_source_selection import (
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256,
    P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256,
    load_hf_chinese_source_selection_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_hf_chinese_terms_source_policy import (
    P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256,
    P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_FILE_SHA256,
    P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_PATH,
    HfChineseTermsSourcePolicyValidationError,
    load_hf_chinese_terms_source_policy_v1,
    validate_hf_chinese_terms_source_policy_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
)


def _payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_PATH.read_bytes()),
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
        policy_module,
        "P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256",
        evidence,
    )
    validate_hf_chinese_terms_source_policy_v1(payload)


def test_reconciliation_binds_both_accepted_source_lanes() -> None:
    policy = load_hf_chinese_terms_source_policy_v1()
    bindings = cast("dict[str, dict[str, object]]", policy["input_bindings"])
    selection = load_hf_chinese_source_selection_v1()
    private_policy = load_chinese_authority_source_policy_v1()

    assert bindings["public_hf_source_selection"]["evidence_sha256"] == (
        P6_Q01_HF_CHINESE_SOURCE_SELECTION_EVIDENCE_SHA256
    )
    assert bindings["public_hf_source_selection"]["file_sha256"] == (
        P6_Q01_HF_CHINESE_SOURCE_SELECTION_FILE_SHA256
    )
    assert bindings["private_source_policy"]["policy_sha256"] == (
        P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256
    )
    assert bindings["private_source_policy"]["file_sha256"] == (
        P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256
    )
    assert selection["gate_id"] == bindings["public_hf_source_selection"]["gate_id"]
    assert private_policy["gate_id"] == bindings["private_source_policy"]["gate_id"]


def test_public_hf_lane_can_enter_only_the_controlled_acquisition_gate() -> None:
    policy = load_hf_chinese_terms_source_policy_v1()
    entry = cast("dict[str, object]", policy["acquisition_entry"])
    lanes = cast("dict[str, dict[str, object] | str]", policy["lane_reconciliation"])
    public_lane = cast("dict[str, object]", lanes["public_hf_evaluation_lane"])

    assert entry["gate_entry_authorized"] is True
    assert entry["asset_download_completed"] is False
    assert entry["next_gate"] == "Kernel-P-Phase6-P6-Q01-HF-CHINESE-ACQUISITION01"
    assert public_lane["internal_evaluation_policy_status"] == (
        "eligible_for_separate_controlled_acquisition_gate"
    )
    assert public_lane["purpose"] == "internal_ocr_benchmark_evaluation_only"
    assert public_lane["original_document_redistribution_authorized"] is False
    assert public_lane["commercial_product_use_authorized"] is False
    assert public_lane["release_authority"] is False


def test_private_policy_is_unchanged_and_not_superseded() -> None:
    policy = load_hf_chinese_terms_source_policy_v1()
    lanes = cast("dict[str, dict[str, object] | str]", policy["lane_reconciliation"])
    private_lane = cast("dict[str, object]", lanes["private_source_lane"])
    private_policy = load_chinese_authority_source_policy_v1()
    source = cast("dict[str, object]", private_policy["source_policy"])

    assert lanes["relationship"] == "independent_lanes_with_no_implicit_policy_supersession"
    assert private_lane == {
        "allowed_license_ids_changed": False,
        "policy_amended": False,
        "source_scope_changed": False,
        "status": "unchanged_parallel_lane",
    }
    assert source["source_scope"] == "rights_cleared_private_chinese_document_corpus"


def test_terms_facts_do_not_become_per_asset_rights_or_redistribution_authority() -> None:
    policy = load_hf_chinese_terms_source_policy_v1()
    terms = cast("dict[str, dict[str, object]]", policy["terms_observation"])
    lanes = cast("dict[str, dict[str, object] | str]", policy["lane_reconciliation"])
    public_lane = cast("dict[str, object]", lanes["public_hf_evaluation_lane"])

    assert terms["dataset_card"]["license_declaration"] == "apache-2.0"
    assert terms["dataset_card"]["license_declaration_scope"] == (
        "publisher_dataset_card_declaration_not_per_asset_provenance"
    )
    assert terms["dataset_card"]["source_statement"] == ("sampled_from_private_document_datasets")
    assert terms["hugging_face_terms"]["live_document_recheck_required"] is True
    assert terms["hugging_face_terms"]["terms_snapshot_status"] == (
        "live_unversioned_semantics_observed_not_byte_pinned"
    )
    assert public_lane["per_asset_rights_status"] == "not_independently_enumerated"


def test_reconciliation_does_not_change_chinese_authority() -> None:
    policy = load_hf_chinese_terms_source_policy_v1()
    effect = cast("dict[str, object]", policy["authority_effect"])
    authority = load_ocr_slice_authority_registry_v1()

    assert all(value is False for value in effect.values())
    assert authority.slice("chinese").authorized_dataset_ids == ()
    assert "chinese" not in authority.coverage_contract.authorized_slices
    assert "chinese_slice_authority_not_claimed" in cast("list[str]", policy["nonclaims"])


def _authorize_redistribution(payload: dict[str, object]) -> None:
    effect = cast("dict[str, object]", payload["authority_effect"])
    effect["redistribution_authorized"] = True


def _claim_download(payload: dict[str, object]) -> None:
    entry = cast("dict[str, object]", payload["acquisition_entry"])
    entry["asset_download_completed"] = True


def _claim_commercial_use(payload: dict[str, object]) -> None:
    lanes = cast("dict[str, dict[str, object] | str]", payload["lane_reconciliation"])
    public_lane = cast("dict[str, object]", lanes["public_hf_evaluation_lane"])
    public_lane["commercial_product_use_authorized"] = True


def _amend_private_policy(payload: dict[str, object]) -> None:
    lanes = cast("dict[str, dict[str, object] | str]", payload["lane_reconciliation"])
    private_lane = cast("dict[str, object]", lanes["private_source_lane"])
    private_lane["policy_amended"] = True


def _remove_terms_recheck(payload: dict[str, object]) -> None:
    terms = cast("dict[str, dict[str, object]]", payload["terms_observation"])
    terms["hugging_face_terms"]["live_document_recheck_required"] = False


def _drift_source_selection_hash(payload: dict[str, object]) -> None:
    bindings = cast("dict[str, dict[str, object]]", payload["input_bindings"])
    bindings["public_hf_source_selection"]["evidence_sha256"] = "a" * 64


def _add_nested_unknown(payload: dict[str, object]) -> None:
    terms = cast("dict[str, dict[str, object]]", payload["terms_observation"])
    terms["dataset_card"]["asset_rights_cleared"] = True


@pytest.mark.parametrize(
    "mutator",
    [
        _authorize_redistribution,
        _claim_download,
        _claim_commercial_use,
        _amend_private_policy,
        _remove_terms_recheck,
        _drift_source_selection_hash,
        _add_nested_unknown,
    ],
)
def test_resealed_policy_and_authority_drift_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
    mutator: Callable[[dict[str, object]], None],
) -> None:
    payload = deepcopy(_payload())
    mutator(payload)
    with pytest.raises(HfChineseTermsSourcePolicyValidationError):
        _validate_resealed(monkeypatch, payload)


def test_unknown_duplicate_and_linked_controls_are_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    unknown_payload = _payload()
    unknown_payload["download_authorized"] = True
    unknown = tmp_path / "unknown.json"
    unknown.write_text(json.dumps(unknown_payload), encoding="utf-8")
    monkeypatch.setattr(
        policy_module,
        "P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_FILE_SHA256",
        hashlib.sha256(unknown.read_bytes()).hexdigest(),
    )
    with pytest.raises(HfChineseTermsSourcePolicyValidationError, match="keys drifted"):
        load_hf_chinese_terms_source_policy_v1(unknown)

    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version":"a","schema_version":"b"}', encoding="utf-8")
    monkeypatch.setattr(
        policy_module,
        "P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_FILE_SHA256",
        hashlib.sha256(duplicate.read_bytes()).hexdigest(),
    )
    with pytest.raises(HfChineseTermsSourcePolicyValidationError, match="duplicate JSON key"):
        load_hf_chinese_terms_source_policy_v1(duplicate)

    source = tmp_path / "source.json"
    source.write_bytes(P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_PATH.read_bytes())
    linked = tmp_path / "linked.json"
    try:
        os.link(source, linked)
    except OSError as exc:
        pytest.skip(f"hardlink creation is unavailable: {exc}")
    with pytest.raises(HfChineseTermsSourcePolicyValidationError, match="single-link"):
        load_hf_chinese_terms_source_policy_v1(linked)


def test_checked_in_file_and_semantic_seals_are_exact() -> None:
    raw = P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_PATH.read_bytes()
    payload = _payload()
    unsigned = dict(payload)
    del unsigned["evidence_sha256"]

    assert hashlib.sha256(raw).hexdigest() == P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_FILE_SHA256
    assert hashlib.sha256(_canonical(unsigned)).hexdigest() == (
        P6_Q01_HF_CHINESE_TERMS_SOURCE_POLICY_EVIDENCE_SHA256
    )
