from __future__ import annotations

import hashlib
import json
import os
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_chinese_corpus_lanes as chinese_corpus_lanes
from zephyr_ingest.testing.kernel_p_phase6_chinese_authority_source import (
    P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256,
    P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256,
    load_chinese_authority_source_policy_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_chinese_corpus_lanes import (
    P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256,
    P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256,
    P6_Q01_CHINESE_CORPUS_LANE_PATH,
    ChineseCorpusLaneValidationError,
    load_chinese_corpus_lane_contract_v1,
    validate_chinese_corpus_lane_contract_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    load_ocr_slice_authority_registry_v1,
)


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")


def _payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(P6_Q01_CHINESE_CORPUS_LANE_PATH.read_text(encoding="utf-8")),
    )


def _reseal(payload: dict[str, object]) -> str:
    unsigned = deepcopy(payload)
    unsigned.pop("contract_sha256", None)
    seal = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()
    payload["contract_sha256"] = seal
    return seal


def test_checked_in_lane_contract_is_hash_bound() -> None:
    contract = load_chinese_corpus_lane_contract_v1()
    raw = P6_Q01_CHINESE_CORPUS_LANE_PATH.read_bytes()

    assert contract.contract_sha256 == P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256
    assert hashlib.sha256(raw).hexdigest() == P6_Q01_CHINESE_CORPUS_LANE_FILE_SHA256
    assert contract.status == "lane_contract_defined_corpora_not_constructed"


def test_strict_human_authority_policy_is_preserved_without_sha_drift() -> None:
    policy = load_chinese_authority_source_policy_v1()
    payload = _payload()
    binding = cast("dict[str, object]", payload["source_policy_binding"])
    strict = load_chinese_corpus_lane_contract_v1().lane("independent_human_real_world_authority")

    assert policy["policy_sha256"] == P6_Q01_CHINESE_AUTHORITY_SOURCE_POLICY_SHA256
    assert binding["policy_file_sha256"] == P6_Q01_CHINESE_AUTHORITY_SOURCE_FILE_SHA256
    assert binding["strict_independent_human_policy_preserved"] is True
    assert strict.minimum_independent_transcribers == 2
    assert strict.adjudication_required is True
    assert strict.provider_output_allowed_in_ground_truth is False


def test_synthetic_lane_is_constructible_but_never_real_world_authority() -> None:
    synthetic = load_chinese_corpus_lane_contract_v1().lane("synthetic_controlled_regression")

    assert synthetic.status == "authorized_for_construction"
    assert synthetic.ground_truth_source == "pre_render_programmatic_source_text"
    assert synthetic.minimum_independent_transcribers == 0
    assert "controlled_synthetic_chinese_ocr_regression" in synthetic.allowed_claims
    assert "real_world_chinese_release_authority" in synthetic.blocked_claims
    assert "mandatory_chinese_slice_complete" in synthetic.blocked_claims


def test_single_reviewer_double_pass_is_pilot_not_independent_authority() -> None:
    payload = _payload()
    lane_payloads = cast("list[dict[str, object]]", payload["lanes"])
    pilot_payload = next(
        lane for lane in lane_payloads if lane["lane_id"] == "single_reviewer_pilot"
    )
    pilot = load_chinese_corpus_lane_contract_v1().lane("single_reviewer_pilot")

    assert pilot.status == "authorized_for_internal_pilot"
    assert pilot.minimum_independent_transcribers == 1
    assert pilot_payload["minimum_transcription_passes"] == 2
    assert pilot_payload["blind_previous_pass_required"] is True
    assert "independent_human_transcription" in pilot.blocked_claims
    assert "real_world_chinese_release_authority" in pilot.blocked_claims


def test_provider_output_is_forbidden_from_every_ground_truth_lane() -> None:
    contract = load_chinese_corpus_lane_contract_v1()

    assert all(not lane.provider_output_allowed_in_ground_truth for lane in contract.lanes)


def test_control_plane_contains_no_authorized_absolute_runtime_path() -> None:
    serialized = P6_Q01_CHINESE_CORPUS_LANE_PATH.read_text(encoding="utf-8")

    assert "ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT" in serialized
    assert "D:\\" not in serialized
    assert "E:\\" not in serialized
    assert "ground_truth_text" not in serialized


def test_chinese_real_world_authority_remains_blocked() -> None:
    contract = load_chinese_corpus_lane_contract_v1()
    registry = load_ocr_slice_authority_registry_v1()

    assert "real_world_chinese_release_authority_not_claimed" in contract.nonclaims
    assert registry.slice("chinese").coverage_status == "blocked_pending_authority_data"
    assert registry.slice("chinese").authorized_dataset_ids == ()


@pytest.mark.parametrize(
    ("lane_id", "field", "value", "message"),
    [
        (
            "independent_human_real_world_authority",
            "minimum_independent_transcribers",
            1,
            "strict human authority lane weakened",
        ),
        (
            "synthetic_controlled_regression",
            "provider_output_allowed_in_ground_truth",
            True,
            "provider output cannot enter ground truth",
        ),
        (
            "single_reviewer_pilot",
            "blocked_claims",
            ["real_world_chinese_release_authority"],
            "single-reviewer independence overclaim",
        ),
    ],
)
def test_resealed_contract_cannot_weaken_lane_boundaries(
    monkeypatch: pytest.MonkeyPatch,
    lane_id: str,
    field: str,
    value: object,
    message: str,
) -> None:
    payload = _payload()
    lanes = cast("list[dict[str, object]]", payload["lanes"])
    lane = next(item for item in lanes if item["lane_id"] == lane_id)
    lane[field] = value
    resealed = _reseal(payload)
    monkeypatch.setattr(
        chinese_corpus_lanes,
        "P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256",
        resealed,
    )

    with pytest.raises(ChineseCorpusLaneValidationError, match=message):
        validate_chinese_corpus_lane_contract_v1(payload)


def test_resealed_contract_cannot_promote_synthetic_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _payload()
    reconciliation = cast("dict[str, object]", payload["authority_reconciliation"])
    reconciliation["synthetic_lane_satisfies_real_world_authority"] = True
    resealed = _reseal(payload)
    monkeypatch.setattr(
        chinese_corpus_lanes,
        "P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256",
        resealed,
    )

    with pytest.raises(
        ChineseCorpusLaneValidationError,
        match="authority reconciliation boundary drifted",
    ):
        validate_chinese_corpus_lane_contract_v1(payload)


def test_resealed_contract_cannot_weaken_single_reviewer_double_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = _payload()
    lanes = cast("list[dict[str, object]]", payload["lanes"])
    pilot = next(item for item in lanes if item["lane_id"] == "single_reviewer_pilot")
    pilot["minimum_transcription_passes"] = 1
    resealed = _reseal(payload)
    monkeypatch.setattr(
        chinese_corpus_lanes,
        "P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256",
        resealed,
    )

    with pytest.raises(
        ChineseCorpusLaneValidationError,
        match="single-reviewer double-pass boundary drifted",
    ):
        validate_chinese_corpus_lane_contract_v1(payload)


def test_loader_rejects_duplicate_keys(tmp_path: Path) -> None:
    path = tmp_path / "duplicate.json"
    path.write_text('{"schema_version":"a","schema_version":"b"}\n', encoding="utf-8")

    with pytest.raises(ChineseCorpusLaneValidationError, match="duplicate JSON key"):
        load_chinese_corpus_lane_contract_v1(path)


def test_loader_rejects_symlink(tmp_path: Path) -> None:
    link = tmp_path / "contract-link.json"
    try:
        link.symlink_to(P6_Q01_CHINESE_CORPUS_LANE_PATH)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(ChineseCorpusLaneValidationError, match="non-link"):
        load_chinese_corpus_lane_contract_v1(link)


def test_loader_rejects_hardlink(tmp_path: Path) -> None:
    source = tmp_path / "contract-copy.json"
    source.write_bytes(P6_Q01_CHINESE_CORPUS_LANE_PATH.read_bytes())
    link = tmp_path / "contract-hardlink.json"
    try:
        os.link(source, link)
    except OSError as exc:
        pytest.skip(f"hardlink creation is unavailable: {exc}")

    with pytest.raises(ChineseCorpusLaneValidationError, match="single-link"):
        load_chinese_corpus_lane_contract_v1(link)
