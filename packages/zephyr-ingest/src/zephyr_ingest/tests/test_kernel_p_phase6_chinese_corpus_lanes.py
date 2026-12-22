from __future__ import annotations

import hashlib
import json
import os
import subprocess
import traceback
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
    assert pilot.minimum_independent_transcribers == 0
    assert pilot.minimum_reviewers == 1
    assert pilot_payload["minimum_transcription_passes"] == 2
    assert pilot.minimum_transcription_passes == 2
    assert pilot.minimum_pass_separation_seconds == 86_400
    assert pilot_payload["blind_previous_pass_required"] is True
    assert pilot.pass_content_sha256_required is True
    assert pilot.pass_timestamp_evidence_required is True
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


def test_storage_policy_inherits_encryption_and_repository_whitelist() -> None:
    payload = _payload()
    storage = cast("dict[str, object]", payload["storage_policy"])

    assert storage == {
        "allowed_repository_artifacts": [
            "aggregate_role_counts",
            "hash_only_receipt_manifest",
            "policy_registry",
        ],
        "authority_source_storage_policy_inherited": True,
        "encryption_at_rest_required": True,
        "external_root_environment_variable": "ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT",
        "private_content_in_repository_allowed": False,
        "private_image_or_ground_truth_in_repository_allowed": False,
        "raw_absolute_path_in_control_plane_allowed": False,
        "raw_locator_in_registry_allowed": False,
        "runtime_root_authorized_by_operator_required": True,
    }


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
            "lane content drifted",
        ),
        (
            "synthetic_controlled_regression",
            "provider_output_allowed_in_ground_truth",
            True,
            "lane content drifted",
        ),
        (
            "single_reviewer_pilot",
            "blocked_claims",
            ["real_world_chinese_release_authority"],
            "lane content drifted",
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
        match="lane content drifted",
    ):
        validate_chinese_corpus_lane_contract_v1(payload)


@pytest.mark.parametrize(
    ("lane_id", "status"),
    [
        ("independent_human_real_world_authority", "real_world_authority_verified"),
        ("synthetic_controlled_regression", "real_world_authority_verified"),
        ("single_reviewer_pilot", "real_world_authority_verified"),
    ],
)
def test_resealed_contract_rejects_positive_authority_claim_injection(
    monkeypatch: pytest.MonkeyPatch,
    lane_id: str,
    status: str,
) -> None:
    payload = _payload()
    lanes = cast("list[dict[str, object]]", payload["lanes"])
    lane = next(item for item in lanes if item["lane_id"] == lane_id)
    allowed_claims = cast("list[str]", lane["allowed_claims"])
    allowed_claims.append("real_world_chinese_release_authority")
    lane["status"] = status
    resealed = _reseal(payload)
    monkeypatch.setattr(
        chinese_corpus_lanes,
        "P6_Q01_CHINESE_CORPUS_LANE_CONTRACT_SHA256",
        resealed,
    )

    with pytest.raises(ChineseCorpusLaneValidationError, match="lane content drifted"):
        validate_chinese_corpus_lane_contract_v1(payload)


def test_loader_rejects_duplicate_keys(tmp_path: Path) -> None:
    path = tmp_path / "duplicate.json"
    path.write_text('{"schema_version":"a","schema_version":"b"}\n', encoding="utf-8")

    with pytest.raises(
        ChineseCorpusLaneValidationError,
        match="^lane contract contains duplicate JSON keys$",
    ):
        load_chinese_corpus_lane_contract_v1(path)


@pytest.mark.parametrize(
    "sensitive_key",
    [
        r"D:\Secret_Corpus\tenant-alpha",
        "/srv/private/chinese-corpus/tenant-alpha",
        "api_key=private-control-plane-value",
    ],
)
def test_loader_redacts_duplicate_key_content(
    tmp_path: Path,
    sensitive_key: str,
) -> None:
    path = tmp_path / "sensitive-duplicate.json"
    encoded_key = json.dumps(sensitive_key)
    path.write_text(f"{{{encoded_key}:1,{encoded_key}:2}}\n", encoding="utf-8")

    with pytest.raises(
        ChineseCorpusLaneValidationError,
        match="^lane contract contains duplicate JSON keys$",
    ) as raised:
        load_chinese_corpus_lane_contract_v1(path)

    rendered = "".join(traceback.format_exception(raised.value))
    assert sensitive_key not in rendered


def test_loader_rejects_symlink(tmp_path: Path) -> None:
    link = tmp_path / "contract-link.json"
    try:
        link.symlink_to(P6_Q01_CHINESE_CORPUS_LANE_PATH)
    except OSError as exc:
        pytest.skip(f"symlink creation is unavailable: {exc}")

    with pytest.raises(ChineseCorpusLaneValidationError, match="traverses a link"):
        load_chinese_corpus_lane_contract_v1(link)


def test_loader_rejects_parent_symlink(tmp_path: Path) -> None:
    real = tmp_path / "real"
    real.mkdir()
    (real / "contract.json").write_bytes(P6_Q01_CHINESE_CORPUS_LANE_PATH.read_bytes())
    linked_parent = tmp_path / "linked-parent"
    try:
        linked_parent.symlink_to(real, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation is unavailable: {exc}")

    with pytest.raises(ChineseCorpusLaneValidationError, match="traverses a link"):
        load_chinese_corpus_lane_contract_v1(linked_parent / "contract.json")


@pytest.mark.skipif(os.name != "nt", reason="Windows junction behavior")
def test_loader_rejects_parent_junction(tmp_path: Path) -> None:
    real = tmp_path / "real"
    real.mkdir()
    (real / "contract.json").write_bytes(P6_Q01_CHINESE_CORPUS_LANE_PATH.read_bytes())
    linked_parent = tmp_path / "linked-parent"
    completed = subprocess.run(
        ["cmd.exe", "/d", "/c", "mklink", "/J", str(linked_parent), str(real)],
        check=False,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if completed.returncode != 0:
        pytest.skip("Windows junction creation is unavailable")

    with pytest.raises(ChineseCorpusLaneValidationError, match="traverses a link"):
        load_chinese_corpus_lane_contract_v1(linked_parent / "contract.json")


def test_loader_rejects_parent_traversal(tmp_path: Path) -> None:
    nested = tmp_path / "nested"
    nested.mkdir()
    contract = tmp_path / "contract.json"
    contract.write_bytes(P6_Q01_CHINESE_CORPUS_LANE_PATH.read_bytes())

    with pytest.raises(ChineseCorpusLaneValidationError, match="path boundary"):
        load_chinese_corpus_lane_contract_v1(nested / ".." / "contract.json")


def test_loader_redacts_absolute_path_from_io_error(tmp_path: Path) -> None:
    private_path = (tmp_path / "private-corpus" / "missing-contract.json").absolute()

    with pytest.raises(
        ChineseCorpusLaneValidationError,
        match="^lane contract cannot be read$",
    ) as raised:
        load_chinese_corpus_lane_contract_v1(private_path)

    rendered = "".join(traceback.format_exception(raised.value))
    assert str(private_path) not in rendered
    assert raised.value.__cause__ is None


def test_loader_normalizes_identity_io_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_fstat(_descriptor: int) -> os.stat_result:
        raise OSError("private identity diagnostic")

    monkeypatch.setattr(chinese_corpus_lanes.os, "fstat", fail_fstat)

    with pytest.raises(
        ChineseCorpusLaneValidationError,
        match="^lane contract cannot be read$",
    ) as raised:
        load_chinese_corpus_lane_contract_v1()

    rendered = "".join(traceback.format_exception(raised.value))
    assert "private identity diagnostic" not in rendered
    assert raised.value.__cause__ is None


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
