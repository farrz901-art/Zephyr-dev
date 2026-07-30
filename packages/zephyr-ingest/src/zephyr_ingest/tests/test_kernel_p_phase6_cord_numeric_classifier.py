from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_cord_numeric_classifier import (
    P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH,
    P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID,
    P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH,
    CordNumericClassifierValidationError,
    classify_canonical_ground_truth_v1,
    load_cord_numeric_classifier_evidence_v1,
    load_cord_numeric_classifier_policy_v1,
    run_cord_numeric_classifier_v1,
    validate_cord_numeric_classifier_evidence_v1,
)

_REPOSITORY_ROOT = Path(__file__).resolve().parents[5]
_WORKER_PATH = _REPOSITORY_ROOT / "tools" / "_kernel_p_phase6_cord_numeric_classifier_worker.py"
_SLICE_AUTHORITY_PATH = (
    _REPOSITORY_ROOT / "benchmarks" / "registry" / "kernel_p_phase6_ocr_slice_authority.json"
)


def _canonical_json_bytes(value: object) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()


def _reseal(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    del unsigned["evidence_sha256"]
    payload["evidence_sha256"] = hashlib.sha256(_canonical_json_bytes(unsigned)).hexdigest()


def test_numeric_classifier_policy_is_closed_reference_side_only() -> None:
    policy = load_cord_numeric_classifier_policy_v1()
    payload = json.loads(P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH.read_bytes())

    assert policy.minimum_alphanumeric_characters == 32
    assert policy.minimum_numeric_characters == 24
    assert policy.minimum_numeric_tokens == 12
    assert policy.minimum_numeric_token_ratio_basis_points == 3_000
    assert policy.minimum_numeric_character_ratio_basis_points == 2_000
    assert payload["gate_id"] == P6_Q01_CORD_NUMERIC_CLASSIFIER_GATE_ID
    assert payload["evidence_kind"] == "ground_truth_numeric_statistics"
    assert payload["holdout_policy"] == {
        "access_allowed": False,
        "authorized_roles": ["calibration", "candidate"],
        "source_split": "test",
        "status": "not_authorized",
    }
    assert payload["selection_policy"]["ground_truth_content_used_for_ranking"] is False
    assert payload["forbidden_evidence_kinds"] == [
        "provider_error",
        "provider_numeric_output",
        "provider_output",
    ]


def test_numeric_classifier_requires_every_density_predicate() -> None:
    positive = classify_canonical_ground_truth_v1(
        "ITEM 123 456 789 101 112 131 415 161 718 192 021 222"
    )
    too_few_numeric_tokens = classify_canonical_ground_truth_v1(
        "ITEM TOTAL SHOP 123 456 789 101 112 131 415 161 718 192 021"
    )
    too_low_numeric_ratio = classify_canonical_ground_truth_v1(
        " ".join(
            ["merchant"] * 30
            + [
                "123",
                "456",
                "789",
                "101",
                "112",
                "131",
                "415",
                "161",
                "718",
                "192",
                "021",
                "222",
            ]
        )
    )

    assert positive.classified_numeric_dense is True
    assert too_few_numeric_tokens.classified_numeric_dense is False
    assert too_low_numeric_ratio.classified_numeric_dense is False


def test_numeric_classifier_normalizes_fullwidth_decimal_characters() -> None:
    statistics = classify_canonical_ground_truth_v1(
        "ITEM １２３ ４５６ ７８９ １０１ １１２ １３１ ４１５ １６１ ７１８ １９２ ０２１ ２２２"
    )

    assert statistics.numeric_token_count == 12
    assert statistics.numeric_character_count == 36
    assert statistics.classified_numeric_dense is True


def test_checked_in_numeric_evidence_binds_real_development_counts() -> None:
    evidence = load_cord_numeric_classifier_evidence_v1()
    roles = cast("list[dict[str, object]]", evidence["roles"])

    assert evidence["classification_case_count"] == 900
    assert evidence["classification_case_set_sha256"] == (
        "b68833a34cd4f547367141c6db82e0c507012d7c2d7fac410541981589dc1b04"
    )
    assert [
        (
            role["evaluation_role"],
            role["source_split"],
            role["total_count"],
            role["positive_count"],
            role["selected_case_count"],
        )
        for role in roles
    ] == [
        ("calibration", "train", 800, 298, 25),
        ("candidate", "validation", 100, 31, 25),
    ]
    assert evidence["ground_truth_persisted"] is False
    assert evidence["holdout_accessed"] is False
    assert evidence["provider_executed"] is False
    assert evidence["public_artifact_allowed"] is False


def test_checked_in_numeric_membership_contains_only_hashes_and_statistics() -> None:
    evidence = load_cord_numeric_classifier_evidence_v1()
    serialized = P6_Q01_CORD_NUMERIC_CLASSIFIER_EVIDENCE_PATH.read_text(encoding="utf-8")
    roles = cast("list[dict[str, object]]", evidence["roles"])
    selected = [
        cast("dict[str, object]", item)
        for role in roles
        for item in cast("list[object]", role["selected_cases"])
    ]

    assert '"ground_truth_text"' not in serialized
    assert '"raw_ground_truth"' not in serialized
    assert "data/test-" not in serialized
    assert all(item["source_split"] in {"train", "validation"} for item in selected)
    assert all(item["slice_ids"] == ["numeric_dense", "receipt"] for item in selected)
    assert all(
        cast("dict[str, object]", item["numeric_statistics"])["classified_numeric_dense"] is True
        for item in selected
    )


def test_numeric_evidence_rejects_policy_false_positive_even_when_resealed() -> None:
    evidence = copy.deepcopy(load_cord_numeric_classifier_evidence_v1())
    roles = cast("list[dict[str, object]]", evidence["roles"])
    calibration = roles[0]
    selected = cast("list[dict[str, object]]", calibration["selected_cases"])
    statistics = cast("dict[str, object]", selected[0]["numeric_statistics"])
    statistics["numeric_token_count"] = 1
    statistics["numeric_token_ratio_basis_points"] = 10_000 // cast(
        "int", statistics["token_count"]
    )
    calibration["selected_case_set_sha256"] = hashlib.sha256(
        _canonical_json_bytes(selected)
    ).hexdigest()
    _reseal(evidence)

    with pytest.raises(
        CordNumericClassifierValidationError,
        match="selected numeric case drifted",
    ):
        validate_cord_numeric_classifier_evidence_v1(evidence)


def test_numeric_evidence_rejects_unexpected_provider_field_even_when_resealed() -> None:
    evidence = copy.deepcopy(load_cord_numeric_classifier_evidence_v1())
    roles = cast("list[dict[str, object]]", evidence["roles"])
    selected = cast("list[dict[str, object]]", roles[0]["selected_cases"])
    selected[0]["provider_output"] = "forbidden"
    roles[0]["selected_case_set_sha256"] = hashlib.sha256(
        _canonical_json_bytes(selected)
    ).hexdigest()
    _reseal(evidence)

    with pytest.raises(
        CordNumericClassifierValidationError,
        match="selected_cases\\[0\\] must be an exact object",
    ):
        validate_cord_numeric_classifier_evidence_v1(evidence)


def test_numeric_policy_byte_drift_is_rejected(tmp_path: Path) -> None:
    payload = json.loads(P6_Q01_CORD_NUMERIC_CLASSIFIER_POLICY_PATH.read_bytes())
    payload["thresholds"]["minimum_numeric_tokens"] = 11
    path = tmp_path / "policy.json"
    path.write_bytes(_canonical_json_bytes(payload))

    with pytest.raises(
        CordNumericClassifierValidationError,
        match="policy drifted",
    ):
        load_cord_numeric_classifier_policy_v1(path)


def test_numeric_worker_and_main_slice_authority_preserve_boundaries() -> None:
    worker_sha256 = hashlib.sha256(_WORKER_PATH.read_bytes()).hexdigest()
    worker_source = _WORKER_PATH.read_text(encoding="utf-8")
    slice_authority = json.loads(_SLICE_AUTHORITY_PATH.read_bytes())
    numeric = next(
        item for item in slice_authority["slice_definitions"] if item["slice_id"] == "numeric_dense"
    )

    assert worker_sha256 == "9e6c89094dfd809135a635f48031810de353db38f0239ee46835457995a14ee0"
    assert "_kernel_p_phase6_cord_v2_parquet_worker.py" in worker_source
    assert 'actual_splits != {"train", "validation"}' not in worker_source
    assert '"holdout_authorization_sha256": None' not in worker_source
    assert numeric["coverage_status"] == "blocked_pending_authority_data"
    assert numeric["authorized_dataset_ids"] == []
    assert numeric["classifier_policy_id"] == "numeric_dense_v1_pending_data_gate"


@pytest.mark.auth_local_real
def test_real_cord_numeric_classifier_repeats_and_matches_checked_evidence(
    tmp_path: Path,
) -> None:
    corpus_root_raw = os.environ.get("ZEPHYR_P6_Q01_CORD_CORPUS_ROOT")
    runtime_root_raw = os.environ.get("ZEPHYR_P6_Q01_ADAPTER_RUNTIME_ROOT")
    if corpus_root_raw is None or runtime_root_raw is None:
        pytest.skip("real CORD numeric classifier proof requires explicit external opt-in")
    work_root = tmp_path / "work"
    work_root.mkdir()

    first = run_cord_numeric_classifier_v1(
        corpus_root=Path(corpus_root_raw),
        external_runtime_root=Path(runtime_root_raw),
        work_root=work_root,
    )
    second = run_cord_numeric_classifier_v1(
        corpus_root=Path(corpus_root_raw),
        external_runtime_root=Path(runtime_root_raw),
        work_root=work_root,
    )

    assert first == second
    assert first == load_cord_numeric_classifier_evidence_v1()
