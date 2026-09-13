from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing import (
    kernel_p_phase6_ocr_slice_authority_reconciliation as reconciliation_module,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    P6_Q01_DATA01_REGISTRY_PATH,
    OcrCaseCandidateV1,
    OcrCorpusAuthorityValidationError,
    load_ocr_corpus_authority_registry_v1,
    select_ocr_cases_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority import (
    P6_Q01_SLICE01_REGISTRY_PATH,
    OcrSliceAuthorityValidationError,
    load_ocr_slice_authority_registry_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority_reconciliation import (
    P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH,
    OcrSliceAuthorityReconciliationValidationError,
    load_ocr_slice_authority_reconciliation_v1,
    validate_ocr_slice_authority_reconciliation_payload_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_puredocbench_slice_authority import (
    run_puredocbench_slice_authority_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads(P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH.read_text(encoding="utf-8")),
    )


def _reseal(payload: dict[str, object]) -> None:
    unsigned = dict(payload)
    del unsigned["reconciliation_sha256"]
    raw = json.dumps(
        unsigned,
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    payload["reconciliation_sha256"] = hashlib.sha256(raw).hexdigest()


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _write_payload(tmp_path: Path, name: str, payload: dict[str, object]) -> Path:
    path = tmp_path / name
    path.write_text(
        json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return path


def test_reconciliation_authorizes_puredoc_quality_and_existing_domain_slices() -> None:
    reconciliation = load_ocr_slice_authority_reconciliation_v1()
    decision = cast("dict[str, object]", reconciliation["decision"])
    scan = cast("dict[str, object]", reconciliation["scan_authority"])
    puredoc = cast("dict[str, object]", reconciliation["puredocbench_authority"])
    corpus = load_ocr_corpus_authority_registry_v1()
    slices = load_ocr_slice_authority_registry_v1()

    assert decision["authorized_slices"] == ["clean", "degraded", "scan", "receipt"]
    assert decision["blocked_slices"] == [
        "chinese",
        "english",
        "numeric_dense",
        "mixed_language",
    ]
    assert decision["mandatory_slice_coverage_complete"] is False
    assert corpus.coverage.covered_release_candidate_slices == (
        "clean",
        "degraded",
        "scan",
        "receipt",
    )
    assert slices.coverage_contract.authorized_slices == (
        "clean",
        "degraded",
        "scan",
        "receipt",
    )
    assert slices.slice("clean").authorized_dataset_ids == ("puredocbench-v1.0",)
    assert slices.slice("degraded").authorized_dataset_ids == ("puredocbench-v1.0",)
    assert slices.slice("scan").authorized_dataset_ids == ("ocr-d-gt-vd-sbb",)
    assert scan["case_count"] == 348
    assert scan["work_group_count"] == 67
    assert scan["role_case_counts"] == {
        "calibration": 75,
        "candidate": 188,
        "holdout": 85,
    }
    assert scan["role_group_counts"] == {
        "calibration": 10,
        "candidate": 47,
        "holdout": 10,
    }
    assert scan["holdout_membership_status"] == "commitment_only_no_case_list"
    assert scan["holdout_ground_truth_access_allowed"] is False
    assert scan["provider_executed"] is False
    assert puredoc["supported_dataset_slices"] == ["clean", "degraded"]
    assert puredoc["slice_counts_by_role"] == {
        "calibration": {"clean": 225, "degraded": 193},
        "candidate": {"clean": 1026, "degraded": 889},
        "holdout": {"clean": 224, "degraded": 193},
    }
    assert puredoc["holdout_membership_status"] == "commitment_only_no_case_list"
    assert puredoc["holdout_ground_truth_access_allowed"] is False
    assert puredoc["provider_executed"] is False


def test_reconciliation_rejects_puredocbench_authority_drift() -> None:
    payload = _payload()
    puredoc = cast("dict[str, object]", payload["puredocbench_authority"])
    puredoc["provider_executed"] = True
    _reseal(payload)

    with pytest.raises(
        OcrSliceAuthorityReconciliationValidationError,
        match="PureDocBench authority binding drifted",
    ):
        validate_ocr_slice_authority_reconciliation_payload_v1(payload)


@pytest.mark.auth_local_real
def test_checked_in_puredocbench_receipt_reconstructs_from_external_authority() -> None:
    receipt_path = (
        P6_Q01_SLICE_AUTHORITY_RECONCILIATION_PATH.parent
        / "kernel_p_phase6_puredocbench_slice_authority_receipt.json"
    )
    checked_in = json.loads(receipt_path.read_text(encoding="utf-8"))
    reconstructed = run_puredocbench_slice_authority_v1()["authority_receipt"]

    assert reconstructed == checked_in


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("case_count", 349, "scan authority binding drifted"),
        ("work_group_count", 68, "scan authority binding drifted"),
        ("holdout_ground_truth_access_allowed", True, "scan authority binding drifted"),
        ("provider_executed", True, "scan authority binding drifted"),
    ],
)
def test_reconciliation_rejects_scan_authority_drift(
    field: str,
    value: object,
    message: str,
) -> None:
    payload = _payload()
    scan = cast("dict[str, object]", payload["scan_authority"])
    scan[field] = value
    _reseal(payload)

    with pytest.raises(OcrSliceAuthorityReconciliationValidationError, match=message):
        validate_ocr_slice_authority_reconciliation_payload_v1(payload)


def test_reconciliation_rejects_blocker_elevation() -> None:
    payload = _payload()
    blockers = cast("dict[str, object]", payload["blocked_evidence"])
    numeric = cast("dict[str, object]", blockers["cord_numeric"])
    numeric["authority_status"] = "release_authority"
    _reseal(payload)

    with pytest.raises(
        OcrSliceAuthorityReconciliationValidationError,
        match="blocked evidence binding drifted",
    ):
        validate_ocr_slice_authority_reconciliation_payload_v1(payload)


def test_reconciliation_rejects_mandatory_coverage_or_threshold_claim() -> None:
    payload = _payload()
    decision = cast("dict[str, object]", payload["decision"])
    decision["mandatory_slice_coverage_complete"] = True
    decision["thresholds_frozen"] = True
    _reseal(payload)

    with pytest.raises(
        OcrSliceAuthorityReconciliationValidationError,
        match="reconciliation boundary drifted",
    ):
        validate_ocr_slice_authority_reconciliation_payload_v1(payload)


def test_reconciliation_rejects_puredoc_receipt_with_stale_embedded_seal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receipt_path = (
        Path("benchmarks/registry") / "kernel_p_phase6_puredocbench_slice_authority_receipt.json"
    )
    receipt = cast(
        "dict[str, object]",
        json.loads(receipt_path.read_text(encoding="utf-8")),
    )
    receipt["artifact_visibility"] = "operator"
    tampered_path = _write_payload(tmp_path, "puredoc-receipt.json", receipt)
    tampered_file_sha256 = hashlib.sha256(tampered_path.read_bytes()).hexdigest()
    monkeypatch.setattr(
        reconciliation_module,
        "_PUREDOCBENCH_AUTHORITY_RECEIPT_PATH",
        tampered_path,
    )
    monkeypatch.setattr(
        reconciliation_module,
        "_PUREDOCBENCH_AUTHORITY_RECEIPT_FILE_SHA256",
        tampered_file_sha256,
    )
    payload = _payload()
    puredoc = cast("dict[str, object]", payload["puredocbench_authority"])
    puredoc["authority_receipt_file_sha256"] = tampered_file_sha256
    _reseal(payload)

    with pytest.raises(
        OcrSliceAuthorityReconciliationValidationError,
        match="PureDocBench authority receipt seal drifted",
    ):
        validate_ocr_slice_authority_reconciliation_payload_v1(payload)


def test_corpus_registry_rejects_supplemental_authority_drift(tmp_path: Path) -> None:
    payload = cast(
        "dict[str, object]",
        json.loads(P6_Q01_DATA01_REGISTRY_PATH.read_text(encoding="utf-8")),
    )
    supplementals = cast("list[dict[str, object]]", payload["supplemental_authorities"])
    supplementals[1]["authority_file_sha256"] = "0" * 64

    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="supplemental OCR authority bindings drifted",
    ):
        load_ocr_corpus_authority_registry_v1(
            _write_payload(tmp_path, "corpus-authority.json", payload)
        )


def test_corpus_registry_rejects_supplemental_cross_authorization(tmp_path: Path) -> None:
    payload = cast(
        "dict[str, object]",
        json.loads(P6_Q01_DATA01_REGISTRY_PATH.read_text(encoding="utf-8")),
    )
    supplementals = cast("list[dict[str, object]]", payload["supplemental_authorities"])
    supplementals[1]["authorized_slices"] = ["clean", "degraded", "scan"]

    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="supplemental OCR authority bindings drifted",
    ):
        load_ocr_corpus_authority_registry_v1(
            _write_payload(tmp_path, "cross-authority.json", payload)
        )


def test_slice_registry_rejects_supplemental_authority_drift(tmp_path: Path) -> None:
    payload = cast(
        "dict[str, object]",
        json.loads(P6_Q01_SLICE01_REGISTRY_PATH.read_text(encoding="utf-8")),
    )
    supplemental = cast("dict[str, object]", payload["supplemental_authority"])
    supplemental["authorized_dataset_ids"] = ["cord-v2"]

    with pytest.raises(
        OcrSliceAuthorityValidationError,
        match="supplemental slice authority binding drifted",
    ):
        load_ocr_slice_authority_registry_v1(
            _write_payload(tmp_path, "slice-authority.json", payload)
        )


def test_cord_selection_cannot_borrow_supplemental_scan_authority() -> None:
    candidate = OcrCaseCandidateV1(
        dataset_id="cord-v2",
        revision_or_release="7f0115a4b758a71d6473b8d085751692da2fef98",
        source_split="validation",
        source_case_ref="data/validation.parquet#row=0",
        input_sha256=_sha("input"),
        ground_truth_sha256=_sha("truth"),
        slice_ids=("receipt", "scan"),
    )

    with pytest.raises(
        OcrCorpusAuthorityValidationError,
        match="candidate slices exceed the bounded CORD OCR authority",
    ):
        select_ocr_cases_v1(
            (candidate,),
            dataset_id="cord-v2",
            evaluation_role="candidate",
            purpose="development",
            limit=1,
        )


def test_checked_in_reconciliation_is_canonical_and_file_bound(tmp_path: Path) -> None:
    payload = load_ocr_slice_authority_reconciliation_v1()
    noncanonical = tmp_path / "reconciliation.json"
    noncanonical.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    with pytest.raises(
        OcrSliceAuthorityReconciliationValidationError,
        match="not canonical JSON",
    ):
        load_ocr_slice_authority_reconciliation_v1(noncanonical)
