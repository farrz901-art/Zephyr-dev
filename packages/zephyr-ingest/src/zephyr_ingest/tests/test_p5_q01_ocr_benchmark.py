from __future__ import annotations

import base64
import hashlib
import json
import shutil
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.p5_ocr_benchmark import (
    P5_Q01_DEFAULT_CORPUS_ROOT,
    P5_Q01_GATE_ID,
    P5OcrBenchmarkValidationError,
    build_p5_ocr_benchmark_report_v1,
    build_p5_ocr_prediction_set_from_g02_candidates_v1,
    compute_ocr_text_metrics_v1,
    extract_numeric_tokens_v1,
    load_p5_ocr_benchmark_corpus_v1,
    load_p5_ocr_prediction_set_v1,
    normalize_ocr_text_v1,
    write_p5_ocr_benchmark_report_v1,
)

_PREDICTIONS_PATH = P5_Q01_DEFAULT_CORPUS_ROOT / "predictions" / "metric_fixture.json"
_GOLDEN_REPORT_PATH = P5_Q01_DEFAULT_CORPUS_ROOT / "expected" / "metric_fixture_report.json"


def _load_json(path: Path) -> dict[str, object]:
    value = cast("object", json.loads(path.read_text(encoding="utf-8")))
    assert isinstance(value, dict)
    return cast("dict[str, object]", value)


def _write_json(path: Path, value: dict[str, object]) -> None:
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _copy_corpus(tmp_path: Path) -> Path:
    target = tmp_path / "p5-q01-v1"
    shutil.copytree(P5_Q01_DEFAULT_CORPUS_ROOT, target)
    return target


@pytest.mark.fixture
@pytest.mark.contract
def test_checked_in_corpus_and_golden_report_are_reproducible(tmp_path: Path) -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    predictions = load_p5_ocr_prediction_set_v1(_PREDICTIONS_PATH, corpus=corpus)
    report = build_p5_ocr_benchmark_report_v1(
        corpus=corpus,
        prediction_set=predictions,
    )

    assert len(corpus.cases) == 3
    assert report == _load_json(_GOLDEN_REPORT_PATH)
    assert report["thresholds_defined"] is False
    assert report["quality_gate_status"] == "metrics_only_no_acceptance_threshold"
    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["cer"] == 0.015228426396
    assert aggregate["wer"] == 0.111111111111
    assert aggregate["numeric_exact_token_rate"] == 0.777777777778

    first = write_p5_ocr_benchmark_report_v1(
        output_path=tmp_path / "first" / "report.json",
        report=report,
    )
    second = write_p5_ocr_benchmark_report_v1(
        output_path=tmp_path / "second" / "report.json",
        report=report,
    )
    assert first.read_bytes() == second.read_bytes() == _GOLDEN_REPORT_PATH.read_bytes()
    assert first.read_bytes().endswith(b"\n")

    serialized = first.read_text(encoding="utf-8")
    for case in corpus.cases:
        assert case.ground_truth.text not in serialized
        assert case.asset_path not in serialized
        assert case.ground_truth_path not in serialized
    assert str(P5_Q01_DEFAULT_CORPUS_ROOT.resolve()) not in serialized


@pytest.mark.contract
def test_metric_contract_handles_normalization_and_numeric_errors() -> None:
    assert normalize_ocr_text_v1("  A\r\n\tB  ") == "A B"
    assert extract_numeric_tokens_v1(
        "Invoice ZP-2026-0042 dated 2026-07-21 totals USD 1,234.50"
    ) == ("2026", "0042", "2026-07-21", "1,234.50")

    metrics = compute_ocr_text_metrics_v1("abc 42", "adc 43")
    assert metrics["character_error_count"] == 2
    assert metrics["cer"] == round(2 / 6, 12)
    assert metrics["word_error_count"] == 2
    assert metrics["wer"] == 1.0
    assert metrics["numeric_exact_token_match_count"] == 0
    assert metrics["numeric_exact_token_rate"] == 0.0
    assert metrics["numeric_sequence_exact_match"] is False

    whitespace_only_difference = compute_ocr_text_metrics_v1("alpha\n beta", "alpha beta")
    assert whitespace_only_difference["cer"] == 0.0
    assert whitespace_only_difference["wer"] == 0.0


@pytest.mark.contract
def test_metric_contract_rejects_empty_normalized_ground_truth() -> None:
    with pytest.raises(P5OcrBenchmarkValidationError, match="must not be empty"):
        compute_ocr_text_metrics_v1(" \n\t", "prediction")


@pytest.mark.fixture
@pytest.mark.parametrize(
    "tamper_kind", ["asset", "resealed_png_crc", "ground_truth", "path_escape"]
)
def test_corpus_rejects_tamper_and_path_escape(tmp_path: Path, tamper_kind: str) -> None:
    root = _copy_corpus(tmp_path)
    if tamper_kind == "asset":
        asset = root / "corpus" / "clean_invoice_en.png.base64"
        encoded = asset.read_text(encoding="ascii")
        asset.write_text("A" + encoded[1:], encoding="ascii")
    elif tamper_kind == "resealed_png_crc":
        asset = root / "corpus" / "clean_invoice_en.png.base64"
        decoded = bytearray(base64.b64decode(asset.read_bytes().strip(), validate=True))
        idat_offset = decoded.index(b"IDAT")
        decoded[idat_offset + 4] ^= 0x01
        asset.write_bytes(base64.b64encode(decoded) + b"\n")
        manifest = _load_json(root / "corpus.json")
        raw_cases_value = manifest["cases"]
        assert isinstance(raw_cases_value, list)
        raw_cases = cast("list[object]", raw_cases_value)
        first_case = raw_cases[0]
        assert isinstance(first_case, dict)
        cast("dict[str, object]", first_case)["input_sha256"] = hashlib.sha256(decoded).hexdigest()
        _write_json(root / "corpus.json", manifest)
    elif tamper_kind == "ground_truth":
        truth = root / "ground_truth" / "clean_prose_en.json"
        value = _load_json(truth)
        value["text"] = "tampered text"
        _write_json(truth, value)
    else:
        manifest = _load_json(root / "corpus.json")
        raw_cases_value = manifest["cases"]
        assert isinstance(raw_cases_value, list)
        raw_cases = cast("list[object]", raw_cases_value)
        first_case = raw_cases[0]
        assert isinstance(first_case, dict)
        cast("dict[str, object]", first_case)["asset_path"] = "../outside.png.base64"
        _write_json(root / "corpus.json", manifest)

    with pytest.raises(P5OcrBenchmarkValidationError):
        load_p5_ocr_benchmark_corpus_v1(root)


@pytest.mark.fixture
@pytest.mark.parametrize("tamper_kind", ["input_sha", "missing_case", "extra_case"])
def test_prediction_set_requires_exact_case_and_input_binding(
    tmp_path: Path,
    tamper_kind: str,
) -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    value = _load_json(_PREDICTIONS_PATH)
    raw_cases_value = value["cases"]
    assert isinstance(raw_cases_value, list)
    raw_cases = cast("list[object]", raw_cases_value)
    if tamper_kind == "input_sha":
        first_case = raw_cases[0]
        assert isinstance(first_case, dict)
        cast("dict[str, object]", first_case)["input_sha256"] = "0" * 64
    elif tamper_kind == "missing_case":
        raw_cases.pop()
    else:
        raw_cases.append(
            {
                "case_id": "unexpected_case",
                "input_sha256": "0" * 64,
                "text": "unexpected",
            }
        )
    prediction_path = tmp_path / "prediction.json"
    _write_json(prediction_path, value)

    with pytest.raises(P5OcrBenchmarkValidationError):
        load_p5_ocr_prediction_set_v1(prediction_path, corpus=corpus)


def _g02_candidates() -> dict[str, dict[str, object]]:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    return {
        case.case_id: {
            "phase": "Kernel-P-Phase5-P5-G02",
            "candidate_kind": "ppocrv5_ocr_blocks",
            "provider_id": "paddleocr-ppocrv5-local",
            "provider_profile": "ppocrv5-server-cpu-offline",
            "truth_status": "candidate_not_truth",
            "input_sha256": case.input_sha256,
            "blocks": [
                {
                    "block_index": 0,
                    "text": case.ground_truth.text,
                    "confidence": 0.99,
                    "internal_path": "C:\\private\\must-not-leak.png",
                    "api_key": "must-not-leak",
                }
            ],
        }
        for case in corpus.cases
    }


@pytest.mark.contract
def test_g02_candidate_predictions_are_input_bound_and_report_safe() -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    predictions = build_p5_ocr_prediction_set_from_g02_candidates_v1(
        corpus=corpus,
        candidates=_g02_candidates(),
        prediction_set_id="observed-g02-run-v1",
    )
    report = build_p5_ocr_benchmark_report_v1(
        corpus=corpus,
        prediction_set=predictions,
    )

    assert report["prediction_source"] == {
        "kind": "p5_g02_candidate",
        "provider_id": "paddleocr-ppocrv5-local",
        "provider_profile": "ppocrv5-server-cpu-offline",
        "observed_runtime": True,
    }
    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["cer"] == 0.0
    assert aggregate["wer"] == 0.0
    assert aggregate["numeric_exact_token_rate"] == 1.0
    serialized = json.dumps(report, ensure_ascii=False)
    assert "must-not-leak" not in serialized
    assert "C:\\private" not in serialized


@pytest.mark.contract
@pytest.mark.parametrize("tamper_kind", ["input_sha", "truth_status", "block_index"])
def test_g02_candidate_adapter_rejects_unbound_or_invalid_facts(tamper_kind: str) -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    candidates = _g02_candidates()
    first = candidates[corpus.cases[0].case_id]
    if tamper_kind == "input_sha":
        first["input_sha256"] = "0" * 64
    elif tamper_kind == "truth_status":
        first["truth_status"] = "truth"
    else:
        raw_blocks_value = first["blocks"]
        assert isinstance(raw_blocks_value, list)
        raw_blocks = cast("list[object]", raw_blocks_value)
        raw_block = raw_blocks[0]
        assert isinstance(raw_block, dict)
        cast("dict[str, object]", raw_block)["block_index"] = 9

    with pytest.raises(P5OcrBenchmarkValidationError):
        build_p5_ocr_prediction_set_from_g02_candidates_v1(
            corpus=corpus,
            candidates=candidates,
            prediction_set_id="invalid-g02-run-v1",
        )


@pytest.mark.contract
@pytest.mark.parametrize(
    ("field", "value"),
    [("gate_id", "wrong-gate"), ("thresholds_defined", True)],
)
def test_report_writer_rejects_claim_escalation(
    tmp_path: Path,
    field: str,
    value: object,
) -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    predictions = load_p5_ocr_prediction_set_v1(_PREDICTIONS_PATH, corpus=corpus)
    report = build_p5_ocr_benchmark_report_v1(corpus=corpus, prediction_set=predictions)
    report[field] = value

    with pytest.raises(P5OcrBenchmarkValidationError):
        write_p5_ocr_benchmark_report_v1(
            output_path=tmp_path / "report.json",
            report=report,
        )
    assert not (tmp_path / "report.json").exists()
    assert P5_Q01_GATE_ID != ""
