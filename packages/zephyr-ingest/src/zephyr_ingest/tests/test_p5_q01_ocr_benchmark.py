from __future__ import annotations

import base64
import hashlib
import json
import shutil
import struct
import zlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.p5_paddleocr_candidate as g02_gate
from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    PaddleOcrV5Block,
    PaddleOcrV5InvocationResult,
    PaddleOcrV5ModelAssets,
)
from zephyr_ingest._internal.p5_paddleocr_candidate import (
    P5PaddleOcrRequest,
    enabled_p5_paddleocr_gate_config_v1,
    run_p5_paddleocr_candidate_v1,
)
from zephyr_ingest._internal.p5_provider_gate import P5ProviderGateResult
from zephyr_ingest.testing.p5_ocr_benchmark import (
    P5_Q01_DEFAULT_CORPUS_ROOT,
    P5_Q01_GATE_ID,
    P5OcrBenchmarkValidationError,
    P5OcrG02Observation,
    build_p5_ocr_benchmark_report_v1,
    build_p5_ocr_prediction_set_from_g02_observations_v1,
    compute_ocr_text_metrics_v1,
    extract_numeric_tokens_v1,
    load_p5_ocr_benchmark_corpus_v1,
    load_p5_ocr_prediction_set_v1,
    normalize_ocr_text_v1,
    write_p5_ocr_benchmark_report_v1,
)

_PREDICTIONS_PATH = P5_Q01_DEFAULT_CORPUS_ROOT / "predictions" / "metric_fixture.json"
_GOLDEN_REPORT_PATH = P5_Q01_DEFAULT_CORPUS_ROOT / "expected" / "metric_fixture_report.json"
_G02_TEXT_BY_INPUT_SHA: dict[str, str] = {}


@dataclass(frozen=True, slots=True)
class _CorpusAwareFakeAdapter:
    assets: PaddleOcrV5ModelAssets
    temp_root: Path

    def invoke(
        self,
        image_bytes: bytes,
        *,
        timeout_ms: int,
        max_input_bytes: int,
        max_blocks: int,
        max_text_chars: int,
        max_output_bytes: int,
    ) -> PaddleOcrV5InvocationResult:
        input_sha256 = hashlib.sha256(image_bytes).hexdigest()
        text = _G02_TEXT_BY_INPUT_SHA[input_sha256]
        assert timeout_ms > 0
        assert max_input_bytes >= len(image_bytes)
        assert max_blocks >= 1
        assert max_text_chars >= len(text)
        assert max_output_bytes >= 1024
        return PaddleOcrV5InvocationResult(
            blocks=(
                PaddleOcrV5Block(
                    block_index=0,
                    text=text,
                    confidence=0.99,
                    polygon=((0, 0), (1, 0), (1, 1), (0, 1)),
                ),
            ),
            raw_output_sha256=hashlib.sha256(f"raw:{input_sha256}".encode()).hexdigest(),
        )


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


def _install_g02_fake_runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    model_root = tmp_path / "external-runtime" / "models" / "paddleocr" / "ppocrv5"
    detection_model_dir = model_root / "server-det"
    recognition_model_dir = model_root / "server-rec"
    detection_model_dir.mkdir(parents=True, exist_ok=True)
    recognition_model_dir.mkdir(parents=True, exist_ok=True)
    assets = PaddleOcrV5ModelAssets(
        model_root=model_root,
        detection_model_dir=detection_model_dir,
        recognition_model_dir=recognition_model_dir,
        manifest_sha256="b" * 64,
        detection_tree_sha256=PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
        recognition_tree_sha256=PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    )

    def _probe_dependency() -> str:
        return "3.5.0"

    def _resolve_model_root(configured: Path | None) -> Path:
        return configured if configured is not None else model_root

    def _validate_assets(_: Path) -> PaddleOcrV5ModelAssets:
        return assets

    def _resolve_temp_root(configured: Path | None, *, model_root: Path) -> Path:
        return configured or model_root.parent / "runtime-tmp"

    monkeypatch.setattr(g02_gate, "probe_paddleocr_v5_dependency_v1", _probe_dependency)
    monkeypatch.setattr(g02_gate, "resolve_paddleocr_v5_model_root_v1", _resolve_model_root)
    monkeypatch.setattr(g02_gate, "validate_paddleocr_v5_model_assets_v1", _validate_assets)
    monkeypatch.setattr(g02_gate, "resolve_paddleocr_v5_temp_root_v1", _resolve_temp_root)
    monkeypatch.setattr(g02_gate, "PaddleOcrV5Adapter", _CorpusAwareFakeAdapter)
    return model_root


def _g02_observations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, P5OcrG02Observation]:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    _G02_TEXT_BY_INPUT_SHA.clear()
    _G02_TEXT_BY_INPUT_SHA.update(
        {case.input_sha256: case.ground_truth.text for case in corpus.cases}
    )
    model_root = _install_g02_fake_runtime(tmp_path, monkeypatch)
    config = enabled_p5_paddleocr_gate_config_v1(model_root=model_root)
    observations: dict[str, P5OcrG02Observation] = {}
    for case in corpus.cases:
        ref_suffix = case.case_id.replace("_", "-")
        request = P5PaddleOcrRequest(
            request_id=f"req-{ref_suffix}",
            image_bytes=case.asset_bytes,
            source_ref=f"source:{ref_suffix}",
            artifact_ref=f"artifact:{ref_suffix}",
            task_ref=f"task:{ref_suffix}",
            page_index=0,
        )
        observations[case.case_id] = P5OcrG02Observation(
            request=request,
            result=run_p5_paddleocr_candidate_v1(config=config, request=request),
        )
    return observations


def _png_chunk(chunk_type: bytes, data: bytes) -> bytes:
    checksum = zlib.crc32(data, zlib.crc32(chunk_type)) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", checksum)


def _semantically_truncated_png() -> bytes:
    ihdr = struct.pack(">IIBBBBB", 560, 140, 1, 0, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", zlib.compress(b"\x00"))
        + _png_chunk(b"IEND", b"")
    )


def _png_with_unknown_critical_chunk(value: bytes) -> bytes:
    ihdr_length = int.from_bytes(value[8:12], byteorder="big")
    ihdr_end = 8 + 12 + ihdr_length
    return value[:ihdr_end] + _png_chunk(b"ABCD", b"closed-critical-test") + value[ihdr_end:]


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
        corpus=corpus,
        prediction_set=predictions,
    )
    second = write_p5_ocr_benchmark_report_v1(
        output_path=tmp_path / "second" / "report.json",
        corpus=corpus,
        prediction_set=predictions,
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
    "tamper_kind",
    [
        "asset",
        "resealed_png_crc",
        "unknown_critical_png_chunk",
        "invalid_scanline_length",
        "degradation_profile_mismatch",
        "ground_truth",
        "path_escape",
    ],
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
    elif tamper_kind == "invalid_scanline_length":
        asset = root / "corpus" / "clean_invoice_en.png.base64"
        malformed = _semantically_truncated_png()
        asset.write_bytes(base64.b64encode(malformed) + b"\n")
        manifest = _load_json(root / "corpus.json")
        raw_cases = cast("list[object]", manifest["cases"])
        first_case = cast("dict[str, object]", raw_cases[0])
        first_case["input_sha256"] = hashlib.sha256(malformed).hexdigest()
        _write_json(root / "corpus.json", manifest)
    elif tamper_kind == "unknown_critical_png_chunk":
        asset = root / "corpus" / "clean_invoice_en.png.base64"
        decoded_with_critical_chunk = base64.b64decode(asset.read_bytes().strip(), validate=True)
        malformed = _png_with_unknown_critical_chunk(decoded_with_critical_chunk)
        asset.write_bytes(base64.b64encode(malformed) + b"\n")
        manifest = _load_json(root / "corpus.json")
        raw_cases = cast("list[object]", manifest["cases"])
        first_case = cast("dict[str, object]", raw_cases[0])
        first_case["input_sha256"] = hashlib.sha256(malformed).hexdigest()
        _write_json(root / "corpus.json", manifest)
    elif tamper_kind == "degradation_profile_mismatch":
        clean = base64.b64decode(
            (root / "corpus" / "clean_prose_en.png.base64").read_bytes().strip(),
            validate=True,
        )
        asset = root / "corpus" / "degraded_numbers_en.png.base64"
        asset.write_bytes(base64.b64encode(clean) + b"\n")
        manifest = _load_json(root / "corpus.json")
        raw_cases = cast("list[object]", manifest["cases"])
        degraded_case = cast("dict[str, object]", raw_cases[2])
        degraded_case["input_sha256"] = hashlib.sha256(clean).hexdigest()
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


@pytest.mark.contract
def test_g02_observations_are_fully_bound_and_report_safe(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    predictions = build_p5_ocr_prediction_set_from_g02_observations_v1(
        corpus=corpus,
        observations=_g02_observations(tmp_path, monkeypatch),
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
    assert "server-det" not in serialized
    assert str(tmp_path) not in serialized


@pytest.mark.contract
@pytest.mark.parametrize(
    "tamper_kind",
    [
        "request_image",
        "provider_profile",
        "extra_candidate_field",
        "block_source_ref",
        "block_text",
    ],
)
def test_g02_observation_adapter_rejects_incomplete_or_forged_runtime_facts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    tamper_kind: str,
) -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    observations = _g02_observations(tmp_path, monkeypatch)
    case_id = corpus.cases[0].case_id
    original = observations[case_id]
    if tamper_kind == "request_image":
        observations[case_id] = replace(
            original,
            request=replace(original.request, image_bytes=corpus.cases[1].asset_bytes),
        )
    else:
        candidate = dict(original.result.candidate_payload)
        if tamper_kind == "provider_profile":
            candidate["provider_profile"] = "forged-profile"
        elif tamper_kind == "extra_candidate_field":
            candidate["production_ready"] = True
        else:
            raw_blocks = candidate["blocks"]
            assert isinstance(raw_blocks, Sequence)
            blocks = [
                dict(cast("Mapping[str, object]", item))
                for item in cast("Sequence[object]", raw_blocks)
            ]
            if tamper_kind == "block_source_ref":
                blocks[0]["source_ref"] = "source:forged"
            else:
                blocks[0]["text"] = "forged normalized text"
            candidate["blocks"] = blocks
        observations[case_id] = replace(
            original,
            result=P5ProviderGateResult(
                candidate_payload=candidate,
                evidence_payload=original.result.evidence_payload,
                public_projection=original.result.public_projection,
                receipt_payload=original.result.receipt_payload,
            ),
        )

    with pytest.raises(P5OcrBenchmarkValidationError):
        build_p5_ocr_prediction_set_from_g02_observations_v1(
            corpus=corpus,
            observations=observations,
            prediction_set_id="invalid-g02-run-v1",
        )


@pytest.mark.contract
def test_report_writer_rebuilds_closed_report_and_rejects_forged_prediction_set(
    tmp_path: Path,
) -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    predictions = load_p5_ocr_prediction_set_v1(_PREDICTIONS_PATH, corpus=corpus)
    output_path = tmp_path / "valid" / "report.json"
    write_p5_ocr_benchmark_report_v1(
        output_path=output_path,
        corpus=corpus,
        prediction_set=predictions,
    )
    persisted = _load_json(output_path)
    assert frozenset(persisted) == frozenset(_load_json(_GOLDEN_REPORT_PATH))
    assert "secret_path" not in persisted
    assert "production_ready" not in persisted

    forged = replace(predictions, prediction_set_sha256="0" * 64)
    forged_path = tmp_path / "forged" / "report.json"
    with pytest.raises(P5OcrBenchmarkValidationError, match="prediction_set_sha256"):
        write_p5_ocr_benchmark_report_v1(
            output_path=forged_path,
            corpus=corpus,
            prediction_set=forged,
        )
    assert not forged_path.exists()
    assert P5_Q01_GATE_ID != ""


@pytest.mark.contract
@pytest.mark.parametrize(
    "tamper_kind",
    ["corpus_version", "corpus_sha256", "ground_truth_classification", "asset_bytes"],
)
def test_report_boundary_revalidates_complete_corpus(
    tamper_kind: str,
) -> None:
    corpus = load_p5_ocr_benchmark_corpus_v1(P5_Q01_DEFAULT_CORPUS_ROOT)
    predictions = load_p5_ocr_prediction_set_v1(_PREDICTIONS_PATH, corpus=corpus)
    if tamper_kind == "corpus_version":
        forged = replace(corpus, corpus_version="secret-token")
    elif tamper_kind == "corpus_sha256":
        forged = replace(corpus, corpus_sha256="0" * 64)
    elif tamper_kind == "ground_truth_classification":
        first = corpus.cases[0]
        forged_truth = replace(first.ground_truth, document_family="private-key")
        forged = replace(
            corpus, cases=(replace(first, ground_truth=forged_truth), *corpus.cases[1:])
        )
    else:
        first = corpus.cases[0]
        forged = replace(
            corpus, cases=(replace(first, asset_bytes=first.asset_bytes + b"x"), *corpus.cases[1:])
        )

    with pytest.raises(P5OcrBenchmarkValidationError):
        build_p5_ocr_benchmark_report_v1(
            corpus=forged,
            prediction_set=predictions,
        )
