from __future__ import annotations

import ast
import hashlib
import json
import os
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest

from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
    PaddleOcrV5ModelAssets,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateExecutionError,
    P5ProviderGateResult,
    P5ProviderGateTimeoutError,
)
from zephyr_ingest.testing import kernel_p_phase6_ocr_provider_baseline as provider_module
from zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority import (
    P6_Q01_DATA01_CORD_SELECTOR_ID,
    OcrCaseCandidateV1,
    build_ocr_selection_manifest_v1,
    select_ocr_cases_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_provider_baseline import (
    P6_Q01_PROVIDER01_MATERIALIZER_PATH,
    P6Q01ProviderBaselineValidationError,
    build_p6_q01_provider_baseline_from_materialized_cases_v1,
    compare_persisted_p6_q01_provider_baseline_report_v1,
    load_p6_q01_provider_baseline_report_v1,
    load_p6_q01_provider_reproduction_comparison_v1,
    revalidate_persisted_p6_q01_provider_baseline_report_v1,
    run_p6_q01_provider_baseline_v1,
    validate_p6_q01_provider_baseline_report_v1,
    validate_p6_q01_provider_reproduction_comparison_v1,
    write_p6_q01_provider_baseline_report_v1,
    write_p6_q01_provider_reproduction_comparison_v1,
)

_REVISION = "7f0115a4b758a71d6473b8d085751692da2fef98"
_TRAIN_REF = "data/train-00000-of-00004-b4aaeceff1d90ecb.parquet#row=7"
_VALIDATION_REF = "data/validation-00000-of-00001-cc3c5779fe22e8ca.parquet#row=3"


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _reseal(report: dict[str, object]) -> None:
    unsigned = dict(report)
    del unsigned["report_sha256"]
    report["report_sha256"] = _sha256(
        (
            json.dumps(
                unsigned,
                ensure_ascii=True,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n"
        ).encode()
    )


def _reseal_comparison(comparison: dict[str, object]) -> None:
    unsigned = dict(comparison)
    del unsigned["comparison_sha256"]
    comparison["comparison_sha256"] = _sha256(
        (
            json.dumps(
                unsigned,
                ensure_ascii=True,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n"
        ).encode()
    )


def _candidate(
    *,
    source_split: str,
    source_ref: str,
    image: bytes,
    truth: bytes,
) -> OcrCaseCandidateV1:
    return OcrCaseCandidateV1(
        dataset_id="cord-v2",
        revision_or_release=_REVISION,
        source_split=source_split,
        source_case_ref=source_ref,
        input_sha256=_sha256(image),
        ground_truth_sha256=_sha256(truth),
        slice_ids=("receipt",),
    )


def _adapter_manifest() -> tuple[dict[str, object], dict[str, tuple[bytes, bytes]]]:
    train_image = b"fake-png-train"
    train_truth = b"Zephyr Store 12.34"
    validation_image = b"fake-png-validation"
    validation_truth = b"Kernel Market 56.78"
    train_selected = select_ocr_cases_v1(
        (
            _candidate(
                source_split="train",
                source_ref=_TRAIN_REF,
                image=train_image,
                truth=train_truth,
            ),
        ),
        dataset_id="cord-v2",
        evaluation_role="calibration",
        purpose="development",
        limit=1,
    )
    validation_selected = select_ocr_cases_v1(
        (
            _candidate(
                source_split="validation",
                source_ref=_VALIDATION_REF,
                image=validation_image,
                truth=validation_truth,
            ),
        ),
        dataset_id="cord-v2",
        evaluation_role="candidate",
        purpose="development",
        limit=1,
    )
    train_manifest = build_ocr_selection_manifest_v1(
        train_selected,
        selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
    )
    validation_manifest = build_ocr_selection_manifest_v1(
        validation_selected,
        selector_id=P6_Q01_DATA01_CORD_SELECTOR_ID,
    )
    case_data = {
        train_selected[0].case_id: (train_image, train_truth),
        validation_selected[0].case_id: (validation_image, validation_truth),
    }
    return (
        {
            "adapter_manifest_sha256": _sha256(b"adapter-manifest"),
            "authority_registry_sha256": train_manifest["authority_registry_sha256"],
            "candidate_set_sha256": _sha256(b"candidate-set"),
            "data01_registry_sha256": train_manifest["data01_registry_sha256"],
            "file_observations": [],
            "ground_truth_persisted": False,
            "input_bytes_persisted": False,
            "selection_manifests": [train_manifest, validation_manifest],
            "test_holdout_accessed": False,
        },
        case_data,
    )


def _patch_runtime(
    monkeypatch: pytest.MonkeyPatch,
    case_data: dict[str, tuple[bytes, bytes]],
    *,
    prediction: str = "Zephyr Store 12.34",
) -> None:
    def fake_materialize(
        *,
        adapter_manifest: object,
        cases: object,
        corpus_root: object,
        external_runtime_root: object,
        work_root: object,
        output_root: Path,
    ) -> tuple[dict[str, object], ...]:
        del adapter_manifest, corpus_root, external_runtime_root, work_root
        observations: list[dict[str, object]] = []
        for item in cast("tuple[dict[str, object], ...]", cases):
            case_id = cast("str", item["case_id"])
            image, truth = case_data[case_id]
            case_dir = output_root / case_id
            case_dir.mkdir()
            input_ref = f"{case_id}/input.bin"
            truth_ref = f"{case_id}/ground_truth.txt"
            (output_root / input_ref).write_bytes(image)
            (output_root / truth_ref).write_bytes(truth)
            observations.append(
                {
                    "case_id": case_id,
                    "ground_truth_ref": truth_ref,
                    "ground_truth_sha256": _sha256(truth),
                    "ground_truth_size_bytes": len(truth),
                    "input_ref": input_ref,
                    "input_sha256": _sha256(image),
                    "input_size_bytes": len(image),
                    "source_case_ref": item["source_case_ref"],
                    "source_split": item["source_split"],
                }
            )
        return tuple(sorted(observations, key=lambda item: cast("str", item["case_id"])))

    def fake_prediction(
        result: P5ProviderGateResult,
        request: object,
    ) -> tuple[str, dict[str, object], dict[str, object]]:
        del result, request
        raw_hash = _sha256(prediction.encode())
        return (
            prediction,
            {"blocks": [] if prediction == "" else [{"text": prediction}]},
            {
                "models": {
                    "detection": "PP-OCRv5_server_det",
                    "detection_tree_sha256": PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
                    "model_manifest_sha256": _sha256(b"model-manifest"),
                    "recognition": "PP-OCRv5_server_rec",
                    "recognition_tree_sha256": (PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256),
                },
                "paddleocr_version": "3.5.0",
                "paddlepaddle_version": "3.3.1",
                "provider_id": "paddleocr-ppocrv5-local",
                "provider_profile": "ppocrv5-server-cpu-offline",
                "raw_output_sha256": raw_hash,
            },
        )

    monkeypatch.setattr(provider_module, "_materialize_selected_cases", fake_materialize)

    def fake_model_assets(model_root: Path) -> PaddleOcrV5ModelAssets:
        return PaddleOcrV5ModelAssets(
            model_root=model_root,
            detection_model_dir=model_root / "server-det",
            recognition_model_dir=model_root / "server-rec",
            manifest_sha256=_sha256(b"model-manifest"),
            detection_tree_sha256=PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
            recognition_tree_sha256=PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
        )

    monkeypatch.setattr(
        provider_module,
        "validate_paddleocr_v5_model_assets_v1",
        fake_model_assets,
    )

    def fake_provider(**_: object) -> P5ProviderGateResult:
        return cast("P5ProviderGateResult", object())

    monkeypatch.setattr(
        provider_module,
        "run_p5_paddleocr_candidate_v1",
        fake_provider,
    )
    monkeypatch.setattr(provider_module, "_prediction_text", fake_prediction)


def _run_fake(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    prediction: str = "Zephyr Store 12.34",
) -> dict[str, object]:
    manifest, case_data = _adapter_manifest()

    def fake_adapter(**_: object) -> dict[str, object]:
        return manifest

    monkeypatch.setattr(
        provider_module,
        "run_cord_v2_parquet_adapter_v1",
        fake_adapter,
    )
    _patch_runtime(monkeypatch, case_data, prediction=prediction)
    roots = [
        tmp_path / "corpus",
        tmp_path / "runtime",
        tmp_path / "work",
        tmp_path / "models",
        tmp_path / "temp",
    ]
    for root in roots:
        root.mkdir(parents=True)
    return run_p6_q01_provider_baseline_v1(
        corpus_root=roots[0],
        external_runtime_root=roots[1],
        work_root=roots[2],
        model_root=roots[3],
        temp_root=roots[4],
    )


def test_provider_baseline_is_metrics_only_text_free_and_repeat_deterministic(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path, monkeypatch)

    assert report["execution_status"] == "observed_runtime_pass"
    assert report["quality_gate_status"] == "metrics_only_no_acceptance_threshold"
    assert report["release_readiness"] == "blocked"
    assert report["thresholds_defined"] is False
    assert report["timeout_ms"] == 120_000
    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["case_count"] == 2
    assert aggregate["repeat_count"] == 6
    assert aggregate["processed_output_deterministic_case_count"] == 2
    assert aggregate["repeat_outcome_stable_case_count"] == 2
    assert aggregate["failed_repeat_count"] == 0
    assert aggregate["timeout_repeat_count"] == 0
    assert aggregate["empty_repeat_count"] == 0
    serialized = json.dumps(report, ensure_ascii=True, sort_keys=True)
    assert "latency_ms" not in serialized
    assert "Zephyr Store" not in serialized
    assert "Kernel Market" not in serialized
    assert str(tmp_path) not in serialized
    assert "ocr_provider_quality_not_claimed" in serialized
    assert "cord_test_holdout_evaluated_not_claimed" in serialized


def test_materialized_case_entrypoint_reuses_the_accepted_metrics_protocol(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest, case_data = _adapter_manifest()
    _patch_runtime(monkeypatch, case_data)
    roots = [tmp_path / name for name in ("corpus", "runtime", "work", "models", "temp")]
    for root in roots:
        root.mkdir()
    private_root = roots[2] / "private"
    private_root.mkdir()
    cases = provider_module._selected_cases(manifest)
    materialized = provider_module._materialize_selected_cases(
        adapter_manifest=manifest,
        cases=cases,
        corpus_root=roots[0],
        external_runtime_root=roots[1],
        work_root=roots[2],
        output_root=private_root,
    )

    report = build_p6_q01_provider_baseline_from_materialized_cases_v1(
        adapter_binding={
            field: manifest[field]
            for field in (
                "adapter_manifest_sha256",
                "authority_registry_sha256",
                "candidate_set_sha256",
                "data01_registry_sha256",
            )
        }
        | {
            "selection_manifest_sha256": [
                item["selection_manifest_sha256"]
                for item in cast("list[dict[str, object]]", manifest["selection_manifests"])
            ]
        },
        cases=cases,
        materialized=materialized,
        private_root=private_root,
        model_root=roots[3],
        temp_root=roots[4],
    )

    assert report["execution_status"] == "observed_runtime_pass"
    assert cast("dict[str, object]", report["aggregate"])["repeat_count"] == 6
    assert not private_root.exists()


def test_materialized_case_entrypoint_cleans_private_root_on_validation_failure(
    tmp_path: Path,
) -> None:
    private_root = tmp_path / "private"
    private_root.mkdir()
    (private_root / "sensitive.bin").write_bytes(b"private")
    model_root = tmp_path / "model"
    temp_root = tmp_path / "temp"
    model_root.mkdir()
    temp_root.mkdir()

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="adapter binding"):
        build_p6_q01_provider_baseline_from_materialized_cases_v1(
            adapter_binding={},
            cases=(),
            materialized=(),
            private_root=private_root,
            model_root=model_root,
            temp_root=temp_root,
        )

    assert not private_root.exists()


def test_provider_baseline_empty_output_is_not_false_success(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path, monkeypatch, prediction="")

    assert report["execution_status"] == "observed_runtime_failed"
    assert cast("dict[str, object]", report["provider"])["model_manifest_sha256"] == _sha256(
        b"model-manifest"
    )
    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["empty_repeat_count"] == 6
    assert aggregate["processed_case_count"] == 0
    assert aggregate["evaluated_case_count"] == 2
    assert aggregate["cer"] == 1.0
    assert aggregate["wer"] == 1.0
    assert aggregate["empty_output_rate"] == 1.0
    assert aggregate["provider_execution_success_rate"] == 1.0
    assert aggregate["repeat_outcome_stable_case_count"] == 2
    assert aggregate["processed_output_deterministic_case_count"] == 0


def test_provider_baseline_provider_failure_is_recorded_without_success_metrics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest, case_data = _adapter_manifest()

    def fake_adapter(**_: object) -> dict[str, object]:
        return manifest

    monkeypatch.setattr(
        provider_module,
        "run_cord_v2_parquet_adapter_v1",
        fake_adapter,
    )
    _patch_runtime(monkeypatch, case_data)

    def fail_provider(**_: object) -> P5ProviderGateResult:
        raise P5ProviderGateExecutionError("sanitized provider failure")

    monkeypatch.setattr(provider_module, "run_p5_paddleocr_candidate_v1", fail_provider)
    roots = [
        tmp_path / "corpus",
        tmp_path / "runtime",
        tmp_path / "work",
        tmp_path / "models",
        tmp_path / "temp",
    ]
    for root in roots:
        root.mkdir()
    report = run_p6_q01_provider_baseline_v1(
        corpus_root=roots[0],
        external_runtime_root=roots[1],
        work_root=roots[2],
        model_root=roots[3],
        temp_root=roots[4],
    )

    assert report["execution_status"] == "observed_runtime_failed"
    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["failed_repeat_count"] == 6
    for case in cast("list[dict[str, object]]", report["cases"]):
        for repeat in cast("list[dict[str, object]]", case["repeats"]):
            assert repeat["status"] == "failed"
            assert repeat["metrics"] is None
            assert repeat["prediction_text_sha256"] is None
            assert repeat["model_closure_verified"] is True
            assert repeat["model_manifest_sha256"] == _sha256(b"model-manifest")


def test_provider_timeout_is_stable_failure_not_processed_output_determinism(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest, case_data = _adapter_manifest()

    def fake_adapter(**_: object) -> dict[str, object]:
        return manifest

    monkeypatch.setattr(
        provider_module,
        "run_cord_v2_parquet_adapter_v1",
        fake_adapter,
    )
    _patch_runtime(monkeypatch, case_data)

    def timeout_provider(**_: object) -> P5ProviderGateResult:
        raise P5ProviderGateTimeoutError("bounded timeout")

    monkeypatch.setattr(provider_module, "run_p5_paddleocr_candidate_v1", timeout_provider)
    roots = [tmp_path / name for name in ("corpus", "runtime", "work", "models", "temp")]
    for root in roots:
        root.mkdir()

    report = run_p6_q01_provider_baseline_v1(
        corpus_root=roots[0],
        external_runtime_root=roots[1],
        work_root=roots[2],
        model_root=roots[3],
        temp_root=roots[4],
    )

    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["timeout_repeat_count"] == 6
    assert aggregate["repeat_outcome_stable_case_count"] == 2
    assert aggregate["processed_output_deterministic_case_count"] == 0
    for case in cast("list[dict[str, object]]", report["cases"]):
        assert case["repeat_outcome_stable"] is True
        assert case["processed_output_repeat_deterministic"] is False


def test_provider_model_closure_change_during_invocation_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest, case_data = _adapter_manifest()

    def fake_adapter(**_: object) -> dict[str, object]:
        return manifest

    monkeypatch.setattr(
        provider_module,
        "run_cord_v2_parquet_adapter_v1",
        fake_adapter,
    )
    _patch_runtime(monkeypatch, case_data)
    calls = 0

    def changing_model_assets(model_root: Path) -> PaddleOcrV5ModelAssets:
        nonlocal calls
        calls += 1
        return PaddleOcrV5ModelAssets(
            model_root=model_root,
            detection_model_dir=model_root / "server-det",
            recognition_model_dir=model_root / "server-rec",
            manifest_sha256=_sha256(b"model-manifest" if calls < 3 else b"changed-manifest"),
            detection_tree_sha256=PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
            recognition_tree_sha256=PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
        )

    monkeypatch.setattr(
        provider_module,
        "validate_paddleocr_v5_model_assets_v1",
        changing_model_assets,
    )
    roots = [tmp_path / name for name in ("corpus", "runtime", "work", "models", "temp")]
    for root in roots:
        root.mkdir()

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="model closure changed"):
        run_p6_q01_provider_baseline_v1(
            corpus_root=roots[0],
            external_runtime_root=roots[1],
            work_root=roots[2],
            model_root=roots[3],
            temp_root=roots[4],
        )


def test_provider_report_tampering_and_absolute_path_leak_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path, monkeypatch)
    tampered = json.loads(json.dumps(report))
    tampered["release_readiness"] = "ready"
    with pytest.raises(P6Q01ProviderBaselineValidationError, match="policy"):
        validate_p6_q01_provider_baseline_report_v1(tampered)

    leaked = json.loads(json.dumps(report))
    leaked["cases"][0]["source_case_ref"] = r"E:\private\receipt.png"
    _reseal(leaked)
    with pytest.raises(P6Q01ProviderBaselineValidationError, match="ref|path"):
        validate_p6_q01_provider_baseline_report_v1(leaked)


def _mutate_aggregate(report: dict[str, object]) -> None:
    cast("dict[str, object]", report["aggregate"])["processed_case_count"] = 0


def _mutate_execution_status(report: dict[str, object]) -> None:
    report["execution_status"] = "observed_runtime_failed"


def _mutate_determinism(report: dict[str, object]) -> None:
    first_case = cast("dict[str, object]", cast("list[object]", report["cases"])[0])
    first_case["processed_output_repeat_deterministic"] = False


def _mutate_metric_rate(report: dict[str, object]) -> None:
    first_case = cast("dict[str, object]", cast("list[object]", report["cases"])[0])
    first_repeat = cast(
        "dict[str, object]",
        cast("list[object]", first_case["repeats"])[0],
    )
    metrics = cast("dict[str, object]", first_repeat["metrics"])
    metrics["cer"] = 0.123


def _mutate_provider_identity(report: dict[str, object]) -> None:
    cast("dict[str, object]", report["provider"])["provider_profile"] = "unapproved-profile"


def _mutate_materializer_binding(report: dict[str, object]) -> None:
    bindings = cast("dict[str, object]", report["source_bindings"])
    bindings["materializer_source_sha256"] = "0" * 64


_TAMPER_CASES: list[tuple[Callable[[dict[str, object]], None], str]] = [
    (_mutate_aggregate, "aggregate"),
    (_mutate_execution_status, "execution status"),
    (_mutate_determinism, "stability"),
    (_mutate_metric_rate, "metric rate"),
    (_mutate_provider_identity, "provider identity"),
    (_mutate_materializer_binding, "current-source binding"),
]


@pytest.mark.parametrize(("mutate", "message"), _TAMPER_CASES)
def test_provider_report_rejects_resealed_cross_field_tampering(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mutate: Callable[[dict[str, object]], None],
    message: str,
) -> None:
    report = cast(
        "dict[str, object]",
        json.loads(json.dumps(_run_fake(tmp_path, monkeypatch))),
    )
    mutate(report)
    _reseal(report)

    with pytest.raises(P6Q01ProviderBaselineValidationError, match=message):
        validate_p6_q01_provider_baseline_report_v1(report)


_SOURCE_BINDING_FIELDS = (
    "adapter_control_source_sha256",
    "adapter_worker_sha256",
    "corpus_authority_source_sha256",
    "materializer_source_sha256",
    "metric_source_sha256",
    "p5_provider_gate_source_sha256",
    "p5_provider_source_sha256",
    "paddle_adapter_source_sha256",
    "paddle_worker_source_sha256",
    "provider01_source_sha256",
)


@pytest.mark.parametrize("binding_field", _SOURCE_BINDING_FIELDS)
def test_provider_report_rejects_every_resealed_current_source_spoof(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    binding_field: str,
) -> None:
    report = cast(
        "dict[str, object]",
        json.loads(json.dumps(_run_fake(tmp_path, monkeypatch))),
    )
    cast("dict[str, object]", report["source_bindings"])[binding_field] = "0" * 64
    _reseal(report)

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="current-source binding"):
        validate_p6_q01_provider_baseline_report_v1(report)


def _mutate_adapter_manifest_binding(report: dict[str, object]) -> None:
    cast("dict[str, object]", report["adapter_binding"])["adapter_manifest_sha256"] = "0" * 64


def _mutate_model_manifest_binding(report: dict[str, object]) -> None:
    cast("dict[str, object]", report["provider"])["model_manifest_sha256"] = "1" * 64
    for case in cast("list[dict[str, object]]", report["cases"]):
        for repeat in cast("list[dict[str, object]]", case["repeats"]):
            repeat["model_manifest_sha256"] = "1" * 64


def _mutate_case_content_bindings(report: dict[str, object]) -> None:
    first_case = cast("dict[str, object]", cast("list[object]", report["cases"])[0])
    first_case["input_sha256"] = "2" * 64
    first_case["ground_truth_sha256"] = "3" * 64


def _mutate_metrics_while_retaining_prediction_hash(report: dict[str, object]) -> None:
    first_case = cast("dict[str, object]", cast("list[object]", report["cases"])[0])
    repeats = cast("list[dict[str, object]]", first_case["repeats"])
    for repeat in repeats:
        metrics = cast("dict[str, object]", repeat["metrics"])
        character_error_count = cast("int", metrics["character_error_count"]) + 1
        metrics["character_error_count"] = character_error_count
        metrics["cer"] = round(
            character_error_count / cast("int", metrics["reference_character_count"]),
            12,
        )
    aggregate = cast("dict[str, object]", report["aggregate"])
    aggregate_character_error_count = cast("int", aggregate["character_error_count"]) + len(repeats)
    aggregate["character_error_count"] = aggregate_character_error_count
    aggregate["cer"] = round(
        aggregate_character_error_count / cast("int", aggregate["reference_character_count"]),
        12,
    )


_REPRODUCTION_DRIFT_CASES: list[tuple[Callable[[dict[str, object]], None], str]] = [
    (_mutate_adapter_manifest_binding, "control_plane_drifted"),
    (_mutate_model_manifest_binding, "control_plane_drifted"),
    (_mutate_case_content_bindings, "control_plane_drifted"),
    (_mutate_metrics_while_retaining_prediction_hash, "controls_match_observations_drifted"),
]


@pytest.mark.parametrize(("mutate", "expected_status"), _REPRODUCTION_DRIFT_CASES)
def test_provider_comparison_exposes_resealed_control_or_observation_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mutate: Callable[[dict[str, object]], None],
    expected_status: str,
) -> None:
    report = cast(
        "dict[str, object]",
        json.loads(json.dumps(_run_fake(tmp_path, monkeypatch))),
    )
    mutate(report)
    _reseal(report)
    assert validate_p6_q01_provider_baseline_report_v1(report) == report

    comparison = compare_persisted_p6_q01_provider_baseline_report_v1(
        report,
        corpus_root=tmp_path / "corpus",
        external_runtime_root=tmp_path / "runtime",
        work_root=tmp_path / "work",
        model_root=tmp_path / "models",
        temp_root=tmp_path / "temp",
    )

    assert comparison["comparison_status"] == expected_status
    if expected_status == "controls_match_observations_drifted":
        assert comparison["control_plane_match"] is True
        assert comparison["observation_match"] is False
    else:
        assert comparison["control_plane_match"] is False
    assert "comparison_not_historical_runtime_attestation" in cast(
        "list[str]", comparison["nonclaims"]
    )


def test_persisted_provider_revalidation_returns_exact_comparison_for_stable_observation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path, monkeypatch)

    comparison = revalidate_persisted_p6_q01_provider_baseline_report_v1(
        report,
        corpus_root=tmp_path / "corpus",
        external_runtime_root=tmp_path / "runtime",
        work_root=tmp_path / "work",
        model_root=tmp_path / "models",
        temp_root=tmp_path / "temp",
    )

    assert comparison["comparison_status"] == "exact_observation_reproduction"
    assert comparison["control_plane_match"] is True
    assert comparison["observation_match"] is True
    assert comparison["changed_top_level_fields"] == []
    assert validate_p6_q01_provider_reproduction_comparison_v1(comparison) == comparison


def test_provider_comparison_records_authentic_runtime_observation_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    baseline = _run_fake(tmp_path, monkeypatch)
    _, case_data = _adapter_manifest()
    _patch_runtime(monkeypatch, case_data, prediction="Changed Market 99.00")

    comparison = compare_persisted_p6_q01_provider_baseline_report_v1(
        baseline,
        corpus_root=tmp_path / "corpus",
        external_runtime_root=tmp_path / "runtime",
        work_root=tmp_path / "work",
        model_root=tmp_path / "models",
        temp_root=tmp_path / "temp",
    )

    assert comparison["comparison_status"] == "controls_match_observations_drifted"
    assert comparison["control_plane_match"] is True
    assert comparison["observation_match"] is False
    assert comparison["changed_top_level_fields"] == ["aggregate", "cases"]
    assert validate_p6_q01_provider_reproduction_comparison_v1(comparison) == comparison

    tampered = cast("dict[str, object]", json.loads(json.dumps(comparison)))
    tampered["changed_top_level_fields"] = []
    _reseal_comparison(tampered)
    with pytest.raises(P6Q01ProviderBaselineValidationError, match="comparison closure"):
        validate_p6_q01_provider_reproduction_comparison_v1(tampered)


def test_provider_writer_is_atomic_and_refuses_overwrite(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path / "first", monkeypatch)

    def fake_run(**_: Path | int) -> dict[str, object]:
        return report

    monkeypatch.setattr(
        provider_module,
        "run_p6_q01_provider_baseline_v1",
        fake_run,
    )
    output = tmp_path / "evidence" / "provider01.json"
    assert (
        write_p6_q01_provider_baseline_report_v1(
            output,
            corpus_root=tmp_path,
            external_runtime_root=tmp_path,
            work_root=tmp_path,
            model_root=tmp_path,
            temp_root=tmp_path,
        )
        == output
    )
    assert (
        validate_p6_q01_provider_baseline_report_v1(json.loads(output.read_text(encoding="utf-8")))
        == report
    )
    assert load_p6_q01_provider_baseline_report_v1(output) == report
    comparison_output = tmp_path / "evidence" / "provider01-comparison.json"
    assert (
        write_p6_q01_provider_reproduction_comparison_v1(
            comparison_output,
            baseline_report_path=output,
            corpus_root=tmp_path,
            external_runtime_root=tmp_path,
            work_root=tmp_path,
            model_root=tmp_path,
            temp_root=tmp_path,
        )
        == comparison_output
    )
    comparison = load_p6_q01_provider_reproduction_comparison_v1(comparison_output)
    assert comparison["comparison_status"] == "exact_observation_reproduction"
    with pytest.raises(P6Q01ProviderBaselineValidationError, match="already exists"):
        write_p6_q01_provider_baseline_report_v1(
            output,
            corpus_root=tmp_path,
            external_runtime_root=tmp_path,
            work_root=tmp_path,
            model_root=tmp_path,
            temp_root=tmp_path,
        )


def test_persisted_report_loader_rejects_oversized_file_before_json_decode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    oversized = tmp_path / "oversized.json"
    oversized.write_bytes(b"{" + b" " * (8 * 1024 * 1024))

    def fail_json_decode(*_args: object, **_kwargs: object) -> object:
        pytest.fail("oversized input reached JSON decoding")

    monkeypatch.setattr(
        provider_module.json,
        "loads",
        fail_json_decode,
    )

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="boundary|byte limit"):
        load_p6_q01_provider_baseline_report_v1(oversized)


def test_persisted_comparison_loader_rejects_oversized_file_before_json_decode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    oversized = tmp_path / "oversized-comparison.json"
    oversized.write_bytes(b"{" + b" " * (16 * 1024 * 1024))

    def fail_json_decode(*_args: object, **_kwargs: object) -> object:
        pytest.fail("oversized input reached JSON decoding")

    monkeypatch.setattr(
        provider_module.json,
        "loads",
        fail_json_decode,
    )

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="boundary|byte limit"):
        load_p6_q01_provider_reproduction_comparison_v1(oversized)


def test_persisted_report_loader_rejects_duplicate_json_keys(tmp_path: Path) -> None:
    duplicate = tmp_path / "duplicate.json"
    duplicate.write_text('{"schema_version": 1, "schema_version": 1}\n', encoding="utf-8")

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="duplicate JSON key"):
        load_p6_q01_provider_baseline_report_v1(duplicate)


def test_persisted_report_loader_rejects_parent_symlink(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path / "fixture", monkeypatch)
    real = tmp_path / "real"
    real.mkdir()
    (real / "report.json").write_text(
        json.dumps(report, ensure_ascii=True),
        encoding="utf-8",
    )
    linked_parent = tmp_path / "linked-parent"
    try:
        linked_parent.symlink_to(real, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation is unavailable: {exc}")

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="traverses a link"):
        load_p6_q01_provider_baseline_report_v1(linked_parent / "report.json")


@pytest.mark.skipif(os.name != "nt", reason="Windows junction behavior")
def test_persisted_report_loader_rejects_parent_junction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path / "fixture", monkeypatch)
    real = tmp_path / "real"
    real.mkdir()
    (real / "report.json").write_text(
        json.dumps(report, ensure_ascii=True),
        encoding="utf-8",
    )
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

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="traverses a link"):
        load_p6_q01_provider_baseline_report_v1(linked_parent / "report.json")


def test_persisted_report_loader_rejects_hardlink(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path / "fixture", monkeypatch)
    source = tmp_path / "source.json"
    source.write_text(json.dumps(report, ensure_ascii=True), encoding="utf-8")
    hardlink = tmp_path / "hardlink.json"
    try:
        os.link(source, hardlink)
    except OSError as exc:
        pytest.skip(f"hardlink creation is unavailable: {exc}")

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="single-link"):
        load_p6_q01_provider_baseline_report_v1(hardlink)


def test_bounded_evidence_opener_adds_available_host_safety_flags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed_flags = 0

    def capture_open(path: str, flags: int) -> int:
        nonlocal observed_flags
        assert path == "report.json"
        observed_flags = flags
        return 101

    monkeypatch.setattr(provider_module.os, "open", capture_open)

    opener = cast(
        "Callable[[str, int], int]",
        getattr(provider_module, "_bounded_evidence_file_opener"),
    )
    assert opener("report.json", os.O_RDONLY) == 101
    for flag_name in (
        "O_BINARY",
        "O_CLOEXEC",
        "O_NOINHERIT",
        "O_NOCTTY",
        "O_NOFOLLOW",
        "O_NONBLOCK",
    ):
        flag = getattr(os, flag_name, None)
        if type(flag) is int:
            assert observed_flags & flag == flag


def test_persisted_report_loader_rejects_directory_before_open(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path / "report.json"
    directory.mkdir()
    open_called = False

    def fail_open(_path: str, _flags: int) -> int:
        nonlocal open_called
        open_called = True
        pytest.fail("non-regular path reached os.open")

    monkeypatch.setattr(provider_module.os, "open", fail_open)

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="single-link regular file"):
        load_p6_q01_provider_baseline_report_v1(directory)
    assert not open_called


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="POSIX FIFO behavior")
def test_persisted_report_loader_rejects_fifo_before_open(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fifo = tmp_path / "report.json"
    mkfifo = cast("Callable[[Path], None]", getattr(os, "mkfifo"))
    mkfifo(fifo)
    open_called = False

    def fail_open(_path: str, _flags: int) -> int:
        nonlocal open_called
        open_called = True
        pytest.fail("FIFO reached os.open")

    monkeypatch.setattr(provider_module.os, "open", fail_open)

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="single-link regular file"):
        load_p6_q01_provider_baseline_report_v1(fifo)
    assert not open_called


@pytest.mark.skipif(
    not all(hasattr(os, name) for name in ("mkfifo", "O_NONBLOCK", "O_NOFOLLOW")),
    reason="POSIX nonblocking no-follow FIFO behavior",
)
def test_persisted_report_loader_rejects_fifo_replacement_without_blocking(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    persisted = tmp_path / "report.json"
    persisted.write_text("{}\n", encoding="utf-8")
    absolute = persisted.absolute()
    mkfifo = cast("Callable[[Path], None]", getattr(os, "mkfifo"))
    real_os_open = os.open
    observed_flags = 0
    swapped = False

    def swap_before_descriptor_open(path: str, flags: int) -> int:
        nonlocal observed_flags, swapped
        assert Path(path) == absolute
        observed_flags = flags
        persisted.unlink()
        mkfifo(persisted)
        swapped = True
        assert flags & cast("int", getattr(os, "O_NONBLOCK"))
        assert flags & cast("int", getattr(os, "O_NOFOLLOW"))
        return real_os_open(path, flags)

    monkeypatch.setattr(provider_module.os, "open", swap_before_descriptor_open)

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="single-link regular file"):
        load_p6_q01_provider_baseline_report_v1(persisted)
    assert swapped
    assert observed_flags != 0


def test_persisted_report_loader_rejects_file_identity_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path / "fixture", monkeypatch)
    persisted = tmp_path / "report.json"
    persisted.write_text(json.dumps(report, ensure_ascii=True), encoding="utf-8")
    real_fstat = os.fstat
    fstat_calls = 0

    def drifting_fstat(fd: int) -> os.stat_result:
        nonlocal fstat_calls
        observed = real_fstat(fd)
        fstat_calls += 1
        if fstat_calls != 2:
            return observed
        fields = list(observed)
        fields[6] = observed.st_size + 1
        return os.stat_result(fields)

    monkeypatch.setattr(provider_module.os, "fstat", drifting_fstat)

    with pytest.raises(P6Q01ProviderBaselineValidationError, match="identity drifted"):
        load_p6_q01_provider_baseline_report_v1(persisted)


def test_materializer_is_source_bound_and_delegates_to_locked_adapter_bootstrap() -> None:
    source = P6_Q01_PROVIDER01_MATERIALIZER_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    imports = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }

    assert "importlib.util" in imports
    assert "spec_from_file_location" in source
    assert "_kernel_p_phase6_cord_v2_parquet_worker.py" in source
    assert "sys.path.insert" not in source
    assert not (imports & {"httpx", "requests", "socket", "urllib"})
    assert (
        _sha256(P6_Q01_PROVIDER01_MATERIALIZER_PATH.read_bytes())
        == provider_module.P6_Q01_PROVIDER01_MATERIALIZER_SHA256
    )


@pytest.mark.integration
def test_real_provider_baseline_when_external_runtime_is_enabled(tmp_path: Path) -> None:
    if os.environ.get("ZEPHYR_P6_Q01_PROVIDER_REAL") != "1":
        pytest.skip("real PROVIDER01 proof requires explicit external runtime opt-in")
    required = {
        "corpus_root": os.environ.get("ZEPHYR_P6_Q01_CORD_ROOT"),
        "external_runtime_root": os.environ.get("ZEPHYR_P6_Q01_ADAPTER_RUNTIME_ROOT"),
        "work_root": os.environ.get("ZEPHYR_P6_Q01_PROVIDER_WORK_ROOT"),
        "model_root": os.environ.get("ZEPHYR_PADDLEOCR_MODEL_ROOT"),
        "temp_root": os.environ.get("ZEPHYR_PADDLEOCR_TEMP_ROOT"),
    }
    missing = sorted(key for key, value in required.items() if not value)
    if missing:
        pytest.fail(f"real PROVIDER01 proof is missing required runtime values: {missing}")
    output = tmp_path / "provider01-real.json"
    write_p6_q01_provider_baseline_report_v1(
        output,
        **{key: Path(cast("str", value)) for key, value in required.items()},
        repetitions=3,
        calibration_limit=1,
        candidate_limit=1,
        timeout_ms=120_000,
    )
    report = validate_p6_q01_provider_baseline_report_v1(
        json.loads(output.read_text(encoding="utf-8"))
    )
    comparison_output = tmp_path / "provider01-real-comparison.json"
    write_p6_q01_provider_reproduction_comparison_v1(
        comparison_output,
        baseline_report_path=output,
        **{key: Path(cast("str", value)) for key, value in required.items()},
    )
    comparison = load_p6_q01_provider_reproduction_comparison_v1(comparison_output)
    assert comparison["control_plane_match"] is True
    assert comparison["comparison_status"] in {
        "exact_observation_reproduction",
        "controls_match_observations_drifted",
    }
    assert report["execution_status"] in {
        "observed_runtime_failed",
        "observed_runtime_pass",
    }
    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["case_count"] == 2
    assert cast("int", aggregate["evaluated_case_count"]) >= 1
    assert aggregate["repeat_count"] == 6
    assert aggregate["failed_repeat_count"] == 0
    assert cast("float", aggregate["provider_execution_success_rate"]) > 0.0
    statuses = [
        cast("str", repeat["status"])
        for case in cast("list[dict[str, object]]", report["cases"])
        for repeat in cast("list[dict[str, object]]", case["repeats"])
    ]
    assert len(statuses) == 6
    assert set(statuses) <= {"empty", "failed", "processed", "timeout"}
    assert "processed" in statuses or "empty" in statuses
    assert cast("dict[str, object]", report["dataset"])["test_holdout_accessed"] is False
