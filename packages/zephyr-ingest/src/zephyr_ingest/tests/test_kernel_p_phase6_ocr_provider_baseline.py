from __future__ import annotations

import ast
import hashlib
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest

from uns_stream.paddleocr_candidate import (
    PADDLEOCR_V5_APPROVED_DETECTION_TREE_SHA256,
    PADDLEOCR_V5_APPROVED_RECOGNITION_TREE_SHA256,
)
from zephyr_ingest._internal.p5_provider_gate import (
    P5ProviderGateExecutionError,
    P5ProviderGateResult,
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
    run_p6_q01_provider_baseline_v1,
    validate_p6_q01_provider_baseline_report_v1,
    write_p6_q01_provider_baseline_report_v1,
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
    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["case_count"] == 2
    assert aggregate["repeat_count"] == 6
    assert aggregate["repeat_deterministic_case_count"] == 2
    assert aggregate["failed_repeat_count"] == 0
    assert aggregate["timeout_repeat_count"] == 0
    assert aggregate["empty_repeat_count"] == 0
    serialized = json.dumps(report, ensure_ascii=True, sort_keys=True)
    assert "Zephyr Store" not in serialized
    assert "Kernel Market" not in serialized
    assert str(tmp_path) not in serialized
    assert "ocr_provider_quality_not_claimed" in serialized
    assert "cord_test_holdout_evaluated_not_claimed" in serialized


def test_provider_baseline_empty_output_is_not_false_success(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = _run_fake(tmp_path, monkeypatch, prediction="")

    assert report["execution_status"] == "observed_runtime_failed"
    aggregate = cast("dict[str, object]", report["aggregate"])
    assert aggregate["empty_repeat_count"] == 6
    assert aggregate["processed_case_count"] == 0
    assert aggregate["evaluated_case_count"] == 2
    assert aggregate["cer"] == 1.0
    assert aggregate["wer"] == 1.0
    assert aggregate["empty_output_rate"] == 1.0
    assert aggregate["provider_execution_success_rate"] == 1.0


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
    first_case["repeat_deterministic"] = False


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
    (_mutate_determinism, "determinism"),
    (_mutate_metric_rate, "metric rate"),
    (_mutate_provider_identity, "provider identity"),
    (_mutate_materializer_binding, "materializer binding"),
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
    with pytest.raises(P6Q01ProviderBaselineValidationError, match="already exists"):
        write_p6_q01_provider_baseline_report_v1(
            output,
            corpus_root=tmp_path,
            external_runtime_root=tmp_path,
            work_root=tmp_path,
            model_root=tmp_path,
            temp_root=tmp_path,
        )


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
