from __future__ import annotations

import hashlib
import json
from pathlib import Path

from zephyr_ingest.testing.kernel_p_phase6_benchmark_authority import (
    BenchmarkAuthorityValidationError,
    BenchmarkCaseObservationV1,
    BenchmarkCaseRefV1,
    BenchmarkCorpusRefV1,
    BenchmarkMetricObservationV1,
    BenchmarkPrivateRuntimeContextV1,
    BenchmarkRuntimeProfileV1,
)

_MAX_PRIVATE_RUNTIME_CONTEXT_BYTES = 262_144


def _canonical_json_bytes(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _read_private_runtime_context_bytes(path: Path) -> bytes:
    try:
        with path.open("rb") as stream:
            raw = stream.read(_MAX_PRIVATE_RUNTIME_CONTEXT_BYTES + 1)
    except OSError as exc:
        raise BenchmarkAuthorityValidationError(
            "OCR private runtime context cannot be read by the registered executor"
        ) from exc
    if len(raw) > _MAX_PRIVATE_RUNTIME_CONTEXT_BYTES:
        raise BenchmarkAuthorityValidationError(
            "OCR private runtime context exceeds its size limit"
        )
    return raw


def p6_q01_ocr_authority_boundary_corpus_v1() -> BenchmarkCorpusRefV1:
    return BenchmarkCorpusRefV1(
        dataset_id="p6-q01-ocr-authority-fixture",
        revision_or_release="1.0.0",
        file_manifest_sha256=hashlib.sha256(
            b"p6-q01-ocr-authority-boundary-fixture-v1"
        ).hexdigest(),
        splits=("fixture",),
        selection_filter=("ocr-boundary-basic", "ocr-boundary-degraded"),
        adapter_version="p6-q01-ocr-authority-boundary-v1",
        public_artifact_allowed=False,
        known_contamination=(
            "synthetic authority-boundary fixture is not OCR provider quality evidence",
        ),
    )


def p6_q01_ocr_authority_boundary_cases_v1() -> tuple[BenchmarkCaseRefV1, ...]:
    return (
        BenchmarkCaseRefV1(
            case_id="ocr-boundary-basic",
            corpus_id="p6-q01-ocr-authority-fixture",
            corpus_split="fixture",
            evaluation_role="fixture",
            slice_ids=("integrity", "ocr_authority"),
            input_sha256=hashlib.sha256(b"ocr-boundary-basic-input").hexdigest(),
            ground_truth_sha256=hashlib.sha256(b"ocr-boundary-basic-truth").hexdigest(),
        ),
        BenchmarkCaseRefV1(
            case_id="ocr-boundary-degraded",
            corpus_id="p6-q01-ocr-authority-fixture",
            corpus_split="fixture",
            evaluation_role="fixture",
            slice_ids=("integrity", "ocr_authority", "degraded"),
            input_sha256=hashlib.sha256(b"ocr-boundary-degraded-input").hexdigest(),
            ground_truth_sha256=hashlib.sha256(b"ocr-boundary-degraded-truth").hexdigest(),
        ),
    )


def p6_q01_ocr_authority_boundary_runtime_profile_v1() -> BenchmarkRuntimeProfileV1:
    return BenchmarkRuntimeProfileV1(
        profile_id="p6-q01-ocr-authority-boundary",
        provider_id="zephyr-ocr-authority-boundary",
        provider_version="1.0.0",
        model_id="none",
        model_revision="none",
        runtime_id="python-local",
        runtime_version="3.12",
        device="cpu",
        os_name="portable",
        os_version="bounded",
        python_version="3.12",
        cpu="portable-cpu",
        gpu="none",
        ram_mb=0,
        vram_mb=0,
        deterministic_settings=(
            "fixed-case-order=true",
            "private-runtime-context=hash-bound",
            "volatile-time-excluded=true",
        ),
        library_versions=("zephyr-benchmark-authority=1",),
    )


def p6_q01_ocr_authority_boundary_executor_v1(
    case: BenchmarkCaseRefV1,
    case_output_dir: Path,
    private_runtime_context: BenchmarkPrivateRuntimeContextV1,
) -> BenchmarkCaseObservationV1:
    raw_context = _read_private_runtime_context_bytes(private_runtime_context.config_path)
    if len(raw_context) != private_runtime_context.binding.size_bytes:
        raise BenchmarkAuthorityValidationError(
            "OCR private runtime context size changed after authority binding"
        )
    if _sha256_bytes(raw_context) != private_runtime_context.binding.config_sha256:
        raise BenchmarkAuthorityValidationError(
            "OCR private runtime context changed after authority binding"
        )
    score = 0.95 if case.case_id == "ocr-boundary-basic" else 0.9
    result_ref = f"cases/{case.case_id}/result.json"
    evidence_ref = f"cases/{case.case_id}/evidence.json"
    result_size = (case_output_dir / "result.json").write_bytes(
        _canonical_json_bytes(
            {
                "case_id": case.case_id,
                "ground_truth_sha256": case.ground_truth_sha256,
                "score": score,
            }
        )
    )
    evidence_size = (case_output_dir / "evidence.json").write_bytes(
        _canonical_json_bytes(
            {
                "case_id": case.case_id,
                "input_sha256": case.input_sha256,
                "observation_kind": "observed_runtime",
                "private_runtime_context": private_runtime_context.binding.to_payload(),
            }
        )
    )
    return BenchmarkCaseObservationV1(
        status="processed",
        metrics=(
            BenchmarkMetricObservationV1(
                metric_id="framework.artifact_invalid_count",
                value=0.0,
            ),
            BenchmarkMetricObservationV1(
                metric_id="framework.case_integrity_rate",
                value=1.0,
                numerator=1.0,
                denominator=1.0,
            ),
            BenchmarkMetricObservationV1(
                metric_id="framework.score",
                value=score,
            ),
            BenchmarkMetricObservationV1(
                metric_id="framework.secret_leak_count",
                value=0.0,
            ),
        ),
        artifact_size_bytes=result_size + evidence_size,
        output_refs=(result_ref,),
        evidence_refs=(evidence_ref,),
    )


__all__ = [
    "p6_q01_ocr_authority_boundary_cases_v1",
    "p6_q01_ocr_authority_boundary_corpus_v1",
    "p6_q01_ocr_authority_boundary_executor_v1",
    "p6_q01_ocr_authority_boundary_runtime_profile_v1",
]
