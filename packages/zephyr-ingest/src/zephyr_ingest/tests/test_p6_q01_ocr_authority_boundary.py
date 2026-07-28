from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_benchmark_authority import (
    P6_G04A_REPOSITORY_ROOT,
    P6_Q01_OCR_BOUNDARY_EXECUTOR_ID,
    BenchmarkAuthorityValidationError,
    benchmark_case_set_sha256_v1,
    load_metric_registry_v1,
    load_private_runtime_context_v1,
    load_threshold_registry_v1,
    run_and_write_benchmark_authority_v1,
    verify_benchmark_authority_bundle_v1,
)
from zephyr_ingest.testing.kernel_p_phase6_ocr_benchmark_authority import (
    p6_q01_ocr_authority_boundary_cases_v1,
    p6_q01_ocr_authority_boundary_corpus_v1,
    p6_q01_ocr_authority_boundary_runtime_profile_v1,
)

_THRESHOLD_SET_ID = "p6-q01-ocr-authority-boundary-v1"


def _write_private_context(path: Path) -> bytes:
    raw = (
        json.dumps(
            {
                "absolute_model_path": r"E:\Zephyr_Runtime\models\private",
                "authorization": "Bearer must-not-leak",
                "profile_id": "boundary-only",
            },
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n"
    ).encode()
    path.write_bytes(raw)
    return raw


def _run_boundary(tmp_path: Path, *, config_path: Path):
    return run_and_write_benchmark_authority_v1(
        output_root=tmp_path / "authority-run",
        benchmark_id="p6-q01-ocr-authority-boundary",
        run_id="ocr-authority-boundary-test",
        corpus_refs=(p6_q01_ocr_authority_boundary_corpus_v1(),),
        cases=p6_q01_ocr_authority_boundary_cases_v1(),
        runtime_profile=p6_q01_ocr_authority_boundary_runtime_profile_v1(),
        executor_id=P6_Q01_OCR_BOUNDARY_EXECUTOR_ID,
        private_runtime_context_path=config_path,
        threshold_set_id=_THRESHOLD_SET_ID,
    )


def test_ocr_boundary_threshold_is_frozen_before_provider_quality() -> None:
    metrics = load_metric_registry_v1()
    threshold = next(
        item
        for item in load_threshold_registry_v1(metric_registry=metrics)
        if item.threshold_set_id == _THRESHOLD_SET_ID
    )

    assert threshold.authority_scope == "ocr_authority_boundary_only"
    assert threshold.evaluation_role == "fixture"
    assert threshold.case_set_sha256 == benchmark_case_set_sha256_v1(
        p6_q01_ocr_authority_boundary_cases_v1()
    )
    assert (
        threshold.allowed_runtime_profile_sha256
        == p6_q01_ocr_authority_boundary_runtime_profile_v1().sha256
    )
    assert "provider_quality_not_claimed" in threshold.nonclaims


def test_private_runtime_context_is_bounded_and_hash_bound(tmp_path: Path) -> None:
    path = tmp_path / "private-runtime.json"
    raw = _write_private_context(path)

    context = load_private_runtime_context_v1(
        config_path=path,
        context_id="p6-q01-ocr-runtime",
        revision="1",
    )

    assert context.binding.config_sha256 == hashlib.sha256(raw).hexdigest()
    assert context.binding.size_bytes == len(raw)
    assert "Zephyr_Runtime" not in json.dumps(context.binding.to_payload())
    assert "must-not-leak" not in json.dumps(context.binding.to_payload())

    path.write_bytes(raw + b" ")
    with pytest.raises(
        BenchmarkAuthorityValidationError,
        match="binding drifted",
    ):
        context.__post_init__()

    oversized = tmp_path / "oversized-private-runtime.json"
    oversized.write_bytes(b"x" * 262_145)
    with pytest.raises(
        BenchmarkAuthorityValidationError,
        match="bounded non-empty regular file",
    ):
        load_private_runtime_context_v1(
            config_path=oversized,
            context_id="p6-q01-ocr-runtime",
            revision="1",
        )


def test_ocr_boundary_run_persists_only_context_digest_and_replays(
    tmp_path: Path,
) -> None:
    config_path = tmp_path / "private-runtime.json"
    raw = _write_private_context(config_path)
    result = _run_boundary(tmp_path, config_path=config_path)

    assert result.decision.status == "pass"
    binding = result.report.run_manifest.executor_binding
    assert binding is not None
    assert binding.executor_id == P6_Q01_OCR_BOUNDARY_EXECUTOR_ID
    assert binding.private_runtime_context is not None
    assert binding.private_runtime_context.config_sha256 == hashlib.sha256(raw).hexdigest()
    assert binding.source_ref.endswith("kernel_p_phase6_ocr_benchmark_authority.py")

    persisted = b"".join(path.read_bytes() for path in result.written_paths)
    observed = b"".join(
        path.read_bytes()
        for path in sorted((tmp_path / "authority-run" / "observed").rglob("*"))
        if path.is_file()
    )
    combined = persisted + observed
    assert b"must-not-leak" not in combined
    assert b"Zephyr_Runtime" not in combined

    verified = verify_benchmark_authority_bundle_v1(
        output_root=tmp_path / "authority-run",
        private_runtime_context_path=config_path,
    )
    assert verified.bundle == result.bundle


def test_ocr_boundary_replay_rejects_different_private_context(
    tmp_path: Path,
) -> None:
    config_path = tmp_path / "private-runtime.json"
    _write_private_context(config_path)
    _run_boundary(tmp_path, config_path=config_path)
    config_path.write_text('{"profile_id":"different"}\n', encoding="utf-8")

    with pytest.raises(
        BenchmarkAuthorityValidationError,
        match="private runtime context differs",
    ):
        verify_benchmark_authority_bundle_v1(
            output_root=tmp_path / "authority-run",
            private_runtime_context_path=config_path,
        )


def test_external_supervisor_attests_ocr_boundary_without_exposing_config(
    tmp_path: Path,
) -> None:
    config_path = tmp_path / "private-runtime.json"
    raw = _write_private_context(config_path)
    output_root = tmp_path / "supervised"
    head = subprocess.run(
        ("git", "rev-parse", "HEAD"),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    supervisor = (
        P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority_supervisor.py"
    )

    completed = subprocess.run(
        (
            sys.executable,
            str(supervisor),
            "--expected-head",
            head,
            "--ocr-boundary-output",
            str(output_root),
            "--private-runtime-config",
            str(config_path),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert completed.returncode == 0, completed.stderr
    payload = cast("dict[str, object]", json.loads(completed.stdout))
    assert payload["release_authority_status"] == "external_supervisor_validated_v1"
    assert payload["release_decision"] == "pass"
    assert payload["private_runtime_context_sha256"] == hashlib.sha256(raw).hexdigest()
    assert "must-not-leak" not in completed.stdout
    assert "Zephyr_Runtime" not in completed.stdout


def test_framework_candidate_rejects_private_runtime_context(tmp_path: Path) -> None:
    config_path = tmp_path / "private-runtime.json"
    _write_private_context(config_path)
    candidate = P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority.py"

    completed = subprocess.run(
        (
            sys.executable,
            "-I",
            str(candidate),
            "--selftest-output",
            str(tmp_path / "framework"),
            "--private-runtime-config",
            str(config_path),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert completed.returncode == 2
    assert "private runtime config is only valid for OCR authority operations" in completed.stdout
    assert not (tmp_path / "framework").exists()
