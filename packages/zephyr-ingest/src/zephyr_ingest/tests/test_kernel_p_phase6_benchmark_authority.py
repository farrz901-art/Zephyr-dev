from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from zephyr_ingest.testing.kernel_p_phase6_benchmark_authority import (
    P6_G04A_REPOSITORY_ROOT,
    BenchmarkAuthorityValidationError,
    BenchmarkCaseObservationV1,
    BenchmarkCaseRefV1,
    BenchmarkQualityReportV1,
    BenchmarkRuntimeProfileV1,
    BenchmarkSourceIdentityV1,
    BenchmarkThresholdSetV1,
    CaseStatus,
    benchmark_case_set_sha256_v1,
    build_benchmark_comparison_report_v1,
    build_benchmark_release_decision_v1,
    build_framework_selftest_source_identity_v1,
    framework_selftest_cases_v1,
    framework_selftest_corpus_v1,
    framework_selftest_executor_v1,
    framework_selftest_runtime_profile_v1,
    load_data01_corpus_refs_v1,
    load_metric_registry_v1,
    load_threshold_registry_v1,
    run_observed_benchmark_v1,
    validate_quality_report_payload_v1,
    write_benchmark_authority_artifacts_v1,
)

CaseExecutor = Callable[[BenchmarkCaseRefV1, Path], BenchmarkCaseObservationV1]


def _canonical_sha256(payload: object) -> str:
    encoded = (json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode()
    return hashlib.sha256(encoded).hexdigest()


def _threshold_set() -> BenchmarkThresholdSetV1:
    metrics = load_metric_registry_v1()
    return load_threshold_registry_v1(metric_registry=metrics)[0]


def _run(
    tmp_path: Path,
    *,
    run_name: str,
    executor: CaseExecutor = framework_selftest_executor_v1,
    cases: tuple[BenchmarkCaseRefV1, ...] | None = None,
    runtime_profile: BenchmarkRuntimeProfileV1 | None = None,
    source_identity: BenchmarkSourceIdentityV1 | None = None,
) -> BenchmarkQualityReportV1:
    metrics = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metrics)[0]
    return run_observed_benchmark_v1(
        benchmark_id="p6-g04a-framework-selftest",
        run_id="deterministic-selftest",
        source_identity=source_identity or build_framework_selftest_source_identity_v1(),
        corpus_refs=(framework_selftest_corpus_v1(),),
        cases=cases or framework_selftest_cases_v1(),
        runtime_profile=runtime_profile or framework_selftest_runtime_profile_v1(),
        metric_registry=metrics,
        threshold_set=threshold_set,
        executor=executor,
        artifact_root=tmp_path / run_name,
    )


def _decision(report: BenchmarkQualityReportV1):
    return build_benchmark_release_decision_v1(
        report=report,
        threshold_set=_threshold_set(),
        expected_code_sha=report.run_manifest.source_identity.code_sha,
        expected_dependency_lock_sha256=(
            report.run_manifest.source_identity.dependency_lock_sha256
        ),
    )


def test_data01_metric_and_frozen_threshold_registries_are_bound() -> None:
    corpora = load_data01_corpus_refs_v1()
    metrics = load_metric_registry_v1()
    threshold = load_threshold_registry_v1(metric_registry=metrics)[0]

    assert [item.dataset_id for item in corpora] == [
        "omnidocbench",
        "doclaynet",
        "pubtables1m",
        "cord-v2",
    ]
    assert all(len(item.file_manifest_sha256) == 64 for item in corpora)
    assert threshold.status == "frozen"
    assert threshold.authority_scope == "framework_conformance_only"
    assert threshold.metric_registry_sha256 == metrics.registry_sha256
    assert threshold.case_set_sha256 == benchmark_case_set_sha256_v1(framework_selftest_cases_v1())
    assert (
        threshold.allowed_runtime_profile_sha256 == framework_selftest_runtime_profile_v1().sha256
    )
    assert {item.metric_id for item in metrics.metrics} == {
        "framework.artifact_invalid_count",
        "framework.case_integrity_rate",
        "framework.score",
        "framework.secret_leak_count",
    }


def test_observed_runtime_report_is_file_bound_deterministic_and_release_blocking(
    tmp_path: Path,
) -> None:
    first = _run(tmp_path, run_name="first")
    second = _run(tmp_path, run_name="second")
    first_decision = _decision(first)
    second_decision = _decision(second)

    assert first.to_payload() == second.to_payload()
    assert first.report_sha256 == second.report_sha256
    assert first.threshold_passed is True
    assert first_decision.status == second_decision.status == "pass"
    assert first_decision.release_blocking is True
    assert first.run_manifest.observation_kind == "observed_runtime"
    assert len(first.run_manifest.artifact_bindings) == 4
    assert (
        tuple(item.relative_path for item in first.run_manifest.artifact_bindings)
        == first.run_manifest.artifact_refs
    )
    assert (
        sum(item.size_bytes for item in first.run_manifest.artifact_bindings)
        == first.artifact_size_bytes
    )
    for binding in first.run_manifest.artifact_bindings:
        observed_path = tmp_path / "first" / Path(binding.relative_path)
        assert hashlib.sha256(observed_path.read_bytes()).hexdigest() == binding.sha256

    all_slice = next(item for item in first.slice_results if item.slice_id == "all")
    score = next(item for item in all_slice.metrics if item.metric_id == "framework.score")
    assert score.value == score.macro_value == score.micro_value == 0.925
    ratio = next(
        item for item in all_slice.metrics if item.metric_id == "framework.case_integrity_rate"
    )
    assert ratio.macro_value == ratio.micro_value == 1.0
    assert ratio.numerator_sum == ratio.denominator_sum == 2.0
    validate_quality_report_payload_v1(first.to_payload())

    comparison = build_benchmark_comparison_report_v1(
        baseline=first,
        candidate=second,
    )
    assert comparison.comparable is True
    assert all(delta == 0.0 for _, delta in comparison.metric_deltas)
    written = write_benchmark_authority_artifacts_v1(
        output_dir=tmp_path / "authority",
        report=first,
        decision=first_decision,
        threshold_set=_threshold_set(),
        comparison=comparison,
    )
    assert [path.name for path in written] == [
        "benchmark_run_manifest.json",
        "benchmark_quality_report.json",
        "benchmark_release_decision.json",
        "benchmark_comparison_report.json",
    ]


@pytest.mark.parametrize(
    ("metric_id", "bad_value"),
    [
        ("framework.artifact_invalid_count", 1.0),
        ("framework.case_integrity_rate", 0.0),
        ("framework.score", 0.1),
        ("framework.secret_leak_count", 1.0),
    ],
)
def test_mandatory_slice_and_hard_gate_failures_block_release(
    tmp_path: Path,
    metric_id: str,
    bad_value: float,
) -> None:
    def failing_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        if case.case_id != "case-difficult":
            return observed
        metrics = tuple(
            replace(
                metric,
                value=bad_value,
                numerator=bad_value if metric_id == "framework.case_integrity_rate" else None,
                denominator=(1.0 if metric_id == "framework.case_integrity_rate" else None),
            )
            if metric.metric_id == metric_id
            else metric
            for metric in observed.metrics
        )
        return replace(observed, metrics=metrics)

    report = _run(tmp_path, run_name=metric_id, executor=failing_executor)
    decision = _decision(report)

    assert report.threshold_passed is False
    assert decision.status == "fail"
    assert decision.release_blocking is True
    assert any(metric_id in reason for reason in decision.failure_reasons)


@pytest.mark.parametrize("status", ["failed", "skipped", "timeout", "oom"])
def test_non_processed_status_caps_block_release(
    tmp_path: Path,
    status: CaseStatus,
) -> None:
    def non_processed_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        if case.case_id != "case-difficult":
            return observed
        return replace(
            observed,
            status=status,
            metrics=(),
            failure_reason=f"bounded {status} fixture",
        )

    report = _run(tmp_path, run_name=status, executor=non_processed_executor)
    decision = _decision(report)

    assert report.threshold_passed is False
    assert decision.status == "fail"
    assert any(f"{status} case count 1" in reason for reason in decision.failure_reasons)


def test_case_set_ground_truth_missing_slice_and_duplicate_attacks_fail_closed(
    tmp_path: Path,
) -> None:
    cases = framework_selftest_cases_v1()
    mutated_truth = replace(cases[0], ground_truth_sha256="f" * 64)
    with pytest.raises(BenchmarkAuthorityValidationError, match="case set drifted"):
        _run(tmp_path, run_name="truth", cases=(mutated_truth, cases[1]))
    with pytest.raises(BenchmarkAuthorityValidationError, match="case set drifted"):
        _run(tmp_path, run_name="missing", cases=(cases[0],))
    with pytest.raises(BenchmarkAuthorityValidationError, match="duplicate"):
        _run(tmp_path, run_name="duplicate", cases=(cases[0], cases[0]))
    with pytest.raises(BenchmarkAuthorityValidationError, match="deterministic ID ordering"):
        _run(tmp_path, run_name="order", cases=(cases[1], cases[0]))


def test_metric_omission_profile_spoof_and_stale_thresholds_fail_closed(
    tmp_path: Path,
) -> None:
    def omitted_metric_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        return replace(observed, metrics=observed.metrics[:-1])

    with pytest.raises(BenchmarkAuthorityValidationError, match="every frozen"):
        _run(tmp_path, run_name="omitted", executor=omitted_metric_executor)

    spoofed_profile = replace(
        framework_selftest_runtime_profile_v1(),
        model_revision="spoofed",
    )
    with pytest.raises(BenchmarkAuthorityValidationError, match="profile drifted"):
        _run(tmp_path, run_name="profile", runtime_profile=spoofed_profile)

    frozen_sha = _threshold_set().frozen_before_code_sha
    frozen_source = BenchmarkSourceIdentityV1(
        code_sha=frozen_sha,
        dependency_lock_sha256="2" * 64,
        dirty_worktree_policy="require_clean",
        dirty_worktree_state="clean",
        dirty_worktree_sha256=None,
    )
    report = _run(tmp_path, run_name="same-code", source_identity=frozen_source)
    assert _decision(report).status == "fail"
    assert any("not frozen before" in reason for reason in _decision(report).failure_reasons)

    current_report = _run(tmp_path, run_name="stale-source")
    stale_decision = build_benchmark_release_decision_v1(
        report=current_report,
        threshold_set=_threshold_set(),
        expected_code_sha="3" * 64,
        expected_dependency_lock_sha256="4" * 64,
    )
    assert stale_decision.status == "fail"
    assert any("stale code SHA" in reason for reason in stale_decision.failure_reasons)
    assert any("dependency lock" in reason for reason in stale_decision.failure_reasons)


@pytest.mark.parametrize(
    "unsafe_ref",
    [
        "C:/internal/result.json",
        "cases/case-basic/api_key.json",
        "../escape/result.json",
    ],
)
def test_unsafe_artifact_refs_are_rejected(
    tmp_path: Path,
    unsafe_ref: str,
) -> None:
    def unsafe_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        return replace(observed, output_refs=(unsafe_ref,))

    with pytest.raises(BenchmarkAuthorityValidationError, match="unsafe"):
        _run(
            tmp_path,
            run_name=hashlib.sha256(unsafe_ref.encode()).hexdigest(),
            executor=unsafe_executor,
        )


def test_unregistered_duplicate_and_stale_artifacts_are_rejected(tmp_path: Path) -> None:
    def extra_file_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        (case_output_dir / "unregistered.json").write_text("{}", encoding="utf-8")
        return observed

    with pytest.raises(BenchmarkAuthorityValidationError, match="unregistered"):
        _run(tmp_path, run_name="extra", executor=extra_file_executor)

    def duplicate_ref_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        return replace(observed, evidence_refs=observed.output_refs)

    with pytest.raises(BenchmarkAuthorityValidationError, match="unique artifact refs"):
        _run(tmp_path, run_name="duplicate-ref", executor=duplicate_ref_executor)

    stale = tmp_path / "stale"
    stale.mkdir()
    (stale / "old.json").write_text("{}", encoding="utf-8")
    with pytest.raises(BenchmarkAuthorityValidationError, match="empty"):
        _run(tmp_path, run_name="stale")


def test_report_tamper_and_imported_report_cannot_gain_runtime_authority(
    tmp_path: Path,
) -> None:
    report = _run(tmp_path, run_name="report")
    payload = report.to_payload()
    payload["processed_count"] = 0
    with pytest.raises(BenchmarkAuthorityValidationError, match="content seal"):
        validate_quality_report_payload_v1(payload)

    imported_manifest = report.run_manifest.to_payload()
    imported_manifest["observation_kind"] = "imported"
    imported_manifest["run_manifest_sha256"] = _canonical_sha256(
        {key: value for key, value in imported_manifest.items() if key != "run_manifest_sha256"}
    )
    imported_payload = report.to_payload()
    imported_payload["run_manifest"] = imported_manifest
    imported_payload["report_sha256"] = _canonical_sha256(
        {key: value for key, value in imported_payload.items() if key != "report_sha256"}
    )
    with pytest.raises(BenchmarkAuthorityValidationError, match="cannot claim"):
        validate_quality_report_payload_v1(imported_payload)

    imported_report = replace(
        report,
        run_manifest=replace(report.run_manifest, observation_kind="imported"),
        runtime_authority_token=None,
    )
    assert _decision(imported_report).status == "fail"


def test_threshold_downgrade_and_unknown_report_fields_are_rejected(
    tmp_path: Path,
) -> None:
    registry_path = (
        P6_G04A_REPOSITORY_ROOT
        / "benchmarks"
        / "registry"
        / "kernel_p_phase6_threshold_registry.json"
    )
    parsed = cast("dict[str, object]", json.loads(registry_path.read_text(encoding="utf-8")))
    threshold_sets = cast("list[object]", parsed["threshold_sets"])
    threshold = cast("dict[str, object]", threshold_sets[0])
    rules = cast("list[object]", threshold["rules"])
    score_rule = cast("dict[str, object]", rules[2])
    score_rule["value"] = 0.1
    downgraded = tmp_path / "thresholds.json"
    downgraded.write_text(
        json.dumps(parsed, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    metrics = load_metric_registry_v1()
    with pytest.raises(BenchmarkAuthorityValidationError, match="semantic SHA256"):
        load_threshold_registry_v1(path=downgraded, metric_registry=metrics)

    report = _run(tmp_path, run_name="unknown")
    report_payload = report.to_payload()
    report_payload["unexpected"] = True
    with pytest.raises(BenchmarkAuthorityValidationError, match="keys are invalid"):
        validate_quality_report_payload_v1(report_payload)


def test_cli_check_is_offline_and_reports_framework_only_authority() -> None:
    completed = subprocess.run(
        (
            sys.executable,
            str(P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority.py"),
            "--check",
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    payload = cast("dict[str, object]", json.loads(completed.stdout))

    assert payload["corpus_count"] == 4
    assert payload["threshold_set_count"] == 1
    assert payload["authority_scope"] == ["framework_conformance_only"]
    assert "provider_quality_not_claimed" in cast("list[object]", payload["nonclaims"])
