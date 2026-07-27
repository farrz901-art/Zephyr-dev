from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import time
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
    BenchmarkCorpusRefV1,
    BenchmarkMetricRegistryV1,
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
    corpus_refs: tuple[BenchmarkCorpusRefV1, ...] | None = None,
    metric_registry: BenchmarkMetricRegistryV1 | None = None,
    threshold_set: BenchmarkThresholdSetV1 | None = None,
) -> BenchmarkQualityReportV1:
    metrics = metric_registry or load_metric_registry_v1()
    selected_threshold = threshold_set or load_threshold_registry_v1(metric_registry=metrics)[0]
    return run_observed_benchmark_v1(
        benchmark_id="p6-g04a-framework-selftest",
        run_id="deterministic-selftest",
        source_identity=source_identity or build_framework_selftest_source_identity_v1(),
        corpus_refs=corpus_refs or (framework_selftest_corpus_v1(),),
        cases=cases or framework_selftest_cases_v1(),
        runtime_profile=runtime_profile or framework_selftest_runtime_profile_v1(),
        metric_registry=metrics,
        threshold_set=selected_threshold,
        executor=executor,
        artifact_root=tmp_path / run_name,
    )


def _decision(report: BenchmarkQualityReportV1):
    metrics = load_metric_registry_v1()
    return build_benchmark_release_decision_v1(
        report=report,
        metric_registry=metrics,
        threshold_set=load_threshold_registry_v1(metric_registry=metrics)[0],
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

    assert first.run_manifest.artifact_bindings == second.run_manifest.artifact_bindings
    assert first.slice_results == second.slice_results
    assert first.threshold_evaluations == second.threshold_evaluations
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
    metrics = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metrics)[0]
    validate_quality_report_payload_v1(
        first.to_payload(),
        metric_registry=metrics,
        threshold_set=threshold_set,
    )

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
        metric_registry=metrics,
        threshold_set=threshold_set,
        comparison=comparison,
        comparison_baseline=first,
        comparison_candidate=second,
    )
    assert [path.name for path in written] == [
        "benchmark_run_manifest.json",
        "benchmark_quality_report.json",
        "benchmark_release_decision.json",
        "benchmark_comparison_report.json",
    ]


def test_writer_rejects_resealed_forged_release_decision(tmp_path: Path) -> None:
    report = _run(tmp_path, run_name="forged-decision")
    decision = _decision(report)
    forged_seed = replace(
        decision,
        status="fail",
        failure_reasons=("attacker supplied decision",),
        decision_sha256="0" * 64,
    )
    forged = replace(
        forged_seed,
        decision_sha256=_canonical_sha256(forged_seed.payload_without_hash()),
    )
    metrics = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metrics)[0]

    with pytest.raises(BenchmarkAuthorityValidationError, match="runner-derived"):
        write_benchmark_authority_artifacts_v1(
            output_dir=tmp_path / "forged-authority",
            report=report,
            decision=forged,
            metric_registry=metrics,
            threshold_set=threshold_set,
        )


def test_equal_imported_report_clone_lacks_runner_object_authority(tmp_path: Path) -> None:
    report = _run(tmp_path, run_name="imported-clone")
    imported_clone = replace(report)

    assert imported_clone == report
    decision = _decision(imported_clone)
    assert decision.status == "fail"
    assert any(
        "runner-owned observed-runtime object authority" in reason
        for reason in decision.failure_reasons
    )


def test_replaced_metric_registry_cannot_reuse_loader_hash_authority(
    tmp_path: Path,
) -> None:
    metrics = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metrics)[0]
    forged_metrics = replace(
        metrics,
        metrics=tuple(
            replace(metric, maximum_value=100.0)
            if metric.metric_id == "framework.score"
            else metric
            for metric in metrics.metrics
        ),
    )

    def out_of_range_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        return replace(
            observed,
            metrics=tuple(
                replace(metric, value=10.0) if metric.metric_id == "framework.score" else metric
                for metric in observed.metrics
            ),
        )

    with pytest.raises(BenchmarkAuthorityValidationError, match="loader-owned"):
        _run(
            tmp_path,
            run_name="forged-metric-registry",
            executor=out_of_range_executor,
            metric_registry=forged_metrics,
            threshold_set=threshold_set,
        )


def test_corpus_identity_must_match_canonical_authority(tmp_path: Path) -> None:
    drifted_corpus = replace(
        framework_selftest_corpus_v1(),
        revision_or_release="9.9.9",
        file_manifest_sha256="f" * 64,
    )

    with pytest.raises(BenchmarkAuthorityValidationError, match="canonical corpus"):
        _run(
            tmp_path,
            run_name="drifted-corpus",
            corpus_refs=(drifted_corpus,),
        )


def test_caller_self_attested_stale_code_sha_is_rejected(tmp_path: Path) -> None:
    stale_code_sha = subprocess.run(
        ("git", "rev-parse", "HEAD^"),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    stale_source = replace(
        build_framework_selftest_source_identity_v1(),
        code_sha=stale_code_sha,
    )
    report = _run(
        tmp_path,
        run_name="self-attested-stale-source",
        source_identity=stale_source,
    )

    decision = _decision(report)
    assert decision.status == "fail"
    assert any("current repository state" in reason for reason in decision.failure_reasons)


def test_post_report_artifact_mutation_blocks_decision_and_writer(tmp_path: Path) -> None:
    report = _run(tmp_path, run_name="post-report-mutation")
    passing_decision = _decision(report)
    assert passing_decision.status == "pass"
    artifact_root = report.observed_artifact_root
    assert artifact_root is not None
    (artifact_root / "cases" / "case-basic" / "result.json").write_text(
        '{"mutated_after_report":true}\n',
        encoding="utf-8",
    )

    failed_decision = _decision(report)
    assert failed_decision.status == "fail"
    assert any("changed after report" in reason for reason in failed_decision.failure_reasons)
    metrics = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metrics)[0]
    with pytest.raises(BenchmarkAuthorityValidationError, match="changed after report"):
        write_benchmark_authority_artifacts_v1(
            output_dir=tmp_path / "post-mutation-authority",
            report=report,
            decision=passing_decision,
            metric_registry=metrics,
            threshold_set=threshold_set,
        )


def test_writer_recomputes_comparison_from_both_authoritative_reports(
    tmp_path: Path,
) -> None:
    baseline = _run(tmp_path, run_name="comparison-baseline")
    candidate = _run(tmp_path, run_name="comparison-candidate")
    decision = _decision(baseline)
    comparison = build_benchmark_comparison_report_v1(
        baseline=baseline,
        candidate=candidate,
    )
    forged_seed = replace(
        comparison,
        metric_deltas=(("framework.score", 999.0),),
        comparison_sha256="0" * 64,
    )
    forged = replace(
        forged_seed,
        comparison_sha256=_canonical_sha256(forged_seed.payload_without_hash()),
    )
    metrics = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metrics)[0]

    with pytest.raises(BenchmarkAuthorityValidationError, match="not derived"):
        write_benchmark_authority_artifacts_v1(
            output_dir=tmp_path / "forged-comparison-authority",
            report=baseline,
            decision=decision,
            metric_registry=metrics,
            threshold_set=threshold_set,
            comparison=forged,
            comparison_baseline=baseline,
            comparison_candidate=candidate,
        )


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

    stale_source = replace(
        build_framework_selftest_source_identity_v1(),
        dependency_lock_sha256="4" * 64,
    )
    current_report = _run(
        tmp_path,
        run_name="stale-source",
        source_identity=stale_source,
    )
    stale_decision = _decision(current_report)
    assert stale_decision.status == "fail"
    assert any("current repository state" in reason for reason in stale_decision.failure_reasons)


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
    metrics = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metrics)[0]
    with pytest.raises(BenchmarkAuthorityValidationError, match="content seal"):
        validate_quality_report_payload_v1(
            payload,
            metric_registry=metrics,
            threshold_set=threshold_set,
        )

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
        validate_quality_report_payload_v1(
            imported_payload,
            metric_registry=metrics,
            threshold_set=threshold_set,
        )

    imported_report = replace(
        report,
        run_manifest=replace(report.run_manifest, observation_kind="imported"),
        observed_artifact_root=report.observed_artifact_root,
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
        metrics = load_metric_registry_v1()
        validate_quality_report_payload_v1(
            report_payload,
            metric_registry=metrics,
            threshold_set=load_threshold_registry_v1(metric_registry=metrics)[0],
        )


def test_resealed_threshold_downgrade_lacks_historical_freeze_authority(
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
    threshold_payload = cast("dict[str, object]", threshold_sets[0])
    rules = cast("list[object]", threshold_payload["rules"])
    score_rule = cast("dict[str, object]", rules[2])
    score_rule["value"] = 0.1
    threshold_payload["threshold_set_sha256"] = _canonical_sha256(
        {key: value for key, value in threshold_payload.items() if key != "threshold_set_sha256"}
    )
    downgraded_path = tmp_path / "resealed-thresholds.json"
    downgraded_path.write_text(
        json.dumps(parsed, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    metrics = load_metric_registry_v1()
    downgraded = load_threshold_registry_v1(
        path=downgraded_path,
        metric_registry=metrics,
    )[0]

    def low_score_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        return replace(
            observed,
            metrics=tuple(
                replace(metric, value=0.1) if metric.metric_id == "framework.score" else metric
                for metric in observed.metrics
            ),
        )

    report = _run(
        tmp_path,
        run_name="resealed-downgrade",
        executor=low_score_executor,
        threshold_set=downgraded,
    )
    decision = build_benchmark_release_decision_v1(
        report=report,
        metric_registry=metrics,
        threshold_set=downgraded,
    )

    assert report.threshold_passed is True
    assert decision.status == "fail"
    assert any("historically frozen definition" in reason for reason in decision.failure_reasons)


def test_resealed_case_metric_cannot_retain_runner_authority(tmp_path: Path) -> None:
    report = _run(tmp_path, run_name="resealed-case")
    first = report.case_results[0]
    tampered_cases = (
        replace(
            first,
            metrics=tuple(
                replace(metric, value=0.0) if metric.metric_id == "framework.score" else metric
                for metric in first.metrics
            ),
        ),
        *report.case_results[1:],
    )
    seed = replace(report, case_results=tampered_cases, report_sha256="0" * 64)
    tampered = replace(
        seed,
        report_sha256=_canonical_sha256(seed.payload_without_hash()),
    )
    decision = _decision(tampered)

    assert decision.status == "fail"
    assert any(
        "runner-owned observed-runtime object" in reason for reason in decision.failure_reasons
    )
    assert any("slice aggregates" in reason for reason in decision.failure_reasons)


def test_later_case_cannot_mutate_an_already_bound_artifact(tmp_path: Path) -> None:
    def mutating_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        if case.case_id == "case-difficult":
            prior = case_output_dir.parent / "case-basic" / "result.json"
            prior.write_text('{"tampered":true}\n', encoding="utf-8")
        return framework_selftest_executor_v1(case, case_output_dir)

    with pytest.raises(BenchmarkAuthorityValidationError, match="changed after"):
        _run(tmp_path, run_name="artifact-mutation", executor=mutating_executor)


def test_runner_owns_latency_and_python_peak_memory_observations(tmp_path: Path) -> None:
    def delayed_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        time.sleep(0.01)
        return framework_selftest_executor_v1(case, case_output_dir)

    report = _run(tmp_path, run_name="runner-runtime", executor=delayed_executor)

    assert report.total_latency_ms >= 20.0
    assert all(result.latency_ms >= 10.0 for result in report.case_results)
    assert report.peak_memory_mb > 0.0
    assert _decision(report).status == "pass"


def test_resealed_malformed_nested_payload_is_rejected(tmp_path: Path) -> None:
    report = _run(tmp_path, run_name="nested-payload")
    payload = report.to_payload()
    payload["case_results"] = [{"attacker_controlled": True}]
    payload["slice_results"] = "not-a-list"
    payload["processed_count"] = 999
    payload["report_sha256"] = _canonical_sha256(
        {key: value for key, value in payload.items() if key != "report_sha256"}
    )
    metrics = load_metric_registry_v1()

    with pytest.raises(BenchmarkAuthorityValidationError):
        validate_quality_report_payload_v1(
            payload,
            metric_registry=metrics,
            threshold_set=load_threshold_registry_v1(metric_registry=metrics)[0],
        )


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
