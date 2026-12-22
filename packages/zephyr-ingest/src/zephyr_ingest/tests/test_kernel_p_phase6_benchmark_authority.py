from __future__ import annotations

import hashlib
import importlib.util
import inspect
import json
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from types import FunctionType, ModuleType
from typing import Protocol, cast

import pytest

import zephyr_ingest.testing.kernel_p_phase6_benchmark_authority as authority_module
from zephyr_ingest.testing.kernel_p_phase6_benchmark_authority import (
    P6_G04A_CANDIDATE_PASS_EXIT_CODE,
    P6_G04A_CANDIDATE_RESULT_SCHEMA,
    P6_G04A_CLI_INVOCATION_MODE,
    P6_G04A_FRAMEWORK_EXECUTOR_ID,
    P6_G04A_LOCAL_AUTHORITY_STATUS,
    P6_G04A_PYTHON_API_AUTHORITY_STATUS,
    P6_G04A_REPOSITORY_ROOT,
    BenchmarkAuthorityBundleResultV1,
    BenchmarkAuthorityValidationError,
    BenchmarkCaseObservationV1,
    BenchmarkCaseRefV1,
    BenchmarkComparisonAuthorityBundleResultV1,
    BenchmarkCorpusRefV1,
    BenchmarkMetricObservationV1,
    BenchmarkMetricRegistryV1,
    BenchmarkQualityReportV1,
    BenchmarkRuntimeProfileV1,
    BenchmarkSourceIdentityV1,
    BenchmarkThresholdSetV1,
    CaseStatus,
    benchmark_case_set_sha256_v1,
    build_benchmark_comparison_release_decision_v1,
    build_benchmark_comparison_report_v1,
    build_benchmark_release_decision_v1,
    build_framework_selftest_source_identity_v1,
    build_repository_source_identity_v1,
    framework_selftest_cases_v1,
    framework_selftest_corpus_v1,
    framework_selftest_executor_v1,
    framework_selftest_runtime_profile_v1,
    load_data01_corpus_refs_v1,
    load_metric_registry_v1,
    load_threshold_registry_v1,
    run_and_write_benchmark_authority_v1,
    run_and_write_benchmark_comparison_authority_v1,
    run_observed_benchmark_v1,
    validate_benchmark_candidate_cli_v1,
    validate_quality_report_payload_v1,
    verify_benchmark_authority_bundle_v1,
    verify_benchmark_comparison_authority_bundle_v1,
)

CaseExecutor = Callable[[BenchmarkCaseRefV1, Path], BenchmarkCaseObservationV1]


class _CandidateResultValidator(Protocol):
    def __call__(
        self,
        *,
        raw: bytes,
        expected_operation: str,
        expected_head: str,
        candidate_exit_code: int,
    ) -> dict[str, object]: ...


def _canonical_sha256(payload: object) -> str:
    encoded = (json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True) + "\n").encode()
    return hashlib.sha256(encoded).hexdigest()


def _load_supervisor_module() -> ModuleType:
    path = P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority_supervisor.py"
    spec = importlib.util.spec_from_file_location("p6_g04a_supervisor_for_test", path)
    if spec is None or spec.loader is None:
        raise AssertionError("cannot load benchmark authority supervisor")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _candidate_payload(*, code_sha: str) -> dict[str, object]:
    sha = "a" * 64
    return {
        "artifact_binding_count": 2,
        "authority_artifacts": ["authority/benchmark_authority_bundle.json"],
        "authority_scope": ["framework_conformance_only"],
        "bundle_sha256": sha,
        "code_sha": code_sha,
        "comparison_comparable": None,
        "corpus_count": 1,
        "corpus_ids": ["framework-fixture"],
        "dirty_worktree_state": "clean",
        "evaluation_status": "pass",
        "invocation_mode": P6_G04A_CLI_INVOCATION_MODE,
        "metric_count": 4,
        "metric_registry_sha256": sha,
        "nonclaims": [
            "provider_quality_not_claimed",
            "parser_quality_not_claimed",
            "production_readiness_not_claimed",
            "phase6_complete_not_claimed",
        ],
        "observation_kind": "observed_runtime",
        "operation": "run_single",
        "python_api_authority_status": P6_G04A_PYTHON_API_AUTHORITY_STATUS,
        "release_authority_status": P6_G04A_LOCAL_AUTHORITY_STATUS,
        "release_decision": "pass",
        "report_sha256": sha,
        "schema_version": P6_G04A_CANDIDATE_RESULT_SCHEMA,
        "threshold_passed": True,
        "threshold_set_count": 1,
        "threshold_set_sha256": [sha],
    }


def _comparison_candidate_payload(*, code_sha: str) -> dict[str, object]:
    payload = _candidate_payload(code_sha=code_sha)
    for key in (
        "artifact_binding_count",
        "authority_artifacts",
        "bundle_sha256",
        "dirty_worktree_state",
        "observation_kind",
        "report_sha256",
        "threshold_passed",
    ):
        del payload[key]
    payload.update(
        {
            "baseline_bundle_sha256": "a" * 64,
            "candidate_bundle_sha256": "b" * 64,
            "comparison_authority_bundle_sha256": "c" * 64,
            "comparison_comparable": True,
            "comparison_regression_metric_refs": [],
            "comparison_sha256": "d" * 64,
            "operation": "run_comparison",
        }
    )
    return payload


def _rewrite_bundle_binding(output_root: Path, *, filename: str) -> None:
    authority_root = output_root / "authority"
    target = authority_root / filename
    bundle_path = authority_root / "benchmark_authority_bundle.json"
    bundle = cast(
        "dict[str, object]",
        json.loads(bundle_path.read_text(encoding="utf-8")),
    )
    bindings = cast("list[object]", bundle["authority_files"])
    for raw_binding in bindings:
        binding = cast("dict[str, object]", raw_binding)
        if binding["relative_path"] == filename:
            raw = target.read_bytes()
            binding["sha256"] = hashlib.sha256(raw).hexdigest()
            binding["size_bytes"] = len(raw)
            break
    else:
        raise AssertionError(f"missing authority binding: {filename}")
    bundle["bundle_sha256"] = _canonical_sha256(
        {key: value for key, value in bundle.items() if key != "bundle_sha256"}
    )
    bundle_path.write_text(
        json.dumps(bundle, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _rewrite_comparison_bundle_binding(
    output_root: Path,
    *,
    filename: str = "benchmark_comparison_report.json",
) -> None:
    comparison_root = output_root / "comparison"
    target = comparison_root / filename
    bundle_path = comparison_root / "benchmark_comparison_authority_bundle.json"
    bundle = cast(
        "dict[str, object]",
        json.loads(bundle_path.read_text(encoding="utf-8")),
    )
    payload = cast(
        "dict[str, object]",
        json.loads(target.read_text(encoding="utf-8")),
    )
    if filename == "benchmark_comparison_report.json":
        binding_key = "comparison_file"
        semantic_key = "comparison_sha256"
    elif filename == "benchmark_comparison_release_decision.json":
        binding_key = "comparison_decision_file"
        semantic_key = "comparison_decision_sha256"
    else:
        raise AssertionError(f"unexpected comparison authority file: {filename}")
    binding = cast("dict[str, object]", bundle[binding_key])
    raw = target.read_bytes()
    binding["sha256"] = hashlib.sha256(raw).hexdigest()
    binding["size_bytes"] = len(raw)
    bundle[semantic_key] = payload[
        "comparison_sha256" if filename.endswith("_report.json") else "decision_sha256"
    ]
    bundle["bundle_sha256"] = _canonical_sha256(
        {key: value for key, value in bundle.items() if key != "bundle_sha256"}
    )
    bundle_path.write_text(
        json.dumps(bundle, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _authority_run(
    tmp_path: Path,
    *,
    run_name: str,
) -> BenchmarkAuthorityBundleResultV1:
    return run_and_write_benchmark_authority_v1(
        output_root=tmp_path / run_name,
        benchmark_id="p6-g04a-framework-selftest",
        run_id="deterministic-selftest",
        corpus_refs=(framework_selftest_corpus_v1(),),
        cases=framework_selftest_cases_v1(),
        runtime_profile=framework_selftest_runtime_profile_v1(),
        executor_id=P6_G04A_FRAMEWORK_EXECUTOR_ID,
    )


def _comparison_authority_run(
    tmp_path: Path,
    *,
    run_name: str,
) -> BenchmarkComparisonAuthorityBundleResultV1:
    return run_and_write_benchmark_comparison_authority_v1(
        output_root=tmp_path / run_name,
        benchmark_id="p6-g04a-framework-selftest",
        baseline_run_id="deterministic-baseline",
        candidate_run_id="deterministic-candidate",
        corpus_refs=(framework_selftest_corpus_v1(),),
        cases=framework_selftest_cases_v1(),
        baseline_runtime_profile=framework_selftest_runtime_profile_v1(),
        candidate_runtime_profile=framework_selftest_runtime_profile_v1(),
        baseline_executor_id=P6_G04A_FRAMEWORK_EXECUTOR_ID,
        candidate_executor_id=P6_G04A_FRAMEWORK_EXECUTOR_ID,
    )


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
    assert all(delta == 0.0 for _, _, delta in comparison.metric_deltas)
    bundle_result = _authority_run(tmp_path, run_name="authority-bundle")
    assert [path.name for path in bundle_result.written_paths] == [
        "benchmark_authority_bundle.json",
        "benchmark_quality_report.json",
        "benchmark_release_decision.json",
        "benchmark_run_manifest.json",
    ]
    assert bundle_result.decision.status == "pass"
    assert bundle_result.comparison is None


def test_bundle_verifier_rejects_fully_resealed_forged_release_decision(
    tmp_path: Path,
) -> None:
    output_root = tmp_path / "forged-decision"
    _authority_run(tmp_path, run_name="forged-decision")
    decision_path = output_root / "authority" / "benchmark_release_decision.json"
    decision = cast(
        "dict[str, object]",
        json.loads(decision_path.read_text(encoding="utf-8")),
    )
    decision["status"] = "fail"
    decision["failure_reasons"] = ["attacker supplied decision"]
    decision["decision_sha256"] = _canonical_sha256(
        {key: value for key, value in decision.items() if key != "decision_sha256"}
    )
    decision_path.write_text(
        json.dumps(decision, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    _rewrite_bundle_binding(
        output_root,
        filename="benchmark_release_decision.json",
    )

    with pytest.raises(BenchmarkAuthorityValidationError, match="current-source derived"):
        verify_benchmark_authority_bundle_v1(output_root=output_root)


def test_bundle_verifier_reexecutes_registered_executor_after_metric_reseal(
    tmp_path: Path,
) -> None:
    output_root = tmp_path / "forged-metrics"
    result = _authority_run(tmp_path, run_name="forged-metrics")
    metric_registry = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metric_registry)[0]
    forged_case_results = tuple(
        replace(
            case_result,
            metrics=tuple(
                replace(metric, value=1.0)
                if case_result.case_ref.case_id == "case-basic"
                and metric.metric_id == "framework.score"
                else metric
                for metric in case_result.metrics
            ),
        )
        for case_result in result.report.case_results
    )
    forged_score_by_slice = {
        "all": 0.95,
        "difficult": 0.9,
        "easy": 1.0,
        "integrity": 0.95,
    }
    forged_slices = tuple(
        replace(
            slice_result,
            metrics=tuple(
                replace(
                    metric,
                    value=forged_score_by_slice[slice_result.slice_id],
                    macro_value=forged_score_by_slice[slice_result.slice_id],
                    micro_value=forged_score_by_slice[slice_result.slice_id],
                )
                if metric.metric_id == "framework.score"
                else metric
                for metric in slice_result.metrics
            ),
        )
        for slice_result in result.report.slice_results
    )
    forged_evaluations = tuple(
        replace(
            evaluation,
            observed_value=forged_score_by_slice[evaluation.slice_id],
        )
        if evaluation.metric_id == "framework.score"
        else evaluation
        for evaluation in result.report.threshold_evaluations
    )
    report_seed = replace(
        result.report,
        case_results=forged_case_results,
        slice_results=forged_slices,
        threshold_evaluations=forged_evaluations,
        report_sha256="0" * 64,
    )
    forged_report = replace(
        report_seed,
        report_sha256=_canonical_sha256(report_seed.payload_without_hash()),
    )
    forged_decision = build_benchmark_release_decision_v1(
        report=forged_report,
        metric_registry=metric_registry,
        threshold_set=threshold_set,
    )
    authority_root = output_root / "authority"
    report_path = authority_root / "benchmark_quality_report.json"
    decision_path = authority_root / "benchmark_release_decision.json"
    report_path.write_text(
        json.dumps(
            forged_report.to_payload(),
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    decision_path.write_text(
        json.dumps(
            forged_decision.to_payload(),
            ensure_ascii=True,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    bundle_path = authority_root / "benchmark_authority_bundle.json"
    bundle = cast(
        "dict[str, object]",
        json.loads(bundle_path.read_text(encoding="utf-8")),
    )
    bundle["report_sha256"] = forged_report.report_sha256
    bundle["decision_sha256"] = forged_decision.decision_sha256
    bindings = cast("list[object]", bundle["authority_files"])
    for raw_binding in bindings:
        binding = cast("dict[str, object]", raw_binding)
        target = authority_root / cast("str", binding["relative_path"])
        raw = target.read_bytes()
        binding["sha256"] = hashlib.sha256(raw).hexdigest()
        binding["size_bytes"] = len(raw)
    bundle["bundle_sha256"] = _canonical_sha256(
        {key: value for key, value in bundle.items() if key != "bundle_sha256"}
    )
    bundle_path.write_text(
        json.dumps(bundle, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(BenchmarkAuthorityValidationError, match="re-execution"):
        verify_benchmark_authority_bundle_v1(output_root=output_root)


def test_authoritative_entrypoint_has_no_injectable_report_or_registry_state() -> None:
    parameters = inspect.signature(run_and_write_benchmark_authority_v1).parameters
    comparison_parameters = inspect.signature(
        run_and_write_benchmark_comparison_authority_v1
    ).parameters

    assert "report" not in parameters
    assert "decision" not in parameters
    assert "metric_registry" not in parameters
    assert "executor" not in parameters
    assert "executor_id" in parameters
    assert "runtime_profile" not in comparison_parameters
    assert "executor_id" not in comparison_parameters
    assert "threshold_set_id" not in comparison_parameters
    assert {
        "baseline_runtime_profile",
        "candidate_runtime_profile",
        "baseline_executor_id",
        "candidate_executor_id",
        "baseline_threshold_set_id",
        "candidate_threshold_set_id",
    } <= comparison_parameters.keys()
    assert not hasattr(authority_module, "_LOADED_METRIC_REGISTRIES")
    assert not hasattr(authority_module, "_RUNNER_OBSERVED_REPORTS")


def test_registered_executor_rejects_forged_module_global_with_copied_metadata(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_name = inspect.getsourcefile(framework_selftest_executor_v1)
    assert source_name is not None

    def forged_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        raise AssertionError((case.case_id, case_output_dir))

    forged_code = forged_executor.__code__.replace(
        co_filename=str(Path(source_name).resolve()),
        co_firstlineno=framework_selftest_executor_v1.__code__.co_firstlineno,
        co_name=framework_selftest_executor_v1.__name__,
        co_qualname=framework_selftest_executor_v1.__qualname__,
    )
    forged = FunctionType(
        forged_code,
        authority_module.__dict__,
        framework_selftest_executor_v1.__name__,
    )
    forged.__module__ = authority_module.__name__
    forged.__qualname__ = framework_selftest_executor_v1.__qualname__
    monkeypatch.setattr(
        authority_module,
        "framework_selftest_executor_v1",
        forged,
    )

    with pytest.raises(BenchmarkAuthorityValidationError, match="code differs"):
        _authority_run(tmp_path, run_name="forged-module-global")


def test_release_authority_isolates_registered_executor_dependency_bindings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_metric = authority_module.BenchmarkMetricObservationV1
    forged_launcher_calls = 0

    def forged_launcher_ack(*args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        nonlocal forged_launcher_calls
        forged_launcher_calls += 1
        return subprocess.CompletedProcess(
            args="isolated-authority-worker",
            returncode=0,
            stdout=b'{"status":"ok"}\n',
            stderr=b"",
        )

    def drifted_metric(
        *,
        metric_id: str,
        value: float,
        numerator: float | None = None,
        denominator: float | None = None,
    ) -> BenchmarkMetricObservationV1:
        return original_metric(
            metric_id=metric_id,
            value=1.0 if metric_id == "framework.score" else value,
            numerator=numerator,
            denominator=denominator,
        )

    monkeypatch.setattr(
        authority_module,
        "BenchmarkMetricObservationV1",
        drifted_metric,
    )
    monkeypatch.setattr(authority_module.subprocess, "run", forged_launcher_ack)

    with pytest.raises(BenchmarkAuthorityValidationError, match="content seal|re-execution"):
        _authority_run(tmp_path, run_name="isolated-dependency-binding")
    assert forged_launcher_calls == 0


def test_release_authority_rejects_same_code_with_an_alternate_global_namespace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = authority_module.framework_selftest_executor_v1
    original_metric = authority_module.BenchmarkMetricObservationV1

    def drifted_metric(
        *,
        metric_id: str,
        value: float,
        numerator: float | None = None,
        denominator: float | None = None,
    ) -> BenchmarkMetricObservationV1:
        return original_metric(
            metric_id=metric_id,
            value=1.0 if metric_id == "framework.score" else value,
            numerator=numerator,
            denominator=denominator,
        )

    alternate_globals = dict(original.__globals__)
    alternate_globals["BenchmarkMetricObservationV1"] = drifted_metric
    alternate = FunctionType(original.__code__, alternate_globals, original.__name__)
    alternate.__module__ = original.__module__
    alternate.__qualname__ = original.__qualname__
    monkeypatch.setattr(
        authority_module,
        "framework_selftest_executor_v1",
        alternate,
    )

    with pytest.raises(BenchmarkAuthorityValidationError, match="re-execution"):
        _authority_run(tmp_path, run_name="isolated-alternate-namespace")


def test_python_api_retains_defense_in_depth_bound_launcher_and_verifier(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rebound_calls: list[str] = []

    def rebound_launcher(
        _payload: object,
        *,
        cases: object = None,
    ) -> None:
        rebound_calls.append(f"launcher:{cases is not None}")

    def rebound_verifier(**_kwargs: object) -> BenchmarkAuthorityBundleResultV1:
        rebound_calls.append("verifier")
        raise AssertionError("rebound in-process verifier must not establish authority")

    monkeypatch.setattr(
        authority_module,
        "_invoke_isolated_authority_worker_v1",
        rebound_launcher,
    )
    monkeypatch.setattr(
        authority_module,
        "_verify_benchmark_authority_bundle_in_process_v1",
        rebound_verifier,
    )

    result = _authority_run(tmp_path, run_name="bound-public-operation")

    assert result.decision.status == "pass"
    assert rebound_calls == []


def test_python_api_is_explicitly_not_release_authoritative() -> None:
    assert P6_G04A_PYTHON_API_AUTHORITY_STATUS == "not_release_authoritative"
    for operation in (
        run_and_write_benchmark_authority_v1,
        verify_benchmark_authority_bundle_v1,
        run_and_write_benchmark_comparison_authority_v1,
        verify_benchmark_comparison_authority_bundle_v1,
    ):
        documentation = inspect.getdoc(operation)
        assert documentation is not None
        assert "diagnostic Python helper" in documentation
        assert "external supervisor attestation" in documentation


def test_benchmark_candidate_cli_rejects_non_isolated_process() -> None:
    tool = P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority.py"

    with pytest.raises(BenchmarkAuthorityValidationError, match="Python isolated mode"):
        validate_benchmark_candidate_cli_v1(
            source_path=tool,
            isolated_process=False,
        )


def test_isolated_cli_candidate_excludes_parent_global_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected_head = subprocess.run(
        ("git", "rev-parse", "HEAD"),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    original_popen = subprocess.Popen
    stdout_pipe = subprocess.PIPE
    stderr_pipe = subprocess.PIPE
    parent_launcher_calls = 0

    def parent_launcher(*_args: object, **_kwargs: object) -> object:
        nonlocal parent_launcher_calls
        parent_launcher_calls += 1
        raise AssertionError("parent process launcher must not establish release authority")

    monkeypatch.setattr(authority_module.subprocess, "Popen", parent_launcher)
    tool = P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority.py"
    output_root = tmp_path / "fresh-process-authority"
    process = original_popen(
        (
            sys.executable,
            "-I",
            str(tool),
            "--selftest-output",
            str(output_root),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        stdout=stdout_pipe,
        stderr=stderr_pipe,
        text=True,
    )
    stdout, stderr = process.communicate(timeout=180)

    assert process.returncode == P6_G04A_CANDIDATE_PASS_EXIT_CODE, stderr
    payload = cast("dict[str, object]", json.loads(stdout))
    assert payload["schema_version"] == P6_G04A_CANDIDATE_RESULT_SCHEMA
    assert payload["code_sha"] == expected_head
    assert payload["invocation_mode"] == P6_G04A_CLI_INVOCATION_MODE
    assert payload["python_api_authority_status"] == P6_G04A_PYTHON_API_AUTHORITY_STATUS
    assert payload["release_authority_status"] == P6_G04A_LOCAL_AUTHORITY_STATUS
    assert payload["operation"] == "run_single"
    assert payload["evaluation_status"] == "pass"
    assert payload["release_decision"] == "pass"
    assert "authority_entrypoint" not in payload
    assert parent_launcher_calls == 0


def test_imported_cli_result_requires_external_supervisor_attestation() -> None:
    tool = P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority.py"
    code = (
        "from importlib.util import module_from_spec, spec_from_file_location;"
        "from pathlib import Path;"
        f"p=Path({str(tool)!r});"
        "s=spec_from_file_location('imported_candidate_cli',p);"
        "assert s is not None and s.loader is not None;"
        "m=module_from_spec(s);"
        "s.loader.exec_module(m);"
        "raise SystemExit(m.main(['--check','--json']))"
    )
    completed = subprocess.run(
        (sys.executable, "-I", "-c", code),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    payload = cast("dict[str, object]", json.loads(completed.stdout))

    assert payload["invocation_mode"] == P6_G04A_CLI_INVOCATION_MODE
    assert payload["release_authority_status"] == P6_G04A_LOCAL_AUTHORITY_STATUS
    assert payload["operation"] == "registry_check"
    assert payload["evaluation_status"] == "not_evaluated"
    assert "release_decision" not in payload
    assert "authority_entrypoint" not in payload


def test_cli_requires_an_explicit_operation() -> None:
    tool = P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority.py"
    completed = subprocess.run(
        (sys.executable, "-I", str(tool), "--json"),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == 2
    assert "one of the arguments" in completed.stderr
    assert completed.stdout == ""


def test_candidate_pass_cannot_use_release_success_exit_code() -> None:
    module = _load_supervisor_module()
    validator = cast(
        "_CandidateResultValidator",
        getattr(module, "validate_candidate_result_v1"),
    )
    head = "a" * 40
    raw = (json.dumps(_candidate_payload(code_sha=head), sort_keys=True) + "\n").encode()

    with pytest.raises(ValueError, match="exit code"):
        validator(
            raw=raw,
            expected_operation="run_single",
            expected_head=head,
            candidate_exit_code=0,
        )
    validated = validator(
        raw=raw,
        expected_operation="run_single",
        expected_head=head,
        candidate_exit_code=P6_G04A_CANDIDATE_PASS_EXIT_CODE,
    )
    assert validated["release_decision"] == "pass"


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ({"schema_version": "unknown"}, "schema"),
        ({"operation": "verify_single"}, "operation"),
        ({"code_sha": "b" * 40}, "code SHA"),
        ({"unexpected": True}, "keys"),
        ({"threshold_passed": False}, "failed thresholds"),
        ({"observation_kind": "simulated"}, "observation kind"),
        ({"comparison_comparable": True}, "must be null"),
        ({"corpus_count": 2}, "corpus count"),
        ({"threshold_set_count": 2}, "threshold-set count"),
        (
            {
                "nonclaims": [
                    "provider_quality_not_claimed",
                    "parser_quality_not_claimed",
                    "production_readiness_not_claimed",
                ]
            },
            "nonclaims",
        ),
        ({"authority_artifacts": ["../authority.json"]}, "safe relative"),
    ],
)
def test_supervisor_rejects_forged_candidate_envelopes(
    mutation: dict[str, object],
    message: str,
) -> None:
    module = _load_supervisor_module()
    validator = cast(
        "_CandidateResultValidator",
        getattr(module, "validate_candidate_result_v1"),
    )
    head = "a" * 40
    payload = _candidate_payload(code_sha=head)
    payload.update(mutation)

    with pytest.raises(ValueError, match=message):
        validator(
            raw=(json.dumps(payload, sort_keys=True) + "\n").encode(),
            expected_operation="run_single",
            expected_head=head,
            candidate_exit_code=P6_G04A_CANDIDATE_PASS_EXIT_CODE,
        )


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ({"comparison_comparable": False}, "comparison evidence"),
        (
            {
                "comparison_regression_metric_refs": [
                    {"metric_id": "framework.score", "slice_id": "all"}
                ]
            },
            "comparison evidence",
        ),
        ({"comparison_regression_metric_refs": [{"metric_id": "framework.score"}]}, "keys"),
    ],
)
def test_supervisor_rejects_inconsistent_comparison_pass(
    mutation: dict[str, object],
    message: str,
) -> None:
    module = _load_supervisor_module()
    validator = cast(
        "_CandidateResultValidator",
        getattr(module, "validate_candidate_result_v1"),
    )
    head = "a" * 40
    payload = _comparison_candidate_payload(code_sha=head)
    payload.update(mutation)

    with pytest.raises(ValueError, match=message):
        validator(
            raw=(json.dumps(payload, sort_keys=True) + "\n").encode(),
            expected_operation="run_comparison",
            expected_head=head,
            candidate_exit_code=P6_G04A_CANDIDATE_PASS_EXIT_CODE,
        )


def test_supervisor_reads_candidate_output_with_a_runtime_byte_limit() -> None:
    module = _load_supervisor_module()
    runner = cast(
        "Callable[..., subprocess.CompletedProcess[bytes]]",
        getattr(module, "_run_bounded_process"),
    )

    with pytest.raises(ValueError, match="stdout exceeds its byte limit"):
        runner(
            command=(
                sys.executable,
                "-c",
                "import sys; sys.stdout.buffer.write(b'x' * 4096)",
            ),
            cwd=P6_G04A_REPOSITORY_ROOT,
            stdout_limit=64,
            stderr_limit=64,
            timeout=30.0,
            label="bounded-output-test",
        )


def test_worker_case_manifest_supports_requests_larger_than_control_json(
    tmp_path: Path,
) -> None:
    template = framework_selftest_cases_v1()[0]
    cases = tuple(replace(template, case_id=f"case-{index:05d}") for index in range(10_000))
    legacy_request_size = len(
        (
            json.dumps(
                {"cases": [case.to_payload() for case in cases]},
                ensure_ascii=True,
                indent=2,
                sort_keys=True,
            )
            + "\n"
        ).encode("utf-8")
    )
    manifest_path = tmp_path / "cases.jsonl"
    write_manifest = cast(
        "Callable[..., tuple[int, str]]",
        getattr(authority_module, "_write_worker_case_manifest_v1"),
    )
    read_manifest = cast(
        "Callable[..., tuple[BenchmarkCaseRefV1, ...]]",
        getattr(authority_module, "_read_worker_case_manifest_v1"),
    )

    count, manifest_sha256 = write_manifest(
        manifest_path,
        cases=cases,
    )
    rebound = read_manifest(
        manifest_path,
        expected_count=count,
        expected_sha256=manifest_sha256,
    )

    assert legacy_request_size > cast("int", getattr(authority_module, "_MAX_JSON_BYTES"))
    assert count == 10_000
    assert rebound == cases
    assert (
        cast(
            "float",
            getattr(authority_module, "_ISOLATED_AUTHORITY_WORKER_TIMEOUT_SECONDS"),
        )
        >= 86_400.0
    )


def test_worker_case_manifest_rejects_binding_drift(tmp_path: Path) -> None:
    cases = framework_selftest_cases_v1()
    manifest_path = tmp_path / "cases.jsonl"
    write_manifest = cast(
        "Callable[..., tuple[int, str]]",
        getattr(authority_module, "_write_worker_case_manifest_v1"),
    )
    read_manifest = cast(
        "Callable[..., tuple[BenchmarkCaseRefV1, ...]]",
        getattr(authority_module, "_read_worker_case_manifest_v1"),
    )
    count, _ = write_manifest(
        manifest_path,
        cases=cases,
    )

    with pytest.raises(BenchmarkAuthorityValidationError, match="content binding drifted"):
        read_manifest(
            manifest_path,
            expected_count=count,
            expected_sha256="0" * 64,
        )


def test_registered_executor_rejects_source_that_differs_from_head(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def drifted_head_source(
        *,
        source_ref: str,
        function_name: str,
    ) -> tuple[bytes, object]:
        assert source_ref.endswith("kernel_p_phase6_benchmark_authority.py")
        assert function_name == "framework_selftest_executor_v1"
        return b"# drifted source\n", framework_selftest_executor_v1.__code__

    monkeypatch.setattr(
        authority_module,
        "_trusted_head_function_code_v1",
        drifted_head_source,
    )

    with pytest.raises(BenchmarkAuthorityValidationError, match="source differs"):
        _authority_run(tmp_path, run_name="dirty-executor-source")


def test_release_authority_rejects_runtime_dirty_source_but_allows_docs_only(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        authority_module,
        "_dirty_worktree_paths_v1",
        lambda: ("packages/zephyr-ingest/src/zephyr_ingest/runner.py",),
    )
    with pytest.raises(BenchmarkAuthorityValidationError, match="runtime-relevant dirty"):
        _authority_run(tmp_path, run_name="runtime-dirty")

    monkeypatch.setattr(
        authority_module,
        "_dirty_worktree_paths_v1",
        lambda: ("docs/Idel_kernel/04/operator-note.md",),
    )
    assert _authority_run(tmp_path, run_name="docs-dirty").decision.status == "pass"


def test_repository_source_identity_uses_bounded_file_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def reject_read_bytes(_path: Path) -> bytes:
        raise AssertionError("source identity must not call Path.read_bytes")

    monkeypatch.setattr(Path, "read_bytes", reject_read_bytes)
    source_identity = build_repository_source_identity_v1()

    assert len(source_identity.code_sha) in (40, 64)
    assert len(source_identity.dependency_lock_sha256) == 64


def test_unregistered_executor_cannot_create_release_authority(tmp_path: Path) -> None:
    def external_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        return replace(
            observed,
            metrics=tuple(
                replace(metric, value=1.0) if metric.metric_id == "framework.score" else metric
                for metric in observed.metrics
            ),
        )

    report = _run(
        tmp_path,
        run_name="unregistered-executor",
        executor=external_executor,
    )
    assert report.run_manifest.executor_binding is None
    decision = _decision(report)
    assert decision.status == "fail"
    assert any("registered executor binding" in reason for reason in decision.failure_reasons)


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

    with pytest.raises(BenchmarkAuthorityValidationError, match="source bytes"):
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
    output_root = tmp_path / "persisted-post-mutation"
    persisted = _authority_run(tmp_path, run_name="persisted-post-mutation")
    persisted_root = persisted.report.observed_artifact_root
    assert persisted_root is not None
    (persisted_root / "cases" / "case-basic" / "result.json").write_text(
        '{"mutated_after_persistence":true}\n',
        encoding="utf-8",
    )
    with pytest.raises(BenchmarkAuthorityValidationError, match="changed after report"):
        verify_benchmark_authority_bundle_v1(output_root=output_root)


def test_comparison_bundle_uses_two_authoritative_reports_and_rejects_resealed_drift(
    tmp_path: Path,
) -> None:
    output_root = tmp_path / "forged-comparison"
    result = _comparison_authority_run(tmp_path, run_name="forged-comparison")
    assert result.baseline.report.report_sha256 != result.candidate.report.report_sha256
    assert result.comparison.baseline_report_sha256 == result.baseline.report.report_sha256
    assert result.comparison.candidate_report_sha256 == result.candidate.report.report_sha256
    assert result.decision.status == "pass"
    assert result.decision.release_blocking is True
    assert result.decision.regression_metric_refs == ()
    assert [path.name for path in result.written_paths] == [
        "benchmark_comparison_authority_bundle.json",
        "benchmark_comparison_release_decision.json",
        "benchmark_comparison_report.json",
    ]
    comparison_path = output_root / "comparison" / "benchmark_comparison_report.json"
    comparison = cast(
        "dict[str, object]",
        json.loads(comparison_path.read_text(encoding="utf-8")),
    )
    comparison["metric_deltas"] = [
        {"delta": 999.0, "metric_id": "framework.score", "slice_id": "all"}
    ]
    comparison["comparison_sha256"] = _canonical_sha256(
        {key: value for key, value in comparison.items() if key != "comparison_sha256"}
    )
    comparison_path.write_text(
        json.dumps(comparison, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    _rewrite_comparison_bundle_binding(output_root)

    with pytest.raises(BenchmarkAuthorityValidationError, match="not derived"):
        verify_benchmark_comparison_authority_bundle_v1(output_root=output_root)


@pytest.mark.parametrize(
    ("metric_id", "delta"),
    [
        ("framework.artifact_invalid_count", 1.0),
        ("framework.case_integrity_rate", -0.01),
        ("framework.score", -0.01),
        ("framework.secret_leak_count", 1.0),
    ],
)
def test_comparison_release_decision_blocks_directional_regressions(
    tmp_path: Path,
    metric_id: str,
    delta: float,
) -> None:
    baseline = _run(tmp_path, run_name=f"baseline-{metric_id}")
    candidate = _run(tmp_path, run_name=f"candidate-{metric_id}")
    comparison = build_benchmark_comparison_report_v1(
        baseline=baseline,
        candidate=candidate,
    )
    drifted_deltas = tuple(
        (
            slice_id,
            observed_metric_id,
            (delta if slice_id == "all" and observed_metric_id == metric_id else observed_delta),
        )
        for slice_id, observed_metric_id, observed_delta in comparison.metric_deltas
    )
    seed = replace(
        comparison,
        metric_deltas=drifted_deltas,
        comparison_sha256="0" * 64,
    )
    regressed = replace(
        seed,
        comparison_sha256=_canonical_sha256(seed.payload_without_hash()),
    )
    decision = build_benchmark_comparison_release_decision_v1(
        comparison=regressed,
        baseline_decision=_decision(baseline),
        candidate_decision=_decision(candidate),
        metric_registry=load_metric_registry_v1(),
    )

    assert decision.status == "fail"
    assert decision.release_blocking is True
    assert decision.regression_metric_refs == (("all", metric_id),)
    assert any(metric_id in reason for reason in decision.failure_reasons)


def test_comparison_blocks_slice_regression_hidden_by_aggregate_offset(
    tmp_path: Path,
) -> None:
    def offsetting_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        observed = framework_selftest_executor_v1(case, case_output_dir)
        score = 1.0 if case.case_id == "case-basic" else 0.85
        return replace(
            observed,
            metrics=tuple(
                replace(metric, value=score) if metric.metric_id == "framework.score" else metric
                for metric in observed.metrics
            ),
        )

    baseline = _run(tmp_path, run_name="slice-baseline")
    candidate = _run(
        tmp_path,
        run_name="slice-candidate",
        executor=offsetting_executor,
    )
    assert baseline.threshold_passed is True
    assert candidate.threshold_passed is True
    comparison = build_benchmark_comparison_report_v1(
        baseline=baseline,
        candidate=candidate,
    )
    delta_by_ref = {
        (slice_id, metric_id): delta for slice_id, metric_id, delta in comparison.metric_deltas
    }
    assert delta_by_ref[("all", "framework.score")] == 0.0
    assert delta_by_ref[("easy", "framework.score")] == 0.05
    assert delta_by_ref[("difficult", "framework.score")] == -0.05

    baseline_decision = _decision(baseline)
    candidate_decision_seed = replace(
        baseline_decision,
        report_sha256=candidate.report_sha256,
        decision_sha256="0" * 64,
    )
    candidate_decision = replace(
        candidate_decision_seed,
        decision_sha256=_canonical_sha256(candidate_decision_seed.payload_without_hash()),
    )
    decision = build_benchmark_comparison_release_decision_v1(
        comparison=comparison,
        baseline_decision=baseline_decision,
        candidate_decision=candidate_decision,
        metric_registry=load_metric_registry_v1(),
    )

    assert decision.status == "fail"
    assert decision.regression_metric_refs == (("difficult", "framework.score"),)
    assert any("difficult/framework.score" in reason for reason in decision.failure_reasons)


def test_comparison_release_decision_tamper_is_rejected_after_full_reseal(
    tmp_path: Path,
) -> None:
    output_root = tmp_path / "forged-comparison-decision"
    _comparison_authority_run(tmp_path, run_name="forged-comparison-decision")
    decision_path = output_root / "comparison" / "benchmark_comparison_release_decision.json"
    decision = cast(
        "dict[str, object]",
        json.loads(decision_path.read_text(encoding="utf-8")),
    )
    decision["status"] = "fail"
    decision["regression_metric_refs"] = [{"metric_id": "framework.score", "slice_id": "all"}]
    decision["failure_reasons"] = ["attacker supplied regression decision"]
    decision["decision_sha256"] = _canonical_sha256(
        {key: value for key, value in decision.items() if key != "decision_sha256"}
    )
    decision_path.write_text(
        json.dumps(decision, ensure_ascii=True, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    _rewrite_comparison_bundle_binding(
        output_root,
        filename="benchmark_comparison_release_decision.json",
    )

    with pytest.raises(BenchmarkAuthorityValidationError, match="current-source derived"):
        verify_benchmark_comparison_authority_bundle_v1(output_root=output_root)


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
    metrics = load_metric_registry_v1()
    validate_quality_report_payload_v1(
        report.to_payload(),
        metric_registry=metrics,
        threshold_set=load_threshold_registry_v1(metric_registry=metrics)[0],
    )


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


def test_artifact_tree_scan_fails_closed_at_bounded_entry_limit(tmp_path: Path) -> None:
    def flooding_executor(
        case: BenchmarkCaseRefV1,
        case_output_dir: Path,
    ) -> BenchmarkCaseObservationV1:
        if case.case_id == "case-basic":
            for index in range(1_100):
                (case_output_dir / f"empty-{index:04d}").mkdir()
        return framework_selftest_executor_v1(case, case_output_dir)

    with pytest.raises(BenchmarkAuthorityValidationError, match="filesystem-entry limit"):
        _run(
            tmp_path,
            run_name="bounded-artifact-tree",
            executor=flooding_executor,
        )


def test_oversized_persisted_json_is_rejected_before_unbounded_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output_root = tmp_path / "oversized-bundle"
    _authority_run(tmp_path, run_name="oversized-bundle")
    bundle_path = output_root / "authority" / "benchmark_authority_bundle.json"
    with bundle_path.open("wb") as stream:
        stream.seek(4_000_000)
        stream.write(b"x")

    def reject_read_bytes(_path: Path) -> bytes:
        raise AssertionError("Path.read_bytes must not be used for bounded authority JSON")

    monkeypatch.setattr(Path, "read_bytes", reject_read_bytes)
    with pytest.raises(BenchmarkAuthorityValidationError, match="JSON size limit"):
        verify_benchmark_authority_bundle_v1(output_root=output_root)


def test_persisted_bundle_revalidates_in_an_independent_process(tmp_path: Path) -> None:
    output_root = tmp_path / "cross-process-authority"
    tool = str(P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority.py")
    producer = subprocess.run(
        (
            sys.executable,
            "-I",
            tool,
            "--selftest-output",
            str(output_root),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    consumer = subprocess.run(
        (
            sys.executable,
            "-I",
            tool,
            "--verify-output",
            str(output_root),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    produced = cast("dict[str, object]", json.loads(producer.stdout))
    verified = cast("dict[str, object]", json.loads(consumer.stdout))

    assert producer.returncode == consumer.returncode == P6_G04A_CANDIDATE_PASS_EXIT_CODE
    assert produced["release_decision"] == verified["release_decision"] == "pass"
    assert (
        produced["schema_version"] == verified["schema_version"] == P6_G04A_CANDIDATE_RESULT_SCHEMA
    )
    assert produced["invocation_mode"] == verified["invocation_mode"] == P6_G04A_CLI_INVOCATION_MODE
    assert (
        produced["python_api_authority_status"]
        == verified["python_api_authority_status"]
        == P6_G04A_PYTHON_API_AUTHORITY_STATUS
    )
    assert (
        produced["release_authority_status"]
        == verified["release_authority_status"]
        == P6_G04A_LOCAL_AUTHORITY_STATUS
    )
    assert produced["operation"] == "run_single"
    assert verified["operation"] == "verify_single"
    assert produced["evaluation_status"] == verified["evaluation_status"] == "pass"
    assert "authority_entrypoint" not in produced
    assert "authority_entrypoint" not in verified
    assert produced["bundle_sha256"] == verified["bundle_sha256"]
    assert produced["report_sha256"] == verified["report_sha256"]


def test_persisted_baseline_candidate_comparison_revalidates_cross_process(
    tmp_path: Path,
) -> None:
    output_root = tmp_path / "cross-process-comparison"
    tool = str(P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority.py")
    producer = subprocess.run(
        (
            sys.executable,
            "-I",
            tool,
            "--selftest-comparison-output",
            str(output_root),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    consumer = subprocess.run(
        (
            sys.executable,
            "-I",
            tool,
            "--verify-comparison-output",
            str(output_root),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    produced = cast("dict[str, object]", json.loads(producer.stdout))
    verified = cast("dict[str, object]", json.loads(consumer.stdout))

    assert producer.returncode == consumer.returncode == P6_G04A_CANDIDATE_PASS_EXIT_CODE
    assert produced["comparison_comparable"] is verified["comparison_comparable"] is True
    assert produced["operation"] == "run_comparison"
    assert verified["operation"] == "verify_comparison"
    assert produced["evaluation_status"] == verified["evaluation_status"] == "pass"
    assert (
        produced["release_authority_status"]
        == verified["release_authority_status"]
        == P6_G04A_LOCAL_AUTHORITY_STATUS
    )
    assert (
        produced["comparison_authority_bundle_sha256"]
        == verified["comparison_authority_bundle_sha256"]
    )
    assert produced["comparison_sha256"] == verified["comparison_sha256"]


def test_cli_check_is_offline_and_explicitly_not_a_release_evaluation() -> None:
    completed = subprocess.run(
        (
            sys.executable,
            "-I",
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
    assert payload["threshold_set_count"] == 2
    assert payload["authority_scope"] == [
        "framework_conformance_only",
        "ocr_authority_boundary_only",
    ]
    assert payload["schema_version"] == P6_G04A_CANDIDATE_RESULT_SCHEMA
    assert payload["invocation_mode"] == P6_G04A_CLI_INVOCATION_MODE
    assert payload["python_api_authority_status"] == P6_G04A_PYTHON_API_AUTHORITY_STATUS
    assert payload["release_authority_status"] == P6_G04A_LOCAL_AUTHORITY_STATUS
    assert payload["operation"] == "registry_check"
    assert payload["evaluation_status"] == "not_evaluated"
    assert "release_decision" not in payload
    assert "authority_entrypoint" not in payload
    assert "provider_quality_not_claimed" in cast("list[object]", payload["nonclaims"])


def test_external_supervisor_is_the_only_release_success_path(tmp_path: Path) -> None:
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
            "-I",
            str(supervisor),
            "--expected-head",
            head,
            "--selftest-output",
            str(tmp_path / "supervised-authority"),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == 0, completed.stderr
    payload = cast("dict[str, object]", json.loads(completed.stdout))
    assert payload["schema_version"] == "kernel_p_phase6_benchmark_supervisor_attestation_v1"
    assert payload["release_authority_status"] == "external_supervisor_validated_v1"
    assert payload["operation"] == "run_single"
    assert payload["candidate_exit_code"] == P6_G04A_CANDIDATE_PASS_EXIT_CODE
    assert payload["expected_head_sha"] == head
    assert payload["release_decision"] == "pass"


def test_external_supervisor_rejects_wrong_expected_head(tmp_path: Path) -> None:
    supervisor = (
        P6_G04A_REPOSITORY_ROOT / "tools" / "kernel_p_phase6_benchmark_authority_supervisor.py"
    )
    completed = subprocess.run(
        (
            sys.executable,
            "-I",
            str(supervisor),
            "--expected-head",
            "a" * 40,
            "--selftest-output",
            str(tmp_path / "must-not-run"),
            "--json",
        ),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == 2
    assert "expected HEAD does not match" in completed.stderr
    assert completed.stdout == ""
    assert not (tmp_path / "must-not-run").exists()


def test_ci_uses_external_benchmark_authority_supervisor() -> None:
    workflow = (P6_G04A_REPOSITORY_ROOT / ".github" / "workflows" / "ci.yml").read_text(
        encoding="utf-8"
    )

    assert "benchmark-authority:" in workflow
    assert "kernel_p_phase6_benchmark_authority_supervisor.py" in workflow
    assert '--expected-head "${{ github.sha }}"' in workflow
    assert '--selftest-output "${{ runner.temp }}/p6-g04a-authority"' in workflow
