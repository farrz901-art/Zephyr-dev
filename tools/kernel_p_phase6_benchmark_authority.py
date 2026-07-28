from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from zephyr_ingest.testing.kernel_p_phase6_benchmark_authority import (
    P6_G04A_CANDIDATE_PASS_EXIT_CODE,
    P6_G04A_CANDIDATE_RESULT_SCHEMA,
    P6_G04A_CLI_INVOCATION_MODE,
    P6_G04A_FRAMEWORK_EXECUTOR_ID,
    P6_G04A_LOCAL_AUTHORITY_STATUS,
    P6_G04A_PYTHON_API_AUTHORITY_STATUS,
    BenchmarkAuthorityValidationError,
    benchmark_case_set_sha256_v1,
    build_repository_source_identity_v1,
    framework_selftest_cases_v1,
    framework_selftest_corpus_v1,
    framework_selftest_runtime_profile_v1,
    load_data01_corpus_refs_v1,
    load_metric_registry_v1,
    load_threshold_registry_v1,
    run_and_write_benchmark_authority_v1,
    run_and_write_benchmark_comparison_authority_v1,
    validate_benchmark_candidate_cli_v1,
    verify_benchmark_authority_bundle_v1,
    verify_benchmark_comparison_authority_bundle_v1,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Validate the Kernel-P-Phase6 benchmark authority registries or run its "
            "framework-only observed-runtime self-test."
        )
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--check",
        action="store_true",
        help="Validate DATA01 corpus, metric, and frozen threshold registries.",
    )
    action.add_argument(
        "--selftest-output",
        type=Path,
        help="Run framework conformance and write deterministic authority artifacts.",
    )
    action.add_argument(
        "--verify-output",
        type=Path,
        help="Independently revalidate a persisted framework authority bundle.",
    )
    action.add_argument(
        "--selftest-comparison-output",
        type=Path,
        help="Run two independently authoritative framework runs and persist their comparison.",
    )
    action.add_argument(
        "--verify-comparison-output",
        type=Path,
        help="Independently revalidate a persisted baseline/candidate comparison bundle.",
    )
    parser.add_argument("--json", action="store_true", help="Print deterministic JSON.")
    return parser


def _summary(*, code_sha: str | None = None) -> dict[str, object]:
    corpus_refs = load_data01_corpus_refs_v1()
    metric_registry = load_metric_registry_v1()
    threshold_sets = load_threshold_registry_v1(metric_registry=metric_registry)
    resolved_code_sha = (
        build_repository_source_identity_v1().code_sha if code_sha is None else code_sha
    )
    return {
        "authority_scope": [item.authority_scope for item in threshold_sets],
        "code_sha": resolved_code_sha,
        "corpus_count": len(corpus_refs),
        "corpus_ids": [item.dataset_id for item in corpus_refs],
        "metric_count": len(metric_registry.metrics),
        "metric_registry_sha256": metric_registry.registry_sha256,
        "nonclaims": [
            "provider_quality_not_claimed",
            "parser_quality_not_claimed",
            "production_readiness_not_claimed",
            "phase6_complete_not_claimed",
        ],
        "threshold_set_count": len(threshold_sets),
        "threshold_set_sha256": [item.threshold_set_sha256 for item in threshold_sets],
    }


def _with_invocation_contract(
    summary: dict[str, object],
    *,
    operation: str,
) -> dict[str, object]:
    release_decision = summary.get("release_decision")
    evaluation_status = "not_evaluated" if release_decision is None else str(release_decision)
    return {
        **summary,
        "evaluation_status": evaluation_status,
        "invocation_mode": P6_G04A_CLI_INVOCATION_MODE,
        "operation": operation,
        "python_api_authority_status": P6_G04A_PYTHON_API_AUTHORITY_STATUS,
        "release_authority_status": P6_G04A_LOCAL_AUTHORITY_STATUS,
        "schema_version": P6_G04A_CANDIDATE_RESULT_SCHEMA,
    }


def _run_selftest(output_root: Path) -> dict[str, object]:
    if output_root.exists():
        raise BenchmarkAuthorityValidationError("self-test output root must not already exist")
    metric_registry = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metric_registry)[0]
    source_identity = build_repository_source_identity_v1()
    cases = framework_selftest_cases_v1()
    if benchmark_case_set_sha256_v1(cases) != threshold_set.case_set_sha256:
        raise BenchmarkAuthorityValidationError("framework self-test case set drifted")
    result = run_and_write_benchmark_authority_v1(
        output_root=output_root,
        benchmark_id="p6-g04a-framework-selftest",
        run_id=f"framework-selftest-{source_identity.code_sha[:12]}",
        corpus_refs=(framework_selftest_corpus_v1(),),
        cases=cases,
        runtime_profile=framework_selftest_runtime_profile_v1(),
        executor_id=P6_G04A_FRAMEWORK_EXECUTOR_ID,
    )
    return {
        **_summary(code_sha=source_identity.code_sha),
        "artifact_binding_count": len(result.report.run_manifest.artifact_bindings),
        "authority_artifacts": [
            path.relative_to(output_root).as_posix() for path in result.written_paths
        ],
        "bundle_sha256": result.bundle.bundle_sha256,
        "comparison_comparable": (
            None if result.comparison is None else result.comparison.comparable
        ),
        "dirty_worktree_state": source_identity.dirty_worktree_state,
        "observation_kind": result.report.run_manifest.observation_kind,
        "release_decision": result.decision.status,
        "report_sha256": result.report.report_sha256,
        "threshold_passed": result.report.threshold_passed,
    }


def _verify_output(output_root: Path) -> dict[str, object]:
    result = verify_benchmark_authority_bundle_v1(output_root=output_root)
    return {
        **_summary(code_sha=result.report.run_manifest.source_identity.code_sha),
        "artifact_binding_count": len(result.report.run_manifest.artifact_bindings),
        "authority_artifacts": [
            path.relative_to(output_root).as_posix() for path in result.written_paths
        ],
        "bundle_sha256": result.bundle.bundle_sha256,
        "comparison_comparable": (
            None if result.comparison is None else result.comparison.comparable
        ),
        "dirty_worktree_state": result.report.run_manifest.source_identity.dirty_worktree_state,
        "observation_kind": result.report.run_manifest.observation_kind,
        "release_decision": result.decision.status,
        "report_sha256": result.report.report_sha256,
        "threshold_passed": result.report.threshold_passed,
    }


def _run_selftest_comparison(output_root: Path) -> dict[str, object]:
    if output_root.exists():
        raise BenchmarkAuthorityValidationError(
            "self-test comparison output root must not already exist"
        )
    result = run_and_write_benchmark_comparison_authority_v1(
        output_root=output_root,
        benchmark_id="p6-g04a-framework-selftest",
        baseline_run_id="framework-selftest-baseline",
        candidate_run_id="framework-selftest-candidate",
        corpus_refs=(framework_selftest_corpus_v1(),),
        cases=framework_selftest_cases_v1(),
        baseline_runtime_profile=framework_selftest_runtime_profile_v1(),
        candidate_runtime_profile=framework_selftest_runtime_profile_v1(),
        baseline_executor_id=P6_G04A_FRAMEWORK_EXECUTOR_ID,
        candidate_executor_id=P6_G04A_FRAMEWORK_EXECUTOR_ID,
    )
    return {
        **_summary(code_sha=result.candidate.report.run_manifest.source_identity.code_sha),
        "baseline_bundle_sha256": result.baseline.bundle.bundle_sha256,
        "candidate_bundle_sha256": result.candidate.bundle.bundle_sha256,
        "comparison_authority_bundle_sha256": result.bundle.bundle_sha256,
        "comparison_comparable": result.comparison.comparable,
        "comparison_regression_metric_refs": [
            {"slice_id": slice_id, "metric_id": metric_id}
            for slice_id, metric_id in result.decision.regression_metric_refs
        ],
        "comparison_sha256": result.comparison.comparison_sha256,
        "release_decision": result.decision.status,
    }


def _verify_comparison_output(output_root: Path) -> dict[str, object]:
    result = verify_benchmark_comparison_authority_bundle_v1(output_root=output_root)
    return {
        **_summary(code_sha=result.candidate.report.run_manifest.source_identity.code_sha),
        "baseline_bundle_sha256": result.baseline.bundle.bundle_sha256,
        "candidate_bundle_sha256": result.candidate.bundle.bundle_sha256,
        "comparison_authority_bundle_sha256": result.bundle.bundle_sha256,
        "comparison_comparable": result.comparison.comparable,
        "comparison_regression_metric_refs": [
            {"slice_id": slice_id, "metric_id": metric_id}
            for slice_id, metric_id in result.decision.regression_metric_refs
        ],
        "comparison_sha256": result.comparison.comparison_sha256,
        "release_decision": result.decision.status,
    }


def main(argv: list[str] | None = None) -> int:
    try:
        validate_benchmark_candidate_cli_v1(
            source_path=Path(__file__),
            isolated_process=sys.flags.isolated == 1,
        )
        args = build_parser().parse_args(argv)
        if isinstance(args.selftest_output, Path):
            summary = _run_selftest(args.selftest_output.resolve())
            operation = "run_single"
        elif isinstance(args.verify_output, Path):
            summary = _verify_output(args.verify_output.resolve())
            operation = "verify_single"
        elif isinstance(args.selftest_comparison_output, Path):
            summary = _run_selftest_comparison(args.selftest_comparison_output.resolve())
            operation = "run_comparison"
        elif isinstance(args.verify_comparison_output, Path):
            summary = _verify_comparison_output(args.verify_comparison_output.resolve())
            operation = "verify_comparison"
        else:
            summary = _summary()
            operation = "registry_check"
        summary = _with_invocation_contract(summary, operation=operation)
    except (BenchmarkAuthorityValidationError, OSError) as exc:
        print(f"benchmark authority validation failed: {exc}")
        return 2
    if args.json:
        print(json.dumps(summary, ensure_ascii=True, indent=2, sort_keys=True))
    else:
        print("Kernel-P-Phase6 P6-G04A benchmark candidate")
        print(f"operation: {summary['operation']}")
        print(f"evaluation_status: {summary['evaluation_status']}")
        print(f"release_authority_status: {summary['release_authority_status']}")
        print(f"corpus_count: {summary['corpus_count']}")
        print(f"metric_count: {summary['metric_count']}")
        print(f"threshold_set_count: {summary['threshold_set_count']}")
        if "release_decision" in summary:
            print(f"release_decision: {summary['release_decision']}")
        print("provider_quality_claimed: false")
    release_decision = summary.get("release_decision")
    if release_decision is None:
        return 0
    return P6_G04A_CANDIDATE_PASS_EXIT_CODE if release_decision == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
