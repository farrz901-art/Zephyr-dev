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
    P6_Q01_OCR_BOUNDARY_BENCHMARK_ID,
    P6_Q01_OCR_BOUNDARY_EXECUTOR_ID,
    P6_Q01_OCR_BOUNDARY_THRESHOLD_SET_ID,
    BenchmarkAuthorityBundleResultV1,
    BenchmarkAuthorityValidationError,
    BenchmarkCorpusRefV1,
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
from zephyr_ingest.testing.kernel_p_phase6_ocr_benchmark_authority import (
    p6_q01_ocr_authority_boundary_cases_v1,
    p6_q01_ocr_authority_boundary_corpus_v1,
    p6_q01_ocr_authority_boundary_runtime_profile_v1,
)

_FRAMEWORK_THRESHOLD_SET_ID = "p6-g04a-framework-conformance-v1"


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
    action.add_argument(
        "--ocr-boundary-output",
        type=Path,
        help="Run the non-quality OCR domain authority boundary fixture.",
    )
    action.add_argument(
        "--verify-ocr-boundary-output",
        type=Path,
        help="Revalidate an OCR authority boundary bundle with the same private context.",
    )
    parser.add_argument(
        "--private-runtime-config",
        type=Path,
        help="Private OCR runtime configuration; only its SHA-256 binding is persisted.",
    )
    parser.add_argument("--json", action="store_true", help="Print deterministic JSON.")
    return parser


def _summary(
    *,
    code_sha: str | None = None,
    threshold_set_ids: tuple[str, ...] | None = None,
    corpus_refs: tuple[BenchmarkCorpusRefV1, ...] | None = None,
) -> dict[str, object]:
    selected_corpora = load_data01_corpus_refs_v1() if corpus_refs is None else corpus_refs
    metric_registry = load_metric_registry_v1()
    all_threshold_sets = load_threshold_registry_v1(metric_registry=metric_registry)
    threshold_sets = (
        all_threshold_sets
        if threshold_set_ids is None
        else tuple(
            item for item in all_threshold_sets if item.threshold_set_id in threshold_set_ids
        )
    )
    if threshold_set_ids is not None and len(threshold_sets) != len(threshold_set_ids):
        raise BenchmarkAuthorityValidationError(
            "candidate summary cannot resolve its closed threshold-set selection"
        )
    resolved_code_sha = (
        build_repository_source_identity_v1().code_sha if code_sha is None else code_sha
    )
    return {
        "authority_scope": [item.authority_scope for item in threshold_sets],
        "code_sha": resolved_code_sha,
        "corpus_count": len(selected_corpora),
        "corpus_ids": [item.dataset_id for item in selected_corpora],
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
        **_summary(
            code_sha=source_identity.code_sha,
            threshold_set_ids=(_FRAMEWORK_THRESHOLD_SET_ID,),
        ),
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
        **_summary(
            code_sha=result.report.run_manifest.source_identity.code_sha,
            threshold_set_ids=(_FRAMEWORK_THRESHOLD_SET_ID,),
        ),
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
        **_summary(
            code_sha=result.candidate.report.run_manifest.source_identity.code_sha,
            threshold_set_ids=(_FRAMEWORK_THRESHOLD_SET_ID,),
        ),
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
        **_summary(
            code_sha=result.candidate.report.run_manifest.source_identity.code_sha,
            threshold_set_ids=(_FRAMEWORK_THRESHOLD_SET_ID,),
        ),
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


def _ocr_boundary_summary(
    *,
    result: BenchmarkAuthorityBundleResultV1,
    output_root: Path,
) -> dict[str, object]:
    authority_result = result
    report = authority_result.report
    binding = report.run_manifest.executor_binding
    if binding is None or binding.private_runtime_context is None:
        raise BenchmarkAuthorityValidationError(
            "OCR authority boundary result lacks its private runtime context binding"
        )
    return {
        **_summary(
            code_sha=report.run_manifest.source_identity.code_sha,
            threshold_set_ids=(P6_Q01_OCR_BOUNDARY_THRESHOLD_SET_ID,),
            corpus_refs=report.run_manifest.corpus_refs,
        ),
        "artifact_binding_count": len(report.run_manifest.artifact_bindings),
        "authority_artifacts": [
            path.relative_to(output_root).as_posix() for path in authority_result.written_paths
        ],
        "bundle_sha256": authority_result.bundle.bundle_sha256,
        "benchmark_id": report.run_manifest.benchmark_id,
        "comparison_comparable": (
            None if authority_result.comparison is None else authority_result.comparison.comparable
        ),
        "dirty_worktree_state": report.run_manifest.source_identity.dirty_worktree_state,
        "executor_id": binding.executor_id,
        "observation_kind": report.run_manifest.observation_kind,
        "private_runtime_context_sha256": binding.private_runtime_context.config_sha256,
        "release_decision": authority_result.decision.status,
        "report_sha256": report.report_sha256,
        "run_id": report.run_manifest.run_id,
        "threshold_passed": report.threshold_passed,
        "threshold_set_id": report.run_manifest.threshold_set_id,
    }


def _run_ocr_boundary(
    output_root: Path,
    *,
    private_runtime_config: Path,
) -> dict[str, object]:
    if output_root.exists():
        raise BenchmarkAuthorityValidationError(
            "OCR authority boundary output root must not already exist"
        )
    metric_registry = load_metric_registry_v1()
    threshold_set = next(
        (
            item
            for item in load_threshold_registry_v1(metric_registry=metric_registry)
            if item.threshold_set_id == P6_Q01_OCR_BOUNDARY_THRESHOLD_SET_ID
        ),
        None,
    )
    if threshold_set is None:
        raise BenchmarkAuthorityValidationError(
            "OCR authority boundary threshold set is unavailable"
        )
    cases = p6_q01_ocr_authority_boundary_cases_v1()
    if benchmark_case_set_sha256_v1(cases) != threshold_set.case_set_sha256:
        raise BenchmarkAuthorityValidationError("OCR authority boundary case set drifted")
    source_identity = build_repository_source_identity_v1()
    result = run_and_write_benchmark_authority_v1(
        output_root=output_root,
        benchmark_id=P6_Q01_OCR_BOUNDARY_BENCHMARK_ID,
        run_id=f"ocr-authority-boundary-{source_identity.code_sha[:12]}",
        corpus_refs=(p6_q01_ocr_authority_boundary_corpus_v1(),),
        cases=cases,
        runtime_profile=p6_q01_ocr_authority_boundary_runtime_profile_v1(),
        executor_id=P6_Q01_OCR_BOUNDARY_EXECUTOR_ID,
        private_runtime_context_path=private_runtime_config,
        threshold_set_id=P6_Q01_OCR_BOUNDARY_THRESHOLD_SET_ID,
    )
    return _ocr_boundary_summary(result=result, output_root=output_root)


def _verify_ocr_boundary(
    output_root: Path,
    *,
    private_runtime_config: Path,
) -> dict[str, object]:
    result = verify_benchmark_authority_bundle_v1(
        output_root=output_root,
        private_runtime_context_path=private_runtime_config,
    )
    return _ocr_boundary_summary(result=result, output_root=output_root)


def main(argv: list[str] | None = None) -> int:
    try:
        validate_benchmark_candidate_cli_v1(
            source_path=Path(__file__),
            isolated_process=sys.flags.isolated == 1,
        )
        args = build_parser().parse_args(argv)
        ocr_operation_selected = isinstance(
            args.ocr_boundary_output,
            Path,
        ) or isinstance(args.verify_ocr_boundary_output, Path)
        if args.private_runtime_config is not None and not ocr_operation_selected:
            raise BenchmarkAuthorityValidationError(
                "private runtime config is only valid for OCR authority operations"
            )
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
        elif isinstance(args.ocr_boundary_output, Path):
            if not isinstance(args.private_runtime_config, Path):
                raise BenchmarkAuthorityValidationError(
                    "OCR authority boundary requires --private-runtime-config"
                )
            summary = _run_ocr_boundary(
                args.ocr_boundary_output.resolve(),
                private_runtime_config=args.private_runtime_config.resolve(),
            )
            operation = "run_ocr_boundary"
        elif isinstance(args.verify_ocr_boundary_output, Path):
            if not isinstance(args.private_runtime_config, Path):
                raise BenchmarkAuthorityValidationError(
                    "OCR authority boundary verification requires --private-runtime-config"
                )
            summary = _verify_ocr_boundary(
                args.verify_ocr_boundary_output.resolve(),
                private_runtime_config=args.private_runtime_config.resolve(),
            )
            operation = "verify_ocr_boundary"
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
