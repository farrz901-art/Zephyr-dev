from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

from zephyr_ingest.testing.kernel_p_phase6_benchmark_authority import (
    BenchmarkAuthorityValidationError,
    BenchmarkSourceIdentityV1,
    P6_G04A_REPOSITORY_ROOT,
    benchmark_case_set_sha256_v1,
    build_benchmark_comparison_report_v1,
    build_benchmark_release_decision_v1,
    framework_selftest_cases_v1,
    framework_selftest_corpus_v1,
    framework_selftest_executor_v1,
    framework_selftest_runtime_profile_v1,
    load_data01_corpus_refs_v1,
    load_metric_registry_v1,
    load_threshold_registry_v1,
    run_observed_benchmark_v1,
    write_benchmark_authority_artifacts_v1,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Validate the Kernel-P-Phase6 benchmark authority registries or run its "
            "framework-only observed-runtime self-test."
        )
    )
    action = parser.add_mutually_exclusive_group()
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
    parser.add_argument("--json", action="store_true", help="Print deterministic JSON.")
    return parser


def _git_bytes(*args: str) -> bytes:
    return subprocess.run(
        ("git", *args),
        cwd=P6_G04A_REPOSITORY_ROOT,
        check=True,
        capture_output=True,
    ).stdout


def _source_identity() -> BenchmarkSourceIdentityV1:
    code_sha = _git_bytes("rev-parse", "HEAD").decode("ascii").strip()
    status = _git_bytes("status", "--porcelain=v1", "-z", "--untracked-files=all")
    lock_sha256 = hashlib.sha256(
        (P6_G04A_REPOSITORY_ROOT / "uv.lock").read_bytes()
    ).hexdigest()
    if not status:
        return BenchmarkSourceIdentityV1(
            code_sha=code_sha,
            dependency_lock_sha256=lock_sha256,
            dirty_worktree_policy="require_clean",
            dirty_worktree_state="clean",
            dirty_worktree_sha256=None,
        )
    digest = hashlib.sha256()
    digest.update(status)
    digest.update(_git_bytes("diff", "--binary", "HEAD"))
    untracked = tuple(
        sorted(
            item.decode("utf-8")
            for item in _git_bytes("ls-files", "--others", "--exclude-standard", "-z").split(b"\0")
            if item
        )
    )
    for relative_path in untracked:
        path = P6_G04A_REPOSITORY_ROOT / relative_path
        if path.is_symlink() or not path.is_file():
            raise BenchmarkAuthorityValidationError(
                f"dirty source contains an unsupported untracked path: {relative_path}"
            )
        digest.update(relative_path.encode("utf-8"))
        digest.update(path.read_bytes())
    return BenchmarkSourceIdentityV1(
        code_sha=code_sha,
        dependency_lock_sha256=lock_sha256,
        dirty_worktree_policy="record_dirty",
        dirty_worktree_state="dirty",
        dirty_worktree_sha256=digest.hexdigest(),
    )


def _summary() -> dict[str, object]:
    corpus_refs = load_data01_corpus_refs_v1()
    metric_registry = load_metric_registry_v1()
    threshold_sets = load_threshold_registry_v1(metric_registry=metric_registry)
    return {
        "authority_scope": [item.authority_scope for item in threshold_sets],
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


def _run_selftest(output_root: Path) -> dict[str, object]:
    if output_root.exists():
        raise BenchmarkAuthorityValidationError("self-test output root must not already exist")
    metric_registry = load_metric_registry_v1()
    threshold_set = load_threshold_registry_v1(metric_registry=metric_registry)[0]
    source_identity = _source_identity()
    cases = framework_selftest_cases_v1()
    if benchmark_case_set_sha256_v1(cases) != threshold_set.case_set_sha256:
        raise BenchmarkAuthorityValidationError("framework self-test case set drifted")
    report = run_observed_benchmark_v1(
        benchmark_id="p6-g04a-framework-selftest",
        run_id=f"framework-selftest-{source_identity.code_sha[:12]}",
        source_identity=source_identity,
        corpus_refs=(framework_selftest_corpus_v1(),),
        cases=cases,
        runtime_profile=framework_selftest_runtime_profile_v1(),
        metric_registry=metric_registry,
        threshold_set=threshold_set,
        executor=framework_selftest_executor_v1,
        artifact_root=output_root / "observed",
    )
    decision = build_benchmark_release_decision_v1(
        report=report,
        threshold_set=threshold_set,
        expected_code_sha=source_identity.code_sha,
        expected_dependency_lock_sha256=source_identity.dependency_lock_sha256,
    )
    comparison = build_benchmark_comparison_report_v1(
        baseline=report,
        candidate=report,
    )
    written = write_benchmark_authority_artifacts_v1(
        output_dir=output_root / "authority",
        report=report,
        decision=decision,
        threshold_set=threshold_set,
        comparison=comparison,
    )
    return {
        **_summary(),
        "artifact_binding_count": len(report.run_manifest.artifact_bindings),
        "authority_artifacts": [
            path.relative_to(output_root).as_posix() for path in written
        ],
        "comparison_comparable": comparison.comparable,
        "dirty_worktree_state": source_identity.dirty_worktree_state,
        "observation_kind": report.run_manifest.observation_kind,
        "release_decision": decision.status,
        "report_sha256": report.report_sha256,
        "threshold_passed": report.threshold_passed,
    }


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        summary = (
            _run_selftest(args.selftest_output.resolve())
            if isinstance(args.selftest_output, Path)
            else _summary()
        )
    except (BenchmarkAuthorityValidationError, OSError, subprocess.SubprocessError) as exc:
        print(f"benchmark authority validation failed: {exc}")
        return 2
    if args.json:
        print(json.dumps(summary, ensure_ascii=True, indent=2, sort_keys=True))
    else:
        print("Kernel-P-Phase6 P6-G04A benchmark authority")
        print(f"corpus_count: {summary['corpus_count']}")
        print(f"metric_count: {summary['metric_count']}")
        print(f"threshold_set_count: {summary['threshold_set_count']}")
        if "release_decision" in summary:
            print(f"release_decision: {summary['release_decision']}")
        print("provider_quality_claimed: false")
    return 0 if summary.get("release_decision", "pass") == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
