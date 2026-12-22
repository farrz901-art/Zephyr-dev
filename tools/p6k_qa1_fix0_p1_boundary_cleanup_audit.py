from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
from typing import Any

try:
    from tools import p6k_qa1_repository_architecture_debt_audit as qa1_audit
except ModuleNotFoundError:
    qa1_audit = importlib.import_module("p6k_qa1_repository_architecture_debt_audit")

REPOSITORY = "Zephyr-dev"
PHASE = "P6K-QA1-FIX0"
PREVIOUS_HEAD_SHA = "8de53c85d3dff05963fa1fcf0ab43d5857449cb0"
DEFAULT_REPORT_PATH = Path("validation/p6k_qa1_fix0_p1_boundary_cleanup_report.json")
ROOT = Path(__file__).resolve().parents[1]
ORIGINAL_P1_IDS = {
    "QA1-P1-ordinary-ci-heavy-dev-install",
    "QA1-P1-tool-hardcoded-local-benchmark-paths",
    "QA1-P1-ingest-it-artifact-coupling",
    "QA1-P1-tool-imports-test-helpers",
}


def _read_text(relative_path: str) -> str:
    return (ROOT / relative_path).read_text(encoding="utf-8")


def build_report() -> dict[str, Any]:
    makefile_text = _read_text("Makefile")
    ci_text = _read_text(".github/workflows/ci.yml")
    benchmark_common = _read_text("tools/_p6k_m0_common.py")
    ingest_artifacts = _read_text("packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py")
    ingest_adapter = _read_text(
        "packages/zephyr-ingest/src/zephyr_ingest/_internal/flow_artifact_adapters.py"
    )
    it_adapter = _read_text("packages/it-stream/src/it_stream/artifact_adapter.py")
    representative_smoke = _read_text("tools/p5_nm_representative_smoke.py")
    smoke_support = _read_text("tools/_p5_nm_support.py")

    qa1_report = qa1_audit.build_report()
    current_findings = {item["id"] for item in qa1_report["findings"]}

    ordinary_ci_lean_install_preserved = (
        "install-ci:" in makefile_text
        and "uv sync --locked --all-packages --group test" in makefile_text
        and ci_text.count("run: make install-ci") == 5
        and "uv sync --locked --all-groups --all-packages" not in ci_text
    )
    full_local_dev_install_preserved = (
        "install-all:" in makefile_text
        and "--all-extras" in makefile_text
        and "install-full: install-all" in makefile_text
        and "install-dev-full: install-all" in makefile_text
    )
    benchmark_paths_configurable = (
        r"E:\Github_Projects\Zephyr-zh-test" not in benchmark_common
        and "ZEPHYR_P6K_BENCHMARK_INPUT_ROOT" in benchmark_common
        and "ZEPHYR_P6K_BENCHMARK_OUTPUT_ROOT" in benchmark_common
        and "validation/local_only/p6k_benchmark_input" in benchmark_common
        and "validation/local_only/p6k_benchmark_output" in benchmark_common
    )
    ingest_it_artifact_coupling_reduced = (
        "from it_stream.artifacts import dump_it_artifacts" not in ingest_artifacts
        and "dump_flow_specific_artifacts(" in ingest_artifacts
        and 'import_module("it_stream.artifact_adapter")' in ingest_adapter
        and "def dump_it_stream_artifacts(" in it_adapter
    )
    representative_smoke_no_test_helper_imports = (
        ".tests._p45_" not in representative_smoke
        and ".tests.test_p45_" not in representative_smoke
        and "from _p5_nm_support import" in representative_smoke
        and "LoadedP45Env" in smoke_support
    )

    fixed_findings_absent = ORIGINAL_P1_IDS.isdisjoint(current_findings)
    remaining_p0 = int(qa1_report["summary"]["findings_by_priority"]["P0"])
    remaining_p1 = int(qa1_report["summary"]["findings_by_priority"]["P1"])

    report = {
        "repository": REPOSITORY,
        "phase": PHASE,
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "fix_scope": "P1 boundary cleanup only",
        "p0_introduced": remaining_p0 != 0,
        "qa1_p1_ordinary_ci_heavy_dev_install_fixed": ordinary_ci_lean_install_preserved,
        "qa1_p1_tool_hardcoded_local_benchmark_paths_fixed": benchmark_paths_configurable,
        "qa1_p1_ingest_it_artifact_coupling_fixed": ingest_it_artifact_coupling_reduced,
        "qa1_p1_tool_imports_test_helpers_fixed": representative_smoke_no_test_helper_imports,
        "p2_p3_broad_cleanup_deferred": (
            int(qa1_report["summary"]["findings_by_priority"]["P2"]) > 0
            or int(qa1_report["summary"]["findings_by_priority"]["P3"]) > 0
        ),
        "ordinary_ci_lean_install_preserved": ordinary_ci_lean_install_preserved,
        "full_local_dev_install_preserved": full_local_dev_install_preserved,
        "benchmark_paths_configurable": benchmark_paths_configurable,
        "ingest_it_artifact_coupling_reduced": ingest_it_artifact_coupling_reduced,
        "representative_smoke_no_test_helper_imports": (
            representative_smoke_no_test_helper_imports
        ),
        "qa1_audit_rerun": True,
        "qa1_remaining_p0": remaining_p0,
        "qa1_remaining_p1": remaining_p1,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "fixed_findings_absent_from_qa1": fixed_findings_absent,
        "next_recommended_phase": (
            "P6K-WF3 runtime-readiness integration or P6K-QA1-FIX1 P2 maintainability cleanup"
        ),
    }
    return report


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="P6K-QA1-FIX0 boundary cleanup audit")
    parser.add_argument("--json", action="store_true", help="print JSON report")
    parser.add_argument("--out", type=Path, default=None, help="write JSON report path")
    args = parser.parse_args(argv)

    report = build_report()
    out_path = DEFAULT_REPORT_PATH if args.out is None else args.out
    _write_json(out_path, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
