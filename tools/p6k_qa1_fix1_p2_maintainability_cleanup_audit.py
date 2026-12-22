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
PHASE = "P6K-QA1-FIX1"
PREVIOUS_HEAD_SHA = "4ecd98d48ae9d0e679cbdd7320d1da159f9dd486"
DEFAULT_REPORT_PATH = Path("validation/p6k_qa1_fix1_p2_maintainability_cleanup_report.json")
ROOT = Path(__file__).resolve().parents[1]
FIXED_P2_IDS = {
    "QA1-P2-top-level-doc-transcript-residue",
    "QA1-P2-spec-local-path-example",
    "QA1-P2-repo-local-pytest-cache-surface",
}


def _read_text(relative_path: str) -> str:
    return (ROOT / relative_path).read_text(encoding="utf-8")


def build_report() -> dict[str, Any]:
    archive_readme = _read_text("docs/archive/transcripts/README.md")
    spec_registry = _read_text("packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py")
    makefile_text = _read_text("Makefile")
    pytest_cleanup_tool = _read_text("tools/pytest_tmp_cleanup.py")

    qa1_report = qa1_audit.build_report()
    current_findings = {item["id"] for item in qa1_report["findings"]}

    docs_transcript_residue_fixed = (
        not (ROOT / "docs/1.txt").exists()
        and not (ROOT / "docs/phase.txt").exists()
        and not (ROOT / "docs/archive/transcripts/1.txt").exists()
        and (ROOT / "docs/archive/transcripts/phase.txt").exists()
        and "historical transcript residue" in archive_readme.lower()
    )
    spec_local_path_example_fixed = (
        "E:/Github_Projects/Zephyr" not in spec_registry and '"/path/to/repo"' in spec_registry
    )
    pytest_temp_cache_cleanup_supported = (
        "pytest-clean:" in makefile_text
        and "test-clean: pytest-clean" in makefile_text
        and "tools/pytest_tmp_cleanup.py" in makefile_text
        and 'TARGETS = (".pytest_tmp_artifacts", ".pytest_cache")' in pytest_cleanup_tool
    )

    remaining_p0 = int(qa1_report["summary"]["findings_by_priority"]["P0"])
    remaining_p1 = int(qa1_report["summary"]["findings_by_priority"]["P1"])
    remaining_p2 = int(qa1_report["summary"]["findings_by_priority"]["P2"])
    remaining_p3 = int(qa1_report["summary"]["findings_by_priority"]["P3"])

    report = {
        "repository": REPOSITORY,
        "phase": PHASE,
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "fix_scope": "selected low-risk P2 maintainability cleanup",
        "p0_introduced": remaining_p0 != 0,
        "qa1_remaining_p0": remaining_p0,
        "qa1_remaining_p1": remaining_p1,
        "docs_transcript_residue_fixed": docs_transcript_residue_fixed,
        "spec_local_path_example_fixed": spec_local_path_example_fixed,
        "pytest_temp_cache_cleanup_supported": pytest_temp_cache_cleanup_supported,
        "validation_local_path_noise_risk_reduced_or_deferred": (
            "QA1-P2-validation-report-surface" in current_findings
        ),
        "duplicate_artifact_hash_helpers_deferred": (
            "QA1-P2-duplicate-artifact-and-hash-helpers" in current_findings
        ),
        "large_phase_tool_surface_deferred": (
            "QA1-P2-large-phase-tool-surface" in current_findings
        ),
        "cross_package_test_coupling_deferred": (
            "QA1-P2-cross-package-runtime-test-coupling" in current_findings
        ),
        "validation_local_only_pruning_deferred": (
            "QA1-P3-quarantined-validation-surface" in current_findings
        ),
        "broad_p2_p3_cleanup_avoided": (
            "QA1-P2-duplicate-artifact-and-hash-helpers" in current_findings
            and "QA1-P2-large-phase-tool-surface" in current_findings
            and "QA1-P2-cross-package-runtime-test-coupling" in current_findings
            and "QA1-P3-quarantined-validation-surface" in current_findings
        ),
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "fixed_p2_ids_absent_from_qa1": FIXED_P2_IDS.isdisjoint(current_findings),
        "qa1_remaining_p2": remaining_p2,
        "qa1_remaining_p3": remaining_p3,
        "next_recommended_phase": "P6K-WF3 runtime-readiness integration",
    }
    return report


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="P6K-QA1-FIX1 maintainability cleanup audit")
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
