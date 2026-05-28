from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_arch3_artifact_quarantine_plan_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_arch3_audit_report_fields() -> None:
    report = audit_mod.build_report()

    required_keys = {
        "repository",
        "phase",
        "previous_head_sha",
        "audit_tool_added",
        "quarantine_plan_doc_added",
        "phase_doc_added",
        "compact_report_added",
        "arch1_package_map_present",
        "arch2_lifecycle_policy_present",
        "arch6_output_policy_present",
        "no_files_moved",
        "no_files_deleted",
        "no_files_renamed",
        "no_bulky_arch3_artifacts",
        "quarantine_targets_defined",
        "risk_levels_defined",
        "reference_impact_scan_defined",
        "future_move_groups_defined",
        "blocked_items_defined",
        "manual_review_items_defined",
        "candidate_target_counts",
        "risk_level_counts",
        "tools_candidate_counts",
        "validation_candidate_counts",
        "docs_candidate_counts",
    }

    assert required_keys.issubset(report.keys())
    assert report["repository"] == "Zephyr-dev"
    assert report["phase"] == "P6K-ARCH3"
    assert report["arch1_package_map_present"] is True
    assert report["arch2_lifecycle_policy_present"] is True
    assert report["arch6_output_policy_present"] is True
    assert report["no_files_moved"] is True
    assert report["no_files_deleted"] is True
    assert report["no_files_renamed"] is True
    assert report["no_bulky_arch3_artifacts"] is True
    assert report["quarantine_targets_defined"] is True
    assert report["risk_levels_defined"] is True
    assert report["reference_impact_scan_defined"] is True
    assert report["future_move_groups_defined"] is True
    assert report["blocked_items_defined"] is True
    assert report["manual_review_items_defined"] is True
    assert isinstance(report["candidate_target_counts"], dict)
    assert isinstance(report["risk_level_counts"], dict)
    assert isinstance(report["tools_candidate_counts"], dict)


def test_arch3_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "arch3_report.json"

    exit_code = audit_mod.main(["--json", "--out", str(report_path)])

    assert exit_code == 0
    assert report_path.exists()
