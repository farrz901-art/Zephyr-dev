from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_arch3_move1_historical_tools_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_move1_audit_report_fields() -> None:
    report = audit_mod.build_report()

    required_keys = {
        "repository",
        "phase",
        "previous_head_sha",
        "audit_tool_added",
        "phase_doc_added",
        "compact_report_added",
        "arch3_plan_present",
        "move0_report_present",
        "candidate_scan_completed",
        "reference_scan_completed",
        "eligible_candidate_count",
        "moved_candidate_count",
        "skipped_candidate_count",
        "blocked_candidate_count",
        "manual_review_candidate_count",
        "noop",
        "active_gate_tools_moved",
        "active_audit_tools_moved",
        "active_maintenance_tools_moved",
        "local_only_tools_moved",
        "referenced_tools_moved",
        "validation_docs_packages_moved",
        "files_deleted",
        "runtime_behavior_changed",
        "dependency_changed",
        "uv_lock_changed",
        "no_bulky_move1_artifacts",
    }

    assert required_keys.issubset(report.keys())
    assert report["repository"] == "Zephyr-dev"
    assert report["phase"] == "P6K-ARCH3-MOVE1"
    assert report["arch3_plan_present"] is True
    assert report["move0_report_present"] is True
    assert report["candidate_scan_completed"] is True
    assert report["reference_scan_completed"] is True
    assert report["active_gate_tools_moved"] is False
    assert report["active_audit_tools_moved"] is False
    assert report["active_maintenance_tools_moved"] is False
    assert report["local_only_tools_moved"] is False
    assert report["referenced_tools_moved"] is False
    assert report["validation_docs_packages_moved"] is False
    assert report["files_deleted"] is False
    assert report["runtime_behavior_changed"] is False
    assert report["dependency_changed"] is False
    assert report["uv_lock_changed"] is False
    assert report["no_bulky_move1_artifacts"] is True
    if report["eligible_candidate_count"] == 0:
        assert report["noop"] is True


def test_move1_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "move1_report.json"

    exit_code = audit_mod.main(["--json", "--out", str(report_path)])

    assert exit_code == 0
    assert report_path.exists()
    payload = json.loads(report_path.read_text(encoding="utf-8"))
    assert payload["candidate_scan_completed"] is True
