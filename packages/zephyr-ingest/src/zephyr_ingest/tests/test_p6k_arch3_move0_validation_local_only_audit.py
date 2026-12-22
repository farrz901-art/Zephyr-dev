from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_arch3_move0_validation_local_only_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_move0_audit_report_fields() -> None:
    report = audit_mod.build_report()

    required_keys = {
        "repository",
        "phase",
        "previous_head_sha",
        "audit_tool_added",
        "phase_doc_added",
        "compact_report_added",
        "arch3_plan_present",
        "candidate_scan_completed",
        "reference_scan_completed",
        "eligible_candidate_count",
        "moved_candidate_count",
        "skipped_candidate_count",
        "blocked_candidate_count",
        "manual_review_candidate_count",
        "noop",
        "active_compact_reports_moved",
        "release_evidence_moved",
        "compatibility_reports_moved",
        "referenced_artifacts_moved",
        "files_deleted",
        "runtime_behavior_changed",
        "dependency_changed",
        "uv_lock_changed",
        "no_bulky_move0_artifacts",
    }

    assert required_keys.issubset(report.keys())
    assert report["repository"] == "Zephyr-dev"
    assert report["phase"] == "P6K-ARCH3-MOVE0"
    assert report["arch3_plan_present"] is True
    assert report["candidate_scan_completed"] is True
    assert report["reference_scan_completed"] is True
    assert report["active_compact_reports_moved"] is False
    assert report["release_evidence_moved"] is False
    assert report["compatibility_reports_moved"] is False
    assert report["referenced_artifacts_moved"] is False
    assert report["files_deleted"] is False
    assert report["runtime_behavior_changed"] is False
    assert report["dependency_changed"] is False
    assert report["uv_lock_changed"] is False
    assert report["no_bulky_move0_artifacts"] is True
    if report["eligible_candidate_count"] == 0:
        assert report["noop"] is True


def test_move0_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "move0_report.json"

    exit_code = audit_mod.main(["--json", "--out", str(report_path)])

    assert exit_code == 0
    assert report_path.exists()
    payload = json.loads(report_path.read_text(encoding="utf-8"))
    assert payload["candidate_scan_completed"] is True
