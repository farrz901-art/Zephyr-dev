from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_arch6_codex_output_budget_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_arch6_audit_report_fields() -> None:
    report = audit_mod.build_report()

    required_keys = {
        "repository",
        "phase",
        "previous_head_sha",
        "audit_tool_added",
        "output_policy_doc_added",
        "phase_doc_added",
        "compact_report_added",
        "tier_policy_defined",
        "tier_0_defined",
        "tier_1_defined",
        "tier_2_defined",
        "tier_3_defined",
        "tier_4_defined",
        "compact_return_format_defined",
        "report_artifact_policy_defined",
        "test_cadence_policy_defined",
        "live_validation_policy_defined",
        "tool_policy_defined",
        "prompt_policy_defined",
        "boundary_task_batching_policy_defined",
        "no_bulky_arch6_artifacts",
        "runtime_behavior_changed",
        "dependency_changed",
        "uv_lock_changed",
        "findings",
    }

    assert required_keys.issubset(report.keys())
    assert report["repository"] == "Zephyr-dev"
    assert report["phase"] == "P6K-ARCH6"
    assert report["tier_policy_defined"] is True
    assert report["tier_0_defined"] is True
    assert report["tier_1_defined"] is True
    assert report["tier_2_defined"] is True
    assert report["tier_3_defined"] is True
    assert report["tier_4_defined"] is True
    assert report["compact_return_format_defined"] is True
    assert report["no_bulky_arch6_artifacts"] is True
    assert report["runtime_behavior_changed"] is False
    assert report["dependency_changed"] is False
    assert report["uv_lock_changed"] is False


def test_arch6_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "arch6_report.json"

    exit_code = audit_mod.main(["--json", "--out", str(report_path)])

    assert exit_code == 0
    assert report_path.exists()
