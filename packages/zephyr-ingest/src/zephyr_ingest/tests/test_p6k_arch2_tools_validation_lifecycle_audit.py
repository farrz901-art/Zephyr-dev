from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_arch2_tools_validation_lifecycle_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_arch2_audit_report_fields() -> None:
    report = audit_mod.build_report()

    required_keys = {
        "repository",
        "phase",
        "previous_head_sha",
        "audit_tool_added",
        "lifecycle_policy_doc_added",
        "phase_doc_added",
        "compact_report_added",
        "arch1_package_map_present",
        "arch6_output_policy_present",
        "tools_lifecycle_policy_defined",
        "validation_lifecycle_policy_defined",
        "docs_lifecycle_policy_defined",
        "no_files_moved",
        "no_files_deleted",
        "no_bulky_arch2_artifacts",
        "tools_classification_counts",
        "validation_classification_counts",
        "docs_classification_counts",
        "recommended_arch3_plan_defined",
    }

    assert required_keys.issubset(report.keys())
    assert report["repository"] == "Zephyr-dev"
    assert report["phase"] == "P6K-ARCH2"
    assert report["arch1_package_map_present"] is True
    assert report["arch6_output_policy_present"] is True
    assert report["tools_lifecycle_policy_defined"] is True
    assert report["validation_lifecycle_policy_defined"] is True
    assert report["docs_lifecycle_policy_defined"] is True
    assert report["no_files_moved"] is True
    assert report["no_files_deleted"] is True
    assert report["no_bulky_arch2_artifacts"] is True
    assert isinstance(report["tools_classification_counts"], dict)
    assert isinstance(report["validation_classification_counts"], dict)
    assert isinstance(report["docs_classification_counts"], dict)


def test_arch2_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "arch2_report.json"

    exit_code = audit_mod.main(["--json", "--out", str(report_path)])

    assert exit_code == 0
    assert report_path.exists()
