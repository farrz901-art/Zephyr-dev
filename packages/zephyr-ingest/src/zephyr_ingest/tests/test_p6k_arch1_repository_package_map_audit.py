from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_arch1_repository_package_map_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_arch1_audit_report_fields() -> None:
    report = audit_mod.build_report()

    required_keys = {
        "repository",
        "phase",
        "previous_head_sha",
        "audit_tool_added",
        "package_map_doc_added",
        "phase_doc_added",
        "runtime_behavior_changed",
        "dependency_changed",
        "uv_lock_changed",
        "base_changed",
        "commercial_logic_added",
        "external_reference_repos_optional",
        "external_reference_comparison_status",
        "package_ownership_map_defined",
        "naming_convention_defined",
        "epic_map_included",
        "transform_enrich_semantics_corrected",
        "it_stream_vector_bridge_rule_defined",
        "tools_lifecycle_classification_added",
        "validation_lifecycle_classification_added",
        "docs_lifecycle_classification_added",
        "top_findings",
        "package_ownership_map",
        "naming_convention",
        "epic_map",
    }

    assert required_keys.issubset(report.keys())
    assert report["repository"] == "Zephyr-dev"
    assert report["phase"] == "P6K-ARCH1"
    assert report["audit_tool_added"] is True
    assert report["package_map_doc_added"] is True
    assert report["phase_doc_added"] is True
    assert report["runtime_behavior_changed"] is False
    assert report["dependency_changed"] is False
    assert report["uv_lock_changed"] is False
    assert report["package_ownership_map_defined"] is True
    assert report["naming_convention_defined"] is True
    assert report["epic_map_included"] is True
    assert report["transform_enrich_semantics_corrected"] is True
    assert report["it_stream_vector_bridge_rule_defined"] is True
    assert report["external_reference_comparison_status"] == "skipped"
    assert report["reference_summary"] == []
    assert report["p0_findings"] >= 0


def test_arch1_audit_main_writes_compact_report(tmp_path: Path) -> None:
    report_path = tmp_path / "arch1_report.json"

    exit_code = audit_mod.main(["--json", "--out", str(report_path)])

    assert exit_code == 0
    assert report_path.exists()
