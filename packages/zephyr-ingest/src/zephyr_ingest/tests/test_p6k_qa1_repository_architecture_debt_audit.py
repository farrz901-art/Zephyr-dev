from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_qa1_repository_architecture_debt_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_build_report_has_required_shape() -> None:
    report = audit_mod.build_report()

    assert report["phase"] == "P6K-QA1"
    assert report["audit_only"] is True
    assert report["runtime_behavior_changed"] is False
    assert report["dependency_changed"] is False
    assert report["uv_lock_changed"] is False
    assert report["base_changed"] is False
    assert report["commercial_logic_added"] is False
    assert "summary" in report
    assert "findings" in report
    assert "positive_controls" in report
    assert report["summary"]["total_files_scanned"] > 0
    assert report["summary"]["python_files_scanned"] > 0
    assert "findings_by_priority" in report["summary"]
    assert "findings_by_category" in report["summary"]

    for finding in report["findings"]:
        assert {
            "id",
            "priority",
            "category",
            "title",
            "evidence_paths",
            "evidence_summary",
            "why_it_matters",
            "recommended_action",
            "suggested_phase",
            "safe_to_fix_now",
        } <= set(finding)

    assert report["positive_controls"]["rule_based_chunker_runtime_in_uns_stream"] is True
    assert report["positive_controls"]["core_rule_based_chunker_wrapper_only"] is True
    assert report["positive_controls"]["wf2_compiled_plan_executable_false"] is True
    assert "ordinary_ci_excludes_live_p45" in report["positive_controls"]


def test_p2_representative_runtime_seam_is_not_destination_or_import_debt() -> None:
    report = audit_mod.build_report()
    blocked_ids = {
        "QA1-P0-destination-hidden-compensation",
        "QA1-P1-cross-package-runtime-import-boundary",
    }

    for finding in report["findings"]:
        assert finding["id"] not in blocked_ids
        assert (
            "packages/zephyr-ingest/src/zephyr_ingest/_internal/"
            "phase2_uns_representative_runtime.py" not in finding["evidence_paths"]
        )


def test_main_writes_validation_report(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    out_path = tmp_path / "qa1_report.json"

    rc = audit_mod.main(["--json", "--out", str(out_path)])

    assert rc == 0
    payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert payload["phase"] == "P6K-QA1"
    assert payload["audit_only"] is True
    assert payload["positive_controls"]["ordinary_ci_excludes_live_p45"] in {True, False}
    rendered = json.loads(capsys.readouterr().out)
    assert rendered["phase"] == "P6K-QA1"
