from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_qa1_fix1_p2_maintainability_cleanup_audit as fix1_audit
from tools import p6k_qa1_repository_architecture_debt_audit as qa1_audit

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_fix1_audit_report_shape_and_selected_p2_cleanup() -> None:
    report = fix1_audit.build_report()

    assert report["phase"] == "P6K-QA1-FIX1"
    assert report["fix_scope"] == "selected low-risk P2 maintainability cleanup"
    assert report["p0_introduced"] is False
    assert report["qa1_remaining_p0"] == 0
    assert report["qa1_remaining_p1"] == 0
    assert report["docs_transcript_residue_fixed"] is True
    assert report["spec_local_path_example_fixed"] is True
    assert report["pytest_temp_cache_cleanup_supported"] is True
    assert report["validation_local_path_noise_risk_reduced_or_deferred"] is True
    assert report["duplicate_artifact_hash_helpers_deferred"] is True
    assert report["large_phase_tool_surface_deferred"] is True
    assert report["cross_package_test_coupling_deferred"] is True
    assert report["validation_local_only_pruning_deferred"] is True
    assert report["broad_p2_p3_cleanup_avoided"] is True
    assert report["dependency_changed"] is False
    assert report["uv_lock_changed"] is False
    assert report["runtime_behavior_changed"] is False
    assert report["base_changed"] is False
    assert report["commercial_logic_added"] is False
    assert report["fixed_p2_ids_absent_from_qa1"] is True

    qa1_report = qa1_audit.build_report()
    finding_ids = {item["id"] for item in qa1_report["findings"]}
    assert "QA1-P2-top-level-doc-transcript-residue" not in finding_ids
    assert "QA1-P2-spec-local-path-example" not in finding_ids
    assert "QA1-P2-repo-local-pytest-cache-surface" not in finding_ids
    assert "QA1-P2-validation-report-surface" in finding_ids


def test_fix1_audit_main_writes_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "fix1_report.json"

    rc = fix1_audit.main(["--json", "--out", str(out_path)])

    assert rc == 0
    payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert payload["phase"] == "P6K-QA1-FIX1"
    assert payload["qa1_remaining_p1"] == 0
    rendered = json.loads(capsys.readouterr().out)
    assert rendered["phase"] == "P6K-QA1-FIX1"


def test_fix1_active_docs_root_is_cleaned() -> None:
    assert not Path("docs/1.txt").exists()
    assert not Path("docs/phase.txt").exists()
    assert not Path("docs/archive/transcripts/1.txt").exists()
    assert Path("docs/archive/transcripts/phase.txt").exists()


def test_fix1_spec_registry_uses_neutral_example_path() -> None:
    registry_text = Path("packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py").read_text(
        encoding="utf-8"
    )

    assert "Github_Projects/Zephyr" not in registry_text
    assert '"/path/to/repo"' in registry_text


def test_fix1_makefile_exposes_pytest_cleanup_target() -> None:
    makefile_text = Path("Makefile").read_text(encoding="utf-8")
    cleanup_tool = Path("tools/pytest_tmp_cleanup.py").read_text(encoding="utf-8")

    assert "pytest-clean:" in makefile_text
    assert "test-clean: pytest-clean" in makefile_text
    assert "tools/pytest_tmp_cleanup.py" in makefile_text
    assert 'TARGETS = (".pytest_tmp_artifacts", ".pytest_cache")' in cleanup_tool
