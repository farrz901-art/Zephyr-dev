from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_pipe4_workflow_run_replay_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_pipe4_audit_report_fields() -> None:
    report = audit_mod.build_report()

    assert report["workflow_run_replay_contracts_added"] is True
    assert report["manifest_store_added"] is True
    assert report["replay_runner_added"] is True
    assert report["resume_decision_added"] is True
    assert report["controlled_run_spec_persisted"] is True
    assert report["manifest_store_read_ok"] is True
    assert report["manifest_verification_ok"] is True
    assert report["evidence_bundle_ok"] is True
    assert report["direct_chunks_local_vector_replay_ok"] is True
    assert report["markdown_fake_remote_replay_ok"] is True
    assert report["resume_partial_decision_only_ok"] is True
    assert report["deterministic_repeat_ok"] is True


def test_pipe4_audit_main_writes_report_and_optional_artifacts(tmp_path: Path) -> None:
    report_path = tmp_path / "pipe4_report.json"
    out_dir = tmp_path / "pipe4_artifacts"

    exit_code = audit_mod.main(["--out", str(report_path), "--out-dir", str(out_dir)])

    assert exit_code == 0
    assert report_path.exists()
    assert (out_dir / "direct_source" / "controlled_workflow_manifest.json").exists()
