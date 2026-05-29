from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_pipe5_artifact_registry_lineage_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_pipe5_audit_report_fields() -> None:
    report = audit_mod.build_report()

    assert report["artifact_registry_contracts_added"] is True
    assert report["lineage_policy_added"] is True
    assert report["artifact_registry_store_added"] is True
    assert report["run_lineage_indexer_added"] is True
    assert report["registry_from_source_run_ok"] is True
    assert report["registry_from_source_and_replay_ok"] is True
    assert report["markdown_fake_remote_registry_ok"] is True
    assert report["replay_link_indexed"] is True
    assert report["artifact_registry_written"] is True
    assert report["run_lineage_written"] is True
    assert report["registry_verification_ok"] is True
    assert report["query_artifacts_by_run_ok"] is True
    assert report["query_parents_children_ok"] is True
    assert report["corrupt_registry_rejected"] is True
    assert report["duplicate_ids_rejected"] is True
    assert report["missing_optional_evidence_allowed"] is True
    assert report["network_credentials_live_flags_rejected"] is True
    assert report["deterministic_repeat_ok"] is True


def test_pipe5_audit_main_writes_report_and_optional_artifacts(tmp_path: Path) -> None:
    report_path = tmp_path / "pipe5_report.json"
    out_dir = tmp_path / "pipe5_artifacts"

    exit_code = audit_mod.main(["--out", str(report_path), "--out-dir", str(out_dir)])

    assert exit_code == 0
    assert report_path.exists()
    assert (out_dir / "registry_source" / "artifact_registry.json").exists()
