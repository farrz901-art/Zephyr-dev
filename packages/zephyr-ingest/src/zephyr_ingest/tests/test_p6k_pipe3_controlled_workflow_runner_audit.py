from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_pipe3_controlled_workflow_runner_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_pipe3_audit_report_fields() -> None:
    report = audit_mod.build_report()

    assert report["controlled_workflow_runner_contracts_added"] is True
    assert report["controlled_workflow_runner_added"] is True
    assert report["full_workflow_runtime_added"] is False
    assert report["dag_execution_added"] is False
    assert report["direct_chunks_to_local_vector_ok"] is True
    assert report["inline_chunks_to_fake_remote_vector_ok"] is True
    assert report["inline_partition_elements_to_local_vector_ok"] is True
    assert report["local_txt_file_partition_to_local_vector_ok"] is True
    assert report["local_md_file_partition_to_fake_remote_vector_ok"] is True
    assert report["controlled_manifest_written"] is True
    assert report["controlled_result_written"] is True


def test_pipe3_audit_main_writes_report_and_optional_artifacts(tmp_path: Path) -> None:
    report_path = tmp_path / "pipe3_report.json"
    out_dir = tmp_path / "pipe3_artifacts"

    exit_code = audit_mod.main(["--out", str(report_path), "--out-dir", str(out_dir)])

    assert exit_code == 0
    assert report_path.exists()
    assert (
        out_dir / "direct_chunks_to_local_vector" / "controlled_workflow_manifest.json"
    ).exists()
