from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_src2_local_file_partition_boundary_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_src2_audit_report_fields(tmp_path: Path) -> None:
    report = audit_mod.build_report(out_dir=tmp_path / "artifacts")

    assert report["file_artifact_partition_contracts_added"] is True
    assert report["local_file_artifact_reader_added"] is True
    assert report["safe_file_partition_runtime_added"] is True
    assert report["file_partition_to_pipeline_mapper_added"] is True
    assert report["workflow_runtime_added"] is False
    assert report["dag_execution_added"] is False
    assert report["local_txt_file_artifact_ok"] is True
    assert report["local_md_file_artifact_ok"] is True
    assert report["txt_file_partition_to_partition_elements_ok"] is True
    assert report["md_file_partition_to_partition_elements_ok"] is True
    assert report["txt_file_to_pipe2_to_pipe1_demo_ok"] is True
    assert report["md_file_to_pipe2_to_pipe1_demo_ok"] is True
    assert report["file_partition_payload_written"] is True
    assert report["file_partition_manifest_written"] is True


def test_src2_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "src2_report.json"
    artifact_root = tmp_path / "src2_artifacts"

    exit_code = audit_mod.main(
        [
            "--out",
            str(report_path),
            "--out-dir",
            str(artifact_root),
        ]
    )

    assert exit_code == 0
    assert report_path.exists()
    assert (artifact_root / "txt_to_local_vector" / "file_partition_payload.json").exists()
    assert (artifact_root / "txt_to_local_vector" / "pipeline_spec.json").exists()
