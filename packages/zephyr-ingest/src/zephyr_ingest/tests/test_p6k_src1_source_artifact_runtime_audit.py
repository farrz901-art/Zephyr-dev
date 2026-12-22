from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_src1_source_artifact_runtime_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_src1_audit_report_fields(tmp_path: Path) -> None:
    report = audit_mod.build_report(out_dir=tmp_path / "artifacts")

    assert report["source_artifact_contracts_added"] is True
    assert report["source_artifact_runtime_added"] is True
    assert report["source_to_pipeline_mapper_added"] is True
    assert report["workflow_runtime_added"] is False
    assert report["dag_execution_added"] is False
    assert report["source_connector_platform_added"] is False
    assert report["local_text_file_to_text_documents_ok"] is True
    assert report["inline_text_documents_ok"] is True
    assert report["inline_partition_elements_ok"] is True
    assert report["inline_chunks_ok"] is True
    assert report["existing_chunk_records_to_chunks_ok"] is True
    assert report["existing_vector_records_preserved_not_partitioned"] is True
    assert report["existing_vector_pipeline_mapping_deferred"] is True
    assert report["safe_source_to_pipe2_to_pipe1_demo_ok"] is True
    assert report["source_artifact_payload_written"] is True
    assert report["source_artifact_manifest_written"] is True


def test_src1_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "src1_report.json"
    artifact_root = tmp_path / "src1_artifacts"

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
    assert (artifact_root / "local_text_file" / "source_artifact_payload.json").exists()
    assert (artifact_root / "local_text_file" / "pipeline_spec.json").exists()
