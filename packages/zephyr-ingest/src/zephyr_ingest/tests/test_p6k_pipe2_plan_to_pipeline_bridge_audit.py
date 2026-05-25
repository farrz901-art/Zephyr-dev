from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_pipe2_plan_to_pipeline_bridge_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_pipe2_audit_report_fields(tmp_path: Path) -> None:
    report = audit_mod.build_report(out_dir=tmp_path / "artifacts")

    assert report["pipeline_bridge_contracts_added"] is True
    assert report["plan_to_pipeline_bridge_added"] is True
    assert report["workflow_runtime_added"] is False
    assert report["dag_execution_added"] is False
    assert report["bridge_a_chunks_to_local_vector_spec_ok"] is True
    assert report["bridge_b_chunks_to_fake_remote_vector_spec_ok"] is True
    assert report["bridge_c_partition_elements_to_local_vector_spec_ok"] is True
    assert report["bridge_d_source_partition_requirement_rejected"] is True
    assert report["bridge_e_live_provider_destination_rejected"] is True
    assert report["bridge_f_not_runtime_ready_destination_rejected"] is True
    assert report["bridge_g_invalid_module_chain_rejected"] is True
    assert report["bridge_h_hidden_compensation_rejected"] is True
    assert report["bridge_i_deterministic_spec_ok"] is True
    assert report["bridge_j_compiled_workflow_non_executable"] is True
    assert report["bridge_k_generated_spec_execution_ok"] is True
    assert report["pipeline_spec_written"] is True
    assert report["pipeline_manifest_written"] is True
    assert report["pipeline_result_written"] is True


def test_pipe2_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "pipe2_report.json"
    artifact_root = tmp_path / "pipe2_artifacts"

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
    assert (artifact_root / "generated_chunks_to_local_vector" / "pipeline_spec.json").exists()
