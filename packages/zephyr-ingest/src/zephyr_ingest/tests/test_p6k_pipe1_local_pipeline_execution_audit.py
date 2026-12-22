from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_pipe1_local_pipeline_execution_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_pipe1_audit_report_fields(tmp_path: Path) -> None:
    report = audit_mod.build_report(out_dir=tmp_path / "artifacts")

    assert report["pipeline_execution_contracts_added"] is True
    assert report["local_pipeline_executor_added"] is True
    assert report["workflow_runtime_added"] is False
    assert report["dag_execution_added"] is False
    assert report["pipeline_a_deterministic_local_to_local_vector_ok"] is True
    assert report["pipeline_b_fake_semantic_to_fake_remote_vector_ok"] is True
    assert report["pipeline_c_partition_elements_to_local_vector_ok_or_deferred"] is True
    assert report["invalid_step_chain_rejected"] is True
    assert report["unsupported_runtime_rejected"] is True
    assert report["hidden_compensation_rejected"] is True
    assert report["fail_fast_behavior_ok"] is True
    assert report["deterministic_repeat_ok"] is True
    assert report["live_provider_destination_rejected_by_default"] is True
    assert report["pipeline_manifest_written"] is True
    assert report["pipeline_result_written"] is True
    assert report["step_results_written"] is True
    assert report["artifact_hashes_deterministic"] is True
    assert report["compiled_workflow_executable_changed"] is False


def test_pipe1_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "pipe1_report.json"
    artifact_root = tmp_path / "pipe1_artifacts"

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
    assert (
        artifact_root / "deterministic_local_to_local_vector" / "pipeline_manifest.json"
    ).exists()
