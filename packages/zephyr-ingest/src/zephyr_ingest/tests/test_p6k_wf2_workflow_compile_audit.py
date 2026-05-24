from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_wf2_workflow_compile_audit as audit_mod


def test_build_report_captures_required_wf2_scenarios() -> None:
    report = audit_mod.build_report()

    assert report["scenario_a_uns_to_kafka_compile_ok"] is True
    assert report["scenario_b_it_to_clickhouse_compile_ok"] is True
    assert report["scenario_c_contract_path_reachable_is_true"] is True
    assert report["scenario_c_module_runtime_ready_after_s4"] is True
    assert report["scenario_c_remote_destination_runtime_ready_is_false"] is True
    assert report["scenario_c_runtime_ready_is_false"] is True
    assert report["scenario_c_ok_is_false"] is True
    assert report["scenario_c_executable_is_false"] is True
    assert report["scenario_d_multilane_required_remote_not_runtime_ready"] is True
    assert report["scenario_e_optional_remote_lane_non_blocking"] is True
    assert report["scenario_f_invalid_graph_compile_fails"] is True
    assert report["scenario_g_local_vector_contract_path_reachable_is_true"] is True
    assert report["scenario_g_local_vector_module_runtime_ready_is_true"] is True
    assert report["scenario_g_local_vector_destination_runtime_ready_is_true"] is True
    assert report["scenario_g_local_vector_runtime_ready_is_true"] is True
    assert report["scenario_g_local_vector_ok_is_true"] is True
    assert report["scenario_g_local_vector_executable_is_false"] is True
    assert report["deterministic_workflow_plan_identity"] is True
    assert report["deterministic_compile_identity"] is True
    assert report["save_load_round_trip_ok"] is True
    assert report["tamper_detection_ok"] is True
    assert report["m2_m3_m4_m5_wf1_compatibility_preserved"] is True


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "workflow_compile_report.json"
    artifacts_dir = tmp_path / "artifacts"

    rc = audit_mod.main(["--json", "--out", str(out_path), "--out-dir", str(artifacts_dir)])

    assert rc == 0
    assert json.loads(out_path.read_text(encoding="utf-8"))["phase"] == "P6K-WF2"
    assert (artifacts_dir / "scenario_a" / "workflow_plan.json").exists()
    assert (artifacts_dir / "scenario_c" / "compiled_workflow_plan.json").exists()
    assert (artifacts_dir / "scenario_g" / "compiled_workflow_plan.json").exists()
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-WF2"
