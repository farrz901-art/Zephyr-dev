from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_wf3_runtime_readiness_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_build_report_captures_required_wf3_scenarios() -> None:
    report = audit_mod.build_report()

    assert report["runtime_readiness_contracts_added"] is True
    assert report["runtime_readiness_resolver_added"] is True
    assert report["planning_runtime_readiness_integrated"] is True
    assert report["workflow_runtime_readiness_integrated"] is True
    assert report["compile_runtime_readiness_integrated"] is True
    assert report["chunker_runtime_ready_seen_by_planner"] is True
    assert report["embedder_runtime_added"] is True
    assert report["embedder_still_not_runtime_ready"] is False
    assert report["vector_stager_runtime_ready_seen_by_planner"] is True
    assert report["scenario_a_uns_to_kafka_runtime_ready"] is True
    assert report["scenario_b_it_to_clickhouse_runtime_ready"] is True
    assert report["scenario_c_vector_auto_path_contract_reachable"] is True
    assert report["scenario_c_module_runtime_ready"] is True
    assert report["scenario_c_destination_runtime_ready"] is False
    assert report["scenario_c_vector_auto_path_runtime_ready"] is False
    assert report["scenario_c_vector_auto_path_ok"] is False
    assert report["scenario_c_chunker_not_unimplemented"] is True
    assert report["scenario_c_embedder_runtime_ready"] is True
    assert report["scenario_c_vector_stager_runtime_ready"] is True
    assert report["scenario_c_compiled_executable_false"] is True
    assert report["scenario_d_selected_chunker_no_vector_ready"] is True
    assert report["scenario_e_full_chain_static_ready"] is False
    assert report["scenario_e_full_chain_module_ready_but_destination_runtime_missing"] is True
    assert report["scenario_f_optional_future_lane_non_blocking"] is True
    assert report["scenario_g_missing_runtime_contract_detected"] is True
    assert report["scenario_h_no_runtime_execution"] is True
    assert report["vector_destination_still_rejects_partition_elements"] is True
    assert report["wf2_compile_identity_deterministic"] is True


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "wf3_runtime_readiness_report.json"

    rc = audit_mod.main(["--json", "--out", str(out_path)])

    assert rc == 0
    assert json.loads(out_path.read_text(encoding="utf-8"))["phase"] == "P6K-WF3"
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-WF3"
