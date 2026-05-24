from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_m5_planning_gate_audit as audit_mod


def test_build_report_captures_required_m5_scenarios() -> None:
    report = audit_mod.build_report()
    scenarios = report["scenarios"]

    assert report["scenario_a_partition_to_kafka_runtime_ok"] is True
    assert report["scenario_b_partition_to_weaviate_rejected"] is True
    assert report["scenario_c_vector_path_static_ready"] is False
    assert report["scenario_c_ok_is_true"] is False
    assert report["scenario_c_module_runtime_ready_is_true"] is True
    assert report["scenario_c_destination_runtime_ready_is_false"] is True
    assert report["scenario_c_runtime_ready_is_true"] is False
    assert report["scenario_c_contract_path_reachable_is_true"] is True
    assert report["scenario_c_chunker_runtime_ready_seen"] is True
    assert report["embedder_runtime_added"] is True
    assert report["scenario_c_embedder_runtime_ready"] is True
    assert report["scenario_c_vector_stager_runtime_ready"] is True
    assert report["scenario_f_partition_to_webhook_auto_insert_dry_run_ok"] is True
    assert report["selected_chunker_runtime_ready_for_chunk_accepting_destination"] is True
    assert report["m2_m3_m4_compatibility_preserved"] is True
    assert scenarios["scenario_c"]["future_modules_required"] == []


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "planning_gate_report.json"

    rc = audit_mod.main(["--json", "--out", str(out_path)])

    assert rc == 0
    assert json.loads(out_path.read_text(encoding="utf-8"))["phase"] == "P6K-M5"
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-M5"
