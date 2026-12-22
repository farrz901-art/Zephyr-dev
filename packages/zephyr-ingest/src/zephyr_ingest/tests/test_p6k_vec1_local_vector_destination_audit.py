from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_vec1_local_vector_destination_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_build_report_captures_required_vec1_scenarios(tmp_path: Path) -> None:
    report = audit_mod.build_report(out_dir=tmp_path / "artifacts")

    assert report["local_vector_destination_runtime_added"] is True
    assert report["local_vector_destination_contracts_added"] is True
    assert report["live_vector_db_runtime_added"] is False
    assert report["local_vector_index_written"] is True
    assert report["local_vector_destination_manifest_written"] is True
    assert report["destination_write_result_ok"] is True
    assert report["idempotent_upsert_ok"] is True
    assert report["allow_overwrite_false_skips_existing"] is True
    assert report["local_index_sha256_deterministic"] is True
    assert report["point_ids_preserved"] is True
    assert report["vector_payload_ids_preserved"] is True
    assert report["tamper_detection_ok"] is True
    assert report["unsupported_artifact_rejected"] is True
    assert report["invalid_config_rejected"] is True
    assert report["secret_guard_ok"] is True
    assert report["local_vector_destination_runtime_ready"] is True
    assert report["remote_vector_destinations_not_runtime_ready"] is True
    assert report["local_vector_path_static_planning_ready"] is True
    assert report["remote_vector_path_not_live_ready"] is True
    assert report["compiled_workflow_executable_false"] is True
    assert report["destination_rejects_partition_elements"] is True
    assert report["destination_rejects_chunks"] is True
    assert report["destination_rejects_embedded_chunks"] is True


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "vec1_report.json"

    rc = audit_mod.main(
        ["--json", "--out", str(out_path), "--out-dir", str(tmp_path / "artifacts")]
    )

    assert rc == 0
    assert json.loads(out_path.read_text(encoding="utf-8"))["phase"] == "P6K-VEC1"
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-VEC1"
