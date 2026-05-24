from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_uns2_s4_vector_stager_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_build_report_captures_required_s4_scenarios(tmp_path: Path) -> None:
    report = audit_mod.build_report(out_dir=tmp_path / "artifacts")

    assert report["vector_payload_contracts_added"] is True
    assert report["vector_stager_runtime_added"] is True
    assert report["vector_db_destination_runtime_added"] is False
    assert report["weaviate_write_added"] is False
    assert report["qdrant_write_added"] is False
    assert report["pinecone_write_added"] is False
    assert report["external_service_added"] is False
    assert report["network_added"] is False
    assert report["model_dependency_added"] is False
    assert report["vector_payload_jsonl_written"] is True
    assert report["vector_payload_manifest_written"] is True
    assert report["vector_payload_ids_deterministic"] is True
    assert report["point_ids_deterministic"] is True
    assert report["vector_payload_sha256_deterministic"] is True
    assert report["module_run_receipt_ok"] is True
    assert report["tamper_detection_ok"] is True
    assert report["unsupported_artifact_rejected"] is True
    assert report["invalid_config_rejected"] is True
    assert report["secret_guard_ok"] is True
    assert report["vector_stager_registry_runtime_ready"] is True
    assert report["chunker_still_runtime_ready"] is True
    assert report["embedder_still_runtime_ready"] is True
    assert report["wf3_vector_path_static_planning_ready"] is False
    assert report["wf3_vector_path_module_ready_but_destination_runtime_missing"] is True
    assert report["compiled_workflow_executable_false"] is True
    assert report["vector_destination_still_rejects_partition_elements"] is True
    assert report["vector_destination_still_rejects_chunks"] is True
    assert report["vector_destination_still_rejects_embedded_chunks_directly"] is True
    assert report["scenario_j_no_runtime_execution"] is True


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "uns2_s4_report.json"
    out_dir = tmp_path / "artifacts"

    rc = audit_mod.main(["--json", "--out", str(out_path), "--out-dir", str(out_dir)])

    assert rc == 0
    payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert payload["phase"] == "P6K-UNS2-S4"
    assert (out_dir / "generic_vector_payload" / "vector_payload.jsonl").exists()
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-UNS2-S4"
