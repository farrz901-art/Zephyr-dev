from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_emb1_semantic_embedding_provider_adapter_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_build_report_captures_required_emb1_scenarios(tmp_path: Path) -> None:
    report = audit_mod.build_report(out_dir=tmp_path / "artifacts")

    assert report["embedding_provider_contracts_added"] is True
    assert report["embedding_provider_registry_added"] is True
    assert report["semantic_provider_adapter_added"] is True
    assert report["deterministic_local_preserved"] is True
    assert report["fake_semantic_provider_added"] is True
    assert report["openai_compatible_adapter_added"] is True
    assert report["openai_compatible_live_enabled_by_default"] is False
    assert report["openai_compatible_default_readiness"] is False
    assert report["openai_compatible_config_readiness_without_network"] is True
    assert report["credentials_not_serialized"] is True
    assert report["secret_redaction_ok"] is True
    assert report["deterministic_local_adapter_ok"] is True
    assert report["fake_semantic_adapter_ok"] is True
    assert report["provider_batching_ok"] is True
    assert report["provider_error_mapping_ok"] is True
    assert report["semantic_embedded_chunks_written"] is True
    assert report["semantic_embedding_manifest_written"] is True
    assert report["module_run_receipt_ok"] is True
    assert report["unsupported_artifact_rejected"] is True
    assert report["invalid_config_rejected"] is True
    assert report["tamper_detection_ok"] is True
    assert report["vector_stager_still_runtime_ready"] is True
    assert report["local_vector_destination_still_runtime_ready"] is True
    assert report["remote_vector_destinations_still_not_runtime_ready"] is True
    assert report["compiled_workflow_executable_false"] is True
    assert report["scenario_l_no_execution"] is True


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "emb1_report.json"
    artifacts_dir = tmp_path / "artifacts"

    rc = audit_mod.main(["--json", "--out", str(out_path), "--out-dir", str(artifacts_dir)])

    assert rc == 0
    assert json.loads(out_path.read_text(encoding="utf-8"))["phase"] == "P6K-EMB1"
    assert (artifacts_dir / "deterministic_local" / "embedded_chunks.jsonl").exists()
    assert (artifacts_dir / "fake_semantic" / "embedding_manifest.json").exists()
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-EMB1"
