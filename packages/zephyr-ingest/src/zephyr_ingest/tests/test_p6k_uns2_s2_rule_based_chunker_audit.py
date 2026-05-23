from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_uns2_s2_rule_based_chunker_audit as audit_mod


def test_build_report_captures_uns2_s2_required_facts(tmp_path: Path) -> None:
    report = audit_mod.build_report(artifact_root=tmp_path / "artifacts")

    assert report["chunk_contracts_added"] is True
    assert report["rule_based_chunker_runtime_added"] is True
    assert report["chunker_runtime_added"] is True
    assert report["embedder_runtime_added"] is True
    assert report["embedder_still_not_runtime_ready"] is False
    assert report["vector_stager_runtime_added"] is False
    assert report["by_character_runtime_ok"] is True
    assert report["by_page_runtime_ok"] is True
    assert report["by_title_runtime_ok"] is True
    assert report["by_title_no_title_fallback_ok"] is True
    assert report["chunks_jsonl_written"] is True
    assert report["chunk_manifest_written"] is True
    assert report["chunk_ids_deterministic"] is True
    assert report["chunks_sha256_deterministic"] is True
    assert report["module_run_receipt_ok"] is True
    assert report["tamper_detection_ok"] is True
    assert report["unsupported_artifact_rejected"] is True
    assert report["invalid_config_rejected"] is True
    assert report["chunker_registry_runtime_ready"] is True
    assert report["vector_destination_still_rejects_partition_elements"] is True
    assert report["wf2_compiled_plan_executable_false"] is True


def test_audit_main_writes_json_and_example_artifacts(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    report_path = tmp_path / "chunker_report.json"
    artifact_root = tmp_path / "chunker_artifacts"

    rc = audit_mod.main(
        [
            "--json",
            "--out",
            str(report_path),
            "--out-dir",
            str(artifact_root),
        ]
    )

    assert rc == 0
    assert json.loads(report_path.read_text(encoding="utf-8"))["phase"] == "P6K-UNS2-S2"
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-UNS2-S2"
    assert (artifact_root / "by_character" / "chunks.jsonl").exists()
    assert (artifact_root / "by_page" / "chunk_manifest.json").exists()
