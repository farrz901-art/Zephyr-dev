from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_uns2_s2_5_core_uns_boundary_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_build_report_captures_uns2_s2_5_required_facts(tmp_path: Path) -> None:
    report = audit_mod.build_report(artifact_root=tmp_path / "artifacts")

    assert report["core_uns_boundary_refactor_completed"] is True
    assert report["chunk_contracts_remain_in_core"] is True
    assert report["rule_based_chunker_runtime_moved_to_uns_stream"] is True
    assert report["uns_stream_chunking_package_added"] is True
    assert report["core_rule_based_chunker_wrapper_only"] is True
    assert report["core_runtime_algorithm_removed"] is True
    assert report["s2_behavior_preserved"] is True
    assert report["chunks_jsonl_format_preserved"] is True
    assert report["chunk_manifest_format_preserved"] is True
    assert report["chunk_ids_deterministic"] is True
    assert report["chunks_sha256_deterministic"] is True
    assert report["module_run_receipt_preserved"] is True
    assert report["by_character_runtime_ok"] is True
    assert report["by_page_runtime_ok"] is True
    assert report["by_title_runtime_ok"] is True
    assert report["by_title_no_title_fallback_ok"] is True
    assert report["similarity_still_deferred"] is True
    assert report["contextual_chunker_still_deferred"] is True
    assert report["table_merging_still_deferred"] is True
    assert report["vector_destination_still_rejects_partition_elements"] is True
    assert report["compiled_workflow_executable_changed"] is False


def test_audit_main_writes_json_and_example_artifacts(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    report_path = tmp_path / "boundary_report.json"
    artifact_root = tmp_path / "boundary_artifacts"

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
    assert json.loads(report_path.read_text(encoding="utf-8"))["phase"] == "P6K-UNS2-S2.5"
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-UNS2-S2.5"
    assert (artifact_root / "s2_audit" / "by_character" / "chunks.jsonl").exists()
    assert (artifact_root / "deterministic_a" / "chunk_manifest.json").exists()
