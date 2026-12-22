from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_uns2_s0_s1_module_runtime_boundary_audit as audit_mod


def test_build_report_captures_uns2_required_facts() -> None:
    report = audit_mod.build_report()

    assert report["runtime_boundary_audit_completed"] is True
    assert report["module_runtime_contracts_added"] is True
    assert report["module_placement_contracts_added"] is True
    assert report["chunking_strategy_policy_added"] is True
    assert report["placement_diagnostics_added"] is True
    assert report["source_must_be_lane_start"] is True
    assert report["destination_must_be_lane_end"] is True
    assert report["partitioner_after_source_rule"] is True
    assert report["chunker_after_partition_or_enrich_rule"] is True
    assert report["embedder_after_partition_chunk_or_enrich_rule"] is True
    assert report["extract_after_partition_and_after_chunk_or_description_if_present_rule"] is True
    assert report["chunker_first_batch_strategies_declared"] == [
        "by_title",
        "by_character",
        "by_page",
    ]
    assert report["deferred_chunker_strategies"] == [
        "similarity",
        "contextual_chunker",
        "table_merging",
    ]
    assert report["enrichment_modules_deferred"] == [
        "ner",
        "generative_ocr",
        "image_description",
        "table_description",
        "table_to_html",
    ]
    assert report["valid_sequence_diagnostic_ok"] is True
    assert report["invalid_chunker_before_partition_rejected"] is True
    assert report["invalid_destination_not_end_rejected"] is True
    assert report["invalid_extract_before_chunker_rejected"] is True
    assert report["m2_m3_m4_m5_wf1_wf2_compatibility_preserved"] is True


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "module_runtime_boundary_report.json"

    rc = audit_mod.main(["--json", "--out", str(out_path)])

    assert rc == 0
    assert json.loads(out_path.read_text(encoding="utf-8"))["phase"] == "P6K-UNS2-S0-S1"
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-UNS2-S0-S1"
