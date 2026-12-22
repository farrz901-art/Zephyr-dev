from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_m4_contract_alignment_audit as audit_mod


def test_build_report_flags_partition_to_vector_mismatch() -> None:
    report = audit_mod.build_report()
    diagnostics = report["diagnostics"]

    assert report["partition_to_vector_diagnostic_ok"] is True
    assert diagnostics["partition_elements_to_weaviate"]["ok"] is False
    assert diagnostics["partition_elements_to_weaviate"]["missing_modules"] == [
        "chunker",
        "embedder",
        "vector_stager",
    ]
    assert diagnostics["package_event_to_kafka"]["ok"] is True
    assert diagnostics["package_document_to_opensearch"]["ok"] is True
    assert report["m2_m3_compatibility_preserved"] is True


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "contract_alignment_report.json"

    rc = audit_mod.main(["--json", "--out", str(out_path)])

    assert rc == 0
    assert json.loads(out_path.read_text(encoding="utf-8"))["phase"] == "P6K-M4"
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-M4"
