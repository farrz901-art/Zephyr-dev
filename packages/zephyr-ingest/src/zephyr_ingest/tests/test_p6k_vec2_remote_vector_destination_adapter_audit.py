from __future__ import annotations

import json
from pathlib import Path

import pytest
from tools import p6k_vec2_remote_vector_destination_adapter_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_build_report_captures_required_vec2_scenarios(tmp_path: Path) -> None:
    report = audit_mod.build_report(out_dir=tmp_path / "artifacts")

    assert report["remote_vector_destination_contracts_added"] is True
    assert report["remote_vector_destination_registry_added"] is True
    assert report["fake_remote_vector_adapter_added"] is True
    assert report["weaviate_compatible_adapter_added"] is True
    assert report["weaviate_compatible_live_enabled_by_default"] is False
    assert report["weaviate_compatible_default_readiness"] is False
    assert report["weaviate_compatible_config_readiness_without_network"] is True
    assert report["weaviate_compatible_stub_write_ok"] is True
    assert report["remote_vector_request_builder_ok"] is True
    assert report["remote_vector_response_parser_ok"] is True
    assert report["fake_remote_vector_write_ok"] is True
    assert report["remote_batching_ok"] is True
    assert report["remote_partial_failure_mapping_ok"] is True
    assert report["credentials_not_serialized"] is True
    assert report["secret_redaction_ok"] is True
    assert report["destination_rejects_partition_elements"] is True
    assert report["destination_rejects_chunks"] is True
    assert report["destination_rejects_embedded_chunks"] is True


def test_audit_main_writes_json_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_path = tmp_path / "vec2_report.json"

    rc = audit_mod.main(
        ["--json", "--out", str(out_path), "--out-dir", str(tmp_path / "artifacts")]
    )

    assert rc == 0
    assert json.loads(out_path.read_text(encoding="utf-8"))["phase"] == "P6K-VEC2"
    captured = capsys.readouterr()
    assert json.loads(captured.out)["phase"] == "P6K-VEC2"
