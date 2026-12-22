from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_ch1_chunking_strategy_registry_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_ch1_audit_report_fields() -> None:
    report = audit_mod.build_report()

    assert report["chunking_strategy_contracts_added"] is True
    assert report["chunking_strategy_policy_added"] is True
    assert report["uns_chunking_strategy_registry_added"] is True
    assert report["runtime_ready_rule_based_strategies"] == [
        "by_title",
        "by_character",
        "by_page",
        "layout_aware",
    ]
    assert report["registry_verification_ok"] is True
    assert report["by_title_resolution_ok"] is True
    assert report["by_character_resolution_ok"] is True
    assert report["by_page_resolution_ok"] is True
    assert report["deferred_similarity_rejected"] is True
    assert report["deferred_contextual_rejected"] is True
    assert report["deferred_table_merging_rejected"] is True
    assert report["model_required_rejected_without_allowance"] is True
    assert report["embedding_required_rejected_without_allowance"] is True
    assert report["network_required_rejected_without_allowance"] is True
    assert report["unsupported_input_artifact_rejected"] is True
    assert report["placement_metadata_ok"] is True
    assert report["rule_based_runtime_compatibility"] is True


def test_ch1_audit_main_writes_report(tmp_path: Path) -> None:
    report_path = tmp_path / "ch1_report.json"

    exit_code = audit_mod.main(["--out", str(report_path), "--json"])

    assert exit_code == 0
    assert report_path.exists()
