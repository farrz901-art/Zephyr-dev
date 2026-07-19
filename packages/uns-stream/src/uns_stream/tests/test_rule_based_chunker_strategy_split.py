from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from uns_stream.chunking import rule_based as chunker_mod
from uns_stream.chunking.rule_based import (
    default_chunking_config_v1,
    run_rule_based_chunker_v1,
)
from uns_stream.chunking.strategy_registry import (
    get_chunking_strategy_capability_v1,
    list_deferred_chunking_strategy_ids_v1,
    list_runtime_ready_chunking_strategy_ids_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_p6k_ch2",
        "workflow_id": "wf_p6k_ch2",
        "workflow_plan_id": "wfplan_v1_p6kch2abcdef1234567890",
        "compile_id": "wfcompile_v1_p6kch2abcdef123456",
        "lane_id": "lane_uns",
        "node_id": "node_chunker",
        "module_id": "chunker",
        "pipeline_version": "p6k-ch2",
    }


def _partition_payload() -> dict[str, object]:
    return {
        "elements": [
            {"element_id": "el_1", "type": "Title", "text": "Quarterly Report", "metadata": {}},
            {
                "element_id": "el_2",
                "type": "NarrativeText",
                "text": "Revenue grew steadily across all segments.",
                "metadata": {"page_number": 1},
            },
            {
                "element_id": "el_3",
                "type": "Header",
                "text": "Regional Breakdown",
                "metadata": {"page_number": 2},
            },
            {
                "element_id": "el_4",
                "type": "NarrativeText",
                "text": "Asia Pacific led growth while EMEA remained stable.",
                "metadata": {"page_number": 2},
            },
            {
                "element_id": "el_5",
                "type": "NarrativeText",
                "text": "Appendix material without a page number.",
                "metadata": {},
            },
        ]
    }


def test_ch2_by_character_behavior_is_preserved(tmp_path: Path) -> None:
    payload: dict[str, object] = {
        "elements": [
            {"element_id": "el_1", "type": "NarrativeText", "text": "abcdefghij", "metadata": {}},
            {"element_id": "el_2", "type": "NarrativeText", "text": "klmnopqrst", "metadata": {}},
            {"element_id": "el_3", "type": "NarrativeText", "text": "uvwxyz", "metadata": {}},
        ]
    }

    result = run_rule_based_chunker_v1(
        input_payload=payload,
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=12, overlap_chars=2),
        output_dir=tmp_path / "by_character",
    )

    assert [chunk["text"] for chunk in result["chunks"]] == [
        "abcdefghij\nk",
        "\nklmnopqrst\n",
        "t\nuvwxyz",
    ]
    assert [chunk["chunk_index"] for chunk in result["chunks"]] == [0, 1, 2]
    assert result["chunks"][0]["source"]["source_element_ids"] == ["el_1", "el_2"]
    assert result["manifest"]["strategy"] == "by_character"


def test_ch2_by_page_behavior_is_preserved(tmp_path: Path) -> None:
    result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_page", max_chars=80),
        output_dir=tmp_path / "by_page",
    )

    assert [chunk["source"]["page_number"] for chunk in result["chunks"]] == [1, 2, None]
    first_metadata = result["chunks"][0].get("metadata")
    assert first_metadata is not None
    assert first_metadata["page_group_index"] == 0
    assert first_metadata["strategy_detail"] == "by_page_group"
    assert result["manifest"].get("metadata") == {"page_numbers": [1, 2, None]}


def test_ch2_by_title_behavior_and_fallback_are_preserved(tmp_path: Path) -> None:
    titled = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=80),
        output_dir=tmp_path / "by_title",
    )
    fallback = run_rule_based_chunker_v1(
        input_payload={
            "elements": [
                {
                    "element_id": "el_f1",
                    "type": "NarrativeText",
                    "text": "abcdefghij",
                    "metadata": {},
                },
                {
                    "element_id": "el_f2",
                    "type": "NarrativeText",
                    "text": "klmnopqrst",
                    "metadata": {},
                },
            ]
        },
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_fallback",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=10),
        output_dir=tmp_path / "by_title_fallback",
    )

    assert titled["chunks"][0]["text"].startswith("Quarterly Report")
    assert any(chunk["text"].startswith("Regional Breakdown") for chunk in titled["chunks"])
    first_titled_metadata = titled["chunks"][0].get("metadata")
    assert first_titled_metadata is not None
    assert first_titled_metadata["strategy_detail"] == "by_title_section"
    assert fallback["manifest"].get("metadata") == {"fallback_reason": "no_title_elements"}
    first_fallback_metadata = fallback["chunks"][0].get("metadata")
    assert first_fallback_metadata is not None
    assert first_fallback_metadata["fallback_strategy"] == "by_character"


def test_ch2_runtime_strategy_registry_sets_remain_locked() -> None:
    assert list_runtime_ready_chunking_strategy_ids_v1() == [
        "by_title",
        "by_character",
        "by_page",
        "layout_aware",
    ]
    assert list_deferred_chunking_strategy_ids_v1() == [
        "similarity",
        "contextual",
        "table_aware",
        "table_merging",
        "semantic_section",
        "model_contextual",
        "image_or_table_description_aware",
    ]
    for strategy_id in list_deferred_chunking_strategy_ids_v1():
        capability = get_chunking_strategy_capability_v1(strategy_id)
        assert capability is not None
        assert capability["implemented"] is False
        assert capability["runtime_ready"] is False
        assert capability["readiness"] == "deferred"


def test_ch2_rule_based_runtime_enforces_registry_resolution(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    def _blocked_resolution(**_: object) -> dict[str, Any]:
        return {
            "ok": False,
            "runtime_ready": False,
            "resolved_strategy_id": None,
            "reason_code": "strategy_deferred",
        }

    monkeypatch.setattr(chunker_mod, "resolve_runtime_chunking_strategy_v1", _blocked_resolution)

    with pytest.raises(ValueError, match="strategy_deferred"):
        run_rule_based_chunker_v1(
            input_payload=_partition_payload(),
            input_artifact_kind="partition_elements",
            input_artifact_id="artifact_partition",
            context=_context(),
            config=default_chunking_config_v1(strategy="by_character", max_chars=80),
            output_dir=tmp_path / "blocked",
        )
