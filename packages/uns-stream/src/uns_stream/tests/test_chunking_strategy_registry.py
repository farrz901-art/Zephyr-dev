from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any, cast

import pytest

from uns_stream.chunking.rule_based import (
    default_chunking_config_v1,
    run_rule_based_chunker_v1,
)
from uns_stream.chunking.strategy_registry import (
    default_chunking_strategy_registry_v1,
    get_chunking_strategy_capability_v1,
    list_deferred_chunking_strategy_ids_v1,
    list_runtime_ready_chunking_strategy_ids_v1,
    resolve_runtime_chunking_strategy_v1,
)
from zephyr_core.contracts.v2 import (
    default_module_placement_rule_registry_v1,
    verify_chunking_strategy_registry_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_p6k_ch1",
        "workflow_id": "wf_p6k_ch1",
        "workflow_plan_id": "wfplan_v1_p6kch1abcdef1234567890",
        "compile_id": "wfcompile_v1_p6kch1abcdef123456",
        "lane_id": "lane_uns",
        "node_id": "node_chunker",
        "module_id": "chunker",
        "pipeline_version": "p6k-ch1",
    }


def _partition_payload() -> dict[str, object]:
    return {
        "elements": [
            {
                "element_id": "el_1",
                "type": "Title",
                "text": "Quarterly Report",
                "metadata": {"page_number": 1, "filename": "report.pdf"},
            },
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
        ]
    }


def _text_documents_payload() -> dict[str, object]:
    return {
        "documents": [
            {
                "document_id": "doc_1",
                "text": "Alpha document body",
                "metadata": {"collection": "docs"},
                "page_number": 1,
            },
            {
                "document_id": "doc_2",
                "text": "Beta document body",
                "metadata": {"collection": "docs"},
            },
        ]
    }


def test_chunking_strategy_registry_lists_runtime_ready_and_deferred_ids() -> None:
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


def test_chunking_strategy_registry_capabilities_and_verification() -> None:
    registry = default_chunking_strategy_registry_v1()
    verification = verify_chunking_strategy_registry_v1(registry=registry)
    by_title = get_chunking_strategy_capability_v1("by_title")
    similarity = get_chunking_strategy_capability_v1("similarity")
    layout_aware = get_chunking_strategy_capability_v1("layout_aware")

    assert verification["ok"] is True
    assert by_title is not None
    assert by_title["runtime_ready"] is True
    assert by_title["implemented"] is True
    assert by_title["network_required"] is False
    assert by_title["model_required"] is False
    assert by_title["embedding_required"] is False
    assert similarity is not None
    assert similarity["runtime_ready"] is False
    assert similarity["implemented"] is False
    assert similarity["deferred_reason"] == "similarity scoring contract not defined"
    assert layout_aware is not None
    assert layout_aware["runtime_ready"] is True
    assert layout_aware["model_required"] is False
    assert layout_aware["embedding_required"] is False


def test_chunking_strategy_registry_placement_metadata_is_coherent() -> None:
    registry = default_chunking_strategy_registry_v1()
    placement_by_strategy = {
        entry["strategy_id"]: entry["placement"] for entry in registry["entries"]
    }
    module_rule = default_module_placement_rule_registry_v1()["chunker"]

    for placement in placement_by_strategy.values():
        assert placement["module_id"] == "chunker"
        assert placement["produces_artifact_kind"] == "chunks"
        assert "uns_partitioner" in placement["must_be_after_if_present"]
        assert {
            "embedder",
            "extract",
            "destination_boundary",
            "vector_stager",
        }.issubset(set(placement["must_be_before_if_present"]))
        assert "embed" in module_rule["allowed_before"]
        assert "stage" in module_rule["allowed_before"]


@pytest.mark.parametrize(
    ("strategy_id", "input_artifact_kind"),
    [
        ("by_title", "partition_elements"),
        ("by_character", "text_documents"),
        ("by_page", "cleaned_elements"),
        ("layout_aware", "table_layout_candidate"),
    ],
)
def test_chunking_strategy_registry_resolves_runtime_ready_strategies(
    strategy_id: str,
    input_artifact_kind: str,
) -> None:
    result = resolve_runtime_chunking_strategy_v1(
        requested_strategy_id=strategy_id,
        input_artifact_kind=input_artifact_kind,
    )

    assert result["ok"] is True
    assert result["runtime_ready"] is True
    assert result["resolved_strategy_id"] == strategy_id


@pytest.mark.parametrize(
    ("strategy_id", "expected_reason"),
    [
        ("similarity", "strategy_deferred"),
        ("contextual", "strategy_deferred"),
        ("table_merging", "strategy_deferred"),
    ],
)
def test_chunking_strategy_registry_rejects_deferred_runtime_requests(
    strategy_id: str,
    expected_reason: str,
) -> None:
    result = resolve_runtime_chunking_strategy_v1(
        requested_strategy_id=strategy_id,
        input_artifact_kind="partition_elements",
    )

    assert result["ok"] is False
    assert result["reason_code"] == expected_reason


def test_chunking_strategy_registry_rejects_unsupported_input_kind() -> None:
    result = resolve_runtime_chunking_strategy_v1(
        requested_strategy_id="by_character",
        input_artifact_kind="embedded_chunks",
    )

    assert result["ok"] is False
    assert result["reason_code"] == "unsupported_input_artifact_kind"


def test_chunking_strategy_registry_preserves_rule_based_runtime_behavior(
    tmp_path: Path,
) -> None:
    partition_payload = _partition_payload()
    original_payload = deepcopy(partition_payload)

    by_title_result = run_rule_based_chunker_v1(
        input_payload=partition_payload,
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=80),
        output_dir=tmp_path / "by_title",
    )
    by_character_result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=40),
        output_dir=tmp_path / "by_character",
    )
    by_page_result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="cleaned_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_page", max_chars=35, overlap_chars=3),
        output_dir=tmp_path / "by_page",
    )
    fallback_result = run_rule_based_chunker_v1(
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
        output_dir=tmp_path / "fallback",
    )
    text_documents_result = run_rule_based_chunker_v1(
        input_payload=_text_documents_payload(),
        input_artifact_kind="text_documents",
        input_artifact_id="artifact_docs",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=25),
        output_dir=tmp_path / "text_docs",
    )

    assert partition_payload == original_payload
    assert by_title_result["chunks"][0]["text"].startswith("Quarterly Report")
    assert by_character_result["receipt"]["runtime_ready"] is True
    assert any(chunk["source"]["page_number"] == 2 for chunk in by_page_result["chunks"])
    assert fallback_result["manifest"].get("metadata") == {"fallback_reason": "no_title_elements"}
    assert text_documents_result["chunks"][0]["source"]["source_element_ids"][0] == "doc_1"


def test_chunking_strategy_registry_rule_based_runtime_stays_deterministic(
    tmp_path: Path,
) -> None:
    config = default_chunking_config_v1(strategy="by_page", max_chars=35, overlap_chars=3)
    left = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=config,
        output_dir=tmp_path / "deterministic_left",
    )
    right = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=config,
        output_dir=tmp_path / "deterministic_right",
    )

    assert [chunk["chunk_id"] for chunk in left["chunks"]] == [
        chunk["chunk_id"] for chunk in right["chunks"]
    ]
    assert left["manifest"]["chunks_sha256"] == right["manifest"]["chunks_sha256"]


def test_chunking_strategy_registry_invalid_and_unsupported_configs_stay_rejected(
    tmp_path: Path,
) -> None:
    invalid_config: dict[str, object] = {
        "schema_version": 1,
        "strategy": "similarity",
        "max_chars": 10,
        "overlap_chars": 0,
        "include_empty": False,
        "preserve_metadata": True,
        "title_element_types": ["Title"],
    }

    with pytest.raises(ValueError):
        run_rule_based_chunker_v1(
            input_payload=_partition_payload(),
            input_artifact_kind="partition_elements",
            input_artifact_id="artifact_partition",
            context=_context(),
            config=cast("Any", invalid_config),
            output_dir=tmp_path / "invalid",
        )

    with pytest.raises(ValueError, match="Unsupported input_artifact_kind"):
        run_rule_based_chunker_v1(
            input_payload={"documents": []},
            input_artifact_kind="embedded_chunks",
            input_artifact_id="artifact_bad",
            context=_context(),
            config=default_chunking_config_v1(),
            output_dir=tmp_path / "unsupported",
        )
