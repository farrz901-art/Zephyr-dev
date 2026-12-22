from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import pytest

from uns_stream.chunking import rule_based as chunker_mod
from uns_stream.chunking.rule_based import (
    default_chunking_config_v1,
    read_chunk_manifest_v1,
    read_chunks_jsonl_v1,
    run_rule_based_chunker_v1,
)
from zephyr_core.contracts.v2 import (
    CompiledWorkflowPlanV1,
    DeliveryPayloadV1,
    PackageManifestV1,
    RunIndexV1,
    WorkflowPlanInputV1,
    compile_workflow_plan_v1,
    default_chunking_strategy_policy_registry_v1,
    default_destination_input_contract_registry_v1,
    default_module_runtime_contract_registry_v1,
    dry_run_plan_v1,
    validate_chunk_manifest_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s2",
        "workflow_id": "wf_uns2_s2",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "lane_id": "lane_uns",
        "node_id": "node_chunker",
        "module_id": "chunker",
        "pipeline_version": "uns2-s2",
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
            {
                "element_id": "el_5",
                "type": "NarrativeText",
                "text": "Appendix material without a page number.",
                "metadata": {},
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


def _workflow_guard() -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": "uns2_s2_guard",
        "lanes": [
            {
                "schema_version": 1,
                "lane_id": "lane_uns",
                "lane_kind": "uns",
                "display_name": "lane_uns",
                "required": True,
                "allow_auto_insert": False,
                "allow_future_modules": False,
                "nodes": [
                    {
                        "schema_version": 1,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_uns",
                        "ref": "file_artifact",
                        "display_name": "src",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_1",
                        "node_type": "module",
                        "lane_id": "lane_uns",
                        "ref": "uns_partitioner",
                        "display_name": "mod_1",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_2",
                        "node_type": "module",
                        "lane_id": "lane_uns",
                        "ref": "package_event_builder",
                        "display_name": "mod_2",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_uns",
                        "ref": "kafka",
                        "display_name": "dest",
                    },
                ],
                "edges": [
                    {
                        "schema_version": 1,
                        "edge_id": "e_1",
                        "from_node_id": "src",
                        "to_node_id": "mod_1",
                        "lane_id": "lane_uns",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_2",
                        "from_node_id": "mod_1",
                        "to_node_id": "mod_2",
                        "lane_id": "lane_uns",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_3",
                        "from_node_id": "mod_2",
                        "to_node_id": "dest",
                        "lane_id": "lane_uns",
                    },
                ],
            },
        ],
    }


def _read_lines(path: Path) -> list[dict[str, object]]:
    return [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()
    ]


def test_s2_a_by_character_basic(tmp_path: Path) -> None:
    payload: dict[str, object] = {
        "elements": [
            {"element_id": "el_1", "type": "NarrativeText", "text": "abcdefghij", "metadata": {}},
            {"element_id": "el_2", "type": "NarrativeText", "text": "klmnopqrst", "metadata": {}},
            {"element_id": "el_3", "type": "NarrativeText", "text": "uvwxyz", "metadata": {}},
        ]
    }
    original = deepcopy(payload)
    result = run_rule_based_chunker_v1(
        input_payload=payload,
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=12, overlap_chars=2),
        output_dir=tmp_path / "by_character",
    )

    assert payload == original
    assert len(result["chunks"]) >= 2
    assert [chunk["chunk_index"] for chunk in result["chunks"]] == list(
        range(len(result["chunks"]))
    )
    assert all(chunk["chunk_id"].startswith("chunk_v1_") for chunk in result["chunks"])
    assert all(chunk["source"]["source_element_ids"] for chunk in result["chunks"])
    assert result["receipt"]["status"] == "success"
    assert result["receipt"]["runtime_ready"] is True
    assert (tmp_path / "by_character" / "chunks.jsonl").exists()
    assert (tmp_path / "by_character" / "chunk_manifest.json").exists()


def test_s2_b_by_page_orders_pages_and_preserves_page_number(tmp_path: Path) -> None:
    result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_page", max_chars=30, overlap_chars=5),
        output_dir=tmp_path / "by_page",
    )

    page_numbers = [chunk["source"]["page_number"] for chunk in result["chunks"]]
    assert page_numbers[:1] == [1]
    assert 2 in page_numbers[1:]
    assert page_numbers[-1] is None
    assert any(chunk["source"]["page_number"] == 2 for chunk in result["chunks"])


def test_s2_c_by_title_creates_title_anchored_chunks(tmp_path: Path) -> None:
    result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=80),
        output_dir=tmp_path / "by_title",
    )

    assert len(result["chunks"]) >= 2
    assert result["chunks"][0]["text"].startswith("Quarterly Report")
    assert any(chunk["text"].startswith("Regional Breakdown") for chunk in result["chunks"][1:])
    assert result["chunks"][0]["source"]["source_element_ids"][0] == "el_1"


def test_s2_d_by_title_no_title_fallback(tmp_path: Path) -> None:
    payload: dict[str, object] = {
        "elements": [
            {"element_id": "el_1", "type": "NarrativeText", "text": "abcdefghi", "metadata": {}},
            {"element_id": "el_2", "type": "NarrativeText", "text": "jklmnopqr", "metadata": {}},
        ]
    }
    result = run_rule_based_chunker_v1(
        input_payload=payload,
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=10),
        output_dir=tmp_path / "by_title_fallback",
    )

    assert result["manifest"].get("metadata") == {"fallback_reason": "no_title_elements"}
    assert all(chunk["strategy"] == "by_title" for chunk in result["chunks"])


def test_s2_e_text_documents_supported(tmp_path: Path) -> None:
    result = run_rule_based_chunker_v1(
        input_payload=_text_documents_payload(),
        input_artifact_kind="text_documents",
        input_artifact_id="artifact_docs",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=25),
        output_dir=tmp_path / "text_docs",
    )

    assert result["chunks"]
    assert result["chunks"][0]["source"]["source_element_ids"][0] == "doc_1"


@pytest.mark.parametrize(
    "config",
    [
        {
            "schema_version": 1,
            "strategy": "by_character",
            "max_chars": 0,
            "overlap_chars": 0,
            "include_empty": False,
            "preserve_metadata": True,
            "title_element_types": ["Title"],
        },
        {
            "schema_version": 1,
            "strategy": "by_character",
            "max_chars": 10,
            "overlap_chars": -1,
            "include_empty": False,
            "preserve_metadata": True,
            "title_element_types": ["Title"],
        },
        {
            "schema_version": 1,
            "strategy": "by_character",
            "max_chars": 10,
            "overlap_chars": 10,
            "include_empty": False,
            "preserve_metadata": True,
            "title_element_types": ["Title"],
        },
        {
            "schema_version": 1,
            "strategy": "similarity",
            "max_chars": 10,
            "overlap_chars": 0,
            "include_empty": False,
            "preserve_metadata": True,
            "title_element_types": ["Title"],
        },
    ],
)
def test_s2_f_invalid_config_rejected(tmp_path: Path, config: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        run_rule_based_chunker_v1(
            input_payload=_partition_payload(),
            input_artifact_kind="partition_elements",
            input_artifact_id="artifact_partition",
            context=_context(),
            config=config,  # type: ignore[arg-type]
            output_dir=tmp_path / "invalid_config",
        )


def test_s2_g_unsupported_input_artifact_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Unsupported input_artifact_kind"):
        run_rule_based_chunker_v1(
            input_payload={"documents": []},
            input_artifact_kind="embedded_chunks",
            input_artifact_id="artifact_bad",
            context=_context(),
            config=default_chunking_config_v1(),
            output_dir=tmp_path / "unsupported",
        )


def test_s2_h_tamper_detection_for_chunks_and_manifest(tmp_path: Path) -> None:
    result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=40),
        output_dir=tmp_path / "tamper",
    )
    manifest_path = tmp_path / "tamper" / "chunk_manifest.json"
    chunks_path = tmp_path / "tamper" / "chunks.jsonl"

    manifest = read_chunk_manifest_v1(manifest_path)
    assert manifest == result["manifest"]
    assert read_chunks_jsonl_v1(chunks_path, manifest=manifest) == result["chunks"]

    chunks_path.write_text(
        chunks_path.read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        read_chunk_manifest_v1(manifest_path)

    rerun = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=40),
        output_dir=tmp_path / "tamper_2",
    )
    manifest_path_2 = tmp_path / "tamper_2" / "chunk_manifest.json"
    payload = json.loads(manifest_path_2.read_text(encoding="utf-8"))
    payload["chunks_sha256"] = "0" * 64
    manifest_path_2.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        read_chunk_manifest_v1(manifest_path_2)
    assert rerun["manifest"]["chunk_count"] >= 1


def test_s2_i_deterministic_run(tmp_path: Path) -> None:
    context = _context()
    config = default_chunking_config_v1(strategy="by_page", max_chars=35, overlap_chars=3)
    first = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=context,
        config=config,
        output_dir=tmp_path / "deterministic_a",
    )
    second = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=context,
        config=config,
        output_dir=tmp_path / "deterministic_b",
    )

    assert [chunk["chunk_id"] for chunk in first["chunks"]] == [
        chunk["chunk_id"] for chunk in second["chunks"]
    ]
    assert first["manifest"]["chunks_sha256"] == second["manifest"]["chunks_sha256"]
    assert first["receipt"]["started_at_utc"] is None
    assert second["receipt"]["finished_at_utc"] is None
    first_manifest = dict(first["manifest"])
    second_manifest = dict(second["manifest"])
    first_manifest.pop("chunks_path")
    second_manifest.pop("chunks_path")
    assert first_manifest == second_manifest


def test_s2_j_planning_and_destination_guards_hold() -> None:
    destination_registry = default_destination_input_contract_registry_v1()
    runtime_registry = default_module_runtime_contract_registry_v1()
    policy_registry = default_chunking_strategy_policy_registry_v1()
    compile_result: CompiledWorkflowPlanV1 = compile_workflow_plan_v1(
        plan=_workflow_guard(),
    )["compiled_plan"]
    planning = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=True,
        allow_future_modules=True,
    )

    assert "partition_elements" in destination_registry["weaviate"].get("rejects", [])
    assert "chunks" in destination_registry["weaviate"].get("rejects", [])
    assert compile_result["executable"] is False
    assert planning.get("module_runtime_ready") is True
    assert planning.get("destination_runtime_ready") is False
    assert planning["runtime_ready"] is False
    assert planning["ok"] is False
    assert planning["future_modules_required"] == []
    assert runtime_registry["chunker"]["runtime_ready"] is True
    assert runtime_registry["embedder"]["runtime_ready"] is True
    assert runtime_registry["vector_stager"]["runtime_ready"] is True
    assert policy_registry["by_title"]["currently_implemented"] is True
    assert policy_registry["similarity"]["currently_implemented"] is False


def test_chunk_persistence_round_trip_and_hash_validation(tmp_path: Path) -> None:
    result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=40),
        output_dir=tmp_path / "roundtrip",
    )
    manifest = read_chunk_manifest_v1(tmp_path / "roundtrip" / "chunk_manifest.json")
    chunks = read_chunks_jsonl_v1(tmp_path / "roundtrip" / "chunks.jsonl", manifest=manifest)
    assert manifest == result["manifest"]
    assert chunks == result["chunks"]


def test_no_runtime_execution_helpers_beyond_chunker_function() -> None:
    assert hasattr(chunker_mod, "run_rule_based_chunker_v1")
    assert not hasattr(chunker_mod, "run_embedder_v1")
    assert not hasattr(chunker_mod, "run_vector_stager_v1")


def test_compatibility_imports_remain_available_under_uns2_s2() -> None:
    manifest_contract: type[PackageManifestV1] = PackageManifestV1
    run_index_contract: type[RunIndexV1] = RunIndexV1
    delivery_payload_contract: type[DeliveryPayloadV1] = DeliveryPayloadV1

    assert manifest_contract is PackageManifestV1
    assert run_index_contract is RunIndexV1
    assert delivery_payload_contract is DeliveryPayloadV1


def test_chunk_manifest_validator_accepts_runtime_output_shape(tmp_path: Path) -> None:
    result = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=40),
        output_dir=tmp_path / "validator_shape",
    )
    restored = validate_chunk_manifest_v1(result["manifest"])
    assert restored["module_id"] == "chunker"


def test_chunks_jsonl_lines_are_individual_chunk_objects(tmp_path: Path) -> None:
    run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=40),
        output_dir=tmp_path / "jsonl_shape",
    )
    lines = _read_lines(tmp_path / "jsonl_shape" / "chunks.jsonl")
    assert lines
    assert all("chunk_id" in line for line in lines)
