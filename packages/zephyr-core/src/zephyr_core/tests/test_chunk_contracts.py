from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    ChunkingConfigV1,
    ChunkingResultV1,
    ChunkManifestV1,
    ChunkSourceRefV1,
    ChunkV1,
    ModuleRunContextV1,
    default_chunking_config_v1,
    validate_chunk_manifest_v1,
    validate_chunk_source_ref_v1,
    validate_chunk_v1,
    validate_chunking_config_v1,
    validate_chunking_result_v1,
    validate_module_run_context_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _context() -> ModuleRunContextV1:
    return validate_module_run_context_v1(
        {
            "schema_version": 1,
            "run_id": "run_chunk_contract",
            "workflow_id": "wf_chunk_contract",
            "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
            "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
            "lane_id": "lane_uns",
            "node_id": "node_chunker",
            "module_id": "chunker",
            "pipeline_version": "uns2-s2",
        }
    )


def _source_ref() -> ChunkSourceRefV1:
    return {
        "schema_version": 1,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "artifact_input",
        "source_element_ids": ["el_1", "el_2"],
        "source_sha256": "a" * 64,
        "page_number": 1,
        "metadata": {"source_element_types": ["Title", "NarrativeText"]},
    }


def _chunk() -> ChunkV1:
    return {
        "schema_version": 1,
        "chunk_id": "chunk_v1_1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcd",
        "chunk_index": 0,
        "strategy": "by_character",
        "text": "hello world",
        "text_sha256": "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
        "char_start": 0,
        "char_end": 11,
        "source": _source_ref(),
        "metadata": {"strategy_detail": "unit_test"},
    }


def _config() -> ChunkingConfigV1:
    return {
        "schema_version": 1,
        "strategy": "by_character",
        "max_chars": 20,
        "overlap_chars": 0,
        "include_empty": False,
        "preserve_metadata": True,
        "title_element_types": ["Title", "Header"],
    }


def _manifest() -> ChunkManifestV1:
    return {
        "schema_version": 1,
        "module_id": "chunker",
        "strategy": "by_character",
        "chunk_count": 1,
        "chunks_sha256": "c" * 64,
        "chunks_path": "E:/tmp/chunks.jsonl",
        "config_sha256": "d" * 64,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "artifact_input",
        "run_id": "run_chunk_contract",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
    }


def _result() -> ChunkingResultV1:
    context = _context()
    source_ref = {
        "schema_version": 1,
        "artifact_kind": "partition_elements",
        "artifact_id": "artifact_input",
        "path": None,
        "sha256": "a" * 64,
        "size_bytes": 123,
        "media_type": "application/json",
    }
    output_ref = {
        "schema_version": 1,
        "artifact_kind": "chunks",
        "artifact_id": "chunks_v1_123",
        "path": "E:/tmp/chunks.jsonl",
        "sha256": "c" * 64,
        "size_bytes": 42,
        "media_type": "application/jsonl",
    }
    return validate_chunking_result_v1(
        {
            "schema_version": 1,
            "chunks": [_chunk()],
            "manifest": _manifest(),
            "receipt": {
                "schema_version": 1,
                "module_id": "chunker",
                "status": "success",
                "runtime_ready": True,
                "side_effect_free": True,
                "started_at_utc": None,
                "finished_at_utc": None,
                "duration_ms": None,
                "input": {
                    "schema_version": 1,
                    "module_id": "chunker",
                    "input_artifact_kind": "partition_elements",
                    "input_ref": source_ref,
                    "context": context,
                    "parameters": _config(),
                },
                "output": {
                    "schema_version": 1,
                    "module_id": "chunker",
                    "output_artifact_kind": "chunks",
                    "output_ref": output_ref,
                },
                "error_code": None,
                "error_message": None,
                "retryable": None,
                "artifact_descriptors": [
                    output_ref,
                    {
                        "schema_version": 1,
                        "artifact_kind": "chunk_manifest",
                        "artifact_id": "chunk_manifest_v1_123",
                        "path": "E:/tmp/chunk_manifest.json",
                        "sha256": "e" * 64,
                        "size_bytes": 99,
                        "media_type": "application/json",
                    },
                ],
            },
        }
    )


def test_chunk_source_ref_round_trip() -> None:
    payload = _source_ref()
    assert validate_chunk_source_ref_v1(json.loads(json.dumps(payload))) == payload


def test_chunk_round_trip() -> None:
    payload = _chunk()
    assert validate_chunk_v1(json.loads(json.dumps(payload))) == payload


def test_chunking_config_round_trip() -> None:
    payload = _config()
    assert validate_chunking_config_v1(json.loads(json.dumps(payload))) == payload


def test_chunk_manifest_round_trip() -> None:
    payload = _manifest()
    assert validate_chunk_manifest_v1(json.loads(json.dumps(payload))) == payload


def test_chunking_result_round_trip() -> None:
    payload = _result()
    assert validate_chunking_result_v1(json.loads(json.dumps(payload))) == payload


def test_schema_version_fixed_via_default_config() -> None:
    assert default_chunking_config_v1()["schema_version"] == 1


@pytest.mark.parametrize(
    ("field_name", "field_value", "message"),
    [
        ("max_chars", 0, "max_chars must be > 0"),
        ("overlap_chars", -1, "overlap_chars must be >= 0"),
        ("overlap_chars", 20, "overlap_chars must be < max_chars"),
    ],
)
def test_invalid_config_rejected(field_name: str, field_value: object, message: str) -> None:
    payload: dict[str, object] = dict(_config())
    payload[field_name] = field_value
    with pytest.raises(ValueError, match=message):
        validate_chunking_config_v1(payload)


def test_invalid_strategy_rejected() -> None:
    payload = dict(_config())
    payload["strategy"] = "similarity"
    with pytest.raises(ValueError, match="strategy must be by_title.*layout_aware"):
        validate_chunking_config_v1(payload)


def test_layout_aware_chunk_requires_node_and_page_refs() -> None:
    payload: dict[str, object] = dict(_chunk())
    payload["strategy"] = "layout_aware"
    payload["source"] = {
        **_source_ref(),
        "source_element_ids": [],
        "source_node_ids": ["p5g04-region-0123456789abcdef01234567"],
        "source_page_refs": ["page:0"],
        "page_number": 1,
    }

    validated = validate_chunk_v1(payload)

    assert validated["source"]["source_element_ids"] == []
    assert validated["source"].get("source_page_refs") == ["page:0"]


def test_layout_aware_chunk_rejects_missing_node_refs() -> None:
    payload: dict[str, object] = dict(_chunk())
    payload["strategy"] = "layout_aware"
    payload["source"] = {
        **_source_ref(),
        "source_element_ids": [],
        "source_page_refs": ["page:0"],
        "page_number": 1,
    }
    with pytest.raises(ValueError, match="source_node_ids"):
        validate_chunk_v1(payload)


def test_contiguous_chunk_index_enforced() -> None:
    payload: dict[str, object] = dict(_result())
    payload["chunks"] = [dict(_chunk(), chunk_index=1)]
    with pytest.raises(ValueError, match="chunk_index values must start at 0 and be contiguous"):
        validate_chunking_result_v1(payload)


def test_text_sha256_enforced() -> None:
    payload: dict[str, object] = dict(_chunk())
    payload["text_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="text_sha256 must match sha256\\(text\\)"):
        validate_chunk_v1(payload)
