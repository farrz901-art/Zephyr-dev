from __future__ import annotations

import hashlib
import inspect
import json
import math
from copy import deepcopy
from pathlib import Path

import pytest

from uns_stream.embedding import deterministic as embedder_mod
from uns_stream.embedding.deterministic import (
    default_embedding_config_v1,
    read_embedded_chunks_jsonl_v1,
    read_embedding_manifest_v1,
    run_deterministic_local_embedder_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s3",
        "workflow_id": "wf_uns2_s3",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "uns2-s3",
    }


def _chunks_payload() -> dict[str, object]:
    alpha_text = "Alpha text"
    beta_text = "Beta text"
    return {
        "chunks": [
            {
                "schema_version": 1,
                "chunk_id": "chunk_v1_a",
                "chunk_index": 0,
                "strategy": "by_character",
                "text": alpha_text,
                "text_sha256": _sha256_text(alpha_text),
                "char_start": 0,
                "char_end": 10,
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": ["el_1"],
                    "source_sha256": None,
                    "page_number": 1,
                    "metadata": {"filename": "alpha.pdf"},
                },
                "metadata": {"label": "alpha"},
            },
            {
                "schema_version": 1,
                "chunk_id": "chunk_v1_b",
                "chunk_index": 1,
                "strategy": "by_character",
                "text": beta_text,
                "text_sha256": _sha256_text(beta_text),
                "char_start": 11,
                "char_end": 20,
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": ["el_2"],
                    "source_sha256": None,
                    "page_number": 2,
                    "metadata": {"filename": "beta.pdf"},
                },
                "metadata": {"label": "beta"},
            },
            {
                "schema_version": 1,
                "chunk_id": "chunk_v1_c",
                "chunk_index": 2,
                "strategy": "by_character",
                "text": "",
                "text_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                "char_start": 21,
                "char_end": 21,
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": ["el_3"],
                    "source_sha256": None,
                    "page_number": None,
                },
            },
        ]
    }


def _read_lines(path: Path) -> list[dict[str, object]]:
    return [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()
    ]


def test_s3_a_basic_chunks_to_embedded_chunks(tmp_path: Path) -> None:
    payload = _chunks_payload()
    original = deepcopy(payload)
    result = run_deterministic_local_embedder_v1(
        input_payload=payload,
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(),
        output_dir=tmp_path / "deterministic_local",
    )

    assert payload == original
    assert len(result["embedded_chunks"]) == 3
    assert all(
        item["embedded_chunk_id"].startswith("embchunk_v1_") for item in result["embedded_chunks"]
    )
    assert all(item["embedding"]["dimensions"] == 16 for item in result["embedded_chunks"])
    assert all(
        item["text_sha256"] == item["source"]["chunk_text_sha256"]
        for item in result["embedded_chunks"]
    )
    assert result["receipt"]["status"] == "success"
    assert result["receipt"]["runtime_ready"] is True
    assert (tmp_path / "deterministic_local" / "embedded_chunks.jsonl").exists()
    assert (tmp_path / "deterministic_local" / "embedding_manifest.json").exists()


def test_s3_b_deterministic_repeat(tmp_path: Path) -> None:
    config = default_embedding_config_v1()
    first = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=config,
        output_dir=tmp_path / "run_a",
    )
    second = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=config,
        output_dir=tmp_path / "run_b",
    )

    assert [item["embedded_chunk_id"] for item in first["embedded_chunks"]] == [
        item["embedded_chunk_id"] for item in second["embedded_chunks"]
    ]
    assert [item["embedding"] for item in first["embedded_chunks"]] == [
        item["embedding"] for item in second["embedded_chunks"]
    ]
    assert (
        first["manifest"]["embedded_chunks_sha256"] == second["manifest"]["embedded_chunks_sha256"]
    )
    first_manifest = dict(first["manifest"])
    second_manifest = dict(second["manifest"])
    first_manifest.pop("embedded_chunks_path")
    second_manifest.pop("embedded_chunks_path")
    assert first_manifest == second_manifest


def test_s3_c_dimensions_and_normalization(tmp_path: Path) -> None:
    normalized = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(dimensions=8, normalize=True),
        output_dir=tmp_path / "normalized",
    )
    raw = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(dimensions=8, normalize=False),
        output_dir=tmp_path / "raw",
    )

    normalized_values = normalized["embedded_chunks"][0]["embedding"]["values"]
    raw_values = raw["embedded_chunks"][0]["embedding"]["values"]
    assert len(normalized_values) == 8
    assert len(raw_values) == 8
    assert math.isclose(
        math.sqrt(sum(value * value for value in normalized_values)),
        1.0,
        rel_tol=1e-9,
        abs_tol=1e-9,
    )
    assert not math.isclose(
        math.sqrt(sum(value * value for value in raw_values)),
        1.0,
        rel_tol=1e-9,
        abs_tol=1e-9,
    )


def test_s3_d_empty_text_is_deterministic_zero_vector(tmp_path: Path) -> None:
    result = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(dimensions=8),
        output_dir=tmp_path / "empty_text",
    )

    empty_vector = result["embedded_chunks"][2]["embedding"]["values"]
    assert empty_vector == [0.0] * 8


def test_s3_e_metadata_preservation(tmp_path: Path) -> None:
    preserved = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(preserve_metadata=True),
        output_dir=tmp_path / "preserved",
    )
    reduced = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(preserve_metadata=False),
        output_dir=tmp_path / "reduced",
    )

    assert preserved["embedded_chunks"][0].get("metadata") == {"label": "alpha"}
    assert preserved["embedded_chunks"][0]["source"].get("metadata") == {"filename": "alpha.pdf"}
    assert "metadata" not in reduced["embedded_chunks"][0]
    assert "metadata" not in reduced["embedded_chunks"][0]["source"]


@pytest.mark.parametrize(
    "config",
    [
        {
            "schema_version": 1,
            "provider": "deterministic_local",
            "model": "deterministic-hash-v1",
            "dimensions": 0,
            "normalize": True,
            "preserve_metadata": True,
        },
        {
            "schema_version": 1,
            "provider": "deterministic_local",
            "model": "deterministic-hash-v1",
            "dimensions": 4097,
            "normalize": True,
            "preserve_metadata": True,
        },
        {
            "schema_version": 1,
            "provider": "openai",
            "model": "deterministic-hash-v1",
            "dimensions": 16,
            "normalize": True,
            "preserve_metadata": True,
        },
        {
            "schema_version": 1,
            "provider": "deterministic_local",
            "model": "bad-model",
            "dimensions": 16,
            "normalize": True,
            "preserve_metadata": True,
        },
        {
            "schema_version": 1,
            "provider": "deterministic_local",
            "model": "deterministic-hash-v1",
            "dimensions": 16,
            "normalize": "true",
            "preserve_metadata": True,
        },
    ],
)
def test_s3_f_invalid_config_rejected(tmp_path: Path, config: dict[str, object]) -> None:
    with pytest.raises((TypeError, ValueError)):
        run_deterministic_local_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="chunks",
            input_artifact_id="chunks_v1_demo",
            context=_context(),
            config=config,  # type: ignore[arg-type]
            output_dir=tmp_path / "invalid_config",
        )


@pytest.mark.parametrize(
    "artifact_kind",
    ["partition_elements", "text_documents", "embedded_chunks", "vector_payload"],
)
def test_s3_g_unsupported_artifact_rejected(tmp_path: Path, artifact_kind: str) -> None:
    with pytest.raises(ValueError, match="Unsupported input_artifact_kind"):
        run_deterministic_local_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind=artifact_kind,
            input_artifact_id="artifact_bad",
            context=_context(),
            config=default_embedding_config_v1(),
            output_dir=tmp_path / "unsupported",
        )


def test_s3_h_tamper_detection(tmp_path: Path) -> None:
    result = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(),
        output_dir=tmp_path / "tamper",
    )
    manifest_path = tmp_path / "tamper" / "embedding_manifest.json"
    embedded_path = tmp_path / "tamper" / "embedded_chunks.jsonl"

    manifest = read_embedding_manifest_v1(manifest_path)
    assert manifest == result["manifest"]
    assert (
        read_embedded_chunks_jsonl_v1(embedded_path, manifest=manifest) == result["embedded_chunks"]
    )

    embedded_path.write_text(
        embedded_path.read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        read_embedding_manifest_v1(manifest_path)

    rerun = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(),
        output_dir=tmp_path / "tamper_2",
    )
    manifest_path_2 = tmp_path / "tamper_2" / "embedding_manifest.json"
    payload = json.loads(manifest_path_2.read_text(encoding="utf-8"))
    payload["embedded_chunks_sha256"] = "0" * 64
    manifest_path_2.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        read_embedding_manifest_v1(manifest_path_2)
    assert rerun["manifest"]["embedded_chunk_count"] == 3


def test_s3_i_no_external_dependency_imports() -> None:
    source = inspect.getsource(embedder_mod)
    for forbidden in (
        "import torch",
        "import paddle",
        "import openai",
        "import transformers",
        "import sentence_transformers",
        "import requests",
        "import httpx",
    ):
        assert forbidden not in source


def test_embedded_chunks_jsonl_lines_are_individual_objects(tmp_path: Path) -> None:
    run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_config_v1(),
        output_dir=tmp_path / "jsonl_shape",
    )
    lines = _read_lines(tmp_path / "jsonl_shape" / "embedded_chunks.jsonl")
    assert lines
    assert all("embedded_chunk_id" in line for line in lines)
