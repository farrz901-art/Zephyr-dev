from __future__ import annotations

import hashlib
import inspect
import json
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from uns_stream.embedding.deterministic import (
    default_embedding_config_v1,
    run_deterministic_local_embedder_v1,
)
from uns_stream.vector_staging import payload as stager_mod
from uns_stream.vector_staging.payload import (
    default_vector_payload_config_v1,
    read_vector_payload_jsonl_v1,
    read_vector_payload_manifest_v1,
    run_vector_stager_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _embedder_context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s4_embed",
        "workflow_id": "wf_uns2_s4",
        "workflow_plan_id": "wfplan_v1_uns2s4",
        "compile_id": "wfcompile_v1_uns2s4",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "uns2-s4",
    }


def _stager_context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s4_stage",
        "workflow_id": "wf_uns2_s4",
        "workflow_plan_id": "wfplan_v1_uns2s4",
        "compile_id": "wfcompile_v1_uns2s4",
        "lane_id": "lane_vector",
        "node_id": "node_vector_stager",
        "module_id": "vector_stager",
        "pipeline_version": "uns2-s4",
    }


def _chunks_payload() -> dict[str, object]:
    texts = ["Alpha text", "Beta text", ""]
    pages = [1, 2, None]
    payload_chunks: list[dict[str, object]] = []
    for index, text in enumerate(texts):
        payload_chunks.append(
            {
                "schema_version": 1,
                "chunk_id": f"chunk_v1_{index}",
                "chunk_index": index,
                "strategy": "by_character",
                "text": text,
                "text_sha256": _sha256_text(text),
                "char_start": index * 10,
                "char_end": index * 10 + len(text),
                "source": {
                    "schema_version": 1,
                    "source_artifact_kind": "partition_elements",
                    "source_artifact_id": "artifact_partition",
                    "source_element_ids": [f"el_{index}"],
                    "source_sha256": None,
                    "page_number": pages[index],
                    "metadata": {"filename": f"file_{index}.pdf"} if pages[index] else {},
                },
                "metadata": {"label": f"chunk_{index}"},
            }
        )
    return {"chunks": payload_chunks}


def _embedded_chunks_payload(tmp_path: Path) -> dict[str, object]:
    result = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_embedder_context(),
        config=default_embedding_config_v1(),
        output_dir=tmp_path / "embedded_input",
    )
    return {"embedded_chunks": deepcopy(result["embedded_chunks"])}


def _read_lines(path: Path) -> list[dict[str, object]]:
    return [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()
    ]


def test_s4_a_basic_embedded_chunks_to_vector_payload(tmp_path: Path) -> None:
    payload = _embedded_chunks_payload(tmp_path)
    original = deepcopy(payload)
    result = run_vector_stager_v1(
        input_payload=payload,
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(),
        output_dir=tmp_path / "vector_payload",
    )

    assert payload == original
    assert len(result["records"]) == 3
    assert all(item["vector_payload_id"].startswith("vecpayload_v1_") for item in result["records"])
    assert all(item["point_id"] for item in result["records"])
    assert result["receipt"]["status"] == "success"
    assert result["receipt"]["runtime_ready"] is True
    assert (tmp_path / "vector_payload" / "vector_payload.jsonl").exists()
    assert (tmp_path / "vector_payload" / "vector_payload_manifest.json").exists()


def test_s4_b_deterministic_repeat(tmp_path: Path) -> None:
    payload = _embedded_chunks_payload(tmp_path)
    config = default_vector_payload_config_v1()
    first = run_vector_stager_v1(
        input_payload=payload,
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=config,
        output_dir=tmp_path / "run_a",
    )
    second = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(tmp_path),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=config,
        output_dir=tmp_path / "run_b",
    )

    assert [item["vector_payload_id"] for item in first["records"]] == [
        item["vector_payload_id"] for item in second["records"]
    ]
    assert [item["point_id"] for item in first["records"]] == [
        item["point_id"] for item in second["records"]
    ]
    assert first["manifest"]["vector_payload_sha256"] == second["manifest"]["vector_payload_sha256"]


@pytest.mark.parametrize("metadata_mode", ["preserve", "minimal", "none"])
def test_s4_c_metadata_modes(tmp_path: Path, metadata_mode: str) -> None:
    result = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(tmp_path),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(metadata_mode=metadata_mode),  # type: ignore[arg-type]
        output_dir=tmp_path / metadata_mode,
    )
    metadata = result["records"][0]["metadata"]
    if metadata_mode == "preserve":
        assert "embedded_chunk_metadata" in metadata
        assert "source_metadata" in metadata
    elif metadata_mode == "minimal":
        assert set(metadata).issubset(
            {
                "chunk_id",
                "embedded_chunk_id",
                "embedding_provider",
                "embedding_model",
                "dimensions",
                "page_number",
            }
        )
    else:
        assert metadata == {}


def test_s4_d_include_text_and_include_source_flags(tmp_path: Path) -> None:
    result = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(tmp_path),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(include_text=False, include_source=False),
        output_dir=tmp_path / "flags",
    )

    assert result["records"][0]["text"] == ""
    assert result["records"][0]["source"]["source_artifact_kind"] is None
    assert result["records"][0]["source"]["source_element_ids"] == []


@pytest.mark.parametrize(
    "config",
    [
        {
            "schema_version": 1,
            "payload_format": "generic_vector_payload_v1",
            "id_namespace": "",
            "include_text": True,
            "include_source": True,
            "metadata_mode": "preserve",
        },
        {
            "schema_version": 1,
            "payload_format": "bad",
            "id_namespace": "default",
            "include_text": True,
            "include_source": True,
            "metadata_mode": "preserve",
        },
        {
            "schema_version": 1,
            "payload_format": "generic_vector_payload_v1",
            "id_namespace": "default",
            "include_text": True,
            "include_source": True,
            "metadata_mode": "bad",
        },
        {
            "schema_version": 1,
            "payload_format": "generic_vector_payload_v1",
            "id_namespace": "default",
            "include_text": "true",
            "include_source": True,
            "metadata_mode": "preserve",
        },
    ],
)
def test_s4_e_invalid_config_rejected(tmp_path: Path, config: dict[str, object]) -> None:
    with pytest.raises((TypeError, ValueError)):
        run_vector_stager_v1(
            input_payload=_embedded_chunks_payload(tmp_path),
            input_artifact_kind="embedded_chunks",
            input_artifact_id="embedded_chunks_v1_demo",
            context=_stager_context(),
            config=config,  # type: ignore[arg-type]
            output_dir=tmp_path / "invalid_config",
        )


@pytest.mark.parametrize(
    "artifact_kind",
    ["partition_elements", "cleaned_elements", "text_documents", "chunks", "vector_payload"],
)
def test_s4_f_unsupported_artifact_rejected(tmp_path: Path, artifact_kind: str) -> None:
    with pytest.raises(ValueError, match="Unsupported input_artifact_kind"):
        run_vector_stager_v1(
            input_payload=_embedded_chunks_payload(tmp_path),
            input_artifact_kind=artifact_kind,
            input_artifact_id="bad_artifact",
            context=_stager_context(),
            config=default_vector_payload_config_v1(),
            output_dir=tmp_path / "unsupported",
        )


def test_s4_g_tamper_detection(tmp_path: Path) -> None:
    result = run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(tmp_path),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(),
        output_dir=tmp_path / "tamper",
    )
    manifest_path = tmp_path / "tamper" / "vector_payload_manifest.json"
    vector_payload_path = tmp_path / "tamper" / "vector_payload.jsonl"

    manifest = read_vector_payload_manifest_v1(manifest_path)
    assert manifest == result["manifest"]
    assert read_vector_payload_jsonl_v1(vector_payload_path, manifest=manifest) == result["records"]

    vector_payload_path.write_text(
        vector_payload_path.read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        read_vector_payload_manifest_v1(manifest_path)


def test_s4_h_secret_guard_rejects_input_metadata(tmp_path: Path) -> None:
    payload = _embedded_chunks_payload(tmp_path)
    embedded_chunks = cast("list[object]", payload["embedded_chunks"])
    first_obj = embedded_chunks[0]
    assert isinstance(first_obj, dict)
    first = cast("dict[str, object]", first_obj)
    first["metadata"] = {"api_key": "sk-test"}
    with pytest.raises(ValueError, match="Secret-like"):
        run_vector_stager_v1(
            input_payload=payload,
            input_artifact_kind="embedded_chunks",
            input_artifact_id="embedded_chunks_v1_demo",
            context=_stager_context(),
            config=default_vector_payload_config_v1(),
            output_dir=tmp_path / "secret_guard",
        )


def test_s4_runtime_has_no_external_dependency_imports() -> None:
    source = inspect.getsource(stager_mod)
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


def test_vector_payload_jsonl_lines_are_individual_objects(tmp_path: Path) -> None:
    run_vector_stager_v1(
        input_payload=_embedded_chunks_payload(tmp_path),
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_chunks_v1_demo",
        context=_stager_context(),
        config=default_vector_payload_config_v1(),
        output_dir=tmp_path / "jsonl_shape",
    )
    lines = _read_lines(tmp_path / "jsonl_shape" / "vector_payload.jsonl")
    assert lines
    assert all("vector_payload_id" in line for line in lines)
