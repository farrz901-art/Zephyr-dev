from __future__ import annotations

import hashlib
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from uns_stream.embedding.provider_embedder import (
    default_embedding_provider_config_v1,
    read_embedded_chunks_jsonl_v1,
    read_embedding_manifest_v1,
    run_semantic_embedder_v1,
)
from zephyr_core.contracts.v2 import EmbeddingProviderConfigV1
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_emb1",
        "workflow_id": "wf_emb1",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "emb1",
    }


def _chunks_payload(*, count: int = 3) -> dict[str, object]:
    chunks: list[dict[str, object]] = []
    for index in range(count):
        text = "" if index == count - 1 and count >= 3 else f"Text {index}"
        chunks.append(
            {
                "schema_version": 1,
                "chunk_id": f"chunk_v1_{index:064x}",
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
                    "page_number": index + 1,
                    "metadata": {"filename": f"demo-{index}.pdf"},
                },
                "metadata": {"label": f"item-{index}"},
            }
        )
    return {"chunks": chunks}


def test_emb1_a_deterministic_local_via_provider_adapter(tmp_path: Path) -> None:
    payload = _chunks_payload()
    original = deepcopy(payload)
    result = run_semantic_embedder_v1(
        input_payload=payload,
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_provider_config_v1(
            provider_id="deterministic_local",
            model="deterministic-hash-v1",
            dimensions=16,
        ),
        output_dir=tmp_path / "deterministic_local",
    )

    assert payload == original
    assert result["provider_readiness"]["provider_id"] == "deterministic_local"
    assert result["manifest"]["provider"] == "deterministic_local"
    assert result["manifest"]["model"] == "deterministic-hash-v1"
    assert len(result["embedded_chunks"]) == 3
    assert (tmp_path / "deterministic_local" / "embedded_chunks.jsonl").exists()
    assert (tmp_path / "deterministic_local" / "embedding_manifest.json").exists()


def test_emb1_b_fake_semantic_provider_is_deterministic(tmp_path: Path) -> None:
    config = default_embedding_provider_config_v1(
        provider_id="fake_semantic",
        model="fake-semantic-v1",
        dimensions=16,
    )
    first = run_semantic_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=config,
        output_dir=tmp_path / "fake_a",
    )
    second = run_semantic_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=config,
        output_dir=tmp_path / "fake_b",
    )

    assert first["manifest"]["provider"] == "fake_semantic"
    assert first["manifest"]["model"] == "fake-semantic-v1"
    assert first["manifest"].get("metadata", {}).get("semantic_provider") is True
    assert [item["embedded_chunk_id"] for item in first["embedded_chunks"]] == [
        item["embedded_chunk_id"] for item in second["embedded_chunks"]
    ]
    assert (
        first["manifest"]["embedded_chunks_sha256"] == second["manifest"]["embedded_chunks_sha256"]
    )


def test_emb1_c_provider_batching_preserves_order(tmp_path: Path) -> None:
    result = run_semantic_embedder_v1(
        input_payload=_chunks_payload(count=5),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_provider_config_v1(
            provider_id="fake_semantic",
            model="fake-semantic-v1",
            dimensions=8,
            batch_size=2,
        ),
        output_dir=tmp_path / "batched",
    )

    assert [item["chunk_index"] for item in result["embedded_chunks"]] == [0, 1, 2, 3, 4]
    metadata = result["manifest"].get("metadata", {})
    assert metadata.get("provider_request_count") == 3
    assert metadata.get("provider_response_item_count") == 5


def test_emb1_i_unsupported_artifact_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Unsupported input_artifact_kind"):
        run_semantic_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="embedded_chunks",
            input_artifact_id="bad",
            context=_context(),
            config=default_embedding_provider_config_v1(provider_id="fake_semantic"),
            output_dir=tmp_path / "bad",
        )


def test_emb1_j_artifact_tamper_detection(tmp_path: Path) -> None:
    run_semantic_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_v1_demo",
        context=_context(),
        config=default_embedding_provider_config_v1(provider_id="fake_semantic"),
        output_dir=tmp_path / "tamper",
    )
    manifest_path = tmp_path / "tamper" / "embedding_manifest.json"
    embedded_path = tmp_path / "tamper" / "embedded_chunks.jsonl"

    manifest = read_embedding_manifest_v1(manifest_path)
    readback = read_embedded_chunks_jsonl_v1(embedded_path, manifest=manifest)
    assert len(readback) == 3

    embedded_path.write_text(
        embedded_path.read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        read_embedding_manifest_v1(manifest_path)


def test_emb1_h_invalid_config_and_secret_metadata_are_rejected(tmp_path: Path) -> None:
    config = default_embedding_provider_config_v1(provider_id="fake_semantic")
    with pytest.raises((TypeError, ValueError)):
        run_semantic_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="chunks",
            input_artifact_id="chunks_v1_demo",
            context=_context(),
            config=cast(EmbeddingProviderConfigV1, {**config, "batch_size": 0}),
            output_dir=tmp_path / "invalid",
        )
    with pytest.raises((TypeError, ValueError)):
        run_semantic_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="chunks",
            input_artifact_id="chunks_v1_demo",
            context=_context(),
            config=cast(
                EmbeddingProviderConfigV1,
                {**config, "metadata": {"api_key": "bad"}},
            ),
            output_dir=tmp_path / "secret",
        )


def test_semantic_manifest_does_not_serialize_fake_secret(tmp_path: Path) -> None:
    config = default_embedding_provider_config_v1(
        provider_id="openai_compatible",
        model="text-embedding-test",
        base_url="https://example.invalid/v1",
        api_key_env_var="ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
        live_enabled=False,
    )
    with pytest.raises(ValueError):
        run_semantic_embedder_v1(
            input_payload=_chunks_payload(),
            input_artifact_kind="chunks",
            input_artifact_id="chunks_v1_demo",
            context=_context(),
            config=config,
            output_dir=tmp_path / "disabled_openai",
            env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": "sk-should-not-serialize"},
        )
    artifact_root = tmp_path / "disabled_openai"
    if artifact_root.exists():
        artifact_text = "\n".join(
            path.read_text(encoding="utf-8") for path in artifact_root.rglob("*") if path.is_file()
        )
        assert "sk-should-not-serialize" not in artifact_text
