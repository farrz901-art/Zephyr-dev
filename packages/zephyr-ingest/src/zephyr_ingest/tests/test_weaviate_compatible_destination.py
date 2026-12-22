from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any, cast

import pytest

from uns_stream.embedding.deterministic import (
    default_embedding_config_v1,
    run_deterministic_local_embedder_v1,
)
from uns_stream.vector_staging.payload import (
    default_vector_payload_config_v1,
    run_vector_stager_v1,
)
from zephyr_ingest.destinations import remote_vector as remote_vector_mod
from zephyr_ingest.destinations import weaviate_compatible as weaviate_mod
from zephyr_ingest.destinations.remote_vector import (
    build_remote_vector_batch_request_v1,
    default_remote_vector_destination_config_v1,
    run_remote_vector_destination_write_v1,
)
from zephyr_ingest.destinations.weaviate_compatible import (
    build_weaviate_compatible_request_v1,
    parse_weaviate_compatible_response_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    import hashlib

    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _embedder_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec2_embed",
        "workflow_id": "wf_vec2",
        "workflow_plan_id": "wfplan_v1_vec2",
        "compile_id": "wfcompile_v1_vec2",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "vec2",
    }


def _stager_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec2_stage",
        "workflow_id": "wf_vec2",
        "workflow_plan_id": "wfplan_v1_vec2",
        "compile_id": "wfcompile_v1_vec2",
        "lane_id": "lane_vector",
        "node_id": "node_vector_stager",
        "module_id": "vector_stager",
        "pipeline_version": "vec2",
    }


def _destination_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec2_dest",
        "workflow_id": "wf_vec2",
        "workflow_plan_id": "wfplan_v1_vec2",
        "compile_id": "wfcompile_v1_vec2",
        "lane_id": "lane_vector",
        "node_id": "node_weaviate_compatible",
        "module_id": "weaviate_compatible",
        "pipeline_version": "vec2",
    }


def _chunks_payload() -> dict[str, object]:
    chunks: list[dict[str, object]] = []
    for index, text in enumerate(["Alpha", "Beta", "Gamma"]):
        chunks.append(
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
                    "page_number": index + 1,
                    "metadata": {"filename": f"file_{index}.pdf"},
                },
                "metadata": {"label": f"chunk_{index}"},
            }
        )
    return {"chunks": chunks}


def _vector_payload(tmp_path: Path) -> dict[str, object]:
    embedding = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(),
        input_artifact_kind="chunks",
        input_artifact_id="chunks_demo",
        context=cast(Any, _embedder_context()),
        config=default_embedding_config_v1(),
        output_dir=tmp_path / "_embedder",
    )
    staged = run_vector_stager_v1(
        input_payload={"embedded_chunks": embedding["embedded_chunks"]},
        input_artifact_kind="embedded_chunks",
        input_artifact_id="embedded_demo",
        context=cast(Any, _stager_context()),
        config=default_vector_payload_config_v1(),
        output_dir=tmp_path / "_stager",
    )
    return {"records": staged["records"]}


def test_weaviate_compatible_request_builder_is_deterministic(tmp_path: Path) -> None:
    config = default_remote_vector_destination_config_v1(
        destination_id="weaviate_compatible",
        collection_name="ZephyrTest",
        endpoint_url="https://example.invalid",
        api_key_env_var="ZEPHYR_TEST_WEAVIATE_API_KEY",
        live_enabled=True,
        dry_run=False,
    )
    batch_request = build_remote_vector_batch_request_v1(
        input_payload=_vector_payload(tmp_path),
        input_artifact_kind="vector_payload",
        config=config,
    )
    payload = cast(
        "dict[str, Any]",
        build_weaviate_compatible_request_v1(batch_request=batch_request, config=config),
    )

    assert payload["objects"][0]["class"] == "ZephyrTest"
    assert "vector" in payload["objects"][0]
    assert payload["objects"][0]["id"].startswith("point_v1_")
    assert "api_key" not in str(payload).lower()


def test_weaviate_compatible_response_parser_handles_success_and_partial_failure(
    tmp_path: Path,
) -> None:
    config = default_remote_vector_destination_config_v1(
        destination_id="weaviate_compatible",
        collection_name="ZephyrTest",
        endpoint_url="https://example.invalid",
        api_key_env_var="ZEPHYR_TEST_WEAVIATE_API_KEY",
        live_enabled=True,
        dry_run=False,
    )
    batch_request = build_remote_vector_batch_request_v1(
        input_payload=_vector_payload(tmp_path),
        input_artifact_kind="vector_payload",
        config=config,
    )
    success = parse_weaviate_compatible_response_v1(
        response_payload={
            "objects": [
                {"id": record["point_id"], "result": {"status": "SUCCESS"}}
                for record in batch_request["records"]
            ]
        },
        batch_request=batch_request,
    )
    partial = parse_weaviate_compatible_response_v1(
        response_payload={
            "objects": [
                {"id": batch_request["records"][0]["point_id"], "result": {"status": "SUCCESS"}},
                {
                    "id": batch_request["records"][1]["point_id"],
                    "result": {
                        "status": "FAILED",
                        "errors": {"error": [{"message": "remote rejection"}]},
                    },
                },
                {"id": batch_request["records"][2]["point_id"], "result": {"status": "SUCCESS"}},
            ]
        },
        batch_request=batch_request,
    )

    assert all(record["status"] == "accepted" for record in success)
    assert partial[1]["status"] == "failed"
    assert partial[1]["vector_payload_id"] == batch_request["records"][1]["vector_payload_id"]


def test_weaviate_compatible_stub_write_path_avoids_network(tmp_path: Path) -> None:
    stub_calls: list[dict[str, object]] = []

    def stub_http_client(
        *,
        request_url: str,
        request_body: bytes,
        headers: dict[str, str],
        timeout_seconds: float | None,
    ) -> dict[str, object]:
        stub_calls.append(
            {
                "request_url": request_url,
                "request_body": request_body.decode("utf-8"),
                "timeout_seconds": timeout_seconds,
            }
        )
        return {
            "objects": [
                {"id": "point_0", "result": {"status": "SUCCESS"}},
                {"id": "point_1", "result": {"status": "SUCCESS"}},
                {"id": "point_2", "result": {"status": "SUCCESS"}},
            ]
        }

    result = run_remote_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_remote_vector_destination_config_v1(
            destination_id="weaviate_compatible",
            collection_name="ZephyrTest",
            endpoint_url="https://example.invalid",
            api_key_env_var="ZEPHYR_TEST_WEAVIATE_API_KEY",
            live_enabled=True,
            dry_run=False,
        ),
        output_dir=tmp_path / "stub_write",
        env={"ZEPHYR_TEST_WEAVIATE_API_KEY": "fake-secret"},
        http_client=stub_http_client,
    )

    assert result["status"] == "success"
    assert result["accepted_count"] == 3
    assert len(stub_calls) == 1
    assert "/v1/batch/objects" in cast(str, stub_calls[0]["request_url"])
    assert "fake-secret" not in cast(str, stub_calls[0]["request_body"])


def test_weaviate_compatible_default_disabled_write_fails_fast(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not runtime-ready"):
        run_remote_vector_destination_write_v1(
            input_payload=_vector_payload(tmp_path),
            input_artifact_kind="vector_payload",
            input_artifact_id="vector_payload_demo",
            context=cast(Any, _destination_context()),
            config=default_remote_vector_destination_config_v1(
                destination_id="weaviate_compatible",
                collection_name="ZephyrTest",
                endpoint_url="https://example.invalid",
                api_key_env_var="ZEPHYR_TEST_WEAVIATE_API_KEY",
                live_enabled=False,
                dry_run=False,
            ),
            output_dir=tmp_path / "disabled",
        )


def test_no_remote_clients_or_nonstdlib_network_imports() -> None:
    remote_source = inspect.getsource(remote_vector_mod)
    weaviate_source = inspect.getsource(weaviate_mod)

    assert "urllib_request" in weaviate_source
    for blocked in (
        "import requests",
        "import httpx",
        "import weaviate",
        "import qdrant",
        "import pinecone",
        "import pymilvus",
        "import openai",
        "import socket",
        "import subprocess",
    ):
        assert blocked not in remote_source
        assert blocked not in weaviate_source
