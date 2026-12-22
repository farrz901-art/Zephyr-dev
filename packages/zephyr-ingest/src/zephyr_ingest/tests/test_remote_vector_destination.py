from __future__ import annotations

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
from zephyr_ingest.destinations.remote_vector import (
    default_remote_vector_destination_config_v1,
    read_remote_vector_destination_manifest_v1,
    run_remote_vector_destination_write_v1,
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


def _destination_context(destination_id: str = "fake_remote_vector") -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec2_dest",
        "workflow_id": "wf_vec2",
        "workflow_plan_id": "wfplan_v1_vec2",
        "compile_id": "wfcompile_v1_vec2",
        "lane_id": "lane_vector",
        "node_id": "node_remote_vector",
        "module_id": destination_id,
        "pipeline_version": "vec2",
    }


def _chunks_payload(texts: list[str]) -> dict[str, object]:
    chunks: list[dict[str, object]] = []
    for index, text in enumerate(texts):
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


def _vector_payload(tmp_path: Path, texts: list[str] | None = None) -> dict[str, object]:
    embedding = run_deterministic_local_embedder_v1(
        input_payload=_chunks_payload(texts or ["Alpha", "Beta", "Gamma"]),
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


def test_fake_remote_vector_basic_write(tmp_path: Path) -> None:
    result = run_remote_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_remote_vector_destination_config_v1(collection_name="demo"),
        output_dir=tmp_path / "remote",
    )

    manifest_path = tmp_path / "remote" / "remote_vector_destination_manifest.json"
    request_path = tmp_path / "remote" / "remote_vector_request.json"
    response_path = tmp_path / "remote" / "remote_vector_response.json"
    manifest = read_remote_vector_destination_manifest_v1(manifest_path)

    assert result["status"] == "success"
    assert result["attempted_count"] == 3
    assert result["accepted_count"] == 3
    assert manifest["accepted_count"] == 3
    assert request_path.exists()
    assert response_path.exists()
    assert all(record["status"] == "accepted" for record in result["response_records"])


def test_fake_remote_vector_batching_is_deterministic(tmp_path: Path) -> None:
    payload = _vector_payload(tmp_path, texts=["a", "b", "c", "d", "e"])
    result = run_remote_vector_destination_write_v1(
        input_payload=payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_remote_vector_destination_config_v1(
            collection_name="demo",
            batch_size=2,
        ),
        output_dir=tmp_path / "batched",
    )

    assert result["status"] == "success"
    assert result["attempted_count"] == 5
    assert [record["point_id"] for record in result["response_records"]] == [
        record["point_id"] for record in cast("list[dict[str, object]]", payload["records"])
    ]


def test_fake_remote_vector_partial_failure_is_mapped(tmp_path: Path) -> None:
    config = default_remote_vector_destination_config_v1(collection_name="demo")
    config["metadata"] = {"simulate_error": "partial_failure"}
    result = run_remote_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path, texts=["a", "b", "c", "d", "e"]),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=config,
        output_dir=tmp_path / "partial",
    )

    assert result["status"] == "partial"
    assert result["failed_count"] > 0
    assert (
        result["accepted_count"] + result["failed_count"] + result["skipped_count"]
        == result["attempted_count"]
    )
    assert all(
        "sk-" not in (record["error_message"] or "") for record in result["response_records"]
    )


def test_invalid_config_and_unsupported_artifacts_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        run_remote_vector_destination_write_v1(
            input_payload=_vector_payload(tmp_path / "invalid"),
            input_artifact_kind="vector_payload",
            input_artifact_id="vector_payload_demo",
            context=cast(Any, _destination_context()),
            config=cast(
                Any,
                {**default_remote_vector_destination_config_v1(), "collection_name": ""},
            ),
            output_dir=tmp_path / "invalid",
        )

    with pytest.raises(ValueError):
        run_remote_vector_destination_write_v1(
            input_payload=_vector_payload(tmp_path / "bad_artifact"),
            input_artifact_kind="embedded_chunks",
            input_artifact_id="embedded_demo",
            context=cast(Any, _destination_context()),
            config=default_remote_vector_destination_config_v1(),
            output_dir=tmp_path / "bad_artifact",
        )


def test_tamper_detection_and_secret_guard(tmp_path: Path) -> None:
    run_remote_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path / "base"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_remote_vector_destination_config_v1(collection_name="demo"),
        output_dir=tmp_path / "tamper",
    )
    manifest_path = tmp_path / "tamper" / "remote_vector_destination_manifest.json"
    request_path = tmp_path / "tamper" / "remote_vector_request.json"
    request_path.write_text(
        request_path.read_text(encoding="utf-8") + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="request_sha256"):
        read_remote_vector_destination_manifest_v1(manifest_path)

    secret_payload = _vector_payload(tmp_path / "secret")
    records = cast("list[dict[str, object]]", secret_payload["records"])
    records[0] = dict(records[0])
    records[0]["metadata"] = {"api_key": "sk-test"}
    with pytest.raises(ValueError):
        run_remote_vector_destination_write_v1(
            input_payload=secret_payload,
            input_artifact_kind="vector_payload",
            input_artifact_id="vector_payload_demo",
            context=cast(Any, _destination_context()),
            config=default_remote_vector_destination_config_v1(collection_name="demo"),
            output_dir=tmp_path / "secret_out",
        )
