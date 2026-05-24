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
from zephyr_ingest.destinations import local_vector as local_vector_mod
from zephyr_ingest.destinations.local_vector import (
    default_local_vector_destination_config_v1,
    read_local_vector_destination_manifest_v1,
    read_local_vector_index_jsonl_v1,
    run_local_vector_destination_write_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    import hashlib

    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _embedder_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec1_embed",
        "workflow_id": "wf_vec1",
        "workflow_plan_id": "wfplan_v1_vec1",
        "compile_id": "wfcompile_v1_vec1",
        "lane_id": "lane_vector",
        "node_id": "node_embedder",
        "module_id": "embedder",
        "pipeline_version": "vec1",
    }


def _stager_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec1_stage",
        "workflow_id": "wf_vec1",
        "workflow_plan_id": "wfplan_v1_vec1",
        "compile_id": "wfcompile_v1_vec1",
        "lane_id": "lane_vector",
        "node_id": "node_vector_stager",
        "module_id": "vector_stager",
        "pipeline_version": "vec1",
    }


def _destination_context() -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": "run_vec1_dest",
        "workflow_id": "wf_vec1",
        "workflow_plan_id": "wfplan_v1_vec1",
        "compile_id": "wfcompile_v1_vec1",
        "lane_id": "lane_vector",
        "node_id": "node_local_vector",
        "module_id": "local_vector",
        "pipeline_version": "vec1",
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


def test_basic_vector_payload_to_local_vector_index(tmp_path: Path) -> None:
    result = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(collection_name="demo"),
        output_dir=tmp_path / "local_vector",
    )

    manifest_path = tmp_path / "local_vector" / "local_vector_destination_manifest.json"
    index_path = tmp_path / "local_vector" / "local_vector_index.jsonl"
    manifest = read_local_vector_destination_manifest_v1(manifest_path)
    records = read_local_vector_index_jsonl_v1(index_path, manifest=manifest)

    assert result["status"] == "success"
    assert index_path.exists()
    assert manifest_path.exists()
    assert manifest["write_count"] == 3
    assert len(records) == 3
    assert records[0]["point_id"].startswith("point_v1_")


def test_deterministic_repeat_is_stable(tmp_path: Path) -> None:
    left = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path / "left_input"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(collection_name="demo"),
        output_dir=tmp_path / "left",
    )
    right = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path / "right_input"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(collection_name="demo"),
        output_dir=tmp_path / "right",
    )

    assert left["manifest"]["local_index_sha256"] == right["manifest"]["local_index_sha256"]
    assert left["write_count"] == right["write_count"]


def test_idempotent_upsert_and_skip_modes(tmp_path: Path) -> None:
    base_payload = _vector_payload(tmp_path / "base_input")
    first = run_local_vector_destination_write_v1(
        input_payload=base_payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(collection_name="demo"),
        output_dir=tmp_path / "overwrite_true",
    )
    updated_payload = cast(
        "dict[str, object]",
        {"records": list(cast("list[dict[str, object]]", base_payload["records"]))},
    )
    updated_records = cast("list[dict[str, object]]", updated_payload["records"])
    updated_records[0] = dict(updated_records[0])
    updated_records[0]["metadata"] = {"custom_marker": "changed_marker"}
    updated_point_id = cast("str", updated_records[0]["point_id"])
    second = run_local_vector_destination_write_v1(
        input_payload=updated_payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="demo",
            allow_overwrite=True,
        ),
        output_dir=tmp_path / "overwrite_true",
    )
    overwrite_records = read_local_vector_index_jsonl_v1(
        tmp_path / "overwrite_true" / "local_vector_index.jsonl",
    )

    run_local_vector_destination_write_v1(
        input_payload=base_payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="demo",
            allow_overwrite=False,
        ),
        output_dir=tmp_path / "overwrite_false",
    )
    skipped = run_local_vector_destination_write_v1(
        input_payload=updated_payload,
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="demo",
            allow_overwrite=False,
        ),
        output_dir=tmp_path / "overwrite_false",
    )
    skipped_records = read_local_vector_index_jsonl_v1(
        tmp_path / "overwrite_false" / "local_vector_index.jsonl",
    )
    overwrite_record = next(
        record for record in overwrite_records if record["point_id"] == updated_point_id
    )
    skipped_record = next(
        record for record in skipped_records if record["point_id"] == updated_point_id
    )

    assert first["write_count"] == 3
    assert second["write_count"] == 3
    assert second["upsert_count"] == 3
    assert overwrite_record["metadata"]["custom_marker"] == "changed_marker"
    assert skipped["skipped_count"] == 3
    assert "custom_marker" not in skipped_record["metadata"]


@pytest.mark.parametrize("metadata_mode", ["preserve", "minimal", "none"])
def test_metadata_modes_behave_as_expected(tmp_path: Path, metadata_mode: str) -> None:
    result = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path / metadata_mode),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(
            collection_name="demo",
            metadata_mode=cast(Any, metadata_mode),
        ),
        output_dir=tmp_path / metadata_mode,
    )
    records = read_local_vector_index_jsonl_v1(
        tmp_path / metadata_mode / "local_vector_index.jsonl",
    )
    metadata = records[0]["metadata"]

    assert result["status"] == "success"
    if metadata_mode == "preserve":
        assert metadata["embedded_chunk_metadata"]["label"] == "chunk_1"
    elif metadata_mode == "minimal":
        assert "embedded_chunk_id" in metadata
        assert "embedded_chunk_metadata" not in metadata
    else:
        assert metadata == {}


def test_invalid_config_and_unsupported_artifacts_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        run_local_vector_destination_write_v1(
            input_payload=_vector_payload(tmp_path / "invalid"),
            input_artifact_kind="vector_payload",
            input_artifact_id="vector_payload_demo",
            context=cast(Any, _destination_context()),
            config=cast(
                Any,
                {**default_local_vector_destination_config_v1(), "collection_name": ""},
            ),
            output_dir=tmp_path / "invalid",
        )

    with pytest.raises(ValueError):
        run_local_vector_destination_write_v1(
            input_payload=_vector_payload(tmp_path / "bad_artifact"),
            input_artifact_kind="embedded_chunks",
            input_artifact_id="bad_artifact",
            context=cast(Any, _destination_context()),
            config=default_local_vector_destination_config_v1(),
            output_dir=tmp_path / "bad_artifact",
        )


def test_tamper_detection_and_secret_guard(tmp_path: Path) -> None:
    result = run_local_vector_destination_write_v1(
        input_payload=_vector_payload(tmp_path / "tamper_input"),
        input_artifact_kind="vector_payload",
        input_artifact_id="vector_payload_demo",
        context=cast(Any, _destination_context()),
        config=default_local_vector_destination_config_v1(collection_name="demo"),
        output_dir=tmp_path / "tamper",
    )
    manifest_path = tmp_path / "tamper" / "local_vector_destination_manifest.json"
    tampered_index_path = tmp_path / "tamper" / "local_vector_index.jsonl"
    tampered_index_path.write_text(
        tampered_index_path.read_text(encoding="utf-8") + '{"bad":true}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        read_local_vector_destination_manifest_v1(manifest_path)

    secret_payload = _vector_payload(tmp_path / "secret")
    records = cast("list[dict[str, object]]", secret_payload["records"])
    records[0] = dict(records[0])
    records[0]["metadata"] = {"api_key": "sk-test"}
    with pytest.raises(ValueError):
        run_local_vector_destination_write_v1(
            input_payload=secret_payload,
            input_artifact_kind="vector_payload",
            input_artifact_id="vector_payload_demo",
            context=cast(Any, _destination_context()),
            config=default_local_vector_destination_config_v1(collection_name="demo"),
            output_dir=tmp_path / "secret_out",
        )

    assert result["status"] == "success"


def test_no_remote_clients_or_network_imports() -> None:
    source = inspect.getsource(local_vector_mod)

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
        assert blocked not in source
