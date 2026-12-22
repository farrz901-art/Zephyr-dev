from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_ingest.sources.source_artifacts import (
    default_source_artifact_config_v1,
    read_source_artifact_manifest_v1,
    read_source_artifact_payload_v1,
    read_source_artifact_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_TEXT_SHA_ALPHA = "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"
_TEXT_SHA_BETA = "f44e64e75f3948e9f73f8dfa94721c4ce8cbb4f265c4790c702b2d41cfbf2753"
_VECTOR_SHA = "b1957c9ccff6e9ac5a5d2e1bcc260ec633e3a4030e2db8279676c1ef602110ae"


def _chunk_source() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "part_demo",
        "source_element_ids": ["el_1"],
        "source_sha256": None,
        "page_number": 1,
    }


def _chunk_payload() -> dict[str, object]:
    return {
        "chunks": [
            {
                "schema_version": 1,
                "chunk_id": "chunk_v1_demo",
                "chunk_index": 0,
                "strategy": "by_character",
                "text": "alpha",
                "text_sha256": _TEXT_SHA_ALPHA,
                "char_start": 0,
                "char_end": 5,
                "source": _chunk_source(),
                "metadata": {"section": "alpha"},
            }
        ]
    }


def test_read_source_artifact_v1_supports_inline_source_kinds(tmp_path: Path) -> None:
    text_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="inline_text_documents",
            source_id="src_text_demo",
        ),
        inline_payload={
            "text_documents": [
                {
                    "document_id": "doc_1",
                    "text": "alpha",
                    "text_sha256": _TEXT_SHA_ALPHA,
                    "metadata": {"kind": "demo"},
                    "source": None,
                }
            ]
        },
        output_dir=tmp_path / "text_docs",
    )
    partition_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="inline_partition_elements",
            source_id="src_partition_demo",
        ),
        inline_payload={
            "elements": [{"element_id": "el_1", "text": "alpha", "metadata": {"page_number": 1}}]
        },
        output_dir=tmp_path / "partition",
    )
    chunk_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="inline_chunks",
            source_id="src_chunks_demo",
        ),
        inline_payload=_chunk_payload(),
        output_dir=tmp_path / "chunks",
    )

    assert text_result["output_artifact_kind"] == "text_documents"
    assert partition_result["output_artifact_kind"] == "partition_elements"
    assert chunk_result["output_artifact_kind"] == "chunks"
    assert (tmp_path / "text_docs" / "source_artifact_payload.json").exists()
    assert (tmp_path / "partition" / "source_artifact_manifest.json").exists()
    assert (
        read_source_artifact_payload_v1(
            payload_path=tmp_path / "chunks" / "source_artifact_payload.json"
        )
        == chunk_result["payload"]
    )


def test_read_source_artifact_v1_local_text_file_and_round_trip(tmp_path: Path) -> None:
    source_path = tmp_path / "demo.md"
    source_path.write_text("# Demo\n\nalpha beta\n", encoding="utf-8")

    result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="local_text_file",
            source_id="local_text_demo",
            path=str(source_path),
        ),
        output_dir=tmp_path / "local_text",
    )

    assert result["output_artifact_kind"] == "text_documents"
    document = cast("dict[str, Any]", result["payload"])["text_documents"][0]
    assert document["metadata"]["filename"] == "demo.md"
    assert result["manifest"]["source_ref"]["source_uri"] == "local_text_file://demo.md"
    manifest = read_source_artifact_manifest_v1(
        manifest_path=tmp_path / "local_text" / "source_artifact_manifest.json"
    )
    assert manifest["payload_sha256"] == result["manifest"]["payload_sha256"]
    assert "Demo" in document["text"]


def test_read_source_artifact_v1_normalizes_existing_chunk_records(tmp_path: Path) -> None:
    result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="existing_chunk_records",
            source_id="existing_chunk_demo",
        ),
        inline_payload={
            "records": [
                {
                    "id": "legacy_chunk_1",
                    "text": "beta",
                    "text_sha256": _TEXT_SHA_BETA,
                    "metadata": {"page_number": 2},
                }
            ]
        },
        output_dir=tmp_path / "existing_chunks",
    )

    chunk = cast("dict[str, Any]", result["payload"])["chunks"][0]
    assert result["output_artifact_kind"] == "chunks"
    assert chunk["text"] == "beta"
    assert chunk["source"]["source_artifact_kind"] == "existing_chunk"


def test_read_source_artifact_v1_preserves_existing_vector_records(tmp_path: Path) -> None:
    result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="existing_vector_records",
            source_id="existing_vector_demo",
        ),
        inline_payload={
            "existing_vectors": [
                {
                    "record_id": "vec_1",
                    "text": "alpha",
                    "vector": [0.1, 0.2],
                    "vector_sha256": _VECTOR_SHA,
                    "metadata": {"collection": "demo"},
                }
            ]
        },
        output_dir=tmp_path / "existing_vectors",
    )

    assert result["output_artifact_kind"] == "existing_vector"
    payload = cast("dict[str, Any]", result["payload"])
    assert payload["existing_vectors"][0]["vector"] == [0.1, 0.2]
    assert (tmp_path / "existing_vectors" / "source_artifact_payload.json").exists()


def test_read_source_artifact_v1_rejects_unsupported_files_and_unsafe_paths(tmp_path: Path) -> None:
    pdf_path = tmp_path / "demo.pdf"
    pdf_path.write_bytes(b"%PDF-1.7 fake")
    directory_path = tmp_path / "nested"
    directory_path.mkdir()
    large_path = tmp_path / "large.txt"
    large_path.write_text("a" * 32, encoding="utf-8")

    with pytest.raises(ValueError, match="does not support '.pdf'"):
        read_source_artifact_v1(
            config=default_source_artifact_config_v1(
                source_kind="local_text_file",
                source_id="pdf_demo",
                path=str(pdf_path),
            ),
            output_dir=tmp_path / "pdf_reject",
        )

    with pytest.raises(ValueError, match="directory paths are not supported"):
        read_source_artifact_v1(
            config=default_source_artifact_config_v1(
                source_kind="local_text_file",
                source_id="dir_demo",
                path=str(directory_path),
            ),
            output_dir=tmp_path / "dir_reject",
        )

    with pytest.raises(ValueError, match="path traversal"):
        read_source_artifact_v1(
            config=default_source_artifact_config_v1(
                source_kind="local_text_file",
                source_id="traversal_demo",
                path="..\\unsafe.txt",
            ),
            output_dir=tmp_path / "traversal_reject",
        )

    with pytest.raises(ValueError, match="path traversal"):
        read_source_artifact_v1(
            config=default_source_artifact_config_v1(
                source_kind="local_text_file",
                source_id="traversal_demo_posix",
                path="../unsafe.txt",
            ),
            output_dir=tmp_path / "traversal_reject_posix",
        )

    with pytest.raises(ValueError, match="exceeds max_bytes"):
        read_source_artifact_v1(
            config=default_source_artifact_config_v1(
                source_kind="local_text_file",
                source_id="large_demo",
                path=str(large_path),
                max_bytes=8,
            ),
            output_dir=tmp_path / "large_reject",
        )


def test_read_source_artifact_v1_rejects_secret_metadata_and_is_deterministic(
    tmp_path: Path,
) -> None:
    config = default_source_artifact_config_v1(
        source_kind="inline_chunks",
        source_id="deterministic_demo",
    )
    left = read_source_artifact_v1(
        config=config,
        inline_payload=_chunk_payload(),
        output_dir=tmp_path / "left",
    )
    right = read_source_artifact_v1(
        config=config,
        inline_payload=_chunk_payload(),
        output_dir=tmp_path / "right",
    )

    assert left["manifest"]["payload_sha256"] == right["manifest"]["payload_sha256"]
    assert left["manifest"]["config_sha256"] == right["manifest"]["config_sha256"]
    assert left["output_artifact_id"] == right["output_artifact_id"]

    with pytest.raises(ValueError, match="secret-like"):
        read_source_artifact_v1(
            config=default_source_artifact_config_v1(
                source_kind="inline_text_documents",
                source_id="secret_demo",
                metadata={"api_key": "sk-secret"},
            ),
            inline_payload={"text_documents": [{"text": "alpha"}]},
            output_dir=tmp_path / "secret",
        )
