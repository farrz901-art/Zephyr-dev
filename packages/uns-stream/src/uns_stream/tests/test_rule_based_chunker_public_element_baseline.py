from __future__ import annotations

import ast
import hashlib
import inspect
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal

import uns_stream.chunking.rule_based as rule_based_mod
from uns_stream.artifact_provenance import (
    build_file_partition_public_output_provenance_v1,
    validate_uns_artifact_provenance_payload_v1,
)
from uns_stream.chunking.rule_based import (
    default_chunking_config_v1,
    run_rule_based_chunker_v1,
)
from uns_stream.local_partition_public_output import (
    public_elements_from_file_partition_result_v1,
    public_elements_from_selected_html_text_v1,
    write_public_elements_jsonl_from_file_partition_result_v1,
)
from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    run_safe_local_file_partition_v1,
)
from zephyr_core.contracts.v2.chunk_contracts import ChunkV1, validate_chunk_v1
from zephyr_core.contracts.v2.file_artifact_partition_contracts import LocalFileArtifactV1
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1
from zephyr_core.contracts.v2.public_element_contracts import (
    PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
    PublicElementV1,
    validate_public_element_v1,
)

_FORBIDDEN_CHUNK_MARKERS = (
    "embedding",
    "vector",
    "provider_model",
    "model_name",
    "api_key",
    "secret",
    "token",
    "raw_backend",
    "raw_parser",
)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_p2_g05",
        "workflow_id": "wf_p2_g05",
        "workflow_plan_id": "wfplan_v1_p2g05abcdef123456789",
        "compile_id": "wfcompile_v1_p2g05abcdef12345",
        "lane_id": "lane_uns",
        "node_id": "node_chunker",
        "module_id": "chunker",
        "pipeline_version": "p2-g05",
    }


def _local_file_artifact(path: Path, *, source_id: str) -> LocalFileArtifactV1:
    raw = path.read_bytes()
    extension = path.suffix.lower()
    media_type = "text/plain" if extension == ".txt" else "text/markdown"
    return {
        "schema_version": 1,
        "artifact_kind": "local_file_artifact",
        "file_artifact_id": f"local_file_{_sha256_bytes(raw)[:24]}",
        "source_id": source_id,
        "filename": path.name,
        "stem": path.stem,
        "extension": extension,
        "media_type": media_type,
        "size_bytes": len(raw),
        "content_sha256": _sha256_bytes(raw),
        "path": str(path),
        "path_identity_sha256": None,
        "metadata": {"source": {"kind": "p2_g05_chunk_fixture"}},
    }


def _partition_public_elements(
    tmp_path: Path,
    *,
    extension: Literal[".txt", ".md"],
    source_id: str,
    content: str,
) -> tuple[list[PublicElementV1], dict[str, object]]:
    source_path = tmp_path / f"slice{extension}"
    source_path.write_text(content, encoding="utf-8")
    artifact = _local_file_artifact(source_path, source_id=source_id)
    strategy: Literal["basic_text", "markdown_blocks"] = (
        "basic_text" if extension == ".txt" else "markdown_blocks"
    )
    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy=strategy),
        output_dir=tmp_path / f"{source_id}_partition",
    )
    public_path, public_sha256 = write_public_elements_jsonl_from_file_partition_result_v1(
        result,
        tmp_path / f"{source_id}_public",
    )
    selected_path: Literal["text", "markdown"] = "text" if extension == ".txt" else "markdown"
    provenance = build_file_partition_public_output_provenance_v1(
        result=result,
        public_elements_path=public_path,
        public_elements_sha256=public_sha256,
        selected_path=selected_path,
    )
    return list(public_elements_from_file_partition_result_v1(result)), provenance


def _chunk_input(elements: Sequence[PublicElementV1]) -> dict[str, object]:
    return {"elements": [dict(element) for element in elements]}


def _element_ids(elements: Sequence[PublicElementV1]) -> set[str]:
    return {element["element_id"] for element in elements}


def _validate_chunk_refs(
    *,
    chunks: Sequence[ChunkV1],
    elements: Sequence[PublicElementV1],
    source_ref: str,
) -> None:
    valid_ids = _element_ids(elements)
    assert chunks
    for chunk in chunks:
        validated = validate_chunk_v1(chunk)
        source_ids = validated["source"]["source_element_ids"]
        assert source_ids
        assert set(source_ids).issubset(valid_ids)
        source_metadata = validated["source"].get("metadata", {})
        assert isinstance(source_metadata, Mapping)
        assert source_metadata.get("source_ref") == source_ref
        chunk_metadata = validated.get("metadata", {})
        assert isinstance(chunk_metadata, Mapping)
        assert chunk_metadata.get("source_ref") == source_ref
        boundary_policy = chunk_metadata.get("boundary_policy")
        assert isinstance(boundary_policy, Mapping)
        assert boundary_policy["source_ref_policy"] == "preserve_public_element_source_ref_metadata"
        assert boundary_policy["split_policy"] == "deterministic_character_window"


def _assert_no_vector_or_provider_payload(value: object) -> None:
    serialized = json.dumps(value, sort_keys=True)
    lowered = serialized.lower()
    for marker in _FORBIDDEN_CHUNK_MARKERS:
        assert marker not in lowered


def test_selected_text_chunks_are_deterministic_and_reference_p2_g04_provenance(
    tmp_path: Path,
) -> None:
    elements, provenance = _partition_public_elements(
        tmp_path,
        extension=".txt",
        source_id="src_p2_g05_text",
        content=(
            "Alpha paragraph starts the selected text fixture.\n\n"
            "Beta paragraph proves deterministic rule-based chunking.\n\n"
            "Gamma paragraph closes the source text."
        ),
    )
    validated_provenance = validate_uns_artifact_provenance_payload_v1(provenance)
    config = default_chunking_config_v1(strategy="by_character", max_chars=70)

    first = run_rule_based_chunker_v1(
        input_payload=_chunk_input(elements),
        input_artifact_kind="partition_elements",
        input_artifact_id="elements_jsonl_p2_g05_text",
        context=_context(),
        config=config,
        output_dir=tmp_path / "first_chunks",
    )
    second = run_rule_based_chunker_v1(
        input_payload=_chunk_input(elements),
        input_artifact_kind="partition_elements",
        input_artifact_id="elements_jsonl_p2_g05_text",
        context=_context(),
        config=config,
        output_dir=tmp_path / "second_chunks",
    )

    assert validated_provenance["source_ref"] == "src_p2_g05_text"
    assert [chunk["chunk_id"] for chunk in first["chunks"]] == [
        chunk["chunk_id"] for chunk in second["chunks"]
    ]
    assert [chunk["text"] for chunk in first["chunks"]] == [
        chunk["text"] for chunk in second["chunks"]
    ]
    assert first["manifest"]["chunks_sha256"] == second["manifest"]["chunks_sha256"]
    _validate_chunk_refs(
        chunks=first["chunks"],
        elements=elements,
        source_ref="src_p2_g05_text",
    )
    assert {path.name for path in (tmp_path / "first_chunks").iterdir()} == {
        "chunks.jsonl",
        "chunk_manifest.json",
    }
    _assert_no_vector_or_provider_payload(first)


def test_selected_markdown_chunks_are_title_aware_and_refs_are_valid(tmp_path: Path) -> None:
    elements, _provenance = _partition_public_elements(
        tmp_path,
        extension=".md",
        source_id="src_p2_g05_markdown",
        content=(
            "# First Section\n\n"
            "Intro body remains with the first title.\n\n"
            "# Second Section\n\n"
            "- deterministic item one\n"
            "- deterministic item two\n"
        ),
    )

    result = run_rule_based_chunker_v1(
        input_payload=_chunk_input(elements),
        input_artifact_kind="partition_elements",
        input_artifact_id="elements_jsonl_p2_g05_markdown",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=120),
        output_dir=tmp_path / "markdown_chunks",
    )

    section_titles: list[object] = []
    for chunk in result["chunks"]:
        metadata = chunk.get("metadata", {})
        assert isinstance(metadata, Mapping)
        section_titles.append(metadata["section_title"])
    assert section_titles == ["First Section", "Second Section"]
    _validate_chunk_refs(
        chunks=result["chunks"],
        elements=elements,
        source_ref="src_p2_g05_markdown",
    )
    _assert_no_vector_or_provider_payload(result)


def test_selected_html_chunks_preserve_source_ref_without_raw_script_or_style(
    tmp_path: Path,
) -> None:
    html_text = (
        "<html><body><h1>Visible HTML Title</h1>"
        "<script>const token = 'sk-secret';</script>"
        "<style>.hidden { display: none; }</style>"
        "<p>Visible HTML paragraph.</p></body></html>"
    )
    elements = list(
        public_elements_from_selected_html_text_v1(
            html_text,
            source_id="src_p2_g05_html",
            file_artifact_id="selected_html_p2_g05",
            filename="slice.html",
        )
    )

    result = run_rule_based_chunker_v1(
        input_payload=_chunk_input(elements),
        input_artifact_kind="partition_elements",
        input_artifact_id="elements_jsonl_p2_g05_html",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=80),
        output_dir=tmp_path / "html_chunks",
    )

    chunk_text = "\n".join(chunk["text"] for chunk in result["chunks"])
    assert "Visible HTML Title" in chunk_text
    assert "Visible HTML paragraph." in chunk_text
    assert "sk-secret" not in chunk_text
    assert "display: none" not in chunk_text
    _validate_chunk_refs(
        chunks=result["chunks"],
        elements=elements,
        source_ref="src_p2_g05_html",
    )
    _assert_no_vector_or_provider_payload(result)


def test_oversized_public_element_splits_deterministically_without_truncation(
    tmp_path: Path,
) -> None:
    text = "0123456789" * 9
    element = validate_public_element_v1(
        {
            "schema_version": PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
            "type": "NarrativeText",
            "element_id": "el_oversized",
            "text": text,
            "metadata": {
                "source_id": "src_p2_g05_oversized",
                "content_sha256": _sha256_text(text),
                "canonical_output": "PublicElementV1",
            },
        }
    )

    result = run_rule_based_chunker_v1(
        input_payload=_chunk_input([element]),
        input_artifact_kind="partition_elements",
        input_artifact_id="elements_jsonl_p2_g05_oversized",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=20),
        output_dir=tmp_path / "oversized_chunks",
    )

    assert len(result["chunks"]) == 5
    assert "".join(chunk["text"] for chunk in result["chunks"]) == text
    assert all(
        chunk["source"]["source_element_ids"] == ["el_oversized"] for chunk in result["chunks"]
    )
    assert [chunk["chunk_index"] for chunk in result["chunks"]] == [0, 1, 2, 3, 4]
    _assert_no_vector_or_provider_payload(result)


def test_empty_public_elements_are_skipped_without_dangling_refs(tmp_path: Path) -> None:
    element = validate_public_element_v1(
        {
            "schema_version": PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
            "type": "PageBreak",
            "element_id": "el_empty",
            "text": "",
            "metadata": {
                "source_id": "src_p2_g05_empty",
                "content_sha256": _sha256_text(""),
                "canonical_output": "PublicElementV1",
            },
        }
    )

    result = run_rule_based_chunker_v1(
        input_payload=_chunk_input([element]),
        input_artifact_kind="partition_elements",
        input_artifact_id="elements_jsonl_p2_g05_empty",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=20),
        output_dir=tmp_path / "empty_chunks",
    )

    assert result["chunks"] == []
    assert result["manifest"]["chunk_count"] == 0
    assert result["manifest"]["chunks_sha256"] == _sha256_text("")
    assert {path.name for path in (tmp_path / "empty_chunks").iterdir()} == {
        "chunks.jsonl",
        "chunk_manifest.json",
    }
    _assert_no_vector_or_provider_payload(result)


def test_large_public_element_document_chunk_count_sanity(tmp_path: Path) -> None:
    elements: list[PublicElementV1] = []
    for index in range(200):
        text = f"Paragraph {index:03d} has deterministic local chunking content."
        elements.append(
            validate_public_element_v1(
                {
                    "schema_version": PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
                    "type": "NarrativeText",
                    "element_id": f"el_large_{index:03d}",
                    "text": text,
                    "metadata": {
                        "source_id": "src_p2_g05_large",
                        "content_sha256": _sha256_text(text),
                        "canonical_output": "PublicElementV1",
                    },
                }
            )
        )

    result = run_rule_based_chunker_v1(
        input_payload=_chunk_input(elements),
        input_artifact_kind="partition_elements",
        input_artifact_id="elements_jsonl_p2_g05_large",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=500),
        output_dir=tmp_path / "large_chunks",
    )

    assert 1 < len(result["chunks"]) < 30
    _validate_chunk_refs(
        chunks=result["chunks"],
        elements=elements,
        source_ref="src_p2_g05_large",
    )
    _assert_no_vector_or_provider_payload(result)


def test_rule_based_chunker_imports_no_embedding_vector_provider_modules() -> None:
    forbidden_modules = {
        "uns_stream.embedding",
        "uns_stream.vector_staging",
        "zephyr_vlm",
    }
    imported_modules: set[str] = set()
    tree = ast.parse(inspect.getsource(rule_based_mod))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.add(node.module)

    assert imported_modules.isdisjoint(forbidden_modules)
