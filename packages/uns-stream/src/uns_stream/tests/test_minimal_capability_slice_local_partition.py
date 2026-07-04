from __future__ import annotations

import hashlib
import importlib
import json
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import cast

from uns_stream.local_partition_public_output import (
    public_elements_from_file_partition_result_v1,
    public_elements_from_selected_html_text_v1,
    write_public_elements_jsonl_from_file_partition_result_v1,
    write_public_elements_jsonl_from_selected_html_file_v1,
)
from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    run_safe_local_file_partition_v1,
)
from zephyr_core.contracts.v2.file_artifact_partition_contracts import LocalFileArtifactV1
from zephyr_core.contracts.v2.public_element_contracts import validate_public_element_v1

_FORBIDDEN_PUBLIC_METADATA_KEYS = {
    "api_key",
    "apikey",
    "token",
    "secret",
    "password",
    "passwd",
    "authorization",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
}
_FORBIDDEN_BRIDGE_IMPORTS = (
    "uns_stream._internal.paddleocr_runtime",
    "uns_stream._internal.ocr_agents",
    "uns_stream.ocr_agents",
    "uns_stream.paddleocr_runtime",
    "uns_stream.vector_staging",
    "zephyr_vlm",
    "zephyr_ingest",
    "it_stream",
    "zephyr_api",
)


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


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
        "metadata": {"source": {"kind": "minimal_capability_slice_fixture"}},
    }


def _jsonl_rows(path: Path) -> list[dict[str, object]]:
    text = path.read_text(encoding="utf-8")
    assert text.endswith("\n")
    return [json.loads(line) for line in text.splitlines()]


def _assert_no_forbidden_metadata(value: object) -> None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            assert str(key).lower() not in _FORBIDDEN_PUBLIC_METADATA_KEYS
            _assert_no_forbidden_metadata(item)
    elif isinstance(value, list):
        for item in cast("list[object]", value):
            _assert_no_forbidden_metadata(item)


def _assert_no_forbidden_outputs(output_dir: Path) -> None:
    forbidden_names = {
        "elements.md",
        "elements.markdown",
        "markdown_output.md",
        "parsed_document_output.json",
        "ocr_output.json",
        "vlm_output.json",
        "provider_model_output.json",
        "api_response.json",
        "benchmark_score.json",
        "delivery_receipt_details.json",
    }
    produced_names = {path.name for path in output_dir.iterdir()}
    assert produced_names.isdisjoint(forbidden_names)
    assert not any(path.suffix in {".md", ".markdown"} for path in output_dir.iterdir())
    assert not any(path.suffix in {".html", ".htm"} for path in output_dir.iterdir())
    assert not any(path.name.startswith("vector_runtime") for path in output_dir.iterdir())


def test_txt_slice_writes_deterministic_public_elements_jsonl(tmp_path: Path) -> None:
    source_path = tmp_path / "slice.txt"
    source_path.write_text(
        "Alpha paragraph for the minimal slice.\n\n"
        "Beta paragraph stays deterministic across runs.\n\n"
        "Gamma paragraph closes the fixture.\n",
        encoding="utf-8",
    )
    artifact = _local_file_artifact(source_path, source_id="src_minimal_slice_txt")
    config = default_file_partition_config_v1(strategy="basic_text")

    first_result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=config,
        output_dir=tmp_path / "first_partition",
    )
    second_result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=config,
        output_dir=tmp_path / "second_partition",
    )

    first_jsonl, first_sha = write_public_elements_jsonl_from_file_partition_result_v1(
        first_result,
        tmp_path / "first_public",
    )
    second_jsonl, second_sha = write_public_elements_jsonl_from_file_partition_result_v1(
        second_result,
        tmp_path / "second_public",
    )

    assert first_jsonl.exists()
    assert second_jsonl.exists()
    assert first_sha == second_sha
    assert first_jsonl.read_text(encoding="utf-8") == second_jsonl.read_text(encoding="utf-8")
    assert (tmp_path / "first_partition" / "file_partition_payload.json").exists()
    assert (tmp_path / "first_partition" / "file_partition_manifest.json").exists()
    assert (tmp_path / "second_partition" / "file_partition_payload.json").exists()
    assert (tmp_path / "second_partition" / "file_partition_manifest.json").exists()

    first_rows = _jsonl_rows(first_jsonl)
    second_rows = _jsonl_rows(second_jsonl)
    assert len(first_rows) == 3
    assert first_rows == second_rows
    assert [row["type"] for row in first_rows] == ["NarrativeText"] * 3
    assert [row["text"] for row in first_rows] == [
        "Alpha paragraph for the minimal slice.",
        "Beta paragraph stays deterministic across runs.",
        "Gamma paragraph closes the fixture.",
    ]
    assert [row["element_id"] for row in first_rows] == [row["element_id"] for row in second_rows]
    for row in first_rows:
        validated = validate_public_element_v1(row)
        assert "embeddings" not in validated
        _assert_no_forbidden_metadata(validated["metadata"])

    _assert_no_forbidden_outputs(tmp_path / "first_public")
    _assert_no_forbidden_outputs(tmp_path / "second_public")


def test_markdown_input_remains_input_not_canonical_markdown_output(tmp_path: Path) -> None:
    source_path = tmp_path / "slice.md"
    source_path.write_text(
        "# Slice Heading\n\n"
        "- first stable point\n"
        "- second stable point\n\n"
        "Markdown-like input is partitioned into public elements.\n",
        encoding="utf-8",
    )
    artifact = _local_file_artifact(source_path, source_id="src_minimal_slice_md")
    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="markdown_blocks"),
        output_dir=tmp_path / "md_partition",
    )

    output_path, _content_sha = write_public_elements_jsonl_from_file_partition_result_v1(
        result,
        tmp_path / "md_public",
    )

    rows = _jsonl_rows(output_path)
    assert [row["type"] for row in rows] == [
        "Title",
        "ListItem",
        "ListItem",
        "NarrativeText",
    ]
    for row in rows:
        validate_public_element_v1(row)
    assert output_path.name == "elements.jsonl"
    _assert_no_forbidden_outputs(tmp_path / "md_public")


def test_html_input_writes_deterministic_public_elements_jsonl(tmp_path: Path) -> None:
    source_path = tmp_path / "slice.html"
    source_path.write_text(
        "<!doctype html><html><head><title>Ignored browser title</title></head>"
        "<body><h1>Slice Heading</h1><p>Alpha paragraph for HTML.</p>"
        "<ul><li>first stable point</li><li>second stable point</li></ul></body></html>",
        encoding="utf-8",
    )

    first_jsonl, first_sha = write_public_elements_jsonl_from_selected_html_file_v1(
        source_path,
        tmp_path / "first_html_public",
        source_id="src_minimal_slice_html",
    )
    second_jsonl, second_sha = write_public_elements_jsonl_from_selected_html_file_v1(
        source_path,
        tmp_path / "second_html_public",
        source_id="src_minimal_slice_html",
    )

    assert first_jsonl.name == "elements.jsonl"
    assert second_jsonl.name == "elements.jsonl"
    assert first_sha == second_sha
    assert first_jsonl.read_text(encoding="utf-8") == second_jsonl.read_text(encoding="utf-8")

    rows = _jsonl_rows(first_jsonl)
    assert [row["type"] for row in rows] == [
        "Title",
        "NarrativeText",
        "ListItem",
        "ListItem",
    ]
    assert [row["text"] for row in rows] == [
        "Slice Heading",
        "Alpha paragraph for HTML.",
        "first stable point",
        "second stable point",
    ]
    for row in rows:
        validated = validate_public_element_v1(row)
        metadata = validated["metadata"]
        metadata_mapping = cast("Mapping[str, object]", metadata)
        assert metadata_mapping.get("filename") == "slice.html"
        assert metadata_mapping.get("filetype") == "text/html"
        assert metadata_mapping.get("canonical_output") == "PublicElementV1"
        assert "text_as_html" not in metadata_mapping
        assert str(tmp_path) not in json.dumps(metadata_mapping, sort_keys=True)
        _assert_no_forbidden_metadata(metadata_mapping)

    _assert_no_forbidden_outputs(tmp_path / "first_html_public")
    _assert_no_forbidden_outputs(tmp_path / "second_html_public")


def test_html_script_style_content_stays_out_of_public_elements(tmp_path: Path) -> None:
    source_path = tmp_path / "script_like.html"
    source_path.write_text(
        "<html><body><h1>Visible Title</h1>"
        "<script>const token = 'sk-secret'; alert('hidden');</script>"
        "<style>.secret { display: none; }</style>"
        "<p>Visible paragraph only.</p></body></html>",
        encoding="utf-8",
    )

    output_path, _sha = write_public_elements_jsonl_from_selected_html_file_v1(
        source_path,
        tmp_path / "script_like_public",
        source_id="src_html_script_guard",
    )

    rows = _jsonl_rows(output_path)
    public_text = "\n".join(str(row["text"]) for row in rows)
    public_metadata = json.dumps([row["metadata"] for row in rows], sort_keys=True)

    assert "Visible Title" in public_text
    assert "Visible paragraph only." in public_text
    assert "sk-secret" not in public_text
    assert "alert" not in public_text
    assert "display: none" not in public_text
    assert "<script" not in public_metadata
    assert "<style" not in public_metadata
    assert "backend" not in public_metadata.lower()
    assert str(tmp_path) not in public_metadata
    for row in rows:
        validate_public_element_v1(row)
    _assert_no_forbidden_outputs(output_path.parent)


def test_malformed_html_smoke_preserves_visible_text_without_raw_markup() -> None:
    elements = public_elements_from_selected_html_text_v1(
        "<main><h1>Broken Heading<p>Visible paragraph <em>continues"
        "<script>secret_token = 'hidden'</script>",
        source_id="src_malformed_html",
        file_artifact_id="selected_html_malformed",
        filename="malformed.html",
    )

    assert [element["type"] for element in elements] == ["Title", "NarrativeText"]
    assert [element["text"] for element in elements] == [
        "Broken Heading",
        "Visible paragraph continues",
    ]
    for element in elements:
        assert "<" not in element["text"]
        assert "secret_token" not in element["text"]
        validate_public_element_v1(element)


def test_public_metadata_safety_for_partition_bridge(tmp_path: Path) -> None:
    source_path = tmp_path / "metadata.txt"
    source_path.write_text("Metadata remains public-safe.\n", encoding="utf-8")
    artifact = _local_file_artifact(source_path, source_id="src_public_metadata")
    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="basic_text"),
        output_dir=tmp_path / "partition",
    )

    elements = public_elements_from_file_partition_result_v1(result)

    assert len(elements) == 1
    for element in elements:
        validated = validate_public_element_v1(element)
        assert "embeddings" not in validated
        _assert_no_forbidden_metadata(validated["metadata"])


def test_public_output_bridge_imports_without_forbidden_runtime_modules() -> None:
    for module_name in _FORBIDDEN_BRIDGE_IMPORTS:
        sys.modules.pop(module_name, None)

    module = importlib.import_module("uns_stream.local_partition_public_output")
    importlib.reload(module)

    for module_name in _FORBIDDEN_BRIDGE_IMPORTS:
        assert module_name not in sys.modules


def test_bridge_does_not_write_negative_output_artifacts(tmp_path: Path) -> None:
    source_path = tmp_path / "negative.txt"
    source_path.write_text("Only public elements JSONL is canonical.\n", encoding="utf-8")
    artifact = _local_file_artifact(source_path, source_id="src_negative_outputs")
    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="basic_text"),
        output_dir=tmp_path / "partition",
    )

    output_path, _content_sha = write_public_elements_jsonl_from_file_partition_result_v1(
        result,
        tmp_path / "public",
    )

    produced = {path.name for path in output_path.parent.iterdir()}
    assert produced == {"elements.jsonl"}
    _assert_no_forbidden_outputs(output_path.parent)
