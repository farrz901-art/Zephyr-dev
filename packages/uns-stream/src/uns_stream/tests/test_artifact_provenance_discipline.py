from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal, cast

import pytest

from uns_stream.artifact_provenance import (
    build_file_partition_public_output_provenance_v1,
    build_selected_html_public_output_provenance_v1,
    validate_uns_artifact_provenance_payload_v1,
)
from uns_stream.local_partition_public_output import (
    write_public_elements_jsonl_from_file_partition_result_v1,
    write_public_elements_jsonl_from_selected_html_file_v1,
)
from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    run_safe_local_file_partition_v1,
)
from zephyr_core.contracts.v2.file_artifact_partition_contracts import LocalFileArtifactV1
from zephyr_core.contracts.v2.public_element_contracts import validate_public_element_v1

_SECRET_OR_INTERNAL_PUBLIC_MARKERS = (
    "api_key",
    "apikey",
    "token",
    "secret",
    "password",
    "authorization",
    "absolute_path",
    "source_path",
    "local_path",
    "raw_backend",
    "raw_parser",
    "parser_payload",
    "debug_payload",
    "ocr",
    "vlm",
    "provider_model",
)
_REQUIRED_NONCLAIMS = {
    "full_EvidenceGraph_not_claimed",
    "parser_quality_not_claimed",
    "OCR_VLM_provider_runtime_not_claimed",
    "production_OCR_not_claimed",
    "DocTree_truth_layer_not_claimed",
    "Markdown_canonical_output_not_claimed",
    "full_PDF_Office_support_not_claimed",
}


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
        "metadata": {"source": {"kind": "p2_g04_selected_fixture"}},
    }


def _jsonl_rows(path: Path) -> list[dict[str, object]]:
    text = path.read_text(encoding="utf-8")
    assert text.endswith("\n")
    return [json.loads(line) for line in text.splitlines()]


def _artifact_refs(payload: Mapping[str, object]) -> list[Mapping[str, object]]:
    raw_refs = payload["artifact_refs"]
    assert isinstance(raw_refs, list)
    return [cast(Mapping[str, object], item) for item in cast(list[object], raw_refs)]


def _artifact_ref_kinds(payload: Mapping[str, object]) -> set[str]:
    return {str(ref["artifact_kind"]) for ref in _artifact_refs(payload)}


def _artifact_ref_paths(payload: Mapping[str, object]) -> set[str]:
    paths: set[str] = set()
    for ref in _artifact_refs(payload):
        path = ref.get("path")
        if isinstance(path, str):
            paths.add(path)
    return paths


def _public_artifact_ref(payload: Mapping[str, object]) -> Mapping[str, object]:
    public_refs = [
        ref
        for ref in _artifact_refs(payload)
        if ref.get("visibility") == "public" and ref.get("artifact_kind") == "public_elements_jsonl"
    ]
    assert len(public_refs) == 1
    return public_refs[0]


def _assert_required_nonclaims(payload: Mapping[str, object]) -> None:
    raw_nonclaims = payload["nonclaims"]
    assert isinstance(raw_nonclaims, list)
    nonclaims = cast(list[str], raw_nonclaims)
    assert _REQUIRED_NONCLAIMS.issubset(set(nonclaims))


def _assert_public_metadata_safe(rows: Sequence[Mapping[str, object]], *, tmp_path: Path) -> None:
    for row in rows:
        validated = validate_public_element_v1(row)
        metadata_text = json.dumps(validated["metadata"], sort_keys=True)
        assert str(tmp_path) not in metadata_text
        assert "<script" not in metadata_text.lower()
        assert "<style" not in metadata_text.lower()
        lowered = metadata_text.lower()
        for marker in _SECRET_OR_INTERNAL_PUBLIC_MARKERS:
            assert marker not in lowered


@pytest.mark.parametrize(
    ("extension", "strategy", "selected_path", "content"),
    [
        (
            ".txt",
            "basic_text",
            "text",
            "Alpha paragraph.\n\nBeta paragraph.\n",
        ),
        (
            ".md",
            "markdown_blocks",
            "markdown",
            "# Heading\n\n- first item\n- second item\n\nMarkdown body.\n",
        ),
    ],
)
def test_text_markdown_artifact_provenance_accounts_public_operator_internal_outputs(
    tmp_path: Path,
    extension: str,
    strategy: Literal["basic_text", "markdown_blocks"],
    selected_path: Literal["text", "markdown"],
    content: str,
) -> None:
    source_path = tmp_path / f"slice{extension}"
    source_path.write_text(content, encoding="utf-8")
    artifact = _local_file_artifact(source_path, source_id=f"src_p2_g04_{selected_path}")
    partition_dir = tmp_path / f"{selected_path}_partition"
    public_dir = tmp_path / f"{selected_path}_public"

    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy=strategy),
        output_dir=partition_dir,
    )
    public_path, public_sha256 = write_public_elements_jsonl_from_file_partition_result_v1(
        result,
        public_dir,
    )
    payload = build_file_partition_public_output_provenance_v1(
        result=result,
        public_elements_path=public_path,
        public_elements_sha256=public_sha256,
        selected_path=selected_path,
    )
    validated = validate_uns_artifact_provenance_payload_v1(payload)

    assert validated["selected_path"] == selected_path
    assert validated["source_ref"] == artifact["source_id"]
    assert validated["input_content_sha256"] == artifact["content_sha256"]
    assert validated["derived_exports_status"] == "absent"
    assert _artifact_ref_kinds(validated) == {
        "public_elements_jsonl",
        "partition_payload",
        "partition_manifest",
        "source_file_reference",
    }
    assert {
        "elements.jsonl",
        "file_partition_payload.json",
        "file_partition_manifest.json",
    }.issubset(_artifact_ref_paths(validated))
    public_ref = _public_artifact_ref(validated)
    assert public_ref["path"] == "elements.jsonl"
    assert public_ref["content_sha256"] == public_sha256
    assert public_ref["visibility"] == "public"
    assert str(tmp_path) not in json.dumps(public_ref, sort_keys=True)
    assert any(ref["visibility"] == "operator" for ref in _artifact_refs(validated))
    assert any(
        ref["visibility"] == "internal" and ref.get("path") == str(source_path)
        for ref in _artifact_refs(validated)
    )
    _assert_required_nonclaims(validated)
    _assert_public_metadata_safe(_jsonl_rows(public_path), tmp_path=tmp_path)


def test_selected_html_artifact_provenance_accounts_public_output_and_internal_source(
    tmp_path: Path,
) -> None:
    source_path = tmp_path / "slice.html"
    source_path.write_text(
        "<html><head><title>Ignored</title></head><body>"
        "<h1>Visible HTML</h1><script>const token = 'sk-secret';</script>"
        "<style>.secret { display:none }</style><p>Visible paragraph.</p>"
        "</body></html>",
        encoding="utf-8",
    )

    public_path, public_sha256 = write_public_elements_jsonl_from_selected_html_file_v1(
        source_path,
        tmp_path / "html_public",
        source_id="src_p2_g04_selected_html",
    )
    payload = build_selected_html_public_output_provenance_v1(
        input_path=source_path,
        public_elements_path=public_path,
        public_elements_sha256=public_sha256,
        source_ref="src_p2_g04_selected_html",
    )
    validated = validate_uns_artifact_provenance_payload_v1(payload)

    assert validated["selected_path"] == "selected_html"
    assert validated["source_ref"] == "src_p2_g04_selected_html"
    assert validated["derived_exports_status"] == "absent"
    assert _artifact_ref_kinds(validated) == {
        "public_elements_jsonl",
        "source_file_reference",
    }
    public_ref = _public_artifact_ref(validated)
    assert public_ref["path"] == "elements.jsonl"
    assert public_ref["content_sha256"] == public_sha256
    assert str(tmp_path) not in json.dumps(public_ref, sort_keys=True)
    assert any(
        ref["visibility"] == "internal" and ref.get("path") == str(source_path)
        for ref in _artifact_refs(validated)
    )
    assert _artifact_ref_paths(validated) == {"elements.jsonl", str(source_path)}
    _assert_required_nonclaims(validated)

    rows = _jsonl_rows(public_path)
    public_text = "\n".join(str(row["text"]) for row in rows)
    assert "Visible HTML" in public_text
    assert "Visible paragraph." in public_text
    assert "sk-secret" not in public_text
    _assert_public_metadata_safe(rows, tmp_path=tmp_path)


def test_selected_artifact_provenance_hashes_are_stable(tmp_path: Path) -> None:
    source_path = tmp_path / "stable.txt"
    source_path.write_text("Stable hash input.\n\nStable output.\n", encoding="utf-8")
    artifact = _local_file_artifact(source_path, source_id="src_p2_g04_stable")
    first_result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="basic_text"),
        output_dir=tmp_path / "first_partition",
    )
    second_result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="basic_text"),
        output_dir=tmp_path / "second_partition",
    )
    first_public, first_public_sha = write_public_elements_jsonl_from_file_partition_result_v1(
        first_result,
        tmp_path / "first_public",
    )
    second_public, second_public_sha = write_public_elements_jsonl_from_file_partition_result_v1(
        second_result,
        tmp_path / "second_public",
    )

    first_payload = build_file_partition_public_output_provenance_v1(
        result=first_result,
        public_elements_path=first_public,
        public_elements_sha256=first_public_sha,
        selected_path="text",
    )
    second_payload = build_file_partition_public_output_provenance_v1(
        result=second_result,
        public_elements_path=second_public,
        public_elements_sha256=second_public_sha,
        selected_path="text",
    )

    assert first_public_sha == second_public_sha
    assert first_payload["input_content_sha256"] == second_payload["input_content_sha256"]
    assert (
        _public_artifact_ref(first_payload)["content_sha256"]
        == _public_artifact_ref(second_payload)["content_sha256"]
    )


def test_public_artifact_provenance_rejects_public_path_or_secret_metadata(
    tmp_path: Path,
) -> None:
    source_path = tmp_path / "unsafe.txt"
    source_path.write_text("Unsafe public metadata should be rejected.\n", encoding="utf-8")
    artifact = _local_file_artifact(source_path, source_id="src_p2_g04_unsafe")
    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="basic_text"),
        output_dir=tmp_path / "partition",
    )
    public_path, public_sha = write_public_elements_jsonl_from_file_partition_result_v1(
        result,
        tmp_path / "public",
    )
    payload = build_file_partition_public_output_provenance_v1(
        result=result,
        public_elements_path=public_path,
        public_elements_sha256=public_sha,
        selected_path="text",
    )

    path_leak_payload = dict(payload)
    path_leak_refs = [dict(ref) for ref in _artifact_refs(payload)]
    path_leak_refs[0]["path"] = str(public_path)
    path_leak_payload["artifact_refs"] = path_leak_refs
    with pytest.raises(ValueError):
        validate_uns_artifact_provenance_payload_v1(path_leak_payload)

    secret_payload = dict(payload)
    secret_refs = [dict(ref) for ref in _artifact_refs(payload)]
    secret_refs[0]["metadata"] = {"api_key": "sk-secret"}
    secret_payload["artifact_refs"] = secret_refs
    with pytest.raises(ValueError):
        validate_uns_artifact_provenance_payload_v1(secret_payload)
