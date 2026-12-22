from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_manifest_v1
from zephyr_core.contracts.v2.chunk_contracts import validate_chunk_manifest_v1, validate_chunk_v1
from zephyr_core.contracts.v2.minimal_workflow_runtime import validate_minimal_workflow_run_v1
from zephyr_core.contracts.v2.public_element_contracts import validate_public_element_v1
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.phase2_uns_representative_runtime import (
    PHASE2_UNS_CHUNK_MANIFEST_FILENAME,
    PHASE2_UNS_CHUNKS_FILENAME,
    PHASE2_UNS_PROVENANCE_FILENAME,
    PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME,
    PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME,
    write_phase2_uns_representative_runtime_flow_v1,
    write_repeated_phase2_uns_representative_runtime_flow_v1,
)


def _write_fixture_tree(root: Path, *, include_symlink: bool = True) -> None:
    docs = root / "docs"
    nested = docs / "nested"
    nested.mkdir(parents=True)
    (docs / "a.txt").write_text(
        "Alpha title\n\nAlpha paragraph for representative runtime.\n",
        encoding="utf-8",
    )
    (docs / "b.md").write_text(
        "# Bravo\n\n- first item\n- second item\n",
        encoding="utf-8",
    )
    (nested / "c.markdown").write_text(
        "# Charlie\n\nCharlie markdown body.\n",
        encoding="utf-8",
    )
    (docs / "ignored.pdf").write_bytes(b"%PDF-unsupported-in-p2r01")
    (docs / ".hidden.txt").write_text("hidden text\n", encoding="utf-8")
    if include_symlink:
        with suppress(OSError):
            (docs / "link.txt").symlink_to(docs / "a.txt")


def _read_json(path: Path) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return cast("dict[str, object]", payload)


def _read_jsonl(path: Path) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        payload = json.loads(line)
        assert isinstance(payload, dict)
        rows.append(cast("dict[str, object]", payload))
    return rows


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _artifact_refs(payload: Mapping[str, object]) -> list[Mapping[str, object]]:
    refs = payload["artifact_refs"]
    assert isinstance(refs, list)
    return [cast("Mapping[str, object]", item) for item in cast("list[object]", refs)]


def _artifact_kinds(manifest: Mapping[str, object]) -> set[str]:
    artifacts = manifest["artifacts"]
    assert isinstance(artifacts, list)
    return {
        str(cast("Mapping[str, object]", artifact)["artifact_kind"])
        for artifact in cast("list[object]", artifacts)
    }


def _artifact_by_relative_path(
    manifest: Mapping[str, object],
) -> dict[str, Mapping[str, object]]:
    artifacts = manifest["artifacts"]
    assert isinstance(artifacts, list)
    return {
        str(cast("Mapping[str, object]", artifact)["relative_path"]): cast(
            "Mapping[str, object]",
            artifact,
        )
        for artifact in cast("list[object]", artifacts)
    }


def _excluded_by_reason(evidence: Mapping[str, object]) -> dict[str, set[str]]:
    input_section = cast("Mapping[str, object]", evidence["input"])
    excluded = cast("list[object]", input_section["excluded"])
    grouped: dict[str, set[str]] = {}
    for item in excluded:
        entry = cast("Mapping[str, object]", item)
        grouped.setdefault(str(entry["reason"]), set()).add(str(entry["path"]))
    return grouped


def _assert_no_public_metadata_leak(value: object, *, tmp_path: Path) -> None:
    text = json.dumps(value, ensure_ascii=False, sort_keys=True).lower()
    forbidden = (
        str(tmp_path).lower(),
        "api_key",
        "token",
        "secret",
        "password",
        "raw_backend",
        "raw_parser",
        "ocr",
        "vlm",
        "provider",
    )
    for marker in forbidden:
        assert marker not in text


def _chunk_source_ids(chunks: Sequence[Mapping[str, object]]) -> set[str]:
    source_ids: set[str] = set()
    for chunk in chunks:
        source = cast("Mapping[str, object]", chunk["source"])
        ids = cast("list[object]", source["source_element_ids"])
        source_ids.update(str(item) for item in ids)
    return source_ids


def test_bounded_local_folder_representative_flow_executes(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture"
    _write_fixture_tree(fixture_root)

    result = write_phase2_uns_representative_runtime_flow_v1(
        input_root=fixture_root,
        out_dir=tmp_path / "out",
    )

    evidence = result.evidence_summary
    input_section = cast("Mapping[str, object]", evidence["input"])
    assert input_section["kind"] == "local_folder_representative_batch"
    assert input_section["selected_relative_paths"] == [
        "docs/a.txt",
        "docs/b.md",
        "docs/nested/c.markdown",
    ]
    excluded = _excluded_by_reason(evidence)
    assert "docs/ignored.pdf" in excluded["unsupported_extension"]
    assert "docs/.hidden.txt" in excluded["hidden_file_excluded"]
    if os.name != "nt" or (fixture_root / "docs" / "link.txt").is_symlink():
        assert "docs/link.txt" in excluded.get("symlink_excluded", set())
    assert result.unregistered_output_paths == ()


def test_artifact_manifest_workflow_and_golden_tree_are_valid(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture"
    _write_fixture_tree(fixture_root)

    result = write_phase2_uns_representative_runtime_flow_v1(
        input_root=fixture_root,
        out_dir=tmp_path / "out",
    )

    manifest = validate_minimal_artifact_manifest_v1(_read_json(result.artifact_manifest_path))
    workflow = validate_minimal_workflow_run_v1(_read_json(result.workflow_run_path))
    assert find_unregistered_output_paths_v1(out_dir=result.out_dir, manifest=manifest) == ()
    kinds = _artifact_kinds(manifest)
    assert {
        "uns_elements_jsonl",
        "uns_artifact_provenance",
        "chunks",
        "chunk_manifest",
        "phase2_uns_representative_evidence",
        "route_decision",
        "workflow_run",
        "partition_payload",
        "partition_manifest",
    }.issubset(kinds)
    assert [step["step_id"] for step in workflow["steps"]] == [
        "source",
        "route",
        "uns_partition",
        "uns_public_output",
        "uns_provenance",
        "uns_chunk",
        "deliver",
    ]
    by_path = _artifact_by_relative_path(manifest)
    assert by_path[PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME]["visibility"] == "public"
    assert by_path[PHASE2_UNS_CHUNKS_FILENAME]["visibility"] == "operator"
    assert by_path[PHASE2_UNS_CHUNK_MANIFEST_FILENAME]["visibility"] == "operator"
    assert by_path[PHASE2_UNS_PROVENANCE_FILENAME]["visibility"] == "evidence"
    assert by_path[PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME]["visibility"] == "evidence"
    assert sorted(cast("Sequence[str]", result.evidence_summary["golden_artifact_list"])) == sorted(
        [
            PHASE2_UNS_CHUNK_MANIFEST_FILENAME,
            PHASE2_UNS_CHUNKS_FILENAME,
            PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME,
            PHASE2_UNS_PROVENANCE_FILENAME,
            PHASE2_UNS_REPRESENTATIVE_EVIDENCE_FILENAME,
            "artifact_manifest.json",
            "partition__docs__a.txt/file_partition_manifest.json",
            "partition__docs__a.txt/file_partition_payload.json",
            "partition__docs__b.md/file_partition_manifest.json",
            "partition__docs__b.md/file_partition_payload.json",
            "partition__docs__nested__c.markdown/file_partition_manifest.json",
            "partition__docs__nested__c.markdown/file_partition_payload.json",
            "route_decision.min.json",
            "workflow_run.min.json",
        ]
    )


def test_public_elements_are_valid_and_public_metadata_safe(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture"
    _write_fixture_tree(fixture_root)

    result = write_phase2_uns_representative_runtime_flow_v1(
        input_root=fixture_root,
        out_dir=tmp_path / "out",
    )

    rows = _read_jsonl(result.out_dir / PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME)
    assert len(rows) >= 3
    for row in rows:
        validated = validate_public_element_v1(row)
        _assert_no_public_metadata_leak(validated["metadata"], tmp_path=tmp_path)
        metadata = cast("Mapping[str, object]", validated["metadata"])
        assert metadata["p2r_public_output_scope"] == "selected_local_folder_representative"
        assert "source_ref" in metadata


def test_provenance_and_source_hash_alignment_are_valid(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture"
    _write_fixture_tree(fixture_root)

    result = write_phase2_uns_representative_runtime_flow_v1(
        input_root=fixture_root,
        out_dir=tmp_path / "out",
    )

    provenance_payload = _read_json(result.out_dir / PHASE2_UNS_PROVENANCE_FILENAME)
    payloads = cast("list[object]", provenance_payload["provenance_payloads"])
    assert len(payloads) == 3
    aggregate_elements_sha256 = _sha256_path(result.out_dir / PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME)
    public_output = cast("Mapping[str, object]", result.evidence_summary["public_output"])
    assert public_output["elements_jsonl_sha256"] == aggregate_elements_sha256
    selected = cast("list[object]", result.evidence_summary["selected_artifacts"])
    selected_by_path = {
        str(cast("Mapping[str, object]", item)["relative_posix_path"]): cast(
            "Mapping[str, object]",
            item,
        )
        for item in selected
    }
    alignment = cast("Mapping[str, object]", result.evidence_summary["hash_alignment"])
    for raw_payload in payloads:
        payload = cast("Mapping[str, object]", raw_payload)
        assert payload["source_ref"] in {item["source_id"] for item in selected_by_path.values()}
        public_refs = [
            ref
            for ref in _artifact_refs(payload)
            if ref["artifact_kind"] == "public_elements_jsonl"
        ]
        assert len(public_refs) == 1
        assert public_refs[0]["path"] == PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME
        assert public_refs[0]["content_sha256"] == aggregate_elements_sha256
    for relative_path, raw_hashes in alignment.items():
        hashes = cast("Mapping[str, object]", raw_hashes)
        assert hashes["content_sha256"] == hashes["partition_input_content_sha256"]
        assert hashes["content_sha256"] == selected_by_path[relative_path]["content_sha256"]
        assert hashes["aggregate_elements_jsonl_sha256"] == aggregate_elements_sha256
        assert hashes["provenance_public_elements_sha256"] == aggregate_elements_sha256


def test_markdown_representative_files_use_markdown_blocks_strategy(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture"
    _write_fixture_tree(fixture_root)

    result = write_phase2_uns_representative_runtime_flow_v1(
        input_root=fixture_root,
        out_dir=tmp_path / "out",
    )

    strategies = {
        "docs/a.txt": _read_json(
            result.out_dir / "partition__docs__a.txt" / "file_partition_manifest.json"
        )["strategy"],
        "docs/b.md": _read_json(
            result.out_dir / "partition__docs__b.md" / "file_partition_manifest.json"
        )["strategy"],
        "docs/nested/c.markdown": _read_json(
            result.out_dir / "partition__docs__nested__c.markdown" / "file_partition_manifest.json"
        )["strategy"],
    }
    assert strategies == {
        "docs/a.txt": "basic_text",
        "docs/b.md": "markdown_blocks",
        "docs/nested/c.markdown": "markdown_blocks",
    }


def test_chunks_and_chunk_manifest_are_valid_and_reference_elements(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture"
    _write_fixture_tree(fixture_root)

    result = write_phase2_uns_representative_runtime_flow_v1(
        input_root=fixture_root,
        out_dir=tmp_path / "out",
    )

    manifest = validate_chunk_manifest_v1(
        _read_json(result.out_dir / PHASE2_UNS_CHUNK_MANIFEST_FILENAME)
    )
    chunks = [
        validate_chunk_v1(row) for row in _read_jsonl(result.out_dir / PHASE2_UNS_CHUNKS_FILENAME)
    ]
    elements = [
        validate_public_element_v1(row)
        for row in _read_jsonl(result.out_dir / PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME)
    ]
    assert manifest["chunk_count"] == len(chunks)
    assert manifest["chunks_sha256"] == result.chunk_manifest["chunks_sha256"]
    element_ids = {element["element_id"] for element in elements}
    assert _chunk_source_ids(chunks).issubset(element_ids)
    for chunk in chunks:
        source = cast("Mapping[str, object]", chunk["source"])
        metadata = cast("Mapping[str, object]", source["metadata"])
        assert (
            metadata["source_ref"]
            in cast(
                "Mapping[str, object]",
                result.evidence_summary["source_ref_alignment"],
            ).values()
        )
        assert "vector" not in json.dumps(chunk, sort_keys=True).lower()
        assert "provider" not in json.dumps(chunk, sort_keys=True).lower()


def test_repeated_run_is_deterministic(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture"
    _write_fixture_tree(fixture_root)

    first, second = write_repeated_phase2_uns_representative_runtime_flow_v1(
        input_root=fixture_root,
        first_out_dir=tmp_path / "first",
        second_out_dir=tmp_path / "second",
    )

    stable_files = (
        PHASE2_UNS_PUBLIC_ELEMENTS_FILENAME,
        PHASE2_UNS_CHUNKS_FILENAME,
        PHASE2_UNS_PROVENANCE_FILENAME,
    )
    for filename in stable_files:
        assert (first.out_dir / filename).read_text(encoding="utf-8") == (
            second.out_dir / filename
        ).read_text(encoding="utf-8")
    assert first.chunk_manifest["chunk_count"] == second.chunk_manifest["chunk_count"]
    assert first.chunk_manifest["chunks_sha256"] == second.chunk_manifest["chunks_sha256"]
    assert len(first.artifact_manifest["artifacts"]) == len(second.artifact_manifest["artifacts"])
    assert [step["step_id"] for step in first.workflow_run["steps"]] == [
        step["step_id"] for step in second.workflow_run["steps"]
    ]
    assert (
        first.evidence_summary["golden_artifact_list"]
        == second.evidence_summary["golden_artifact_list"]
    )
    assert second.evidence_summary["repeated_run_hashes"]


def test_nonclaims_are_preserved(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture"
    _write_fixture_tree(fixture_root)

    result = write_phase2_uns_representative_runtime_flow_v1(
        input_root=fixture_root,
        out_dir=tmp_path / "out",
    )

    nonclaims = cast("list[object]", result.evidence_summary["nonclaims"])
    for expected in (
        "production_OCR_not_claimed",
        "OCR_VLM_provider_runtime_not_claimed",
        "DocTree_truth_layer_not_claimed",
        "live_source_platform_not_claimed",
        "parser_quality_authority_not_claimed",
        "vector_DB_runtime_not_claimed",
        "public_API_not_claimed",
        "hosted_document_platform_not_claimed",
        "production_readiness_not_claimed",
    ):
        assert expected in nonclaims


def test_single_file_case_is_rejected(tmp_path: Path) -> None:
    root = tmp_path / "fixture"
    docs = root / "docs"
    docs.mkdir(parents=True)
    (docs / "single.txt").write_text("single file is not representative\n", encoding="utf-8")

    with pytest.raises(ValueError, match="representative local folder batch"):
        write_phase2_uns_representative_runtime_flow_v1(
            input_root=root,
            out_dir=tmp_path / "out",
        )
