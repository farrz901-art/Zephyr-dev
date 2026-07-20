from __future__ import annotations

import json
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    MinimalArtifactVisibilityV1,
    canonical_minimal_artifact_manifest_json_v1,
    compute_minimal_artifact_manifest_sha256_v1,
)
from zephyr_core.contracts.v2.doctree_contracts import compute_doc_tree_sha256_v1
from zephyr_core.contracts.v2.public_element_contracts import PublicElementV1
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.p5_doctree_derived_export import (
    P5DocTreeDerivedExportBlockedError,
    P5DocTreeDerivedExportExecutionError,
    P5DocTreeDerivedExportGateConfig,
    enabled_p5_doctree_derived_export_gate_config_v1,
    write_p5_doctree_derived_export_artifacts_v1,
)
from zephyr_ingest._internal.p5_doctree_truth import (
    P5DocTreeArtifactWriteResult,
    enabled_p5_doctree_truth_gate_config_v1,
    write_p5_doctree_truth_artifacts_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.uns]


def _elements() -> list[PublicElementV1]:
    return [
        {
            "schema_version": 1,
            "type": "Title",
            "element_id": "element-g10-title",
            "text": "G10 title",
            "metadata": {"page_number": 1},
        },
        {
            "schema_version": 1,
            "type": "NarrativeText",
            "element_id": "element-g10-body",
            "text": '<script onload="steal()">body</script>',
            "metadata": {"page_number": 1},
        },
        {
            "schema_version": 1,
            "type": "ListItem",
            "element_id": "element-g10-list",
            "text": "One item",
            "metadata": {"page_number": 1},
        },
    ]


def _write_g09(out_dir: Path) -> P5DocTreeArtifactWriteResult:
    return write_p5_doctree_truth_artifacts_v1(
        out_dir=out_dir,
        run_id="run-p5-g10-upstream",
        task_id="task-p5-g10-upstream",
        source_ref="source:p5-g10-fixture",
        source_sha256="a" * 64,
        public_elements=_elements(),
        public_elements_artifact_ref="artifact:p5-g10-elements",
        config=enabled_p5_doctree_truth_gate_config_v1(),
    )


def _write_g10(
    out_dir: Path,
    upstream: P5DocTreeArtifactWriteResult,
):
    return write_p5_doctree_derived_export_artifacts_v1(
        out_dir=out_dir,
        run_id="run-p5-g10",
        task_id="task-p5-g10",
        doctree_artifacts=upstream,
        config=enabled_p5_doctree_derived_export_gate_config_v1(),
    )


def _read_json(path: Path) -> dict[str, object]:
    decoded: object = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(decoded, dict)
    return cast("dict[str, object]", decoded)


def _replace_g09_manifest(
    upstream: P5DocTreeArtifactWriteResult,
    manifest: MinimalArtifactManifestV1,
) -> P5DocTreeArtifactWriteResult:
    upstream.artifact_manifest_path.write_text(
        canonical_minimal_artifact_manifest_json_v1(manifest),
        encoding="utf-8",
        newline="",
    )
    return replace(upstream, artifact_manifest=manifest)


def test_g10_writer_is_disabled_by_default(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    out_dir = tmp_path / "g10"

    with pytest.raises(P5DocTreeDerivedExportBlockedError, match="disabled"):
        write_p5_doctree_derived_export_artifacts_v1(
            out_dir=out_dir,
            run_id="run-p5-g10",
            task_id="task-p5-g10",
            doctree_artifacts=upstream,
            config=P5DocTreeDerivedExportGateConfig(),
        )

    assert not out_dir.exists()


def test_g10_persists_doctree_bound_derived_artifact_closure(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    result = _write_g10(tmp_path / "g10", upstream)

    assert {path.name for path in result.out_dir.iterdir()} == {
        "document.derived.html",
        "document.derived.md",
        "document.derived.txt",
        "document.derived.tex",
        "derived_export_manifest.json",
        "p5_derived_export_evidence.json",
        "p5_derived_export_receipt.json",
        "artifact_manifest.json",
    }
    assert [item.export.export_format for item in result.exports] == [
        "html",
        "markdown",
        "text",
        "latex",
    ]
    assert result.document_tree_sha256 == compute_doc_tree_sha256_v1(upstream.tree)
    assert result.artifact_manifest["manifest_sha256"] == (
        compute_minimal_artifact_manifest_sha256_v1(result.artifact_manifest)
    )
    assert result.unregistered_output_paths == ()
    assert (
        find_unregistered_output_paths_v1(
            out_dir=result.out_dir,
            manifest=result.artifact_manifest,
        )
        == ()
    )

    descriptors = {
        descriptor["artifact_kind"]: descriptor
        for descriptor in result.artifact_manifest["artifacts"]
    }
    assert frozenset(descriptors) == {
        "p5_doctree_derived_html",
        "p5_doctree_derived_markdown",
        "p5_doctree_derived_text",
        "p5_doctree_derived_latex",
        "p5_doctree_derived_export_manifest",
        "p5_doctree_derived_export_evidence",
        "p5_doctree_derived_export_receipt",
    }
    assert all(item["visibility"] != "public" for item in descriptors.values())
    for artifact_kind in (
        "p5_doctree_derived_html",
        "p5_doctree_derived_markdown",
        "p5_doctree_derived_text",
        "p5_doctree_derived_latex",
    ):
        descriptor = descriptors[artifact_kind]
        metadata = descriptor.get("metadata")
        assert isinstance(metadata, dict)
        assert descriptor["visibility"] == "operator"
        assert metadata["artifact_role"] == "derived"
        assert metadata["canonical_output"] is False
        assert metadata["source_doctree_sha256"] == result.document_tree_sha256

    export_manifest = _read_json(result.export_manifest_path)
    assert export_manifest["artifact_role"] == "derived"
    assert export_manifest["canonical_output"] is False
    assert export_manifest["document_tree_sha256"] == result.document_tree_sha256
    assert export_manifest["public_output_written"] is False
    assert export_manifest["content_projection_fields"] == [
        "reading_order",
        "nodes.node_type",
        "nodes.text",
    ]
    assert export_manifest["doctree_binding_fields"] == [
        "document_id",
        "source_ref",
        "source_sha256",
    ]
    omitted_fields = export_manifest["omitted_doc_tree_fields"]
    assert omitted_fields == [
        "schema_version",
        "visibility",
        "root_node_id",
        "edges",
        "evidence_refs",
        "conflicts",
        "quality_summary",
        "nonclaims",
        "nodes.schema_version",
        "nodes.node_id",
        "nodes.parent_node_id",
        "nodes.order",
        "nodes.text_sha256",
        "nodes.source_element_refs",
        "nodes.source_page_refs",
        "nodes.source_region_refs",
        "nodes.evidence_ref_ids",
        "nodes.chunk_refs",
        "nodes.table_cells",
        "nodes.enrichments",
        "nodes.entities",
        "nodes.confidence",
        "nodes.resolution_status",
    ]
    evidence = _read_json(result.evidence_path)
    assert evidence["validated_doctree_only"] is True
    assert evidence["raw_candidate_input_consumed"] is False
    assert evidence["raw_candidate_material_exported"] is False
    assert evidence["provider_execution_performed"] is False
    assert evidence["network_access_performed"] is False
    receipt = _read_json(result.receipt_path)
    assert receipt["status"] == "succeeded"
    assert receipt["derived_export_written"] is True
    assert receipt["canonical_output"] is False
    assert receipt["public_output_written"] is False

    html_text = next(
        item.path.read_text(encoding="utf-8")
        for item in result.exports
        if item.export.export_format == "html"
    )
    assert "<script" not in html_text
    assert "&lt;script" in html_text
    persisted_text = "\n".join(item.path.read_text(encoding="utf-8") for item in result.exports)
    assert "artifact:p5-g10-elements" not in persisted_text
    assert not any(
        ref["evidence_ref_id"] in persisted_text for ref in upstream.tree["evidence_refs"]
    )


def test_g10_repeated_runs_have_stable_content_and_descriptor_facts(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    first = _write_g10(tmp_path / "first", upstream)
    second = _write_g10(tmp_path / "second", upstream)

    assert {item.export.export_format: item.path.read_bytes() for item in first.exports} == {
        item.export.export_format: item.path.read_bytes() for item in second.exports
    }
    for first_path, second_path in (
        (first.export_manifest_path, second.export_manifest_path),
        (first.evidence_path, second.evidence_path),
        (first.receipt_path, second.receipt_path),
    ):
        assert first_path.read_bytes() == second_path.read_bytes()
    first_facts = {
        (
            item["artifact_kind"],
            item["relative_path"],
            item["visibility"],
            item["sha256"],
            item["size_bytes"],
            json.dumps(item.get("metadata", {}), sort_keys=True),
        )
        for item in first.artifact_manifest["artifacts"]
    }
    second_facts = {
        (
            item["artifact_kind"],
            item["relative_path"],
            item["visibility"],
            item["sha256"],
            item["size_bytes"],
            json.dumps(item.get("metadata", {}), sort_keys=True),
        )
        for item in second.artifact_manifest["artifacts"]
    }
    assert first_facts == second_facts


def test_g10_canonicalizes_explicit_format_subset(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    result = write_p5_doctree_derived_export_artifacts_v1(
        out_dir=tmp_path / "g10",
        run_id="run-p5-g10",
        task_id="task-p5-g10",
        doctree_artifacts=upstream,
        config=enabled_p5_doctree_derived_export_gate_config_v1(formats=("text", "html")),
    )

    assert [item.export.export_format for item in result.exports] == ["html", "text"]
    assert {path.name for path in result.out_dir.iterdir()} == {
        "document.derived.html",
        "document.derived.txt",
        "derived_export_manifest.json",
        "p5_derived_export_evidence.json",
        "p5_derived_export_receipt.json",
        "artifact_manifest.json",
    }


@pytest.mark.parametrize(
    "tamper_target",
    ["tree", "tree_manifest", "manifest", "missing_evidence", "unregistered"],
)
def test_g10_rejects_tampered_or_contaminated_g09_artifacts(
    tmp_path: Path,
    tamper_target: str,
) -> None:
    upstream = _write_g09(tmp_path / "g09")
    if tamper_target == "tree":
        upstream.document_tree_path.write_text("{}\n", encoding="utf-8")
    elif tamper_target == "tree_manifest":
        payload = _read_json(upstream.doc_tree_manifest_path)
        payload["source_ref"] = "source:tampered"
        upstream.doc_tree_manifest_path.write_text(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
    elif tamper_target == "manifest":
        payload = _read_json(upstream.artifact_manifest_path)
        payload["task_id"] = "task-tampered"
        upstream.artifact_manifest_path.write_text(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
    elif tamper_target == "missing_evidence":
        upstream.evidence_path.unlink()
    else:
        (upstream.out_dir / "rogue.json").write_text("{}\n", encoding="utf-8")

    with pytest.raises(P5DocTreeDerivedExportExecutionError):
        _write_g10(tmp_path / "g10", upstream)

    assert not (tmp_path / "g10").exists()


def test_g10_rejects_invalid_g09_manifest_self_hash_even_when_snapshot_matches(
    tmp_path: Path,
) -> None:
    upstream = _write_g09(tmp_path / "g09")
    manifest = deepcopy(upstream.artifact_manifest)
    manifest["manifest_sha256"] = "0" * 64
    forged = _replace_g09_manifest(upstream, manifest)

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="self-hash"):
        _write_g10(tmp_path / "g10", forged)

    assert not (tmp_path / "g10").exists()


def test_g10_rejects_duplicate_g09_artifact_kind(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    manifest = deepcopy(upstream.artifact_manifest)
    original = next(
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == "p5_doc_tree_evidence"
    )
    duplicate_path = upstream.out_dir / "duplicate_evidence.json"
    duplicate_path.write_bytes(upstream.evidence_path.read_bytes())
    duplicate = deepcopy(original)
    duplicate["artifact_id"] = f"{original['artifact_id']}-duplicate"
    duplicate["path"] = str(duplicate_path.resolve())
    duplicate["relative_path"] = duplicate_path.name
    manifest["artifacts"].append(duplicate)
    manifest["manifest_sha256"] = None
    manifest["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest)
    forged = _replace_g09_manifest(upstream, manifest)

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="duplicated"):
        _write_g10(tmp_path / "g10", forged)

    assert not (tmp_path / "g10").exists()


@pytest.mark.parametrize(
    ("artifact_kind", "field_name", "replacement"),
    [
        ("p5_doc_tree_reconciliation_report", "visibility", "operator"),
        ("p5_doc_tree_evidence", "producer", "uns-stream"),
        ("p5_doc_tree_receipt", "visibility", "internal"),
    ],
)
def test_g10_rejects_g09_descriptor_ownership_or_visibility_drift(
    tmp_path: Path,
    artifact_kind: str,
    field_name: str,
    replacement: str,
) -> None:
    upstream = _write_g09(tmp_path / "g09")
    manifest = deepcopy(upstream.artifact_manifest)
    descriptor = next(
        item for item in manifest["artifacts"] if item["artifact_kind"] == artifact_kind
    )
    if field_name == "visibility":
        descriptor["visibility"] = cast("MinimalArtifactVisibilityV1", replacement)
    else:
        descriptor["producer"] = replacement
    manifest["manifest_sha256"] = None
    manifest["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest)
    forged = _replace_g09_manifest(upstream, manifest)

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="descriptor"):
        _write_g10(tmp_path / "g10", forged)

    assert not (tmp_path / "g10").exists()


def test_g10_rejects_preexisting_output_contamination(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    out_dir = tmp_path / "g10"
    out_dir.mkdir()
    rogue = out_dir / "rogue.txt"
    rogue.write_text("rogue\n", encoding="utf-8")

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="not empty"):
        _write_g10(out_dir, upstream)

    assert tuple(out_dir.iterdir()) == (rogue,)
