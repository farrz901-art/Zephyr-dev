from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.p5_doctree_derived_export as derived_export_module
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactDescriptorV1,
    MinimalArtifactManifestV1,
    MinimalArtifactProfileV1,
    MinimalArtifactVisibilityV1,
    canonical_minimal_artifact_manifest_json_v1,
    compute_minimal_artifact_manifest_sha256_v1,
)
from zephyr_core.contracts.v2.doctree_contracts import compute_doc_tree_sha256_v1
from zephyr_core.contracts.v2.public_element_contracts import PublicElementV1
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    build_minimal_artifact_descriptor_v1,
    find_unregistered_output_paths_v1,
)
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


def _reseal_g09_manifest(
    upstream: P5DocTreeArtifactWriteResult,
    manifest: MinimalArtifactManifestV1,
) -> P5DocTreeArtifactWriteResult:
    manifest["manifest_sha256"] = None
    manifest["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest)
    return _replace_g09_manifest(upstream, manifest)


def _replace_registered_g09_payload(
    upstream: P5DocTreeArtifactWriteResult,
    *,
    artifact_kind: str,
    path: Path,
    payload: dict[str, object],
) -> P5DocTreeArtifactWriteResult:
    encoded = (json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode(
        "utf-8"
    )
    path.write_bytes(encoded)
    manifest = deepcopy(upstream.artifact_manifest)
    descriptor = next(
        item for item in manifest["artifacts"] if item["artifact_kind"] == artifact_kind
    )
    descriptor["sha256"] = hashlib.sha256(encoded).hexdigest()
    descriptor["size_bytes"] = len(encoded)
    return _reseal_g09_manifest(upstream, manifest)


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
    assert export_manifest["upstream_reported_fields"] == [
        "reconciliation_report.candidate_input_count"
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
    assert evidence["upstream_reported_fields"] == ["reconciliation_report.candidate_input_count"]
    assert evidence["provider_execution_performed"] is False
    assert evidence["network_access_performed"] is False
    receipt = _read_json(result.receipt_path)
    assert receipt["status"] == "succeeded"
    assert receipt["derived_export_written"] is True
    assert receipt["canonical_output"] is False
    assert receipt["public_output_written"] is False
    for payload in (export_manifest, evidence, receipt):
        nonclaims = payload["nonclaims"]
        assert isinstance(nonclaims, list)
        assert "G09_candidate_input_count_authority_not_claimed" in nonclaims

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


def test_g10_rejects_noncanonical_g09_path_from_matching_result(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    alternate = upstream.out_dir / "renamed_g09_evidence.json"
    alternate.write_bytes(upstream.evidence_path.read_bytes())
    upstream.evidence_path.unlink()
    manifest = deepcopy(upstream.artifact_manifest)
    descriptor = next(
        item for item in manifest["artifacts"] if item["artifact_kind"] == "p5_doc_tree_evidence"
    )
    descriptor["path"] = str(alternate.resolve())
    descriptor["relative_path"] = alternate.name
    forged = replace(
        _reseal_g09_manifest(upstream, manifest),
        evidence_path=alternate,
    )

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="canonical artifact paths"):
        _write_g10(tmp_path / "g10", forged)

    assert not (tmp_path / "g10").exists()


def test_g10_rejects_forged_g09_deterministic_artifact_id(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    manifest = deepcopy(upstream.artifact_manifest)
    descriptor = next(
        item for item in manifest["artifacts"] if item["artifact_kind"] == "p5_document_tree"
    )
    descriptor["artifact_id"] = "forged-tree-artifact-id"
    forged = _reseal_g09_manifest(upstream, manifest)

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="descriptor"):
        _write_g10(tmp_path / "g10", forged)

    assert not (tmp_path / "g10").exists()


def test_g10_rejects_contradictory_g09_manifest_truth_metadata(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    manifest = deepcopy(upstream.artifact_manifest)
    metadata = manifest.get("metadata")
    assert isinstance(metadata, dict)
    metadata["derived_export_written"] = True
    metadata["public_output_written"] = True
    metadata["provider_execution_in_this_gate"] = True
    forged = _reseal_g09_manifest(upstream, manifest)

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="truth envelope"):
        _write_g10(tmp_path / "g10", forged)

    assert not (tmp_path / "g10").exists()


@pytest.mark.parametrize(
    ("payload_kind", "artifact_kind"),
    [
        ("reconciliation", "p5_doc_tree_reconciliation_report"),
        ("evidence", "p5_doc_tree_evidence"),
        ("receipt", "p5_doc_tree_receipt"),
    ],
)
def test_g10_rejects_contradictory_g09_evidence_payloads(
    tmp_path: Path,
    payload_kind: str,
    artifact_kind: str,
) -> None:
    upstream = _write_g09(tmp_path / "g09")
    if payload_kind == "reconciliation":
        path = upstream.reconciliation_report_path
        payload = _read_json(path)
        payload["derived_export_written"] = True
    elif payload_kind == "evidence":
        path = upstream.evidence_path
        payload = _read_json(path)
        payload["provider_execution_performed"] = True
        payload["public_output_written"] = True
    else:
        path = upstream.receipt_path
        payload = _read_json(path)
        payload["status"] = "failed"
    forged = _replace_registered_g09_payload(
        upstream,
        artifact_kind=artifact_kind,
        path=path,
        payload=payload,
    )

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="G09"):
        _write_g10(tmp_path / "g10", forged)

    assert not (tmp_path / "g10").exists()


def test_g10_rejects_g09_bytes_changed_during_descriptor_validation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    upstream = _write_g09(tmp_path / "g09")
    original_builder = derived_export_module.build_minimal_artifact_descriptor_v1
    changed = False

    def _build_then_reencode(
        *,
        out_dir: Path,
        run_id: str,
        task_id: str,
        spec: MinimalArtifactManifestBuildSpecV1,
    ) -> MinimalArtifactDescriptorV1:
        nonlocal changed
        descriptor = original_builder(
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            spec=spec,
        )
        if spec.artifact_kind == "p5_doc_tree_reconciliation_report" and not changed:
            payload = _read_json(spec.path)
            spec.path.write_text(
                json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                encoding="utf-8",
            )
            changed = True
        return descriptor

    monkeypatch.setattr(
        derived_export_module,
        "build_minimal_artifact_descriptor_v1",
        _build_then_reencode,
    )

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="changed during"):
        _write_g10(tmp_path / "g10", upstream)

    assert changed is True
    assert not (tmp_path / "g10").exists()


def test_g10_classifies_candidate_input_count_as_upstream_reported(tmp_path: Path) -> None:
    upstream = _write_g09(tmp_path / "g09")
    report = _read_json(upstream.reconciliation_report_path)
    report["candidate_input_count"] = 999_999
    forged = _replace_registered_g09_payload(
        upstream,
        artifact_kind="p5_doc_tree_reconciliation_report",
        path=upstream.reconciliation_report_path,
        payload=report,
    )

    result = _write_g10(tmp_path / "g10", forged)
    export_manifest = _read_json(result.export_manifest_path)
    evidence = _read_json(result.evidence_path)
    receipt = _read_json(result.receipt_path)

    for payload in (export_manifest, evidence):
        assert payload["upstream_reported_fields"] == [
            "reconciliation_report.candidate_input_count"
        ]
    for payload in (export_manifest, evidence, receipt):
        assert "candidate_input_count" not in payload
        nonclaims = payload["nonclaims"]
        assert isinstance(nonclaims, list)
        assert "G09_candidate_input_count_authority_not_claimed" in nonclaims


def test_g10_rejects_duplicate_kind_in_its_own_manifest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    upstream = _write_g09(tmp_path / "g09")
    original_writer = derived_export_module.write_minimal_artifact_manifest_for_local_run_v1

    def _write_manifest_with_duplicate_kind(
        *,
        out_dir: Path,
        run_id: str,
        task_id: str,
        profile: MinimalArtifactProfileV1,
        source_ref: Mapping[str, object],
        artifacts: Sequence[MinimalArtifactManifestBuildSpecV1],
        flow_kind: str | None = None,
        created_at_utc: str = "unknown",
        metadata: dict[str, object] | None = None,
    ) -> Path:
        path = original_writer(
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            profile=profile,
            source_ref=source_ref,
            artifacts=artifacts,
            flow_kind=flow_kind,
            created_at_utc=created_at_utc,
            metadata=metadata,
        )
        manifest = cast("MinimalArtifactManifestV1", _read_json(path))
        original_index = next(
            index
            for index, item in enumerate(manifest["artifacts"])
            if item["artifact_kind"] == "p5_doctree_derived_export_evidence"
        )
        duplicate = build_minimal_artifact_descriptor_v1(
            out_dir=out_dir,
            run_id=run_id,
            task_id=task_id,
            spec=MinimalArtifactManifestBuildSpecV1(
                path=out_dir / "duplicate_g10_evidence.json",
                artifact_kind="p5_doctree_derived_export_evidence",
                visibility="evidence",
                producer="zephyr-ingest",
                required=False,
                media_type="application/json",
            ),
        )
        manifest["artifacts"].insert(original_index, duplicate)
        manifest["manifest_sha256"] = None
        manifest["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest)
        path.write_text(
            canonical_minimal_artifact_manifest_json_v1(manifest, pretty=True),
            encoding="utf-8",
        )
        assert find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest) == ()
        return path

    monkeypatch.setattr(
        derived_export_module,
        "write_minimal_artifact_manifest_for_local_run_v1",
        _write_manifest_with_duplicate_kind,
    )

    with pytest.raises(P5DocTreeDerivedExportExecutionError, match="duplicated"):
        _write_g10(tmp_path / "g10", upstream)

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
