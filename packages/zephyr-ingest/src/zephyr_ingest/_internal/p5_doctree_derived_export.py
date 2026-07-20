from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, cast

from uns_stream.postprocess.derived_export import (
    DocTreeDerivedExportError,
    DocTreeDerivedExportFormatV1,
    DocTreeDerivedExportLimitsV1,
    DocTreeDerivedExportV1,
    render_doc_tree_derived_export_v1,
    supported_doc_tree_derived_export_formats_v1,
    validate_doc_tree_derived_export_limits_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactDescriptorV1,
    MinimalArtifactManifestV1,
    MinimalArtifactVisibilityV1,
    compute_minimal_artifact_manifest_sha256_v1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.doctree_contracts import (
    DocTreeV1,
    compute_doc_tree_sha256_v1,
    validate_doc_tree_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    build_minimal_artifact_descriptor_v1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.p5_doctree_truth import (
    DOC_TREE_MANIFEST_FILENAME,
    DOC_TREE_RECONCILIATION_REPORT_FILENAME,
    DOCUMENT_TREE_FILENAME,
    P5_DOCTREE_EVIDENCE_FILENAME,
    P5_DOCTREE_PHASE,
    P5_DOCTREE_RECEIPT_FILENAME,
    P5DocTreeArtifactWriteResult,
)

P5_DOCTREE_DERIVED_EXPORT_PHASE: Final[str] = "Kernel-P-Phase5-P5-G10"
DERIVED_EXPORT_MANIFEST_FILENAME: Final[str] = "derived_export_manifest.json"
P5_DERIVED_EXPORT_EVIDENCE_FILENAME: Final[str] = "p5_derived_export_evidence.json"
P5_DERIVED_EXPORT_RECEIPT_FILENAME: Final[str] = "p5_derived_export_receipt.json"
_EXPORT_FILENAMES: Final[dict[DocTreeDerivedExportFormatV1, str]] = {
    "html": "document.derived.html",
    "markdown": "document.derived.md",
    "text": "document.derived.txt",
    "latex": "document.derived.tex",
}
_EXPORT_ARTIFACT_KINDS: Final[dict[DocTreeDerivedExportFormatV1, str]] = {
    "html": "p5_doctree_derived_html",
    "markdown": "p5_doctree_derived_markdown",
    "text": "p5_doctree_derived_text",
    "latex": "p5_doctree_derived_latex",
}
_OUTPUT_FILENAMES: Final[tuple[str, ...]] = (
    *_EXPORT_FILENAMES.values(),
    DERIVED_EXPORT_MANIFEST_FILENAME,
    P5_DERIVED_EXPORT_EVIDENCE_FILENAME,
    P5_DERIVED_EXPORT_RECEIPT_FILENAME,
    "artifact_manifest.json",
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "derived_export_not_canonical_truth",
    "Markdown_canonical_output_not_claimed",
    "public_export_API_not_claimed",
    "raw_OCR_VLM_candidate_export_forbidden",
    "parser_candidate_quality_not_claimed",
    "G09_candidate_input_count_authority_not_claimed",
    "provider_model_runtime_not_executed_by_G10",
    "production_readiness_not_claimed",
    "Kernel_P_Phase5_completion_not_claimed",
)
_G09_NONCLAIMS: Final[tuple[str, ...]] = (
    "derived_export_not_written",
    "public_output_not_written",
    "parser_quality_not_claimed",
    "candidate_quality_not_proven",
    "OCR_VLM_provider_runtime_not_executed_by_G09",
    "embedding_vector_influence_forbidden",
    "production_readiness_not_claimed",
)
_G09_UPSTREAM_REPORTED_FIELDS: Final[tuple[str, ...]] = (
    "reconciliation_report.candidate_input_count",
)
_CONTENT_PROJECTION_FIELDS: Final[tuple[str, ...]] = (
    "reading_order",
    "nodes.node_type",
    "nodes.text",
)
_DOCTREE_BINDING_FIELDS: Final[tuple[str, ...]] = (
    "document_id",
    "source_ref",
    "source_sha256",
)
_OMITTED_DOCTREE_FIELDS: Final[tuple[str, ...]] = (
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
)


class P5DocTreeDerivedExportError(ValueError):
    """Base failure for the bounded G10 derived-export closure."""


class P5DocTreeDerivedExportBlockedError(P5DocTreeDerivedExportError):
    """Raised when G10 was not explicitly enabled."""


class P5DocTreeDerivedExportExecutionError(P5DocTreeDerivedExportError):
    """Raised when validated G10 output cannot be safely persisted."""


@dataclass(frozen=True, slots=True)
class P5DocTreeDerivedExportGateConfig:
    enabled: bool = False
    formats: tuple[DocTreeDerivedExportFormatV1, ...] = field(
        default_factory=supported_doc_tree_derived_export_formats_v1
    )
    limits: DocTreeDerivedExportLimitsV1 = field(default_factory=DocTreeDerivedExportLimitsV1)


@dataclass(frozen=True, slots=True)
class P5DocTreeDerivedExportArtifactV1:
    export: DocTreeDerivedExportV1
    path: Path


@dataclass(frozen=True, slots=True)
class P5DocTreeDerivedExportWriteResult:
    out_dir: Path
    exports: tuple[P5DocTreeDerivedExportArtifactV1, ...]
    export_manifest_path: Path
    evidence_path: Path
    receipt_path: Path
    artifact_manifest_path: Path
    artifact_manifest: MinimalArtifactManifestV1
    document_tree_sha256: str
    unregistered_output_paths: tuple[Path, ...]


@dataclass(frozen=True, slots=True)
class _ValidatedG09Artifact:
    descriptor: MinimalArtifactDescriptorV1
    payload: Mapping[str, object]


def enabled_p5_doctree_derived_export_gate_config_v1(
    *,
    formats: Sequence[DocTreeDerivedExportFormatV1] | None = None,
    limits: DocTreeDerivedExportLimitsV1 | None = None,
) -> P5DocTreeDerivedExportGateConfig:
    selected = (
        tuple(formats) if formats is not None else supported_doc_tree_derived_export_formats_v1()
    )
    return _validate_config(
        P5DocTreeDerivedExportGateConfig(
            enabled=True,
            formats=selected,
            limits=limits or DocTreeDerivedExportLimitsV1(),
        )
    )


def write_p5_doctree_derived_export_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    doctree_artifacts: P5DocTreeArtifactWriteResult,
    config: P5DocTreeDerivedExportGateConfig,
) -> P5DocTreeDerivedExportWriteResult:
    validated_config = _validate_config(config)
    if not validated_config.enabled:
        raise P5DocTreeDerivedExportBlockedError("DocTree derived export gate is disabled")
    output_root = out_dir.resolve()
    output_directory_existed = output_root.exists()
    if output_directory_existed and any(output_root.iterdir()):
        raise P5DocTreeDerivedExportExecutionError("G10 output directory is not empty")
    try:
        tree, tree_descriptor, tree_sha256 = _load_validated_g09_tree(doctree_artifacts)
        rendered = tuple(
            render_doc_tree_derived_export_v1(
                tree,
                export_format=export_format,
                limits=validated_config.limits,
            )
            for export_format in validated_config.formats
        )
        if any(item.document_tree_sha256 != tree_sha256 for item in rendered):
            raise P5DocTreeDerivedExportExecutionError(
                "G10 renderer result is not bound to the validated DocTree"
            )
        output_root.mkdir(parents=True, exist_ok=True)
        exports = tuple(
            P5DocTreeDerivedExportArtifactV1(
                export=item,
                path=_write_text(output_root / _EXPORT_FILENAMES[item.export_format], item.content),
            )
            for item in rendered
        )
        export_manifest = _build_export_manifest(
            tree=tree,
            tree_descriptor=tree_descriptor,
            tree_sha256=tree_sha256,
            exports=exports,
        )
        export_manifest_path = _write_json(
            output_root / DERIVED_EXPORT_MANIFEST_FILENAME,
            export_manifest,
        )
        export_manifest_sha256 = _sha256_path(export_manifest_path)
        evidence = _build_evidence(
            run_id=run_id,
            task_id=task_id,
            tree=tree,
            tree_descriptor=tree_descriptor,
            tree_sha256=tree_sha256,
            export_manifest_sha256=export_manifest_sha256,
            exports=exports,
        )
        evidence_path = _write_json(
            output_root / P5_DERIVED_EXPORT_EVIDENCE_FILENAME,
            evidence,
        )
        receipt = _build_receipt(
            run_id=run_id,
            task_id=task_id,
            tree=tree,
            tree_sha256=tree_sha256,
            export_manifest_sha256=export_manifest_sha256,
            exports=exports,
        )
        receipt_path = _write_json(
            output_root / P5_DERIVED_EXPORT_RECEIPT_FILENAME,
            receipt,
        )
        artifact_manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
            out_dir=output_root,
            run_id=run_id,
            task_id=task_id,
            profile="operator",
            flow_kind="uns",
            source_ref={
                "schema_version": 1,
                "source_uri": None,
                "source_sha256": tree["source_sha256"],
                "source_id": tree["source_ref"],
                "source_kind": "validated_doctree_derived_export_input",
                "metadata": {"path_material_included": False},
            },
            artifacts=(
                *(_export_artifact_spec(item, tree_sha256=tree_sha256) for item in exports),
                _artifact_spec(
                    export_manifest_path,
                    "p5_doctree_derived_export_manifest",
                    "operator",
                ),
                _artifact_spec(
                    evidence_path,
                    "p5_doctree_derived_export_evidence",
                    "evidence",
                ),
                _artifact_spec(
                    receipt_path,
                    "p5_doctree_derived_export_receipt",
                    "evidence",
                ),
            ),
            metadata={
                "phase": P5_DOCTREE_DERIVED_EXPORT_PHASE,
                "export_profile": "doctree_derived_selected_v1",
                "derived_export_written": True,
                "canonical_output": False,
                "public_output_written": False,
                "provider_execution_in_this_gate": False,
                "network_access_performed": False,
            },
        )
        artifact_manifest = _read_artifact_manifest(artifact_manifest_path)
        _validate_persisted_outputs(
            exports=exports,
            export_manifest_path=export_manifest_path,
            export_manifest=export_manifest,
            evidence_path=evidence_path,
            evidence=evidence,
            receipt_path=receipt_path,
            receipt=receipt,
            artifact_manifest=artifact_manifest,
        )
        unregistered = find_unregistered_output_paths_v1(
            out_dir=output_root,
            manifest=artifact_manifest,
        )
        if unregistered:
            raise P5DocTreeDerivedExportExecutionError("G10 output contains unregistered artifacts")
        return P5DocTreeDerivedExportWriteResult(
            out_dir=output_root,
            exports=exports,
            export_manifest_path=export_manifest_path,
            evidence_path=evidence_path,
            receipt_path=receipt_path,
            artifact_manifest_path=artifact_manifest_path,
            artifact_manifest=artifact_manifest,
            document_tree_sha256=tree_sha256,
            unregistered_output_paths=unregistered,
        )
    except P5DocTreeDerivedExportBlockedError:
        raise
    except Exception as exc:
        leftovers = _cleanup_partial_output(
            out_dir=output_root,
            remove_directory=not output_directory_existed,
        )
        if isinstance(exc, P5DocTreeDerivedExportExecutionError) and not leftovers:
            raise
        message = "G10 derived export artifact closure failed"
        if leftovers:
            message += " and partial output cleanup was incomplete"
        raise P5DocTreeDerivedExportExecutionError(message) from exc


def _validate_config(
    config: P5DocTreeDerivedExportGateConfig,
) -> P5DocTreeDerivedExportGateConfig:
    if type(config.enabled) is not bool:
        raise P5DocTreeDerivedExportError("G10 enabled flag is invalid")
    supported = supported_doc_tree_derived_export_formats_v1()
    if not config.formats or len(set(config.formats)) != len(config.formats):
        raise P5DocTreeDerivedExportError("G10 formats must be non-empty and unique")
    if any(export_format not in supported for export_format in config.formats):
        raise P5DocTreeDerivedExportError("G10 export format is unsupported")
    ordered = cast(
        "tuple[DocTreeDerivedExportFormatV1, ...]",
        tuple(item for item in supported if item in config.formats),
    )
    try:
        limits = validate_doc_tree_derived_export_limits_v1(config.limits)
    except DocTreeDerivedExportError as exc:
        raise P5DocTreeDerivedExportError("G10 limits are invalid") from exc
    return P5DocTreeDerivedExportGateConfig(
        enabled=config.enabled,
        formats=ordered,
        limits=limits,
    )


def _load_validated_g09_tree(
    result: P5DocTreeArtifactWriteResult,
) -> tuple[DocTreeV1, MinimalArtifactDescriptorV1, str]:
    output_root = result.out_dir.resolve()
    manifest_path = output_root / "artifact_manifest.json"
    expected_paths = {
        "p5_document_tree": output_root / DOCUMENT_TREE_FILENAME,
        "p5_doc_tree_manifest": output_root / DOC_TREE_MANIFEST_FILENAME,
        "p5_doc_tree_reconciliation_report": (
            output_root / DOC_TREE_RECONCILIATION_REPORT_FILENAME
        ),
        "p5_doc_tree_evidence": output_root / P5_DOCTREE_EVIDENCE_FILENAME,
        "p5_doc_tree_receipt": output_root / P5_DOCTREE_RECEIPT_FILENAME,
    }
    result_paths = {
        "p5_document_tree": result.document_tree_path.resolve(),
        "p5_doc_tree_manifest": result.doc_tree_manifest_path.resolve(),
        "p5_doc_tree_reconciliation_report": result.reconciliation_report_path.resolve(),
        "p5_doc_tree_evidence": result.evidence_path.resolve(),
        "p5_doc_tree_receipt": result.receipt_path.resolve(),
    }
    if (
        result.artifact_manifest_path.resolve() != manifest_path
        or not manifest_path.is_file()
        or result_paths != expected_paths
    ):
        raise P5DocTreeDerivedExportExecutionError("G09 canonical artifact paths are invalid")
    manifest = _read_artifact_manifest(manifest_path)
    if _canonical_json(manifest) != _canonical_json(result.artifact_manifest):
        raise P5DocTreeDerivedExportExecutionError("G09 manifest snapshot does not match disk")
    artifacts = _validate_complete_g09_artifact_set(
        manifest=manifest,
        out_dir=output_root,
        expected={
            "p5_document_tree": (expected_paths["p5_document_tree"], "internal", "uns-stream"),
            "p5_doc_tree_manifest": (
                expected_paths["p5_doc_tree_manifest"],
                "operator",
                "zephyr-ingest",
            ),
            "p5_doc_tree_reconciliation_report": (
                expected_paths["p5_doc_tree_reconciliation_report"],
                "internal",
                "uns-stream",
            ),
            "p5_doc_tree_evidence": (
                expected_paths["p5_doc_tree_evidence"],
                "evidence",
                "zephyr-ingest",
            ),
            "p5_doc_tree_receipt": (
                expected_paths["p5_doc_tree_receipt"],
                "evidence",
                "zephyr-ingest",
            ),
        },
    )
    if result.unregistered_output_paths or find_unregistered_output_paths_v1(
        out_dir=output_root,
        manifest=manifest,
    ):
        raise P5DocTreeDerivedExportExecutionError("G09 output contains unregistered artifacts")
    tree_artifact = artifacts["p5_document_tree"]
    tree_descriptor = tree_artifact.descriptor
    tree = validate_doc_tree_v1(tree_artifact.payload)
    if _canonical_json(tree) != _canonical_json(result.tree):
        raise P5DocTreeDerivedExportExecutionError("G09 DocTree snapshot does not match disk")
    tree_sha256 = compute_doc_tree_sha256_v1(tree)
    _validate_g09_manifest_envelope(manifest=manifest, tree=tree)
    doc_tree_manifest = artifacts["p5_doc_tree_manifest"].payload
    _require_exact_payload(
        doc_tree_manifest,
        expected={
            "schema_version": 1,
            "phase": P5_DOCTREE_PHASE,
            "document_id": tree["document_id"],
            "source_ref": tree["source_ref"],
            "source_sha256": tree["source_sha256"],
            "document_tree_path": DOCUMENT_TREE_FILENAME,
            "document_tree_sha256": tree_sha256,
            "node_count": len(tree["nodes"]),
            "edge_count": len(tree["edges"]),
            "evidence_ref_count": len(tree["evidence_refs"]),
            "conflict_count": len(tree["conflicts"]),
            "quality_state": tree["quality_summary"]["quality_state"],
            "visibility": "operator",
            "document_tree_visibility": "internal",
            "derived_export_path": None,
            "nonclaims": list(_G09_NONCLAIMS),
        },
        label="G09 DocTree manifest",
    )
    _validate_g09_evidence_payloads(
        manifest=manifest,
        tree=tree,
        tree_sha256=tree_sha256,
        reconciliation_report=artifacts["p5_doc_tree_reconciliation_report"].payload,
        evidence=artifacts["p5_doc_tree_evidence"].payload,
        receipt=artifacts["p5_doc_tree_receipt"].payload,
    )
    return tree, tree_descriptor, tree_sha256


def _validate_g09_manifest_envelope(
    *,
    manifest: MinimalArtifactManifestV1,
    tree: DocTreeV1,
) -> None:
    expected_source_ref = {
        "schema_version": 1,
        "source_uri": None,
        "source_sha256": tree["source_sha256"],
        "source_id": tree["source_ref"],
        "source_kind": "selected_document_doctree_input",
        "metadata": {"path_material_included": False},
    }
    expected_metadata = {
        "phase": P5_DOCTREE_PHASE,
        "truth_layer": "DocTreeV1",
        "derived_export_written": False,
        "public_output_written": False,
        "provider_execution_in_this_gate": False,
        "embedding_vector_influence": False,
    }
    if (
        not manifest["run_id"]
        or not manifest["task_id"]
        or manifest["flow_kind"] != "uns"
        or manifest["profile"] != "operator"
        or manifest["created_at_utc"] != "unknown"
        or manifest["source_ref"] != expected_source_ref
        or manifest.get("metadata") != expected_metadata
    ):
        raise P5DocTreeDerivedExportExecutionError(
            "G09 artifact manifest truth envelope is invalid"
        )


def _validate_g09_evidence_payloads(
    *,
    manifest: MinimalArtifactManifestV1,
    tree: DocTreeV1,
    tree_sha256: str,
    reconciliation_report: Mapping[str, object],
    evidence: Mapping[str, object],
    receipt: Mapping[str, object],
) -> None:
    # Raw G09 candidates are intentionally absent here, so this count is shape-checked only.
    reported_candidate_input_count = reconciliation_report.get("candidate_input_count")
    if type(reported_candidate_input_count) is not int or reported_candidate_input_count < 0:
        raise P5DocTreeDerivedExportExecutionError("G09 reconciliation candidate count is invalid")
    _require_exact_payload(
        reconciliation_report,
        expected={
            "schema_version": 1,
            "document_id": tree["document_id"],
            "source_ref": tree["source_ref"],
            "baseline_element_count": len(tree["reading_order"]),
            "candidate_input_count": reported_candidate_input_count,
            "evidence_ref_count": len(tree["evidence_refs"]),
            "conflict_count": len(tree["conflicts"]),
            "unresolved_conflict_count": tree["quality_summary"]["unresolved_conflict_count"],
            "quality_state": tree["quality_summary"]["quality_state"],
            "baseline_order_preserved": True,
            "embedding_influence": "forbidden",
            "derived_export_written": False,
            "public_output_written": False,
            "document_tree_sha256": tree_sha256,
            "nonclaims": list(_G09_NONCLAIMS),
        },
        label="G09 reconciliation report",
    )
    _require_exact_payload(
        evidence,
        expected={
            "schema_version": 1,
            "phase": P5_DOCTREE_PHASE,
            "run_id": manifest["run_id"],
            "task_id": manifest["task_id"],
            "document_id": tree["document_id"],
            "document_tree_sha256": tree_sha256,
            "baseline_order_preserved": True,
            "evidence_refs": tree["evidence_refs"],
            "conflicts": tree["conflicts"],
            "structural_validation": "passed",
            "provider_execution_performed": False,
            "network_access_performed": False,
            "embedding_vector_influence": False,
            "public_output_written": False,
            "derived_export_written": False,
            "nonclaims": list(_G09_NONCLAIMS),
        },
        label="G09 evidence",
    )
    _require_exact_payload(
        receipt,
        expected={
            "schema_version": 1,
            "phase": P5_DOCTREE_PHASE,
            "run_id": manifest["run_id"],
            "task_id": manifest["task_id"],
            "status": "succeeded_with_warnings" if tree["conflicts"] else "succeeded",
            "document_id": tree["document_id"],
            "document_tree_sha256": tree_sha256,
            "artifact_refs": [
                DOCUMENT_TREE_FILENAME,
                DOC_TREE_MANIFEST_FILENAME,
                DOC_TREE_RECONCILIATION_REPORT_FILENAME,
                P5_DOCTREE_EVIDENCE_FILENAME,
            ],
            "node_count": len(tree["nodes"]),
            "conflict_count": len(tree["conflicts"]),
            "derived_export_written": False,
            "public_output_written": False,
            "nonclaims": list(_G09_NONCLAIMS),
        },
        label="G09 receipt",
    )


def _require_exact_payload(
    payload: Mapping[str, object],
    *,
    expected: Mapping[str, object],
    label: str,
) -> None:
    if _canonical_json(payload) != _canonical_json(expected):
        raise P5DocTreeDerivedExportExecutionError(f"{label} is invalid")


def _validate_complete_g09_artifact_set(
    *,
    manifest: MinimalArtifactManifestV1,
    out_dir: Path,
    expected: Mapping[str, tuple[Path, MinimalArtifactVisibilityV1, str]],
) -> dict[str, _ValidatedG09Artifact]:
    artifacts = manifest["artifacts"]
    artifact_kinds = [item["artifact_kind"] for item in artifacts]
    if len(artifacts) != len(expected) or set(artifact_kinds) != set(expected):
        raise P5DocTreeDerivedExportExecutionError(
            "G09 artifact set is incomplete, duplicated, or unexpected"
        )
    validated = {
        artifact_kind: _require_upstream_descriptor(
            manifest=manifest,
            out_dir=out_dir,
            artifact_kind=artifact_kind,
            expected_path=expected_path,
            expected_visibility=expected_visibility,
            expected_producer=expected_producer,
        )
        for artifact_kind, (
            expected_path,
            expected_visibility,
            expected_producer,
        ) in expected.items()
    }
    ordered = sorted(
        (artifact.descriptor for artifact in validated.values()),
        key=lambda descriptor: (
            descriptor["visibility"],
            descriptor["artifact_kind"],
            descriptor["relative_path"],
            descriptor["producer"],
        ),
    )
    if manifest["artifacts"] != ordered:
        raise P5DocTreeDerivedExportExecutionError("G09 artifact descriptor order is invalid")
    return validated


def _require_upstream_descriptor(
    *,
    manifest: MinimalArtifactManifestV1,
    out_dir: Path,
    artifact_kind: str,
    expected_path: Path,
    expected_visibility: MinimalArtifactVisibilityV1,
    expected_producer: str,
) -> _ValidatedG09Artifact:
    matches = [item for item in manifest["artifacts"] if item["artifact_kind"] == artifact_kind]
    if len(matches) != 1:
        raise P5DocTreeDerivedExportExecutionError(
            "G09 artifact descriptor is missing or duplicated"
        )
    descriptor = matches[0]
    try:
        expected_descriptor = build_minimal_artifact_descriptor_v1(
            out_dir=out_dir,
            run_id=manifest["run_id"],
            task_id=manifest["task_id"],
            spec=MinimalArtifactManifestBuildSpecV1(
                path=expected_path,
                artifact_kind=artifact_kind,
                visibility=expected_visibility,
                producer=expected_producer,
                media_type="application/json",
            ),
        )
    except (OSError, ValueError) as exc:
        raise P5DocTreeDerivedExportExecutionError(
            "G09 artifact descriptor cannot be reconstructed"
        ) from exc
    if descriptor != expected_descriptor:
        raise P5DocTreeDerivedExportExecutionError("G09 artifact descriptor does not match disk")
    payload_bytes = _read_bytes(expected_path)
    if (
        descriptor["size_bytes"] != len(payload_bytes)
        or descriptor["sha256"] != hashlib.sha256(payload_bytes).hexdigest()
    ):
        raise P5DocTreeDerivedExportExecutionError(
            "G09 artifact changed during descriptor validation"
        )
    return _ValidatedG09Artifact(
        descriptor=descriptor,
        payload=_decode_json_object(payload_bytes),
    )


def _build_export_manifest(
    *,
    tree: DocTreeV1,
    tree_descriptor: MinimalArtifactDescriptorV1,
    tree_sha256: str,
    exports: Sequence[P5DocTreeDerivedExportArtifactV1],
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "phase": P5_DOCTREE_DERIVED_EXPORT_PHASE,
        "export_profile": "doctree_derived_selected_v1",
        "artifact_role": "derived",
        "canonical_output": False,
        "document_id": tree["document_id"],
        "source_ref": tree["source_ref"],
        "source_sha256": tree["source_sha256"],
        "document_tree_artifact_id": tree_descriptor["artifact_id"],
        "document_tree_sha256": tree_sha256,
        "exports": [_export_ref(item) for item in exports],
        "content_projection_fields": list(_CONTENT_PROJECTION_FIELDS),
        "doctree_binding_fields": list(_DOCTREE_BINDING_FIELDS),
        "omitted_doc_tree_fields": list(_OMITTED_DOCTREE_FIELDS),
        "upstream_reported_fields": list(_G09_UPSTREAM_REPORTED_FIELDS),
        "public_output_written": False,
        "visibility": "operator",
        "nonclaims": list(_NONCLAIMS),
    }


def _build_evidence(
    *,
    run_id: str,
    task_id: str,
    tree: DocTreeV1,
    tree_descriptor: MinimalArtifactDescriptorV1,
    tree_sha256: str,
    export_manifest_sha256: str,
    exports: Sequence[P5DocTreeDerivedExportArtifactV1],
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "phase": P5_DOCTREE_DERIVED_EXPORT_PHASE,
        "run_id": run_id,
        "task_id": task_id,
        "document_id": tree["document_id"],
        "document_tree_artifact_id": tree_descriptor["artifact_id"],
        "document_tree_sha256": tree_sha256,
        "export_manifest_sha256": export_manifest_sha256,
        "exports": [_export_ref(item) for item in exports],
        "validated_doctree_only": True,
        "raw_candidate_input_consumed": False,
        "raw_candidate_material_exported": False,
        "upstream_reported_fields": list(_G09_UPSTREAM_REPORTED_FIELDS),
        "provider_execution_performed": False,
        "network_access_performed": False,
        "public_output_written": False,
        "nonclaims": list(_NONCLAIMS),
    }


def _build_receipt(
    *,
    run_id: str,
    task_id: str,
    tree: DocTreeV1,
    tree_sha256: str,
    export_manifest_sha256: str,
    exports: Sequence[P5DocTreeDerivedExportArtifactV1],
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "phase": P5_DOCTREE_DERIVED_EXPORT_PHASE,
        "run_id": run_id,
        "task_id": task_id,
        "status": "succeeded",
        "document_id": tree["document_id"],
        "document_tree_sha256": tree_sha256,
        "export_manifest_sha256": export_manifest_sha256,
        "format_count": len(exports),
        "artifact_refs": [
            *(item.path.name for item in exports),
            DERIVED_EXPORT_MANIFEST_FILENAME,
            P5_DERIVED_EXPORT_EVIDENCE_FILENAME,
        ],
        "derived_export_written": True,
        "canonical_output": False,
        "public_output_written": False,
        "nonclaims": list(_NONCLAIMS),
    }


def _export_ref(item: P5DocTreeDerivedExportArtifactV1) -> dict[str, object]:
    export = item.export
    return {
        "format": export.export_format,
        "relative_path": item.path.name,
        "media_type": export.media_type,
        "sha256": export.content_sha256,
        "size_bytes": item.path.stat().st_size,
        "rendered_node_count": len(export.rendered_node_ids),
        "artifact_role": "derived",
        "canonical_output": False,
    }


def _export_artifact_spec(
    item: P5DocTreeDerivedExportArtifactV1,
    *,
    tree_sha256: str,
) -> MinimalArtifactManifestBuildSpecV1:
    export = item.export
    return MinimalArtifactManifestBuildSpecV1(
        path=item.path,
        artifact_kind=_EXPORT_ARTIFACT_KINDS[export.export_format],
        visibility="operator",
        producer="uns-stream",
        media_type=export.media_type,
        metadata={
            "artifact_role": "derived",
            "canonical_output": False,
            "export_format": export.export_format,
            "source_artifact_kind": "p5_document_tree",
            "source_doctree_sha256": tree_sha256,
        },
    )


def _artifact_spec(
    path: Path,
    artifact_kind: str,
    visibility: MinimalArtifactVisibilityV1,
) -> MinimalArtifactManifestBuildSpecV1:
    return MinimalArtifactManifestBuildSpecV1(
        path=path,
        artifact_kind=artifact_kind,
        visibility=visibility,
        producer="zephyr-ingest",
        media_type="application/json",
    )


def _validate_persisted_outputs(
    *,
    exports: Sequence[P5DocTreeDerivedExportArtifactV1],
    export_manifest_path: Path,
    export_manifest: Mapping[str, object],
    evidence_path: Path,
    evidence: Mapping[str, object],
    receipt_path: Path,
    receipt: Mapping[str, object],
    artifact_manifest: MinimalArtifactManifestV1,
) -> None:
    for item in exports:
        if (
            item.path.read_text(encoding="utf-8") != item.export.content
            or _sha256_path(item.path) != item.export.content_sha256
        ):
            raise P5DocTreeDerivedExportExecutionError(
                "G10 persisted derived export changed after render"
            )
    for path, expected in (
        (export_manifest_path, export_manifest),
        (evidence_path, evidence),
        (receipt_path, receipt),
    ):
        if _canonical_json(_read_json_object(path)) != _canonical_json(expected):
            raise P5DocTreeDerivedExportExecutionError(
                "G10 persisted evidence payload changed after write"
            )
    tree_sha256 = exports[0].export.document_tree_sha256
    if any(item.export.document_tree_sha256 != tree_sha256 for item in exports):
        raise P5DocTreeDerivedExportExecutionError("G10 exports have mixed DocTree identities")
    expected_specs = [
        *(_export_artifact_spec(item, tree_sha256=tree_sha256) for item in exports),
        _artifact_spec(
            export_manifest_path,
            "p5_doctree_derived_export_manifest",
            "operator",
        ),
        _artifact_spec(
            evidence_path,
            "p5_doctree_derived_export_evidence",
            "evidence",
        ),
        _artifact_spec(
            receipt_path,
            "p5_doctree_derived_export_receipt",
            "evidence",
        ),
    ]
    expected_descriptors = [
        build_minimal_artifact_descriptor_v1(
            out_dir=export_manifest_path.parent,
            run_id=artifact_manifest["run_id"],
            task_id=artifact_manifest["task_id"],
            spec=spec,
        )
        for spec in expected_specs
    ]
    expected_descriptors.sort(
        key=lambda descriptor: (
            descriptor["visibility"],
            descriptor["artifact_kind"],
            descriptor["relative_path"],
            descriptor["producer"],
        )
    )
    if artifact_manifest["artifacts"] != expected_descriptors:
        raise P5DocTreeDerivedExportExecutionError(
            "G10 artifact descriptors are duplicated, unexpected, or invalid"
        )
    expected_source_ref = {
        "schema_version": 1,
        "source_uri": None,
        "source_sha256": export_manifest.get("source_sha256"),
        "source_id": export_manifest.get("source_ref"),
        "source_kind": "validated_doctree_derived_export_input",
        "metadata": {"path_material_included": False},
    }
    expected_metadata = {
        "phase": P5_DOCTREE_DERIVED_EXPORT_PHASE,
        "export_profile": "doctree_derived_selected_v1",
        "derived_export_written": True,
        "canonical_output": False,
        "public_output_written": False,
        "provider_execution_in_this_gate": False,
        "network_access_performed": False,
    }
    if (
        artifact_manifest["run_id"] != evidence.get("run_id")
        or artifact_manifest["run_id"] != receipt.get("run_id")
        or artifact_manifest["task_id"] != evidence.get("task_id")
        or artifact_manifest["task_id"] != receipt.get("task_id")
        or artifact_manifest["flow_kind"] != "uns"
        or artifact_manifest["profile"] != "operator"
        or artifact_manifest["created_at_utc"] != "unknown"
        or artifact_manifest["source_ref"] != expected_source_ref
        or artifact_manifest.get("metadata") != expected_metadata
    ):
        raise P5DocTreeDerivedExportExecutionError(
            "G10 artifact manifest truth envelope is invalid"
        )


def _read_artifact_manifest(path: Path) -> MinimalArtifactManifestV1:
    raw_manifest = _read_json_object(path)
    manifest = validate_minimal_artifact_manifest_v1(raw_manifest)
    if _canonical_json(raw_manifest) != _canonical_json(manifest):
        raise P5DocTreeDerivedExportExecutionError("artifact manifest contains unsupported fields")
    if manifest["manifest_sha256"] != compute_minimal_artifact_manifest_sha256_v1(manifest):
        raise P5DocTreeDerivedExportExecutionError("artifact manifest self-hash is invalid")
    return manifest


def _read_json_object(path: Path) -> Mapping[str, object]:
    return _decode_json_object(_read_bytes(path))


def _read_bytes(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except OSError as exc:
        raise P5DocTreeDerivedExportExecutionError("artifact bytes cannot be read") from exc


def _decode_json_object(payload: bytes) -> Mapping[str, object]:
    try:
        decoded: object = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise P5DocTreeDerivedExportExecutionError("artifact JSON is invalid") from exc
    if not isinstance(decoded, Mapping):
        raise P5DocTreeDerivedExportExecutionError("artifact JSON must be an object")
    return cast("Mapping[str, object]", decoded)


def _write_json(path: Path, payload: Mapping[str, object]) -> Path:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return _write_text(path, encoded)


def _write_text(path: Path, content: str) -> Path:
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        handle.write(content)
    temporary.replace(path)
    return path


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _canonical_json(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _cleanup_partial_output(*, out_dir: Path, remove_directory: bool) -> tuple[Path, ...]:
    if not out_dir.exists():
        return ()
    for filename in _OUTPUT_FILENAMES:
        path = out_dir / filename
        temporary = path.with_suffix(path.suffix + ".tmp")
        for candidate in (path, temporary):
            if candidate.is_file() or candidate.is_symlink():
                with suppress(OSError):
                    candidate.unlink(missing_ok=True)
    leftovers = tuple(sorted(out_dir.iterdir(), key=lambda path: path.as_posix()))
    if remove_directory and not leftovers:
        with suppress(OSError):
            out_dir.rmdir()
    return leftovers


__all__ = [
    "DERIVED_EXPORT_MANIFEST_FILENAME",
    "P5_DERIVED_EXPORT_EVIDENCE_FILENAME",
    "P5_DERIVED_EXPORT_RECEIPT_FILENAME",
    "P5_DOCTREE_DERIVED_EXPORT_PHASE",
    "P5DocTreeDerivedExportArtifactV1",
    "P5DocTreeDerivedExportBlockedError",
    "P5DocTreeDerivedExportError",
    "P5DocTreeDerivedExportExecutionError",
    "P5DocTreeDerivedExportGateConfig",
    "P5DocTreeDerivedExportWriteResult",
    "enabled_p5_doctree_derived_export_gate_config_v1",
    "write_p5_doctree_derived_export_artifacts_v1",
]
