"""P5-G09 DocTree reconciliation and artifact evidence closure."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, cast

from uns_stream.gliner2_ner_candidate import validate_gliner2_ner_candidate_v1
from uns_stream.postprocess.doctree import (
    DocTreeGliner2CandidateArtifactV1,
    DocTreeLayoutChunkArtifactV1,
    DocTreeReconciliationLimitsV1,
    DocTreeTextCandidateV1,
    reconcile_doc_tree_v1,
)
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactDescriptorV1,
    MinimalArtifactManifestV1,
    MinimalArtifactVisibilityV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.chunk_contracts import (
    ChunkManifestV1,
    ChunkV1,
    validate_chunk_manifest_v1,
    validate_chunk_v1,
    validate_chunking_config_v1,
    validate_chunking_result_v1,
)
from zephyr_core.contracts.v2.doctree_contracts import (
    DocTreeV1,
    compute_doc_tree_sha256_v1,
    validate_doc_tree_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.p5_gliner2_ner_candidate import (
    P5Gliner2NerArtifactWriteResult,
)
from zephyr_ingest._internal.p5_layout_aware_chunker import (
    P5LayoutAwareChunkArtifactWriteResult,
)

P5_DOCTREE_PHASE: Final[str] = "Kernel-P-Phase5-P5-G09"
DOCUMENT_TREE_FILENAME: Final[str] = "document_tree.json"
DOC_TREE_MANIFEST_FILENAME: Final[str] = "doc_tree_manifest.json"
DOC_TREE_RECONCILIATION_REPORT_FILENAME: Final[str] = "doc_tree_reconciliation_report.json"
P5_DOCTREE_EVIDENCE_FILENAME: Final[str] = "p5_doctree_evidence.json"
P5_DOCTREE_RECEIPT_FILENAME: Final[str] = "p5_doctree_receipt.json"
_OUTPUT_FILENAMES: Final[tuple[str, ...]] = (
    DOCUMENT_TREE_FILENAME,
    DOC_TREE_MANIFEST_FILENAME,
    DOC_TREE_RECONCILIATION_REPORT_FILENAME,
    P5_DOCTREE_EVIDENCE_FILENAME,
    P5_DOCTREE_RECEIPT_FILENAME,
    "artifact_manifest.json",
    "artifact_manifest.json.tmp",
)
_NONCLAIMS: Final[tuple[str, ...]] = (
    "derived_export_not_written",
    "public_output_not_written",
    "parser_quality_not_claimed",
    "candidate_quality_not_proven",
    "OCR_VLM_provider_runtime_not_executed_by_G09",
    "embedding_vector_influence_forbidden",
    "production_readiness_not_claimed",
)


class P5DocTreeTruthError(ValueError):
    """Base failure for the bounded G09 truth-layer closure."""


class P5DocTreeTruthBlockedError(P5DocTreeTruthError):
    """Raised when G09 execution was not explicitly enabled."""


class P5DocTreeTruthExecutionError(P5DocTreeTruthError):
    """Raised when G09 persistence or artifact accounting fails."""


@dataclass(frozen=True, slots=True)
class P5DocTreeTruthGateConfig:
    enabled: bool = False
    limits: DocTreeReconciliationLimitsV1 = field(default_factory=DocTreeReconciliationLimitsV1)


@dataclass(frozen=True, slots=True)
class P5DocTreeArtifactWriteResult:
    out_dir: Path
    document_tree_path: Path
    doc_tree_manifest_path: Path
    reconciliation_report_path: Path
    evidence_path: Path
    receipt_path: Path
    artifact_manifest_path: Path
    tree: DocTreeV1
    artifact_manifest: MinimalArtifactManifestV1
    unregistered_output_paths: tuple[Path, ...]


def enabled_p5_doctree_truth_gate_config_v1(
    *,
    limits: DocTreeReconciliationLimitsV1 | None = None,
) -> P5DocTreeTruthGateConfig:
    return P5DocTreeTruthGateConfig(
        enabled=True,
        limits=limits or DocTreeReconciliationLimitsV1(),
    )


def write_p5_doctree_truth_artifacts_v1(
    *,
    out_dir: Path,
    run_id: str,
    task_id: str,
    source_ref: str,
    source_sha256: str,
    public_elements: Sequence[Mapping[str, object]],
    public_elements_artifact_ref: str,
    config: P5DocTreeTruthGateConfig,
    text_candidates: Sequence[DocTreeTextCandidateV1] = (),
    table_layout_candidates: Sequence[Mapping[str, object]] = (),
    qwen_vl_candidates: Sequence[Mapping[str, object]] = (),
    gliner2_artifacts: Sequence[P5Gliner2NerArtifactWriteResult] = (),
    layout_chunk_artifacts: Sequence[P5LayoutAwareChunkArtifactWriteResult] = (),
) -> P5DocTreeArtifactWriteResult:
    if not config.enabled:
        raise P5DocTreeTruthBlockedError("DocTree truth gate is disabled by default")
    output_root = out_dir.resolve()
    output_directory_existed = output_root.exists()
    if output_directory_existed and any(output_root.iterdir()):
        raise P5DocTreeTruthExecutionError("G09 output directory is not empty")
    try:
        resolved_gliner2_artifacts = tuple(
            _resolve_gliner2_artifact(result) for result in gliner2_artifacts
        )
        resolved_layout_chunk_artifacts = tuple(
            _resolve_layout_chunk_artifact(result) for result in layout_chunk_artifacts
        )
        result = reconcile_doc_tree_v1(
            source_ref=source_ref,
            source_sha256=source_sha256,
            public_elements=public_elements,
            public_elements_artifact_ref=public_elements_artifact_ref,
            text_candidates=text_candidates,
            table_layout_candidates=table_layout_candidates,
            qwen_vl_candidates=qwen_vl_candidates,
            gliner2_candidate_artifacts=resolved_gliner2_artifacts,
            layout_chunk_artifacts=resolved_layout_chunk_artifacts,
            limits=config.limits,
        )
        output_root.mkdir(parents=True, exist_ok=True)
        tree = validate_doc_tree_v1(result.tree)
        tree_sha256 = compute_doc_tree_sha256_v1(tree)
        document_tree_path = _write_json(
            output_root / DOCUMENT_TREE_FILENAME,
            tree,
        )
        doc_tree_manifest = _build_doc_tree_manifest(
            tree=tree,
            tree_sha256=tree_sha256,
        )
        doc_tree_manifest_path = _write_json(
            output_root / DOC_TREE_MANIFEST_FILENAME,
            doc_tree_manifest,
        )
        reconciliation_report = dict(result.reconciliation_report)
        reconciliation_report["document_tree_sha256"] = tree_sha256
        reconciliation_report["nonclaims"] = list(_NONCLAIMS)
        reconciliation_report_path = _write_json(
            output_root / DOC_TREE_RECONCILIATION_REPORT_FILENAME,
            reconciliation_report,
        )
        evidence = _build_evidence(
            run_id=run_id,
            task_id=task_id,
            tree=tree,
            tree_sha256=tree_sha256,
            reconciliation_report=reconciliation_report,
        )
        evidence_path = _write_json(
            output_root / P5_DOCTREE_EVIDENCE_FILENAME,
            evidence,
        )
        receipt = _build_receipt(
            run_id=run_id,
            task_id=task_id,
            tree=tree,
            tree_sha256=tree_sha256,
        )
        receipt_path = _write_json(
            output_root / P5_DOCTREE_RECEIPT_FILENAME,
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
                "source_sha256": source_sha256,
                "source_id": source_ref,
                "source_kind": "selected_document_doctree_input",
                "metadata": {"path_material_included": False},
            },
            artifacts=(
                _artifact_spec(
                    document_tree_path,
                    "p5_document_tree",
                    "internal",
                    "uns-stream",
                ),
                _artifact_spec(
                    doc_tree_manifest_path,
                    "p5_doc_tree_manifest",
                    "operator",
                    "zephyr-ingest",
                ),
                _artifact_spec(
                    reconciliation_report_path,
                    "p5_doc_tree_reconciliation_report",
                    "internal",
                    "uns-stream",
                ),
                _artifact_spec(
                    evidence_path,
                    "p5_doc_tree_evidence",
                    "evidence",
                    "zephyr-ingest",
                ),
                _artifact_spec(
                    receipt_path,
                    "p5_doc_tree_receipt",
                    "evidence",
                    "zephyr-ingest",
                ),
            ),
            metadata={
                "phase": P5_DOCTREE_PHASE,
                "truth_layer": "DocTreeV1",
                "derived_export_written": False,
                "public_output_written": False,
                "provider_execution_in_this_gate": False,
                "embedding_vector_influence": False,
            },
        )
        artifact_manifest = _read_artifact_manifest(artifact_manifest_path)
        _validate_persisted_payload(
            document_tree_path,
            expected=tree,
            validate_tree=True,
        )
        for path, expected in (
            (doc_tree_manifest_path, doc_tree_manifest),
            (reconciliation_report_path, reconciliation_report),
            (evidence_path, evidence),
            (receipt_path, receipt),
        ):
            _validate_persisted_payload(path, expected=expected)
        _validate_manifest_hashes(
            artifact_manifest,
            expected_paths={
                "p5_document_tree": document_tree_path,
                "p5_doc_tree_manifest": doc_tree_manifest_path,
                "p5_doc_tree_reconciliation_report": reconciliation_report_path,
                "p5_doc_tree_evidence": evidence_path,
                "p5_doc_tree_receipt": receipt_path,
            },
        )
        unregistered = find_unregistered_output_paths_v1(
            out_dir=output_root,
            manifest=artifact_manifest,
        )
        if unregistered:
            raise P5DocTreeTruthExecutionError("G09 output contains unregistered artifacts")
        return P5DocTreeArtifactWriteResult(
            out_dir=output_root,
            document_tree_path=document_tree_path,
            doc_tree_manifest_path=doc_tree_manifest_path,
            reconciliation_report_path=reconciliation_report_path,
            evidence_path=evidence_path,
            receipt_path=receipt_path,
            artifact_manifest_path=artifact_manifest_path,
            tree=tree,
            artifact_manifest=artifact_manifest,
            unregistered_output_paths=unregistered,
        )
    except Exception as exc:
        leftovers = _cleanup_partial_output(
            out_dir=output_root,
            remove_directory=not output_directory_existed,
        )
        if isinstance(exc, P5DocTreeTruthExecutionError) and not leftovers:
            raise
        message = "G09 artifact closure failed"
        if leftovers:
            message += " and partial output cleanup was incomplete"
        raise P5DocTreeTruthExecutionError(message) from exc


def _resolve_gliner2_artifact(
    result: P5Gliner2NerArtifactWriteResult,
) -> DocTreeGliner2CandidateArtifactV1:
    manifest = _validate_upstream_manifest(
        out_dir=result.out_dir,
        manifest_path=result.manifest_path,
        expected_manifest=result.manifest,
        expected_unregistered=result.unregistered_output_paths,
    )
    descriptor = _require_upstream_descriptor(
        manifest=manifest,
        out_dir=result.out_dir,
        artifact_kind="p5_gliner2_ner_candidate",
        expected_path=result.candidate_path,
        expected_visibility="internal",
        expected_producer="zephyr-ingest",
    )
    candidate = validate_gliner2_ner_candidate_v1(_read_json_object(result.candidate_path))
    return DocTreeGliner2CandidateArtifactV1(
        artifact_ref=descriptor["artifact_id"],
        candidate=candidate,
    )


def _resolve_layout_chunk_artifact(
    result: P5LayoutAwareChunkArtifactWriteResult,
) -> DocTreeLayoutChunkArtifactV1:
    manifest = _validate_upstream_manifest(
        out_dir=result.out_dir,
        manifest_path=result.manifest_path,
        expected_manifest=result.manifest,
        expected_unregistered=result.unregistered_output_paths,
    )
    chunks_descriptor = _require_upstream_descriptor(
        manifest=manifest,
        out_dir=result.out_dir,
        artifact_kind="p5_layout_aware_chunks",
        expected_path=result.chunks_path,
        expected_visibility="operator",
        expected_producer="uns-stream",
    )
    _require_upstream_descriptor(
        manifest=manifest,
        out_dir=result.out_dir,
        artifact_kind="p5_layout_aware_chunk_manifest",
        expected_path=result.chunk_manifest_path,
        expected_visibility="operator",
        expected_producer="uns-stream",
    )
    chunk_manifest = _read_upstream_chunk_manifest(
        result.chunk_manifest_path,
        expected_chunks_path=result.chunks_path,
    )
    chunks = _read_upstream_chunks(result.chunks_path, manifest=chunk_manifest)
    metadata = chunk_manifest.get("metadata", {})
    raw_config = metadata.get("chunking_config")
    if not isinstance(raw_config, Mapping):
        raise P5DocTreeTruthExecutionError("G08 chunk manifest lacks its validated config")
    chunking_config = validate_chunking_config_v1(cast("Mapping[str, object]", raw_config))
    config_sha256 = hashlib.sha256(_canonical_json(chunking_config).encode("utf-8")).hexdigest()
    if config_sha256 != chunk_manifest["config_sha256"]:
        raise P5DocTreeTruthExecutionError("G08 chunk config does not match its manifest hash")
    raw_limits = metadata.get("layout_aware_limits")
    raw_limits_sha256 = metadata.get("layout_aware_limits_sha256")
    if not isinstance(raw_limits, Mapping) or not isinstance(raw_limits_sha256, str):
        raise P5DocTreeTruthExecutionError("G08 chunk manifest lacks its validated limits")
    chunking_limits = _validate_layout_aware_limits_snapshot(
        cast("Mapping[str, object]", raw_limits)
    )
    limits_sha256 = hashlib.sha256(_canonical_json(chunking_limits).encode("utf-8")).hexdigest()
    if limits_sha256 != raw_limits_sha256:
        raise P5DocTreeTruthExecutionError("G08 chunk limits do not match their manifest hash")
    expected_result = validate_chunking_result_v1(result.chunking_result)
    if _canonical_json(chunks) != _canonical_json(expected_result["chunks"]) or _canonical_json(
        chunk_manifest
    ) != _canonical_json(expected_result["manifest"]):
        raise P5DocTreeTruthExecutionError("G08 persisted result changed after its gate return")
    source_candidate_id = chunk_manifest["source_artifact_id"]
    if source_candidate_id is None:
        raise P5DocTreeTruthExecutionError("G08 chunk manifest lacks its G04 candidate id")
    return DocTreeLayoutChunkArtifactV1(
        artifact_ref=chunks_descriptor["artifact_id"],
        source_candidate_id=source_candidate_id,
        chunking_config=chunking_config,
        chunking_limits=chunking_limits,
        chunks=chunks,
    )


def _validate_layout_aware_limits_snapshot(
    payload: Mapping[str, object],
) -> dict[str, object]:
    keys = frozenset({"max_pages", "max_regions", "max_chunks", "max_total_text_chars"})
    if frozenset(payload) != keys:
        raise P5DocTreeTruthExecutionError("G08 chunk limit fields are invalid")
    snapshot = {key: payload[key] for key in sorted(keys)}
    if any(type(value) is not int or value <= 0 for value in snapshot.values()):
        raise P5DocTreeTruthExecutionError("G08 chunk limits must be positive integers")
    return snapshot


def _validate_upstream_manifest(
    *,
    out_dir: Path,
    manifest_path: Path,
    expected_manifest: MinimalArtifactManifestV1,
    expected_unregistered: tuple[Path, ...],
) -> MinimalArtifactManifestV1:
    output_root = out_dir.resolve()
    resolved_manifest_path = manifest_path.resolve()
    if resolved_manifest_path != output_root / "artifact_manifest.json":
        raise P5DocTreeTruthExecutionError("Upstream artifact manifest path is invalid")
    manifest = _read_artifact_manifest(resolved_manifest_path)
    expected = validate_minimal_artifact_manifest_v1(expected_manifest)
    if _canonical_json(manifest) != _canonical_json(expected):
        raise P5DocTreeTruthExecutionError("Upstream artifact manifest changed after gate return")
    if expected_unregistered:
        raise P5DocTreeTruthExecutionError("Upstream gate reported unregistered artifacts")
    if find_unregistered_output_paths_v1(out_dir=output_root, manifest=manifest):
        raise P5DocTreeTruthExecutionError("Upstream output contains unregistered artifacts")
    return manifest


def _require_upstream_descriptor(
    *,
    manifest: MinimalArtifactManifestV1,
    out_dir: Path,
    artifact_kind: str,
    expected_path: Path,
    expected_visibility: MinimalArtifactVisibilityV1,
    expected_producer: str,
) -> MinimalArtifactDescriptorV1:
    matches = [
        descriptor
        for descriptor in manifest["artifacts"]
        if descriptor["artifact_kind"] == artifact_kind
    ]
    if len(matches) != 1:
        raise P5DocTreeTruthExecutionError("Upstream artifact descriptor is missing or duplicated")
    descriptor = matches[0]
    output_root = out_dir.resolve()
    resolved_path = expected_path.resolve()
    try:
        relative_path = resolved_path.relative_to(output_root).as_posix()
    except ValueError as exc:
        raise P5DocTreeTruthExecutionError(
            "Upstream artifact path escapes its output root"
        ) from exc
    if (
        Path(descriptor["path"]).resolve() != resolved_path
        or descriptor["relative_path"] != relative_path
        or descriptor["sha256"] != _sha256_path(resolved_path)
        or descriptor["size_bytes"] != resolved_path.stat().st_size
        or descriptor["hash_status"] != "hashed"
        or descriptor["created"] is not True
        or descriptor["required"] is not True
        or descriptor["visibility"] != expected_visibility
        or descriptor["producer"] != expected_producer
    ):
        raise P5DocTreeTruthExecutionError("Upstream artifact descriptor does not match disk")
    return descriptor


def _read_json_object(path: Path) -> Mapping[str, object]:
    decoded: object = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(decoded, Mapping):
        raise P5DocTreeTruthExecutionError("Upstream artifact payload is not an object")
    return cast("Mapping[str, object]", decoded)


def _read_upstream_chunk_manifest(
    path: Path,
    *,
    expected_chunks_path: Path,
) -> ChunkManifestV1:
    manifest = validate_chunk_manifest_v1(_read_json_object(path))
    if Path(manifest["chunks_path"]).resolve() != expected_chunks_path.resolve():
        raise P5DocTreeTruthExecutionError("G08 chunk manifest references an unexpected path")
    if manifest["chunks_sha256"] != _sha256_path(expected_chunks_path):
        raise P5DocTreeTruthExecutionError("G08 chunk manifest hash does not match disk")
    return manifest


def _read_upstream_chunks(
    path: Path,
    *,
    manifest: ChunkManifestV1,
) -> list[ChunkV1]:
    raw_text = path.read_text(encoding="utf-8")
    chunks: list[ChunkV1] = []
    for line_number, line in enumerate(raw_text.splitlines(), start=1):
        if not line.strip():
            continue
        decoded: object = json.loads(line)
        if not isinstance(decoded, Mapping):
            raise P5DocTreeTruthExecutionError(f"G08 chunks line {line_number} is not an object")
        chunks.append(validate_chunk_v1(cast("Mapping[str, object]", decoded)))
    if any(chunk["chunk_index"] != index for index, chunk in enumerate(chunks)):
        raise P5DocTreeTruthExecutionError("G08 chunk indexes are not contiguous")
    if len(chunks) != manifest["chunk_count"]:
        raise P5DocTreeTruthExecutionError("G08 chunk count does not match its manifest")
    if hashlib.sha256(raw_text.encode("utf-8")).hexdigest() != manifest["chunks_sha256"]:
        raise P5DocTreeTruthExecutionError("G08 chunks content does not match its manifest hash")
    return chunks


def _build_doc_tree_manifest(
    *,
    tree: DocTreeV1,
    tree_sha256: str,
) -> dict[str, object]:
    return {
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
        "document_tree_visibility": tree["visibility"],
        "derived_export_path": None,
        "nonclaims": list(_NONCLAIMS),
    }


def _build_evidence(
    *,
    run_id: str,
    task_id: str,
    tree: DocTreeV1,
    tree_sha256: str,
    reconciliation_report: Mapping[str, object],
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "phase": P5_DOCTREE_PHASE,
        "run_id": run_id,
        "task_id": task_id,
        "document_id": tree["document_id"],
        "document_tree_sha256": tree_sha256,
        "baseline_order_preserved": reconciliation_report["baseline_order_preserved"],
        "evidence_refs": tree["evidence_refs"],
        "conflicts": tree["conflicts"],
        "structural_validation": "passed",
        "provider_execution_performed": False,
        "network_access_performed": False,
        "embedding_vector_influence": False,
        "public_output_written": False,
        "derived_export_written": False,
        "nonclaims": list(_NONCLAIMS),
    }


def _build_receipt(
    *,
    run_id: str,
    task_id: str,
    tree: DocTreeV1,
    tree_sha256: str,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "phase": P5_DOCTREE_PHASE,
        "run_id": run_id,
        "task_id": task_id,
        "status": ("succeeded_with_warnings" if tree["conflicts"] else "succeeded"),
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
        "nonclaims": list(_NONCLAIMS),
    }


def _artifact_spec(
    path: Path,
    artifact_kind: str,
    visibility: MinimalArtifactVisibilityV1,
    producer: str,
) -> MinimalArtifactManifestBuildSpecV1:
    return MinimalArtifactManifestBuildSpecV1(
        path=path,
        artifact_kind=artifact_kind,
        visibility=visibility,
        producer=producer,
        media_type="application/json",
    )


def _write_json(path: Path, payload: object) -> Path:
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    return path


def _read_artifact_manifest(path: Path) -> MinimalArtifactManifestV1:
    decoded: object = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(decoded, Mapping):
        raise P5DocTreeTruthExecutionError("G09 artifact manifest is invalid")
    return validate_minimal_artifact_manifest_v1(cast("Mapping[str, object]", decoded))


def _validate_persisted_payload(
    path: Path,
    *,
    expected: Mapping[str, object],
    validate_tree: bool = False,
) -> None:
    decoded: object = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(decoded, Mapping):
        raise P5DocTreeTruthExecutionError("G09 persisted payload is not an object")
    observed = cast("Mapping[str, object]", decoded)
    if validate_tree:
        observed = validate_doc_tree_v1(observed)
    if _canonical_json(observed) != _canonical_json(expected):
        raise P5DocTreeTruthExecutionError("G09 persisted payload changed after write")


def _validate_manifest_hashes(
    manifest: MinimalArtifactManifestV1,
    *,
    expected_paths: Mapping[str, Path],
) -> None:
    descriptors = {descriptor["artifact_kind"]: descriptor for descriptor in manifest["artifacts"]}
    if frozenset(descriptors) != frozenset(expected_paths):
        raise P5DocTreeTruthExecutionError("G09 artifact manifest kinds are invalid")
    for artifact_kind, path in expected_paths.items():
        descriptor = descriptors[artifact_kind]
        if (
            descriptor["relative_path"] != path.name
            or descriptor["sha256"] != _sha256_path(path)
            or descriptor["hash_status"] != "hashed"
            or descriptor["created"] is not True
        ):
            raise P5DocTreeTruthExecutionError(
                "G09 artifact manifest does not match persisted artifacts"
            )
    if any(descriptor["visibility"] == "public" for descriptor in descriptors.values()):
        raise P5DocTreeTruthExecutionError("G09 must not emit a public artifact")


def _cleanup_partial_output(
    *,
    out_dir: Path,
    remove_directory: bool,
) -> tuple[Path, ...]:
    if not out_dir.exists():
        return ()
    for filename in _OUTPUT_FILENAMES:
        path = out_dir / filename
        if path.is_file() or path.is_symlink():
            path.unlink()
    leftovers = tuple(sorted(out_dir.iterdir(), key=lambda path: path.as_posix()))
    if remove_directory and not leftovers:
        out_dir.rmdir()
    return leftovers


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _canonical_json(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


__all__ = [
    "DOCUMENT_TREE_FILENAME",
    "DOC_TREE_MANIFEST_FILENAME",
    "DOC_TREE_RECONCILIATION_REPORT_FILENAME",
    "P5_DOCTREE_EVIDENCE_FILENAME",
    "P5_DOCTREE_PHASE",
    "P5_DOCTREE_RECEIPT_FILENAME",
    "P5DocTreeArtifactWriteResult",
    "P5DocTreeTruthBlockedError",
    "P5DocTreeTruthError",
    "P5DocTreeTruthExecutionError",
    "P5DocTreeTruthGateConfig",
    "enabled_p5_doctree_truth_gate_config_v1",
    "write_p5_doctree_truth_artifacts_v1",
]
