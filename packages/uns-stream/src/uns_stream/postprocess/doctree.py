from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal, cast

from uns_stream.chunking.layout_aware import (
    build_layout_aware_chunks_v1,
    layout_aware_chunker_limits_from_snapshot_v1,
    validate_layout_aware_chunking_config_v1,
)
from uns_stream.chunking.rule_based_strategies import build_chunk_id_v1
from uns_stream.gliner2_ner_candidate import validate_gliner2_ner_candidate_v1
from uns_stream.mineru_candidate import MineruCandidateBlock
from uns_stream.paddleocr_candidate import PaddleOcrV5Block
from uns_stream.qwen_vl_candidate import validate_qwen_vl_candidate_v1
from uns_stream.table_layout_candidate import validate_table_layout_candidate_v1
from zephyr_core.contracts.v2.chunk_contracts import (
    ChunkV1,
    validate_chunk_v1,
)
from zephyr_core.contracts.v2.doctree_contracts import (
    DocTreeConflictV1,
    DocTreeEdgeV1,
    DocTreeEnrichmentV1,
    DocTreeEntityMentionV1,
    DocTreeEvidenceDecisionV1,
    DocTreeEvidenceKindV1,
    DocTreeEvidenceRefV1,
    DocTreeNodeTypeV1,
    DocTreeNodeV1,
    DocTreeQualityStateV1,
    DocTreeTableCellV1,
    DocTreeV1,
    compute_doc_tree_conflict_id_v1,
    compute_doc_tree_document_id_v1,
    compute_doc_tree_edge_id_v1,
    compute_doc_tree_evidence_ref_id_v1,
    compute_doc_tree_node_id_v1,
    validate_doc_tree_v1,
)
from zephyr_core.contracts.v2.public_element_contracts import (
    PublicElementV1,
    validate_public_element_v1,
)

DocTreeTextCandidateKindV1 = Literal["paddleocr_block", "mineru_block"]


@dataclass(frozen=True, slots=True)
class DocTreeTextCandidateV1:
    candidate_id: str
    candidate_kind: DocTreeTextCandidateKindV1
    source_ref: str
    artifact_ref: str
    page_ref: str
    text: str
    confidence: float | None
    exact_content_status: str


@dataclass(frozen=True, slots=True)
class DocTreeGliner2CandidateArtifactV1:
    artifact_ref: str
    candidate: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class DocTreeLayoutChunkArtifactV1:
    artifact_ref: str
    source_candidate_id: str
    chunking_config: Mapping[str, object]
    chunking_limits: Mapping[str, object]
    chunks: Sequence[Mapping[str, object]]


@dataclass(frozen=True, slots=True)
class DocTreeReconciliationLimitsV1:
    max_elements: int = 10_000
    max_total_text_chars: int = 10_000_000
    max_candidates: int = 50_000
    max_table_cells: int = 100_000
    max_chunks: int = 50_000


@dataclass(frozen=True, slots=True)
class DocTreeBuildResultV1:
    tree: DocTreeV1
    reconciliation_report: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class _LayoutReconciliationIndex:
    region_to_node: Mapping[str, str]
    region_to_candidate_id: Mapping[str, str]
    region_to_element_refs: Mapping[str, tuple[str, ...]]
    region_to_page_ref: Mapping[str, str]
    region_to_text: Mapping[str, str]
    candidate_sha256_by_id: Mapping[str, str]
    candidate_artifact_ref_by_id: Mapping[str, str]
    candidate_payload_by_id: Mapping[str, Mapping[str, object]]


def build_doctree_text_candidate_from_paddleocr_v1(
    *,
    block: PaddleOcrV5Block,
    source_ref: str,
    artifact_ref: str,
    page_ref: str,
) -> DocTreeTextCandidateV1:
    identity = [
        "paddleocr_block",
        source_ref,
        artifact_ref,
        page_ref,
        block.block_index,
        _sha256_text(block.text),
        block.confidence,
        block.polygon,
    ]
    return DocTreeTextCandidateV1(
        candidate_id=f"doctree-paddle-{_sha256_json(identity)[:32]}",
        candidate_kind="paddleocr_block",
        source_ref=source_ref,
        artifact_ref=artifact_ref,
        page_ref=page_ref,
        text=block.text,
        confidence=block.confidence,
        exact_content_status="ocr_text_candidate_unverified",
    )


def build_doctree_text_candidate_from_mineru_v1(
    *,
    block: MineruCandidateBlock,
    source_ref: str,
    artifact_ref: str,
) -> DocTreeTextCandidateV1:
    page_ref = f"page:{block.page_index}"
    identity = [
        "mineru_block",
        source_ref,
        artifact_ref,
        page_ref,
        block.block_index,
        block.block_kind,
        _sha256_text(block.text),
        block.bbox,
        block.exact_content_status,
    ]
    return DocTreeTextCandidateV1(
        candidate_id=f"doctree-mineru-{_sha256_json(identity)[:32]}",
        candidate_kind="mineru_block",
        source_ref=source_ref,
        artifact_ref=artifact_ref,
        page_ref=page_ref,
        text=block.text,
        confidence=None,
        exact_content_status=block.exact_content_status,
    )


def reconcile_doc_tree_v1(
    *,
    source_ref: str,
    source_sha256: str,
    public_elements: Sequence[Mapping[str, object]],
    public_elements_artifact_ref: str,
    text_candidates: Sequence[DocTreeTextCandidateV1] = (),
    table_layout_candidates: Sequence[Mapping[str, object]] = (),
    qwen_vl_candidates: Sequence[Mapping[str, object]] = (),
    gliner2_candidate_artifacts: Sequence[DocTreeGliner2CandidateArtifactV1] = (),
    layout_chunk_artifacts: Sequence[DocTreeLayoutChunkArtifactV1] = (),
    limits: DocTreeReconciliationLimitsV1 | None = None,
) -> DocTreeBuildResultV1:
    effective_limits = limits or DocTreeReconciliationLimitsV1()
    _validate_limits(effective_limits)
    elements = [validate_public_element_v1(item) for item in public_elements]
    if not elements:
        raise ValueError("DocTree requires at least one PublicElementV1 baseline")
    if len(elements) > effective_limits.max_elements:
        raise ValueError("DocTree PublicElement count exceeds the configured cap")
    if sum(len(element["text"]) for element in elements) > (effective_limits.max_total_text_chars):
        raise ValueError("DocTree PublicElement text exceeds the configured cap")
    if any("embeddings" in element for element in elements):
        raise ValueError("DocTree truth input must not contain embedding payloads")
    element_ids = [element["element_id"] for element in elements]
    if len(element_ids) != len(set(element_ids)):
        raise ValueError("DocTree PublicElement ids must be unique")
    candidate_count = (
        len(text_candidates)
        + len(table_layout_candidates)
        + len(qwen_vl_candidates)
        + len(gliner2_candidate_artifacts)
        + sum(len(artifact.chunks) for artifact in layout_chunk_artifacts)
    )
    if candidate_count > effective_limits.max_candidates:
        raise ValueError("DocTree candidate count exceeds the configured cap")
    if sum(len(artifact.chunks) for artifact in layout_chunk_artifacts) > (
        effective_limits.max_chunks
    ):
        raise ValueError("DocTree chunk count exceeds the configured cap")

    document_id = compute_doc_tree_document_id_v1(
        source_ref=source_ref,
        source_sha256=source_sha256,
    )
    evidence_refs: list[DocTreeEvidenceRefV1] = []
    conflicts: list[DocTreeConflictV1] = []
    nodes, reading_order, element_to_node = _build_baseline_nodes(
        document_id=document_id,
        source_ref=source_ref,
        public_elements=elements,
        public_elements_artifact_ref=public_elements_artifact_ref,
        evidence_refs=evidence_refs,
    )
    node_by_id = {node["node_id"]: node for node in nodes}
    root_node_id = nodes[0]["node_id"]
    page_text_to_nodes = _index_nodes_by_page_and_text(nodes)

    _reconcile_text_candidates(
        source_ref=source_ref,
        candidates=text_candidates,
        root_node_id=root_node_id,
        node_by_id=node_by_id,
        page_text_to_nodes=page_text_to_nodes,
        evidence_refs=evidence_refs,
        conflicts=conflicts,
    )
    layout_index = _reconcile_table_layout_candidates(
        source_ref=source_ref,
        candidates=table_layout_candidates,
        root_node_id=root_node_id,
        node_by_id=node_by_id,
        element_to_node=element_to_node,
        page_text_to_nodes=page_text_to_nodes,
        reading_order=reading_order,
        evidence_refs=evidence_refs,
        conflicts=conflicts,
        max_table_cells=effective_limits.max_table_cells,
    )
    _reconcile_qwen_candidates(
        source_ref=source_ref,
        candidates=qwen_vl_candidates,
        root_node_id=root_node_id,
        node_by_id=node_by_id,
        element_to_node=element_to_node,
        region_to_node=layout_index.region_to_node,
        evidence_refs=evidence_refs,
        conflicts=conflicts,
    )
    _reconcile_gliner_candidates(
        source_ref=source_ref,
        artifacts=gliner2_candidate_artifacts,
        root_node_id=root_node_id,
        node_by_id=node_by_id,
        element_to_node=element_to_node,
        evidence_refs=evidence_refs,
        conflicts=conflicts,
    )
    _reconcile_chunks(
        artifacts=layout_chunk_artifacts,
        root_node_id=root_node_id,
        node_by_id=node_by_id,
        element_to_node=element_to_node,
        layout_index=layout_index,
        source_ref=source_ref,
        evidence_refs=evidence_refs,
        conflicts=conflicts,
    )

    edges = _build_edges(nodes=nodes, reading_order=reading_order)
    quality_state: DocTreeQualityStateV1 = "passed_with_warnings" if conflicts else "not_measured"
    tree: DocTreeV1 = {
        "schema_version": 1,
        "document_id": document_id,
        "visibility": "internal",
        "source_ref": source_ref,
        "source_sha256": source_sha256,
        "root_node_id": root_node_id,
        "nodes": nodes,
        "edges": edges,
        "reading_order": reading_order,
        "evidence_refs": evidence_refs,
        "conflicts": conflicts,
        "quality_summary": {
            "schema_version": 1,
            "structural_validation": "passed",
            "quality_state": quality_state,
            "node_count": len(nodes),
            "edge_count": len(edges),
            "evidence_ref_count": len(evidence_refs),
            "conflict_count": len(conflicts),
            "unresolved_conflict_count": sum(
                conflict["resolution"] == "unresolved" for conflict in conflicts
            ),
            "low_confidence_node_count": sum(
                node["confidence"] is not None and node["confidence"] < 0.5 for node in nodes
            ),
        },
        "nonclaims": [
            "parser_quality_not_claimed",
            "candidate_quality_not_proven",
            "derived_export_not_written",
            "public_output_not_written",
            "production_readiness_not_claimed",
        ],
    }
    validated = validate_doc_tree_v1(tree)
    report: dict[str, object] = {
        "schema_version": 1,
        "document_id": document_id,
        "source_ref": source_ref,
        "baseline_element_count": len(elements),
        "candidate_input_count": candidate_count,
        "evidence_ref_count": len(evidence_refs),
        "conflict_count": len(conflicts),
        "unresolved_conflict_count": validated["quality_summary"]["unresolved_conflict_count"],
        "quality_state": quality_state,
        "baseline_order_preserved": True,
        "embedding_influence": "forbidden",
        "derived_export_written": False,
        "public_output_written": False,
    }
    return DocTreeBuildResultV1(tree=validated, reconciliation_report=report)


def _build_baseline_nodes(
    *,
    document_id: str,
    source_ref: str,
    public_elements: Sequence[PublicElementV1],
    public_elements_artifact_ref: str,
    evidence_refs: list[DocTreeEvidenceRefV1],
) -> tuple[list[DocTreeNodeV1], list[str], dict[str, str]]:
    root_id = compute_doc_tree_node_id_v1(
        document_id=document_id,
        node_type="document",
        order=0,
        source_element_refs=[],
        text_sha256=None,
    )
    section_id = compute_doc_tree_node_id_v1(
        document_id=document_id,
        node_type="section",
        order=0,
        source_element_refs=[],
        text_sha256=None,
    )
    nodes = [
        _new_node(node_id=root_id, node_type="document", parent_node_id=None, order=0),
        _new_node(
            node_id=section_id,
            node_type="section",
            parent_node_id=root_id,
            order=0,
        ),
    ]
    reading_order: list[str] = []
    element_to_node: dict[str, str] = {}
    for order, element in enumerate(public_elements):
        element_id = element["element_id"]
        text = element["text"]
        text_sha256 = _sha256_text(text)
        evidence = _new_evidence(
            evidence_kind="public_element",
            source_ref=source_ref,
            artifact_ref=public_elements_artifact_ref,
            candidate_id=element_id,
            candidate_sha256=_sha256_json(element),
            target_ref=element_id,
            page_ref=_page_ref_for_element(element),
            decision="selected",
            reason_code="baseline_public_element",
            confidence=None,
        )
        evidence_refs.append(evidence)
        node_type = _node_type_for_public_element(element["type"])
        node_id = compute_doc_tree_node_id_v1(
            document_id=document_id,
            node_type=node_type,
            order=order,
            source_element_refs=[element_id],
            text_sha256=text_sha256,
        )
        page_ref = _page_ref_for_element(element)
        node = _new_node(
            node_id=node_id,
            node_type=node_type,
            parent_node_id=section_id,
            order=order,
            text=text,
            source_element_refs=[element_id],
            source_page_refs=[page_ref] if page_ref is not None else [],
            evidence_ref_ids=[evidence["evidence_ref_id"]],
        )
        nodes.append(node)
        reading_order.append(node_id)
        element_to_node[element_id] = node_id
    return nodes, reading_order, element_to_node


def _reconcile_text_candidates(
    *,
    source_ref: str,
    candidates: Sequence[DocTreeTextCandidateV1],
    root_node_id: str,
    node_by_id: Mapping[str, DocTreeNodeV1],
    page_text_to_nodes: Mapping[tuple[str, str], list[str]],
    evidence_refs: list[DocTreeEvidenceRefV1],
    conflicts: list[DocTreeConflictV1],
) -> None:
    seen_ids: set[str] = set()
    for candidate in sorted(candidates, key=lambda item: item.candidate_id):
        _validate_text_candidate(candidate, source_ref=source_ref)
        if candidate.candidate_id in seen_ids:
            raise ValueError("DocTree text candidate ids must be unique")
        seen_ids.add(candidate.candidate_id)
        matches = page_text_to_nodes.get((candidate.page_ref, _sha256_text(candidate.text)), [])
        target_node_id = matches[0] if len(matches) == 1 else root_node_id
        decision: DocTreeEvidenceDecisionV1 = "supporting" if len(matches) == 1 else "unresolved"
        reason_code = (
            "exact_page_text_match" if len(matches) == 1 else "candidate_anchor_not_unique"
        )
        evidence = _new_evidence(
            evidence_kind=(
                "ocr_text_candidate"
                if candidate.candidate_kind == "paddleocr_block"
                else "parser_text_candidate"
            ),
            source_ref=source_ref,
            artifact_ref=candidate.artifact_ref,
            candidate_id=candidate.candidate_id,
            candidate_sha256=_sha256_json(_text_candidate_payload(candidate)),
            target_ref=target_node_id,
            page_ref=candidate.page_ref,
            decision=decision,
            reason_code=reason_code,
            confidence=candidate.confidence,
        )
        evidence_refs.append(evidence)
        if len(matches) == 1:
            node = node_by_id[target_node_id]
            node["evidence_ref_ids"].append(evidence["evidence_ref_id"])
            node["resolution_status"] = "reconciled"
        else:
            conflicts.append(
                _new_conflict(
                    conflict_kind="text_candidate_anchor_conflict",
                    target_node_id=None,
                    candidate_evidence_ref_ids=[evidence["evidence_ref_id"]],
                    selected_evidence_ref_id=None,
                    resolution="unresolved",
                    reason_code="baseline_preserved_no_unique_anchor",
                )
            )


def _reconcile_table_layout_candidates(
    *,
    source_ref: str,
    candidates: Sequence[Mapping[str, object]],
    root_node_id: str,
    node_by_id: Mapping[str, DocTreeNodeV1],
    element_to_node: Mapping[str, str],
    page_text_to_nodes: Mapping[tuple[str, str], list[str]],
    reading_order: Sequence[str],
    evidence_refs: list[DocTreeEvidenceRefV1],
    conflicts: list[DocTreeConflictV1],
    max_table_cells: int,
) -> _LayoutReconciliationIndex:
    validated = [validate_table_layout_candidate_v1(item) for item in candidates]
    validated.sort(key=lambda item: _str(item, "candidate_id"))
    region_to_node: dict[str, str] = {}
    region_to_candidate_id: dict[str, str] = {}
    region_to_element_refs: dict[str, tuple[str, ...]] = {}
    region_to_page_ref: dict[str, str] = {}
    region_to_text: dict[str, str] = {}
    candidate_sha256_by_id: dict[str, str] = {}
    candidate_artifact_ref_by_id: dict[str, str] = {}
    candidate_payload_by_id: dict[str, Mapping[str, object]] = {}
    table_cell_count = 0
    for candidate in validated:
        _require_source_ref(candidate, source_ref=source_ref)
        candidate_id = _str(candidate, "candidate_id")
        artifact_ref = _str(candidate, "artifact_ref")
        candidate_sha256 = _sha256_json(candidate)
        if candidate_id in candidate_sha256_by_id:
            raise ValueError("DocTree table/layout candidate ids must be unique")
        candidate_sha256_by_id[candidate_id] = candidate_sha256
        candidate_artifact_ref_by_id[candidate_id] = artifact_ref
        candidate_payload_by_id[candidate_id] = candidate
        per_candidate_regions: dict[str, str] = {}
        for region in _mapping_list(candidate, "layout_regions"):
            region_id = _str(region, "region_id")
            page_ref = _str(region, "page_ref")
            text = _str_allow_empty(region, "text")
            matched_node_ids = _match_candidate_node_ids(
                element_refs=_str_list(region, "element_refs"),
                page_ref=page_ref,
                text=text,
                element_to_node=element_to_node,
                page_text_to_nodes=page_text_to_nodes,
            )
            matched_node_ids = [
                node_id
                for node_id in matched_node_ids
                if page_ref in node_by_id[node_id]["source_page_refs"]
            ]
            target_node_id = matched_node_ids[0] if len(matched_node_ids) == 1 else root_node_id
            decision: DocTreeEvidenceDecisionV1 = (
                "supporting" if len(matched_node_ids) == 1 else "unresolved"
            )
            evidence = _new_evidence(
                evidence_kind="table_layout_region",
                source_ref=source_ref,
                artifact_ref=artifact_ref,
                candidate_id=region_id,
                candidate_sha256=candidate_sha256,
                target_ref=target_node_id,
                page_ref=page_ref,
                decision=decision,
                reason_code=(
                    "exact_region_anchor"
                    if len(matched_node_ids) == 1
                    else "region_anchor_not_unique"
                ),
                confidence=None,
            )
            evidence_refs.append(evidence)
            if len(matched_node_ids) == 1:
                if region_id in region_to_candidate_id:
                    raise ValueError("DocTree layout region ids must be globally unique")
                node = node_by_id[target_node_id]
                node["source_region_refs"].append(region_id)
                node["evidence_ref_ids"].append(evidence["evidence_ref_id"])
                node["resolution_status"] = "reconciled"
                region_to_node[region_id] = target_node_id
                region_to_candidate_id[region_id] = candidate_id
                region_to_element_refs[region_id] = tuple(_str_list(region, "element_refs"))
                region_to_page_ref[region_id] = page_ref
                region_to_text[region_id] = text
                per_candidate_regions[region_id] = target_node_id
            else:
                conflicts.append(
                    _new_conflict(
                        conflict_kind="layout_region_anchor_conflict",
                        target_node_id=None,
                        candidate_evidence_ref_ids=[evidence["evidence_ref_id"]],
                        selected_evidence_ref_id=None,
                        resolution="unresolved",
                        reason_code="baseline_preserved_no_unique_region_anchor",
                    )
                )
        _record_reading_order_conflicts(
            candidate=candidate,
            baseline_order=reading_order,
            per_candidate_regions=per_candidate_regions,
            evidence_refs=evidence_refs,
            conflicts=conflicts,
        )
        for table in _mapping_list(candidate, "table_candidates"):
            cells = _mapping_list(table, "cells")
            table_cell_count += len(cells)
            if table_cell_count > max_table_cells:
                raise ValueError("DocTree table cells exceed the configured cap")
            table_id = _str(table, "table_id")
            region_id = _str(table, "source_region_ref")
            target_node_id = region_to_node.get(region_id, root_node_id)
            target_node = node_by_id[target_node_id]
            can_attach = (
                target_node["node_type"] == "table"
                and bool(cells)
                and not target_node["table_cells"]
                and not _table_candidate_has_text_risk(table)
            )
            evidence = _new_evidence(
                evidence_kind="table_layout_table",
                source_ref=source_ref,
                artifact_ref=artifact_ref,
                candidate_id=table_id,
                candidate_sha256=candidate_sha256,
                target_ref=target_node_id,
                page_ref=_str(table, "page_ref"),
                decision="supporting" if can_attach else "rejected",
                reason_code=(
                    "structured_cells_attached_unverified"
                    if can_attach
                    else "unsafe_or_unavailable_table_structure"
                ),
                confidence=None,
            )
            evidence_refs.append(evidence)
            if can_attach:
                region_to_node[table_id] = target_node_id
                target_node["evidence_ref_ids"].append(evidence["evidence_ref_id"])
                target_node["table_cells"] = [
                    _table_cell(cell, evidence_ref_id=evidence["evidence_ref_id"]) for cell in cells
                ]
                target_node["resolution_status"] = "reconciled"
            else:
                conflicts.append(
                    _new_conflict(
                        conflict_kind="table_structure_not_selected",
                        target_node_id=(target_node_id if target_node_id != root_node_id else None),
                        candidate_evidence_ref_ids=[evidence["evidence_ref_id"]],
                        selected_evidence_ref_id=None,
                        resolution="candidate_rejected",
                        reason_code="baseline_preserved_invalid_table_target",
                    )
                )
        if not candidate_id:
            raise AssertionError("validated table candidate id cannot be empty")
    return _LayoutReconciliationIndex(
        region_to_node=region_to_node,
        region_to_candidate_id=region_to_candidate_id,
        region_to_element_refs=region_to_element_refs,
        region_to_page_ref=region_to_page_ref,
        region_to_text=region_to_text,
        candidate_sha256_by_id=candidate_sha256_by_id,
        candidate_artifact_ref_by_id=candidate_artifact_ref_by_id,
        candidate_payload_by_id=candidate_payload_by_id,
    )


def _reconcile_qwen_candidates(
    *,
    source_ref: str,
    candidates: Sequence[Mapping[str, object]],
    root_node_id: str,
    node_by_id: Mapping[str, DocTreeNodeV1],
    element_to_node: Mapping[str, str],
    region_to_node: Mapping[str, str],
    evidence_refs: list[DocTreeEvidenceRefV1],
    conflicts: list[DocTreeConflictV1],
) -> None:
    validated = [validate_qwen_vl_candidate_v1(item) for item in candidates]
    validated.sort(key=lambda item: _str(item, "candidate_id"))
    for candidate in validated:
        _require_source_ref(candidate, source_ref=source_ref)
        candidate_id = _str(candidate, "candidate_id")
        target_ref = _str(candidate, "target_ref")
        candidate_kind = _str(candidate, "candidate_kind")
        target_node_id = region_to_node.get(
            target_ref,
            element_to_node.get(target_ref, root_node_id),
        )
        target_node = node_by_id[target_node_id]
        risk_flags = _mapping(candidate, "risk_flags")
        risky = (
            risk_flags.get("prompt_injection_markers_present") is True
            or risk_flags.get("fact_like_markers_present") is True
            or candidate_kind == "visual_repair"
        )
        compatible = (
            candidate_kind == "image_description" and target_node["node_type"] == "image"
        ) or (candidate_kind == "table_description" and target_node["node_type"] == "table")
        page_ref = _str(candidate, "page_ref")
        accepted = not risky and compatible and page_ref in target_node["source_page_refs"]
        evidence = _new_evidence(
            evidence_kind="vlm_enrichment_candidate",
            source_ref=source_ref,
            artifact_ref=_str(candidate, "artifact_ref"),
            candidate_id=candidate_id,
            candidate_sha256=_sha256_json(candidate),
            target_ref=target_node_id,
            page_ref=page_ref,
            decision="enrichment" if accepted else "rejected",
            reason_code=(
                "unverified_description_attached"
                if accepted
                else "unsafe_or_incompatible_vlm_candidate"
            ),
            confidence=None,
        )
        evidence_refs.append(evidence)
        if accepted:
            description = _str(candidate, "description")
            enrichment_id = (
                "doctree-enrichment-"
                + _sha256_json(
                    [candidate_kind, _sha256_text(description), evidence["evidence_ref_id"]]
                )[:32]
            )
            enrichment: DocTreeEnrichmentV1 = {
                "schema_version": 1,
                "enrichment_id": enrichment_id,
                "enrichment_kind": cast(
                    "Literal['image_description', 'table_description']", candidate_kind
                ),
                "text": description,
                "text_sha256": _sha256_text(description),
                "evidence_ref_id": evidence["evidence_ref_id"],
                "factuality_status": "unverified",
            }
            target_node["enrichments"].append(enrichment)
            target_node["evidence_ref_ids"].append(evidence["evidence_ref_id"])
            target_node["resolution_status"] = "enriched"
        else:
            conflicts.append(
                _new_conflict(
                    conflict_kind="vlm_candidate_rejected",
                    target_node_id=(target_node_id if target_node_id != root_node_id else None),
                    candidate_evidence_ref_ids=[evidence["evidence_ref_id"]],
                    selected_evidence_ref_id=None,
                    resolution="candidate_rejected",
                    reason_code="baseline_preserved_vlm_not_truth",
                )
            )


def _reconcile_gliner_candidates(
    *,
    source_ref: str,
    artifacts: Sequence[DocTreeGliner2CandidateArtifactV1],
    root_node_id: str,
    node_by_id: Mapping[str, DocTreeNodeV1],
    element_to_node: Mapping[str, str],
    evidence_refs: list[DocTreeEvidenceRefV1],
    conflicts: list[DocTreeConflictV1],
) -> None:
    validated: list[tuple[str, Mapping[str, object]]] = []
    artifact_refs: set[str] = set()
    candidate_ids: set[str] = set()
    for artifact in artifacts:
        artifact_ref = artifact.artifact_ref.strip()
        if not artifact_ref:
            raise ValueError("DocTree GLiNER2 candidate artifact ref must not be empty")
        if artifact_ref in artifact_refs:
            raise ValueError("DocTree GLiNER2 artifact refs must be unique")
        candidate = validate_gliner2_ner_candidate_v1(artifact.candidate)
        candidate_id = _str(candidate, "candidate_id")
        if candidate_id in candidate_ids:
            raise ValueError("DocTree GLiNER2 candidate ids must be unique")
        artifact_refs.add(artifact_ref)
        candidate_ids.add(candidate_id)
        validated.append((artifact_ref, candidate))
    validated.sort(key=lambda item: (_str(item[1], "candidate_id"), item[0]))
    for artifact_ref, candidate in validated:
        _require_source_ref(candidate, source_ref=source_ref)
        element_ref = _str(candidate, "source_element_ref")
        target_node_id = element_to_node.get(element_ref, root_node_id)
        target_node = node_by_id[target_node_id]
        source_hash_matches = target_node["text_sha256"] == _str(candidate, "source_text_sha256")
        candidate_sha256 = _sha256_json(candidate)
        candidate_evidence_ids: list[str] = []
        for entity in _mapping_list(candidate, "entities"):
            entity_id = _str(entity, "entity_id")
            accepted = target_node_id != root_node_id and source_hash_matches
            evidence = _new_evidence(
                evidence_kind="entity_candidate",
                source_ref=source_ref,
                artifact_ref=artifact_ref,
                candidate_id=entity_id,
                candidate_sha256=candidate_sha256,
                target_ref=target_node_id,
                page_ref=(
                    target_node["source_page_refs"][0] if target_node["source_page_refs"] else None
                ),
                decision="enrichment" if accepted else "rejected",
                reason_code=(
                    "entity_span_attached_unverified"
                    if accepted
                    else "entity_source_binding_mismatch"
                ),
                confidence=_number(entity, "confidence"),
            )
            evidence_refs.append(evidence)
            candidate_evidence_ids.append(evidence["evidence_ref_id"])
            if accepted:
                mention: DocTreeEntityMentionV1 = {
                    "schema_version": 1,
                    "entity_id": "doctree-entity-"
                    + _sha256_json(
                        [
                            _str(entity, "entity_type"),
                            _str(entity, "text_sha256"),
                            _int(entity, "start"),
                            _int(entity, "end"),
                            evidence["evidence_ref_id"],
                        ]
                    )[:32],
                    "entity_type": _str(entity, "entity_type"),
                    "text": _str(entity, "text"),
                    "text_sha256": _str(entity, "text_sha256"),
                    "start": _int(entity, "start"),
                    "end": _int(entity, "end"),
                    "confidence": _number(entity, "confidence"),
                    "evidence_ref_id": evidence["evidence_ref_id"],
                    "semantic_status": "candidate_unverified",
                }
                target_node["entities"].append(mention)
                target_node["evidence_ref_ids"].append(evidence["evidence_ref_id"])
                target_node["resolution_status"] = "enriched"
        risk_flags = _mapping(candidate, "risk_flags")
        if risk_flags.get("overlap_present") is True and candidate_evidence_ids:
            conflicts.append(
                _new_conflict(
                    conflict_kind="overlapping_entity_candidates",
                    target_node_id=(target_node_id if target_node_id != root_node_id else None),
                    candidate_evidence_ref_ids=candidate_evidence_ids,
                    selected_evidence_ref_id=None,
                    resolution="retained_and_flagged",
                    reason_code="entity_overlap_retained_unverified",
                )
            )


def _reconcile_chunks(
    *,
    artifacts: Sequence[DocTreeLayoutChunkArtifactV1],
    root_node_id: str,
    node_by_id: Mapping[str, DocTreeNodeV1],
    element_to_node: Mapping[str, str],
    layout_index: _LayoutReconciliationIndex,
    source_ref: str,
    evidence_refs: list[DocTreeEvidenceRefV1],
    conflicts: list[DocTreeConflictV1],
) -> None:
    artifact_refs: set[str] = set()
    source_candidate_ids: set[str] = set()
    for artifact in artifacts:
        artifact_ref = artifact.artifact_ref.strip()
        source_candidate_id = artifact.source_candidate_id.strip()
        if not artifact_ref or not source_candidate_id:
            raise ValueError("DocTree G08 artifact bindings must not be empty")
        if artifact_ref in artifact_refs:
            raise ValueError("DocTree G08 artifact refs must be unique")
        if source_candidate_id in source_candidate_ids:
            raise ValueError("DocTree G08 source candidate ids must be unique")
        candidate = layout_index.candidate_payload_by_id.get(source_candidate_id)
        if candidate is None:
            raise ValueError("DocTree G08 artifact does not reference a supplied G04 candidate")
        config = validate_layout_aware_chunking_config_v1(artifact.chunking_config)
        chunking_limits = layout_aware_chunker_limits_from_snapshot_v1(artifact.chunking_limits)
        validated = [validate_chunk_v1(chunk) for chunk in artifact.chunks]
        expected = build_layout_aware_chunks_v1(
            candidate_payload=candidate,
            config=config,
            limits=chunking_limits,
        )
        if validated != expected:
            raise ValueError("DocTree G08 artifact is not the exact output for its G04 candidate")
        artifact_refs.add(artifact_ref)
        source_candidate_ids.add(source_candidate_id)
        _reconcile_validated_chunks(
            chunks=validated,
            chunks_artifact_ref=artifact_ref,
            root_node_id=root_node_id,
            node_by_id=node_by_id,
            element_to_node=element_to_node,
            layout_index=layout_index,
            source_ref=source_ref,
            evidence_refs=evidence_refs,
            conflicts=conflicts,
        )


def _reconcile_validated_chunks(
    *,
    chunks: Sequence[ChunkV1],
    chunks_artifact_ref: str,
    root_node_id: str,
    node_by_id: Mapping[str, DocTreeNodeV1],
    element_to_node: Mapping[str, str],
    layout_index: _LayoutReconciliationIndex,
    source_ref: str,
    evidence_refs: list[DocTreeEvidenceRefV1],
    conflicts: list[DocTreeConflictV1],
) -> None:
    validated: list[ChunkV1] = [validate_chunk_v1(chunk) for chunk in chunks]
    validated.sort(key=lambda chunk: (chunk["chunk_index"], chunk["chunk_id"]))
    for chunk in validated:
        chunk_source = chunk["source"]
        region_refs = chunk_source.get("source_node_ids", [])
        element_refs = chunk_source["source_element_ids"]
        source_artifact_id = chunk_source["source_artifact_id"]
        source_metadata = chunk_source.get("metadata", {})
        region_ref = region_refs[0] if len(region_refs) == 1 else None
        candidate_id = (
            layout_index.region_to_candidate_id.get(region_ref) if region_ref is not None else None
        )
        target_node_id = (
            layout_index.region_to_node.get(region_ref, root_node_id)
            if region_ref is not None
            else root_node_id
        )
        expected_element_refs = (
            list(layout_index.region_to_element_refs.get(region_ref, ()))
            if region_ref is not None
            else []
        )
        expected_page_ref = (
            layout_index.region_to_page_ref.get(region_ref) if region_ref is not None else None
        )
        expected_artifact_ref = (
            layout_index.candidate_artifact_ref_by_id.get(candidate_id)
            if candidate_id is not None
            else None
        )
        region_text = (
            layout_index.region_to_text.get(region_ref) if region_ref is not None else None
        )
        char_start = chunk["char_start"]
        char_end = chunk["char_end"]
        config_sha256 = chunk.get("metadata", {}).get("config_sha256")
        expected_chunk_id = None
        if (
            region_text is not None
            and char_start is not None
            and char_end is not None
            and 0 <= char_start <= char_end <= len(region_text)
            and _is_sha256(config_sha256)
        ):
            expected_chunk_id = build_chunk_id_v1(
                strategy="layout_aware",
                chunk_index=chunk["chunk_index"],
                text_sha256=chunk["text_sha256"],
                source_artifact_kind="table_layout_candidate",
                source_artifact_id=candidate_id,
                source_element_ids=element_refs,
                source_node_ids=[region_ref] if region_ref is not None else [],
                source_page_refs=[expected_page_ref] if expected_page_ref is not None else [],
                config_sha256=cast("str", config_sha256),
            )
        accepted = (
            chunk["strategy"] == "layout_aware"
            and region_ref is not None
            and candidate_id is not None
            and target_node_id != root_node_id
            and chunk_source["source_artifact_kind"] == "table_layout_candidate"
            and source_artifact_id == candidate_id
            and chunk_source["source_sha256"]
            == layout_index.candidate_sha256_by_id.get(candidate_id)
            and element_refs == expected_element_refs
            and all(element_ref in element_to_node for element_ref in element_refs)
            and chunk_source.get("source_page_refs") == [expected_page_ref]
            and source_metadata.get("source_ref") == source_ref
            and source_metadata.get("artifact_ref") == expected_artifact_ref
            and source_metadata.get("truth_status") == "candidate_not_truth"
            and region_text is not None
            and char_start is not None
            and char_end is not None
            and chunk["text"] == region_text[char_start:char_end]
            and chunk["chunk_id"] == expected_chunk_id
        )
        if not accepted:
            target_node_id = root_node_id
        evidence = _new_evidence(
            evidence_kind="layout_chunk",
            source_ref=source_ref,
            artifact_ref=chunks_artifact_ref if accepted else None,
            candidate_id=chunk["chunk_id"],
            candidate_sha256=_sha256_json(chunk),
            target_ref=target_node_id,
            page_ref=(
                chunk["source"].get("source_page_refs", [None])[0]
                if chunk["source"].get("source_page_refs")
                else None
            ),
            decision="supporting" if accepted else "rejected",
            reason_code=(
                "chunk_provenance_bound" if accepted else "chunk_refs_or_provenance_invalid"
            ),
            confidence=None,
        )
        evidence_refs.append(evidence)
        if accepted:
            node = node_by_id[target_node_id]
            node["chunk_refs"].append(chunk["chunk_id"])
            node["evidence_ref_ids"].append(evidence["evidence_ref_id"])
        else:
            conflicts.append(
                _new_conflict(
                    conflict_kind="dangling_chunk_source_refs",
                    target_node_id=None,
                    candidate_evidence_ref_ids=[evidence["evidence_ref_id"]],
                    selected_evidence_ref_id=None,
                    resolution="candidate_rejected",
                    reason_code="chunk_does_not_influence_tree_truth",
                )
            )


def _record_reading_order_conflicts(
    *,
    candidate: Mapping[str, object],
    baseline_order: Sequence[str],
    per_candidate_regions: Mapping[str, str],
    evidence_refs: Sequence[DocTreeEvidenceRefV1],
    conflicts: list[DocTreeConflictV1],
) -> None:
    evidence_by_candidate = {
        evidence["candidate_id"]: evidence["evidence_ref_id"]
        for evidence in evidence_refs
        if evidence["candidate_id"] is not None
    }
    baseline_rank = {node_id: rank for rank, node_id in enumerate(baseline_order)}
    for order in _mapping_list(candidate, "reading_order_candidates"):
        region_refs = _str_list(order, "region_refs")
        matched_nodes = [
            per_candidate_regions[region_ref]
            for region_ref in region_refs
            if region_ref in per_candidate_regions
        ]
        expected_nodes = sorted(matched_nodes, key=baseline_rank.__getitem__)
        if matched_nodes == expected_nodes:
            continue
        refs = [
            evidence_by_candidate[region_ref]
            for region_ref in region_refs
            if region_ref in evidence_by_candidate
        ]
        if refs:
            conflicts.append(
                _new_conflict(
                    conflict_kind="reading_order_disagreement",
                    target_node_id=None,
                    candidate_evidence_ref_ids=refs,
                    selected_evidence_ref_id=None,
                    resolution="baseline_preserved",
                    reason_code="public_element_order_remains_authoritative",
                )
            )


def _build_edges(
    *,
    nodes: Sequence[DocTreeNodeV1],
    reading_order: Sequence[str],
) -> list[DocTreeEdgeV1]:
    edges: list[DocTreeEdgeV1] = []
    for node in nodes:
        parent = node["parent_node_id"]
        if parent is not None:
            edges.append(_new_edge("contains", parent, node["node_id"]))
    for left, right in zip(reading_order, reading_order[1:], strict=False):
        edges.append(_new_edge("follows", left, right))
    return edges


def _new_node(
    *,
    node_id: str,
    node_type: DocTreeNodeTypeV1,
    parent_node_id: str | None,
    order: int,
    text: str | None = None,
    source_element_refs: list[str] | None = None,
    source_page_refs: list[str] | None = None,
    evidence_ref_ids: list[str] | None = None,
) -> DocTreeNodeV1:
    return {
        "schema_version": 1,
        "node_id": node_id,
        "node_type": node_type,
        "parent_node_id": parent_node_id,
        "order": order,
        "text": text,
        "text_sha256": _sha256_text(text) if text is not None else None,
        "source_element_refs": source_element_refs or [],
        "source_page_refs": source_page_refs or [],
        "source_region_refs": [],
        "evidence_ref_ids": evidence_ref_ids or [],
        "chunk_refs": [],
        "table_cells": [],
        "enrichments": [],
        "entities": [],
        "confidence": None,
        "resolution_status": "baseline",
    }


def _new_edge(
    edge_type: Literal["contains", "follows"],
    from_node_id: str,
    to_node_id: str,
) -> DocTreeEdgeV1:
    return {
        "schema_version": 1,
        "edge_id": compute_doc_tree_edge_id_v1(
            edge_type=edge_type,
            from_node_id=from_node_id,
            to_node_id=to_node_id,
            evidence_ref_ids=[],
        ),
        "edge_type": edge_type,
        "from_node_id": from_node_id,
        "to_node_id": to_node_id,
        "evidence_ref_ids": [],
    }


def _new_evidence(
    *,
    evidence_kind: DocTreeEvidenceKindV1,
    source_ref: str,
    artifact_ref: str | None,
    candidate_id: str | None,
    candidate_sha256: str,
    target_ref: str,
    page_ref: str | None,
    decision: DocTreeEvidenceDecisionV1,
    reason_code: str,
    confidence: float | None,
) -> DocTreeEvidenceRefV1:
    return {
        "schema_version": 1,
        "evidence_ref_id": compute_doc_tree_evidence_ref_id_v1(
            evidence_kind=evidence_kind,
            artifact_ref=artifact_ref,
            candidate_id=candidate_id,
            candidate_sha256=candidate_sha256,
            target_ref=target_ref,
            page_ref=page_ref,
        ),
        "evidence_kind": evidence_kind,
        "source_ref": source_ref,
        "artifact_ref": artifact_ref,
        "candidate_id": candidate_id,
        "candidate_sha256": candidate_sha256,
        "target_ref": target_ref,
        "page_ref": page_ref,
        "decision": decision,
        "reason_code": reason_code,
        "confidence": confidence,
    }


def _new_conflict(
    *,
    conflict_kind: str,
    target_node_id: str | None,
    candidate_evidence_ref_ids: list[str],
    selected_evidence_ref_id: str | None,
    resolution: Literal[
        "baseline_preserved",
        "candidate_selected",
        "candidate_rejected",
        "unresolved",
        "retained_and_flagged",
    ],
    reason_code: str,
) -> DocTreeConflictV1:
    return {
        "schema_version": 1,
        "conflict_id": compute_doc_tree_conflict_id_v1(
            conflict_kind=conflict_kind,
            target_node_id=target_node_id,
            candidate_evidence_ref_ids=candidate_evidence_ref_ids,
        ),
        "conflict_kind": conflict_kind,
        "target_node_id": target_node_id,
        "candidate_evidence_ref_ids": candidate_evidence_ref_ids,
        "selected_evidence_ref_id": selected_evidence_ref_id,
        "resolution": resolution,
        "reason_code": reason_code,
    }


def _table_cell(payload: Mapping[str, object], *, evidence_ref_id: str) -> DocTreeTableCellV1:
    row_index = _int(payload, "row_index")
    column_index = _int(payload, "column_index")
    row_span = _int(payload, "row_span")
    column_span = _int(payload, "column_span")
    text = _str_allow_empty(payload, "text")
    text_sha256 = _sha256_text(text)
    digest = _sha256_json(
        [row_index, column_index, row_span, column_span, text_sha256, evidence_ref_id]
    )
    return {
        "schema_version": 1,
        "cell_id": f"doctree-cell-{digest[:32]}",
        "row_index": row_index,
        "column_index": column_index,
        "row_span": row_span,
        "column_span": column_span,
        "text": text,
        "text_sha256": text_sha256,
        "evidence_ref_id": evidence_ref_id,
        "structure_status": "candidate_unverified",
    }


def _table_candidate_has_text_risk(payload: Mapping[str, object]) -> bool:
    table_risk = _mapping(payload, "risk_flags")
    if any(value is True for value in table_risk.values()):
        return True
    return any(
        any(value is True for value in _mapping(cell, "risk_flags").values())
        for cell in _mapping_list(payload, "cells")
    )


def _index_nodes_by_page_and_text(
    nodes: Sequence[DocTreeNodeV1],
) -> dict[tuple[str, str], list[str]]:
    result: dict[tuple[str, str], list[str]] = defaultdict(list)
    for node in nodes:
        text_sha256 = node["text_sha256"]
        for page_ref in node["source_page_refs"]:
            if text_sha256 is not None:
                result[(page_ref, text_sha256)].append(node["node_id"])
    return dict(result)


def _match_candidate_node_ids(
    *,
    element_refs: Sequence[str],
    page_ref: str,
    text: str,
    element_to_node: Mapping[str, str],
    page_text_to_nodes: Mapping[tuple[str, str], list[str]],
) -> list[str]:
    explicit = sorted(
        {
            element_to_node[element_ref]
            for element_ref in element_refs
            if element_ref in element_to_node
        }
    )
    if explicit:
        return explicit
    return page_text_to_nodes.get((page_ref, _sha256_text(text)), [])


def _page_ref_for_element(element: PublicElementV1) -> str | None:
    page_number = element["metadata"].get("page_number")
    if page_number is None:
        return None
    return f"page:{page_number - 1}"


def _node_type_for_public_element(value: str) -> DocTreeNodeTypeV1:
    node_type = {
        "NarrativeText": "paragraph",
        "Title": "title",
        "ListItem": "list_item",
        "Table": "table",
        "Image": "image",
        "PageBreak": "page_break",
        "UncategorizedText": "uncategorized",
    }[value]
    return cast("DocTreeNodeTypeV1", node_type)


def _validate_text_candidate(candidate: DocTreeTextCandidateV1, *, source_ref: str) -> None:
    if candidate.source_ref != source_ref:
        raise ValueError("DocTree text candidate source_ref does not match")
    if not candidate.candidate_id or not candidate.artifact_ref or not candidate.page_ref:
        raise ValueError("DocTree text candidate refs must be non-empty")
    if candidate.confidence is not None and not 0 <= candidate.confidence <= 1:
        raise ValueError("DocTree text candidate confidence is invalid")
    if not candidate.exact_content_status:
        raise ValueError("DocTree text candidate exact content status is required")


def _text_candidate_payload(candidate: DocTreeTextCandidateV1) -> dict[str, object]:
    return {
        "candidate_id": candidate.candidate_id,
        "candidate_kind": candidate.candidate_kind,
        "source_ref": candidate.source_ref,
        "artifact_ref": candidate.artifact_ref,
        "page_ref": candidate.page_ref,
        "text": candidate.text,
        "confidence": candidate.confidence,
        "exact_content_status": candidate.exact_content_status,
    }


def _validate_limits(limits: DocTreeReconciliationLimitsV1) -> None:
    if any(
        value <= 0
        for value in (
            limits.max_elements,
            limits.max_total_text_chars,
            limits.max_candidates,
            limits.max_table_cells,
            limits.max_chunks,
        )
    ):
        raise ValueError("DocTree reconciliation limits must be positive")


def _require_source_ref(payload: Mapping[str, object], *, source_ref: str) -> None:
    if payload.get("source_ref") != source_ref:
        raise ValueError("DocTree candidate source_ref does not match")


def _mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"DocTree candidate field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"DocTree candidate field '{key}' must be a list")
    result: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError(f"DocTree candidate field '{key}' must contain objects")
        result.append(cast("Mapping[str, object]", item))
    return result


def _str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise TypeError(f"DocTree candidate field '{key}' must be a non-empty string")
    return value


def _str_allow_empty(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"DocTree candidate field '{key}' must be a string")
    return value


def _str_list(payload: Mapping[str, object], key: str) -> list[str]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"DocTree candidate field '{key}' must be a string list")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise TypeError(f"DocTree candidate field '{key}' must be a string list")
        result.append(item)
    return result


def _int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if type(value) is not int:
        raise TypeError(f"DocTree candidate field '{key}' must be an integer")
    return value


def _number(payload: Mapping[str, object], key: str) -> float:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"DocTree candidate field '{key}' must be numeric")
    return float(value)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_json(value: object) -> str:
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return _sha256_text(encoded)


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


__all__ = [
    "DocTreeBuildResultV1",
    "DocTreeGliner2CandidateArtifactV1",
    "DocTreeLayoutChunkArtifactV1",
    "DocTreeReconciliationLimitsV1",
    "DocTreeTextCandidateKindV1",
    "DocTreeTextCandidateV1",
    "build_doctree_text_candidate_from_mineru_v1",
    "build_doctree_text_candidate_from_paddleocr_v1",
    "reconcile_doc_tree_v1",
]
