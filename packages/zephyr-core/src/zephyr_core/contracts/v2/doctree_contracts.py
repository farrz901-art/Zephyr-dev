from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Literal, TypedDict, TypeVar, cast

DOC_TREE_SCHEMA_VERSION: Literal[1] = 1

DocTreeNodeTypeV1 = Literal[
    "document",
    "section",
    "title",
    "paragraph",
    "list_item",
    "table",
    "image",
    "page_break",
    "uncategorized",
]
DocTreeEdgeTypeV1 = Literal["contains", "follows", "derived_from", "annotates"]
DocTreeEvidenceKindV1 = Literal[
    "source_artifact",
    "public_element",
    "ocr_text_candidate",
    "parser_text_candidate",
    "table_layout_region",
    "table_layout_table",
    "vlm_enrichment_candidate",
    "entity_candidate",
    "layout_chunk",
]
DocTreeEvidenceDecisionV1 = Literal[
    "selected",
    "supporting",
    "enrichment",
    "rejected",
    "unresolved",
]
DocTreeResolutionStatusV1 = Literal["baseline", "reconciled", "enriched", "unresolved"]
DocTreeConflictResolutionV1 = Literal[
    "baseline_preserved",
    "candidate_selected",
    "candidate_rejected",
    "unresolved",
    "retained_and_flagged",
]
DocTreeQualityStateV1 = Literal["not_measured", "passed_with_warnings", "failed"]

_NODE_TYPES = {
    "document",
    "section",
    "title",
    "paragraph",
    "list_item",
    "table",
    "image",
    "page_break",
    "uncategorized",
}
_EDGE_TYPES = {"contains", "follows", "derived_from", "annotates"}
_EVIDENCE_KINDS = {
    "source_artifact",
    "public_element",
    "ocr_text_candidate",
    "parser_text_candidate",
    "table_layout_region",
    "table_layout_table",
    "vlm_enrichment_candidate",
    "entity_candidate",
    "layout_chunk",
}
_EVIDENCE_DECISIONS = {"selected", "supporting", "enrichment", "rejected", "unresolved"}
_RESOLUTION_STATUSES = {"baseline", "reconciled", "enriched", "unresolved"}
_CONFLICT_RESOLUTIONS = {
    "baseline_preserved",
    "candidate_selected",
    "candidate_rejected",
    "unresolved",
    "retained_and_flagged",
}
_QUALITY_STATES = {"not_measured", "passed_with_warnings", "failed"}
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,191}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_EXPECTED_NONCLAIMS = [
    "parser_quality_not_claimed",
    "candidate_quality_not_proven",
    "derived_export_not_written",
    "public_output_not_written",
    "production_readiness_not_claimed",
]


class DocTreeEvidenceRefV1(TypedDict):
    schema_version: Literal[1]
    evidence_ref_id: str
    evidence_kind: DocTreeEvidenceKindV1
    source_ref: str
    artifact_ref: str | None
    candidate_id: str | None
    candidate_sha256: str
    target_ref: str
    page_ref: str | None
    decision: DocTreeEvidenceDecisionV1
    reason_code: str
    confidence: float | None


class DocTreeTableCellV1(TypedDict):
    schema_version: Literal[1]
    cell_id: str
    row_index: int
    column_index: int
    row_span: int
    column_span: int
    text: str
    text_sha256: str
    evidence_ref_id: str
    structure_status: Literal["candidate_unverified"]


class DocTreeEnrichmentV1(TypedDict):
    schema_version: Literal[1]
    enrichment_id: str
    enrichment_kind: Literal["image_description", "table_description"]
    text: str
    text_sha256: str
    evidence_ref_id: str
    factuality_status: Literal["unverified"]


class DocTreeEntityMentionV1(TypedDict):
    schema_version: Literal[1]
    entity_id: str
    entity_type: str
    text: str
    text_sha256: str
    start: int
    end: int
    confidence: float
    evidence_ref_id: str
    semantic_status: Literal["candidate_unverified"]


class DocTreeNodeV1(TypedDict):
    schema_version: Literal[1]
    node_id: str
    node_type: DocTreeNodeTypeV1
    parent_node_id: str | None
    order: int
    text: str | None
    text_sha256: str | None
    source_element_refs: list[str]
    source_page_refs: list[str]
    source_region_refs: list[str]
    evidence_ref_ids: list[str]
    chunk_refs: list[str]
    table_cells: list[DocTreeTableCellV1]
    enrichments: list[DocTreeEnrichmentV1]
    entities: list[DocTreeEntityMentionV1]
    confidence: float | None
    resolution_status: DocTreeResolutionStatusV1


class DocTreeEdgeV1(TypedDict):
    schema_version: Literal[1]
    edge_id: str
    edge_type: DocTreeEdgeTypeV1
    from_node_id: str
    to_node_id: str
    evidence_ref_ids: list[str]


class DocTreeConflictV1(TypedDict):
    schema_version: Literal[1]
    conflict_id: str
    conflict_kind: str
    target_node_id: str | None
    candidate_evidence_ref_ids: list[str]
    selected_evidence_ref_id: str | None
    resolution: DocTreeConflictResolutionV1
    reason_code: str


class DocTreeQualitySummaryV1(TypedDict):
    schema_version: Literal[1]
    structural_validation: Literal["passed"]
    quality_state: DocTreeQualityStateV1
    node_count: int
    edge_count: int
    evidence_ref_count: int
    conflict_count: int
    unresolved_conflict_count: int
    low_confidence_node_count: int


class DocTreeV1(TypedDict):
    schema_version: Literal[1]
    document_id: str
    visibility: Literal["internal"]
    source_ref: str
    source_sha256: str
    root_node_id: str
    nodes: list[DocTreeNodeV1]
    edges: list[DocTreeEdgeV1]
    reading_order: list[str]
    evidence_refs: list[DocTreeEvidenceRefV1]
    conflicts: list[DocTreeConflictV1]
    quality_summary: DocTreeQualitySummaryV1
    nonclaims: list[str]


def canonical_doc_tree_json_v1(payload: Mapping[str, object]) -> str:
    validated = validate_doc_tree_v1(payload)
    return json.dumps(validated, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def compute_doc_tree_sha256_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_doc_tree_json_v1(payload))


def compute_doc_tree_document_id_v1(*, source_ref: str, source_sha256: str) -> str:
    _validate_safe_id(source_ref, field="source_ref")
    _validate_sha256(source_sha256, field="source_sha256")
    return f"doctree-doc-{_sha256_json([source_ref, source_sha256])[:32]}"


def compute_doc_tree_node_id_v1(
    *,
    document_id: str,
    node_type: DocTreeNodeTypeV1,
    order: int,
    source_element_refs: Sequence[str],
    text_sha256: str | None,
) -> str:
    _validate_safe_id(document_id, field="document_id")
    if node_type not in _NODE_TYPES:
        raise ValueError("DocTree node_type is unsupported")
    if order < 0:
        raise ValueError("DocTree node order must be non-negative")
    if text_sha256 is not None:
        _validate_sha256(text_sha256, field="text_sha256")
    material: list[object] = [
        document_id,
        node_type,
        order,
        list(source_element_refs),
        text_sha256,
    ]
    return f"doctree-node-{_sha256_json(material)[:32]}"


def compute_doc_tree_edge_id_v1(
    *,
    edge_type: DocTreeEdgeTypeV1,
    from_node_id: str,
    to_node_id: str,
    evidence_ref_ids: Sequence[str],
) -> str:
    if edge_type not in _EDGE_TYPES:
        raise ValueError("DocTree edge_type is unsupported")
    digest = _sha256_json([edge_type, from_node_id, to_node_id, list(evidence_ref_ids)])
    return f"doctree-edge-{digest[:32]}"


def compute_doc_tree_evidence_ref_id_v1(
    *,
    evidence_kind: DocTreeEvidenceKindV1,
    artifact_ref: str | None,
    candidate_id: str | None,
    candidate_sha256: str,
    target_ref: str,
    page_ref: str | None,
) -> str:
    if evidence_kind not in _EVIDENCE_KINDS:
        raise ValueError("DocTree evidence_kind is unsupported")
    _validate_sha256(candidate_sha256, field="candidate_sha256")
    digest = _sha256_json(
        [evidence_kind, artifact_ref, candidate_id, candidate_sha256, target_ref, page_ref]
    )
    return f"doctree-evidence-{digest[:32]}"


def compute_doc_tree_conflict_id_v1(
    *,
    conflict_kind: str,
    target_node_id: str | None,
    candidate_evidence_ref_ids: Sequence[str],
) -> str:
    digest = _sha256_json([conflict_kind, target_node_id, list(candidate_evidence_ref_ids)])
    return f"doctree-conflict-{digest[:32]}"


def validate_doc_tree_v1(payload: Mapping[str, object]) -> DocTreeV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "document_id",
            "visibility",
            "source_ref",
            "source_sha256",
            "root_node_id",
            "nodes",
            "edges",
            "reading_order",
            "evidence_refs",
            "conflicts",
            "quality_summary",
            "nonclaims",
        },
        field="DocTreeV1",
    )
    if payload.get("schema_version") != DOC_TREE_SCHEMA_VERSION:
        raise ValueError("DocTree schema_version must be 1")
    if payload.get("visibility") != "internal":
        raise ValueError("DocTree visibility must remain internal")
    document_id = _require_str(payload, "document_id")
    source_ref = _require_str(payload, "source_ref")
    source_sha256 = _require_str(payload, "source_sha256")
    root_node_id = _require_str(payload, "root_node_id")
    for field, value in (
        ("document_id", document_id),
        ("source_ref", source_ref),
        ("root_node_id", root_node_id),
    ):
        _validate_safe_id(value, field=field)
    _validate_sha256(source_sha256, field="source_sha256")
    if document_id != compute_doc_tree_document_id_v1(
        source_ref=source_ref,
        source_sha256=source_sha256,
    ):
        raise ValueError("DocTree document_id is not deterministic")

    evidence_refs = [
        _validate_evidence_ref(item, source_ref=source_ref)
        for item in _require_mapping_list(payload, "evidence_refs")
    ]
    evidence_by_id = _unique_by_id(evidence_refs, "evidence_ref_id", field="evidence refs")
    nodes = [
        _validate_node(item, document_id=document_id, evidence_by_id=evidence_by_id)
        for item in _require_mapping_list(payload, "nodes")
    ]
    node_by_id = _unique_by_id(nodes, "node_id", field="nodes")
    if root_node_id not in node_by_id:
        raise ValueError("DocTree root_node_id does not resolve")
    root = node_by_id[root_node_id]
    if root["node_type"] != "document" or root["parent_node_id"] is not None:
        raise ValueError("DocTree root node must be a parentless document node")
    _validate_node_graph(nodes=nodes, node_by_id=node_by_id, root_node_id=root_node_id)

    edges = [
        _validate_edge(item, node_by_id=node_by_id, evidence_by_id=evidence_by_id)
        for item in _require_mapping_list(payload, "edges")
    ]
    _unique_by_id(edges, "edge_id", field="edges")
    _validate_contains_edges(nodes=nodes, edges=edges)

    reading_order = _require_str_list(payload, "reading_order")
    if len(reading_order) != len(set(reading_order)):
        raise ValueError("DocTree reading_order contains duplicate node ids")
    for node_id in reading_order:
        node = node_by_id.get(node_id)
        if node is None:
            raise ValueError("DocTree reading_order references a missing node")
        if node["node_type"] in {"document", "section"}:
            raise ValueError("DocTree reading_order must contain content nodes only")
    _validate_reading_order(nodes=nodes, reading_order=reading_order)
    _validate_follows_edges(reading_order=reading_order, edges=edges)
    _validate_evidence_bindings(
        nodes=nodes,
        evidence_refs=evidence_refs,
        source_ref=source_ref,
    )

    conflicts = [
        _validate_conflict(item, node_by_id=node_by_id, evidence_by_id=evidence_by_id)
        for item in _require_mapping_list(payload, "conflicts")
    ]
    _unique_by_id(conflicts, "conflict_id", field="conflicts")
    quality_summary = _validate_quality_summary(
        _require_mapping(payload, "quality_summary"),
        nodes=nodes,
        edges=edges,
        evidence_refs=evidence_refs,
        conflicts=conflicts,
    )
    nonclaims = _require_str_list(payload, "nonclaims")
    if nonclaims != _EXPECTED_NONCLAIMS:
        raise ValueError("DocTree nonclaims are invalid")

    return {
        "schema_version": DOC_TREE_SCHEMA_VERSION,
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
        "quality_summary": quality_summary,
        "nonclaims": nonclaims,
    }


def _validate_evidence_ref(
    payload: Mapping[str, object], *, source_ref: str
) -> DocTreeEvidenceRefV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "evidence_ref_id",
            "evidence_kind",
            "source_ref",
            "artifact_ref",
            "candidate_id",
            "candidate_sha256",
            "target_ref",
            "page_ref",
            "decision",
            "reason_code",
            "confidence",
        },
        field="DocTreeEvidenceRefV1",
    )
    if payload.get("schema_version") != 1:
        raise ValueError("DocTree evidence schema_version must be 1")
    evidence_kind = payload.get("evidence_kind")
    decision = payload.get("decision")
    if evidence_kind not in _EVIDENCE_KINDS or decision not in _EVIDENCE_DECISIONS:
        raise ValueError("DocTree evidence kind or decision is invalid")
    evidence_ref_id = _require_str(payload, "evidence_ref_id")
    candidate_sha256 = _require_str(payload, "candidate_sha256")
    target_ref = _require_str(payload, "target_ref")
    candidate_id = _require_optional_str(payload, "candidate_id")
    artifact_ref = _require_optional_str(payload, "artifact_ref")
    page_ref = _require_optional_str(payload, "page_ref")
    reason_code = _require_str(payload, "reason_code")
    confidence = _require_optional_confidence(payload, "confidence")
    if payload.get("source_ref") != source_ref:
        raise ValueError("DocTree evidence source_ref does not match the tree")
    for required_field, required_value in (
        ("evidence_ref_id", evidence_ref_id),
        ("target_ref", target_ref),
        ("reason_code", reason_code),
    ):
        _validate_safe_id(required_value, field=required_field)
    for optional_field, optional_value in (
        ("artifact_ref", artifact_ref),
        ("candidate_id", candidate_id),
        ("page_ref", page_ref),
    ):
        if optional_value is not None:
            _validate_safe_id(optional_value, field=optional_field)
    _validate_sha256(candidate_sha256, field="candidate_sha256")
    expected_id = compute_doc_tree_evidence_ref_id_v1(
        evidence_kind=cast("DocTreeEvidenceKindV1", evidence_kind),
        artifact_ref=artifact_ref,
        candidate_id=candidate_id,
        candidate_sha256=candidate_sha256,
        target_ref=target_ref,
        page_ref=page_ref,
    )
    if evidence_ref_id != expected_id:
        raise ValueError("DocTree evidence_ref_id is not deterministic")
    return {
        "schema_version": 1,
        "evidence_ref_id": evidence_ref_id,
        "evidence_kind": cast("DocTreeEvidenceKindV1", evidence_kind),
        "source_ref": source_ref,
        "artifact_ref": artifact_ref,
        "candidate_id": candidate_id,
        "candidate_sha256": candidate_sha256,
        "target_ref": target_ref,
        "page_ref": page_ref,
        "decision": cast("DocTreeEvidenceDecisionV1", decision),
        "reason_code": reason_code,
        "confidence": confidence,
    }


def _validate_node(
    payload: Mapping[str, object],
    *,
    document_id: str,
    evidence_by_id: Mapping[str, DocTreeEvidenceRefV1],
) -> DocTreeNodeV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "node_id",
            "node_type",
            "parent_node_id",
            "order",
            "text",
            "text_sha256",
            "source_element_refs",
            "source_page_refs",
            "source_region_refs",
            "evidence_ref_ids",
            "chunk_refs",
            "table_cells",
            "enrichments",
            "entities",
            "confidence",
            "resolution_status",
        },
        field="DocTreeNodeV1",
    )
    if payload.get("schema_version") != 1:
        raise ValueError("DocTree node schema_version must be 1")
    node_type = payload.get("node_type")
    resolution_status = payload.get("resolution_status")
    if node_type not in _NODE_TYPES or resolution_status not in _RESOLUTION_STATUSES:
        raise ValueError("DocTree node type or resolution status is invalid")
    node_id = _require_str(payload, "node_id")
    parent_node_id = _require_optional_str(payload, "parent_node_id")
    order = _require_nonnegative_int(payload, "order")
    text = _require_optional_str(payload, "text")
    text_sha256 = _require_optional_str(payload, "text_sha256")
    if (text is None) != (text_sha256 is None):
        raise ValueError("DocTree node text and text_sha256 must be present together")
    if text is not None and text_sha256 != _sha256_text(text):
        raise ValueError("DocTree node text_sha256 does not match text")
    source_element_refs = _require_unique_str_list(payload, "source_element_refs")
    source_page_refs = _require_unique_str_list(payload, "source_page_refs")
    source_region_refs = _require_unique_str_list(payload, "source_region_refs")
    evidence_ref_ids = _require_unique_str_list(payload, "evidence_ref_ids")
    chunk_refs = _require_unique_str_list(payload, "chunk_refs")
    for evidence_ref_id in evidence_ref_ids:
        if evidence_ref_id not in evidence_by_id:
            raise ValueError("DocTree node references missing evidence")
    expected_node_id = compute_doc_tree_node_id_v1(
        document_id=document_id,
        node_type=cast("DocTreeNodeTypeV1", node_type),
        order=order,
        source_element_refs=source_element_refs,
        text_sha256=text_sha256,
    )
    if node_id != expected_node_id:
        raise ValueError("DocTree node_id is not deterministic")
    table_cells = [
        _validate_table_cell(
            item,
            evidence_by_id=evidence_by_id,
            node_id=node_id,
        )
        for item in _require_mapping_list(payload, "table_cells")
    ]
    enrichments = [
        _validate_enrichment(
            item,
            evidence_by_id=evidence_by_id,
            node_id=node_id,
        )
        for item in _require_mapping_list(payload, "enrichments")
    ]
    entities = [
        _validate_entity(
            item,
            evidence_by_id=evidence_by_id,
            node_id=node_id,
        )
        for item in _require_mapping_list(payload, "entities")
    ]
    if node_type != "table" and table_cells:
        raise ValueError("Only table nodes may contain table_cells")
    if node_type not in {"table", "image"} and enrichments:
        raise ValueError("Only table or image nodes may contain enrichments")
    confidence = _require_optional_confidence(payload, "confidence")
    if confidence is not None:
        raise ValueError("DocTree node confidence must remain unset without proven quality")
    return {
        "schema_version": 1,
        "node_id": node_id,
        "node_type": cast("DocTreeNodeTypeV1", node_type),
        "parent_node_id": parent_node_id,
        "order": order,
        "text": text,
        "text_sha256": text_sha256,
        "source_element_refs": source_element_refs,
        "source_page_refs": source_page_refs,
        "source_region_refs": source_region_refs,
        "evidence_ref_ids": evidence_ref_ids,
        "chunk_refs": chunk_refs,
        "table_cells": table_cells,
        "enrichments": enrichments,
        "entities": entities,
        "confidence": confidence,
        "resolution_status": cast("DocTreeResolutionStatusV1", resolution_status),
    }


def _validate_table_cell(
    payload: Mapping[str, object],
    *,
    evidence_by_id: Mapping[str, DocTreeEvidenceRefV1],
    node_id: str,
) -> DocTreeTableCellV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "cell_id",
            "row_index",
            "column_index",
            "row_span",
            "column_span",
            "text",
            "text_sha256",
            "evidence_ref_id",
            "structure_status",
        },
        field="DocTreeTableCellV1",
    )
    if payload.get("schema_version") != 1:
        raise ValueError("DocTree table cell schema_version must be 1")
    if payload.get("structure_status") != "candidate_unverified":
        raise ValueError("DocTree table cell structure status is invalid")
    cell_id = _require_str(payload, "cell_id")
    text = _require_str_allow_empty(payload, "text")
    text_sha256 = _require_str(payload, "text_sha256")
    evidence_ref_id = _require_str(payload, "evidence_ref_id")
    evidence = evidence_by_id.get(evidence_ref_id)
    if evidence is None or text_sha256 != _sha256_text(text):
        raise ValueError("DocTree table cell evidence or text hash is invalid")
    if (
        evidence["evidence_kind"] != "table_layout_table"
        or evidence["decision"] != "supporting"
        or evidence["target_ref"] != node_id
    ):
        raise ValueError("DocTree table cell evidence binding is invalid")
    row_index = _require_nonnegative_int(payload, "row_index")
    column_index = _require_nonnegative_int(payload, "column_index")
    row_span = _require_positive_int(payload, "row_span")
    column_span = _require_positive_int(payload, "column_span")
    digest = _sha256_json(
        [
            row_index,
            column_index,
            row_span,
            column_span,
            text_sha256,
            evidence_ref_id,
        ]
    )
    expected_id = f"doctree-cell-{digest[:32]}"
    if cell_id != expected_id:
        raise ValueError("DocTree table cell id is not deterministic")
    return {
        "schema_version": 1,
        "cell_id": cell_id,
        "row_index": row_index,
        "column_index": column_index,
        "row_span": row_span,
        "column_span": column_span,
        "text": text,
        "text_sha256": text_sha256,
        "evidence_ref_id": evidence_ref_id,
        "structure_status": "candidate_unverified",
    }


def _validate_enrichment(
    payload: Mapping[str, object],
    *,
    evidence_by_id: Mapping[str, DocTreeEvidenceRefV1],
    node_id: str,
) -> DocTreeEnrichmentV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "enrichment_id",
            "enrichment_kind",
            "text",
            "text_sha256",
            "evidence_ref_id",
            "factuality_status",
        },
        field="DocTreeEnrichmentV1",
    )
    kind = payload.get("enrichment_kind")
    if payload.get("schema_version") != 1 or kind not in {
        "image_description",
        "table_description",
    }:
        raise ValueError("DocTree enrichment kind is invalid")
    if payload.get("factuality_status") != "unverified":
        raise ValueError("DocTree enrichment factuality must remain unverified")
    text = _require_str(payload, "text")
    text_sha256 = _require_str(payload, "text_sha256")
    evidence_ref_id = _require_str(payload, "evidence_ref_id")
    evidence = evidence_by_id.get(evidence_ref_id)
    if evidence is None or text_sha256 != _sha256_text(text):
        raise ValueError("DocTree enrichment evidence or hash is invalid")
    if (
        evidence["evidence_kind"] != "vlm_enrichment_candidate"
        or evidence["decision"] != "enrichment"
        or evidence["target_ref"] != node_id
    ):
        raise ValueError("DocTree enrichment evidence binding is invalid")
    enrichment_id = _require_str(payload, "enrichment_id")
    expected_id = f"doctree-enrichment-{_sha256_json([kind, text_sha256, evidence_ref_id])[:32]}"
    if enrichment_id != expected_id:
        raise ValueError("DocTree enrichment id is not deterministic")
    return {
        "schema_version": 1,
        "enrichment_id": enrichment_id,
        "enrichment_kind": cast("Literal['image_description', 'table_description']", kind),
        "text": text,
        "text_sha256": text_sha256,
        "evidence_ref_id": evidence_ref_id,
        "factuality_status": "unverified",
    }


def _validate_entity(
    payload: Mapping[str, object],
    *,
    evidence_by_id: Mapping[str, DocTreeEvidenceRefV1],
    node_id: str,
) -> DocTreeEntityMentionV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "entity_id",
            "entity_type",
            "text",
            "text_sha256",
            "start",
            "end",
            "confidence",
            "evidence_ref_id",
            "semantic_status",
        },
        field="DocTreeEntityMentionV1",
    )
    if payload.get("schema_version") != 1 or payload.get("semantic_status") != (
        "candidate_unverified"
    ):
        raise ValueError("DocTree entity status is invalid")
    entity_type = _require_str(payload, "entity_type")
    text = _require_str(payload, "text")
    text_sha256 = _require_str(payload, "text_sha256")
    start = _require_nonnegative_int(payload, "start")
    end = _require_positive_int(payload, "end")
    confidence = _require_confidence(payload, "confidence")
    evidence_ref_id = _require_str(payload, "evidence_ref_id")
    evidence = evidence_by_id.get(evidence_ref_id)
    if end <= start or evidence is None or text_sha256 != _sha256_text(text):
        raise ValueError("DocTree entity span, evidence, or hash is invalid")
    if (
        evidence["evidence_kind"] != "entity_candidate"
        or evidence["decision"] != "enrichment"
        or evidence["target_ref"] != node_id
    ):
        raise ValueError("DocTree entity evidence binding is invalid")
    entity_id = _require_str(payload, "entity_id")
    digest = _sha256_json([entity_type, text_sha256, start, end, evidence_ref_id])
    expected_id = f"doctree-entity-{digest[:32]}"
    if entity_id != expected_id:
        raise ValueError("DocTree entity id is not deterministic")
    return {
        "schema_version": 1,
        "entity_id": entity_id,
        "entity_type": entity_type,
        "text": text,
        "text_sha256": text_sha256,
        "start": start,
        "end": end,
        "confidence": confidence,
        "evidence_ref_id": evidence_ref_id,
        "semantic_status": "candidate_unverified",
    }


def _validate_edge(
    payload: Mapping[str, object],
    *,
    node_by_id: Mapping[str, DocTreeNodeV1],
    evidence_by_id: Mapping[str, DocTreeEvidenceRefV1],
) -> DocTreeEdgeV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "edge_id",
            "edge_type",
            "from_node_id",
            "to_node_id",
            "evidence_ref_ids",
        },
        field="DocTreeEdgeV1",
    )
    if payload.get("schema_version") != 1 or payload.get("edge_type") not in _EDGE_TYPES:
        raise ValueError("DocTree edge schema or type is invalid")
    edge_type = cast("DocTreeEdgeTypeV1", payload["edge_type"])
    from_node_id = _require_str(payload, "from_node_id")
    to_node_id = _require_str(payload, "to_node_id")
    if from_node_id not in node_by_id or to_node_id not in node_by_id:
        raise ValueError("DocTree edge references a missing node")
    evidence_ref_ids = _require_unique_str_list(payload, "evidence_ref_ids")
    if any(ref not in evidence_by_id for ref in evidence_ref_ids):
        raise ValueError("DocTree edge references missing evidence")
    edge_id = _require_str(payload, "edge_id")
    expected_id = compute_doc_tree_edge_id_v1(
        edge_type=edge_type,
        from_node_id=from_node_id,
        to_node_id=to_node_id,
        evidence_ref_ids=evidence_ref_ids,
    )
    if edge_id != expected_id:
        raise ValueError("DocTree edge_id is not deterministic")
    return {
        "schema_version": 1,
        "edge_id": edge_id,
        "edge_type": edge_type,
        "from_node_id": from_node_id,
        "to_node_id": to_node_id,
        "evidence_ref_ids": evidence_ref_ids,
    }


def _validate_conflict(
    payload: Mapping[str, object],
    *,
    node_by_id: Mapping[str, DocTreeNodeV1],
    evidence_by_id: Mapping[str, DocTreeEvidenceRefV1],
) -> DocTreeConflictV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "conflict_id",
            "conflict_kind",
            "target_node_id",
            "candidate_evidence_ref_ids",
            "selected_evidence_ref_id",
            "resolution",
            "reason_code",
        },
        field="DocTreeConflictV1",
    )
    if payload.get("schema_version") != 1 or payload.get("resolution") not in (
        _CONFLICT_RESOLUTIONS
    ):
        raise ValueError("DocTree conflict schema or resolution is invalid")
    conflict_kind = _require_str(payload, "conflict_kind")
    target_node_id = _require_optional_str(payload, "target_node_id")
    if target_node_id is not None and target_node_id not in node_by_id:
        raise ValueError("DocTree conflict target does not resolve")
    candidate_refs = _require_unique_str_list(payload, "candidate_evidence_ref_ids")
    if not candidate_refs or any(ref not in evidence_by_id for ref in candidate_refs):
        raise ValueError("DocTree conflict candidate evidence does not resolve")
    selected_ref = _require_optional_str(payload, "selected_evidence_ref_id")
    if selected_ref is not None and selected_ref not in candidate_refs:
        raise ValueError("DocTree selected conflict evidence must be a candidate evidence ref")
    reason_code = _require_str(payload, "reason_code")
    conflict_id = _require_str(payload, "conflict_id")
    expected_id = compute_doc_tree_conflict_id_v1(
        conflict_kind=conflict_kind,
        target_node_id=target_node_id,
        candidate_evidence_ref_ids=candidate_refs,
    )
    if conflict_id != expected_id:
        raise ValueError("DocTree conflict_id is not deterministic")
    return {
        "schema_version": 1,
        "conflict_id": conflict_id,
        "conflict_kind": conflict_kind,
        "target_node_id": target_node_id,
        "candidate_evidence_ref_ids": candidate_refs,
        "selected_evidence_ref_id": selected_ref,
        "resolution": cast("DocTreeConflictResolutionV1", payload["resolution"]),
        "reason_code": reason_code,
    }


def _validate_quality_summary(
    payload: Mapping[str, object],
    *,
    nodes: Sequence[DocTreeNodeV1],
    edges: Sequence[DocTreeEdgeV1],
    evidence_refs: Sequence[DocTreeEvidenceRefV1],
    conflicts: Sequence[DocTreeConflictV1],
) -> DocTreeQualitySummaryV1:
    _require_exact_fields(
        payload,
        {
            "schema_version",
            "structural_validation",
            "quality_state",
            "node_count",
            "edge_count",
            "evidence_ref_count",
            "conflict_count",
            "unresolved_conflict_count",
            "low_confidence_node_count",
        },
        field="DocTreeQualitySummaryV1",
    )
    quality_state = payload.get("quality_state")
    if (
        payload.get("schema_version") != 1
        or payload.get("structural_validation") != "passed"
        or quality_state not in _QUALITY_STATES
    ):
        raise ValueError("DocTree quality summary state is invalid")
    expected_counts = {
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
    }
    for field, expected in expected_counts.items():
        if payload.get(field) != expected or type(payload.get(field)) is not int:
            raise ValueError(f"DocTree quality summary {field} is invalid")
    return {
        "schema_version": 1,
        "structural_validation": "passed",
        "quality_state": cast("DocTreeQualityStateV1", quality_state),
        "node_count": expected_counts["node_count"],
        "edge_count": expected_counts["edge_count"],
        "evidence_ref_count": expected_counts["evidence_ref_count"],
        "conflict_count": expected_counts["conflict_count"],
        "unresolved_conflict_count": expected_counts["unresolved_conflict_count"],
        "low_confidence_node_count": expected_counts["low_confidence_node_count"],
    }


def _validate_node_graph(
    *,
    nodes: Sequence[DocTreeNodeV1],
    node_by_id: Mapping[str, DocTreeNodeV1],
    root_node_id: str,
) -> None:
    for node in nodes:
        parent = node["parent_node_id"]
        if node["node_id"] != root_node_id and parent is None:
            raise ValueError("Every non-root DocTree node must have a parent")
        if parent is not None and parent not in node_by_id:
            raise ValueError("DocTree node parent does not resolve")
    for node in nodes:
        seen: set[str] = set()
        current: DocTreeNodeV1 | None = node
        while current is not None:
            current_id = current["node_id"]
            if current_id in seen:
                raise ValueError("DocTree contains a parent cycle")
            seen.add(current_id)
            parent_id = current["parent_node_id"]
            current = node_by_id.get(parent_id) if parent_id is not None else None
        if root_node_id not in seen:
            raise ValueError("DocTree node is not reachable from root")


def _validate_contains_edges(
    *, nodes: Sequence[DocTreeNodeV1], edges: Sequence[DocTreeEdgeV1]
) -> None:
    expected: set[tuple[str, str]] = set()
    for node in nodes:
        parent_node_id = node["parent_node_id"]
        if parent_node_id is not None:
            expected.add((parent_node_id, node["node_id"]))
    actual = {
        (edge["from_node_id"], edge["to_node_id"])
        for edge in edges
        if edge["edge_type"] == "contains"
    }
    if actual != expected:
        raise ValueError("DocTree contains edges do not match node parents")


def _validate_reading_order(
    *,
    nodes: Sequence[DocTreeNodeV1],
    reading_order: Sequence[str],
) -> None:
    content_nodes = [node for node in nodes if node["node_type"] not in {"document", "section"}]
    content_orders = [node["order"] for node in content_nodes]
    if sorted(content_orders) != list(range(len(content_nodes))):
        raise ValueError("DocTree content node orders must be contiguous and unique")
    expected = [
        node["node_id"]
        for node in sorted(content_nodes, key=lambda node: (node["order"], node["node_id"]))
    ]
    if list(reading_order) != expected:
        raise ValueError("DocTree reading_order must contain every content node in node order")


def _validate_evidence_bindings(
    *,
    nodes: Sequence[DocTreeNodeV1],
    evidence_refs: Sequence[DocTreeEvidenceRefV1],
    source_ref: str,
) -> None:
    nodes_by_id = {node["node_id"]: node for node in nodes}
    evidence_by_id = {evidence["evidence_ref_id"]: evidence for evidence in evidence_refs}
    attached_nodes_by_evidence: dict[str, list[DocTreeNodeV1]] = {
        evidence["evidence_ref_id"]: [] for evidence in evidence_refs
    }
    for node in nodes:
        for evidence_ref_id in node["evidence_ref_ids"]:
            attached_nodes_by_evidence[evidence_ref_id].append(node)

    accepted_decision_by_kind: dict[str, str] = {
        "ocr_text_candidate": "supporting",
        "parser_text_candidate": "supporting",
        "table_layout_region": "supporting",
        "table_layout_table": "supporting",
        "vlm_enrichment_candidate": "enrichment",
        "entity_candidate": "enrichment",
        "layout_chunk": "supporting",
    }
    for evidence in evidence_refs:
        evidence_id = evidence["evidence_ref_id"]
        kind = evidence["evidence_kind"]
        decision = evidence["decision"]
        attached_nodes = attached_nodes_by_evidence[evidence_id]
        if kind == "source_artifact":
            if (
                evidence["target_ref"] != source_ref
                or decision not in {"selected", "supporting"}
                or attached_nodes
            ):
                raise ValueError("DocTree source artifact evidence binding is invalid")
            continue
        if kind == "public_element":
            if (
                decision != "selected"
                or evidence["candidate_id"] != evidence["target_ref"]
                or len(attached_nodes) != 1
                or evidence["target_ref"] not in attached_nodes[0]["source_element_refs"]
            ):
                raise ValueError("DocTree public element evidence binding is invalid")
            continue
        if decision in {"rejected", "unresolved"}:
            if attached_nodes:
                raise ValueError("Rejected DocTree evidence must not be attached to a node")
            continue
        expected_decision = accepted_decision_by_kind.get(kind)
        target_node = nodes_by_id.get(evidence["target_ref"])
        if (
            decision != expected_decision
            or target_node is None
            or attached_nodes != [target_node]
            or evidence["artifact_ref"] is None
        ):
            raise ValueError("DocTree candidate evidence binding is invalid")

    for node in nodes:
        attached = [evidence_by_id[evidence_ref_id] for evidence_ref_id in node["evidence_ref_ids"]]
        public_element_refs = {
            evidence["target_ref"]
            for evidence in attached
            if evidence["evidence_kind"] == "public_element"
        }
        if public_element_refs != set(node["source_element_refs"]):
            raise ValueError("DocTree source element refs do not match public element evidence")
        public_page_refs = [
            evidence["page_ref"]
            for evidence in attached
            if evidence["evidence_kind"] == "public_element" and evidence["page_ref"] is not None
        ]
        if public_page_refs != node["source_page_refs"]:
            raise ValueError("DocTree source page refs do not match public element evidence")
        if any(
            evidence["evidence_kind"] != "public_element"
            and evidence["page_ref"] is not None
            and evidence["page_ref"] not in node["source_page_refs"]
            for evidence in attached
        ):
            raise ValueError("DocTree candidate page ref does not match baseline page evidence")
        region_refs = {
            evidence["candidate_id"]
            for evidence in attached
            if evidence["evidence_kind"] == "table_layout_region"
            and evidence["candidate_id"] is not None
        }
        if region_refs != set(node["source_region_refs"]):
            raise ValueError("DocTree source region refs do not match layout evidence")
        chunk_refs = {
            evidence["candidate_id"]
            for evidence in attached
            if evidence["evidence_kind"] == "layout_chunk" and evidence["candidate_id"] is not None
        }
        if chunk_refs != set(node["chunk_refs"]):
            raise ValueError("DocTree chunk refs do not match layout chunk evidence")
        table_evidence_refs = {
            evidence["evidence_ref_id"]
            for evidence in attached
            if evidence["evidence_kind"] == "table_layout_table"
        }
        if table_evidence_refs != {cell["evidence_ref_id"] for cell in node["table_cells"]}:
            raise ValueError("DocTree table evidence does not match table cells")
        enrichment_evidence_refs = {
            evidence["evidence_ref_id"]
            for evidence in attached
            if evidence["evidence_kind"] == "vlm_enrichment_candidate"
        }
        if enrichment_evidence_refs != {
            enrichment["evidence_ref_id"] for enrichment in node["enrichments"]
        }:
            raise ValueError("DocTree VLM evidence does not match enrichments")
        entity_evidence_refs = {
            evidence["evidence_ref_id"]
            for evidence in attached
            if evidence["evidence_kind"] == "entity_candidate"
        }
        if entity_evidence_refs != {entity["evidence_ref_id"] for entity in node["entities"]}:
            raise ValueError("DocTree entity evidence does not match entities")
        if node["enrichments"] or node["entities"]:
            expected_resolution_status = "enriched"
        elif any(
            evidence["evidence_kind"]
            in {
                "ocr_text_candidate",
                "parser_text_candidate",
                "table_layout_region",
                "table_layout_table",
            }
            for evidence in attached
        ):
            expected_resolution_status = "reconciled"
        else:
            expected_resolution_status = "baseline"
        if node["resolution_status"] != expected_resolution_status:
            raise ValueError("DocTree node resolution_status is not evidence-derived")


def _validate_follows_edges(
    *, reading_order: Sequence[str], edges: Sequence[DocTreeEdgeV1]
) -> None:
    expected = set(zip(reading_order, reading_order[1:], strict=False))
    actual = {
        (edge["from_node_id"], edge["to_node_id"])
        for edge in edges
        if edge["edge_type"] == "follows"
    }
    if actual != expected:
        raise ValueError("DocTree follows edges do not match reading_order")


_MappingValueT = TypeVar("_MappingValueT", bound=Mapping[str, object])


def _unique_by_id(
    values: Sequence[_MappingValueT], key: str, *, field: str
) -> dict[str, _MappingValueT]:
    by_id: dict[str, _MappingValueT] = {}
    for value in values:
        item_id = value.get(key)
        if not isinstance(item_id, str) or item_id in by_id:
            raise ValueError(f"DocTree {field} ids must be unique strings")
        by_id[item_id] = value
    return by_id


def _require_exact_fields(payload: Mapping[str, object], expected: set[str], *, field: str) -> None:
    if frozenset(payload) != frozenset(expected):
        raise ValueError(f"{field} fields are invalid")


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise TypeError(f"DocTree field '{key}' must be a non-empty string")
    return value


def _require_str_allow_empty(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"DocTree field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"DocTree field '{key}' must be a string or null")
    return value


def _require_nonnegative_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if type(value) is not int or value < 0:
        raise TypeError(f"DocTree field '{key}' must be a non-negative integer")
    return value


def _require_positive_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if type(value) is not int or value <= 0:
        raise TypeError(f"DocTree field '{key}' must be a positive integer")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"DocTree field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"DocTree field '{key}' must be a list of objects")
    result: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError(f"DocTree field '{key}' must be a list of objects")
        result.append(cast("Mapping[str, object]", item))
    return result


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"DocTree field '{key}' must be a list of strings")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise TypeError(f"DocTree field '{key}' must be a list of strings")
        result.append(item)
    return result


def _require_unique_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    values = _require_str_list(payload, key)
    if any(not value for value in values) or len(values) != len(set(values)):
        raise ValueError(f"DocTree field '{key}' must contain unique non-empty strings")
    return values


def _require_confidence(payload: Mapping[str, object], key: str) -> float:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"DocTree field '{key}' must be numeric")
    normalized = float(value)
    if not 0 <= normalized <= 1:
        raise ValueError(f"DocTree field '{key}' must be between 0 and 1")
    return normalized


def _require_optional_confidence(payload: Mapping[str, object], key: str) -> float | None:
    if payload.get(key) is None:
        return None
    return _require_confidence(payload, key)


def _validate_safe_id(value: str, *, field: str) -> None:
    if not _SAFE_ID_RE.fullmatch(value):
        raise ValueError(f"DocTree {field} is not a safe identifier")


def _validate_sha256(value: str, *, field: str) -> None:
    if not _SHA256_RE.fullmatch(value):
        raise ValueError(f"DocTree {field} must be lowercase sha256")


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_json(value: object) -> str:
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return _sha256_text(encoded)


__all__ = [
    "DOC_TREE_SCHEMA_VERSION",
    "DocTreeConflictResolutionV1",
    "DocTreeConflictV1",
    "DocTreeEdgeTypeV1",
    "DocTreeEdgeV1",
    "DocTreeEnrichmentV1",
    "DocTreeEntityMentionV1",
    "DocTreeEvidenceDecisionV1",
    "DocTreeEvidenceKindV1",
    "DocTreeEvidenceRefV1",
    "DocTreeNodeTypeV1",
    "DocTreeNodeV1",
    "DocTreeQualityStateV1",
    "DocTreeQualitySummaryV1",
    "DocTreeResolutionStatusV1",
    "DocTreeTableCellV1",
    "DocTreeV1",
    "canonical_doc_tree_json_v1",
    "compute_doc_tree_conflict_id_v1",
    "compute_doc_tree_document_id_v1",
    "compute_doc_tree_edge_id_v1",
    "compute_doc_tree_evidence_ref_id_v1",
    "compute_doc_tree_node_id_v1",
    "compute_doc_tree_sha256_v1",
    "validate_doc_tree_v1",
]
