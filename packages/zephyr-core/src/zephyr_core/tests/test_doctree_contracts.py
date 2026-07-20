from __future__ import annotations

import copy
import hashlib
from collections.abc import Callable

import pytest

from zephyr_core.contracts.v2.doctree_contracts import (
    DocTreeEdgeTypeV1,
    DocTreeEdgeV1,
    DocTreeEvidenceRefV1,
    DocTreeNodeTypeV1,
    DocTreeNodeV1,
    DocTreeV1,
    compute_doc_tree_document_id_v1,
    compute_doc_tree_edge_id_v1,
    compute_doc_tree_evidence_ref_id_v1,
    compute_doc_tree_node_id_v1,
    compute_doc_tree_sha256_v1,
    validate_doc_tree_v1,
)

pytestmark = pytest.mark.contract


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _valid_tree() -> DocTreeV1:
    source_ref = "source-local-1"
    source_sha256 = _sha256_text("document bytes")
    document_id = compute_doc_tree_document_id_v1(
        source_ref=source_ref,
        source_sha256=source_sha256,
    )
    text = "Zephyr contract truth."
    text_sha256 = _sha256_text(text)
    evidence_id = compute_doc_tree_evidence_ref_id_v1(
        evidence_kind="public_element",
        artifact_ref="elements-jsonl",
        candidate_id="element-1",
        candidate_sha256=text_sha256,
        target_ref="element-1",
        page_ref="page-1",
    )
    evidence: DocTreeEvidenceRefV1 = {
        "schema_version": 1,
        "evidence_ref_id": evidence_id,
        "evidence_kind": "public_element",
        "source_ref": source_ref,
        "artifact_ref": "elements-jsonl",
        "candidate_id": "element-1",
        "candidate_sha256": text_sha256,
        "target_ref": "element-1",
        "page_ref": "page-1",
        "decision": "selected",
        "reason_code": "baseline_public_element",
        "confidence": None,
    }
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
    paragraph_id = compute_doc_tree_node_id_v1(
        document_id=document_id,
        node_type="paragraph",
        order=0,
        source_element_refs=["element-1"],
        text_sha256=text_sha256,
    )
    root = _node(node_id=root_id, node_type="document", parent=None, order=0)
    section = _node(
        node_id=section_id,
        node_type="section",
        parent=root_id,
        order=0,
    )
    paragraph = _node(
        node_id=paragraph_id,
        node_type="paragraph",
        parent=section_id,
        order=0,
        text=text,
        source_element_refs=["element-1"],
        source_page_refs=["page-1"],
        evidence_ref_ids=[evidence_id],
    )
    edges = [
        _edge("contains", root_id, section_id),
        _edge("contains", section_id, paragraph_id),
    ]
    return {
        "schema_version": 1,
        "document_id": document_id,
        "visibility": "internal",
        "source_ref": source_ref,
        "source_sha256": source_sha256,
        "root_node_id": root_id,
        "nodes": [root, section, paragraph],
        "edges": edges,
        "reading_order": [paragraph_id],
        "evidence_refs": [evidence],
        "conflicts": [],
        "quality_summary": {
            "schema_version": 1,
            "structural_validation": "passed",
            "quality_state": "not_measured",
            "node_count": 3,
            "edge_count": 2,
            "evidence_ref_count": 1,
            "conflict_count": 0,
            "unresolved_conflict_count": 0,
            "low_confidence_node_count": 0,
        },
        "nonclaims": [
            "parser_quality_not_claimed",
            "candidate_quality_not_proven",
            "derived_export_not_written",
            "public_output_not_written",
            "production_readiness_not_claimed",
        ],
    }


def _node(
    *,
    node_id: str,
    node_type: DocTreeNodeTypeV1,
    parent: str | None,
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
        "parent_node_id": parent,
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


def _edge(
    edge_type: DocTreeEdgeTypeV1,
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


def _tamper_parent(tree: DocTreeV1) -> None:
    tree["nodes"][2]["parent_node_id"] = "missing"


def _tamper_edges(tree: DocTreeV1) -> None:
    tree["edges"].clear()


def _tamper_reading_order(tree: DocTreeV1) -> None:
    tree["reading_order"].append("missing")


def _omit_content_from_reading_order(tree: DocTreeV1) -> None:
    tree["reading_order"].clear()


def _tamper_quality_count(tree: DocTreeV1) -> None:
    tree["quality_summary"]["node_count"] = 99


def _tamper_nonclaims(tree: DocTreeV1) -> None:
    tree["nonclaims"].clear()


_TAMPER_CASES: list[tuple[Callable[[DocTreeV1], None], str]] = [
    (_tamper_parent, "parent"),
    (_tamper_edges, "contains edges"),
    (_tamper_reading_order, "missing node"),
    (_omit_content_from_reading_order, "every content node"),
    (_tamper_quality_count, "node_count"),
    (_tamper_nonclaims, "nonclaims"),
]


def test_doctree_contract_is_deterministic_and_valid() -> None:
    tree = _valid_tree()

    assert validate_doc_tree_v1(tree) == tree
    assert compute_doc_tree_sha256_v1(tree) == compute_doc_tree_sha256_v1(_valid_tree())


def test_doctree_contract_rejects_evidence_decision_laundering() -> None:
    tree = copy.deepcopy(_valid_tree())
    tree["evidence_refs"][0]["decision"] = "supporting"

    with pytest.raises(ValueError, match="public element evidence binding"):
        validate_doc_tree_v1(tree)


def test_doctree_contract_rejects_page_provenance_tampering() -> None:
    tree = copy.deepcopy(_valid_tree())
    tree["nodes"][2]["source_page_refs"] = ["page-999"]

    with pytest.raises(ValueError, match="source page refs"):
        validate_doc_tree_v1(tree)


def test_doctree_contract_rejects_artifact_provenance_tampering() -> None:
    tree = copy.deepcopy(_valid_tree())
    tree["evidence_refs"][0]["artifact_ref"] = "other-elements-jsonl"

    with pytest.raises(ValueError, match="not deterministic"):
        validate_doc_tree_v1(tree)

    tree = copy.deepcopy(_valid_tree())
    tree["evidence_refs"][0]["page_ref"] = "page-999"
    tree["nodes"][2]["source_page_refs"] = ["page-999"]

    with pytest.raises(ValueError, match="not deterministic"):
        validate_doc_tree_v1(tree)


def test_doctree_contract_rejects_unproven_node_confidence_and_resolution() -> None:
    tree = copy.deepcopy(_valid_tree())
    tree["nodes"][2]["confidence"] = 0.99

    with pytest.raises(ValueError, match="confidence must remain unset"):
        validate_doc_tree_v1(tree)

    tree = copy.deepcopy(_valid_tree())
    tree["nodes"][2]["resolution_status"] = "enriched"

    with pytest.raises(ValueError, match="resolution_status is not evidence-derived"):
        validate_doc_tree_v1(tree)


@pytest.mark.parametrize(
    ("mutation", "message"),
    _TAMPER_CASES,
)
def test_doctree_contract_rejects_cross_field_tampering(
    mutation: Callable[[DocTreeV1], None],
    message: str,
) -> None:
    tree = copy.deepcopy(_valid_tree())
    mutation(tree)

    with pytest.raises(ValueError, match=message):
        validate_doc_tree_v1(tree)
