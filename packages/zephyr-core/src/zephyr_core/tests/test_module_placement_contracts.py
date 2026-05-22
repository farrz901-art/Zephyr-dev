from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    ModulePlacementDiagnosticV1,
    ModulePlacementRuleV1,
    default_module_placement_rule_registry_v1,
    validate_module_placement_diagnostic_v1,
    validate_module_placement_rule_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _rule_payload() -> ModulePlacementRuleV1:
    return {
        "schema_version": 1,
        "module_id": "chunker",
        "module_family": "chunk",
        "allowed_after": ["partition", "enrich"],
        "allowed_before": ["embed", "extract", "stage", "destination_boundary"],
        "must_be_after_if_present": [],
        "must_be_before_if_present": ["embedder", "extract", "destination_boundary"],
        "forbidden_after": ["embed", "extract", "stage", "destination"],
        "forbidden_before": [],
        "requires_lane_kind": ["uns", "vector", "custom"],
        "must_be_lane_start": False,
        "must_be_lane_end": False,
        "placement_notes": "Chunker follows partition or enrichment only.",
    }


def _diagnostic_payload() -> ModulePlacementDiagnosticV1:
    return {
        "schema_version": 1,
        "ok": True,
        "module_sequence": ["source_file_loader", "uns_partitioner", "destination_boundary"],
        "lane_kind": "uns",
        "errors": [],
        "warnings": [],
        "message": "ok",
        "severity": "info",
    }


def test_module_placement_rule_round_trips() -> None:
    payload = _rule_payload()
    restored = validate_module_placement_rule_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_module_placement_diagnostic_round_trips() -> None:
    payload = _diagnostic_payload()
    restored = validate_module_placement_diagnostic_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_default_placement_registry_has_required_rules() -> None:
    registry = default_module_placement_rule_registry_v1()

    assert registry["source_file_loader"]["must_be_lane_start"] is True
    assert registry["destination_boundary"]["must_be_lane_end"] is True
    assert registry["uns_partitioner"]["module_family"] == "partition"
    assert registry["chunker"]["module_family"] == "chunk"
    assert registry["embedder"]["module_family"] == "embed"
    assert registry["extract"]["module_family"] == "extract"
    for module_id in (
        "ner",
        "generative_ocr",
        "image_description",
        "table_description",
        "table_to_html",
    ):
        assert registry[module_id]["module_family"] == "enrich"


def test_lane_kind_constraints_present() -> None:
    registry = default_module_placement_rule_registry_v1()

    assert registry["source_file_loader"]["requires_lane_kind"] == ["uns", "vector", "custom"]
    assert registry["it_record_reader"]["requires_lane_kind"] == ["it", "custom"]
    assert registry["vector_stager"]["requires_lane_kind"] == ["vector", "custom"]


def test_placement_rules_encode_required_ordering() -> None:
    registry = default_module_placement_rule_registry_v1()

    assert "source_file_loader" in registry["uns_partitioner"]["must_be_after_if_present"]
    assert "chunker" in registry["extract"]["must_be_after_if_present"]
    assert "destination_boundary" in registry["vector_stager"]["must_be_before_if_present"]
