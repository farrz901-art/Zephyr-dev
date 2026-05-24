from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    ArtifactContractV1,
    DeliveryPayloadV1,
    PackageManifestV1,
    RunIndexV1,
    default_artifact_contract_registry_v1,
    default_destination_input_contract_registry_v1,
    default_destination_runtime_contract_registry_v1,
    default_module_contract_registry_v1,
    default_source_artifact_contract_registry_v1,
    validate_artifact_contract_v1,
    validate_destination_input_contract_v1,
    validate_destination_runtime_contract_v1,
    validate_module_io_contract_v1,
    validate_source_artifact_contract_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_artifact_contract_registry_contains_required_kinds_and_round_trips() -> None:
    registry = default_artifact_contract_registry_v1()

    required = {
        "file_artifact",
        "source_record",
        "downloaded_asset",
        "structured_record",
        "partition_elements",
        "chunks",
        "embedded_chunks",
        "vector_payload",
        "staged_payload",
        "package_event",
        "package_document",
        "package_object",
        "destination_write_result",
    }
    assert required.issubset(registry)
    assert len(registry) == len(set(registry))
    assert registry["partition_elements"]["currently_landed"] is True
    assert registry["partition_elements"]["is_first_class_runtime_contract"] is True
    assert registry["ocr_regions"]["currently_landed"] is False
    assert registry["chunks"]["currently_landed"] is False
    assert registry["embedded_chunks"]["currently_landed"] is False

    payload = json.loads(json.dumps(registry["package_document"], ensure_ascii=False))
    restored = validate_artifact_contract_v1(payload)
    assert restored["artifact_kind"] == "package_document"


def test_source_artifact_registry_keeps_future_vector_boundaries_distinct_from_raw_files() -> None:
    registry = default_source_artifact_contract_registry_v1()

    assert {
        "raw_file",
        "downloaded_asset",
        "structured_record",
        "existing_chunk",
        "existing_vector",
        "object_reference",
        "message_event",
        "database_row",
        "api_record",
    }.issubset(registry)
    assert registry["raw_file"]["produces_artifact_kind"] == "partition_elements"
    assert registry["existing_chunk"]["currently_landed"] is False
    assert registry["existing_vector"]["currently_landed"] is False
    assert registry["existing_vector"]["produces_artifact_kind"] != "partition_elements"
    raw_file_notes = registry["raw_file"].get("notes", {})
    assert raw_file_notes["workflow_model"] == "not_implied"

    payload = json.loads(json.dumps(registry["structured_record"], ensure_ascii=False))
    restored = validate_source_artifact_contract_v1(payload)
    assert restored["source_kind"] == "structured_record"


def test_module_contract_registry_marks_unlanded_runtime_modules_false() -> None:
    registry = default_module_contract_registry_v1()

    assert registry["uns_partitioner"]["produces"] == ["partition_elements"]
    assert registry["uns_partitioner"]["currently_implemented"] is True
    assert registry["chunker"]["currently_implemented"] is True
    assert registry["embedder"]["currently_implemented"] is True
    assert registry["vector_stager"]["currently_implemented"] is True
    assert registry["package_event_builder"]["currently_implemented"] is True
    assert all(contract["module_family"] != "destination" for contract in registry.values())

    payload = json.loads(json.dumps(registry["vector_stager"], ensure_ascii=False))
    restored = validate_module_io_contract_v1(payload)
    assert restored["module_id"] == "vector_stager"


def test_destination_contract_registry_reflects_hidden_compensation_ban() -> None:
    registry = default_destination_input_contract_registry_v1()

    assert registry["kafka"]["accepts"] == ["package_event", "evidence_event"]
    assert registry["webhook"]["preferred"] == ["package_event"]
    assert registry["opensearch"]["preferred"] == ["package_document", "text_documents"]
    assert registry["filesystem"]["accepts"] == [
        "package_object",
        "artifact_bundle",
        "package_event",
        "package_document",
    ]
    assert registry["weaviate"]["accepts"] == ["vector_payload"]
    assert registry["weaviate"].get("rejects") == [
        "partition_elements",
        "chunks",
        "embedded_chunks",
    ]
    assert registry["weaviate"]["hidden_compensation_allowed"] is False

    payload = json.loads(json.dumps(registry["weaviate"], ensure_ascii=False))
    restored = validate_destination_input_contract_v1(payload)
    assert restored["destination_id"] == "weaviate"


def test_destination_runtime_registry_tracks_local_and_remote_vector_readiness() -> None:
    registry = default_destination_runtime_contract_registry_v1()

    assert registry["local_vector"]["runtime_ready"] is True
    assert registry["local_vector"]["currently_implemented"] is True
    assert registry["local_vector"]["requires_network"] is False
    assert registry["weaviate"]["runtime_ready"] is False

    payload = json.loads(json.dumps(registry["local_vector"], ensure_ascii=False))
    restored = validate_destination_runtime_contract_v1(payload)
    assert restored["destination_id"] == "local_vector"


def test_m2_m3_contracts_remain_importable_under_m4_alignment_surface() -> None:
    manifest_contract: type[PackageManifestV1] = PackageManifestV1
    run_index_contract: type[RunIndexV1] = RunIndexV1
    delivery_payload_contract: type[DeliveryPayloadV1] = DeliveryPayloadV1
    artifact_contract: type[ArtifactContractV1] = ArtifactContractV1

    assert manifest_contract is PackageManifestV1
    assert run_index_contract is RunIndexV1
    assert delivery_payload_contract is DeliveryPayloadV1
    assert artifact_contract is ArtifactContractV1
