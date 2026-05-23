from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    default_destination_input_contract_registry_v1,
    default_module_contract_registry_v1,
    diagnose_destination_contract_v1,
    required_modules_for_transition_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_required_modules_for_transition_matches_vector_path_expectations() -> None:
    modules = default_module_contract_registry_v1()
    assert required_modules_for_transition_v1(
        "partition_elements",
        "vector_payload",
        module_registry=modules,
    ) == ["chunker", "embedder", "vector_stager"]
    assert required_modules_for_transition_v1(
        "chunks",
        "vector_payload",
        module_registry=modules,
    ) == ["embedder", "vector_stager"]
    assert required_modules_for_transition_v1(
        "embedded_chunks",
        "vector_payload",
        module_registry=modules,
    ) == ["vector_stager"]


def test_partition_elements_to_weaviate_is_rejected_with_missing_modules() -> None:
    diagnostic = diagnose_destination_contract_v1(
        current_output="partition_elements",
        destination_id="weaviate",
    )

    assert diagnostic["ok"] is False
    assert diagnostic["severity"] == "error"
    assert diagnostic["missing_modules"] == ["chunker", "embedder", "vector_stager"]
    assert diagnostic["missing_artifact_kinds"] == ["vector_payload"]
    assert diagnostic["hidden_compensation_allowed"] is False
    assert "not accepted" in diagnostic["message"]


def test_chunks_to_weaviate_reports_embedder_and_vector_stager() -> None:
    diagnostic = diagnose_destination_contract_v1(
        current_output="chunks",
        destination_id="weaviate",
    )

    assert diagnostic["ok"] is False
    assert diagnostic["missing_modules"] == ["embedder", "vector_stager"]


def test_embedded_chunks_to_weaviate_requires_vector_stager() -> None:
    diagnostic = diagnose_destination_contract_v1(
        current_output="embedded_chunks",
        destination_id="weaviate",
    )

    assert diagnostic["ok"] is False
    assert diagnostic["missing_modules"] == ["vector_stager"]


def test_vector_payload_to_weaviate_is_accepted() -> None:
    diagnostic = diagnose_destination_contract_v1(
        current_output="vector_payload",
        destination_id="weaviate",
    )

    assert diagnostic["ok"] is True
    assert diagnostic["missing_modules"] == []


def test_package_event_to_kafka_and_package_document_to_opensearch_are_accepted() -> None:
    kafka_diagnostic = diagnose_destination_contract_v1(
        current_output="package_event",
        destination_id="kafka",
    )
    opensearch_diagnostic = diagnose_destination_contract_v1(
        current_output="package_document",
        destination_id="opensearch",
    )

    assert kafka_diagnostic["ok"] is True
    assert opensearch_diagnostic["ok"] is True


def test_unknown_destination_and_unknown_output_are_clear_errors() -> None:
    unknown_destination = diagnose_destination_contract_v1(
        current_output="package_event",
        destination_id="missing-destination",
    )
    unknown_output = diagnose_destination_contract_v1(
        current_output="not_a_real_output",
        destination_id="kafka",
    )

    assert unknown_destination["ok"] is False
    assert "Unknown destination contract" in unknown_destination["message"]
    assert unknown_output["ok"] is False
    assert "Unknown current output contract" in unknown_output["message"]


def test_partition_elements_to_webhook_and_structured_record_to_clickhouse_are_stable() -> None:
    webhook_diagnostic = diagnose_destination_contract_v1(
        current_output="partition_elements",
        destination_id="webhook",
    )
    clickhouse_diagnostic = diagnose_destination_contract_v1(
        current_output="structured_record",
        destination_id="clickhouse",
    )

    assert webhook_diagnostic["ok"] is False
    assert webhook_diagnostic["missing_modules"] == ["package_event_builder"]
    assert clickhouse_diagnostic["ok"] is True


def test_diagnostics_do_not_mutate_registries() -> None:
    destination_registry = default_destination_input_contract_registry_v1()
    module_registry = default_module_contract_registry_v1()
    before_dest = json.dumps(destination_registry, ensure_ascii=False, sort_keys=True)
    before_modules = json.dumps(module_registry, ensure_ascii=False, sort_keys=True)

    diagnose_destination_contract_v1(
        current_output="partition_elements",
        destination_id="weaviate",
        destination_registry=destination_registry,
        module_registry=module_registry,
    )

    assert json.dumps(destination_registry, ensure_ascii=False, sort_keys=True) == before_dest
    assert json.dumps(module_registry, ensure_ascii=False, sort_keys=True) == before_modules
