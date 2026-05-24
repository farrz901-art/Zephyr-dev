from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    DeliveryPayloadV1,
    PackageManifestV1,
    RunIndexV1,
    default_artifact_contract_registry_v1,
    default_destination_input_contract_registry_v1,
    default_module_contract_registry_v1,
    dry_run_plan_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_scenario_a_partition_to_kafka_runtime_ok() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "package_event_builder"],
        destination_id="kafka",
    )

    assert result["ok"] is True
    assert result["contract_path_reachable"] is True
    assert result["runtime_ready"] is True
    assert result["final_output"] == "package_event"
    assert result["destination_accepted"] is True


def test_scenario_b_partition_to_weaviate_without_auto_insert_is_rejected() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=False,
    )

    assert result["ok"] is False
    assert result["contract_path_reachable"] is False
    assert result["runtime_ready"] is False
    assert result["final_output"] == "partition_elements"
    assert result["destination_accepted"] is False
    assert result["missing_modules"] == ["chunker", "embedder", "vector_stager"]
    assert result["severity"] == "error"


def test_scenario_c_vector_auto_path_is_not_live_ready_for_remote_destination() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=True,
        allow_future_modules=True,
    )

    assert result["contract_path_reachable"] is True
    assert result.get("module_runtime_ready") is True
    assert result.get("destination_runtime_ready") is False
    assert result["runtime_ready"] is False
    assert result["ok"] is False
    assert result["final_output"] == "vector_payload"
    assert result["destination_accepted"] is True
    assert result["future_modules_required"] == []
    assert result["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert result["unimplemented_modules"] == []
    assert result["runtime_readiness"]["runtime_ready"] is True
    assert result["runtime_readiness"]["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert result["runtime_readiness"]["future_modules_required"] == []
    assert result["missing_modules"] == []
    assert result["severity"] == "warning"
    assert "destination runtime is not ready" in result["message"]


def test_scenario_d_structured_record_to_clickhouse_runtime_ok() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="structured_record",
        selected_modules=["it_record_reader"],
        destination_id="clickhouse",
    )

    assert result["ok"] is True
    assert result["contract_path_reachable"] is True
    assert result["runtime_ready"] is True
    assert result["final_output"] == "structured_record"
    assert result["destination_accepted"] is True


def test_scenario_e_partition_to_webhook_without_builder_is_rejected() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="webhook",
        allow_auto_insert=False,
        allow_future_modules=False,
    )

    assert result["ok"] is False
    assert result["missing_modules"] == ["package_event_builder"]
    assert result["destination_accepted"] is False


def test_scenario_f_partition_to_webhook_auto_insert_builder_is_dry_run_ok() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="webhook",
        allow_auto_insert=True,
        allow_future_modules=False,
    )

    assert result["ok"] is True
    assert result["contract_path_reachable"] is True
    assert result["runtime_ready"] is True
    assert result["final_output"] == "package_event"
    inserted_steps = [
        step for step in result["steps"] if step["module_id"] == "package_event_builder"
    ]
    assert len(inserted_steps) == 1
    assert inserted_steps[0]["inserted_by_planner"] is True
    assert inserted_steps[0]["selected_by_user"] is False
    assert inserted_steps[0]["status"] == "auto_inserted_implemented"


def test_scenario_g_selected_chunker_is_runtime_ready_for_chunk_accepting_destination() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "chunker"],
        destination_id="opensearch",
        allow_auto_insert=False,
        allow_future_modules=False,
    )

    assert result["contract_path_reachable"] is True
    assert result["destination_accepted"] is True
    assert result["runtime_ready"] is True
    assert result["ok"] is True
    assert result["final_output"] == "chunks"
    assert result["runtime_ready_modules"] == ["chunker", "uns_partitioner"]
    assert result["unimplemented_modules"] == []
    assert result["missing_modules"] == []
    assert result["severity"] == "info"


def test_unknown_module_returns_clear_error() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["missing_module"],
        destination_id="kafka",
    )

    assert result["ok"] is False
    assert result["message"] == "Unknown module 'missing_module' in selected_modules."


def test_unknown_source_artifact_kind_returns_clear_error() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="missing_artifact",
        selected_modules=[],
        destination_id="kafka",
    )

    assert result["ok"] is False
    assert "Unknown source artifact kind 'missing_artifact'" in result["message"]


def test_unknown_destination_returns_clear_error() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="missing_destination",
    )

    assert result["ok"] is False
    assert "Unknown destination contract 'missing_destination'" in result["message"]


def test_incompatible_selected_module_returns_not_run_step() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["embedder"],
        destination_id="weaviate",
    )

    assert result["ok"] is False
    assert result["steps"][0]["status"] == "not_run"
    assert result["steps"][0]["module_id"] == "embedder"
    assert "does not accept current artifact kind 'file_artifact'" in result["message"]


def test_auto_insert_vector_path_no_longer_requires_future_modules_after_s4() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=True,
        allow_future_modules=False,
    )

    assert result["contract_path_reachable"] is True
    assert result.get("module_runtime_ready") is True
    assert result.get("destination_runtime_ready") is False
    assert result["runtime_ready"] is False
    assert result["future_modules_required"] == []
    assert result["unimplemented_modules"] == []
    assert result["missing_modules"] == []


def test_dry_run_uses_contract_registries_only() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="partition_elements",
        selected_modules=[],
        destination_id="webhook",
        allow_auto_insert=True,
        allow_future_modules=False,
        module_registry=default_module_contract_registry_v1(),
        destination_registry=default_destination_input_contract_registry_v1(),
        artifact_registry=default_artifact_contract_registry_v1(),
    )

    assert result["final_output"] == "package_event"
    assert result["ok"] is True


def test_m2_m3_m4_imports_remain_available_under_m5() -> None:
    manifest_contract: type[PackageManifestV1] = PackageManifestV1
    run_index_contract: type[RunIndexV1] = RunIndexV1
    delivery_payload_contract: type[DeliveryPayloadV1] = DeliveryPayloadV1

    assert manifest_contract is PackageManifestV1
    assert run_index_contract is RunIndexV1
    assert delivery_payload_contract is DeliveryPayloadV1
