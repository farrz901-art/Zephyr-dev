from __future__ import annotations

import sys
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import dry_run_plan_v1
from zephyr_core.contracts.v2 import rule_based_chunker as chunker_wrapper

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_wf3_a_uns_to_kafka_runtime_ready() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "package_event_builder"],
        destination_id="kafka",
    )

    assert result["contract_path_reachable"] is True
    assert result["runtime_ready"] is True
    assert result["ok"] is True
    assert result["runtime_ready_modules"] == ["package_event_builder", "uns_partitioner"]


def test_wf3_b_it_to_clickhouse_runtime_ready() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="structured_record",
        selected_modules=["it_record_reader"],
        destination_id="clickhouse",
    )

    assert result["contract_path_reachable"] is True
    assert result["runtime_ready"] is True
    assert result["ok"] is True
    assert result["runtime_ready_modules"] == ["it_record_reader"]


def test_wf3_c_vector_auto_path_is_module_ready_but_remote_destination_not_ready() -> None:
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
    assert "chunker" in result["runtime_ready_modules"]
    assert "embedder" in result["runtime_ready_modules"]
    assert "vector_stager" in result["runtime_ready_modules"]
    assert result["unimplemented_modules"] == []
    assert result["not_runtime_ready_modules"] == []
    assert result["future_modules_required"] == []


def test_wf3_d_selected_chunker_does_not_make_weaviate_path_ready() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "chunker"],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=False,
    )

    assert result["contract_path_reachable"] is False
    assert result["runtime_ready"] is False
    assert result["ok"] is False
    assert result["final_output"] == "chunks"
    assert result["destination_accepted"] is False
    assert result["missing_modules"] == ["embedder", "vector_stager"]
    assert "chunker" in result["runtime_ready_modules"]


def test_wf3_e_full_chain_is_contract_reachable_but_remote_destination_not_ready() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "chunker", "embedder", "vector_stager"],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=True,
    )

    assert result["contract_path_reachable"] is True
    assert result.get("module_runtime_ready") is True
    assert result.get("destination_runtime_ready") is False
    assert result["runtime_ready"] is False
    assert result["ok"] is False
    assert result["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert result["unimplemented_modules"] == []


def test_planning_does_not_execute_chunker_runtime() -> None:
    sys.modules.pop("uns_stream.chunking.rule_based", None)
    original = chunker_wrapper.run_rule_based_chunker_v1

    def _fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("chunker runtime must not be executed during planning")

    chunker_wrapper.run_rule_based_chunker_v1 = cast(Any, _fail)
    try:
        result = dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="weaviate",
            allow_auto_insert=True,
            allow_future_modules=True,
        )
    finally:
        chunker_wrapper.run_rule_based_chunker_v1 = original

    assert result.get("module_runtime_ready") is True
    assert result.get("destination_runtime_ready") is False
    assert result["ok"] is False
    assert "uns_stream.chunking.rule_based" not in sys.modules
