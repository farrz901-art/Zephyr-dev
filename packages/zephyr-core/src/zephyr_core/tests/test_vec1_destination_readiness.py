from __future__ import annotations

from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    WorkflowPlanInputV1,
    compile_workflow_plan_v1,
    dry_run_plan_v1,
)
from zephyr_core.contracts.v2.destination_runtime_contracts import (
    default_destination_runtime_contract_registry_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _workflow(destination_ref: str) -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_id": f"vec1_{destination_ref}",
        "lanes": [
            {
                "schema_version": 1,
                "lane_id": "lane_vector",
                "lane_kind": "vector",
                "display_name": "lane_vector",
                "required": True,
                "allow_auto_insert": True,
                "allow_future_modules": True,
                "nodes": [
                    {
                        "schema_version": 1,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_vector",
                        "ref": "file_artifact",
                        "display_name": "src",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_1",
                        "node_type": "module",
                        "lane_id": "lane_vector",
                        "ref": "uns_partitioner",
                        "display_name": "mod_1",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_vector",
                        "ref": destination_ref,
                        "display_name": "dest",
                    },
                ],
                "edges": [
                    {
                        "schema_version": 1,
                        "edge_id": "e_1",
                        "from_node_id": "src",
                        "to_node_id": "mod_1",
                        "lane_id": "lane_vector",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_2",
                        "from_node_id": "mod_1",
                        "to_node_id": "dest",
                        "lane_id": "lane_vector",
                    },
                ],
            }
        ],
    }


def test_destination_runtime_registry_marks_local_vector_ready_and_remote_false() -> None:
    registry = default_destination_runtime_contract_registry_v1()

    assert registry["local_vector"]["currently_implemented"] is True
    assert registry["local_vector"]["runtime_ready"] is True
    assert registry["local_vector"]["requires_network"] is False
    assert registry["weaviate"]["runtime_ready"] is False


def test_local_vector_path_is_static_planning_ready() -> None:
    result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="local_vector",
        allow_auto_insert=True,
        allow_future_modules=True,
    )

    assert result["contract_path_reachable"] is True
    assert result.get("module_runtime_ready") is True
    assert result.get("destination_runtime_ready") is True
    assert result["runtime_ready"] is True
    assert result["ok"] is True
    assert result["final_output"] == "vector_payload"


def test_remote_vector_path_is_not_live_ready_after_vec1() -> None:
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


def test_compiled_local_vector_plan_stays_non_executable() -> None:
    compiled = compile_workflow_plan_v1(plan=cast(WorkflowPlanInputV1, _workflow("local_vector")))[
        "compiled_plan"
    ]

    assert compiled.get("module_runtime_ready") is True
    assert compiled.get("destination_runtime_ready") is True
    assert compiled["runtime_ready"] is True
    assert compiled["ok"] is True
    assert compiled["executable"] is False
