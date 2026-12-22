from __future__ import annotations

import builtins
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import WorkflowPlanInputV1, compile_workflow_plan_v1, dry_run_plan_v1
from zephyr_core.contracts.v2.module_runtime_contracts import (
    default_module_runtime_contract_registry_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _workflow_vector_auto() -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": "uns2_s3_vector_auto",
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
                        "ref": "weaviate",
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


def test_embedder_and_vector_stager_registries_are_runtime_ready_after_s4() -> None:
    registry = default_module_runtime_contract_registry_v1()

    assert registry["embedder"]["currently_implemented"] is True
    assert registry["embedder"]["runtime_ready"] is True
    assert registry["embedder"]["deterministic"] is True
    assert registry["embedder"]["requires_model"] is False
    assert registry["embedder"]["requires_network"] is False
    assert registry["embedder"]["requires_external_service"] is False
    assert registry["embedder"]["requires_credentials"] is False
    assert registry["vector_stager"]["runtime_ready"] is True
    assert registry["ner"]["runtime_ready"] is False


def test_remote_vector_auto_path_is_module_ready_but_destination_runtime_missing_after_vec1() -> (
    None
):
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
    assert result["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert result["future_modules_required"] == []
    assert result["unimplemented_modules"] == []
    assert "embedder" not in result["unimplemented_modules"]
    assert "embedder" not in result["not_runtime_ready_modules"]


def test_compile_vector_auto_path_is_static_ready_but_non_executable() -> None:
    compiled = compile_workflow_plan_v1(plan=_workflow_vector_auto())["compiled_plan"]

    assert compiled["contract_path_reachable"] is True
    assert compiled.get("module_runtime_ready") is True
    assert compiled.get("destination_runtime_ready") is False
    assert compiled["runtime_ready"] is False
    assert compiled["ok"] is False
    assert compiled["executable"] is False
    assert compiled["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert compiled["future_modules_required"] == []
    assert compiled["unimplemented_modules"] == []


def test_planning_and_compile_do_not_import_embedder_runtime() -> None:
    original_import = builtins.__import__

    def _guarded_import(
        name: str,
        globals: dict[str, object] | None = None,
        locals: dict[str, object] | None = None,
        fromlist: tuple[str, ...] = (),
        level: int = 0,
    ) -> object:
        if name == "uns_stream.embedding.deterministic":
            raise AssertionError("planning/compile must not import embedder runtime")
        return original_import(name, globals, locals, fromlist, level)

    builtins.__import__ = cast(Any, _guarded_import)
    try:
        planning = dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="weaviate",
            allow_auto_insert=True,
            allow_future_modules=True,
        )
        compiled = compile_workflow_plan_v1(plan=_workflow_vector_auto())["compiled_plan"]
    finally:
        builtins.__import__ = original_import

    assert planning.get("module_runtime_ready") is True
    assert planning.get("destination_runtime_ready") is False
    assert planning["runtime_ready"] is False
    assert compiled["executable"] is False
