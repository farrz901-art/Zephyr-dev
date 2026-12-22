from __future__ import annotations

import sys
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    WorkflowEdgeV1,
    WorkflowLaneKindV1,
    WorkflowLaneV1,
    WorkflowNodeTypeV1,
    WorkflowNodeV1,
    WorkflowPlanInputV1,
    build_compile_sha256_v1,
    compile_workflow_plan_v1,
)
from zephyr_core.contracts.v2 import rule_based_chunker as chunker_wrapper

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _node(lane_id: str, node_id: str, node_type: WorkflowNodeTypeV1, ref: str) -> WorkflowNodeV1:
    return {
        "schema_version": 1,
        "node_id": node_id,
        "node_type": node_type,
        "lane_id": lane_id,
        "ref": ref,
        "display_name": node_id,
    }


def _edge(lane_id: str, edge_id: str, from_node_id: str, to_node_id: str) -> WorkflowEdgeV1:
    return {
        "schema_version": 1,
        "edge_id": edge_id,
        "from_node_id": from_node_id,
        "to_node_id": to_node_id,
        "lane_id": lane_id,
    }


def _lane(
    *,
    lane_id: str,
    lane_kind: WorkflowLaneKindV1,
    source_ref: str,
    module_refs: list[str],
    destination_ref: str,
    required: bool,
    allow_auto_insert: bool,
    allow_future_modules: bool,
) -> WorkflowLaneV1:
    nodes: list[WorkflowNodeV1] = [_node(lane_id, "src", "source", source_ref)]
    edges: list[WorkflowEdgeV1] = []
    previous_node_id = "src"
    for index, module_ref in enumerate(module_refs, start=1):
        node_id = f"mod_{index}"
        nodes.append(_node(lane_id, node_id, "module", module_ref))
        edges.append(_edge(lane_id, f"e_{index}", previous_node_id, node_id))
        previous_node_id = node_id
    nodes.append(_node(lane_id, "dest", "destination", destination_ref))
    edges.append(_edge(lane_id, f"e_{len(edges) + 1}", previous_node_id, "dest"))
    return {
        "schema_version": 1,
        "lane_id": lane_id,
        "lane_kind": lane_kind,
        "display_name": lane_id,
        "required": required,
        "allow_auto_insert": allow_auto_insert,
        "allow_future_modules": allow_future_modules,
        "nodes": nodes,
        "edges": edges,
    }


def _workflow(workflow_id: str, lanes: list[WorkflowLaneV1]) -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": workflow_id,
        "lanes": lanes,
    }


def test_compiled_plan_stays_non_executable_and_runtime_readiness_is_deterministic() -> None:
    plan = _workflow(
        "wf3_compile_ready",
        [
            _lane(
                lane_id="lane_uns",
                lane_kind="uns",
                source_ref="file_artifact",
                module_refs=["uns_partitioner", "package_event_builder"],
                destination_ref="kafka",
                required=True,
                allow_auto_insert=False,
                allow_future_modules=False,
            ),
        ],
    )

    compiled_a = compile_workflow_plan_v1(plan=plan, created_at_utc="2026-05-23T00:00:00Z")[
        "compiled_plan"
    ]
    compiled_b = compile_workflow_plan_v1(plan=plan, created_at_utc="2026-05-23T12:00:00Z")[
        "compiled_plan"
    ]

    assert compiled_a["executable"] is False
    assert compiled_a["runtime_ready"] is True
    assert build_compile_sha256_v1(compiled_a) == build_compile_sha256_v1(compiled_b)


def test_scenario_c_compile_guard_keeps_remote_plan_non_executable() -> None:
    plan = _workflow(
        "wf3_compile_vector",
        [
            _lane(
                lane_id="lane_vector",
                lane_kind="vector",
                source_ref="file_artifact",
                module_refs=["uns_partitioner"],
                destination_ref="weaviate",
                required=True,
                allow_auto_insert=True,
                allow_future_modules=True,
            ),
        ],
    )
    compiled = compile_workflow_plan_v1(plan=plan)["compiled_plan"]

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


def test_compile_does_not_execute_chunker_runtime() -> None:
    sys.modules.pop("uns_stream.chunking.rule_based", None)
    original = chunker_wrapper.run_rule_based_chunker_v1

    def _fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("chunker runtime must not be executed during compile")

    chunker_wrapper.run_rule_based_chunker_v1 = cast(Any, _fail)
    try:
        compiled = compile_workflow_plan_v1(
            plan=_workflow(
                "wf3_compile_noexec",
                [
                    _lane(
                        lane_id="lane_vector",
                        lane_kind="vector",
                        source_ref="file_artifact",
                        module_refs=["uns_partitioner"],
                        destination_ref="weaviate",
                        required=True,
                        allow_auto_insert=True,
                        allow_future_modules=True,
                    ),
                ],
            ),
        )["compiled_plan"]
    finally:
        chunker_wrapper.run_rule_based_chunker_v1 = original

    assert compiled["executable"] is False
    assert "uns_stream.chunking.rule_based" not in sys.modules
