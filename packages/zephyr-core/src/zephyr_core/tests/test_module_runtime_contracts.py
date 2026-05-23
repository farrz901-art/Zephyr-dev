from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    DeliveryPayloadV1,
    ModuleArtifactRefV1,
    ModuleIOContractV1,
    ModuleRunContextV1,
    ModuleRunInputV1,
    ModuleRunOutputV1,
    ModuleRunReceiptV1,
    ModuleRuntimeContractV1,
    PackageManifestV1,
    PlanningDiagnosticV1,
    RunIndexV1,
    WorkflowPlanCompileResultV1,
    WorkflowPlanDiagnosticV1,
    WorkflowPlanInputV1,
    compile_workflow_plan_v1,
    default_module_runtime_contract_registry_v1,
    validate_module_artifact_ref_v1,
    validate_module_run_context_v1,
    validate_module_run_input_v1,
    validate_module_run_output_v1,
    validate_module_run_receipt_v1,
    validate_module_runtime_contract_v1,
)
from zephyr_core.contracts.v2 import module_runtime_contracts as runtime_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _artifact_ref_payload() -> ModuleArtifactRefV1:
    return {
        "schema_version": 1,
        "artifact_kind": "partition_elements",
        "artifact_id": "artifact_123",
        "path": "/tmp/elements.json",
        "sha256": "a" * 64,
        "size_bytes": 123,
        "media_type": "application/json",
        "metadata": {"role": "primary_output"},
    }


def _context_payload() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_123",
        "workflow_id": "wf_demo",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "lane_id": "lane_uns",
        "node_id": "node_chunker",
        "module_id": "chunker",
        "pipeline_version": "0.1.0",
        "metadata": {"phase": "uns2"},
    }


def _input_payload() -> ModuleRunInputV1:
    return {
        "schema_version": 1,
        "module_id": "chunker",
        "input_artifact_kind": "partition_elements",
        "input_ref": _artifact_ref_payload(),
        "context": _context_payload(),
        "parameters": {"strategy_id": "by_title"},
    }


def _output_payload() -> ModuleRunOutputV1:
    return {
        "schema_version": 1,
        "module_id": "chunker",
        "output_artifact_kind": "chunks",
        "output_ref": {
            **_artifact_ref_payload(),
            "artifact_kind": "chunks",
            "artifact_id": "artifact_chunks",
        },
        "metadata": {"chunk_count": 3},
    }


def _receipt_payload() -> ModuleRunReceiptV1:
    return {
        "schema_version": 1,
        "module_id": "chunker",
        "status": "success",
        "runtime_ready": False,
        "side_effect_free": True,
        "started_at_utc": "2026-05-22T00:00:00Z",
        "finished_at_utc": "2026-05-22T00:00:01Z",
        "duration_ms": 1000,
        "input": _input_payload(),
        "output": _output_payload(),
        "error_code": None,
        "error_message": None,
        "retryable": None,
        "artifact_descriptors": [_artifact_ref_payload()],
        "notes": {"status_detail": "static contract example"},
    }


def _runtime_contract_payload() -> ModuleRuntimeContractV1:
    return {
        "schema_version": 1,
        "module_id": "chunker",
        "display_name": "Chunker",
        "module_family": "chunk",
        "accepts": ["partition_elements"],
        "produces": ["chunks"],
        "currently_implemented": False,
        "runtime_ready": False,
        "side_effect_free": True,
        "requires_model": False,
        "requires_network": False,
        "requires_external_service": False,
        "requires_credentials": False,
        "deterministic": True,
        "notes": {"phase": "UNS2-S0/S1"},
    }


def test_module_artifact_ref_round_trips() -> None:
    payload = _artifact_ref_payload()
    restored = validate_module_artifact_ref_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_module_run_context_round_trips() -> None:
    payload = _context_payload()
    restored = validate_module_run_context_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_module_run_input_round_trips() -> None:
    payload = _input_payload()
    restored = validate_module_run_input_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_module_run_output_round_trips() -> None:
    payload = _output_payload()
    restored = validate_module_run_output_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_module_run_receipt_round_trips() -> None:
    payload = _receipt_payload()
    restored = validate_module_run_receipt_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_module_runtime_contract_round_trips() -> None:
    payload = _runtime_contract_payload()
    restored = validate_module_runtime_contract_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_runtime_registry_marks_future_modules_not_runtime_ready() -> None:
    registry = default_module_runtime_contract_registry_v1()

    assert registry["chunker"]["runtime_ready"] is True
    assert registry["chunker"]["currently_implemented"] is True
    assert registry["embedder"]["runtime_ready"] is True
    assert registry["embedder"]["currently_implemented"] is True
    assert registry["vector_stager"]["runtime_ready"] is True
    assert registry["vector_stager"]["currently_implemented"] is True
    for module_id in (
        "ner",
        "generative_ocr",
        "image_description",
        "table_description",
        "table_to_html",
    ):
        assert registry[module_id]["runtime_ready"] is False


def test_runtime_registry_marks_existing_boundaries_truthfully() -> None:
    registry = default_module_runtime_contract_registry_v1()

    assert registry["uns_partitioner"]["currently_implemented"] is True
    assert registry["uns_partitioner"]["runtime_ready"] is True
    assert registry["it_record_reader"]["currently_implemented"] is True
    assert registry["package_event_builder"]["runtime_ready"] is True
    assert registry["chunker"]["runtime_ready"] is True
    assert registry["embedder"]["runtime_ready"] is True
    assert registry["vector_stager"]["runtime_ready"] is True


def test_module_receipt_success_requires_output() -> None:
    payload = {**_receipt_payload(), "output": None}
    with pytest.raises(ValueError, match="success status requires an output"):
        validate_module_run_receipt_v1(payload)


def test_no_runtime_execution_helpers_added() -> None:
    assert not hasattr(runtime_mod, "execute_module_runtime_v1")
    assert not hasattr(runtime_mod, "run_module_runtime_v1")


def test_prior_contract_imports_remain_available_under_uns2() -> None:
    manifest_contract: type[PackageManifestV1] = PackageManifestV1
    run_index_contract: type[RunIndexV1] = RunIndexV1
    delivery_payload_contract: type[DeliveryPayloadV1] = DeliveryPayloadV1
    compile_result_contract: type[WorkflowPlanCompileResultV1] = WorkflowPlanCompileResultV1
    planning_contract: type[PlanningDiagnosticV1] = PlanningDiagnosticV1
    workflow_contract: type[WorkflowPlanDiagnosticV1] = WorkflowPlanDiagnosticV1
    module_io_contract: type[ModuleIOContractV1] = ModuleIOContractV1

    assert manifest_contract is PackageManifestV1
    assert run_index_contract is RunIndexV1
    assert delivery_payload_contract is DeliveryPayloadV1
    assert compile_result_contract is WorkflowPlanCompileResultV1
    assert planning_contract is PlanningDiagnosticV1
    assert workflow_contract is WorkflowPlanDiagnosticV1
    assert module_io_contract is ModuleIOContractV1


def test_compiled_workflow_plan_remains_non_executable_under_uns2() -> None:
    workflow: WorkflowPlanInputV1 = {
        "schema_version": 1,
        "workflow_id": "uns2_compile_guard",
        "lanes": [
            {
                "schema_version": 1,
                "lane_id": "lane_uns",
                "lane_kind": "uns",
                "display_name": "lane_uns",
                "required": True,
                "allow_auto_insert": False,
                "allow_future_modules": False,
                "nodes": [
                    {
                        "schema_version": 1,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_uns",
                        "ref": "file_artifact",
                        "display_name": "src",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_1",
                        "node_type": "module",
                        "lane_id": "lane_uns",
                        "ref": "uns_partitioner",
                        "display_name": "mod_1",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_2",
                        "node_type": "module",
                        "lane_id": "lane_uns",
                        "ref": "package_event_builder",
                        "display_name": "mod_2",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_uns",
                        "ref": "kafka",
                        "display_name": "dest",
                    },
                ],
                "edges": [
                    {
                        "schema_version": 1,
                        "edge_id": "e_1",
                        "from_node_id": "src",
                        "to_node_id": "mod_1",
                        "lane_id": "lane_uns",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_2",
                        "from_node_id": "mod_1",
                        "to_node_id": "mod_2",
                        "lane_id": "lane_uns",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_3",
                        "from_node_id": "mod_2",
                        "to_node_id": "dest",
                        "lane_id": "lane_uns",
                    },
                ],
            },
        ],
    }

    result = compile_workflow_plan_v1(plan=workflow)
    assert result["compiled_plan"]["executable"] is False
