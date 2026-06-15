from __future__ import annotations

import ast
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.doc_runtime_runtime_implementation_plan_contracts import (
    validate_api_and_shell_runtime_implementation_plan_ref_v1,
    validate_benchmark_runtime_implementation_plan_ref_v1,
    validate_doc_runtime_runtime_implementation_plan_boundary_set_v1,
    validate_doc_runtime_runtime_implementation_plan_gate_v1,
    validate_doc_runtime_runtime_implementation_plan_release_gate_ref_v1,
    validate_doc_runtime_runtime_implementation_plan_surface_ref_v1,
    validate_ocr_runtime_implementation_plan_ref_v1,
    validate_output_runtime_implementation_plan_ref_v1,
    validate_parser_runtime_implementation_plan_ref_v1,
    validate_partition_runtime_implementation_plan_ref_v1,
    validate_provider_model_runtime_implementation_plan_ref_v1,
    validate_runtime_handoff_runtime_implementation_plan_ref_v1,
    validate_vlm_runtime_implementation_plan_ref_v1,
)
from zephyr_core.contracts.v2.doc_runtime_runtime_implementation_plan_fixtures import (
    valid_api_and_shell_runtime_implementation_plan_ref_fixture_v1,
    valid_benchmark_runtime_implementation_plan_ref_fixture_v1,
    valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1,
    valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1,
    valid_doc_runtime_runtime_implementation_plan_release_gate_ref_fixture_v1,
    valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1,
    valid_ocr_runtime_implementation_plan_ref_fixture_v1,
    valid_output_runtime_implementation_plan_ref_fixture_v1,
    valid_parser_runtime_implementation_plan_ref_fixture_v1,
    valid_partition_runtime_implementation_plan_ref_fixture_v1,
    valid_provider_model_runtime_implementation_plan_ref_fixture_v1,
    valid_runtime_handoff_runtime_implementation_plan_ref_fixture_v1,
    valid_vlm_runtime_implementation_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = {
    "runtime_implementation_allowed",
    "runtime_implementation_started",
    "runtime_enablement_allowed",
    "document_runtime_allowed",
    "parser_runtime_allowed",
    "partition_runtime_allowed",
    "unstructured_call_allowed",
    "ocr_runtime_allowed",
    "paddleocr_call_allowed",
    "vlm_runtime_allowed",
    "local_document_vlm_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "hybrid_worker_runtime_allowed",
    "benchmark_runner_allowed",
    "dataset_access_allowed",
    "scoring_allowed",
    "measurement_allowed",
    "output_implementation_allowed",
    "elements_jsonl_output_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
    "route_runtime_allowed",
    "orchestration_runtime_allowed",
    "production_acceptance_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "worker_pool_runtime_allowed",
    "queue_runtime_allowed",
    "scheduler_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
    "sync_runtime_allowed",
    "event_bus_allowed",
    "message_queue_allowed",
    "stream_processor_allowed",
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "connector_runtime_allowed",
    "connector_execution_allowed",
    "source_ingestion_allowed",
    "destination_write_allowed",
    "plat_shell_runtime_allowed",
    "public_api_runtime_allowed",
    "http_route_allowed",
    "graphql_route_allowed",
    "web_ui_allowed",
    "dashboard_allowed",
    "account_runtime_allowed",
    "tenant_runtime_allowed",
    "billing_runtime_allowed",
    "commercial_runtime_allowed",
    "auth_runtime_allowed",
    "credential_access_allowed",
    "dependency_install_allowed",
    "package_creation_allowed",
    "prerequisite_satisfied",
}
_REQUIRED_PREREQUISITES = {
    "p6k_doc_runtime_runtime_implementation_planning_gate_ref",
    "p6k_doc_runtime_actual_implementation_lock_qa1_ref",
    "p6k_doc_runtime_actual_implementation_lock1_manifest_ref",
    "p6k_doc_runtime_actual_implementation_qa1_ref",
    "p6k_doc_runtime_actual_implementation1_matrix_ref",
    "p6k_doc_runtime_actual_implementation_plan_qa1_ref",
    "p6k_doc_runtime_actual_implementation_plan1_contract_ref",
    "p6k_doc_runtime_implementation_lock_qa1_ref",
    "p6k_doc_runtime_readiness_lock_qa1_ref",
}
_MATERIAL_FIELDS = {
    "runtime_implementation_payload",
    "document_runtime_payload",
    "parser_runtime_payload",
    "unstructured_payload",
    "unstructured_response",
    "ocr_runtime_payload",
    "paddleocr_payload",
    "layout_payload",
    "vlm_runtime_payload",
    "local_document_vlm_payload",
    "provider_request",
    "provider_response",
    "model_input",
    "model_output",
    "model_weights",
    "model_checkpoint",
    "gpu_payload",
    "source_document_payload",
    "destination_artifact_payload",
    "parsed_document_output",
    "elements_jsonl_output",
    "markdown_output",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "measurement_output",
    "credential",
    "api_key",
    "token",
    "secret",
    "endpoint_url",
    "download_url",
    "clone_url",
    "file_path",
    "local_path",
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "package_creation",
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
_FORBIDDEN_IMPORTS = {
    "zephyr_vlm",
    "unstructured",
    "paddleocr",
    "torch",
    "transformers",
    "openai",
    "anthropic",
    "boto3",
}


def _repo_root() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / ".git").exists():
            return parent
    raise AssertionError("repo root not found")


def _walk(value: object) -> list[object]:
    found: list[object] = [value]
    if isinstance(value, Mapping):
        for key, nested in cast("Mapping[object, object]", value).items():
            found.append(key)
            found.extend(_walk(nested))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            found.extend(_walk(nested))
    return found


def test_runtime_implementation_plan_fixture_set_validates() -> None:
    assert validate_doc_runtime_runtime_implementation_plan_surface_ref_v1(
        valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1()
    )
    assert validate_parser_runtime_implementation_plan_ref_v1(
        valid_parser_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_partition_runtime_implementation_plan_ref_v1(
        valid_partition_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_ocr_runtime_implementation_plan_ref_v1(
        valid_ocr_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_vlm_runtime_implementation_plan_ref_v1(
        valid_vlm_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_provider_model_runtime_implementation_plan_ref_v1(
        valid_provider_model_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_output_runtime_implementation_plan_ref_v1(
        valid_output_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_benchmark_runtime_implementation_plan_ref_v1(
        valid_benchmark_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_runtime_handoff_runtime_implementation_plan_ref_v1(
        valid_runtime_handoff_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_api_and_shell_runtime_implementation_plan_ref_v1(
        valid_api_and_shell_runtime_implementation_plan_ref_fixture_v1()
    )
    assert validate_doc_runtime_runtime_implementation_plan_release_gate_ref_v1(
        valid_doc_runtime_runtime_implementation_plan_release_gate_ref_fixture_v1()
    )
    assert validate_doc_runtime_runtime_implementation_plan_gate_v1(
        valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()
    )
    assert validate_doc_runtime_runtime_implementation_plan_boundary_set_v1(
        valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1()
    )


def test_runtime_implementation_plan_fixture_gates_are_false_only() -> None:
    gate = cast(
        "Mapping[str, object]",
        valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1(),
    )

    for field in _FALSE_ONLY_FIELDS:
        assert gate[field] is False


def test_runtime_implementation_plan_fixture_prerequisites_are_refs_only() -> None:
    gate = valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()

    assert set(gate["prerequisite_refs"]) == _REQUIRED_PREREQUISITES
    assert gate["dependency_package_runtime_implementation_plan_refs"] == [
        "dependency_package_runtime_implementation_plan_ref"
    ]


def test_runtime_implementation_plan_fixtures_have_no_material_fields() -> None:
    boundary = valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1()
    found_strings = {item for item in _walk(boundary) if isinstance(item, str)}

    assert found_strings.isdisjoint(_MATERIAL_FIELDS)


def test_runtime_implementation_plan_fixtures_do_not_import_runtime_packages() -> None:
    root = _repo_root()
    path = (
        root
        / "packages"
        / "zephyr-core"
        / "src"
        / "zephyr_core"
        / "contracts"
        / "v2"
        / "doc_runtime_runtime_implementation_plan_fixtures.py"
    )
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])

    assert imported.isdisjoint(_FORBIDDEN_IMPORTS)
