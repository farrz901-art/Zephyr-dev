from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from typing import cast

import pytest

import zephyr_core.contracts.v2 as contracts_v2
from zephyr_core.contracts.v2.doc_runtime_actual_implementation_plan_contracts import (
    DOC_RUNTIME_ACTUAL_IMPLEMENTATION_PLAN_SCHEMA_VERSION,
    canonical_api_and_shell_actual_implementation_plan_ref_json_v1,
    canonical_benchmark_actual_implementation_plan_ref_json_v1,
    canonical_doc_runtime_actual_implementation_plan_boundary_set_json_v1,
    canonical_doc_runtime_actual_implementation_plan_gate_json_v1,
    canonical_doc_runtime_actual_implementation_plan_release_gate_ref_json_v1,
    canonical_doc_runtime_actual_implementation_plan_surface_ref_json_v1,
    canonical_ocr_actual_implementation_plan_ref_json_v1,
    canonical_output_actual_implementation_plan_ref_json_v1,
    canonical_parser_actual_implementation_plan_ref_json_v1,
    canonical_partition_actual_implementation_plan_ref_json_v1,
    canonical_provider_model_actual_implementation_plan_ref_json_v1,
    canonical_runtime_handoff_actual_implementation_plan_ref_json_v1,
    canonical_vlm_actual_implementation_plan_ref_json_v1,
    sha256_api_and_shell_actual_implementation_plan_ref_v1,
    sha256_benchmark_actual_implementation_plan_ref_v1,
    sha256_doc_runtime_actual_implementation_plan_boundary_set_v1,
    sha256_doc_runtime_actual_implementation_plan_gate_v1,
    sha256_doc_runtime_actual_implementation_plan_release_gate_ref_v1,
    sha256_doc_runtime_actual_implementation_plan_surface_ref_v1,
    sha256_ocr_actual_implementation_plan_ref_v1,
    sha256_output_actual_implementation_plan_ref_v1,
    sha256_parser_actual_implementation_plan_ref_v1,
    sha256_partition_actual_implementation_plan_ref_v1,
    sha256_provider_model_actual_implementation_plan_ref_v1,
    sha256_runtime_handoff_actual_implementation_plan_ref_v1,
    sha256_vlm_actual_implementation_plan_ref_v1,
    validate_api_and_shell_actual_implementation_plan_ref_v1,
    validate_benchmark_actual_implementation_plan_ref_v1,
    validate_doc_runtime_actual_implementation_plan_boundary_set_v1,
    validate_doc_runtime_actual_implementation_plan_gate_v1,
    validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1,
    validate_doc_runtime_actual_implementation_plan_surface_ref_v1,
    validate_ocr_actual_implementation_plan_ref_v1,
    validate_output_actual_implementation_plan_ref_v1,
    validate_parser_actual_implementation_plan_ref_v1,
    validate_partition_actual_implementation_plan_ref_v1,
    validate_provider_model_actual_implementation_plan_ref_v1,
    validate_runtime_handoff_actual_implementation_plan_ref_v1,
    validate_vlm_actual_implementation_plan_ref_v1,
)
from zephyr_core.contracts.v2.doc_runtime_actual_implementation_plan_fixtures import (
    valid_api_and_shell_actual_implementation_plan_ref_fixture_v1,
    valid_benchmark_actual_implementation_plan_ref_fixture_v1,
    valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1,
    valid_doc_runtime_actual_implementation_plan_gate_fixture_v1,
    valid_doc_runtime_actual_implementation_plan_release_gate_ref_fixture_v1,
    valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1,
    valid_ocr_actual_implementation_plan_ref_fixture_v1,
    valid_output_actual_implementation_plan_ref_fixture_v1,
    valid_parser_actual_implementation_plan_ref_fixture_v1,
    valid_partition_actual_implementation_plan_ref_fixture_v1,
    valid_provider_model_actual_implementation_plan_ref_fixture_v1,
    valid_runtime_handoff_actual_implementation_plan_ref_fixture_v1,
    valid_vlm_actual_implementation_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_CONTRACTS_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "doc_runtime_actual_implementation_plan_contracts.py"
)
_FIXTURES_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "doc_runtime_actual_implementation_plan_fixtures.py"
)
_EXPORTS_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_actual_implementation_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_actual_implementation_plan_fixtures.py"
)
_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_ACTUAL_IMPLEMENTATION_PLAN1_BOUNDARY.md"
_REPORT_PATH = "validation/p6k_doc_runtime_actual_implementation_plan1_report.json"
_GATE_REPORT_PATH = "validation/p6k_doc_runtime_actual_implementation_planning_gate_report.json"
_VLM_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src/zephyr_vlm"
_VLM_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_PADDLE_PREFIX = chr(112) + chr(97) + chr(100) + chr(100) + chr(108) + chr(101)

_EXPORTED_SYMBOLS = {
    "DOC_RUNTIME_ACTUAL_IMPLEMENTATION_PLAN_SCHEMA_VERSION",
    "DocRuntimeActualImplementationPlanSurfaceKindV1",
    "DocRuntimeActualImplementationPlanEntityKindV1",
    "DocRuntimeActualImplementationPlanCapabilityKindV1",
    "DocRuntimeActualImplementationPlanProjectionKindV1",
    "DocRuntimeActualImplementationPlanStateKindV1",
    "DocRuntimeActualImplementationPlanDecisionKindV1",
    "DocRuntimeActualImplementationPlanReviewStatusV1",
    "DocRuntimeActualImplementationPlanPrerequisiteKindV1",
    "DocRuntimeActualImplementationPlanSurfaceRefV1",
    "ParserActualImplementationPlanRefV1",
    "PartitionActualImplementationPlanRefV1",
    "OCRActualImplementationPlanRefV1",
    "VLMActualImplementationPlanRefV1",
    "ProviderModelActualImplementationPlanRefV1",
    "OutputActualImplementationPlanRefV1",
    "BenchmarkActualImplementationPlanRefV1",
    "RuntimeHandoffActualImplementationPlanRefV1",
    "APIAndShellActualImplementationPlanRefV1",
    "DocRuntimeActualImplementationPlanReleaseGateRefV1",
    "DocRuntimeActualImplementationPlanGateV1",
    "DocRuntimeActualImplementationPlanBoundarySetV1",
    "validate_doc_runtime_actual_implementation_plan_surface_ref_v1",
    "validate_parser_actual_implementation_plan_ref_v1",
    "validate_partition_actual_implementation_plan_ref_v1",
    "validate_ocr_actual_implementation_plan_ref_v1",
    "validate_vlm_actual_implementation_plan_ref_v1",
    "validate_provider_model_actual_implementation_plan_ref_v1",
    "validate_output_actual_implementation_plan_ref_v1",
    "validate_benchmark_actual_implementation_plan_ref_v1",
    "validate_runtime_handoff_actual_implementation_plan_ref_v1",
    "validate_api_and_shell_actual_implementation_plan_ref_v1",
    "validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1",
    "validate_doc_runtime_actual_implementation_plan_gate_v1",
    "validate_doc_runtime_actual_implementation_plan_boundary_set_v1",
    "canonical_doc_runtime_actual_implementation_plan_surface_ref_json_v1",
    "canonical_parser_actual_implementation_plan_ref_json_v1",
    "canonical_partition_actual_implementation_plan_ref_json_v1",
    "canonical_ocr_actual_implementation_plan_ref_json_v1",
    "canonical_vlm_actual_implementation_plan_ref_json_v1",
    "canonical_provider_model_actual_implementation_plan_ref_json_v1",
    "canonical_output_actual_implementation_plan_ref_json_v1",
    "canonical_benchmark_actual_implementation_plan_ref_json_v1",
    "canonical_runtime_handoff_actual_implementation_plan_ref_json_v1",
    "canonical_api_and_shell_actual_implementation_plan_ref_json_v1",
    "canonical_doc_runtime_actual_implementation_plan_release_gate_ref_json_v1",
    "canonical_doc_runtime_actual_implementation_plan_gate_json_v1",
    "canonical_doc_runtime_actual_implementation_plan_boundary_set_json_v1",
    "sha256_doc_runtime_actual_implementation_plan_surface_ref_v1",
    "sha256_parser_actual_implementation_plan_ref_v1",
    "sha256_partition_actual_implementation_plan_ref_v1",
    "sha256_ocr_actual_implementation_plan_ref_v1",
    "sha256_vlm_actual_implementation_plan_ref_v1",
    "sha256_provider_model_actual_implementation_plan_ref_v1",
    "sha256_output_actual_implementation_plan_ref_v1",
    "sha256_benchmark_actual_implementation_plan_ref_v1",
    "sha256_runtime_handoff_actual_implementation_plan_ref_v1",
    "sha256_api_and_shell_actual_implementation_plan_ref_v1",
    "sha256_doc_runtime_actual_implementation_plan_release_gate_ref_v1",
    "sha256_doc_runtime_actual_implementation_plan_gate_v1",
    "sha256_doc_runtime_actual_implementation_plan_boundary_set_v1",
    "valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1",
    "valid_parser_actual_implementation_plan_ref_fixture_v1",
    "valid_partition_actual_implementation_plan_ref_fixture_v1",
    "valid_ocr_actual_implementation_plan_ref_fixture_v1",
    "valid_vlm_actual_implementation_plan_ref_fixture_v1",
    "valid_provider_model_actual_implementation_plan_ref_fixture_v1",
    "valid_output_actual_implementation_plan_ref_fixture_v1",
    "valid_benchmark_actual_implementation_plan_ref_fixture_v1",
    "valid_runtime_handoff_actual_implementation_plan_ref_fixture_v1",
    "valid_api_and_shell_actual_implementation_plan_ref_fixture_v1",
    "valid_doc_runtime_actual_implementation_plan_release_gate_ref_fixture_v1",
    "valid_doc_runtime_actual_implementation_plan_gate_fixture_v1",
    "valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1",
}
_FALSE_ONLY_GATES = {
    "actual_implementation_allowed",
    "actual_implementation_started",
    "runtime_enablement_allowed",
    "document_runtime_allowed",
    "parser_runtime_allowed",
    "partition_runtime_allowed",
    "unstructured_call_allowed",
    "ocr_runtime_allowed",
    _PADDLE_PREFIX + "ocr_call_allowed",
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
_REPORT_TRUE_FLAGS = {
    "known_unrelated_dirty_workspace_ignored",
    "doc_runtime_actual_implementation_contracts_added",
    "doc_runtime_actual_implementation_fixtures_added",
    "doc_runtime_actual_implementation_tests_added",
    "actual_implementation_plan_only",
    "actual_implementation_not_approved",
    "actual_implementation_not_started",
    "runtime_enablement_not_approved",
    "document_runtime_actual_implementation_refs_only",
    "parser_actual_implementation_refs_only",
    "partition_actual_implementation_refs_only",
    "ocr_actual_implementation_refs_only",
    "vlm_actual_implementation_refs_only",
    "provider_model_actual_implementation_refs_only",
    "output_actual_implementation_refs_only",
    "benchmark_actual_implementation_refs_only",
    "runtime_handoff_actual_implementation_refs_only",
    "api_shell_product_handoff_actual_refs_only",
    "doc_runtime_actual_implementation_gates_false_only",
    "actual_implementation_planning_gate_ref_only",
    "implementation_lock_qa_ref_only",
    "implementation_lock_manifest_ref_only",
    "implementation_matrix_qa_ref_only",
    "implementation_matrix_ref_only",
    "implementation_plan_qa_ref_only",
    "implementation_plan_contract_ref_only",
    "readiness_lock_refs_only",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    _PADDLE_PREFIX + "ocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
    "future_actual_doc_runtime_implementation_requires_new_explicit_phase",
    "future_parser_runtime_requires_new_explicit_phase",
    "future_ocr_runtime_requires_new_explicit_phase",
    "future_vlm_provider_runtime_requires_new_explicit_phase",
    "future_output_implementation_requires_new_explicit_phase",
    "future_benchmark_execution_requires_new_explicit_phase",
    "future_api_shell_product_runtime_requires_new_explicit_phase",
}
_RUNTIME_FALSE_FLAGS = {
    "document_runtime_added",
    "parser_runtime_added",
    "partition_runtime_added",
    "unstructured_call_added",
    "ocr_runtime_added",
    _PADDLE_PREFIX + "ocr_call_added",
    "vlm_runtime_added",
    "local_document_vlm_added",
    "provider_call_added",
    "model_connection_added",
    "model_weights_downloaded",
    "gpu_runtime_enabled",
    "hybrid_worker_runtime_added",
    "route_runtime_added",
    "orchestration_runtime_added",
    "production_acceptance_runtime_added",
    "job_runtime_added",
    "worker_runtime_added",
    "worker_pool_runtime_added",
    "queue_runtime_added",
    "scheduler_runtime_added",
    "cache_runtime_added",
    "backpressure_runtime_added",
    "it_stream_runtime_added",
    "sync_runtime_added",
    "event_bus_added",
    "message_queue_added",
    "stream_processor_added",
    "source_runtime_added",
    "destination_runtime_added",
    "connector_runtime_added",
    "connector_execution_added",
    "source_ingestion_added",
    "destination_write_added",
    "plat_shell_runtime_added",
    "public_api_runtime_added",
    "http_route_added",
    "graphql_route_added",
    "web_ui_added",
    "dashboard_added",
    "account_runtime_added",
    "tenant_runtime_added",
    "billing_runtime_added",
    "commercial_runtime_added",
    "auth_runtime_added",
    "benchmark_runner_added",
    "benchmark_dataset_added",
    "benchmark_scoring_added",
    "measurement_output_added",
    "dependency_changed",
    "root_pyproject_changed",
    "uv_lock_changed",
    "packages_zephyr_vlm_changed",
    "runtime_py_changed",
    "zephyr_ocr_package_created",
    "parsed_document_output_added",
    "elements_jsonl_output_added",
    "markdown_output_added",
    "account_web_billing_commercial_logic_added",
    "commercial_logic_added",
}
_FORBIDDEN_POSITIVE_VALUES = {
    "approved",
    "allowed",
    "enabled",
    "installed",
    "ready",
    "safe",
    "public_ready",
    "shell_ready",
    "api_ready",
    "release_ready",
    "production_ready",
    "runtime_ready",
    "implementation_ready",
    "implementation_approved",
    "actual_implementation_ready",
    "actual_implementation_approved",
    "actual_implementation_started",
    "runtime_enablement_approved",
    "document_runtime_ready",
    "parser_ready",
    "ocr_ready",
    "vlm_ready",
    "provider_ready",
    "model_ready",
    "gpu_ready",
    "output_ready",
    "job_ready",
    "worker_ready",
    "queue_ready",
}
_FORBIDDEN_MATERIAL_FIELDS = {
    "actual_implementation_payload",
    "implementation_payload",
    "runtime_design_payload",
    "document_runtime_payload",
    "parser_runtime_payload",
    "partition_runtime_payload",
    "unstructured_payload",
    "unstructured_response",
    "ocr_runtime_payload",
    _PADDLE_PREFIX + "ocr_payload",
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
    "route_execution_payload",
    "orchestration_runtime_config",
    "production_acceptance_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "queue_runtime_payload",
    "scheduler_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
    "sync_runtime_payload",
    "event_bus_payload",
    "message_queue_payload",
    "stream_processor_payload",
    "source_connector_payload",
    "destination_connector_payload",
    "connector_execution_payload",
    "source_ingestion_payload",
    "destination_write_payload",
    "api_server_payload",
    "http_route_payload",
    "graphql_route_payload",
    "request_payload",
    "response_payload",
    "web_payload",
    "dashboard_payload",
    "account_payload",
    "tenant_payload",
    "billing_payload",
    "commercial_payload",
    "auth_payload",
    "session_payload",
    "permission_payload",
    "credential",
    "api_key",
    "token",
    "secret",
    "endpoint_url",
    "download_url",
    "clone_url",
    "file_path",
    "local_path",
    "source_document_payload",
    "destination_artifact_payload",
    "parsed_document_output",
    "elements_jsonl_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "package_creation",
    "Machine " + "Evidence",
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
    "requests",
    "httpx",
    "fastapi",
    "torch",
    "paddle",
    "transformers",
}


def _read_json(path: str) -> Mapping[str, object]:
    assert os.path.exists(path), path
    with open(path, encoding="utf-8") as file:
        value = json.load(file)
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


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


def _assert_rejects_field(field: str) -> None:
    gate = dict(valid_doc_runtime_actual_implementation_plan_gate_fixture_v1())
    gate[field] = True if field in _FALSE_ONLY_GATES else "forbidden"
    with pytest.raises(ValueError):
        validate_doc_runtime_actual_implementation_plan_gate_v1(gate)


def test_plan1_artifacts_exist_and_v2_exports_are_present() -> None:
    for path in (
        _CONTRACTS_PATH,
        _FIXTURES_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _DOC_PATH,
        _REPORT_PATH,
        _EXPORTS_PATH,
    ):
        assert os.path.exists(path), path
    exported = set(cast("Sequence[str]", getattr(contracts_v2, "__all__")))
    assert exported >= _EXPORTED_SYMBOLS
    for symbol in _EXPORTED_SYMBOLS:
        assert hasattr(contracts_v2, symbol), symbol


def test_plan1_contract_surface_validators_canonical_json_and_sha256_exist() -> None:
    assert DOC_RUNTIME_ACTUAL_IMPLEMENTATION_PLAN_SCHEMA_VERSION == 1
    fixture_helpers: list[tuple[object, Callable[[object], object], Callable[[object], str]]] = [
        (
            valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1(),
            validate_doc_runtime_actual_implementation_plan_surface_ref_v1,
            sha256_doc_runtime_actual_implementation_plan_surface_ref_v1,
        ),
        (
            valid_parser_actual_implementation_plan_ref_fixture_v1(),
            validate_parser_actual_implementation_plan_ref_v1,
            sha256_parser_actual_implementation_plan_ref_v1,
        ),
        (
            valid_partition_actual_implementation_plan_ref_fixture_v1(),
            validate_partition_actual_implementation_plan_ref_v1,
            sha256_partition_actual_implementation_plan_ref_v1,
        ),
        (
            valid_ocr_actual_implementation_plan_ref_fixture_v1(),
            validate_ocr_actual_implementation_plan_ref_v1,
            sha256_ocr_actual_implementation_plan_ref_v1,
        ),
        (
            valid_vlm_actual_implementation_plan_ref_fixture_v1(),
            validate_vlm_actual_implementation_plan_ref_v1,
            sha256_vlm_actual_implementation_plan_ref_v1,
        ),
        (
            valid_provider_model_actual_implementation_plan_ref_fixture_v1(),
            validate_provider_model_actual_implementation_plan_ref_v1,
            sha256_provider_model_actual_implementation_plan_ref_v1,
        ),
        (
            valid_output_actual_implementation_plan_ref_fixture_v1(),
            validate_output_actual_implementation_plan_ref_v1,
            sha256_output_actual_implementation_plan_ref_v1,
        ),
        (
            valid_benchmark_actual_implementation_plan_ref_fixture_v1(),
            validate_benchmark_actual_implementation_plan_ref_v1,
            sha256_benchmark_actual_implementation_plan_ref_v1,
        ),
        (
            valid_runtime_handoff_actual_implementation_plan_ref_fixture_v1(),
            validate_runtime_handoff_actual_implementation_plan_ref_v1,
            sha256_runtime_handoff_actual_implementation_plan_ref_v1,
        ),
        (
            valid_api_and_shell_actual_implementation_plan_ref_fixture_v1(),
            validate_api_and_shell_actual_implementation_plan_ref_v1,
            sha256_api_and_shell_actual_implementation_plan_ref_v1,
        ),
        (
            valid_doc_runtime_actual_implementation_plan_release_gate_ref_fixture_v1(),
            validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1,
            sha256_doc_runtime_actual_implementation_plan_release_gate_ref_v1,
        ),
        (
            valid_doc_runtime_actual_implementation_plan_gate_fixture_v1(),
            validate_doc_runtime_actual_implementation_plan_gate_v1,
            sha256_doc_runtime_actual_implementation_plan_gate_v1,
        ),
        (
            valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1(),
            validate_doc_runtime_actual_implementation_plan_boundary_set_v1,
            sha256_doc_runtime_actual_implementation_plan_boundary_set_v1,
        ),
    ]
    for fixture, validator, digest in fixture_helpers:
        validator(fixture)
        assert len(digest(fixture)) == 64


def test_plan1_canonical_json_helpers_are_deterministic() -> None:
    helpers: list[tuple[object, Callable[[object], str]]] = [
        (
            valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1(),
            canonical_doc_runtime_actual_implementation_plan_surface_ref_json_v1,
        ),
        (
            valid_parser_actual_implementation_plan_ref_fixture_v1(),
            canonical_parser_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_partition_actual_implementation_plan_ref_fixture_v1(),
            canonical_partition_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_ocr_actual_implementation_plan_ref_fixture_v1(),
            canonical_ocr_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_vlm_actual_implementation_plan_ref_fixture_v1(),
            canonical_vlm_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_provider_model_actual_implementation_plan_ref_fixture_v1(),
            canonical_provider_model_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_output_actual_implementation_plan_ref_fixture_v1(),
            canonical_output_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_benchmark_actual_implementation_plan_ref_fixture_v1(),
            canonical_benchmark_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_runtime_handoff_actual_implementation_plan_ref_fixture_v1(),
            canonical_runtime_handoff_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_api_and_shell_actual_implementation_plan_ref_fixture_v1(),
            canonical_api_and_shell_actual_implementation_plan_ref_json_v1,
        ),
        (
            valid_doc_runtime_actual_implementation_plan_release_gate_ref_fixture_v1(),
            canonical_doc_runtime_actual_implementation_plan_release_gate_ref_json_v1,
        ),
        (
            valid_doc_runtime_actual_implementation_plan_gate_fixture_v1(),
            canonical_doc_runtime_actual_implementation_plan_gate_json_v1,
        ),
        (
            valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1(),
            canonical_doc_runtime_actual_implementation_plan_boundary_set_json_v1,
        ),
    ]
    for fixture, canonical in helpers:
        assert canonical(fixture) == canonical(deepcopy(fixture))


def test_plan1_fixtures_validate_and_are_refs_only_false_only() -> None:
    boundary = validate_doc_runtime_actual_implementation_plan_boundary_set_v1(
        valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1()
    )
    gate = validate_doc_runtime_actual_implementation_plan_gate_v1(
        valid_doc_runtime_actual_implementation_plan_gate_fixture_v1()
    )
    assert set(boundary) == {
        "schema_version",
        "surface_refs",
        "parser_actual_implementation_plans",
        "partition_actual_implementation_plans",
        "ocr_actual_implementation_plans",
        "vlm_actual_implementation_plans",
        "provider_model_actual_implementation_plans",
        "output_actual_implementation_plans",
        "benchmark_actual_implementation_plans",
        "runtime_handoff_actual_implementation_plans",
        "api_and_shell_actual_implementation_plans",
        "release_gates",
        "gates",
    }
    gate_mapping = cast("Mapping[str, object]", gate)
    for field in _FALSE_ONLY_GATES:
        assert gate_mapping[field] is False, field


@pytest.mark.parametrize("field", sorted(_FALSE_ONLY_GATES))
def test_plan1_false_only_gates_reject_true(field: str) -> None:
    _assert_rejects_field(field)


@pytest.mark.parametrize("value", sorted(_FORBIDDEN_POSITIVE_VALUES))
def test_plan1_forbidden_positive_values_are_rejected(value: str) -> None:
    surface = dict(valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1())
    surface["metadata"] = {"claim": value}
    with pytest.raises(ValueError):
        validate_doc_runtime_actual_implementation_plan_surface_ref_v1(surface)


@pytest.mark.parametrize("field", sorted(_FORBIDDEN_MATERIAL_FIELDS))
def test_plan1_forbidden_material_fields_are_rejected(field: str) -> None:
    _assert_rejects_field(field)


def test_plan1_sources_do_not_import_runtime_provider_or_cloud_packages() -> None:
    for path in (_CONTRACTS_PATH, _FIXTURES_PATH, _CONTRACT_TEST_PATH, _FIXTURE_TEST_PATH):
        with open(path, encoding="utf-8") as file:
            tree = ast.parse(file.read())
        imports = {
            alias.name.split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        }
        imports.update(
            node.module.split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module is not None
        )
        assert imports.isdisjoint(_FORBIDDEN_IMPORTS), path


def test_plan1_report_and_planning_gate_report_consistency() -> None:
    report = _read_json(_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN1"
    assert report["baseline_sha"] == "0ba13f6b97300057105bd743cced2601c1951659"
    assert report["task_type"] == "zephyr_core_doc_runtime_actual_implementation_plan_boundary"
    assert report["latest_completed_phase"] == (
        "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLANNING-GATE"
    )
    for key in _REPORT_TRUE_FLAGS:
        assert report[key] is True, key
    for key in _RUNTIME_FALSE_FLAGS:
        assert report[key] is False, key
    assert report["ideal_kernel_route_health"] == "healthy"
    assert report["followups"] == ["P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN-QA1"]

    gate_report = _read_json(_GATE_REPORT_PATH)
    assert gate_report["selected_next_route_decision"] == "requires_actual_implementation_plan1"
    assert gate_report["actual_implementation_not_approved"] is True
    assert gate_report["actual_implementation_not_started"] is True
    assert gate_report["runtime_enablement_not_approved"] is True
    for key in _RUNTIME_FALSE_FLAGS:
        assert gate_report[key] is False, key
    assert gate_report["ideal_kernel_route_health"] == "healthy"


def test_runtime_absence_and_package_dependency_invariants() -> None:
    assert not os.path.exists("packages/zephyr-ocr")
    for path in (
        "packages/zephyr-core/src/zephyr_core/doc_runtime",
        "packages/zephyr-core/src/zephyr_core/document_runtime",
        "packages/zephyr-core/src/zephyr_core/parser_runtime",
        "packages/zephyr-core/src/zephyr_core/partition_runtime",
        "packages/zephyr-core/src/zephyr_core/unstructured_runtime",
        "packages/zephyr-core/src/zephyr_core/ocr_runtime",
        "packages/zephyr-core/src/zephyr_core/" + _PADDLE_PREFIX + "ocr_runtime",
        "packages/zephyr-core/src/zephyr_core/vlm_runtime",
        "packages/zephyr-core/src/zephyr_core/local_document_vlm_runtime",
        "packages/zephyr-core/src/zephyr_core/provider_runtime",
        "packages/zephyr-core/src/zephyr_core/model_runtime",
        "packages/zephyr-core/src/zephyr_core/gpu_runtime",
        "packages/zephyr-core/src/zephyr_core/hybrid_worker_runtime",
        "packages/zephyr-core/src/zephyr_core/public_api_runtime",
        "packages/zephyr-core/src/zephyr_core/api_runtime",
        "packages/zephyr-core/src/zephyr_core/shell_runtime",
        "packages/zephyr-core/src/zephyr_core/benchmark_runtime",
        "packages/zephyr-core/src/zephyr_core/benchmark_runner",
    ):
        assert not os.path.exists(path), path
    with open(_VLM_PYPROJECT_PATH, "rb") as file:
        vlm_pyproject = tomllib.load(file)
    assert vlm_pyproject["project"]["dependencies"] == []
    source_names = {
        name
        for name in os.listdir(_VLM_SOURCE_ROOT)
        if name != "__pycache__" and not name.endswith(".egg-info")
    }
    assert source_names == {"__init__.py", "py.typed", "runtime.py"}
    with open(_VLM_RUNTIME_PATH, encoding="utf-8") as file:
        runtime_text = file.read()
    assert 'RUNTIME_SKELETON_STATUS: Final[str] = "skeleton_only"' in runtime_text
    assert "RUNTIME_READY: Final[bool] = False" in runtime_text
    assert "PROVIDER_CALL_AVAILABLE: Final[bool] = False" in runtime_text


def test_plan1_report_has_no_forbidden_material_keys_or_positive_runtime_claims() -> None:
    report = _read_json(_REPORT_PATH)
    gate_report = _read_json(_GATE_REPORT_PATH)
    string_values = {
        value
        for artifact in (report, gate_report)
        for value in _walk(artifact)
        if isinstance(value, str)
    }
    assert string_values.isdisjoint(_FORBIDDEN_POSITIVE_VALUES)
    mapping_keys = {
        key for artifact in (report, gate_report) for key in _walk(artifact) if isinstance(key, str)
    }
    assert mapping_keys.isdisjoint(_FORBIDDEN_MATERIAL_FIELDS)
