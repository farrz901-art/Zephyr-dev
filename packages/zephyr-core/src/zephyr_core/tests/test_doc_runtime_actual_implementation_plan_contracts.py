from __future__ import annotations

import ast
from collections.abc import Callable, Sequence
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2 import DOC_RUNTIME_ACTUAL_IMPLEMENTATION_PLAN_SCHEMA_VERSION
from zephyr_core.contracts.v2.doc_runtime_actual_implementation_plan_contracts import (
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

_FALSE_ONLY_FIELDS = [
    "actual_implementation_allowed",
    "actual_implementation_started",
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
]
_REQUIRED_PREREQUISITES = {
    "p6k_doc_runtime_actual_implementation_planning_gate_ref",
    "p6k_doc_runtime_implementation_lock_qa1_ref",
    "p6k_doc_runtime_implementation_lock1_manifest_ref",
    "p6k_doc_runtime_implementation_qa1_ref",
    "p6k_doc_runtime_implementation1_matrix_ref",
    "p6k_doc_runtime_implementation_plan_qa1_ref",
    "p6k_doc_runtime_implementation_plan1_contract_ref",
    "p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_ref",
    "p6k_doc_runtime_readiness_lock_qa1_ref",
    "p6k_doc_runtime_readiness_lock1_manifest_ref",
}
_BOUNDARY_COLLECTIONS = [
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
]
_MATERIAL_FIELDS = [
    "actual_implementation_payload",
    "implementation_payload",
    "runtime_design_payload",
    "document_runtime_payload",
    "parser_runtime_payload",
    "partition_runtime_payload",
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
    "Machine Evidence",
    "payload",
    "body",
    "data",
]
_POSITIVE_VALUES = [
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
]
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


def _boundary() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        deepcopy(valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1()),
    )


def test_doc_runtime_actual_implementation_plan_valid_fixtures_validate() -> None:
    assert DOC_RUNTIME_ACTUAL_IMPLEMENTATION_PLAN_SCHEMA_VERSION == 1
    validate_doc_runtime_actual_implementation_plan_surface_ref_v1(
        valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1()
    )
    validate_parser_actual_implementation_plan_ref_v1(
        valid_parser_actual_implementation_plan_ref_fixture_v1()
    )
    validate_partition_actual_implementation_plan_ref_v1(
        valid_partition_actual_implementation_plan_ref_fixture_v1()
    )
    validate_ocr_actual_implementation_plan_ref_v1(
        valid_ocr_actual_implementation_plan_ref_fixture_v1()
    )
    validate_vlm_actual_implementation_plan_ref_v1(
        valid_vlm_actual_implementation_plan_ref_fixture_v1()
    )
    validate_provider_model_actual_implementation_plan_ref_v1(
        valid_provider_model_actual_implementation_plan_ref_fixture_v1()
    )
    validate_output_actual_implementation_plan_ref_v1(
        valid_output_actual_implementation_plan_ref_fixture_v1()
    )
    validate_benchmark_actual_implementation_plan_ref_v1(
        valid_benchmark_actual_implementation_plan_ref_fixture_v1()
    )
    validate_runtime_handoff_actual_implementation_plan_ref_v1(
        valid_runtime_handoff_actual_implementation_plan_ref_fixture_v1()
    )
    validate_api_and_shell_actual_implementation_plan_ref_v1(
        valid_api_and_shell_actual_implementation_plan_ref_fixture_v1()
    )
    validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1(
        valid_doc_runtime_actual_implementation_plan_release_gate_ref_fixture_v1()
    )
    validate_doc_runtime_actual_implementation_plan_gate_v1(
        valid_doc_runtime_actual_implementation_plan_gate_fixture_v1()
    )
    validate_doc_runtime_actual_implementation_plan_boundary_set_v1(_boundary())


def test_canonical_json_and_sha256_are_deterministic() -> None:
    fixtures_and_helpers: list[tuple[object, Callable[[object], str], Callable[[object], str]]] = [
        (
            valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1(),
            canonical_doc_runtime_actual_implementation_plan_surface_ref_json_v1,
            sha256_doc_runtime_actual_implementation_plan_surface_ref_v1,
        ),
        (
            valid_parser_actual_implementation_plan_ref_fixture_v1(),
            canonical_parser_actual_implementation_plan_ref_json_v1,
            sha256_parser_actual_implementation_plan_ref_v1,
        ),
        (
            valid_partition_actual_implementation_plan_ref_fixture_v1(),
            canonical_partition_actual_implementation_plan_ref_json_v1,
            sha256_partition_actual_implementation_plan_ref_v1,
        ),
        (
            valid_ocr_actual_implementation_plan_ref_fixture_v1(),
            canonical_ocr_actual_implementation_plan_ref_json_v1,
            sha256_ocr_actual_implementation_plan_ref_v1,
        ),
        (
            valid_vlm_actual_implementation_plan_ref_fixture_v1(),
            canonical_vlm_actual_implementation_plan_ref_json_v1,
            sha256_vlm_actual_implementation_plan_ref_v1,
        ),
        (
            valid_provider_model_actual_implementation_plan_ref_fixture_v1(),
            canonical_provider_model_actual_implementation_plan_ref_json_v1,
            sha256_provider_model_actual_implementation_plan_ref_v1,
        ),
        (
            valid_output_actual_implementation_plan_ref_fixture_v1(),
            canonical_output_actual_implementation_plan_ref_json_v1,
            sha256_output_actual_implementation_plan_ref_v1,
        ),
        (
            valid_benchmark_actual_implementation_plan_ref_fixture_v1(),
            canonical_benchmark_actual_implementation_plan_ref_json_v1,
            sha256_benchmark_actual_implementation_plan_ref_v1,
        ),
        (
            valid_runtime_handoff_actual_implementation_plan_ref_fixture_v1(),
            canonical_runtime_handoff_actual_implementation_plan_ref_json_v1,
            sha256_runtime_handoff_actual_implementation_plan_ref_v1,
        ),
        (
            valid_api_and_shell_actual_implementation_plan_ref_fixture_v1(),
            canonical_api_and_shell_actual_implementation_plan_ref_json_v1,
            sha256_api_and_shell_actual_implementation_plan_ref_v1,
        ),
        (
            valid_doc_runtime_actual_implementation_plan_release_gate_ref_fixture_v1(),
            canonical_doc_runtime_actual_implementation_plan_release_gate_ref_json_v1,
            sha256_doc_runtime_actual_implementation_plan_release_gate_ref_v1,
        ),
        (
            valid_doc_runtime_actual_implementation_plan_gate_fixture_v1(),
            canonical_doc_runtime_actual_implementation_plan_gate_json_v1,
            sha256_doc_runtime_actual_implementation_plan_gate_v1,
        ),
        (
            _boundary(),
            canonical_doc_runtime_actual_implementation_plan_boundary_set_json_v1,
            sha256_doc_runtime_actual_implementation_plan_boundary_set_v1,
        ),
    ]
    for fixture, canonical, digest in fixtures_and_helpers:
        assert canonical(fixture) == canonical(deepcopy(fixture))
        assert digest(fixture) == digest(deepcopy(fixture))
        assert len(digest(fixture)) == 64


def test_duplicate_refs_are_rejected() -> None:
    boundary = _boundary()
    boundary["surface_refs"] = [
        valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1(),
        valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1(),
    ]
    with pytest.raises(ValueError, match="duplicate refs"):
        validate_doc_runtime_actual_implementation_plan_boundary_set_v1(boundary)


@pytest.mark.parametrize("collection", _BOUNDARY_COLLECTIONS)
def test_missing_required_boundary_collections_are_rejected(collection: str) -> None:
    boundary = _boundary()
    del boundary[collection]
    with pytest.raises(ValueError, match="missing fields"):
        validate_doc_runtime_actual_implementation_plan_boundary_set_v1(boundary)


@pytest.mark.parametrize("missing_ref", sorted(_REQUIRED_PREREQUISITES))
def test_missing_required_prerequisite_refs_are_rejected(missing_ref: str) -> None:
    gate = dict(valid_doc_runtime_actual_implementation_plan_gate_fixture_v1())
    refs = cast("Sequence[str]", gate["prerequisite_refs"])
    gate["prerequisite_refs"] = [ref for ref in refs if ref != missing_ref]
    with pytest.raises(ValueError, match="missing prerequisite refs"):
        validate_doc_runtime_actual_implementation_plan_gate_v1(gate)


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_every_false_only_gate_rejects_true(field: str) -> None:
    gate = dict(valid_doc_runtime_actual_implementation_plan_gate_fixture_v1())
    gate[field] = True
    with pytest.raises(ValueError, match="must be false"):
        validate_doc_runtime_actual_implementation_plan_gate_v1(gate)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("surface_kind", "runtime_surface"),
        ("entity_kind", "provider_runtime_ref"),
        ("capability_kind", "runtime_capability"),
        ("projection_kind", "payload_projection"),
        ("state_kind", "runtime_ready"),
        ("decision_kind", "approved"),
        ("review_status", "ready"),
    ],
)
def test_unsupported_or_positive_literal_values_are_rejected(field: str, value: str) -> None:
    surface = dict(valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1())
    surface[field] = value
    with pytest.raises(ValueError):
        validate_doc_runtime_actual_implementation_plan_surface_ref_v1(surface)


@pytest.mark.parametrize("value", _POSITIVE_VALUES)
def test_forbidden_positive_actual_implementation_claims_are_rejected(value: str) -> None:
    surface = dict(valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1())
    surface["metadata"] = {"claim": value}
    with pytest.raises(ValueError):
        validate_doc_runtime_actual_implementation_plan_surface_ref_v1(surface)


@pytest.mark.parametrize("field", _MATERIAL_FIELDS)
def test_forbidden_material_fields_are_rejected(field: str) -> None:
    gate = dict(valid_doc_runtime_actual_implementation_plan_gate_fixture_v1())
    gate[field] = "material"
    with pytest.raises(ValueError):
        validate_doc_runtime_actual_implementation_plan_gate_v1(gate)


@pytest.mark.parametrize(
    "field",
    [
        "credential",
        "api_key",
        "token",
        "secret",
        "endpoint_url",
        "download_url",
        "clone_url",
        "file_path",
        "local_path",
    ],
)
def test_credentials_urls_and_paths_are_rejected(field: str) -> None:
    surface = dict(valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1())
    surface[field] = "https://example.invalid/material"
    with pytest.raises(ValueError):
        validate_doc_runtime_actual_implementation_plan_surface_ref_v1(surface)


def test_no_forbidden_runtime_or_provider_imports() -> None:
    for path in (
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "doc_runtime_actual_implementation_plan_contracts.py",
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "doc_runtime_actual_implementation_plan_fixtures.py",
    ):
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
        assert imports.isdisjoint(_FORBIDDEN_IMPORTS)
