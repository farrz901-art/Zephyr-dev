from __future__ import annotations

import ast
from collections.abc import Callable
from copy import deepcopy

import pytest

from zephyr_core.contracts.v2 import (
    DOC_RUNTIME_READINESS_PLAN_SCHEMA_VERSION,
)
from zephyr_core.contracts.v2.doc_runtime_readiness_plan_contracts import (
    canonical_doc_orchestration_readiness_handoff_ref_json_v1,
    canonical_doc_runtime_readiness_boundary_set_json_v1,
    canonical_doc_runtime_readiness_gate_json_v1,
    canonical_doc_runtime_readiness_release_gate_ref_json_v1,
    canonical_doc_runtime_readiness_surface_ref_json_v1,
    canonical_it_stream_sync_readiness_handoff_ref_json_v1,
    canonical_job_worker_status_readiness_handoff_ref_json_v1,
    canonical_ocr_readiness_review_ref_json_v1,
    canonical_parser_readiness_review_ref_json_v1,
    canonical_partition_readiness_review_ref_json_v1,
    canonical_provider_model_readiness_review_ref_json_v1,
    canonical_public_output_readiness_review_ref_json_v1,
    canonical_route_capability_readiness_handoff_ref_json_v1,
    canonical_source_destination_readiness_handoff_ref_json_v1,
    canonical_vlm_readiness_review_ref_json_v1,
    sha256_doc_orchestration_readiness_handoff_ref_v1,
    sha256_doc_runtime_readiness_boundary_set_v1,
    sha256_doc_runtime_readiness_gate_v1,
    sha256_doc_runtime_readiness_release_gate_ref_v1,
    sha256_doc_runtime_readiness_surface_ref_v1,
    sha256_it_stream_sync_readiness_handoff_ref_v1,
    sha256_job_worker_status_readiness_handoff_ref_v1,
    sha256_ocr_readiness_review_ref_v1,
    sha256_parser_readiness_review_ref_v1,
    sha256_partition_readiness_review_ref_v1,
    sha256_provider_model_readiness_review_ref_v1,
    sha256_public_output_readiness_review_ref_v1,
    sha256_route_capability_readiness_handoff_ref_v1,
    sha256_source_destination_readiness_handoff_ref_v1,
    sha256_vlm_readiness_review_ref_v1,
    validate_doc_orchestration_readiness_handoff_ref_v1,
    validate_doc_runtime_readiness_boundary_set_v1,
    validate_doc_runtime_readiness_gate_v1,
    validate_doc_runtime_readiness_release_gate_ref_v1,
    validate_doc_runtime_readiness_surface_ref_v1,
    validate_it_stream_sync_readiness_handoff_ref_v1,
    validate_job_worker_status_readiness_handoff_ref_v1,
    validate_ocr_readiness_review_ref_v1,
    validate_parser_readiness_review_ref_v1,
    validate_partition_readiness_review_ref_v1,
    validate_provider_model_readiness_review_ref_v1,
    validate_public_output_readiness_review_ref_v1,
    validate_route_capability_readiness_handoff_ref_v1,
    validate_source_destination_readiness_handoff_ref_v1,
    validate_vlm_readiness_review_ref_v1,
)
from zephyr_core.contracts.v2.doc_runtime_readiness_plan_fixtures import (
    valid_doc_orchestration_readiness_handoff_ref_fixture_v1,
    valid_doc_runtime_readiness_boundary_set_fixture_v1,
    valid_doc_runtime_readiness_gate_fixture_v1,
    valid_doc_runtime_readiness_release_gate_ref_fixture_v1,
    valid_doc_runtime_readiness_surface_ref_fixture_v1,
    valid_it_stream_sync_readiness_handoff_ref_fixture_v1,
    valid_job_worker_status_readiness_handoff_ref_fixture_v1,
    valid_ocr_readiness_review_ref_fixture_v1,
    valid_parser_readiness_review_ref_fixture_v1,
    valid_partition_readiness_review_ref_fixture_v1,
    valid_provider_model_readiness_review_ref_fixture_v1,
    valid_public_output_readiness_review_ref_fixture_v1,
    valid_route_capability_readiness_handoff_ref_fixture_v1,
    valid_source_destination_readiness_handoff_ref_fixture_v1,
    valid_vlm_readiness_review_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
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
    "benchmark_runner_allowed",
    "dataset_access_allowed",
    "scoring_allowed",
    "measurement_allowed",
    "dependency_install_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
]
_MATERIAL_FIELDS = [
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
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
]
_FORBIDDEN_READINESS_VALUES = [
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
    "document_runtime_ready",
    "parser_ready",
    "ocr_ready",
    "vlm_ready",
    "provider_ready",
    "model_ready",
    "gpu_ready",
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
    "flask",
    "django",
    "starlette",
    "graphene",
    "strawberry",
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "openai",
    "anthropic",
    "google.cloud",
}
_TEST_PATHS = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/doc_runtime_readiness_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/doc_runtime_readiness_plan_fixtures.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_readiness_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_readiness_plan_fixtures.py",
)


def _gate_payload() -> dict[str, object]:
    return dict(valid_doc_runtime_readiness_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return dict(valid_doc_runtime_readiness_boundary_set_fixture_v1())


_VALIDATORS_AND_PAYLOADS: tuple[tuple[Callable[[object], object], dict[str, object]], ...] = (
    (
        validate_doc_runtime_readiness_surface_ref_v1,
        dict(valid_doc_runtime_readiness_surface_ref_fixture_v1()),
    ),
    (validate_parser_readiness_review_ref_v1, dict(valid_parser_readiness_review_ref_fixture_v1())),
    (
        validate_partition_readiness_review_ref_v1,
        dict(valid_partition_readiness_review_ref_fixture_v1()),
    ),
    (validate_ocr_readiness_review_ref_v1, dict(valid_ocr_readiness_review_ref_fixture_v1())),
    (validate_vlm_readiness_review_ref_v1, dict(valid_vlm_readiness_review_ref_fixture_v1())),
    (
        validate_provider_model_readiness_review_ref_v1,
        dict(valid_provider_model_readiness_review_ref_fixture_v1()),
    ),
    (
        validate_route_capability_readiness_handoff_ref_v1,
        dict(valid_route_capability_readiness_handoff_ref_fixture_v1()),
    ),
    (
        validate_doc_orchestration_readiness_handoff_ref_v1,
        dict(valid_doc_orchestration_readiness_handoff_ref_fixture_v1()),
    ),
    (
        validate_job_worker_status_readiness_handoff_ref_v1,
        dict(valid_job_worker_status_readiness_handoff_ref_fixture_v1()),
    ),
    (
        validate_source_destination_readiness_handoff_ref_v1,
        dict(valid_source_destination_readiness_handoff_ref_fixture_v1()),
    ),
    (
        validate_it_stream_sync_readiness_handoff_ref_v1,
        dict(valid_it_stream_sync_readiness_handoff_ref_fixture_v1()),
    ),
    (
        validate_public_output_readiness_review_ref_v1,
        dict(valid_public_output_readiness_review_ref_fixture_v1()),
    ),
    (
        validate_doc_runtime_readiness_release_gate_ref_v1,
        dict(valid_doc_runtime_readiness_release_gate_ref_fixture_v1()),
    ),
    (validate_doc_runtime_readiness_gate_v1, _gate_payload()),
    (validate_doc_runtime_readiness_boundary_set_v1, _boundary_payload()),
)
_CANONICAL_AND_SHA: tuple[tuple[Callable[[object], str], Callable[[object], str], object], ...] = (
    (
        canonical_doc_runtime_readiness_surface_ref_json_v1,
        sha256_doc_runtime_readiness_surface_ref_v1,
        valid_doc_runtime_readiness_surface_ref_fixture_v1(),
    ),
    (
        canonical_parser_readiness_review_ref_json_v1,
        sha256_parser_readiness_review_ref_v1,
        valid_parser_readiness_review_ref_fixture_v1(),
    ),
    (
        canonical_partition_readiness_review_ref_json_v1,
        sha256_partition_readiness_review_ref_v1,
        valid_partition_readiness_review_ref_fixture_v1(),
    ),
    (
        canonical_ocr_readiness_review_ref_json_v1,
        sha256_ocr_readiness_review_ref_v1,
        valid_ocr_readiness_review_ref_fixture_v1(),
    ),
    (
        canonical_vlm_readiness_review_ref_json_v1,
        sha256_vlm_readiness_review_ref_v1,
        valid_vlm_readiness_review_ref_fixture_v1(),
    ),
    (
        canonical_provider_model_readiness_review_ref_json_v1,
        sha256_provider_model_readiness_review_ref_v1,
        valid_provider_model_readiness_review_ref_fixture_v1(),
    ),
    (
        canonical_route_capability_readiness_handoff_ref_json_v1,
        sha256_route_capability_readiness_handoff_ref_v1,
        valid_route_capability_readiness_handoff_ref_fixture_v1(),
    ),
    (
        canonical_doc_orchestration_readiness_handoff_ref_json_v1,
        sha256_doc_orchestration_readiness_handoff_ref_v1,
        valid_doc_orchestration_readiness_handoff_ref_fixture_v1(),
    ),
    (
        canonical_job_worker_status_readiness_handoff_ref_json_v1,
        sha256_job_worker_status_readiness_handoff_ref_v1,
        valid_job_worker_status_readiness_handoff_ref_fixture_v1(),
    ),
    (
        canonical_source_destination_readiness_handoff_ref_json_v1,
        sha256_source_destination_readiness_handoff_ref_v1,
        valid_source_destination_readiness_handoff_ref_fixture_v1(),
    ),
    (
        canonical_it_stream_sync_readiness_handoff_ref_json_v1,
        sha256_it_stream_sync_readiness_handoff_ref_v1,
        valid_it_stream_sync_readiness_handoff_ref_fixture_v1(),
    ),
    (
        canonical_public_output_readiness_review_ref_json_v1,
        sha256_public_output_readiness_review_ref_v1,
        valid_public_output_readiness_review_ref_fixture_v1(),
    ),
    (
        canonical_doc_runtime_readiness_release_gate_ref_json_v1,
        sha256_doc_runtime_readiness_release_gate_ref_v1,
        valid_doc_runtime_readiness_release_gate_ref_fixture_v1(),
    ),
    (
        canonical_doc_runtime_readiness_gate_json_v1,
        sha256_doc_runtime_readiness_gate_v1,
        valid_doc_runtime_readiness_gate_fixture_v1(),
    ),
    (
        canonical_doc_runtime_readiness_boundary_set_json_v1,
        sha256_doc_runtime_readiness_boundary_set_v1,
        valid_doc_runtime_readiness_boundary_set_fixture_v1(),
    ),
)


@pytest.mark.parametrize(("validator", "payload"), _VALIDATORS_AND_PAYLOADS)
def test_valid_doc_runtime_readiness_plan_fixtures_validate(
    validator: Callable[[object], object], payload: dict[str, object]
) -> None:
    assert validator(payload)


@pytest.mark.parametrize(("canonical", "sha256", "payload"), _CANONICAL_AND_SHA)
def test_doc_runtime_readiness_plan_canonical_json_and_sha_are_deterministic(
    canonical: Callable[[object], str],
    sha256: Callable[[object], str],
    payload: object,
) -> None:
    first_json = canonical(payload)
    second_json = canonical(deepcopy(payload))
    assert first_json == second_json
    assert sha256(payload) == sha256(deepcopy(payload))
    assert len(sha256(payload)) == 64


def test_doc_runtime_readiness_boundary_schema_version_exports() -> None:
    boundary = validate_doc_runtime_readiness_boundary_set_v1(_boundary_payload())
    assert boundary["schema_version"] == DOC_RUNTIME_READINESS_PLAN_SCHEMA_VERSION


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_doc_runtime_readiness_false_only_gates_reject_true(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True
    with pytest.raises(ValueError, match="must be false"):
        validate_doc_runtime_readiness_gate_v1(payload)


def test_doc_runtime_readiness_prerequisite_satisfied_rejects_true() -> None:
    payload = _gate_payload()
    payload["prerequisite_satisfied"] = True
    with pytest.raises(ValueError, match="prerequisite_satisfied"):
        validate_doc_runtime_readiness_gate_v1(payload)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("surface_kind", "provider_runtime_surface"),
        ("entity_kind", "runtime_document_state"),
        ("capability_kind", "provider_runtime_enabled"),
        ("projection_kind", "runtime_payload_projection"),
        ("state_kind", "ready"),
        ("decision_kind", "approved"),
        ("review_status", "release_ready"),
    ],
)
def test_doc_runtime_readiness_unsupported_kinds_and_readiness_values_rejected(
    field: str, value: str
) -> None:
    payload = dict(valid_parser_readiness_review_ref_fixture_v1())
    payload[field] = value
    with pytest.raises(ValueError):
        validate_parser_readiness_review_ref_v1(payload)


@pytest.mark.parametrize("value", _FORBIDDEN_READINESS_VALUES)
def test_doc_runtime_readiness_forbidden_readiness_decisions_rejected(value: str) -> None:
    payload = _gate_payload()
    payload["decision_kind"] = value
    with pytest.raises(ValueError):
        validate_doc_runtime_readiness_gate_v1(payload)


@pytest.mark.parametrize("field", _MATERIAL_FIELDS)
def test_doc_runtime_readiness_forbidden_material_fields_rejected(field: str) -> None:
    payload = dict(valid_doc_runtime_readiness_surface_ref_fixture_v1())
    payload["metadata"] = {"nested": {field: "forbidden"}}
    with pytest.raises(ValueError, match="forbidden material field"):
        validate_doc_runtime_readiness_surface_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "surface_refs",
        "parser_readiness_reviews",
        "partition_readiness_reviews",
        "ocr_readiness_reviews",
        "vlm_readiness_reviews",
        "provider_model_readiness_reviews",
        "route_capability_handoffs",
        "doc_orchestration_handoffs",
        "job_worker_status_handoffs",
        "source_destination_handoffs",
        "it_stream_sync_handoffs",
        "public_output_reviews",
        "release_gates",
        "gates",
    ],
)
def test_doc_runtime_readiness_boundary_requires_each_ref_category(field: str) -> None:
    payload = _boundary_payload()
    payload[field] = []
    with pytest.raises(ValueError, match="must not be empty"):
        validate_doc_runtime_readiness_boundary_set_v1(payload)


def test_doc_runtime_readiness_gate_requires_all_prerequisite_refs() -> None:
    payload = _gate_payload()
    payload["prerequisite_refs"] = ["p6k_job_worker_public_status_qa1_ref"]
    with pytest.raises(ValueError, match="missing prerequisite refs"):
        validate_doc_runtime_readiness_gate_v1(payload)


def test_doc_runtime_readiness_duplicate_refs_rejected() -> None:
    payload = _gate_payload()
    payload["parser_readiness_review_refs"] = [
        "parser_readiness_review_ref",
        "parser_readiness_review_ref",
    ]
    with pytest.raises(ValueError, match="duplicate refs"):
        validate_doc_runtime_readiness_gate_v1(payload)


def test_doc_runtime_readiness_rejects_paths_urls_credentials_and_raw_payloads() -> None:
    payload = dict(valid_parser_readiness_review_ref_fixture_v1())
    payload["parser_readiness_review_ref"] = "https://example.invalid/parser"
    with pytest.raises(ValueError):
        validate_parser_readiness_review_ref_v1(payload)
    payload = dict(valid_parser_readiness_review_ref_fixture_v1())
    payload["api_key"] = "secret"
    with pytest.raises(ValueError, match="forbidden material field"):
        validate_parser_readiness_review_ref_v1(payload)


def test_doc_runtime_readiness_contracts_import_no_runtime_or_provider_modules() -> None:
    for path in _TEST_PATHS:
        tree = ast.parse(open(path, encoding="utf-8").read())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name not in _FORBIDDEN_IMPORTS
            if isinstance(node, ast.ImportFrom) and node.module is not None:
                assert node.module not in _FORBIDDEN_IMPORTS
