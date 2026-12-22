from __future__ import annotations

import ast
from collections.abc import Callable
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION,
    JobWorkerPublicStatusBoundarySetV1,
)
from zephyr_core.contracts.v2.job_worker_public_status_plan_contracts import (
    canonical_backpressure_public_status_ref_json_v1,
    canonical_cache_public_status_ref_json_v1,
    canonical_job_public_status_ref_json_v1,
    canonical_job_worker_public_status_boundary_set_json_v1,
    canonical_job_worker_public_status_gate_json_v1,
    canonical_job_worker_public_status_release_gate_ref_json_v1,
    canonical_job_worker_public_status_surface_ref_json_v1,
    canonical_job_worker_status_manifest_ref_json_v1,
    canonical_job_worker_status_projection_ref_json_v1,
    canonical_pipeline_public_status_ref_json_v1,
    canonical_retry_dlq_public_status_review_ref_json_v1,
    canonical_worker_public_status_ref_json_v1,
    sha256_backpressure_public_status_ref_v1,
    sha256_cache_public_status_ref_v1,
    sha256_job_public_status_ref_v1,
    sha256_job_worker_public_status_boundary_set_v1,
    sha256_job_worker_public_status_gate_v1,
    sha256_job_worker_public_status_release_gate_ref_v1,
    sha256_job_worker_public_status_surface_ref_v1,
    sha256_job_worker_status_manifest_ref_v1,
    sha256_job_worker_status_projection_ref_v1,
    sha256_pipeline_public_status_ref_v1,
    sha256_retry_dlq_public_status_review_ref_v1,
    sha256_worker_public_status_ref_v1,
    validate_backpressure_public_status_ref_v1,
    validate_cache_public_status_ref_v1,
    validate_job_public_status_ref_v1,
    validate_job_worker_public_status_boundary_set_v1,
    validate_job_worker_public_status_gate_v1,
    validate_job_worker_public_status_release_gate_ref_v1,
    validate_job_worker_public_status_surface_ref_v1,
    validate_job_worker_status_manifest_ref_v1,
    validate_job_worker_status_projection_ref_v1,
    validate_pipeline_public_status_ref_v1,
    validate_retry_dlq_public_status_review_ref_v1,
    validate_worker_public_status_ref_v1,
)
from zephyr_core.contracts.v2.job_worker_public_status_plan_fixtures import (
    valid_backpressure_public_status_ref_fixture_v1,
    valid_cache_public_status_ref_fixture_v1,
    valid_job_public_status_ref_fixture_v1,
    valid_job_worker_public_status_boundary_set_fixture_v1,
    valid_job_worker_public_status_gate_fixture_v1,
    valid_job_worker_public_status_release_gate_ref_fixture_v1,
    valid_job_worker_public_status_surface_ref_fixture_v1,
    valid_job_worker_status_manifest_ref_fixture_v1,
    valid_job_worker_status_projection_ref_fixture_v1,
    valid_pipeline_public_status_ref_fixture_v1,
    valid_retry_dlq_public_status_review_ref_fixture_v1,
    valid_worker_public_status_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
    "pipeline_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "worker_pool_runtime_allowed",
    "queue_runtime_allowed",
    "scheduler_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "retry_executor_allowed",
    "replay_executor_allowed",
    "dlq_runtime_allowed",
    "visibility_timeout_runtime_allowed",
    "it_stream_runtime_allowed",
    "sync_runtime_allowed",
    "stream_processor_allowed",
    "event_bus_allowed",
    "message_queue_allowed",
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
    "route_runtime_allowed",
    "orchestration_runtime_allowed",
    "production_acceptance_runtime_allowed",
    "benchmark_runner_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
]
_MATERIAL_FIELDS = [
    "pipeline_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "worker_pool_payload",
    "queue_runtime_payload",
    "scheduler_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "retry_executor_payload",
    "replay_executor_payload",
    "dlq_payload",
    "visibility_timeout_payload",
    "runtime_status_payload",
    "heartbeat_payload",
    "it_stream_runtime_payload",
    "sync_runtime_payload",
    "stream_processor_payload",
    "event_bus_payload",
    "message_queue_payload",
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
    "api_key",
    "token",
    "secret",
    "credential",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "source_document_payload",
    "destination_artifact_payload",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "model_output",
    "provider_response",
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "route_execution_payload",
    "orchestration_runtime_config",
    "production_acceptance_runtime_payload",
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
    "packages/zephyr-core/src/zephyr_core/tests/test_job_worker_public_status_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_job_worker_public_status_plan_fixtures.py",
)


def _surface_payload() -> dict[str, object]:
    return dict(valid_job_worker_public_status_surface_ref_fixture_v1())


def _pipeline_payload() -> dict[str, object]:
    return dict(valid_pipeline_public_status_ref_fixture_v1())


def _job_payload() -> dict[str, object]:
    return dict(valid_job_public_status_ref_fixture_v1())


def _worker_payload() -> dict[str, object]:
    return dict(valid_worker_public_status_ref_fixture_v1())


def _cache_payload() -> dict[str, object]:
    return dict(valid_cache_public_status_ref_fixture_v1())


def _backpressure_payload() -> dict[str, object]:
    return dict(valid_backpressure_public_status_ref_fixture_v1())


def _retry_dlq_payload() -> dict[str, object]:
    return dict(valid_retry_dlq_public_status_review_ref_fixture_v1())


def _manifest_payload() -> dict[str, object]:
    return dict(valid_job_worker_status_manifest_ref_fixture_v1())


def _projection_payload() -> dict[str, object]:
    return dict(valid_job_worker_status_projection_ref_fixture_v1())


def _release_payload() -> dict[str, object]:
    return dict(valid_job_worker_public_status_release_gate_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_job_worker_public_status_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return dict(valid_job_worker_public_status_boundary_set_fixture_v1())


def test_job_worker_public_status_symbols_exported() -> None:
    assert JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION == 1
    assert JobWorkerPublicStatusBoundarySetV1 is not None


def test_job_worker_public_status_valid_fixtures_validate() -> None:
    assert validate_job_worker_public_status_surface_ref_v1(_surface_payload())["surface_ref"]
    assert validate_pipeline_public_status_ref_v1(_pipeline_payload())["pipeline_status_ref"]
    assert validate_job_public_status_ref_v1(_job_payload())["job_status_ref"]
    assert validate_worker_public_status_ref_v1(_worker_payload())["worker_status_ref"]
    assert validate_cache_public_status_ref_v1(_cache_payload())["cache_status_ref"]
    assert validate_backpressure_public_status_ref_v1(_backpressure_payload())[
        "backpressure_status_ref"
    ]
    assert validate_retry_dlq_public_status_review_ref_v1(_retry_dlq_payload())[
        "retry_dlq_review_ref"
    ]
    assert (
        validate_job_worker_status_manifest_ref_v1(_manifest_payload())["projection_kind"]
        == "manifest_projection"
    )
    assert validate_job_worker_status_projection_ref_v1(_projection_payload())[
        "status_manifest_refs"
    ]
    assert validate_job_worker_public_status_release_gate_ref_v1(_release_payload())[
        "release_gate_kind"
    ]
    assert (
        validate_job_worker_public_status_gate_v1(_gate_payload())["prerequisite_satisfied"]
        is False
    )
    assert validate_job_worker_public_status_boundary_set_v1(_boundary_payload())["gates"]


def test_job_worker_public_status_canonical_json_and_sha256_are_deterministic() -> None:
    cases: list[tuple[dict[str, object], Callable[[object], str], Callable[[object], str]]] = [
        (
            _surface_payload(),
            canonical_job_worker_public_status_surface_ref_json_v1,
            sha256_job_worker_public_status_surface_ref_v1,
        ),
        (
            _pipeline_payload(),
            canonical_pipeline_public_status_ref_json_v1,
            sha256_pipeline_public_status_ref_v1,
        ),
        (_job_payload(), canonical_job_public_status_ref_json_v1, sha256_job_public_status_ref_v1),
        (
            _worker_payload(),
            canonical_worker_public_status_ref_json_v1,
            sha256_worker_public_status_ref_v1,
        ),
        (
            _cache_payload(),
            canonical_cache_public_status_ref_json_v1,
            sha256_cache_public_status_ref_v1,
        ),
        (
            _backpressure_payload(),
            canonical_backpressure_public_status_ref_json_v1,
            sha256_backpressure_public_status_ref_v1,
        ),
        (
            _retry_dlq_payload(),
            canonical_retry_dlq_public_status_review_ref_json_v1,
            sha256_retry_dlq_public_status_review_ref_v1,
        ),
        (
            _manifest_payload(),
            canonical_job_worker_status_manifest_ref_json_v1,
            sha256_job_worker_status_manifest_ref_v1,
        ),
        (
            _projection_payload(),
            canonical_job_worker_status_projection_ref_json_v1,
            sha256_job_worker_status_projection_ref_v1,
        ),
        (
            _release_payload(),
            canonical_job_worker_public_status_release_gate_ref_json_v1,
            sha256_job_worker_public_status_release_gate_ref_v1,
        ),
        (
            _gate_payload(),
            canonical_job_worker_public_status_gate_json_v1,
            sha256_job_worker_public_status_gate_v1,
        ),
        (
            _boundary_payload(),
            canonical_job_worker_public_status_boundary_set_json_v1,
            sha256_job_worker_public_status_boundary_set_v1,
        ),
    ]
    for payload, canonical, digest in cases:
        assert canonical(payload) == canonical(dict(reversed(list(payload.items()))))
        assert digest(payload) == digest(payload)
        assert len(digest(payload)) == 64


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_job_worker_public_status_false_only_gates_reject_true(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True
    with pytest.raises(ValueError, match=field):
        validate_job_worker_public_status_gate_v1(payload)


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("surface_kind", "runtime_surface"),
        ("entity_kind", "worker_state_payload"),
        ("projection_kind", "runtime_projection"),
        ("state_kind", "ready"),
        ("visibility_kind", "public_ready"),
        ("release_gate_kind", "release_ready"),
    ],
)
def test_job_worker_public_status_unsupported_kinds_rejected(field: str, bad_value: str) -> None:
    payload = _release_payload()
    payload[field] = bad_value
    with pytest.raises(ValueError):
        validate_job_worker_public_status_release_gate_ref_v1(payload)


@pytest.mark.parametrize(
    "bad_value",
    [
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
        "job_ready",
        "worker_ready",
        "queue_ready",
        "model_ready",
        "gpu_ready",
        "provider_ready",
    ],
)
def test_job_worker_public_status_positive_readiness_decisions_rejected(
    bad_value: str,
) -> None:
    payload = _surface_payload()
    payload["decision_kind"] = bad_value
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)


@pytest.mark.parametrize("field", _MATERIAL_FIELDS)
def test_job_worker_public_status_material_fields_rejected(field: str) -> None:
    payload = _surface_payload()
    payload[field] = "forbidden"
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)


def test_job_worker_public_status_nested_material_fields_rejected() -> None:
    payload = _surface_payload()
    payload["metadata"] = {"nested": {"job_runtime_payload": "forbidden"}}
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)


def test_job_worker_public_status_url_and_path_refs_rejected() -> None:
    payload = _surface_payload()
    payload["surface_ref"] = "https://example.invalid/status"
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)

    payload = _surface_payload()
    payload["it_stream_public_sync_matrix_ref"] = "C:\\tmp\\matrix.json"
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "surface_refs",
        "pipeline_statuses",
        "job_statuses",
        "worker_statuses",
        "cache_statuses",
        "backpressure_statuses",
        "retry_dlq_reviews",
        "status_manifests",
        "status_projections",
        "release_gates",
        "gates",
    ],
)
def test_job_worker_public_status_missing_boundary_refs_rejected(field: str) -> None:
    payload = _boundary_payload()
    payload[field] = []
    with pytest.raises(ValueError):
        validate_job_worker_public_status_boundary_set_v1(payload)


def test_job_worker_public_status_missing_gate_prerequisite_refs_rejected() -> None:
    payload = _gate_payload()
    payload["prerequisite_refs"] = ["p6k_it_stream_public_sync1_matrix_ref"]
    with pytest.raises(ValueError, match="missing prerequisite refs"):
        validate_job_worker_public_status_gate_v1(payload)


def test_job_worker_public_status_duplicate_refs_rejected() -> None:
    payload = _boundary_payload()
    surface_refs = cast("list[object]", payload["surface_refs"])
    surface = deepcopy(surface_refs[0])
    assert isinstance(surface, dict)
    payload["surface_refs"] = [surface_refs[0], surface]
    with pytest.raises(ValueError, match="duplicate"):
        validate_job_worker_public_status_boundary_set_v1(payload)


def test_job_worker_public_status_contract_imports_are_stdlib_only() -> None:
    tree = ast.parse(
        open(
            "packages/zephyr-core/src/zephyr_core/contracts/v2/"
            "job_worker_public_status_plan_contracts.py",
            encoding="utf-8",
        ).read()
    )
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module)
    assert imports <= {"__future__", "hashlib", "json", "re", "collections.abc", "typing"}


def test_job_worker_public_status_tests_do_not_import_runtime_packages() -> None:
    for path in _TEST_PATHS:
        tree = ast.parse(open(path, encoding="utf-8").read())
        imports: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imports.add(node.module)
        forbidden = {
            imported
            for imported in imports
            for blocked in _FORBIDDEN_IMPORTS
            if imported == blocked or imported.startswith(f"{blocked}.")
        }
        assert not forbidden
