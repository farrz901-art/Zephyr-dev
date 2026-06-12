from __future__ import annotations

import ast
from collections.abc import Callable
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    IT_STREAM_PUBLIC_SYNC_PLAN_SCHEMA_VERSION,
    ItStreamPublicSyncBoundarySetV1,
)
from zephyr_core.contracts.v2.it_stream_public_sync_plan_contracts import (
    canonical_it_stream_idempotency_review_ref_json_v1,
    canonical_it_stream_ordering_review_ref_json_v1,
    canonical_it_stream_public_sync_boundary_set_json_v1,
    canonical_it_stream_public_sync_gate_json_v1,
    canonical_it_stream_public_sync_release_gate_ref_json_v1,
    canonical_it_stream_public_sync_surface_ref_json_v1,
    canonical_it_stream_retry_review_ref_json_v1,
    canonical_it_stream_source_destination_handoff_ref_json_v1,
    canonical_it_stream_structured_sync_identity_ref_json_v1,
    canonical_it_stream_sync_batch_ref_json_v1,
    canonical_it_stream_sync_item_ref_json_v1,
    canonical_it_stream_sync_manifest_ref_json_v1,
    canonical_it_stream_sync_status_projection_ref_json_v1,
    sha256_it_stream_idempotency_review_ref_v1,
    sha256_it_stream_ordering_review_ref_v1,
    sha256_it_stream_public_sync_boundary_set_v1,
    sha256_it_stream_public_sync_gate_v1,
    sha256_it_stream_public_sync_release_gate_ref_v1,
    sha256_it_stream_public_sync_surface_ref_v1,
    sha256_it_stream_retry_review_ref_v1,
    sha256_it_stream_source_destination_handoff_ref_v1,
    sha256_it_stream_structured_sync_identity_ref_v1,
    sha256_it_stream_sync_batch_ref_v1,
    sha256_it_stream_sync_item_ref_v1,
    sha256_it_stream_sync_manifest_ref_v1,
    sha256_it_stream_sync_status_projection_ref_v1,
    validate_it_stream_idempotency_review_ref_v1,
    validate_it_stream_ordering_review_ref_v1,
    validate_it_stream_public_sync_boundary_set_v1,
    validate_it_stream_public_sync_gate_v1,
    validate_it_stream_public_sync_release_gate_ref_v1,
    validate_it_stream_public_sync_surface_ref_v1,
    validate_it_stream_retry_review_ref_v1,
    validate_it_stream_source_destination_handoff_ref_v1,
    validate_it_stream_structured_sync_identity_ref_v1,
    validate_it_stream_sync_batch_ref_v1,
    validate_it_stream_sync_item_ref_v1,
    validate_it_stream_sync_manifest_ref_v1,
    validate_it_stream_sync_status_projection_ref_v1,
)
from zephyr_core.contracts.v2.it_stream_public_sync_plan_fixtures import (
    valid_it_stream_idempotency_review_ref_fixture_v1,
    valid_it_stream_ordering_review_ref_fixture_v1,
    valid_it_stream_public_sync_boundary_set_fixture_v1,
    valid_it_stream_public_sync_gate_fixture_v1,
    valid_it_stream_public_sync_release_gate_ref_fixture_v1,
    valid_it_stream_public_sync_surface_ref_fixture_v1,
    valid_it_stream_retry_review_ref_fixture_v1,
    valid_it_stream_source_destination_handoff_ref_fixture_v1,
    valid_it_stream_structured_sync_identity_ref_fixture_v1,
    valid_it_stream_sync_batch_ref_fixture_v1,
    valid_it_stream_sync_item_ref_fixture_v1,
    valid_it_stream_sync_manifest_ref_fixture_v1,
    valid_it_stream_sync_status_projection_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
    "it_stream_runtime_allowed",
    "sync_runtime_allowed",
    "stream_processor_allowed",
    "event_bus_allowed",
    "message_queue_allowed",
    "scheduler_allowed",
    "retry_executor_allowed",
    "replay_executor_allowed",
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "connector_runtime_allowed",
    "connector_execution_allowed",
    "source_ingestion_allowed",
    "destination_write_allowed",
    "workflow_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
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
    "it_stream_runtime_payload",
    "sync_runtime_payload",
    "stream_processor_payload",
    "event_bus_payload",
    "message_queue_payload",
    "scheduler_payload",
    "retry_executor_payload",
    "replay_executor_payload",
    "ordering_execution_payload",
    "idempotency_execution_payload",
    "source_connector_payload",
    "destination_connector_payload",
    "connector_execution_payload",
    "source_ingestion_payload",
    "destination_write_payload",
    "workflow_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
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
    "packages/zephyr-core/src/zephyr_core/tests/test_it_stream_public_sync_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_it_stream_public_sync_plan_fixtures.py",
)


def _surface_payload() -> dict[str, object]:
    return dict(valid_it_stream_public_sync_surface_ref_fixture_v1())


def _identity_payload() -> dict[str, object]:
    return dict(valid_it_stream_structured_sync_identity_ref_fixture_v1())


def _batch_payload() -> dict[str, object]:
    return dict(valid_it_stream_sync_batch_ref_fixture_v1())


def _item_payload() -> dict[str, object]:
    return dict(valid_it_stream_sync_item_ref_fixture_v1())


def _handoff_payload() -> dict[str, object]:
    return dict(valid_it_stream_source_destination_handoff_ref_fixture_v1())


def _manifest_payload() -> dict[str, object]:
    return dict(valid_it_stream_sync_manifest_ref_fixture_v1())


def _status_payload() -> dict[str, object]:
    return dict(valid_it_stream_sync_status_projection_ref_fixture_v1())


def _ordering_payload() -> dict[str, object]:
    return dict(valid_it_stream_ordering_review_ref_fixture_v1())


def _idempotency_payload() -> dict[str, object]:
    return dict(valid_it_stream_idempotency_review_ref_fixture_v1())


def _retry_payload() -> dict[str, object]:
    return dict(valid_it_stream_retry_review_ref_fixture_v1())


def _release_payload() -> dict[str, object]:
    return dict(valid_it_stream_public_sync_release_gate_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_it_stream_public_sync_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return dict(valid_it_stream_public_sync_boundary_set_fixture_v1())


def test_it_stream_public_sync_symbols_exported() -> None:
    assert IT_STREAM_PUBLIC_SYNC_PLAN_SCHEMA_VERSION == 1
    assert ItStreamPublicSyncBoundarySetV1 is not None


def test_it_stream_public_sync_valid_fixtures_validate() -> None:
    assert (
        validate_it_stream_public_sync_surface_ref_v1(_surface_payload())["surface_kind"]
        == "it_stream_public_sync_surface"
    )
    assert (
        validate_it_stream_structured_sync_identity_ref_v1(_identity_payload())["surface_kind"]
        == "structured_sync_identity_view"
    )
    assert validate_it_stream_sync_batch_ref_v1(_batch_payload())["sync_identity_ref"]
    assert validate_it_stream_sync_item_ref_v1(_item_payload())["sync_batch_ref"]
    assert validate_it_stream_source_destination_handoff_ref_v1(_handoff_payload())[
        "source_destination_identity_refs"
    ]
    assert (
        validate_it_stream_sync_manifest_ref_v1(_manifest_payload())["projection_kind"]
        == "manifest_projection"
    )
    assert (
        validate_it_stream_sync_status_projection_ref_v1(_status_payload())["status_kind"]
        == "not_runtime_available"
    )
    assert (
        validate_it_stream_ordering_review_ref_v1(_ordering_payload())["decision_kind"]
        == "requires_ordering_review"
    )
    assert (
        validate_it_stream_idempotency_review_ref_v1(_idempotency_payload())["ordering_kind"]
        == "idempotency_review_required"
    )
    assert (
        validate_it_stream_retry_review_ref_v1(_retry_payload())["decision_kind"]
        == "requires_retry_review"
    )
    assert (
        validate_it_stream_public_sync_release_gate_ref_v1(_release_payload())["release_gate_kind"]
        == "sync_surface_review_required"
    )
    assert (
        validate_it_stream_public_sync_gate_v1(_gate_payload())["prerequisite_satisfied"] is False
    )
    assert validate_it_stream_public_sync_boundary_set_v1(_boundary_payload())["gates"]


def test_it_stream_public_sync_canonical_json_and_sha256_are_deterministic() -> None:
    cases: list[tuple[dict[str, object], Callable[[object], str], Callable[[object], str]]] = [
        (
            _surface_payload(),
            canonical_it_stream_public_sync_surface_ref_json_v1,
            sha256_it_stream_public_sync_surface_ref_v1,
        ),
        (
            _identity_payload(),
            canonical_it_stream_structured_sync_identity_ref_json_v1,
            sha256_it_stream_structured_sync_identity_ref_v1,
        ),
        (
            _batch_payload(),
            canonical_it_stream_sync_batch_ref_json_v1,
            sha256_it_stream_sync_batch_ref_v1,
        ),
        (
            _item_payload(),
            canonical_it_stream_sync_item_ref_json_v1,
            sha256_it_stream_sync_item_ref_v1,
        ),
        (
            _handoff_payload(),
            canonical_it_stream_source_destination_handoff_ref_json_v1,
            sha256_it_stream_source_destination_handoff_ref_v1,
        ),
        (
            _manifest_payload(),
            canonical_it_stream_sync_manifest_ref_json_v1,
            sha256_it_stream_sync_manifest_ref_v1,
        ),
        (
            _status_payload(),
            canonical_it_stream_sync_status_projection_ref_json_v1,
            sha256_it_stream_sync_status_projection_ref_v1,
        ),
        (
            _ordering_payload(),
            canonical_it_stream_ordering_review_ref_json_v1,
            sha256_it_stream_ordering_review_ref_v1,
        ),
        (
            _idempotency_payload(),
            canonical_it_stream_idempotency_review_ref_json_v1,
            sha256_it_stream_idempotency_review_ref_v1,
        ),
        (
            _retry_payload(),
            canonical_it_stream_retry_review_ref_json_v1,
            sha256_it_stream_retry_review_ref_v1,
        ),
        (
            _release_payload(),
            canonical_it_stream_public_sync_release_gate_ref_json_v1,
            sha256_it_stream_public_sync_release_gate_ref_v1,
        ),
        (
            _gate_payload(),
            canonical_it_stream_public_sync_gate_json_v1,
            sha256_it_stream_public_sync_gate_v1,
        ),
        (
            _boundary_payload(),
            canonical_it_stream_public_sync_boundary_set_json_v1,
            sha256_it_stream_public_sync_boundary_set_v1,
        ),
    ]
    for payload, canonical, digest in cases:
        canonical_a = canonical(payload)
        canonical_b = canonical(dict(reversed(list(payload.items()))))
        assert canonical_a == canonical_b
        assert digest(payload) == digest(payload)
        assert len(digest(payload)) == 64


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_it_stream_public_sync_false_only_gates_reject_true(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True
    with pytest.raises(ValueError, match=field):
        validate_it_stream_public_sync_gate_v1(payload)


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("surface_kind", "runtime_surface"),
        ("identity_kind", "stream_message_identity"),
        ("projection_kind", "runtime_projection"),
        ("status_kind", "ready"),
        ("ordering_kind", "ordering_runtime"),
        ("retry_kind", "retry_runtime"),
        ("visibility_kind", "public_ready"),
        ("release_gate_kind", "release_ready"),
    ],
)
def test_it_stream_public_sync_unsupported_kinds_rejected(field: str, bad_value: str) -> None:
    payload = _release_payload()
    payload[field] = bad_value
    with pytest.raises(ValueError):
        validate_it_stream_public_sync_release_gate_ref_v1(payload)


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
        "stream_ready",
        "sync_ready",
        "worker_ready",
        "model_ready",
        "gpu_ready",
        "provider_ready",
    ],
)
def test_it_stream_public_sync_positive_readiness_decisions_rejected(bad_value: str) -> None:
    payload = _surface_payload()
    payload["decision_kind"] = bad_value
    with pytest.raises(ValueError):
        validate_it_stream_public_sync_surface_ref_v1(payload)


@pytest.mark.parametrize("field", _MATERIAL_FIELDS)
def test_it_stream_public_sync_material_fields_rejected(field: str) -> None:
    payload = _surface_payload()
    payload[field] = "forbidden"
    with pytest.raises(ValueError):
        validate_it_stream_public_sync_surface_ref_v1(payload)


def test_it_stream_public_sync_nested_material_fields_rejected() -> None:
    payload = _surface_payload()
    payload["metadata"] = {"nested": {"stream_processor_payload": "forbidden"}}
    with pytest.raises(ValueError):
        validate_it_stream_public_sync_surface_ref_v1(payload)


def test_it_stream_public_sync_url_and_path_refs_rejected() -> None:
    payload = _surface_payload()
    payload["surface_ref"] = "https://example.invalid/sync"
    with pytest.raises(ValueError):
        validate_it_stream_public_sync_surface_ref_v1(payload)

    payload = _surface_payload()
    payload["source_destination_public_view_matrix_ref"] = "C:\\tmp\\matrix.json"
    with pytest.raises(ValueError):
        validate_it_stream_public_sync_surface_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "surface_refs",
        "sync_identities",
        "sync_batches",
        "sync_items",
        "handoffs",
        "sync_manifests",
        "status_projections",
        "ordering_reviews",
        "idempotency_reviews",
        "retry_reviews",
        "release_gates",
        "gates",
    ],
)
def test_it_stream_public_sync_missing_boundary_refs_rejected(field: str) -> None:
    payload = _boundary_payload()
    payload[field] = []
    with pytest.raises(ValueError):
        validate_it_stream_public_sync_boundary_set_v1(payload)


def test_it_stream_public_sync_missing_gate_prerequisite_refs_rejected() -> None:
    payload = _gate_payload()
    payload["prerequisite_refs"] = ["p6k_src_dest_public_view1_matrix_ref"]
    with pytest.raises(ValueError, match="missing prerequisite refs"):
        validate_it_stream_public_sync_gate_v1(payload)


def test_it_stream_public_sync_duplicate_refs_rejected() -> None:
    payload = _boundary_payload()
    surface_refs = cast("list[object]", payload["surface_refs"])
    surface = deepcopy(surface_refs[0])
    assert isinstance(surface, dict)
    payload["surface_refs"] = [surface_refs[0], surface]
    with pytest.raises(ValueError, match="duplicate"):
        validate_it_stream_public_sync_boundary_set_v1(payload)


def test_it_stream_public_sync_contract_imports_are_stdlib_only() -> None:
    tree = ast.parse(
        open(
            "packages/zephyr-core/src/zephyr_core/contracts/v2/"
            "it_stream_public_sync_plan_contracts.py",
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


def test_it_stream_public_sync_tests_do_not_import_runtime_packages() -> None:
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
