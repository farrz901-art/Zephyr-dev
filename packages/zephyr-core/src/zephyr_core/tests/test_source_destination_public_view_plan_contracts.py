from __future__ import annotations

import ast
from collections.abc import Callable
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    SOURCE_DESTINATION_PUBLIC_VIEW_PLAN_SCHEMA_VERSION,
    SourceDestinationPublicViewBoundarySetV1,
)
from zephyr_core.contracts.v2.source_destination_public_view_plan_contracts import (
    canonical_destination_identity_public_view_ref_json_v1,
    canonical_source_destination_artifact_link_ref_json_v1,
    canonical_source_destination_identity_join_ref_json_v1,
    canonical_source_destination_projection_ref_json_v1,
    canonical_source_destination_public_view_boundary_set_json_v1,
    canonical_source_destination_public_view_gate_json_v1,
    canonical_source_destination_public_view_surface_ref_json_v1,
    canonical_source_destination_release_gate_ref_json_v1,
    canonical_source_destination_status_view_ref_json_v1,
    canonical_source_identity_public_view_ref_json_v1,
    sha256_destination_identity_public_view_ref_v1,
    sha256_source_destination_artifact_link_ref_v1,
    sha256_source_destination_identity_join_ref_v1,
    sha256_source_destination_projection_ref_v1,
    sha256_source_destination_public_view_boundary_set_v1,
    sha256_source_destination_public_view_gate_v1,
    sha256_source_destination_public_view_surface_ref_v1,
    sha256_source_destination_release_gate_ref_v1,
    sha256_source_destination_status_view_ref_v1,
    sha256_source_identity_public_view_ref_v1,
    validate_destination_identity_public_view_ref_v1,
    validate_source_destination_artifact_link_ref_v1,
    validate_source_destination_identity_join_ref_v1,
    validate_source_destination_projection_ref_v1,
    validate_source_destination_public_view_boundary_set_v1,
    validate_source_destination_public_view_gate_v1,
    validate_source_destination_public_view_surface_ref_v1,
    validate_source_destination_release_gate_ref_v1,
    validate_source_destination_status_view_ref_v1,
    validate_source_identity_public_view_ref_v1,
)
from zephyr_core.contracts.v2.source_destination_public_view_plan_fixtures import (
    valid_destination_identity_public_view_ref_fixture_v1,
    valid_source_destination_artifact_link_ref_fixture_v1,
    valid_source_destination_identity_join_ref_fixture_v1,
    valid_source_destination_projection_ref_fixture_v1,
    valid_source_destination_public_view_boundary_set_fixture_v1,
    valid_source_destination_public_view_gate_fixture_v1,
    valid_source_destination_public_view_surface_ref_fixture_v1,
    valid_source_destination_release_gate_ref_fixture_v1,
    valid_source_destination_status_view_ref_fixture_v1,
    valid_source_identity_public_view_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "connector_runtime_allowed",
    "connector_execution_allowed",
    "source_ingestion_allowed",
    "destination_write_allowed",
    "sync_runtime_allowed",
    "workflow_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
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
    "source_connector_payload",
    "destination_connector_payload",
    "connector_execution_payload",
    "source_ingestion_payload",
    "destination_write_payload",
    "sync_runtime_payload",
    "workflow_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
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
    "scoring_output",
    "measurement_output",
    "route_execution_payload",
    "orchestration_runtime_config",
    "production_acceptance_runtime_payload",
    "dependency_spec",
    "root_pyproject_snippet",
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
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_source_destination_public_view_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_source_destination_public_view_plan_fixtures.py",
)


def _surface_payload() -> dict[str, object]:
    return dict(valid_source_destination_public_view_surface_ref_fixture_v1())


def _source_payload() -> dict[str, object]:
    return dict(valid_source_identity_public_view_ref_fixture_v1())


def _destination_payload() -> dict[str, object]:
    return dict(valid_destination_identity_public_view_ref_fixture_v1())


def _join_payload() -> dict[str, object]:
    return dict(valid_source_destination_identity_join_ref_fixture_v1())


def _projection_payload() -> dict[str, object]:
    return dict(valid_source_destination_projection_ref_fixture_v1())


def _status_payload() -> dict[str, object]:
    return dict(valid_source_destination_status_view_ref_fixture_v1())


def _artifact_link_payload() -> dict[str, object]:
    return dict(valid_source_destination_artifact_link_ref_fixture_v1())


def _release_payload() -> dict[str, object]:
    return dict(valid_source_destination_release_gate_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_source_destination_public_view_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return dict(valid_source_destination_public_view_boundary_set_fixture_v1())


def test_source_destination_public_view_symbols_exported() -> None:
    assert SOURCE_DESTINATION_PUBLIC_VIEW_PLAN_SCHEMA_VERSION == 1
    assert SourceDestinationPublicViewBoundarySetV1 is not None


def test_source_destination_public_view_valid_fixtures_validate() -> None:
    assert (
        validate_source_destination_public_view_surface_ref_v1(_surface_payload())["surface_kind"]
        == "source_identity_public_view"
    )
    assert (
        validate_source_identity_public_view_ref_v1(_source_payload())["identity_kind"]
        == "source_system_identity_ref"
    )
    assert (
        validate_destination_identity_public_view_ref_v1(_destination_payload())["identity_kind"]
        == "destination_system_identity_ref"
    )
    assert validate_source_destination_identity_join_ref_v1(_join_payload())["source_identity_refs"]
    assert (
        validate_source_destination_projection_ref_v1(_projection_payload())["projection_kind"]
        == "manifest_projection"
    )
    assert (
        validate_source_destination_status_view_ref_v1(_status_payload())["status_kind"]
        == "not_connector_available"
    )
    assert (
        validate_source_destination_artifact_link_ref_v1(_artifact_link_payload())[
            "projection_kind"
        ]
        == "artifact_link_projection"
    )
    assert (
        validate_source_destination_release_gate_ref_v1(_release_payload())["release_gate_kind"]
        == "visibility_review_required"
    )
    assert (
        validate_source_destination_public_view_gate_v1(_gate_payload())["prerequisite_satisfied"]
        is False
    )
    assert validate_source_destination_public_view_boundary_set_v1(_boundary_payload())["gates"]


def test_source_destination_public_view_canonical_json_and_sha256_are_deterministic() -> None:
    payloads: list[tuple[dict[str, object], Callable[[object], str], Callable[[object], str]]] = [
        (
            _surface_payload(),
            canonical_source_destination_public_view_surface_ref_json_v1,
            sha256_source_destination_public_view_surface_ref_v1,
        ),
        (
            _source_payload(),
            canonical_source_identity_public_view_ref_json_v1,
            sha256_source_identity_public_view_ref_v1,
        ),
        (
            _destination_payload(),
            canonical_destination_identity_public_view_ref_json_v1,
            sha256_destination_identity_public_view_ref_v1,
        ),
        (
            _join_payload(),
            canonical_source_destination_identity_join_ref_json_v1,
            sha256_source_destination_identity_join_ref_v1,
        ),
        (
            _projection_payload(),
            canonical_source_destination_projection_ref_json_v1,
            sha256_source_destination_projection_ref_v1,
        ),
        (
            _status_payload(),
            canonical_source_destination_status_view_ref_json_v1,
            sha256_source_destination_status_view_ref_v1,
        ),
        (
            _artifact_link_payload(),
            canonical_source_destination_artifact_link_ref_json_v1,
            sha256_source_destination_artifact_link_ref_v1,
        ),
        (
            _release_payload(),
            canonical_source_destination_release_gate_ref_json_v1,
            sha256_source_destination_release_gate_ref_v1,
        ),
        (
            _gate_payload(),
            canonical_source_destination_public_view_gate_json_v1,
            sha256_source_destination_public_view_gate_v1,
        ),
        (
            _boundary_payload(),
            canonical_source_destination_public_view_boundary_set_json_v1,
            sha256_source_destination_public_view_boundary_set_v1,
        ),
    ]
    for payload, canonical, digest in payloads:
        assert canonical(payload) == canonical(dict(reversed(list(payload.items()))))
        assert digest(payload) == digest(dict(reversed(list(payload.items()))))


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_source_destination_public_view_false_only_gates_reject_true(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True
    with pytest.raises(ValueError, match="must be false"):
        validate_source_destination_public_view_gate_v1(payload)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("surface_kind", "public_api"),
        ("identity_kind", "source_connector_payload"),
        ("projection_kind", "runtime_projection"),
        ("status_kind", "ready"),
        ("visibility_kind", "public_ready"),
        ("release_gate_kind", "approved"),
    ],
)
def test_source_destination_public_view_unsupported_kinds_rejected(
    field: str,
    value: object,
) -> None:
    payload = _release_payload()
    payload[field] = value
    with pytest.raises(ValueError):
        validate_source_destination_release_gate_ref_v1(payload)


@pytest.mark.parametrize(
    "decision",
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
        "worker_ready",
        "model_ready",
        "gpu_ready",
        "provider_ready",
    ],
)
def test_source_destination_public_view_positive_readiness_decisions_rejected(
    decision: str,
) -> None:
    payload = _surface_payload()
    payload["decision_kind"] = decision
    with pytest.raises(ValueError):
        validate_source_destination_public_view_surface_ref_v1(payload)


@pytest.mark.parametrize("field", _MATERIAL_FIELDS)
def test_source_destination_public_view_material_fields_rejected(field: str) -> None:
    payload = _surface_payload()
    payload[field] = "forbidden"
    with pytest.raises(ValueError):
        validate_source_destination_public_view_surface_ref_v1(payload)


def test_source_destination_public_view_nested_material_fields_rejected() -> None:
    payload = _surface_payload()
    payload["metadata"] = {"safe": {"endpoint_url": "https://example.invalid/source"}}
    with pytest.raises(ValueError):
        validate_source_destination_public_view_surface_ref_v1(payload)


def test_source_destination_public_view_url_and_path_refs_rejected() -> None:
    payload = _surface_payload()
    payload["surface_ref"] = "https://example.invalid/source"
    with pytest.raises(ValueError):
        validate_source_destination_public_view_surface_ref_v1(payload)

    payload = _surface_payload()
    payload["surface_ref"] = "C:\\source\\destination"
    with pytest.raises(ValueError):
        validate_source_destination_public_view_surface_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "surface_refs",
        "source_identity_views",
        "destination_identity_views",
        "identity_joins",
        "projections",
        "status_views",
        "artifact_links",
        "release_gates",
        "gates",
    ],
)
def test_source_destination_public_view_missing_boundary_refs_rejected(field: str) -> None:
    payload = _boundary_payload()
    payload[field] = []
    with pytest.raises(ValueError):
        validate_source_destination_public_view_boundary_set_v1(payload)


def test_source_destination_public_view_missing_gate_prerequisite_refs_rejected() -> None:
    payload = _gate_payload()
    payload["prerequisite_refs"] = ["p6k_plat_public_contract1_matrix_ref"]
    with pytest.raises(ValueError, match="missing prerequisite refs"):
        validate_source_destination_public_view_gate_v1(payload)


def test_source_destination_public_view_duplicate_refs_rejected() -> None:
    payload = deepcopy(_boundary_payload())
    surface_rows = cast("list[dict[str, object]]", payload["surface_refs"])
    surface_rows.append(dict(surface_rows[0]))
    with pytest.raises(ValueError, match="duplicate"):
        validate_source_destination_public_view_boundary_set_v1(payload)


def test_source_destination_public_view_contract_imports_are_stdlib_only() -> None:
    tree = ast.parse(
        open(
            "packages/zephyr-core/src/zephyr_core/contracts/v2/"
            "source_destination_public_view_plan_contracts.py",
            encoding="utf-8",
        ).read()
    )
    imported_roots = {
        alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    } | {
        node.module.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module is not None
    }
    assert imported_roots <= {"__future__", "hashlib", "json", "re", "collections", "typing"}
    assert not (imported_roots & _FORBIDDEN_IMPORTS)


def test_source_destination_public_view_tests_do_not_import_runtime_packages() -> None:
    for path in _TEST_PATHS:
        tree = ast.parse(open(path, encoding="utf-8").read())
        imported = {
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        } | {
            node.module
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module is not None
        }
        assert not any(
            imported_name == forbidden or imported_name.startswith(f"{forbidden}.")
            for imported_name in imported
            for forbidden in _FORBIDDEN_IMPORTS
        )
