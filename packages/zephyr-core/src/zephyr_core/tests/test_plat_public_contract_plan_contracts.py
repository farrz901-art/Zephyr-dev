from __future__ import annotations

import ast
import os
from collections.abc import Callable
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION,
    PlatPublicContractBoundarySetV1,
)
from zephyr_core.contracts.v2.plat_public_contract_plan_contracts import (
    canonical_plat_public_contract_artifact_view_ref_json_v1,
    canonical_plat_public_contract_boundary_set_json_v1,
    canonical_plat_public_contract_gate_json_v1,
    canonical_plat_public_contract_identity_view_ref_json_v1,
    canonical_plat_public_contract_job_view_ref_json_v1,
    canonical_plat_public_contract_release_gate_ref_json_v1,
    canonical_plat_public_contract_status_view_ref_json_v1,
    canonical_plat_public_contract_surface_ref_json_v1,
    canonical_plat_public_contract_sync_plan_ref_json_v1,
    sha256_plat_public_contract_artifact_view_ref_v1,
    sha256_plat_public_contract_boundary_set_v1,
    sha256_plat_public_contract_gate_v1,
    sha256_plat_public_contract_identity_view_ref_v1,
    sha256_plat_public_contract_job_view_ref_v1,
    sha256_plat_public_contract_release_gate_ref_v1,
    sha256_plat_public_contract_status_view_ref_v1,
    sha256_plat_public_contract_surface_ref_v1,
    sha256_plat_public_contract_sync_plan_ref_v1,
    validate_plat_public_contract_artifact_view_ref_v1,
    validate_plat_public_contract_boundary_set_v1,
    validate_plat_public_contract_gate_v1,
    validate_plat_public_contract_identity_view_ref_v1,
    validate_plat_public_contract_job_view_ref_v1,
    validate_plat_public_contract_release_gate_ref_v1,
    validate_plat_public_contract_status_view_ref_v1,
    validate_plat_public_contract_surface_ref_v1,
    validate_plat_public_contract_sync_plan_ref_v1,
)
from zephyr_core.contracts.v2.plat_public_contract_plan_fixtures import (
    valid_plat_public_contract_artifact_view_ref_fixture_v1,
    valid_plat_public_contract_boundary_set_fixture_v1,
    valid_plat_public_contract_gate_fixture_v1,
    valid_plat_public_contract_identity_view_ref_fixture_v1,
    valid_plat_public_contract_job_view_ref_fixture_v1,
    valid_plat_public_contract_release_gate_ref_fixture_v1,
    valid_plat_public_contract_status_view_ref_fixture_v1,
    valid_plat_public_contract_surface_ref_fixture_v1,
    valid_plat_public_contract_sync_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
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
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "workflow_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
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
    "source_connector_runtime_payload",
    "destination_connector_runtime_payload",
    "workflow_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
    "route_execution_payload",
    "orchestration_runtime_config",
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "document_bytes",
    "document_text",
    "page_image",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "table_output",
    "provider_response",
    "model_output",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "file_path",
    "local_path",
    "endpoint_url",
    "download_url",
    "clone_url",
    "dependency_spec",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "api_key",
    "token",
    "secret",
    "credential",
    "payload",
    "body",
    "data",
    "request",
    "response",
    "Machine Evidence",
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
    "stripe",
}
_TEST_PATHS = (
    "packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_fixtures.py",
)


def _surface_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_surface_ref_fixture_v1())


def _job_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_job_view_ref_fixture_v1())


def _artifact_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_artifact_view_ref_fixture_v1())


def _identity_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_identity_view_ref_fixture_v1())


def _status_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_status_view_ref_fixture_v1())


def _sync_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_sync_plan_ref_fixture_v1())


def _release_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_release_gate_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return dict(valid_plat_public_contract_boundary_set_fixture_v1())


def test_plat_public_contract_plan_symbols_exported() -> None:
    assert PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION == 1
    assert PlatPublicContractBoundarySetV1 is not None


def test_plat_public_contract_plan_valid_fixtures_validate() -> None:
    assert (
        validate_plat_public_contract_surface_ref_v1(_surface_payload())["surface_kind"]
        == "public_contract"
    )
    assert (
        validate_plat_public_contract_job_view_ref_v1(_job_payload())["entity_kind"] == "public_job"
    )
    assert (
        validate_plat_public_contract_artifact_view_ref_v1(_artifact_payload())["entity_kind"]
        == "public_artifact"
    )
    assert (
        validate_plat_public_contract_identity_view_ref_v1(_identity_payload())["view_kind"]
        == "identity_mapping_view"
    )
    assert (
        validate_plat_public_contract_status_view_ref_v1(_status_payload())["status_kind"]
        == "not_runtime_available"
    )
    assert (
        validate_plat_public_contract_sync_plan_ref_v1(_sync_payload())["sync_kind"]
        == "structured_sync_planning"
    )
    assert (
        validate_plat_public_contract_release_gate_ref_v1(_release_payload())["release_gate_kind"]
        == "qa_review_required"
    )
    assert validate_plat_public_contract_gate_v1(_gate_payload())["prerequisite_satisfied"] is False
    assert validate_plat_public_contract_boundary_set_v1(_boundary_payload())["gates"]


def test_plat_public_contract_plan_canonical_json_and_sha256_are_deterministic() -> None:
    payloads = [
        (
            _surface_payload(),
            canonical_plat_public_contract_surface_ref_json_v1,
            sha256_plat_public_contract_surface_ref_v1,
        ),
        (
            _job_payload(),
            canonical_plat_public_contract_job_view_ref_json_v1,
            sha256_plat_public_contract_job_view_ref_v1,
        ),
        (
            _artifact_payload(),
            canonical_plat_public_contract_artifact_view_ref_json_v1,
            sha256_plat_public_contract_artifact_view_ref_v1,
        ),
        (
            _identity_payload(),
            canonical_plat_public_contract_identity_view_ref_json_v1,
            sha256_plat_public_contract_identity_view_ref_v1,
        ),
        (
            _status_payload(),
            canonical_plat_public_contract_status_view_ref_json_v1,
            sha256_plat_public_contract_status_view_ref_v1,
        ),
        (
            _sync_payload(),
            canonical_plat_public_contract_sync_plan_ref_json_v1,
            sha256_plat_public_contract_sync_plan_ref_v1,
        ),
        (
            _release_payload(),
            canonical_plat_public_contract_release_gate_ref_json_v1,
            sha256_plat_public_contract_release_gate_ref_v1,
        ),
        (
            _gate_payload(),
            canonical_plat_public_contract_gate_json_v1,
            sha256_plat_public_contract_gate_v1,
        ),
        (
            _boundary_payload(),
            canonical_plat_public_contract_boundary_set_json_v1,
            sha256_plat_public_contract_boundary_set_v1,
        ),
    ]
    for payload, canonical, digest in payloads:
        assert canonical(payload) == canonical(deepcopy(payload))
        assert digest(payload) == digest(deepcopy(payload))
        assert len(digest(payload)) == 64


def test_plat_public_contract_plan_duplicate_refs_are_rejected() -> None:
    payload = _boundary_payload()
    surfaces = cast("list[dict[str, object]]", payload["surface_refs"])
    surfaces.append(dict(surfaces[0]))

    with pytest.raises(ValueError, match="surface_ref"):
        validate_plat_public_contract_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("gate_key", "bad_ref"),
    [
        ("surface_refs", "missing_surface_ref"),
        ("job_view_refs", "missing_job_ref"),
        ("artifact_view_refs", "missing_artifact_ref"),
        ("identity_view_refs", "missing_identity_ref"),
        ("status_view_refs", "missing_status_ref"),
        ("sync_plan_refs", "missing_sync_ref"),
        ("release_gate_refs", "missing_release_ref"),
    ],
)
def test_plat_public_contract_plan_missing_refs_are_rejected(gate_key: str, bad_ref: str) -> None:
    payload = _boundary_payload()
    gate = cast("list[dict[str, object]]", payload["gates"])[0]
    gate[gate_key] = [bad_ref]

    with pytest.raises(ValueError, match="known"):
        validate_plat_public_contract_boundary_set_v1(payload)


@pytest.mark.parametrize("field_name", [*_FALSE_ONLY_FIELDS, "prerequisite_satisfied"])
def test_plat_public_contract_plan_false_only_gates_reject_true(field_name: str) -> None:
    payload = _gate_payload()
    payload[field_name] = True

    with pytest.raises(ValueError, match=field_name):
        validate_plat_public_contract_gate_v1(payload)


@pytest.mark.parametrize(
    ("field_name", "bad_value", "validator"),
    [
        ("surface_kind", "public_api_runtime", validate_plat_public_contract_surface_ref_v1),
        ("view_kind", "dashboard_runtime", validate_plat_public_contract_surface_ref_v1),
        ("entity_kind", "account_user", validate_plat_public_contract_surface_ref_v1),
        ("status_kind", "release_ready", validate_plat_public_contract_status_view_ref_v1),
        ("sync_kind", "runtime_sync", validate_plat_public_contract_sync_plan_ref_v1),
        (
            "release_gate_kind",
            "production_ready",
            validate_plat_public_contract_release_gate_ref_v1,
        ),
    ],
)
def test_plat_public_contract_plan_unsupported_literals_are_rejected(
    field_name: str,
    bad_value: str,
    validator: Callable[[object], object],
) -> None:
    payload_by_field = {
        "status_kind": _status_payload(),
        "sync_kind": _sync_payload(),
        "release_gate_kind": _release_payload(),
    }
    payload = payload_by_field.get(field_name, _surface_payload())
    payload[field_name] = bad_value

    with pytest.raises(ValueError):
        validator(payload)


@pytest.mark.parametrize(
    "bad_decision",
    [
        "approved",
        "allowed",
        "enabled",
        "installed",
        "ready",
        "safe",
        "production_ready",
        "runtime_ready",
        "api_ready",
        "shell_ready",
        "release_ready",
        "public_ready",
        "contract_ready",
    ],
)
def test_plat_public_contract_plan_positive_readiness_decisions_rejected(
    bad_decision: str,
) -> None:
    payload = _surface_payload()
    payload["decision_kind"] = bad_decision

    with pytest.raises(ValueError, match="readiness|unsupported"):
        validate_plat_public_contract_surface_ref_v1(payload)


@pytest.mark.parametrize("field_name", _MATERIAL_FIELDS)
def test_plat_public_contract_plan_material_fields_are_rejected(field_name: str) -> None:
    payload = _surface_payload()
    payload[field_name] = "blocked_material"

    with pytest.raises(ValueError, match="material|Machine Evidence|unsupported"):
        validate_plat_public_contract_surface_ref_v1(payload)


@pytest.mark.parametrize(
    "field_name",
    [
        "api_server_payload",
        "http_route_payload",
        "graphql_route_payload",
        "account_payload",
        "billing_payload",
        "workflow_runtime_payload",
        "worker_runtime_payload",
        "cache_runtime_payload",
        "backpressure_runtime_payload",
        "it_stream_runtime_payload",
        "route_execution_payload",
        "orchestration_runtime_config",
        "benchmark_execution_payload",
        "benchmark_dataset_payload",
        "scoring_output",
        "measurement_output",
        "parsed_document_output",
        "markdown_output",
        "dependency_spec",
        "root_pyproject_snippet",
        "uv_lock_entry",
        "provider_response",
    ],
)
def test_plat_public_contract_plan_nested_material_metadata_is_rejected(
    field_name: str,
) -> None:
    payload = _job_payload()
    payload["metadata"] = {"nested": {field_name: "blocked"}}

    with pytest.raises(ValueError, match="material"):
        validate_plat_public_contract_job_view_ref_v1(payload)


def test_plat_public_contract_plan_secrets_are_rejected() -> None:
    payload = _job_payload()
    payload["metadata"] = {"api_key": "secret=value"}

    with pytest.raises(ValueError, match="secret"):
        validate_plat_public_contract_job_view_ref_v1(payload)


def test_plat_public_contract_plan_path_and_url_refs_are_rejected() -> None:
    payload = _surface_payload()
    payload["production_acceptance_matrix_ref"] = "https://example.invalid/matrix"

    with pytest.raises(ValueError, match="path-safe|URLs|paths"):
        validate_plat_public_contract_surface_ref_v1(payload)


def test_plat_public_contract_plan_component_surface_refs_must_be_known() -> None:
    payload = _boundary_payload()
    job = cast("list[dict[str, object]]", payload["job_views"])[0]
    job["surface_ref"] = "missing_surface_ref"

    with pytest.raises(ValueError, match="surface_ref"):
        validate_plat_public_contract_boundary_set_v1(payload)


def test_plat_public_contract_plan_handoff_refs_remain_prerequisite_only() -> None:
    surface = validate_plat_public_contract_surface_ref_v1(_surface_payload())

    assert surface["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert (
        surface["doc_runtime_orchestration_matrix_ref"]
        == "p6k_doc_runtime_orchestration1_matrix_ref"
    )
    assert surface["production_acceptance_matrix_ref"] == "p6k_production_acceptance1_matrix_ref"


def test_plat_public_contract_plan_tests_do_not_import_runtime_or_external_dependencies() -> None:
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
            if any(
                imported == forbidden_import or imported.startswith(f"{forbidden_import}.")
                for forbidden_import in _FORBIDDEN_IMPORTS
            )
        }
        assert not forbidden, f"{path} imports forbidden runtime dependencies: {sorted(forbidden)}"


def test_plat_public_contract_plan_contract_imports_are_stdlib_only() -> None:
    path = os.path.join(
        "packages",
        "zephyr-core",
        "src",
        "zephyr_core",
        "contracts",
        "v2",
        "plat_public_contract_plan_contracts.py",
    )
    tree = ast.parse(open(path, encoding="utf-8").read())
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module)

    assert imports <= {"__future__", "hashlib", "json", "re", "collections.abc", "typing"}
