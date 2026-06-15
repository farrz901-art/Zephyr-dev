from __future__ import annotations

import ast
from collections.abc import Callable, Sequence
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2 import DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION
from zephyr_core.contracts.v2.doc_runtime_runtime_implementation_plan_contracts import (
    canonical_api_and_shell_runtime_implementation_plan_ref_json_v1,
    canonical_benchmark_runtime_implementation_plan_ref_json_v1,
    canonical_doc_runtime_runtime_implementation_plan_boundary_set_json_v1,
    canonical_doc_runtime_runtime_implementation_plan_gate_json_v1,
    canonical_doc_runtime_runtime_implementation_plan_release_gate_ref_json_v1,
    canonical_doc_runtime_runtime_implementation_plan_surface_ref_json_v1,
    canonical_ocr_runtime_implementation_plan_ref_json_v1,
    canonical_output_runtime_implementation_plan_ref_json_v1,
    canonical_parser_runtime_implementation_plan_ref_json_v1,
    canonical_partition_runtime_implementation_plan_ref_json_v1,
    canonical_provider_model_runtime_implementation_plan_ref_json_v1,
    canonical_runtime_handoff_runtime_implementation_plan_ref_json_v1,
    canonical_vlm_runtime_implementation_plan_ref_json_v1,
    sha256_api_and_shell_runtime_implementation_plan_ref_v1,
    sha256_benchmark_runtime_implementation_plan_ref_v1,
    sha256_doc_runtime_runtime_implementation_plan_boundary_set_v1,
    sha256_doc_runtime_runtime_implementation_plan_gate_v1,
    sha256_doc_runtime_runtime_implementation_plan_release_gate_ref_v1,
    sha256_doc_runtime_runtime_implementation_plan_surface_ref_v1,
    sha256_ocr_runtime_implementation_plan_ref_v1,
    sha256_output_runtime_implementation_plan_ref_v1,
    sha256_parser_runtime_implementation_plan_ref_v1,
    sha256_partition_runtime_implementation_plan_ref_v1,
    sha256_provider_model_runtime_implementation_plan_ref_v1,
    sha256_runtime_handoff_runtime_implementation_plan_ref_v1,
    sha256_vlm_runtime_implementation_plan_ref_v1,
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

_FALSE_ONLY_FIELDS = [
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
]
_BOUNDARY_COLLECTIONS = [
    "surface_refs",
    "parser_runtime_implementation_plans",
    "partition_runtime_implementation_plans",
    "ocr_runtime_implementation_plans",
    "vlm_runtime_implementation_plans",
    "provider_model_runtime_implementation_plans",
    "output_runtime_implementation_plans",
    "benchmark_runtime_implementation_plans",
    "runtime_handoff_runtime_implementation_plans",
    "api_and_shell_runtime_implementation_plans",
    "release_gates",
    "gates",
]
_GATE_REF_LIST_FIELDS = [
    "surface_refs",
    "parser_runtime_implementation_plan_refs",
    "partition_runtime_implementation_plan_refs",
    "ocr_runtime_implementation_plan_refs",
    "vlm_runtime_implementation_plan_refs",
    "provider_model_runtime_implementation_plan_refs",
    "output_runtime_implementation_plan_refs",
    "benchmark_runtime_implementation_plan_refs",
    "runtime_handoff_runtime_implementation_plan_refs",
    "api_and_shell_runtime_implementation_plan_refs",
    "dependency_package_runtime_implementation_plan_refs",
    "release_gate_refs",
]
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
    "runtime_implementation_ready",
    "runtime_implementation_approved",
    "runtime_implementation_started",
    "implementation_ready",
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
_MATERIAL_FIELDS = [
    "runtime_implementation_payload",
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
    "request",
    "response",
]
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


def _as_dict(value: object) -> dict[str, object]:
    return cast("dict[str, object]", value)


def _assert_canonical_hash(
    value: object,
    canonical: Callable[[object], str],
    digest: Callable[[object], str],
) -> None:
    assert canonical(value) == canonical(deepcopy(value))
    assert digest(value) == digest(deepcopy(value))
    assert len(digest(value)) == 64


@pytest.mark.parametrize(
    ("fixture", "validator", "canonical", "digest"),
    [
        (
            valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1,
            validate_doc_runtime_runtime_implementation_plan_surface_ref_v1,
            canonical_doc_runtime_runtime_implementation_plan_surface_ref_json_v1,
            sha256_doc_runtime_runtime_implementation_plan_surface_ref_v1,
        ),
        (
            valid_parser_runtime_implementation_plan_ref_fixture_v1,
            validate_parser_runtime_implementation_plan_ref_v1,
            canonical_parser_runtime_implementation_plan_ref_json_v1,
            sha256_parser_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_partition_runtime_implementation_plan_ref_fixture_v1,
            validate_partition_runtime_implementation_plan_ref_v1,
            canonical_partition_runtime_implementation_plan_ref_json_v1,
            sha256_partition_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_ocr_runtime_implementation_plan_ref_fixture_v1,
            validate_ocr_runtime_implementation_plan_ref_v1,
            canonical_ocr_runtime_implementation_plan_ref_json_v1,
            sha256_ocr_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_vlm_runtime_implementation_plan_ref_fixture_v1,
            validate_vlm_runtime_implementation_plan_ref_v1,
            canonical_vlm_runtime_implementation_plan_ref_json_v1,
            sha256_vlm_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_provider_model_runtime_implementation_plan_ref_fixture_v1,
            validate_provider_model_runtime_implementation_plan_ref_v1,
            canonical_provider_model_runtime_implementation_plan_ref_json_v1,
            sha256_provider_model_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_output_runtime_implementation_plan_ref_fixture_v1,
            validate_output_runtime_implementation_plan_ref_v1,
            canonical_output_runtime_implementation_plan_ref_json_v1,
            sha256_output_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_benchmark_runtime_implementation_plan_ref_fixture_v1,
            validate_benchmark_runtime_implementation_plan_ref_v1,
            canonical_benchmark_runtime_implementation_plan_ref_json_v1,
            sha256_benchmark_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_runtime_handoff_runtime_implementation_plan_ref_fixture_v1,
            validate_runtime_handoff_runtime_implementation_plan_ref_v1,
            canonical_runtime_handoff_runtime_implementation_plan_ref_json_v1,
            sha256_runtime_handoff_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_api_and_shell_runtime_implementation_plan_ref_fixture_v1,
            validate_api_and_shell_runtime_implementation_plan_ref_v1,
            canonical_api_and_shell_runtime_implementation_plan_ref_json_v1,
            sha256_api_and_shell_runtime_implementation_plan_ref_v1,
        ),
        (
            valid_doc_runtime_runtime_implementation_plan_release_gate_ref_fixture_v1,
            validate_doc_runtime_runtime_implementation_plan_release_gate_ref_v1,
            canonical_doc_runtime_runtime_implementation_plan_release_gate_ref_json_v1,
            sha256_doc_runtime_runtime_implementation_plan_release_gate_ref_v1,
        ),
        (
            valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1,
            validate_doc_runtime_runtime_implementation_plan_gate_v1,
            canonical_doc_runtime_runtime_implementation_plan_gate_json_v1,
            sha256_doc_runtime_runtime_implementation_plan_gate_v1,
        ),
        (
            valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1,
            validate_doc_runtime_runtime_implementation_plan_boundary_set_v1,
            canonical_doc_runtime_runtime_implementation_plan_boundary_set_json_v1,
            sha256_doc_runtime_runtime_implementation_plan_boundary_set_v1,
        ),
    ],
)
def test_runtime_implementation_plan_fixtures_validate_and_hash(
    fixture: Callable[[], object],
    validator: Callable[[object], object],
    canonical: Callable[[object], str],
    digest: Callable[[object], str],
) -> None:
    value = fixture()
    assert validator(value)
    _assert_canonical_hash(value, canonical, digest)


def test_runtime_implementation_plan_schema_version_exported() -> None:
    assert DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION == 1


def test_runtime_implementation_plan_boundary_rejects_duplicate_refs() -> None:
    boundary = _as_dict(
        deepcopy(valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1())
    )
    surface_refs = cast("list[object]", boundary["surface_refs"])
    surface_refs.append(deepcopy(surface_refs[0]))

    with pytest.raises(ValueError, match="duplicate refs"):
        validate_doc_runtime_runtime_implementation_plan_boundary_set_v1(boundary)


@pytest.mark.parametrize("collection", _BOUNDARY_COLLECTIONS)
def test_runtime_implementation_plan_boundary_rejects_missing_collections(
    collection: str,
) -> None:
    boundary = _as_dict(
        deepcopy(valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1())
    )
    del boundary[collection]

    with pytest.raises(ValueError, match="missing fields"):
        validate_doc_runtime_runtime_implementation_plan_boundary_set_v1(boundary)


@pytest.mark.parametrize("field", _GATE_REF_LIST_FIELDS)
def test_runtime_implementation_plan_gate_rejects_missing_required_ref_lists(
    field: str,
) -> None:
    gate = _as_dict(deepcopy(valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()))
    gate[field] = []

    with pytest.raises(ValueError):
        validate_doc_runtime_runtime_implementation_plan_gate_v1(gate)


@pytest.mark.parametrize("prerequisite_ref", sorted(_REQUIRED_PREREQUISITES))
def test_runtime_implementation_plan_gate_rejects_missing_prerequisite_refs(
    prerequisite_ref: str,
) -> None:
    gate = _as_dict(deepcopy(valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()))
    gate["prerequisite_refs"] = [
        ref for ref in cast("Sequence[str]", gate["prerequisite_refs"]) if ref != prerequisite_ref
    ]

    with pytest.raises(ValueError, match="missing prerequisite refs"):
        validate_doc_runtime_runtime_implementation_plan_gate_v1(gate)


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_runtime_implementation_plan_gate_rejects_true_gate_values(field: str) -> None:
    gate = _as_dict(deepcopy(valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()))
    gate[field] = True

    with pytest.raises(ValueError, match=f"{field} must be false"):
        validate_doc_runtime_runtime_implementation_plan_gate_v1(gate)


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("surface_kind", "document_runtime_runtime_implementation"),
        ("entity_kind", "document_runtime_runtime_candidate"),
        ("capability_kind", "runtime_implementation"),
        ("projection_kind", "runtime_projection"),
        ("state_kind", "runtime_ready"),
        ("decision_kind", "runtime_implementation_approved"),
        ("review_status", "approved"),
    ],
)
def test_runtime_implementation_plan_refs_reject_unsupported_literals(
    field: str,
    bad_value: str,
) -> None:
    ref = _as_dict(deepcopy(valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1()))
    ref[field] = bad_value

    with pytest.raises(ValueError):
        validate_doc_runtime_runtime_implementation_plan_surface_ref_v1(ref)


@pytest.mark.parametrize("positive_value", _POSITIVE_VALUES)
def test_runtime_implementation_plan_rejects_forbidden_positive_values(
    positive_value: str,
) -> None:
    ref = _as_dict(deepcopy(valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1()))
    ref["metadata"] = {"claim": positive_value}

    with pytest.raises(ValueError, match="forbidden positive value"):
        validate_doc_runtime_runtime_implementation_plan_surface_ref_v1(ref)


@pytest.mark.parametrize("material_field", _MATERIAL_FIELDS)
def test_runtime_implementation_plan_rejects_forbidden_material_fields(
    material_field: str,
) -> None:
    gate = _as_dict(deepcopy(valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()))
    gate[material_field] = "forbidden"

    with pytest.raises(ValueError, match="forbidden material field"):
        validate_doc_runtime_runtime_implementation_plan_gate_v1(gate)


def test_runtime_implementation_plan_modules_do_not_import_runtime_packages() -> None:
    root = _repo_root()
    paths = [
        root
        / "packages"
        / "zephyr-core"
        / "src"
        / "zephyr_core"
        / "contracts"
        / "v2"
        / "doc_runtime_runtime_implementation_plan_contracts.py",
        root
        / "packages"
        / "zephyr-core"
        / "src"
        / "zephyr_core"
        / "contracts"
        / "v2"
        / "doc_runtime_runtime_implementation_plan_fixtures.py",
    ]

    imported: set[str] = set()
    for path in paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])

    assert imported.isdisjoint(_FORBIDDEN_IMPORTS)
