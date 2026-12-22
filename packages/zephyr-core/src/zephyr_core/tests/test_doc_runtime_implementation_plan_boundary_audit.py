from __future__ import annotations

import ast
import json
import tomllib
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from pathlib import Path
from types import ModuleType
from typing import cast

import pytest

import zephyr_core.contracts.v2 as contracts_v2
from zephyr_core.contracts.v2 import doc_runtime_implementation_plan_contracts as contracts
from zephyr_core.contracts.v2 import doc_runtime_implementation_plan_fixtures as fixtures

pytestmark = [pytest.mark.contract]

_ROOT = Path(__file__).resolve().parents[5]
_CONTRACT_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/doc_runtime_implementation_plan_contracts.py"
)
_FIXTURE_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/doc_runtime_implementation_plan_fixtures.py"
)
_EXPORT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_implementation_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_implementation_plan_fixtures.py"
)
_PLAN_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_IMPLEMENTATION_PLAN1_BOUNDARY.md"
_PLAN_REPORT_PATH = "validation/p6k_doc_runtime_implementation_plan1_report.json"
_GATE_REPORT_PATH = (
    "validation/p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_report.json"
)
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_PACKAGE_ROOT = "packages/zephyr-vlm/src/zephyr_vlm"
_VLM_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_SYMBOLS = {
    "DOC_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION",
    "DocRuntimeImplementationPlanSurfaceKindV1",
    "DocRuntimeImplementationPlanEntityKindV1",
    "DocRuntimeImplementationPlanCapabilityKindV1",
    "DocRuntimeImplementationPlanProjectionKindV1",
    "DocRuntimeImplementationPlanStateKindV1",
    "DocRuntimeImplementationPlanDecisionKindV1",
    "DocRuntimeImplementationPlanReviewStatusV1",
    "DocRuntimeImplementationPlanPrerequisiteKindV1",
    "DocRuntimeImplementationPlanSurfaceRefV1",
    "ParserImplementationPlanRefV1",
    "PartitionImplementationPlanRefV1",
    "OCRImplementationPlanRefV1",
    "VLMImplementationPlanRefV1",
    "ProviderModelImplementationPlanRefV1",
    "OutputImplementationPlanRefV1",
    "BenchmarkImplementationPlanRefV1",
    "RuntimeHandoffImplementationPlanRefV1",
    "APIAndShellImplementationPlanRefV1",
    "DocRuntimeImplementationPlanReleaseGateRefV1",
    "DocRuntimeImplementationPlanGateV1",
    "DocRuntimeImplementationPlanBoundarySetV1",
    "validate_doc_runtime_implementation_plan_surface_ref_v1",
    "validate_parser_implementation_plan_ref_v1",
    "validate_partition_implementation_plan_ref_v1",
    "validate_ocr_implementation_plan_ref_v1",
    "validate_vlm_implementation_plan_ref_v1",
    "validate_provider_model_implementation_plan_ref_v1",
    "validate_output_implementation_plan_ref_v1",
    "validate_benchmark_implementation_plan_ref_v1",
    "validate_runtime_handoff_implementation_plan_ref_v1",
    "validate_api_and_shell_implementation_plan_ref_v1",
    "validate_doc_runtime_implementation_plan_release_gate_ref_v1",
    "validate_doc_runtime_implementation_plan_gate_v1",
    "validate_doc_runtime_implementation_plan_boundary_set_v1",
    "canonical_doc_runtime_implementation_plan_surface_ref_json_v1",
    "canonical_parser_implementation_plan_ref_json_v1",
    "canonical_partition_implementation_plan_ref_json_v1",
    "canonical_ocr_implementation_plan_ref_json_v1",
    "canonical_vlm_implementation_plan_ref_json_v1",
    "canonical_provider_model_implementation_plan_ref_json_v1",
    "canonical_output_implementation_plan_ref_json_v1",
    "canonical_benchmark_implementation_plan_ref_json_v1",
    "canonical_runtime_handoff_implementation_plan_ref_json_v1",
    "canonical_api_and_shell_implementation_plan_ref_json_v1",
    "canonical_doc_runtime_implementation_plan_release_gate_ref_json_v1",
    "canonical_doc_runtime_implementation_plan_gate_json_v1",
    "canonical_doc_runtime_implementation_plan_boundary_set_json_v1",
    "sha256_doc_runtime_implementation_plan_surface_ref_v1",
    "sha256_parser_implementation_plan_ref_v1",
    "sha256_partition_implementation_plan_ref_v1",
    "sha256_ocr_implementation_plan_ref_v1",
    "sha256_vlm_implementation_plan_ref_v1",
    "sha256_provider_model_implementation_plan_ref_v1",
    "sha256_output_implementation_plan_ref_v1",
    "sha256_benchmark_implementation_plan_ref_v1",
    "sha256_runtime_handoff_implementation_plan_ref_v1",
    "sha256_api_and_shell_implementation_plan_ref_v1",
    "sha256_doc_runtime_implementation_plan_release_gate_ref_v1",
    "sha256_doc_runtime_implementation_plan_gate_v1",
    "sha256_doc_runtime_implementation_plan_boundary_set_v1",
}
_REQUIRED_FIXTURES = {
    "valid_doc_runtime_implementation_plan_surface_ref_fixture_v1",
    "valid_parser_implementation_plan_ref_fixture_v1",
    "valid_partition_implementation_plan_ref_fixture_v1",
    "valid_ocr_implementation_plan_ref_fixture_v1",
    "valid_vlm_implementation_plan_ref_fixture_v1",
    "valid_provider_model_implementation_plan_ref_fixture_v1",
    "valid_output_implementation_plan_ref_fixture_v1",
    "valid_benchmark_implementation_plan_ref_fixture_v1",
    "valid_runtime_handoff_implementation_plan_ref_fixture_v1",
    "valid_api_and_shell_implementation_plan_ref_fixture_v1",
    "valid_doc_runtime_implementation_plan_release_gate_ref_fixture_v1",
    "valid_doc_runtime_implementation_plan_gate_fixture_v1",
    "valid_doc_runtime_implementation_plan_boundary_set_fixture_v1",
}
_FALSE_GATE_FIELDS = [
    "implementation_allowed",
    "implementation_started",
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
    "prerequisite_satisfied",
]
_FORBIDDEN_POSITIVE_VALUES = [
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
    "implementation_allowed",
    "implementation_started",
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
_FORBIDDEN_FIELDS = [
    "implementation_payload",
    "implementation_plan_payload",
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
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
]
_REQUIRED_PLAN_TRUE_FLAGS = [
    "known_unrelated_dirty_workspace_ignored",
    "doc_runtime_implementation_contracts_added",
    "doc_runtime_implementation_fixtures_added",
    "doc_runtime_implementation_tests_added",
    "implementation_planning_only",
    "implementation_not_approved",
    "implementation_not_started",
    "runtime_enablement_not_approved",
    "document_runtime_implementation_refs_only",
    "parser_implementation_refs_only",
    "partition_implementation_refs_only",
    "ocr_implementation_refs_only",
    "vlm_implementation_refs_only",
    "provider_model_implementation_refs_only",
    "output_implementation_refs_only",
    "benchmark_implementation_refs_only",
    "runtime_handoff_implementation_refs_only",
    "api_shell_product_handoff_refs_only",
    "doc_runtime_implementation_gates_false_only",
    "post_lock_planning_gate_ref_only",
    "readiness_lock_qa_ref_only",
    "readiness_lock_manifest_ref_only",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    "paddleocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
    "future_actual_doc_runtime_implementation_requires_new_explicit_phase",
    "future_parser_runtime_requires_new_explicit_phase",
    "future_ocr_runtime_requires_new_explicit_phase",
    "future_vlm_provider_runtime_requires_new_explicit_phase",
    "future_output_implementation_requires_new_explicit_phase",
]
_REQUIRED_FALSE_FLAGS = [
    "document_runtime_added",
    "parser_runtime_added",
    "partition_runtime_added",
    "unstructured_call_added",
    "ocr_runtime_added",
    "paddleocr_call_added",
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
]
_FORBIDDEN_IMPORTS = {
    "zephyr_vlm",
    "unstructured",
    "paddleocr",
    "requests",
    "httpx",
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "openai",
    "anthropic",
    "google.cloud",
}
_FORBIDDEN_NEW_RUNTIME_PATHS = [
    "packages/zephyr-core/src/zephyr_core/doc_runtime",
    "packages/zephyr-core/src/zephyr_core/parser_runtime",
    "packages/zephyr-core/src/zephyr_core/partition_runtime",
    "packages/zephyr-core/src/zephyr_core/ocr_runtime",
    "packages/zephyr-core/src/zephyr_core/provider_runtime",
    "packages/zephyr-core/src/zephyr_core/model_runtime",
    "packages/zephyr-core/src/zephyr_core/hybrid_worker_runtime",
    "packages/zephyr-core/src/zephyr_core/public_api",
    "packages/zephyr-core/src/zephyr_core/web",
    "packages/zephyr-core/src/zephyr_core/benchmark",
    "packages/zephyr-ocr",
]


def _path(rel_path: str) -> Path:
    return _ROOT / rel_path


def _read_text(rel_path: str) -> str:
    return _path(rel_path).read_text(encoding="utf-8")


def _read_json(rel_path: str) -> Mapping[str, object]:
    payload = json.loads(_read_text(rel_path))
    assert isinstance(payload, Mapping)
    return cast("Mapping[str, object]", payload)


def _module_names(module: ModuleType) -> set[str]:
    return set(dir(module))


def _callable(module: ModuleType, name: str) -> Callable[[object], object]:
    value = getattr(module, name)
    assert callable(value)
    return cast("Callable[[object], object]", value)


def _fixture(name: str) -> object:
    value = getattr(fixtures, name)
    assert callable(value)
    return cast("Callable[[], object]", value)()


def _gate_payload() -> dict[str, object]:
    return dict(
        cast(
            "Mapping[str, object]",
            _fixture("valid_doc_runtime_implementation_plan_gate_fixture_v1"),
        )
    )


def _surface_payload() -> dict[str, object]:
    return dict(
        cast(
            "Mapping[str, object]",
            _fixture("valid_doc_runtime_implementation_plan_surface_ref_fixture_v1"),
        )
    )


def _walk(value: object) -> list[object]:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        return list(mapping.keys()) + list(mapping.values())
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return list(cast("Sequence[object]", value))
    return []


def _all_strings(value: object) -> set[str]:
    pending: list[object] = [value]
    strings: set[str] = set()
    while pending:
        current = pending.pop()
        if isinstance(current, str):
            strings.add(current)
        pending.extend(_walk(current))
    return strings


def test_doc_runtime_implementation_plan_artifacts_exist_and_exports_are_present() -> None:
    for rel_path in (
        _CONTRACT_PATH,
        _FIXTURE_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _PLAN_DOC_PATH,
        _PLAN_REPORT_PATH,
    ):
        assert _path(rel_path).is_file()
    exported = _module_names(contracts_v2)
    assert _module_names(contracts) >= _REQUIRED_SYMBOLS
    assert _module_names(fixtures) >= _REQUIRED_FIXTURES
    assert exported >= _REQUIRED_SYMBOLS
    assert exported >= _REQUIRED_FIXTURES
    export_text = _read_text(_EXPORT_PATH)
    for name in _REQUIRED_SYMBOLS | _REQUIRED_FIXTURES:
        assert name in export_text


def test_doc_runtime_implementation_plan_fixtures_validate() -> None:
    fixture_to_validator = {
        "valid_doc_runtime_implementation_plan_surface_ref_fixture_v1": (
            "validate_doc_runtime_implementation_plan_surface_ref_v1"
        ),
        "valid_parser_implementation_plan_ref_fixture_v1": (
            "validate_parser_implementation_plan_ref_v1"
        ),
        "valid_partition_implementation_plan_ref_fixture_v1": (
            "validate_partition_implementation_plan_ref_v1"
        ),
        "valid_ocr_implementation_plan_ref_fixture_v1": ("validate_ocr_implementation_plan_ref_v1"),
        "valid_vlm_implementation_plan_ref_fixture_v1": ("validate_vlm_implementation_plan_ref_v1"),
        "valid_provider_model_implementation_plan_ref_fixture_v1": (
            "validate_provider_model_implementation_plan_ref_v1"
        ),
        "valid_output_implementation_plan_ref_fixture_v1": (
            "validate_output_implementation_plan_ref_v1"
        ),
        "valid_benchmark_implementation_plan_ref_fixture_v1": (
            "validate_benchmark_implementation_plan_ref_v1"
        ),
        "valid_runtime_handoff_implementation_plan_ref_fixture_v1": (
            "validate_runtime_handoff_implementation_plan_ref_v1"
        ),
        "valid_api_and_shell_implementation_plan_ref_fixture_v1": (
            "validate_api_and_shell_implementation_plan_ref_v1"
        ),
        "valid_doc_runtime_implementation_plan_release_gate_ref_fixture_v1": (
            "validate_doc_runtime_implementation_plan_release_gate_ref_v1"
        ),
        "valid_doc_runtime_implementation_plan_gate_fixture_v1": (
            "validate_doc_runtime_implementation_plan_gate_v1"
        ),
        "valid_doc_runtime_implementation_plan_boundary_set_fixture_v1": (
            "validate_doc_runtime_implementation_plan_boundary_set_v1"
        ),
    }
    for fixture_name, validator_name in fixture_to_validator.items():
        assert _callable(contracts, validator_name)(_fixture(fixture_name))


def test_doc_runtime_implementation_plan_boundary_semantics_in_doc_report_and_fixtures() -> None:
    report = _read_json(_PLAN_REPORT_PATH)
    doc_text = _read_text(_PLAN_DOC_PATH).lower()
    boundary = _fixture("valid_doc_runtime_implementation_plan_boundary_set_fixture_v1")
    strings = _all_strings(boundary)
    assert "implementation planning means implementation-plan review contracts only" in doc_text
    assert "implementation is not approved" in doc_text
    assert "implementation has not started" in doc_text
    assert "runtime enablement is not approved" in doc_text
    assert "publicelementv1" in doc_text
    assert "elements.jsonl" in doc_text
    assert "markdown remains a future derived export planning route" in doc_text
    assert "paddleocr ocr/layout/ocr-agent" in doc_text
    assert "deepseek-ocr / deepseek-ocr-2" in doc_text
    for flag in _REQUIRED_PLAN_TRUE_FLAGS:
        assert report[flag] is True
    for flag in _REQUIRED_FALSE_FLAGS:
        assert report[flag] is False
    assert report["ideal_kernel_route_health"] == "healthy"
    assert "p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_ref" in strings
    assert "p6k_doc_runtime_readiness_lock_qa1_ref" in strings
    assert "p6k_doc_runtime_readiness_lock1_manifest_ref" in strings


@pytest.mark.parametrize("field", _FALSE_GATE_FIELDS)
def test_doc_runtime_implementation_plan_false_only_gates_reject_true(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True
    with pytest.raises(ValueError):
        contracts.validate_doc_runtime_implementation_plan_gate_v1(payload)


@pytest.mark.parametrize("value", _FORBIDDEN_POSITIVE_VALUES)
def test_doc_runtime_implementation_plan_forbidden_positive_values_rejected(value: str) -> None:
    gate = _gate_payload()
    gate["decision_kind"] = value
    with pytest.raises(ValueError):
        contracts.validate_doc_runtime_implementation_plan_gate_v1(gate)
    surface = _surface_payload()
    surface["review_status"] = value
    with pytest.raises(ValueError):
        contracts.validate_doc_runtime_implementation_plan_surface_ref_v1(surface)
    surface = _surface_payload()
    surface["state_kind"] = value
    with pytest.raises(ValueError):
        contracts.validate_doc_runtime_implementation_plan_surface_ref_v1(surface)


@pytest.mark.parametrize("field", _FORBIDDEN_FIELDS)
def test_doc_runtime_implementation_plan_forbidden_material_fields_rejected(field: str) -> None:
    payload = _surface_payload()
    payload["metadata"] = {"nested": {field: "forbidden"}}
    with pytest.raises(ValueError):
        contracts.validate_doc_runtime_implementation_plan_surface_ref_v1(payload)


def test_doc_runtime_implementation_plan_fixture_payloads_are_refs_only() -> None:
    boundary = _fixture("valid_doc_runtime_implementation_plan_boundary_set_fixture_v1")

    def assert_no_positive_decision_state(value: object) -> None:
        if isinstance(value, Mapping):
            mapping = cast("Mapping[object, object]", value)
            for key, nested in mapping.items():
                if key in {"decision_kind", "review_status", "state_kind"}:
                    assert nested not in _FORBIDDEN_POSITIVE_VALUES
                assert_no_positive_decision_state(nested)
        elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
            for nested in cast("Sequence[object]", value):
                assert_no_positive_decision_state(nested)

    assert_no_positive_decision_state(boundary)
    assert not (set(_FORBIDDEN_FIELDS) & _all_strings(boundary))
    for field in _FALSE_GATE_FIELDS:
        gate = _gate_payload()
        assert gate[field] is False


def test_doc_runtime_implementation_plan_no_forbidden_imports_or_external_runtime_calls() -> None:
    for rel_path in (_CONTRACT_PATH, _FIXTURE_PATH, _CONTRACT_TEST_PATH, _FIXTURE_TEST_PATH):
        tree = ast.parse(_read_text(rel_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name not in _FORBIDDEN_IMPORTS
            if isinstance(node, ast.ImportFrom) and node.module is not None:
                assert node.module not in _FORBIDDEN_IMPORTS
    contract_text = _read_text(_CONTRACT_PATH)
    assert "subprocess" not in contract_text
    assert "requests." not in contract_text
    assert "httpx." not in contract_text


def test_doc_runtime_implementation_plan_no_new_runtime_paths_exist() -> None:
    for rel_path in _FORBIDDEN_NEW_RUNTIME_PATHS:
        assert not _path(rel_path).exists()


def test_doc_runtime_implementation_plan_root_package_dependency_invariants() -> None:
    root_pyproject = _read_text(_ROOT_PYPROJECT_PATH)
    uv_lock = _read_text(_UV_LOCK_PATH)
    package_pyproject = tomllib.loads(_read_text(_PACKAGE_PYPROJECT_PATH))
    project_table = cast("Mapping[str, object]", package_pyproject["project"])
    assert "doc-runtime-implementation" not in root_pyproject
    assert "doc-runtime-implementation" not in uv_lock
    assert project_table["dependencies"] == []
    vlm_files = {
        path.name
        for path in _path(_VLM_PACKAGE_ROOT).iterdir()
        if not path.name.endswith(".egg-info") and path.name != "__pycache__"
    }
    assert vlm_files == {"__init__.py", "py.typed", "runtime.py"}
    runtime_text = _read_text(_VLM_RUNTIME_PATH)
    assert 'RUNTIME_SKELETON_STATUS: Final[str] = "skeleton_only"' in runtime_text
    assert "RUNTIME_READY: Final[bool] = False" in runtime_text
    assert "PROVIDER_CALL_AVAILABLE: Final[bool] = False" in runtime_text
    assert not _path("packages/zephyr-ocr").exists()


def test_doc_runtime_implementation_plan_report_consistency() -> None:
    report = _read_json(_PLAN_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1"
    assert report["baseline_sha"] == "5c74abe101c0924890bc16fe93f851b057a51d42"
    for flag in _REQUIRED_PLAN_TRUE_FLAGS:
        assert report[flag] is True
    for flag in _REQUIRED_FALSE_FLAGS:
        assert report[flag] is False
    assert report["ideal_kernel_route_health"] == "healthy"


def test_post_lock_planning_gate_report_remains_consistent() -> None:
    report = _read_json(_GATE_REPORT_PATH)
    assert report["selected_next_route_decision"] == "requires_implementation_planning_gate"
    assert report["runtime_enablement_not_approved"] is True
    assert report["implementation_not_started"] is True
    assert report["implementation_planning_only"] is True
    for flag in _REQUIRED_FALSE_FLAGS:
        if flag in report:
            assert report[flag] is False
    assert report["ideal_kernel_route_health"] == "healthy"


def test_doc_runtime_implementation_plan_duplicate_boundary_refs_rejected() -> None:
    boundary = dict(
        deepcopy(
            cast(
                "Mapping[str, object]",
                _fixture("valid_doc_runtime_implementation_plan_boundary_set_fixture_v1"),
            )
        )
    )
    parser_plans = list(cast("Sequence[object]", boundary["parser_implementation_plans"]))
    parser_plans.append(parser_plans[0])
    boundary["parser_implementation_plans"] = parser_plans
    with pytest.raises(ValueError, match="duplicate refs"):
        contracts.validate_doc_runtime_implementation_plan_boundary_set_v1(boundary)
