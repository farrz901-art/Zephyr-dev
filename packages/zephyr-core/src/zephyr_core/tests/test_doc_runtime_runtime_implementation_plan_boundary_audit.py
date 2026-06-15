from __future__ import annotations

import ast
import json
import tomllib
from collections.abc import Mapping, Sequence
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts import v2 as contracts_v2
from zephyr_core.contracts.v2 import doc_runtime_runtime_implementation_plan_contracts as contracts
from zephyr_core.contracts.v2 import doc_runtime_runtime_implementation_plan_fixtures as fixtures

pytestmark = [pytest.mark.contract]

_CONTRACTS_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "doc_runtime_runtime_implementation_plan_contracts.py"
)
_FIXTURES_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "doc_runtime_runtime_implementation_plan_fixtures.py"
)
_PLAN_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_runtime_implementation_plan_contracts.py"
)
_PLAN_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_runtime_implementation_plan_fixtures.py"
)
_PLAN_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLAN1_BOUNDARY.md"
_PLAN_REPORT_PATH = "validation/p6k_doc_runtime_runtime_implementation_plan1_report.json"
_PLANNING_GATE_REPORT_PATH = (
    "validation/p6k_doc_runtime_runtime_implementation_planning_gate_report.json"
)
_V2_INIT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_VLM_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src/zephyr_vlm"
_VLM_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_CONTRACT_SYMBOLS = {
    "DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLAN_SCHEMA_VERSION",
    "DocRuntimeRuntimeImplementationPlanSurfaceKindV1",
    "DocRuntimeRuntimeImplementationPlanEntityKindV1",
    "DocRuntimeRuntimeImplementationPlanCapabilityKindV1",
    "DocRuntimeRuntimeImplementationPlanProjectionKindV1",
    "DocRuntimeRuntimeImplementationPlanStateKindV1",
    "DocRuntimeRuntimeImplementationPlanDecisionKindV1",
    "DocRuntimeRuntimeImplementationPlanReviewStatusV1",
    "DocRuntimeRuntimeImplementationPlanPrerequisiteKindV1",
    "DocRuntimeRuntimeImplementationPlanSurfaceRefV1",
    "ParserRuntimeImplementationPlanRefV1",
    "PartitionRuntimeImplementationPlanRefV1",
    "OCRRuntimeImplementationPlanRefV1",
    "VLMRuntimeImplementationPlanRefV1",
    "ProviderModelRuntimeImplementationPlanRefV1",
    "OutputRuntimeImplementationPlanRefV1",
    "BenchmarkRuntimeImplementationPlanRefV1",
    "RuntimeHandoffRuntimeImplementationPlanRefV1",
    "APIAndShellRuntimeImplementationPlanRefV1",
    "DocRuntimeRuntimeImplementationPlanReleaseGateRefV1",
    "DocRuntimeRuntimeImplementationPlanGateV1",
    "DocRuntimeRuntimeImplementationPlanBoundarySetV1",
}
_VALIDATOR_NAMES = {
    "validate_doc_runtime_runtime_implementation_plan_surface_ref_v1",
    "validate_parser_runtime_implementation_plan_ref_v1",
    "validate_partition_runtime_implementation_plan_ref_v1",
    "validate_ocr_runtime_implementation_plan_ref_v1",
    "validate_vlm_runtime_implementation_plan_ref_v1",
    "validate_provider_model_runtime_implementation_plan_ref_v1",
    "validate_output_runtime_implementation_plan_ref_v1",
    "validate_benchmark_runtime_implementation_plan_ref_v1",
    "validate_runtime_handoff_runtime_implementation_plan_ref_v1",
    "validate_api_and_shell_runtime_implementation_plan_ref_v1",
    "validate_doc_runtime_runtime_implementation_plan_release_gate_ref_v1",
    "validate_doc_runtime_runtime_implementation_plan_gate_v1",
    "validate_doc_runtime_runtime_implementation_plan_boundary_set_v1",
}
_CANONICAL_NAMES = {
    "canonical_doc_runtime_runtime_implementation_plan_surface_ref_json_v1",
    "canonical_parser_runtime_implementation_plan_ref_json_v1",
    "canonical_partition_runtime_implementation_plan_ref_json_v1",
    "canonical_ocr_runtime_implementation_plan_ref_json_v1",
    "canonical_vlm_runtime_implementation_plan_ref_json_v1",
    "canonical_provider_model_runtime_implementation_plan_ref_json_v1",
    "canonical_output_runtime_implementation_plan_ref_json_v1",
    "canonical_benchmark_runtime_implementation_plan_ref_json_v1",
    "canonical_runtime_handoff_runtime_implementation_plan_ref_json_v1",
    "canonical_api_and_shell_runtime_implementation_plan_ref_json_v1",
    "canonical_doc_runtime_runtime_implementation_plan_release_gate_ref_json_v1",
    "canonical_doc_runtime_runtime_implementation_plan_gate_json_v1",
    "canonical_doc_runtime_runtime_implementation_plan_boundary_set_json_v1",
}
_SHA_NAMES = {
    "sha256_doc_runtime_runtime_implementation_plan_surface_ref_v1",
    "sha256_parser_runtime_implementation_plan_ref_v1",
    "sha256_partition_runtime_implementation_plan_ref_v1",
    "sha256_ocr_runtime_implementation_plan_ref_v1",
    "sha256_vlm_runtime_implementation_plan_ref_v1",
    "sha256_provider_model_runtime_implementation_plan_ref_v1",
    "sha256_output_runtime_implementation_plan_ref_v1",
    "sha256_benchmark_runtime_implementation_plan_ref_v1",
    "sha256_runtime_handoff_runtime_implementation_plan_ref_v1",
    "sha256_api_and_shell_runtime_implementation_plan_ref_v1",
    "sha256_doc_runtime_runtime_implementation_plan_release_gate_ref_v1",
    "sha256_doc_runtime_runtime_implementation_plan_gate_v1",
    "sha256_doc_runtime_runtime_implementation_plan_boundary_set_v1",
}
_FIXTURE_VALIDATORS = [
    (
        fixtures.valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1,
        contracts.validate_doc_runtime_runtime_implementation_plan_surface_ref_v1,
    ),
    (
        fixtures.valid_parser_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_parser_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_partition_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_partition_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_ocr_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_ocr_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_vlm_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_vlm_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_provider_model_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_provider_model_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_output_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_output_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_benchmark_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_benchmark_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_runtime_handoff_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_runtime_handoff_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_api_and_shell_runtime_implementation_plan_ref_fixture_v1,
        contracts.validate_api_and_shell_runtime_implementation_plan_ref_v1,
    ),
    (
        fixtures.valid_doc_runtime_runtime_implementation_plan_release_gate_ref_fixture_v1,
        contracts.validate_doc_runtime_runtime_implementation_plan_release_gate_ref_v1,
    ),
    (
        fixtures.valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1,
        contracts.validate_doc_runtime_runtime_implementation_plan_gate_v1,
    ),
    (
        fixtures.valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1,
        contracts.validate_doc_runtime_runtime_implementation_plan_boundary_set_v1,
    ),
]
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
_POSITIVE_VALUES = {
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
}
_MATERIAL_FIELDS = {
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
}
_PLAN1_TRUE_FLAGS = {
    "known_unrelated_dirty_workspace_ignored",
    "doc_runtime_runtime_implementation_contracts_added",
    "doc_runtime_runtime_implementation_fixtures_added",
    "doc_runtime_runtime_implementation_tests_added",
    "runtime_implementation_plan_only",
    "runtime_implementation_not_approved",
    "runtime_implementation_not_started",
    "runtime_enablement_not_approved",
    "positive_runtime_implementation_claims_absent",
    "actual_implementation_planning_lock_verified",
    "actual_implementation_plan_only_still_locked",
    "actual_implementation_not_approved_still_locked",
    "actual_implementation_not_started_still_locked",
    "document_runtime_runtime_implementation_refs_only",
    "parser_runtime_implementation_refs_only",
    "partition_runtime_implementation_refs_only",
    "ocr_runtime_implementation_refs_only",
    "vlm_runtime_implementation_refs_only",
    "provider_model_runtime_implementation_refs_only",
    "output_runtime_implementation_refs_only",
    "benchmark_runtime_implementation_refs_only",
    "runtime_handoff_runtime_implementation_refs_only",
    "api_shell_product_handoff_runtime_refs_only",
    "dependency_package_runtime_refs_only",
    "doc_runtime_runtime_implementation_gates_false_only",
    "runtime_implementation_planning_gate_ref_only",
    "actual_implementation_lock_qa_ref_only",
    "actual_implementation_lock_manifest_ref_only",
    "actual_implementation_matrix_qa_ref_only",
    "actual_implementation_matrix_ref_only",
    "actual_implementation_plan_qa_ref_only",
    "actual_implementation_plan_contract_ref_only",
    "implementation_lock_refs_only",
    "readiness_lock_refs_only",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    "paddleocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
    "future_runtime_implementation_requires_new_explicit_phase",
    "future_document_runtime_implementation_requires_new_explicit_phase",
    "future_parser_runtime_requires_new_explicit_phase",
    "future_ocr_runtime_requires_new_explicit_phase",
    "future_vlm_provider_runtime_requires_new_explicit_phase",
    "future_output_implementation_requires_new_explicit_phase",
    "future_benchmark_execution_requires_new_explicit_phase",
    "future_api_shell_product_runtime_requires_new_explicit_phase",
    "future_dependency_or_package_change_requires_new_explicit_phase",
}
_FALSE_REPORT_FLAGS = {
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
}
_FORBIDDEN_PLAN_RUNTIME_PATH_PARTS = (
    "doc_runtime_runtime.py",
    "document_runtime.py",
    "parser_runtime.py",
    "partition_runtime.py",
    "ocr_runtime.py",
    "vlm_runtime.py",
    "local_document_vlm.py",
    "provider_connection.py",
    "model_download.py",
    "benchmark_runner.py",
)


def _repo_root() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / ".git").exists():
            return parent
    raise AssertionError("repo root not found")


def _read_json(relative_path: str) -> dict[str, object]:
    return cast(
        "dict[str, object]",
        json.loads((_repo_root() / relative_path).read_text(encoding="utf-8")),
    )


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


def _walk_values(value: object) -> list[object]:
    found: list[object] = [value]
    if isinstance(value, Mapping):
        for nested in cast("Mapping[object, object]", value).values():
            found.extend(_walk_values(nested))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            found.extend(_walk_values(nested))
    return found


def _source_imports(relative_path: str) -> set[str]:
    root = _repo_root()
    tree = ast.parse((root / relative_path).read_text(encoding="utf-8"))
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module.split(".")[0])
    return imports


def _iter_files_without_egg_info(relative_path: str) -> list[Path]:
    root = _repo_root() / relative_path
    if not root.exists():
        return []
    return [
        path
        for path in root.rglob("*")
        if path.is_file()
        and "__pycache__" not in path.parts
        and not any(part.endswith(".egg-info") for part in path.parts)
    ]


def test_plan1_artifacts_exist_and_exports_are_present() -> None:
    root = _repo_root()
    for relative_path in (
        _CONTRACTS_PATH,
        _FIXTURES_PATH,
        _PLAN_CONTRACT_TEST_PATH,
        _PLAN_FIXTURE_TEST_PATH,
        _PLAN_DOC_PATH,
        _PLAN_REPORT_PATH,
        _V2_INIT_PATH,
    ):
        assert (root / relative_path).exists()

    for name in _CONTRACT_SYMBOLS | _VALIDATOR_NAMES | _CANONICAL_NAMES | _SHA_NAMES:
        assert hasattr(contracts, name)
        assert hasattr(contracts_v2, name)

    v2_init_text = (root / _V2_INIT_PATH).read_text(encoding="utf-8")
    assert "doc_runtime_runtime_implementation_plan_contracts" in v2_init_text
    assert "doc_runtime_runtime_implementation_plan_fixtures" in v2_init_text


def test_plan1_fixtures_validate_with_safe_contract_validators() -> None:
    for fixture, validator in _FIXTURE_VALIDATORS:
        value = fixture()
        assert validator(value)


def test_plan1_boundary_semantics_and_reports_are_consistent() -> None:
    plan_report = _read_json(_PLAN_REPORT_PATH)
    gate_report = _read_json(_PLANNING_GATE_REPORT_PATH)

    for flag in _PLAN1_TRUE_FLAGS:
        assert plan_report[flag] is True
    for flag in _FALSE_REPORT_FLAGS:
        assert plan_report[flag] is False
    assert plan_report["ideal_kernel_route_health"] == "healthy"

    assert gate_report["selected_next_route_decision"] == "requires_runtime_implementation_plan1"
    assert gate_report["runtime_implementation_not_approved"] is True
    assert gate_report["runtime_implementation_not_started"] is True
    assert gate_report["runtime_enablement_not_approved"] is True
    for flag in _FALSE_REPORT_FLAGS:
        assert gate_report[flag] is False
    assert gate_report["ideal_kernel_route_health"] == "healthy"

    text = (_repo_root() / _PLAN_DOC_PATH).read_text(encoding="utf-8") + json.dumps(
        plan_report, sort_keys=True
    )
    for phrase in (
        "plan only",
        "not approved",
        "not started",
        "runtime enablement is not approved",
        "refs-only",
        "PublicElementV1",
        "Markdown",
        "DeepSeek-OCR",
    ):
        assert phrase in text


@pytest.mark.parametrize("field", sorted(_FALSE_ONLY_FIELDS))
def test_plan1_false_only_gates_reject_true(field: str) -> None:
    gate = cast(
        "dict[str, object]",
        deepcopy(fixtures.valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()),
    )
    gate[field] = True

    with pytest.raises(ValueError, match=f"{field} must be false"):
        contracts.validate_doc_runtime_runtime_implementation_plan_gate_v1(gate)


@pytest.mark.parametrize("positive_value", sorted(_POSITIVE_VALUES))
def test_plan1_forbidden_positive_values_are_rejected(positive_value: str) -> None:
    ref = cast(
        "dict[str, object]",
        deepcopy(fixtures.valid_doc_runtime_runtime_implementation_plan_surface_ref_fixture_v1()),
    )
    ref["metadata"] = {"claim": positive_value}

    with pytest.raises(ValueError, match="forbidden positive value"):
        contracts.validate_doc_runtime_runtime_implementation_plan_surface_ref_v1(ref)


@pytest.mark.parametrize("material_field", sorted(_MATERIAL_FIELDS))
def test_plan1_forbidden_material_fields_are_rejected(material_field: str) -> None:
    gate = cast(
        "dict[str, object]",
        deepcopy(fixtures.valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1()),
    )
    gate[material_field] = "forbidden"

    with pytest.raises(ValueError, match="forbidden material field"):
        contracts.validate_doc_runtime_runtime_implementation_plan_gate_v1(gate)


def test_plan1_contracts_and_fixtures_do_not_import_runtime_packages() -> None:
    forbidden_imports = {
        "zephyr_vlm",
        "unstructured",
        "paddleocr",
        "torch",
        "transformers",
        "openai",
        "anthropic",
        "boto3",
    }

    assert _source_imports(_CONTRACTS_PATH).isdisjoint(forbidden_imports)
    assert _source_imports(_FIXTURES_PATH).isdisjoint(forbidden_imports)


def test_plan1_payloads_have_no_forbidden_positive_or_material_values() -> None:
    boundary = fixtures.valid_doc_runtime_runtime_implementation_plan_boundary_set_fixture_v1()
    plan_report = _read_json(_PLAN_REPORT_PATH)
    found_values = {item for item in _walk_values(boundary) if isinstance(item, str)}
    found_strings = {item for item in _walk(boundary) if isinstance(item, str)}

    assert found_values.isdisjoint(_POSITIVE_VALUES)
    assert found_strings.isdisjoint(_MATERIAL_FIELDS)
    assert "runtime_implementation_plan_only" in found_strings
    assert plan_report["positive_runtime_implementation_claims_absent"] is True


def test_runtime_absence_and_package_dependency_invariants() -> None:
    root = _repo_root()

    assert not (root / "packages/zephyr-ocr").exists()
    for relative_part in _FORBIDDEN_PLAN_RUNTIME_PATH_PARTS:
        assert not (root / "packages/zephyr-core/src/zephyr_core" / relative_part).exists()
        assert not (
            root / "packages/zephyr-core/src/zephyr_core/contracts/v2" / relative_part
        ).exists()

    root_pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    assert "project" in root_pyproject
    assert (root / "uv.lock").exists()

    vlm_pyproject = tomllib.loads((root / _VLM_PYPROJECT_PATH).read_text(encoding="utf-8"))
    assert vlm_pyproject["project"]["dependencies"] == []

    vlm_source_files = {path.name for path in _iter_files_without_egg_info(_VLM_SOURCE_ROOT)}
    assert vlm_source_files == {"__init__.py", "py.typed", "runtime.py"}

    runtime_text = (root / _VLM_RUNTIME_PATH).read_text(encoding="utf-8")
    assert "RUNTIME_SKELETON_STATUS" in runtime_text
    assert "skeleton_only" in runtime_text
    assert "RUNTIME_READY: Final[bool] = False" in runtime_text
    assert "PROVIDER_CALL_AVAILABLE: Final[bool] = False" in runtime_text


def test_plan1_existing_tests_cover_boundary_rejections() -> None:
    root = _repo_root()
    contract_test_text = (root / _PLAN_CONTRACT_TEST_PATH).read_text(encoding="utf-8")
    fixture_test_text = (root / _PLAN_FIXTURE_TEST_PATH).read_text(encoding="utf-8")
    combined = contract_test_text + fixture_test_text

    for expected in (
        "test_runtime_implementation_plan_gate_rejects_true_gate_values",
        "test_runtime_implementation_plan_rejects_forbidden_positive_values",
        "test_runtime_implementation_plan_rejects_forbidden_material_fields",
        "test_runtime_implementation_plan_fixture_prerequisites_are_refs_only",
    ):
        assert expected in combined
