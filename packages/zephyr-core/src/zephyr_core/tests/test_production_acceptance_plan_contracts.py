from __future__ import annotations

import ast
import os
from collections.abc import Callable
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.production_acceptance_plan_contracts import (
    canonical_production_acceptance_benchmark_plan_ref_json_v1,
    canonical_production_acceptance_boundary_set_json_v1,
    canonical_production_acceptance_budget_gate_ref_json_v1,
    canonical_production_acceptance_gate_json_v1,
    canonical_production_acceptance_matrix_ref_json_v1,
    canonical_production_acceptance_output_gate_ref_json_v1,
    canonical_production_acceptance_quality_gate_ref_json_v1,
    canonical_production_acceptance_recovery_gate_ref_json_v1,
    canonical_production_acceptance_stress_gate_ref_json_v1,
    sha256_production_acceptance_benchmark_plan_ref_v1,
    sha256_production_acceptance_boundary_set_v1,
    sha256_production_acceptance_budget_gate_ref_v1,
    sha256_production_acceptance_gate_v1,
    sha256_production_acceptance_matrix_ref_v1,
    sha256_production_acceptance_output_gate_ref_v1,
    sha256_production_acceptance_quality_gate_ref_v1,
    sha256_production_acceptance_recovery_gate_ref_v1,
    sha256_production_acceptance_stress_gate_ref_v1,
    validate_production_acceptance_benchmark_plan_ref_v1,
    validate_production_acceptance_boundary_set_v1,
    validate_production_acceptance_budget_gate_ref_v1,
    validate_production_acceptance_gate_v1,
    validate_production_acceptance_matrix_ref_v1,
    validate_production_acceptance_output_gate_ref_v1,
    validate_production_acceptance_quality_gate_ref_v1,
    validate_production_acceptance_recovery_gate_ref_v1,
    validate_production_acceptance_stress_gate_ref_v1,
)
from zephyr_core.contracts.v2.production_acceptance_plan_fixtures import (
    valid_production_acceptance_benchmark_plan_ref_fixture_v1,
    valid_production_acceptance_boundary_set_fixture_v1,
    valid_production_acceptance_budget_gate_ref_fixture_v1,
    valid_production_acceptance_gate_fixture_v1,
    valid_production_acceptance_matrix_ref_fixture_v1,
    valid_production_acceptance_output_gate_ref_fixture_v1,
    valid_production_acceptance_quality_gate_ref_fixture_v1,
    valid_production_acceptance_recovery_gate_ref_fixture_v1,
    valid_production_acceptance_stress_gate_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
    "production_acceptance_runtime_allowed",
    "benchmark_runner_allowed",
    "benchmark_dataset_allowed",
    "benchmark_scoring_allowed",
    "quality_scoring_allowed",
    "budget_measurement_allowed",
    "stress_test_execution_allowed",
    "recovery_test_execution_allowed",
    "route_handoff_runtime_allowed",
    "orchestration_runtime_allowed",
    "strategy_selection_allowed",
    "worker_dispatch_allowed",
    "artifact_collection_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "recovery_execution_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
]
_MATERIAL_FIELDS = [
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "quality_score_output",
    "latency_measurement",
    "memory_measurement",
    "gpu_measurement",
    "stress_test_result",
    "recovery_execution_result",
    "document_bytes",
    "document_text",
    "page_image",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "table_output",
    "route_execution_payload",
    "orchestration_runtime_config",
    "worker_dispatch_payload",
    "worker_result_payload",
    "artifact_payload",
    "normalization_payload",
    "fallback_execution_payload",
    "recovery_execution_payload",
    "file_path",
    "local_path",
    "endpoint_url",
    "download_url",
    "clone_url",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "dependency_spec",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "provider_response",
    "model_output",
    "source_execution_payload",
    "destination_execution_payload",
    "workflow_execution_payload",
    "job_execution_payload",
    "api_key",
    "token",
    "secret",
    "credential",
    "payload",
    "body",
    "data",
    "request",
    "response",
    "machine_evidence",
]
_FORBIDDEN_TEST_IMPORTS = {
    "zephyr_vlm",
    "unstructured",
    "paddleocr",
    "requests",
    "httpx",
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
    "huggingface_hub",
}
_TEST_PATHS = (
    "packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_fixtures.py",
)


def _matrix_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_matrix_ref_fixture_v1())


def _benchmark_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_benchmark_plan_ref_fixture_v1())


def _quality_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_quality_gate_ref_fixture_v1())


def _budget_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_budget_gate_ref_fixture_v1())


def _stress_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_stress_gate_ref_fixture_v1())


def _recovery_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_recovery_gate_ref_fixture_v1())


def _output_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_output_gate_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return dict(valid_production_acceptance_boundary_set_fixture_v1())


def test_production_acceptance_plan_valid_fixtures_validate() -> None:
    assert (
        validate_production_acceptance_matrix_ref_v1(_matrix_payload())["strategy_kind"] == "fast"
    )
    assert (
        validate_production_acceptance_benchmark_plan_ref_v1(_benchmark_payload())["metric_kind"]
        == "text_extraction_quality"
    )
    assert (
        validate_production_acceptance_quality_gate_ref_v1(_quality_payload())["metric_kind"]
        == "text_extraction_quality"
    )
    assert (
        validate_production_acceptance_budget_gate_ref_v1(_budget_payload())["budget_kind"]
        == "latency_ms_budget"
    )
    assert (
        validate_production_acceptance_stress_gate_ref_v1(_stress_payload())["stress_kind"]
        == "long_document"
    )
    assert (
        validate_production_acceptance_recovery_gate_ref_v1(_recovery_payload())[
            "failure_recovery_kind"
        ]
        == "timeout_recovery"
    )
    assert (
        validate_production_acceptance_output_gate_ref_v1(_output_payload())["metric_kind"]
        == "canonical_output_validity"
    )
    assert (
        validate_production_acceptance_gate_v1(_gate_payload())["prerequisite_satisfied"] is False
    )
    assert validate_production_acceptance_boundary_set_v1(_boundary_payload())["gates"]


def test_production_acceptance_plan_canonical_json_and_sha256_are_deterministic() -> None:
    payloads = [
        (
            _matrix_payload(),
            canonical_production_acceptance_matrix_ref_json_v1,
            sha256_production_acceptance_matrix_ref_v1,
        ),
        (
            _benchmark_payload(),
            canonical_production_acceptance_benchmark_plan_ref_json_v1,
            sha256_production_acceptance_benchmark_plan_ref_v1,
        ),
        (
            _quality_payload(),
            canonical_production_acceptance_quality_gate_ref_json_v1,
            sha256_production_acceptance_quality_gate_ref_v1,
        ),
        (
            _budget_payload(),
            canonical_production_acceptance_budget_gate_ref_json_v1,
            sha256_production_acceptance_budget_gate_ref_v1,
        ),
        (
            _stress_payload(),
            canonical_production_acceptance_stress_gate_ref_json_v1,
            sha256_production_acceptance_stress_gate_ref_v1,
        ),
        (
            _recovery_payload(),
            canonical_production_acceptance_recovery_gate_ref_json_v1,
            sha256_production_acceptance_recovery_gate_ref_v1,
        ),
        (
            _output_payload(),
            canonical_production_acceptance_output_gate_ref_json_v1,
            sha256_production_acceptance_output_gate_ref_v1,
        ),
        (
            _gate_payload(),
            canonical_production_acceptance_gate_json_v1,
            sha256_production_acceptance_gate_v1,
        ),
        (
            _boundary_payload(),
            canonical_production_acceptance_boundary_set_json_v1,
            sha256_production_acceptance_boundary_set_v1,
        ),
    ]
    for payload, canonical, digest in payloads:
        assert canonical(payload) == canonical(deepcopy(payload))
        assert digest(payload) == digest(deepcopy(payload))
        assert len(digest(payload)) == 64


def test_production_acceptance_plan_duplicate_refs_are_rejected() -> None:
    payload = _boundary_payload()
    matrices = cast("list[dict[str, object]]", payload["matrix_refs"])
    matrices.append(dict(matrices[0]))

    with pytest.raises(ValueError, match="matrix_ref"):
        validate_production_acceptance_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("gate_key", "bad_ref"),
    [
        ("matrix_refs", "missing_matrix_ref"),
        ("benchmark_plan_refs", "missing_benchmark_plan_ref"),
        ("quality_gate_refs", "missing_quality_gate_ref"),
        ("budget_gate_refs", "missing_budget_gate_ref"),
        ("stress_gate_refs", "missing_stress_gate_ref"),
        ("recovery_gate_refs", "missing_recovery_gate_ref"),
        ("output_gate_refs", "missing_output_gate_ref"),
    ],
)
def test_production_acceptance_plan_missing_refs_are_rejected(gate_key: str, bad_ref: str) -> None:
    payload = _boundary_payload()
    gate = cast("list[dict[str, object]]", payload["gates"])[0]
    gate[gate_key] = [bad_ref]

    with pytest.raises(ValueError, match="known"):
        validate_production_acceptance_boundary_set_v1(payload)


@pytest.mark.parametrize("field_name", [*_FALSE_ONLY_FIELDS, "prerequisite_satisfied"])
def test_production_acceptance_plan_false_only_gates_reject_true(field_name: str) -> None:
    payload = _gate_payload()
    payload[field_name] = True

    with pytest.raises(ValueError, match=field_name):
        validate_production_acceptance_gate_v1(payload)


@pytest.mark.parametrize(
    ("field_name", "bad_value", "validator"),
    [
        ("domain_kind", "runtime_acceptance", validate_production_acceptance_matrix_ref_v1),
        ("file_type_kind", "zip_archive", validate_production_acceptance_matrix_ref_v1),
        ("strategy_kind", "router", validate_production_acceptance_matrix_ref_v1),
        ("provider_kind", "provider_ready", validate_production_acceptance_matrix_ref_v1),
        ("metric_kind", "f1_score", validate_production_acceptance_matrix_ref_v1),
        ("budget_kind", "latency_ready", validate_production_acceptance_budget_gate_ref_v1),
        ("stress_kind", "benchmark_ready", validate_production_acceptance_stress_gate_ref_v1),
        (
            "failure_recovery_kind",
            "recovery_ready",
            validate_production_acceptance_recovery_gate_ref_v1,
        ),
    ],
)
def test_production_acceptance_plan_unsupported_literals_are_rejected(
    field_name: str,
    bad_value: str,
    validator: Callable[[object], object],
) -> None:
    payload_by_field = {
        "budget_kind": _budget_payload(),
        "stress_kind": _stress_payload(),
        "failure_recovery_kind": _recovery_payload(),
    }
    payload = payload_by_field.get(field_name, _matrix_payload())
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
        "worker_ready",
        "model_ready",
        "gpu_ready",
        "provider_ready",
    ],
)
def test_production_acceptance_plan_positive_readiness_decisions_are_rejected(
    bad_decision: str,
) -> None:
    payload = _matrix_payload()
    payload["decision_kind"] = bad_decision

    with pytest.raises(ValueError, match="readiness|unsupported"):
        validate_production_acceptance_matrix_ref_v1(payload)


@pytest.mark.parametrize("field_name", _MATERIAL_FIELDS)
def test_production_acceptance_plan_material_fields_are_rejected(field_name: str) -> None:
    payload = _matrix_payload()
    payload[field_name] = "blocked_material"

    with pytest.raises(ValueError, match="material|Machine Evidence|unsupported"):
        validate_production_acceptance_matrix_ref_v1(payload)


@pytest.mark.parametrize(
    "field_name",
    [
        "benchmark_execution_payload",
        "benchmark_dataset_payload",
        "scoring_output",
        "quality_score_output",
        "latency_measurement",
        "memory_measurement",
        "gpu_measurement",
        "stress_test_result",
        "recovery_execution_result",
        "parsed_document_output",
        "markdown_output",
        "dependency_spec",
        "root_pyproject_snippet",
        "uv_lock_entry",
        "provider_response",
    ],
)
def test_production_acceptance_plan_nested_material_metadata_is_rejected(
    field_name: str,
) -> None:
    payload = _benchmark_payload()
    payload["metadata"] = {"nested": {field_name: "blocked"}}

    with pytest.raises(ValueError, match="material"):
        validate_production_acceptance_benchmark_plan_ref_v1(payload)


def test_production_acceptance_plan_secrets_are_rejected() -> None:
    payload = _benchmark_payload()
    payload["metadata"] = {"api_key": "secret=value"}

    with pytest.raises(ValueError, match="secret"):
        validate_production_acceptance_benchmark_plan_ref_v1(payload)


def test_production_acceptance_plan_path_and_url_refs_are_rejected() -> None:
    payload = _matrix_payload()
    payload["route_capability_matrix_ref"] = "https://example.invalid/matrix"

    with pytest.raises(ValueError, match="path-safe|URLs|paths"):
        validate_production_acceptance_matrix_ref_v1(payload)


def test_production_acceptance_plan_benchmark_gate_links_must_reference_known_plan() -> None:
    payload = _boundary_payload()
    quality = cast("list[dict[str, object]]", payload["quality_gates"])[0]
    quality["benchmark_plan_ref"] = "missing_benchmark_ref"

    with pytest.raises(ValueError, match="benchmark_plan_ref"):
        validate_production_acceptance_boundary_set_v1(payload)


def test_production_acceptance_plan_tests_do_not_import_runtime_or_external_dependencies() -> None:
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
                for forbidden_import in _FORBIDDEN_TEST_IMPORTS
            )
        }
        assert not forbidden, f"{path} imports forbidden runtime dependencies: {sorted(forbidden)}"


def test_production_acceptance_plan_contract_imports_are_stdlib_only() -> None:
    path = os.path.join(
        "packages",
        "zephyr-core",
        "src",
        "zephyr_core",
        "contracts",
        "v2",
        "production_acceptance_plan_contracts.py",
    )
    tree = ast.parse(open(path, encoding="utf-8").read())
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module)

    assert imports <= {"__future__", "hashlib", "json", "re", "collections.abc", "typing"}
