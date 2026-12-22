from __future__ import annotations

import ast
import os
from collections.abc import Callable
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.doc_runtime_orchestration_plan_contracts import (
    canonical_doc_runtime_orchestration_boundary_set_json_v1,
    canonical_doc_runtime_orchestration_fallback_ref_json_v1,
    canonical_doc_runtime_orchestration_gate_json_v1,
    canonical_doc_runtime_orchestration_plan_ref_json_v1,
    canonical_doc_runtime_orchestration_recovery_ref_json_v1,
    canonical_doc_runtime_orchestration_worker_plan_ref_json_v1,
    sha256_doc_runtime_orchestration_boundary_set_v1,
    sha256_doc_runtime_orchestration_fallback_ref_v1,
    sha256_doc_runtime_orchestration_gate_v1,
    sha256_doc_runtime_orchestration_plan_ref_v1,
    sha256_doc_runtime_orchestration_recovery_ref_v1,
    sha256_doc_runtime_orchestration_worker_plan_ref_v1,
    validate_doc_runtime_orchestration_boundary_set_v1,
    validate_doc_runtime_orchestration_fallback_ref_v1,
    validate_doc_runtime_orchestration_gate_v1,
    validate_doc_runtime_orchestration_plan_ref_v1,
    validate_doc_runtime_orchestration_recovery_ref_v1,
    validate_doc_runtime_orchestration_worker_plan_ref_v1,
)
from zephyr_core.contracts.v2.doc_runtime_orchestration_plan_fixtures import (
    valid_doc_runtime_orchestration_boundary_set_fixture_v1,
    valid_doc_runtime_orchestration_fallback_ref_fixture_v1,
    valid_doc_runtime_orchestration_gate_fixture_v1,
    valid_doc_runtime_orchestration_plan_ref_fixture_v1,
    valid_doc_runtime_orchestration_recovery_ref_fixture_v1,
    valid_doc_runtime_orchestration_worker_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
    "orchestration_runtime_allowed",
    "route_handoff_runtime_allowed",
    "strategy_preflight_allowed",
    "worker_dispatch_allowed",
    "artifact_collection_allowed",
    "normalization_handoff_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "recovery_execution_allowed",
    "fast_worker_allowed",
    "hi_res_worker_allowed",
    "ocr_worker_allowed",
    "vlm_worker_allowed",
    "hybrid_worker_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
]
_MATERIAL_FIELDS = [
    "document_bytes",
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
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_orchestration_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_orchestration_plan_fixtures.py",
)


def _plan_payload() -> dict[str, object]:
    return dict(valid_doc_runtime_orchestration_plan_ref_fixture_v1())


def _worker_payload() -> dict[str, object]:
    return dict(valid_doc_runtime_orchestration_worker_plan_ref_fixture_v1())


def _fallback_payload() -> dict[str, object]:
    return dict(valid_doc_runtime_orchestration_fallback_ref_fixture_v1())


def _recovery_payload() -> dict[str, object]:
    return dict(valid_doc_runtime_orchestration_recovery_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_doc_runtime_orchestration_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return dict(valid_doc_runtime_orchestration_boundary_set_fixture_v1())


def test_doc_runtime_orchestration_plan_valid_fixtures_validate() -> None:
    assert (
        validate_doc_runtime_orchestration_plan_ref_v1(_plan_payload())["strategy_kind"] == "fast"
    )
    assert (
        validate_doc_runtime_orchestration_worker_plan_ref_v1(_worker_payload())["worker_kind"]
        == "fast_parser_worker_candidate"
    )
    assert (
        validate_doc_runtime_orchestration_fallback_ref_v1(_fallback_payload())["failure_kind"]
        == "worker_unavailable"
    )
    assert (
        validate_doc_runtime_orchestration_recovery_ref_v1(_recovery_payload())["failure_kind"]
        == "partial_failure_risk"
    )
    assert (
        validate_doc_runtime_orchestration_gate_v1(_gate_payload())["prerequisite_satisfied"]
        is False
    )
    assert validate_doc_runtime_orchestration_boundary_set_v1(_boundary_payload())["gates"]


def test_doc_runtime_orchestration_plan_canonical_json_and_sha256_are_deterministic() -> None:
    payloads = [
        (
            _plan_payload(),
            canonical_doc_runtime_orchestration_plan_ref_json_v1,
            sha256_doc_runtime_orchestration_plan_ref_v1,
        ),
        (
            _worker_payload(),
            canonical_doc_runtime_orchestration_worker_plan_ref_json_v1,
            sha256_doc_runtime_orchestration_worker_plan_ref_v1,
        ),
        (
            _fallback_payload(),
            canonical_doc_runtime_orchestration_fallback_ref_json_v1,
            sha256_doc_runtime_orchestration_fallback_ref_v1,
        ),
        (
            _recovery_payload(),
            canonical_doc_runtime_orchestration_recovery_ref_json_v1,
            sha256_doc_runtime_orchestration_recovery_ref_v1,
        ),
        (
            _gate_payload(),
            canonical_doc_runtime_orchestration_gate_json_v1,
            sha256_doc_runtime_orchestration_gate_v1,
        ),
        (
            _boundary_payload(),
            canonical_doc_runtime_orchestration_boundary_set_json_v1,
            sha256_doc_runtime_orchestration_boundary_set_v1,
        ),
    ]
    for payload, canonical, digest in payloads:
        assert canonical(payload) == canonical(deepcopy(payload))
        assert digest(payload) == digest(deepcopy(payload))
        assert len(digest(payload)) == 64


def test_doc_runtime_orchestration_plan_duplicate_refs_are_rejected() -> None:
    payload = _boundary_payload()
    plans = cast("list[dict[str, object]]", payload["orchestration_plans"])
    plans.append(dict(plans[0]))

    with pytest.raises(ValueError, match="orchestration_plan_ref"):
        validate_doc_runtime_orchestration_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("gate_key", "bad_ref"),
    [
        ("orchestration_plan_refs", "missing_orchestration_plan_ref"),
        ("worker_plan_refs", "missing_worker_plan_ref"),
        ("fallback_refs", "missing_fallback_ref"),
        ("recovery_refs", "missing_recovery_ref"),
    ],
)
def test_doc_runtime_orchestration_plan_missing_refs_are_rejected(
    gate_key: str, bad_ref: str
) -> None:
    payload = _boundary_payload()
    gate = cast("list[dict[str, object]]", payload["gates"])[0]
    gate[gate_key] = [bad_ref]

    with pytest.raises(ValueError, match="known"):
        validate_doc_runtime_orchestration_boundary_set_v1(payload)


@pytest.mark.parametrize("field_name", [*_FALSE_ONLY_FIELDS, "prerequisite_satisfied"])
def test_doc_runtime_orchestration_plan_false_only_gates_reject_true(field_name: str) -> None:
    payload = _gate_payload()
    payload[field_name] = True

    with pytest.raises(ValueError, match=field_name):
        validate_doc_runtime_orchestration_gate_v1(payload)


@pytest.mark.parametrize(
    ("field_name", "bad_value", "validator"),
    [
        ("strategy_kind", "streaming", validate_doc_runtime_orchestration_plan_ref_v1),
        ("worker_kind", "gpu_worker", validate_doc_runtime_orchestration_worker_plan_ref_v1),
        ("stage_kind", "runtime_execution", validate_doc_runtime_orchestration_plan_ref_v1),
        ("failure_kind", "provider_success", validate_doc_runtime_orchestration_fallback_ref_v1),
    ],
)
def test_doc_runtime_orchestration_plan_unsupported_literals_are_rejected(
    field_name: str, bad_value: str, validator: Callable[[object], object]
) -> None:
    payload = _fallback_payload() if field_name == "failure_kind" else _plan_payload()
    if field_name == "worker_kind":
        payload = _worker_payload()
    payload[field_name] = bad_value

    with pytest.raises(ValueError):
        validator(payload)


@pytest.mark.parametrize("decision_kind", ["approved", "runtime_ready", "provider_ready"])
def test_doc_runtime_orchestration_plan_positive_readiness_decisions_are_rejected(
    decision_kind: str,
) -> None:
    payload = _plan_payload()
    payload["decision_kind"] = decision_kind

    with pytest.raises(ValueError, match="readiness|unsupported"):
        validate_doc_runtime_orchestration_plan_ref_v1(payload)


@pytest.mark.parametrize("field_name", _MATERIAL_FIELDS)
def test_doc_runtime_orchestration_plan_material_payload_fields_are_rejected(
    field_name: str,
) -> None:
    payload = _plan_payload()
    payload[field_name] = "material_not_allowed"

    with pytest.raises(ValueError):
        validate_doc_runtime_orchestration_plan_ref_v1(payload)


def test_doc_runtime_orchestration_plan_nested_metadata_material_is_rejected() -> None:
    payload = _worker_payload()
    payload["metadata"] = {"nested": {"worker_result_payload": "not_allowed"}}

    with pytest.raises(ValueError, match="material"):
        validate_doc_runtime_orchestration_worker_plan_ref_v1(payload)


def test_doc_runtime_orchestration_plan_route_handoff_is_ref_only() -> None:
    payload = _plan_payload()
    validated = validate_doc_runtime_orchestration_plan_ref_v1(payload)

    assert validated["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert validated["route_capability_qa_ref"] == "p6k_route_capability_qa1_ref"
    assert "route_execution_payload" not in validated
    assert validated["route_handoff_runtime_allowed"] is False
    assert validated["strategy_preflight_allowed"] is False


def test_doc_runtime_orchestration_plan_test_imports_are_boundary_safe() -> None:
    repo_root = os.getcwd()
    for relative_path in _TEST_PATHS:
        path = os.path.join(repo_root, relative_path)
        tree = ast.parse(open(path, encoding="utf-8").read())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported = {alias.name for alias in node.names}
            elif isinstance(node, ast.ImportFrom):
                imported = {node.module or ""}
            else:
                continue
            assert not (imported & _FORBIDDEN_TEST_IMPORTS)
