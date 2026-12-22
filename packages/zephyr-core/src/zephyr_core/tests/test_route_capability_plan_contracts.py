from __future__ import annotations

import ast
import os
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.route_capability_plan_contracts import (
    canonical_route_capability_boundary_set_json_v1,
    canonical_route_capability_eligibility_ref_json_v1,
    canonical_route_capability_fallback_policy_ref_json_v1,
    canonical_route_capability_gate_json_v1,
    canonical_route_capability_ref_json_v1,
    canonical_route_capability_strategy_plan_ref_json_v1,
    sha256_route_capability_boundary_set_v1,
    sha256_route_capability_eligibility_ref_v1,
    sha256_route_capability_fallback_policy_ref_v1,
    sha256_route_capability_gate_v1,
    sha256_route_capability_ref_v1,
    sha256_route_capability_strategy_plan_ref_v1,
    validate_route_capability_boundary_set_v1,
    validate_route_capability_eligibility_ref_v1,
    validate_route_capability_fallback_policy_ref_v1,
    validate_route_capability_gate_v1,
    validate_route_capability_ref_v1,
    validate_route_capability_strategy_plan_ref_v1,
)
from zephyr_core.contracts.v2.route_capability_plan_fixtures import (
    valid_route_capability_boundary_set_fixture_v1,
    valid_route_capability_eligibility_ref_fixture_v1,
    valid_route_capability_fallback_policy_ref_fixture_v1,
    valid_route_capability_gate_fixture_v1,
    valid_route_capability_ref_fixture_v1,
    valid_route_capability_strategy_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
    "routing_runtime_allowed",
    "file_level_routing_allowed",
    "page_level_routing_allowed",
    "strategy_selection_allowed",
    "capability_evaluation_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "fast_runtime_allowed",
    "hi_res_runtime_allowed",
    "ocr_runtime_allowed",
    "vlm_runtime_allowed",
    "hybrid_runtime_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
]
_DOCUMENT_FIELDS = ["document_bytes", "document_text", "page_image", "page_images"]
_ROUTE_EXECUTION_FIELDS = [
    "runtime_route_decision",
    "parser_execution_result",
    "route_execution_payload",
    "routing_engine_config",
    "parser_config",
]
_LOCATION_FIELDS = ["file_path", "local_path", "endpoint_url", "download_url", "clone_url"]
_DEPENDENCY_FIELDS = [
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
]
_OUTPUT_FIELDS = [
    "ocr_output",
    "vlm_output",
    "layout_output",
    "provider_response",
    "model_output",
    "parsed_document_output",
    "markdown_output",
]
_EXECUTION_PAYLOAD_FIELDS = [
    "source_execution_payload",
    "destination_execution_payload",
    "workflow_execution_payload",
    "job_execution_payload",
]
_SECRET_FIELDS = ["api_key", "access_token", "token", "secret", "credential"]
_RAW_MATERIAL_FIELDS = ["payload", "body", "data", "request", "response"]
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
    "packages/zephyr-core/src/zephyr_core/tests/test_route_capability_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_route_capability_plan_fixtures.py",
)


def _strategy_payload() -> dict[str, object]:
    return dict(valid_route_capability_strategy_plan_ref_fixture_v1())


def _capability_payload() -> dict[str, object]:
    return dict(valid_route_capability_ref_fixture_v1())


def _eligibility_payload() -> dict[str, object]:
    return dict(valid_route_capability_eligibility_ref_fixture_v1())


def _fallback_payload() -> dict[str, object]:
    return dict(valid_route_capability_fallback_policy_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_route_capability_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast("dict[str, object]", deepcopy(valid_route_capability_boundary_set_fixture_v1()))


def _repo_path(relative_path: str) -> str:
    repo_root = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "..")
    )
    return os.path.join(repo_root, *relative_path.split("/"))


def _import_names(path: str) -> list[str]:
    with open(_repo_path(path), encoding="utf-8") as handle:
        tree = ast.parse(handle.read(), filename=path)
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.append(node.module or "")
    return names


def _is_forbidden_import(name: str, forbidden: str) -> bool:
    return name == forbidden or name.startswith(f"{forbidden}.")


def test_valid_route_capability_plan_fixtures_validate() -> None:
    assert validate_route_capability_strategy_plan_ref_v1(_strategy_payload())["strategy_plan_ref"]
    assert validate_route_capability_ref_v1(_capability_payload())["capability_ref"]
    assert validate_route_capability_eligibility_ref_v1(_eligibility_payload())["eligibility_ref"]
    assert validate_route_capability_fallback_policy_ref_v1(_fallback_payload())[
        "fallback_policy_ref"
    ]
    assert validate_route_capability_gate_v1(_gate_payload())["route_capability_gate_ref"]
    assert validate_route_capability_boundary_set_v1(_boundary_payload())["strategy_plans"]


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    strategy = _strategy_payload()
    capability = _capability_payload()
    eligibility = _eligibility_payload()
    fallback = _fallback_payload()
    gate = _gate_payload()
    boundary = _boundary_payload()

    assert canonical_route_capability_strategy_plan_ref_json_v1(
        strategy
    ) == canonical_route_capability_strategy_plan_ref_json_v1(
        dict(reversed(list(strategy.items())))
    )
    assert canonical_route_capability_ref_json_v1(capability)
    assert canonical_route_capability_eligibility_ref_json_v1(eligibility)
    assert canonical_route_capability_fallback_policy_ref_json_v1(fallback)
    assert canonical_route_capability_gate_json_v1(gate)
    assert canonical_route_capability_boundary_set_json_v1(boundary)
    assert sha256_route_capability_strategy_plan_ref_v1(
        strategy
    ) == sha256_route_capability_strategy_plan_ref_v1(strategy)
    assert sha256_route_capability_ref_v1(capability) == sha256_route_capability_ref_v1(capability)
    assert sha256_route_capability_eligibility_ref_v1(
        eligibility
    ) == sha256_route_capability_eligibility_ref_v1(eligibility)
    assert sha256_route_capability_fallback_policy_ref_v1(
        fallback
    ) == sha256_route_capability_fallback_policy_ref_v1(fallback)
    assert sha256_route_capability_gate_v1(gate) == sha256_route_capability_gate_v1(gate)
    assert sha256_route_capability_boundary_set_v1(
        boundary
    ) == sha256_route_capability_boundary_set_v1(boundary)


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_strategy_plan_false_only_gate_fields_reject_true(field: str) -> None:
    payload = _strategy_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_route_capability_strategy_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_route_capability_gate_false_only_fields_reject_true(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_route_capability_gate_v1(payload)


def test_prerequisite_satisfied_rejects_true() -> None:
    payload = _eligibility_payload()
    payload["prerequisite_satisfied"] = True

    with pytest.raises(ValueError, match="prerequisite_satisfied"):
        validate_route_capability_eligibility_ref_v1(payload)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("strategy_kind", "full_runtime"),
        ("granularity_kind", "page_level"),
    ],
)
def test_unsupported_strategy_and_granularity_values_are_rejected(field: str, value: str) -> None:
    payload = _strategy_payload()
    payload[field] = value

    with pytest.raises(ValueError, match=field):
        validate_route_capability_strategy_plan_ref_v1(payload)


def test_unsupported_capability_value_is_rejected() -> None:
    payload = _capability_payload()
    payload["capability_kind"] = "markdown_export"

    with pytest.raises(ValueError, match="capability_kind"):
        validate_route_capability_ref_v1(payload)


@pytest.mark.parametrize(
    "decision",
    ["approved", "allowed", "enabled", "installed", "ready", "production_ready"],
)
def test_positive_readiness_decision_values_are_rejected(decision: str) -> None:
    payload = _strategy_payload()
    payload["decision_kind"] = decision

    with pytest.raises(ValueError, match="readiness|unsupported"):
        validate_route_capability_strategy_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    _DOCUMENT_FIELDS
    + _ROUTE_EXECUTION_FIELDS
    + _LOCATION_FIELDS
    + _DEPENDENCY_FIELDS
    + _OUTPUT_FIELDS
    + _EXECUTION_PAYLOAD_FIELDS
    + _RAW_MATERIAL_FIELDS,
)
def test_material_fields_are_rejected(field: str) -> None:
    payload = _strategy_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="route|runtime|document|material|unsupported"):
        validate_route_capability_strategy_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _SECRET_FIELDS)
def test_metadata_rejects_secrets(field: str) -> None:
    payload = _capability_payload()
    payload["metadata"] = {field: "not_allowed"}

    with pytest.raises(ValueError, match="secret-like"):
        validate_route_capability_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"machine_evidence": {}}, {"run_manifest": {}}])
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _gate_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="material"):
        validate_route_capability_gate_v1(payload)


def test_boundary_set_rejects_duplicate_refs() -> None:
    for list_key, match in (
        ("strategy_plans", "strategy_plan_ref"),
        ("capabilities", "capability_ref"),
        ("eligibility_refs", "eligibility_ref"),
        ("fallback_policies", "fallback_policy_ref"),
        ("gates", "route_capability_gate_ref"),
    ):
        payload = _boundary_payload()
        items = cast("list[dict[str, object]]", payload[list_key])
        items.append(dict(items[0]))

        with pytest.raises(ValueError, match=match):
            validate_route_capability_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_capability_strategy_ref() -> None:
    payload = _boundary_payload()
    capabilities = cast("list[dict[str, object]]", payload["capabilities"])
    capabilities[0]["strategy_plan_ref"] = "missing_strategy_plan_ref"

    with pytest.raises(ValueError, match="capability strategy_plan_ref"):
        validate_route_capability_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_eligibility_refs() -> None:
    payload = _boundary_payload()
    eligibility_refs = cast("list[dict[str, object]]", payload["eligibility_refs"])
    eligibility_refs[0]["capability_ref"] = "missing_capability_ref"

    with pytest.raises(ValueError, match="eligibility capability_ref"):
        validate_route_capability_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_fallback_strategy_refs() -> None:
    payload = _boundary_payload()
    fallback_policies = cast("list[dict[str, object]]", payload["fallback_policies"])
    fallback_policies[0]["to_strategy_plan_ref"] = "missing_strategy_plan_ref"

    with pytest.raises(ValueError, match="fallback to_strategy_plan_ref"):
        validate_route_capability_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_gate_refs() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["gates"])
    gates[0]["strategy_plan_refs"] = ["missing_strategy_plan_ref"]

    with pytest.raises(ValueError, match="gate strategy_plan_refs"):
        validate_route_capability_boundary_set_v1(payload)


def test_route_capability_tests_do_not_import_runtime_provider_or_dependency_packages() -> None:
    for path in _TEST_PATHS:
        imports = _import_names(path)
        for imported in imports:
            for forbidden in _FORBIDDEN_TEST_IMPORTS:
                assert not _is_forbidden_import(imported, forbidden), (
                    f"{path} imports forbidden package {imported}"
                )
