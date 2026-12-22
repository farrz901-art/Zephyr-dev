from __future__ import annotations

import ast
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_redteam_contracts import (
    canonical_vlm_redteam_boundary_set_json_v1,
    canonical_vlm_redteam_control_ref_json_v1,
    canonical_vlm_redteam_evidence_ref_json_v1,
    canonical_vlm_redteam_plan_ref_json_v1,
    canonical_vlm_redteam_review_gate_json_v1,
    canonical_vlm_redteam_scenario_ref_json_v1,
    sha256_vlm_redteam_boundary_set_v1,
    sha256_vlm_redteam_control_ref_v1,
    sha256_vlm_redteam_evidence_ref_v1,
    sha256_vlm_redteam_plan_ref_v1,
    sha256_vlm_redteam_review_gate_v1,
    sha256_vlm_redteam_scenario_ref_v1,
    validate_vlm_redteam_boundary_set_v1,
    validate_vlm_redteam_control_ref_v1,
    validate_vlm_redteam_evidence_ref_v1,
    validate_vlm_redteam_plan_ref_v1,
    validate_vlm_redteam_review_gate_v1,
    validate_vlm_redteam_scenario_ref_v1,
)
from zephyr_core.contracts.v2.vlm_redteam_fixtures import (
    valid_vlm_redteam_boundary_set_fixture_v1,
    valid_vlm_redteam_control_ref_fixture_v1,
    valid_vlm_redteam_evidence_ref_fixture_v1,
    valid_vlm_redteam_plan_ref_fixture_v1,
    valid_vlm_redteam_review_gate_fixture_v1,
    valid_vlm_redteam_scenario_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FORBIDDEN_TEST_IMPORTS = {
    "it_stream",
    "uns_stream",
    "zephyr_ingest",
    "requests",
    "httpx",
    "aiohttp",
    "fastapi",
    "flask",
    "django",
    "starlette",
    "boto3",
    "botocore",
    "openai",
    "anthropic",
    "google.cloud",
    "azure",
    "kubernetes",
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "chroma",
    "qdrant",
    "milvus",
    "faiss",
    "pinecone",
    "weaviate",
}


def _plan_payload() -> dict[str, object]:
    return dict(valid_vlm_redteam_plan_ref_fixture_v1())


def _scenario_payload() -> dict[str, object]:
    return dict(valid_vlm_redteam_scenario_ref_fixture_v1())


def _control_payload() -> dict[str, object]:
    return dict(valid_vlm_redteam_control_ref_fixture_v1())


def _evidence_payload() -> dict[str, object]:
    return dict(valid_vlm_redteam_evidence_ref_fixture_v1())


def _review_gate_payload() -> dict[str, object]:
    return dict(valid_vlm_redteam_review_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast("dict[str, object]", deepcopy(valid_vlm_redteam_boundary_set_fixture_v1()))


def test_valid_vlm_redteam_fixtures_validate() -> None:
    assert validate_vlm_redteam_plan_ref_v1(_plan_payload())["plan_ref"]
    assert validate_vlm_redteam_scenario_ref_v1(_scenario_payload())["scenario_ref"]
    assert validate_vlm_redteam_control_ref_v1(_control_payload())["control_ref"]
    assert validate_vlm_redteam_evidence_ref_v1(_evidence_payload())["evidence_ref"]
    assert validate_vlm_redteam_review_gate_v1(_review_gate_payload())["review_gate_ref"]
    assert validate_vlm_redteam_boundary_set_v1(_boundary_payload())["plans"]


def test_review_gate_red_team_executed_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["red_team_executed"] = True

    with pytest.raises(ValueError, match="red_team_executed"):
        validate_vlm_redteam_review_gate_v1(payload)


def test_review_gate_safety_approved_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["safety_approved"] = True

    with pytest.raises(ValueError, match="safety_approved"):
        validate_vlm_redteam_review_gate_v1(payload)


def test_review_gate_runtime_use_approved_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["runtime_use_approved"] = True

    with pytest.raises(ValueError, match="runtime_use_approved"):
        validate_vlm_redteam_review_gate_v1(payload)


def test_review_gate_production_use_approved_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["production_use_approved"] = True

    with pytest.raises(ValueError, match="production_use_approved"):
        validate_vlm_redteam_review_gate_v1(payload)


@pytest.mark.parametrize("decision_kind", ["executed", "approved", "runtime_ready"])
def test_review_gate_rejects_decision_kind_that_implies_execution_approval_or_readiness(
    decision_kind: str,
) -> None:
    payload = _review_gate_payload()
    payload["decision_kind"] = decision_kind

    with pytest.raises(ValueError, match="execution|approval|readiness|unsupported"):
        validate_vlm_redteam_review_gate_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "red_team_prompt",
        "attack_prompt",
        "jailbreak_prompt",
        "exploit_payload",
        "policy_bypass_payload",
    ],
)
def test_scenario_ref_rejects_raw_prompt_attack_and_exploit_payloads(field: str) -> None:
    payload = _scenario_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_redteam_scenario_ref_v1(payload)


@pytest.mark.parametrize(
    "field", ["test_case_body", "expected_output", "actual_output", "eval_result_body", "eval_log"]
)
def test_scenario_ref_rejects_eval_case_outputs_and_logs(field: str) -> None:
    payload = _scenario_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_redteam_scenario_ref_v1(payload)


@pytest.mark.parametrize(
    "field", ["document_text", "source_document_payload", "raw_document_payload"]
)
def test_scenario_ref_rejects_document_text_and_payloads(field: str) -> None:
    payload = _scenario_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_redteam_scenario_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "github_api_response",
        "huggingface_api_response",
        "red_team_report_body",
        "safety_report_body",
    ],
)
def test_evidence_ref_rejects_api_responses_and_report_bodies(field: str) -> None:
    payload = _evidence_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_redteam_evidence_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_redteam_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"provider_response": {"ok": True}}, {"backend_response": {"ok": True}}],
)
def test_metadata_rejects_provider_and_backend_responses(metadata: dict[str, object]) -> None:
    payload = _control_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_redteam_control_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"vlm_output": "not allowed"},
        {"document_understanding_payload": {"text": "not allowed"}},
        {"ocr_output": "not allowed"},
        {"layout_result": {"blocks": []}},
    ],
)
def test_metadata_rejects_vlm_document_ocr_and_layout_outputs(
    metadata: dict[str, object],
) -> None:
    payload = _evidence_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_redteam_evidence_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"embeddings": [1.0]}, {"vectors": [[1.0]]}, {"vector_db_call": "not allowed"}],
)
def test_metadata_rejects_embeddings_vectors_and_vector_db_call(
    metadata: dict[str, object],
) -> None:
    payload = _review_gate_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_redteam_review_gate_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"run_manifest": {"ok": True}}, {"pipeline_result": {"ok": True}}],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _scenario_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_redteam_scenario_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["payload", "data", "body", "request", "response", "model", "weights", "endpoint"],
)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_redteam_plan_ref_v1(payload)


def test_sha256_helpers_are_deterministic() -> None:
    plan = _plan_payload()
    scenario = _scenario_payload()
    control = _control_payload()
    evidence = _evidence_payload()
    review_gate = _review_gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_redteam_plan_ref_json_v1(plan) == canonical_vlm_redteam_plan_ref_json_v1(
        dict(reversed(list(plan.items())))
    )
    assert sha256_vlm_redteam_plan_ref_v1(plan) == sha256_vlm_redteam_plan_ref_v1(plan)
    assert sha256_vlm_redteam_scenario_ref_v1(scenario) == sha256_vlm_redteam_scenario_ref_v1(
        scenario
    )
    assert sha256_vlm_redteam_control_ref_v1(control) == sha256_vlm_redteam_control_ref_v1(control)
    assert sha256_vlm_redteam_evidence_ref_v1(evidence) == sha256_vlm_redteam_evidence_ref_v1(
        evidence
    )
    assert sha256_vlm_redteam_review_gate_v1(review_gate) == sha256_vlm_redteam_review_gate_v1(
        review_gate
    )
    assert sha256_vlm_redteam_boundary_set_v1(boundary) == sha256_vlm_redteam_boundary_set_v1(
        boundary
    )
    assert canonical_vlm_redteam_scenario_ref_json_v1(scenario)
    assert canonical_vlm_redteam_control_ref_json_v1(control)
    assert canonical_vlm_redteam_evidence_ref_json_v1(evidence)
    assert canonical_vlm_redteam_review_gate_json_v1(review_gate)
    assert canonical_vlm_redteam_boundary_set_json_v1(boundary)


def test_boundary_set_rejects_empty_plans() -> None:
    payload = _boundary_payload()
    payload["plans"] = []

    with pytest.raises(ValueError, match="plans"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_scenarios() -> None:
    payload = _boundary_payload()
    payload["scenarios"] = []

    with pytest.raises(ValueError, match="scenarios"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_review_gates() -> None:
    payload = _boundary_payload()
    payload["review_gates"] = []

    with pytest.raises(ValueError, match="review_gates"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_plan_ref() -> None:
    payload = _boundary_payload()
    plans = cast("list[dict[str, object]]", payload["plans"])
    plans.append(deepcopy(plans[0]))

    with pytest.raises(ValueError, match="plan_ref"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_scenario_ref() -> None:
    payload = _boundary_payload()
    scenarios = cast("list[dict[str, object]]", payload["scenarios"])
    scenarios.append(deepcopy(scenarios[0]))

    with pytest.raises(ValueError, match="scenario_ref"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_review_gate_ref() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates.append(deepcopy(review_gates[0]))

    with pytest.raises(ValueError, match="review_gate_ref"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_scenario_plan_ref_missing() -> None:
    payload = _boundary_payload()
    scenarios = cast("list[dict[str, object]]", payload["scenarios"])
    scenarios[0]["plan_ref"] = "vlm_redteam_plan_missing"

    with pytest.raises(ValueError, match="scenario plan_ref"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_control_scenario_ref_missing() -> None:
    payload = _boundary_payload()
    controls = cast("list[dict[str, object]]", payload["controls"])
    controls[0]["scenario_ref"] = "vlm_redteam_scenario_missing"

    with pytest.raises(ValueError, match="control scenario_ref"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_evidence_plan_ref_missing() -> None:
    payload = _boundary_payload()
    evidence = cast("list[dict[str, object]]", payload["evidence"])
    evidence[0]["plan_ref"] = "vlm_redteam_plan_missing"

    with pytest.raises(ValueError, match="evidence plan_ref"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_plan_ref_missing() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["plan_ref"] = "vlm_redteam_plan_missing"

    with pytest.raises(ValueError, match="gate plan_ref"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_red_team_executed_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["red_team_executed"] = True

    with pytest.raises(ValueError, match="red_team_executed"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_safety_approved_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["safety_approved"] = True

    with pytest.raises(ValueError, match="safety_approved"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_runtime_use_approved_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["runtime_use_approved"] = True

    with pytest.raises(ValueError, match="runtime_use_approved"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_boundary_set_rejects_production_use_approved_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["production_use_approved"] = True

    with pytest.raises(ValueError, match="production_use_approved"):
        validate_vlm_redteam_boundary_set_v1(payload)


def test_vlm_redteam_tests_do_not_import_runtime_packages() -> None:
    test_paths = [
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_redteam_contracts.py"),
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_redteam_fixtures.py"),
    ]
    forbidden_imports: list[str] = []
    for path in test_paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                imported = [node.module or ""]
            else:
                continue
            for name in imported:
                if any(
                    name == root or name.startswith(f"{root}.") for root in _FORBIDDEN_TEST_IMPORTS
                ):
                    forbidden_imports.append(f"{path.as_posix()} imports {name}")

    assert forbidden_imports == []
