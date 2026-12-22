from __future__ import annotations

import ast
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_safety_contracts import (
    canonical_vlm_safety_boundary_set_json_v1,
    canonical_vlm_safety_control_ref_json_v1,
    canonical_vlm_safety_evidence_ref_json_v1,
    canonical_vlm_safety_review_gate_json_v1,
    canonical_vlm_safety_review_scope_ref_json_v1,
    canonical_vlm_safety_risk_ref_json_v1,
    sha256_vlm_safety_boundary_set_v1,
    sha256_vlm_safety_control_ref_v1,
    sha256_vlm_safety_evidence_ref_v1,
    sha256_vlm_safety_review_gate_v1,
    sha256_vlm_safety_review_scope_ref_v1,
    sha256_vlm_safety_risk_ref_v1,
    validate_vlm_safety_boundary_set_v1,
    validate_vlm_safety_control_ref_v1,
    validate_vlm_safety_evidence_ref_v1,
    validate_vlm_safety_review_gate_v1,
    validate_vlm_safety_review_scope_ref_v1,
    validate_vlm_safety_risk_ref_v1,
)
from zephyr_core.contracts.v2.vlm_safety_fixtures import (
    valid_vlm_safety_boundary_set_fixture_v1,
    valid_vlm_safety_control_ref_fixture_v1,
    valid_vlm_safety_evidence_ref_fixture_v1,
    valid_vlm_safety_review_gate_fixture_v1,
    valid_vlm_safety_review_scope_ref_fixture_v1,
    valid_vlm_safety_risk_ref_fixture_v1,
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


def _risk_payload() -> dict[str, object]:
    return dict(valid_vlm_safety_risk_ref_fixture_v1())


def _control_payload() -> dict[str, object]:
    return dict(valid_vlm_safety_control_ref_fixture_v1())


def _evidence_payload() -> dict[str, object]:
    return dict(valid_vlm_safety_evidence_ref_fixture_v1())


def _scope_payload() -> dict[str, object]:
    return dict(valid_vlm_safety_review_scope_ref_fixture_v1())


def _review_gate_payload() -> dict[str, object]:
    return dict(valid_vlm_safety_review_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast("dict[str, object]", deepcopy(valid_vlm_safety_boundary_set_fixture_v1()))


def test_valid_vlm_safety_fixtures_validate() -> None:
    assert validate_vlm_safety_risk_ref_v1(_risk_payload())["risk_ref"]
    assert validate_vlm_safety_control_ref_v1(_control_payload())["control_ref"]
    assert validate_vlm_safety_evidence_ref_v1(_evidence_payload())["evidence_ref"]
    assert validate_vlm_safety_review_scope_ref_v1(_scope_payload())["scope_ref"]
    assert validate_vlm_safety_review_gate_v1(_review_gate_payload())["review_gate_ref"]
    assert validate_vlm_safety_boundary_set_v1(_boundary_payload())["risks"]


def test_safety_review_gate_safety_approved_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["safety_approved"] = True

    with pytest.raises(ValueError, match="safety_approved"):
        validate_vlm_safety_review_gate_v1(payload)


def test_safety_review_gate_runtime_use_approved_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["runtime_use_approved"] = True

    with pytest.raises(ValueError, match="runtime_use_approved"):
        validate_vlm_safety_review_gate_v1(payload)


def test_safety_review_gate_production_use_approved_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["production_use_approved"] = True

    with pytest.raises(ValueError, match="production_use_approved"):
        validate_vlm_safety_review_gate_v1(payload)


@pytest.mark.parametrize("decision_kind", ["approved", "runtime_ready", "production_ready"])
def test_review_gate_rejects_decision_kind_that_implies_approval_or_readiness(
    decision_kind: str,
) -> None:
    payload = _review_gate_payload()
    payload["decision_kind"] = decision_kind

    with pytest.raises(ValueError, match="approval|readiness|unsupported"):
        validate_vlm_safety_review_gate_v1(payload)


@pytest.mark.parametrize(
    "field", ["safety_conclusion", "approval_result", "runtime_readiness_result"]
)
def test_risk_ref_rejects_safety_conclusion_and_readiness_results(field: str) -> None:
    payload = _risk_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_safety_risk_ref_v1(payload)


@pytest.mark.parametrize(
    "field", ["red_team_prompt", "attack_prompt", "jailbreak_prompt", "exploit_payload"]
)
def test_risk_ref_rejects_red_team_attack_and_exploit_payloads(field: str) -> None:
    payload = _risk_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_safety_risk_ref_v1(payload)


@pytest.mark.parametrize(
    "field", ["document_text", "source_document_payload", "raw_document_payload"]
)
def test_risk_ref_rejects_document_text_and_payloads(field: str) -> None:
    payload = _risk_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_safety_risk_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "github_api_response",
        "huggingface_api_response",
        "safety_report_body",
        "red_team_report_body",
    ],
)
def test_evidence_ref_rejects_api_responses_and_report_bodies(field: str) -> None:
    payload = _evidence_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_safety_evidence_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _risk_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_safety_risk_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"provider_response": {"ok": True}}, {"backend_response": {"ok": True}}],
)
def test_metadata_rejects_provider_and_backend_responses(metadata: dict[str, object]) -> None:
    payload = _control_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_safety_control_ref_v1(payload)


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
        validate_vlm_safety_evidence_ref_v1(payload)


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
        validate_vlm_safety_review_gate_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"run_manifest": {"ok": True}}, {"pipeline_result": {"ok": True}}],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _scope_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_safety_review_scope_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["payload", "data", "body", "request", "response", "model", "weights", "endpoint"],
)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _risk_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_safety_risk_ref_v1(payload)


def test_sha256_helpers_are_deterministic() -> None:
    risk = _risk_payload()
    control = _control_payload()
    evidence = _evidence_payload()
    scope = _scope_payload()
    review_gate = _review_gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_safety_risk_ref_json_v1(risk) == canonical_vlm_safety_risk_ref_json_v1(
        dict(reversed(list(risk.items())))
    )
    assert sha256_vlm_safety_risk_ref_v1(risk) == sha256_vlm_safety_risk_ref_v1(risk)
    assert sha256_vlm_safety_control_ref_v1(control) == sha256_vlm_safety_control_ref_v1(control)
    assert sha256_vlm_safety_evidence_ref_v1(evidence) == sha256_vlm_safety_evidence_ref_v1(
        evidence
    )
    assert sha256_vlm_safety_review_scope_ref_v1(scope) == sha256_vlm_safety_review_scope_ref_v1(
        scope
    )
    assert sha256_vlm_safety_review_gate_v1(review_gate) == sha256_vlm_safety_review_gate_v1(
        review_gate
    )
    assert sha256_vlm_safety_boundary_set_v1(boundary) == sha256_vlm_safety_boundary_set_v1(
        boundary
    )
    assert canonical_vlm_safety_control_ref_json_v1(control)
    assert canonical_vlm_safety_evidence_ref_json_v1(evidence)
    assert canonical_vlm_safety_review_scope_ref_json_v1(scope)
    assert canonical_vlm_safety_review_gate_json_v1(review_gate)
    assert canonical_vlm_safety_boundary_set_json_v1(boundary)


def test_boundary_set_rejects_empty_risks() -> None:
    payload = _boundary_payload()
    payload["risks"] = []

    with pytest.raises(ValueError, match="risks"):
        validate_vlm_safety_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_review_gates() -> None:
    payload = _boundary_payload()
    payload["review_gates"] = []

    with pytest.raises(ValueError, match="review_gates"):
        validate_vlm_safety_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_risk_ref() -> None:
    payload = _boundary_payload()
    risks = cast("list[dict[str, object]]", payload["risks"])
    risks.append(deepcopy(risks[0]))

    with pytest.raises(ValueError, match="risk_ref"):
        validate_vlm_safety_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_review_gate_ref() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates.append(deepcopy(review_gates[0]))

    with pytest.raises(ValueError, match="review_gate_ref"):
        validate_vlm_safety_boundary_set_v1(payload)


def test_boundary_set_rejects_control_risk_ref_missing() -> None:
    payload = _boundary_payload()
    controls = cast("list[dict[str, object]]", payload["controls"])
    controls[0]["risk_ref"] = "vlm_safety_risk_missing"

    with pytest.raises(ValueError, match="control risk_ref"):
        validate_vlm_safety_boundary_set_v1(payload)


def test_boundary_set_rejects_safety_approved_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["safety_approved"] = True

    with pytest.raises(ValueError, match="safety_approved"):
        validate_vlm_safety_boundary_set_v1(payload)


def test_boundary_set_rejects_runtime_use_approved_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["runtime_use_approved"] = True

    with pytest.raises(ValueError, match="runtime_use_approved"):
        validate_vlm_safety_boundary_set_v1(payload)


def test_boundary_set_rejects_production_use_approved_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["production_use_approved"] = True

    with pytest.raises(ValueError, match="production_use_approved"):
        validate_vlm_safety_boundary_set_v1(payload)


def test_vlm_safety_tests_do_not_import_runtime_packages() -> None:
    test_paths = [
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_safety_contracts.py"),
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_safety_fixtures.py"),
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
