from __future__ import annotations

import ast
from copy import deepcopy
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_license_contracts import (
    canonical_vlm_license_boundary_set_json_v1,
    canonical_vlm_license_obligation_ref_json_v1,
    canonical_vlm_license_reference_ref_json_v1,
    canonical_vlm_license_review_gate_json_v1,
    canonical_vlm_license_risk_note_ref_json_v1,
    sha256_vlm_license_boundary_set_v1,
    sha256_vlm_license_obligation_ref_v1,
    sha256_vlm_license_reference_ref_v1,
    sha256_vlm_license_review_gate_v1,
    sha256_vlm_license_risk_note_ref_v1,
    validate_vlm_license_boundary_set_v1,
    validate_vlm_license_obligation_ref_v1,
    validate_vlm_license_reference_ref_v1,
    validate_vlm_license_review_gate_v1,
    validate_vlm_license_risk_note_ref_v1,
)
from zephyr_core.contracts.v2.vlm_license_fixtures import (
    valid_vlm_license_boundary_set_fixture_v1,
    valid_vlm_license_obligation_ref_fixture_v1,
    valid_vlm_license_reference_ref_fixture_v1,
    valid_vlm_license_reference_ref_ocr2_fixture_v1,
    valid_vlm_license_review_gate_fixture_v1,
    valid_vlm_license_risk_note_ref_fixture_v1,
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


def _license_reference_payload() -> dict[str, object]:
    return dict(valid_vlm_license_reference_ref_fixture_v1())


def _license_reference_ocr2_payload() -> dict[str, object]:
    return dict(valid_vlm_license_reference_ref_ocr2_fixture_v1())


def _obligation_payload() -> dict[str, object]:
    return dict(valid_vlm_license_obligation_ref_fixture_v1())


def _risk_note_payload() -> dict[str, object]:
    return dict(valid_vlm_license_risk_note_ref_fixture_v1())


def _review_gate_payload() -> dict[str, object]:
    return dict(valid_vlm_license_review_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast("dict[str, object]", deepcopy(valid_vlm_license_boundary_set_fixture_v1()))


def test_valid_vlm_license_fixtures_validate() -> None:
    assert validate_vlm_license_reference_ref_v1(_license_reference_payload())["license_ref"]
    assert validate_vlm_license_reference_ref_v1(_license_reference_ocr2_payload())["license_ref"]
    assert validate_vlm_license_obligation_ref_v1(_obligation_payload())["obligation_kind"]
    assert validate_vlm_license_risk_note_ref_v1(_risk_note_payload())["risk_kind"]
    assert validate_vlm_license_review_gate_v1(_review_gate_payload())["decision_kind"]
    assert validate_vlm_license_boundary_set_v1(_boundary_payload())["license_references"]


def test_deepseek_ocr_license_fixture_records_observed_mit_ref() -> None:
    validated = validate_vlm_license_reference_ref_v1(_license_reference_payload())

    assert validated["license_family"] == "mit"
    assert validated.get("observed_license_id_ref") == "MIT"
    assert validated["review_status"] == "review_required"


def test_deepseek_ocr_2_license_fixture_records_observed_apache_2_0_ref() -> None:
    validated = validate_vlm_license_reference_ref_v1(_license_reference_ocr2_payload())

    assert validated["license_family"] == "apache_2_0"
    assert validated.get("observed_license_id_ref") == "Apache-2.0"
    assert validated["review_status"] == "review_required"


def test_review_gate_license_approved_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["license_approved"] = True

    with pytest.raises(ValueError, match="license_approved"):
        validate_vlm_license_review_gate_v1(payload)


def test_review_gate_commercial_use_approved_must_be_false() -> None:
    payload = _review_gate_payload()
    payload["commercial_use_approved"] = True

    with pytest.raises(ValueError, match="commercial_use_approved"):
        validate_vlm_license_review_gate_v1(payload)


def test_review_gate_rejects_decision_kind_that_implies_approval() -> None:
    payload = _review_gate_payload()
    payload["decision_kind"] = "approved"

    with pytest.raises(ValueError, match="approval|unsupported"):
        validate_vlm_license_review_gate_v1(payload)


@pytest.mark.parametrize("field", ["license_text", "legal_opinion", "legal_conclusion"])
def test_license_reference_rejects_full_license_text_and_legal_conclusions(field: str) -> None:
    payload = _license_reference_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_license_reference_ref_v1(payload)


@pytest.mark.parametrize("field", ["github_api_response", "huggingface_api_response"])
def test_license_reference_rejects_api_responses(field: str) -> None:
    payload = _license_reference_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_license_reference_ref_v1(payload)


@pytest.mark.parametrize(
    "field", ["endpoint_url", "download_url", "clone_url", "local_path", "weights_path"]
)
def test_license_reference_rejects_url_clone_path_and_weight_fields(field: str) -> None:
    payload = _license_reference_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_license_reference_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _license_reference_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_license_reference_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"provider_response": {"ok": True}}, {"backend_response": {"ok": True}}],
)
def test_metadata_rejects_provider_and_backend_responses(metadata: dict[str, object]) -> None:
    payload = _obligation_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_license_obligation_ref_v1(payload)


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
    payload = _risk_note_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_license_risk_note_ref_v1(payload)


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
        validate_vlm_license_review_gate_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"run_manifest": {"ok": True}}, {"pipeline_result": {"ok": True}}],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _license_reference_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_license_reference_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["payload", "data", "body", "request", "response", "model", "weights", "endpoint"],
)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _license_reference_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_license_reference_ref_v1(payload)


def test_sha256_helpers_are_deterministic() -> None:
    reference = _license_reference_payload()
    obligation = _obligation_payload()
    risk_note = _risk_note_payload()
    review_gate = _review_gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_license_reference_ref_json_v1(
        reference
    ) == canonical_vlm_license_reference_ref_json_v1(dict(reversed(list(reference.items()))))
    assert sha256_vlm_license_reference_ref_v1(reference) == sha256_vlm_license_reference_ref_v1(
        reference
    )
    assert sha256_vlm_license_obligation_ref_v1(obligation) == sha256_vlm_license_obligation_ref_v1(
        obligation
    )
    assert sha256_vlm_license_risk_note_ref_v1(risk_note) == sha256_vlm_license_risk_note_ref_v1(
        risk_note
    )
    assert sha256_vlm_license_review_gate_v1(review_gate) == sha256_vlm_license_review_gate_v1(
        review_gate
    )
    assert sha256_vlm_license_boundary_set_v1(boundary) == sha256_vlm_license_boundary_set_v1(
        boundary
    )
    assert canonical_vlm_license_obligation_ref_json_v1(obligation)
    assert canonical_vlm_license_risk_note_ref_json_v1(risk_note)
    assert canonical_vlm_license_review_gate_json_v1(review_gate)
    assert canonical_vlm_license_boundary_set_json_v1(boundary)


def test_boundary_set_rejects_empty_license_references() -> None:
    payload = _boundary_payload()
    payload["license_references"] = []

    with pytest.raises(ValueError, match="license_references"):
        validate_vlm_license_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_review_gates() -> None:
    payload = _boundary_payload()
    payload["review_gates"] = []

    with pytest.raises(ValueError, match="review_gates"):
        validate_vlm_license_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_license_ref() -> None:
    payload = _boundary_payload()
    license_references = cast("list[dict[str, object]]", payload["license_references"])
    license_references.append(deepcopy(license_references[0]))

    with pytest.raises(ValueError, match="license_ref"):
        validate_vlm_license_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_review_gate_ref() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates.append(deepcopy(review_gates[0]))

    with pytest.raises(ValueError, match="review_gate_ref"):
        validate_vlm_license_boundary_set_v1(payload)


def test_boundary_set_rejects_obligation_license_ref_missing() -> None:
    payload = _boundary_payload()
    obligations = cast("list[dict[str, object]]", payload["obligations"])
    obligations[0]["license_ref"] = "vlm_license_ref_missing"

    with pytest.raises(ValueError, match="obligation license_ref"):
        validate_vlm_license_boundary_set_v1(payload)


def test_boundary_set_rejects_risk_note_license_ref_missing() -> None:
    payload = _boundary_payload()
    risk_notes = cast("list[dict[str, object]]", payload["risk_notes"])
    risk_notes[0]["license_ref"] = "vlm_license_ref_missing"

    with pytest.raises(ValueError, match="risk note license_ref"):
        validate_vlm_license_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_license_ref_missing() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["license_ref"] = "vlm_license_ref_missing"

    with pytest.raises(ValueError, match="gate license_ref"):
        validate_vlm_license_boundary_set_v1(payload)


def test_boundary_set_rejects_license_approved_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["license_approved"] = True

    with pytest.raises(ValueError, match="license_approved"):
        validate_vlm_license_boundary_set_v1(payload)


def test_boundary_set_rejects_commercial_use_approved_true() -> None:
    payload = _boundary_payload()
    review_gates = cast("list[dict[str, object]]", payload["review_gates"])
    review_gates[0]["commercial_use_approved"] = True

    with pytest.raises(ValueError, match="commercial_use_approved"):
        validate_vlm_license_boundary_set_v1(payload)


def test_vlm_license_tests_do_not_import_runtime_packages() -> None:
    test_paths = [
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_license_contracts.py"),
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_license_fixtures.py"),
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
