from __future__ import annotations

import ast
from copy import deepcopy
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2.vlm_modelcard_contracts import (
    canonical_vlm_model_capability_claim_ref_json_v1,
    canonical_vlm_model_card_artifact_ref_json_v1,
    canonical_vlm_model_card_boundary_set_json_v1,
    canonical_vlm_model_card_ref_json_v1,
    canonical_vlm_model_card_risk_note_ref_json_v1,
    canonical_vlm_model_identity_verification_json_v1,
    canonical_vlm_model_repository_ref_json_v1,
    sha256_vlm_model_capability_claim_ref_v1,
    sha256_vlm_model_card_artifact_ref_v1,
    sha256_vlm_model_card_boundary_set_v1,
    sha256_vlm_model_card_ref_v1,
    sha256_vlm_model_card_risk_note_ref_v1,
    sha256_vlm_model_identity_verification_v1,
    sha256_vlm_model_repository_ref_v1,
    validate_vlm_model_capability_claim_ref_v1,
    validate_vlm_model_card_artifact_ref_v1,
    validate_vlm_model_card_boundary_set_v1,
    validate_vlm_model_card_ref_v1,
    validate_vlm_model_card_risk_note_ref_v1,
    validate_vlm_model_identity_verification_v1,
    validate_vlm_model_repository_ref_v1,
)
from zephyr_core.contracts.v2.vlm_modelcard_fixtures import (
    valid_vlm_model_capability_claim_ref_fixture_v1,
    valid_vlm_model_card_artifact_ref_fixture_v1,
    valid_vlm_model_card_boundary_set_fixture_v1,
    valid_vlm_model_card_ref_fixture_v1,
    valid_vlm_model_card_risk_note_ref_fixture_v1,
    valid_vlm_model_identity_verification_fixture_v1,
    valid_vlm_model_repository_ref_fixture_v1,
    valid_vlm_model_repository_ref_ocr2_fixture_v1,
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


def _repository_payload() -> dict[str, Any]:
    return dict(valid_vlm_model_repository_ref_fixture_v1())


def _repository_ocr2_payload() -> dict[str, Any]:
    return dict(valid_vlm_model_repository_ref_ocr2_fixture_v1())


def _model_card_payload() -> dict[str, Any]:
    return dict(valid_vlm_model_card_ref_fixture_v1())


def _claim_payload() -> dict[str, Any]:
    return dict(valid_vlm_model_capability_claim_ref_fixture_v1())


def _risk_note_payload() -> dict[str, Any]:
    return dict(valid_vlm_model_card_risk_note_ref_fixture_v1())


def _artifact_payload() -> dict[str, Any]:
    return dict(valid_vlm_model_card_artifact_ref_fixture_v1())


def _identity_payload() -> dict[str, Any]:
    return cast("dict[str, Any]", deepcopy(valid_vlm_model_identity_verification_fixture_v1()))


def _boundary_payload() -> dict[str, Any]:
    return cast("dict[str, Any]", deepcopy(valid_vlm_model_card_boundary_set_fixture_v1()))


def test_valid_vlm_modelcard_fixtures_validate() -> None:
    assert validate_vlm_model_repository_ref_v1(_repository_payload()).get("canonical_repo_ref")
    assert validate_vlm_model_repository_ref_v1(_repository_ocr2_payload()).get(
        "canonical_repo_ref"
    )
    assert validate_vlm_model_card_ref_v1(_model_card_payload()).get("arxiv_ref")
    assert validate_vlm_model_capability_claim_ref_v1(_claim_payload())["capability_claim"]
    assert validate_vlm_model_card_risk_note_ref_v1(_risk_note_payload())["risk_kind"]
    assert validate_vlm_model_card_artifact_ref_v1(_artifact_payload())["artifact_kind"]
    assert validate_vlm_model_identity_verification_v1(_identity_payload())["verification_ref"]
    assert validate_vlm_model_card_boundary_set_v1(_boundary_payload())["identity_verifications"]


def test_repository_ref_allows_deepseek_ocr_repo_identity() -> None:
    payload = _repository_payload()

    validated = validate_vlm_model_repository_ref_v1(payload)

    assert validated.get("canonical_repo_ref") == "deepseek-ai/DeepSeek-OCR"


def test_repository_ref_allows_deepseek_ocr_2_repo_identity() -> None:
    payload = _repository_ocr2_payload()

    validated = validate_vlm_model_repository_ref_v1(payload)

    assert validated.get("canonical_repo_ref") == "deepseek-ai/DeepSeek-OCR-2"


@pytest.mark.parametrize(
    "field",
    ["endpoint_url", "download_url", "clone_url", "local_path", "weights_path"],
)
def test_repository_ref_rejects_url_path_and_weight_fields(field: str) -> None:
    payload = _repository_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_model_repository_ref_v1(payload)


@pytest.mark.parametrize("field", ["model_card_markdown", "readme_text", "model_config_payload"])
def test_model_card_ref_rejects_embedded_card_and_config_payloads(field: str) -> None:
    payload = _model_card_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_model_card_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["model_weights", "model_binary", "tokenizer_bytes", "download_url", "local_path"],
)
def test_artifact_ref_rejects_weights_tokenizer_download_and_path_fields(field: str) -> None:
    payload = _artifact_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_model_card_artifact_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _model_card_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_model_card_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"provider_response": {"ok": True}},
        {"backend_response": {"ok": True}},
        {"github_api_response": {"ok": True}},
        {"huggingface_api_response": {"ok": True}},
    ],
)
def test_metadata_rejects_provider_backend_and_api_responses(
    metadata: dict[str, object],
) -> None:
    payload = _repository_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_model_repository_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"vlm_output": "not allowed"},
        {"vlm_result": {"text": "not allowed"}},
        {"document_understanding_payload": {"text": "not allowed"}},
        {"ocr_output": "not allowed"},
        {"layout_result": {"blocks": []}},
    ],
)
def test_metadata_rejects_vlm_document_ocr_and_layout_outputs(
    metadata: dict[str, object],
) -> None:
    payload = _claim_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_model_capability_claim_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"embeddings": [1.0]},
        {"vectors": [[1.0]]},
        {"vector_db_call": "not allowed"},
    ],
)
def test_metadata_rejects_embedding_vector_material(metadata: dict[str, object]) -> None:
    payload = _risk_note_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_model_card_risk_note_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"run_manifest": {"ok": True}},
        {"pipeline_result": {"ok": True}},
        {"artifact_registry": {"ok": True}},
    ],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _artifact_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_model_card_artifact_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["payload", "data", "body", "request", "response", "model", "weights", "endpoint"],
)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _model_card_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_model_card_ref_v1(payload)


@pytest.mark.parametrize("bad_sha", ["A" * 64, "a" * 63, "not_hex"])
def test_sha256_rejects_uppercase_non_hex_and_wrong_length(bad_sha: str) -> None:
    payload = _artifact_payload()
    payload["sha256"] = bad_sha

    with pytest.raises(ValueError, match="sha256"):
        validate_vlm_model_card_artifact_ref_v1(payload)


@pytest.mark.parametrize("bad_size", [-1, True])
def test_size_bytes_rejects_negative_and_bool(bad_size: int | bool) -> None:
    payload = _artifact_payload()
    payload["size_bytes"] = bad_size

    with pytest.raises((TypeError, ValueError), match="size_bytes"):
        validate_vlm_model_card_artifact_ref_v1(payload)


def test_identity_verification_rejects_empty_repositories() -> None:
    payload = _identity_payload()
    payload["repositories"] = []

    with pytest.raises(ValueError, match="repositories"):
        validate_vlm_model_identity_verification_v1(payload)


def test_identity_verification_rejects_empty_capability_claims() -> None:
    payload = _identity_payload()
    payload["capability_claims"] = []

    with pytest.raises(ValueError, match="capability_claims"):
        validate_vlm_model_identity_verification_v1(payload)


def test_identity_verification_rejects_duplicate_repository_ref() -> None:
    payload = _identity_payload()
    payload["repositories"].append(deepcopy(payload["repositories"][0]))

    with pytest.raises(ValueError, match="repository_ref"):
        validate_vlm_model_identity_verification_v1(payload)


def test_identity_verification_rejects_duplicate_claim_ref() -> None:
    payload = _identity_payload()
    payload["capability_claims"].append(deepcopy(payload["capability_claims"][0]))

    with pytest.raises(ValueError, match="claim_ref"):
        validate_vlm_model_identity_verification_v1(payload)


def test_identity_verification_rejects_claim_model_card_ref_mismatch() -> None:
    payload = _identity_payload()
    payload["capability_claims"][0]["model_card_ref"] = "vlm_model_card_ref_other"

    with pytest.raises(ValueError, match="model_card_ref"):
        validate_vlm_model_identity_verification_v1(payload)


def test_identity_verification_rejects_artifact_repository_ref_missing() -> None:
    payload = _identity_payload()
    payload["artifacts"][0]["repository_ref"] = "vlm_repo_ref_missing"

    with pytest.raises(ValueError, match="repository_ref"):
        validate_vlm_model_identity_verification_v1(payload)


def test_boundary_set_rejects_empty_identity_verifications() -> None:
    payload = _boundary_payload()
    payload["identity_verifications"] = []

    with pytest.raises(ValueError, match="identity_verifications"):
        validate_vlm_model_card_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_verification_ref() -> None:
    payload = _boundary_payload()
    payload["identity_verifications"].append(deepcopy(payload["identity_verifications"][0]))

    with pytest.raises(ValueError, match="verification_ref"):
        validate_vlm_model_card_boundary_set_v1(payload)


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    repository = _repository_payload()
    model_card = _model_card_payload()
    claim = _claim_payload()
    risk_note = _risk_note_payload()
    artifact = _artifact_payload()
    identity = _identity_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_model_repository_ref_json_v1(
        repository
    ) == canonical_vlm_model_repository_ref_json_v1(dict(reversed(list(repository.items()))))
    assert sha256_vlm_model_repository_ref_v1(repository) == sha256_vlm_model_repository_ref_v1(
        repository
    )
    assert sha256_vlm_model_card_ref_v1(model_card) == sha256_vlm_model_card_ref_v1(model_card)
    assert sha256_vlm_model_capability_claim_ref_v1(
        claim
    ) == sha256_vlm_model_capability_claim_ref_v1(claim)
    assert sha256_vlm_model_card_risk_note_ref_v1(
        risk_note
    ) == sha256_vlm_model_card_risk_note_ref_v1(risk_note)
    assert sha256_vlm_model_card_artifact_ref_v1(artifact) == sha256_vlm_model_card_artifact_ref_v1(
        artifact
    )
    assert sha256_vlm_model_identity_verification_v1(
        identity
    ) == sha256_vlm_model_identity_verification_v1(identity)
    assert sha256_vlm_model_card_boundary_set_v1(boundary) == sha256_vlm_model_card_boundary_set_v1(
        boundary
    )
    assert canonical_vlm_model_card_ref_json_v1(model_card)
    assert canonical_vlm_model_capability_claim_ref_json_v1(claim)
    assert canonical_vlm_model_card_risk_note_ref_json_v1(risk_note)
    assert canonical_vlm_model_card_artifact_ref_json_v1(artifact)
    assert canonical_vlm_model_identity_verification_json_v1(identity)
    assert canonical_vlm_model_card_boundary_set_json_v1(boundary)


def test_vlm_modelcard_tests_do_not_import_runtime_packages() -> None:
    test_paths = [
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_modelcard_contracts.py"),
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_modelcard_fixtures.py"),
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
