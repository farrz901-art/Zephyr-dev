from __future__ import annotations

from copy import deepcopy
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2.model_provider_contracts import (
    canonical_model_artifact_ref_json_v1,
    canonical_model_capability_ref_json_v1,
    canonical_model_invocation_policy_ref_json_v1,
    canonical_model_live_provider_gate_json_v1,
    canonical_model_provider_boundary_set_json_v1,
    canonical_model_provider_ref_json_v1,
    canonical_model_runtime_profile_ref_json_v1,
    sha256_model_artifact_ref_v1,
    sha256_model_capability_ref_v1,
    sha256_model_invocation_policy_ref_v1,
    sha256_model_live_provider_gate_v1,
    sha256_model_provider_boundary_set_v1,
    sha256_model_provider_ref_v1,
    sha256_model_runtime_profile_ref_v1,
    validate_model_artifact_ref_v1,
    validate_model_capability_ref_v1,
    validate_model_invocation_policy_ref_v1,
    validate_model_live_provider_gate_v1,
    validate_model_provider_boundary_set_v1,
    validate_model_provider_ref_v1,
    validate_model_runtime_profile_ref_v1,
)
from zephyr_core.contracts.v2.model_provider_fixtures import (
    valid_model_artifact_ref_fixture_v1,
    valid_model_capability_ref_fixture_v1,
    valid_model_invocation_policy_ref_fixture_v1,
    valid_model_live_provider_gate_fixture_v1,
    valid_model_provider_boundary_set_fixture_v1,
    valid_model_provider_ref_fixture_v1,
    valid_model_remote_runtime_profile_ref_fixture_v1,
    valid_model_runtime_profile_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]


def _provider_payload() -> dict[str, Any]:
    return dict(valid_model_provider_ref_fixture_v1())


def _runtime_profile_payload() -> dict[str, Any]:
    return dict(valid_model_runtime_profile_ref_fixture_v1())


def _remote_runtime_profile_payload() -> dict[str, Any]:
    return dict(valid_model_remote_runtime_profile_ref_fixture_v1())


def _capability_payload() -> dict[str, Any]:
    return dict(valid_model_capability_ref_fixture_v1())


def _gate_payload() -> dict[str, Any]:
    return dict(valid_model_live_provider_gate_fixture_v1())


def _policy_payload() -> dict[str, Any]:
    return dict(valid_model_invocation_policy_ref_fixture_v1())


def _artifact_payload() -> dict[str, Any]:
    return dict(valid_model_artifact_ref_fixture_v1())


def _boundary_payload() -> dict[str, Any]:
    return cast("dict[str, Any]", deepcopy(valid_model_provider_boundary_set_fixture_v1()))


def test_valid_model_provider_fixtures_validate() -> None:
    assert validate_model_provider_ref_v1(_provider_payload())["provider_ref"]
    assert validate_model_runtime_profile_ref_v1(_runtime_profile_payload())["runtime_profile"]
    assert validate_model_runtime_profile_ref_v1(_remote_runtime_profile_payload())[
        "requires_live_provider_gate"
    ]
    assert validate_model_capability_ref_v1(_capability_payload())["capability_kind"]
    assert validate_model_live_provider_gate_v1(_gate_payload())["gate_mode"]
    assert validate_model_invocation_policy_ref_v1(_policy_payload())["policy_kind"]
    assert validate_model_artifact_ref_v1(_artifact_payload())["artifact_kind"]
    assert validate_model_provider_boundary_set_v1(_boundary_payload())["provider"]["provider_ref"]


def test_remote_api_runtime_profile_requires_live_gate() -> None:
    payload = _remote_runtime_profile_payload()
    payload["requires_live_provider_gate"] = False

    with pytest.raises(ValueError, match="requires a live provider gate"):
        validate_model_runtime_profile_ref_v1(payload)


def test_runtime_profile_network_allowed_by_default_must_be_false() -> None:
    payload = _runtime_profile_payload()
    payload["network_allowed_by_default"] = True

    with pytest.raises(ValueError, match="network_allowed_by_default"):
        validate_model_runtime_profile_ref_v1(payload)


def test_live_provider_gate_live_calls_allowed_by_default_must_be_false() -> None:
    payload = _gate_payload()
    payload["live_calls_allowed_by_default"] = True

    with pytest.raises(ValueError, match="live_calls_allowed_by_default"):
        validate_model_live_provider_gate_v1(payload)


def test_invocation_policy_default_remote_allowed_must_be_false() -> None:
    payload = _policy_payload()
    payload["default_remote_allowed"] = True

    with pytest.raises(ValueError, match="default_remote_allowed"):
        validate_model_invocation_policy_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["download_url", "local_path", "weights_path", "model_binary", "tokenizer_bytes"],
)
def test_model_artifact_ref_rejects_material_fields(field: str) -> None:
    payload = _artifact_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_model_artifact_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_model_provider_metadata_rejects_secret_like_material(
    metadata: dict[str, object],
) -> None:
    payload = _provider_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_model_provider_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"provider_response": {"ok": True}},
        {"nested": {"backend_response": {"ok": True}}},
        {"model_output": "not allowed"},
    ],
)
def test_metadata_rejects_provider_backend_and_model_outputs(
    metadata: dict[str, object],
) -> None:
    payload = _provider_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_model_provider_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"embeddings": [1.0]},
        {"vectors": [[1.0]]},
        {"vector_db_call": "not allowed"},
    ],
)
def test_metadata_rejects_embedding_vector_material(metadata: dict[str, object]) -> None:
    payload = _capability_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_model_capability_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"ocr_result": {"text": "not allowed"}},
        {"vlm_result": {"text": "not allowed"}},
        {"gpu_runtime": {"device": "not allowed"}},
        {"torch_module": "not allowed"},
    ],
)
def test_metadata_rejects_ocr_vlm_model_runtime_payloads(metadata: dict[str, object]) -> None:
    payload = _runtime_profile_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_model_runtime_profile_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"run_manifest": {"ok": True}},
        {"nested": {"pipeline_result": {"ok": True}}},
        {"artifact_registry": {"ok": True}},
    ],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _artifact_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_model_artifact_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["payload", "data", "body", "request", "response", "model", "weights", "tokenizer"],
)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _provider_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_model_provider_ref_v1(payload)


@pytest.mark.parametrize("bad_sha", ["A" * 64, "a" * 63, "not_hex"])
def test_sha256_rejects_uppercase_non_hex_and_wrong_length(bad_sha: str) -> None:
    payload = _artifact_payload()
    payload["sha256"] = bad_sha

    with pytest.raises(ValueError, match="sha256"):
        validate_model_artifact_ref_v1(payload)


@pytest.mark.parametrize("bad_size", [-1, True])
def test_size_bytes_rejects_negative_and_bool(bad_size: int | bool) -> None:
    payload = _artifact_payload()
    payload["size_bytes"] = bad_size

    with pytest.raises((TypeError, ValueError), match="size_bytes"):
        validate_model_artifact_ref_v1(payload)


def test_boundary_set_rejects_duplicate_runtime_profile_ref() -> None:
    payload = _boundary_payload()
    payload["runtime_profiles"].append(deepcopy(payload["runtime_profiles"][0]))

    with pytest.raises(ValueError, match="runtime_profile_ref"):
        validate_model_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_capability_ref() -> None:
    payload = _boundary_payload()
    payload["capabilities"].append(deepcopy(payload["capabilities"][0]))

    with pytest.raises(ValueError, match="capability_ref"):
        validate_model_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_gate_ref() -> None:
    payload = _boundary_payload()
    payload["live_provider_gates"].append(deepcopy(payload["live_provider_gates"][0]))

    with pytest.raises(ValueError, match="gate_ref"):
        validate_model_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_artifact_ref() -> None:
    payload = _boundary_payload()
    payload["artifacts"].append(deepcopy(payload["artifacts"][0]))

    with pytest.raises(ValueError, match="artifact_ref"):
        validate_model_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_capability_provider_mismatch() -> None:
    payload = _boundary_payload()
    payload["capabilities"][0]["provider_ref"] = "model_provider_ref_other"

    with pytest.raises(ValueError, match="provider_ref"):
        validate_model_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_capability_runtime_profile_ref() -> None:
    payload = _boundary_payload()
    payload["capabilities"][0]["runtime_profile_refs"] = ["model_runtime_profile_missing"]

    with pytest.raises(ValueError, match="runtime_profile_ref"):
        validate_model_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_remote_api_profile_without_gate() -> None:
    payload = _boundary_payload()
    payload["live_provider_gates"] = []

    with pytest.raises(ValueError, match="remote_api"):
        validate_model_provider_boundary_set_v1(payload)


def test_boundary_set_valid_fixture_validates() -> None:
    validated = validate_model_provider_boundary_set_v1(_boundary_payload())

    assert validated["runtime_profiles"][1]["runtime_profile"] == "remote_api"
    assert validated.get("live_provider_gates", [])[0]["live_calls_allowed_by_default"] is False


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    provider = _provider_payload()
    runtime_profile = _runtime_profile_payload()
    capability = _capability_payload()
    gate = _gate_payload()
    policy = _policy_payload()
    artifact = _artifact_payload()
    boundary = _boundary_payload()

    assert canonical_model_provider_ref_json_v1(provider) == canonical_model_provider_ref_json_v1(
        dict(reversed(list(provider.items())))
    )
    assert sha256_model_provider_ref_v1(provider) == sha256_model_provider_ref_v1(provider)
    assert sha256_model_runtime_profile_ref_v1(
        runtime_profile
    ) == sha256_model_runtime_profile_ref_v1(runtime_profile)
    assert sha256_model_capability_ref_v1(capability) == sha256_model_capability_ref_v1(capability)
    assert sha256_model_live_provider_gate_v1(gate) == sha256_model_live_provider_gate_v1(gate)
    assert sha256_model_invocation_policy_ref_v1(policy) == sha256_model_invocation_policy_ref_v1(
        policy
    )
    assert sha256_model_artifact_ref_v1(artifact) == sha256_model_artifact_ref_v1(artifact)
    assert sha256_model_provider_boundary_set_v1(boundary) == sha256_model_provider_boundary_set_v1(
        boundary
    )
    assert canonical_model_runtime_profile_ref_json_v1(runtime_profile)
    assert canonical_model_capability_ref_json_v1(capability)
    assert canonical_model_live_provider_gate_json_v1(gate)
    assert canonical_model_invocation_policy_ref_json_v1(policy)
    assert canonical_model_artifact_ref_json_v1(artifact)
    assert canonical_model_provider_boundary_set_json_v1(boundary)
