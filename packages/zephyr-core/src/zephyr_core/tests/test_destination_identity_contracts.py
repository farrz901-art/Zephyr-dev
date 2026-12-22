from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from zephyr_core.contracts.v2.destination_identity_contracts import (
    canonical_destination_identity_set_json_v1,
    canonical_destination_object_ref_json_v1,
    canonical_destination_system_ref_json_v1,
    canonical_destination_write_artifact_ref_json_v1,
    canonical_destination_write_policy_ref_json_v1,
    sha256_destination_identity_set_v1,
    sha256_destination_object_ref_v1,
    sha256_destination_system_ref_v1,
    sha256_destination_write_artifact_ref_v1,
    sha256_destination_write_policy_ref_v1,
    validate_destination_idempotency_ref_v1,
    validate_destination_identity_set_v1,
    validate_destination_object_ref_v1,
    validate_destination_system_ref_v1,
    validate_destination_write_artifact_ref_v1,
    validate_destination_write_policy_ref_v1,
)
from zephyr_core.contracts.v2.destination_identity_fixtures import (
    valid_destination_idempotency_ref_fixture_v1,
    valid_destination_identity_set_fixture_v1,
    valid_destination_object_ref_fixture_v1,
    valid_destination_system_ref_fixture_v1,
    valid_destination_write_artifact_ref_fixture_v1,
    valid_destination_write_policy_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]


def _system_payload() -> dict[str, Any]:
    return dict(valid_destination_system_ref_fixture_v1())


def _object_payload() -> dict[str, Any]:
    return dict(valid_destination_object_ref_fixture_v1())


def _idempotency_payload() -> dict[str, Any]:
    return dict(valid_destination_idempotency_ref_fixture_v1())


def _policy_payload() -> dict[str, Any]:
    return dict(valid_destination_write_policy_ref_fixture_v1())


def _artifact_payload() -> dict[str, Any]:
    return dict(valid_destination_write_artifact_ref_fixture_v1())


def _identity_set_payload() -> dict[str, Any]:
    return dict(valid_destination_identity_set_fixture_v1())


def test_valid_destination_identity_fixtures_validate() -> None:
    assert validate_destination_system_ref_v1(_system_payload())["flow_kind"] == "it"
    assert validate_destination_object_ref_v1(_object_payload())["object_kind"] == "file"
    assert (
        validate_destination_idempotency_ref_v1(_idempotency_payload())["idempotency_mode"]
        == "source_record_version"
    )
    assert validate_destination_write_policy_ref_v1(_policy_payload())["write_mode"] == "append"
    assert (
        validate_destination_write_artifact_ref_v1(_artifact_payload())["artifact_kind"]
        == "write_plan_ref"
    )
    assert (
        validate_destination_identity_set_v1(_identity_set_payload())["destination"][
            "destination_ref"
        ]
        == "destination_ref_local_filesystem_demo"
    )


@pytest.mark.parametrize(
    "field",
    ["object_payload", "row_payload", "message_payload", "raw_payload"],
)
def test_destination_object_ref_rejects_embedded_object_payload_fields(field: str) -> None:
    payload = _object_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="material fields"):
        validate_destination_object_ref_v1(payload)


@pytest.mark.parametrize("field", ["vectors", "embeddings", "embedded_text"])
def test_destination_object_ref_rejects_vector_payload_fields(field: str) -> None:
    payload = _object_payload()
    payload[field] = []

    with pytest.raises(ValueError, match="material fields"):
        validate_destination_object_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["file_contents", "write_payload", "write_result", "provider_response", "network_response"],
)
def test_destination_write_artifact_ref_rejects_artifact_payload_fields(field: str) -> None:
    payload = _artifact_payload()
    payload[field] = "not allowed"

    with pytest.raises(ValueError, match="material fields"):
        validate_destination_write_artifact_ref_v1(payload)


@pytest.mark.parametrize("field", ["enforcement_result", "decision_payload"])
def test_destination_write_policy_ref_rejects_enforcement_payloads(field: str) -> None:
    payload = _policy_payload()
    payload[field] = {"allow": True}

    with pytest.raises(ValueError, match="material fields"):
        validate_destination_write_policy_ref_v1(payload)


@pytest.mark.parametrize("field", ["resolver_result", "dedup_execution_result", "upsert_result"])
def test_destination_idempotency_ref_rejects_execution_payloads(field: str) -> None:
    payload = _idempotency_payload()
    payload[field] = {"executed": True}

    with pytest.raises(ValueError, match="material fields"):
        validate_destination_idempotency_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"access_token": "x"}, {"api_key": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _system_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_destination_system_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"nested": {"pipeline_result": {"ok": True}}}, {"diagnostics": {"trace": "internal"}}],
)
def test_metadata_rejects_nested_machine_evidence_payload_keys(
    metadata: dict[str, object],
) -> None:
    payload = _object_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_destination_object_ref_v1(payload)


@pytest.mark.parametrize("field", ["run_manifest", "artifact_registry", "backend_response"])
def test_top_level_payloads_reject_machine_evidence_fields(field: str) -> None:
    payload = _artifact_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_destination_write_artifact_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["user", "account", "session", "auth", "rbac", "billing", "quota", "license", "hwid"],
)
def test_top_level_payloads_reject_shell_owned_fields(field: str) -> None:
    payload = _system_payload()
    payload[field] = {"id": f"{field}_demo"}

    with pytest.raises(ValueError, match="material fields"):
        validate_destination_system_ref_v1(payload)


@pytest.mark.parametrize("bad_size", [-1, True])
def test_destination_write_artifact_ref_rejects_invalid_size_bytes(
    bad_size: int | bool,
) -> None:
    payload = _artifact_payload()
    payload["size_bytes"] = bad_size

    with pytest.raises((TypeError, ValueError), match="size_bytes"):
        validate_destination_write_artifact_ref_v1(payload)


def test_destination_identity_set_rejects_duplicate_object_ref() -> None:
    payload = _identity_set_payload()
    payload["objects"].append(deepcopy(payload["objects"][0]))

    with pytest.raises(ValueError, match="duplicate object_ref"):
        validate_destination_identity_set_v1(payload)


def test_destination_identity_set_rejects_duplicate_write_policy_ref() -> None:
    payload = _identity_set_payload()
    payload["write_policies"].append(deepcopy(payload["write_policies"][0]))

    with pytest.raises(ValueError, match="duplicate write_policy_ref"):
        validate_destination_identity_set_v1(payload)


def test_destination_identity_set_rejects_duplicate_artifact_ref() -> None:
    payload = _identity_set_payload()
    payload["artifacts"].append(deepcopy(payload["artifacts"][0]))

    with pytest.raises(ValueError, match="duplicate artifact_ref"):
        validate_destination_identity_set_v1(payload)


def test_destination_identity_set_rejects_object_destination_ref_mismatch() -> None:
    payload = _identity_set_payload()
    payload["objects"][0]["destination_ref"] = "destination_ref_other"

    with pytest.raises(ValueError, match="objects must reference destination.destination_ref"):
        validate_destination_identity_set_v1(payload)


def test_destination_identity_set_rejects_artifact_destination_ref_mismatch() -> None:
    payload = _identity_set_payload()
    payload["artifacts"][0]["destination_ref"] = "destination_ref_other"

    with pytest.raises(ValueError, match="artifacts must reference destination.destination_ref"):
        validate_destination_identity_set_v1(payload)


def test_destination_identity_set_rejects_artifact_object_ref_not_found() -> None:
    payload = _identity_set_payload()
    payload["artifacts"][0]["object_ref"] = "destination_object_ref_missing"

    with pytest.raises(ValueError, match="object_ref values must exist"):
        validate_destination_identity_set_v1(payload)


def test_destination_identity_set_rejects_artifact_write_policy_ref_not_found() -> None:
    payload = _identity_set_payload()
    payload["artifacts"][0]["write_policy_ref"] = "destination_write_policy_ref_missing"

    with pytest.raises(ValueError, match="write_policy_ref values must exist"):
        validate_destination_identity_set_v1(payload)


def test_destination_identity_set_rejects_artifact_idempotency_ref_not_found() -> None:
    payload = _identity_set_payload()
    payload["artifacts"][0]["idempotency_ref"] = "destination_idempotency_ref_missing"

    with pytest.raises(ValueError, match="idempotency_ref values must exist"):
        validate_destination_identity_set_v1(payload)


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    system_ref = _system_payload()
    object_ref = _object_payload()
    policy_ref = _policy_payload()
    artifact_ref = _artifact_payload()
    identity_set = _identity_set_payload()

    assert canonical_destination_system_ref_json_v1(system_ref) == (
        canonical_destination_system_ref_json_v1(deepcopy(system_ref))
    )
    assert canonical_destination_object_ref_json_v1(object_ref) == (
        canonical_destination_object_ref_json_v1(deepcopy(object_ref))
    )
    assert canonical_destination_write_policy_ref_json_v1(policy_ref) == (
        canonical_destination_write_policy_ref_json_v1(deepcopy(policy_ref))
    )
    assert canonical_destination_write_artifact_ref_json_v1(artifact_ref) == (
        canonical_destination_write_artifact_ref_json_v1(deepcopy(artifact_ref))
    )
    assert canonical_destination_identity_set_json_v1(identity_set) == (
        canonical_destination_identity_set_json_v1(deepcopy(identity_set))
    )
    assert sha256_destination_system_ref_v1(system_ref) == sha256_destination_system_ref_v1(
        deepcopy(system_ref)
    )
    assert sha256_destination_object_ref_v1(object_ref) == sha256_destination_object_ref_v1(
        deepcopy(object_ref)
    )
    assert sha256_destination_write_policy_ref_v1(policy_ref) == (
        sha256_destination_write_policy_ref_v1(deepcopy(policy_ref))
    )
    assert sha256_destination_write_artifact_ref_v1(artifact_ref) == (
        sha256_destination_write_artifact_ref_v1(deepcopy(artifact_ref))
    )
    assert sha256_destination_identity_set_v1(identity_set) == sha256_destination_identity_set_v1(
        deepcopy(identity_set)
    )


def test_destination_refs_do_not_embed_payload_content() -> None:
    object_ref = validate_destination_object_ref_v1(_object_payload())
    artifact_ref = validate_destination_write_artifact_ref_v1(_artifact_payload())

    assert object_ref["object_ref"] == "destination_object_ref_records_jsonl"
    assert artifact_ref["artifact_ref"] == "destination_write_artifact_ref_customer_001_plan"
    assert "object_payload" not in object_ref
    assert "write_result" not in artifact_ref
