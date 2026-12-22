from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from zephyr_core.contracts.v2.source_identity_contracts import (
    canonical_source_artifact_ref_json_v1,
    canonical_source_identity_set_json_v1,
    canonical_source_record_ref_json_v1,
    canonical_source_system_ref_json_v1,
    sha256_source_artifact_ref_v1,
    sha256_source_identity_set_v1,
    sha256_source_record_ref_v1,
    sha256_source_system_ref_v1,
    validate_source_artifact_ref_v1,
    validate_source_identity_set_v1,
    validate_source_permissions_snapshot_v1,
    validate_source_record_ref_v1,
    validate_source_record_version_v1,
    validate_source_system_ref_v1,
)
from zephyr_core.contracts.v2.source_identity_fixtures import (
    valid_source_artifact_ref_fixture_v1,
    valid_source_identity_set_fixture_v1,
    valid_source_permissions_snapshot_fixture_v1,
    valid_source_record_ref_fixture_v1,
    valid_source_record_version_fixture_v1,
    valid_source_system_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]


def _system_payload() -> dict[str, Any]:
    return dict(valid_source_system_ref_fixture_v1())


def _version_payload() -> dict[str, Any]:
    return dict(valid_source_record_version_fixture_v1())


def _snapshot_payload() -> dict[str, Any]:
    return dict(valid_source_permissions_snapshot_fixture_v1())


def _record_payload() -> dict[str, Any]:
    return dict(valid_source_record_ref_fixture_v1())


def _artifact_payload() -> dict[str, Any]:
    return dict(valid_source_artifact_ref_fixture_v1())


def _identity_set_payload() -> dict[str, Any]:
    return dict(valid_source_identity_set_fixture_v1())


def test_valid_source_identity_fixtures_validate() -> None:
    assert validate_source_system_ref_v1(_system_payload())["flow_kind"] == "it"
    assert validate_source_record_version_v1(_version_payload())["version_kind"] == "content_hash"
    assert (
        validate_source_permissions_snapshot_v1(_snapshot_payload())["snapshot_kind"]
        == "principal_refs"
    )
    assert validate_source_record_ref_v1(_record_payload())["record_kind"] == "structured_record"
    assert validate_source_artifact_ref_v1(_artifact_payload())["artifact_kind"] == "raw_record_ref"
    assert (
        validate_source_identity_set_v1(_identity_set_payload())["source"]["source_ref"]
        == "source_ref_http_json_demo"
    )


@pytest.mark.parametrize(
    "field",
    ["record_payload", "raw_payload", "document_text", "normalized_text"],
)
def test_source_record_ref_rejects_embedded_record_payload_fields(field: str) -> None:
    payload = _record_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="material fields"):
        validate_source_record_ref_v1(payload)


@pytest.mark.parametrize("field", ["elements", "chunks", "embeddings", "vectors"])
def test_source_record_ref_rejects_projection_and_vector_fields(field: str) -> None:
    payload = _record_payload()
    payload[field] = []

    with pytest.raises(ValueError, match="material fields"):
        validate_source_record_ref_v1(payload)


@pytest.mark.parametrize("field", ["file_contents", "raw_payload", "provider_response"])
def test_source_artifact_ref_rejects_artifact_payload_fields(field: str) -> None:
    payload = _artifact_payload()
    payload[field] = "not allowed"

    with pytest.raises(ValueError, match="material fields"):
        validate_source_artifact_ref_v1(payload)


@pytest.mark.parametrize("field", ["enforcement_result", "decision_payload"])
def test_source_permissions_snapshot_rejects_enforcement_payloads(field: str) -> None:
    payload = _snapshot_payload()
    payload[field] = {"allow": True}

    with pytest.raises(ValueError, match="material fields"):
        validate_source_permissions_snapshot_v1(payload)


@pytest.mark.parametrize("metadata", [{"access_token": "x"}, {"api_key": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _system_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_source_system_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"nested": {"pipeline_result": {"ok": True}}}, {"diagnostics": {"trace": "internal"}}],
)
def test_metadata_rejects_nested_machine_evidence_payload_keys(
    metadata: dict[str, object],
) -> None:
    payload = _record_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_source_record_ref_v1(payload)


@pytest.mark.parametrize("field", ["run_manifest", "artifact_registry", "backend_response"])
def test_top_level_payloads_reject_machine_evidence_fields(field: str) -> None:
    payload = _artifact_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_source_artifact_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["user", "account", "session", "auth", "rbac", "billing", "quota", "license", "hwid"],
)
def test_top_level_payloads_reject_shell_owned_fields(field: str) -> None:
    payload = _system_payload()
    payload[field] = {"id": f"{field}_demo"}

    with pytest.raises(ValueError, match="material fields"):
        validate_source_system_ref_v1(payload)


@pytest.mark.parametrize("bad_size", [-1, True])
def test_source_artifact_ref_rejects_invalid_size_bytes(bad_size: int | bool) -> None:
    payload = _artifact_payload()
    payload["size_bytes"] = bad_size

    with pytest.raises((TypeError, ValueError), match="size_bytes"):
        validate_source_artifact_ref_v1(payload)


@pytest.mark.parametrize("principal_refs", ["principal_ref_bad", ["../unsafe"]])
def test_permissions_snapshot_principal_refs_must_be_path_safe_list(
    principal_refs: object,
) -> None:
    payload = _snapshot_payload()
    payload["principal_refs"] = principal_refs

    with pytest.raises((TypeError, ValueError), match="principal_refs"):
        validate_source_permissions_snapshot_v1(payload)


def test_source_identity_set_rejects_duplicate_record_id() -> None:
    payload = _identity_set_payload()
    payload["records"].append(deepcopy(payload["records"][0]))

    with pytest.raises(ValueError, match="duplicate record_id"):
        validate_source_identity_set_v1(payload)


def test_source_identity_set_rejects_duplicate_artifact_ref() -> None:
    payload = _identity_set_payload()
    payload["artifacts"].append(deepcopy(payload["artifacts"][0]))

    with pytest.raises(ValueError, match="duplicate artifact_ref"):
        validate_source_identity_set_v1(payload)


def test_source_identity_set_rejects_record_source_ref_mismatch() -> None:
    payload = _identity_set_payload()
    payload["records"][0]["source_ref"] = "source_ref_other"

    with pytest.raises(ValueError, match="records must reference source.source_ref"):
        validate_source_identity_set_v1(payload)


def test_source_identity_set_rejects_artifact_source_ref_mismatch() -> None:
    payload = _identity_set_payload()
    payload["artifacts"][0]["source_ref"] = "source_ref_other"

    with pytest.raises(ValueError, match="artifacts must reference source.source_ref"):
        validate_source_identity_set_v1(payload)


def test_source_identity_set_rejects_artifact_record_ref_not_found() -> None:
    payload = _identity_set_payload()
    payload["artifacts"][0]["record_ref"] = "record_id_missing"

    with pytest.raises(ValueError, match="record_ref values must exist"):
        validate_source_identity_set_v1(payload)


def test_source_identity_set_rejects_artifact_permissions_snapshot_ref_not_found() -> None:
    payload = _identity_set_payload()
    payload["records"][0].pop("permissions_snapshot")
    payload["permissions_snapshots"] = []
    payload["artifacts"][0]["permissions_snapshot_ref"] = "permissions_snapshot_ref_missing"

    with pytest.raises(ValueError, match="permissions_snapshot_ref values must exist"):
        validate_source_identity_set_v1(payload)


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    system_ref = _system_payload()
    record_ref = _record_payload()
    artifact_ref = _artifact_payload()
    identity_set = _identity_set_payload()

    assert canonical_source_system_ref_json_v1(system_ref) == canonical_source_system_ref_json_v1(
        deepcopy(system_ref)
    )
    assert canonical_source_record_ref_json_v1(record_ref) == canonical_source_record_ref_json_v1(
        deepcopy(record_ref)
    )
    assert canonical_source_artifact_ref_json_v1(artifact_ref) == (
        canonical_source_artifact_ref_json_v1(deepcopy(artifact_ref))
    )
    assert canonical_source_identity_set_json_v1(identity_set) == (
        canonical_source_identity_set_json_v1(deepcopy(identity_set))
    )
    assert sha256_source_system_ref_v1(system_ref) == sha256_source_system_ref_v1(
        deepcopy(system_ref)
    )
    assert sha256_source_record_ref_v1(record_ref) == sha256_source_record_ref_v1(
        deepcopy(record_ref)
    )
    assert sha256_source_artifact_ref_v1(artifact_ref) == sha256_source_artifact_ref_v1(
        deepcopy(artifact_ref)
    )
    assert sha256_source_identity_set_v1(identity_set) == sha256_source_identity_set_v1(
        deepcopy(identity_set)
    )


def test_source_refs_do_not_embed_payload_content() -> None:
    record_ref = validate_source_record_ref_v1(_record_payload())
    artifact_ref = validate_source_artifact_ref_v1(_artifact_payload())

    assert record_ref["record_id"] == "record_id_customer_001"
    assert artifact_ref["artifact_ref"] == "source_artifact_ref_customer_001_raw_record"
    assert "record_payload" not in record_ref
    assert "file_contents" not in artifact_ref
