from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from zephyr_core.contracts.v2 import (
    canonical_plat_credential_binding_ref_json_v1,
    canonical_plat_credential_ref_json_v1,
    canonical_plat_credential_reference_set_json_v1,
    canonical_plat_credential_requirement_ref_json_v1,
    canonical_plat_secret_ref_json_v1,
    sha256_plat_credential_binding_ref_v1,
    sha256_plat_credential_ref_v1,
    sha256_plat_credential_reference_set_v1,
    sha256_plat_credential_requirement_ref_v1,
    sha256_plat_secret_ref_v1,
    valid_plat_credential_binding_ref_fixture_v1,
    valid_plat_credential_ref_fixture_v1,
    valid_plat_credential_reference_set_fixture_v1,
    valid_plat_credential_requirement_ref_fixture_v1,
    valid_plat_secret_ref_fixture_v1,
    validate_plat_credential_binding_ref_v1,
    validate_plat_credential_ref_v1,
    validate_plat_credential_reference_set_v1,
    validate_plat_credential_requirement_ref_v1,
    validate_plat_secret_ref_v1,
)

pytestmark = [pytest.mark.contract]


def _secret_payload() -> dict[str, Any]:
    return dict(valid_plat_secret_ref_fixture_v1())


def _credential_payload() -> dict[str, Any]:
    return dict(valid_plat_credential_ref_fixture_v1())


def _binding_payload() -> dict[str, Any]:
    return dict(valid_plat_credential_binding_ref_fixture_v1())


def _requirement_payload() -> dict[str, Any]:
    return dict(valid_plat_credential_requirement_ref_fixture_v1())


def _reference_set_payload() -> dict[str, Any]:
    return dict(valid_plat_credential_reference_set_fixture_v1())


def test_valid_credential_secret_fixtures_validate() -> None:
    assert (
        validate_plat_secret_ref_v1(_secret_payload())["secret_ref_kind"] == "external_secret_ref"
    )
    assert (
        validate_plat_credential_ref_v1(_credential_payload())["credential_kind"]
        == "source_credential"
    )
    assert validate_plat_credential_binding_ref_v1(_binding_payload())["target_kind"] == "source"
    assert (
        validate_plat_credential_requirement_ref_v1(_requirement_payload())["requirement_kind"]
        == "credential_required"
    )
    assert (
        validate_plat_credential_reference_set_v1(_reference_set_payload())["reference_set_id"]
        == "credential_reference_set_demo_001"
    )


@pytest.mark.parametrize(
    "field",
    ["secret_value", "plaintext", "private_key", "token_value", "file_contents"],
)
def test_secret_ref_rejects_secret_material_top_level_fields(field: str) -> None:
    payload = _secret_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="secret material"):
        validate_plat_secret_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["credential_value", "api_key", "access_token", "refresh_token", "password"],
)
def test_credential_ref_rejects_credential_material_top_level_fields(field: str) -> None:
    payload = _credential_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="secret material"):
        validate_plat_credential_ref_v1(payload)


@pytest.mark.parametrize("field", ["resolver_result", "validation_result"])
def test_credential_binding_ref_rejects_resolver_payloads(field: str) -> None:
    payload = _binding_payload()
    payload[field] = {"ok": True}

    with pytest.raises(ValueError, match="secret material"):
        validate_plat_credential_binding_ref_v1(payload)


@pytest.mark.parametrize("field", ["resolved_secret", "resolved_credential"])
def test_credential_requirement_ref_rejects_resolved_payloads(field: str) -> None:
    payload = _requirement_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="secret material"):
        validate_plat_credential_requirement_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"access_token": "not_allowed"}, {"api_key": "not_allowed"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _credential_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_plat_credential_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"diagnostics": {"status": "internal"}}, {"nested": {"pipeline_result": {"ok": True}}}],
)
def test_metadata_rejects_machine_evidence_payload_keys(metadata: dict[str, object]) -> None:
    payload = _secret_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_secret_ref_v1(payload)


@pytest.mark.parametrize("field", ["run_manifest", "artifact_registry", "backend_response"])
def test_credential_secret_refs_reject_raw_machine_evidence_top_level_fields(field: str) -> None:
    payload = _credential_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_credential_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["user", "account", "session", "auth", "rbac", "billing", "quota", "license", "hwid"],
)
def test_credential_secret_refs_reject_shell_owned_fields(field: str) -> None:
    payload = _secret_payload()
    payload[field] = {"id": f"{field}_demo"}

    with pytest.raises(ValueError, match="secret material"):
        validate_plat_secret_ref_v1(payload)


def test_reference_set_rejects_duplicate_credential_ref() -> None:
    payload = _reference_set_payload()
    duplicate = deepcopy(payload["credentials"][0])
    payload["credentials"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate credential_ref"):
        validate_plat_credential_reference_set_v1(payload)


def test_reference_set_rejects_duplicate_secret_ref() -> None:
    payload = _reference_set_payload()
    duplicate = deepcopy(payload["secrets"][0])
    payload["secrets"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate secret_ref"):
        validate_plat_credential_reference_set_v1(payload)


def test_reference_set_rejects_duplicate_binding_id() -> None:
    payload = _reference_set_payload()
    duplicate = deepcopy(payload["bindings"][0])
    payload["bindings"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate binding_id"):
        validate_plat_credential_reference_set_v1(payload)


def test_reference_set_rejects_duplicate_requirement_id() -> None:
    payload = _reference_set_payload()
    duplicate = deepcopy(payload["requirements"][0])
    payload["requirements"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate requirement_id"):
        validate_plat_credential_reference_set_v1(payload)


def test_reference_set_rejects_credential_secret_ref_not_present() -> None:
    payload = _reference_set_payload()
    payload["credentials"][0]["secret_refs"] = ["secret_ref_missing"]

    with pytest.raises(ValueError, match="secret_refs must exist"):
        validate_plat_credential_reference_set_v1(payload)


def test_reference_set_rejects_binding_credential_ref_not_present() -> None:
    payload = _reference_set_payload()
    payload["bindings"][0]["credential_ref"] = "credential_ref_missing"

    with pytest.raises(ValueError, match="binding credential_ref values"):
        validate_plat_credential_reference_set_v1(payload)


def test_reference_set_rejects_requirement_credential_ref_not_present() -> None:
    payload = _reference_set_payload()
    payload["requirements"][0]["credential_ref"] = "credential_ref_missing"

    with pytest.raises(ValueError, match="requirement credential_ref values"):
        validate_plat_credential_reference_set_v1(payload)


def test_reference_set_rejects_requirement_secret_ref_not_present() -> None:
    payload = _reference_set_payload()
    payload["requirements"][0]["secret_ref"] = "secret_ref_missing"

    with pytest.raises(ValueError, match="requirement secret_ref values"):
        validate_plat_credential_reference_set_v1(payload)


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    secret_ref = _secret_payload()
    credential_ref = _credential_payload()
    binding_ref = _binding_payload()
    requirement_ref = _requirement_payload()
    reference_set = _reference_set_payload()

    assert canonical_plat_secret_ref_json_v1(secret_ref) == (
        canonical_plat_secret_ref_json_v1(deepcopy(secret_ref))
    )
    assert canonical_plat_credential_ref_json_v1(credential_ref) == (
        canonical_plat_credential_ref_json_v1(deepcopy(credential_ref))
    )
    assert canonical_plat_credential_binding_ref_json_v1(binding_ref) == (
        canonical_plat_credential_binding_ref_json_v1(deepcopy(binding_ref))
    )
    assert canonical_plat_credential_requirement_ref_json_v1(requirement_ref) == (
        canonical_plat_credential_requirement_ref_json_v1(deepcopy(requirement_ref))
    )
    assert canonical_plat_credential_reference_set_json_v1(reference_set) == (
        canonical_plat_credential_reference_set_json_v1(deepcopy(reference_set))
    )
    assert sha256_plat_secret_ref_v1(secret_ref) == sha256_plat_secret_ref_v1(deepcopy(secret_ref))
    assert sha256_plat_credential_ref_v1(credential_ref) == sha256_plat_credential_ref_v1(
        deepcopy(credential_ref)
    )
    assert sha256_plat_credential_binding_ref_v1(binding_ref) == (
        sha256_plat_credential_binding_ref_v1(deepcopy(binding_ref))
    )
    assert sha256_plat_credential_requirement_ref_v1(requirement_ref) == (
        sha256_plat_credential_requirement_ref_v1(deepcopy(requirement_ref))
    )
    assert sha256_plat_credential_reference_set_v1(reference_set) == (
        sha256_plat_credential_reference_set_v1(deepcopy(reference_set))
    )


def test_refs_do_not_embed_secret_or_credential_material() -> None:
    secret_ref = validate_plat_secret_ref_v1(_secret_payload())
    credential_ref = validate_plat_credential_ref_v1(_credential_payload())

    assert secret_ref["secret_ref"] == "secret_ref_source_demo_001"
    assert credential_ref["credential_ref"] == "credential_ref_source_demo_001"
    assert "secret_value" not in secret_ref
    assert "credential_value" not in credential_ref
    assert "api_key" not in credential_ref
