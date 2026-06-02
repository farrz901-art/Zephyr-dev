from __future__ import annotations

from copy import deepcopy
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    canonical_plat_public_api_envelope_json_v1,
    canonical_plat_public_api_result_json_v1,
    canonical_plat_request_context_json_v1,
    sha256_plat_public_api_envelope_v1,
    sha256_plat_public_api_result_v1,
    sha256_plat_request_context_v1,
    valid_plat_opaque_ref_fixture_v1,
    valid_plat_pagination_fixture_v1,
    valid_plat_public_api_envelope_fixture_v1,
    valid_plat_public_api_error_fixture_v1,
    valid_plat_public_api_result_fixture_v1,
    valid_plat_request_context_fixture_v1,
    validate_plat_opaque_ref_v1,
    validate_plat_pagination_v1,
    validate_plat_public_api_envelope_v1,
    validate_plat_public_api_error_v1,
    validate_plat_public_api_result_v1,
    validate_plat_request_context_v1,
)

pytestmark = [pytest.mark.contract]


def _context_payload() -> dict[str, Any]:
    return dict(valid_plat_request_context_fixture_v1())


def _envelope_payload() -> dict[str, Any]:
    return dict(valid_plat_public_api_envelope_fixture_v1())


def _result_payload() -> dict[str, Any]:
    return dict(valid_plat_public_api_result_fixture_v1())


def test_valid_plat_fixtures_validate() -> None:
    assert (
        validate_plat_opaque_ref_v1(dict(valid_plat_opaque_ref_fixture_v1()))["ref_kind"] == "actor"
    )
    assert validate_plat_request_context_v1(_context_payload()).get("surface") == "sdk"
    assert validate_plat_pagination_v1(dict(valid_plat_pagination_fixture_v1())).get("limit") == 25
    assert (
        validate_plat_public_api_error_v1(dict(valid_plat_public_api_error_fixture_v1()))[
            "error_kind"
        ]
        == "validation_error"
    )
    assert (
        validate_plat_public_api_envelope_v1(_envelope_payload())["object_kind"] == "public_element"
    )
    assert validate_plat_public_api_result_v1(_result_payload())["status"] == "success"


def test_request_context_accepts_opaque_refs_as_refs_only() -> None:
    context = validate_plat_request_context_v1(_context_payload())

    assert context.get("actor_ref") == "actor_ref_local_operator"
    assert context.get("workspace_ref") == "workspace_ref_local"
    assert "actor" not in context
    assert "workspace" not in context


@pytest.mark.parametrize(
    "field",
    ["user", "account", "session", "auth", "billing", "quota", "license"],
)
def test_request_context_rejects_shell_owned_fields(field: str) -> None:
    payload = _context_payload()
    payload[field] = {"id": f"{field}_demo"}

    with pytest.raises(ValueError, match="shell-owned fields"):
        validate_plat_request_context_v1(payload)


def test_request_context_rejects_secret_like_metadata() -> None:
    payload = _context_payload()
    payload["metadata"] = {"authorization": "Bearer local-token"}

    with pytest.raises(ValueError, match="secret-like"):
        validate_plat_request_context_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["run_manifest", "pipeline_result", "artifact_registry", "diagnostics"],
)
def test_envelope_rejects_raw_machine_evidence_payload_fields(field: str) -> None:
    payload = _envelope_payload()
    payload[field] = {"status": "internal"}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_api_envelope_v1(payload)


def test_envelope_metadata_rejects_machine_evidence_key() -> None:
    payload = _envelope_payload()
    payload["metadata"] = {"diagnostics": {"status": "internal"}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_api_envelope_v1(payload)


def test_envelope_metadata_rejects_nested_machine_evidence_key() -> None:
    payload = _envelope_payload()
    payload["metadata"] = {"nested": {"pipeline_result": {"ok": True}}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_api_envelope_v1(payload)


def test_envelope_uses_object_kind_and_object_ref_without_embedded_payload() -> None:
    envelope = _envelope_payload()
    envelope.pop("pagination")

    validated = validate_plat_public_api_envelope_v1(envelope)

    assert validated["object_kind"] == "public_element"
    assert validated["object_ref"] == "public_element_ref_demo_001"
    assert "object" not in validated


def test_result_success_requires_non_null_envelope_and_no_errors() -> None:
    payload = _result_payload()
    payload["envelope"] = None

    with pytest.raises(ValueError, match="success requires"):
        validate_plat_public_api_result_v1(payload)

    payload = _result_payload()
    payload["errors"] = [dict(valid_plat_public_api_error_fixture_v1())]
    with pytest.raises(ValueError, match="success must not include errors"):
        validate_plat_public_api_result_v1(payload)


def test_result_failed_requires_errors() -> None:
    payload = _result_payload()
    payload["status"] = "failed"
    payload["envelope"] = None

    with pytest.raises(ValueError, match="failed requires"):
        validate_plat_public_api_result_v1(payload)

    payload["errors"] = [dict(valid_plat_public_api_error_fixture_v1())]
    result = validate_plat_public_api_result_v1(payload)
    assert result["status"] == "failed"


def test_result_partial_requires_envelope_or_errors() -> None:
    payload = _result_payload()
    payload["status"] = "partial"
    payload["envelope"] = None

    with pytest.raises(ValueError, match="partial requires"):
        validate_plat_public_api_result_v1(payload)

    payload["errors"] = [dict(valid_plat_public_api_error_fixture_v1())]
    result = validate_plat_public_api_result_v1(payload)
    assert result["status"] == "partial"


@pytest.mark.parametrize("limit", [True, 0, -1])
def test_pagination_rejects_bool_and_non_positive_limit(limit: object) -> None:
    payload = dict(valid_plat_pagination_fixture_v1())
    payload["limit"] = limit

    with pytest.raises((TypeError, ValueError), match="limit"):
        validate_plat_pagination_v1(payload)


def test_error_rejects_empty_message() -> None:
    payload = dict(valid_plat_public_api_error_fixture_v1())
    payload["message"] = ""

    with pytest.raises(ValueError, match="message"):
        validate_plat_public_api_error_v1(payload)


def test_error_rejects_secret_like_metadata() -> None:
    payload = dict(valid_plat_public_api_error_fixture_v1())
    payload["metadata"] = {"api_key": "not_allowed"}

    with pytest.raises(ValueError, match="secret-like"):
        validate_plat_public_api_error_v1(payload)


def test_result_metadata_rejects_machine_evidence_key() -> None:
    payload = _result_payload()
    payload["metadata"] = {"run_manifest": {"run_id": "internal"}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_api_result_v1(payload)


def test_error_metadata_rejects_machine_evidence_key() -> None:
    payload = dict(valid_plat_public_api_error_fixture_v1())
    payload["metadata"] = {"backend_request": {"url": "internal"}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_api_error_v1(payload)


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    context = _context_payload()
    reordered_context = {
        "metadata": deepcopy(context["metadata"]),
        "trace_id": context["trace_id"],
        "surface": context["surface"],
        "request_id": context["request_id"],
        "schema_version": context["schema_version"],
        "policy_context_ref": context["policy_context_ref"],
        "idempotency_key": context["idempotency_key"],
        "external_secret_ref": context["external_secret_ref"],
        "credential_ref": context["credential_ref"],
        "workspace_ref": context["workspace_ref"],
        "tenant_ref": context["tenant_ref"],
        "actor_ref": context["actor_ref"],
    }
    assert canonical_plat_request_context_json_v1(
        context
    ) == canonical_plat_request_context_json_v1(reordered_context)
    assert sha256_plat_request_context_v1(context) == sha256_plat_request_context_v1(
        reordered_context
    )

    envelope = _envelope_payload()
    result = _result_payload()
    assert canonical_plat_public_api_envelope_json_v1(envelope) == (
        canonical_plat_public_api_envelope_json_v1(deepcopy(envelope))
    )
    assert canonical_plat_public_api_result_json_v1(result) == (
        canonical_plat_public_api_result_json_v1(deepcopy(result))
    )
    assert sha256_plat_public_api_envelope_v1(envelope) == (
        sha256_plat_public_api_envelope_v1(deepcopy(envelope))
    )
    assert sha256_plat_public_api_result_v1(result) == sha256_plat_public_api_result_v1(
        deepcopy(result)
    )


def test_result_does_not_import_or_embed_runtime_payloads() -> None:
    result = validate_plat_public_api_result_v1(_result_payload())
    envelope = cast("dict[str, Any]", result["envelope"])

    assert envelope["object_kind"] == "public_element"
    assert isinstance(envelope["object_ref"], str)
    assert "run_manifest" not in envelope
    assert "pipeline_result" not in envelope
