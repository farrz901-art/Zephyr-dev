from __future__ import annotations

from copy import deepcopy
from typing import Any, cast

import pytest

from it_stream.structured_sync_contracts import (
    canonical_it_catalog_json_v1,
    canonical_it_discover_result_json_v1,
    canonical_it_stream_schema_json_v1,
    sha256_it_catalog_v1,
    sha256_it_discover_result_v1,
    sha256_it_stream_schema_v1,
    validate_it_catalog_v1,
    validate_it_discover_request_v1,
    validate_it_discover_result_v1,
    validate_it_stream_schema_v1,
    validate_it_stream_v1,
)
from it_stream.structured_sync_fixtures import (
    valid_it_catalog_fixture_v1,
    valid_it_discover_request_fixture_v1,
    valid_it_discover_result_fixture_v1,
    valid_it_stream_fixture_v1,
    valid_it_stream_schema_fixture_v1,
)

pytestmark = [pytest.mark.it, pytest.mark.contract]


def _mutable(payload: object) -> dict[str, Any]:
    return deepcopy(cast("dict[str, Any]", payload))


def test_it1_valid_contract_fixtures_validate() -> None:
    assert validate_it_stream_schema_v1(valid_it_stream_schema_fixture_v1())["schema_version"] == 1
    assert validate_it_stream_v1(valid_it_stream_fixture_v1())["stream_id"] == "customers"
    assert validate_it_catalog_v1(valid_it_catalog_fixture_v1())["catalog_id"] == (
        "catalog_it_customers_v1"
    )
    assert (
        validate_it_discover_request_v1(valid_it_discover_request_fixture_v1())["connector_ref"]
        == "connector_ref_customers"
    )
    assert (
        validate_it_discover_result_v1(valid_it_discover_result_fixture_v1())["status"] == "success"
    )


def test_it1_stream_schema_rejects_duplicate_field_names() -> None:
    schema = _mutable(valid_it_stream_schema_fixture_v1())
    schema["fields"].append(deepcopy(schema["fields"][0]))

    with pytest.raises(ValueError, match="field name"):
        validate_it_stream_schema_v1(schema)


def test_it1_stream_schema_rejects_empty_fields() -> None:
    schema = _mutable(valid_it_stream_schema_fixture_v1())
    schema["fields"] = []

    with pytest.raises(ValueError, match="fields"):
        validate_it_stream_schema_v1(schema)


def test_it1_stream_rejects_unsupported_sync_mode() -> None:
    stream = _mutable(valid_it_stream_fixture_v1())
    stream["supported_sync_modes"] = ["full_refresh", "cdc"]

    with pytest.raises(ValueError, match="supported"):
        validate_it_stream_v1(stream)


def test_it1_stream_rejects_primary_key_missing_from_schema() -> None:
    stream = _mutable(valid_it_stream_fixture_v1())
    stream["primary_key"] = ["missing_id"]

    with pytest.raises(ValueError, match="primary_key"):
        validate_it_stream_v1(stream)


def test_it1_stream_rejects_cursor_field_missing_from_schema() -> None:
    stream = _mutable(valid_it_stream_fixture_v1())
    stream["cursor_field"] = ["missing_cursor"]

    with pytest.raises(ValueError, match="cursor_field"):
        validate_it_stream_v1(stream)


def test_it1_incremental_cursor_kind_requires_cursor_field() -> None:
    stream = _mutable(valid_it_stream_fixture_v1())
    stream.pop("cursor_field")
    stream["cursor_kind"] = "updated_at"

    with pytest.raises(ValueError, match="cursor_field"):
        validate_it_stream_v1(stream)


def test_it1_catalog_rejects_duplicate_stream_ids() -> None:
    catalog = _mutable(valid_it_catalog_fixture_v1())
    catalog["streams"].append(deepcopy(catalog["streams"][0]))

    with pytest.raises(ValueError, match="stream_id"):
        validate_it_catalog_v1(catalog)


def test_it1_discover_result_success_rejects_null_catalog() -> None:
    result = _mutable(valid_it_discover_result_fixture_v1())
    result["catalog"] = None

    with pytest.raises(ValueError, match="requires catalog"):
        validate_it_discover_result_v1(result)


def test_it1_discover_result_failed_requires_errors() -> None:
    result = _mutable(valid_it_discover_result_fixture_v1())
    result["status"] = "failed"
    result["catalog"] = None
    result.pop("errors", None)

    with pytest.raises(ValueError, match="requires errors"):
        validate_it_discover_result_v1(result)


def test_it1_metadata_rejects_secret_like_keys_and_values() -> None:
    stream = _mutable(valid_it_stream_fixture_v1())
    stream["metadata"] = {"api_key": "redacted"}
    with pytest.raises(ValueError, match="secret-like"):
        validate_it_stream_v1(stream)

    result = _mutable(valid_it_discover_result_fixture_v1())
    result["errors"] = [{"message": "authorization bearer token leaked"}]
    with pytest.raises(ValueError, match="secret-like"):
        validate_it_discover_result_v1(result)


def test_it1_opaque_refs_are_accepted_without_resolution() -> None:
    request = validate_it_discover_request_v1(
        {
            "schema_version": 1,
            "request_id": "discover_request_opaque_refs",
            "connector_ref": "connector_ref_customers",
            "actor_ref": "actor_ref_123",
            "workspace_ref": "workspace_ref_abc",
            "credential_ref": "credential_ref_789",
            "policy_context_ref": "policy_context_ref_local",
        }
    )

    assert request.get("credential_ref") == "credential_ref_789"


def test_it1_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    schema = valid_it_stream_schema_fixture_v1()
    catalog = valid_it_catalog_fixture_v1()
    result = valid_it_discover_result_fixture_v1()

    assert canonical_it_stream_schema_json_v1(schema) == canonical_it_stream_schema_json_v1(
        deepcopy(schema)
    )
    assert canonical_it_catalog_json_v1(catalog) == canonical_it_catalog_json_v1(deepcopy(catalog))
    assert canonical_it_discover_result_json_v1(result) == canonical_it_discover_result_json_v1(
        deepcopy(result)
    )
    assert sha256_it_stream_schema_v1(schema) == sha256_it_stream_schema_v1(deepcopy(schema))
    assert sha256_it_catalog_v1(catalog) == sha256_it_catalog_v1(deepcopy(catalog))
    assert sha256_it_discover_result_v1(result) == sha256_it_discover_result_v1(deepcopy(result))


def test_it1_contracts_reject_runtime_responsibility_top_level_fields() -> None:
    stream = _mutable(valid_it_stream_fixture_v1())
    stream["vector_destination"] = "forbidden"

    with pytest.raises(ValueError, match="unknown keys"):
        validate_it_stream_v1(stream)
