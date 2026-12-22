from __future__ import annotations

import json

import pytest

from it_stream.structured_sync_contracts import (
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

pytestmark = [pytest.mark.it, pytest.mark.fixture]


def _payload_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True).lower()


def test_it1_fixture_helpers_validate() -> None:
    schema = valid_it_stream_schema_fixture_v1()
    stream = valid_it_stream_fixture_v1()
    catalog = valid_it_catalog_fixture_v1()
    request = valid_it_discover_request_fixture_v1()
    result = valid_it_discover_result_fixture_v1()

    assert validate_it_stream_schema_v1(schema) == schema
    assert validate_it_stream_v1(stream) == stream
    assert validate_it_catalog_v1(catalog) == catalog
    assert validate_it_discover_request_v1(request) == request
    assert validate_it_discover_result_v1(result) == result


def test_it1_fixtures_cover_catalog_discover_and_incremental_schema() -> None:
    stream = valid_it_stream_fixture_v1()
    request = valid_it_discover_request_fixture_v1()
    result = valid_it_discover_result_fixture_v1()

    assert stream["name"] == "customers"
    assert stream["supported_sync_modes"] == ["full_refresh", "incremental"]
    assert stream.get("primary_key") == ["customer_id"]
    assert stream.get("cursor_field") == ["updated_at"]
    assert stream.get("cursor_kind") == "updated_at"
    assert request.get("credential_ref") == "credential_ref_customers"
    assert result["catalog"] is not None
    assert result["catalog"]["streams"][0]["stream_id"] == "customers"


def test_it1_fixtures_have_deterministic_hashes() -> None:
    assert sha256_it_stream_schema_v1(valid_it_stream_schema_fixture_v1()) == (
        sha256_it_stream_schema_v1(valid_it_stream_schema_fixture_v1())
    )
    assert sha256_it_catalog_v1(valid_it_catalog_fixture_v1()) == (
        sha256_it_catalog_v1(valid_it_catalog_fixture_v1())
    )
    assert sha256_it_discover_result_v1(valid_it_discover_result_fixture_v1()) == (
        sha256_it_discover_result_v1(valid_it_discover_result_fixture_v1())
    )


def test_it1_fixtures_do_not_include_secret_or_runtime_fields() -> None:
    combined = _payload_text(
        {
            "schema": valid_it_stream_schema_fixture_v1(),
            "stream": valid_it_stream_fixture_v1(),
            "catalog": valid_it_catalog_fixture_v1(),
            "request": valid_it_discover_request_fixture_v1(),
            "result": valid_it_discover_result_fixture_v1(),
        }
    )

    assert "api_key" not in combined
    assert "password" not in combined
    assert "bearer" not in combined
    assert "authorization" not in combined
    assert "partition" not in combined
    assert "ocr" not in combined
    assert "vlm" not in combined
    assert "embedding" not in combined
    assert "vector_db" not in combined
