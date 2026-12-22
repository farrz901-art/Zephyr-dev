from __future__ import annotations

from it_stream.structured_sync_contracts import (
    IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
    ItCatalogV1,
    ItDiscoverRequestV1,
    ItDiscoverResultV1,
    ItStreamSchemaV1,
    ItStreamV1,
    validate_it_catalog_v1,
    validate_it_discover_request_v1,
    validate_it_discover_result_v1,
    validate_it_stream_schema_v1,
    validate_it_stream_v1,
)


def valid_it_stream_schema_fixture_v1() -> ItStreamSchemaV1:
    return validate_it_stream_schema_v1(
        {
            "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
            "fields": [
                {
                    "name": "customer_id",
                    "type": "string",
                    "required": True,
                    "nullable": False,
                    "description": "Stable customer identifier.",
                },
                {
                    "name": "updated_at",
                    "type": "string",
                    "required": True,
                    "nullable": False,
                    "description": "Incremental cursor timestamp.",
                },
                {
                    "name": "order_count",
                    "type": "integer",
                    "nullable": False,
                },
                {
                    "name": "lifetime_value",
                    "type": "number",
                    "nullable": True,
                },
                {
                    "name": "active",
                    "type": "boolean",
                    "nullable": False,
                },
                {
                    "name": "profile",
                    "type": "object",
                    "nullable": True,
                    "properties": {"tier": {"type": "string"}},
                },
                {
                    "name": "tags",
                    "type": "array",
                    "nullable": True,
                    "items": {"type": "string"},
                },
            ],
            "metadata": {"fixture": "it_stream_schema_v1_customers"},
        }
    )


def valid_it_stream_fixture_v1() -> ItStreamV1:
    return validate_it_stream_v1(
        {
            "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
            "stream_id": "customers",
            "name": "customers",
            "namespace": "public",
            "schema": valid_it_stream_schema_fixture_v1(),
            "supported_sync_modes": ["full_refresh", "incremental"],
            "primary_key": ["customer_id"],
            "cursor_field": ["updated_at"],
            "cursor_kind": "updated_at",
            "source_defined_cursor": True,
            "source_defined_primary_key": True,
            "metadata": {"fixture": "it_stream_v1_customers"},
        }
    )


def valid_it_catalog_fixture_v1() -> ItCatalogV1:
    return validate_it_catalog_v1(
        {
            "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
            "catalog_id": "catalog_it_customers_v1",
            "connector_ref": "connector_ref_customers",
            "streams": [valid_it_stream_fixture_v1()],
            "discovered_at_utc": "2026-06-02T00:00:00Z",
            "metadata": {"fixture": "it_catalog_v1_customers"},
        }
    )


def valid_it_discover_request_fixture_v1() -> ItDiscoverRequestV1:
    return validate_it_discover_request_v1(
        {
            "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
            "request_id": "discover_request_it_customers_v1",
            "connector_ref": "connector_ref_customers",
            "actor_ref": "actor_ref_local_operator",
            "workspace_ref": "workspace_ref_local",
            "credential_ref": "credential_ref_customers",
            "policy_context_ref": "policy_context_ref_local",
            "metadata": {"fixture": "it_discover_request_v1_customers"},
        }
    )


def valid_it_discover_result_fixture_v1() -> ItDiscoverResultV1:
    return validate_it_discover_result_v1(
        {
            "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
            "request": valid_it_discover_request_fixture_v1(),
            "status": "success",
            "catalog": valid_it_catalog_fixture_v1(),
            "warnings": [],
            "metadata": {"fixture": "it_discover_result_v1_customers"},
        }
    )


__all__ = [
    "valid_it_catalog_fixture_v1",
    "valid_it_discover_request_fixture_v1",
    "valid_it_discover_result_fixture_v1",
    "valid_it_stream_fixture_v1",
    "valid_it_stream_schema_fixture_v1",
]
