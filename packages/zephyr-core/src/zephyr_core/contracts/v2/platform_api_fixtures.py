from __future__ import annotations

from zephyr_core.contracts.v2.platform_api_contracts import (
    PLATFORM_API_CONTRACT_SCHEMA_VERSION,
    PlatOpaqueRefV1,
    PlatPaginationV1,
    PlatPublicApiEnvelopeV1,
    PlatPublicApiErrorV1,
    PlatPublicApiResultV1,
    PlatRequestContextV1,
)


def valid_plat_opaque_ref_fixture_v1() -> PlatOpaqueRefV1:
    return {
        "ref_kind": "actor",
        "ref_id": "actor_ref_local_operator",
        "display": "Local operator",
        "metadata": {"fixture": "plat_opaque_ref_v1"},
    }


def valid_plat_request_context_fixture_v1() -> PlatRequestContextV1:
    return {
        "schema_version": PLATFORM_API_CONTRACT_SCHEMA_VERSION,
        "request_id": "request_ref_plat_demo_001",
        "actor_ref": "actor_ref_local_operator",
        "workspace_ref": "workspace_ref_local",
        "credential_ref": "credential_ref_demo",
        "policy_context_ref": "policy_context_ref_local",
        "external_secret_ref": "external_secret_ref_demo",
        "tenant_ref": "tenant_ref_local",
        "surface": "sdk",
        "idempotency_key": "idempotency_ref_plat_demo_001",
        "trace_id": "trace_ref_plat_demo_001",
        "metadata": {"fixture": "plat_request_context_v1"},
    }


def valid_plat_pagination_fixture_v1() -> PlatPaginationV1:
    return {
        "limit": 25,
        "cursor": "cursor_page_001",
        "next_cursor": "cursor_page_002",
        "has_more": True,
    }


def valid_plat_public_api_error_fixture_v1() -> PlatPublicApiErrorV1:
    return {
        "error_kind": "validation_error",
        "message": "Invalid public request",
        "code": "public_validation_error",
        "field": "object_ref",
        "public_ref": "public_element_ref_demo_001",
        "metadata": {"fixture": "plat_public_api_error_v1"},
    }


def valid_plat_public_api_envelope_fixture_v1() -> PlatPublicApiEnvelopeV1:
    return {
        "schema_version": PLATFORM_API_CONTRACT_SCHEMA_VERSION,
        "context": valid_plat_request_context_fixture_v1(),
        "object_kind": "public_element",
        "object_ref": "public_element_ref_demo_001",
        "pagination": valid_plat_pagination_fixture_v1(),
        "warnings": ["public view fixture warning"],
        "metadata": {"fixture": "plat_public_api_envelope_v1"},
    }


def valid_plat_public_api_result_fixture_v1() -> PlatPublicApiResultV1:
    return {
        "schema_version": PLATFORM_API_CONTRACT_SCHEMA_VERSION,
        "context": valid_plat_request_context_fixture_v1(),
        "status": "success",
        "envelope": valid_plat_public_api_envelope_fixture_v1(),
        "warnings": ["public api fixture warning"],
        "metadata": {"fixture": "plat_public_api_result_v1"},
    }
