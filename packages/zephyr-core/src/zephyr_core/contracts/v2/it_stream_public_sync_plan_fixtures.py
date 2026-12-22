from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.it_stream_public_sync_plan_contracts import (
    IT_STREAM_PUBLIC_SYNC_PLAN_SCHEMA_VERSION,
    ItStreamIdempotencyReviewRefV1,
    ItStreamOrderingReviewRefV1,
    ItStreamPublicSyncBoundarySetV1,
    ItStreamPublicSyncGateV1,
    ItStreamPublicSyncReleaseGateRefV1,
    ItStreamPublicSyncSurfaceRefV1,
    ItStreamRetryReviewRefV1,
    ItStreamSourceDestinationHandoffRefV1,
    ItStreamStructuredSyncIdentityRefV1,
    ItStreamSyncBatchRefV1,
    ItStreamSyncItemRefV1,
    ItStreamSyncManifestRefV1,
    ItStreamSyncStatusProjectionRefV1,
)

_FALSE_GATES = {
    "it_stream_runtime_allowed": False,
    "sync_runtime_allowed": False,
    "stream_processor_allowed": False,
    "event_bus_allowed": False,
    "message_queue_allowed": False,
    "scheduler_allowed": False,
    "retry_executor_allowed": False,
    "replay_executor_allowed": False,
    "source_runtime_allowed": False,
    "destination_runtime_allowed": False,
    "connector_runtime_allowed": False,
    "connector_execution_allowed": False,
    "source_ingestion_allowed": False,
    "destination_write_allowed": False,
    "workflow_runtime_allowed": False,
    "job_runtime_allowed": False,
    "worker_runtime_allowed": False,
    "cache_runtime_allowed": False,
    "backpressure_runtime_allowed": False,
    "plat_shell_runtime_allowed": False,
    "public_api_runtime_allowed": False,
    "http_route_allowed": False,
    "graphql_route_allowed": False,
    "web_ui_allowed": False,
    "dashboard_allowed": False,
    "account_runtime_allowed": False,
    "tenant_runtime_allowed": False,
    "billing_runtime_allowed": False,
    "commercial_runtime_allowed": False,
    "auth_runtime_allowed": False,
    "credential_access_allowed": False,
    "route_runtime_allowed": False,
    "orchestration_runtime_allowed": False,
    "production_acceptance_runtime_allowed": False,
    "benchmark_runner_allowed": False,
    "dependency_install_allowed": False,
    "provider_call_allowed": False,
    "model_connection_allowed": False,
    "model_download_allowed": False,
    "gpu_runtime_allowed": False,
    "parsed_output_allowed": False,
    "markdown_output_allowed": False,
}
_SOURCE_DEST_MATRIX_REF = "p6k_src_dest_public_view1_matrix_ref"
_PLAT_MATRIX1_REF = "p6k_plat_public_contract1_matrix_ref"
_PLAT_MATRIX2_REF = "p6k_plat_public_contract2_matrix_ref"
_ROUTE_MATRIX_REF = "p6k_route_capability1_matrix_ref"
_ORCHESTRATION_MATRIX_REF = "p6k_doc_runtime_orchestration1_matrix_ref"
_ACCEPTANCE_MATRIX_REF = "p6k_production_acceptance1_matrix_ref"
_SURFACE_REF = "it_stream_public_sync_surface_ref"
_SYNC_IDENTITY_REF = "it_stream_structured_sync_identity_ref"
_SYNC_BATCH_REF = "it_stream_sync_batch_ref"
_SYNC_ITEM_REF = "it_stream_sync_item_ref"
_HANDOFF_REF = "it_stream_source_destination_handoff_ref"
_SYNC_MANIFEST_REF = "it_stream_sync_manifest_ref"
_STATUS_REF = "it_stream_sync_status_projection_ref"
_ORDERING_REF = "it_stream_ordering_review_ref"
_IDEMPOTENCY_REF = "it_stream_idempotency_review_ref"
_RETRY_REF = "it_stream_retry_review_ref"
_RELEASE_GATE_REF = "it_stream_public_sync_release_gate_ref"
_SOURCE_DEST_IDENTITY_REF = "source_destination_identity_join_public_view_candidate_ref"


def _common() -> dict[str, object]:
    return {
        "schema_version": IT_STREAM_PUBLIC_SYNC_PLAN_SCHEMA_VERSION,
        "surface_kind": "it_stream_public_sync_surface",
        "identity_kind": "sync_surface_identity_ref",
        "projection_kind": "read_only_sync_projection",
        "status_kind": "planned",
        "ordering_kind": "ordering_review_required",
        "retry_kind": "retry_policy_review_required",
        "visibility_kind": "internal_public_contract_only",
        "decision_kind": "review_required",
        "review_status": "planned",
        "source_destination_public_view_matrix_ref": _SOURCE_DEST_MATRIX_REF,
        "plat_public_contract_matrix1_ref": _PLAT_MATRIX1_REF,
        "plat_public_contract_matrix2_ref": _PLAT_MATRIX2_REF,
        "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
        "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
        "production_acceptance_matrix_ref": _ACCEPTANCE_MATRIX_REF,
        **_FALSE_GATES,
    }


def valid_it_stream_public_sync_surface_ref_fixture_v1() -> ItStreamPublicSyncSurfaceRefV1:
    return cast(
        "ItStreamPublicSyncSurfaceRefV1",
        {
            **_common(),
            "surface_ref": _SURFACE_REF,
            "metadata": {"fixture": "it_stream_public_sync_surface_ref_v1"},
        },
    )


def valid_it_stream_structured_sync_identity_ref_fixture_v1() -> (
    ItStreamStructuredSyncIdentityRefV1
):
    return cast(
        "ItStreamStructuredSyncIdentityRefV1",
        {
            **_common(),
            "sync_identity_ref": _SYNC_IDENTITY_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "structured_sync_identity_view",
            "identity_kind": "sync_surface_identity_ref",
            "decision_kind": "requires_sync_review",
            "metadata": {"fixture": "it_stream_structured_sync_identity_ref_v1"},
        },
    )


def valid_it_stream_sync_batch_ref_fixture_v1() -> ItStreamSyncBatchRefV1:
    return cast(
        "ItStreamSyncBatchRefV1",
        {
            **_common(),
            "sync_batch_ref": _SYNC_BATCH_REF,
            "sync_identity_ref": _SYNC_IDENTITY_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "sync_batch_view",
            "identity_kind": "sync_batch_identity_ref",
            "decision_kind": "requires_sync_review",
            "metadata": {"fixture": "it_stream_sync_batch_ref_v1"},
        },
    )


def valid_it_stream_sync_item_ref_fixture_v1() -> ItStreamSyncItemRefV1:
    return cast(
        "ItStreamSyncItemRefV1",
        {
            **_common(),
            "sync_item_ref": _SYNC_ITEM_REF,
            "sync_batch_ref": _SYNC_BATCH_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "sync_item_view",
            "identity_kind": "sync_item_identity_ref",
            "decision_kind": "requires_sync_review",
            "metadata": {"fixture": "it_stream_sync_item_ref_v1"},
        },
    )


def valid_it_stream_source_destination_handoff_ref_fixture_v1() -> (
    ItStreamSourceDestinationHandoffRefV1
):
    return cast(
        "ItStreamSourceDestinationHandoffRefV1",
        {
            **_common(),
            "handoff_ref": _HANDOFF_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_destination_handoff_view",
            "identity_kind": "source_destination_join_identity_ref",
            "projection_kind": "handoff_reference_projection",
            "decision_kind": "requires_source_destination_handoff_review",
            "source_destination_identity_refs": [_SOURCE_DEST_IDENTITY_REF],
            "metadata": {"fixture": "it_stream_source_destination_handoff_ref_v1"},
        },
    )


def valid_it_stream_sync_manifest_ref_fixture_v1() -> ItStreamSyncManifestRefV1:
    return cast(
        "ItStreamSyncManifestRefV1",
        {
            **_common(),
            "sync_manifest_ref": _SYNC_MANIFEST_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "sync_manifest_view",
            "projection_kind": "manifest_projection",
            "decision_kind": "requires_public_view_review",
            "sync_batch_refs": [_SYNC_BATCH_REF],
            "sync_item_refs": [_SYNC_ITEM_REF],
            "metadata": {"fixture": "it_stream_sync_manifest_ref_v1"},
        },
    )


def valid_it_stream_sync_status_projection_ref_fixture_v1() -> ItStreamSyncStatusProjectionRefV1:
    return cast(
        "ItStreamSyncStatusProjectionRefV1",
        {
            **_common(),
            "sync_status_projection_ref": _STATUS_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "sync_status_projection_view",
            "projection_kind": "read_only_status_projection",
            "status_kind": "not_runtime_available",
            "decision_kind": "requires_public_view_review",
            "sync_batch_refs": [_SYNC_BATCH_REF],
            "metadata": {"fixture": "it_stream_sync_status_projection_ref_v1"},
        },
    )


def valid_it_stream_ordering_review_ref_fixture_v1() -> ItStreamOrderingReviewRefV1:
    return cast(
        "ItStreamOrderingReviewRefV1",
        {
            **_common(),
            "ordering_review_ref": _ORDERING_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "ordering_review_view",
            "projection_kind": "no_runtime_projection",
            "decision_kind": "requires_ordering_review",
            "metadata": {"fixture": "it_stream_ordering_review_ref_v1"},
        },
    )


def valid_it_stream_idempotency_review_ref_fixture_v1() -> ItStreamIdempotencyReviewRefV1:
    return cast(
        "ItStreamIdempotencyReviewRefV1",
        {
            **_common(),
            "idempotency_review_ref": _IDEMPOTENCY_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "idempotency_review_view",
            "ordering_kind": "idempotency_review_required",
            "projection_kind": "no_runtime_projection",
            "decision_kind": "requires_idempotency_review",
            "metadata": {"fixture": "it_stream_idempotency_review_ref_v1"},
        },
    )


def valid_it_stream_retry_review_ref_fixture_v1() -> ItStreamRetryReviewRefV1:
    return cast(
        "ItStreamRetryReviewRefV1",
        {
            **_common(),
            "retry_review_ref": _RETRY_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "retry_replay_review_view",
            "retry_kind": "replay_policy_review_required",
            "projection_kind": "no_runtime_projection",
            "decision_kind": "requires_retry_review",
            "metadata": {"fixture": "it_stream_retry_review_ref_v1"},
        },
    )


def valid_it_stream_public_sync_release_gate_ref_fixture_v1() -> ItStreamPublicSyncReleaseGateRefV1:
    return cast(
        "ItStreamPublicSyncReleaseGateRefV1",
        {
            **_common(),
            "release_gate_ref": _RELEASE_GATE_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "release_gate_view",
            "projection_kind": "no_runtime_projection",
            "release_gate_kind": "sync_surface_review_required",
            "decision_kind": "requires_release_review",
            "metadata": {"fixture": "it_stream_public_sync_release_gate_ref_v1"},
        },
    )


def valid_it_stream_public_sync_gate_fixture_v1() -> ItStreamPublicSyncGateV1:
    return cast(
        "ItStreamPublicSyncGateV1",
        {
            "schema_version": IT_STREAM_PUBLIC_SYNC_PLAN_SCHEMA_VERSION,
            "it_stream_public_sync_gate_ref": "it_stream_public_sync_gate_ref",
            "decision_kind": "review_required",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "surface_refs": [_SURFACE_REF],
            "sync_identity_refs": [_SYNC_IDENTITY_REF],
            "sync_batch_refs": [_SYNC_BATCH_REF],
            "sync_item_refs": [_SYNC_ITEM_REF],
            "handoff_refs": [_HANDOFF_REF],
            "sync_manifest_refs": [_SYNC_MANIFEST_REF],
            "sync_status_projection_refs": [_STATUS_REF],
            "ordering_review_refs": [_ORDERING_REF],
            "idempotency_review_refs": [_IDEMPOTENCY_REF],
            "retry_review_refs": [_RETRY_REF],
            "release_gate_refs": [_RELEASE_GATE_REF],
            "prerequisite_refs": [
                _SOURCE_DEST_MATRIX_REF,
                _PLAT_MATRIX1_REF,
                _PLAT_MATRIX2_REF,
                _ROUTE_MATRIX_REF,
                _ORCHESTRATION_MATRIX_REF,
                _ACCEPTANCE_MATRIX_REF,
            ],
            "metadata": {"fixture": "it_stream_public_sync_gate_v1"},
        },
    )


def valid_it_stream_public_sync_boundary_set_fixture_v1() -> ItStreamPublicSyncBoundarySetV1:
    return {
        "schema_version": IT_STREAM_PUBLIC_SYNC_PLAN_SCHEMA_VERSION,
        "surface_refs": [valid_it_stream_public_sync_surface_ref_fixture_v1()],
        "sync_identities": [valid_it_stream_structured_sync_identity_ref_fixture_v1()],
        "sync_batches": [valid_it_stream_sync_batch_ref_fixture_v1()],
        "sync_items": [valid_it_stream_sync_item_ref_fixture_v1()],
        "handoffs": [valid_it_stream_source_destination_handoff_ref_fixture_v1()],
        "sync_manifests": [valid_it_stream_sync_manifest_ref_fixture_v1()],
        "status_projections": [valid_it_stream_sync_status_projection_ref_fixture_v1()],
        "ordering_reviews": [valid_it_stream_ordering_review_ref_fixture_v1()],
        "idempotency_reviews": [valid_it_stream_idempotency_review_ref_fixture_v1()],
        "retry_reviews": [valid_it_stream_retry_review_ref_fixture_v1()],
        "release_gates": [valid_it_stream_public_sync_release_gate_ref_fixture_v1()],
        "gates": [valid_it_stream_public_sync_gate_fixture_v1()],
    }
