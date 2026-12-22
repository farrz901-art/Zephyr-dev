from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.source_destination_public_view_plan_contracts import (
    SOURCE_DESTINATION_PUBLIC_VIEW_PLAN_SCHEMA_VERSION,
    DestinationIdentityPublicViewRefV1,
    SourceDestinationArtifactLinkRefV1,
    SourceDestinationIdentityJoinRefV1,
    SourceDestinationProjectionRefV1,
    SourceDestinationPublicViewBoundarySetV1,
    SourceDestinationPublicViewGateV1,
    SourceDestinationPublicViewSurfaceRefV1,
    SourceDestinationReleaseGateRefV1,
    SourceDestinationStatusViewRefV1,
    SourceIdentityPublicViewRefV1,
)

_FALSE_GATES = {
    "source_runtime_allowed": False,
    "destination_runtime_allowed": False,
    "connector_runtime_allowed": False,
    "connector_execution_allowed": False,
    "source_ingestion_allowed": False,
    "destination_write_allowed": False,
    "sync_runtime_allowed": False,
    "workflow_runtime_allowed": False,
    "job_runtime_allowed": False,
    "worker_runtime_allowed": False,
    "cache_runtime_allowed": False,
    "backpressure_runtime_allowed": False,
    "it_stream_runtime_allowed": False,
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
_PLAT_MATRIX1_REF = "p6k_plat_public_contract1_matrix_ref"
_PLAT_MATRIX2_REF = "p6k_plat_public_contract2_matrix_ref"
_ROUTE_MATRIX_REF = "p6k_route_capability1_matrix_ref"
_ORCHESTRATION_MATRIX_REF = "p6k_doc_runtime_orchestration1_matrix_ref"
_ACCEPTANCE_MATRIX_REF = "p6k_production_acceptance1_matrix_ref"
_SURFACE_REF = "source_destination_public_view_surface_ref"
_SOURCE_IDENTITY_REF = "source_identity_public_view_ref"
_DESTINATION_IDENTITY_REF = "destination_identity_public_view_ref"
_JOIN_REF = "source_destination_identity_join_ref"
_PROJECTION_REF = "source_destination_identity_projection_ref"
_STATUS_REF = "source_destination_status_view_ref"
_ARTIFACT_LINK_REF = "source_destination_artifact_link_ref"
_RELEASE_GATE_REF = "source_destination_visibility_release_gate_ref"


def _common() -> dict[str, object]:
    return {
        "schema_version": SOURCE_DESTINATION_PUBLIC_VIEW_PLAN_SCHEMA_VERSION,
        "surface_kind": "source_identity_public_view",
        "identity_kind": "source_system_identity_ref",
        "projection_kind": "read_only_identity_projection",
        "status_kind": "planned",
        "visibility_kind": "internal_public_contract_only",
        "decision_kind": "review_required",
        "review_status": "planned",
        "plat_public_contract_matrix1_ref": _PLAT_MATRIX1_REF,
        "plat_public_contract_matrix2_ref": _PLAT_MATRIX2_REF,
        "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
        "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
        "production_acceptance_matrix_ref": _ACCEPTANCE_MATRIX_REF,
        **_FALSE_GATES,
    }


def valid_source_destination_public_view_surface_ref_fixture_v1() -> (
    SourceDestinationPublicViewSurfaceRefV1
):
    return cast(
        "SourceDestinationPublicViewSurfaceRefV1",
        {
            **_common(),
            "surface_ref": _SURFACE_REF,
            "metadata": {"fixture": "source_destination_public_view_surface_ref_v1"},
        },
    )


def valid_source_identity_public_view_ref_fixture_v1() -> SourceIdentityPublicViewRefV1:
    return cast(
        "SourceIdentityPublicViewRefV1",
        {
            **_common(),
            "source_identity_ref": _SOURCE_IDENTITY_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_identity_public_view",
            "identity_kind": "source_system_identity_ref",
            "decision_kind": "requires_identity_review",
            "metadata": {"fixture": "source_identity_public_view_ref_v1"},
        },
    )


def valid_destination_identity_public_view_ref_fixture_v1() -> DestinationIdentityPublicViewRefV1:
    return cast(
        "DestinationIdentityPublicViewRefV1",
        {
            **_common(),
            "destination_identity_ref": _DESTINATION_IDENTITY_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "destination_identity_public_view",
            "identity_kind": "destination_system_identity_ref",
            "decision_kind": "requires_destination_boundary_review",
            "metadata": {"fixture": "destination_identity_public_view_ref_v1"},
        },
    )


def valid_source_destination_identity_join_ref_fixture_v1() -> SourceDestinationIdentityJoinRefV1:
    return cast(
        "SourceDestinationIdentityJoinRefV1",
        {
            **_common(),
            "identity_join_ref": _JOIN_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_destination_identity_join_view",
            "identity_kind": "source_destination_join_identity_ref",
            "projection_kind": "read_only_identity_projection",
            "decision_kind": "requires_identity_review",
            "source_identity_refs": [_SOURCE_IDENTITY_REF],
            "destination_identity_refs": [_DESTINATION_IDENTITY_REF],
            "metadata": {"fixture": "source_destination_identity_join_ref_v1"},
        },
    )


def valid_source_destination_projection_ref_fixture_v1() -> SourceDestinationProjectionRefV1:
    return cast(
        "SourceDestinationProjectionRefV1",
        {
            **_common(),
            "projection_ref": _PROJECTION_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_projection_view",
            "projection_kind": "manifest_projection",
            "decision_kind": "requires_public_view_review",
            "source_identity_refs": [_SOURCE_IDENTITY_REF],
            "destination_identity_refs": [_DESTINATION_IDENTITY_REF],
            "metadata": {"fixture": "source_destination_projection_ref_v1"},
        },
    )


def valid_source_destination_status_view_ref_fixture_v1() -> SourceDestinationStatusViewRefV1:
    return cast(
        "SourceDestinationStatusViewRefV1",
        {
            **_common(),
            "status_view_ref": _STATUS_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_destination_status_view",
            "projection_kind": "read_only_status_projection",
            "status_kind": "not_connector_available",
            "decision_kind": "requires_public_view_review",
            "metadata": {"fixture": "source_destination_status_view_ref_v1"},
        },
    )


def valid_source_destination_artifact_link_ref_fixture_v1() -> SourceDestinationArtifactLinkRefV1:
    return cast(
        "SourceDestinationArtifactLinkRefV1",
        {
            **_common(),
            "artifact_link_ref": _ARTIFACT_LINK_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_destination_artifact_link_view",
            "projection_kind": "artifact_link_projection",
            "visibility_kind": "artifact_manifest_visible_future",
            "decision_kind": "requires_artifact_link_review",
            "source_identity_refs": [_SOURCE_IDENTITY_REF],
            "destination_identity_refs": [_DESTINATION_IDENTITY_REF],
            "metadata": {"fixture": "source_destination_artifact_link_ref_v1"},
        },
    )


def valid_source_destination_release_gate_ref_fixture_v1() -> SourceDestinationReleaseGateRefV1:
    return cast(
        "SourceDestinationReleaseGateRefV1",
        {
            **_common(),
            "release_gate_ref": _RELEASE_GATE_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_destination_release_gate",
            "projection_kind": "no_runtime_projection",
            "release_gate_kind": "visibility_review_required",
            "decision_kind": "requires_release_review",
            "metadata": {"fixture": "source_destination_release_gate_ref_v1"},
        },
    )


def valid_source_destination_public_view_gate_fixture_v1() -> SourceDestinationPublicViewGateV1:
    return cast(
        "SourceDestinationPublicViewGateV1",
        {
            "schema_version": SOURCE_DESTINATION_PUBLIC_VIEW_PLAN_SCHEMA_VERSION,
            "source_destination_public_view_gate_ref": "source_destination_public_view_gate_ref",
            "decision_kind": "review_required",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "surface_refs": [_SURFACE_REF],
            "source_identity_refs": [_SOURCE_IDENTITY_REF],
            "destination_identity_refs": [_DESTINATION_IDENTITY_REF],
            "identity_join_refs": [_JOIN_REF],
            "projection_refs": [_PROJECTION_REF],
            "status_view_refs": [_STATUS_REF, "destination_status_public_view_ref"],
            "artifact_link_refs": [_ARTIFACT_LINK_REF],
            "release_gate_refs": [_RELEASE_GATE_REF],
            "prerequisite_refs": [
                _PLAT_MATRIX1_REF,
                _PLAT_MATRIX2_REF,
                _ROUTE_MATRIX_REF,
                _ORCHESTRATION_MATRIX_REF,
                _ACCEPTANCE_MATRIX_REF,
            ],
            "metadata": {"fixture": "source_destination_public_view_gate_v1"},
        },
    )


def valid_source_destination_public_view_boundary_set_fixture_v1() -> (
    SourceDestinationPublicViewBoundarySetV1
):
    status = valid_source_destination_status_view_ref_fixture_v1()
    return {
        "schema_version": SOURCE_DESTINATION_PUBLIC_VIEW_PLAN_SCHEMA_VERSION,
        "surface_refs": [valid_source_destination_public_view_surface_ref_fixture_v1()],
        "source_identity_views": [valid_source_identity_public_view_ref_fixture_v1()],
        "destination_identity_views": [valid_destination_identity_public_view_ref_fixture_v1()],
        "identity_joins": [valid_source_destination_identity_join_ref_fixture_v1()],
        "projections": [valid_source_destination_projection_ref_fixture_v1()],
        "status_views": [
            status,
            {
                **status,
                "status_view_ref": "destination_status_public_view_ref",
                "surface_kind": "source_destination_status_view",
                "status_kind": "not_runtime_available",
            },
        ],
        "artifact_links": [valid_source_destination_artifact_link_ref_fixture_v1()],
        "release_gates": [valid_source_destination_release_gate_ref_fixture_v1()],
        "gates": [valid_source_destination_public_view_gate_fixture_v1()],
    }
