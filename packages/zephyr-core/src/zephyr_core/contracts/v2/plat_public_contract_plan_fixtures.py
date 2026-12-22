from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.plat_public_contract_plan_contracts import (
    PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION,
    PlatPublicContractArtifactViewRefV1,
    PlatPublicContractBoundarySetV1,
    PlatPublicContractGateV1,
    PlatPublicContractIdentityViewRefV1,
    PlatPublicContractJobViewRefV1,
    PlatPublicContractReleaseGateRefV1,
    PlatPublicContractStatusViewRefV1,
    PlatPublicContractSurfaceRefV1,
    PlatPublicContractSyncPlanRefV1,
)

_FALSE_GATES = {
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
    "source_runtime_allowed": False,
    "destination_runtime_allowed": False,
    "workflow_runtime_allowed": False,
    "job_runtime_allowed": False,
    "worker_runtime_allowed": False,
    "cache_runtime_allowed": False,
    "backpressure_runtime_allowed": False,
    "it_stream_runtime_allowed": False,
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
_ROUTE_MATRIX_REF = "p6k_route_capability1_matrix_ref"
_ORCHESTRATION_MATRIX_REF = "p6k_doc_runtime_orchestration1_matrix_ref"
_ACCEPTANCE_MATRIX_REF = "p6k_production_acceptance1_matrix_ref"
_SURFACE_REF = "plat_public_contract_surface_ref"


def _common() -> dict[str, object]:
    return {
        "schema_version": PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION,
        "surface_kind": "public_contract",
        "view_kind": "read_only_public_view",
        "entity_kind": "public_job",
        "status_kind": "planned",
        "decision_kind": "review_required",
        "review_status": "planned",
        "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
        "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
        "production_acceptance_matrix_ref": _ACCEPTANCE_MATRIX_REF,
        **_FALSE_GATES,
    }


def valid_plat_public_contract_surface_ref_fixture_v1() -> PlatPublicContractSurfaceRefV1:
    return cast(
        "PlatPublicContractSurfaceRefV1",
        {
            **_common(),
            "surface_ref": _SURFACE_REF,
            "metadata": {"fixture": "plat_public_contract_surface_ref_v1"},
        },
    )


def valid_plat_public_contract_job_view_ref_fixture_v1() -> PlatPublicContractJobViewRefV1:
    return cast(
        "PlatPublicContractJobViewRefV1",
        {
            **_common(),
            "job_view_ref": "plat_public_job_view_ref",
            "surface_ref": _SURFACE_REF,
            "surface_kind": "public_job_view",
            "view_kind": "status_summary_view",
            "entity_kind": "public_job",
            "decision_kind": "requires_public_view_review",
            "metadata": {"fixture": "plat_public_contract_job_view_ref_v1"},
        },
    )


def valid_plat_public_contract_artifact_view_ref_fixture_v1() -> (
    PlatPublicContractArtifactViewRefV1
):
    return cast(
        "PlatPublicContractArtifactViewRefV1",
        {
            **_common(),
            "artifact_view_ref": "plat_public_artifact_view_ref",
            "surface_ref": _SURFACE_REF,
            "surface_kind": "public_artifact_view",
            "view_kind": "artifact_manifest_view",
            "entity_kind": "public_artifact",
            "decision_kind": "requires_public_view_review",
            "metadata": {"fixture": "plat_public_contract_artifact_view_ref_v1"},
        },
    )


def valid_plat_public_contract_identity_view_ref_fixture_v1() -> (
    PlatPublicContractIdentityViewRefV1
):
    return cast(
        "PlatPublicContractIdentityViewRefV1",
        {
            **_common(),
            "identity_view_ref": "plat_public_source_destination_identity_view_ref",
            "surface_ref": _SURFACE_REF,
            "surface_kind": "source_destination_identity_view",
            "view_kind": "identity_mapping_view",
            "entity_kind": "public_source_identity",
            "decision_kind": "requires_identity_review",
            "metadata": {"fixture": "plat_public_contract_identity_view_ref_v1"},
        },
    )


def valid_plat_public_contract_status_view_ref_fixture_v1() -> PlatPublicContractStatusViewRefV1:
    return cast(
        "PlatPublicContractStatusViewRefV1",
        {
            **_common(),
            "status_view_ref": "plat_public_pipeline_status_view_ref",
            "surface_ref": _SURFACE_REF,
            "surface_kind": "pipeline_status_view",
            "view_kind": "status_summary_view",
            "entity_kind": "public_pipeline_status",
            "status_kind": "not_runtime_available",
            "decision_kind": "requires_public_view_review",
            "metadata": {"fixture": "plat_public_contract_status_view_ref_v1"},
        },
    )


def valid_plat_public_contract_sync_plan_ref_fixture_v1() -> PlatPublicContractSyncPlanRefV1:
    return cast(
        "PlatPublicContractSyncPlanRefV1",
        {
            **_common(),
            "sync_plan_ref": "plat_public_it_stream_structured_sync_plan_ref",
            "surface_ref": _SURFACE_REF,
            "surface_kind": "it_stream_structured_sync",
            "view_kind": "structured_sync_view",
            "entity_kind": "public_it_stream_sync",
            "sync_kind": "structured_sync_planning",
            "decision_kind": "requires_sync_review",
            "metadata": {"fixture": "plat_public_contract_sync_plan_ref_v1"},
        },
    )


def valid_plat_public_contract_release_gate_ref_fixture_v1() -> PlatPublicContractReleaseGateRefV1:
    return cast(
        "PlatPublicContractReleaseGateRefV1",
        {
            **_common(),
            "release_gate_ref": "plat_public_qa_ci_release_gate_ref",
            "surface_ref": _SURFACE_REF,
            "surface_kind": "qa_ci_release_gate",
            "view_kind": "release_gate_view",
            "entity_kind": "public_release_gate",
            "release_gate_kind": "qa_review_required",
            "decision_kind": "requires_release_review",
            "metadata": {"fixture": "plat_public_contract_release_gate_ref_v1"},
        },
    )


def valid_plat_public_contract_gate_fixture_v1() -> PlatPublicContractGateV1:
    return cast(
        "PlatPublicContractGateV1",
        {
            "schema_version": PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION,
            "plat_public_contract_gate_ref": "plat_public_contract_review_gate_ref",
            "decision_kind": "review_required",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "surface_refs": [_SURFACE_REF],
            "job_view_refs": ["plat_public_job_view_ref"],
            "artifact_view_refs": ["plat_public_artifact_view_ref"],
            "identity_view_refs": ["plat_public_source_destination_identity_view_ref"],
            "status_view_refs": ["plat_public_pipeline_status_view_ref"],
            "sync_plan_refs": ["plat_public_it_stream_structured_sync_plan_ref"],
            "release_gate_refs": ["plat_public_qa_ci_release_gate_ref"],
            "prerequisite_refs": [
                _ROUTE_MATRIX_REF,
                _ORCHESTRATION_MATRIX_REF,
                _ACCEPTANCE_MATRIX_REF,
            ],
            "metadata": {"fixture": "plat_public_contract_gate_v1"},
        },
    )


def valid_plat_public_contract_boundary_set_fixture_v1() -> PlatPublicContractBoundarySetV1:
    status = valid_plat_public_contract_status_view_ref_fixture_v1()
    return {
        "schema_version": PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION,
        "surface_refs": [valid_plat_public_contract_surface_ref_fixture_v1()],
        "job_views": [valid_plat_public_contract_job_view_ref_fixture_v1()],
        "artifact_views": [valid_plat_public_contract_artifact_view_ref_fixture_v1()],
        "identity_views": [valid_plat_public_contract_identity_view_ref_fixture_v1()],
        "status_views": [
            status,
            {
                **status,
                "status_view_ref": "plat_public_worker_status_view_ref",
                "surface_kind": "worker_status_view",
                "entity_kind": "public_worker_status",
            },
            {
                **status,
                "status_view_ref": "plat_public_cache_status_view_ref",
                "surface_kind": "cache_status_view",
                "entity_kind": "public_cache_status",
            },
            {
                **status,
                "status_view_ref": "plat_public_backpressure_status_view_ref",
                "surface_kind": "backpressure_status_view",
                "entity_kind": "public_backpressure_status",
            },
        ],
        "sync_plans": [valid_plat_public_contract_sync_plan_ref_fixture_v1()],
        "release_gates": [valid_plat_public_contract_release_gate_ref_fixture_v1()],
        "gates": [valid_plat_public_contract_gate_fixture_v1()],
        "metadata": {"fixture": "plat_public_contract_boundary_set_v1"},
    }
