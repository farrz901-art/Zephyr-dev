from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.job_worker_public_status_plan_contracts import (
    JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION,
    BackpressurePublicStatusRefV1,
    CachePublicStatusRefV1,
    JobPublicStatusRefV1,
    JobWorkerPublicStatusBoundarySetV1,
    JobWorkerPublicStatusGateV1,
    JobWorkerPublicStatusReleaseGateRefV1,
    JobWorkerPublicStatusSurfaceRefV1,
    JobWorkerStatusManifestRefV1,
    JobWorkerStatusProjectionRefV1,
    PipelinePublicStatusRefV1,
    RetryDlqPublicStatusReviewRefV1,
    WorkerPublicStatusRefV1,
)

_FALSE_GATES = {
    "pipeline_runtime_allowed": False,
    "job_runtime_allowed": False,
    "worker_runtime_allowed": False,
    "worker_pool_runtime_allowed": False,
    "queue_runtime_allowed": False,
    "scheduler_runtime_allowed": False,
    "cache_runtime_allowed": False,
    "backpressure_runtime_allowed": False,
    "retry_executor_allowed": False,
    "replay_executor_allowed": False,
    "dlq_runtime_allowed": False,
    "visibility_timeout_runtime_allowed": False,
    "it_stream_runtime_allowed": False,
    "sync_runtime_allowed": False,
    "stream_processor_allowed": False,
    "event_bus_allowed": False,
    "message_queue_allowed": False,
    "source_runtime_allowed": False,
    "destination_runtime_allowed": False,
    "connector_runtime_allowed": False,
    "connector_execution_allowed": False,
    "source_ingestion_allowed": False,
    "destination_write_allowed": False,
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
_IT_STREAM_SYNC_MATRIX_REF = "p6k_it_stream_public_sync1_matrix_ref"
_IT_STREAM_SYNC_QA_REF = "p6k_it_stream_public_sync_qa1_ref"
_SOURCE_DEST_MATRIX_REF = "p6k_src_dest_public_view1_matrix_ref"
_SOURCE_DEST_QA_REF = "p6k_src_dest_public_view_qa1_ref"
_PLAT_MATRIX1_REF = "p6k_plat_public_contract1_matrix_ref"
_PLAT_MATRIX2_REF = "p6k_plat_public_contract2_matrix_ref"
_ROUTE_MATRIX_REF = "p6k_route_capability1_matrix_ref"
_ORCHESTRATION_MATRIX_REF = "p6k_doc_runtime_orchestration1_matrix_ref"
_ACCEPTANCE_MATRIX_REF = "p6k_production_acceptance1_matrix_ref"
_SURFACE_REF = "job_worker_public_status_surface_ref"
_PIPELINE_REF = "pipeline_public_status_ref"
_JOB_REF = "job_public_status_ref"
_WORKER_REF = "worker_public_status_ref"
_CACHE_REF = "cache_public_status_ref"
_BACKPRESSURE_REF = "backpressure_public_status_ref"
_RETRY_DLQ_REF = "retry_dlq_public_status_review_ref"
_MANIFEST_REF = "job_worker_status_manifest_ref"
_PROJECTION_REF = "job_worker_status_projection_ref"
_RELEASE_GATE_REF = "job_worker_public_status_release_gate_ref"


def _common() -> dict[str, object]:
    return {
        "schema_version": JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION,
        "surface_kind": "pipeline_public_status_surface",
        "entity_kind": "pipeline_status_ref",
        "projection_kind": "read_only_status_projection",
        "state_kind": "planned",
        "visibility_kind": "internal_public_contract_only",
        "decision_kind": "review_required",
        "review_status": "planned",
        "it_stream_public_sync_matrix_ref": _IT_STREAM_SYNC_MATRIX_REF,
        "it_stream_public_sync_qa_ref": _IT_STREAM_SYNC_QA_REF,
        "source_destination_public_view_matrix_ref": _SOURCE_DEST_MATRIX_REF,
        "source_destination_public_view_qa_ref": _SOURCE_DEST_QA_REF,
        "plat_public_contract_matrix1_ref": _PLAT_MATRIX1_REF,
        "plat_public_contract_matrix2_ref": _PLAT_MATRIX2_REF,
        "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
        "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
        "production_acceptance_matrix_ref": _ACCEPTANCE_MATRIX_REF,
        **_FALSE_GATES,
    }


def valid_job_worker_public_status_surface_ref_fixture_v1() -> JobWorkerPublicStatusSurfaceRefV1:
    return cast(
        "JobWorkerPublicStatusSurfaceRefV1",
        {
            **_common(),
            "surface_ref": _SURFACE_REF,
            "metadata": {"fixture": "job_worker_public_status_surface_ref_v1"},
        },
    )


def valid_pipeline_public_status_ref_fixture_v1() -> PipelinePublicStatusRefV1:
    return cast(
        "PipelinePublicStatusRefV1",
        {
            **_common(),
            "pipeline_status_ref": _PIPELINE_REF,
            "surface_ref": _SURFACE_REF,
            "decision_kind": "requires_status_review",
            "metadata": {"fixture": "pipeline_public_status_ref_v1"},
        },
    )


def valid_job_public_status_ref_fixture_v1() -> JobPublicStatusRefV1:
    return cast(
        "JobPublicStatusRefV1",
        {
            **_common(),
            "job_status_ref": _JOB_REF,
            "pipeline_status_ref": _PIPELINE_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "job_public_status_surface",
            "entity_kind": "job_status_ref",
            "state_kind": "not_runtime_available",
            "decision_kind": "requires_job_boundary_review",
            "metadata": {"fixture": "job_public_status_ref_v1"},
        },
    )


def valid_worker_public_status_ref_fixture_v1() -> WorkerPublicStatusRefV1:
    return cast(
        "WorkerPublicStatusRefV1",
        {
            **_common(),
            "worker_status_ref": _WORKER_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "worker_public_status_surface",
            "entity_kind": "worker_status_ref",
            "state_kind": "not_worker_available",
            "decision_kind": "requires_worker_boundary_review",
            "metadata": {"fixture": "worker_public_status_ref_v1"},
        },
    )


def valid_cache_public_status_ref_fixture_v1() -> CachePublicStatusRefV1:
    return cast(
        "CachePublicStatusRefV1",
        {
            **_common(),
            "cache_status_ref": _CACHE_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "cache_public_status_surface",
            "entity_kind": "cache_status_ref",
            "state_kind": "not_runtime_available",
            "decision_kind": "requires_cache_boundary_review",
            "metadata": {"fixture": "cache_public_status_ref_v1"},
        },
    )


def valid_backpressure_public_status_ref_fixture_v1() -> BackpressurePublicStatusRefV1:
    return cast(
        "BackpressurePublicStatusRefV1",
        {
            **_common(),
            "backpressure_status_ref": _BACKPRESSURE_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "backpressure_public_status_surface",
            "entity_kind": "backpressure_status_ref",
            "state_kind": "not_queue_available",
            "decision_kind": "requires_backpressure_boundary_review",
            "metadata": {"fixture": "backpressure_public_status_ref_v1"},
        },
    )


def valid_retry_dlq_public_status_review_ref_fixture_v1() -> RetryDlqPublicStatusReviewRefV1:
    return cast(
        "RetryDlqPublicStatusReviewRefV1",
        {
            **_common(),
            "retry_dlq_review_ref": _RETRY_DLQ_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "retry_dlq_visibility_review_surface",
            "entity_kind": "retry_status_ref",
            "projection_kind": "no_runtime_projection",
            "decision_kind": "requires_retry_dlq_review",
            "metadata": {"fixture": "retry_dlq_public_status_review_ref_v1"},
        },
    )


def valid_job_worker_status_manifest_ref_fixture_v1() -> JobWorkerStatusManifestRefV1:
    return cast(
        "JobWorkerStatusManifestRefV1",
        {
            **_common(),
            "status_manifest_ref": _MANIFEST_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "status_manifest_view",
            "projection_kind": "manifest_projection",
            "decision_kind": "requires_public_view_review",
            "pipeline_status_refs": [_PIPELINE_REF],
            "job_status_refs": [_JOB_REF],
            "worker_status_refs": [_WORKER_REF],
            "metadata": {"fixture": "job_worker_status_manifest_ref_v1"},
        },
    )


def valid_job_worker_status_projection_ref_fixture_v1() -> JobWorkerStatusProjectionRefV1:
    return cast(
        "JobWorkerStatusProjectionRefV1",
        {
            **_common(),
            "status_projection_ref": _PROJECTION_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "status_projection_view",
            "projection_kind": "read_only_status_projection",
            "decision_kind": "requires_status_review",
            "status_manifest_refs": [_MANIFEST_REF],
            "metadata": {"fixture": "job_worker_status_projection_ref_v1"},
        },
    )


def valid_job_worker_public_status_release_gate_ref_fixture_v1() -> (
    JobWorkerPublicStatusReleaseGateRefV1
):
    return cast(
        "JobWorkerPublicStatusReleaseGateRefV1",
        {
            **_common(),
            "release_gate_ref": _RELEASE_GATE_REF,
            "surface_ref": _SURFACE_REF,
            "surface_kind": "release_gate_view",
            "projection_kind": "no_runtime_projection",
            "release_gate_kind": "status_surface_review_required",
            "decision_kind": "requires_release_review",
            "metadata": {"fixture": "job_worker_public_status_release_gate_ref_v1"},
        },
    )


def valid_job_worker_public_status_gate_fixture_v1() -> JobWorkerPublicStatusGateV1:
    return cast(
        "JobWorkerPublicStatusGateV1",
        {
            "schema_version": JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION,
            "job_worker_public_status_gate_ref": "job_worker_public_status_gate_ref",
            "decision_kind": "review_required",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "surface_refs": [_SURFACE_REF],
            "pipeline_status_refs": [_PIPELINE_REF],
            "job_status_refs": [_JOB_REF],
            "worker_status_refs": [_WORKER_REF],
            "cache_status_refs": [_CACHE_REF],
            "backpressure_status_refs": [_BACKPRESSURE_REF],
            "retry_dlq_review_refs": [_RETRY_DLQ_REF],
            "status_manifest_refs": [_MANIFEST_REF],
            "status_projection_refs": [_PROJECTION_REF],
            "release_gate_refs": [_RELEASE_GATE_REF],
            "prerequisite_refs": [
                _IT_STREAM_SYNC_MATRIX_REF,
                _IT_STREAM_SYNC_QA_REF,
                _SOURCE_DEST_MATRIX_REF,
                _SOURCE_DEST_QA_REF,
                _PLAT_MATRIX1_REF,
                _PLAT_MATRIX2_REF,
                _ROUTE_MATRIX_REF,
                _ORCHESTRATION_MATRIX_REF,
                _ACCEPTANCE_MATRIX_REF,
            ],
            "metadata": {"fixture": "job_worker_public_status_gate_v1"},
        },
    )


def valid_job_worker_public_status_boundary_set_fixture_v1() -> JobWorkerPublicStatusBoundarySetV1:
    return {
        "schema_version": JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION,
        "surface_refs": [valid_job_worker_public_status_surface_ref_fixture_v1()],
        "pipeline_statuses": [valid_pipeline_public_status_ref_fixture_v1()],
        "job_statuses": [valid_job_public_status_ref_fixture_v1()],
        "worker_statuses": [valid_worker_public_status_ref_fixture_v1()],
        "cache_statuses": [valid_cache_public_status_ref_fixture_v1()],
        "backpressure_statuses": [valid_backpressure_public_status_ref_fixture_v1()],
        "retry_dlq_reviews": [valid_retry_dlq_public_status_review_ref_fixture_v1()],
        "status_manifests": [valid_job_worker_status_manifest_ref_fixture_v1()],
        "status_projections": [valid_job_worker_status_projection_ref_fixture_v1()],
        "release_gates": [valid_job_worker_public_status_release_gate_ref_fixture_v1()],
        "gates": [valid_job_worker_public_status_gate_fixture_v1()],
    }
