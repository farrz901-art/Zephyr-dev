from __future__ import annotations

from zephyr_core.contracts.v2.platform_job_run_artifact_contracts import (
    PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
    PlatPublicArtifactRefV1,
    PlatPublicArtifactViewV1,
    PlatPublicJobRunListViewV1,
    PlatPublicJobViewV1,
    PlatPublicRunSummaryV1,
    PlatPublicRunViewV1,
)


def valid_plat_public_artifact_ref_fixture_v1() -> PlatPublicArtifactRefV1:
    return {
        "ref_kind": "public_chunk",
        "ref_id": "artifact_ref_public_chunk_demo_001",
        "display_name": "Public chunk output",
        "status": "available",
        "visibility": "public",
        "metadata": {"fixture": "plat_public_artifact_ref_v1"},
    }


def valid_plat_public_run_summary_fixture_v1() -> PlatPublicRunSummaryV1:
    return {
        "total_artifacts": 1,
        "total_records": 12,
        "total_elements": 4,
        "total_chunks": 6,
        "warning_count": 0,
        "error_count": 0,
        "metadata": {"fixture": "plat_public_run_summary_v1"},
    }


def valid_plat_public_artifact_view_fixture_v1() -> PlatPublicArtifactViewV1:
    return {
        "schema_version": PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "artifact_id": "artifact_public_chunk_demo_001",
        "artifact_kind": "public_chunk",
        "status": "available",
        "display_name": "Public chunk output",
        "description": "Public artifact view fixture",
        "visibility": "public",
        "content_type": "application/json",
        "size_bytes": 256,
        "created_at_utc": "2026-02-01T00:00:00Z",
        "updated_at_utc": "2026-02-01T00:00:01Z",
        "public_ref": "public_chunk_ref_demo_001",
        "source_ref": "source_ref_demo_001",
        "run_ref": "run_ref_demo_001",
        "metadata": {"fixture": "plat_public_artifact_view_v1"},
    }


def valid_plat_public_run_view_fixture_v1() -> PlatPublicRunViewV1:
    return {
        "schema_version": PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "run_id": "run_ref_demo_001",
        "status": "succeeded",
        "summary": valid_plat_public_run_summary_fixture_v1(),
        "job_ref": "job_ref_demo_001",
        "display_name": "Public run fixture",
        "started_at_utc": "2026-02-01T00:00:00Z",
        "finished_at_utc": "2026-02-01T00:00:02Z",
        "artifact_refs": [valid_plat_public_artifact_ref_fixture_v1()],
        "warnings": ["public run fixture warning"],
        "metadata": {"fixture": "plat_public_run_view_v1"},
    }


def valid_plat_public_job_view_fixture_v1() -> PlatPublicJobViewV1:
    return {
        "schema_version": PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "job_id": "job_ref_demo_001",
        "status": "succeeded",
        "display_name": "Public job fixture",
        "description": "Public job view fixture",
        "request_context_ref": "request_ref_demo_001",
        "actor_ref": "actor_ref_local_operator",
        "workspace_ref": "workspace_ref_local",
        "submitted_at_utc": "2026-02-01T00:00:00Z",
        "run_refs": ["run_ref_demo_001"],
        "latest_run_ref": "run_ref_demo_001",
        "metadata": {"fixture": "plat_public_job_view_v1"},
    }


def valid_plat_public_job_run_list_view_fixture_v1() -> PlatPublicJobRunListViewV1:
    return {
        "schema_version": PLATFORM_JOB_RUN_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "jobs": [valid_plat_public_job_view_fixture_v1()],
        "runs": [valid_plat_public_run_view_fixture_v1()],
        "artifacts": [valid_plat_public_artifact_view_fixture_v1()],
        "metadata": {"fixture": "plat_public_job_run_list_view_v1"},
    }
