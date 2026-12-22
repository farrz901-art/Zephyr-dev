from __future__ import annotations

from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    compare_workflow_run_hashes_v1,
    evaluate_workflow_replay_request_v1,
    evaluate_workflow_resume_request_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _manifest(*, status: str = "success") -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_run_id": "wf_run_pipe4",
        "workflow_id": "wf_pipe4",
        "mode": "controlled_local",
        "status": status,
        "input_kind": "pipeline_input_artifact",
        "lane_id": "lane_vector",
        "destination_id": "local_vector",
        "provider_mode": "deterministic_local",
        "final_artifact_kind": "local_vector_destination_write_result",
        "stage_count": 2,
        "succeeded_stages": 2 if status == "success" else 1,
        "failed_stages": 0 if status == "success" else 1,
        "skipped_stages": 0,
        "result_sha256": "a" * 64,
        "stage_result_sha256": "b" * 64,
    }


def _result(*, status: str = "success") -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_run_id": "wf_run_pipe4",
        "workflow_id": "wf_pipe4",
        "status": status,
        "final_artifact_kind": "local_vector_destination_write_result",
        "final_payload_ref": None,
        "stage_results": [
            {
                "schema_version": 1,
                "stage_id": "bridge",
                "stage_kind": "pipeline_bridge",
                "status": "success",
                "output_artifact_kind": "pipeline_run_spec",
                "output_artifact_id": "pipe_run",
                "output_ref": None,
                "error_code": None,
                "error_message": None,
            },
            {
                "schema_version": 1,
                "stage_id": "execute",
                "stage_kind": "pipeline_execution",
                "status": "success" if status == "success" else "failed",
                "output_artifact_kind": (
                    "local_vector_destination_write_result" if status == "success" else None
                ),
                "output_artifact_id": None,
                "output_ref": None,
                "error_code": None if status == "success" else "pipeline_failed",
                "error_message": None if status == "success" else "Pipeline failed.",
            },
        ],
        "manifest": _manifest(status=status),
        "artifact_descriptors": [],
        "error_code": None if status == "success" else "pipeline_failed",
        "error_message": None if status == "success" else "Pipeline failed.",
    }


def _replay_request() -> dict[str, object]:
    return {
        "schema_version": 1,
        "replay_id": "replay_pipe4",
        "source_workflow_run_id": "wf_run_pipe4",
        "workflow_id": "wf_pipe4",
        "source_run_dir": "tmp/source",
        "replay_output_dir": "tmp/replay",
        "require_deterministic_provider": True,
        "require_local_safe_destination": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }


def _resume_request() -> dict[str, object]:
    return {
        "schema_version": 1,
        "resume_id": "resume_pipe4",
        "source_workflow_run_id": "wf_run_pipe4",
        "workflow_id": "wf_pipe4",
        "source_run_dir": "tmp/source",
        "allow_partial_resume": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }


def test_workflow_replay_policy_accepts_successful_local_safe_source() -> None:
    decision = evaluate_workflow_replay_request_v1(
        request=cast("Any", _replay_request()),
        source_manifest=cast("Any", _manifest()),
        source_result=cast("Any", _result()),
    )

    assert decision["eligible"] is True
    assert decision["executable_now"] is True
    assert decision["reason_code"] is None


def test_workflow_replay_policy_rejects_non_success_and_hash_compare() -> None:
    decision = evaluate_workflow_replay_request_v1(
        request=cast("Any", _replay_request()),
        source_manifest=cast("Any", _manifest(status="failed")),
        source_result=cast("Any", _result(status="failed")),
    )

    assert decision["eligible"] is False
    assert decision["reason_code"] == "source_run_not_success"
    assert compare_workflow_run_hashes_v1(
        source_result_sha256="a" * 64,
        replay_result_sha256="a" * 64,
        source_stage_result_sha256="b" * 64,
        replay_stage_result_sha256="b" * 64,
    )
    assert (
        compare_workflow_run_hashes_v1(
            source_result_sha256="a" * 64,
            replay_result_sha256="c" * 64,
            source_stage_result_sha256="b" * 64,
            replay_stage_result_sha256="b" * 64,
        )
        is False
    )


def test_workflow_resume_policy_is_decision_only() -> None:
    complete = evaluate_workflow_resume_request_v1(
        request=cast("Any", _resume_request()),
        source_manifest=cast("Any", _manifest()),
        source_result=cast("Any", _result()),
    )
    partial = evaluate_workflow_resume_request_v1(
        request=cast("Any", _resume_request()),
        source_manifest=cast("Any", _manifest(status="failed")),
        source_result=cast("Any", _result(status="failed")),
    )

    assert complete["eligible"] is False
    assert complete["executable_now"] is False
    assert complete["reason_code"] == "already_complete"
    assert partial["eligible"] is True
    assert partial["executable_now"] is False
    assert partial["decision"] == "eligible_decision_only"
    assert partial["reason_code"] == "decision_only_resume_deferred"
