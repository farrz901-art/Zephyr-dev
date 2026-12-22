from __future__ import annotations

from typing import Any, Literal, NotRequired, TypedDict

from zephyr_core.contracts.v2.controlled_workflow_runner_contracts import (
    ControlledWorkflowRunManifestV1,
    ControlledWorkflowRunResultV1,
)
from zephyr_core.contracts.v2.workflow_run_replay_contracts import (
    WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
    WorkflowRunReplayRequestV1,
    WorkflowRunResumeDecisionV1,
    WorkflowRunResumeRequestV1,
    validate_workflow_run_replay_request_v1,
    validate_workflow_run_resume_decision_v1,
    validate_workflow_run_resume_request_v1,
)


class WorkflowReplayDecisionV1(TypedDict):
    schema_version: Literal[1]
    replay_id: str
    source_workflow_run_id: str
    workflow_id: str
    eligible: bool
    executable_now: bool
    reason_code: str | None
    message: str
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


def _replay_decision(
    *,
    replay_id: str,
    source_workflow_run_id: str,
    workflow_id: str,
    eligible: bool,
    executable_now: bool,
    reason_code: str | None,
    message: str,
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
) -> WorkflowReplayDecisionV1:
    decision: WorkflowReplayDecisionV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "replay_id": replay_id,
        "source_workflow_run_id": source_workflow_run_id,
        "workflow_id": workflow_id,
        "eligible": eligible,
        "executable_now": executable_now,
        "reason_code": reason_code,
        "message": message,
        "warnings": list(warnings or []),
        "errors": list(errors or []),
    }
    return decision


def _resume_decision(
    *,
    resume_id: str,
    source_workflow_run_id: str,
    workflow_id: str,
    eligible: bool,
    executable_now: bool,
    decision: Literal["eligible_decision_only", "not_eligible", "blocked"],
    reason_code: str | None,
    message: str,
    resumable_stage_ids: list[str] | None = None,
    blocked_stage_ids: list[str] | None = None,
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
) -> WorkflowRunResumeDecisionV1:
    return validate_workflow_run_resume_decision_v1(
        {
            "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
            "resume_id": resume_id,
            "source_workflow_run_id": source_workflow_run_id,
            "workflow_id": workflow_id,
            "eligible": eligible,
            "executable_now": executable_now,
            "decision": decision,
            "reason_code": reason_code,
            "message": message,
            "resumable_stage_ids": list(resumable_stage_ids or []),
            "blocked_stage_ids": list(blocked_stage_ids or []),
            "warnings": list(warnings or []),
            "errors": list(errors or []),
        }
    )


def _source_is_local_safe(
    *,
    source_manifest: ControlledWorkflowRunManifestV1,
    source_result: ControlledWorkflowRunResultV1,
) -> tuple[bool, str | None, str]:
    if source_manifest["mode"] != "controlled_local":
        return False, "unsupported_mode", "Replay and resume require controlled_local runs."
    if source_manifest["provider_mode"] not in {"deterministic_local", "fake_semantic"}:
        return False, "live_provider_not_allowed", "Replay and resume require local-safe providers."
    if source_manifest["destination_id"] not in {"local_vector", "fake_remote_vector"}:
        return (
            False,
            "live_destination_not_allowed",
            "Replay and resume require local-safe destinations.",
        )
    if source_manifest["input_kind"] not in {
        "pipeline_input_artifact",
        "src1_inline_text_documents",
        "src1_inline_partition_elements",
        "src1_inline_chunks",
        "src1_existing_chunk_records",
        "src2_local_text_file_partition",
        "src2_local_markdown_file_partition",
    }:
        return False, "unsupported_input_kind", "Replay and resume input kind is unsupported."
    if source_manifest["input_kind"] == "pipeline_input_artifact":
        for stage_result in source_result["stage_results"]:
            if stage_result["output_artifact_kind"] == "existing_vector":
                return (
                    False,
                    "existing_vector_not_supported",
                    "Replay and resume do not support existing_vector inputs.",
                )
    return True, None, "Eligible local-safe workflow run evidence."


def evaluate_workflow_replay_request_v1(
    *,
    request: WorkflowRunReplayRequestV1,
    source_manifest: ControlledWorkflowRunManifestV1 | None,
    source_result: ControlledWorkflowRunResultV1 | None,
) -> WorkflowReplayDecisionV1:
    validated_request = validate_workflow_run_replay_request_v1(request)
    if source_manifest is None:
        return _replay_decision(
            replay_id=validated_request["replay_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            reason_code="missing_manifest",
            message="Replay requires a source controlled workflow manifest.",
            errors=["missing_manifest"],
        )
    if source_result is None:
        return _replay_decision(
            replay_id=validated_request["replay_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            reason_code="missing_result",
            message="Replay requires a source controlled workflow result.",
            errors=["missing_result"],
        )
    if source_manifest["status"] != "success" or source_result["status"] != "success":
        return _replay_decision(
            replay_id=validated_request["replay_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            reason_code="source_run_not_success",
            message="Replay is supported only for successful controlled workflow runs.",
            errors=["source_run_not_success"],
        )
    is_safe, reason_code, message = _source_is_local_safe(
        source_manifest=source_manifest,
        source_result=source_result,
    )
    if not is_safe:
        return _replay_decision(
            replay_id=validated_request["replay_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            reason_code=reason_code,
            message=message,
            errors=[reason_code or "local_safe_check_failed"],
        )
    return _replay_decision(
        replay_id=validated_request["replay_id"],
        source_workflow_run_id=validated_request["source_workflow_run_id"],
        workflow_id=validated_request["workflow_id"],
        eligible=True,
        executable_now=True,
        reason_code=None,
        message="Replay is eligible for deterministic local-safe execution.",
    )


def evaluate_workflow_resume_request_v1(
    *,
    request: WorkflowRunResumeRequestV1,
    source_manifest: ControlledWorkflowRunManifestV1 | None,
    source_result: ControlledWorkflowRunResultV1 | None,
) -> WorkflowRunResumeDecisionV1:
    validated_request = validate_workflow_run_resume_request_v1(request)
    if source_manifest is None:
        return _resume_decision(
            resume_id=validated_request["resume_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            decision="not_eligible",
            reason_code="missing_manifest",
            message="Resume decision requires a source controlled workflow manifest.",
            errors=["missing_manifest"],
        )
    if source_result is None:
        return _resume_decision(
            resume_id=validated_request["resume_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            decision="not_eligible",
            reason_code="missing_result",
            message="Resume decision requires a source controlled workflow result.",
            errors=["missing_result"],
        )
    is_safe, reason_code, message = _source_is_local_safe(
        source_manifest=source_manifest,
        source_result=source_result,
    )
    if not is_safe:
        return _resume_decision(
            resume_id=validated_request["resume_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            decision="blocked",
            reason_code=reason_code or "live_or_network_not_allowed",
            message=message,
            blocked_stage_ids=[stage["stage_id"] for stage in source_result["stage_results"]],
            errors=[reason_code or "live_or_network_not_allowed"],
        )
    if source_manifest["status"] == "success":
        return _resume_decision(
            resume_id=validated_request["resume_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            decision="not_eligible",
            reason_code="already_complete",
            message="Resume is not eligible because the workflow run already completed.",
        )
    if validated_request["allow_partial_resume"] is not True:
        return _resume_decision(
            resume_id=validated_request["resume_id"],
            source_workflow_run_id=validated_request["source_workflow_run_id"],
            workflow_id=validated_request["workflow_id"],
            eligible=False,
            executable_now=False,
            decision="not_eligible",
            reason_code="partial_resume_not_implemented",
            message="PIPE4 does not execute partial resume and allow_partial_resume is false.",
        )
    resumable_stage_ids = [
        stage["stage_id"]
        for stage in source_result["stage_results"]
        if stage["status"] != "success"
    ]
    return _resume_decision(
        resume_id=validated_request["resume_id"],
        source_workflow_run_id=validated_request["source_workflow_run_id"],
        workflow_id=validated_request["workflow_id"],
        eligible=True,
        executable_now=False,
        decision="eligible_decision_only",
        reason_code="decision_only_resume_deferred",
        message="PIPE4 resume is decision-only; partial execution is deferred to a later phase.",
        resumable_stage_ids=resumable_stage_ids,
        warnings=["partial_resume_not_implemented"],
    )


def compare_workflow_run_hashes_v1(
    *,
    source_result_sha256: str | None,
    replay_result_sha256: str | None,
    source_stage_result_sha256: str | None,
    replay_stage_result_sha256: str | None,
) -> bool:
    return (
        source_result_sha256 is not None
        and replay_result_sha256 is not None
        and source_stage_result_sha256 is not None
        and replay_stage_result_sha256 is not None
        and source_result_sha256 == replay_result_sha256
        and source_stage_result_sha256 == replay_stage_result_sha256
    )


__all__ = [
    "WorkflowReplayDecisionV1",
    "evaluate_workflow_replay_request_v1",
    "evaluate_workflow_resume_request_v1",
    "compare_workflow_run_hashes_v1",
]
