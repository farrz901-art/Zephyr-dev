from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from zephyr_core.contracts.v2 import (
    ControlledWorkflowRunSpecV1,
    WorkflowRunEvidenceBundleV1,
    WorkflowRunManifestVerificationV1,
    WorkflowRunReplayRequestV1,
    WorkflowRunReplayResultV1,
    WorkflowRunResumeDecisionV1,
    WorkflowRunResumeRequestV1,
    compare_workflow_run_hashes_v1,
    evaluate_workflow_replay_request_v1,
    evaluate_workflow_resume_request_v1,
    validate_controlled_workflow_run_spec_v1,
    validate_workflow_run_replay_request_v1,
    validate_workflow_run_replay_result_v1,
    validate_workflow_run_resume_decision_v1,
    validate_workflow_run_resume_request_v1,
)
from zephyr_core.contracts.v2.controlled_workflow_runner_contracts import (
    canonical_controlled_workflow_json_v1,
)
from zephyr_core.contracts.v2.workflow_run_replay_contracts import (
    WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
)
from zephyr_ingest.workflow.controlled_runner import run_controlled_workflow_v1
from zephyr_ingest.workflow.run_manifest_store import (
    build_workflow_run_evidence_bundle_v1,
    read_controlled_workflow_manifest_v1,
    read_controlled_workflow_result_v1,
    verify_workflow_run_manifest_v1,
    write_workflow_run_evidence_bundle_v1,
)


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(content, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _write_json(path: Path, payload: object) -> None:
    _atomic_write_text(path, canonical_controlled_workflow_json_v1(payload, pretty=True))


def _read_controlled_workflow_run_spec_v1(
    *,
    run_dir: str | Path,
) -> ControlledWorkflowRunSpecV1:
    path = Path(run_dir) / "controlled_workflow_run_spec.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    return validate_controlled_workflow_run_spec_v1(payload)


def default_workflow_run_replay_request_v1(
    *,
    replay_id: str,
    source_workflow_run_id: str,
    workflow_id: str,
    source_run_dir: str | Path,
    replay_output_dir: str | Path,
) -> WorkflowRunReplayRequestV1:
    return validate_workflow_run_replay_request_v1(
        {
            "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
            "replay_id": replay_id,
            "source_workflow_run_id": source_workflow_run_id,
            "workflow_id": workflow_id,
            "source_run_dir": str(Path(source_run_dir)),
            "replay_output_dir": str(Path(replay_output_dir)),
            "require_deterministic_provider": True,
            "require_local_safe_destination": True,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )


def default_workflow_run_resume_request_v1(
    *,
    resume_id: str,
    source_workflow_run_id: str,
    workflow_id: str,
    source_run_dir: str | Path,
) -> WorkflowRunResumeRequestV1:
    return validate_workflow_run_resume_request_v1(
        {
            "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
            "resume_id": resume_id,
            "source_workflow_run_id": source_workflow_run_id,
            "workflow_id": workflow_id,
            "source_run_dir": str(Path(source_run_dir)),
            "allow_partial_resume": True,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )


def _replay_result(
    *,
    request: WorkflowRunReplayRequestV1,
    status: str,
    replay_executed: bool,
    deterministic_match: bool,
    replay_workflow_run_id: str | None = None,
    source_result_sha256: str | None = None,
    replay_result_sha256: str | None = None,
    source_stage_result_sha256: str | None = None,
    replay_stage_result_sha256: str | None = None,
    evidence_bundle: WorkflowRunEvidenceBundleV1 | None = None,
    error_code: str | None = None,
    error_message: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> WorkflowRunReplayResultV1:
    payload: dict[str, object] = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "replay_id": request["replay_id"],
        "source_workflow_run_id": request["source_workflow_run_id"],
        "replay_workflow_run_id": replay_workflow_run_id,
        "workflow_id": request["workflow_id"],
        "status": status,
        "replay_executed": replay_executed,
        "deterministic_match": deterministic_match,
        "source_result_sha256": source_result_sha256,
        "replay_result_sha256": replay_result_sha256,
        "source_stage_result_sha256": source_stage_result_sha256,
        "replay_stage_result_sha256": replay_stage_result_sha256,
        "evidence_bundle": evidence_bundle,
        "error_code": error_code,
        "error_message": error_message,
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_workflow_run_replay_result_v1(payload)


def replay_controlled_workflow_run_v1(
    *,
    request: WorkflowRunReplayRequestV1,
) -> WorkflowRunReplayResultV1:
    try:
        validated_request = validate_workflow_run_replay_request_v1(request)
    except Exception as exc:
        return _replay_result(
            request=request,
            status="failed",
            replay_executed=False,
            deterministic_match=False,
            error_code="invalid_replay_request",
            error_message=str(exc),
        )

    verification: WorkflowRunManifestVerificationV1 = verify_workflow_run_manifest_v1(
        run_dir=validated_request["source_run_dir"]
    )
    source_manifest = None
    source_result = None
    if verification["manifest_present"]:
        try:
            source_manifest = read_controlled_workflow_manifest_v1(
                run_dir=validated_request["source_run_dir"]
            )
        except Exception:
            source_manifest = None
    if verification["result_present"]:
        try:
            source_result = read_controlled_workflow_result_v1(
                run_dir=validated_request["source_run_dir"]
            )
        except Exception:
            source_result = None
    if verification["ok"] is not True:
        return _replay_result(
            request=validated_request,
            status="failed",
            replay_executed=False,
            deterministic_match=False,
            source_result_sha256=(
                None if source_manifest is None else source_manifest["result_sha256"]
            ),
            source_stage_result_sha256=(
                None if source_manifest is None else source_manifest["stage_result_sha256"]
            ),
            error_code="corrupt_evidence",
            error_message="Source workflow run evidence verification failed.",
            metadata={"verification_errors": verification["errors"]},
        )

    decision = evaluate_workflow_replay_request_v1(
        request=validated_request,
        source_manifest=source_manifest,
        source_result=source_result,
    )
    source_result_sha256 = None if source_manifest is None else source_manifest["result_sha256"]
    source_stage_result_sha256 = (
        None if source_manifest is None else source_manifest["stage_result_sha256"]
    )
    if decision["eligible"] is not True or decision["executable_now"] is not True:
        return _replay_result(
            request=validated_request,
            status="skipped",
            replay_executed=False,
            deterministic_match=False,
            source_result_sha256=source_result_sha256,
            source_stage_result_sha256=source_stage_result_sha256,
            error_code=decision["reason_code"],
            error_message=decision["message"],
            metadata={"policy_errors": decision["errors"], "policy_warnings": decision["warnings"]},
        )
    if source_manifest is None or source_result is None:
        return _replay_result(
            request=validated_request,
            status="failed",
            replay_executed=False,
            deterministic_match=False,
            source_result_sha256=source_result_sha256,
            source_stage_result_sha256=source_stage_result_sha256,
            error_code="missing_source_evidence",
            error_message="Replay execution requires source manifest and result evidence.",
        )
    try:
        source_spec = _read_controlled_workflow_run_spec_v1(
            run_dir=validated_request["source_run_dir"]
        )
    except FileNotFoundError:
        return _replay_result(
            request=validated_request,
            status="skipped",
            replay_executed=False,
            deterministic_match=False,
            source_result_sha256=source_result_sha256,
            source_stage_result_sha256=source_stage_result_sha256,
            error_code="missing_run_spec",
            error_message="Replay requires controlled_workflow_run_spec.json.",
        )
    except Exception as exc:
        return _replay_result(
            request=validated_request,
            status="failed",
            replay_executed=False,
            deterministic_match=False,
            source_result_sha256=source_result_sha256,
            source_stage_result_sha256=source_stage_result_sha256,
            error_code="invalid_run_spec",
            error_message=str(exc),
        )

    replay_workflow_run_id = f"{validated_request['replay_id']}_run"
    replay_spec = dict(source_spec)
    replay_spec["workflow_run_id"] = replay_workflow_run_id
    replay_spec["workflow_id"] = validated_request["workflow_id"]
    replay_spec["output_dir"] = str(Path(validated_request["replay_output_dir"]))
    validated_replay_spec = validate_controlled_workflow_run_spec_v1(replay_spec)
    replay_result = run_controlled_workflow_v1(spec=validated_replay_spec)
    replay_bundle = build_workflow_run_evidence_bundle_v1(
        run_dir=validated_request["replay_output_dir"]
    )
    deterministic_match = compare_workflow_run_hashes_v1(
        source_result_sha256=source_result_sha256,
        replay_result_sha256=replay_result["manifest"]["result_sha256"],
        source_stage_result_sha256=source_stage_result_sha256,
        replay_stage_result_sha256=replay_result["manifest"]["stage_result_sha256"],
    )
    replay_status = "success"
    error_code = None
    error_message = None
    if replay_result["status"] != "success":
        replay_status = "failed"
        error_code = replay_result["error_code"] or "replay_execution_failed"
        error_message = replay_result["error_message"] or "Replay execution failed."
    elif deterministic_match is not True:
        replay_status = "failed"
        error_code = "deterministic_mismatch"
        error_message = "Replay completed but logical result hashes did not match."
    final_result = _replay_result(
        request=validated_request,
        status=replay_status,
        replay_executed=True,
        deterministic_match=deterministic_match,
        replay_workflow_run_id=replay_workflow_run_id,
        source_result_sha256=source_result_sha256,
        replay_result_sha256=replay_result["manifest"]["result_sha256"],
        source_stage_result_sha256=source_stage_result_sha256,
        replay_stage_result_sha256=replay_result["manifest"]["stage_result_sha256"],
        evidence_bundle=replay_bundle,
        error_code=error_code,
        error_message=error_message,
    )
    replay_output_root = Path(validated_request["replay_output_dir"])
    _write_json(replay_output_root / "workflow_run_replay_request.json", validated_request)
    write_workflow_run_evidence_bundle_v1(bundle=replay_bundle, output_dir=replay_output_root)
    _write_json(replay_output_root / "workflow_run_replay_result.json", final_result)
    return final_result


def decide_controlled_workflow_resume_v1(
    *,
    request: WorkflowRunResumeRequestV1,
) -> WorkflowRunResumeDecisionV1:
    try:
        validated_request = validate_workflow_run_resume_request_v1(request)
    except Exception as exc:
        return validate_workflow_run_resume_decision_v1(
            {
                "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
                "resume_id": "invalid_resume",
                "source_workflow_run_id": "invalid_source_workflow_run",
                "workflow_id": "invalid_workflow",
                "eligible": False,
                "executable_now": False,
                "decision": "blocked",
                "reason_code": "live_or_network_not_allowed",
                "message": str(exc),
                "resumable_stage_ids": [],
                "blocked_stage_ids": [],
                "warnings": [],
                "errors": ["live_or_network_not_allowed"],
            }
        )
    verification = verify_workflow_run_manifest_v1(run_dir=validated_request["source_run_dir"])
    if verification["manifest_present"] is not True:
        return evaluate_workflow_resume_request_v1(
            request=validated_request,
            source_manifest=None,
            source_result=None,
        )
    if verification["result_present"] is not True:
        source_manifest = read_controlled_workflow_manifest_v1(
            run_dir=validated_request["source_run_dir"]
        )
        return evaluate_workflow_resume_request_v1(
            request=validated_request,
            source_manifest=source_manifest,
            source_result=None,
        )
    if verification["ok"] is not True:
        source_manifest = read_controlled_workflow_manifest_v1(
            run_dir=validated_request["source_run_dir"]
        )
        source_result = read_controlled_workflow_result_v1(
            run_dir=validated_request["source_run_dir"]
        )
        decision = evaluate_workflow_resume_request_v1(
            request=validated_request,
            source_manifest=source_manifest,
            source_result=source_result,
        )
        decision["eligible"] = False
        decision["decision"] = "not_eligible"
        decision["reason_code"] = "corrupt_evidence"
        decision["message"] = "Resume decision requires valid workflow run evidence."
        decision["errors"] = list(verification["errors"])
        return decision
    source_manifest = read_controlled_workflow_manifest_v1(
        run_dir=validated_request["source_run_dir"]
    )
    source_result = read_controlled_workflow_result_v1(run_dir=validated_request["source_run_dir"])
    return evaluate_workflow_resume_request_v1(
        request=validated_request,
        source_manifest=source_manifest,
        source_result=source_result,
    )


__all__ = [
    "default_workflow_run_replay_request_v1",
    "replay_controlled_workflow_run_v1",
    "default_workflow_run_resume_request_v1",
    "decide_controlled_workflow_resume_v1",
]
