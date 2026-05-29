from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import (
    FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
    FailureEvidenceRefV1,
    FailureRetryClassificationRequestV1,
    FailureRetryClassificationResultV1,
    RetryPolicyV1,
    build_retry_plan_v1,
    classify_failure_from_signals_v1,
    decide_retry_eligibility_v1,
    default_retry_policy_v1,
    validate_failure_classification_v1,
    validate_failure_evidence_ref_v1,
    validate_failure_retry_classification_request_v1,
    validate_failure_retry_classification_result_v1,
    validate_retry_eligibility_decision_v1,
    validate_retry_plan_v1,
    validate_retry_policy_v1,
)
from zephyr_ingest.workflow.artifact_registry_store import (
    verify_artifact_registry_files_v1,
)
from zephyr_ingest.workflow.failure_retry_store import (
    verify_failure_retry_files_v1,
    write_failure_classification_v1,
    write_retry_decision_v1,
    write_retry_plan_v1,
)
from zephyr_ingest.workflow.run_manifest_store import (
    verify_workflow_run_manifest_v1,
)


def _read_json(path: Path) -> Mapping[str, object]:
    return cast("Mapping[str, object]", json.loads(path.read_text(encoding="utf-8")))


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _deterministic_id(prefix: str, payload: object) -> str:
    material = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return f"{prefix}_{hashlib.sha256(material.encode('utf-8')).hexdigest()[:24]}"


def _safe_read_controlled_manifest(run_dir: Path) -> tuple[dict[str, object] | None, str | None]:
    path = run_dir / "controlled_workflow_manifest.json"
    if not path.exists():
        return None, None
    try:
        payload = cast("dict[str, object]", _read_json(path))
    except Exception:
        return None, None
    return payload, _sha256_path(path)


def _safe_read_controlled_result(run_dir: Path) -> tuple[dict[str, object] | None, str | None]:
    path = run_dir / "controlled_workflow_result.json"
    if not path.exists():
        return None, None
    try:
        payload = cast("dict[str, object]", _read_json(path))
    except Exception:
        return None, None
    return payload, _sha256_path(path)


def _safe_read_replay_result(run_dir: Path) -> tuple[dict[str, object] | None, str | None]:
    path = run_dir / "workflow_run_replay_result.json"
    if not path.exists():
        return None, None
    try:
        payload = cast("dict[str, object]", _read_json(path))
    except Exception:
        return None, None
    return payload, _sha256_path(path)


def _safe_read_resume_decision(run_dir: Path) -> tuple[dict[str, object] | None, str | None]:
    path = run_dir / "workflow_run_resume_decision.json"
    if not path.exists():
        return None, None
    try:
        payload = cast("dict[str, object]", _read_json(path))
    except Exception:
        return None, None
    return payload, _sha256_path(path)


def _evidence_ref(
    *,
    evidence_id: str,
    workflow_run_id: str,
    workflow_id: str,
    evidence_kind: str,
    artifact_path: str | None,
    content_sha256: str | None,
    stage_id: str | None = None,
    error_code: str | None = None,
    error_message: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> FailureEvidenceRefV1:
    payload: dict[str, object] = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "evidence_id": evidence_id,
        "workflow_run_id": workflow_run_id,
        "workflow_id": workflow_id,
        "evidence_kind": evidence_kind,
        "artifact_path": artifact_path,
        "content_sha256": content_sha256,
        "stage_id": stage_id,
        "error_code": error_code,
        "error_message": error_message,
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_failure_evidence_ref_v1(payload)


def default_failure_retry_classification_request_v1(
    *,
    request_id: str,
    workflow_id: str,
    run_dir: str | Path,
    output_dir: str | Path,
    registry_dir: str | Path | None = None,
    allow_missing_registry: bool = True,
) -> FailureRetryClassificationRequestV1:
    return validate_failure_retry_classification_request_v1(
        {
            "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
            "request_id": request_id,
            "workflow_id": workflow_id,
            "run_dir": str(Path(run_dir)),
            "registry_dir": None if registry_dir is None else str(Path(registry_dir)),
            "output_dir": str(Path(output_dir)),
            "allow_missing_registry": allow_missing_registry,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )


def classify_failure_retry_from_run_dir_v1(
    *,
    request: FailureRetryClassificationRequestV1,
    policy: RetryPolicyV1 | None = None,
) -> FailureRetryClassificationResultV1:
    try:
        validated_request = validate_failure_retry_classification_request_v1(request)
    except Exception as exc:
        return validate_failure_retry_classification_result_v1(
            {
                "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
                "request_id": str(request.get("request_id", "invalid_request")),
                "workflow_run_id": None,
                "workflow_id": str(request.get("workflow_id", "invalid_workflow")),
                "status": "failed",
                "classification": None,
                "retry_decision": None,
                "retry_plan": None,
                "failure_classification_path": None,
                "retry_decision_path": None,
                "retry_plan_path": None,
                "error_code": "invalid_failure_retry_request",
                "error_message": str(exc),
            }
        )

    try:
        validated_policy = (
            default_retry_policy_v1() if policy is None else validate_retry_policy_v1(policy)
        )
    except Exception as exc:
        return validate_failure_retry_classification_result_v1(
            {
                "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "workflow_run_id": None,
                "workflow_id": validated_request["workflow_id"],
                "status": "failed",
                "classification": None,
                "retry_decision": None,
                "retry_plan": None,
                "failure_classification_path": None,
                "retry_decision_path": None,
                "retry_plan_path": None,
                "error_code": "invalid_retry_policy",
                "error_message": str(exc),
            }
        )

    run_dir = Path(validated_request["run_dir"])
    output_dir = Path(validated_request["output_dir"])
    manifest_payload, manifest_content_sha256 = _safe_read_controlled_manifest(run_dir)
    result_payload, result_content_sha256 = _safe_read_controlled_result(run_dir)
    replay_payload, replay_content_sha256 = _safe_read_replay_result(run_dir)
    resume_payload, resume_content_sha256 = _safe_read_resume_decision(run_dir)
    manifest_verification = verify_workflow_run_manifest_v1(run_dir=run_dir)
    registry_verification: Mapping[str, object] | None = None
    registry_warning = False
    registry_dir_text = validated_request["registry_dir"]
    if registry_dir_text is not None:
        registry_path = Path(registry_dir_text)
        if registry_path.exists():
            registry_verification = verify_artifact_registry_files_v1(output_dir=registry_path)
        elif not validated_request["allow_missing_registry"]:
            registry_verification = {"ok": False, "errors": ["missing_registry_dir"]}
        else:
            registry_warning = True
    elif validated_request["allow_missing_registry"]:
        registry_warning = True

    workflow_run_id = "unknown_workflow_run"
    workflow_id = validated_request["workflow_id"]
    if manifest_payload is not None:
        workflow_run_id = cast("str", manifest_payload.get("workflow_run_id", workflow_run_id))
        workflow_id = cast("str", manifest_payload.get("workflow_id", workflow_id))
    elif result_payload is not None:
        workflow_run_id = cast("str", result_payload.get("workflow_run_id", workflow_run_id))
        workflow_id = cast("str", result_payload.get("workflow_id", workflow_id))

    run_status = "unknown"
    stage_statuses: list[dict[str, str]] = []
    error_codes: list[str] = []
    error_messages: list[str] = []
    evidence_refs: list[FailureEvidenceRefV1] = []
    warnings: list[str] = []

    if manifest_payload is not None:
        run_status = cast("str", manifest_payload.get("status", run_status))
        evidence_refs.append(
            _evidence_ref(
                evidence_id=_deterministic_id(
                    "evidence", {"kind": "manifest", "run": workflow_run_id}
                ),
                workflow_run_id=workflow_run_id,
                workflow_id=workflow_id,
                evidence_kind="controlled_workflow_manifest",
                artifact_path="controlled_workflow_manifest.json",
                content_sha256=manifest_content_sha256,
            )
        )
    if result_payload is not None:
        run_status = cast("str", result_payload.get("status", run_status))
        error_code = cast("str | None", result_payload.get("error_code"))
        error_message = cast("str | None", result_payload.get("error_message"))
        if error_code:
            error_codes.append(error_code)
        if error_message:
            error_messages.append(error_message)
        evidence_refs.append(
            _evidence_ref(
                evidence_id=_deterministic_id(
                    "evidence", {"kind": "result", "run": workflow_run_id}
                ),
                workflow_run_id=workflow_run_id,
                workflow_id=workflow_id,
                evidence_kind="controlled_workflow_result",
                artifact_path="controlled_workflow_result.json",
                content_sha256=result_content_sha256,
                error_code=error_code,
                error_message=error_message,
            )
        )
        for stage_result in cast(
            "list[dict[str, object]]", result_payload.get("stage_results", [])
        ):
            stage_id = cast("str", stage_result.get("stage_id", "unknown_stage"))
            stage_status = cast("str", stage_result.get("status", "unknown"))
            stage_statuses.append({"stage_id": stage_id, "status": stage_status})
            stage_error_code = cast("str | None", stage_result.get("error_code"))
            stage_error_message = cast("str | None", stage_result.get("error_message"))
            if stage_error_code:
                error_codes.append(stage_error_code)
            if stage_error_message:
                error_messages.append(stage_error_message)
            if stage_status != "success" or stage_error_code or stage_error_message:
                evidence_refs.append(
                    _evidence_ref(
                        evidence_id=_deterministic_id(
                            "evidence",
                            {"kind": "stage_result", "run": workflow_run_id, "stage": stage_id},
                        ),
                        workflow_run_id=workflow_run_id,
                        workflow_id=workflow_id,
                        evidence_kind="stage_result",
                        artifact_path="controlled_workflow_result.json",
                        content_sha256=result_content_sha256,
                        stage_id=stage_id,
                        error_code=stage_error_code,
                        error_message=stage_error_message,
                    )
                )

    evidence_refs.append(
        _evidence_ref(
            evidence_id=_deterministic_id(
                "evidence", {"kind": "manifest_verification", "run": workflow_run_id}
            ),
            workflow_run_id=workflow_run_id,
            workflow_id=workflow_id,
            evidence_kind="workflow_run_verification",
            artifact_path=None,
            content_sha256=None,
            error_code=None if manifest_verification["ok"] else "workflow_run_verification_failed",
            error_message=(
                None if manifest_verification["ok"] else "Workflow run verification failed."
            ),
            metadata={
                "errors": manifest_verification["errors"],
                "warnings": manifest_verification["warnings"],
            },
        )
    )
    error_codes.extend(manifest_verification["errors"])
    if replay_payload is not None:
        replay_error_code = cast("str | None", replay_payload.get("error_code"))
        replay_error_message = cast("str | None", replay_payload.get("error_message"))
        if replay_error_code:
            error_codes.append(replay_error_code)
        if replay_error_message:
            error_messages.append(replay_error_message)
        evidence_refs.append(
            _evidence_ref(
                evidence_id=_deterministic_id(
                    "evidence", {"kind": "replay_result", "run": workflow_run_id}
                ),
                workflow_run_id=workflow_run_id,
                workflow_id=workflow_id,
                evidence_kind="workflow_run_replay_result",
                artifact_path="workflow_run_replay_result.json",
                content_sha256=replay_content_sha256,
                error_code=replay_error_code,
                error_message=replay_error_message,
            )
        )
    if resume_payload is not None:
        reason_code = cast("str | None", resume_payload.get("reason_code"))
        message = cast("str | None", resume_payload.get("message"))
        if reason_code:
            error_codes.append(reason_code)
        if message:
            error_messages.append(message)
        evidence_refs.append(
            _evidence_ref(
                evidence_id=_deterministic_id(
                    "evidence", {"kind": "resume_decision", "run": workflow_run_id}
                ),
                workflow_run_id=workflow_run_id,
                workflow_id=workflow_id,
                evidence_kind="workflow_run_resume_decision",
                artifact_path="workflow_run_resume_decision.json",
                content_sha256=resume_content_sha256,
                error_code=reason_code,
                error_message=message,
            )
        )

    registry_verification_ok: bool | None = None
    if registry_verification is not None:
        registry_verification_ok = cast("bool | None", registry_verification.get("ok"))
        registry_errors = cast("list[str]", registry_verification.get("errors", []))
        error_codes.extend(registry_errors)
        evidence_refs.append(
            _evidence_ref(
                evidence_id=_deterministic_id(
                    "evidence", {"kind": "artifact_registry", "run": workflow_run_id}
                ),
                workflow_run_id=workflow_run_id,
                workflow_id=workflow_id,
                evidence_kind="artifact_registry",
                artifact_path=(
                    None
                    if registry_dir_text is None
                    else str(Path(registry_dir_text) / "artifact_registry.json")
                ),
                content_sha256=None,
                error_code=None if registry_verification_ok else "registry_verification_failed",
                error_message=(
                    None if registry_verification_ok else "Artifact registry verification failed."
                ),
                metadata={"errors": registry_errors},
            )
        )
        evidence_refs.append(
            _evidence_ref(
                evidence_id=_deterministic_id(
                    "evidence", {"kind": "run_lineage", "run": workflow_run_id}
                ),
                workflow_run_id=workflow_run_id,
                workflow_id=workflow_id,
                evidence_kind="run_lineage",
                artifact_path=(
                    None
                    if registry_dir_text is None
                    else str(Path(registry_dir_text) / "run_lineage.json")
                ),
                content_sha256=None,
                metadata={"ok": registry_verification_ok},
            )
        )
    elif registry_warning:
        warnings.append("missing_optional_registry")

    replay_deterministic_match = None
    if replay_payload is not None and "deterministic_match" in replay_payload:
        replay_deterministic_match = cast("bool", replay_payload["deterministic_match"])

    classification = classify_failure_from_signals_v1(
        workflow_run_id=workflow_run_id,
        workflow_id=workflow_id,
        run_status=run_status,
        stage_statuses=stage_statuses,
        error_codes=sorted(set(error_codes)),
        error_messages=sorted(set(error_messages)),
        manifest_verification_ok=manifest_verification["ok"],
        registry_verification_ok=registry_verification_ok,
        replay_deterministic_match=replay_deterministic_match,
        metadata={
            "allow_missing_registry": validated_request["allow_missing_registry"],
            "registry_warning": registry_warning,
            "manifest_verification_errors": manifest_verification["errors"],
        },
    )
    classification["evidence_refs"] = evidence_refs
    classification["warnings"] = sorted(set(classification["warnings"] + warnings))
    classification = validate_failure_classification_v1(classification)
    decision = decide_retry_eligibility_v1(
        classification=classification,
        policy=validated_policy,
    )
    plan = build_retry_plan_v1(
        classification=classification,
        decision=decision,
        policy=validated_policy,
    )

    try:
        write_failure_classification_v1(classification=classification, output_dir=output_dir)
        write_retry_decision_v1(decision=decision, output_dir=output_dir)
        write_retry_plan_v1(plan=plan, output_dir=output_dir)
        verification = verify_failure_retry_files_v1(output_dir=output_dir)
    except Exception as exc:
        return validate_failure_retry_classification_result_v1(
            {
                "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
                "request_id": validated_request["request_id"],
                "workflow_run_id": workflow_run_id,
                "workflow_id": workflow_id,
                "status": "failed",
                "classification": classification,
                "retry_decision": decision,
                "retry_plan": plan,
                "failure_classification_path": None,
                "retry_decision_path": None,
                "retry_plan_path": None,
                "error_code": "failure_retry_write_failed",
                "error_message": str(exc),
            }
        )

    result_status = "success"
    if verification["ok"] is not True:
        result_status = "failed"
    elif classification["warnings"]:
        result_status = "partial"

    return validate_failure_retry_classification_result_v1(
        {
            "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
            "request_id": validated_request["request_id"],
            "workflow_run_id": workflow_run_id,
            "workflow_id": workflow_id,
            "status": result_status,
            "classification": classification,
            "retry_decision": validate_retry_eligibility_decision_v1(decision),
            "retry_plan": validate_retry_plan_v1(plan),
            "failure_classification_path": str(
                (output_dir / "failure_classification.json").resolve()
            ),
            "retry_decision_path": str((output_dir / "retry_decision.json").resolve()),
            "retry_plan_path": str((output_dir / "retry_plan.json").resolve()),
            "error_code": None if verification["ok"] else "failure_retry_verification_failed",
            "error_message": None if verification["ok"] else "Failure retry verification failed.",
            "metadata": {
                "verification_errors": verification["errors"],
                "classification_warnings": classification["warnings"],
            },
        }
    )


__all__ = [
    "default_failure_retry_classification_request_v1",
    "classify_failure_retry_from_run_dir_v1",
]
