from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

from zephyr_core.contracts.v2.controlled_workflow_runner_contracts import (
    ControlledWorkflowRunManifestV1,
    ControlledWorkflowRunResultV1,
    validate_controlled_workflow_run_manifest_v1,
    validate_controlled_workflow_run_result_v1,
)

WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
WorkflowRunEvidenceKindV1 = Literal[
    "controlled_workflow_run_spec",
    "controlled_workflow_manifest",
    "controlled_workflow_result",
    "pipeline_manifest",
    "pipeline_result",
    "source_artifact_manifest",
    "file_partition_manifest",
]

_EVIDENCE_KIND_VALUES = {
    "controlled_workflow_run_spec",
    "controlled_workflow_manifest",
    "controlled_workflow_result",
    "pipeline_manifest",
    "pipeline_result",
    "source_artifact_manifest",
    "file_partition_manifest",
}
_STATUS_VALUES = {"success", "failed", "skipped"}
_RESUME_DECISION_VALUES = {"eligible_decision_only", "not_eligible", "blocked"}
_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization", "password", "secret token")


class WorkflowRunEvidenceRefV1(TypedDict):
    schema_version: Literal[1]
    workflow_run_id: str
    workflow_id: str
    evidence_kind: WorkflowRunEvidenceKindV1
    artifact_path: str
    content_sha256: str
    metadata: NotRequired[dict[str, Any]]


class WorkflowRunEvidenceBundleV1(TypedDict):
    schema_version: Literal[1]
    workflow_run_id: str
    workflow_id: str
    root_dir: str
    evidence_refs: list[WorkflowRunEvidenceRefV1]
    bundle_sha256: str
    metadata: NotRequired[dict[str, Any]]


class WorkflowRunReplayRequestV1(TypedDict):
    schema_version: Literal[1]
    replay_id: str
    source_workflow_run_id: str
    workflow_id: str
    source_run_dir: str
    replay_output_dir: str
    require_deterministic_provider: bool
    require_local_safe_destination: bool
    allow_network: bool
    allow_credentials: bool
    allow_live_remote: bool
    metadata: NotRequired[dict[str, Any]]


class WorkflowRunReplayResultV1(TypedDict):
    schema_version: Literal[1]
    replay_id: str
    source_workflow_run_id: str
    replay_workflow_run_id: str | None
    workflow_id: str
    status: Literal["success", "failed", "skipped"]
    replay_executed: bool
    deterministic_match: bool
    source_result_sha256: str | None
    replay_result_sha256: str | None
    source_stage_result_sha256: str | None
    replay_stage_result_sha256: str | None
    evidence_bundle: WorkflowRunEvidenceBundleV1 | None
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class WorkflowRunResumeRequestV1(TypedDict):
    schema_version: Literal[1]
    resume_id: str
    source_workflow_run_id: str
    workflow_id: str
    source_run_dir: str
    allow_partial_resume: bool
    allow_network: bool
    allow_credentials: bool
    allow_live_remote: bool
    metadata: NotRequired[dict[str, Any]]


class WorkflowRunResumeDecisionV1(TypedDict):
    schema_version: Literal[1]
    resume_id: str
    source_workflow_run_id: str
    workflow_id: str
    eligible: bool
    executable_now: bool
    decision: Literal["eligible_decision_only", "not_eligible", "blocked"]
    reason_code: str | None
    message: str
    resumable_stage_ids: list[str]
    blocked_stage_ids: list[str]
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


class WorkflowRunManifestVerificationV1(TypedDict):
    schema_version: Literal[1]
    workflow_run_id: str
    workflow_id: str
    ok: bool
    manifest_present: bool
    result_present: bool
    manifest_hash_ok: bool
    result_hash_ok: bool
    stage_result_hash_ok: bool
    evidence_bundle_hash_ok: bool
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if any(marker in str(key).lower() for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Workflow run replay field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Workflow run replay field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Workflow run replay field '{key}' must be a boolean")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Workflow run replay field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Workflow run replay field '{key}' must be a list")
    items: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Workflow run replay field '{key}' entries must be objects")
        items.append(cast("Mapping[str, object]", item))
    return items


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Workflow run replay field '{key}' must be a list")
    items: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise TypeError(f"Workflow run replay field '{key}' entries must be strings")
        items.append(item)
    return items


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"Workflow run replay field '{field_name}' must be path-safe")
    return value


def _validate_sha256(value: str, *, field_name: str) -> str:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(f"Workflow run replay field '{field_name}' must be lowercase sha256")
    return value


def _validate_metadata(
    payload: Mapping[str, object], *, key: str = "metadata"
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Workflow run replay field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"Workflow run replay field '{key}' must not contain secret-like data")
    return metadata


def _validate_message(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    if _contains_secret_like_data(value):
        raise ValueError(f"Workflow run replay field '{field_name}' must not contain secrets")
    return value


def validate_workflow_run_evidence_ref_v1(
    payload: Mapping[str, object],
) -> WorkflowRunEvidenceRefV1:
    if payload.get("schema_version") != WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow run evidence ref schema_version must be 1")
    evidence_kind = payload.get("evidence_kind")
    if evidence_kind not in _EVIDENCE_KIND_VALUES:
        raise ValueError("Workflow run evidence ref evidence_kind must be supported")
    artifact_path = _require_str(payload, "artifact_path")
    if not artifact_path.strip():
        raise ValueError("Workflow run evidence ref artifact_path must be non-empty")
    evidence_ref: WorkflowRunEvidenceRefV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"),
            field_name="workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "evidence_kind": cast("WorkflowRunEvidenceKindV1", evidence_kind),
        "artifact_path": artifact_path,
        "content_sha256": _validate_sha256(
            _require_str(payload, "content_sha256"),
            field_name="content_sha256",
        ),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        evidence_ref["metadata"] = metadata
    return evidence_ref


def validate_workflow_run_evidence_bundle_v1(
    payload: Mapping[str, object],
) -> WorkflowRunEvidenceBundleV1:
    if payload.get("schema_version") != WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow run evidence bundle schema_version must be 1")
    bundle: WorkflowRunEvidenceBundleV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"),
            field_name="workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "root_dir": _require_str(payload, "root_dir"),
        "evidence_refs": [
            validate_workflow_run_evidence_ref_v1(item)
            for item in _require_mapping_list(payload, "evidence_refs")
        ],
        "bundle_sha256": _validate_sha256(
            _require_str(payload, "bundle_sha256"),
            field_name="bundle_sha256",
        ),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        bundle["metadata"] = metadata
    return bundle


def validate_workflow_run_replay_request_v1(
    payload: Mapping[str, object],
) -> WorkflowRunReplayRequestV1:
    if payload.get("schema_version") != WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow run replay request schema_version must be 1")
    request: WorkflowRunReplayRequestV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "replay_id": _validate_safe_id(_require_str(payload, "replay_id"), field_name="replay_id"),
        "source_workflow_run_id": _validate_safe_id(
            _require_str(payload, "source_workflow_run_id"),
            field_name="source_workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "source_run_dir": _require_str(payload, "source_run_dir"),
        "replay_output_dir": _require_str(payload, "replay_output_dir"),
        "require_deterministic_provider": _require_bool(payload, "require_deterministic_provider"),
        "require_local_safe_destination": _require_bool(payload, "require_local_safe_destination"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
        "allow_live_remote": _require_bool(payload, "allow_live_remote"),
    }
    if request["allow_network"] or request["allow_credentials"] or request["allow_live_remote"]:
        raise ValueError("Workflow run replay request live or network flags are not allowed")
    if request["require_deterministic_provider"] is not True:
        raise ValueError("Workflow run replay request must require deterministic provider")
    if request["require_local_safe_destination"] is not True:
        raise ValueError("Workflow run replay request must require local-safe destination")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        request["metadata"] = metadata
    return request


def validate_workflow_run_replay_result_v1(
    payload: Mapping[str, object],
) -> WorkflowRunReplayResultV1:
    if payload.get("schema_version") != WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow run replay result schema_version must be 1")
    status = payload.get("status")
    if status not in _STATUS_VALUES:
        raise ValueError("Workflow run replay result status must be supported")
    bundle_value = payload.get("evidence_bundle")
    result: WorkflowRunReplayResultV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "replay_id": _validate_safe_id(_require_str(payload, "replay_id"), field_name="replay_id"),
        "source_workflow_run_id": _validate_safe_id(
            _require_str(payload, "source_workflow_run_id"),
            field_name="source_workflow_run_id",
        ),
        "replay_workflow_run_id": _require_optional_str(payload, "replay_workflow_run_id"),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "status": cast('Literal["success", "failed", "skipped"]', status),
        "replay_executed": _require_bool(payload, "replay_executed"),
        "deterministic_match": _require_bool(payload, "deterministic_match"),
        "source_result_sha256": _require_optional_str(payload, "source_result_sha256"),
        "replay_result_sha256": _require_optional_str(payload, "replay_result_sha256"),
        "source_stage_result_sha256": _require_optional_str(payload, "source_stage_result_sha256"),
        "replay_stage_result_sha256": _require_optional_str(payload, "replay_stage_result_sha256"),
        "evidence_bundle": (
            None
            if bundle_value is None
            else validate_workflow_run_evidence_bundle_v1(
                _require_mapping(payload, "evidence_bundle")
            )
        ),
        "error_code": _validate_message(
            _require_optional_str(payload, "error_code"),
            field_name="error_code",
        ),
        "error_message": _validate_message(
            _require_optional_str(payload, "error_message"),
            field_name="error_message",
        ),
    }
    for field_name in (
        "source_result_sha256",
        "replay_result_sha256",
        "source_stage_result_sha256",
        "replay_stage_result_sha256",
    ):
        field_value = result[field_name]
        if field_value is not None:
            _validate_sha256(field_value, field_name=field_name)
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_workflow_run_resume_request_v1(
    payload: Mapping[str, object],
) -> WorkflowRunResumeRequestV1:
    if payload.get("schema_version") != WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow run resume request schema_version must be 1")
    request: WorkflowRunResumeRequestV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "resume_id": _validate_safe_id(_require_str(payload, "resume_id"), field_name="resume_id"),
        "source_workflow_run_id": _validate_safe_id(
            _require_str(payload, "source_workflow_run_id"),
            field_name="source_workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "source_run_dir": _require_str(payload, "source_run_dir"),
        "allow_partial_resume": _require_bool(payload, "allow_partial_resume"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
        "allow_live_remote": _require_bool(payload, "allow_live_remote"),
    }
    if request["allow_network"] or request["allow_credentials"] or request["allow_live_remote"]:
        raise ValueError("Workflow run resume request live or network flags are not allowed")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        request["metadata"] = metadata
    return request


def validate_workflow_run_resume_decision_v1(
    payload: Mapping[str, object],
) -> WorkflowRunResumeDecisionV1:
    if payload.get("schema_version") != WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow run resume decision schema_version must be 1")
    decision_value = payload.get("decision")
    if decision_value not in _RESUME_DECISION_VALUES:
        raise ValueError("Workflow run resume decision decision must be supported")
    decision: WorkflowRunResumeDecisionV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "resume_id": _validate_safe_id(_require_str(payload, "resume_id"), field_name="resume_id"),
        "source_workflow_run_id": _validate_safe_id(
            _require_str(payload, "source_workflow_run_id"),
            field_name="source_workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "eligible": _require_bool(payload, "eligible"),
        "executable_now": _require_bool(payload, "executable_now"),
        "decision": cast(
            'Literal["eligible_decision_only", "not_eligible", "blocked"]',
            decision_value,
        ),
        "reason_code": _validate_message(
            _require_optional_str(payload, "reason_code"),
            field_name="reason_code",
        ),
        "message": cast(
            "str",
            _validate_message(_require_str(payload, "message"), field_name="message"),
        ),
        "resumable_stage_ids": _require_str_list(payload, "resumable_stage_ids"),
        "blocked_stage_ids": _require_str_list(payload, "blocked_stage_ids"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        decision["metadata"] = metadata
    return decision


def validate_workflow_run_manifest_verification_v1(
    payload: Mapping[str, object],
) -> WorkflowRunManifestVerificationV1:
    if payload.get("schema_version") != WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow run manifest verification schema_version must be 1")
    verification: WorkflowRunManifestVerificationV1 = {
        "schema_version": WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"),
            field_name="workflow_run_id",
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"),
            field_name="workflow_id",
        ),
        "ok": _require_bool(payload, "ok"),
        "manifest_present": _require_bool(payload, "manifest_present"),
        "result_present": _require_bool(payload, "result_present"),
        "manifest_hash_ok": _require_bool(payload, "manifest_hash_ok"),
        "result_hash_ok": _require_bool(payload, "result_hash_ok"),
        "stage_result_hash_ok": _require_bool(payload, "stage_result_hash_ok"),
        "evidence_bundle_hash_ok": _require_bool(payload, "evidence_bundle_hash_ok"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        verification["metadata"] = metadata
    return verification


__all__ = [
    "WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION",
    "WorkflowRunEvidenceRefV1",
    "WorkflowRunEvidenceBundleV1",
    "WorkflowRunReplayRequestV1",
    "WorkflowRunReplayResultV1",
    "WorkflowRunResumeRequestV1",
    "WorkflowRunResumeDecisionV1",
    "WorkflowRunManifestVerificationV1",
    "validate_workflow_run_evidence_ref_v1",
    "validate_workflow_run_evidence_bundle_v1",
    "validate_workflow_run_replay_request_v1",
    "validate_workflow_run_replay_result_v1",
    "validate_workflow_run_resume_request_v1",
    "validate_workflow_run_resume_decision_v1",
    "validate_workflow_run_manifest_verification_v1",
    "ControlledWorkflowRunManifestV1",
    "ControlledWorkflowRunResultV1",
    "validate_controlled_workflow_run_manifest_v1",
    "validate_controlled_workflow_run_result_v1",
]
