from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

FAILURE_RETRY_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
FailureClassV1 = Literal[
    "none",
    "deterministic_validation_error",
    "contract_validation_error",
    "missing_required_evidence",
    "missing_optional_evidence",
    "corrupt_evidence",
    "unsupported_input",
    "invalid_chain",
    "network_disallowed",
    "credential_disallowed",
    "live_remote_disallowed",
    "transient_io_error",
    "environment_error",
    "provider_rate_limit",
    "provider_timeout",
    "destination_conflict",
    "destination_partial_write",
    "lineage_inconsistency",
    "registry_inconsistency",
    "replay_mismatch",
    "unknown_error",
]
FailureSeverityV1 = Literal["none", "info", "warning", "error", "fatal"]
RetryEligibilityV1 = Literal[
    "not_needed",
    "retry_allowed_future_only",
    "retry_blocked",
    "manual_review_required",
    "not_retryable",
]
RetryExecutionModeV1 = Literal[
    "none",
    "decision_only",
    "future_manual_retry",
    "future_controlled_retry",
]
FailureEvidenceKindV1 = Literal[
    "controlled_workflow_result",
    "controlled_workflow_manifest",
    "workflow_run_verification",
    "workflow_run_replay_result",
    "workflow_run_resume_decision",
    "artifact_registry",
    "run_lineage",
    "stage_result",
    "error_message",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_FAILURE_CLASS_VALUES: set[str] = {
    "none",
    "deterministic_validation_error",
    "contract_validation_error",
    "missing_required_evidence",
    "missing_optional_evidence",
    "corrupt_evidence",
    "unsupported_input",
    "invalid_chain",
    "network_disallowed",
    "credential_disallowed",
    "live_remote_disallowed",
    "transient_io_error",
    "environment_error",
    "provider_rate_limit",
    "provider_timeout",
    "destination_conflict",
    "destination_partial_write",
    "lineage_inconsistency",
    "registry_inconsistency",
    "replay_mismatch",
    "unknown_error",
}
_FAILURE_SEVERITY_VALUES = {"none", "info", "warning", "error", "fatal"}
_RETRY_ELIGIBILITY_VALUES = {
    "not_needed",
    "retry_allowed_future_only",
    "retry_blocked",
    "manual_review_required",
    "not_retryable",
}
_RETRY_EXECUTION_MODE_VALUES = {
    "none",
    "decision_only",
    "future_manual_retry",
    "future_controlled_retry",
}
_FAILURE_EVIDENCE_KIND_VALUES = {
    "controlled_workflow_result",
    "controlled_workflow_manifest",
    "workflow_run_verification",
    "workflow_run_replay_result",
    "workflow_run_resume_decision",
    "artifact_registry",
    "run_lineage",
    "stage_result",
    "error_message",
}
_CLASSIFICATION_STATUS_VALUES = {"success", "failed", "partial", "unknown"}
_CLASSIFICATION_RESULT_STATUS_VALUES = {"success", "failed", "partial"}
_RETRY_POLICY_MODE_VALUES = {"classification_only"}
_RETRY_PLAN_ACTION_VALUES = {
    "none",
    "manual_review",
    "future_replay",
    "future_resume",
    "future_stage_retry",
    "future_full_run_retry",
}
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization", "password", "secret token")


class FailureEvidenceRefV1(TypedDict):
    schema_version: Literal[1]
    evidence_id: str
    workflow_run_id: str
    workflow_id: str
    evidence_kind: FailureEvidenceKindV1
    artifact_path: str | None
    content_sha256: str | None
    stage_id: str | None
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class FailureClassificationV1(TypedDict):
    schema_version: Literal[1]
    classification_id: str
    workflow_run_id: str
    workflow_id: str
    status: Literal["success", "failed", "partial", "unknown"]
    failure_class: FailureClassV1
    severity: FailureSeverityV1
    retry_eligibility: RetryEligibilityV1
    retry_execution_mode: RetryExecutionModeV1
    reason_code: str | None
    message: str
    evidence_refs: list[FailureEvidenceRefV1]
    stage_ids: list[str]
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


class RetryPolicyV1(TypedDict):
    schema_version: Literal[1]
    policy_id: str
    policy_mode: Literal["classification_only"]
    max_attempts: int
    allow_retry_execution: bool
    allow_partial_resume_execution: bool
    allow_network: bool
    allow_credentials: bool
    allow_live_remote: bool
    retryable_failure_classes: list[FailureClassV1]
    non_retryable_failure_classes: list[FailureClassV1]
    manual_review_failure_classes: list[FailureClassV1]
    metadata: NotRequired[dict[str, Any]]


class RetryEligibilityDecisionV1(TypedDict):
    schema_version: Literal[1]
    decision_id: str
    workflow_run_id: str
    workflow_id: str
    eligible: bool
    eligibility: RetryEligibilityV1
    execution_mode: RetryExecutionModeV1
    failure_class: FailureClassV1
    reason_code: str | None
    message: str
    blocked_reasons: list[str]
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


class RetryPlanStepV1(TypedDict):
    schema_version: Literal[1]
    step_id: str
    stage_id: str | None
    action: Literal[
        "none",
        "manual_review",
        "future_replay",
        "future_resume",
        "future_stage_retry",
        "future_full_run_retry",
    ]
    execution_allowed_now: bool
    reason_code: str | None
    message: str
    metadata: NotRequired[dict[str, Any]]


class RetryPlanV1(TypedDict):
    schema_version: Literal[1]
    plan_id: str
    workflow_run_id: str
    workflow_id: str
    policy_id: str
    classification_id: str
    decision_id: str
    execution_allowed_now: bool
    plan_mode: Literal["classification_only"]
    steps: list[RetryPlanStepV1]
    plan_sha256: str
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


class FailureRetryClassificationRequestV1(TypedDict):
    schema_version: Literal[1]
    request_id: str
    workflow_id: str
    run_dir: str
    registry_dir: str | None
    output_dir: str
    allow_missing_registry: bool
    allow_network: bool
    allow_credentials: bool
    allow_live_remote: bool
    metadata: NotRequired[dict[str, Any]]


class FailureRetryClassificationResultV1(TypedDict):
    schema_version: Literal[1]
    request_id: str
    workflow_run_id: str | None
    workflow_id: str
    status: Literal["success", "failed", "partial"]
    classification: FailureClassificationV1 | None
    retry_decision: RetryEligibilityDecisionV1 | None
    retry_plan: RetryPlanV1 | None
    failure_classification_path: str | None
    retry_decision_path: str | None
    retry_plan_path: str | None
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


class FailureRetryVerificationV1(TypedDict):
    schema_version: Literal[1]
    request_id: str
    workflow_id: str
    ok: bool
    classification_present: bool
    retry_decision_present: bool
    retry_plan_present: bool
    plan_hash_ok: bool
    no_execution_enabled: bool
    policy_consistent: bool
    evidence_refs_ok: bool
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
        raise TypeError(f"Failure retry field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Failure retry field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Failure retry field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Failure retry field '{key}' must be an integer")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Failure retry field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Failure retry field '{key}' must be a list")
    result: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Failure retry field '{key}' entries must be objects")
        result.append(cast("Mapping[str, object]", item))
    return result


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Failure retry field '{key}' must be a list")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise TypeError(f"Failure retry field '{key}' entries must be strings")
        if not item.strip():
            raise ValueError(f"Failure retry field '{key}' entries must be non-empty")
        result.append(item)
    return result


def _validate_metadata(
    payload: Mapping[str, object], *, key: str = "metadata"
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Failure retry field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"Failure retry field '{key}' must not contain secret-like data")
    return metadata


def _validate_message(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    if _contains_secret_like_data(value):
        raise ValueError(f"Failure retry field '{field_name}' must not contain secrets")
    return value


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"Failure retry field '{field_name}' must be path-safe")
    return value


def _validate_sha256(value: str, *, field_name: str) -> str:
    if not _SHA256_PATTERN.fullmatch(value):
        raise ValueError(f"Failure retry field '{field_name}' must be lowercase sha256")
    return value


def _validate_unique_ids(values: list[str], *, field_name: str) -> None:
    if len(values) != len(set(values)):
        raise ValueError(f"Failure retry field '{field_name}' must not contain duplicates")


def _validate_failure_class_list(values: list[str], *, field_name: str) -> list[FailureClassV1]:
    for value in values:
        if value not in _FAILURE_CLASS_VALUES:
            raise ValueError(f"Failure retry field '{field_name}' contains unsupported class")
    _validate_unique_ids(values, field_name=field_name)
    return cast("list[FailureClassV1]", values)


def validate_failure_evidence_ref_v1(
    payload: Mapping[str, object],
) -> FailureEvidenceRefV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Failure evidence ref schema_version must be 1")
    evidence_kind = payload.get("evidence_kind")
    if evidence_kind not in _FAILURE_EVIDENCE_KIND_VALUES:
        raise ValueError("Failure evidence ref evidence_kind must be supported")
    evidence_ref: FailureEvidenceRefV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "evidence_id": _validate_safe_id(
            _require_str(payload, "evidence_id"), field_name="evidence_id"
        ),
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"), field_name="workflow_run_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "evidence_kind": cast("FailureEvidenceKindV1", evidence_kind),
        "artifact_path": _require_optional_str(payload, "artifact_path"),
        "content_sha256": _require_optional_str(payload, "content_sha256"),
        "stage_id": _require_optional_str(payload, "stage_id"),
        "error_code": _validate_message(
            _require_optional_str(payload, "error_code"), field_name="error_code"
        ),
        "error_message": _validate_message(
            _require_optional_str(payload, "error_message"), field_name="error_message"
        ),
    }
    if evidence_ref["content_sha256"] is not None:
        _validate_sha256(evidence_ref["content_sha256"], field_name="content_sha256")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        evidence_ref["metadata"] = metadata
    return evidence_ref


def validate_failure_classification_v1(
    payload: Mapping[str, object],
) -> FailureClassificationV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Failure classification schema_version must be 1")
    status = payload.get("status")
    failure_class = payload.get("failure_class")
    severity = payload.get("severity")
    retry_eligibility = payload.get("retry_eligibility")
    retry_execution_mode = payload.get("retry_execution_mode")
    if status not in _CLASSIFICATION_STATUS_VALUES:
        raise ValueError("Failure classification status must be supported")
    if failure_class not in _FAILURE_CLASS_VALUES:
        raise ValueError("Failure classification failure_class must be supported")
    if severity not in _FAILURE_SEVERITY_VALUES:
        raise ValueError("Failure classification severity must be supported")
    if retry_eligibility not in _RETRY_ELIGIBILITY_VALUES:
        raise ValueError("Failure classification retry_eligibility must be supported")
    if retry_execution_mode not in _RETRY_EXECUTION_MODE_VALUES:
        raise ValueError("Failure classification retry_execution_mode must be supported")
    evidence_refs = [
        validate_failure_evidence_ref_v1(item)
        for item in _require_mapping_list(payload, "evidence_refs")
    ]
    classification: FailureClassificationV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "classification_id": _validate_safe_id(
            _require_str(payload, "classification_id"), field_name="classification_id"
        ),
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"), field_name="workflow_run_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "status": cast('Literal["success", "failed", "partial", "unknown"]', status),
        "failure_class": cast("FailureClassV1", failure_class),
        "severity": cast("FailureSeverityV1", severity),
        "retry_eligibility": cast("RetryEligibilityV1", retry_eligibility),
        "retry_execution_mode": cast("RetryExecutionModeV1", retry_execution_mode),
        "reason_code": _validate_message(
            _require_optional_str(payload, "reason_code"), field_name="reason_code"
        ),
        "message": cast(
            "str",
            _validate_message(_require_str(payload, "message"), field_name="message"),
        ),
        "evidence_refs": evidence_refs,
        "stage_ids": _require_str_list(payload, "stage_ids"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    _validate_unique_ids(classification["stage_ids"], field_name="stage_ids")
    _validate_unique_ids(
        [item["evidence_id"] for item in evidence_refs], field_name="evidence_refs"
    )
    metadata = _validate_metadata(payload)
    if metadata is not None:
        classification["metadata"] = metadata
    return classification


def validate_retry_policy_v1(
    payload: Mapping[str, object],
) -> RetryPolicyV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Retry policy schema_version must be 1")
    policy_mode = payload.get("policy_mode")
    if policy_mode not in _RETRY_POLICY_MODE_VALUES:
        raise ValueError("Retry policy policy_mode must be classification_only")
    retryable_failure_classes = _validate_failure_class_list(
        _require_str_list(payload, "retryable_failure_classes"),
        field_name="retryable_failure_classes",
    )
    non_retryable_failure_classes = _validate_failure_class_list(
        _require_str_list(payload, "non_retryable_failure_classes"),
        field_name="non_retryable_failure_classes",
    )
    manual_review_failure_classes = _validate_failure_class_list(
        _require_str_list(payload, "manual_review_failure_classes"),
        field_name="manual_review_failure_classes",
    )
    policy: RetryPolicyV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "policy_id": _validate_safe_id(_require_str(payload, "policy_id"), field_name="policy_id"),
        "policy_mode": cast('Literal["classification_only"]', policy_mode),
        "max_attempts": _require_int(payload, "max_attempts"),
        "allow_retry_execution": _require_bool(payload, "allow_retry_execution"),
        "allow_partial_resume_execution": _require_bool(payload, "allow_partial_resume_execution"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
        "allow_live_remote": _require_bool(payload, "allow_live_remote"),
        "retryable_failure_classes": retryable_failure_classes,
        "non_retryable_failure_classes": non_retryable_failure_classes,
        "manual_review_failure_classes": manual_review_failure_classes,
    }
    if policy["max_attempts"] < 1:
        raise ValueError("Retry policy max_attempts must be >= 1")
    if policy["allow_retry_execution"]:
        raise ValueError("Retry policy allow_retry_execution must be false")
    if policy["allow_partial_resume_execution"]:
        raise ValueError("Retry policy allow_partial_resume_execution must be false")
    if policy["allow_network"] or policy["allow_credentials"] or policy["allow_live_remote"]:
        raise ValueError("Retry policy live or network flags are not allowed")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        policy["metadata"] = metadata
    return policy


def validate_retry_eligibility_decision_v1(
    payload: Mapping[str, object],
) -> RetryEligibilityDecisionV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Retry eligibility decision schema_version must be 1")
    eligibility = payload.get("eligibility")
    execution_mode = payload.get("execution_mode")
    failure_class = payload.get("failure_class")
    if eligibility not in _RETRY_ELIGIBILITY_VALUES:
        raise ValueError("Retry eligibility decision eligibility must be supported")
    if execution_mode not in _RETRY_EXECUTION_MODE_VALUES:
        raise ValueError("Retry eligibility decision execution_mode must be supported")
    if failure_class not in _FAILURE_CLASS_VALUES:
        raise ValueError("Retry eligibility decision failure_class must be supported")
    decision: RetryEligibilityDecisionV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "decision_id": _validate_safe_id(
            _require_str(payload, "decision_id"), field_name="decision_id"
        ),
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"), field_name="workflow_run_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "eligible": _require_bool(payload, "eligible"),
        "eligibility": cast("RetryEligibilityV1", eligibility),
        "execution_mode": cast("RetryExecutionModeV1", execution_mode),
        "failure_class": cast("FailureClassV1", failure_class),
        "reason_code": _validate_message(
            _require_optional_str(payload, "reason_code"), field_name="reason_code"
        ),
        "message": cast(
            "str",
            _validate_message(_require_str(payload, "message"), field_name="message"),
        ),
        "blocked_reasons": _require_str_list(payload, "blocked_reasons"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        decision["metadata"] = metadata
    return decision


def validate_retry_plan_step_v1(
    payload: Mapping[str, object],
) -> RetryPlanStepV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Retry plan step schema_version must be 1")
    action = payload.get("action")
    if action not in _RETRY_PLAN_ACTION_VALUES:
        raise ValueError("Retry plan step action must be supported")
    step: RetryPlanStepV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "step_id": _validate_safe_id(_require_str(payload, "step_id"), field_name="step_id"),
        "stage_id": _require_optional_str(payload, "stage_id"),
        "action": cast("Any", action),
        "execution_allowed_now": _require_bool(payload, "execution_allowed_now"),
        "reason_code": _validate_message(
            _require_optional_str(payload, "reason_code"), field_name="reason_code"
        ),
        "message": cast(
            "str",
            _validate_message(_require_str(payload, "message"), field_name="message"),
        ),
    }
    if step["execution_allowed_now"]:
        raise ValueError("Retry plan step execution_allowed_now must be false")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        step["metadata"] = metadata
    return step


def validate_retry_plan_v1(
    payload: Mapping[str, object],
) -> RetryPlanV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Retry plan schema_version must be 1")
    plan_mode = payload.get("plan_mode")
    if plan_mode not in _RETRY_POLICY_MODE_VALUES:
        raise ValueError("Retry plan plan_mode must be classification_only")
    steps = [validate_retry_plan_step_v1(item) for item in _require_mapping_list(payload, "steps")]
    plan: RetryPlanV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "plan_id": _validate_safe_id(_require_str(payload, "plan_id"), field_name="plan_id"),
        "workflow_run_id": _validate_safe_id(
            _require_str(payload, "workflow_run_id"), field_name="workflow_run_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "policy_id": _validate_safe_id(_require_str(payload, "policy_id"), field_name="policy_id"),
        "classification_id": _validate_safe_id(
            _require_str(payload, "classification_id"), field_name="classification_id"
        ),
        "decision_id": _validate_safe_id(
            _require_str(payload, "decision_id"), field_name="decision_id"
        ),
        "execution_allowed_now": _require_bool(payload, "execution_allowed_now"),
        "plan_mode": cast('Literal["classification_only"]', plan_mode),
        "steps": steps,
        "plan_sha256": _validate_sha256(
            _require_str(payload, "plan_sha256"), field_name="plan_sha256"
        ),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    if plan["execution_allowed_now"]:
        raise ValueError("Retry plan execution_allowed_now must be false")
    _validate_unique_ids([item["step_id"] for item in steps], field_name="steps")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        plan["metadata"] = metadata
    return plan


def validate_failure_retry_classification_request_v1(
    payload: Mapping[str, object],
) -> FailureRetryClassificationRequestV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Failure retry classification request schema_version must be 1")
    request: FailureRetryClassificationRequestV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "request_id": _validate_safe_id(
            _require_str(payload, "request_id"), field_name="request_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "run_dir": _require_str(payload, "run_dir"),
        "registry_dir": _require_optional_str(payload, "registry_dir"),
        "output_dir": _require_str(payload, "output_dir"),
        "allow_missing_registry": _require_bool(payload, "allow_missing_registry"),
        "allow_network": _require_bool(payload, "allow_network"),
        "allow_credentials": _require_bool(payload, "allow_credentials"),
        "allow_live_remote": _require_bool(payload, "allow_live_remote"),
    }
    if request["allow_network"] or request["allow_credentials"] or request["allow_live_remote"]:
        raise ValueError(
            "Failure retry classification request live or network flags are not allowed"
        )
    metadata = _validate_metadata(payload)
    if metadata is not None:
        request["metadata"] = metadata
    return request


def validate_failure_retry_classification_result_v1(
    payload: Mapping[str, object],
) -> FailureRetryClassificationResultV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Failure retry classification result schema_version must be 1")
    status = payload.get("status")
    if status not in _CLASSIFICATION_RESULT_STATUS_VALUES:
        raise ValueError("Failure retry classification result status must be supported")
    classification_value = payload.get("classification")
    decision_value = payload.get("retry_decision")
    plan_value = payload.get("retry_plan")
    result: FailureRetryClassificationResultV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "request_id": _validate_safe_id(
            _require_str(payload, "request_id"), field_name="request_id"
        ),
        "workflow_run_id": _require_optional_str(payload, "workflow_run_id"),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "status": cast('Literal["success", "failed", "partial"]', status),
        "classification": (
            None
            if classification_value is None
            else validate_failure_classification_v1(_require_mapping(payload, "classification"))
        ),
        "retry_decision": (
            None
            if decision_value is None
            else validate_retry_eligibility_decision_v1(_require_mapping(payload, "retry_decision"))
        ),
        "retry_plan": (
            None
            if plan_value is None
            else validate_retry_plan_v1(_require_mapping(payload, "retry_plan"))
        ),
        "failure_classification_path": _require_optional_str(
            payload, "failure_classification_path"
        ),
        "retry_decision_path": _require_optional_str(payload, "retry_decision_path"),
        "retry_plan_path": _require_optional_str(payload, "retry_plan_path"),
        "error_code": _validate_message(
            _require_optional_str(payload, "error_code"), field_name="error_code"
        ),
        "error_message": _validate_message(
            _require_optional_str(payload, "error_message"), field_name="error_message"
        ),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_failure_retry_verification_v1(
    payload: Mapping[str, object],
) -> FailureRetryVerificationV1:
    if payload.get("schema_version") != FAILURE_RETRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Failure retry verification schema_version must be 1")
    verification: FailureRetryVerificationV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "request_id": _validate_safe_id(
            _require_str(payload, "request_id"), field_name="request_id"
        ),
        "workflow_id": _validate_safe_id(
            _require_str(payload, "workflow_id"), field_name="workflow_id"
        ),
        "ok": _require_bool(payload, "ok"),
        "classification_present": _require_bool(payload, "classification_present"),
        "retry_decision_present": _require_bool(payload, "retry_decision_present"),
        "retry_plan_present": _require_bool(payload, "retry_plan_present"),
        "plan_hash_ok": _require_bool(payload, "plan_hash_ok"),
        "no_execution_enabled": _require_bool(payload, "no_execution_enabled"),
        "policy_consistent": _require_bool(payload, "policy_consistent"),
        "evidence_refs_ok": _require_bool(payload, "evidence_refs_ok"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        verification["metadata"] = metadata
    return verification


__all__ = [
    "FAILURE_RETRY_CONTRACT_SCHEMA_VERSION",
    "FailureClassV1",
    "FailureSeverityV1",
    "RetryEligibilityV1",
    "RetryExecutionModeV1",
    "FailureEvidenceKindV1",
    "FailureEvidenceRefV1",
    "FailureClassificationV1",
    "RetryPolicyV1",
    "RetryEligibilityDecisionV1",
    "RetryPlanStepV1",
    "RetryPlanV1",
    "FailureRetryClassificationRequestV1",
    "FailureRetryClassificationResultV1",
    "FailureRetryVerificationV1",
    "validate_failure_evidence_ref_v1",
    "validate_failure_classification_v1",
    "validate_retry_policy_v1",
    "validate_retry_eligibility_decision_v1",
    "validate_retry_plan_step_v1",
    "validate_retry_plan_v1",
    "validate_failure_retry_classification_request_v1",
    "validate_failure_retry_classification_result_v1",
    "validate_failure_retry_verification_v1",
]
