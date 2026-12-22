from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any, Literal, cast

from zephyr_core.contracts.v2.failure_retry_contracts import (
    FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
    FailureClassificationV1,
    FailureClassV1,
    FailureRetryVerificationV1,
    RetryEligibilityDecisionV1,
    RetryPlanStepV1,
    RetryPlanV1,
    RetryPolicyV1,
    validate_failure_classification_v1,
    validate_failure_retry_verification_v1,
    validate_retry_eligibility_decision_v1,
    validate_retry_plan_step_v1,
    validate_retry_plan_v1,
    validate_retry_policy_v1,
)

_CLASS_DEFAULTS: dict[
    FailureClassV1,
    tuple[str, str, str, str | None, str],
] = {
    "none": ("none", "not_needed", "none", None, "Run completed successfully."),
    "deterministic_validation_error": (
        "fatal",
        "not_retryable",
        "none",
        "deterministic_validation_error",
        "Deterministic validation failure is not retryable.",
    ),
    "contract_validation_error": (
        "fatal",
        "not_retryable",
        "none",
        "contract_validation_error",
        "Contract validation failure is not retryable.",
    ),
    "missing_required_evidence": (
        "fatal",
        "retry_blocked",
        "decision_only",
        "missing_required_evidence",
        "Required workflow evidence is missing.",
    ),
    "missing_optional_evidence": (
        "warning",
        "retry_allowed_future_only",
        "future_controlled_retry",
        "missing_optional_evidence",
        "Optional workflow evidence is missing.",
    ),
    "corrupt_evidence": (
        "fatal",
        "manual_review_required",
        "future_manual_retry",
        "corrupt_evidence",
        "Workflow evidence is corrupt or inconsistent.",
    ),
    "unsupported_input": (
        "fatal",
        "not_retryable",
        "none",
        "unsupported_input",
        "Unsupported input is not retryable.",
    ),
    "invalid_chain": (
        "fatal",
        "not_retryable",
        "none",
        "invalid_chain",
        "Invalid module chain is not retryable.",
    ),
    "network_disallowed": (
        "fatal",
        "retry_blocked",
        "decision_only",
        "network_disallowed",
        "Network-enabled retry is blocked by policy.",
    ),
    "credential_disallowed": (
        "fatal",
        "retry_blocked",
        "decision_only",
        "credential_disallowed",
        "Credential-dependent retry is blocked by policy.",
    ),
    "live_remote_disallowed": (
        "fatal",
        "retry_blocked",
        "decision_only",
        "live_remote_disallowed",
        "Live remote retry is blocked by policy.",
    ),
    "transient_io_error": (
        "error",
        "retry_allowed_future_only",
        "future_controlled_retry",
        "transient_io_error",
        "Transient IO failure may allow a future controlled retry.",
    ),
    "environment_error": (
        "error",
        "retry_allowed_future_only",
        "future_manual_retry",
        "environment_error",
        "Environment error may allow a future retry after correction.",
    ),
    "provider_rate_limit": (
        "warning",
        "retry_allowed_future_only",
        "future_manual_retry",
        "provider_rate_limit",
        "Provider rate-limit failures are future-only and never live-retried now.",
    ),
    "provider_timeout": (
        "warning",
        "retry_allowed_future_only",
        "future_manual_retry",
        "provider_timeout",
        "Provider timeout failures are future-only and never live-retried now.",
    ),
    "destination_conflict": (
        "error",
        "manual_review_required",
        "future_manual_retry",
        "destination_conflict",
        "Destination conflict requires manual review before any future retry.",
    ),
    "destination_partial_write": (
        "fatal",
        "manual_review_required",
        "future_manual_retry",
        "destination_partial_write",
        "Destination partial write requires manual review and no compensation is executed.",
    ),
    "lineage_inconsistency": (
        "error",
        "manual_review_required",
        "future_manual_retry",
        "lineage_inconsistency",
        "Run lineage inconsistency requires manual review.",
    ),
    "registry_inconsistency": (
        "error",
        "manual_review_required",
        "future_manual_retry",
        "registry_inconsistency",
        "Artifact registry inconsistency requires manual review.",
    ),
    "replay_mismatch": (
        "error",
        "manual_review_required",
        "future_manual_retry",
        "replay_mismatch",
        "Replay mismatch requires manual review before any future retry planning.",
    ),
    "unknown_error": (
        "error",
        "manual_review_required",
        "future_manual_retry",
        "unknown_error",
        "Unknown failure requires manual review.",
    ),
}


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _deterministic_id(prefix: str, payload: object) -> str:
    return f"{prefix}_{_sha256_text(_canonical_json_text(payload))[:24]}"


def _normalize_texts(values: list[str]) -> list[str]:
    return [value.strip().lower() for value in values if value.strip()]


def default_retry_policy_v1(
    *,
    policy_id: str = "default_classification_only",
) -> RetryPolicyV1:
    return validate_retry_policy_v1(
        {
            "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
            "policy_id": policy_id,
            "policy_mode": "classification_only",
            "max_attempts": 3,
            "allow_retry_execution": False,
            "allow_partial_resume_execution": False,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
            "retryable_failure_classes": [
                "missing_optional_evidence",
                "transient_io_error",
                "environment_error",
                "provider_rate_limit",
                "provider_timeout",
            ],
            "non_retryable_failure_classes": [
                "deterministic_validation_error",
                "contract_validation_error",
                "unsupported_input",
                "invalid_chain",
            ],
            "manual_review_failure_classes": [
                "missing_required_evidence",
                "corrupt_evidence",
                "destination_conflict",
                "destination_partial_write",
                "lineage_inconsistency",
                "registry_inconsistency",
                "replay_mismatch",
                "unknown_error",
            ],
        }
    )


def classify_failure_from_signals_v1(
    *,
    workflow_run_id: str,
    workflow_id: str,
    run_status: str,
    stage_statuses: list[dict[str, str]],
    error_codes: list[str],
    error_messages: list[str],
    manifest_verification_ok: bool | None,
    registry_verification_ok: bool | None,
    replay_deterministic_match: bool | None,
    metadata: Mapping[str, Any] | None = None,
) -> FailureClassificationV1:
    normalized_run_status = (
        run_status
        if run_status in {"success", "failed", "partial", "unknown"}
        else "partial"
        if run_status == "skipped"
        else "unknown"
    )
    lowered_codes = _normalize_texts(error_codes)
    lowered_messages = _normalize_texts(error_messages)
    stage_ids = sorted(
        {
            stage.get("stage_id", "").strip()
            for stage in stage_statuses
            if stage.get("stage_id", "").strip()
        }
    )
    warnings: list[str] = []
    errors: list[str] = []
    combined = lowered_codes + lowered_messages

    failure_class: FailureClassV1 = "unknown_error"
    if (
        normalized_run_status == "success"
        and not combined
        and manifest_verification_ok is not False
    ):
        failure_class = "none"
    elif replay_deterministic_match is False:
        failure_class = "replay_mismatch"
    elif registry_verification_ok is False:
        failure_class = "registry_inconsistency"
    elif manifest_verification_ok is False:
        if any("missing" in value for value in combined):
            failure_class = "missing_required_evidence"
        else:
            failure_class = "corrupt_evidence"
    elif any("contract_validation" in value or "schema" in value for value in combined):
        failure_class = "contract_validation_error"
    elif any("validation" in value for value in combined):
        failure_class = "deterministic_validation_error"
    elif any("unsupported" in value for value in combined):
        failure_class = "unsupported_input"
    elif any("invalid_chain" in value for value in combined):
        failure_class = "invalid_chain"
    elif any("network_disallowed" in value for value in combined):
        failure_class = "network_disallowed"
    elif any("credential_disallowed" in value for value in combined):
        failure_class = "credential_disallowed"
    elif any("live_remote_disallowed" in value or "live provider" in value for value in combined):
        failure_class = "live_remote_disallowed"
    elif any("transient_io" in value or "file_busy" in value for value in combined):
        failure_class = "transient_io_error"
    elif any("environment_error" in value for value in combined):
        failure_class = "environment_error"
    elif any("rate_limit" in value for value in combined):
        failure_class = "provider_rate_limit"
    elif any("timeout" in value for value in combined):
        failure_class = "provider_timeout"
    elif any("destination_conflict" in value for value in combined):
        failure_class = "destination_conflict"
    elif any("partial_write" in value for value in combined):
        failure_class = "destination_partial_write"
    elif any("lineage_inconsistency" in value for value in combined):
        failure_class = "lineage_inconsistency"
    elif any("registry_inconsistency" in value for value in combined):
        failure_class = "registry_inconsistency"
    elif any("corrupt" in value or "hash_mismatch" in value for value in combined):
        failure_class = "corrupt_evidence"
    elif any("missing_optional" in value for value in combined):
        failure_class = "missing_optional_evidence"
    elif any("missing" in value for value in combined):
        failure_class = "missing_required_evidence"
    elif normalized_run_status in {"partial", "failed"}:
        failure_class = "unknown_error"

    severity, retry_eligibility, retry_execution_mode, reason_code, message = _CLASS_DEFAULTS[
        failure_class
    ]
    if failure_class == "missing_optional_evidence":
        warnings.extend(sorted(set(error_codes)))
    elif failure_class != "none":
        errors.extend(sorted(set(error_codes)))
    if manifest_verification_ok is False:
        errors.append("manifest_verification_failed")
    if registry_verification_ok is False:
        errors.append("registry_verification_failed")
    if replay_deterministic_match is False:
        errors.append("replay_deterministic_mismatch")

    material = {
        "workflow_run_id": workflow_run_id,
        "workflow_id": workflow_id,
        "status": normalized_run_status,
        "failure_class": failure_class,
        "severity": severity,
        "retry_eligibility": retry_eligibility,
        "retry_execution_mode": retry_execution_mode,
        "reason_code": reason_code,
        "stage_ids": stage_ids,
        "error_codes": sorted(set(error_codes)),
        "error_messages": sorted(set(error_messages)),
        "manifest_verification_ok": manifest_verification_ok,
        "registry_verification_ok": registry_verification_ok,
        "replay_deterministic_match": replay_deterministic_match,
        "metadata": None if metadata is None else dict(metadata),
    }
    classification: FailureClassificationV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "classification_id": _deterministic_id("classification", material),
        "workflow_run_id": workflow_run_id,
        "workflow_id": workflow_id,
        "status": cast(Literal["success", "failed", "partial", "unknown"], normalized_run_status),
        "failure_class": failure_class,
        "severity": cast("Any", severity),
        "retry_eligibility": cast("Any", retry_eligibility),
        "retry_execution_mode": cast("Any", retry_execution_mode),
        "reason_code": reason_code,
        "message": message,
        "evidence_refs": [],
        "stage_ids": stage_ids,
        "warnings": sorted(set(warnings)),
        "errors": sorted(set(errors)),
    }
    if metadata is not None:
        classification["metadata"] = dict(metadata)
    return validate_failure_classification_v1(classification)


def decide_retry_eligibility_v1(
    *,
    classification: FailureClassificationV1,
    policy: RetryPolicyV1,
) -> RetryEligibilityDecisionV1:
    validated_classification = validate_failure_classification_v1(classification)
    validated_policy = validate_retry_policy_v1(policy)
    failure_class = validated_classification["failure_class"]

    eligibility = validated_classification["retry_eligibility"]
    execution_mode = validated_classification["retry_execution_mode"]
    eligible = eligibility == "retry_allowed_future_only"
    blocked_reasons: list[str] = []

    if failure_class == "none":
        eligible = False
        eligibility = "not_needed"
        execution_mode = "none"
    elif failure_class in {"network_disallowed", "credential_disallowed", "live_remote_disallowed"}:
        eligible = False
        eligibility = "retry_blocked"
        execution_mode = "decision_only"
        blocked_reasons.append(failure_class)
    elif failure_class in validated_policy["non_retryable_failure_classes"]:
        eligible = False
        eligibility = "not_retryable"
        execution_mode = "none"
    elif failure_class in validated_policy["manual_review_failure_classes"]:
        eligible = False
        eligibility = "manual_review_required"
        execution_mode = "future_manual_retry"
    elif failure_class in validated_policy["retryable_failure_classes"]:
        eligible = True
        eligibility = "retry_allowed_future_only"
        execution_mode = (
            "future_controlled_retry"
            if failure_class in {"transient_io_error", "missing_optional_evidence"}
            else "future_manual_retry"
        )

    material = {
        "workflow_run_id": validated_classification["workflow_run_id"],
        "workflow_id": validated_classification["workflow_id"],
        "failure_class": failure_class,
        "eligibility": eligibility,
        "execution_mode": execution_mode,
        "policy_id": validated_policy["policy_id"],
    }
    return validate_retry_eligibility_decision_v1(
        {
            "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
            "decision_id": _deterministic_id("decision", material),
            "workflow_run_id": validated_classification["workflow_run_id"],
            "workflow_id": validated_classification["workflow_id"],
            "eligible": eligible,
            "eligibility": eligibility,
            "execution_mode": execution_mode,
            "failure_class": failure_class,
            "reason_code": validated_classification["reason_code"],
            "message": validated_classification["message"],
            "blocked_reasons": blocked_reasons,
            "warnings": validated_classification["warnings"],
            "errors": validated_classification["errors"],
        }
    )


def build_retry_plan_sha256_v1(
    *,
    plan: RetryPlanV1,
) -> str:
    validated_plan = validate_retry_plan_v1(plan)
    material = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "plan_id": validated_plan["plan_id"],
        "workflow_run_id": validated_plan["workflow_run_id"],
        "workflow_id": validated_plan["workflow_id"],
        "policy_id": validated_plan["policy_id"],
        "classification_id": validated_plan["classification_id"],
        "decision_id": validated_plan["decision_id"],
        "execution_allowed_now": validated_plan["execution_allowed_now"],
        "plan_mode": validated_plan["plan_mode"],
        "steps": validated_plan["steps"],
        "warnings": validated_plan["warnings"],
        "errors": validated_plan["errors"],
        "metadata": validated_plan.get("metadata"),
    }
    return _sha256_text(_canonical_json_text(material))


def build_retry_plan_v1(
    *,
    classification: FailureClassificationV1,
    decision: RetryEligibilityDecisionV1,
    policy: RetryPolicyV1,
) -> RetryPlanV1:
    validated_classification = validate_failure_classification_v1(classification)
    validated_decision = validate_retry_eligibility_decision_v1(decision)
    validated_policy = validate_retry_policy_v1(policy)

    failed_stage_id = (
        validated_classification["stage_ids"][0] if validated_classification["stage_ids"] else None
    )
    action = "none"
    if validated_decision["eligibility"] == "manual_review_required":
        action = "manual_review"
    elif validated_decision["eligibility"] == "retry_allowed_future_only":
        if validated_classification["failure_class"] == "missing_required_evidence":
            action = "future_resume"
        elif validated_classification["failure_class"] == "replay_mismatch":
            action = "manual_review"
        elif failed_stage_id is not None:
            action = "future_full_run_retry"
        else:
            action = "future_replay"

    step: RetryPlanStepV1 = validate_retry_plan_step_v1(
        {
            "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
            "step_id": _deterministic_id(
                "retry_step",
                {
                    "workflow_run_id": validated_classification["workflow_run_id"],
                    "action": action,
                    "stage_id": failed_stage_id,
                },
            ),
            "stage_id": failed_stage_id,
            "action": action,
            "execution_allowed_now": False,
            "reason_code": validated_decision["reason_code"],
            "message": validated_decision["message"],
        }
    )
    plan_base: RetryPlanV1 = {
        "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
        "plan_id": _deterministic_id(
            "retry_plan",
            {
                "workflow_run_id": validated_classification["workflow_run_id"],
                "classification_id": validated_classification["classification_id"],
                "decision_id": validated_decision["decision_id"],
                "policy_id": validated_policy["policy_id"],
            },
        ),
        "workflow_run_id": validated_classification["workflow_run_id"],
        "workflow_id": validated_classification["workflow_id"],
        "policy_id": validated_policy["policy_id"],
        "classification_id": validated_classification["classification_id"],
        "decision_id": validated_decision["decision_id"],
        "execution_allowed_now": False,
        "plan_mode": "classification_only",
        "steps": [step],
        "plan_sha256": "0" * 64,
        "warnings": validated_decision["warnings"],
        "errors": validated_decision["errors"],
    }
    plan_base["plan_sha256"] = build_retry_plan_sha256_v1(plan=plan_base)
    return validate_retry_plan_v1(plan_base)


def verify_retry_plan_v1(
    *,
    classification: FailureClassificationV1,
    decision: RetryEligibilityDecisionV1,
    policy: RetryPolicyV1,
    plan: RetryPlanV1,
) -> FailureRetryVerificationV1:
    validated_classification = validate_failure_classification_v1(classification)
    validated_decision = validate_retry_eligibility_decision_v1(decision)
    validated_policy = validate_retry_policy_v1(policy)
    validated_plan = validate_retry_plan_v1(plan)

    warnings: list[str] = []
    errors: list[str] = []
    plan_hash_ok = validated_plan["plan_sha256"] == build_retry_plan_sha256_v1(plan=validated_plan)
    no_execution_enabled = (
        validated_plan["execution_allowed_now"] is False
        and validated_plan["plan_mode"] == "classification_only"
        and validated_policy["allow_retry_execution"] is False
        and validated_policy["allow_partial_resume_execution"] is False
        and all(step["execution_allowed_now"] is False for step in validated_plan["steps"])
    )
    policy_consistent = (
        validated_decision["workflow_run_id"] == validated_classification["workflow_run_id"]
        and validated_plan["workflow_run_id"] == validated_classification["workflow_run_id"]
        and validated_decision["failure_class"] == validated_classification["failure_class"]
        and validated_plan["policy_id"] == validated_policy["policy_id"]
        and validated_plan["classification_id"] == validated_classification["classification_id"]
        and validated_plan["decision_id"] == validated_decision["decision_id"]
    )
    evidence_refs_ok = True
    evidence_ids = [item["evidence_id"] for item in validated_classification["evidence_refs"]]
    if len(evidence_ids) != len(set(evidence_ids)):
        evidence_refs_ok = False
        errors.append("duplicate_evidence_refs")

    if not plan_hash_ok:
        errors.append("retry_plan_hash_mismatch")
    if not no_execution_enabled:
        errors.append("retry_plan_execution_enabled")
    if not policy_consistent:
        errors.append("retry_plan_policy_inconsistent")
    if not evidence_refs_ok:
        errors.append("retry_plan_evidence_invalid")

    return validate_failure_retry_verification_v1(
        {
            "schema_version": FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,
            "request_id": validated_decision["decision_id"],
            "workflow_id": validated_classification["workflow_id"],
            "ok": plan_hash_ok and no_execution_enabled and policy_consistent and evidence_refs_ok,
            "classification_present": True,
            "retry_decision_present": True,
            "retry_plan_present": True,
            "plan_hash_ok": plan_hash_ok,
            "no_execution_enabled": no_execution_enabled,
            "policy_consistent": policy_consistent,
            "evidence_refs_ok": evidence_refs_ok,
            "warnings": warnings,
            "errors": errors,
        }
    )


__all__ = [
    "default_retry_policy_v1",
    "classify_failure_from_signals_v1",
    "decide_retry_eligibility_v1",
    "build_retry_plan_v1",
    "build_retry_plan_sha256_v1",
    "verify_retry_plan_v1",
]
