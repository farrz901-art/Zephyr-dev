from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    build_retry_plan_v1,
    classify_failure_from_signals_v1,
    decide_retry_eligibility_v1,
    default_retry_policy_v1,
    verify_retry_plan_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_failure_retry_policy_classifies_contract_validation_as_not_retryable() -> None:
    classification = classify_failure_from_signals_v1(
        workflow_run_id="wf_run_contract",
        workflow_id="wf_contract",
        run_status="failed",
        stage_statuses=[{"stage_id": "stage_a", "status": "failed"}],
        error_codes=["contract_validation_error"],
        error_messages=["contract validation failed"],
        manifest_verification_ok=True,
        registry_verification_ok=None,
        replay_deterministic_match=None,
    )
    decision = decide_retry_eligibility_v1(
        classification=classification,
        policy=default_retry_policy_v1(),
    )

    assert classification["failure_class"] == "contract_validation_error"
    assert decision["eligibility"] == "not_retryable"
    assert decision["execution_mode"] == "none"


def test_failure_retry_policy_classifies_success_as_no_retry_needed() -> None:
    classification = classify_failure_from_signals_v1(
        workflow_run_id="wf_run_success",
        workflow_id="wf_success",
        run_status="success",
        stage_statuses=[{"stage_id": "stage_ok", "status": "success"}],
        error_codes=[],
        error_messages=[],
        manifest_verification_ok=True,
        registry_verification_ok=True,
        replay_deterministic_match=None,
    )
    decision = decide_retry_eligibility_v1(
        classification=classification,
        policy=default_retry_policy_v1(),
    )

    assert classification["failure_class"] == "none"
    assert classification["severity"] == "none"
    assert decision["eligibility"] == "not_needed"
    assert decision["execution_mode"] == "none"


def test_failure_retry_policy_classifies_transient_and_provider_failures_as_future_only() -> None:
    transient = classify_failure_from_signals_v1(
        workflow_run_id="wf_run_io",
        workflow_id="wf_io",
        run_status="failed",
        stage_statuses=[{"stage_id": "stage_io", "status": "failed"}],
        error_codes=["transient_io_error"],
        error_messages=["temporary file_busy condition"],
        manifest_verification_ok=True,
        registry_verification_ok=None,
        replay_deterministic_match=None,
    )
    provider = classify_failure_from_signals_v1(
        workflow_run_id="wf_run_provider",
        workflow_id="wf_provider",
        run_status="failed",
        stage_statuses=[],
        error_codes=["provider_timeout"],
        error_messages=["provider timeout"],
        manifest_verification_ok=True,
        registry_verification_ok=None,
        replay_deterministic_match=None,
    )
    transient_decision = decide_retry_eligibility_v1(
        classification=transient,
        policy=default_retry_policy_v1(),
    )
    provider_decision = decide_retry_eligibility_v1(
        classification=provider,
        policy=default_retry_policy_v1(),
    )

    assert transient["failure_class"] == "transient_io_error"
    assert transient_decision["eligibility"] == "retry_allowed_future_only"
    assert transient_decision["execution_mode"] == "future_controlled_retry"
    assert provider["failure_class"] == "provider_timeout"
    assert provider_decision["eligibility"] == "retry_allowed_future_only"
    assert provider_decision["execution_mode"] == "future_manual_retry"


def test_failure_retry_policy_classifies_destination_partial_write_as_manual_review() -> None:
    classification = classify_failure_from_signals_v1(
        workflow_run_id="wf_run_destination",
        workflow_id="wf_destination",
        run_status="failed",
        stage_statuses=[{"stage_id": "stage_delivery", "status": "failed"}],
        error_codes=["destination_partial_write"],
        error_messages=["destination partial write detected"],
        manifest_verification_ok=True,
        registry_verification_ok=None,
        replay_deterministic_match=None,
    )
    decision = decide_retry_eligibility_v1(
        classification=classification,
        policy=default_retry_policy_v1(),
    )

    assert classification["failure_class"] == "destination_partial_write"
    assert decision["eligibility"] == "manual_review_required"
    assert decision["execution_mode"] == "future_manual_retry"


def test_failure_retry_policy_handles_replay_mismatch_and_verifies_plan() -> None:
    policy = default_retry_policy_v1()
    classification = classify_failure_from_signals_v1(
        workflow_run_id="wf_run_replay",
        workflow_id="wf_replay",
        run_status="failed",
        stage_statuses=[{"stage_id": "stage_replay", "status": "failed"}],
        error_codes=[],
        error_messages=[],
        manifest_verification_ok=True,
        registry_verification_ok=True,
        replay_deterministic_match=False,
    )
    decision = decide_retry_eligibility_v1(classification=classification, policy=policy)
    plan = build_retry_plan_v1(
        classification=classification,
        decision=decision,
        policy=policy,
    )
    verification = verify_retry_plan_v1(
        classification=classification,
        decision=decision,
        policy=policy,
        plan=plan,
    )

    assert classification["failure_class"] == "replay_mismatch"
    assert decision["eligibility"] == "manual_review_required"
    assert plan["execution_allowed_now"] is False
    assert plan["steps"][0]["execution_allowed_now"] is False
    assert verification["ok"] is True
    assert verification["plan_hash_ok"] is True
