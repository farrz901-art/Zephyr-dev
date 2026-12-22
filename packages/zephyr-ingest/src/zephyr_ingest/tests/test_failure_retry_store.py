from __future__ import annotations

from pathlib import Path

import pytest

from zephyr_core.contracts.v2 import (
    build_retry_plan_v1,
    classify_failure_from_signals_v1,
    decide_retry_eligibility_v1,
    default_retry_policy_v1,
)
from zephyr_ingest.workflow.failure_retry_store import (
    read_failure_classification_v1,
    read_retry_decision_v1,
    read_retry_plan_v1,
    verify_failure_retry_files_v1,
    write_failure_classification_v1,
    write_retry_decision_v1,
    write_retry_plan_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_failure_retry_store_round_trip_and_verify(tmp_path: Path) -> None:
    policy = default_retry_policy_v1()
    classification = classify_failure_from_signals_v1(
        workflow_run_id="wf_run_store",
        workflow_id="wf_store",
        run_status="failed",
        stage_statuses=[{"stage_id": "stage_store", "status": "failed"}],
        error_codes=["transient_io_error"],
        error_messages=["temporary file_busy condition"],
        manifest_verification_ok=True,
        registry_verification_ok=None,
        replay_deterministic_match=None,
    )
    decision = decide_retry_eligibility_v1(classification=classification, policy=policy)
    plan = build_retry_plan_v1(
        classification=classification,
        decision=decision,
        policy=policy,
    )

    classification_ref = write_failure_classification_v1(
        classification=classification,
        output_dir=tmp_path,
    )
    decision_ref = write_retry_decision_v1(decision=decision, output_dir=tmp_path)
    plan_ref = write_retry_plan_v1(plan=plan, output_dir=tmp_path)
    stored_classification = read_failure_classification_v1(output_dir=tmp_path)
    stored_decision = read_retry_decision_v1(output_dir=tmp_path)
    stored_plan = read_retry_plan_v1(output_dir=tmp_path)
    verification = verify_failure_retry_files_v1(output_dir=tmp_path)

    assert classification_ref["artifact_kind"] == "failure_classification"
    assert decision_ref["artifact_kind"] == "retry_decision"
    assert plan_ref["artifact_kind"] == "retry_plan"
    assert stored_classification["classification_id"] == classification["classification_id"]
    assert stored_decision["decision_id"] == decision["decision_id"]
    assert stored_plan["plan_sha256"] == plan["plan_sha256"]
    assert verification["ok"] is True
