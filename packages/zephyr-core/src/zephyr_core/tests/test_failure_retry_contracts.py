from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    validate_failure_retry_classification_request_v1,
    validate_retry_plan_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_failure_retry_contracts_reject_live_flags_and_execution_enabled() -> None:
    request = validate_failure_retry_classification_request_v1(
        {
            "schema_version": 1,
            "request_id": "request_demo",
            "workflow_id": "wf_demo",
            "run_dir": "runs/demo",
            "registry_dir": None,
            "output_dir": "out/demo",
            "allow_missing_registry": True,
            "allow_network": False,
            "allow_credentials": False,
            "allow_live_remote": False,
        }
    )

    assert request["request_id"] == "request_demo"

    with pytest.raises(ValueError, match="not allowed"):
        validate_failure_retry_classification_request_v1({**request, "allow_network": True})

    with pytest.raises(ValueError, match="execution_allowed_now must be false"):
        validate_retry_plan_v1(
            {
                "schema_version": 1,
                "plan_id": "plan_demo",
                "workflow_run_id": "wf_run_demo",
                "workflow_id": "wf_demo",
                "policy_id": "policy_demo",
                "classification_id": "classification_demo",
                "decision_id": "decision_demo",
                "execution_allowed_now": True,
                "plan_mode": "classification_only",
                "steps": [
                    {
                        "schema_version": 1,
                        "step_id": "step_demo",
                        "stage_id": None,
                        "action": "manual_review",
                        "execution_allowed_now": False,
                        "reason_code": None,
                        "message": "manual review",
                    }
                ],
                "plan_sha256": "1" * 64,
                "warnings": [],
                "errors": [],
            }
        )
