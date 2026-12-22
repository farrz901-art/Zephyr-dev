from __future__ import annotations

from pathlib import Path

import pytest
from tools import p6k_pipe6_failure_retry_classification_audit as audit_mod

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_pipe6_audit_report_fields() -> None:
    report = audit_mod.build_report()

    assert report["failure_retry_contracts_added"] is True
    assert report["failure_retry_policy_added"] is True
    assert report["failure_retry_store_added"] is True
    assert report["failure_retry_classifier_added"] is True
    assert report["success_run_no_retry_needed_ok"] is True
    assert report["contract_validation_not_retryable_ok"] is True
    assert report["missing_required_evidence_blocked_ok"] is True
    assert report["corrupt_evidence_classified_ok"] is True
    assert report["replay_mismatch_manual_review_ok"] is True
    assert report["network_credentials_live_flags_rejected"] is True
    assert report["transient_io_future_only_ok"] is True
    assert report["provider_destination_reserved_no_live_retry_ok"] is True
    assert report["registry_inconsistency_classified_ok"] is True
    assert report["retry_plan_verification_ok"] is True
    assert report["failure_classification_written"] is True
    assert report["retry_decision_written"] is True
    assert report["retry_plan_written"] is True
    assert report["deterministic_repeat_ok"] is True


def test_pipe6_audit_main_writes_report_and_optional_artifacts(tmp_path: Path) -> None:
    report_path = tmp_path / "pipe6_report.json"
    out_dir = tmp_path / "pipe6_artifacts"

    exit_code = audit_mod.main(["--out", str(report_path), "--out-dir", str(out_dir)])

    assert exit_code == 0
    assert report_path.exists()
    assert (out_dir / "classification_success" / "failure_classification.json").exists()
