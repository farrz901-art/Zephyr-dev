from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import (
    FailureClassificationV1,
    FailureRetryVerificationV1,
    RetryEligibilityDecisionV1,
    RetryPlanV1,
    default_retry_policy_v1,
    validate_failure_classification_v1,
    validate_failure_retry_verification_v1,
    validate_module_artifact_ref_v1,
    validate_retry_eligibility_decision_v1,
    validate_retry_plan_v1,
    verify_retry_plan_v1,
)
from zephyr_core.contracts.v2.controlled_workflow_runner_contracts import (
    canonical_controlled_workflow_json_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
)


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(content, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _write_json(path: Path, payload: object) -> None:
    _atomic_write_text(path, canonical_controlled_workflow_json_v1(payload, pretty=True))


def _read_json(path: Path) -> Mapping[str, object]:
    return cast("Mapping[str, object]", json.loads(path.read_text(encoding="utf-8")))


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _artifact_ref_for_path(
    *,
    artifact_kind: str,
    artifact_id: str,
    path: Path,
    metadata: Mapping[str, Any] | None = None,
) -> ModuleArtifactRefV1:
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "path": str(path.resolve()),
        "sha256": _sha256_path(path),
        "size_bytes": path.stat().st_size,
        "media_type": "application/json",
    }
    if metadata is not None:
        artifact_ref["metadata"] = dict(metadata)
    return validate_module_artifact_ref_v1(artifact_ref)


def write_failure_classification_v1(
    *,
    classification: FailureClassificationV1,
    output_dir: str | Path,
) -> ModuleArtifactRefV1:
    validated = validate_failure_classification_v1(classification)
    path = Path(output_dir) / "failure_classification.json"
    _write_json(path, validated)
    return _artifact_ref_for_path(
        artifact_kind="failure_classification",
        artifact_id=f"{validated['classification_id']}_artifact",
        path=path,
        metadata={"role": "failure_classification"},
    )


def read_failure_classification_v1(
    *,
    output_dir: str | Path,
) -> FailureClassificationV1:
    return validate_failure_classification_v1(
        _read_json(Path(output_dir) / "failure_classification.json")
    )


def write_retry_decision_v1(
    *,
    decision: RetryEligibilityDecisionV1,
    output_dir: str | Path,
) -> ModuleArtifactRefV1:
    validated = validate_retry_eligibility_decision_v1(decision)
    path = Path(output_dir) / "retry_decision.json"
    _write_json(path, validated)
    return _artifact_ref_for_path(
        artifact_kind="retry_decision",
        artifact_id=f"{validated['decision_id']}_artifact",
        path=path,
        metadata={"role": "retry_decision"},
    )


def read_retry_decision_v1(
    *,
    output_dir: str | Path,
) -> RetryEligibilityDecisionV1:
    return validate_retry_eligibility_decision_v1(
        _read_json(Path(output_dir) / "retry_decision.json")
    )


def write_retry_plan_v1(
    *,
    plan: RetryPlanV1,
    output_dir: str | Path,
) -> ModuleArtifactRefV1:
    validated = validate_retry_plan_v1(plan)
    path = Path(output_dir) / "retry_plan.json"
    _write_json(path, validated)
    return _artifact_ref_for_path(
        artifact_kind="retry_plan",
        artifact_id=f"{validated['plan_id']}_artifact",
        path=path,
        metadata={"role": "retry_plan"},
    )


def read_retry_plan_v1(
    *,
    output_dir: str | Path,
) -> RetryPlanV1:
    return validate_retry_plan_v1(_read_json(Path(output_dir) / "retry_plan.json"))


def verify_failure_retry_files_v1(
    *,
    output_dir: str | Path,
) -> FailureRetryVerificationV1:
    root = Path(output_dir)
    classification_path = root / "failure_classification.json"
    decision_path = root / "retry_decision.json"
    plan_path = root / "retry_plan.json"
    classification_present = classification_path.exists()
    retry_decision_present = decision_path.exists()
    retry_plan_present = plan_path.exists()

    if not classification_present or not retry_decision_present or not retry_plan_present:
        return validate_failure_retry_verification_v1(
            {
                "schema_version": 1,
                "request_id": "missing_failure_retry_files",
                "workflow_id": "missing_workflow",
                "ok": False,
                "classification_present": classification_present,
                "retry_decision_present": retry_decision_present,
                "retry_plan_present": retry_plan_present,
                "plan_hash_ok": False,
                "no_execution_enabled": False,
                "policy_consistent": False,
                "evidence_refs_ok": False,
                "warnings": [],
                "errors": ["missing_failure_retry_output_files"],
            }
        )

    classification = read_failure_classification_v1(output_dir=root)
    decision = read_retry_decision_v1(output_dir=root)
    plan = read_retry_plan_v1(output_dir=root)
    policy = default_retry_policy_v1(policy_id=plan["policy_id"])
    verification = verify_retry_plan_v1(
        classification=classification,
        decision=decision,
        policy=policy,
        plan=plan,
    )
    return validate_failure_retry_verification_v1(
        {
            "schema_version": 1,
            "request_id": verification["request_id"],
            "workflow_id": verification["workflow_id"],
            "ok": verification["ok"],
            "classification_present": True,
            "retry_decision_present": True,
            "retry_plan_present": True,
            "plan_hash_ok": verification["plan_hash_ok"],
            "no_execution_enabled": verification["no_execution_enabled"],
            "policy_consistent": verification["policy_consistent"],
            "evidence_refs_ok": verification["evidence_refs_ok"],
            "warnings": verification["warnings"],
            "errors": verification["errors"],
        }
    )


__all__ = [
    "write_failure_classification_v1",
    "read_failure_classification_v1",
    "write_retry_decision_v1",
    "read_retry_decision_v1",
    "write_retry_plan_v1",
    "read_retry_plan_v1",
    "verify_failure_retry_files_v1",
]
