from __future__ import annotations

import json
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    MINIMAL_WORKFLOW_RUN_KIND,
    MINIMAL_WORKFLOW_RUNTIME_SCHEMA_VERSION,
    MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION,
    canonical_minimal_workflow_run_json_v1,
    compute_minimal_workflow_run_sha256_v1,
    validate_minimal_workflow_run_v1,
    validate_minimal_workflow_step_result_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _step(
    *,
    step_id: str,
    step_kind: str,
    flow_kind: str | None = None,
    status: str = "succeeded",
    depends_on: list[str] | None = None,
    artifact_refs: list[str] | None = None,
    evidence_refs: list[str] | None = None,
    errors: list[str] | None = None,
) -> dict[str, object]:
    return {
        "schema_version": MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION,
        "step_id": step_id,
        "step_kind": step_kind,
        "flow_kind": flow_kind,
        "status": status,
        "depends_on": depends_on or [],
        "input_refs": [],
        "output_refs": [f"{step_id}:output"],
        "artifact_refs": artifact_refs or [],
        "evidence_refs": evidence_refs or [],
        "output_policy": "minimal",
        "failure_policy": "stop",
        "warnings": [],
        "errors": errors or [],
    }


def _run() -> dict[str, object]:
    return {
        "schema_version": MINIMAL_WORKFLOW_RUNTIME_SCHEMA_VERSION,
        "run_kind": MINIMAL_WORKFLOW_RUN_KIND,
        "workflow_id": "wf-p1-g02",
        "workflow_run_id": "run-p1-g02",
        "task_id": "task-p1-g02",
        "status": "succeeded",
        "profile": "minimal",
        "artifact_manifest_ref": "artifact_manifest.json",
        "evidence_graph_ref": None,
        "steps": [
            _step(step_id="source", step_kind="source"),
            _step(step_id="route", step_kind="route", depends_on=["source"]),
            _step(
                step_id="uns",
                step_kind="uns",
                flow_kind="uns",
                depends_on=["route"],
                artifact_refs=["artifact_public_elements"],
            ),
            _step(
                step_id="it",
                step_kind="it",
                flow_kind="it",
                depends_on=["route"],
                artifact_refs=["artifact_read_result"],
            ),
            _step(
                step_id="deliver",
                step_kind="deliver",
                depends_on=["uns", "it"],
                evidence_refs=["artifact_delivery_receipt"],
            ),
        ],
        "workflow_run_sha256": None,
        "created_at_utc": "2026-06-25T00:00:00Z",
        "completed_at_utc": "2026-06-25T00:00:01Z",
        "metadata": {"engine": "none"},
    }


def test_minimal_workflow_runtime_validates_local_step_vocabulary() -> None:
    run = validate_minimal_workflow_run_v1(_run())

    assert [step["step_kind"] for step in run["steps"]] == [
        "source",
        "route",
        "uns",
        "it",
        "deliver",
    ]
    assert run["artifact_manifest_ref"] == "artifact_manifest.json"
    assert run["evidence_graph_ref"] is None


def test_minimal_workflow_runtime_canonical_hash_is_deterministic() -> None:
    run_a = validate_minimal_workflow_run_v1(_run())
    run_b = validate_minimal_workflow_run_v1(_run())
    run_a["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(run_a)
    run_b["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(run_b)

    canonical_a = canonical_minimal_workflow_run_json_v1(cast("dict[str, object]", run_a))
    canonical_b = canonical_minimal_workflow_run_json_v1(cast("dict[str, object]", run_b))
    restored = validate_minimal_workflow_run_v1(cast("dict[str, object]", json.loads(canonical_a)))

    assert canonical_a == canonical_b
    assert canonical_a.endswith("\n")
    assert restored["workflow_run_sha256"] == run_a["workflow_run_sha256"]


def test_minimal_workflow_runtime_rejects_invalid_step_flow_kind() -> None:
    with pytest.raises(ValueError, match="matching flow_kind"):
        validate_minimal_workflow_step_result_v1(_step(step_id="uns", step_kind="uns"))

    with pytest.raises(ValueError, match="match UNS/IT"):
        validate_minimal_workflow_step_result_v1(
            _step(step_id="route", step_kind="route", flow_kind="uns")
        )

    with pytest.raises(ValueError, match="match"):
        validate_minimal_workflow_step_result_v1(
            _step(step_id="it", step_kind="it", flow_kind="uns")
        )


def test_minimal_workflow_runtime_rejects_duplicate_and_unknown_dependencies() -> None:
    duplicate = _run()
    steps = cast("list[dict[str, object]]", duplicate["steps"])
    steps[1]["step_id"] = steps[0]["step_id"]
    with pytest.raises(ValueError, match="unique"):
        validate_minimal_workflow_run_v1(duplicate)

    unknown_dep = _run()
    cast("list[dict[str, object]]", unknown_dep["steps"])[1]["depends_on"] = ["missing"]
    with pytest.raises(ValueError, match="known steps"):
        validate_minimal_workflow_run_v1(unknown_dep)


def test_minimal_workflow_runtime_rejects_successful_run_with_failed_step() -> None:
    failed = _run()
    failed_step = cast("list[dict[str, object]]", failed["steps"])[2]
    failed_step["status"] = "failed"
    failed_step["errors"] = ["parser_failed"]
    with pytest.raises(ValueError, match="Succeeded"):
        validate_minimal_workflow_run_v1(failed)

    failed["status"] = "failed"
    restored = validate_minimal_workflow_run_v1(failed)
    assert restored["status"] == "failed"
