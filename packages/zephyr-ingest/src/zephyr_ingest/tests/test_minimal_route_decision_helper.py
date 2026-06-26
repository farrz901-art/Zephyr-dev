from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.route_decision as route_decision_module
from zephyr_core.contracts.v2.route_decision import (
    compute_minimal_route_decision_sha256_v1,
    validate_minimal_route_decision_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MinimalWorkflowStepResultBuildSpecV1,
    build_minimal_workflow_step_result_v1,
)
from zephyr_ingest._internal.route_decision import (
    MINIMAL_ROUTE_DECISION_FILENAME,
    MinimalRouteDecisionBuildSpecV1,
    build_minimal_route_decision_for_local_spine_v1,
    build_route_step_result_for_minimal_route_decision_v1,
    write_minimal_route_decision_for_local_spine_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_uri": "local_json_file://customers.json",
        "source_sha256": "1" * 64,
        "source_id": "source.local_json.customers",
        "source_kind": "filesystem",
    }


def _selected_spec() -> MinimalRouteDecisionBuildSpecV1:
    return MinimalRouteDecisionBuildSpecV1(
        run_id="run-p1-g04",
        task_id="task-p1-g04",
        workflow_id="workflow-p1",
        workflow_run_id="workflow-run-p1",
        decision_status="selected",
        selected_flow_kind="it",
        candidate_flow_kinds=("it", "uns"),
        decision_reason="local json source contract selects it local flow",
        route_runtime_available=True,
        source_ref="source.local_json.customers",
        source_identity_ref="source_identity.customers",
        source_identity_sha256="2" * 64,
        artifact_manifest_ref="artifact_manifest.json",
        input_refs=("source_identity.customers",),
        evidence_refs=("artifact_manifest.json",),
        created_at_utc="2026-06-25T00:00:00Z",
        metadata={"profile": "minimal"},
    )


def _unavailable_spec() -> MinimalRouteDecisionBuildSpecV1:
    return MinimalRouteDecisionBuildSpecV1(
        run_id="run-p1-g04",
        task_id="task-p1-g04",
        decision_status="unavailable",
        selected_flow_kind=None,
        candidate_flow_kinds=("it", "uns"),
        decision_reason="route decision unavailable in local fixture",
        route_runtime_available=False,
        created_at_utc="2026-06-25T00:00:00Z",
    )


def test_writes_route_decision_min_json(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"

    path = write_minimal_route_decision_for_local_spine_v1(
        out_dir=out_dir,
        spec=_selected_spec(),
    )

    assert path == out_dir / MINIMAL_ROUTE_DECISION_FILENAME
    payload = validate_minimal_route_decision_v1(
        cast("dict[str, object]", json.loads(path.read_text(encoding="utf-8")))
    )
    assert payload["decision_status"] == "selected"
    assert payload["selected_flow_kind"] == "it"
    assert payload["route_decision_sha256"] == compute_minimal_route_decision_sha256_v1(payload)


def test_route_decision_sha_is_deterministic() -> None:
    decision_a = build_minimal_route_decision_for_local_spine_v1(_selected_spec())
    decision_b = build_minimal_route_decision_for_local_spine_v1(_selected_spec())

    assert decision_a["route_decision_id"] == decision_b["route_decision_id"]
    assert decision_a["route_decision_sha256"] == decision_b["route_decision_sha256"]


def test_registers_route_decision_in_artifact_manifest(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    route_path = write_minimal_route_decision_for_local_spine_v1(
        out_dir=out_dir,
        spec=_selected_spec(),
    )
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g04",
        task_id="task-p1-g04",
        profile="minimal",
        flow_kind="it",
        source_ref=_source_ref(),
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=route_path,
                artifact_kind="route_decision",
                visibility="operator",
                producer="zephyr-ingest",
                media_type="application/json",
            )
        ],
        created_at_utc="2026-06-25T00:00:00Z",
    )

    manifest = cast("dict[str, object]", json.loads(manifest_path.read_text(encoding="utf-8")))
    artifacts = cast("list[dict[str, object]]", manifest["artifacts"])
    assert artifacts[0]["artifact_kind"] == "route_decision"
    assert artifacts[0]["visibility"] == "operator"
    assert artifacts[0]["relative_path"] == MINIMAL_ROUTE_DECISION_FILENAME


def test_builds_succeeded_route_step_from_valid_route_decision_artifact() -> None:
    decision = build_minimal_route_decision_for_local_spine_v1(_selected_spec())

    step = build_route_step_result_for_minimal_route_decision_v1(
        route_decision=decision,
        route_decision_artifact_ref="artifact_route_decision",
    )

    assert step["step_kind"] == "route"
    assert step["status"] == "succeeded"
    assert step["artifact_refs"] == ["artifact_route_decision"]
    metadata = step.get("metadata")
    assert metadata is not None
    assert metadata["route_runtime_available"] is True
    assert metadata["route_decision_id"] == decision["route_decision_id"]
    assert metadata["route_decision_ref"] == "artifact_route_decision"


def test_rejects_unavailable_route_decision_for_succeeded_route_step() -> None:
    decision = build_minimal_route_decision_for_local_spine_v1(_unavailable_spec())

    with pytest.raises(ValueError, match="selected available"):
        build_route_step_result_for_minimal_route_decision_v1(
            route_decision=decision,
            route_decision_artifact_ref="artifact_route_decision",
        )


def test_rejects_missing_route_decision_artifact_ref() -> None:
    decision = build_minimal_route_decision_for_local_spine_v1(_selected_spec())

    with pytest.raises(ValueError, match="artifact ref"):
        build_route_step_result_for_minimal_route_decision_v1(
            route_decision=decision,
            route_decision_artifact_ref="",
        )


def test_default_minimal_workflow_route_step_still_skipped_without_route_decision() -> None:
    step = build_minimal_workflow_step_result_v1(
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="route",
            step_kind="route",
            depends_on=("source",),
        )
    )

    assert step["status"] == "skipped"
    assert step["warnings"] == ["route_decision_runtime_not_available_before_P1_G04"]


def test_helper_is_not_runner_or_engine_wiring() -> None:
    source = inspect.getsource(route_decision_module)
    forbidden_refs = (
        "zephyr_ingest.runner",
        "process_task",
        "queue_backend",
        "worker_runtime",
        "uns_stream",
        "it_stream",
        "destinations",
    )

    assert not any(ref in source for ref in forbidden_refs)
