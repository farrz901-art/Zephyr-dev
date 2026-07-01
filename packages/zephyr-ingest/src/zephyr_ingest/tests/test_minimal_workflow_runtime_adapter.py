from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.minimal_workflow_runtime as minimal_workflow_runtime_module
from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    MinimalWorkflowStepKindV1,
    compute_minimal_workflow_run_sha256_v1,
    validate_minimal_workflow_run_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MINIMAL_WORKFLOW_RUN_FILENAME,
    MinimalWorkflowSpecV1,
    MinimalWorkflowStepResultBuildSpecV1,
    build_minimal_workflow_run_for_local_spine_v1,
    build_minimal_workflow_run_from_spec_v1,
    build_minimal_workflow_step_result_v1,
    write_minimal_workflow_run_for_local_spine_v1,
    write_minimal_workflow_run_from_spec_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_uri": "file:///tmp/customer.json",
        "source_sha256": "1" * 64,
        "source_id": "source.local.json.customer",
        "source_kind": "local_json",
    }


def _artifact_id_by_kind(manifest: dict[str, object]) -> dict[str, str]:
    artifacts = cast("list[dict[str, object]]", manifest["artifacts"])
    return {str(artifact["artifact_kind"]): str(artifact["artifact_id"]) for artifact in artifacts}


def _write_it_artifact_manifest(out_dir: Path) -> tuple[Path, dict[str, object]]:
    run_meta = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g02"}\n')
    task = _write(out_dir / "task.json", '{"task_id":"task-p1-g02"}\n')
    route = _write(out_dir / "route_decision.min.json", '{"flow_kind":"it"}\n')
    read_result = _write(out_dir / "read_result.json", '{"records":2}\n')
    checkpoint = _write(out_dir / "checkpoint.json", '{"cursor":"2026-06-02T00:00:00Z"}\n')
    receipt = _write(out_dir / "delivery_receipt.json", '{"ok":true}\n')
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g02",
        task_id="task-p1-g02",
        flow_kind="it",
        profile="minimal",
        source_ref=_source_ref(),
        created_at_utc="2026-06-25T00:00:00Z",
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=run_meta,
                artifact_kind="run_meta",
                visibility="internal",
                producer="zephyr-ingest",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=task,
                artifact_kind="task",
                visibility="internal",
                producer="zephyr-ingest",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=route,
                artifact_kind="route_decision",
                visibility="operator",
                producer="zephyr-ingest",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=read_result,
                artifact_kind="it_read_result",
                visibility="operator",
                producer="it-stream",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=checkpoint,
                artifact_kind="it_checkpoint",
                visibility="internal",
                producer="it-stream",
            ),
            MinimalArtifactManifestBuildSpecV1(
                path=receipt,
                artifact_kind="delivery_receipt",
                visibility="evidence",
                producer="zephyr-ingest",
            ),
        ],
    )
    return manifest_path, cast(
        "dict[str, object]",
        json.loads(manifest_path.read_text(encoding="utf-8")),
    )


def test_minimal_workflow_runtime_adapter_writes_it_local_spine(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out" / "sha-local"
    manifest_path, manifest = _write_it_artifact_manifest(out_dir)
    artifact_ids = _artifact_id_by_kind(manifest)

    run_path = write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id="wf-p1-g02",
        workflow_run_id="run-p1-g02",
        task_id="task-p1-g02",
        status="succeeded",
        profile="minimal",
        artifact_manifest_path=manifest_path,
        artifact_manifest=manifest,
        created_at_utc="2026-06-25T00:00:00Z",
        completed_at_utc="2026-06-25T00:00:01Z",
        steps=[
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="source",
                step_kind="source",
                output_refs=("source.local_json",),
                artifact_refs=(artifact_ids["task"],),
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="route",
                step_kind="route",
                depends_on=("source",),
                input_refs=("source.local_json",),
                artifact_refs=(artifact_ids["route_decision"],),
                output_policy="minimal",
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="it",
                step_kind="it",
                flow_kind="it",
                depends_on=("route",),
                artifact_refs=(artifact_ids["it_read_result"], artifact_ids["it_checkpoint"]),
                output_policy="operator",
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="deliver",
                step_kind="deliver",
                depends_on=("it",),
                evidence_refs=(artifact_ids["delivery_receipt"],),
                output_policy="evidence",
            ),
        ],
    )

    assert run_path == out_dir / MINIMAL_WORKFLOW_RUN_FILENAME
    assert run_path.exists()
    assert not (out_dir / "controlled_workflow_run_spec.json").exists()
    assert not (out_dir / "controlled_workflow_manifest.json").exists()

    run = validate_minimal_workflow_run_v1(
        cast("dict[str, object]", json.loads(run_path.read_text(encoding="utf-8")))
    )
    assert [step["step_kind"] for step in run["steps"]] == ["source", "route", "it", "deliver"]
    route_step = run["steps"][1]
    assert route_step["status"] == "skipped"
    assert route_step["warnings"] == ["route_decision_runtime_not_available_before_P1_G04"]
    assert run["artifact_manifest_ref"] == "artifact_manifest.json"
    assert run["workflow_run_sha256"] == compute_minimal_workflow_run_sha256_v1(run)


def test_minimal_workflow_runtime_adapter_can_represent_uns_step(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out" / "sha-uns"
    elements = _write(out_dir / "elements.jsonl", '{"text":"hello"}\n')
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g02-uns",
        task_id="task-p1-g02-uns",
        flow_kind="uns",
        profile="minimal",
        source_ref={**_source_ref(), "source_kind": "local_text"},
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=elements,
                artifact_kind="public_elements",
                visibility="public",
                producer="uns-stream",
            )
        ],
    )
    manifest = cast(
        "dict[str, object]",
        json.loads(manifest_path.read_text(encoding="utf-8")),
    )
    artifact_ids = _artifact_id_by_kind(manifest)

    run = build_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id="wf-p1-g02-uns",
        workflow_run_id="run-p1-g02-uns",
        task_id="task-p1-g02-uns",
        status="succeeded",
        profile="minimal",
        artifact_manifest_path=manifest_path,
        artifact_manifest=manifest,
        steps=[
            MinimalWorkflowStepResultBuildSpecV1(step_id="source", step_kind="source"),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="route",
                step_kind="route",
                depends_on=("source",),
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="uns",
                step_kind="uns",
                flow_kind="uns",
                depends_on=("route",),
                artifact_refs=(artifact_ids["public_elements"],),
            ),
        ],
    )

    assert [step["step_kind"] for step in run["steps"]] == ["source", "route", "uns"]
    assert run["steps"][1]["status"] == "skipped"
    assert run["steps"][1]["warnings"] == ["route_decision_runtime_not_available_before_P1_G04"]
    assert run["steps"][2]["flow_kind"] == "uns"


def test_minimal_workflow_runtime_adapter_can_represent_delivery_step() -> None:
    step = build_minimal_workflow_step_result_v1(
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="deliver",
            step_kind="deliver",
            depends_on=("it",),
            evidence_refs=("artifact_delivery_receipt",),
            output_policy="evidence",
        )
    )

    assert step["step_kind"] == "deliver"
    assert step["depends_on"] == ["it"]
    assert step["evidence_refs"] == ["artifact_delivery_receipt"]
    assert step["output_policy"] == "evidence"


def test_minimal_workflow_spec_adapter_builds_valid_run(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out" / "sha-local"
    manifest_path, manifest = _write_it_artifact_manifest(out_dir)
    artifact_ids = _artifact_id_by_kind(manifest)
    spec = MinimalWorkflowSpecV1(
        out_dir=out_dir,
        workflow_id="wf-p1-g02",
        workflow_run_id="run-p1-g02",
        task_id="task-p1-g02",
        status="succeeded",
        profile="minimal",
        artifact_manifest_path=manifest_path,
        artifact_manifest=manifest,
        created_at_utc="2026-06-25T00:00:00Z",
        completed_at_utc="2026-06-25T00:00:01Z",
        steps=(
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="source",
                step_kind="source",
                artifact_refs=(artifact_ids["task"],),
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="route",
                step_kind="route",
                depends_on=("source",),
                artifact_refs=(artifact_ids["route_decision"],),
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="it",
                step_kind="it",
                flow_kind="it",
                depends_on=("route",),
                artifact_refs=(artifact_ids["it_read_result"], artifact_ids["it_checkpoint"]),
            ),
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="deliver",
                step_kind="deliver",
                depends_on=("it",),
                evidence_refs=(artifact_ids["delivery_receipt"],),
            ),
        ),
    )

    run = build_minimal_workflow_run_from_spec_v1(spec)
    run_path = write_minimal_workflow_run_from_spec_v1(spec)

    assert [step["step_kind"] for step in run["steps"]] == ["source", "route", "it", "deliver"]
    assert run["artifact_manifest_ref"] == "artifact_manifest.json"
    assert run_path == out_dir / MINIMAL_WORKFLOW_RUN_FILENAME
    assert (
        validate_minimal_workflow_run_v1(
            cast("dict[str, object]", json.loads(run_path.read_text(encoding="utf-8")))
        )["workflow_run_sha256"]
        == run["workflow_run_sha256"]
    )


def test_minimal_workflow_runtime_adapter_rejects_unregistered_artifact_refs(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out" / "sha-local"
    manifest_path, manifest = _write_it_artifact_manifest(out_dir)

    with pytest.raises(ValueError, match="artifact_refs"):
        build_minimal_workflow_run_for_local_spine_v1(
            out_dir=out_dir,
            workflow_id="wf-p1-g02",
            workflow_run_id="run-p1-g02",
            task_id="task-p1-g02",
            status="succeeded",
            profile="minimal",
            artifact_manifest_path=manifest_path,
            artifact_manifest=manifest,
            steps=[
                MinimalWorkflowStepResultBuildSpecV1(
                    step_id="it",
                    step_kind="it",
                    flow_kind="it",
                    artifact_refs=("artifact_missing",),
                )
            ],
        )


def test_minimal_workflow_runtime_adapter_rejects_invalid_step_kind() -> None:
    with pytest.raises(ValueError, match="step_kind"):
        build_minimal_workflow_step_result_v1(
            MinimalWorkflowStepResultBuildSpecV1(
                step_id="extract",
                step_kind=cast("MinimalWorkflowStepKindV1", "extract"),
            )
        )


def test_minimal_workflow_runtime_adapter_rejects_manifest_ref_outside_out_dir(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out" / "sha-local"
    manifest_path, manifest = _write_it_artifact_manifest(out_dir)
    outside_manifest_ref = tmp_path / "outside" / manifest_path.name

    with pytest.raises(ValueError, match="under out_dir"):
        build_minimal_workflow_run_for_local_spine_v1(
            out_dir=out_dir,
            workflow_id="wf-p1-g02",
            workflow_run_id="run-p1-g02",
            task_id="task-p1-g02",
            status="succeeded",
            profile="minimal",
            artifact_manifest_path=outside_manifest_ref,
            artifact_manifest=manifest,
            steps=[MinimalWorkflowStepResultBuildSpecV1(step_id="source", step_kind="source")],
        )


def test_default_helper_route_step_is_skipped_before_P1_G04() -> None:
    step = build_minimal_workflow_step_result_v1(
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="route",
            step_kind="route",
            depends_on=("source",),
        )
    )

    assert step["status"] == "skipped"
    assert step["warnings"] == ["route_decision_runtime_not_available_before_P1_G04"]


def test_minimal_workflow_runtime_adapter_is_not_runner_or_engine_wiring() -> None:
    source = inspect.getsource(minimal_workflow_runtime_module)

    assert "zephyr_ingest.runner" not in source
    assert "zephyr_ingest.destinations" not in source
    assert "queue_backend" not in source
    assert "worker_runtime" not in source
    assert "uns_stream" not in source
    assert "it_stream" not in source
