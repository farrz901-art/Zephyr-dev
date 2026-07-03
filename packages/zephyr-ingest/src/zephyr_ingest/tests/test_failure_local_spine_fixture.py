from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.failure_local_spine as failure_local_spine_module
from zephyr_core.contracts.v2.minimal_workflow_runtime import validate_minimal_workflow_run_v1
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    build_minimal_artifact_manifest_for_local_run_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.failure_local_spine import (
    LOCAL_SPINE_FAILURE_ARTIFACT_KINDS,
    LOCAL_SPINE_FAILURE_FIXTURE_FILENAME,
    LOCAL_SPINE_FAILURE_RUN_META_FILENAME,
    LocalSpineFailureFixtureSpecV1,
    build_local_spine_failed_step_result_v1,
    build_local_spine_failure_artifact_specs_v1,
    inspect_local_spine_unregistered_outputs_v1,
    write_local_spine_failure_fixture_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MinimalWorkflowStepResultBuildSpecV1,
    build_minimal_workflow_run_for_local_spine_v1,
    build_minimal_workflow_step_result_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_uri": "local_json_file://failure.json",
        "source_sha256": "1" * 64,
        "source_id": "source.local.failure",
        "source_kind": "filesystem",
    }


def _spec(
    out_dir: Path,
    *,
    failure_kind: str = "failed_workflow_step",
    upstream_step_id: str | None = "route",
    expected_unregistered_paths: tuple[str, ...] = (),
    expected_missing_required_artifacts: tuple[str, ...] = (),
) -> LocalSpineFailureFixtureSpecV1:
    return LocalSpineFailureFixtureSpecV1(
        out_dir=out_dir,
        run_id="run-p1-g08",
        task_id="task-p1-g08",
        failure_kind=failure_kind,
        failed_step_id="failure",
        upstream_step_id=upstream_step_id,
        expected_unregistered_paths=expected_unregistered_paths,
        expected_missing_required_artifacts=expected_missing_required_artifacts,
        error_code="local_spine_failure_fixture",
        created_at_utc="2026-06-25T00:00:00Z",
    )


def _read_fixture(path: Path) -> dict[str, object]:
    return cast("dict[str, object]", json.loads(path.read_text(encoding="utf-8")))


def _manifest_with_failure_fixture(
    out_dir: Path,
) -> tuple[Path, dict[str, object], dict[str, str]]:
    result = write_local_spine_failure_fixture_v1(_spec(out_dir))
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g08",
        task_id="task-p1-g08",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=result.artifact_specs,
        flow_kind=None,
        created_at_utc="2026-06-25T00:00:00Z",
    )
    manifest = cast(
        "dict[str, object]",
        json.loads(manifest_path.read_text(encoding="utf-8")),
    )
    artifact_ids = {
        str(artifact["artifact_kind"]): str(artifact["artifact_id"])
        for artifact in cast("list[dict[str, object]]", manifest["artifacts"])
    }
    return manifest_path, manifest, artifact_ids


def test_writes_failure_fixture_json(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    result = write_local_spine_failure_fixture_v1(_spec(out_dir))

    assert result.run_meta_path == out_dir / LOCAL_SPINE_FAILURE_RUN_META_FILENAME
    assert result.run_meta_path.exists()
    assert result.failure_fixture_path == out_dir / LOCAL_SPINE_FAILURE_FIXTURE_FILENAME
    assert result.failure_fixture_path.exists()
    assert result.failure_kind == "failed_workflow_step"
    assert result.failed_step_id == "failure"
    assert result.error_code == "local_spine_failure_fixture"
    assert [spec.artifact_kind for spec in result.artifact_specs] == [
        "run_meta",
        "failure_fixture",
    ]
    assert sorted(path.name for path in out_dir.rglob("*") if path.is_file()) == [
        "failure_fixture.json",
        "run_meta.json",
    ]


def test_failure_run_meta_marks_failed_outcome(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    result = write_local_spine_failure_fixture_v1(_spec(out_dir))

    run_meta = _read_fixture(result.run_meta_path)

    assert run_meta["schema_version"] == 1
    assert run_meta["run_id"] == "run-p1-g08"
    assert run_meta["task_id"] == "task-p1-g08"
    assert run_meta["outcome"] == "failed"
    assert run_meta["failure_kind"] == "failed_workflow_step"
    assert "automatic_runner_emission" in cast("list[str]", run_meta["not_claimed"])


def test_failure_fixture_json_has_expected_contract_shape(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    result = write_local_spine_failure_fixture_v1(
        _spec(
            out_dir,
            failure_kind="unregistered_output",
            expected_unregistered_paths=("debug_trace.json",),
        )
    )

    fixture = _read_fixture(result.failure_fixture_path)
    evidence = cast("dict[str, object]", fixture["evidence"])

    assert fixture["schema_version"] == 1
    assert fixture["fixture_kind"] == "local_spine_failure_fixture_v1"
    assert fixture["failure_kind"] == "unregistered_output"
    assert fixture["expected_failure"] is True
    assert fixture["run_id"] == "run-p1-g08"
    assert fixture["task_id"] == "task-p1-g08"
    assert evidence["unregistered_paths"] == ["debug_trace.json"]
    assert evidence["missing_required_artifacts"] == []
    assert evidence["workflow_step_id"] == "failure"
    assert evidence["workflow_error_codes"] == ["local_spine_failure_fixture"]
    assert "DLQ_integration" in cast("list[str]", fixture["not_claimed"])


def test_rejects_unknown_failure_kind(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="failure_kind"):
        write_local_spine_failure_fixture_v1(_spec(tmp_path / "out", failure_kind="runtime"))


def test_builds_failure_fixture_artifact_spec(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    artifact_specs = build_local_spine_failure_artifact_specs_v1(_spec(out_dir))

    assert LOCAL_SPINE_FAILURE_ARTIFACT_KINDS == ("run_meta", "failure_fixture")
    assert len(artifact_specs) == 2
    artifact_by_kind = {spec.artifact_kind: spec for spec in artifact_specs}

    run_meta_spec = artifact_by_kind["run_meta"]
    assert run_meta_spec.path == out_dir / "run_meta.json"
    assert run_meta_spec.visibility == "internal"
    assert run_meta_spec.producer == "zephyr-ingest"
    assert run_meta_spec.required is True

    failure_spec = artifact_by_kind["failure_fixture"]
    assert failure_spec.path == out_dir / "failure_fixture.json"
    assert failure_spec.visibility == "evidence"
    assert failure_spec.producer == "zephyr-ingest"
    assert failure_spec.required is True
    assert failure_spec.media_type == "application/json"


def test_failure_fixture_specs_register_in_manifest_with_visibility_boundaries(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out"
    result = write_local_spine_failure_fixture_v1(_spec(out_dir))
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g08",
        task_id="task-p1-g08",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=result.artifact_specs,
        flow_kind=None,
        created_at_utc="2026-06-25T00:00:00Z",
    )
    manifest = cast(
        "dict[str, object]",
        json.loads(manifest_path.read_text(encoding="utf-8")),
    )
    artifacts = {
        str(artifact["artifact_kind"]): artifact
        for artifact in cast("list[dict[str, object]]", manifest["artifacts"])
    }

    assert artifacts["run_meta"]["relative_path"] == "run_meta.json"
    assert artifacts["run_meta"]["visibility"] == "internal"
    assert artifacts["failure_fixture"]["relative_path"] == "failure_fixture.json"
    assert artifacts["failure_fixture"]["visibility"] == "evidence"
    assert all(artifact["visibility"] != "public" for artifact in artifacts.values())


def test_unregistered_output_detector_reports_expected_fixture_file_only(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out"
    registered = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g08"}\n')
    unregistered = _write(out_dir / "debug_trace.json", '{"debug":true}\n')
    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g08",
        task_id="task-p1-g08",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=registered,
                artifact_kind="run_meta",
                visibility="internal",
                producer="zephyr-ingest",
            )
        ],
    )

    detected = inspect_local_spine_unregistered_outputs_v1(
        out_dir=out_dir,
        manifest=manifest,
        expected_relative_paths=(unregistered.name,),
    )

    assert detected == ("debug_trace.json",)


def test_unregistered_output_detector_fails_on_unexpected_extra_file(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out"
    registered = _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g08"}\n')
    _write(out_dir / "debug_trace.json", '{"debug":true}\n')
    _write(out_dir / "extra.json", '{"extra":true}\n')
    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g08",
        task_id="task-p1-g08",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=[
            MinimalArtifactManifestBuildSpecV1(
                path=registered,
                artifact_kind="run_meta",
                visibility="internal",
                producer="zephyr-ingest",
            )
        ],
    )

    with pytest.raises(ValueError, match="unregistered output paths"):
        inspect_local_spine_unregistered_outputs_v1(
            out_dir=out_dir,
            manifest=manifest,
            expected_relative_paths=("debug_trace.json",),
        )


def test_missing_required_artifact_failure_is_recorded_in_fixture(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    missing_path = out_dir / "flow_result.json"

    with pytest.raises(FileNotFoundError, match="Required minimal artifact"):
        write_minimal_artifact_manifest_for_local_run_v1(
            out_dir=out_dir,
            run_id="run-p1-g08",
            task_id="task-p1-g08",
            profile="minimal",
            source_ref=_source_ref(),
            artifacts=[
                MinimalArtifactManifestBuildSpecV1(
                    path=missing_path,
                    artifact_kind="flow_result",
                    visibility="operator",
                    producer="zephyr-ingest",
                )
            ],
        )

    result = write_local_spine_failure_fixture_v1(
        _spec(
            out_dir,
            failure_kind="missing_required_artifact",
            expected_missing_required_artifacts=("flow_result.json",),
        )
    )
    fixture = _read_fixture(result.failure_fixture_path)
    evidence = cast("dict[str, object]", fixture["evidence"])

    assert evidence["missing_required_artifacts"] == ["flow_result.json"]
    assert not (out_dir / "artifact_manifest.json").exists()


@pytest.mark.parametrize(
    ("case_id", "match"),
    [
        ("path_traversal", "relative paths"),
        ("stack_trace_path", "secret or stack-trace"),
        ("secret_error_code", "secret or stack-trace"),
    ],
)
def test_rejects_malformed_or_sensitive_failure_fixture_inputs(
    tmp_path: Path,
    case_id: str,
    match: str,
) -> None:
    out_dir = tmp_path / "out"
    if case_id == "path_traversal":
        spec = _spec(out_dir, expected_unregistered_paths=("../debug_trace.json",))
    elif case_id == "stack_trace_path":
        spec = _spec(out_dir, expected_unregistered_paths=("stack_trace.txt",))
    else:
        spec = LocalSpineFailureFixtureSpecV1(
            out_dir=out_dir,
            run_id="run-p1-g08",
            task_id="task-p1-g08",
            failure_kind="failed_workflow_step",
            failed_step_id="failure",
            upstream_step_id="route",
            error_code="token=secret",
            created_at_utc="2026-06-25T00:00:00Z",
        )

    with pytest.raises(ValueError, match=match):
        write_local_spine_failure_fixture_v1(spec)


def test_builds_failed_workflow_step_with_failure_fixture_evidence_ref(
    tmp_path: Path,
) -> None:
    spec = _spec(tmp_path / "out")

    step_spec = build_local_spine_failed_step_result_v1(
        spec=spec,
        failure_fixture_artifact_ref="artifact_failure_fixture",
    )

    assert step_spec.step_id == "failure"
    assert step_spec.step_kind == "deliver"
    assert step_spec.status == "failed"
    assert step_spec.depends_on == ("route",)
    assert step_spec.evidence_refs == ("artifact_failure_fixture",)
    assert step_spec.errors == ("local_spine_failure_fixture",)
    assert step_spec.failure_policy == "stop"
    assert step_spec.output_policy == "evidence"
    assert step_spec.metadata == {
        "helper": "failure_local_spine",
        "failure_kind": "failed_workflow_step",
    }


def test_failed_step_validates_with_minimal_workflow_step_helper(tmp_path: Path) -> None:
    step_spec = build_local_spine_failed_step_result_v1(
        spec=_spec(tmp_path / "out"),
        failure_fixture_artifact_ref="artifact_failure_fixture",
    )

    step = build_minimal_workflow_step_result_v1(step_spec)

    assert step["status"] == "failed"
    assert step["errors"] == ["local_spine_failure_fixture"]
    assert step["evidence_refs"] == ["artifact_failure_fixture"]


def test_workflow_run_can_reference_registered_failure_fixture_evidence(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out"
    manifest_path, manifest, artifact_ids = _manifest_with_failure_fixture(out_dir)
    spec = _spec(out_dir, upstream_step_id=None)
    step_spec = build_local_spine_failed_step_result_v1(
        spec=spec,
        failure_fixture_artifact_ref=artifact_ids["failure_fixture"],
    )

    workflow_run = build_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id="workflow-p1-local",
        workflow_run_id="run-p1-g08",
        task_id="task-p1-g08",
        status="failed",
        profile="minimal",
        artifact_manifest_path=manifest_path,
        artifact_manifest=manifest,
        steps=(step_spec,),
        created_at_utc="2026-06-25T00:00:00Z",
    )
    validated = validate_minimal_workflow_run_v1(workflow_run)

    assert validated["status"] == "failed"
    assert validated["steps"][0]["status"] == "failed"
    assert validated["steps"][0]["evidence_refs"] == [artifact_ids["failure_fixture"]]


def test_failed_workflow_step_cannot_be_reported_as_success(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    manifest_path, manifest, artifact_ids = _manifest_with_failure_fixture(out_dir)
    step_spec = build_local_spine_failed_step_result_v1(
        spec=_spec(out_dir, upstream_step_id=None),
        failure_fixture_artifact_ref=artifact_ids["failure_fixture"],
    )

    with pytest.raises(ValueError, match="Succeeded minimal workflow runs"):
        build_minimal_workflow_run_for_local_spine_v1(
            out_dir=out_dir,
            workflow_id="workflow-p1-local",
            workflow_run_id="run-p1-g08",
            task_id="task-p1-g08",
            status="succeeded",
            profile="minimal",
            artifact_manifest_path=manifest_path,
            artifact_manifest=manifest,
            steps=(step_spec,),
            created_at_utc="2026-06-25T00:00:00Z",
        )


def test_route_skipped_is_not_treated_as_failure_fixture() -> None:
    step = build_minimal_workflow_step_result_v1(
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="route",
            step_kind="route",
            depends_on=("source",),
        )
    )

    assert step["status"] == "skipped"
    assert step["warnings"] == ["route_decision_runtime_not_available_before_P1_G04"]
    assert step["errors"] == []


def test_does_not_scan_out_root_dlq(tmp_path: Path) -> None:
    out_root = tmp_path / "out-root"
    out_dir = out_root / "sha-run"
    _write(out_root / "_dlq" / "delivery" / "failure.json", '{"failed":true}\n')
    result = write_local_spine_failure_fixture_v1(_spec(out_dir))

    manifest = build_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id="run-p1-g08",
        task_id="task-p1-g08",
        profile="minimal",
        source_ref=_source_ref(),
        artifacts=result.artifact_specs,
    )
    detected = inspect_local_spine_unregistered_outputs_v1(
        out_dir=out_dir,
        manifest=manifest,
        expected_relative_paths=(),
    )

    assert detected == ()


def test_helper_does_not_import_runner_or_runtime_helpers() -> None:
    source = inspect.getsource(failure_local_spine_module)
    forbidden_refs = (
        "zephyr_ingest.runner",
        "process_task",
        "write_delivery_dlq",
        "delivery_local_spine",
        "uns_local_spine",
        "it_local_spine",
        "route_decision",
        "FilesystemDestination",
        "queue_backend",
        "worker_runtime",
    )

    assert not any(ref in source for ref in forbidden_refs)
