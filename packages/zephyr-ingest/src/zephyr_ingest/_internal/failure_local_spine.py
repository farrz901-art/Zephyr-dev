from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    find_unregistered_output_paths_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MinimalWorkflowStepResultBuildSpecV1,
)

LOCAL_SPINE_FAILURE_FIXTURE_FILENAME = "failure_fixture.json"
LOCAL_SPINE_FAILURE_RUN_META_FILENAME = "run_meta.json"
LOCAL_SPINE_FAILURE_ARTIFACT_KINDS: tuple[str, ...] = ("run_meta", "failure_fixture")

_FIXTURE_KIND = "local_spine_failure_fixture_v1"
_ALLOWED_FAILURE_KINDS = (
    "unregistered_output",
    "missing_required_artifact",
    "failed_workflow_step",
)
_NOT_CLAIMED = (
    "runtime_failure",
    "distributed_failure_recovery",
    "automatic_runner_emission",
    "DLQ_integration",
)
_SECRET_OR_PUBLIC_KEY_MARKERS = (
    "api_key",
    "apikey",
    "access_token",
    "authorization",
    "bearer",
    "client_secret",
    "password",
    "private_key",
    "public_job_status",
    "public_schema",
    "refresh_token",
    "secret",
    "token",
)
_SECRET_OR_STACK_VALUE_MARKERS = (
    "api_key=",
    "authorization:",
    "bearer ",
    "password=",
    "secret=",
    "sk-",
    "stack trace",
    "stack_trace",
    "token=",
    "traceback",
)


@dataclass(frozen=True, slots=True)
class LocalSpineFailureFixtureSpecV1:
    out_dir: Path
    run_id: str
    task_id: str
    failure_kind: str
    failed_step_id: str = "failure"
    upstream_step_id: str | None = None
    expected_unregistered_paths: tuple[str, ...] = ()
    expected_missing_required_artifacts: tuple[str, ...] = ()
    error_code: str = "local_spine_failure_fixture"
    created_at_utc: str = "unknown"


@dataclass(frozen=True, slots=True)
class LocalSpineFailureFixtureResultV1:
    run_meta_path: Path
    failure_fixture_path: Path
    failure_kind: str
    artifact_specs: tuple[MinimalArtifactManifestBuildSpecV1, ...]
    expected_unregistered_paths: tuple[str, ...]
    expected_missing_required_artifacts: tuple[str, ...]
    failed_step_id: str
    error_code: str


def _require_non_empty_text(value: object, *, field_name: str) -> str:
    if not isinstance(value, str) or value.strip() == "":
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _validate_failure_kind(failure_kind: str) -> str:
    if failure_kind not in _ALLOWED_FAILURE_KINDS:
        raise ValueError("Local spine failure_kind must be supported")
    return failure_kind


def _contains_secret_public_or_stack_marker(value: object) -> bool:
    if isinstance(value, Mapping):
        mapping_value = cast("Mapping[object, object]", value)
        for key, item in mapping_value.items():
            lowered_key = str(key).lower()
            if any(marker in lowered_key for marker in _SECRET_OR_PUBLIC_KEY_MARKERS):
                return True
            if _contains_secret_public_or_stack_marker(item):
                return True
        return False
    if isinstance(value, list):
        return any(
            _contains_secret_public_or_stack_marker(item) for item in cast("list[object]", value)
        )
    if isinstance(value, tuple):
        return any(
            _contains_secret_public_or_stack_marker(item)
            for item in cast("tuple[object, ...]", value)
        )
    if isinstance(value, str):
        lowered_value = value.lower()
        return any(marker in lowered_value for marker in _SECRET_OR_STACK_VALUE_MARKERS)
    return False


def _normalize_expected_paths(paths: tuple[str, ...], *, field_name: str) -> tuple[str, ...]:
    normalized: list[str] = []
    for path in paths:
        text = _require_non_empty_text(path, field_name=field_name).replace("\\", "/")
        if text.startswith("/") or text.startswith("../") or "/../" in text:
            raise ValueError(f"{field_name} entries must be relative paths")
        if _contains_secret_public_or_stack_marker(text):
            raise ValueError(f"{field_name} entries must not expose secret or stack-trace data")
        normalized.append(text)
    return tuple(sorted(normalized))


def _validate_spec(spec: LocalSpineFailureFixtureSpecV1) -> None:
    _require_non_empty_text(spec.run_id, field_name="run_id")
    _require_non_empty_text(spec.task_id, field_name="task_id")
    _require_non_empty_text(spec.failed_step_id, field_name="failed_step_id")
    _require_non_empty_text(spec.error_code, field_name="error_code")
    if _contains_secret_public_or_stack_marker(spec.error_code):
        raise ValueError(
            "Local spine failure error_code must not expose secret or stack-trace data"
        )
    if spec.upstream_step_id is not None:
        _require_non_empty_text(spec.upstream_step_id, field_name="upstream_step_id")
    _validate_failure_kind(spec.failure_kind)
    _normalize_expected_paths(
        spec.expected_unregistered_paths,
        field_name="expected_unregistered_paths",
    )
    _normalize_expected_paths(
        spec.expected_missing_required_artifacts,
        field_name="expected_missing_required_artifacts",
    )


def _fixture_payload(spec: LocalSpineFailureFixtureSpecV1) -> dict[str, object]:
    return {
        "schema_version": 1,
        "fixture_kind": _FIXTURE_KIND,
        "failure_kind": spec.failure_kind,
        "expected_failure": True,
        "run_id": spec.run_id,
        "task_id": spec.task_id,
        "created_at_utc": spec.created_at_utc,
        "evidence": {
            "unregistered_paths": list(
                _normalize_expected_paths(
                    spec.expected_unregistered_paths,
                    field_name="expected_unregistered_paths",
                )
            ),
            "missing_required_artifacts": list(
                _normalize_expected_paths(
                    spec.expected_missing_required_artifacts,
                    field_name="expected_missing_required_artifacts",
                )
            ),
            "workflow_step_id": spec.failed_step_id,
            "workflow_error_codes": [spec.error_code],
        },
        "not_claimed": list(_NOT_CLAIMED),
    }


def _run_meta_payload(spec: LocalSpineFailureFixtureSpecV1) -> dict[str, object]:
    return {
        "schema_version": 1,
        "run_id": spec.run_id,
        "task_id": spec.task_id,
        "outcome": "failed",
        "failure_kind": spec.failure_kind,
        "created_at_utc": spec.created_at_utc,
        "not_claimed": list(_NOT_CLAIMED),
    }


def _validate_fixture_payload(payload: Mapping[str, object]) -> None:
    if payload.get("schema_version") != 1:
        raise ValueError("Failure fixture schema_version must be 1")
    if payload.get("fixture_kind") != _FIXTURE_KIND:
        raise ValueError("Failure fixture fixture_kind must be local_spine_failure_fixture_v1")
    _validate_failure_kind(str(payload.get("failure_kind")))
    if payload.get("expected_failure") is not True:
        raise ValueError("Failure fixture expected_failure must be true")
    _require_non_empty_text(str(payload.get("run_id", "")), field_name="run_id")
    _require_non_empty_text(str(payload.get("task_id", "")), field_name="task_id")
    not_claimed = payload.get("not_claimed")
    if not isinstance(not_claimed, list) or "DLQ_integration" not in not_claimed:
        raise ValueError("Failure fixture not_claimed must include DLQ_integration")


def build_local_spine_failure_artifact_specs_v1(
    spec: LocalSpineFailureFixtureSpecV1,
) -> tuple[MinimalArtifactManifestBuildSpecV1, ...]:
    _validate_spec(spec)
    return (
        MinimalArtifactManifestBuildSpecV1(
            path=spec.out_dir / LOCAL_SPINE_FAILURE_RUN_META_FILENAME,
            artifact_kind="run_meta",
            visibility="internal",
            producer="zephyr-ingest",
            required=True,
            media_type="application/json",
            metadata={"helper": "failure_local_spine"},
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=spec.out_dir / LOCAL_SPINE_FAILURE_FIXTURE_FILENAME,
            artifact_kind="failure_fixture",
            visibility="evidence",
            producer="zephyr-ingest",
            required=True,
            media_type="application/json",
            metadata={"helper": "failure_local_spine"},
        ),
    )


def _write_json_payload(path: Path, payload: Mapping[str, object]) -> None:
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def write_local_spine_failure_fixture_v1(
    spec: LocalSpineFailureFixtureSpecV1,
) -> LocalSpineFailureFixtureResultV1:
    _validate_spec(spec)
    payload = _fixture_payload(spec)
    _validate_fixture_payload(payload)
    spec.out_dir.mkdir(parents=True, exist_ok=True)
    run_meta_path = spec.out_dir / LOCAL_SPINE_FAILURE_RUN_META_FILENAME
    fixture_path = spec.out_dir / LOCAL_SPINE_FAILURE_FIXTURE_FILENAME
    _write_json_payload(run_meta_path, _run_meta_payload(spec))
    _write_json_payload(fixture_path, payload)
    return LocalSpineFailureFixtureResultV1(
        run_meta_path=run_meta_path,
        failure_fixture_path=fixture_path,
        failure_kind=spec.failure_kind,
        artifact_specs=build_local_spine_failure_artifact_specs_v1(spec),
        expected_unregistered_paths=_normalize_expected_paths(
            spec.expected_unregistered_paths,
            field_name="expected_unregistered_paths",
        ),
        expected_missing_required_artifacts=_normalize_expected_paths(
            spec.expected_missing_required_artifacts,
            field_name="expected_missing_required_artifacts",
        ),
        failed_step_id=spec.failed_step_id,
        error_code=spec.error_code,
    )


def inspect_local_spine_unregistered_outputs_v1(
    *,
    out_dir: Path,
    manifest: Mapping[str, object],
    expected_relative_paths: tuple[str, ...],
) -> tuple[str, ...]:
    actual_paths = tuple(
        sorted(
            path.resolve().relative_to(out_dir.resolve()).as_posix()
            for path in find_unregistered_output_paths_v1(
                out_dir=out_dir,
                manifest=cast("Any", manifest),
            )
        )
    )
    expected_paths = _normalize_expected_paths(
        expected_relative_paths,
        field_name="expected_relative_paths",
    )
    if actual_paths != expected_paths:
        raise ValueError(
            "Local spine unregistered output paths did not match expected relative paths"
        )
    return actual_paths


def build_local_spine_failed_step_result_v1(
    *,
    spec: LocalSpineFailureFixtureSpecV1,
    failure_fixture_artifact_ref: str,
) -> MinimalWorkflowStepResultBuildSpecV1:
    _validate_spec(spec)
    _require_non_empty_text(
        failure_fixture_artifact_ref,
        field_name="failure_fixture_artifact_ref",
    )
    depends_on = () if spec.upstream_step_id is None else (spec.upstream_step_id,)
    return MinimalWorkflowStepResultBuildSpecV1(
        step_id=spec.failed_step_id,
        step_kind="deliver",
        status="failed",
        depends_on=depends_on,
        evidence_refs=(failure_fixture_artifact_ref,),
        output_policy="evidence",
        failure_policy="stop",
        errors=(spec.error_code,),
        metadata={
            "helper": "failure_local_spine",
            "failure_kind": spec.failure_kind,
        },
    )


__all__ = [
    "LOCAL_SPINE_FAILURE_ARTIFACT_KINDS",
    "LOCAL_SPINE_FAILURE_FIXTURE_FILENAME",
    "LOCAL_SPINE_FAILURE_RUN_META_FILENAME",
    "LocalSpineFailureFixtureResultV1",
    "LocalSpineFailureFixtureSpecV1",
    "build_local_spine_failed_step_result_v1",
    "build_local_spine_failure_artifact_specs_v1",
    "inspect_local_spine_unregistered_outputs_v1",
    "write_local_spine_failure_fixture_v1",
]
