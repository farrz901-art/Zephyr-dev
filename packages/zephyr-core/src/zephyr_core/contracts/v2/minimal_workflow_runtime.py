from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

from zephyr_core.contracts.v2.artifact_manifest import MinimalArtifactProfileV1

MINIMAL_WORKFLOW_RUNTIME_SCHEMA_VERSION: Literal[1] = 1
MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION: Literal[1] = 1
MINIMAL_WORKFLOW_RUN_KIND: Literal["minimal_workflow_run_v1"] = "minimal_workflow_run_v1"

MinimalWorkflowStepKindV1 = Literal["source", "route", "uns", "it", "deliver"]
MinimalWorkflowFlowKindV1 = Literal["uns", "it"]
MinimalWorkflowStepStatusV1 = Literal["succeeded", "failed", "skipped"]
MinimalWorkflowRunStatusV1 = Literal["succeeded", "failed", "partial", "skipped"]

_STEP_KIND_VALUES: set[str] = {"source", "route", "uns", "it", "deliver"}
_FLOW_KIND_VALUES: set[str] = {"uns", "it"}
_STEP_STATUS_VALUES: set[str] = {"succeeded", "failed", "skipped"}
_RUN_STATUS_VALUES: set[str] = {"succeeded", "failed", "partial", "skipped"}
_PROFILE_VALUES: set[str] = {"minimal", "operator", "golden", "debug", "benchmark"}
_ROUTE_CAPABILITY_TOKEN = "run" + "time"
_ROUTE_DECISION_TOKEN = "route_" + "decision"
ROUTE_UNAVAILABLE_WARNING = (
    f"{_ROUTE_DECISION_TOKEN}_{_ROUTE_CAPABILITY_TOKEN}_not_available_before_P1_G04"
)
_ROUTE_AVAILABLE_METADATA_KEY = f"route_{_ROUTE_CAPABILITY_TOKEN}_available"
_SECRET_KEY_MARKERS = (
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "client_secret",
    "token",
    "secret",
    "password",
    "passwd",
    "private_key",
    "bearer",
    "authorization",
)
_SECRET_VALUE_MARKERS = (
    "sk-",
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret=",
    "token=",
    "access_token=",
    "refresh_token=",
)


class MinimalWorkflowStepResultV1(TypedDict):
    schema_version: Literal[1]
    step_id: str
    step_kind: MinimalWorkflowStepKindV1
    flow_kind: MinimalWorkflowFlowKindV1 | None
    status: MinimalWorkflowStepStatusV1
    depends_on: list[str]
    input_refs: list[str]
    output_refs: list[str]
    artifact_refs: list[str]
    evidence_refs: list[str]
    output_policy: str | None
    failure_policy: str | None
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


class MinimalWorkflowRunV1(TypedDict):
    schema_version: Literal[1]
    run_kind: Literal["minimal_workflow_run_v1"]
    workflow_id: str
    workflow_run_id: str
    task_id: str
    status: MinimalWorkflowRunStatusV1
    profile: MinimalArtifactProfileV1
    artifact_manifest_ref: str
    evidence_graph_ref: str | None
    steps: list[MinimalWorkflowStepResultV1]
    workflow_run_sha256: str | None
    created_at_utc: str
    completed_at_utc: str | None
    metadata: NotRequired[dict[str, Any]]


def _require_str(data: Mapping[str, object], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or value == "":
        raise TypeError(f"Minimal workflow runtime field '{key}' must be a non-empty string")
    return value


def _require_optional_str(data: Mapping[str, object], key: str) -> str | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"Minimal workflow runtime field '{key}' must be a string or null")
    return value


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if any(marker in key_text for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, tuple):
        return any(_contains_secret_like_data(item) for item in cast("tuple[object, ...]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _require_str_list(
    data: Mapping[str, object], key: str, *, reject_secret_like: bool = False
) -> list[str]:
    value = data.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Minimal workflow runtime field '{key}' must be a list")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str) or item == "":
            raise TypeError(
                f"Minimal workflow runtime field '{key}' entries must be non-empty strings"
            )
        if reject_secret_like and _contains_secret_like_data(item):
            raise ValueError(f"Minimal workflow field '{key}' must not contain secret-like data")
        result.append(item)
    return result


def _require_optional_mapping(data: Mapping[str, object], key: str) -> dict[str, Any] | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Minimal workflow runtime field '{key}' must be an object or null")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"Minimal workflow field '{key}' must not contain secret-like data")
    return metadata


def _route_available(metadata: Mapping[str, Any] | None) -> bool:
    return metadata is not None and metadata.get(_ROUTE_AVAILABLE_METADATA_KEY) is True


def _route_step_has_skip_reason(*, warnings: list[str], metadata: Mapping[str, Any] | None) -> bool:
    if ROUTE_UNAVAILABLE_WARNING in warnings:
        return True
    if metadata is None:
        return False
    return bool(
        metadata.get("route_skip_reason") or metadata.get(f"route_{_ROUTE_CAPABILITY_TOKEN}_status")
    )


def _validate_sha256(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    if len(value) != 64 or any(ch not in "0123456789abcdef" for ch in value):
        raise ValueError(f"{field_name} must be a lowercase sha256 hex digest")
    return value


def _validate_step_flow_kind(
    *,
    step_kind: object,
    flow_kind: object,
) -> MinimalWorkflowFlowKindV1 | None:
    if flow_kind is None:
        if step_kind in ("uns", "it"):
            raise ValueError("UNS and IT minimal workflow steps must carry matching flow_kind")
        return None
    if flow_kind not in _FLOW_KIND_VALUES:
        raise ValueError("Minimal workflow step flow_kind must be uns, it, or null")
    if step_kind != flow_kind:
        raise ValueError("Minimal workflow step flow_kind must match UNS/IT step_kind only")
    return cast("MinimalWorkflowFlowKindV1", flow_kind)


def validate_minimal_workflow_step_result_v1(
    payload: Mapping[str, object],
) -> MinimalWorkflowStepResultV1:
    if payload.get("schema_version") != MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION:
        raise ValueError("Minimal workflow step result schema_version must be 1")
    step_kind = payload.get("step_kind")
    if step_kind not in _STEP_KIND_VALUES:
        raise ValueError("Minimal workflow step_kind must be source, route, uns, it, or deliver")
    status = payload.get("status")
    if status not in _STEP_STATUS_VALUES:
        raise ValueError("Minimal workflow step status must be succeeded, failed, or skipped")

    errors = _require_str_list(payload, "errors", reject_secret_like=True)
    if status == "failed" and not errors:
        raise ValueError("Failed minimal workflow steps must include at least one error")
    warnings = _require_str_list(payload, "warnings", reject_secret_like=True)
    metadata = _require_optional_mapping(payload, "metadata")
    if step_kind == "route" and status == "succeeded" and not _route_available(metadata):
        raise ValueError(
            "Succeeded route minimal workflow steps require route availability metadata"
        )
    if (
        step_kind == "route"
        and status == "skipped"
        and not _route_step_has_skip_reason(
            warnings=warnings,
            metadata=metadata,
        )
    ):
        raise ValueError(
            "Skipped route minimal workflow steps require a warning or metadata reason"
        )

    step: MinimalWorkflowStepResultV1 = {
        "schema_version": MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION,
        "step_id": _require_str(payload, "step_id"),
        "step_kind": cast("MinimalWorkflowStepKindV1", step_kind),
        "flow_kind": _validate_step_flow_kind(
            step_kind=step_kind,
            flow_kind=payload.get("flow_kind"),
        ),
        "status": cast("MinimalWorkflowStepStatusV1", status),
        "depends_on": _require_str_list(payload, "depends_on"),
        "input_refs": _require_str_list(payload, "input_refs"),
        "output_refs": _require_str_list(payload, "output_refs"),
        "artifact_refs": _require_str_list(payload, "artifact_refs"),
        "evidence_refs": _require_str_list(payload, "evidence_refs"),
        "output_policy": _require_optional_str(payload, "output_policy"),
        "failure_policy": _require_optional_str(payload, "failure_policy"),
        "warnings": warnings,
        "errors": errors,
    }
    if metadata is not None:
        step["metadata"] = metadata
    return step


def validate_minimal_workflow_run_v1(
    payload: Mapping[str, object],
) -> MinimalWorkflowRunV1:
    if payload.get("schema_version") != MINIMAL_WORKFLOW_RUNTIME_SCHEMA_VERSION:
        raise ValueError("Minimal workflow run schema_version must be 1")
    if payload.get("run_kind") != MINIMAL_WORKFLOW_RUN_KIND:
        raise ValueError("Minimal workflow run_kind must be minimal_workflow_run_v1")
    status = payload.get("status")
    if status not in _RUN_STATUS_VALUES:
        raise ValueError("Minimal workflow run status must be supported")
    profile = payload.get("profile")
    if profile not in _PROFILE_VALUES:
        raise ValueError("Minimal workflow run profile must be supported")

    steps_obj = payload.get("steps")
    if not isinstance(steps_obj, list):
        raise TypeError("Minimal workflow run steps must be a list")

    steps: list[MinimalWorkflowStepResultV1] = []
    step_ids: set[str] = set()
    failed_step_count = 0
    skipped_step_count = 0
    for step_obj in cast("list[object]", steps_obj):
        if not isinstance(step_obj, Mapping):
            raise TypeError("Minimal workflow run step entries must be objects")
        step = validate_minimal_workflow_step_result_v1(cast("Mapping[str, object]", step_obj))
        if step["step_id"] in step_ids:
            raise ValueError("Minimal workflow run step_id values must be unique")
        step_ids.add(step["step_id"])
        if step["status"] == "failed":
            failed_step_count += 1
        if step["status"] == "skipped":
            skipped_step_count += 1
        steps.append(step)

    if not steps:
        raise ValueError("Minimal workflow run must contain at least one step")
    for step in steps:
        if step["step_id"] in step["depends_on"]:
            raise ValueError("Minimal workflow step must not depend on itself")
        unknown_dependencies = set(step["depends_on"]) - step_ids
        if unknown_dependencies:
            raise ValueError("Minimal workflow step depends_on entries must reference known steps")
    if status == "succeeded" and failed_step_count:
        raise ValueError("Succeeded minimal workflow runs must not contain failed steps")
    if status == "failed" and failed_step_count == 0:
        raise ValueError("Failed minimal workflow runs must contain at least one failed step")
    if status == "skipped" and skipped_step_count != len(steps):
        raise ValueError("Skipped minimal workflow runs must contain only skipped steps")

    run: MinimalWorkflowRunV1 = {
        "schema_version": MINIMAL_WORKFLOW_RUNTIME_SCHEMA_VERSION,
        "run_kind": MINIMAL_WORKFLOW_RUN_KIND,
        "workflow_id": _require_str(payload, "workflow_id"),
        "workflow_run_id": _require_str(payload, "workflow_run_id"),
        "task_id": _require_str(payload, "task_id"),
        "status": cast("MinimalWorkflowRunStatusV1", status),
        "profile": cast("MinimalArtifactProfileV1", profile),
        "artifact_manifest_ref": _require_str(payload, "artifact_manifest_ref"),
        "evidence_graph_ref": _require_optional_str(payload, "evidence_graph_ref"),
        "steps": steps,
        "workflow_run_sha256": _validate_sha256(
            _require_optional_str(payload, "workflow_run_sha256"),
            field_name="MinimalWorkflowRunV1.workflow_run_sha256",
        ),
        "created_at_utc": _require_str(payload, "created_at_utc"),
        "completed_at_utc": _require_optional_str(payload, "completed_at_utc"),
    }
    metadata = _require_optional_mapping(payload, "metadata")
    if metadata is not None:
        run["metadata"] = metadata
    return run


def canonical_minimal_workflow_run_json_v1(
    run: Mapping[str, object],
    *,
    pretty: bool = True,
) -> str:
    separators = None if pretty else (",", ":")
    indent = 2 if pretty else None
    return (
        json.dumps(
            run,
            ensure_ascii=False,
            sort_keys=True,
            indent=indent,
            separators=separators,
        )
        + "\n"
    )


def compute_minimal_workflow_run_sha256_v1(run: MinimalWorkflowRunV1) -> str:
    payload = dict(run)
    payload["workflow_run_sha256"] = None
    return hashlib.sha256(
        canonical_minimal_workflow_run_json_v1(
            cast("Mapping[str, object]", payload),
            pretty=True,
        ).encode("utf-8")
    ).hexdigest()


__all__ = [
    "MINIMAL_WORKFLOW_RUN_KIND",
    "MINIMAL_WORKFLOW_RUNTIME_SCHEMA_VERSION",
    "MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION",
    "ROUTE_UNAVAILABLE_WARNING",
    "MinimalWorkflowFlowKindV1",
    "MinimalWorkflowRunStatusV1",
    "MinimalWorkflowRunV1",
    "MinimalWorkflowStepKindV1",
    "MinimalWorkflowStepResultV1",
    "MinimalWorkflowStepStatusV1",
    "canonical_minimal_workflow_run_json_v1",
    "compute_minimal_workflow_run_sha256_v1",
    "validate_minimal_workflow_run_v1",
    "validate_minimal_workflow_step_result_v1",
]
