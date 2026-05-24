from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

from zephyr_core.contracts.v2.runtime_readiness_contracts import (
    RuntimeReadinessSummaryV1,
    validate_runtime_readiness_summary_v1,
)

PLANNING_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
PlanningStepStatusV1 = Literal[
    "selected_implemented",
    "selected_unimplemented",
    "auto_inserted_future",
    "auto_inserted_implemented",
    "not_run",
]
PlanningSeverityV1 = Literal["info", "warning", "error"]


class PlanningInputV1(TypedDict):
    schema_version: Literal[1]
    source_artifact_kind: str
    selected_modules: list[str]
    destination_id: str
    allow_future_modules: bool
    allow_auto_insert: bool


class PlanningStepV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    accepts: list[str]
    produces: list[str]
    input_artifact_kind: str
    output_artifact_kind: str
    currently_implemented: bool
    auto_insertable_future: bool
    selected_by_user: bool
    inserted_by_planner: bool
    status: PlanningStepStatusV1


class PlanningDiagnosticV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    contract_path_reachable: bool
    module_runtime_ready: NotRequired[bool]
    destination_runtime_ready: NotRequired[bool]
    destination_runtime_currently_implemented: NotRequired[bool]
    runtime_ready: bool
    source_artifact_kind: str
    destination_id: str
    selected_modules: list[str]
    steps: list[PlanningStepV1]
    final_output: str | None
    destination_accepted: bool
    accepted_outputs: list[str]
    preferred_outputs: list[str]
    missing_modules: list[str]
    future_modules_required: list[str]
    unimplemented_modules: list[str]
    runtime_ready_modules: list[str]
    not_runtime_ready_modules: list[str]
    missing_runtime_contracts: list[str]
    runtime_readiness: RuntimeReadinessSummaryV1
    missing_artifact_kinds: list[str]
    hidden_compensation_allowed: bool
    message: str
    severity: PlanningSeverityV1
    notes: NotRequired[dict[str, Any]]


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Planning contract field '{key}' must be a string")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Planning contract field '{key}' must be a boolean")
    return value


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Planning contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Planning contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _is_planning_step_status_v1(value: object) -> TypeGuard[PlanningStepStatusV1]:
    return value in (
        "selected_implemented",
        "selected_unimplemented",
        "auto_inserted_future",
        "auto_inserted_implemented",
        "not_run",
    )


def _is_planning_severity_v1(value: object) -> TypeGuard[PlanningSeverityV1]:
    return value in ("info", "warning", "error")


def validate_planning_input_v1(payload: Mapping[str, object]) -> PlanningInputV1:
    schema_version = payload.get("schema_version")
    if schema_version != PLANNING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Planning input schema_version must be 1")
    return {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "source_artifact_kind": _require_str(payload, "source_artifact_kind"),
        "selected_modules": _require_str_list(payload, "selected_modules"),
        "destination_id": _require_str(payload, "destination_id"),
        "allow_future_modules": _require_bool(payload, "allow_future_modules"),
        "allow_auto_insert": _require_bool(payload, "allow_auto_insert"),
    }


def validate_planning_step_v1(payload: Mapping[str, object]) -> PlanningStepV1:
    schema_version = payload.get("schema_version")
    if schema_version != PLANNING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Planning step schema_version must be 1")
    status = payload.get("status")
    if not _is_planning_step_status_v1(status):
        raise ValueError("Planning step status must be a known value")
    return {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "accepts": _require_str_list(payload, "accepts"),
        "produces": _require_str_list(payload, "produces"),
        "input_artifact_kind": _require_str(payload, "input_artifact_kind"),
        "output_artifact_kind": _require_str(payload, "output_artifact_kind"),
        "currently_implemented": _require_bool(payload, "currently_implemented"),
        "auto_insertable_future": _require_bool(payload, "auto_insertable_future"),
        "selected_by_user": _require_bool(payload, "selected_by_user"),
        "inserted_by_planner": _require_bool(payload, "inserted_by_planner"),
        "status": status,
    }


def validate_planning_diagnostic_v1(payload: Mapping[str, object]) -> PlanningDiagnosticV1:
    schema_version = payload.get("schema_version")
    if schema_version != PLANNING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Planning diagnostic schema_version must be 1")
    severity = payload.get("severity")
    if not _is_planning_severity_v1(severity):
        raise ValueError("Planning diagnostic severity must be info, warning, or error")

    steps_obj = payload.get("steps")
    if not isinstance(steps_obj, list):
        raise TypeError("Planning diagnostic field 'steps' must be a list")
    steps: list[PlanningStepV1] = []
    for step_obj in cast("list[object]", steps_obj):
        if not isinstance(step_obj, Mapping):
            raise TypeError("Planning diagnostic steps must be objects")
        steps.append(validate_planning_step_v1(cast("Mapping[str, object]", step_obj)))

    final_output_obj = payload.get("final_output")
    if final_output_obj is not None and not isinstance(final_output_obj, str):
        raise TypeError("Planning diagnostic final_output must be a string or null")

    diagnostic: PlanningDiagnosticV1 = {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "ok": _require_bool(payload, "ok"),
        "contract_path_reachable": _require_bool(payload, "contract_path_reachable"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "source_artifact_kind": _require_str(payload, "source_artifact_kind"),
        "destination_id": _require_str(payload, "destination_id"),
        "selected_modules": _require_str_list(payload, "selected_modules"),
        "steps": steps,
        "final_output": final_output_obj,
        "destination_accepted": _require_bool(payload, "destination_accepted"),
        "accepted_outputs": _require_str_list(payload, "accepted_outputs"),
        "preferred_outputs": _require_str_list(payload, "preferred_outputs"),
        "missing_modules": _require_str_list(payload, "missing_modules"),
        "future_modules_required": _require_str_list(payload, "future_modules_required"),
        "unimplemented_modules": _require_str_list(payload, "unimplemented_modules"),
        "runtime_ready_modules": _require_str_list(payload, "runtime_ready_modules"),
        "not_runtime_ready_modules": _require_str_list(payload, "not_runtime_ready_modules"),
        "missing_runtime_contracts": _require_str_list(payload, "missing_runtime_contracts"),
        "runtime_readiness": validate_runtime_readiness_summary_v1(
            _require_mapping(payload, "runtime_readiness")
        ),
        "missing_artifact_kinds": _require_str_list(payload, "missing_artifact_kinds"),
        "hidden_compensation_allowed": _require_bool(payload, "hidden_compensation_allowed"),
        "message": _require_str(payload, "message"),
        "severity": severity,
    }
    module_runtime_ready = payload.get("module_runtime_ready")
    if module_runtime_ready is not None:
        if not isinstance(module_runtime_ready, bool):
            raise TypeError("Planning diagnostic module_runtime_ready must be a boolean")
        diagnostic["module_runtime_ready"] = module_runtime_ready
    destination_runtime_ready = payload.get("destination_runtime_ready")
    if destination_runtime_ready is not None:
        if not isinstance(destination_runtime_ready, bool):
            raise TypeError("Planning diagnostic destination_runtime_ready must be a boolean")
        diagnostic["destination_runtime_ready"] = destination_runtime_ready
    destination_runtime_currently_implemented = payload.get(
        "destination_runtime_currently_implemented"
    )
    if destination_runtime_currently_implemented is not None:
        if not isinstance(destination_runtime_currently_implemented, bool):
            raise TypeError(
                "Planning diagnostic destination_runtime_currently_implemented must be a boolean"
            )
        diagnostic["destination_runtime_currently_implemented"] = (
            destination_runtime_currently_implemented
        )
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Planning diagnostic notes must be an object")
        diagnostic["notes"] = dict(cast("Mapping[str, Any]", notes))
    if diagnostic["ok"] and (
        not diagnostic["contract_path_reachable"]
        or not diagnostic["runtime_ready"]
        or not diagnostic["destination_accepted"]
    ):
        raise ValueError(
            "Planning diagnostic ok=true requires contract_path_reachable=true, "
            "runtime_ready=true, and destination_accepted=true"
        )
    return diagnostic


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Planning contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)
