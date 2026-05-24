from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

from zephyr_core.contracts.v2.runtime_readiness_contracts import (
    RuntimeReadinessSummaryV1,
    validate_runtime_readiness_summary_v1,
)
from zephyr_core.contracts.v2.workflow_contracts import (
    WorkflowPlanDiagnosticV1,
    WorkflowPlanInputV1,
    validate_workflow_plan_diagnostic_v1,
    validate_workflow_plan_input_v1,
)

WORKFLOW_COMPILE_SCHEMA_VERSION: Literal[1] = 1
WorkflowCompileSeverityV1 = Literal["info", "warning", "error"]


class WorkflowPlanIdentityV1(TypedDict):
    schema_version: Literal[1]
    workflow_id: str
    workflow_plan_id: str
    workflow_plan_sha256: str
    canonicalization: str
    identity_inputs: list[str]


class WorkflowPlanArtifactV1(TypedDict):
    schema_version: Literal[1]
    workflow_plan_id: str
    workflow_plan_sha256: str
    workflow_id: str
    plan: WorkflowPlanInputV1
    created_at_utc: str | None
    producer: str
    compatibility: dict[str, Any]
    identity: WorkflowPlanIdentityV1


class WorkflowLaneCompileResultV1(TypedDict):
    schema_version: Literal[1]
    lane_id: str
    lane_kind: str
    required: bool
    ok: bool
    contract_path_reachable: bool
    module_runtime_ready: NotRequired[bool]
    destination_runtime_ready: NotRequired[bool]
    runtime_ready: bool
    final_output: str | None
    destination_id: str | None
    selected_modules: list[str]
    future_modules_required: list[str]
    unimplemented_modules: list[str]
    runtime_ready_modules: list[str]
    not_runtime_ready_modules: list[str]
    missing_runtime_contracts: list[str]
    compile_notes: list[str]


class CompiledWorkflowPlanV1(TypedDict):
    schema_version: Literal[1]
    workflow_plan_id: str
    workflow_plan_sha256: str
    workflow_id: str
    compile_id: str
    compile_sha256: str
    compile_mode: Literal["dry_run_static"]
    diagnostic: WorkflowPlanDiagnosticV1
    lane_compile_results: list[WorkflowLaneCompileResultV1]
    ok: bool
    contract_path_reachable: bool
    module_runtime_ready: NotRequired[bool]
    destination_runtime_ready: NotRequired[bool]
    runtime_ready: bool
    required_modules: list[str]
    future_modules_required: list[str]
    unimplemented_modules: list[str]
    runtime_ready_modules: list[str]
    not_runtime_ready_modules: list[str]
    missing_runtime_contracts: list[str]
    runtime_readiness: RuntimeReadinessSummaryV1
    hidden_compensation_allowed: bool
    executable: Literal[False]
    created_at_utc: str | None
    producer: str
    notes: NotRequired[dict[str, Any]]


class WorkflowPlanCompileResultV1(TypedDict):
    schema_version: Literal[1]
    workflow_plan_artifact: WorkflowPlanArtifactV1
    compiled_plan: CompiledWorkflowPlanV1
    ok: bool
    contract_path_reachable: bool
    runtime_ready: bool
    message: str
    severity: WorkflowCompileSeverityV1


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Workflow compile contract field '{key}' must be a string")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Workflow compile contract field '{key}' must be a boolean")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Workflow compile contract field '{key}' must be a string or null")
    return value


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Workflow compile contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Workflow compile contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Workflow compile contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Workflow compile contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Workflow compile contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _is_compile_severity_v1(value: object) -> TypeGuard[WorkflowCompileSeverityV1]:
    return value in ("info", "warning", "error")


def _is_sorted_unique(values: list[str]) -> bool:
    return values == sorted(set(values))


def validate_workflow_plan_identity_v1(payload: Mapping[str, object]) -> WorkflowPlanIdentityV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_COMPILE_SCHEMA_VERSION:
        raise ValueError("Workflow plan identity schema_version must be 1")
    workflow_plan_id = _require_str(payload, "workflow_plan_id")
    if not workflow_plan_id.startswith("wfplan_v1_"):
        raise ValueError("workflow_plan_id must start with wfplan_v1_")
    identity: WorkflowPlanIdentityV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_id": _require_str(payload, "workflow_id"),
        "workflow_plan_id": workflow_plan_id,
        "workflow_plan_sha256": _require_str(payload, "workflow_plan_sha256"),
        "canonicalization": _require_str(payload, "canonicalization"),
        "identity_inputs": _require_str_list(payload, "identity_inputs"),
    }
    return identity


def validate_workflow_plan_artifact_v1(payload: Mapping[str, object]) -> WorkflowPlanArtifactV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_COMPILE_SCHEMA_VERSION:
        raise ValueError("Workflow plan artifact schema_version must be 1")
    identity = validate_workflow_plan_identity_v1(_require_mapping(payload, "identity"))
    plan = validate_workflow_plan_input_v1(_require_mapping(payload, "plan"))
    artifact: WorkflowPlanArtifactV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_id": _require_str(payload, "workflow_plan_id"),
        "workflow_plan_sha256": _require_str(payload, "workflow_plan_sha256"),
        "workflow_id": _require_str(payload, "workflow_id"),
        "plan": plan,
        "created_at_utc": _require_optional_str(payload, "created_at_utc"),
        "producer": _require_str(payload, "producer"),
        "compatibility": dict(
            cast("Mapping[str, Any]", _require_mapping(payload, "compatibility")),
        ),
        "identity": identity,
    }
    if artifact["workflow_plan_id"] != identity["workflow_plan_id"]:
        raise ValueError(
            "Workflow plan artifact identity.workflow_plan_id must match workflow_plan_id",
        )
    if artifact["workflow_plan_sha256"] != identity["workflow_plan_sha256"]:
        raise ValueError(
            "Workflow plan artifact identity.workflow_plan_sha256 must match workflow_plan_sha256"
        )
    if artifact["workflow_id"] != identity["workflow_id"]:
        raise ValueError("Workflow plan artifact identity.workflow_id must match workflow_id")
    return artifact


def validate_workflow_lane_compile_result_v1(
    payload: Mapping[str, object],
) -> WorkflowLaneCompileResultV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_COMPILE_SCHEMA_VERSION:
        raise ValueError("Workflow lane compile result schema_version must be 1")
    result: WorkflowLaneCompileResultV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "lane_id": _require_str(payload, "lane_id"),
        "lane_kind": _require_str(payload, "lane_kind"),
        "required": _require_bool(payload, "required"),
        "ok": _require_bool(payload, "ok"),
        "contract_path_reachable": _require_bool(payload, "contract_path_reachable"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "final_output": _require_optional_str(payload, "final_output"),
        "destination_id": _require_optional_str(payload, "destination_id"),
        "selected_modules": _require_str_list(payload, "selected_modules"),
        "future_modules_required": _require_str_list(payload, "future_modules_required"),
        "unimplemented_modules": _require_str_list(payload, "unimplemented_modules"),
        "runtime_ready_modules": _require_str_list(payload, "runtime_ready_modules"),
        "not_runtime_ready_modules": _require_str_list(payload, "not_runtime_ready_modules"),
        "missing_runtime_contracts": _require_str_list(payload, "missing_runtime_contracts"),
        "compile_notes": _require_str_list(payload, "compile_notes"),
    }
    module_runtime_ready = payload.get("module_runtime_ready")
    if module_runtime_ready is not None:
        if not isinstance(module_runtime_ready, bool):
            raise TypeError("Workflow lane compile result module_runtime_ready must be a boolean")
        result["module_runtime_ready"] = module_runtime_ready
    destination_runtime_ready = payload.get("destination_runtime_ready")
    if destination_runtime_ready is not None:
        if not isinstance(destination_runtime_ready, bool):
            raise TypeError(
                "Workflow lane compile result destination_runtime_ready must be a boolean"
            )
        result["destination_runtime_ready"] = destination_runtime_ready
    if result["ok"] and (not result["contract_path_reachable"] or not result["runtime_ready"]):
        raise ValueError(
            "Workflow lane compile result ok=true requires contract_path_reachable=true and "
            "runtime_ready=true"
        )
    return result


def validate_compiled_workflow_plan_v1(
    payload: Mapping[str, object],
) -> CompiledWorkflowPlanV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_COMPILE_SCHEMA_VERSION:
        raise ValueError("Compiled workflow plan schema_version must be 1")
    compile_mode = payload.get("compile_mode")
    if compile_mode != "dry_run_static":
        raise ValueError("Compiled workflow plan compile_mode must be dry_run_static")
    executable = payload.get("executable")
    if executable is not False:
        raise ValueError("Compiled workflow plan executable must always be False")

    workflow_plan_id = _require_str(payload, "workflow_plan_id")
    if not workflow_plan_id.startswith("wfplan_v1_"):
        raise ValueError("workflow_plan_id must start with wfplan_v1_")
    compile_id = _require_str(payload, "compile_id")
    if not compile_id.startswith("wfcompile_v1_"):
        raise ValueError("compile_id must start with wfcompile_v1_")

    diagnostic = validate_workflow_plan_diagnostic_v1(_require_mapping(payload, "diagnostic"))
    lane_compile_results = [
        validate_workflow_lane_compile_result_v1(item)
        for item in _require_mapping_list(payload, "lane_compile_results")
    ]

    compiled: CompiledWorkflowPlanV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_id": workflow_plan_id,
        "workflow_plan_sha256": _require_str(payload, "workflow_plan_sha256"),
        "workflow_id": _require_str(payload, "workflow_id"),
        "compile_id": compile_id,
        "compile_sha256": _require_str(payload, "compile_sha256"),
        "compile_mode": "dry_run_static",
        "diagnostic": diagnostic,
        "lane_compile_results": lane_compile_results,
        "ok": _require_bool(payload, "ok"),
        "contract_path_reachable": _require_bool(payload, "contract_path_reachable"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "required_modules": _require_str_list(payload, "required_modules"),
        "future_modules_required": _require_str_list(payload, "future_modules_required"),
        "unimplemented_modules": _require_str_list(payload, "unimplemented_modules"),
        "runtime_ready_modules": _require_str_list(payload, "runtime_ready_modules"),
        "not_runtime_ready_modules": _require_str_list(payload, "not_runtime_ready_modules"),
        "missing_runtime_contracts": _require_str_list(payload, "missing_runtime_contracts"),
        "runtime_readiness": validate_runtime_readiness_summary_v1(
            _require_mapping(payload, "runtime_readiness")
        ),
        "hidden_compensation_allowed": _require_bool(payload, "hidden_compensation_allowed"),
        "executable": False,
        "created_at_utc": _require_optional_str(payload, "created_at_utc"),
        "producer": _require_str(payload, "producer"),
    }
    module_runtime_ready = payload.get("module_runtime_ready")
    if module_runtime_ready is not None:
        if not isinstance(module_runtime_ready, bool):
            raise TypeError("Compiled workflow plan module_runtime_ready must be a boolean")
        compiled["module_runtime_ready"] = module_runtime_ready
    destination_runtime_ready = payload.get("destination_runtime_ready")
    if destination_runtime_ready is not None:
        if not isinstance(destination_runtime_ready, bool):
            raise TypeError("Compiled workflow plan destination_runtime_ready must be a boolean")
        compiled["destination_runtime_ready"] = destination_runtime_ready
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Compiled workflow plan notes must be an object")
        compiled["notes"] = dict(cast("Mapping[str, Any]", notes))

    if compiled["ok"] and (
        not compiled["contract_path_reachable"] or not compiled["runtime_ready"]
    ):
        raise ValueError(
            "Compiled workflow plan ok=true requires contract_path_reachable=true and "
            "runtime_ready=true"
        )
    if compiled["ok"] != diagnostic["ok"]:
        raise ValueError("Compiled workflow plan ok must match diagnostic.ok")
    if compiled["runtime_ready"] != diagnostic["workflow_runtime_ready"]:
        raise ValueError(
            "Compiled workflow plan runtime_ready must match diagnostic.workflow_runtime_ready"
        )
    if compiled["contract_path_reachable"] != diagnostic["workflow_contract_path_reachable"]:
        raise ValueError(
            "Compiled workflow plan contract_path_reachable must match "
            "diagnostic.workflow_contract_path_reachable"
        )
    if compiled["hidden_compensation_allowed"] != diagnostic["hidden_compensation_allowed"]:
        raise ValueError(
            "Compiled workflow plan hidden_compensation_allowed must match "
            "diagnostic.hidden_compensation_allowed"
        )
    for key in (
        "required_modules",
        "future_modules_required",
        "unimplemented_modules",
        "runtime_ready_modules",
        "not_runtime_ready_modules",
        "missing_runtime_contracts",
    ):
        if not _is_sorted_unique(compiled[key]):
            raise ValueError(f"Compiled workflow plan {key} must be deterministic sorted unique")
    return compiled


def validate_workflow_plan_compile_result_v1(
    payload: Mapping[str, object],
) -> WorkflowPlanCompileResultV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_COMPILE_SCHEMA_VERSION:
        raise ValueError("Workflow plan compile result schema_version must be 1")
    severity = payload.get("severity")
    if not _is_compile_severity_v1(severity):
        raise ValueError("Workflow plan compile result severity must be info, warning, or error")
    artifact = validate_workflow_plan_artifact_v1(
        _require_mapping(payload, "workflow_plan_artifact"),
    )
    compiled = validate_compiled_workflow_plan_v1(_require_mapping(payload, "compiled_plan"))
    result: WorkflowPlanCompileResultV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_artifact": artifact,
        "compiled_plan": compiled,
        "ok": _require_bool(payload, "ok"),
        "contract_path_reachable": _require_bool(payload, "contract_path_reachable"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "message": _require_str(payload, "message"),
        "severity": severity,
    }
    if result["ok"] and (not result["contract_path_reachable"] or not result["runtime_ready"]):
        raise ValueError(
            "Workflow plan compile result ok=true requires contract_path_reachable=true and "
            "runtime_ready=true"
        )
    if result["ok"] != compiled["ok"]:
        raise ValueError("Workflow plan compile result ok must match compiled_plan.ok")
    if result["runtime_ready"] != compiled["runtime_ready"]:
        raise ValueError(
            "Workflow plan compile result runtime_ready must match compiled_plan.runtime_ready",
        )
    if result["contract_path_reachable"] != compiled["contract_path_reachable"]:
        raise ValueError(
            "Workflow plan compile result contract_path_reachable must match "
            "compiled_plan.contract_path_reachable"
        )
    return result
