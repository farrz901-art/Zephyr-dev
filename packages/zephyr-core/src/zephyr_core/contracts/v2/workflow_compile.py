from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import cast

from zephyr_core.contracts.v2.artifact_contracts import (
    ArtifactContractV1,
    default_artifact_contract_registry_v1,
)
from zephyr_core.contracts.v2.destination_contracts import (
    DestinationInputContractV1,
    default_destination_input_contract_registry_v1,
)
from zephyr_core.contracts.v2.destination_runtime_contracts import (
    DestinationRuntimeContractV1,
    default_destination_runtime_contract_registry_v1,
)
from zephyr_core.contracts.v2.module_contracts import (
    ModuleIOContractV1,
    default_module_contract_registry_v1,
)
from zephyr_core.contracts.v2.workflow_compile_contracts import (
    WORKFLOW_COMPILE_SCHEMA_VERSION,
    CompiledWorkflowPlanV1,
    WorkflowLaneCompileResultV1,
    WorkflowPlanArtifactV1,
    WorkflowPlanCompileResultV1,
    WorkflowPlanIdentityV1,
    validate_compiled_workflow_plan_v1,
    validate_workflow_plan_artifact_v1,
    validate_workflow_plan_compile_result_v1,
)
from zephyr_core.contracts.v2.workflow_contracts import (
    WORKFLOW_CONTRACT_SCHEMA_VERSION,
    WorkflowLaneDiagnosticV1,
    WorkflowPlanInputV1,
    validate_workflow_plan_input_v1,
)
from zephyr_core.contracts.v2.workflow_dry_run import dry_run_workflow_plan_v1

WORKFLOW_PLAN_CANONICALIZATION_V1 = "json_sorted_keys_compact_v1"
WORKFLOW_PLAN_IDENTITY_INPUTS_V1 = ["workflow_id", "lanes", "metadata"]


def _artifact_registry(
    registry: Mapping[str, ArtifactContractV1] | None,
) -> dict[str, ArtifactContractV1]:
    return default_artifact_contract_registry_v1() if registry is None else dict(registry)


def _destination_registry(
    registry: Mapping[str, DestinationInputContractV1] | None,
) -> dict[str, DestinationInputContractV1]:
    return default_destination_input_contract_registry_v1() if registry is None else dict(registry)


def _module_registry(
    registry: Mapping[str, ModuleIOContractV1] | None,
) -> dict[str, ModuleIOContractV1]:
    return default_module_contract_registry_v1() if registry is None else dict(registry)


def _destination_runtime_registry(
    registry: Mapping[str, DestinationRuntimeContractV1] | None,
) -> dict[str, DestinationRuntimeContractV1]:
    if registry is None:
        return default_destination_runtime_contract_registry_v1()
    return dict(registry)


def _canonical_json_text(payload: Mapping[str, object]) -> str:
    try:
        return json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
    except TypeError as exc:
        raise TypeError(f"Workflow payload is not JSON-serializable: {exc}") from exc


def _pretty_json_text(payload: Mapping[str, object]) -> str:
    try:
        return (
            json.dumps(
                payload,
                ensure_ascii=False,
                sort_keys=True,
                indent=2,
            )
            + "\n"
        )
    except TypeError as exc:
        raise TypeError(f"Workflow payload is not JSON-serializable: {exc}") from exc


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _unique_sorted(values: Iterable[str]) -> list[str]:
    return sorted(set(values))


def canonical_workflow_plan_json_v1(plan: WorkflowPlanInputV1) -> str:
    validated = validate_workflow_plan_input_v1(plan)
    return _canonical_json_text(cast("Mapping[str, object]", validated))


def build_workflow_plan_sha256_v1(plan: WorkflowPlanInputV1) -> str:
    return _sha256_text(canonical_workflow_plan_json_v1(plan))


def build_workflow_plan_id_v1(plan: WorkflowPlanInputV1) -> str:
    return f"wfplan_v1_{build_workflow_plan_sha256_v1(plan)[:24]}"


def build_workflow_plan_identity_v1(plan: WorkflowPlanInputV1) -> WorkflowPlanIdentityV1:
    validated = validate_workflow_plan_input_v1(plan)
    workflow_plan_sha256 = build_workflow_plan_sha256_v1(validated)
    return {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_id": validated["workflow_id"],
        "workflow_plan_id": f"wfplan_v1_{workflow_plan_sha256[:24]}",
        "workflow_plan_sha256": workflow_plan_sha256,
        "canonicalization": WORKFLOW_PLAN_CANONICALIZATION_V1,
        "identity_inputs": list(WORKFLOW_PLAN_IDENTITY_INPUTS_V1),
    }


def canonical_compiled_workflow_json_v1(compiled: CompiledWorkflowPlanV1) -> str:
    return _canonical_json_text(cast("Mapping[str, object]", compiled))


def build_compile_sha256_v1(compiled_without_compile_sha256: CompiledWorkflowPlanV1) -> str:
    payload = dict(compiled_without_compile_sha256)
    payload["compile_sha256"] = ""
    payload["compile_id"] = ""
    payload["created_at_utc"] = None
    return _sha256_text(_canonical_json_text(cast("Mapping[str, object]", payload)))


def build_compile_id_v1(compile_sha256: str) -> str:
    return f"wfcompile_v1_{compile_sha256[:24]}"


def _build_lane_compile_result(
    lane_diagnostic: WorkflowLaneDiagnosticV1,
) -> WorkflowLaneCompileResultV1:
    compile_notes: list[str] = []
    if lane_diagnostic["graph_errors"]:
        compile_notes.extend(lane_diagnostic["graph_errors"])
    if lane_diagnostic["future_modules_required"]:
        compile_notes.append(
            "Future modules required: " + ", ".join(lane_diagnostic["future_modules_required"]),
        )
    if not lane_diagnostic["required"]:
        compile_notes.append("Optional lane.")
    return {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "lane_id": lane_diagnostic["lane_id"],
        "lane_kind": lane_diagnostic["lane_kind"],
        "required": lane_diagnostic["required"],
        "ok": lane_diagnostic["ok"],
        "contract_path_reachable": lane_diagnostic["contract_path_reachable"],
        "module_runtime_ready": lane_diagnostic.get("module_runtime_ready", False),
        "destination_runtime_ready": lane_diagnostic.get("destination_runtime_ready", False),
        "runtime_ready": lane_diagnostic["runtime_ready"],
        "final_output": lane_diagnostic["final_output"],
        "destination_id": lane_diagnostic["destination_id"],
        "selected_modules": list(lane_diagnostic["selected_modules"]),
        "future_modules_required": list(lane_diagnostic["future_modules_required"]),
        "unimplemented_modules": list(lane_diagnostic["unimplemented_modules"]),
        "runtime_ready_modules": list(lane_diagnostic["runtime_ready_modules"]),
        "not_runtime_ready_modules": list(lane_diagnostic["not_runtime_ready_modules"]),
        "missing_runtime_contracts": list(lane_diagnostic["missing_runtime_contracts"]),
        "compile_notes": compile_notes,
    }


def _required_modules_from_lane(lane_diagnostic: WorkflowLaneDiagnosticV1) -> list[str]:
    planning = lane_diagnostic["planning_diagnostic"]
    if planning is None:
        return list(lane_diagnostic["selected_modules"])
    return [step["module_id"] for step in planning["steps"]]


def compile_workflow_plan_v1(
    *,
    plan: WorkflowPlanInputV1,
    created_at_utc: str | None = None,
    producer: str = "zephyr-core.workflow_compile.v1",
    module_registry: Mapping[str, ModuleIOContractV1] | None = None,
    destination_registry: Mapping[str, DestinationInputContractV1] | None = None,
    destination_runtime_registry: Mapping[str, DestinationRuntimeContractV1] | None = None,
    artifact_registry: Mapping[str, ArtifactContractV1] | None = None,
) -> WorkflowPlanCompileResultV1:
    validated_plan = validate_workflow_plan_input_v1(plan)
    modules = _module_registry(module_registry)
    destinations = _destination_registry(destination_registry)
    destination_runtimes = _destination_runtime_registry(destination_runtime_registry)
    artifacts = _artifact_registry(artifact_registry)

    identity = build_workflow_plan_identity_v1(validated_plan)
    artifact: WorkflowPlanArtifactV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_id": identity["workflow_plan_id"],
        "workflow_plan_sha256": identity["workflow_plan_sha256"],
        "workflow_id": validated_plan["workflow_id"],
        "plan": validated_plan,
        "created_at_utc": created_at_utc,
        "producer": producer,
        "compatibility": {
            "workflow_contract_schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
            "workflow_compile_schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
            "workflow_planning_model": "wf1_dry_run_static",
        },
        "identity": identity,
    }

    diagnostic = dry_run_workflow_plan_v1(
        workflow=validated_plan,
        module_registry=modules,
        destination_registry=destinations,
        destination_runtime_registry=destination_runtimes,
        artifact_registry=artifacts,
    )
    lane_compile_results = [
        _build_lane_compile_result(lane_diagnostic)
        for lane_diagnostic in diagnostic["lane_diagnostics"]
    ]

    required_modules = _unique_sorted(
        module_id
        for lane_diagnostic in diagnostic["lane_diagnostics"]
        for module_id in _required_modules_from_lane(lane_diagnostic)
    )
    future_modules_required = _unique_sorted(
        module_id
        for lane_diagnostic in diagnostic["lane_diagnostics"]
        for module_id in lane_diagnostic["future_modules_required"]
    )
    unimplemented_modules = _unique_sorted(
        module_id
        for lane_diagnostic in diagnostic["lane_diagnostics"]
        for module_id in lane_diagnostic["unimplemented_modules"]
    )
    runtime_ready_modules = _unique_sorted(
        module_id
        for lane_diagnostic in diagnostic["lane_diagnostics"]
        for module_id in lane_diagnostic["runtime_ready_modules"]
    )
    not_runtime_ready_modules = _unique_sorted(
        module_id
        for lane_diagnostic in diagnostic["lane_diagnostics"]
        for module_id in lane_diagnostic["not_runtime_ready_modules"]
    )
    missing_runtime_contracts = _unique_sorted(
        module_id
        for lane_diagnostic in diagnostic["lane_diagnostics"]
        for module_id in lane_diagnostic["missing_runtime_contracts"]
    )

    compiled_plan: CompiledWorkflowPlanV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_id": identity["workflow_plan_id"],
        "workflow_plan_sha256": identity["workflow_plan_sha256"],
        "workflow_id": validated_plan["workflow_id"],
        "compile_id": "",
        "compile_sha256": "",
        "compile_mode": "dry_run_static",
        "diagnostic": diagnostic,
        "lane_compile_results": lane_compile_results,
        "ok": diagnostic["ok"],
        "contract_path_reachable": diagnostic["workflow_contract_path_reachable"],
        "module_runtime_ready": diagnostic.get("module_runtime_ready", False),
        "destination_runtime_ready": diagnostic.get("destination_runtime_ready", False),
        "runtime_ready": diagnostic["workflow_runtime_ready"],
        "required_modules": required_modules,
        "future_modules_required": future_modules_required,
        "unimplemented_modules": unimplemented_modules,
        "runtime_ready_modules": runtime_ready_modules,
        "not_runtime_ready_modules": not_runtime_ready_modules,
        "missing_runtime_contracts": missing_runtime_contracts,
        "runtime_readiness": diagnostic["runtime_readiness_summary"],
        "hidden_compensation_allowed": diagnostic["hidden_compensation_allowed"],
        "executable": False,
        "created_at_utc": created_at_utc,
        "producer": producer,
    }
    if "notes" in diagnostic:
        compiled_plan["notes"] = {"workflow_diagnostic_notes": dict(diagnostic["notes"])}

    compile_sha256 = build_compile_sha256_v1(compiled_plan)
    compiled_plan["compile_sha256"] = compile_sha256
    compiled_plan["compile_id"] = build_compile_id_v1(compile_sha256)

    severity = diagnostic["severity"]
    if diagnostic["ok"]:
        message = "Workflow plan compiled for dry-run static analysis and is runtime-ready."
    elif diagnostic["workflow_contract_path_reachable"]:
        message = (
            "Workflow plan compiled for dry-run static analysis; contract path is reachable "
            "but runtime is not ready."
        )
    else:
        message = (
            "Workflow plan compiled for dry-run static analysis; contract path is not reachable."
        )

    compile_result: WorkflowPlanCompileResultV1 = {
        "schema_version": WORKFLOW_COMPILE_SCHEMA_VERSION,
        "workflow_plan_artifact": artifact,
        "compiled_plan": compiled_plan,
        "ok": compiled_plan["ok"],
        "contract_path_reachable": compiled_plan["contract_path_reachable"],
        "runtime_ready": compiled_plan["runtime_ready"],
        "message": message,
        "severity": severity,
    }
    return validate_workflow_plan_compile_result_v1(compile_result)


def _write_json_atomic(path: Path, payload: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(_pretty_json_text(payload), encoding="utf-8")
    tmp_path.replace(path)


def write_workflow_plan_artifact_v1(path: str | Path, artifact: WorkflowPlanArtifactV1) -> None:
    validated = validate_workflow_plan_artifact_v1(artifact)
    _write_json_atomic(Path(path), cast("Mapping[str, object]", validated))


def read_workflow_plan_artifact_v1(path: str | Path) -> WorkflowPlanArtifactV1:
    target = Path(path)
    try:
        loaded = cast("object", json.loads(target.read_text(encoding="utf-8")))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Corrupted workflow plan artifact JSON: {target}") from exc
    if not isinstance(loaded, Mapping):
        raise TypeError("Workflow plan artifact JSON root must be an object")
    payload = cast("Mapping[str, object]", loaded)
    raw_plan = payload.get("plan")
    if isinstance(raw_plan, Mapping):
        validated_plan = validate_workflow_plan_input_v1(
            cast("Mapping[str, object]", raw_plan),
        )
        expected_sha = build_workflow_plan_sha256_v1(validated_plan)
        expected_id = build_workflow_plan_id_v1(validated_plan)
        raw_sha = payload.get("workflow_plan_sha256")
        if isinstance(raw_sha, str) and raw_sha != expected_sha:
            raise ValueError("Workflow plan artifact workflow_plan_sha256 mismatch")
        raw_id = payload.get("workflow_plan_id")
        if isinstance(raw_id, str) and raw_id != expected_id:
            raise ValueError("Workflow plan artifact workflow_plan_id mismatch")
    artifact = validate_workflow_plan_artifact_v1(payload)
    expected_sha = build_workflow_plan_sha256_v1(artifact["plan"])
    expected_id = build_workflow_plan_id_v1(artifact["plan"])
    if artifact["workflow_plan_sha256"] != expected_sha:
        raise ValueError("Workflow plan artifact workflow_plan_sha256 mismatch")
    if artifact["workflow_plan_id"] != expected_id:
        raise ValueError("Workflow plan artifact workflow_plan_id mismatch")
    return artifact


def write_compiled_workflow_plan_v1(path: str | Path, compiled: CompiledWorkflowPlanV1) -> None:
    validated = validate_compiled_workflow_plan_v1(compiled)
    _write_json_atomic(Path(path), cast("Mapping[str, object]", validated))


def read_compiled_workflow_plan_v1(path: str | Path) -> CompiledWorkflowPlanV1:
    target = Path(path)
    try:
        loaded = cast("object", json.loads(target.read_text(encoding="utf-8")))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Corrupted compiled workflow plan JSON: {target}") from exc
    if not isinstance(loaded, Mapping):
        raise TypeError("Compiled workflow plan JSON root must be an object")
    compiled = validate_compiled_workflow_plan_v1(cast("Mapping[str, object]", loaded))
    expected_sha = build_compile_sha256_v1(compiled)
    expected_id = build_compile_id_v1(expected_sha)
    if compiled["compile_sha256"] != expected_sha:
        raise ValueError("Compiled workflow plan compile_sha256 mismatch")
    if compiled["compile_id"] != expected_id:
        raise ValueError("Compiled workflow plan compile_id mismatch")
    return compiled
