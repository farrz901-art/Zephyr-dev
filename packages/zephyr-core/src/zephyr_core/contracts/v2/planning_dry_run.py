from __future__ import annotations

from collections.abc import Mapping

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
from zephyr_core.contracts.v2.planning_contracts import (
    PLANNING_CONTRACT_SCHEMA_VERSION,
    PlanningDiagnosticV1,
    PlanningStepStatusV1,
    PlanningStepV1,
    validate_planning_diagnostic_v1,
)
from zephyr_core.contracts.v2.runtime_readiness import summarize_runtime_readiness_v1
from zephyr_core.contracts.v2.runtime_readiness_contracts import (
    RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
    RuntimeReadinessSummaryV1,
)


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


def _base_diagnostic(
    *,
    source_artifact_kind: str,
    destination_id: str,
    selected_modules: list[str],
    accepted_outputs: list[str] | None = None,
    preferred_outputs: list[str] | None = None,
    hidden_compensation_allowed: bool = False,
) -> PlanningDiagnosticV1:
    empty_runtime_readiness: RuntimeReadinessSummaryV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": False,
        "contract_path_reachable": False,
        "runtime_ready": False,
        "required_modules": [],
        "runtime_ready_modules": [],
        "unimplemented_modules": [],
        "not_runtime_ready_modules": [],
        "future_modules_required": [],
        "missing_runtime_contracts": [],
        "module_readiness": [],
        "warnings": [],
        "errors": [],
    }
    return {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "ok": False,
        "contract_path_reachable": False,
        "runtime_ready": False,
        "source_artifact_kind": source_artifact_kind,
        "destination_id": destination_id,
        "selected_modules": list(selected_modules),
        "steps": [],
        "final_output": None,
        "destination_accepted": False,
        "accepted_outputs": list(accepted_outputs or []),
        "preferred_outputs": list(preferred_outputs or []),
        "missing_modules": [],
        "future_modules_required": [],
        "unimplemented_modules": [],
        "runtime_ready_modules": [],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": empty_runtime_readiness,
        "missing_artifact_kinds": [],
        "hidden_compensation_allowed": hidden_compensation_allowed,
        "message": "",
        "severity": "error",
    }


def _choose_output_kind(
    *,
    module_contract: ModuleIOContractV1,
    target_output: str | None = None,
) -> str:
    produces = module_contract["produces"]
    if len(produces) == 1:
        return produces[0]
    if target_output is not None and target_output in produces:
        return target_output
    return produces[0]


def _make_step(
    *,
    module_contract: ModuleIOContractV1,
    input_artifact_kind: str,
    output_artifact_kind: str,
    selected_by_user: bool,
    inserted_by_planner: bool,
    status: PlanningStepStatusV1,
) -> PlanningStepV1:
    return {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "module_id": module_contract["module_id"],
        "accepts": list(module_contract["accepts"]),
        "produces": list(module_contract["produces"]),
        "input_artifact_kind": input_artifact_kind,
        "output_artifact_kind": output_artifact_kind,
        "currently_implemented": module_contract["currently_implemented"],
        "auto_insertable_future": module_contract["auto_insertable_future"],
        "selected_by_user": selected_by_user,
        "inserted_by_planner": inserted_by_planner,
        "status": status,
    }


def _status_for_step(
    *,
    selected_by_user: bool,
    currently_implemented: bool,
) -> PlanningStepStatusV1:
    if selected_by_user:
        return "selected_implemented" if currently_implemented else "selected_unimplemented"
    return "auto_inserted_implemented" if currently_implemented else "auto_inserted_future"


def _build_transition_path(
    *,
    current_output: str,
    target_output: str,
    module_registry: Mapping[str, ModuleIOContractV1],
) -> list[tuple[str, str]]:
    if current_output == target_output:
        return []
    queue: list[tuple[str, list[tuple[str, str]]]] = [(current_output, [])]
    visited: set[str] = {current_output}
    while queue:
        artifact_kind, path = queue.pop(0)
        for module_id, contract in module_registry.items():
            if artifact_kind not in contract["accepts"]:
                continue
            next_output = _choose_output_kind(
                module_contract=contract,
                target_output=target_output,
            )
            next_path = [*path, (module_id, next_output)]
            if next_output == target_output:
                return next_path
            if next_output in visited:
                continue
            visited.add(next_output)
            queue.append((next_output, next_path))
    return []


def _select_best_transition(
    *,
    current_output: str,
    destination_contract: DestinationInputContractV1,
    module_registry: Mapping[str, ModuleIOContractV1],
) -> tuple[str | None, list[tuple[str, str]]]:
    for target_output in [*destination_contract["preferred"], *destination_contract["accepts"]]:
        path = _build_transition_path(
            current_output=current_output,
            target_output=target_output,
            module_registry=module_registry,
        )
        if path:
            return target_output, path
    return None, []


def _finalize_success_like_result(
    *,
    diagnostic: PlanningDiagnosticV1,
    destination_runtime_contract: DestinationRuntimeContractV1 | None,
) -> PlanningDiagnosticV1:
    module_ids = [step["module_id"] for step in diagnostic["steps"]]
    inserted_module_ids = [
        step["module_id"] for step in diagnostic["steps"] if step["inserted_by_planner"]
    ]
    required_module_ids = [*module_ids, *diagnostic["missing_modules"]]
    runtime_readiness = summarize_runtime_readiness_v1(
        module_ids=module_ids,
        inserted_module_ids=inserted_module_ids,
        required_module_ids=required_module_ids,
        contract_path_reachable=diagnostic["contract_path_reachable"]
        and diagnostic["destination_accepted"],
    )
    diagnostic["runtime_readiness"] = runtime_readiness
    diagnostic["future_modules_required"] = list(runtime_readiness["future_modules_required"])
    diagnostic["unimplemented_modules"] = list(runtime_readiness["unimplemented_modules"])
    diagnostic["runtime_ready_modules"] = list(runtime_readiness["runtime_ready_modules"])
    diagnostic["not_runtime_ready_modules"] = list(runtime_readiness["not_runtime_ready_modules"])
    diagnostic["missing_runtime_contracts"] = list(runtime_readiness["missing_runtime_contracts"])
    diagnostic["module_runtime_ready"] = (
        runtime_readiness["runtime_ready"]
        and diagnostic["contract_path_reachable"]
        and diagnostic["destination_accepted"]
        and not diagnostic["missing_modules"]
    )
    diagnostic["destination_runtime_currently_implemented"] = (
        False
        if destination_runtime_contract is None
        else destination_runtime_contract["currently_implemented"]
    )
    diagnostic["destination_runtime_ready"] = (
        False
        if destination_runtime_contract is None
        else destination_runtime_contract["runtime_ready"]
    )
    diagnostic["runtime_ready"] = (
        diagnostic["module_runtime_ready"] and diagnostic["destination_runtime_ready"]
    )
    diagnostic["ok"] = (
        diagnostic["contract_path_reachable"]
        and diagnostic["runtime_ready"]
        and diagnostic["destination_accepted"]
    )
    if diagnostic["ok"]:
        diagnostic["severity"] = "info"
        diagnostic["message"] = (
            f"Contract path is reachable and static runtime is ready for destination "
            f"'{diagnostic['destination_id']}'."
        )
    elif (
        diagnostic["contract_path_reachable"]
        and diagnostic["destination_accepted"]
        and diagnostic["module_runtime_ready"]
        and not diagnostic["destination_runtime_ready"]
    ):
        diagnostic["severity"] = "warning"
        diagnostic["message"] = (
            "Module chain is runtime-ready, but destination runtime is not ready for "
            f"destination '{diagnostic['destination_id']}'."
        )
    elif diagnostic["contract_path_reachable"] and diagnostic["destination_accepted"]:
        diagnostic["severity"] = "warning"
        blockers = diagnostic["future_modules_required"] or diagnostic["not_runtime_ready_modules"]
        blocker_text = ", ".join(blockers)
        diagnostic["message"] = (
            "Future contract path is reachable, but runtime is not ready because required "
            f"modules are not runtime-ready: {blocker_text}."
        )
    else:
        diagnostic["severity"] = "error"
    return validate_planning_diagnostic_v1(diagnostic)


def _finalize_result(
    *,
    diagnostic: PlanningDiagnosticV1,
    destination_runtime_contract: DestinationRuntimeContractV1 | None,
) -> PlanningDiagnosticV1:
    module_ids = [step["module_id"] for step in diagnostic["steps"]]
    inserted_module_ids = [
        step["module_id"] for step in diagnostic["steps"] if step["inserted_by_planner"]
    ]
    required_module_ids = [*module_ids, *diagnostic["missing_modules"]]
    runtime_readiness = summarize_runtime_readiness_v1(
        module_ids=module_ids,
        inserted_module_ids=inserted_module_ids,
        required_module_ids=required_module_ids,
        contract_path_reachable=diagnostic["contract_path_reachable"]
        and diagnostic["destination_accepted"],
        future_modules_required=diagnostic["future_modules_required"],
    )
    diagnostic["runtime_readiness"] = runtime_readiness
    diagnostic["future_modules_required"] = list(runtime_readiness["future_modules_required"])
    diagnostic["unimplemented_modules"] = list(runtime_readiness["unimplemented_modules"])
    diagnostic["runtime_ready_modules"] = list(runtime_readiness["runtime_ready_modules"])
    diagnostic["not_runtime_ready_modules"] = list(runtime_readiness["not_runtime_ready_modules"])
    diagnostic["missing_runtime_contracts"] = list(runtime_readiness["missing_runtime_contracts"])
    diagnostic["module_runtime_ready"] = (
        runtime_readiness["runtime_ready"]
        and diagnostic["contract_path_reachable"]
        and diagnostic["destination_accepted"]
        and not diagnostic["missing_modules"]
    )
    diagnostic["destination_runtime_currently_implemented"] = (
        False
        if destination_runtime_contract is None
        else destination_runtime_contract["currently_implemented"]
    )
    diagnostic["destination_runtime_ready"] = (
        False
        if destination_runtime_contract is None
        else destination_runtime_contract["runtime_ready"]
    )
    diagnostic["runtime_ready"] = (
        diagnostic["module_runtime_ready"] and diagnostic["destination_runtime_ready"]
    )
    diagnostic["ok"] = (
        diagnostic["contract_path_reachable"]
        and diagnostic["runtime_ready"]
        and diagnostic["destination_accepted"]
    )
    return validate_planning_diagnostic_v1(diagnostic)


def dry_run_plan_v1(
    *,
    source_artifact_kind: str,
    selected_modules: list[str],
    destination_id: str,
    allow_future_modules: bool = False,
    allow_auto_insert: bool = False,
    module_registry: Mapping[str, ModuleIOContractV1] | None = None,
    destination_registry: Mapping[str, DestinationInputContractV1] | None = None,
    destination_runtime_registry: Mapping[str, DestinationRuntimeContractV1] | None = None,
    artifact_registry: Mapping[str, ArtifactContractV1] | None = None,
) -> PlanningDiagnosticV1:
    modules = _module_registry(module_registry)
    destinations = _destination_registry(destination_registry)
    destination_runtimes = _destination_runtime_registry(destination_runtime_registry)
    artifacts = _artifact_registry(artifact_registry)

    if source_artifact_kind not in artifacts:
        diagnostic = _base_diagnostic(
            source_artifact_kind=source_artifact_kind,
            destination_id=destination_id,
            selected_modules=selected_modules,
        )
        diagnostic["message"] = (
            f"Unknown source artifact kind '{source_artifact_kind}'. Register the artifact kind "
            "before dry-run planning."
        )
        return _finalize_result(diagnostic=diagnostic, destination_runtime_contract=None)

    destination = destinations.get(destination_id)
    if destination is None:
        diagnostic = _base_diagnostic(
            source_artifact_kind=source_artifact_kind,
            destination_id=destination_id,
            selected_modules=selected_modules,
        )
        diagnostic["message"] = (
            f"Unknown destination contract '{destination_id}'. Register the destination before "
            "dry-run planning."
        )
        return _finalize_result(diagnostic=diagnostic, destination_runtime_contract=None)

    diagnostic = _base_diagnostic(
        source_artifact_kind=source_artifact_kind,
        destination_id=destination_id,
        selected_modules=selected_modules,
        accepted_outputs=destination["accepts"],
        preferred_outputs=destination["preferred"],
        hidden_compensation_allowed=destination["hidden_compensation_allowed"],
    )
    destination_runtime_contract = destination_runtimes.get(destination_id)

    current_artifact = source_artifact_kind
    for module_id in selected_modules:
        module_contract = modules.get(module_id)
        if module_contract is None:
            diagnostic["final_output"] = current_artifact
            diagnostic["message"] = f"Unknown module '{module_id}' in selected_modules."
            return _finalize_result(
                diagnostic=diagnostic,
                destination_runtime_contract=destination_runtime_contract,
            )
        if current_artifact not in module_contract["accepts"]:
            diagnostic["steps"].append(
                _make_step(
                    module_contract=module_contract,
                    input_artifact_kind=current_artifact,
                    output_artifact_kind=current_artifact,
                    selected_by_user=True,
                    inserted_by_planner=False,
                    status="not_run",
                )
            )
            diagnostic["final_output"] = current_artifact
            diagnostic["message"] = (
                f"Selected module '{module_id}' does not accept current artifact kind "
                f"'{current_artifact}'."
            )
            return _finalize_result(
                diagnostic=diagnostic,
                destination_runtime_contract=destination_runtime_contract,
            )
        output_artifact_kind = _choose_output_kind(module_contract=module_contract)
        diagnostic["steps"].append(
            _make_step(
                module_contract=module_contract,
                input_artifact_kind=current_artifact,
                output_artifact_kind=output_artifact_kind,
                selected_by_user=True,
                inserted_by_planner=False,
                status=_status_for_step(
                    selected_by_user=True,
                    currently_implemented=module_contract["currently_implemented"],
                ),
            )
        )
        current_artifact = output_artifact_kind

    diagnostic["final_output"] = current_artifact
    rejected_outputs = set(destination.get("rejects", []))
    if current_artifact in destination["accepts"] and current_artifact not in rejected_outputs:
        diagnostic["contract_path_reachable"] = True
        diagnostic["destination_accepted"] = True
        return _finalize_success_like_result(
            diagnostic=diagnostic,
            destination_runtime_contract=destination_runtime_contract,
        )

    if not allow_auto_insert:
        target_output, path = _select_best_transition(
            current_output=current_artifact,
            destination_contract=destination,
            module_registry=modules,
        )
        diagnostic["missing_modules"] = [module_id for module_id, _ in path]
        diagnostic["missing_artifact_kinds"] = (
            [target_output] if target_output is not None else list(destination["accepts"])
        )
        missing_modules = ", ".join(diagnostic["missing_modules"]) or "none"
        diagnostic["message"] = (
            f"Current output '{current_artifact}' is not accepted by destination "
            f"'{destination_id}'. Missing modules: {missing_modules}."
        )
        return _finalize_result(
            diagnostic=diagnostic,
            destination_runtime_contract=destination_runtime_contract,
        )

    target_output, transition_path = _select_best_transition(
        current_output=current_artifact,
        destination_contract=destination,
        module_registry=modules,
    )
    if target_output is None or not transition_path:
        diagnostic["missing_artifact_kinds"] = list(destination["accepts"])
        diagnostic["message"] = (
            f"No dry-run transition path from '{current_artifact}' to destination "
            f"'{destination_id}' was found in the module registry."
        )
        return _finalize_result(
            diagnostic=diagnostic,
            destination_runtime_contract=destination_runtime_contract,
        )

    inserted_steps: list[PlanningStepV1] = []
    transition_modules = [module_id for module_id, _ in transition_path]
    transition_runtime_readiness = summarize_runtime_readiness_v1(
        module_ids=transition_modules,
        inserted_module_ids=transition_modules,
        required_module_ids=transition_modules,
        contract_path_reachable=True,
    )
    future_modules_required = list(transition_runtime_readiness["future_modules_required"])
    next_input = current_artifact
    for module_id, output_artifact_kind in transition_path:
        module_contract = modules[module_id]
        inserted_steps.append(
            _make_step(
                module_contract=module_contract,
                input_artifact_kind=next_input,
                output_artifact_kind=output_artifact_kind,
                selected_by_user=False,
                inserted_by_planner=True,
                status=_status_for_step(
                    selected_by_user=False,
                    currently_implemented=module_contract["currently_implemented"],
                ),
            )
        )
        next_input = output_artifact_kind

    if future_modules_required and not allow_future_modules:
        diagnostic["missing_modules"] = transition_modules
        diagnostic["missing_artifact_kinds"] = [target_output]
        diagnostic["message"] = (
            "Future modules are required for this destination path, but "
            "allow_future_modules=false. "
            f"Required future modules: {', '.join(transition_modules)}."
        )
        diagnostic["final_output"] = current_artifact
        return _finalize_result(
            diagnostic=diagnostic,
            destination_runtime_contract=destination_runtime_contract,
        )

    diagnostic["steps"].extend(inserted_steps)
    diagnostic["final_output"] = target_output
    diagnostic["contract_path_reachable"] = True
    diagnostic["destination_accepted"] = True
    diagnostic["missing_artifact_kinds"] = []
    diagnostic["missing_modules"] = []
    return _finalize_success_like_result(
        diagnostic=diagnostic,
        destination_runtime_contract=destination_runtime_contract,
    )
