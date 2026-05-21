from __future__ import annotations

from collections import deque
from collections.abc import Mapping
from typing import Literal, TypedDict

from zephyr_core.contracts.v2.artifact_contracts import (
    ArtifactContractV1,
    default_artifact_contract_registry_v1,
)
from zephyr_core.contracts.v2.destination_contracts import (
    DestinationInputContractV1,
    default_destination_input_contract_registry_v1,
)
from zephyr_core.contracts.v2.module_contracts import (
    ModuleIOContractV1,
    default_module_contract_registry_v1,
)

CONTRACT_MISMATCH_DIAGNOSTIC_SCHEMA_VERSION: Literal[1] = 1


class ContractMismatchDiagnosticV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    current_output: str
    destination_id: str
    accepted_outputs: list[str]
    preferred_outputs: list[str]
    missing_modules: list[str]
    missing_artifact_kinds: list[str]
    message: str
    severity: Literal["info", "warning", "error"]
    hidden_compensation_allowed: bool


def required_modules_for_transition_v1(
    current_output: str,
    target_output: str,
    *,
    module_registry: Mapping[str, ModuleIOContractV1] | None = None,
) -> list[str]:
    registry = (
        default_module_contract_registry_v1() if module_registry is None else dict(module_registry)
    )
    if current_output == target_output:
        return []
    queue: deque[tuple[str, list[str]]] = deque([(current_output, [])])
    visited: set[str] = {current_output}
    while queue:
        artifact_kind, path = queue.popleft()
        for module_id, contract in registry.items():
            if artifact_kind not in contract["accepts"]:
                continue
            for produced_kind in contract["produces"]:
                next_path = [*path, module_id]
                if produced_kind == target_output:
                    return next_path
                if produced_kind in visited:
                    continue
                visited.add(produced_kind)
                queue.append((produced_kind, next_path))
    return []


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


def diagnose_destination_contract_v1(
    *,
    current_output: str,
    destination_id: str,
    destination_registry: Mapping[str, DestinationInputContractV1] | None = None,
    module_registry: Mapping[str, ModuleIOContractV1] | None = None,
    artifact_registry: Mapping[str, ArtifactContractV1] | None = None,
) -> ContractMismatchDiagnosticV1:
    artifacts = _artifact_registry(artifact_registry)
    destinations = _destination_registry(destination_registry)
    modules = _module_registry(module_registry)

    if current_output not in artifacts:
        return {
            "schema_version": CONTRACT_MISMATCH_DIAGNOSTIC_SCHEMA_VERSION,
            "ok": False,
            "current_output": current_output,
            "destination_id": destination_id,
            "accepted_outputs": [],
            "preferred_outputs": [],
            "missing_modules": [],
            "missing_artifact_kinds": [current_output],
            "message": (
                f"Unknown current output contract '{current_output}'. "
                "Register the artifact kind before running destination diagnostics."
            ),
            "severity": "error",
            "hidden_compensation_allowed": False,
        }

    destination = destinations.get(destination_id)
    if destination is None:
        return {
            "schema_version": CONTRACT_MISMATCH_DIAGNOSTIC_SCHEMA_VERSION,
            "ok": False,
            "current_output": current_output,
            "destination_id": destination_id,
            "accepted_outputs": [],
            "preferred_outputs": [],
            "missing_modules": [],
            "missing_artifact_kinds": [],
            "message": (
                f"Unknown destination contract '{destination_id}'. "
                "Register the destination before running contract diagnostics."
            ),
            "severity": "error",
            "hidden_compensation_allowed": False,
        }

    accepted_outputs = list(destination["accepts"])
    preferred_outputs = list(destination["preferred"])
    rejected_outputs = list(destination.get("rejects", []))
    hidden_compensation_allowed = destination["hidden_compensation_allowed"]

    if current_output in accepted_outputs and current_output not in rejected_outputs:
        return {
            "schema_version": CONTRACT_MISMATCH_DIAGNOSTIC_SCHEMA_VERSION,
            "ok": True,
            "current_output": current_output,
            "destination_id": destination_id,
            "accepted_outputs": accepted_outputs,
            "preferred_outputs": preferred_outputs,
            "missing_modules": [],
            "missing_artifact_kinds": [],
            "message": (
                f"Current output '{current_output}' is accepted by destination '{destination_id}'."
            ),
            "severity": "info",
            "hidden_compensation_allowed": hidden_compensation_allowed,
        }

    best_target: str | None = None
    best_path: list[str] = []
    for target_output in [*preferred_outputs, *accepted_outputs]:
        path = required_modules_for_transition_v1(
            current_output,
            target_output,
            module_registry=modules,
        )
        if target_output == current_output:
            continue
        if not path:
            continue
        best_target = target_output
        best_path = path
        break

    missing_artifact_kinds = [best_target] if best_target is not None else accepted_outputs
    if best_target is None:
        message = (
            f"Current output '{current_output}' is not accepted by destination '{destination_id}'. "
            f"Accepted outputs: {', '.join(accepted_outputs)}. No declared transition path was "
            "found."
        )
    else:
        message = (
            f"Current output '{current_output}' is not accepted by destination '{destination_id}'. "
            f"Accepted outputs: {', '.join(accepted_outputs)}. Missing modules: "
            f"{', '.join(best_path)}. Target output: {best_target}."
        )
    return {
        "schema_version": CONTRACT_MISMATCH_DIAGNOSTIC_SCHEMA_VERSION,
        "ok": False,
        "current_output": current_output,
        "destination_id": destination_id,
        "accepted_outputs": accepted_outputs,
        "preferred_outputs": preferred_outputs,
        "missing_modules": best_path,
        "missing_artifact_kinds": missing_artifact_kinds,
        "message": message,
        "severity": "error",
        "hidden_compensation_allowed": hidden_compensation_allowed,
    }
