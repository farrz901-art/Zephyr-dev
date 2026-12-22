from __future__ import annotations

from collections.abc import Mapping

from zephyr_core.contracts.v2.module_contracts import (
    ModuleIOContractV1,
    default_module_contract_registry_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleRuntimeContractV1,
    default_module_runtime_contract_registry_v1,
)
from zephyr_core.contracts.v2.runtime_readiness_contracts import (
    RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
    ModuleRuntimeReadinessV1,
    RuntimeReadinessSummaryV1,
    validate_module_runtime_readiness_v1,
    validate_runtime_readiness_summary_v1,
)


def _runtime_registry(
    registry: Mapping[str, ModuleRuntimeContractV1] | None,
) -> dict[str, ModuleRuntimeContractV1]:
    return default_module_runtime_contract_registry_v1() if registry is None else dict(registry)


def _io_registry(
    registry: Mapping[str, ModuleIOContractV1] | None,
) -> dict[str, ModuleIOContractV1]:
    return default_module_contract_registry_v1() if registry is None else dict(registry)


def _sorted_unique(values: list[str]) -> list[str]:
    return sorted(set(values))


def _ordered_unique(values: list[str]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        ordered.append(value)
    return ordered


def resolve_module_runtime_readiness_v1(
    *,
    module_id: str,
    selected: bool,
    inserted_by_planner: bool,
    required: bool,
    runtime_registry: Mapping[str, ModuleRuntimeContractV1] | None = None,
    io_registry: Mapping[str, ModuleIOContractV1] | None = None,
) -> ModuleRuntimeReadinessV1:
    runtime_contract = _runtime_registry(runtime_registry).get(module_id)
    io_contract = _io_registry(io_registry).get(module_id)

    if runtime_contract is not None:
        readiness: ModuleRuntimeReadinessV1 = {
            "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
            "module_id": module_id,
            "module_family": runtime_contract["module_family"],
            "selected": selected,
            "inserted_by_planner": inserted_by_planner,
            "required": required,
            "contract_known": True,
            "currently_implemented": runtime_contract["currently_implemented"],
            "runtime_ready": runtime_contract["runtime_ready"],
            "side_effect_free": runtime_contract["side_effect_free"],
            "requires_model": runtime_contract["requires_model"],
            "requires_network": runtime_contract["requires_network"],
            "requires_external_service": runtime_contract["requires_external_service"],
            "requires_credentials": runtime_contract["requires_credentials"],
            "deterministic": runtime_contract["deterministic"],
            "readiness_source": "module_runtime_registry",
            "missing_reason": None,
        }
        if not runtime_contract["currently_implemented"]:
            readiness["missing_reason"] = "module is declared but not implemented"
        elif not runtime_contract["runtime_ready"]:
            readiness["missing_reason"] = "module is implemented but not runtime-ready"
        notes = runtime_contract.get("notes")
        if notes is not None:
            readiness["notes"] = dict(notes)
        return validate_module_runtime_readiness_v1(readiness)

    if io_contract is not None:
        readiness = {
            "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
            "module_id": module_id,
            "module_family": io_contract["module_family"],
            "selected": selected,
            "inserted_by_planner": inserted_by_planner,
            "required": required,
            "contract_known": True,
            "currently_implemented": io_contract["currently_implemented"],
            "runtime_ready": False,
            "side_effect_free": False,
            "requires_model": False,
            "requires_network": False,
            "requires_external_service": False,
            "requires_credentials": False,
            "deterministic": False,
            "readiness_source": "module_io_registry",
            "missing_reason": "module runtime contract is missing",
        }
        notes = io_contract.get("notes")
        if notes is not None:
            readiness["notes"] = dict(notes)
        return validate_module_runtime_readiness_v1(readiness)

    return validate_module_runtime_readiness_v1(
        {
            "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
            "module_id": module_id,
            "module_family": "unknown",
            "selected": selected,
            "inserted_by_planner": inserted_by_planner,
            "required": required,
            "contract_known": False,
            "currently_implemented": False,
            "runtime_ready": False,
            "side_effect_free": False,
            "requires_model": False,
            "requires_network": False,
            "requires_external_service": False,
            "requires_credentials": False,
            "deterministic": False,
            "readiness_source": "unknown",
            "missing_reason": "module contract is unknown",
        }
    )


def summarize_runtime_readiness_v1(
    *,
    module_ids: list[str],
    inserted_module_ids: list[str] | None = None,
    required_module_ids: list[str] | None = None,
    contract_path_reachable: bool,
    future_modules_required: list[str] | None = None,
    runtime_registry: Mapping[str, ModuleRuntimeContractV1] | None = None,
    io_registry: Mapping[str, ModuleIOContractV1] | None = None,
) -> RuntimeReadinessSummaryV1:
    inserted_set = set(inserted_module_ids or [])
    required_list = _ordered_unique(required_module_ids or module_ids)
    selected_set = set(module_ids) - inserted_set
    required_set = set(required_list)

    module_readiness = [
        resolve_module_runtime_readiness_v1(
            module_id=module_id,
            selected=module_id in selected_set,
            inserted_by_planner=module_id in inserted_set,
            required=module_id in required_set,
            runtime_registry=runtime_registry,
            io_registry=io_registry,
        )
        for module_id in required_list
    ]

    runtime_ready_modules = _sorted_unique(
        [
            item["module_id"]
            for item in module_readiness
            if item["required"] and item["runtime_ready"] and item["currently_implemented"]
        ]
    )
    unimplemented_modules = _sorted_unique(
        [
            item["module_id"]
            for item in module_readiness
            if item["required"] and item["contract_known"] and not item["currently_implemented"]
        ]
    )
    missing_runtime_contracts = _sorted_unique(
        [
            item["module_id"]
            for item in module_readiness
            if item["required"] and item["readiness_source"] == "module_io_registry"
        ]
    )
    not_runtime_ready_modules = _sorted_unique(
        [
            item["module_id"]
            for item in module_readiness
            if item["required"]
            and item["contract_known"]
            and item["currently_implemented"]
            and not item["runtime_ready"]
            and item["readiness_source"] == "module_runtime_registry"
        ]
    )
    computed_future_modules_required = _sorted_unique(
        unimplemented_modules
        + not_runtime_ready_modules
        + missing_runtime_contracts
        + (future_modules_required or [])
    )
    runtime_ready = not (
        unimplemented_modules or not_runtime_ready_modules or missing_runtime_contracts
    )

    warnings: list[str] = []
    errors: list[str] = []
    if not contract_path_reachable:
        errors.append("contract path is not reachable")
    if unimplemented_modules:
        warnings.append("unimplemented modules: " + ", ".join(unimplemented_modules))
    if not_runtime_ready_modules:
        warnings.append("not runtime-ready modules: " + ", ".join(not_runtime_ready_modules))
    if missing_runtime_contracts:
        warnings.append("missing runtime contracts: " + ", ".join(missing_runtime_contracts))

    summary: RuntimeReadinessSummaryV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": contract_path_reachable and runtime_ready,
        "contract_path_reachable": contract_path_reachable,
        "runtime_ready": runtime_ready,
        "required_modules": _sorted_unique(required_list),
        "runtime_ready_modules": runtime_ready_modules,
        "unimplemented_modules": unimplemented_modules,
        "not_runtime_ready_modules": not_runtime_ready_modules,
        "future_modules_required": computed_future_modules_required,
        "missing_runtime_contracts": missing_runtime_contracts,
        "module_readiness": module_readiness,
        "warnings": _sorted_unique(warnings),
        "errors": _sorted_unique(errors),
    }
    return validate_runtime_readiness_summary_v1(summary)
