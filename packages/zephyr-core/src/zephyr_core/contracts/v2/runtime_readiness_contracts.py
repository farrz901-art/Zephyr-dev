from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
ReadinessSourceV1 = Literal[
    "module_runtime_registry",
    "module_io_registry",
    "destination_contract",
    "unknown",
]


class ModuleRuntimeReadinessV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    module_family: str
    selected: bool
    inserted_by_planner: bool
    required: bool
    contract_known: bool
    currently_implemented: bool
    runtime_ready: bool
    side_effect_free: bool
    requires_model: bool
    requires_network: bool
    requires_external_service: bool
    requires_credentials: bool
    deterministic: bool
    readiness_source: ReadinessSourceV1
    missing_reason: str | None
    notes: NotRequired[dict[str, Any]]


class RuntimeReadinessSummaryV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    contract_path_reachable: bool
    runtime_ready: bool
    required_modules: list[str]
    runtime_ready_modules: list[str]
    unimplemented_modules: list[str]
    not_runtime_ready_modules: list[str]
    future_modules_required: list[str]
    missing_runtime_contracts: list[str]
    module_readiness: list[ModuleRuntimeReadinessV1]
    warnings: list[str]
    errors: list[str]


def _is_readiness_source_v1(value: object) -> TypeGuard[ReadinessSourceV1]:
    return value in (
        "module_runtime_registry",
        "module_io_registry",
        "destination_contract",
        "unknown",
    )


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Runtime readiness field '{key}' must be a boolean")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Runtime readiness field '{key}' must be a string or null")
    return value


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Runtime readiness field '{key}' must be a string")
    return value


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Runtime readiness field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Runtime readiness field '{key}' entries must be strings")
        values.append(item)
    return values


def _is_sorted_unique(values: list[str]) -> bool:
    return values == sorted(set(values))


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Runtime readiness field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Runtime readiness field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def validate_module_runtime_readiness_v1(
    payload: Mapping[str, object],
) -> ModuleRuntimeReadinessV1:
    schema_version = payload.get("schema_version")
    if schema_version != RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module runtime readiness schema_version must be 1")

    readiness_source = payload.get("readiness_source")
    if not _is_readiness_source_v1(readiness_source):
        raise ValueError("Module runtime readiness readiness_source must be a known value")

    readiness: ModuleRuntimeReadinessV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "module_family": _require_str(payload, "module_family"),
        "selected": _require_bool(payload, "selected"),
        "inserted_by_planner": _require_bool(payload, "inserted_by_planner"),
        "required": _require_bool(payload, "required"),
        "contract_known": _require_bool(payload, "contract_known"),
        "currently_implemented": _require_bool(payload, "currently_implemented"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "side_effect_free": _require_bool(payload, "side_effect_free"),
        "requires_model": _require_bool(payload, "requires_model"),
        "requires_network": _require_bool(payload, "requires_network"),
        "requires_external_service": _require_bool(payload, "requires_external_service"),
        "requires_credentials": _require_bool(payload, "requires_credentials"),
        "deterministic": _require_bool(payload, "deterministic"),
        "readiness_source": readiness_source,
        "missing_reason": _require_optional_str(payload, "missing_reason"),
    }
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Module runtime readiness notes must be an object")
        readiness["notes"] = dict(cast("Mapping[str, Any]", notes))

    if readiness["runtime_ready"] and not readiness["currently_implemented"]:
        raise ValueError(
            "Module runtime readiness runtime_ready=true requires currently_implemented=true"
        )
    return readiness


def validate_runtime_readiness_summary_v1(
    payload: Mapping[str, object],
) -> RuntimeReadinessSummaryV1:
    schema_version = payload.get("schema_version")
    if schema_version != RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Runtime readiness summary schema_version must be 1")

    module_readiness = [
        validate_module_runtime_readiness_v1(item)
        for item in _require_mapping_list(payload, "module_readiness")
    ]
    summary: RuntimeReadinessSummaryV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": _require_bool(payload, "ok"),
        "contract_path_reachable": _require_bool(payload, "contract_path_reachable"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "required_modules": _require_str_list(payload, "required_modules"),
        "runtime_ready_modules": _require_str_list(payload, "runtime_ready_modules"),
        "unimplemented_modules": _require_str_list(payload, "unimplemented_modules"),
        "not_runtime_ready_modules": _require_str_list(payload, "not_runtime_ready_modules"),
        "future_modules_required": _require_str_list(payload, "future_modules_required"),
        "missing_runtime_contracts": _require_str_list(payload, "missing_runtime_contracts"),
        "module_readiness": module_readiness,
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }

    for key in (
        "required_modules",
        "runtime_ready_modules",
        "unimplemented_modules",
        "not_runtime_ready_modules",
        "future_modules_required",
        "missing_runtime_contracts",
        "warnings",
        "errors",
    ):
        if not _is_sorted_unique(summary[key]):
            raise ValueError(f"Runtime readiness summary {key} must be deterministic sorted unique")

    if summary["ok"] and (not summary["contract_path_reachable"] or not summary["runtime_ready"]):
        raise ValueError(
            "Runtime readiness summary ok=true requires contract_path_reachable=true and "
            "runtime_ready=true"
        )
    if summary["runtime_ready"] and (
        summary["unimplemented_modules"]
        or summary["not_runtime_ready_modules"]
        or summary["missing_runtime_contracts"]
    ):
        raise ValueError(
            "Runtime readiness summary runtime_ready=true requires no unimplemented, "
            "not_runtime_ready, or missing_runtime_contracts modules"
        )
    return summary
