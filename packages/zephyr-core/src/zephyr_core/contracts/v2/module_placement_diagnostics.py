from __future__ import annotations

from collections.abc import Mapping

from zephyr_core.contracts.v2.module_placement_contracts import (
    MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION,
    ModulePlacementDiagnosticV1,
    ModulePlacementRuleV1,
    ModulePlacementSeverityV1,
    default_module_placement_rule_registry_v1,
    validate_module_placement_diagnostic_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleRuntimeContractV1,
    default_module_runtime_contract_registry_v1,
)


def _placement_registry(
    registry: Mapping[str, ModulePlacementRuleV1] | None,
) -> dict[str, ModulePlacementRuleV1]:
    return default_module_placement_rule_registry_v1() if registry is None else dict(registry)


def _runtime_registry(
    registry: Mapping[str, ModuleRuntimeContractV1] | None,
) -> dict[str, ModuleRuntimeContractV1]:
    return default_module_runtime_contract_registry_v1() if registry is None else dict(registry)


def _rule_family(rule: ModulePlacementRuleV1) -> str:
    return rule["module_family"]


def _matches_constraint(rule: ModulePlacementRuleV1, constraint: str) -> bool:
    return constraint == rule["module_id"] or constraint == _rule_family(rule)


def diagnose_module_placement_v1(
    *,
    module_sequence: list[str],
    lane_kind: str,
    placement_registry: Mapping[str, ModulePlacementRuleV1] | None = None,
    runtime_registry: Mapping[str, ModuleRuntimeContractV1] | None = None,
) -> ModulePlacementDiagnosticV1:
    placements = _placement_registry(placement_registry)
    runtimes = _runtime_registry(runtime_registry)
    errors: list[str] = []
    warnings: list[str] = []
    if lane_kind not in ("uns", "it", "vector", "custom"):
        errors.append(f"Unknown lane kind '{lane_kind}'.")
    if not module_sequence:
        errors.append("Module placement diagnostic requires a non-empty module sequence.")

    rules: list[ModulePlacementRuleV1] = []
    for module_id in module_sequence:
        rule = placements.get(module_id)
        if rule is None:
            errors.append(f"Unknown module placement rule '{module_id}'.")
            continue
        rules.append(rule)

    if errors:
        diagnostic: ModulePlacementDiagnosticV1 = {
            "schema_version": MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION,
            "ok": False,
            "module_sequence": list(module_sequence),
            "lane_kind": lane_kind,
            "errors": errors,
            "warnings": warnings,
            "message": errors[0],
            "severity": "error",
        }
        return validate_module_placement_diagnostic_v1(diagnostic)

    for index, rule in enumerate(rules):
        module_id = rule["module_id"]
        previous_rules = rules[:index]
        next_rules = rules[index + 1 :]
        if lane_kind not in rule["requires_lane_kind"]:
            errors.append(
                f"Module '{module_id}' does not allow lane kind '{lane_kind}'.",
            )
        if rule["must_be_lane_start"] and index != 0:
            errors.append(f"Module '{module_id}' must be the lane start.")
        if rule["must_be_lane_end"] and index != len(rules) - 1:
            errors.append(f"Module '{module_id}' must be the lane end.")

        if (
            rule["allowed_after"]
            and previous_rules
            and not any(
                _matches_constraint(previous_rules[-1], item) for item in rule["allowed_after"]
            )
        ):
            errors.append(
                f"Module '{module_id}' is not allowed after '{previous_rules[-1]['module_id']}'.",
            )
        if (
            rule["allowed_before"]
            and next_rules
            and not any(_matches_constraint(next_rules[0], item) for item in rule["allowed_before"])
        ):
            errors.append(
                f"Module '{module_id}' is not allowed before '{next_rules[0]['module_id']}'.",
            )

        for forbidden in rule["forbidden_after"]:
            if any(
                _matches_constraint(previous_rule, forbidden) for previous_rule in previous_rules
            ):
                errors.append(
                    f"Module '{module_id}' cannot appear after '{forbidden}'.",
                )
        for forbidden in rule["forbidden_before"]:
            if any(_matches_constraint(next_rule, forbidden) for next_rule in next_rules):
                errors.append(
                    f"Module '{module_id}' cannot appear before '{forbidden}'.",
                )
        for required_before in rule["must_be_after_if_present"]:
            if any(
                _matches_constraint(candidate_rule, required_before)
                for candidate_rule in next_rules
            ):
                errors.append(
                    f"Module '{module_id}' must be after '{required_before}' when it is present.",
                )
        for required_after in rule["must_be_before_if_present"]:
            if any(
                _matches_constraint(candidate_rule, required_after)
                for candidate_rule in previous_rules
            ):
                errors.append(
                    f"Module '{module_id}' must be before '{required_after}' when it is present.",
                )

        if module_id == "chunker" and not any(
            candidate["module_family"] in {"partition", "enrich"} for candidate in previous_rules
        ):
            errors.append(
                "Module 'chunker' requires a prior partition or enrichment module.",
            )
        if module_id == "embedder" and not any(
            candidate["module_family"] in {"partition", "chunk", "enrich"}
            for candidate in previous_rules
        ):
            errors.append(
                "Module 'embedder' requires a prior partition, chunk, or enrichment module.",
            )
        if module_id == "extract" and not any(
            candidate["module_family"] == "partition" for candidate in previous_rules
        ):
            errors.append("Module 'extract' requires a prior partition module.")
        if rule["module_family"] == "enrich" and not any(
            candidate["module_family"] == "partition" for candidate in previous_rules
        ):
            errors.append(
                f"Enrichment module '{module_id}' requires a prior partition module.",
            )

        runtime_contract = runtimes.get(module_id)
        if runtime_contract is not None and not runtime_contract["runtime_ready"]:
            warnings.append(
                f"Module '{module_id}' is declared but not runtime-ready in UNS2-S0/S1.",
            )

    severity: ModulePlacementSeverityV1
    message: str
    if errors:
        severity = "error"
        message = errors[0]
        ok = False
    elif warnings:
        severity = "warning"
        message = "Module placement is valid, but one or more modules are not runtime-ready."
        ok = True
    else:
        severity = "info"
        message = "Module placement is valid."
        ok = True

    diagnostic = {
        "schema_version": MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION,
        "ok": ok,
        "module_sequence": list(module_sequence),
        "lane_kind": lane_kind,
        "errors": errors,
        "warnings": warnings,
        "message": message,
        "severity": severity,
    }
    return validate_module_placement_diagnostic_v1(diagnostic)
