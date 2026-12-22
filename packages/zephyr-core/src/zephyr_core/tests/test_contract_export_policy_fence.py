from __future__ import annotations

import ast
import importlib
import sys
from pathlib import Path

from zephyr_core.contracts.v2 import export_policy
from zephyr_core.contracts.v2.export_policy import (
    classify_contract_export_name,
    classify_contract_module_name,
    is_fixture_test_support_export,
    is_planning_governance_export,
    is_stable_runtime_export,
)

_ALLOWED_TIERS = {
    "stable_runtime",
    "internal_support",
    "fixture_test_support",
    "planning_governance",
    "legacy_or_compatibility",
    "unknown_needs_review",
}


def _contracts_v2_init_path() -> Path:
    policy_file = export_policy.__file__
    assert policy_file is not None
    return Path(policy_file).resolve().with_name("__init__.py")


def _read_v2_all_exports() -> list[str]:
    tree = ast.parse(_contracts_v2_init_path().read_text(encoding="utf-8"))
    exports: list[str] = []
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets
        ):
            if not isinstance(node.value, ast.List):
                raise TypeError("contracts/v2 __all__ must remain a list literal")
            exports = [
                item.value
                for item in node.value.elts
                if isinstance(item, ast.Constant) and isinstance(item.value, str)
            ]
            continue
        if (
            isinstance(node, ast.AugAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "__all__"
            and isinstance(node.value, ast.List)
        ):
            exports.extend(
                item.value
                for item in node.value.elts
                if isinstance(item, ast.Constant) and isinstance(item.value, str)
            )
    if not exports:
        raise AssertionError("contracts/v2 __all__ not found")
    return exports


def _read_v2_import_modules() -> list[str]:
    tree = ast.parse(_contracts_v2_init_path().read_text(encoding="utf-8"))
    return [
        node.module
        for node in tree.body
        if isinstance(node, ast.ImportFrom)
        and node.module is not None
        and node.module.startswith("zephyr_core.contracts.v2.")
    ]


def test_export_policy_module_imports_without_runtime_packages() -> None:
    before = set(sys.modules)
    importlib.import_module("zephyr_core.contracts.v2.export_policy")
    imported = set(sys.modules) - before

    assert not any(
        name == "zephyr_ingest"
        or name.startswith("zephyr_ingest.")
        or name == "uns_stream"
        or name.startswith("uns_stream.")
        or name == "it_stream"
        or name.startswith("it_stream.")
        or name == "zephyr_vlm"
        or name.startswith("zephyr_vlm.")
        for name in imported
    )


def test_known_planning_governance_families_are_fenced() -> None:
    assert (
        classify_contract_module_name(
            "zephyr_core.contracts.v2.doc_runtime_runtime_implementation_plan_contracts"
        )
        == "planning_governance"
    )
    assert (
        classify_contract_module_name("zephyr_core.contracts.v2.vlm_package_plan_contracts")
        == "planning_governance"
    )
    assert is_planning_governance_export("DocRuntimeRuntimeImplementationPlanGateV1")
    assert is_planning_governance_export("VlmPackagePlanGateV1")


def test_known_fixture_families_are_fenced() -> None:
    assert (
        classify_contract_module_name("zephyr_core.contracts.v2.destination_identity_fixtures")
        == "fixture_test_support"
    )
    assert is_fixture_test_support_export("valid_destination_identity_set_fixture_v1")
    assert is_fixture_test_support_export(
        "valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1"
    )


def test_known_consumed_runtime_and_support_families_are_classified() -> None:
    assert classify_contract_module_name("zephyr_core.contracts.v2.healthz") == "stable_runtime"
    assert classify_contract_module_name("zephyr_core.contracts.v2.lifecycle") == "stable_runtime"
    assert (
        classify_contract_module_name("zephyr_core.contracts.v2.file_artifact_partition_contracts")
        == "internal_support"
    )
    assert is_stable_runtime_export("BatchReportV1")
    assert is_stable_runtime_export("DeliveryPayloadV1")
    assert classify_contract_export_name("FilePartitionConfigV1") == "internal_support"


def test_unknown_export_names_are_marked_for_review() -> None:
    assert classify_contract_export_name("ExperimentalUnclassifiedFutureContract") == (
        "unknown_needs_review"
    )
    assert classify_contract_module_name("zephyr_core.contracts.v2.future_unclassified_module") == (
        "unknown_needs_review"
    )


def test_current_v2_all_exports_are_classified_without_removal_requirement() -> None:
    exports = _read_v2_all_exports()
    tiers = {name: classify_contract_export_name(name) for name in exports}

    assert len(exports) > 1500
    assert set(tiers.values()) <= _ALLOWED_TIERS
    assert "DocRuntimeRuntimeImplementationPlanGateV1" in exports
    assert "valid_doc_runtime_runtime_implementation_plan_gate_fixture_v1" in exports
    assert "BatchReportV1" in exports
    assert "DeliveryPayloadV1" in exports


def test_current_v2_import_modules_are_classified_without_pruning() -> None:
    modules = _read_v2_import_modules()
    tiers = {module: classify_contract_module_name(module) for module in modules}

    assert len(modules) > 100
    assert set(tiers.values()) <= _ALLOWED_TIERS
    assert (
        tiers["zephyr_core.contracts.v2.doc_runtime_runtime_implementation_plan_contracts"]
        == "planning_governance"
    )
    assert tiers["zephyr_core.contracts.v2.healthz"] == "stable_runtime"
    assert tiers["zephyr_core.contracts.v2.destination_identity_fixtures"] == (
        "fixture_test_support"
    )
