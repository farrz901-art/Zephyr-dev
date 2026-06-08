from __future__ import annotations

from zephyr_core.contracts.v2.vlm_package_plan_contracts import (
    VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
    VlmPackageDependencyBoundaryRefV1,
    VlmPackageEntrypointPlanRefV1,
    VlmPackageImplementationGateV1,
    VlmPackageImportPolicyRefV1,
    VlmPackageModulePlanRefV1,
    VlmPackageOwnershipPlanRefV1,
    VlmPackagePlanBoundarySetV1,
)


def valid_vlm_package_ownership_plan_ref_fixture_v1() -> VlmPackageOwnershipPlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
        "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
        "package_plan_kind": "future_package",
        "review_status": "planned",
        "package_created": False,
        "future_package_ref": "zephyr_vlm_future_package_ref",
        "owner_ref": "vlm_package_owner_ref_deferred",
        "runtime_plan_ref": "vlm_runtime_plan_deepseek_ocr_family_future",
        "metadata": {"fixture": "vlm_package_ownership_plan_ref_v1"},
    }


def valid_vlm_package_module_plan_ref_fixture_v1() -> VlmPackageModulePlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
        "module_plan_ref": "vlm_package_module_plan_provider_adapter",
        "module_kind": "provider_adapter_module",
        "module_created": False,
        "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
        "module_ref": "zephyr_vlm_provider_adapter_module_ref",
        "dependency_boundary_ref": "vlm_package_dependency_boundary_core_only",
        "metadata": {"fixture": "vlm_package_module_plan_ref_v1"},
    }


def valid_vlm_package_import_policy_ref_fixture_v1() -> VlmPackageImportPolicyRefV1:
    return {
        "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
        "import_policy_ref": "vlm_package_import_policy_core_contracts_only",
        "import_policy_kind": "core_contracts_only",
        "import_policy_approved": False,
        "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
        "module_plan_ref": "vlm_package_module_plan_provider_adapter",
        "metadata": {"fixture": "vlm_package_import_policy_ref_v1"},
    }


def valid_vlm_package_dependency_boundary_ref_fixture_v1() -> VlmPackageDependencyBoundaryRefV1:
    return {
        "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
        "dependency_boundary_ref": "vlm_package_dependency_boundary_core_only",
        "dependency_boundary_kind": "dependency_category_ref_only",
        "dependency_added": False,
        "dependency_install_allowed": False,
        "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
        "dependency_category_ref": "vlm_dependency_category_deferred",
        "metadata": {"fixture": "vlm_package_dependency_boundary_ref_v1"},
    }


def valid_vlm_package_entrypoint_plan_ref_fixture_v1() -> VlmPackageEntrypointPlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
        "entrypoint_plan_ref": "vlm_package_entrypoint_plan_future_worker",
        "entrypoint_kind": "future_worker_entrypoint",
        "entrypoint_created": False,
        "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
        "module_plan_ref": "vlm_package_module_plan_worker_entrypoint",
        "runtime_plan_ref": "vlm_runtime_plan_worker_topology_future",
        "metadata": {"fixture": "vlm_package_entrypoint_plan_ref_v1"},
    }


def valid_vlm_package_implementation_gate_fixture_v1() -> VlmPackageImplementationGateV1:
    return {
        "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
        "implementation_gate_ref": "vlm_package_implementation_gate_future_skeleton",
        "decision_kind": "requires_package_review",
        "package_creation_allowed": False,
        "module_creation_allowed": False,
        "dependency_install_allowed": False,
        "runtime_implementation_allowed": False,
        "worker_implementation_allowed": False,
        "provider_sdk_import_allowed": False,
        "model_download_allowed": False,
        "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
        "runtime_plan_ref": "vlm_runtime_plan_deepseek_ocr_family_future",
        "license_review_ref": "vlm_license_review_ref_deferred",
        "safety_review_ref": "vlm_safety_review_ref_deferred",
        "redteam_review_ref": "vlm_redteam_review_ref_deferred",
        "metadata": {"fixture": "vlm_package_implementation_gate_v1"},
    }


def valid_vlm_package_plan_boundary_set_fixture_v1() -> VlmPackagePlanBoundarySetV1:
    return {
        "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
        "package_plans": [valid_vlm_package_ownership_plan_ref_fixture_v1()],
        "module_plans": [
            valid_vlm_package_module_plan_ref_fixture_v1(),
            {
                "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
                "module_plan_ref": "vlm_package_module_plan_runtime_facade",
                "module_kind": "runtime_facade_module",
                "module_created": False,
                "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
                "module_ref": "zephyr_vlm_runtime_facade_module_ref",
                "dependency_boundary_ref": "vlm_package_dependency_boundary_runtime_deferred",
                "metadata": {"fixture": "vlm_package_runtime_facade_module_plan_ref_v1"},
            },
            {
                "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
                "module_plan_ref": "vlm_package_module_plan_worker_entrypoint",
                "module_kind": "worker_entrypoint_module",
                "module_created": False,
                "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
                "module_ref": "zephyr_vlm_worker_entrypoint_module_ref",
                "dependency_boundary_ref": "vlm_package_dependency_boundary_runtime_deferred",
                "metadata": {"fixture": "vlm_package_worker_entrypoint_module_plan_ref_v1"},
            },
            {
                "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
                "module_plan_ref": "vlm_package_module_plan_model_asset_resolver",
                "module_kind": "model_asset_resolver_module",
                "module_created": False,
                "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
                "module_ref": "zephyr_vlm_model_asset_resolver_module_ref",
                "dependency_boundary_ref": "vlm_package_dependency_boundary_model_deferred",
                "metadata": {"fixture": "vlm_package_asset_resolver_module_plan_ref_v1"},
            },
        ],
        "import_policies": [
            valid_vlm_package_import_policy_ref_fixture_v1(),
            {
                "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
                "import_policy_ref": "vlm_package_import_policy_no_ingest_runtime",
                "import_policy_kind": "no_ingest_runtime_import",
                "import_policy_approved": False,
                "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
                "module_plan_ref": "vlm_package_module_plan_runtime_facade",
                "metadata": {"fixture": "vlm_package_no_ingest_import_policy_ref_v1"},
            },
            {
                "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
                "import_policy_ref": "vlm_package_import_policy_no_model_runtime",
                "import_policy_kind": "no_model_runtime_import",
                "import_policy_approved": False,
                "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
                "module_plan_ref": "vlm_package_module_plan_model_asset_resolver",
                "metadata": {"fixture": "vlm_package_no_model_runtime_policy_ref_v1"},
            },
        ],
        "dependency_boundaries": [
            valid_vlm_package_dependency_boundary_ref_fixture_v1(),
            {
                "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
                "dependency_boundary_ref": "vlm_package_dependency_boundary_runtime_deferred",
                "dependency_boundary_kind": "runtime_dependency_deferred",
                "dependency_added": False,
                "dependency_install_allowed": False,
                "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
                "dependency_category_ref": "vlm_dependency_category_runtime_deferred",
                "metadata": {"fixture": "vlm_package_runtime_dependency_boundary_ref_v1"},
            },
            {
                "schema_version": VLM_PACKAGE_PLAN_CONTRACT_SCHEMA_VERSION,
                "dependency_boundary_ref": "vlm_package_dependency_boundary_model_deferred",
                "dependency_boundary_kind": "provider_sdk_deferred",
                "dependency_added": False,
                "dependency_install_allowed": False,
                "package_plan_ref": "vlm_package_plan_future_zephyr_vlm",
                "dependency_category_ref": "vlm_dependency_category_model_provider_deferred",
                "metadata": {"fixture": "vlm_package_model_dependency_boundary_ref_v1"},
            },
        ],
        "entrypoint_plans": [valid_vlm_package_entrypoint_plan_ref_fixture_v1()],
        "implementation_gates": [valid_vlm_package_implementation_gate_fixture_v1()],
        "metadata": {"fixture": "vlm_package_plan_boundary_set_v1"},
    }
