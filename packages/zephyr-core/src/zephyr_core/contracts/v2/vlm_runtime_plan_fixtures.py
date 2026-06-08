from __future__ import annotations

from zephyr_core.contracts.v2.vlm_runtime_plan_contracts import (
    VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
    VlmModelAssetPlanRefV1,
    VlmRuntimeDependencyPlanRefV1,
    VlmRuntimeEnvironmentPlanRefV1,
    VlmRuntimePackagePlanRefV1,
    VlmRuntimePlanBoundarySetV1,
    VlmRuntimePlanRefV1,
    VlmRuntimeReadinessGateV1,
)


def valid_vlm_runtime_plan_ref_fixture_v1() -> VlmRuntimePlanRefV1:
    return {
        "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
        "runtime_plan_ref": "vlm_runtime_plan_deepseek_ocr_family_future",
        "plan_kind": "package_planning",
        "review_status": "planned",
        "vlm_provider_ref": "vlm_provider_ref_local_document_vlm",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "license_review_ref": "vlm_license_review_ref_deferred",
        "safety_review_ref": "vlm_safety_review_ref_deferred",
        "redteam_plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
        "metadata": {"fixture": "vlm_runtime_plan_ref_v1"},
    }


def valid_vlm_runtime_package_plan_ref_fixture_v1() -> VlmRuntimePackagePlanRefV1:
    return {
        "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
        "package_plan_ref": "vlm_runtime_package_plan_future_zephyr_vlm",
        "package_plan_kind": "future_package",
        "package_created": False,
        "future_package_ref": "zephyr_vlm_future_package_ref",
        "worker_package_ref": "zephyr_vlm_future_worker_package_ref",
        "metadata": {"fixture": "vlm_runtime_package_plan_ref_v1"},
    }


def valid_vlm_runtime_dependency_plan_ref_fixture_v1() -> VlmRuntimeDependencyPlanRefV1:
    return {
        "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
        "dependency_plan_ref": "vlm_runtime_dependency_plan_model_framework_category",
        "dependency_plan_kind": "model_framework_category",
        "dependency_added": False,
        "dependency_install_allowed": False,
        "dependency_category_ref": "vlm_dependency_category_model_framework",
        "review_ref": "vlm_dependency_review_ref_deferred",
        "metadata": {"fixture": "vlm_runtime_dependency_plan_ref_v1"},
    }


def valid_vlm_model_asset_plan_ref_fixture_v1() -> VlmModelAssetPlanRefV1:
    return {
        "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
        "model_asset_plan_ref": "vlm_model_asset_plan_model_card_ref_only",
        "asset_plan_kind": "model_card_ref",
        "model_asset_downloaded": False,
        "model_download_allowed": False,
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "repository_ref": "vlm_model_repository_ref_deepseek_ocr_family",
        "license_review_ref": "vlm_license_review_ref_deferred",
        "safety_review_ref": "vlm_safety_review_ref_deferred",
        "metadata": {"fixture": "vlm_model_asset_plan_ref_v1"},
    }


def valid_vlm_runtime_environment_plan_ref_fixture_v1() -> VlmRuntimeEnvironmentPlanRefV1:
    return {
        "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
        "environment_plan_ref": "vlm_runtime_environment_plan_local_cpu",
        "environment_kind": "local_cpu",
        "gpu_runtime_enabled": False,
        "network_allowed_by_default": False,
        "resource_profile_ref": "vlm_resource_profile_ref_deferred",
        "metadata": {"fixture": "vlm_runtime_environment_plan_ref_v1"},
    }


def valid_vlm_remote_runtime_environment_plan_ref_fixture_v1() -> VlmRuntimeEnvironmentPlanRefV1:
    return {
        "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
        "environment_plan_ref": "vlm_runtime_environment_plan_remote_api_gated",
        "environment_kind": "remote_api",
        "gpu_runtime_enabled": False,
        "network_allowed_by_default": False,
        "provider_gate_ref": "vlm_provider_gate_ref_deferred",
        "metadata": {"fixture": "vlm_remote_runtime_environment_plan_ref_v1"},
    }


def valid_vlm_runtime_readiness_gate_fixture_v1() -> VlmRuntimeReadinessGateV1:
    return {
        "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
        "readiness_gate_ref": "vlm_runtime_readiness_gate_future_implementation",
        "decision_kind": "requires_runtime_review",
        "runtime_ready": False,
        "package_creation_allowed": False,
        "dependency_install_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "provider_call_allowed": False,
        "eval_execution_allowed": False,
        "runtime_plan_ref": "vlm_runtime_plan_deepseek_ocr_family_future",
        "package_plan_ref": "vlm_runtime_package_plan_future_zephyr_vlm",
        "dependency_plan_ref": "vlm_runtime_dependency_plan_model_framework_category",
        "model_asset_plan_ref": "vlm_model_asset_plan_model_card_ref_only",
        "environment_plan_ref": "vlm_runtime_environment_plan_local_cpu",
        "safety_review_ref": "vlm_safety_review_ref_deferred",
        "license_review_ref": "vlm_license_review_ref_deferred",
        "redteam_review_ref": "vlm_redteam_review_ref_deferred",
        "metadata": {"fixture": "vlm_runtime_readiness_gate_v1"},
    }


def valid_vlm_runtime_plan_boundary_set_fixture_v1() -> VlmRuntimePlanBoundarySetV1:
    return {
        "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
        "runtime_plans": [
            valid_vlm_runtime_plan_ref_fixture_v1(),
            {
                "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
                "runtime_plan_ref": "vlm_runtime_plan_worker_topology_future",
                "plan_kind": "worker_planning",
                "review_status": "review_required",
                "vlm_provider_ref": "vlm_provider_ref_local_document_vlm",
                "safety_review_ref": "vlm_safety_review_ref_deferred",
                "redteam_plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
                "metadata": {"fixture": "vlm_runtime_worker_plan_ref_v1"},
            },
            {
                "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
                "runtime_plan_ref": "vlm_runtime_plan_dependency_categories_future",
                "plan_kind": "dependency_planning",
                "review_status": "review_pending",
                "license_review_ref": "vlm_license_review_ref_deferred",
                "safety_review_ref": "vlm_safety_review_ref_deferred",
                "metadata": {"fixture": "vlm_runtime_dependency_plan_ref_v1"},
            },
        ],
        "package_plans": [
            valid_vlm_runtime_package_plan_ref_fixture_v1(),
            {
                "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
                "package_plan_ref": "vlm_runtime_package_plan_worker_deferred",
                "package_plan_kind": "future_worker_package",
                "package_created": False,
                "future_package_ref": "zephyr_vlm_future_package_ref",
                "worker_package_ref": "zephyr_vlm_future_worker_package_ref",
                "metadata": {"fixture": "vlm_runtime_worker_package_plan_ref_v1"},
            },
        ],
        "dependency_plans": [
            valid_vlm_runtime_dependency_plan_ref_fixture_v1(),
            {
                "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
                "dependency_plan_ref": "vlm_runtime_dependency_plan_gpu_category",
                "dependency_plan_kind": "gpu_acceleration_category",
                "dependency_added": False,
                "dependency_install_allowed": False,
                "dependency_category_ref": "vlm_dependency_category_gpu_acceleration",
                "review_ref": "vlm_dependency_review_ref_deferred",
                "metadata": {"fixture": "vlm_runtime_gpu_dependency_plan_ref_v1"},
            },
            {
                "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
                "dependency_plan_ref": "vlm_runtime_dependency_plan_no_dependency_added",
                "dependency_plan_kind": "no_dependency_added",
                "dependency_added": False,
                "dependency_install_allowed": False,
                "dependency_category_ref": "vlm_dependency_category_deferred",
                "review_ref": "vlm_dependency_review_ref_deferred",
                "metadata": {"fixture": "vlm_runtime_no_dependency_added_plan_ref_v1"},
            },
        ],
        "model_asset_plans": [
            valid_vlm_model_asset_plan_ref_fixture_v1(),
            {
                "schema_version": VLM_RUNTIME_PLAN_CONTRACT_SCHEMA_VERSION,
                "model_asset_plan_ref": "vlm_model_asset_plan_no_asset_downloaded",
                "asset_plan_kind": "no_asset_downloaded",
                "model_asset_downloaded": False,
                "model_download_allowed": False,
                "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
                "repository_ref": "vlm_model_repository_ref_deepseek_ocr_family",
                "license_review_ref": "vlm_license_review_ref_deferred",
                "safety_review_ref": "vlm_safety_review_ref_deferred",
                "metadata": {"fixture": "vlm_model_asset_no_download_plan_ref_v1"},
            },
        ],
        "environment_plans": [
            valid_vlm_runtime_environment_plan_ref_fixture_v1(),
            valid_vlm_remote_runtime_environment_plan_ref_fixture_v1(),
        ],
        "readiness_gates": [valid_vlm_runtime_readiness_gate_fixture_v1()],
        "metadata": {"fixture": "vlm_runtime_plan_boundary_set_v1"},
    }
