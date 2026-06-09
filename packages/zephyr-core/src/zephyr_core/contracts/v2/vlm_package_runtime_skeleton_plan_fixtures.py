from __future__ import annotations

from zephyr_core.contracts.v2.vlm_package_runtime_skeleton_plan_contracts import (
    VLM_PACKAGE_RUNTIME_SKELETON_PLAN_CONTRACT_SCHEMA_VERSION,
    VlmPackageRuntimeSkeletonBoundarySetV1,
    VlmPackageRuntimeSkeletonGateV1,
    VlmPackageRuntimeSkeletonPlanRefV1,
    VlmPackageRuntimeSkeletonPrerequisiteRefV1,
)


def valid_vlm_package_runtime_skeleton_plan_ref_fixture_v1() -> VlmPackageRuntimeSkeletonPlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_RUNTIME_SKELETON_PLAN_CONTRACT_SCHEMA_VERSION,
        "runtime_skeleton_plan_ref": "vlm_package_runtime_skeleton_future_runtime_plan_ref",
        "module_kind": "future_runtime_module",
        "surface_kind": "metadata_only_current",
        "decision_kind": "requires_runtime_skeleton_review",
        "review_status": "planned",
        "runtime_module_created": False,
        "runtime_api_allowed": False,
        "runtime_behavior_allowed": False,
        "worker_module_allowed": False,
        "provider_adapter_allowed": False,
        "model_connection_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "api_surface_ref": "p6k_vlm_package_api_surface_qa1_ref",
        "import_exposure_ref": "p6k_vlm_package_import_exposure_qa1_ref",
        "metadata": {"fixture": "vlm_package_runtime_skeleton_plan_ref_v1"},
    }


def valid_vlm_package_runtime_skeleton_prerequisite_ref_fixture_v1() -> (
    VlmPackageRuntimeSkeletonPrerequisiteRefV1
):
    return {
        "schema_version": VLM_PACKAGE_RUNTIME_SKELETON_PLAN_CONTRACT_SCHEMA_VERSION,
        "runtime_prerequisite_ref": "vlm_package_runtime_skeleton_metadata_api_qa_prereq_ref",
        "prerequisite_kind": "metadata_api_surface_qa_passed",
        "prerequisite_satisfied": False,
        "runtime_skeleton_plan_ref": "vlm_package_runtime_skeleton_future_runtime_plan_ref",
        "review_ref": "p6k_vlm_package_api_surface_qa1_ref",
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "metadata": {"fixture": "vlm_package_runtime_skeleton_prerequisite_ref_v1"},
    }


def valid_vlm_package_runtime_skeleton_gate_fixture_v1() -> VlmPackageRuntimeSkeletonGateV1:
    return {
        "schema_version": VLM_PACKAGE_RUNTIME_SKELETON_PLAN_CONTRACT_SCHEMA_VERSION,
        "runtime_skeleton_gate_ref": "vlm_package_runtime_skeleton_gate_review_required",
        "decision_kind": "requires_runtime_skeleton_review",
        "runtime_skeleton_allowed": False,
        "runtime_api_allowed": False,
        "runtime_behavior_allowed": False,
        "worker_module_allowed": False,
        "provider_adapter_allowed": False,
        "dependency_install_allowed": False,
        "provider_call_allowed": False,
        "model_connection_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "runtime_skeleton_plan_ref": "vlm_package_runtime_skeleton_future_runtime_plan_ref",
        "prerequisite_refs": ["vlm_package_runtime_skeleton_metadata_api_qa_prereq_ref"],
        "metadata": {"fixture": "vlm_package_runtime_skeleton_gate_v1"},
    }


def valid_vlm_package_runtime_skeleton_boundary_set_fixture_v1() -> (
    VlmPackageRuntimeSkeletonBoundarySetV1
):
    return {
        "schema_version": VLM_PACKAGE_RUNTIME_SKELETON_PLAN_CONTRACT_SCHEMA_VERSION,
        "runtime_skeleton_plans": [valid_vlm_package_runtime_skeleton_plan_ref_fixture_v1()],
        "prerequisites": [valid_vlm_package_runtime_skeleton_prerequisite_ref_fixture_v1()],
        "runtime_skeleton_gates": [valid_vlm_package_runtime_skeleton_gate_fixture_v1()],
        "metadata": {"fixture": "vlm_package_runtime_skeleton_boundary_set_v1"},
    }
