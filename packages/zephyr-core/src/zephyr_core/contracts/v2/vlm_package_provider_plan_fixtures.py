from __future__ import annotations

from zephyr_core.contracts.v2.vlm_package_provider_plan_contracts import (
    VLM_PACKAGE_PROVIDER_PLAN_CONTRACT_SCHEMA_VERSION,
    VlmPackageProviderBoundarySetV1,
    VlmPackageProviderGateV1,
    VlmPackageProviderPlanRefV1,
    VlmPackageProviderPrerequisiteRefV1,
)


def valid_vlm_package_provider_plan_ref_fixture_v1() -> VlmPackageProviderPlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_PROVIDER_PLAN_CONTRACT_SCHEMA_VERSION,
        "provider_plan_ref": "vlm_package_provider_deepseek_ocr_2_plan_ref",
        "provider_kind": "local_document_vlm_candidate",
        "execution_mode": "deferred",
        "candidate_kind": "deepseek_ocr_2_candidate",
        "candidate_ref": "deepseek_ocr_2_local_document_vlm_candidate_ref",
        "decision_kind": "requires_provider_review",
        "review_status": "planned",
        "provider_adapter_allowed": False,
        "provider_call_allowed": False,
        "local_model_connection_allowed": False,
        "remote_provider_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "dependency_install_allowed": False,
        "runtime_behavior_allowed": False,
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "runtime_skeleton_ref": "p6k_vlm_package_runtime_skeleton_qa1_ref",
        "api_surface_ref": "p6k_vlm_package_api_surface_qa1_ref",
        "metadata": {"fixture": "vlm_package_provider_plan_ref_v1"},
    }


def valid_vlm_package_provider_prerequisite_ref_fixture_v1() -> VlmPackageProviderPrerequisiteRefV1:
    return {
        "schema_version": VLM_PACKAGE_PROVIDER_PLAN_CONTRACT_SCHEMA_VERSION,
        "provider_prerequisite_ref": "vlm_package_provider_runtime_skeleton_qa_prereq_ref",
        "prerequisite_kind": "runtime_skeleton_qa_passed",
        "prerequisite_satisfied": False,
        "provider_plan_ref": "vlm_package_provider_deepseek_ocr_2_plan_ref",
        "review_ref": "p6k_vlm_package_runtime_skeleton_qa1_fix0_ref",
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "metadata": {"fixture": "vlm_package_provider_prerequisite_ref_v1"},
    }


def valid_vlm_package_provider_gate_fixture_v1() -> VlmPackageProviderGateV1:
    return {
        "schema_version": VLM_PACKAGE_PROVIDER_PLAN_CONTRACT_SCHEMA_VERSION,
        "provider_gate_ref": "vlm_package_provider_gate_review_required",
        "decision_kind": "requires_provider_review",
        "provider_adapter_allowed": False,
        "provider_call_allowed": False,
        "local_model_connection_allowed": False,
        "remote_provider_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "dependency_install_allowed": False,
        "runtime_behavior_allowed": False,
        "provider_plan_ref": "vlm_package_provider_deepseek_ocr_2_plan_ref",
        "prerequisite_refs": ["vlm_package_provider_runtime_skeleton_qa_prereq_ref"],
        "metadata": {"fixture": "vlm_package_provider_gate_v1"},
    }


def valid_vlm_package_provider_boundary_set_fixture_v1() -> VlmPackageProviderBoundarySetV1:
    return {
        "schema_version": VLM_PACKAGE_PROVIDER_PLAN_CONTRACT_SCHEMA_VERSION,
        "provider_plans": [valid_vlm_package_provider_plan_ref_fixture_v1()],
        "prerequisites": [valid_vlm_package_provider_prerequisite_ref_fixture_v1()],
        "provider_gates": [valid_vlm_package_provider_gate_fixture_v1()],
        "metadata": {"fixture": "vlm_package_provider_boundary_set_v1"},
    }
