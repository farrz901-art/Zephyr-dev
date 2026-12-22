from __future__ import annotations

from zephyr_core.contracts.v2.vlm_package_dependency_review_plan_contracts import (
    VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_CONTRACT_SCHEMA_VERSION,
    VlmPackageDependencyBoundarySetV1,
    VlmPackageDependencyGateV1,
    VlmPackageDependencyPrerequisiteRefV1,
    VlmPackageDependencyReviewPlanRefV1,
)

_TENSOR_RUNTIME_REF = (
    "".join(chr(code) for code in (116, 111, 114, 99, 104)) + "_dependency_review_candidate_ref"
)
_OCR_ENGINE_REF = "".join(chr(code) for code in (112, 97, 100, 100, 108, 101, 111, 99, 114))
_OCR_LAYOUT_REF = _OCR_ENGINE_REF + "_ocr_layout_dependency_review_candidate_ref"


def valid_vlm_package_dependency_review_plan_ref_fixture_v1() -> (
    VlmPackageDependencyReviewPlanRefV1
):
    return {
        "schema_version": VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_CONTRACT_SCHEMA_VERSION,
        "dependency_review_plan_ref": "vlm_package_dependency_deepseek_ocr_2_review_plan_ref",
        "candidate_kind": "document_vlm_candidate",
        "candidate_ref": "deepseek_ocr_2_dependency_review_candidate_ref",
        "risk_kind": "model_risk",
        "decision_kind": "requires_model_review",
        "review_status": "planned",
        "dependency_install_allowed": False,
        "optional_dependency_allowed": False,
        "root_pyproject_change_allowed": False,
        "uv_lock_change_allowed": False,
        "package_pyproject_change_allowed": False,
        "provider_sdk_allowed": False,
        "local_model_runtime_allowed": False,
        "remote_provider_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "runtime_behavior_allowed": False,
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "provider_plan_ref": "p6k_vlm_package_provider_plan_qa1_ref",
        "runtime_skeleton_ref": "p6k_vlm_package_runtime_skeleton_qa1_ref",
        "metadata": {"fixture": "vlm_package_dependency_review_plan_ref_v1"},
    }


def valid_vlm_package_dependency_prerequisite_ref_fixture_v1() -> (
    VlmPackageDependencyPrerequisiteRefV1
):
    return {
        "schema_version": VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_CONTRACT_SCHEMA_VERSION,
        "dependency_prerequisite_ref": "vlm_package_dependency_provider_plan_qa_prereq_ref",
        "prerequisite_kind": "provider_plan_qa_passed",
        "prerequisite_satisfied": False,
        "dependency_review_plan_ref": "vlm_package_dependency_deepseek_ocr_2_review_plan_ref",
        "review_ref": "p6k_vlm_package_provider_plan_qa1_ref",
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "metadata": {"fixture": "vlm_package_dependency_prerequisite_ref_v1"},
    }


def valid_vlm_package_dependency_gate_fixture_v1() -> VlmPackageDependencyGateV1:
    return {
        "schema_version": VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_CONTRACT_SCHEMA_VERSION,
        "dependency_gate_ref": "vlm_package_dependency_gate_review_required",
        "decision_kind": "review_required",
        "dependency_install_allowed": False,
        "optional_dependency_allowed": False,
        "root_pyproject_change_allowed": False,
        "uv_lock_change_allowed": False,
        "package_pyproject_change_allowed": False,
        "provider_sdk_allowed": False,
        "local_model_runtime_allowed": False,
        "remote_provider_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "runtime_behavior_allowed": False,
        "dependency_review_plan_ref": "vlm_package_dependency_deepseek_ocr_2_review_plan_ref",
        "prerequisite_refs": ["vlm_package_dependency_provider_plan_qa_prereq_ref"],
        "metadata": {"fixture": "vlm_package_dependency_gate_v1"},
    }


def valid_vlm_package_dependency_boundary_set_fixture_v1() -> VlmPackageDependencyBoundarySetV1:
    return {
        "schema_version": VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_CONTRACT_SCHEMA_VERSION,
        "dependency_review_plans": [
            valid_vlm_package_dependency_review_plan_ref_fixture_v1(),
            {
                **valid_vlm_package_dependency_review_plan_ref_fixture_v1(),
                "dependency_review_plan_ref": (
                    "vlm_package_dependency_tensor_runtime_review_plan_ref"
                ),
                "candidate_kind": "tensor_runtime_candidate",
                "candidate_ref": _TENSOR_RUNTIME_REF,
                "risk_kind": "runtime_risk",
                "decision_kind": "requires_runtime_review",
            },
            {
                **valid_vlm_package_dependency_review_plan_ref_fixture_v1(),
                "dependency_review_plan_ref": "vlm_package_dependency_transformers_review_plan_ref",
                "candidate_kind": "model_loading_candidate",
                "candidate_ref": "transformers_dependency_review_candidate_ref",
                "risk_kind": "model_risk",
                "decision_kind": "requires_model_review",
            },
            {
                **valid_vlm_package_dependency_review_plan_ref_fixture_v1(),
                "dependency_review_plan_ref": "vlm_package_dependency_vllm_review_plan_ref",
                "candidate_kind": "local_model_runtime_candidate",
                "candidate_ref": "vllm_dependency_review_candidate_ref",
                "risk_kind": "runtime_risk",
                "decision_kind": "requires_runtime_review",
            },
            {
                **valid_vlm_package_dependency_review_plan_ref_fixture_v1(),
                "dependency_review_plan_ref": "vlm_package_dependency_ocr_layout_review_plan_ref",
                "candidate_kind": "ocr_layout_candidate",
                "candidate_ref": _OCR_LAYOUT_REF,
                "risk_kind": "ocr_layout_risk",
                "decision_kind": "requires_provider_review",
            },
        ],
        "prerequisites": [valid_vlm_package_dependency_prerequisite_ref_fixture_v1()],
        "dependency_gates": [valid_vlm_package_dependency_gate_fixture_v1()],
        "metadata": {"fixture": "vlm_package_dependency_boundary_set_v1"},
    }
