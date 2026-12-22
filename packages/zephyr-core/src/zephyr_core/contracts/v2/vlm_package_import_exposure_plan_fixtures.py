from __future__ import annotations

from zephyr_core.contracts.v2.vlm_package_import_exposure_plan_contracts import (
    VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_CONTRACT_SCHEMA_VERSION,
    VlmPackageImportExposureBoundarySetV1,
    VlmPackageImportExposureGateV1,
    VlmPackageImportExposurePlanRefV1,
    VlmPackageImportExposurePrerequisiteRefV1,
)


def valid_vlm_package_import_exposure_plan_ref_fixture_v1() -> VlmPackageImportExposurePlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_CONTRACT_SCHEMA_VERSION,
        "import_exposure_plan_ref": "vlm_package_import_exposure_plan_metadata_constants",
        "surface_kind": "metadata_constants",
        "caller_kind": "zephyr_core_tests",
        "decision_kind": "requires_import_review",
        "review_status": "planned",
        "import_exposure_approved": False,
        "runtime_import_allowed": False,
        "package_api_exposed": False,
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "registration_ref": "p6k_vlm_package_registration_qa1_ref",
        "skeleton_ref": "zephyr_vlm_inert_skeleton_ref",
        "metadata": {"fixture": "vlm_package_import_exposure_plan_ref_v1"},
    }


def valid_vlm_package_import_exposure_prerequisite_ref_fixture_v1() -> (
    VlmPackageImportExposurePrerequisiteRefV1
):
    return {
        "schema_version": VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_CONTRACT_SCHEMA_VERSION,
        "prerequisite_ref": "vlm_import_exposure_registration_qa_prerequisite_ref",
        "prerequisite_kind": "registration_qa_passed",
        "prerequisite_satisfied": False,
        "import_exposure_plan_ref": "vlm_package_import_exposure_plan_metadata_constants",
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "review_ref": "p6k_vlm_package_registration_qa1_ref",
        "metadata": {"fixture": "vlm_package_import_exposure_prerequisite_ref_v1"},
    }


def valid_vlm_package_import_exposure_gate_fixture_v1() -> VlmPackageImportExposureGateV1:
    return {
        "schema_version": VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_CONTRACT_SCHEMA_VERSION,
        "import_exposure_gate_ref": "vlm_package_import_exposure_gate_review_required",
        "decision_kind": "requires_import_review",
        "import_exposure_allowed": False,
        "runtime_import_allowed": False,
        "package_api_exposed": False,
        "dependency_install_allowed": False,
        "runtime_behavior_allowed": False,
        "provider_call_allowed": False,
        "model_download_allowed": False,
        "gpu_runtime_allowed": False,
        "import_exposure_plan_ref": "vlm_package_import_exposure_plan_metadata_constants",
        "prerequisite_refs": ["vlm_import_exposure_registration_qa_prerequisite_ref"],
        "metadata": {"fixture": "vlm_package_import_exposure_gate_v1"},
    }


def valid_vlm_package_import_exposure_boundary_set_fixture_v1() -> (
    VlmPackageImportExposureBoundarySetV1
):
    return {
        "schema_version": VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_CONTRACT_SCHEMA_VERSION,
        "import_exposure_plans": [valid_vlm_package_import_exposure_plan_ref_fixture_v1()],
        "prerequisites": [valid_vlm_package_import_exposure_prerequisite_ref_fixture_v1()],
        "import_exposure_gates": [valid_vlm_package_import_exposure_gate_fixture_v1()],
        "metadata": {"fixture": "vlm_package_import_exposure_boundary_set_v1"},
    }
