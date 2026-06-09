from __future__ import annotations

from zephyr_core.contracts.v2.vlm_package_api_surface_plan_contracts import (
    VLM_PACKAGE_API_SURFACE_PLAN_CONTRACT_SCHEMA_VERSION,
    VlmPackageApiPrerequisiteRefV1,
    VlmPackageApiSurfaceBoundarySetV1,
    VlmPackageApiSurfaceGateV1,
    VlmPackageApiSurfacePlanRefV1,
)


def valid_vlm_package_api_surface_plan_ref_fixture_v1() -> VlmPackageApiSurfacePlanRefV1:
    return {
        "schema_version": VLM_PACKAGE_API_SURFACE_PLAN_CONTRACT_SCHEMA_VERSION,
        "api_surface_plan_ref": "vlm_package_api_surface_metadata_constants_plan_ref",
        "surface_kind": "metadata_constants_current",
        "consumer_kind": "zephyr_core_tests",
        "decision_kind": "requires_api_review",
        "review_status": "planned",
        "package_api_exposed": False,
        "public_api_allowed": False,
        "runtime_api_allowed": False,
        "worker_api_allowed": False,
        "provider_api_allowed": False,
        "model_api_allowed": False,
        "gpu_api_allowed": False,
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "import_exposure_ref": "p6k_vlm_package_import_exposure_qa1_ref",
        "registration_ref": "p6k_vlm_package_registration_qa1_ref",
        "metadata": {"fixture": "vlm_package_api_surface_plan_ref_v1"},
    }


def valid_vlm_package_api_prerequisite_ref_fixture_v1() -> VlmPackageApiPrerequisiteRefV1:
    return {
        "schema_version": VLM_PACKAGE_API_SURFACE_PLAN_CONTRACT_SCHEMA_VERSION,
        "api_prerequisite_ref": "vlm_package_api_surface_import_exposure_qa_prerequisite_ref",
        "prerequisite_kind": "import_exposure_qa_passed",
        "prerequisite_satisfied": False,
        "api_surface_plan_ref": "vlm_package_api_surface_metadata_constants_plan_ref",
        "review_ref": "p6k_vlm_package_import_exposure_qa1_ref",
        "package_ref": "zephyr_vlm_registered_inert_workspace_package_ref",
        "metadata": {"fixture": "vlm_package_api_prerequisite_ref_v1"},
    }


def valid_vlm_package_api_surface_gate_fixture_v1() -> VlmPackageApiSurfaceGateV1:
    return {
        "schema_version": VLM_PACKAGE_API_SURFACE_PLAN_CONTRACT_SCHEMA_VERSION,
        "api_surface_gate_ref": "vlm_package_api_surface_gate_review_required",
        "decision_kind": "requires_api_review",
        "package_api_allowed": False,
        "public_api_allowed": False,
        "runtime_api_allowed": False,
        "worker_api_allowed": False,
        "provider_api_allowed": False,
        "model_api_allowed": False,
        "gpu_api_allowed": False,
        "dependency_install_allowed": False,
        "runtime_behavior_allowed": False,
        "provider_call_allowed": False,
        "model_download_allowed": False,
        "api_surface_plan_ref": "vlm_package_api_surface_metadata_constants_plan_ref",
        "prerequisite_refs": ["vlm_package_api_surface_import_exposure_qa_prerequisite_ref"],
        "metadata": {"fixture": "vlm_package_api_surface_gate_v1"},
    }


def valid_vlm_package_api_surface_boundary_set_fixture_v1() -> VlmPackageApiSurfaceBoundarySetV1:
    return {
        "schema_version": VLM_PACKAGE_API_SURFACE_PLAN_CONTRACT_SCHEMA_VERSION,
        "api_surface_plans": [valid_vlm_package_api_surface_plan_ref_fixture_v1()],
        "prerequisites": [valid_vlm_package_api_prerequisite_ref_fixture_v1()],
        "api_surface_gates": [valid_vlm_package_api_surface_gate_fixture_v1()],
        "metadata": {"fixture": "vlm_package_api_surface_boundary_set_v1"},
    }
