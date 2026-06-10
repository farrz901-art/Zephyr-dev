from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.route_capability_plan_contracts import (
    ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION,
    RouteCapabilityBoundarySetV1,
    RouteCapabilityEligibilityRefV1,
    RouteCapabilityFallbackPolicyRefV1,
    RouteCapabilityGateV1,
    RouteCapabilityRefV1,
    RouteCapabilityStrategyPlanRefV1,
)

_FALSE_GATES = {
    "routing_runtime_allowed": False,
    "file_level_routing_allowed": False,
    "page_level_routing_allowed": False,
    "strategy_selection_allowed": False,
    "capability_evaluation_allowed": False,
    "fallback_execution_allowed": False,
    "degradation_execution_allowed": False,
    "fast_runtime_allowed": False,
    "hi_res_runtime_allowed": False,
    "ocr_runtime_allowed": False,
    "vlm_runtime_allowed": False,
    "hybrid_runtime_allowed": False,
    "dependency_install_allowed": False,
    "provider_call_allowed": False,
    "model_connection_allowed": False,
    "model_download_allowed": False,
    "gpu_runtime_allowed": False,
}


def valid_route_capability_strategy_plan_ref_fixture_v1() -> RouteCapabilityStrategyPlanRefV1:
    return cast(
        "RouteCapabilityStrategyPlanRefV1",
        {
            "schema_version": ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION,
            "strategy_plan_ref": "route_strategy_fast_file_level_plan_ref",
            "strategy_kind": "fast",
            "granularity_kind": "file_level",
            "decision_kind": "requires_strategy_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "dependency_review_ref": "p6k_vlm_package_dependency_review_qa1_ref",
            "metadata": {"fixture": "route_capability_strategy_plan_ref_v1"},
        },
    )


def valid_route_capability_ref_fixture_v1() -> RouteCapabilityRefV1:
    return cast(
        "RouteCapabilityRefV1",
        {
            "schema_version": ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION,
            "capability_ref": "route_capability_text_extraction_ref",
            "capability_kind": "text_extraction",
            "strategy_plan_ref": "route_strategy_fast_file_level_plan_ref",
            "decision_kind": "requires_capability_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "route_capability_ref_v1"},
        },
    )


def valid_route_capability_eligibility_ref_fixture_v1() -> RouteCapabilityEligibilityRefV1:
    return cast(
        "RouteCapabilityEligibilityRefV1",
        {
            "schema_version": ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION,
            "eligibility_ref": "route_capability_fast_text_file_eligibility_ref",
            "strategy_plan_ref": "route_strategy_fast_file_level_plan_ref",
            "capability_ref": "route_capability_text_extraction_ref",
            "granularity_kind": "file_level",
            "prerequisite_kind": "dependency_review_qa_passed",
            "prerequisite_satisfied": False,
            "decision_kind": "requires_capability_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "route_capability_eligibility_ref_v1"},
        },
    )


def valid_route_capability_fallback_policy_ref_fixture_v1() -> RouteCapabilityFallbackPolicyRefV1:
    return cast(
        "RouteCapabilityFallbackPolicyRefV1",
        {
            "schema_version": ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION,
            "fallback_policy_ref": "route_capability_fast_to_hi_res_fallback_policy_ref",
            "from_strategy_plan_ref": "route_strategy_fast_file_level_plan_ref",
            "to_strategy_plan_ref": "route_strategy_hi_res_file_level_plan_ref",
            "decision_kind": "requires_fallback_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "route_capability_fallback_policy_ref_v1"},
        },
    )


def valid_route_capability_gate_fixture_v1() -> RouteCapabilityGateV1:
    return cast(
        "RouteCapabilityGateV1",
        {
            "schema_version": ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION,
            "route_capability_gate_ref": "route_capability_plan_gate_review_required_ref",
            "decision_kind": "review_required",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "strategy_plan_refs": [
                "route_strategy_fast_file_level_plan_ref",
                "route_strategy_hi_res_file_level_plan_ref",
                "route_strategy_ocr_file_level_plan_ref",
                "route_strategy_vlm_file_level_plan_ref",
                "route_strategy_hybrid_file_level_plan_ref",
            ],
            "capability_refs": [
                "route_capability_text_extraction_ref",
                "route_capability_layout_detection_ref",
                "route_capability_ocr_text_extraction_ref",
                "route_capability_vlm_image_understanding_ref",
                "route_capability_hybrid_reconciliation_ref",
                "route_capability_fallback_policy_ref",
            ],
            "eligibility_refs": ["route_capability_fast_text_file_eligibility_ref"],
            "fallback_policy_refs": ["route_capability_fast_to_hi_res_fallback_policy_ref"],
            "metadata": {"fixture": "route_capability_gate_v1"},
        },
    )


def valid_route_capability_boundary_set_fixture_v1() -> RouteCapabilityBoundarySetV1:
    base_strategy = valid_route_capability_strategy_plan_ref_fixture_v1()
    base_capability = valid_route_capability_ref_fixture_v1()
    return {
        "schema_version": ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION,
        "strategy_plans": [
            base_strategy,
            {
                **base_strategy,
                "strategy_plan_ref": "route_strategy_hi_res_file_level_plan_ref",
                "strategy_kind": "hi_res",
                "decision_kind": "requires_strategy_review",
            },
            {
                **base_strategy,
                "strategy_plan_ref": "route_strategy_ocr_file_level_plan_ref",
                "strategy_kind": "ocr",
                "decision_kind": "requires_runtime_review",
            },
            {
                **base_strategy,
                "strategy_plan_ref": "route_strategy_vlm_file_level_plan_ref",
                "strategy_kind": "vlm",
                "decision_kind": "requires_model_review",
            },
            {
                **base_strategy,
                "strategy_plan_ref": "route_strategy_hybrid_file_level_plan_ref",
                "strategy_kind": "hybrid",
                "decision_kind": "requires_fallback_review",
            },
            {
                **base_strategy,
                "strategy_plan_ref": "route_strategy_page_level_future_plan_ref",
                "strategy_kind": "deferred",
                "granularity_kind": "page_level_future",
                "decision_kind": "deferred",
            },
        ],
        "capabilities": [
            base_capability,
            {
                **base_capability,
                "capability_ref": "route_capability_layout_detection_ref",
                "capability_kind": "layout_detection",
                "strategy_plan_ref": "route_strategy_hi_res_file_level_plan_ref",
            },
            {
                **base_capability,
                "capability_ref": "route_capability_ocr_text_extraction_ref",
                "capability_kind": "ocr_text_extraction",
                "strategy_plan_ref": "route_strategy_ocr_file_level_plan_ref",
            },
            {
                **base_capability,
                "capability_ref": "route_capability_vlm_image_understanding_ref",
                "capability_kind": "vlm_image_understanding",
                "strategy_plan_ref": "route_strategy_vlm_file_level_plan_ref",
            },
            {
                **base_capability,
                "capability_ref": "route_capability_hybrid_reconciliation_ref",
                "capability_kind": "hybrid_reconciliation",
                "strategy_plan_ref": "route_strategy_hybrid_file_level_plan_ref",
            },
            {
                **base_capability,
                "capability_ref": "route_capability_fallback_policy_ref",
                "capability_kind": "fallback_policy",
                "strategy_plan_ref": "route_strategy_hybrid_file_level_plan_ref",
            },
        ],
        "eligibility_refs": [valid_route_capability_eligibility_ref_fixture_v1()],
        "fallback_policies": [valid_route_capability_fallback_policy_ref_fixture_v1()],
        "gates": [valid_route_capability_gate_fixture_v1()],
        "metadata": {"fixture": "route_capability_boundary_set_v1"},
    }
