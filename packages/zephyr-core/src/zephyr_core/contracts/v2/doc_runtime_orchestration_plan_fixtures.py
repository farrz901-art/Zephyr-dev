from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.doc_runtime_orchestration_plan_contracts import (
    DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
    DocRuntimeOrchestrationBoundarySetV1,
    DocRuntimeOrchestrationFallbackRefV1,
    DocRuntimeOrchestrationGateV1,
    DocRuntimeOrchestrationPlanRefV1,
    DocRuntimeOrchestrationRecoveryRefV1,
    DocRuntimeOrchestrationWorkerPlanRefV1,
)

_FALSE_GATES = {
    "orchestration_runtime_allowed": False,
    "route_handoff_runtime_allowed": False,
    "strategy_preflight_allowed": False,
    "worker_dispatch_allowed": False,
    "artifact_collection_allowed": False,
    "normalization_handoff_allowed": False,
    "fallback_execution_allowed": False,
    "degradation_execution_allowed": False,
    "recovery_execution_allowed": False,
    "fast_worker_allowed": False,
    "hi_res_worker_allowed": False,
    "ocr_worker_allowed": False,
    "vlm_worker_allowed": False,
    "hybrid_worker_allowed": False,
    "dependency_install_allowed": False,
    "provider_call_allowed": False,
    "model_connection_allowed": False,
    "model_download_allowed": False,
    "gpu_runtime_allowed": False,
    "parsed_output_allowed": False,
    "markdown_output_allowed": False,
}


def valid_doc_runtime_orchestration_plan_ref_fixture_v1() -> DocRuntimeOrchestrationPlanRefV1:
    return cast(
        "DocRuntimeOrchestrationPlanRefV1",
        {
            "schema_version": DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
            "orchestration_plan_ref": "doc_runtime_fast_route_handoff_plan_ref",
            "strategy_kind": "fast",
            "stage_kind": "route_handoff",
            "decision_kind": "requires_route_review",
            "review_status": "planned",
            "route_capability_matrix_ref": "p6k_route_capability1_matrix_ref",
            "route_capability_qa_ref": "p6k_route_capability_qa1_ref",
            **_FALSE_GATES,
            "metadata": {"fixture": "doc_runtime_orchestration_plan_ref_v1"},
        },
    )


def valid_doc_runtime_orchestration_worker_plan_ref_fixture_v1() -> (
    DocRuntimeOrchestrationWorkerPlanRefV1
):
    return cast(
        "DocRuntimeOrchestrationWorkerPlanRefV1",
        {
            "schema_version": DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
            "worker_plan_ref": "doc_runtime_fast_worker_plan_ref",
            "worker_kind": "fast_parser_worker_candidate",
            "strategy_kind": "fast",
            "stage_kind": "worker_dispatch",
            "decision_kind": "requires_worker_review",
            "review_status": "planned",
            "route_capability_matrix_ref": "p6k_route_capability1_matrix_ref",
            **_FALSE_GATES,
            "metadata": {"fixture": "doc_runtime_orchestration_worker_plan_ref_v1"},
        },
    )


def valid_doc_runtime_orchestration_fallback_ref_fixture_v1() -> (
    DocRuntimeOrchestrationFallbackRefV1
):
    return cast(
        "DocRuntimeOrchestrationFallbackRefV1",
        {
            "schema_version": DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
            "fallback_ref": "doc_runtime_fast_to_hi_res_fallback_ref",
            "from_worker_plan_ref": "doc_runtime_fast_worker_plan_ref",
            "to_worker_plan_ref": "doc_runtime_hi_res_worker_plan_ref",
            "failure_kind": "worker_unavailable",
            "decision_kind": "requires_recovery_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "doc_runtime_orchestration_fallback_ref_v1"},
        },
    )


def valid_doc_runtime_orchestration_recovery_ref_fixture_v1() -> (
    DocRuntimeOrchestrationRecoveryRefV1
):
    return cast(
        "DocRuntimeOrchestrationRecoveryRefV1",
        {
            "schema_version": DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
            "recovery_ref": "doc_runtime_partial_recovery_plan_ref",
            "worker_plan_ref": "doc_runtime_fast_worker_plan_ref",
            "failure_kind": "partial_failure_risk",
            "decision_kind": "requires_recovery_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "doc_runtime_orchestration_recovery_ref_v1"},
        },
    )


def valid_doc_runtime_orchestration_gate_fixture_v1() -> DocRuntimeOrchestrationGateV1:
    return cast(
        "DocRuntimeOrchestrationGateV1",
        {
            "schema_version": DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
            "orchestration_gate_ref": "doc_runtime_orchestration_gate_review_required_ref",
            "decision_kind": "review_required",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "orchestration_plan_refs": [
                "doc_runtime_fast_route_handoff_plan_ref",
                "doc_runtime_hi_res_worker_dispatch_plan_ref",
                "doc_runtime_ocr_worker_dispatch_plan_ref",
                "doc_runtime_vlm_worker_dispatch_plan_ref",
                "doc_runtime_hybrid_worker_dispatch_plan_ref",
            ],
            "worker_plan_refs": [
                "doc_runtime_fast_worker_plan_ref",
                "doc_runtime_hi_res_worker_plan_ref",
                "doc_runtime_ocr_worker_plan_ref",
                "doc_runtime_vlm_worker_plan_ref",
                "doc_runtime_hybrid_worker_plan_ref",
                "doc_runtime_fallback_worker_plan_ref",
            ],
            "fallback_refs": ["doc_runtime_fast_to_hi_res_fallback_ref"],
            "recovery_refs": ["doc_runtime_partial_recovery_plan_ref"],
            "metadata": {"fixture": "doc_runtime_orchestration_gate_v1"},
        },
    )


def valid_doc_runtime_orchestration_boundary_set_fixture_v1() -> (
    DocRuntimeOrchestrationBoundarySetV1
):
    base_plan = valid_doc_runtime_orchestration_plan_ref_fixture_v1()
    base_worker = valid_doc_runtime_orchestration_worker_plan_ref_fixture_v1()
    return {
        "schema_version": DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION,
        "orchestration_plans": [
            base_plan,
            {
                **base_plan,
                "orchestration_plan_ref": "doc_runtime_hi_res_worker_dispatch_plan_ref",
                "strategy_kind": "hi_res",
                "stage_kind": "worker_dispatch",
                "decision_kind": "requires_worker_review",
            },
            {
                **base_plan,
                "orchestration_plan_ref": "doc_runtime_ocr_worker_dispatch_plan_ref",
                "strategy_kind": "ocr",
                "stage_kind": "worker_dispatch",
                "decision_kind": "requires_dependency_review",
            },
            {
                **base_plan,
                "orchestration_plan_ref": "doc_runtime_vlm_worker_dispatch_plan_ref",
                "strategy_kind": "vlm",
                "stage_kind": "worker_dispatch",
                "decision_kind": "requires_model_review",
            },
            {
                **base_plan,
                "orchestration_plan_ref": "doc_runtime_hybrid_worker_dispatch_plan_ref",
                "strategy_kind": "hybrid",
                "stage_kind": "worker_dispatch",
                "decision_kind": "requires_recovery_review",
            },
            {
                **base_plan,
                "orchestration_plan_ref": "doc_runtime_fallback_degradation_plan_ref",
                "strategy_kind": "degradation",
                "stage_kind": "fallback_selection",
                "decision_kind": "requires_recovery_review",
            },
        ],
        "worker_plans": [
            base_worker,
            {
                **base_worker,
                "worker_plan_ref": "doc_runtime_hi_res_worker_plan_ref",
                "worker_kind": "hi_res_parser_worker_candidate",
                "strategy_kind": "hi_res",
            },
            {
                **base_worker,
                "worker_plan_ref": "doc_runtime_ocr_worker_plan_ref",
                "worker_kind": "ocr_worker_candidate",
                "strategy_kind": "ocr",
            },
            {
                **base_worker,
                "worker_plan_ref": "doc_runtime_vlm_worker_plan_ref",
                "worker_kind": "vlm_worker_candidate",
                "strategy_kind": "vlm",
            },
            {
                **base_worker,
                "worker_plan_ref": "doc_runtime_hybrid_worker_plan_ref",
                "worker_kind": "hybrid_worker_candidate",
                "strategy_kind": "hybrid",
            },
            {
                **base_worker,
                "worker_plan_ref": "doc_runtime_fallback_worker_plan_ref",
                "worker_kind": "fallback_worker_candidate",
                "strategy_kind": "fallback",
            },
        ],
        "fallback_refs": [valid_doc_runtime_orchestration_fallback_ref_fixture_v1()],
        "recovery_refs": [valid_doc_runtime_orchestration_recovery_ref_fixture_v1()],
        "gates": [valid_doc_runtime_orchestration_gate_fixture_v1()],
        "metadata": {"fixture": "doc_runtime_orchestration_boundary_set_v1"},
    }
