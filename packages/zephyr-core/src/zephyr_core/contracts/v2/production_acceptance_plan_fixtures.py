from __future__ import annotations

from typing import cast

from zephyr_core.contracts.v2.production_acceptance_plan_contracts import (
    PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
    ProductionAcceptanceBenchmarkPlanRefV1,
    ProductionAcceptanceBoundarySetV1,
    ProductionAcceptanceBudgetGateRefV1,
    ProductionAcceptanceGateV1,
    ProductionAcceptanceMatrixRefV1,
    ProductionAcceptanceOutputGateRefV1,
    ProductionAcceptanceQualityGateRefV1,
    ProductionAcceptanceRecoveryGateRefV1,
    ProductionAcceptanceStressGateRefV1,
)

_FALSE_GATES = {
    "production_acceptance_runtime_allowed": False,
    "benchmark_runner_allowed": False,
    "benchmark_dataset_allowed": False,
    "benchmark_scoring_allowed": False,
    "quality_scoring_allowed": False,
    "budget_measurement_allowed": False,
    "stress_test_execution_allowed": False,
    "recovery_test_execution_allowed": False,
    "route_handoff_runtime_allowed": False,
    "orchestration_runtime_allowed": False,
    "strategy_selection_allowed": False,
    "worker_dispatch_allowed": False,
    "artifact_collection_allowed": False,
    "fallback_execution_allowed": False,
    "degradation_execution_allowed": False,
    "recovery_execution_allowed": False,
    "dependency_install_allowed": False,
    "provider_call_allowed": False,
    "model_connection_allowed": False,
    "model_download_allowed": False,
    "gpu_runtime_allowed": False,
    "parsed_output_allowed": False,
    "markdown_output_allowed": False,
}
_ROUTE_MATRIX_REF = "p6k_route_capability1_matrix_ref"
_ORCHESTRATION_MATRIX_REF = "p6k_doc_runtime_orchestration1_matrix_ref"
_BENCHMARK_PLAN_REF = "production_acceptance_quality_benchmark_plan_ref"


def valid_production_acceptance_matrix_ref_fixture_v1() -> ProductionAcceptanceMatrixRefV1:
    return cast(
        "ProductionAcceptanceMatrixRefV1",
        {
            "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
            "matrix_ref": "production_acceptance_pdf_fast_local_matrix_ref",
            "domain_kind": "file_type_strategy_provider_matrix",
            "file_type_kind": "pdf_text",
            "strategy_kind": "fast",
            "provider_kind": "local_candidate",
            "metric_kind": "text_extraction_quality",
            "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
            "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
            "decision_kind": "requires_acceptance_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "production_acceptance_matrix_ref_v1"},
        },
    )


def valid_production_acceptance_benchmark_plan_ref_fixture_v1() -> (
    ProductionAcceptanceBenchmarkPlanRefV1
):
    return cast(
        "ProductionAcceptanceBenchmarkPlanRefV1",
        {
            "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
            "benchmark_plan_ref": _BENCHMARK_PLAN_REF,
            "domain_kind": "quality_benchmark",
            "file_type_kind": "pdf_text",
            "strategy_kind": "fast",
            "provider_kind": "local_candidate",
            "metric_kind": "text_extraction_quality",
            "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
            "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
            "decision_kind": "requires_quality_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "production_acceptance_benchmark_plan_ref_v1"},
        },
    )


def valid_production_acceptance_quality_gate_ref_fixture_v1() -> (
    ProductionAcceptanceQualityGateRefV1
):
    return cast(
        "ProductionAcceptanceQualityGateRefV1",
        {
            "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
            "quality_gate_ref": "production_acceptance_quality_gate_ref",
            "benchmark_plan_ref": _BENCHMARK_PLAN_REF,
            "metric_kind": "text_extraction_quality",
            "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
            "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
            "decision_kind": "requires_quality_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "production_acceptance_quality_gate_ref_v1"},
        },
    )


def valid_production_acceptance_budget_gate_ref_fixture_v1() -> ProductionAcceptanceBudgetGateRefV1:
    return cast(
        "ProductionAcceptanceBudgetGateRefV1",
        {
            "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
            "budget_gate_ref": "production_acceptance_latency_budget_gate_ref",
            "benchmark_plan_ref": _BENCHMARK_PLAN_REF,
            "metric_kind": "latency_budget",
            "budget_kind": "latency_ms_budget",
            "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
            "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
            "decision_kind": "requires_budget_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "production_acceptance_budget_gate_ref_v1"},
        },
    )


def valid_production_acceptance_stress_gate_ref_fixture_v1() -> ProductionAcceptanceStressGateRefV1:
    return cast(
        "ProductionAcceptanceStressGateRefV1",
        {
            "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
            "stress_gate_ref": "production_acceptance_long_document_stress_gate_ref",
            "benchmark_plan_ref": _BENCHMARK_PLAN_REF,
            "metric_kind": "long_document_stress",
            "stress_kind": "long_document",
            "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
            "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
            "decision_kind": "requires_stress_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "production_acceptance_stress_gate_ref_v1"},
        },
    )


def valid_production_acceptance_recovery_gate_ref_fixture_v1() -> (
    ProductionAcceptanceRecoveryGateRefV1
):
    return cast(
        "ProductionAcceptanceRecoveryGateRefV1",
        {
            "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
            "recovery_gate_ref": "production_acceptance_timeout_recovery_gate_ref",
            "benchmark_plan_ref": _BENCHMARK_PLAN_REF,
            "metric_kind": "timeout_recovery",
            "failure_recovery_kind": "timeout_recovery",
            "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
            "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
            "decision_kind": "requires_recovery_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "production_acceptance_recovery_gate_ref_v1"},
        },
    )


def valid_production_acceptance_output_gate_ref_fixture_v1() -> ProductionAcceptanceOutputGateRefV1:
    return cast(
        "ProductionAcceptanceOutputGateRefV1",
        {
            "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
            "output_gate_ref": "production_acceptance_canonical_output_gate_ref",
            "benchmark_plan_ref": _BENCHMARK_PLAN_REF,
            "metric_kind": "canonical_output_validity",
            "route_capability_matrix_ref": _ROUTE_MATRIX_REF,
            "doc_runtime_orchestration_matrix_ref": _ORCHESTRATION_MATRIX_REF,
            "decision_kind": "requires_output_review",
            "review_status": "planned",
            **_FALSE_GATES,
            "metadata": {"fixture": "production_acceptance_output_gate_ref_v1"},
        },
    )


def valid_production_acceptance_gate_fixture_v1() -> ProductionAcceptanceGateV1:
    return cast(
        "ProductionAcceptanceGateV1",
        {
            "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
            "production_acceptance_gate_ref": "production_acceptance_review_gate_ref",
            "decision_kind": "review_required",
            **_FALSE_GATES,
            "prerequisite_satisfied": False,
            "matrix_refs": ["production_acceptance_pdf_fast_local_matrix_ref"],
            "benchmark_plan_refs": [_BENCHMARK_PLAN_REF],
            "quality_gate_refs": ["production_acceptance_quality_gate_ref"],
            "budget_gate_refs": ["production_acceptance_latency_budget_gate_ref"],
            "stress_gate_refs": ["production_acceptance_long_document_stress_gate_ref"],
            "recovery_gate_refs": ["production_acceptance_timeout_recovery_gate_ref"],
            "output_gate_refs": ["production_acceptance_canonical_output_gate_ref"],
            "metadata": {"fixture": "production_acceptance_gate_v1"},
        },
    )


def valid_production_acceptance_boundary_set_fixture_v1() -> ProductionAcceptanceBoundarySetV1:
    matrix = valid_production_acceptance_matrix_ref_fixture_v1()
    benchmark = valid_production_acceptance_benchmark_plan_ref_fixture_v1()
    return {
        "schema_version": PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION,
        "matrix_refs": [
            matrix,
            {
                **matrix,
                "matrix_ref": "production_acceptance_scanned_pdf_ocr_matrix_ref",
                "file_type_kind": "pdf_scanned",
                "strategy_kind": "ocr",
                "provider_kind": "ocr_layout_candidate",
                "metric_kind": "ocr_quality",
                "decision_kind": "requires_dependency_review",
            },
            {
                **matrix,
                "matrix_ref": "production_acceptance_image_vlm_matrix_ref",
                "file_type_kind": "image_document",
                "strategy_kind": "vlm",
                "provider_kind": "local_document_vlm_candidate",
                "metric_kind": "vlm_quality",
                "decision_kind": "requires_model_review",
            },
            {
                **matrix,
                "matrix_ref": "production_acceptance_hybrid_long_doc_matrix_ref",
                "domain_kind": "long_document_stress",
                "file_type_kind": "long_document",
                "strategy_kind": "hybrid",
                "provider_kind": "local_candidate",
                "metric_kind": "long_document_stress",
                "decision_kind": "requires_stress_review",
            },
        ],
        "benchmark_plans": [
            benchmark,
            {
                **benchmark,
                "benchmark_plan_ref": "production_acceptance_budget_benchmark_plan_ref",
                "domain_kind": "latency_budget",
                "metric_kind": "latency_budget",
                "decision_kind": "requires_budget_review",
            },
        ],
        "quality_gates": [valid_production_acceptance_quality_gate_ref_fixture_v1()],
        "budget_gates": [valid_production_acceptance_budget_gate_ref_fixture_v1()],
        "stress_gates": [valid_production_acceptance_stress_gate_ref_fixture_v1()],
        "recovery_gates": [valid_production_acceptance_recovery_gate_ref_fixture_v1()],
        "output_gates": [valid_production_acceptance_output_gate_ref_fixture_v1()],
        "gates": [valid_production_acceptance_gate_fixture_v1()],
        "metadata": {"fixture": "production_acceptance_boundary_set_v1"},
    }
