from __future__ import annotations

import importlib
import sys

from it_stream.structured_flow_boundary import (
    get_structured_flow_boundary_surface,
    list_structured_flow_boundary_surfaces,
    require_structured_flow_boundary_surface,
    surfaces_diagnostics_or_staging_only,
    surfaces_local_operator_supported,
    surfaces_not_supported_without_phase,
    surfaces_requiring_structured_flow_phase,
)

_REQUIRED_SURFACE_IDS = {
    "source_readers",
    "source_specific_inputs",
    "discover_catalog",
    "catalog_selection",
    "cursor_checkpoint",
    "incremental_read",
    "resume_state",
    "sync_runtime",
    "service_runtime",
    "batch_projection",
    "vector_handoff",
    "staging_artifacts",
    "error_recovery",
    "ordering_idempotency",
    "public_sync_view",
}

_SUPPORT_LEVELS = {
    "local_operator_supported",
    "internal_support",
    "diagnostics_or_staging_only",
    "public_contract_candidate",
    "production_candidate_requires_phase",
    "not_supported_without_phase",
    "unknown_needs_review",
}

_RISKS = {"low", "medium", "high"}


def test_structured_flow_boundary_imports_without_runtime_modules() -> None:
    for name in list(sys.modules):
        if name == "it_stream.structured_flow_boundary" or name.startswith(
            "it_stream.structured_flow_boundary."
        ):
            del sys.modules[name]

    before = set(sys.modules)
    importlib.import_module("it_stream.structured_flow_boundary")
    imported = set(sys.modules) - before

    forbidden_imports = (
        "it_stream.service",
        "it_stream.sync_runtime",
        "it_stream.staging",
        "it_stream.projection",
        "it_stream.vector_handoff",
        "it_stream.sources",
        "zephyr_core",
        "zephyr_ingest",
        "uns_stream",
        "zephyr_vlm",
    )

    assert not any(
        name == forbidden or name.startswith(f"{forbidden}.")
        for name in imported
        for forbidden in forbidden_imports
    )


def test_all_required_structured_flow_surfaces_are_classified() -> None:
    surfaces = list_structured_flow_boundary_surfaces()
    surface_ids = {surface.surface_id for surface in surfaces}

    assert surface_ids == _REQUIRED_SURFACE_IDS
    assert len(surfaces) == 15
    assert len(surface_ids) == len(surfaces)
    assert all(surface.support_level in _SUPPORT_LEVELS for surface in surfaces)
    assert all(surface.risk in _RISKS for surface in surfaces)
    assert all(surface.current_scope for surface in surfaces)
    assert all(surface.not_supported_claims for surface in surfaces)
    assert all(surface.evidence_paths for surface in surfaces)
    assert all(surface.future_repair_batch == "DEBT-CUT-BATCH-005" for surface in surfaces)


def test_source_reader_and_input_boundaries_do_not_claim_hosted_connector_platform() -> None:
    readers = require_structured_flow_boundary_surface("source_readers")
    inputs = require_structured_flow_boundary_surface("source_specific_inputs")

    assert readers.support_level == "local_operator_supported"
    assert "hosted_connector_marketplace" in readers.not_supported_claims
    assert "hosted_connector_platform" in readers.not_supported_claims
    assert "source_connector_runtime" in readers.requires_separate_phase_for
    assert inputs.support_level == "internal_support"
    assert "generalized_connector_framework" in inputs.not_supported_claims
    assert "hosted_connector_platform" in inputs.not_supported_claims
    assert "source_connector_runtime" in inputs.requires_separate_phase_for


def test_discover_catalog_and_selection_do_not_claim_public_catalog_platform() -> None:
    discover = require_structured_flow_boundary_surface("discover_catalog")
    selection = require_structured_flow_boundary_surface("catalog_selection")

    assert discover.support_level == "public_contract_candidate"
    assert "hosted_catalog_platform" in discover.not_supported_claims
    assert "connector_catalog_platform" in discover.requires_separate_phase_for
    assert selection.support_level == "internal_support"
    assert "public_catalog_selection_api" in selection.not_supported_claims
    assert "connector_catalog_platform" in selection.requires_separate_phase_for


def test_cursor_checkpoint_resume_and_incremental_do_not_claim_distributed_exactly_once() -> None:
    checkpoint = require_structured_flow_boundary_surface("cursor_checkpoint")
    incremental = require_structured_flow_boundary_surface("incremental_read")
    resume = require_structured_flow_boundary_surface("resume_state")

    assert checkpoint.support_level == "local_operator_supported"
    assert "distributed_exactly_once_sync" in checkpoint.not_supported_claims
    assert "exactly_once_or_global_idempotency" in checkpoint.requires_separate_phase_for
    assert incremental.support_level == "local_operator_supported"
    assert "global_incremental_sync_guarantee" in incremental.not_supported_claims
    assert "distributed_sync_runtime" in incremental.requires_separate_phase_for
    assert resume.support_level == "local_operator_supported"
    assert "distributed_recovery_platform" in resume.not_supported_claims
    assert "retry_recovery_runtime_policy" in resume.requires_separate_phase_for


def test_sync_and_service_runtime_do_not_claim_production_distributed_scheduler() -> None:
    sync_runtime = require_structured_flow_boundary_surface("sync_runtime")
    service_runtime = require_structured_flow_boundary_surface("service_runtime")

    assert sync_runtime.support_level == "local_operator_supported"
    assert "production_distributed_scheduler" in sync_runtime.not_supported_claims
    assert "distributed_sync_runtime" in sync_runtime.requires_separate_phase_for
    assert service_runtime.support_level == "local_operator_supported"
    assert "hosted_platform_service" in service_runtime.not_supported_claims
    assert "public_service_api" in service_runtime.not_supported_claims
    assert "distributed_sync_runtime" in service_runtime.requires_separate_phase_for


def test_vector_handoff_projection_and_staging_are_not_vector_runtime_or_public_output() -> None:
    projection = require_structured_flow_boundary_surface("batch_projection")
    handoff = require_structured_flow_boundary_surface("vector_handoff")
    staging = require_structured_flow_boundary_surface("staging_artifacts")

    assert projection.support_level == "diagnostics_or_staging_only"
    assert "public_output_authority" in projection.not_supported_claims
    assert "vector_runtime_platform" in projection.requires_separate_phase_for
    assert handoff.support_level == "diagnostics_or_staging_only"
    assert "vector_runtime_platform" in handoff.not_supported_claims
    assert "vector_runtime_platform" in handoff.requires_separate_phase_for
    assert staging.support_level == "diagnostics_or_staging_only"
    assert "public_output_api" in staging.not_supported_claims
    assert "public_output_behavior" in staging.requires_separate_phase_for
    assert [surface.surface_id for surface in surfaces_diagnostics_or_staging_only()] == [
        "batch_projection",
        "vector_handoff",
        "staging_artifacts",
    ]


def test_ordering_idempotency_and_public_sync_view_remain_phase_gated() -> None:
    ordering = require_structured_flow_boundary_surface("ordering_idempotency")
    public_view = require_structured_flow_boundary_surface("public_sync_view")

    assert ordering.support_level == "production_candidate_requires_phase"
    assert "global_ordering_guarantee" in ordering.not_supported_claims
    assert "global_exactly_once_runtime" in ordering.not_supported_claims
    assert "ordering_guarantee_semantics" in ordering.requires_separate_phase_for
    assert "exactly_once_or_global_idempotency" in ordering.requires_separate_phase_for
    assert public_view.support_level == "not_supported_without_phase"
    assert "public_sync_api" in public_view.not_supported_claims
    assert "public_api_or_product_surface" in public_view.requires_separate_phase_for
    assert [surface.surface_id for surface in surfaces_not_supported_without_phase()] == [
        "public_sync_view"
    ]


def test_no_surface_claims_dependency_provider_public_output_or_benchmark_authority() -> None:
    surfaces = list_structured_flow_boundary_surfaces()

    assert all(surface.support_level != "production_supported" for surface in surfaces)
    assert all(
        "dependency_or_manifest" in surface.requires_separate_phase_for
        or "dependency_manifest_authority" in surface.not_supported_claims
        or surface.surface_id
        in {
            "discover_catalog",
            "catalog_selection",
            "cursor_checkpoint",
            "incremental_read",
            "resume_state",
            "sync_runtime",
            "service_runtime",
            "batch_projection",
            "staging_artifacts",
            "error_recovery",
            "ordering_idempotency",
            "public_sync_view",
        }
        for surface in surfaces
    )
    assert all(
        "provider_model_gpu" not in claim
        and "provider_model_gpu" not in surface.requires_separate_phase_for
        for surface in surfaces
        for claim in surface.not_supported_claims
    )
    assert all(
        "public_api_or_product_surface" in surface.requires_separate_phase_for
        or "public_output_behavior" in surface.requires_separate_phase_for
        or "public_service_api" in surface.not_supported_claims
        or "public_catalog_api" in surface.not_supported_claims
        or surface.surface_id
        in {
            "source_readers",
            "source_specific_inputs",
            "cursor_checkpoint",
            "incremental_read",
            "resume_state",
            "ordering_idempotency",
        }
        for surface in surfaces
    )
    assert all(
        "benchmark_scoring_authority" in surface.requires_separate_phase_for
        or "benchmark_scoring_output" in surface.not_supported_claims
        or surface.surface_id
        not in {
            "discover_catalog",
            "batch_projection",
            "public_sync_view",
        }
        for surface in surfaces
    )


def test_helper_functions_are_deterministic() -> None:
    first = list_structured_flow_boundary_surfaces()
    second = list_structured_flow_boundary_surfaces()

    assert first == second
    assert get_structured_flow_boundary_surface(
        "cursor_checkpoint"
    ) == require_structured_flow_boundary_surface("cursor_checkpoint")
    assert get_structured_flow_boundary_surface("missing") is None
    assert [surface.surface_id for surface in surfaces_requiring_structured_flow_phase()] == [
        surface.surface_id for surface in first
    ]
    assert [surface.surface_id for surface in surfaces_local_operator_supported()] == [
        "source_readers",
        "cursor_checkpoint",
        "incremental_read",
        "resume_state",
        "sync_runtime",
        "service_runtime",
    ]
