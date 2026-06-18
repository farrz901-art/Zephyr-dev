from __future__ import annotations

import importlib
import sys

from zephyr_ingest.delivery_boundary import (
    get_delivery_boundary_surface,
    list_delivery_boundary_surfaces,
    require_delivery_boundary_surface,
    surfaces_best_effort_only,
    surfaces_diagnostics_only,
    surfaces_requiring_delivery_semantics_phase,
)

_REQUIRED_SURFACE_IDS = {
    "destination_delivery",
    "fanout_delivery",
    "delivery_receipt",
    "delivery_receipt_details",
    "delivery_idempotency",
    "replay_delivery",
    "lock_idempotency",
    "retry_classification",
    "partial_failure_policy",
    "transaction_compensation_policy",
}

_SUPPORT_LEVELS = {
    "local_operator_supported",
    "best_effort_supported",
    "diagnostics_only",
    "compatibility_supported",
    "production_candidate_requires_phase",
    "not_supported_without_phase",
    "unknown_needs_review",
}

_RISKS = {"low", "medium", "high"}


def test_delivery_boundary_imports_without_runtime_modules() -> None:
    for name in list(sys.modules):
        if name == "zephyr_ingest.delivery_boundary" or name.startswith(
            "zephyr_ingest.delivery_boundary."
        ):
            del sys.modules[name]

    before = set(sys.modules)
    importlib.import_module("zephyr_ingest.delivery_boundary")
    imported = set(sys.modules) - before

    forbidden_imports = (
        "zephyr_ingest.destinations",
        "zephyr_ingest.replay_delivery",
        "zephyr_ingest.delivery_idempotency",
        "zephyr_ingest.lock_provider",
        "zephyr_ingest.sqlite_lock_provider",
        "zephyr_ingest.queue_backend",
        "zephyr_ingest.runner",
        "zephyr_ingest.worker_runtime",
        "zephyr_ingest.cli",
        "zephyr_ingest.config",
        "uns_stream",
        "it_stream",
        "zephyr_core",
        "zephyr_vlm",
    )

    assert not any(
        name == forbidden or name.startswith(f"{forbidden}.")
        for name in imported
        for forbidden in forbidden_imports
    )


def test_all_required_delivery_surfaces_are_classified() -> None:
    surfaces = list_delivery_boundary_surfaces()
    surface_ids = {surface.surface_id for surface in surfaces}

    assert surface_ids == _REQUIRED_SURFACE_IDS
    assert len(surfaces) == 10
    assert len(surface_ids) == len(surfaces)
    assert all(surface.support_level in _SUPPORT_LEVELS for surface in surfaces)
    assert all(surface.risk in _RISKS for surface in surfaces)
    assert all(surface.current_scope for surface in surfaces)
    assert all(surface.not_supported_claims for surface in surfaces)
    assert all(surface.evidence_paths for surface in surfaces)
    assert all(surface.future_repair_batch == "DEBT-CUT-BATCH-003" for surface in surfaces)


def test_fanout_is_best_effort_and_not_transactional() -> None:
    fanout = require_delivery_boundary_surface("fanout_delivery")

    assert fanout.support_level == "best_effort_supported"
    assert fanout.risk == "high"
    assert "atomic_fanout_transaction" in fanout.not_supported_claims
    assert "compensation_workflow" in fanout.not_supported_claims
    assert "delivery_transaction_semantics" in fanout.requires_separate_phase_for
    assert "fanout_compensation_semantics" in fanout.requires_separate_phase_for


def test_transaction_compensation_policy_is_not_supported_without_phase() -> None:
    surface = require_delivery_boundary_surface("transaction_compensation_policy")

    assert surface.support_level == "not_supported_without_phase"
    assert "transaction_semantics" in surface.not_supported_claims
    assert "rollback_semantics" in surface.not_supported_claims
    assert "delivery_transaction_semantics" in surface.requires_separate_phase_for
    assert "fanout_compensation_semantics" in surface.requires_separate_phase_for


def test_receipt_details_are_not_public_schema() -> None:
    details = require_delivery_boundary_surface("delivery_receipt_details")
    receipt = require_delivery_boundary_surface("delivery_receipt")

    assert details.support_level in {"diagnostics_only", "production_candidate_requires_phase"}
    assert "stable_public_details_schema" in details.not_supported_claims
    assert "public_receipt_schema" in details.requires_separate_phase_for
    assert "public_receipt_schema" in receipt.requires_separate_phase_for


def test_idempotency_and_lock_do_not_claim_exactly_once_global_behavior() -> None:
    delivery = require_delivery_boundary_surface("delivery_idempotency")
    lock = require_delivery_boundary_surface("lock_idempotency")

    assert "global_exactly_once_delivery" in delivery.not_supported_claims
    assert "exactly_once_or_global_idempotency" in delivery.requires_separate_phase_for
    assert lock.support_level == "production_candidate_requires_phase"
    assert "global_duplicate_prevention" in lock.not_supported_claims
    assert "lock_or_concurrency_semantics" in lock.requires_separate_phase_for
    assert "exactly_once_or_global_idempotency" in lock.requires_separate_phase_for


def test_replay_retry_and_partial_failure_remain_phase_gated() -> None:
    replay = require_delivery_boundary_surface("replay_delivery")
    retry = require_delivery_boundary_surface("retry_classification")
    partial = require_delivery_boundary_surface("partial_failure_policy")

    assert "full_production_recovery_platform" in replay.not_supported_claims
    assert "retry_or_replay_runtime_policy" in replay.requires_separate_phase_for
    assert "production_retry_orchestrator" in retry.not_supported_claims
    assert "retry_or_replay_runtime_policy" in retry.requires_separate_phase_for
    assert partial.support_level == "production_candidate_requires_phase"
    assert "public_partial_failure_contract" in partial.not_supported_claims
    assert "delivery_transaction_semantics" in partial.requires_separate_phase_for


def test_no_surface_claims_public_api_output_dependency_or_provider_authority() -> None:
    surfaces = list_delivery_boundary_surfaces()

    assert all(
        "provider_model_gpu" not in surface.requires_separate_phase_for for surface in surfaces
    )
    assert all(
        "public_api_or_product_surface" in surface.requires_separate_phase_for
        or "public_output_api" in surface.not_supported_claims
        or "product_api_payload" in surface.not_supported_claims
        or surface.surface_id not in {"destination_delivery", "delivery_receipt_details"}
        for surface in surfaces
    )
    assert all(
        "output_behavior" in surface.requires_separate_phase_for
        or "output_contract_authority" in surface.not_supported_claims
        or surface.surface_id
        not in {"destination_delivery", "delivery_receipt", "delivery_receipt_details"}
        for surface in surfaces
    )
    assert all(
        "dependency_or_manifest" not in surface.requires_separate_phase_for for surface in surfaces
    )


def test_helper_functions_are_deterministic() -> None:
    first = list_delivery_boundary_surfaces()
    second = list_delivery_boundary_surfaces()

    assert first == second
    assert get_delivery_boundary_surface("fanout_delivery") == require_delivery_boundary_surface(
        "fanout_delivery"
    )
    assert get_delivery_boundary_surface("missing") is None
    assert [surface.surface_id for surface in surfaces_requiring_delivery_semantics_phase()] == [
        surface.surface_id for surface in first
    ]
    assert [surface.surface_id for surface in surfaces_best_effort_only()] == ["fanout_delivery"]
    assert [surface.surface_id for surface in surfaces_diagnostics_only()] == [
        "delivery_receipt_details"
    ]
