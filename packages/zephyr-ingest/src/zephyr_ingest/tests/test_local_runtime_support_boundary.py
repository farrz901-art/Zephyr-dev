from __future__ import annotations

import importlib
import sys

from zephyr_ingest.support_boundary import (
    get_ingest_support_surface,
    list_ingest_support_surfaces,
    require_ingest_support_surface,
    surfaces_requiring_separate_phase,
    surfaces_safe_for_local_operator_support,
)

_REQUIRED_SURFACE_IDS = {
    "runner",
    "cli",
    "sqlite_persistence",
    "queue_spool",
    "worker_runtime",
    "config_spec",
    "observability",
    "artifact_storage",
    "max_inflight_rate_limit",
    "public_job_view_internal_report",
}

_SUPPORT_LEVELS = {
    "local_dev_only",
    "local_operator_supported",
    "internal_diagnostics",
    "production_candidate_requires_phase",
    "production_supported",
    "unknown_needs_review",
}

_RISKS = {"low", "medium", "high"}


def test_support_boundary_imports_without_runtime_modules() -> None:
    for name in list(sys.modules):
        if name == "zephyr_ingest.support_boundary" or name.startswith(
            "zephyr_ingest.support_boundary."
        ):
            del sys.modules[name]

    before = set(sys.modules)
    importlib.import_module("zephyr_ingest.support_boundary")
    imported = set(sys.modules) - before

    forbidden_imports = (
        "zephyr_ingest.runner",
        "zephyr_ingest.cli",
        "zephyr_ingest.worker_runtime",
        "zephyr_ingest.queue_backend",
        "zephyr_ingest.spool_queue",
        "zephyr_ingest.sqlite_queue",
        "zephyr_ingest.sqlite_lock_provider",
        "zephyr_ingest.destinations",
        "zephyr_ingest.replay_delivery",
        "zephyr_ingest.delivery_idempotency",
        "zephyr_ingest.config",
        "zephyr_ingest.spec",
        "zephyr_ingest.obs",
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


def test_all_required_support_surfaces_are_classified() -> None:
    surfaces = list_ingest_support_surfaces()
    surface_ids = {surface.surface_id for surface in surfaces}

    assert surface_ids == _REQUIRED_SURFACE_IDS
    assert len(surfaces) == 10
    assert len(surface_ids) == len(surfaces)
    assert all(surface.support_level in _SUPPORT_LEVELS for surface in surfaces)
    assert all(surface.risk in _RISKS for surface in surfaces)
    assert all(surface.current_scope for surface in surfaces)
    assert all(surface.not_supported_claims for surface in surfaces)
    assert all(surface.evidence_paths for surface in surfaces)
    assert all(surface.future_repair_batch == "DEBT-CUT-BATCH-001" for surface in surfaces)


def test_high_risk_surfaces_require_separate_policy_phases() -> None:
    sqlite = require_ingest_support_surface("sqlite_persistence")
    queue = require_ingest_support_surface("queue_spool")
    worker = require_ingest_support_surface("worker_runtime")
    public_view = require_ingest_support_surface("public_job_view_internal_report")

    assert sqlite.risk == "high"
    assert "sqlite_persistence_policy" in sqlite.requires_separate_phase_for
    assert "queue_durability_or_concurrency" in sqlite.requires_separate_phase_for
    assert queue.risk == "high"
    assert "queue_durability_or_concurrency" in queue.requires_separate_phase_for
    assert worker.risk == "high"
    assert "worker_process_model" in worker.requires_separate_phase_for
    assert public_view.risk == "high"
    assert "public_api_or_product_surface" in public_view.requires_separate_phase_for


def test_runner_and_cli_do_not_claim_production_scheduler_or_public_api() -> None:
    runner = require_ingest_support_surface("runner")
    cli = require_ingest_support_surface("cli")

    assert runner.support_level != "production_supported"
    assert "production_scheduler" in runner.not_supported_claims
    assert "runtime_scheduler" in runner.requires_separate_phase_for
    assert cli.support_level == "local_operator_supported"
    assert "public_api" in cli.not_supported_claims
    assert "public_api_or_product_surface" in cli.requires_separate_phase_for


def test_no_surface_claims_provider_model_api_output_or_dependency_authority() -> None:
    surfaces = list_ingest_support_surfaces()

    assert all(surface.support_level != "production_supported" for surface in surfaces)
    assert all(
        "provider_model_gpu" not in surface.requires_separate_phase_for for surface in surfaces
    )
    assert all(
        "dependency_or_manifest" in surface.requires_separate_phase_for
        or "dependency_install_authority" in surface.not_supported_claims
        or "package_manifest_authority" in surface.not_supported_claims
        or surface.surface_id not in {"cli", "config_spec", "artifact_storage"}
        for surface in surfaces
    )
    assert (
        "public_output_behavior"
        in require_ingest_support_surface("artifact_storage").requires_separate_phase_for
    )
    assert (
        "public_output_behavior"
        in require_ingest_support_surface(
            "public_job_view_internal_report"
        ).requires_separate_phase_for
    )


def test_local_benchmark_authority_is_not_introduced() -> None:
    benchmark_separate_phase_surfaces = {
        surface.surface_id
        for surface in list_ingest_support_surfaces()
        if "benchmark_scoring_authority" in surface.requires_separate_phase_for
    }

    assert {
        "runner",
        "cli",
        "observability",
        "public_job_view_internal_report",
    } <= benchmark_separate_phase_surfaces
    assert all(
        "production_benchmark_authority" in surface.not_supported_claims
        for surface in list_ingest_support_surfaces()
        if surface.surface_id in benchmark_separate_phase_surfaces
    )


def test_helper_functions_are_deterministic() -> None:
    first = list_ingest_support_surfaces()
    second = list_ingest_support_surfaces()

    assert first == second
    assert get_ingest_support_surface("runner") == require_ingest_support_surface("runner")
    assert get_ingest_support_surface("missing") is None
    assert [surface.surface_id for surface in surfaces_requiring_separate_phase()] == [
        surface.surface_id for surface in first
    ]
    assert [surface.surface_id for surface in surfaces_safe_for_local_operator_support()] == [
        "runner",
        "cli",
        "queue_spool",
        "worker_runtime",
        "config_spec",
        "artifact_storage",
    ]
