from __future__ import annotations

import importlib
import sys

from uns_stream.document_runtime_boundary import (
    get_document_runtime_boundary_surface,
    list_document_runtime_boundary_surfaces,
    require_document_runtime_boundary_surface,
    surfaces_backend_internal,
    surfaces_future_provider_candidates,
    surfaces_public_contract_supported,
    surfaces_requiring_document_runtime_phase,
)

_REQUIRED_SURFACE_IDS = {
    "source_dispatch",
    "local_file_partition",
    "unstructured_backend_adapter",
    "partition_option_surface",
    "ingest_public_adapter",
    "public_element_output",
    "markdown_derived_export",
    "ocr_runtime_seam",
    "vlm_document_runtime",
    "chunking_strategy",
    "embedding_provider_surface",
    "vector_staging",
    "source_connectors",
    "observability_logging",
    "artifact_writer",
}

_SUPPORT_LEVELS = {
    "local_operator_supported",
    "backend_internal",
    "public_contract_supported",
    "public_adapter_supported",
    "diagnostics_or_staging_only",
    "future_provider_candidate",
    "not_supported_without_phase",
    "unknown_needs_review",
}

_RISKS = {"low", "medium", "high"}


def test_document_runtime_boundary_imports_without_runtime_modules() -> None:
    for name in list(sys.modules):
        if name == "uns_stream.document_runtime_boundary" or name.startswith(
            "uns_stream.document_runtime_boundary."
        ):
            del sys.modules[name]

    before = set(sys.modules)
    importlib.import_module("uns_stream.document_runtime_boundary")
    imported = set(sys.modules) - before

    forbidden_imports = (
        "uns_stream.sources",
        "uns_stream.partitioning",
        "uns_stream.backends",
        "uns_stream._internal",
        "uns_stream.ocr_agents",
        "uns_stream.paddleocr_runtime",
        "uns_stream.vector_staging",
        "uns_stream.ingest_adapter",
        "zephyr_ingest",
        "it_stream",
        "zephyr_core",
        "zephyr_vlm",
    )

    assert not any(
        name == forbidden or name.startswith(f"{forbidden}.")
        for name in imported
        for forbidden in forbidden_imports
    )


def test_all_required_document_runtime_surfaces_are_classified() -> None:
    surfaces = list_document_runtime_boundary_surfaces()
    surface_ids = {surface.surface_id for surface in surfaces}

    assert surface_ids == _REQUIRED_SURFACE_IDS
    assert len(surfaces) == 15
    assert len(surface_ids) == len(surfaces)
    assert all(surface.support_level in _SUPPORT_LEVELS for surface in surfaces)
    assert all(surface.risk in _RISKS for surface in surfaces)
    assert all(surface.current_scope for surface in surfaces)
    assert all(surface.not_supported_claims for surface in surfaces)
    assert all(surface.evidence_paths for surface in surfaces)
    assert all(surface.future_repair_batch == "DEBT-CUT-BATCH-004" for surface in surfaces)


def test_public_element_output_remains_canonical_without_schema_change_claim() -> None:
    public_output = require_document_runtime_boundary_surface("public_element_output")

    assert public_output.support_level == "public_contract_supported"
    assert "markdown_canonical_output" in public_output.not_supported_claims
    assert "provider_model_output" in public_output.not_supported_claims
    assert "public_output_schema" not in public_output.requires_separate_phase_for
    assert [surface.surface_id for surface in surfaces_public_contract_supported()] == [
        "public_element_output"
    ]


def test_markdown_export_is_not_canonical_public_output() -> None:
    markdown = require_document_runtime_boundary_surface("markdown_derived_export")

    assert markdown.support_level in {"not_supported_without_phase", "future_provider_candidate"}
    assert "canonical_public_output" in markdown.not_supported_claims
    assert "markdown_output_runtime" in markdown.not_supported_claims
    assert "markdown_export_semantics" in markdown.requires_separate_phase_for
    assert "public_output_schema" in markdown.requires_separate_phase_for


def test_ocr_seam_does_not_claim_vlm_provider_model_gpu_behavior() -> None:
    ocr = require_document_runtime_boundary_surface("ocr_runtime_seam")

    assert ocr.support_level in {"backend_internal", "local_operator_supported"}
    assert "vlm_runtime" in ocr.not_supported_claims
    assert "local_document_vlm_runtime" in ocr.not_supported_claims
    assert "provider_model_gpu_runtime" in ocr.not_supported_claims
    assert "ocr_runtime_semantics" in ocr.requires_separate_phase_for
    assert "provider_model_gpu_dependency" in ocr.requires_separate_phase_for


def test_vlm_document_runtime_is_future_candidate_not_current_runtime() -> None:
    vlm = require_document_runtime_boundary_surface("vlm_document_runtime")

    assert vlm.support_level in {"future_provider_candidate", "not_supported_without_phase"}
    assert vlm.risk == "high"
    assert "current_vlm_runtime" in vlm.not_supported_claims
    assert "local_document_vlm_runtime" in vlm.not_supported_claims
    assert "provider_model_gpu_runtime" in vlm.not_supported_claims
    assert "model_download_runtime" in vlm.not_supported_claims
    assert "vlm_provider_runtime" in vlm.requires_separate_phase_for
    assert "provider_model_gpu_dependency" in vlm.requires_separate_phase_for
    assert [surface.surface_id for surface in surfaces_future_provider_candidates()] == [
        "vlm_document_runtime"
    ]


def test_adapter_backend_option_source_and_vector_boundaries_are_phase_gated() -> None:
    adapter = require_document_runtime_boundary_surface("ingest_public_adapter")
    backend = require_document_runtime_boundary_surface("unstructured_backend_adapter")
    options = require_document_runtime_boundary_surface("partition_option_surface")
    vector = require_document_runtime_boundary_surface("vector_staging")
    embeddings = require_document_runtime_boundary_surface("embedding_provider_surface")
    sources = require_document_runtime_boundary_surface("source_connectors")

    assert adapter.support_level == "public_adapter_supported"
    assert "general_public_api" in adapter.not_supported_claims
    assert "public_api_or_product_surface" in adapter.requires_separate_phase_for
    assert backend.support_level == "backend_internal"
    assert "public_backend_api" in backend.not_supported_claims
    assert "dependency_or_manifest" in backend.requires_separate_phase_for
    assert options.support_level == "backend_internal"
    assert "public_partition_options_api" in options.not_supported_claims
    assert "provider_model_gpu_dependency" in options.requires_separate_phase_for
    assert vector.support_level == "diagnostics_or_staging_only"
    assert "vector_runtime_platform" in vector.not_supported_claims
    assert "vector_runtime_platform" in vector.requires_separate_phase_for
    assert embeddings.support_level == "diagnostics_or_staging_only"
    assert "production_embedding_provider_runtime" in embeddings.not_supported_claims
    assert "embedding_provider_runtime" in embeddings.requires_separate_phase_for
    assert sources.support_level == "local_operator_supported"
    assert "hosted_connector_platform" in sources.not_supported_claims
    assert "source_connector_runtime" in sources.requires_separate_phase_for


def test_no_surface_claims_public_api_output_dependency_or_benchmark_authority() -> None:
    surfaces = list_document_runtime_boundary_surfaces()
    by_id = {surface.surface_id: surface for surface in surfaces}

    assert all(surface.support_level != "production_supported" for surface in surfaces)
    assert {
        "source_dispatch",
        "unstructured_backend_adapter",
        "ingest_public_adapter",
        "public_element_output",
        "markdown_derived_export",
        "chunking_strategy",
        "vector_staging",
        "source_connectors",
        "observability_logging",
        "artifact_writer",
    } <= {
        surface.surface_id
        for surface in surfaces
        if "public_api_or_product_surface" in surface.requires_separate_phase_for
        or "public_product_api" in surface.not_supported_claims
        or "public_output_api" in surface.not_supported_claims
    }
    assert "public_output_schema_authority" in by_id["local_file_partition"].not_supported_claims
    assert "public_partition_options_api" in by_id["partition_option_surface"].not_supported_claims
    assert "public_api_product_payload" in by_id["public_element_output"].not_supported_claims
    assert all(
        "public_api_or_product_surface" in surface.requires_separate_phase_for
        or "public_output_api" in surface.not_supported_claims
        or "public_output_schema_authority" in surface.not_supported_claims
        or "public_partition_options_api" in surface.not_supported_claims
        or "public_api_product_payload" in surface.not_supported_claims
        or surface.surface_id
        in {
            "ocr_runtime_seam",
            "vlm_document_runtime",
            "embedding_provider_surface",
        }
        for surface in surfaces
    )
    assert all(
        "dependency_or_manifest" in surface.requires_separate_phase_for
        or "dependency_install_authority" in surface.not_supported_claims
        or "dependency_manifest_authority" in surface.not_supported_claims
        or "provider_dependency_authority" in surface.not_supported_claims
        or surface.surface_id
        in {
            "source_dispatch",
            "local_file_partition",
            "ingest_public_adapter",
            "public_element_output",
            "markdown_derived_export",
            "chunking_strategy",
            "vector_staging",
            "observability_logging",
            "artifact_writer",
        }
        for surface in surfaces
    )
    assert all(
        "benchmark_scoring_authority" in surface.requires_separate_phase_for
        or "benchmark_scoring_authority" in surface.not_supported_claims
        or "benchmark_scoring_output" in surface.not_supported_claims
        or surface.surface_id
        not in {
            "source_dispatch",
            "public_element_output",
            "chunking_strategy",
            "observability_logging",
        }
        for surface in surfaces
    )


def test_helper_functions_are_deterministic() -> None:
    first = list_document_runtime_boundary_surfaces()
    second = list_document_runtime_boundary_surfaces()

    assert first == second
    assert get_document_runtime_boundary_surface(
        "public_element_output"
    ) == require_document_runtime_boundary_surface("public_element_output")
    assert get_document_runtime_boundary_surface("missing") is None
    assert [surface.surface_id for surface in surfaces_requiring_document_runtime_phase()] == [
        surface.surface_id for surface in first
    ]
    assert [surface.surface_id for surface in surfaces_backend_internal()] == [
        "unstructured_backend_adapter",
        "partition_option_surface",
        "ocr_runtime_seam",
    ]
