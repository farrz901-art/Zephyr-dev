from __future__ import annotations

from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    ChunkingStrategyCategoryV1,
    ChunkingStrategyDependencyClassV1,
    ChunkingStrategyIdV1,
    ChunkingStrategyReadinessV1,
    ChunkingStrategyRegistryV1,
    ChunkingStrategyRiskLevelV1,
    ChunkingStrategyRuntimeOwnerV1,
    build_chunking_strategy_registry_sha256_v1,
    validate_chunking_strategy_registry_v1,
    validate_chunking_strategy_resolution_request_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _capability(
    *,
    strategy_id: ChunkingStrategyIdV1,
    display_name: str,
    category: ChunkingStrategyCategoryV1,
    readiness: ChunkingStrategyReadinessV1,
    dependency_class: ChunkingStrategyDependencyClassV1,
    risk_level: ChunkingStrategyRiskLevelV1,
    runtime_owner: ChunkingStrategyRuntimeOwnerV1,
    implemented: bool,
    runtime_ready: bool,
    deterministic: bool,
    side_effect_free: bool,
    network_required: bool,
    model_required: bool,
    embedding_required: bool,
    table_semantics_required: bool,
    image_or_table_description_required: bool,
    supports_page_metadata: bool,
    supports_title_metadata: bool,
    supports_overlap: bool,
    deferred_reason: str | None,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "strategy_id": strategy_id,
        "display_name": display_name,
        "category": category,
        "readiness": readiness,
        "dependency_class": dependency_class,
        "risk_level": risk_level,
        "runtime_owner": runtime_owner,
        "implemented": implemented,
        "runtime_ready": runtime_ready,
        "deterministic": deterministic,
        "side_effect_free": side_effect_free,
        "network_required": network_required,
        "model_required": model_required,
        "embedding_required": embedding_required,
        "table_semantics_required": table_semantics_required,
        "image_or_table_description_required": image_or_table_description_required,
        "supports_partition_elements": True,
        "supports_cleaned_elements": True,
        "supports_text_documents": True,
        "supports_page_metadata": supports_page_metadata,
        "supports_title_metadata": supports_title_metadata,
        "supports_overlap": supports_overlap,
        "output_artifact_kind": "chunks",
        "deferred_reason": deferred_reason,
    }


def _placement(strategy_id: ChunkingStrategyIdV1) -> dict[str, object]:
    return {
        "schema_version": 1,
        "strategy_id": strategy_id,
        "module_id": "chunker",
        "allowed_after": [
            "source_file_loader",
            "uns_partitioner",
            "table_description",
            "image_description",
            "table_to_html",
        ],
        "allowed_before": ["embedder", "extract", "vector_stager", "destination_boundary"],
        "must_be_after_if_present": ["source_file_loader", "uns_partitioner"],
        "must_be_before_if_present": [
            "embedder",
            "extract",
            "vector_stager",
            "destination_boundary",
        ],
        "forbidden_after": ["embedder", "extract", "vector_stager", "destination_boundary"],
        "forbidden_before": [],
        "requires_input_artifact_kinds": [
            "partition_elements",
            "cleaned_elements",
            "text_documents",
        ],
        "produces_artifact_kind": "chunks",
    }


def _entry(
    *,
    strategy_id: ChunkingStrategyIdV1,
    capability: dict[str, object],
    placement: dict[str, object] | None = None,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "strategy_id": strategy_id,
        "capability": capability,
        "placement": placement or _placement(strategy_id),
        "config_schema_version": 1,
    }


def _core_test_chunking_strategy_registry_v1() -> ChunkingStrategyRegistryV1:
    entries: list[dict[str, object]] = [
        _entry(
            strategy_id="by_title",
            capability=_capability(
                strategy_id="by_title",
                display_name="By Title",
                category="rule_based",
                readiness="runtime_ready",
                dependency_class="rule_based",
                risk_level="low",
                runtime_owner="uns_stream",
                implemented=True,
                runtime_ready=True,
                deterministic=True,
                side_effect_free=True,
                network_required=False,
                model_required=False,
                embedding_required=False,
                table_semantics_required=False,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=True,
                supports_overlap=True,
                deferred_reason=None,
            ),
        ),
        _entry(
            strategy_id="by_character",
            capability=_capability(
                strategy_id="by_character",
                display_name="By Character",
                category="rule_based",
                readiness="runtime_ready",
                dependency_class="rule_based",
                risk_level="low",
                runtime_owner="uns_stream",
                implemented=True,
                runtime_ready=True,
                deterministic=True,
                side_effect_free=True,
                network_required=False,
                model_required=False,
                embedding_required=False,
                table_semantics_required=False,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=False,
                supports_overlap=True,
                deferred_reason=None,
            ),
        ),
        _entry(
            strategy_id="by_page",
            capability=_capability(
                strategy_id="by_page",
                display_name="By Page",
                category="rule_based",
                readiness="runtime_ready",
                dependency_class="rule_based",
                risk_level="low",
                runtime_owner="uns_stream",
                implemented=True,
                runtime_ready=True,
                deterministic=True,
                side_effect_free=True,
                network_required=False,
                model_required=False,
                embedding_required=False,
                table_semantics_required=False,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=False,
                supports_overlap=True,
                deferred_reason=None,
            ),
        ),
        _entry(
            strategy_id="similarity",
            capability=_capability(
                strategy_id="similarity",
                display_name="Similarity",
                category="similarity_based",
                readiness="deferred",
                dependency_class="embedding_required",
                risk_level="medium",
                runtime_owner="not_implemented",
                implemented=False,
                runtime_ready=False,
                deterministic=False,
                side_effect_free=True,
                network_required=False,
                model_required=False,
                embedding_required=True,
                table_semantics_required=False,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=True,
                supports_overlap=True,
                deferred_reason="similarity scoring contract not defined",
            ),
        ),
        _entry(
            strategy_id="contextual",
            capability=_capability(
                strategy_id="contextual",
                display_name="Contextual",
                category="model_based",
                readiness="deferred",
                dependency_class="model_required",
                risk_level="high",
                runtime_owner="future_model_provider",
                implemented=False,
                runtime_ready=False,
                deterministic=False,
                side_effect_free=True,
                network_required=False,
                model_required=True,
                embedding_required=False,
                table_semantics_required=False,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=True,
                supports_overlap=True,
                deferred_reason="contextual chunker requires model provider boundary",
            ),
        ),
        _entry(
            strategy_id="table_aware",
            capability=_capability(
                strategy_id="table_aware",
                display_name="Table Aware",
                category="table_based",
                readiness="deferred",
                dependency_class="table_semantics_required",
                risk_level="high",
                runtime_owner="future_table_runtime",
                implemented=False,
                runtime_ready=False,
                deterministic=False,
                side_effect_free=True,
                network_required=False,
                model_required=False,
                embedding_required=False,
                table_semantics_required=True,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=True,
                supports_overlap=False,
                deferred_reason="table-aware chunking requires table semantics boundary",
            ),
        ),
        _entry(
            strategy_id="table_merging",
            capability=_capability(
                strategy_id="table_merging",
                display_name="Table Merging",
                category="table_based",
                readiness="deferred",
                dependency_class="table_semantics_required",
                risk_level="high",
                runtime_owner="future_table_runtime",
                implemented=False,
                runtime_ready=False,
                deterministic=False,
                side_effect_free=True,
                network_required=False,
                model_required=True,
                embedding_required=False,
                table_semantics_required=True,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=True,
                supports_overlap=False,
                deferred_reason="table merging requires table/model boundary",
            ),
        ),
        _entry(
            strategy_id="semantic_section",
            capability=_capability(
                strategy_id="semantic_section",
                display_name="Semantic Section",
                category="reserved",
                readiness="deferred",
                dependency_class="embedding_required",
                risk_level="high",
                runtime_owner="not_implemented",
                implemented=False,
                runtime_ready=False,
                deterministic=False,
                side_effect_free=True,
                network_required=False,
                model_required=False,
                embedding_required=True,
                table_semantics_required=False,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=True,
                supports_overlap=True,
                deferred_reason="semantic section chunking requires embedding or model boundary",
            ),
        ),
        _entry(
            strategy_id="model_contextual",
            capability=_capability(
                strategy_id="model_contextual",
                display_name="Model Contextual",
                category="model_based",
                readiness="deferred",
                dependency_class="model_required",
                risk_level="high",
                runtime_owner="future_model_provider",
                implemented=False,
                runtime_ready=False,
                deterministic=False,
                side_effect_free=True,
                network_required=False,
                model_required=True,
                embedding_required=False,
                table_semantics_required=False,
                image_or_table_description_required=False,
                supports_page_metadata=True,
                supports_title_metadata=True,
                supports_overlap=True,
                deferred_reason="model contextual chunking requires model provider boundary",
            ),
        ),
        _entry(
            strategy_id="image_or_table_description_aware",
            capability=_capability(
                strategy_id="image_or_table_description_aware",
                display_name="Image or Table Description Aware",
                category="description_aware",
                readiness="deferred",
                dependency_class="image_or_table_description_required",
                risk_level="blocked",
                runtime_owner="future_model_provider",
                implemented=False,
                runtime_ready=False,
                deterministic=False,
                side_effect_free=True,
                network_required=False,
                model_required=True,
                embedding_required=False,
                table_semantics_required=False,
                image_or_table_description_required=True,
                supports_page_metadata=True,
                supports_title_metadata=True,
                supports_overlap=False,
                deferred_reason=(
                    "image or table description aware chunking requires description/model boundary"
                ),
            ),
        ),
    ]
    layout_capability = _capability(
        strategy_id="layout_aware",
        display_name="Layout Aware",
        category="rule_based",
        readiness="runtime_ready",
        dependency_class="rule_based",
        risk_level="medium",
        runtime_owner="uns_stream",
        implemented=True,
        runtime_ready=True,
        deterministic=True,
        side_effect_free=True,
        network_required=False,
        model_required=False,
        embedding_required=False,
        table_semantics_required=False,
        image_or_table_description_required=False,
        supports_page_metadata=True,
        supports_title_metadata=True,
        supports_overlap=False,
        deferred_reason=None,
    )
    layout_capability["supports_partition_elements"] = False
    layout_capability["supports_cleaned_elements"] = False
    layout_capability["supports_text_documents"] = False
    layout_placement = _placement("layout_aware")
    layout_placement["requires_input_artifact_kinds"] = ["table_layout_candidate"]
    entries.append(
        _entry(
            strategy_id="layout_aware",
            capability=layout_capability,
            placement=layout_placement,
        )
    )
    registry: dict[str, object] = {
        "schema_version": 1,
        "registry_id": "core_test_chunking_strategy_registry_contracts_v1",
        "module_id": "chunker",
        "entries": entries,
        "default_strategy_id": "by_character",
        "runtime_ready_strategy_ids": [
            "by_title",
            "by_character",
            "by_page",
            "layout_aware",
        ],
        "deferred_strategy_ids": [
            "similarity",
            "contextual",
            "table_aware",
            "table_merging",
            "semantic_section",
            "model_contextual",
            "image_or_table_description_aware",
        ],
        "registry_sha256": "0" * 64,
    }
    registry["registry_sha256"] = build_chunking_strategy_registry_sha256_v1(
        registry=cast("ChunkingStrategyRegistryV1", registry)
    )
    return cast("ChunkingStrategyRegistryV1", registry)


def test_chunking_strategy_registry_contracts_accept_default_registry() -> None:
    registry = _core_test_chunking_strategy_registry_v1()
    validated = validate_chunking_strategy_registry_v1(registry)

    assert validated["default_strategy_id"] == "by_character"
    assert validated["runtime_ready_strategy_ids"] == [
        "by_title",
        "by_character",
        "by_page",
        "layout_aware",
    ]
    assert "similarity" in validated["deferred_strategy_ids"]
    assert len(validated["entries"]) == 11


def test_chunking_strategy_registry_contracts_accept_pre_g08_v1_inventory() -> None:
    registry = deepcopy(_core_test_chunking_strategy_registry_v1())
    registry["entries"] = [
        entry for entry in registry["entries"] if entry["strategy_id"] != "layout_aware"
    ]
    registry["runtime_ready_strategy_ids"] = [
        strategy_id
        for strategy_id in registry["runtime_ready_strategy_ids"]
        if strategy_id != "layout_aware"
    ]
    registry["registry_sha256"] = "0" * 64
    registry["registry_sha256"] = build_chunking_strategy_registry_sha256_v1(registry=registry)

    validated = validate_chunking_strategy_registry_v1(registry)

    assert len(validated["entries"]) == 10
    assert validated["runtime_ready_strategy_ids"] == [
        "by_title",
        "by_character",
        "by_page",
    ]


def test_chunking_strategy_registry_contracts_reject_duplicate_ids() -> None:
    registry = deepcopy(_core_test_chunking_strategy_registry_v1())
    duplicate_entry = deepcopy(registry["entries"][0])
    registry["entries"].append(duplicate_entry)

    with pytest.raises(ValueError, match="exactly once|duplicates"):
        validate_chunking_strategy_registry_v1(registry)


def test_chunking_strategy_registry_contracts_validate_resolution_request() -> None:
    request = validate_chunking_strategy_resolution_request_v1(
        {
            "schema_version": 1,
            "request_id": "chunk_request_demo",
            "requested_strategy_id": "by_title",
            "input_artifact_kind": "partition_elements",
            "require_runtime_ready": True,
            "allow_model_required": False,
            "allow_network_required": False,
            "allow_embedding_required": False,
        }
    )

    assert request["requested_strategy_id"] == "by_title"
    assert request["require_runtime_ready"] is True
