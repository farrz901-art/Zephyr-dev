from __future__ import annotations

import hashlib
import json
from typing import Any

from zephyr_core.contracts.v2 import (
    CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
    ChunkingStrategyCapabilityV1,
    ChunkingStrategyCategoryV1,
    ChunkingStrategyDependencyClassV1,
    ChunkingStrategyIdV1,
    ChunkingStrategyPlacementRuleV1,
    ChunkingStrategyReadinessV1,
    ChunkingStrategyRegistryEntryV1,
    ChunkingStrategyRegistryV1,
    ChunkingStrategyResolutionResultV1,
    ChunkingStrategyRiskLevelV1,
    ChunkingStrategyRuntimeOwnerV1,
    build_chunking_strategy_registry_sha256_v1,
    list_deferred_chunking_strategies_v1,
    list_runtime_ready_chunking_strategies_v1,
    resolve_chunking_strategy_v1,
    validate_chunking_strategy_capability_v1,
    validate_chunking_strategy_placement_rule_v1,
    validate_chunking_strategy_registry_entry_v1,
    validate_chunking_strategy_registry_v1,
)

_COMMON_ALLOWED_AFTER = [
    "source_file_loader",
    "uns_partitioner",
    "table_description",
    "image_description",
    "table_to_html",
]
_COMMON_ALLOWED_BEFORE = ["embedder", "extract", "vector_stager", "destination_boundary"]
_COMMON_FORBIDDEN_AFTER = ["embedder", "extract", "vector_stager", "destination_boundary"]
_COMMON_INPUT_ARTIFACT_KINDS = ["partition_elements", "cleaned_elements", "text_documents"]


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _deterministic_request_id(strategy_id: str, input_artifact_kind: str) -> str:
    material = _canonical_json_text(
        {"strategy_id": strategy_id, "input_artifact_kind": input_artifact_kind}
    )
    return f"chunking_strategy_request_{hashlib.sha256(material.encode('utf-8')).hexdigest()[:24]}"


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
    supports_partition_elements: bool = True,
    supports_cleaned_elements: bool = True,
    supports_text_documents: bool = True,
    metadata: dict[str, Any] | None = None,
) -> ChunkingStrategyCapabilityV1:
    payload: dict[str, object] = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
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
        "supports_partition_elements": supports_partition_elements,
        "supports_cleaned_elements": supports_cleaned_elements,
        "supports_text_documents": supports_text_documents,
        "supports_page_metadata": supports_page_metadata,
        "supports_title_metadata": supports_title_metadata,
        "supports_overlap": supports_overlap,
        "output_artifact_kind": "chunks",
        "deferred_reason": deferred_reason,
    }
    if metadata is not None:
        payload["metadata"] = metadata
    return validate_chunking_strategy_capability_v1(payload)


def _placement(
    *,
    strategy_id: ChunkingStrategyIdV1,
    input_artifact_kinds: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
) -> ChunkingStrategyPlacementRuleV1:
    payload: dict[str, object] = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "strategy_id": strategy_id,
        "module_id": "chunker",
        "allowed_after": list(_COMMON_ALLOWED_AFTER),
        "allowed_before": list(_COMMON_ALLOWED_BEFORE),
        "must_be_after_if_present": ["source_file_loader", "uns_partitioner"],
        "must_be_before_if_present": [
            "embedder",
            "extract",
            "vector_stager",
            "destination_boundary",
        ],
        "forbidden_after": list(_COMMON_FORBIDDEN_AFTER),
        "forbidden_before": [],
        "requires_input_artifact_kinds": list(input_artifact_kinds or _COMMON_INPUT_ARTIFACT_KINDS),
        "produces_artifact_kind": "chunks",
    }
    if metadata is not None:
        payload["metadata"] = metadata
    return validate_chunking_strategy_placement_rule_v1(payload)


def _entry(
    *,
    strategy_id: ChunkingStrategyIdV1,
    capability: ChunkingStrategyCapabilityV1,
    placement: ChunkingStrategyPlacementRuleV1,
    metadata: dict[str, Any] | None = None,
) -> ChunkingStrategyRegistryEntryV1:
    payload: dict[str, object] = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "strategy_id": strategy_id,
        "capability": capability,
        "placement": placement,
        "config_schema_version": 1,
    }
    if metadata is not None:
        payload["metadata"] = metadata
    return validate_chunking_strategy_registry_entry_v1(payload)


def default_chunking_strategy_registry_v1() -> ChunkingStrategyRegistryV1:
    entries = [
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
                metadata={
                    "implemented_in": (
                        "packages/uns-stream/src/uns_stream/chunking/rule_based_strategies.py"
                    )
                },
            ),
            placement=_placement(
                strategy_id="by_title",
                metadata={
                    "placement_basis": (
                        "chunker after partition/enrich, before embed/extract/stage"
                    )
                },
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
                metadata={
                    "implemented_in": (
                        "packages/uns-stream/src/uns_stream/chunking/rule_based_strategies.py"
                    )
                },
            ),
            placement=_placement(strategy_id="by_character"),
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
                metadata={
                    "implemented_in": (
                        "packages/uns-stream/src/uns_stream/chunking/rule_based_strategies.py"
                    )
                },
            ),
            placement=_placement(strategy_id="by_page"),
        ),
        _entry(
            strategy_id="layout_aware",
            capability=_capability(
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
                supports_partition_elements=False,
                supports_cleaned_elements=False,
                supports_text_documents=False,
                metadata={
                    "candidate_truth_boundary": "layout_candidate_not_truth",
                    "implemented_in": (
                        "packages/uns-stream/src/uns_stream/chunking/layout_aware.py"
                    ),
                },
            ),
            placement=_placement(
                strategy_id="layout_aware",
                input_artifact_kinds=["table_layout_candidate"],
                metadata={
                    "placement_basis": (
                        "chunker after validated table/layout candidate, before DocTree/embed/stage"
                    )
                },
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
            placement=_placement(strategy_id="similarity"),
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
            placement=_placement(strategy_id="contextual"),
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
            placement=_placement(strategy_id="table_aware"),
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
            placement=_placement(strategy_id="table_merging"),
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
            placement=_placement(strategy_id="semantic_section"),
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
            placement=_placement(strategy_id="model_contextual"),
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
            placement=_placement(strategy_id="image_or_table_description_aware"),
        ),
    ]
    registry: ChunkingStrategyRegistryV1 = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": "uns_stream_chunking_strategy_registry_v1",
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
        "metadata": {
            "phase": "Kernel-P-Phase5-P5-G08",
            "runtime_boundary": "rule_default_plus_validated_layout_candidate",
        },
    }
    registry["registry_sha256"] = build_chunking_strategy_registry_sha256_v1(registry=registry)
    return validate_chunking_strategy_registry_v1(registry)


def get_chunking_strategy_capability_v1(
    strategy_id: str,
) -> ChunkingStrategyCapabilityV1 | None:
    registry = default_chunking_strategy_registry_v1()
    for entry in registry["entries"]:
        if entry["strategy_id"] == strategy_id:
            return entry["capability"]
    return None


def resolve_runtime_chunking_strategy_v1(
    *,
    requested_strategy_id: str,
    input_artifact_kind: str,
    require_runtime_ready: bool = True,
    allow_model_required: bool = False,
    allow_network_required: bool = False,
    allow_embedding_required: bool = False,
) -> ChunkingStrategyResolutionResultV1:
    registry = default_chunking_strategy_registry_v1()
    return resolve_chunking_strategy_v1(
        registry=registry,
        request={
            "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
            "request_id": _deterministic_request_id(requested_strategy_id, input_artifact_kind),
            "requested_strategy_id": requested_strategy_id,
            "input_artifact_kind": input_artifact_kind,
            "require_runtime_ready": require_runtime_ready,
            "allow_model_required": allow_model_required,
            "allow_network_required": allow_network_required,
            "allow_embedding_required": allow_embedding_required,
        },
    )


def list_runtime_ready_chunking_strategy_ids_v1() -> list[ChunkingStrategyIdV1]:
    registry = default_chunking_strategy_registry_v1()
    return list_runtime_ready_chunking_strategies_v1(registry=registry)


def list_deferred_chunking_strategy_ids_v1() -> list[ChunkingStrategyIdV1]:
    registry = default_chunking_strategy_registry_v1()
    return list_deferred_chunking_strategies_v1(registry=registry)


__all__ = [
    "default_chunking_strategy_registry_v1",
    "get_chunking_strategy_capability_v1",
    "resolve_runtime_chunking_strategy_v1",
    "list_runtime_ready_chunking_strategy_ids_v1",
    "list_deferred_chunking_strategy_ids_v1",
]
