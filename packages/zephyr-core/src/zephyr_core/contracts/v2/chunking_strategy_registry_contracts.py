from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any, Literal, NotRequired, TypedDict, cast

CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

ChunkingStrategyIdV1 = Literal[
    "by_title",
    "by_character",
    "by_page",
    "layout_aware",
    "similarity",
    "contextual",
    "table_aware",
    "table_merging",
    "semantic_section",
    "model_contextual",
    "image_or_table_description_aware",
]

ChunkingStrategyReadinessV1 = Literal[
    "runtime_ready",
    "contract_only",
    "deferred",
    "blocked",
]

ChunkingStrategyDependencyClassV1 = Literal[
    "none",
    "rule_based",
    "embedding_required",
    "model_required",
    "table_semantics_required",
    "image_or_table_description_required",
    "unknown",
]

ChunkingStrategyRiskLevelV1 = Literal["low", "medium", "high", "blocked"]

ChunkingStrategyCategoryV1 = Literal[
    "rule_based",
    "similarity_based",
    "model_based",
    "table_based",
    "description_aware",
    "reserved",
]

ChunkingStrategyRuntimeOwnerV1 = Literal[
    "uns_stream",
    "future_model_provider",
    "future_table_runtime",
    "not_implemented",
]

_SAFE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization", "password", "secret token")

_STRATEGY_IDS: set[str] = {
    "by_title",
    "by_character",
    "by_page",
    "layout_aware",
    "similarity",
    "contextual",
    "table_aware",
    "table_merging",
    "semantic_section",
    "model_contextual",
    "image_or_table_description_aware",
}
_READINESS_VALUES = {"runtime_ready", "contract_only", "deferred", "blocked"}
_DEPENDENCY_CLASS_VALUES = {
    "none",
    "rule_based",
    "embedding_required",
    "model_required",
    "table_semantics_required",
    "image_or_table_description_required",
    "unknown",
}
_RISK_LEVEL_VALUES = {"low", "medium", "high", "blocked"}
_CATEGORY_VALUES = {
    "rule_based",
    "similarity_based",
    "model_based",
    "table_based",
    "description_aware",
    "reserved",
}
_RUNTIME_OWNER_VALUES = {
    "uns_stream",
    "future_model_provider",
    "future_table_runtime",
    "not_implemented",
}
_SUPPORTED_INPUT_ARTIFACT_KINDS = {
    "partition_elements",
    "cleaned_elements",
    "text_documents",
    "table_layout_candidate",
}
_REQUIRED_RUNTIME_READY_IDS = {"by_title", "by_character", "by_page", "layout_aware"}
_REQUIRED_DEFERRED_IDS = _STRATEGY_IDS - _REQUIRED_RUNTIME_READY_IDS
_PRE_G08_STRATEGY_IDS = _STRATEGY_IDS - {"layout_aware"}
_COMPATIBLE_STRATEGY_INVENTORIES = {
    frozenset(_PRE_G08_STRATEGY_IDS),
    frozenset(_STRATEGY_IDS),
}


class ChunkingStrategyCapabilityV1(TypedDict):
    schema_version: Literal[1]
    strategy_id: ChunkingStrategyIdV1
    display_name: str
    category: ChunkingStrategyCategoryV1
    readiness: ChunkingStrategyReadinessV1
    dependency_class: ChunkingStrategyDependencyClassV1
    risk_level: ChunkingStrategyRiskLevelV1
    runtime_owner: ChunkingStrategyRuntimeOwnerV1
    implemented: bool
    runtime_ready: bool
    deterministic: bool
    side_effect_free: bool
    network_required: bool
    model_required: bool
    embedding_required: bool
    table_semantics_required: bool
    image_or_table_description_required: bool
    supports_partition_elements: bool
    supports_cleaned_elements: bool
    supports_text_documents: bool
    supports_page_metadata: bool
    supports_title_metadata: bool
    supports_overlap: bool
    output_artifact_kind: Literal["chunks"]
    deferred_reason: str | None
    metadata: NotRequired[dict[str, Any]]


class ChunkingStrategyPlacementRuleV1(TypedDict):
    schema_version: Literal[1]
    strategy_id: ChunkingStrategyIdV1
    module_id: Literal["chunker"]
    allowed_after: list[str]
    allowed_before: list[str]
    must_be_after_if_present: list[str]
    must_be_before_if_present: list[str]
    forbidden_after: list[str]
    forbidden_before: list[str]
    requires_input_artifact_kinds: list[str]
    produces_artifact_kind: Literal["chunks"]
    metadata: NotRequired[dict[str, Any]]


class ChunkingStrategyRegistryEntryV1(TypedDict):
    schema_version: Literal[1]
    strategy_id: ChunkingStrategyIdV1
    capability: ChunkingStrategyCapabilityV1
    placement: ChunkingStrategyPlacementRuleV1
    config_schema_version: int
    metadata: NotRequired[dict[str, Any]]


class ChunkingStrategyRegistryV1(TypedDict):
    schema_version: Literal[1]
    registry_id: str
    module_id: Literal["chunker"]
    entries: list[ChunkingStrategyRegistryEntryV1]
    default_strategy_id: ChunkingStrategyIdV1
    runtime_ready_strategy_ids: list[ChunkingStrategyIdV1]
    deferred_strategy_ids: list[ChunkingStrategyIdV1]
    registry_sha256: str
    metadata: NotRequired[dict[str, Any]]


class ChunkingStrategyResolutionRequestV1(TypedDict):
    schema_version: Literal[1]
    request_id: str
    requested_strategy_id: str
    input_artifact_kind: str
    require_runtime_ready: bool
    allow_model_required: bool
    allow_network_required: bool
    allow_embedding_required: bool
    metadata: NotRequired[dict[str, Any]]


class ChunkingStrategyResolutionResultV1(TypedDict):
    schema_version: Literal[1]
    request_id: str
    requested_strategy_id: str
    resolved_strategy_id: ChunkingStrategyIdV1 | None
    ok: bool
    runtime_ready: bool
    reason_code: str | None
    message: str
    capability: ChunkingStrategyCapabilityV1 | None
    placement: ChunkingStrategyPlacementRuleV1 | None
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


class ChunkingStrategyRegistryVerificationV1(TypedDict):
    schema_version: Literal[1]
    registry_id: str
    ok: bool
    registry_hash_ok: bool
    unique_strategy_ids: bool
    runtime_ready_set_ok: bool
    deferred_set_ok: bool
    placement_rules_ok: bool
    capability_flags_ok: bool
    warnings: list[str]
    errors: list[str]
    metadata: NotRequired[dict[str, Any]]


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if any(marker in str(key).lower() for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Chunking strategy registry field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Chunking strategy registry field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Chunking strategy registry field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Chunking strategy registry field '{key}' must be an integer")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Chunking strategy registry field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Chunking strategy registry field '{key}' must be a list")
    result: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Chunking strategy registry field '{key}' entries must be objects")
        result.append(cast("Mapping[str, object]", item))
    return result


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Chunking strategy registry field '{key}' must be a list")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise TypeError(f"Chunking strategy registry field '{key}' entries must be strings")
        if not item.strip():
            raise ValueError(f"Chunking strategy registry field '{key}' entries must be non-empty")
        result.append(item)
    return result


def _validate_metadata(
    payload: Mapping[str, object], *, key: str = "metadata"
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Chunking strategy registry field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(
            f"Chunking strategy registry field '{key}' must not contain secret-like data"
        )
    return metadata


def _validate_safe_id(value: str, *, field_name: str) -> str:
    if not _SAFE_ID_PATTERN.fullmatch(value):
        raise ValueError(f"Chunking strategy registry field '{field_name}' must be path-safe")
    return value


def _validate_sha256(value: str, *, field_name: str) -> str:
    if not _SHA256_PATTERN.fullmatch(value):
        raise ValueError(
            f"Chunking strategy registry field '{field_name}' must be lowercase sha256"
        )
    return value


def _validate_unique_ids(values: Sequence[str], *, field_name: str) -> None:
    if len(values) != len(set(values)):
        raise ValueError(
            f"Chunking strategy registry field '{field_name}' must not contain duplicates"
        )


def _validate_strategy_id(value: object, *, field_name: str) -> ChunkingStrategyIdV1:
    if value not in _STRATEGY_IDS:
        raise ValueError(f"Chunking strategy registry field '{field_name}' must be supported")
    return cast("ChunkingStrategyIdV1", value)


def validate_chunking_strategy_capability_v1(
    payload: Mapping[str, object],
) -> ChunkingStrategyCapabilityV1:
    if payload.get("schema_version") != CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking strategy capability schema_version must be 1")
    strategy_id = _validate_strategy_id(payload.get("strategy_id"), field_name="strategy_id")
    category = payload.get("category")
    readiness = payload.get("readiness")
    dependency_class = payload.get("dependency_class")
    risk_level = payload.get("risk_level")
    runtime_owner = payload.get("runtime_owner")
    if category not in _CATEGORY_VALUES:
        raise ValueError("Chunking strategy capability category must be supported")
    if readiness not in _READINESS_VALUES:
        raise ValueError("Chunking strategy capability readiness must be supported")
    if dependency_class not in _DEPENDENCY_CLASS_VALUES:
        raise ValueError("Chunking strategy capability dependency_class must be supported")
    if risk_level not in _RISK_LEVEL_VALUES:
        raise ValueError("Chunking strategy capability risk_level must be supported")
    if runtime_owner not in _RUNTIME_OWNER_VALUES:
        raise ValueError("Chunking strategy capability runtime_owner must be supported")
    output_artifact_kind = payload.get("output_artifact_kind")
    if output_artifact_kind != "chunks":
        raise ValueError("Chunking strategy capability output_artifact_kind must be chunks")
    capability: ChunkingStrategyCapabilityV1 = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "strategy_id": strategy_id,
        "display_name": _require_str(payload, "display_name"),
        "category": cast("ChunkingStrategyCategoryV1", category),
        "readiness": cast("ChunkingStrategyReadinessV1", readiness),
        "dependency_class": cast("ChunkingStrategyDependencyClassV1", dependency_class),
        "risk_level": cast("ChunkingStrategyRiskLevelV1", risk_level),
        "runtime_owner": cast("ChunkingStrategyRuntimeOwnerV1", runtime_owner),
        "implemented": _require_bool(payload, "implemented"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "deterministic": _require_bool(payload, "deterministic"),
        "side_effect_free": _require_bool(payload, "side_effect_free"),
        "network_required": _require_bool(payload, "network_required"),
        "model_required": _require_bool(payload, "model_required"),
        "embedding_required": _require_bool(payload, "embedding_required"),
        "table_semantics_required": _require_bool(payload, "table_semantics_required"),
        "image_or_table_description_required": _require_bool(
            payload, "image_or_table_description_required"
        ),
        "supports_partition_elements": _require_bool(payload, "supports_partition_elements"),
        "supports_cleaned_elements": _require_bool(payload, "supports_cleaned_elements"),
        "supports_text_documents": _require_bool(payload, "supports_text_documents"),
        "supports_page_metadata": _require_bool(payload, "supports_page_metadata"),
        "supports_title_metadata": _require_bool(payload, "supports_title_metadata"),
        "supports_overlap": _require_bool(payload, "supports_overlap"),
        "output_artifact_kind": "chunks",
        "deferred_reason": _require_optional_str(payload, "deferred_reason"),
    }
    if capability["runtime_ready"] and capability["readiness"] != "runtime_ready":
        raise ValueError("Runtime-ready capability must declare readiness=runtime_ready")
    if capability["implemented"] and capability["runtime_ready"] is not True:
        raise ValueError("Implemented capability must be runtime_ready")
    if strategy_id in _REQUIRED_RUNTIME_READY_IDS:
        if not capability["implemented"] or not capability["runtime_ready"]:
            raise ValueError("Implemented rule-based strategies must be runtime-ready")
        if capability["network_required"] or capability["model_required"]:
            raise ValueError(
                "Runtime-ready rule-based strategies must not require network or model"
            )
        if capability["embedding_required"]:
            raise ValueError(
                "Runtime-ready rule-based strategies must not require embedding providers"
            )
    if strategy_id in _REQUIRED_DEFERRED_IDS:
        if capability["implemented"] or capability["runtime_ready"]:
            raise ValueError("Deferred strategies must not be implemented or runtime-ready")
        if capability["deferred_reason"] is None:
            raise ValueError("Deferred strategies must include a deferred_reason")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        capability["metadata"] = metadata
    return capability


def validate_chunking_strategy_placement_rule_v1(
    payload: Mapping[str, object],
) -> ChunkingStrategyPlacementRuleV1:
    if payload.get("schema_version") != CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking strategy placement rule schema_version must be 1")
    strategy_id = _validate_strategy_id(payload.get("strategy_id"), field_name="strategy_id")
    module_id = payload.get("module_id")
    produces_artifact_kind = payload.get("produces_artifact_kind")
    if module_id != "chunker":
        raise ValueError("Chunking strategy placement rule module_id must be chunker")
    if produces_artifact_kind != "chunks":
        raise ValueError("Chunking strategy placement rule must produce chunks")
    placement: ChunkingStrategyPlacementRuleV1 = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "strategy_id": strategy_id,
        "module_id": "chunker",
        "allowed_after": _require_str_list(payload, "allowed_after"),
        "allowed_before": _require_str_list(payload, "allowed_before"),
        "must_be_after_if_present": _require_str_list(payload, "must_be_after_if_present"),
        "must_be_before_if_present": _require_str_list(payload, "must_be_before_if_present"),
        "forbidden_after": _require_str_list(payload, "forbidden_after"),
        "forbidden_before": _require_str_list(payload, "forbidden_before"),
        "requires_input_artifact_kinds": _require_str_list(
            payload, "requires_input_artifact_kinds"
        ),
        "produces_artifact_kind": "chunks",
    }
    for field_name in (
        "allowed_after",
        "allowed_before",
        "must_be_after_if_present",
        "must_be_before_if_present",
        "forbidden_after",
        "forbidden_before",
        "requires_input_artifact_kinds",
    ):
        _validate_unique_ids(placement[field_name], field_name=field_name)
    if set(placement["allowed_after"]) & set(placement["forbidden_after"]):
        raise ValueError("Chunking strategy placement rule after-constraints conflict")
    if set(placement["allowed_before"]) & set(placement["forbidden_before"]):
        raise ValueError("Chunking strategy placement rule before-constraints conflict")
    unsupported_input_kinds = (
        set(placement["requires_input_artifact_kinds"]) - _SUPPORTED_INPUT_ARTIFACT_KINDS
    )
    if unsupported_input_kinds:
        raise ValueError("Chunking strategy placement rule input artifact kinds are unsupported")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        placement["metadata"] = metadata
    return placement


def validate_chunking_strategy_registry_entry_v1(
    payload: Mapping[str, object],
) -> ChunkingStrategyRegistryEntryV1:
    if payload.get("schema_version") != CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking strategy registry entry schema_version must be 1")
    strategy_id = _validate_strategy_id(payload.get("strategy_id"), field_name="strategy_id")
    capability = validate_chunking_strategy_capability_v1(_require_mapping(payload, "capability"))
    placement = validate_chunking_strategy_placement_rule_v1(_require_mapping(payload, "placement"))
    entry: ChunkingStrategyRegistryEntryV1 = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "strategy_id": strategy_id,
        "capability": capability,
        "placement": placement,
        "config_schema_version": _require_int(payload, "config_schema_version"),
    }
    if entry["config_schema_version"] < 1:
        raise ValueError("Chunking strategy registry entry config_schema_version must be >= 1")
    if capability["strategy_id"] != strategy_id or placement["strategy_id"] != strategy_id:
        raise ValueError("Chunking strategy registry entry strategy IDs must agree")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        entry["metadata"] = metadata
    return entry


def validate_chunking_strategy_registry_v1(
    payload: Mapping[str, object],
) -> ChunkingStrategyRegistryV1:
    if payload.get("schema_version") != CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking strategy registry schema_version must be 1")
    default_strategy_id = _validate_strategy_id(
        payload.get("default_strategy_id"), field_name="default_strategy_id"
    )
    module_id = payload.get("module_id")
    if module_id != "chunker":
        raise ValueError("Chunking strategy registry module_id must be chunker")
    entries = [
        validate_chunking_strategy_registry_entry_v1(item)
        for item in _require_mapping_list(payload, "entries")
    ]
    entry_ids = [entry["strategy_id"] for entry in entries]
    _validate_unique_ids(entry_ids, field_name="entries")
    if frozenset(entry_ids) not in _COMPATIBLE_STRATEGY_INVENTORIES:
        raise ValueError(
            "Chunking strategy registry must include one compatible strategy inventory exactly once"
        )
    runtime_ready_strategy_ids = [
        _validate_strategy_id(item, field_name="runtime_ready_strategy_ids")
        for item in _require_str_list(payload, "runtime_ready_strategy_ids")
    ]
    deferred_strategy_ids = [
        _validate_strategy_id(item, field_name="deferred_strategy_ids")
        for item in _require_str_list(payload, "deferred_strategy_ids")
    ]
    _validate_unique_ids(runtime_ready_strategy_ids, field_name="runtime_ready_strategy_ids")
    _validate_unique_ids(deferred_strategy_ids, field_name="deferred_strategy_ids")
    runtime_ready_strategy_ids_v1 = cast("list[ChunkingStrategyIdV1]", runtime_ready_strategy_ids)
    deferred_strategy_ids_v1 = cast("list[ChunkingStrategyIdV1]", deferred_strategy_ids)
    registry: ChunkingStrategyRegistryV1 = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": _validate_safe_id(
            _require_str(payload, "registry_id"), field_name="registry_id"
        ),
        "module_id": "chunker",
        "entries": entries,
        "default_strategy_id": default_strategy_id,
        "runtime_ready_strategy_ids": runtime_ready_strategy_ids_v1,
        "deferred_strategy_ids": deferred_strategy_ids_v1,
        "registry_sha256": _validate_sha256(
            _require_str(payload, "registry_sha256"), field_name="registry_sha256"
        ),
    }
    runtime_ready_from_entries = sorted(
        entry["strategy_id"]
        for entry in entries
        if entry["capability"]["runtime_ready"] and entry["capability"]["implemented"]
    )
    deferred_from_entries = sorted(
        entry["strategy_id"]
        for entry in entries
        if entry["capability"]["implemented"] is False
        and entry["capability"]["runtime_ready"] is False
        and entry["capability"]["readiness"] in {"deferred", "contract_only", "blocked"}
    )
    if sorted(runtime_ready_strategy_ids) != runtime_ready_from_entries:
        raise ValueError(
            "Chunking strategy registry runtime_ready_strategy_ids do not match entries"
        )
    if sorted(deferred_strategy_ids) != deferred_from_entries:
        raise ValueError("Chunking strategy registry deferred_strategy_ids do not match entries")
    if default_strategy_id not in runtime_ready_strategy_ids:
        raise ValueError("Chunking strategy registry default_strategy_id must be runtime-ready")
    metadata = _validate_metadata(payload)
    if metadata is not None:
        registry["metadata"] = metadata
    return registry


def validate_chunking_strategy_resolution_request_v1(
    payload: Mapping[str, object],
) -> ChunkingStrategyResolutionRequestV1:
    if payload.get("schema_version") != CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking strategy resolution request schema_version must be 1")
    request: ChunkingStrategyResolutionRequestV1 = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "request_id": _validate_safe_id(
            _require_str(payload, "request_id"), field_name="request_id"
        ),
        "requested_strategy_id": _require_str(payload, "requested_strategy_id"),
        "input_artifact_kind": _require_str(payload, "input_artifact_kind"),
        "require_runtime_ready": _require_bool(payload, "require_runtime_ready"),
        "allow_model_required": _require_bool(payload, "allow_model_required"),
        "allow_network_required": _require_bool(payload, "allow_network_required"),
        "allow_embedding_required": _require_bool(payload, "allow_embedding_required"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        request["metadata"] = metadata
    return request


def validate_chunking_strategy_resolution_result_v1(
    payload: Mapping[str, object],
) -> ChunkingStrategyResolutionResultV1:
    if payload.get("schema_version") != CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking strategy resolution result schema_version must be 1")
    resolved_strategy_id_obj = payload.get("resolved_strategy_id")
    resolved_strategy_id = (
        None
        if resolved_strategy_id_obj is None
        else _validate_strategy_id(resolved_strategy_id_obj, field_name="resolved_strategy_id")
    )
    capability_value = payload.get("capability")
    placement_value = payload.get("placement")
    result: ChunkingStrategyResolutionResultV1 = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "request_id": _validate_safe_id(
            _require_str(payload, "request_id"), field_name="request_id"
        ),
        "requested_strategy_id": _require_str(payload, "requested_strategy_id"),
        "resolved_strategy_id": resolved_strategy_id,
        "ok": _require_bool(payload, "ok"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "reason_code": _require_optional_str(payload, "reason_code"),
        "message": _require_str(payload, "message"),
        "capability": (
            None
            if capability_value is None
            else validate_chunking_strategy_capability_v1(_require_mapping(payload, "capability"))
        ),
        "placement": (
            None
            if placement_value is None
            else validate_chunking_strategy_placement_rule_v1(
                _require_mapping(payload, "placement")
            )
        ),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    if result["ok"] and result["resolved_strategy_id"] is None:
        raise ValueError(
            "Successful chunking strategy resolution must include resolved_strategy_id"
        )
    if result["ok"] and (result["capability"] is None or result["placement"] is None):
        raise ValueError(
            "Successful chunking strategy resolution must include capability and placement"
        )
    metadata = _validate_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_chunking_strategy_registry_verification_v1(
    payload: Mapping[str, object],
) -> ChunkingStrategyRegistryVerificationV1:
    if payload.get("schema_version") != CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking strategy registry verification schema_version must be 1")
    verification: ChunkingStrategyRegistryVerificationV1 = {
        "schema_version": CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,
        "registry_id": _validate_safe_id(
            _require_str(payload, "registry_id"), field_name="registry_id"
        ),
        "ok": _require_bool(payload, "ok"),
        "registry_hash_ok": _require_bool(payload, "registry_hash_ok"),
        "unique_strategy_ids": _require_bool(payload, "unique_strategy_ids"),
        "runtime_ready_set_ok": _require_bool(payload, "runtime_ready_set_ok"),
        "deferred_set_ok": _require_bool(payload, "deferred_set_ok"),
        "placement_rules_ok": _require_bool(payload, "placement_rules_ok"),
        "capability_flags_ok": _require_bool(payload, "capability_flags_ok"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    metadata = _validate_metadata(payload)
    if metadata is not None:
        verification["metadata"] = metadata
    return verification


__all__ = [
    "CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION",
    "ChunkingStrategyIdV1",
    "ChunkingStrategyReadinessV1",
    "ChunkingStrategyDependencyClassV1",
    "ChunkingStrategyRiskLevelV1",
    "ChunkingStrategyCategoryV1",
    "ChunkingStrategyRuntimeOwnerV1",
    "ChunkingStrategyCapabilityV1",
    "ChunkingStrategyPlacementRuleV1",
    "ChunkingStrategyRegistryEntryV1",
    "ChunkingStrategyRegistryV1",
    "ChunkingStrategyResolutionRequestV1",
    "ChunkingStrategyResolutionResultV1",
    "ChunkingStrategyRegistryVerificationV1",
    "validate_chunking_strategy_capability_v1",
    "validate_chunking_strategy_placement_rule_v1",
    "validate_chunking_strategy_registry_entry_v1",
    "validate_chunking_strategy_registry_v1",
    "validate_chunking_strategy_resolution_request_v1",
    "validate_chunking_strategy_resolution_result_v1",
    "validate_chunking_strategy_registry_verification_v1",
]
