from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

CHUNKING_STRATEGY_CONTRACT_SCHEMA_VERSION: Literal[1] = 1


class ChunkingStrategyPolicyV1(TypedDict):
    schema_version: Literal[1]
    strategy_id: str
    first_batch_allowed: bool
    currently_implemented: bool
    requires_model: bool
    requires_embedding: bool
    requires_similarity_scoring: bool
    deferral_reason: str | None
    notes: NotRequired[dict[str, Any]]


def _policy(
    *,
    strategy_id: str,
    first_batch_allowed: bool,
    currently_implemented: bool,
    requires_model: bool,
    requires_embedding: bool,
    requires_similarity_scoring: bool,
    deferral_reason: str | None,
    notes: dict[str, Any] | None = None,
) -> ChunkingStrategyPolicyV1:
    policy: ChunkingStrategyPolicyV1 = {
        "schema_version": CHUNKING_STRATEGY_CONTRACT_SCHEMA_VERSION,
        "strategy_id": strategy_id,
        "first_batch_allowed": first_batch_allowed,
        "currently_implemented": currently_implemented,
        "requires_model": requires_model,
        "requires_embedding": requires_embedding,
        "requires_similarity_scoring": requires_similarity_scoring,
        "deferral_reason": deferral_reason,
    }
    if notes is not None:
        policy["notes"] = notes
    return policy


_DEFAULT_CHUNKING_STRATEGY_POLICIES_V1: dict[str, ChunkingStrategyPolicyV1] = {
    "by_title": _policy(
        strategy_id="by_title",
        first_batch_allowed=True,
        currently_implemented=True,
        requires_model=False,
        requires_embedding=False,
        requires_similarity_scoring=False,
        deferral_reason=None,
        notes={"implemented_in": "UNS2-S2"},
    ),
    "by_character": _policy(
        strategy_id="by_character",
        first_batch_allowed=True,
        currently_implemented=True,
        requires_model=False,
        requires_embedding=False,
        requires_similarity_scoring=False,
        deferral_reason=None,
        notes={"implemented_in": "UNS2-S2"},
    ),
    "by_page": _policy(
        strategy_id="by_page",
        first_batch_allowed=True,
        currently_implemented=True,
        requires_model=False,
        requires_embedding=False,
        requires_similarity_scoring=False,
        deferral_reason=None,
        notes={"implemented_in": "UNS2-S2"},
    ),
    "similarity": _policy(
        strategy_id="similarity",
        first_batch_allowed=False,
        currently_implemented=False,
        requires_model=False,
        requires_embedding=False,
        requires_similarity_scoring=True,
        deferral_reason=("similarity scoring mechanism is not defined for UNS2 base runtime"),
    ),
    "contextual_chunker": _policy(
        strategy_id="contextual_chunker",
        first_batch_allowed=False,
        currently_implemented=False,
        requires_model=True,
        requires_embedding=False,
        requires_similarity_scoring=False,
        deferral_reason="contextual chunking depends on model/prompt/fallback design",
    ),
    "table_merging": _policy(
        strategy_id="table_merging",
        first_batch_allowed=False,
        currently_implemented=False,
        requires_model=True,
        requires_embedding=False,
        requires_similarity_scoring=False,
        deferral_reason=(
            "table merging depends on model/table semantics and is deferred to "
            "enrichment/table phase"
        ),
    ),
}


def validate_chunking_strategy_policy_v1(
    payload: Mapping[str, object],
) -> ChunkingStrategyPolicyV1:
    schema_version = payload.get("schema_version")
    if schema_version != CHUNKING_STRATEGY_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking strategy policy schema_version must be 1")

    def _require_str(key: str) -> str:
        value = payload.get(key)
        if not isinstance(value, str):
            raise TypeError(f"Chunking strategy policy field '{key}' must be a string")
        return value

    def _require_bool(key: str) -> bool:
        value = payload.get(key)
        if not isinstance(value, bool):
            raise TypeError(f"Chunking strategy policy field '{key}' must be a boolean")
        return value

    deferral_reason_obj = payload.get("deferral_reason")
    if deferral_reason_obj is not None and not isinstance(deferral_reason_obj, str):
        raise TypeError("Chunking strategy policy field 'deferral_reason' must be a string or null")
    policy: ChunkingStrategyPolicyV1 = {
        "schema_version": CHUNKING_STRATEGY_CONTRACT_SCHEMA_VERSION,
        "strategy_id": _require_str("strategy_id"),
        "first_batch_allowed": _require_bool("first_batch_allowed"),
        "currently_implemented": _require_bool("currently_implemented"),
        "requires_model": _require_bool("requires_model"),
        "requires_embedding": _require_bool("requires_embedding"),
        "requires_similarity_scoring": _require_bool("requires_similarity_scoring"),
        "deferral_reason": deferral_reason_obj,
    }
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Chunking strategy policy field 'notes' must be an object or null")
        policy["notes"] = dict(cast("Mapping[str, Any]", notes))
    return policy


def default_chunking_strategy_policy_registry_v1() -> dict[str, ChunkingStrategyPolicyV1]:
    return {
        strategy_id: validate_chunking_strategy_policy_v1(policy)
        for strategy_id, policy in _DEFAULT_CHUNKING_STRATEGY_POLICIES_V1.items()
    }
