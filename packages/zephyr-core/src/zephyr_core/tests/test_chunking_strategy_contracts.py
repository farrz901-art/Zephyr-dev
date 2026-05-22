from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    ChunkingStrategyPolicyV1,
    default_chunking_strategy_policy_registry_v1,
    validate_chunking_strategy_policy_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _policy_payload() -> ChunkingStrategyPolicyV1:
    return {
        "schema_version": 1,
        "strategy_id": "by_title",
        "first_batch_allowed": True,
        "currently_implemented": False,
        "requires_model": False,
        "requires_embedding": False,
        "requires_similarity_scoring": False,
        "deferral_reason": None,
        "notes": {"phase": "UNS2-S0/S1"},
    }


def test_chunking_strategy_policy_round_trips() -> None:
    payload = _policy_payload()
    restored = validate_chunking_strategy_policy_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_first_batch_strategies_declared_but_not_implemented() -> None:
    registry = default_chunking_strategy_policy_registry_v1()
    for strategy_id in ("by_title", "by_character", "by_page"):
        policy = registry[strategy_id]
        assert policy["first_batch_allowed"] is True
        assert policy["currently_implemented"] is False


def test_deferred_similarity_and_contextual_strategies_have_reasons() -> None:
    registry = default_chunking_strategy_policy_registry_v1()

    assert registry["similarity"]["first_batch_allowed"] is False
    assert "similarity scoring mechanism" in (registry["similarity"]["deferral_reason"] or "")
    assert registry["contextual_chunker"]["requires_model"] is True
    assert "model/prompt/fallback" in (registry["contextual_chunker"]["deferral_reason"] or "")


def test_table_merging_is_deferred() -> None:
    registry = default_chunking_strategy_policy_registry_v1()
    assert registry["table_merging"]["first_batch_allowed"] is False
    assert registry["table_merging"]["currently_implemented"] is False
    assert "table" in (registry["table_merging"]["deferral_reason"] or "")
