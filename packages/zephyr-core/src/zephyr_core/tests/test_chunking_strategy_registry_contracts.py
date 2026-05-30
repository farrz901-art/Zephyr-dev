from __future__ import annotations

from copy import deepcopy

import pytest

from uns_stream.chunking.strategy_registry import default_chunking_strategy_registry_v1
from zephyr_core.contracts.v2 import (
    validate_chunking_strategy_registry_v1,
    validate_chunking_strategy_resolution_request_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_chunking_strategy_registry_contracts_accept_default_registry() -> None:
    registry = default_chunking_strategy_registry_v1()
    validated = validate_chunking_strategy_registry_v1(registry)

    assert validated["default_strategy_id"] == "by_character"
    assert validated["runtime_ready_strategy_ids"] == ["by_title", "by_character", "by_page"]
    assert "similarity" in validated["deferred_strategy_ids"]
    assert len(validated["entries"]) == 10


def test_chunking_strategy_registry_contracts_reject_duplicate_ids() -> None:
    registry = deepcopy(default_chunking_strategy_registry_v1())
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
