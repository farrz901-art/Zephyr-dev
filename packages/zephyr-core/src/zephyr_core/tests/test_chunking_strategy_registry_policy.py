from __future__ import annotations

from copy import deepcopy
from typing import Any, cast

import pytest

from uns_stream.chunking.strategy_registry import default_chunking_strategy_registry_v1
from zephyr_core.contracts.v2 import (
    build_chunking_strategy_registry_sha256_v1,
    list_deferred_chunking_strategies_v1,
    list_runtime_ready_chunking_strategies_v1,
    resolve_chunking_strategy_v1,
    verify_chunking_strategy_registry_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_chunking_strategy_registry_policy_verifies_and_lists_strategies() -> None:
    registry = default_chunking_strategy_registry_v1()
    verification = verify_chunking_strategy_registry_v1(registry=registry)

    assert verification["ok"] is True
    assert verification["registry_hash_ok"] is True
    assert list_runtime_ready_chunking_strategies_v1(registry=registry) == [
        "by_title",
        "by_character",
        "by_page",
    ]
    assert list_deferred_chunking_strategies_v1(registry=registry) == [
        "similarity",
        "contextual",
        "table_aware",
        "table_merging",
        "semantic_section",
        "model_contextual",
        "image_or_table_description_aware",
    ]


@pytest.mark.parametrize(
    ("strategy_id", "input_artifact_kind"),
    [
        ("by_title", "partition_elements"),
        ("by_character", "text_documents"),
        ("by_page", "cleaned_elements"),
    ],
)
def test_chunking_strategy_registry_policy_resolves_runtime_ready_strategies(
    strategy_id: str,
    input_artifact_kind: str,
) -> None:
    registry = default_chunking_strategy_registry_v1()
    result = resolve_chunking_strategy_v1(
        registry=registry,
        request={
            "schema_version": 1,
            "request_id": f"request_{strategy_id}",
            "requested_strategy_id": strategy_id,
            "input_artifact_kind": input_artifact_kind,
            "require_runtime_ready": True,
            "allow_model_required": False,
            "allow_network_required": False,
            "allow_embedding_required": False,
        },
    )

    assert result["ok"] is True
    assert result["runtime_ready"] is True
    assert result["resolved_strategy_id"] == strategy_id
    assert result["reason_code"] == "ok"


@pytest.mark.parametrize("strategy_id", ["similarity", "contextual", "table_merging"])
def test_chunking_strategy_registry_policy_rejects_deferred_runtime_requests(
    strategy_id: str,
) -> None:
    registry = default_chunking_strategy_registry_v1()
    result = resolve_chunking_strategy_v1(
        registry=registry,
        request={
            "schema_version": 1,
            "request_id": f"request_{strategy_id}",
            "requested_strategy_id": strategy_id,
            "input_artifact_kind": "partition_elements",
            "require_runtime_ready": True,
            "allow_model_required": True,
            "allow_network_required": True,
            "allow_embedding_required": True,
        },
    )

    assert result["ok"] is False
    assert result["reason_code"] in {"strategy_deferred", "strategy_not_runtime_ready"}


def test_chunking_strategy_registry_policy_enforces_model_embedding_and_network_gates() -> None:
    registry = default_chunking_strategy_registry_v1()
    model_result = resolve_chunking_strategy_v1(
        registry=registry,
        request={
            "schema_version": 1,
            "request_id": "request_contextual",
            "requested_strategy_id": "contextual",
            "input_artifact_kind": "partition_elements",
            "require_runtime_ready": False,
            "allow_model_required": False,
            "allow_network_required": False,
            "allow_embedding_required": True,
        },
    )
    embedding_result = resolve_chunking_strategy_v1(
        registry=registry,
        request={
            "schema_version": 1,
            "request_id": "request_similarity",
            "requested_strategy_id": "similarity",
            "input_artifact_kind": "partition_elements",
            "require_runtime_ready": False,
            "allow_model_required": True,
            "allow_network_required": False,
            "allow_embedding_required": False,
        },
    )

    network_registry = cast("dict[str, Any]", deepcopy(registry))
    similarity_entry = next(
        entry for entry in network_registry["entries"] if entry["strategy_id"] == "similarity"
    )
    similarity_entry["capability"]["network_required"] = True
    similarity_entry["capability"]["embedding_required"] = False
    similarity_entry["capability"]["dependency_class"] = "unknown"
    network_registry["registry_sha256"] = "0" * 64

    network_registry["registry_sha256"] = build_chunking_strategy_registry_sha256_v1(
        registry=cast("Any", network_registry)
    )
    network_result = resolve_chunking_strategy_v1(
        registry=cast("Any", network_registry),
        request={
            "schema_version": 1,
            "request_id": "request_similarity_network",
            "requested_strategy_id": "similarity",
            "input_artifact_kind": "partition_elements",
            "require_runtime_ready": False,
            "allow_model_required": True,
            "allow_network_required": False,
            "allow_embedding_required": True,
        },
    )

    assert model_result["reason_code"] == "model_required_not_allowed"
    assert embedding_result["reason_code"] == "embedding_required_not_allowed"
    assert network_result["reason_code"] == "network_required_not_allowed"


def test_chunking_strategy_registry_policy_rejects_unsupported_input_kind() -> None:
    registry = default_chunking_strategy_registry_v1()
    result = resolve_chunking_strategy_v1(
        registry=registry,
        request={
            "schema_version": 1,
            "request_id": "request_bad_input",
            "requested_strategy_id": "by_character",
            "input_artifact_kind": "embedded_chunks",
            "require_runtime_ready": True,
            "allow_model_required": False,
            "allow_network_required": False,
            "allow_embedding_required": False,
        },
    )

    assert result["ok"] is False
    assert result["reason_code"] == "unsupported_input_artifact_kind"
