from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    MODULE_CONTRACT_SCHEMA_VERSION,
    ModuleIOContractV1,
    resolve_module_runtime_readiness_v1,
    summarize_runtime_readiness_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_chunker_is_runtime_ready() -> None:
    readiness = resolve_module_runtime_readiness_v1(
        module_id="chunker",
        selected=True,
        inserted_by_planner=False,
        required=True,
    )

    assert readiness["currently_implemented"] is True
    assert readiness["runtime_ready"] is True
    assert readiness["readiness_source"] == "module_runtime_registry"


@pytest.mark.parametrize("module_id", ["ner"])
def test_future_modules_are_not_runtime_ready(module_id: str) -> None:
    readiness = resolve_module_runtime_readiness_v1(
        module_id=module_id,
        selected=True,
        inserted_by_planner=False,
        required=True,
    )

    assert readiness["runtime_ready"] is False
    assert readiness["currently_implemented"] is False


def test_vector_stager_is_runtime_ready_after_s4() -> None:
    readiness = resolve_module_runtime_readiness_v1(
        module_id="vector_stager",
        selected=True,
        inserted_by_planner=False,
        required=True,
    )

    assert readiness["currently_implemented"] is True
    assert readiness["runtime_ready"] is True
    assert readiness["requires_network"] is False
    assert readiness["readiness_source"] == "module_runtime_registry"


def test_embedder_is_runtime_ready_after_s3() -> None:
    readiness = resolve_module_runtime_readiness_v1(
        module_id="embedder",
        selected=True,
        inserted_by_planner=False,
        required=True,
    )

    assert readiness["currently_implemented"] is True
    assert readiness["runtime_ready"] is True
    assert readiness["requires_model"] is False
    assert readiness["readiness_source"] == "module_runtime_registry"


def test_missing_runtime_contract_is_detected() -> None:
    fake_module: ModuleIOContractV1 = {
        "schema_version": MODULE_CONTRACT_SCHEMA_VERSION,
        "module_id": "fake_delivery_bridge",
        "display_name": "Fake Delivery Bridge",
        "module_family": "delivery",
        "accepts": ["chunks"],
        "produces": ["package_event"],
        "currently_implemented": True,
        "auto_insertable_future": False,
    }
    summary = summarize_runtime_readiness_v1(
        module_ids=["fake_delivery_bridge"],
        required_module_ids=["fake_delivery_bridge"],
        contract_path_reachable=True,
        runtime_registry={},
        io_registry={"fake_delivery_bridge": fake_module},
    )

    assert summary["ok"] is False
    assert summary["runtime_ready"] is False
    assert summary["missing_runtime_contracts"] == ["fake_delivery_bridge"]
    assert summary["module_readiness"][0]["readiness_source"] == "module_io_registry"


def test_vector_chain_is_runtime_ready_after_s4() -> None:
    summary = summarize_runtime_readiness_v1(
        module_ids=["uns_partitioner", "chunker", "embedder", "vector_stager"],
        required_module_ids=["uns_partitioner", "chunker", "embedder", "vector_stager"],
        contract_path_reachable=True,
    )

    assert summary["contract_path_reachable"] is True
    assert summary["runtime_ready"] is True
    assert summary["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert summary["unimplemented_modules"] == []
    assert summary["future_modules_required"] == []
