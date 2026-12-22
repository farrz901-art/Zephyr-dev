from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

DESTINATION_RUNTIME_CONTRACT_SCHEMA_VERSION: Literal[1] = 1


class DestinationRuntimeContractV1(TypedDict):
    schema_version: Literal[1]
    destination_id: str
    display_name: str
    currently_implemented: bool
    runtime_ready: bool
    requires_network: bool
    requires_credentials: bool
    deterministic: bool
    notes: NotRequired[dict[str, Any]]


def _runtime_contract(
    *,
    destination_id: str,
    display_name: str,
    currently_implemented: bool,
    runtime_ready: bool,
    requires_network: bool,
    requires_credentials: bool,
    deterministic: bool,
    notes: dict[str, Any] | None = None,
) -> DestinationRuntimeContractV1:
    contract: DestinationRuntimeContractV1 = {
        "schema_version": DESTINATION_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "destination_id": destination_id,
        "display_name": display_name,
        "currently_implemented": currently_implemented,
        "runtime_ready": runtime_ready,
        "requires_network": requires_network,
        "requires_credentials": requires_credentials,
        "deterministic": deterministic,
    }
    if notes is not None:
        contract["notes"] = notes
    return contract


_DEFAULT_DESTINATION_RUNTIME_CONTRACTS_V1: dict[str, DestinationRuntimeContractV1] = {
    "filesystem": _runtime_contract(
        destination_id="filesystem",
        display_name="Filesystem Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=False,
        requires_credentials=False,
        deterministic=True,
    ),
    "s3": _runtime_contract(
        destination_id="s3",
        display_name="S3 Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=True,
        requires_credentials=True,
        deterministic=False,
    ),
    "kafka": _runtime_contract(
        destination_id="kafka",
        display_name="Kafka Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=True,
        requires_credentials=False,
        deterministic=False,
    ),
    "webhook": _runtime_contract(
        destination_id="webhook",
        display_name="Webhook Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=True,
        requires_credentials=False,
        deterministic=False,
    ),
    "opensearch": _runtime_contract(
        destination_id="opensearch",
        display_name="OpenSearch Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=True,
        requires_credentials=False,
        deterministic=False,
    ),
    "loki": _runtime_contract(
        destination_id="loki",
        display_name="Loki Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=True,
        requires_credentials=False,
        deterministic=False,
    ),
    "sqlite": _runtime_contract(
        destination_id="sqlite",
        display_name="SQLite Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=False,
        requires_credentials=False,
        deterministic=False,
    ),
    "clickhouse": _runtime_contract(
        destination_id="clickhouse",
        display_name="ClickHouse Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=True,
        requires_credentials=False,
        deterministic=False,
    ),
    "mongodb": _runtime_contract(
        destination_id="mongodb",
        display_name="MongoDB Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=True,
        requires_credentials=False,
        deterministic=False,
    ),
    "weaviate": _runtime_contract(
        destination_id="weaviate",
        display_name="Weaviate Vector Destination Runtime",
        currently_implemented=False,
        runtime_ready=False,
        requires_network=True,
        requires_credentials=True,
        deterministic=False,
        notes={
            "status": "vector_payload_contract_acceptance_only",
            "live_vector_db_runtime": "not_implemented",
        },
    ),
    "local_vector": _runtime_contract(
        destination_id="local_vector",
        display_name="Local Vector Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "status": "implemented_deterministic_local_runtime",
            "represented_by": (
                "packages/zephyr-ingest/src/zephyr_ingest/destinations/local_vector.py"
            ),
        },
    ),
    "fake_remote_vector": _runtime_contract(
        destination_id="fake_remote_vector",
        display_name="Fake Remote Vector Destination Runtime",
        currently_implemented=True,
        runtime_ready=True,
        requires_network=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "status": "implemented_fake_remote_adapter",
            "represented_by": (
                "packages/zephyr-ingest/src/zephyr_ingest/destinations/remote_vector.py"
            ),
        },
    ),
    "weaviate_compatible": _runtime_contract(
        destination_id="weaviate_compatible",
        display_name="Weaviate-Compatible Vector Destination Runtime",
        currently_implemented=True,
        runtime_ready=False,
        requires_network=True,
        requires_credentials=True,
        deterministic=False,
        notes={
            "status": "adapter_boundary_only",
            "live_enabled_default": False,
            "represented_by": (
                "packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate_compatible.py"
            ),
        },
    ),
}


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Destination runtime contract field '{key}' must be a string")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Destination runtime contract field '{key}' must be a boolean")
    return value


def validate_destination_runtime_contract_v1(
    payload: Mapping[str, object],
) -> DestinationRuntimeContractV1:
    schema_version = payload.get("schema_version")
    if schema_version != DESTINATION_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Destination runtime contract schema_version must be 1")
    contract: DestinationRuntimeContractV1 = {
        "schema_version": DESTINATION_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "destination_id": _require_str(payload, "destination_id"),
        "display_name": _require_str(payload, "display_name"),
        "currently_implemented": _require_bool(payload, "currently_implemented"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "requires_network": _require_bool(payload, "requires_network"),
        "requires_credentials": _require_bool(payload, "requires_credentials"),
        "deterministic": _require_bool(payload, "deterministic"),
    }
    if contract["runtime_ready"] and not contract["currently_implemented"]:
        raise ValueError(
            "Destination runtime contract runtime_ready=true requires currently_implemented=true"
        )
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Destination runtime contract notes must be an object")
        contract["notes"] = dict(cast("Mapping[str, Any]", notes))
    return contract


def default_destination_runtime_contract_registry_v1() -> dict[str, DestinationRuntimeContractV1]:
    return {
        destination_id: validate_destination_runtime_contract_v1(contract)
        for destination_id, contract in _DEFAULT_DESTINATION_RUNTIME_CONTRACTS_V1.items()
    }
