from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

DESTINATION_CONTRACT_SCHEMA_VERSION: Literal[1] = 1


class DestinationInputContractV1(TypedDict):
    schema_version: Literal[1]
    destination_id: str
    display_name: str
    accepts: list[str]
    preferred: list[str]
    requires_all_of: NotRequired[list[str]]
    rejects: NotRequired[list[str]]
    currently_implemented: bool
    current_runtime_notes: str
    hidden_compensation_allowed: bool
    notes: NotRequired[dict[str, Any]]


def _destination_contract(
    *,
    destination_id: str,
    display_name: str,
    accepts: list[str],
    preferred: list[str],
    currently_implemented: bool,
    current_runtime_notes: str,
    hidden_compensation_allowed: bool,
    requires_all_of: list[str] | None = None,
    rejects: list[str] | None = None,
    notes: dict[str, Any] | None = None,
) -> DestinationInputContractV1:
    contract: DestinationInputContractV1 = {
        "schema_version": DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": destination_id,
        "display_name": display_name,
        "accepts": accepts,
        "preferred": preferred,
        "currently_implemented": currently_implemented,
        "current_runtime_notes": current_runtime_notes,
        "hidden_compensation_allowed": hidden_compensation_allowed,
    }
    if requires_all_of is not None:
        contract["requires_all_of"] = requires_all_of
    if rejects is not None:
        contract["rejects"] = rejects
    if notes is not None:
        contract["notes"] = notes
    return contract


_DEFAULT_DESTINATION_INPUT_CONTRACTS_V1: dict[str, DestinationInputContractV1] = {
    "filesystem": _destination_contract(
        destination_id="filesystem",
        display_name="Filesystem Destination",
        accepts=["package_object", "artifact_bundle", "package_event", "package_document"],
        preferred=["package_object", "artifact_bundle"],
        currently_implemented=True,
        current_runtime_notes=(
            "Current runtime preserves sha-rooted artifacts and M3 human-readable run view; "
            "runtime does not yet enforce this contract as a static gate."
        ),
        hidden_compensation_allowed=False,
    ),
    "s3": _destination_contract(
        destination_id="s3",
        display_name="S3 Destination",
        accepts=["package_object", "artifact_bundle"],
        preferred=["package_object"],
        currently_implemented=True,
        current_runtime_notes="Current runtime serializes DeliveryPayloadV1 to object storage.",
        hidden_compensation_allowed=False,
    ),
    "kafka": _destination_contract(
        destination_id="kafka",
        display_name="Kafka Destination",
        accepts=["package_event", "evidence_event"],
        preferred=["package_event"],
        currently_implemented=True,
        current_runtime_notes="Current runtime serializes DeliveryPayloadV1 as one package event.",
        hidden_compensation_allowed=False,
    ),
    "webhook": _destination_contract(
        destination_id="webhook",
        display_name="Webhook Destination",
        accepts=["package_event"],
        preferred=["package_event"],
        currently_implemented=True,
        current_runtime_notes=(
            "Current runtime serializes DeliveryPayloadV1 as one webhook package event."
        ),
        hidden_compensation_allowed=False,
    ),
    "opensearch": _destination_contract(
        destination_id="opensearch",
        display_name="OpenSearch Destination",
        accepts=["package_document", "text_documents", "chunks"],
        preferred=["package_document", "text_documents"],
        currently_implemented=True,
        current_runtime_notes="Current runtime indexes package-oriented payload documents.",
        hidden_compensation_allowed=False,
    ),
    "loki": _destination_contract(
        destination_id="loki",
        display_name="Loki Destination",
        accepts=["evidence_event", "package_event"],
        preferred=["evidence_event"],
        currently_implemented=True,
        current_runtime_notes=(
            "Current runtime pushes payload-shaped log lines; evidence-event contract is "
            "future-facing."
        ),
        hidden_compensation_allowed=False,
    ),
    "sqlite": _destination_contract(
        destination_id="sqlite",
        display_name="SQLite Destination",
        accepts=["package_document", "structured_record", "staged_payload"],
        preferred=["package_document", "structured_record"],
        currently_implemented=True,
        current_runtime_notes="Current runtime persists package payload JSON rows.",
        hidden_compensation_allowed=False,
    ),
    "clickhouse": _destination_contract(
        destination_id="clickhouse",
        display_name="ClickHouse Destination",
        accepts=["structured_record", "staged_payload", "package_document"],
        preferred=["structured_record", "staged_payload"],
        currently_implemented=True,
        current_runtime_notes=(
            "Current runtime persists payload JSON rows; structured-record preference is "
            "forward alignment."
        ),
        hidden_compensation_allowed=False,
    ),
    "mongodb": _destination_contract(
        destination_id="mongodb",
        display_name="MongoDB Destination",
        accepts=["package_document", "structured_record", "staged_payload"],
        preferred=["package_document", "structured_record"],
        currently_implemented=True,
        current_runtime_notes="Current runtime upserts package-oriented payload documents.",
        hidden_compensation_allowed=False,
    ),
    "weaviate": _destination_contract(
        destination_id="weaviate",
        display_name="Weaviate Destination",
        accepts=["vector_payload"],
        preferred=["vector_payload"],
        rejects=["partition_elements", "chunks", "embedded_chunks"],
        currently_implemented=True,
        current_runtime_notes=(
            "Current runtime is still outside the S4 vector payload boundary; this contract is a "
            "static diagnostic surface only and forbids hidden destination-side staging or other "
            "compensation."
        ),
        hidden_compensation_allowed=False,
        notes={"vector_like": True},
    ),
    "local_vector": _destination_contract(
        destination_id="local_vector",
        display_name="Local Vector Destination",
        accepts=["vector_payload"],
        preferred=["vector_payload"],
        rejects=["partition_elements", "chunks", "embedded_chunks"],
        currently_implemented=True,
        current_runtime_notes=(
            "Current runtime is a deterministic local vector destination boundary only; "
            "no remote vector DB upload, no hidden destination-side staging."
        ),
        hidden_compensation_allowed=False,
        notes={"vector_like": True, "local_only": True},
    ),
    "fake_remote_vector": _destination_contract(
        destination_id="fake_remote_vector",
        display_name="Fake Remote Vector Destination",
        accepts=["vector_payload"],
        preferred=["vector_payload"],
        rejects=["partition_elements", "chunks", "embedded_chunks"],
        currently_implemented=True,
        current_runtime_notes=(
            "Current runtime is a deterministic fake remote adapter for tests only; "
            "no network, no hidden destination-side staging."
        ),
        hidden_compensation_allowed=False,
        notes={"vector_like": True, "remote_adapter": True, "test_only": True},
    ),
    "weaviate_compatible": _destination_contract(
        destination_id="weaviate_compatible",
        display_name="Weaviate-Compatible Destination",
        accepts=["vector_payload"],
        preferred=["vector_payload"],
        rejects=["partition_elements", "chunks", "embedded_chunks"],
        currently_implemented=True,
        current_runtime_notes=(
            "Current runtime is an opt-in remote vector adapter boundary only; "
            "default live readiness remains false and hidden destination-side staging is forbidden."
        ),
        hidden_compensation_allowed=False,
        notes={"vector_like": True, "remote_adapter": True},
    ),
}


def validate_destination_input_contract_v1(
    payload: Mapping[str, object],
) -> DestinationInputContractV1:
    schema_version = payload.get("schema_version")
    if schema_version != DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Destination input contract schema_version must be 1")

    def _require_str(key: str) -> str:
        value = payload.get(key)
        if not isinstance(value, str):
            raise TypeError(f"Destination input contract {key} must be a string")
        return value

    def _require_str_list(key: str) -> list[str]:
        raw_value = payload.get(key)
        if not isinstance(raw_value, list):
            raise TypeError(f"Destination input contract {key} must be a list")
        values: list[str] = []
        for item in cast("list[object]", raw_value):
            if not isinstance(item, str):
                raise TypeError(f"Destination input contract {key} entries must be strings")
            values.append(item)
        return values

    currently_implemented = payload.get("currently_implemented")
    if not isinstance(currently_implemented, bool):
        raise TypeError("Destination input contract currently_implemented must be a boolean")
    hidden_compensation_allowed = payload.get("hidden_compensation_allowed")
    if not isinstance(hidden_compensation_allowed, bool):
        raise TypeError("Destination input contract hidden_compensation_allowed must be a boolean")
    contract: DestinationInputContractV1 = {
        "schema_version": DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": _require_str("destination_id"),
        "display_name": _require_str("display_name"),
        "accepts": _require_str_list("accepts"),
        "preferred": _require_str_list("preferred"),
        "currently_implemented": currently_implemented,
        "current_runtime_notes": _require_str("current_runtime_notes"),
        "hidden_compensation_allowed": hidden_compensation_allowed,
    }
    for optional_list_key in ("requires_all_of", "rejects"):
        optional_value = payload.get(optional_list_key)
        if optional_value is None:
            continue
        if not isinstance(optional_value, list):
            raise TypeError(f"Destination input contract {optional_list_key} must be a list")
        items: list[str] = []
        for item in cast("list[object]", optional_value):
            if not isinstance(item, str):
                raise TypeError(
                    f"Destination input contract {optional_list_key} entries must be strings"
                )
            items.append(item)
        if optional_list_key == "requires_all_of":
            contract["requires_all_of"] = items
        else:
            contract["rejects"] = items
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Destination input contract notes must be an object")
        contract["notes"] = dict(cast("Mapping[str, Any]", notes))
    return contract


def default_destination_input_contract_registry_v1() -> dict[str, DestinationInputContractV1]:
    return {
        destination_id: validate_destination_input_contract_v1(contract)
        for destination_id, contract in _DEFAULT_DESTINATION_INPUT_CONTRACTS_V1.items()
    }
