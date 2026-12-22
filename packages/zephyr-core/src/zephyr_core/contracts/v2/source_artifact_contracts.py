from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

SOURCE_ARTIFACT_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
SourceArtifactKindV1 = Literal[
    "raw_file",
    "downloaded_asset",
    "structured_record",
    "existing_chunk",
    "existing_vector",
    "object_reference",
    "message_event",
    "database_row",
    "api_record",
]

SOURCE_ARTIFACT_KIND_VALUES_V1: tuple[SourceArtifactKindV1, ...] = (
    "raw_file",
    "downloaded_asset",
    "structured_record",
    "existing_chunk",
    "existing_vector",
    "object_reference",
    "message_event",
    "database_row",
    "api_record",
)


class SourceArtifactContractV1(TypedDict):
    schema_version: Literal[1]
    source_kind: SourceArtifactKindV1
    produces_artifact_kind: str
    description: str
    currently_landed: bool
    notes: NotRequired[dict[str, Any]]


def _is_source_artifact_kind_v1(value: object) -> TypeGuard[SourceArtifactKindV1]:
    return isinstance(value, str) and value in SOURCE_ARTIFACT_KIND_VALUES_V1


def _source_artifact_contract(
    *,
    source_kind: SourceArtifactKindV1,
    produces_artifact_kind: str,
    description: str,
    currently_landed: bool,
    notes: dict[str, Any] | None = None,
) -> SourceArtifactContractV1:
    contract: SourceArtifactContractV1 = {
        "schema_version": SOURCE_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "source_kind": source_kind,
        "produces_artifact_kind": produces_artifact_kind,
        "description": description,
        "currently_landed": currently_landed,
    }
    if notes is not None:
        contract["notes"] = notes
    return contract


_DEFAULT_SOURCE_ARTIFACT_CONTRACTS_V1: dict[str, SourceArtifactContractV1] = {
    "raw_file": _source_artifact_contract(
        source_kind="raw_file",
        produces_artifact_kind="partition_elements",
        description="Local file/path-like document source entering document partitioning.",
        currently_landed=True,
        notes={"flow_family": "uns", "workflow_model": "not_implied"},
    ),
    "downloaded_asset": _source_artifact_contract(
        source_kind="downloaded_asset",
        produces_artifact_kind="downloaded_asset",
        description=(
            "Fetched remote document asset before stable shared file-artifact normalization."
        ),
        currently_landed=False,
        notes={"status": "future_shared_boundary_only"},
    ),
    "structured_record": _source_artifact_contract(
        source_kind="structured_record",
        produces_artifact_kind="structured_record",
        description="Structured record-shaped source content entering it-stream normalization.",
        currently_landed=True,
        notes={"flow_family": "it", "scope": "bounded_subset"},
    ),
    "existing_chunk": _source_artifact_contract(
        source_kind="existing_chunk",
        produces_artifact_kind="existing_chunk",
        description="Source already provides chunked document units.",
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "existing_vector": _source_artifact_contract(
        source_kind="existing_vector",
        produces_artifact_kind="existing_vector",
        description="Source already provides embedded vector records.",
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "object_reference": _source_artifact_contract(
        source_kind="object_reference",
        produces_artifact_kind="object_reference",
        description=(
            "Source provides object locator/reference without shared downloaded-asset contract."
        ),
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "message_event": _source_artifact_contract(
        source_kind="message_event",
        produces_artifact_kind="structured_record",
        description="Message/event source entering bounded it-stream record normalization.",
        currently_landed=True,
        notes={"flow_family": "it", "scope": "flow_local_message_source"},
    ),
    "database_row": _source_artifact_contract(
        source_kind="database_row",
        produces_artifact_kind="structured_record",
        description="Database row source entering bounded it-stream structured normalization.",
        currently_landed=True,
        notes={"flow_family": "it", "scope": "flow_local_database_source"},
    ),
    "api_record": _source_artifact_contract(
        source_kind="api_record",
        produces_artifact_kind="structured_record",
        description="API record source entering bounded it-stream structured normalization.",
        currently_landed=True,
        notes={"flow_family": "it", "scope": "flow_local_api_source"},
    ),
}


def validate_source_artifact_contract_v1(
    payload: Mapping[str, object],
) -> SourceArtifactContractV1:
    schema_version = payload.get("schema_version")
    if schema_version != SOURCE_ARTIFACT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Source artifact contract schema_version must be 1")
    source_kind = payload.get("source_kind")
    if not _is_source_artifact_kind_v1(source_kind):
        raise ValueError("Source artifact contract source_kind must be a known source kind")
    produces_artifact_kind = payload.get("produces_artifact_kind")
    if not isinstance(produces_artifact_kind, str):
        raise TypeError("Source artifact contract produces_artifact_kind must be a string")
    description = payload.get("description")
    if not isinstance(description, str):
        raise TypeError("Source artifact contract description must be a string")
    currently_landed = payload.get("currently_landed")
    if not isinstance(currently_landed, bool):
        raise TypeError("Source artifact contract currently_landed must be a boolean")
    contract: SourceArtifactContractV1 = {
        "schema_version": SOURCE_ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "source_kind": source_kind,
        "produces_artifact_kind": produces_artifact_kind,
        "description": description,
        "currently_landed": currently_landed,
    }
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Source artifact contract notes must be an object")
        contract["notes"] = dict(cast("Mapping[str, Any]", notes))
    return contract


def default_source_artifact_contract_registry_v1() -> dict[str, SourceArtifactContractV1]:
    return {
        source_kind: validate_source_artifact_contract_v1(contract)
        for source_kind, contract in _DEFAULT_SOURCE_ARTIFACT_CONTRACTS_V1.items()
    }
