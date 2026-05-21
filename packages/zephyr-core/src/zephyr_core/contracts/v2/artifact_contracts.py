from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

ARTIFACT_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
ArtifactKindV1 = Literal[
    "file_artifact",
    "source_record",
    "downloaded_asset",
    "object_reference",
    "message_event",
    "structured_record",
    "existing_chunk",
    "existing_vector",
    "ocr_regions",
    "partition_elements",
    "cleaned_elements",
    "extracted_records",
    "text_documents",
    "chunks",
    "embedded_chunks",
    "vector_payload",
    "staged_payload",
    "package_event",
    "package_document",
    "package_object",
    "artifact_bundle",
    "evidence_event",
    "destination_write_result",
]

ARTIFACT_KIND_VALUES_V1: tuple[ArtifactKindV1, ...] = (
    "file_artifact",
    "source_record",
    "downloaded_asset",
    "object_reference",
    "message_event",
    "structured_record",
    "existing_chunk",
    "existing_vector",
    "ocr_regions",
    "partition_elements",
    "cleaned_elements",
    "extracted_records",
    "text_documents",
    "chunks",
    "embedded_chunks",
    "vector_payload",
    "staged_payload",
    "package_event",
    "package_document",
    "package_object",
    "artifact_bundle",
    "evidence_event",
    "destination_write_result",
)


class ArtifactContractV1(TypedDict):
    schema_version: Literal[1]
    artifact_kind: ArtifactKindV1
    description: str
    producer_stage: str | None
    consumer_stage: str | None
    is_first_class_runtime_contract: bool
    currently_landed: bool
    notes: NotRequired[dict[str, Any]]


def _is_artifact_kind_v1(value: object) -> TypeGuard[ArtifactKindV1]:
    return isinstance(value, str) and value in ARTIFACT_KIND_VALUES_V1


def _artifact_contract(
    *,
    artifact_kind: ArtifactKindV1,
    description: str,
    producer_stage: str | None,
    consumer_stage: str | None,
    is_first_class_runtime_contract: bool,
    currently_landed: bool,
    notes: dict[str, Any] | None = None,
) -> ArtifactContractV1:
    contract: ArtifactContractV1 = {
        "schema_version": ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "description": description,
        "producer_stage": producer_stage,
        "consumer_stage": consumer_stage,
        "is_first_class_runtime_contract": is_first_class_runtime_contract,
        "currently_landed": currently_landed,
    }
    if notes is not None:
        contract["notes"] = notes
    return contract


_DEFAULT_ARTIFACT_CONTRACTS_V1: dict[str, ArtifactContractV1] = {
    "file_artifact": _artifact_contract(
        artifact_kind="file_artifact",
        description=(
            "Shared file-like artifact boundary before partitioning or downstream transforms."
        ),
        producer_stage="source",
        consumer_stage="partition",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "source_record": _artifact_contract(
        artifact_kind="source_record",
        description="Shared cross-flow source record contract.",
        producer_stage="source",
        consumer_stage="transform",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "downloaded_asset": _artifact_contract(
        artifact_kind="downloaded_asset",
        description="Fetched remote asset with stable locator/provenance before partitioning.",
        producer_stage="source",
        consumer_stage="partition",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "object_reference": _artifact_contract(
        artifact_kind="object_reference",
        description="Stable object locator without downloaded bytes.",
        producer_stage="source",
        consumer_stage="source",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "message_event": _artifact_contract(
        artifact_kind="message_event",
        description="Message-bus or log-style event before structured normalization.",
        producer_stage="source",
        consumer_stage="source",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "flow_local_only_today"},
    ),
    "structured_record": _artifact_contract(
        artifact_kind="structured_record",
        description="Structured record/state/log compatible content family.",
        producer_stage="source",
        consumer_stage="destination",
        is_first_class_runtime_contract=True,
        currently_landed=True,
        notes={"represented_by": "it-stream StructuredRecord/StructuredState/StructuredLog"},
    ),
    "existing_chunk": _artifact_contract(
        artifact_kind="existing_chunk",
        description="Pre-chunked content supplied by a source without reparitioning.",
        producer_stage="source",
        consumer_stage="embed",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "existing_vector": _artifact_contract(
        artifact_kind="existing_vector",
        description="Pre-embedded vector content supplied by a source.",
        producer_stage="source",
        consumer_stage="destination",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "ocr_regions": _artifact_contract(
        artifact_kind="ocr_regions",
        description="Raw or near-raw OCR region output before cleanup and element typing.",
        producer_stage="ocr",
        consumer_stage="transform",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "partition_elements": _artifact_contract(
        artifact_kind="partition_elements",
        description="Partitioned document elements before chunk/embed/stage specialization.",
        producer_stage="partition",
        consumer_stage="transform",
        is_first_class_runtime_contract=True,
        currently_landed=True,
        notes={"represented_by": "PartitionResult / ZephyrElement"},
    ),
    "cleaned_elements": _artifact_contract(
        artifact_kind="cleaned_elements",
        description="Post-partition cleaned elements after OCR/layout/content normalization.",
        producer_stage="transform",
        consumer_stage="transform",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "extracted_records": _artifact_contract(
        artifact_kind="extracted_records",
        description="Structured records extracted from partitioned or cleaned document elements.",
        producer_stage="extract",
        consumer_stage="destination",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "text_documents": _artifact_contract(
        artifact_kind="text_documents",
        description="Normalized text-oriented document units ready for chunking or text indexing.",
        producer_stage="transform",
        consumer_stage="chunk",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "chunks": _artifact_contract(
        artifact_kind="chunks",
        description="Chunked textual or element-derived content units.",
        producer_stage="chunk",
        consumer_stage="embed",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "embedded_chunks": _artifact_contract(
        artifact_kind="embedded_chunks",
        description="Chunk content paired with embedding vectors and chunk metadata.",
        producer_stage="embed",
        consumer_stage="stage",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "vector_payload": _artifact_contract(
        artifact_kind="vector_payload",
        description="Vector-destination-ready staged payload derived from embedded chunks.",
        producer_stage="stage",
        consumer_stage="destination",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "staged_payload": _artifact_contract(
        artifact_kind="staged_payload",
        description="Destination-oriented staged payload after module-specific packaging.",
        producer_stage="stage",
        consumer_stage="destination",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "package_event": _artifact_contract(
        artifact_kind="package_event",
        description="Package-scoped event/document payload for event-style destinations.",
        producer_stage="delivery",
        consumer_stage="destination",
        is_first_class_runtime_contract=True,
        currently_landed=True,
        notes={"represented_by": "DeliveryPayloadV1 serialized to kafka/webhook/loki"},
    ),
    "package_document": _artifact_contract(
        artifact_kind="package_document",
        description="Package-scoped structured delivery document for index or row/document sinks.",
        producer_stage="delivery",
        consumer_stage="destination",
        is_first_class_runtime_contract=True,
        currently_landed=True,
        notes={
            "represented_by": (
                "DeliveryPayloadV1 serialized to opensearch/sqlite/clickhouse/mongodb"
            )
        },
    ),
    "package_object": _artifact_contract(
        artifact_kind="package_object",
        description="Package-scoped object payload for object-storage or package-view style sinks.",
        producer_stage="delivery",
        consumer_stage="destination",
        is_first_class_runtime_contract=True,
        currently_landed=True,
        notes={"represented_by": "DeliveryPayloadV1 object uploads and package-view surfaces"},
    ),
    "artifact_bundle": _artifact_contract(
        artifact_kind="artifact_bundle",
        description="Explicit bundle of artifacts delivered together as one unit.",
        producer_stage="stage",
        consumer_stage="destination",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "evidence_event": _artifact_contract(
        artifact_kind="evidence_event",
        description="Evidence-focused delivery event optimized for observability or audit sinks.",
        producer_stage="delivery",
        consumer_stage="destination",
        is_first_class_runtime_contract=False,
        currently_landed=False,
        notes={"status": "future_boundary_only"},
    ),
    "destination_write_result": _artifact_contract(
        artifact_kind="destination_write_result",
        description="Stable destination write outcome/result contract.",
        producer_stage="destination",
        consumer_stage="delivery",
        is_first_class_runtime_contract=True,
        currently_landed=True,
        notes={"represented_by": "DeliveryReceiptV1"},
    ),
}


def validate_artifact_contract_v1(payload: Mapping[str, object]) -> ArtifactContractV1:
    schema_version = payload.get("schema_version")
    if schema_version != ARTIFACT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Artifact contract schema_version must be 1")
    artifact_kind = payload.get("artifact_kind")
    if not _is_artifact_kind_v1(artifact_kind):
        raise ValueError("Artifact contract artifact_kind must be a known contract kind")
    description = payload.get("description")
    if not isinstance(description, str):
        raise TypeError("Artifact contract description must be a string")
    producer_stage = payload.get("producer_stage")
    if producer_stage is not None and not isinstance(producer_stage, str):
        raise TypeError("Artifact contract producer_stage must be a string or null")
    consumer_stage = payload.get("consumer_stage")
    if consumer_stage is not None and not isinstance(consumer_stage, str):
        raise TypeError("Artifact contract consumer_stage must be a string or null")
    is_first_class_runtime_contract = payload.get("is_first_class_runtime_contract")
    if not isinstance(is_first_class_runtime_contract, bool):
        raise TypeError("Artifact contract is_first_class_runtime_contract must be a boolean")
    currently_landed = payload.get("currently_landed")
    if not isinstance(currently_landed, bool):
        raise TypeError("Artifact contract currently_landed must be a boolean")
    contract: ArtifactContractV1 = {
        "schema_version": ARTIFACT_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "description": description,
        "producer_stage": producer_stage,
        "consumer_stage": consumer_stage,
        "is_first_class_runtime_contract": is_first_class_runtime_contract,
        "currently_landed": currently_landed,
    }
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Artifact contract notes must be an object")
        contract["notes"] = dict(cast("Mapping[str, Any]", notes))
    return contract


def default_artifact_contract_registry_v1() -> dict[str, ArtifactContractV1]:
    return {
        artifact_kind: validate_artifact_contract_v1(contract)
        for artifact_kind, contract in _DEFAULT_ARTIFACT_CONTRACTS_V1.items()
    }
