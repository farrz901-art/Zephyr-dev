from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

MODULE_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
ModuleFamilyV1 = Literal[
    "source",
    "partition",
    "ocr",
    "transform",
    "enrich",
    "chunk",
    "embed",
    "stage",
    "delivery",
    "destination",
]


class ModuleIOContractV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    display_name: str
    module_family: ModuleFamilyV1
    accepts: list[str]
    produces: list[str]
    currently_implemented: bool
    auto_insertable_future: bool
    notes: NotRequired[dict[str, Any]]


def _is_module_family_v1(value: object) -> TypeGuard[ModuleFamilyV1]:
    return value in (
        "source",
        "partition",
        "ocr",
        "transform",
        "enrich",
        "chunk",
        "embed",
        "stage",
        "delivery",
        "destination",
    )


def _module_contract(
    *,
    module_id: str,
    display_name: str,
    module_family: ModuleFamilyV1,
    accepts: list[str],
    produces: list[str],
    currently_implemented: bool,
    auto_insertable_future: bool,
    notes: dict[str, Any] | None = None,
) -> ModuleIOContractV1:
    contract: ModuleIOContractV1 = {
        "schema_version": MODULE_CONTRACT_SCHEMA_VERSION,
        "module_id": module_id,
        "display_name": display_name,
        "module_family": module_family,
        "accepts": accepts,
        "produces": produces,
        "currently_implemented": currently_implemented,
        "auto_insertable_future": auto_insertable_future,
    }
    if notes is not None:
        contract["notes"] = notes
    return contract


_DEFAULT_MODULE_CONTRACTS_V1: dict[str, ModuleIOContractV1] = {
    "source_file_loader": _module_contract(
        module_id="source_file_loader",
        display_name="Source File Loader",
        module_family="source",
        accepts=["object_reference"],
        produces=["file_artifact"],
        currently_implemented=False,
        auto_insertable_future=False,
        notes={"status": "shared_loader_not_landed"},
    ),
    "uns_partitioner": _module_contract(
        module_id="uns_partitioner",
        display_name="UNS Partitioner",
        module_family="partition",
        accepts=["file_artifact", "downloaded_asset"],
        produces=["partition_elements"],
        currently_implemented=True,
        auto_insertable_future=False,
        notes={"represented_by": "uns-stream partition_file -> PartitionResult"},
    ),
    "it_record_reader": _module_contract(
        module_id="it_record_reader",
        display_name="IT Record Reader",
        module_family="source",
        accepts=["structured_record", "message_event", "source_record"],
        produces=["structured_record"],
        currently_implemented=True,
        auto_insertable_future=False,
        notes={"represented_by": "it-stream process_file bounded subset"},
    ),
    "ocr_region_postprocess": _module_contract(
        module_id="ocr_region_postprocess",
        display_name="OCR Region Postprocess",
        module_family="ocr",
        accepts=["ocr_regions"],
        produces=["cleaned_elements"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
    "cleaner": _module_contract(
        module_id="cleaner",
        display_name="Cleaner",
        module_family="transform",
        accepts=["partition_elements"],
        produces=["cleaned_elements"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
    "extract": _module_contract(
        module_id="extract",
        display_name="Extract",
        module_family="transform",
        accepts=["partition_elements", "cleaned_elements"],
        produces=["extracted_records"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
    "table_to_html": _module_contract(
        module_id="table_to_html",
        display_name="Table To HTML",
        module_family="enrich",
        accepts=["partition_elements", "cleaned_elements"],
        produces=["text_documents"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
    "chunker": _module_contract(
        module_id="chunker",
        display_name="Chunker",
        module_family="chunk",
        accepts=["partition_elements", "cleaned_elements", "text_documents"],
        produces=["chunks"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
    "embedder": _module_contract(
        module_id="embedder",
        display_name="Embedder",
        module_family="embed",
        accepts=["chunks"],
        produces=["embedded_chunks"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
    "vector_stager": _module_contract(
        module_id="vector_stager",
        display_name="Vector Stager",
        module_family="stage",
        accepts=["embedded_chunks"],
        produces=["vector_payload"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
    "generic_package_stager": _module_contract(
        module_id="generic_package_stager",
        display_name="Generic Package Stager",
        module_family="stage",
        accepts=["package_document", "package_event", "artifact_bundle"],
        produces=["staged_payload"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
    "package_event_builder": _module_contract(
        module_id="package_event_builder",
        display_name="Package Event Builder",
        module_family="delivery",
        accepts=[
            "partition_elements",
            "structured_record",
            "cleaned_elements",
            "extracted_records",
            "text_documents",
            "chunks",
            "embedded_chunks",
            "vector_payload",
            "staged_payload",
        ],
        produces=["package_event"],
        currently_implemented=True,
        auto_insertable_future=False,
        notes={"represented_by": "build_delivery_payload_v1 package-style event payloads"},
    ),
    "package_document_builder": _module_contract(
        module_id="package_document_builder",
        display_name="Package Document Builder",
        module_family="delivery",
        accepts=[
            "partition_elements",
            "structured_record",
            "cleaned_elements",
            "extracted_records",
            "text_documents",
            "chunks",
            "embedded_chunks",
            "vector_payload",
            "staged_payload",
        ],
        produces=["package_document"],
        currently_implemented=True,
        auto_insertable_future=False,
        notes={"represented_by": "build_delivery_payload_v1 package-style document payloads"},
    ),
    "package_object_builder": _module_contract(
        module_id="package_object_builder",
        display_name="Package Object Builder",
        module_family="delivery",
        accepts=[
            "partition_elements",
            "structured_record",
            "cleaned_elements",
            "extracted_records",
            "text_documents",
            "chunks",
            "embedded_chunks",
            "vector_payload",
            "staged_payload",
        ],
        produces=["package_object"],
        currently_implemented=True,
        auto_insertable_future=False,
        notes={"represented_by": "build_delivery_payload_v1 object-style payloads"},
    ),
    "evidence_projector": _module_contract(
        module_id="evidence_projector",
        display_name="Evidence Projector",
        module_family="delivery",
        accepts=["package_event", "package_document", "destination_write_result"],
        produces=["evidence_event"],
        currently_implemented=False,
        auto_insertable_future=True,
    ),
}


def validate_module_io_contract_v1(payload: Mapping[str, object]) -> ModuleIOContractV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module IO contract schema_version must be 1")
    module_id = payload.get("module_id")
    if not isinstance(module_id, str):
        raise TypeError("Module IO contract module_id must be a string")
    display_name = payload.get("display_name")
    if not isinstance(display_name, str):
        raise TypeError("Module IO contract display_name must be a string")
    module_family = payload.get("module_family")
    if not _is_module_family_v1(module_family):
        raise ValueError("Module IO contract module_family must be a known family")

    def _require_str_list(key: str) -> list[str]:
        raw_value = payload.get(key)
        if not isinstance(raw_value, list):
            raise TypeError(f"Module IO contract {key} must be a list")
        values: list[str] = []
        for item in cast("list[object]", raw_value):
            if not isinstance(item, str):
                raise TypeError(f"Module IO contract {key} entries must be strings")
            values.append(item)
        return values

    currently_implemented = payload.get("currently_implemented")
    if not isinstance(currently_implemented, bool):
        raise TypeError("Module IO contract currently_implemented must be a boolean")
    auto_insertable_future = payload.get("auto_insertable_future")
    if not isinstance(auto_insertable_future, bool):
        raise TypeError("Module IO contract auto_insertable_future must be a boolean")
    contract: ModuleIOContractV1 = {
        "schema_version": MODULE_CONTRACT_SCHEMA_VERSION,
        "module_id": module_id,
        "display_name": display_name,
        "module_family": module_family,
        "accepts": _require_str_list("accepts"),
        "produces": _require_str_list("produces"),
        "currently_implemented": currently_implemented,
        "auto_insertable_future": auto_insertable_future,
    }
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Module IO contract notes must be an object")
        contract["notes"] = dict(cast("Mapping[str, Any]", notes))
    return contract


def default_module_contract_registry_v1() -> dict[str, ModuleIOContractV1]:
    return {
        module_id: validate_module_io_contract_v1(contract)
        for module_id, contract in _DEFAULT_MODULE_CONTRACTS_V1.items()
    }
