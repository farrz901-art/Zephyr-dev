from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
ModuleRuntimeFamilyV1 = Literal[
    "source",
    "partition",
    "ocr",
    "transform",
    "enrich",
    "chunk",
    "embed",
    "extract",
    "stage",
    "destination",
]
ModuleRunStatusV1 = Literal["success", "failed", "skipped", "not_implemented"]


class ModuleArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_kind: str
    artifact_id: str | None
    path: str | None
    sha256: str | None
    size_bytes: int | None
    media_type: str | None
    metadata: NotRequired[dict[str, Any]]


class ModuleRunContextV1(TypedDict):
    schema_version: Literal[1]
    run_id: str
    workflow_id: str | None
    workflow_plan_id: str | None
    compile_id: str | None
    lane_id: str | None
    node_id: str | None
    module_id: str
    pipeline_version: str | None
    metadata: NotRequired[dict[str, Any]]


class ModuleRunInputV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    input_artifact_kind: str
    input_ref: ModuleArtifactRefV1
    context: ModuleRunContextV1
    parameters: NotRequired[dict[str, Any]]


class ModuleRunOutputV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    output_artifact_kind: str
    output_ref: ModuleArtifactRefV1
    metadata: NotRequired[dict[str, Any]]


class ModuleRunReceiptV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    status: ModuleRunStatusV1
    runtime_ready: bool
    side_effect_free: bool
    started_at_utc: str | None
    finished_at_utc: str | None
    duration_ms: int | None
    input: ModuleRunInputV1
    output: ModuleRunOutputV1 | None
    error_code: str | None
    error_message: str | None
    retryable: bool | None
    artifact_descriptors: list[ModuleArtifactRefV1]
    notes: NotRequired[dict[str, Any]]


class ModuleRuntimeContractV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    display_name: str
    module_family: ModuleRuntimeFamilyV1
    accepts: list[str]
    produces: list[str]
    currently_implemented: bool
    runtime_ready: bool
    side_effect_free: bool
    requires_model: bool
    requires_network: bool
    requires_external_service: bool
    requires_credentials: bool
    deterministic: bool
    notes: NotRequired[dict[str, Any]]


def _is_module_runtime_family_v1(value: object) -> TypeGuard[ModuleRuntimeFamilyV1]:
    return value in (
        "source",
        "partition",
        "ocr",
        "transform",
        "enrich",
        "chunk",
        "embed",
        "extract",
        "stage",
        "destination",
    )


def _is_module_run_status_v1(value: object) -> TypeGuard[ModuleRunStatusV1]:
    return value in ("success", "failed", "skipped", "not_implemented")


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Module runtime contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Module runtime contract field '{key}' must be a string or null")
    return value


def _require_optional_int(payload: Mapping[str, object], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Module runtime contract field '{key}' must be an integer or null")
    return value


def _require_optional_bool(payload: Mapping[str, object], key: str) -> bool | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, bool):
        raise TypeError(f"Module runtime contract field '{key}' must be a boolean or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Module runtime contract field '{key}' must be a boolean")
    return value


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Module runtime contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Module runtime contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Module runtime contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Module runtime contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Module runtime contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _optional_notes(payload: Mapping[str, object], key: str = "notes") -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Module runtime contract field '{key}' must be an object or null")
    return dict(cast("Mapping[str, Any]", value))


def _runtime_contract(
    *,
    module_id: str,
    display_name: str,
    module_family: ModuleRuntimeFamilyV1,
    accepts: list[str],
    produces: list[str],
    currently_implemented: bool,
    runtime_ready: bool,
    side_effect_free: bool,
    requires_model: bool,
    requires_network: bool,
    requires_external_service: bool,
    requires_credentials: bool,
    deterministic: bool,
    notes: dict[str, Any] | None = None,
) -> ModuleRuntimeContractV1:
    contract: ModuleRuntimeContractV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "module_id": module_id,
        "display_name": display_name,
        "module_family": module_family,
        "accepts": accepts,
        "produces": produces,
        "currently_implemented": currently_implemented,
        "runtime_ready": runtime_ready,
        "side_effect_free": side_effect_free,
        "requires_model": requires_model,
        "requires_network": requires_network,
        "requires_external_service": requires_external_service,
        "requires_credentials": requires_credentials,
        "deterministic": deterministic,
    }
    if notes is not None:
        contract["notes"] = notes
    return contract


_DEFAULT_MODULE_RUNTIME_CONTRACTS_V1: dict[str, ModuleRuntimeContractV1] = {
    "source_file_loader": _runtime_contract(
        module_id="source_file_loader",
        display_name="Source File Loader",
        module_family="source",
        accepts=["object_reference"],
        produces=["file_artifact"],
        currently_implemented=False,
        runtime_ready=False,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={"status": "shared_source_loader_not_landed"},
    ),
    "uns_partitioner": _runtime_contract(
        module_id="uns_partitioner",
        display_name="UNS Partitioner",
        module_family="partition",
        accepts=["file_artifact", "downloaded_asset"],
        produces=["partition_elements"],
        currently_implemented=True,
        runtime_ready=True,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=False,
        notes={
            "represented_by": "packages/uns-stream/src/uns_stream/service.py::partition_file",
            "boundary": "existing partition runtime only; not workflow runtime",
            "backend_variability": "ocr/backend selection may affect determinism",
        },
    ),
    "it_record_reader": _runtime_contract(
        module_id="it_record_reader",
        display_name="IT Record Reader",
        module_family="source",
        accepts=["structured_record", "message_event", "source_record"],
        produces=["structured_record"],
        currently_implemented=True,
        runtime_ready=True,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "represented_by": "packages/it-stream/src/it_stream/service.py::process_file",
            "boundary": "bounded IT normalization/runtime path only",
        },
    ),
    "package_event_builder": _runtime_contract(
        module_id="package_event_builder",
        display_name="Package Event Builder",
        module_family="stage",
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
        runtime_ready=True,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "represented_by": (
                "packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_payload.py::"
                "build_delivery_payload_v1"
            ),
        },
    ),
    "package_document_builder": _runtime_contract(
        module_id="package_document_builder",
        display_name="Package Document Builder",
        module_family="stage",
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
        runtime_ready=True,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "represented_by": (
                "packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_payload.py::"
                "build_delivery_payload_v1"
            ),
        },
    ),
    "package_object_builder": _runtime_contract(
        module_id="package_object_builder",
        display_name="Package Object Builder",
        module_family="stage",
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
        runtime_ready=True,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "represented_by": (
                "packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_payload.py::"
                "build_delivery_payload_v1"
            ),
        },
    ),
    "chunker": _runtime_contract(
        module_id="chunker",
        display_name="Chunker",
        module_family="chunk",
        accepts=["partition_elements", "cleaned_elements", "text_documents"],
        produces=["chunks"],
        currently_implemented=True,
        runtime_ready=True,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "status": "implemented_rule_based_runtime",
            "implemented_in": "UNS2-S2",
            "relocated_in": "UNS2-S2.5",
            "runtime_entrypoint": (
                "packages/uns-stream/src/uns_stream/chunking/"
                "rule_based.py::run_rule_based_chunker_v1"
            ),
        },
    ),
    "embedder": _runtime_contract(
        module_id="embedder",
        display_name="Embedder",
        module_family="embed",
        accepts=["chunks"],
        produces=["embedded_chunks"],
        currently_implemented=True,
        runtime_ready=True,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "status": "implemented_deterministic_local_runtime",
            "implemented_in": "UNS2-S3",
            "represented_by": "packages/uns-stream/src/uns_stream/embedding/deterministic.py",
            "provider": "deterministic_local",
            "model": "deterministic-hash-v1",
            "semantic_quality": "not_semantic_production_embedding",
        },
    ),
    "vector_stager": _runtime_contract(
        module_id="vector_stager",
        display_name="Vector Stager",
        module_family="stage",
        accepts=["embedded_chunks"],
        produces=["vector_payload"],
        currently_implemented=True,
        runtime_ready=True,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={
            "status": "implemented_generic_vector_payload_runtime",
            "implemented_in": "UNS2-S4",
            "represented_by": "packages/uns-stream/src/uns_stream/vector_staging/payload.py",
            "payload_format": "generic_vector_payload_v1",
            "vector_db_upload": "not_implemented",
        },
    ),
    "extract": _runtime_contract(
        module_id="extract",
        display_name="Extract",
        module_family="extract",
        accepts=["partition_elements", "cleaned_elements", "chunks"],
        produces=["extracted_records"],
        currently_implemented=False,
        runtime_ready=False,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={"status": "declared_boundary_only", "placement_priority": "after chunk if present"},
    ),
    "ner": _runtime_contract(
        module_id="ner",
        display_name="Named Entity Recognition",
        module_family="enrich",
        accepts=["partition_elements", "cleaned_elements", "text_documents"],
        produces=["cleaned_elements"],
        currently_implemented=False,
        runtime_ready=False,
        side_effect_free=True,
        requires_model=True,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=False,
        notes={"status": "deferred_enrichment_runtime"},
    ),
    "generative_ocr": _runtime_contract(
        module_id="generative_ocr",
        display_name="Generative OCR",
        module_family="enrich",
        accepts=["partition_elements", "ocr_regions", "cleaned_elements"],
        produces=["cleaned_elements"],
        currently_implemented=False,
        runtime_ready=False,
        side_effect_free=True,
        requires_model=True,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=False,
        notes={"status": "deferred_enrichment_runtime"},
    ),
    "image_description": _runtime_contract(
        module_id="image_description",
        display_name="Image Description",
        module_family="enrich",
        accepts=["partition_elements", "cleaned_elements"],
        produces=["cleaned_elements"],
        currently_implemented=False,
        runtime_ready=False,
        side_effect_free=True,
        requires_model=True,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=False,
        notes={"status": "deferred_enrichment_runtime"},
    ),
    "table_description": _runtime_contract(
        module_id="table_description",
        display_name="Table Description",
        module_family="enrich",
        accepts=["partition_elements", "cleaned_elements"],
        produces=["cleaned_elements"],
        currently_implemented=False,
        runtime_ready=False,
        side_effect_free=True,
        requires_model=True,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=False,
        notes={"status": "deferred_enrichment_runtime"},
    ),
    "table_to_html": _runtime_contract(
        module_id="table_to_html",
        display_name="Table To HTML",
        module_family="enrich",
        accepts=["partition_elements", "cleaned_elements"],
        produces=["text_documents"],
        currently_implemented=False,
        runtime_ready=False,
        side_effect_free=True,
        requires_model=False,
        requires_network=False,
        requires_external_service=False,
        requires_credentials=False,
        deterministic=True,
        notes={"status": "deferred_enrichment_runtime"},
    ),
}


def validate_module_artifact_ref_v1(payload: Mapping[str, object]) -> ModuleArtifactRefV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module artifact ref schema_version must be 1")
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": _require_str(payload, "artifact_kind"),
        "artifact_id": _require_optional_str(payload, "artifact_id"),
        "path": _require_optional_str(payload, "path"),
        "sha256": _require_optional_str(payload, "sha256"),
        "size_bytes": _require_optional_int(payload, "size_bytes"),
        "media_type": _require_optional_str(payload, "media_type"),
    }
    metadata = _optional_notes(payload, "metadata")
    if metadata is not None:
        artifact_ref["metadata"] = metadata
    return artifact_ref


def validate_module_run_context_v1(payload: Mapping[str, object]) -> ModuleRunContextV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module run context schema_version must be 1")
    context: ModuleRunContextV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "run_id": _require_str(payload, "run_id"),
        "workflow_id": _require_optional_str(payload, "workflow_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "compile_id": _require_optional_str(payload, "compile_id"),
        "lane_id": _require_optional_str(payload, "lane_id"),
        "node_id": _require_optional_str(payload, "node_id"),
        "module_id": _require_str(payload, "module_id"),
        "pipeline_version": _require_optional_str(payload, "pipeline_version"),
    }
    metadata = _optional_notes(payload, "metadata")
    if metadata is not None:
        context["metadata"] = metadata
    return context


def validate_module_run_input_v1(payload: Mapping[str, object]) -> ModuleRunInputV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module run input schema_version must be 1")
    input_ref = validate_module_artifact_ref_v1(_require_mapping(payload, "input_ref"))
    context = validate_module_run_context_v1(_require_mapping(payload, "context"))
    result: ModuleRunInputV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "input_artifact_kind": _require_str(payload, "input_artifact_kind"),
        "input_ref": input_ref,
        "context": context,
    }
    parameters = _optional_notes(payload, "parameters")
    if parameters is not None:
        result["parameters"] = parameters
    return result


def validate_module_run_output_v1(payload: Mapping[str, object]) -> ModuleRunOutputV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module run output schema_version must be 1")
    output_ref = validate_module_artifact_ref_v1(_require_mapping(payload, "output_ref"))
    result: ModuleRunOutputV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "output_artifact_kind": _require_str(payload, "output_artifact_kind"),
        "output_ref": output_ref,
    }
    metadata = _optional_notes(payload, "metadata")
    if metadata is not None:
        result["metadata"] = metadata
    return result


def validate_module_run_receipt_v1(payload: Mapping[str, object]) -> ModuleRunReceiptV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module run receipt schema_version must be 1")
    status = payload.get("status")
    if not _is_module_run_status_v1(status):
        raise ValueError(
            "Module run receipt status must be success, failed, skipped, or not_implemented"
        )
    module_input = validate_module_run_input_v1(_require_mapping(payload, "input"))
    output_value = payload.get("output")
    output: ModuleRunOutputV1 | None
    if output_value is None:
        output = None
    else:
        if not isinstance(output_value, Mapping):
            raise TypeError("Module run receipt output must be an object or null")
        output = validate_module_run_output_v1(cast("Mapping[str, object]", output_value))
    artifact_descriptors = [
        validate_module_artifact_ref_v1(item)
        for item in _require_mapping_list(payload, "artifact_descriptors")
    ]
    receipt: ModuleRunReceiptV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "status": status,
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "side_effect_free": _require_bool(payload, "side_effect_free"),
        "started_at_utc": _require_optional_str(payload, "started_at_utc"),
        "finished_at_utc": _require_optional_str(payload, "finished_at_utc"),
        "duration_ms": _require_optional_int(payload, "duration_ms"),
        "input": module_input,
        "output": output,
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _require_optional_str(payload, "error_message"),
        "retryable": _require_optional_bool(payload, "retryable"),
        "artifact_descriptors": artifact_descriptors,
    }
    if receipt["module_id"] != module_input["module_id"]:
        raise ValueError("Module run receipt module_id must match input.module_id")
    if output is not None and receipt["module_id"] != output["module_id"]:
        raise ValueError("Module run receipt module_id must match output.module_id")
    if receipt["status"] == "success" and output is None:
        raise ValueError("Module run receipt success status requires an output")
    if receipt["status"] == "not_implemented" and receipt["runtime_ready"]:
        raise ValueError("Module run receipt not_implemented status cannot be runtime_ready=true")
    notes = _optional_notes(payload)
    if notes is not None:
        receipt["notes"] = notes
    return receipt


def validate_module_runtime_contract_v1(payload: Mapping[str, object]) -> ModuleRuntimeContractV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module runtime contract schema_version must be 1")
    module_family = payload.get("module_family")
    if not _is_module_runtime_family_v1(module_family):
        raise ValueError("Module runtime contract module_family must be a known family")
    contract: ModuleRuntimeContractV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "display_name": _require_str(payload, "display_name"),
        "module_family": module_family,
        "accepts": _require_str_list(payload, "accepts"),
        "produces": _require_str_list(payload, "produces"),
        "currently_implemented": _require_bool(payload, "currently_implemented"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "side_effect_free": _require_bool(payload, "side_effect_free"),
        "requires_model": _require_bool(payload, "requires_model"),
        "requires_network": _require_bool(payload, "requires_network"),
        "requires_external_service": _require_bool(payload, "requires_external_service"),
        "requires_credentials": _require_bool(payload, "requires_credentials"),
        "deterministic": _require_bool(payload, "deterministic"),
    }
    if contract["runtime_ready"] and not contract["currently_implemented"]:
        raise ValueError(
            "Module runtime contract runtime_ready=true requires currently_implemented=true"
        )
    if (
        contract["module_id"] == "vector_stager"
        and contract["runtime_ready"]
        and (
            contract["requires_model"]
            or contract["requires_network"]
            or contract["requires_external_service"]
            or contract["requires_credentials"]
            or not contract["deterministic"]
        )
    ):
        raise ValueError(
            "Module runtime contract vector_stager runtime_ready=true currently requires the "
            "deterministic local boundary without model/network/external dependencies"
        )
    if (
        contract["module_id"] == "embedder"
        and contract["runtime_ready"]
        and (
            contract["requires_model"]
            or contract["requires_network"]
            or contract["requires_external_service"]
            or contract["requires_credentials"]
            or not contract["deterministic"]
        )
    ):
        raise ValueError(
            "Module runtime contract embedder runtime_ready=true currently requires the "
            "deterministic local boundary without model/network/external dependencies"
        )
    if (
        contract["module_id"]
        in {
            "ner",
            "generative_ocr",
            "image_description",
            "table_description",
            "table_to_html",
        }
        and contract["runtime_ready"]
    ):
        raise ValueError(
            f"Module runtime contract {contract['module_id']} must not be "
            "runtime_ready=true in UNS2-S0/S1"
        )
    notes = _optional_notes(payload)
    if notes is not None:
        contract["notes"] = notes
    return contract


def default_module_runtime_contract_registry_v1() -> dict[str, ModuleRuntimeContractV1]:
    return {
        module_id: validate_module_runtime_contract_v1(contract)
        for module_id, contract in _DEFAULT_MODULE_RUNTIME_CONTRACTS_V1.items()
    }
