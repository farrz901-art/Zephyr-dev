from __future__ import annotations

from collections.abc import Mapping
from typing import Literal, TypedDict, TypeGuard, cast

from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRuntimeFamilyV1
from zephyr_core.contracts.v2.workflow_contracts import WorkflowLaneKindV1

MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
ModulePlacementSeverityV1 = Literal["info", "warning", "error"]


class ModulePlacementRuleV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    module_family: ModuleRuntimeFamilyV1
    allowed_after: list[str]
    allowed_before: list[str]
    must_be_after_if_present: list[str]
    must_be_before_if_present: list[str]
    forbidden_after: list[str]
    forbidden_before: list[str]
    requires_lane_kind: list[WorkflowLaneKindV1]
    must_be_lane_start: bool
    must_be_lane_end: bool
    placement_notes: str


class ModulePlacementDiagnosticV1(TypedDict):
    schema_version: Literal[1]
    ok: bool
    module_sequence: list[str]
    lane_kind: str
    errors: list[str]
    warnings: list[str]
    message: str
    severity: ModulePlacementSeverityV1


def _is_placement_severity_v1(value: object) -> TypeGuard[ModulePlacementSeverityV1]:
    return value in ("info", "warning", "error")


def _is_lane_kind_v1(value: object) -> TypeGuard[WorkflowLaneKindV1]:
    return value in ("uns", "it", "vector", "custom")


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


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Module placement contract field '{key}' must be a string")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Module placement contract field '{key}' must be a boolean")
    return value


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Module placement contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Module placement contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _require_lane_kind_list(payload: Mapping[str, object], key: str) -> list[WorkflowLaneKindV1]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Module placement contract field '{key}' must be a list")
    values: list[WorkflowLaneKindV1] = []
    for item in cast("list[object]", raw_value):
        if not _is_lane_kind_v1(item):
            raise ValueError(
                f"Module placement contract field '{key}' entries must be valid lane kinds"
            )
        values.append(item)
    return values


def _placement_rule(
    *,
    module_id: str,
    module_family: ModuleRuntimeFamilyV1,
    allowed_after: list[str],
    allowed_before: list[str],
    must_be_after_if_present: list[str],
    must_be_before_if_present: list[str],
    forbidden_after: list[str],
    forbidden_before: list[str],
    requires_lane_kind: list[WorkflowLaneKindV1],
    must_be_lane_start: bool,
    must_be_lane_end: bool,
    placement_notes: str,
) -> ModulePlacementRuleV1:
    return {
        "schema_version": MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION,
        "module_id": module_id,
        "module_family": module_family,
        "allowed_after": allowed_after,
        "allowed_before": allowed_before,
        "must_be_after_if_present": must_be_after_if_present,
        "must_be_before_if_present": must_be_before_if_present,
        "forbidden_after": forbidden_after,
        "forbidden_before": forbidden_before,
        "requires_lane_kind": requires_lane_kind,
        "must_be_lane_start": must_be_lane_start,
        "must_be_lane_end": must_be_lane_end,
        "placement_notes": placement_notes,
    }


_DEFAULT_MODULE_PLACEMENT_RULES_V1: dict[str, ModulePlacementRuleV1] = {
    "source_file_loader": _placement_rule(
        module_id="source_file_loader",
        module_family="source",
        allowed_after=[],
        allowed_before=[
            "partition",
            "extract",
            "stage",
            "destination_boundary",
        ],
        must_be_after_if_present=[],
        must_be_before_if_present=[],
        forbidden_after=[
            "partition",
            "chunk",
            "embed",
            "extract",
            "enrich",
            "stage",
            "destination",
        ],
        forbidden_before=[],
        requires_lane_kind=["uns", "vector", "custom"],
        must_be_lane_start=True,
        must_be_lane_end=False,
        placement_notes="Source file loader is a lane-start boundary only.",
    ),
    "it_record_reader": _placement_rule(
        module_id="it_record_reader",
        module_family="source",
        allowed_after=[],
        allowed_before=["stage", "destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=[],
        forbidden_after=[
            "partition",
            "chunk",
            "embed",
            "extract",
            "enrich",
            "stage",
            "destination",
        ],
        forbidden_before=[],
        requires_lane_kind=["it", "custom"],
        must_be_lane_start=True,
        must_be_lane_end=False,
        placement_notes="IT record reader is a lane-start source-stage boundary.",
    ),
    "uns_partitioner": _placement_rule(
        module_id="uns_partitioner",
        module_family="partition",
        allowed_after=["source"],
        allowed_before=[
            "chunk",
            "enrich",
            "extract",
            "stage",
            "destination_boundary",
        ],
        must_be_after_if_present=["source_file_loader"],
        must_be_before_if_present=[
            "chunker",
            "embedder",
            "extract",
            "destination_boundary",
            "package_event_builder",
            "package_document_builder",
            "package_object_builder",
        ],
        forbidden_after=["chunk", "embed", "extract", "enrich", "stage", "destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "vector", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes=(
            "Partitioner must follow source when present and precede downstream transforms."
        ),
    ),
    "chunker": _placement_rule(
        module_id="chunker",
        module_family="chunk",
        allowed_after=["partition", "enrich"],
        allowed_before=["embed", "extract", "stage", "destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["embedder", "extract", "destination_boundary", "vector_stager"],
        forbidden_after=["embed", "extract", "stage", "destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "vector", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes=(
            "Chunker is valid only when at least one prior module family is partition or enrich."
        ),
    ),
    "embedder": _placement_rule(
        module_id="embedder",
        module_family="embed",
        allowed_after=["partition", "chunk", "enrich"],
        allowed_before=["extract", "stage", "destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["extract", "destination_boundary", "vector_stager"],
        forbidden_after=["stage", "destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "vector", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes=(
            "Embedder is valid only when at least one prior module family is partition, "
            "chunk, or enrich."
        ),
    ),
    "vector_stager": _placement_rule(
        module_id="vector_stager",
        module_family="stage",
        allowed_after=["embed"],
        allowed_before=["destination_boundary"],
        must_be_after_if_present=["embedder"],
        must_be_before_if_present=["destination_boundary"],
        forbidden_after=["destination"],
        forbidden_before=["source", "partition"],
        requires_lane_kind=["vector", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes=(
            "Vector stager must follow embedder and stay before the destination boundary."
        ),
    ),
    "extract": _placement_rule(
        module_id="extract",
        module_family="extract",
        allowed_after=["partition", "chunk", "enrich"],
        allowed_before=["stage", "destination_boundary"],
        must_be_after_if_present=["chunker", "table_description", "image_description"],
        must_be_before_if_present=["destination_boundary"],
        forbidden_after=["destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes=(
            "Extract must follow partition and must come after chunker or description "
            "modules if they are present."
        ),
    ),
    "ner": _placement_rule(
        module_id="ner",
        module_family="enrich",
        allowed_after=["partition", "enrich"],
        allowed_before=["chunk", "extract", "stage", "destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["chunker", "extract", "destination_boundary"],
        forbidden_after=["source", "destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes="NER is deferred enrichment and must remain after partition.",
    ),
    "generative_ocr": _placement_rule(
        module_id="generative_ocr",
        module_family="enrich",
        allowed_after=["partition", "enrich"],
        allowed_before=["chunk", "extract", "stage", "destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["chunker", "extract", "destination_boundary"],
        forbidden_after=["source", "destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes="Generative OCR is deferred enrichment and must remain after partition.",
    ),
    "image_description": _placement_rule(
        module_id="image_description",
        module_family="enrich",
        allowed_after=["partition", "enrich"],
        allowed_before=["chunk", "extract", "stage", "destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["extract", "destination_boundary"],
        forbidden_after=["source", "destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes="Image description is deferred enrichment and must remain after partition.",
    ),
    "table_description": _placement_rule(
        module_id="table_description",
        module_family="enrich",
        allowed_after=["partition", "enrich"],
        allowed_before=["chunk", "extract", "stage", "destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["extract", "destination_boundary"],
        forbidden_after=["source", "destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes="Table description is deferred enrichment and must remain after partition.",
    ),
    "table_to_html": _placement_rule(
        module_id="table_to_html",
        module_family="enrich",
        allowed_after=["partition", "enrich"],
        allowed_before=["chunk", "extract", "stage", "destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["chunker", "extract", "destination_boundary"],
        forbidden_after=["source", "destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes="Table-to-HTML is deferred enrichment and must remain after partition.",
    ),
    "package_event_builder": _placement_rule(
        module_id="package_event_builder",
        module_family="stage",
        allowed_after=["source", "partition", "enrich", "chunk", "embed", "extract", "stage"],
        allowed_before=["destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["destination_boundary"],
        forbidden_after=["destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "it", "vector", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes="Package event builder is a dry-run/package staging boundary.",
    ),
    "package_document_builder": _placement_rule(
        module_id="package_document_builder",
        module_family="stage",
        allowed_after=["source", "partition", "enrich", "chunk", "embed", "extract", "stage"],
        allowed_before=["destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["destination_boundary"],
        forbidden_after=["destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "it", "vector", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes="Package document builder is a dry-run/package staging boundary.",
    ),
    "package_object_builder": _placement_rule(
        module_id="package_object_builder",
        module_family="stage",
        allowed_after=["source", "partition", "enrich", "chunk", "embed", "extract", "stage"],
        allowed_before=["destination_boundary"],
        must_be_after_if_present=[],
        must_be_before_if_present=["destination_boundary"],
        forbidden_after=["destination"],
        forbidden_before=[],
        requires_lane_kind=["uns", "it", "vector", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=False,
        placement_notes="Package object builder is a dry-run/package staging boundary.",
    ),
    "destination_boundary": _placement_rule(
        module_id="destination_boundary",
        module_family="destination",
        allowed_after=["source", "partition", "enrich", "chunk", "embed", "extract", "stage"],
        allowed_before=[],
        must_be_after_if_present=[],
        must_be_before_if_present=[],
        forbidden_after=[],
        forbidden_before=["source", "partition", "chunk", "embed", "extract", "enrich", "stage"],
        requires_lane_kind=["uns", "it", "vector", "custom"],
        must_be_lane_start=False,
        must_be_lane_end=True,
        placement_notes=(
            "Destination boundary is a lane-end pseudo module and must terminate the chain."
        ),
    ),
}


def validate_module_placement_rule_v1(payload: Mapping[str, object]) -> ModulePlacementRuleV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module placement rule schema_version must be 1")
    family = payload.get("module_family")
    if not _is_module_runtime_family_v1(family):
        raise ValueError("Module placement rule module_family must be a known family")
    return {
        "schema_version": MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "module_family": family,
        "allowed_after": _require_str_list(payload, "allowed_after"),
        "allowed_before": _require_str_list(payload, "allowed_before"),
        "must_be_after_if_present": _require_str_list(payload, "must_be_after_if_present"),
        "must_be_before_if_present": _require_str_list(payload, "must_be_before_if_present"),
        "forbidden_after": _require_str_list(payload, "forbidden_after"),
        "forbidden_before": _require_str_list(payload, "forbidden_before"),
        "requires_lane_kind": _require_lane_kind_list(payload, "requires_lane_kind"),
        "must_be_lane_start": _require_bool(payload, "must_be_lane_start"),
        "must_be_lane_end": _require_bool(payload, "must_be_lane_end"),
        "placement_notes": _require_str(payload, "placement_notes"),
    }


def validate_module_placement_diagnostic_v1(
    payload: Mapping[str, object],
) -> ModulePlacementDiagnosticV1:
    schema_version = payload.get("schema_version")
    if schema_version != MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Module placement diagnostic schema_version must be 1")
    severity = payload.get("severity")
    if not _is_placement_severity_v1(severity):
        raise ValueError("Module placement diagnostic severity must be info, warning, or error")
    diagnostic: ModulePlacementDiagnosticV1 = {
        "schema_version": MODULE_PLACEMENT_CONTRACT_SCHEMA_VERSION,
        "ok": _require_bool(payload, "ok"),
        "module_sequence": _require_str_list(payload, "module_sequence"),
        "lane_kind": _require_str(payload, "lane_kind"),
        "errors": _require_str_list(payload, "errors"),
        "warnings": _require_str_list(payload, "warnings"),
        "message": _require_str(payload, "message"),
        "severity": severity,
    }
    if diagnostic["ok"] and diagnostic["errors"]:
        raise ValueError("Module placement diagnostic ok=true cannot include errors")
    return diagnostic


def default_module_placement_rule_registry_v1() -> dict[str, ModulePlacementRuleV1]:
    return {
        module_id: validate_module_placement_rule_v1(contract)
        for module_id, contract in _DEFAULT_MODULE_PLACEMENT_RULES_V1.items()
    }
