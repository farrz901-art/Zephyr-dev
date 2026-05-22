from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2.chunk_contracts import (
    CHUNK_CONTRACT_SCHEMA_VERSION,
    ChunkingConfigV1,
    ChunkingResultV1,
    ChunkingStrategyV1,
    ChunkManifestV1,
    ChunkSourceRefV1,
    ChunkV1,
    validate_chunk_manifest_v1,
    validate_chunk_v1,
    validate_chunking_config_v1,
    validate_chunking_result_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    ModuleRunContextV1,
    ModuleRunInputV1,
    ModuleRunOutputV1,
    ModuleRunReceiptV1,
    validate_module_artifact_ref_v1,
    validate_module_run_context_v1,
    validate_module_run_input_v1,
    validate_module_run_output_v1,
    validate_module_run_receipt_v1,
)

_SUPPORTED_INPUT_ARTIFACT_KINDS = {"partition_elements", "cleaned_elements", "text_documents"}
_DEFAULT_TITLE_ELEMENT_TYPES = ["Title", "Header", "SectionHeader", "Heading"]


@dataclass(frozen=True, slots=True)
class _NormalizedInputUnit:
    source_id: str
    text: str
    page_number: int | None
    element_type: str | None
    metadata: dict[str, Any]


@dataclass(frozen=True, slots=True)
class _UnitSpan:
    unit: _NormalizedInputUnit
    start: int
    end: int


def _canonical_json_text(payload: object, *, pretty: bool = False) -> str:
    try:
        if pretty:
            return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise TypeError(f"Chunker payload is not JSON-serializable: {exc}") from exc


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_bytes(content.encode("utf-8"))
    tmp_path.replace(path)


def _require_mapping_list(value: object, *, field_name: str) -> list[Mapping[str, object]]:
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list")
    items: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError(f"{field_name} entries must be objects")
        items.append(cast("Mapping[str, object]", item))
    return items


def _require_optional_mapping(
    value: object,
    *,
    field_name: str,
) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be an object or null")
    return dict(cast("Mapping[str, Any]", value))


def _coerce_text(value: object, *, field_name: str) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string or null")
    return value


def _coerce_optional_str(value: object, *, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string or null")
    return value


def _coerce_optional_page_number(value: object, *, field_name: str) -> int | None:
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{field_name} must be an integer or null")
    return value


def _normalize_element_type(item: Mapping[str, object], metadata: Mapping[str, Any]) -> str | None:
    for key in ("type", "category"):
        value = item.get(key)
        if isinstance(value, str):
            return value
    for key in ("type", "category"):
        value = metadata.get(key)
        if isinstance(value, str):
            return value
    return None


def _normalize_input_items(
    *,
    input_payload: object,
    input_artifact_kind: str,
) -> list[Mapping[str, object]]:
    if input_artifact_kind not in _SUPPORTED_INPUT_ARTIFACT_KINDS:
        raise ValueError(
            f"Unsupported input_artifact_kind for rule-based chunker: {input_artifact_kind}"
        )
    if isinstance(input_payload, Mapping):
        payload = cast("Mapping[str, object]", input_payload)
        if input_artifact_kind == "text_documents":
            if "documents" in payload:
                return _require_mapping_list(payload.get("documents"), field_name="documents")
        else:
            if "elements" in payload:
                return _require_mapping_list(payload.get("elements"), field_name="elements")
            partition_result = payload.get("partition_result")
            if isinstance(partition_result, Mapping) and "elements" in partition_result:
                return _require_mapping_list(
                    cast("Mapping[str, object]", partition_result).get("elements"),
                    field_name="partition_result.elements",
                )
        raise ValueError(f"Unsupported input payload shape for {input_artifact_kind}")
    if isinstance(input_payload, list):
        field_name = "documents" if input_artifact_kind == "text_documents" else "elements"
        return _require_mapping_list(cast("list[object]", input_payload), field_name=field_name)
    raise TypeError("input_payload must be an object or list")


def _normalize_units(
    *,
    input_payload: object,
    input_artifact_kind: str,
) -> list[_NormalizedInputUnit]:
    raw_items = _normalize_input_items(
        input_payload=input_payload,
        input_artifact_kind=input_artifact_kind,
    )
    normalized: list[_NormalizedInputUnit] = []
    fallback_prefix = "document" if input_artifact_kind == "text_documents" else "element"
    for index, item in enumerate(raw_items):
        metadata = _require_optional_mapping(item.get("metadata"), field_name="metadata")
        item_id = _coerce_optional_str(
            item.get("element_id") or item.get("document_id") or item.get("id"),
            field_name="element_id",
        )
        source_id = item_id or f"{fallback_prefix}_{index}"
        text = _coerce_text(item.get("text"), field_name="text")
        page_number = _coerce_optional_page_number(
            item.get("page_number", metadata.get("page_number")),
            field_name="page_number",
        )
        normalized.append(
            _NormalizedInputUnit(
                source_id=source_id,
                text=text,
                page_number=page_number,
                element_type=_normalize_element_type(item, metadata),
                metadata=metadata,
            )
        )
    return normalized


def _build_input_sha256(input_payload: object) -> str:
    return _sha256_text(_canonical_json_text(input_payload))


def _config_sha256(config: ChunkingConfigV1) -> str:
    return _sha256_text(_canonical_json_text(config))


def _join_units(units: Sequence[_NormalizedInputUnit]) -> tuple[str, list[_UnitSpan]]:
    parts: list[str] = []
    spans: list[_UnitSpan] = []
    cursor = 0
    for index, unit in enumerate(units):
        if index > 0:
            parts.append("\n")
            cursor += 1
        start = cursor
        parts.append(unit.text)
        cursor += len(unit.text)
        spans.append(_UnitSpan(unit=unit, start=start, end=cursor))
    return "".join(parts), spans


def _window_ranges(
    *,
    total_length: int,
    max_chars: int,
    overlap_chars: int,
) -> list[tuple[int, int]]:
    if total_length == 0:
        return [(0, 0)]
    step = max_chars - overlap_chars
    windows: list[tuple[int, int]] = []
    start = 0
    while start < total_length:
        end = min(start + max_chars, total_length)
        windows.append((start, end))
        if end >= total_length:
            break
        start += step
    return windows


def _ordered_unique_source_ids(units: Sequence[_NormalizedInputUnit]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for unit in units:
        if unit.source_id in seen:
            continue
        seen.add(unit.source_id)
        ordered.append(unit.source_id)
    return ordered


def _shared_page_number(units: Sequence[_NormalizedInputUnit]) -> int | None:
    page_numbers = {unit.page_number for unit in units}
    if len(page_numbers) == 1:
        return next(iter(page_numbers))
    return None


def _source_metadata(
    *,
    units: Sequence[_NormalizedInputUnit],
    preserve_metadata: bool,
) -> dict[str, Any] | None:
    metadata: dict[str, Any] = {
        "source_element_types": [unit.element_type for unit in units],
    }
    if preserve_metadata:
        metadata["source_item_metadata"] = [dict(unit.metadata) for unit in units]
    return metadata if metadata else None


def build_chunk_id_v1(
    *,
    strategy: str,
    chunk_index: int,
    text_sha256: str,
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_element_ids: list[str],
    config_sha256: str,
) -> str:
    material = {
        "chunk_index": chunk_index,
        "config_sha256": config_sha256,
        "source_artifact_id": source_artifact_id,
        "source_artifact_kind": source_artifact_kind,
        "source_element_ids": list(source_element_ids),
        "strategy": strategy,
        "text_sha256": text_sha256,
    }
    return f"chunk_v1_{_sha256_text(_canonical_json_text(material))}"


def _chunk_source_ref(
    *,
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_sha256: str | None,
    units: Sequence[_NormalizedInputUnit],
    preserve_metadata: bool,
    page_number: int | None,
) -> ChunkSourceRefV1:
    source_ref: ChunkSourceRefV1 = {
        "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
        "source_artifact_kind": source_artifact_kind,
        "source_artifact_id": source_artifact_id,
        "source_element_ids": _ordered_unique_source_ids(units),
        "source_sha256": source_sha256,
        "page_number": page_number,
    }
    metadata = _source_metadata(units=units, preserve_metadata=preserve_metadata)
    if metadata is not None:
        source_ref["metadata"] = metadata
    return source_ref


def _build_chunk_metadata(
    *,
    units: Sequence[_NormalizedInputUnit],
    preserve_metadata: bool,
    extra_metadata: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    metadata: dict[str, Any] = {
        "source_element_types": [unit.element_type for unit in units],
    }
    if preserve_metadata:
        metadata["source_metadata"] = [dict(unit.metadata) for unit in units]
    if extra_metadata is not None:
        metadata.update(dict(extra_metadata))
    return metadata if metadata else None


def _artifact_ref_for_path(
    *,
    artifact_kind: str,
    artifact_id: str,
    path: Path,
    media_type: str,
    metadata: Mapping[str, Any] | None = None,
) -> ModuleArtifactRefV1:
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "path": str(path.resolve()),
        "sha256": _sha256_path(path),
        "size_bytes": path.stat().st_size,
        "media_type": media_type,
    }
    if metadata is not None:
        artifact_ref["metadata"] = dict(metadata)
    return validate_module_artifact_ref_v1(artifact_ref)


def _build_chunks_from_units(
    *,
    units: Sequence[_NormalizedInputUnit],
    strategy: ChunkingStrategyV1,
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_sha256: str,
    config: ChunkingConfigV1,
    config_sha256: str,
    starting_chunk_index: int,
    forced_page_number: int | None = None,
    extra_chunk_metadata: Mapping[str, Any] | None = None,
) -> list[ChunkV1]:
    concatenated_text, spans = _join_units(units)
    if not config["include_empty"] and not concatenated_text.strip():
        return []

    chunks: list[ChunkV1] = []
    for window_start, window_end in _window_ranges(
        total_length=len(concatenated_text),
        max_chars=config["max_chars"],
        overlap_chars=config["overlap_chars"],
    ):
        chunk_text = concatenated_text[window_start:window_end]
        if not config["include_empty"] and not chunk_text.strip():
            continue
        overlapping_units = [
            span.unit for span in spans if max(window_start, span.start) < min(window_end, span.end)
        ]
        if not overlapping_units and units:
            overlapping_units = list(units)
        chunk_index = starting_chunk_index + len(chunks)
        text_sha256 = _sha256_text(chunk_text)
        source_element_ids = _ordered_unique_source_ids(overlapping_units)
        chunk_id = build_chunk_id_v1(
            strategy=strategy,
            chunk_index=chunk_index,
            text_sha256=text_sha256,
            source_artifact_kind=source_artifact_kind,
            source_artifact_id=source_artifact_id,
            source_element_ids=source_element_ids,
            config_sha256=config_sha256,
        )
        page_number = (
            forced_page_number
            if forced_page_number is not None
            else _shared_page_number(overlapping_units)
        )
        chunk: ChunkV1 = {
            "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
            "chunk_id": chunk_id,
            "chunk_index": chunk_index,
            "strategy": strategy,
            "text": chunk_text,
            "text_sha256": text_sha256,
            "char_start": window_start,
            "char_end": window_end,
            "source": _chunk_source_ref(
                source_artifact_kind=source_artifact_kind,
                source_artifact_id=source_artifact_id,
                source_sha256=source_sha256,
                units=overlapping_units,
                preserve_metadata=config["preserve_metadata"],
                page_number=page_number,
            ),
        }
        metadata = _build_chunk_metadata(
            units=overlapping_units,
            preserve_metadata=config["preserve_metadata"],
            extra_metadata=extra_chunk_metadata,
        )
        if metadata is not None:
            chunk["metadata"] = metadata
        chunks.append(validate_chunk_v1(chunk))
    return chunks


def _by_character_chunks(
    *,
    units: Sequence[_NormalizedInputUnit],
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_sha256: str,
    config: ChunkingConfigV1,
    config_sha256: str,
) -> list[ChunkV1]:
    return _build_chunks_from_units(
        units=units,
        strategy="by_character",
        source_artifact_kind=source_artifact_kind,
        source_artifact_id=source_artifact_id,
        source_sha256=source_sha256,
        config=config,
        config_sha256=config_sha256,
        starting_chunk_index=0,
    )


def _by_page_chunks(
    *,
    units: Sequence[_NormalizedInputUnit],
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_sha256: str,
    config: ChunkingConfigV1,
    config_sha256: str,
) -> list[ChunkV1]:
    grouped: dict[int | None, list[_NormalizedInputUnit]] = defaultdict(list)
    for unit in units:
        grouped[unit.page_number].append(unit)

    ordered_pages: list[int | None] = cast(
        "list[int | None]",
        sorted(page for page in grouped if page is not None),
    )
    if None in grouped:
        ordered_pages.append(None)

    chunks: list[ChunkV1] = []
    for group_index, page_number in enumerate(ordered_pages):
        page_units = grouped[page_number]
        chunks.extend(
            _build_chunks_from_units(
                units=page_units,
                strategy="by_page",
                source_artifact_kind=source_artifact_kind,
                source_artifact_id=source_artifact_id,
                source_sha256=source_sha256,
                config=config,
                config_sha256=config_sha256,
                starting_chunk_index=len(chunks),
                forced_page_number=page_number,
                extra_chunk_metadata={
                    "page_number": page_number,
                    "page_group_index": group_index,
                    "strategy_detail": "by_page_group",
                },
            )
        )
    return chunks


def _by_title_chunks(
    *,
    units: Sequence[_NormalizedInputUnit],
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_sha256: str,
    config: ChunkingConfigV1,
    config_sha256: str,
) -> tuple[list[ChunkV1], str | None]:
    title_types = set(config["title_element_types"])
    if not any(unit.element_type in title_types for unit in units):
        return (
            _build_chunks_from_units(
                units=units,
                strategy="by_title",
                source_artifact_kind=source_artifact_kind,
                source_artifact_id=source_artifact_id,
                source_sha256=source_sha256,
                config=config,
                config_sha256=config_sha256,
                starting_chunk_index=0,
                extra_chunk_metadata={
                    "fallback_strategy": "by_character",
                    "strategy_detail": "by_title_no_title_fallback",
                },
            ),
            "no_title_elements",
        )

    sections: list[list[_NormalizedInputUnit]] = []
    current_section: list[_NormalizedInputUnit] = []
    for unit in units:
        if current_section and unit.element_type in title_types:
            sections.append(current_section)
            current_section = [unit]
            continue
        current_section.append(unit)
    if current_section:
        sections.append(current_section)

    chunks: list[ChunkV1] = []
    for section_index, section_units in enumerate(sections):
        section_title = (
            section_units[0].text
            if section_units and section_units[0].element_type in title_types
            else None
        )
        chunks.extend(
            _build_chunks_from_units(
                units=section_units,
                strategy="by_title",
                source_artifact_kind=source_artifact_kind,
                source_artifact_id=source_artifact_id,
                source_sha256=source_sha256,
                config=config,
                config_sha256=config_sha256,
                starting_chunk_index=len(chunks),
                extra_chunk_metadata={
                    "section_index": section_index,
                    "section_title": section_title,
                    "strategy_detail": "by_title_section",
                },
            )
        )
    return chunks, None


def default_chunking_config_v1(
    *,
    strategy: ChunkingStrategyV1 = "by_character",
    max_chars: int = 1000,
    overlap_chars: int = 0,
    include_empty: bool = False,
    preserve_metadata: bool = True,
    title_element_types: list[str] | None = None,
) -> ChunkingConfigV1:
    return validate_chunking_config_v1(
        {
            "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
            "strategy": strategy,
            "max_chars": max_chars,
            "overlap_chars": overlap_chars,
            "include_empty": include_empty,
            "preserve_metadata": preserve_metadata,
            "title_element_types": (
                list(title_element_types)
                if title_element_types is not None
                else list(_DEFAULT_TITLE_ELEMENT_TYPES)
            ),
        }
    )


def write_chunks_jsonl_v1(path: str | Path, chunks: Sequence[ChunkV1]) -> str:
    target_path = Path(path)
    lines = "".join(_canonical_json_text(validate_chunk_v1(chunk)) + "\n" for chunk in chunks)
    _atomic_write_text(target_path, lines)
    return _sha256_text(lines)


def read_chunks_jsonl_v1(
    path: str | Path,
    *,
    manifest: ChunkManifestV1 | None = None,
) -> list[ChunkV1]:
    target_path = Path(path)
    try:
        raw_text = target_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"Unable to read chunks.jsonl: {target_path}") from exc
    chunks: list[ChunkV1] = []
    for line_index, line in enumerate(raw_text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON in chunks.jsonl line {line_index}") from exc
        if not isinstance(payload, Mapping):
            raise ValueError(f"chunks.jsonl line {line_index} must be an object")
        chunks.append(validate_chunk_v1(cast("Mapping[str, object]", payload)))
    for expected_index, chunk in enumerate(chunks):
        if chunk["chunk_index"] != expected_index:
            raise ValueError("chunks.jsonl chunk_index values must start at 0 and be contiguous")
    if manifest is not None:
        if len(chunks) != manifest["chunk_count"]:
            raise ValueError("chunks.jsonl chunk_count does not match manifest")
        actual_sha256 = _sha256_text(raw_text)
        if actual_sha256 != manifest["chunks_sha256"]:
            raise ValueError("chunks.jsonl sha256 does not match manifest")
    return chunks


def write_chunk_manifest_v1(path: str | Path, manifest: ChunkManifestV1) -> None:
    target_path = Path(path)
    validated = validate_chunk_manifest_v1(manifest)
    _atomic_write_text(target_path, _canonical_json_text(validated, pretty=True))


def read_chunk_manifest_v1(path: str | Path) -> ChunkManifestV1:
    target_path = Path(path)
    try:
        payload = json.loads(target_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in chunk manifest: {target_path}") from exc
    except OSError as exc:
        raise ValueError(f"Unable to read chunk manifest: {target_path}") from exc
    if not isinstance(payload, Mapping):
        raise ValueError("Chunk manifest JSON must be an object")
    manifest = validate_chunk_manifest_v1(cast("Mapping[str, object]", payload))
    chunks_path = Path(manifest["chunks_path"])
    if not chunks_path.exists():
        raise ValueError(f"Chunk manifest referenced chunks file does not exist: {chunks_path}")
    actual_sha256 = _sha256_path(chunks_path)
    if actual_sha256 != manifest["chunks_sha256"]:
        raise ValueError("Chunk manifest chunks_sha256 does not match chunks.jsonl")
    return manifest


def run_rule_based_chunker_v1(
    *,
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    input_artifact_kind: str,
    input_artifact_id: str | None,
    context: ModuleRunContextV1,
    config: ChunkingConfigV1,
    output_dir: str | Path,
) -> ChunkingResultV1:
    validated_context = validate_module_run_context_v1(context)
    if validated_context["module_id"] != "chunker":
        raise ValueError("ModuleRunContextV1.module_id must be chunker for rule-based chunker")
    validated_config = validate_chunking_config_v1(config)
    input_payload_sha256 = _build_input_sha256(input_payload)
    normalized_units = _normalize_units(
        input_payload=input_payload,
        input_artifact_kind=input_artifact_kind,
    )
    config_sha256 = _config_sha256(validated_config)

    if validated_config["strategy"] == "by_character":
        chunks = _by_character_chunks(
            units=normalized_units,
            source_artifact_kind=input_artifact_kind,
            source_artifact_id=input_artifact_id,
            source_sha256=input_payload_sha256,
            config=validated_config,
            config_sha256=config_sha256,
        )
        manifest_metadata: dict[str, Any] | None = None
    elif validated_config["strategy"] == "by_page":
        chunks = _by_page_chunks(
            units=normalized_units,
            source_artifact_kind=input_artifact_kind,
            source_artifact_id=input_artifact_id,
            source_sha256=input_payload_sha256,
            config=validated_config,
            config_sha256=config_sha256,
        )
        manifest_metadata = {
            "page_numbers": cast(
                "list[object]",
                sorted(
                    page_number
                    for page_number in {unit.page_number for unit in normalized_units}
                    if page_number is not None
                )
                + ([None] if any(unit.page_number is None for unit in normalized_units) else []),
            ),
        }
    else:
        chunks, fallback_reason = _by_title_chunks(
            units=normalized_units,
            source_artifact_kind=input_artifact_kind,
            source_artifact_id=input_artifact_id,
            source_sha256=input_payload_sha256,
            config=validated_config,
            config_sha256=config_sha256,
        )
        manifest_metadata = (
            {"fallback_reason": fallback_reason} if fallback_reason is not None else None
        )

    output_root = Path(output_dir).resolve()
    chunks_path = output_root / "chunks.jsonl"
    manifest_path = output_root / "chunk_manifest.json"
    chunks_sha256 = write_chunks_jsonl_v1(chunks_path, chunks)
    manifest: ChunkManifestV1 = {
        "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
        "module_id": "chunker",
        "strategy": validated_config["strategy"],
        "chunk_count": len(chunks),
        "chunks_sha256": chunks_sha256,
        "chunks_path": str(chunks_path),
        "config_sha256": config_sha256,
        "source_artifact_kind": input_artifact_kind,
        "source_artifact_id": input_artifact_id,
        "run_id": validated_context["run_id"],
        "workflow_plan_id": validated_context["workflow_plan_id"],
        "compile_id": validated_context["compile_id"],
    }
    if manifest_metadata is not None:
        manifest["metadata"] = manifest_metadata
    validated_manifest = validate_chunk_manifest_v1(manifest)
    write_chunk_manifest_v1(manifest_path, validated_manifest)

    chunks_artifact_id = f"chunks_v1_{chunks_sha256[:24]}"
    chunks_ref = _artifact_ref_for_path(
        artifact_kind="chunks",
        artifact_id=chunks_artifact_id,
        path=chunks_path,
        media_type="application/jsonl",
        metadata={
            "chunk_count": len(chunks),
            "strategy": validated_config["strategy"],
        },
    )
    manifest_ref = _artifact_ref_for_path(
        artifact_kind="chunk_manifest",
        artifact_id=f"chunk_manifest_v1_{chunks_sha256[:24]}",
        path=manifest_path,
        media_type="application/json",
        metadata={"chunks_sha256": chunks_sha256},
    )
    input_ref: ModuleArtifactRefV1 = validate_module_artifact_ref_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "artifact_kind": input_artifact_kind,
            "artifact_id": input_artifact_id,
            "path": None,
            "sha256": input_payload_sha256,
            "size_bytes": len(_canonical_json_text(input_payload).encode("utf-8")),
            "media_type": "application/json",
        }
    )
    module_input: ModuleRunInputV1 = validate_module_run_input_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "chunker",
            "input_artifact_kind": input_artifact_kind,
            "input_ref": input_ref,
            "context": validated_context,
            "parameters": dict(validated_config),
        }
    )
    module_output: ModuleRunOutputV1 = validate_module_run_output_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "chunker",
            "output_artifact_kind": "chunks",
            "output_ref": chunks_ref,
            "metadata": {"manifest_path": str(manifest_path.resolve())},
        }
    )
    receipt: ModuleRunReceiptV1 = validate_module_run_receipt_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "chunker",
            "status": "success",
            "runtime_ready": True,
            "side_effect_free": True,
            "started_at_utc": None,
            "finished_at_utc": None,
            "duration_ms": None,
            "input": module_input,
            "output": module_output,
            "error_code": None,
            "error_message": None,
            "retryable": None,
            "artifact_descriptors": [chunks_ref, manifest_ref],
        }
    )
    result: ChunkingResultV1 = {
        "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
        "chunks": chunks,
        "manifest": validated_manifest,
        "receipt": receipt,
    }
    return validate_chunking_result_v1(result)


__all__ = [
    "build_chunk_id_v1",
    "default_chunking_config_v1",
    "read_chunk_manifest_v1",
    "read_chunks_jsonl_v1",
    "run_rule_based_chunker_v1",
    "write_chunk_manifest_v1",
    "write_chunks_jsonl_v1",
]
