from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, cast

from zephyr_core.contracts.v2.chunk_contracts import (
    CHUNK_CONTRACT_SCHEMA_VERSION,
    ChunkingConfigV1,
    ChunkingStrategyV1,
    ChunkSourceRefV1,
    ChunkV1,
    validate_chunk_v1,
)


@dataclass(frozen=True, slots=True)
class NormalizedInputUnit:
    source_id: str
    source_ref: str | None
    text: str
    page_number: int | None
    element_type: str | None
    metadata: dict[str, Any]


@dataclass(frozen=True, slots=True)
class _UnitSpan:
    unit: NormalizedInputUnit
    start: int
    end: int


@dataclass(frozen=True, slots=True)
class RuleBasedStrategyResult:
    chunks: list[ChunkV1]
    manifest_metadata: dict[str, Any] | None


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise TypeError(f"Chunker payload is not JSON-serializable: {exc}") from exc


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _join_units(units: Sequence[NormalizedInputUnit]) -> tuple[str, list[_UnitSpan]]:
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


def _ordered_unique_source_ids(units: Sequence[NormalizedInputUnit]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for unit in units:
        if unit.source_id in seen:
            continue
        seen.add(unit.source_id)
        ordered.append(unit.source_id)
    return ordered


def _ordered_unique_source_refs(units: Sequence[NormalizedInputUnit]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for unit in units:
        if unit.source_ref is None or unit.source_ref in seen:
            continue
        seen.add(unit.source_ref)
        ordered.append(unit.source_ref)
    return ordered


def _ordered_unique_input_hashes(units: Sequence[NormalizedInputUnit]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for unit in units:
        value = unit.metadata.get("content_sha256")
        if not isinstance(value, str) or value in seen:
            continue
        seen.add(value)
        ordered.append(value)
    return ordered


def _shared_page_number(units: Sequence[NormalizedInputUnit]) -> int | None:
    page_numbers = {unit.page_number for unit in units}
    if len(page_numbers) == 1:
        return next(iter(page_numbers))
    return None


def _source_metadata(
    *,
    units: Sequence[NormalizedInputUnit],
    preserve_metadata: bool,
) -> dict[str, Any] | None:
    metadata: dict[str, Any] = {
        "source_element_types": [unit.element_type for unit in units],
    }
    source_refs = _ordered_unique_source_refs(units)
    input_hashes = _ordered_unique_input_hashes(units)
    if source_refs:
        metadata["source_refs"] = source_refs
        if len(source_refs) == 1:
            metadata["source_ref"] = source_refs[0]
    if input_hashes:
        metadata["input_content_sha256es"] = input_hashes
        if len(input_hashes) == 1:
            metadata["input_content_sha256"] = input_hashes[0]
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
    source_node_ids: list[str] | None = None,
    source_page_refs: list[str] | None = None,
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
    # Optional G08 refs are omitted for legacy strategies so existing IDs stay stable.
    if source_node_ids is not None:
        material["source_node_ids"] = list(source_node_ids)
    if source_page_refs is not None:
        material["source_page_refs"] = list(source_page_refs)
    return f"chunk_v1_{_sha256_text(_canonical_json_text(material))}"


def _chunk_source_ref(
    *,
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_sha256: str | None,
    units: Sequence[NormalizedInputUnit],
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
    units: Sequence[NormalizedInputUnit],
    preserve_metadata: bool,
    extra_metadata: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    metadata: dict[str, Any] = {
        "source_element_types": [unit.element_type for unit in units],
    }
    source_refs = _ordered_unique_source_refs(units)
    input_hashes = _ordered_unique_input_hashes(units)
    if source_refs:
        metadata["source_refs"] = source_refs
        if len(source_refs) == 1:
            metadata["source_ref"] = source_refs[0]
    if input_hashes:
        metadata["input_content_sha256es"] = input_hashes
        if len(input_hashes) == 1:
            metadata["input_content_sha256"] = input_hashes[0]
    if preserve_metadata:
        metadata["source_metadata"] = [dict(unit.metadata) for unit in units]
    if extra_metadata is not None:
        metadata.update(dict(extra_metadata))
    return metadata if metadata else None


def _build_chunks_from_units(
    *,
    units: Sequence[NormalizedInputUnit],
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
        boundary_policy = {
            "strategy": strategy,
            "max_chars": config["max_chars"],
            "overlap_chars": config["overlap_chars"],
            "split_policy": "deterministic_character_window",
            "empty_policy": "skip_empty_chunks"
            if not config["include_empty"]
            else "emit_empty_sentinel_chunk",
            "source_ref_policy": "preserve_public_element_source_ref_metadata",
        }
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
            extra_metadata={
                "boundary_policy": boundary_policy,
                **dict(extra_chunk_metadata or {}),
            },
        )
        if metadata is not None:
            chunk["metadata"] = metadata
        chunks.append(validate_chunk_v1(chunk))
    return chunks


def _by_character_chunks(
    *,
    units: Sequence[NormalizedInputUnit],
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
    units: Sequence[NormalizedInputUnit],
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_sha256: str,
    config: ChunkingConfigV1,
    config_sha256: str,
) -> list[ChunkV1]:
    grouped: dict[int | None, list[NormalizedInputUnit]] = defaultdict(list)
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
    units: Sequence[NormalizedInputUnit],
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

    sections: list[list[NormalizedInputUnit]] = []
    current_section: list[NormalizedInputUnit] = []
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


def _page_manifest_metadata(units: Sequence[NormalizedInputUnit]) -> dict[str, Any]:
    return {
        "page_numbers": cast(
            "list[object]",
            sorted(
                page_number
                for page_number in {unit.page_number for unit in units}
                if page_number is not None
            )
            + ([None] if any(unit.page_number is None for unit in units) else []),
        ),
    }


def run_rule_based_strategy_v1(
    *,
    strategy: ChunkingStrategyV1,
    units: Sequence[NormalizedInputUnit],
    source_artifact_kind: str,
    source_artifact_id: str | None,
    source_sha256: str,
    config: ChunkingConfigV1,
    config_sha256: str,
) -> RuleBasedStrategyResult:
    if strategy == "by_character":
        return RuleBasedStrategyResult(
            chunks=_by_character_chunks(
                units=units,
                source_artifact_kind=source_artifact_kind,
                source_artifact_id=source_artifact_id,
                source_sha256=source_sha256,
                config=config,
                config_sha256=config_sha256,
            ),
            manifest_metadata=None,
        )
    if strategy == "by_page":
        return RuleBasedStrategyResult(
            chunks=_by_page_chunks(
                units=units,
                source_artifact_kind=source_artifact_kind,
                source_artifact_id=source_artifact_id,
                source_sha256=source_sha256,
                config=config,
                config_sha256=config_sha256,
            ),
            manifest_metadata=_page_manifest_metadata(units),
        )
    if strategy == "by_title":
        chunks, fallback_reason = _by_title_chunks(
            units=units,
            source_artifact_kind=source_artifact_kind,
            source_artifact_id=source_artifact_id,
            source_sha256=source_sha256,
            config=config,
            config_sha256=config_sha256,
        )
        return RuleBasedStrategyResult(
            chunks=chunks,
            manifest_metadata=(
                {"fallback_reason": fallback_reason} if fallback_reason is not None else None
            ),
        )
    raise ValueError(f"Unsupported rule-based chunking strategy: {strategy}")


__all__ = [
    "NormalizedInputUnit",
    "RuleBasedStrategyResult",
    "build_chunk_id_v1",
    "run_rule_based_strategy_v1",
]
