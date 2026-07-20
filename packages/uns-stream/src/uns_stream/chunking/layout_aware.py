"""Deterministic layout-aware chunking over validated P5-G04 candidates."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, cast

from uns_stream.chunking.rule_based import write_chunk_manifest_v1, write_chunks_jsonl_v1
from uns_stream.chunking.rule_based_strategies import build_chunk_id_v1
from uns_stream.chunking.strategy_registry import resolve_runtime_chunking_strategy_v1
from uns_stream.table_layout_candidate import validate_table_layout_candidate_v1
from zephyr_core.contracts.v2.chunk_contracts import (
    CHUNK_CONTRACT_SCHEMA_VERSION,
    ChunkingConfigV1,
    ChunkingResultV1,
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
    validate_module_artifact_ref_v1,
    validate_module_run_context_v1,
    validate_module_run_input_v1,
    validate_module_run_output_v1,
    validate_module_run_receipt_v1,
)

P5_LAYOUT_AWARE_CHUNKER_PHASE: Final[str] = "Kernel-P-Phase5-P5-G08"
_PRODUCER: Final[str] = "uns_stream.chunking.layout_aware.run_layout_aware_chunker_v1"
_LIMIT_KEYS: Final[frozenset[str]] = frozenset(
    {"max_pages", "max_regions", "max_chunks", "max_total_text_chars"}
)


@dataclass(frozen=True, slots=True)
class LayoutAwareChunkerLimits:
    max_pages: int = 64
    max_regions: int = 16_384
    max_chunks: int = 32_768
    max_total_text_chars: int = 8_000_000


def default_layout_aware_chunking_config_v1(
    *,
    max_chars: int = 2_000,
    include_empty: bool = False,
    preserve_metadata: bool = True,
) -> ChunkingConfigV1:
    return validate_chunking_config_v1(
        {
            "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
            "strategy": "layout_aware",
            "max_chars": max_chars,
            "overlap_chars": 0,
            "include_empty": include_empty,
            "preserve_metadata": preserve_metadata,
            "title_element_types": [],
        }
    )


def default_layout_aware_chunker_limits_v1() -> LayoutAwareChunkerLimits:
    return LayoutAwareChunkerLimits()


def _canonical_json(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def validate_layout_aware_chunker_limits_v1(
    limits: LayoutAwareChunkerLimits,
) -> LayoutAwareChunkerLimits:
    values = (
        limits.max_pages,
        limits.max_regions,
        limits.max_chunks,
        limits.max_total_text_chars,
    )
    if any(type(value) is not int or value <= 0 for value in values):
        raise ValueError("Layout-aware chunker limits must be positive integers")
    return limits


def layout_aware_chunker_limits_snapshot_v1(
    limits: LayoutAwareChunkerLimits,
) -> dict[str, int]:
    validated = validate_layout_aware_chunker_limits_v1(limits)
    return {
        "max_pages": validated.max_pages,
        "max_regions": validated.max_regions,
        "max_chunks": validated.max_chunks,
        "max_total_text_chars": validated.max_total_text_chars,
    }


def layout_aware_chunker_limits_from_snapshot_v1(
    payload: Mapping[str, object],
) -> LayoutAwareChunkerLimits:
    if frozenset(payload) != _LIMIT_KEYS:
        raise ValueError("Layout-aware chunker limit snapshot fields are invalid")
    values = {key: payload[key] for key in _LIMIT_KEYS}
    if any(type(value) is not int for value in values.values()):
        raise ValueError("Layout-aware chunker limit snapshot values must be integers")
    return validate_layout_aware_chunker_limits_v1(
        LayoutAwareChunkerLimits(
            max_pages=cast("int", values["max_pages"]),
            max_regions=cast("int", values["max_regions"]),
            max_chunks=cast("int", values["max_chunks"]),
            max_total_text_chars=cast("int", values["max_total_text_chars"]),
        )
    )


def validate_layout_aware_chunking_config_v1(
    config: Mapping[str, object],
) -> ChunkingConfigV1:
    validated = validate_chunking_config_v1(config)
    if validated["strategy"] != "layout_aware":
        raise ValueError("Layout-aware chunker requires strategy=layout_aware")
    if validated["overlap_chars"] != 0:
        raise ValueError("Layout-aware chunker does not support overlap_chars")
    if validated["title_element_types"]:
        raise ValueError("Layout-aware chunker does not support title_element_types")
    if validated.get("metadata"):
        raise ValueError("Layout-aware chunker does not persist arbitrary config metadata")
    if "metadata" not in validated:
        return validated
    safe_config = dict(validated)
    del safe_config["metadata"]
    return validate_chunking_config_v1(safe_config)


def _artifact_ref(
    *, artifact_kind: str, artifact_id: str, path: Path, media_type: str
) -> ModuleArtifactRefV1:
    return validate_module_artifact_ref_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "artifact_kind": artifact_kind,
            "artifact_id": artifact_id,
            "path": str(path.resolve()),
            "sha256": _sha256_path(path),
            "size_bytes": path.stat().st_size,
            "media_type": media_type,
            "metadata": {
                "phase": P5_LAYOUT_AWARE_CHUNKER_PHASE,
                "producer": _PRODUCER,
                "visibility": "operator",
            },
        }
    )


def _window_ranges(text_length: int, max_chars: int) -> Sequence[tuple[int, int]]:
    if text_length == 0:
        return ((0, 0),)
    return tuple(
        (start, min(start + max_chars, text_length)) for start in range(0, text_length, max_chars)
    )


def build_layout_aware_chunks_v1(
    *,
    candidate_payload: Mapping[str, object],
    config: ChunkingConfigV1,
    limits: LayoutAwareChunkerLimits | None = None,
) -> list[ChunkV1]:
    """Build explainable chunks without promoting provider layout to truth."""

    candidate = validate_table_layout_candidate_v1(candidate_payload)
    validated_config = validate_layout_aware_chunking_config_v1(config)
    validated_limits = validate_layout_aware_chunker_limits_v1(
        limits or default_layout_aware_chunker_limits_v1()
    )

    pages = cast("list[int]", candidate["page_indices"])
    regions = cast("list[Mapping[str, object]]", candidate["layout_regions"])
    counts = cast("Mapping[str, object]", candidate["counts"])
    if len(pages) > validated_limits.max_pages:
        raise ValueError("Layout-aware candidate exceeds max_pages")
    if len(regions) > validated_limits.max_regions:
        raise ValueError("Layout-aware candidate exceeds max_regions")
    total_text_chars = counts.get("total_text_chars")
    if (
        type(total_text_chars) is not int
        or total_text_chars > validated_limits.max_total_text_chars
    ):
        raise ValueError("Layout-aware candidate exceeds max_total_text_chars")

    region_by_id = {cast("str", region["region_id"]): region for region in regions}
    candidate_id = cast("str", candidate["candidate_id"])
    candidate_sha256 = _sha256_text(_canonical_json(candidate))
    config_sha256 = _sha256_text(_canonical_json(validated_config))
    chunks: list[ChunkV1] = []
    orders = cast("list[Mapping[str, object]]", candidate["reading_order_candidates"])
    for order in orders:
        page_index = cast("int", order["page_index"])
        page_ref = cast("str", order["page_ref"])
        for region_ref in cast("list[str]", order["region_refs"]):
            region = region_by_id[region_ref]
            text = cast("str", region["text"])
            if not validated_config["include_empty"] and not text.strip():
                continue
            for char_start, char_end in _window_ranges(len(text), validated_config["max_chars"]):
                chunk_text = text[char_start:char_end]
                if not validated_config["include_empty"] and not chunk_text.strip():
                    continue
                if len(chunks) >= validated_limits.max_chunks:
                    raise ValueError("Layout-aware result exceeds max_chunks")
                chunk_index = len(chunks)
                text_sha256 = _sha256_text(chunk_text)
                source_element_ids = list(cast("list[str]", region["element_refs"]))
                chunk_id = build_chunk_id_v1(
                    strategy="layout_aware",
                    chunk_index=chunk_index,
                    text_sha256=text_sha256,
                    source_artifact_kind="table_layout_candidate",
                    source_artifact_id=candidate_id,
                    source_element_ids=source_element_ids,
                    source_node_ids=[region_ref],
                    source_page_refs=[page_ref],
                    config_sha256=config_sha256,
                )
                source: ChunkSourceRefV1 = {
                    "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
                    "source_artifact_kind": "table_layout_candidate",
                    "source_artifact_id": candidate_id,
                    "source_element_ids": source_element_ids,
                    "source_node_ids": [region_ref],
                    "source_page_refs": [page_ref],
                    "source_sha256": candidate_sha256,
                    "page_number": page_index + 1,
                    "metadata": {
                        "artifact_ref": candidate["artifact_ref"],
                        "source_ref": candidate["source_ref"],
                        "truth_status": "candidate_not_truth",
                    },
                }
                metadata: dict[str, Any] = {
                    "config_sha256": config_sha256,
                    "boundary_policy": {
                        "page_boundary": "preserved",
                        "region_boundary": "preserved",
                        "oversized_region": "deterministic_character_window",
                        "reading_order_status": order["order_status"],
                    },
                    "layout_region_kind": region["region_kind"],
                    "layout_quality_status": region["quality_status"],
                    "layout_exact_content_status": region["exact_content_status"],
                    "provider_layout_truth_claimed": False,
                }
                if validated_config["preserve_metadata"]:
                    metadata["layout_region_bbox"] = region["bbox"]
                    metadata["layout_reading_order_rank"] = region["reading_order_rank"]
                chunks.append(
                    validate_chunk_v1(
                        {
                            "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
                            "chunk_id": chunk_id,
                            "chunk_index": chunk_index,
                            "strategy": "layout_aware",
                            "text": chunk_text,
                            "text_sha256": text_sha256,
                            "char_start": char_start,
                            "char_end": char_end,
                            "source": source,
                            "metadata": metadata,
                        }
                    )
                )
    return chunks


def run_layout_aware_chunker_v1(
    *,
    candidate_payload: Mapping[str, object],
    context: ModuleRunContextV1,
    config: ChunkingConfigV1,
    output_dir: str | Path,
    limits: LayoutAwareChunkerLimits | None = None,
) -> ChunkingResultV1:
    """Persist the standard chunk pair for one validated layout candidate."""

    validated_context = validate_module_run_context_v1(context)
    if validated_context["module_id"] != "chunker":
        raise ValueError("ModuleRunContextV1.module_id must be chunker")
    candidate = validate_table_layout_candidate_v1(candidate_payload)
    validated_config = validate_layout_aware_chunking_config_v1(config)
    validated_limits = validate_layout_aware_chunker_limits_v1(
        limits or default_layout_aware_chunker_limits_v1()
    )
    resolution = resolve_runtime_chunking_strategy_v1(
        requested_strategy_id="layout_aware",
        input_artifact_kind="table_layout_candidate",
        allow_model_required=False,
        allow_network_required=False,
        allow_embedding_required=False,
    )
    if not resolution["ok"] or resolution["resolved_strategy_id"] != "layout_aware":
        raise ValueError("Layout-aware strategy is not runtime-ready")
    chunks = build_layout_aware_chunks_v1(
        candidate_payload=candidate,
        config=validated_config,
        limits=validated_limits,
    )
    output_root = Path(output_dir).resolve()
    if output_root.exists() and any(output_root.iterdir()):
        raise ValueError("Layout-aware output directory must be empty")
    output_root.mkdir(parents=True, exist_ok=True)
    chunks_path = output_root / "chunks.jsonl"
    manifest_path = output_root / "chunk_manifest.json"
    chunks_sha256 = write_chunks_jsonl_v1(chunks_path, chunks)
    candidate_sha256 = _sha256_text(_canonical_json(candidate))
    config_sha256 = _sha256_text(_canonical_json(validated_config))
    limits_snapshot = layout_aware_chunker_limits_snapshot_v1(validated_limits)
    limits_sha256 = _sha256_text(_canonical_json(limits_snapshot))
    manifest: ChunkManifestV1 = validate_chunk_manifest_v1(
        {
            "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
            "module_id": "chunker",
            "strategy": "layout_aware",
            "chunk_count": len(chunks),
            "chunks_sha256": chunks_sha256,
            "chunks_path": str(chunks_path),
            "config_sha256": config_sha256,
            "source_artifact_kind": "table_layout_candidate",
            "source_artifact_id": candidate["candidate_id"],
            "run_id": validated_context["run_id"],
            "workflow_plan_id": validated_context["workflow_plan_id"],
            "compile_id": validated_context["compile_id"],
            "metadata": {
                "candidate_sha256": candidate_sha256,
                "candidate_truth_status": "candidate_not_truth",
                "chunking_config": dict(validated_config),
                "layout_aware_limits": limits_snapshot,
                "layout_aware_limits_sha256": limits_sha256,
                "layout_reading_order_truth_claimed": False,
                "source_ref": candidate["source_ref"],
            },
        }
    )
    write_chunk_manifest_v1(manifest_path, manifest)
    chunks_ref = _artifact_ref(
        artifact_kind="chunks",
        artifact_id=f"chunks_v1_{chunks_sha256[:24]}",
        path=chunks_path,
        media_type="application/jsonl",
    )
    manifest_ref = _artifact_ref(
        artifact_kind="chunk_manifest",
        artifact_id=f"chunk_manifest_v1_{chunks_sha256[:24]}",
        path=manifest_path,
        media_type="application/json",
    )
    input_ref = validate_module_artifact_ref_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "artifact_kind": "table_layout_candidate",
            "artifact_id": candidate["candidate_id"],
            "path": None,
            "sha256": candidate_sha256,
            "size_bytes": len(_canonical_json(candidate).encode("utf-8")),
            "media_type": "application/json",
        }
    )
    module_input = validate_module_run_input_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "chunker",
            "input_artifact_kind": "table_layout_candidate",
            "input_ref": input_ref,
            "context": validated_context,
            "parameters": {
                **dict(validated_config),
                "layout_aware_limits": limits_snapshot,
                "layout_aware_limits_sha256": limits_sha256,
            },
        }
    )
    module_output = validate_module_run_output_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "chunker",
            "output_artifact_kind": "chunks",
            "output_ref": chunks_ref,
            "metadata": {"manifest_path": str(manifest_path)},
        }
    )
    receipt = validate_module_run_receipt_v1(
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
    return validate_chunking_result_v1(
        {
            "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
            "chunks": chunks,
            "manifest": manifest,
            "receipt": receipt,
        }
    )


__all__ = [
    "LayoutAwareChunkerLimits",
    "P5_LAYOUT_AWARE_CHUNKER_PHASE",
    "build_layout_aware_chunks_v1",
    "default_layout_aware_chunker_limits_v1",
    "default_layout_aware_chunking_config_v1",
    "layout_aware_chunker_limits_from_snapshot_v1",
    "layout_aware_chunker_limits_snapshot_v1",
    "run_layout_aware_chunker_v1",
    "validate_layout_aware_chunker_limits_v1",
    "validate_layout_aware_chunking_config_v1",
]
