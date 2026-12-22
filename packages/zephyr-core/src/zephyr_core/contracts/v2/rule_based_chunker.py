"""Compatibility wrapper for the rule-based UNS chunker runtime.

The actual implementation lives in `uns_stream.chunking.rule_based`.
This wrapper exists to preserve S2 imports during the S2.5 migration.
New code should import from `uns_stream.chunking.rule_based`.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from zephyr_core.contracts.v2.chunk_contracts import (
    ChunkingConfigV1,
    ChunkingResultV1,
    ChunkManifestV1,
    ChunkV1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1


def build_chunk_id_v1(*args: Any, **kwargs: Any) -> str:
    from uns_stream.chunking.rule_based import build_chunk_id_v1 as runtime_impl

    return runtime_impl(*args, **kwargs)


def default_chunking_config_v1(*args: Any, **kwargs: Any) -> ChunkingConfigV1:
    from uns_stream.chunking.rule_based import default_chunking_config_v1 as runtime_impl

    return runtime_impl(*args, **kwargs)


def read_chunk_manifest_v1(path: str | Path) -> ChunkManifestV1:
    from uns_stream.chunking.rule_based import read_chunk_manifest_v1 as runtime_impl

    return runtime_impl(path)


def read_chunks_jsonl_v1(
    path: str | Path,
    *,
    manifest: ChunkManifestV1 | None = None,
) -> list[ChunkV1]:
    from uns_stream.chunking.rule_based import read_chunks_jsonl_v1 as runtime_impl

    return runtime_impl(path, manifest=manifest)


def run_rule_based_chunker_v1(
    *,
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    input_artifact_kind: str,
    input_artifact_id: str | None,
    context: ModuleRunContextV1,
    config: ChunkingConfigV1,
    output_dir: str | Path,
) -> ChunkingResultV1:
    from uns_stream.chunking.rule_based import run_rule_based_chunker_v1 as runtime_impl

    return runtime_impl(
        input_payload=input_payload,
        input_artifact_kind=input_artifact_kind,
        input_artifact_id=input_artifact_id,
        context=context,
        config=config,
        output_dir=output_dir,
    )


def write_chunk_manifest_v1(path: str | Path, manifest: ChunkManifestV1) -> None:
    from uns_stream.chunking.rule_based import write_chunk_manifest_v1 as runtime_impl

    runtime_impl(path, manifest)


def write_chunks_jsonl_v1(path: str | Path, chunks: list[ChunkV1]) -> str:
    from uns_stream.chunking.rule_based import write_chunks_jsonl_v1 as runtime_impl

    return runtime_impl(path, chunks)


__all__ = [
    "build_chunk_id_v1",
    "default_chunking_config_v1",
    "read_chunk_manifest_v1",
    "read_chunks_jsonl_v1",
    "run_rule_based_chunker_v1",
    "write_chunk_manifest_v1",
    "write_chunks_jsonl_v1",
]
