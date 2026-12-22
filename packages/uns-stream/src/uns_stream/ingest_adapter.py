from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal, cast

from uns_stream._internal.enhanced_partition import accepted_partition_profiles
from uns_stream.backends.base import PartitionBackend
from uns_stream.backends.http_uns_api import HttpUnsApiBackend
from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    run_safe_local_file_partition_v1,
)
from uns_stream.sources import normalize_uns_input_identity_sha, process_file
from zephyr_core import PartitionResult, PartitionStrategy
from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    FilePartitionConfigV1,
    FilePartitionResultV1,
    LocalFileArtifactV1,
)


def accepted_partition_profiles_for_ingest() -> tuple[str, ...]:
    """Return the supported enhanced partition profiles for ingest CLI validation."""

    return tuple(accepted_partition_profiles())


def build_http_uns_api_backend_for_ingest(
    *,
    url: str,
    api_key: str | None,
    timeout_s: float,
) -> object:
    """Build the UNS API backend through the public ingest adapter seam."""

    return HttpUnsApiBackend(
        url=url,
        api_key=api_key,
        timeout_s=timeout_s,
        transport=None,
    )


def normalize_uns_input_identity_sha_for_ingest(
    *,
    filename: str,
    default_sha: str,
) -> str:
    """Normalize UNS input identity using the supported uns-stream source dispatcher."""

    return normalize_uns_input_identity_sha(filename=filename, default_sha=default_sha)


def default_local_file_partition_config_for_ingest(
    *,
    strategy: Literal["basic_text", "markdown_blocks"] = "basic_text",
    max_bytes: int = 5 * 1024 * 1024,
    encoding: str = "utf-8",
    include_metadata: bool = True,
) -> FilePartitionConfigV1:
    """Build the controlled-runner local file partition config through the ingest seam."""

    return default_file_partition_config_v1(
        strategy=strategy,
        max_bytes=max_bytes,
        encoding=encoding,
        include_metadata=include_metadata,
    )


def run_safe_local_file_partition_for_ingest(
    *,
    input_artifact: LocalFileArtifactV1,
    config: FilePartitionConfigV1,
    output_dir: str | Path,
    run_id: str | None = None,
    workflow_plan_id: str | None = None,
    compile_id: str | None = None,
) -> FilePartitionResultV1:
    """Run the existing local file partition path without exposing partitioning internals."""

    return run_safe_local_file_partition_v1(
        input_artifact=input_artifact,
        config=config,
        output_dir=output_dir,
        run_id=run_id,
        workflow_plan_id=workflow_plan_id,
        compile_id=compile_id,
    )


def process_uns_file_for_ingest(
    *,
    filename: str,
    strategy: PartitionStrategy | None = None,
    unique_element_ids: bool = True,
    backend: object | None = None,
    profile: str | None = None,
    languages: Sequence[str] | None = None,
    detect_language_per_element: bool | None = None,
    language_fallback: object | None = None,
    skip_infer_table_types: Sequence[str] | None = None,
    infer_table_structure: bool | None = None,
    pdf_infer_table_structure: bool | None = None,
    extract_image_block_types: Sequence[str] | None = None,
    extract_image_block_output_dir: str | None = None,
    extract_image_block_to_payload: bool | None = None,
    data_source_metadata: object | None = None,
    metadata_filename: str | None = None,
    hi_res_model_name: str | None = None,
    model_name: str | None = None,
    starting_page_number: int | None = None,
    extra_partition_kwargs: Mapping[str, object] | None = None,
    run_id: str | None = None,
    pipeline_version: str | None = None,
    sha256: str | None = None,
    size_bytes: int | None = None,
) -> PartitionResult:
    """Run the existing UNS source/partition path for ingest without exposing internals."""

    return process_file(
        filename=filename,
        strategy=strategy,
        unique_element_ids=unique_element_ids,
        backend=backend if backend is None else _as_partition_backend(backend),
        profile=profile,
        languages=None if languages is None else list(languages),
        detect_language_per_element=detect_language_per_element,
        language_fallback=language_fallback,
        skip_infer_table_types=None
        if skip_infer_table_types is None
        else list(skip_infer_table_types),
        infer_table_structure=infer_table_structure,
        pdf_infer_table_structure=pdf_infer_table_structure,
        extract_image_block_types=None
        if extract_image_block_types is None
        else list(extract_image_block_types),
        extract_image_block_output_dir=extract_image_block_output_dir,
        extract_image_block_to_payload=extract_image_block_to_payload,
        data_source_metadata=data_source_metadata,
        metadata_filename=metadata_filename,
        hi_res_model_name=hi_res_model_name,
        model_name=model_name,
        starting_page_number=starting_page_number,
        extra_partition_kwargs=extra_partition_kwargs,
        run_id=run_id,
        pipeline_version=pipeline_version,
        sha256=sha256,
        size_bytes=size_bytes,
    )


def _as_partition_backend(backend: object) -> PartitionBackend:
    return cast("PartitionBackend", backend)


__all__ = [
    "accepted_partition_profiles_for_ingest",
    "build_http_uns_api_backend_for_ingest",
    "default_local_file_partition_config_for_ingest",
    "normalize_uns_input_identity_sha_for_ingest",
    "process_uns_file_for_ingest",
    "run_safe_local_file_partition_for_ingest",
]
