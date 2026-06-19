from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import cast

from zephyr_core.contracts.v2.file_artifact_partition_contracts import (
    FilePartitionResultV1,
    validate_file_partition_result_v1,
)
from zephyr_core.contracts.v2.public_element_contracts import (
    PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
    PublicElementV1,
    canonical_public_element_json_v1,
    validate_public_element_v1,
)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _partition_element_to_public_element(element: Mapping[str, object]) -> PublicElementV1:
    raw_metadata = element.get("metadata")
    metadata: Mapping[str, object]
    if raw_metadata is None:
        metadata = {}
    elif isinstance(raw_metadata, Mapping):
        metadata = cast("Mapping[str, object]", raw_metadata)
    else:
        raise TypeError("File partition element metadata must be a mapping or null")

    return validate_public_element_v1(
        {
            "schema_version": PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
            "type": element.get("type"),
            "element_id": element.get("element_id"),
            "text": element.get("text"),
            "metadata": dict(metadata),
        }
    )


def public_elements_from_file_partition_result_v1(
    result: FilePartitionResultV1,
) -> tuple[PublicElementV1, ...]:
    """Convert an existing local file partition result into public element rows."""

    validated_result = validate_file_partition_result_v1(result)
    elements = validated_result["payload"]["elements"]
    return tuple(
        _partition_element_to_public_element(cast("Mapping[str, object]", element))
        for element in elements
    )


def write_public_elements_jsonl_v1(
    path: str | Path,
    elements: Sequence[PublicElementV1],
) -> str:
    """Write deterministic PublicElementV1 JSONL and return its content sha256."""

    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    lines = [canonical_public_element_json_v1(element) for element in elements]
    content = "".join(f"{line}\n" for line in lines)
    output_path.write_text(content, encoding="utf-8", newline="\n")
    return _sha256_text(content)


def write_public_elements_jsonl_from_file_partition_result_v1(
    result: FilePartitionResultV1,
    output_dir: str | Path,
) -> tuple[Path, str]:
    """Write elements.jsonl for an existing file partition result."""

    elements = public_elements_from_file_partition_result_v1(result)
    output_path = Path(output_dir) / "elements.jsonl"
    content_sha256 = write_public_elements_jsonl_v1(output_path, elements)
    return output_path, content_sha256


__all__ = [
    "public_elements_from_file_partition_result_v1",
    "write_public_elements_jsonl_from_file_partition_result_v1",
    "write_public_elements_jsonl_v1",
]
