from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from html.parser import HTMLParser
from pathlib import Path
from typing import Final, cast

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

_HTML_INPUT_EXTENSIONS: Final = frozenset({".html", ".htm"})
_HTML_IGNORED_TAGS: Final = frozenset({"head", "script", "style", "title"})
_HTML_BLOCK_TAG_TYPES: Final[dict[str, str]] = {
    "h1": "Title",
    "h2": "Title",
    "h3": "Title",
    "h4": "Title",
    "h5": "Title",
    "h6": "Title",
    "li": "ListItem",
    "p": "NarrativeText",
    "div": "NarrativeText",
    "section": "NarrativeText",
    "article": "NarrativeText",
    "main": "NarrativeText",
    "header": "NarrativeText",
    "footer": "NarrativeText",
    "blockquote": "NarrativeText",
}


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _normalize_visible_text(value: str) -> str:
    return re.sub(r"\s+", " ", value).strip()


class _SelectedHtmlPublicElementParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.blocks: list[tuple[str, str]] = []
        self._ignored_depth = 0
        self._current_type: str | None = None
        self._current_tag: str | None = None
        self._chunks: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        del attrs
        normalized_tag = tag.lower()
        if self._ignored_depth > 0:
            if normalized_tag in _HTML_IGNORED_TAGS:
                self._ignored_depth += 1
            return
        if normalized_tag in _HTML_IGNORED_TAGS:
            self._ignored_depth = 1
            return
        if normalized_tag == "br":
            self._chunks.append(" ")
            return
        element_type = _HTML_BLOCK_TAG_TYPES.get(normalized_tag)
        if element_type is None:
            return
        self._flush_current_block()
        self._current_type = element_type
        self._current_tag = normalized_tag

    def handle_endtag(self, tag: str) -> None:
        normalized_tag = tag.lower()
        if self._ignored_depth > 0:
            if normalized_tag in _HTML_IGNORED_TAGS:
                self._ignored_depth = max(0, self._ignored_depth - 1)
            return
        if normalized_tag == self._current_tag or normalized_tag in _HTML_BLOCK_TAG_TYPES:
            self._flush_current_block()

    def handle_data(self, data: str) -> None:
        if self._ignored_depth > 0:
            return
        if not data.strip():
            return
        if self._current_type is None:
            self._current_type = "NarrativeText"
            self._current_tag = None
        self._chunks.append(data)

    def close(self) -> None:
        super().close()
        self._flush_current_block()

    def _flush_current_block(self) -> None:
        if self._current_type is None:
            self._chunks = []
            return
        text = _normalize_visible_text(" ".join(self._chunks))
        if text:
            self.blocks.append((self._current_type, text))
        self._current_type = None
        self._current_tag = None
        self._chunks = []


def _selected_html_element_id(
    *,
    file_artifact_id: str,
    index: int,
    element_type: str,
    text: str,
) -> str:
    material = {
        "file_artifact_id": file_artifact_id,
        "index": index,
        "source_format": "html",
        "text_sha256": _sha256_text(text),
        "type": element_type,
    }
    canonical_material = json.dumps(
        material,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return f"public_element_v1_{_sha256_text(canonical_material)}"


def _validate_optional_sha256(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(f"{field_name} must be lowercase sha256 when provided")
    return value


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


def public_elements_from_selected_html_text_v1(
    html_text: str,
    *,
    source_id: str,
    file_artifact_id: str,
    filename: str,
    content_sha256: str | None = None,
) -> tuple[PublicElementV1, ...]:
    """Convert selected local HTML text into deterministic public element rows.

    This is a narrow P2-G02 bridge. It strips script/style content and does not expose raw HTML,
    parser payloads, backend evidence, or file paths in public metadata.
    """

    if not source_id.strip():
        raise ValueError("source_id must be non-empty")
    if not file_artifact_id.strip():
        raise ValueError("file_artifact_id must be non-empty")
    safe_filename = Path(filename).name
    extension = Path(safe_filename).suffix.lower()
    if extension not in _HTML_INPUT_EXTENSIONS:
        raise ValueError("selected HTML public output accepts only .html or .htm filenames")
    validated_content_sha256 = _validate_optional_sha256(
        content_sha256,
        field_name="content_sha256",
    ) or _sha256_text(html_text)

    parser = _SelectedHtmlPublicElementParser()
    parser.feed(html_text)
    parser.close()

    elements: list[PublicElementV1] = []
    for index, (element_type, text) in enumerate(parser.blocks):
        metadata: dict[str, object] = {
            "filename": safe_filename,
            "filetype": "text/html",
            "source": {"kind": "selected_html_file"},
            "source_id": source_id,
            "element_index": index,
            "content_sha256": validated_content_sha256,
            "file_artifact_id": file_artifact_id,
            "partition_strategy": "selected_html_blocks",
            "input_format": "html",
            "canonical_output": "PublicElementV1",
        }
        elements.append(
            validate_public_element_v1(
                {
                    "schema_version": PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,
                    "type": element_type,
                    "element_id": _selected_html_element_id(
                        file_artifact_id=file_artifact_id,
                        index=index,
                        element_type=element_type,
                        text=text,
                    ),
                    "text": text,
                    "metadata": metadata,
                }
            )
        )
    return tuple(elements)


def public_elements_from_selected_html_file_v1(
    path: str | Path,
    *,
    source_id: str,
    file_artifact_id: str | None = None,
) -> tuple[PublicElementV1, ...]:
    """Read a selected local HTML file and convert it into public element rows."""

    input_path = Path(path)
    html_text = input_path.read_text(encoding="utf-8")
    content_sha256 = _sha256_text(html_text)
    artifact_id = file_artifact_id or f"selected_html_{content_sha256[:24]}"
    return public_elements_from_selected_html_text_v1(
        html_text,
        source_id=source_id,
        file_artifact_id=artifact_id,
        filename=input_path.name,
        content_sha256=content_sha256,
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


def write_public_elements_jsonl_from_selected_html_file_v1(
    path: str | Path,
    output_dir: str | Path,
    *,
    source_id: str,
    file_artifact_id: str | None = None,
) -> tuple[Path, str]:
    """Write deterministic elements.jsonl for a selected local HTML file."""

    elements = public_elements_from_selected_html_file_v1(
        path,
        source_id=source_id,
        file_artifact_id=file_artifact_id,
    )
    output_path = Path(output_dir) / "elements.jsonl"
    content_sha256 = write_public_elements_jsonl_v1(output_path, elements)
    return output_path, content_sha256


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
    "public_elements_from_selected_html_file_v1",
    "public_elements_from_selected_html_text_v1",
    "write_public_elements_jsonl_from_file_partition_result_v1",
    "write_public_elements_jsonl_from_selected_html_file_v1",
    "write_public_elements_jsonl_v1",
]
