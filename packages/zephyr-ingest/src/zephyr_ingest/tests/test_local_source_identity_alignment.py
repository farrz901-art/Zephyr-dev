from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path

import pytest

from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_source_ref_v1
from zephyr_core.contracts.v2.source_identity_contracts import (
    sha256_source_identity_set_v1,
    validate_source_identity_set_v1,
)
from zephyr_ingest._internal.source_identity import (
    LOCAL_JSON_FILE_SOURCE_CONTRACT_ID,
    LOCAL_JSON_FILE_SOURCE_SPEC_ID,
    LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID,
    LOCAL_TEXT_FILE_SOURCE_SPEC_ID,
    build_local_json_file_source_identity_set_v1,
    build_local_text_file_source_identity_set_v1,
    build_minimal_artifact_source_ref_for_local_json_file_v1,
    build_minimal_artifact_source_ref_for_local_text_file_v1,
    build_minimal_artifact_source_ref_from_source_identity_set_v1,
    build_source_identity_set_from_task_document_v1,
)
from zephyr_ingest.source_contracts import (
    normalize_source_contract_id,
    source_spec_id_for_contract_id,
)
from zephyr_ingest.task_v1 import TaskDocumentInputV1

_DISCOVERED_AT = "2026-06-01T00:00:00Z"


def _write_text(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8", newline="\n")
    return path


def _write_json(path: Path, payload: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8", newline="\n")
    return path


def _single_artifact(identity: Mapping[str, object]) -> dict[str, object]:
    validated = validate_source_identity_set_v1(identity)
    artifacts = validated.get("artifacts")
    assert artifacts is not None
    assert len(artifacts) == 1
    return dict(artifacts[0])


def test_local_text_file_builds_valid_source_identity_set(tmp_path: Path) -> None:
    path = _write_text(tmp_path / "customer_notes.txt", "alpha\n\nbeta\n")

    identity = build_local_text_file_source_identity_set_v1(
        path=path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
        metadata={"classification": "fixture"},
    )

    validated = validate_source_identity_set_v1(identity)
    assert validated["source"]["source_system_kind"] == "filesystem"
    assert validated["source"]["flow_kind"] == "uns"
    assert validated["source"].get("source_contract_id") == LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID
    assert validated["source"].get("source_spec_id") == LOCAL_TEXT_FILE_SOURCE_SPEC_ID
    assert validated["source"].get("metadata") == {"classification": "fixture"}
    assert validated["records"][0]["record_kind"] == "document"
    assert validated["records"][0].get("source_uri") == "local_text_file://customer_notes.txt"
    record_version = validated["records"][0].get("record_version")
    assert record_version is not None
    assert record_version.get("content_sha256") == hashlib.sha256(path.read_bytes()).hexdigest()
    artifact = _single_artifact(validated)
    assert artifact["artifact_kind"] == "raw_document_ref"
    assert artifact["record_ref"] == validated["records"][0]["record_id"]
    assert artifact["content_type"] == "text/plain"
    assert artifact["size_bytes"] == path.stat().st_size


def test_local_markdown_file_builds_valid_source_identity_set(tmp_path: Path) -> None:
    path = _write_text(tmp_path / "guide.markdown", "# Guide\n\nBody\n")

    identity = build_local_text_file_source_identity_set_v1(
        path=path,
        source_id="local_markdown_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    validated = validate_source_identity_set_v1(identity)
    assert validated["source"]["flow_kind"] == "uns"
    assert validated["records"][0]["record_kind"] == "document"
    assert validated["records"][0].get("source_uri") == "local_text_file://guide.markdown"
    artifact = _single_artifact(validated)
    assert artifact["artifact_kind"] == "raw_document_ref"
    assert artifact["content_type"] == "text/markdown"


def test_local_json_file_builds_valid_source_identity_set(tmp_path: Path) -> None:
    path = _write_json(
        tmp_path / "customers.json",
        {"records": [{"customer_id": "001", "updated_at": "2026-06-01T00:00:00Z"}]},
    )

    identity = build_local_json_file_source_identity_set_v1(
        path=path,
        source_id="local_json_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    validated = validate_source_identity_set_v1(identity)
    assert validated["source"]["source_system_kind"] == "filesystem"
    assert validated["source"]["flow_kind"] == "it"
    assert validated["source"].get("source_contract_id") == LOCAL_JSON_FILE_SOURCE_CONTRACT_ID
    assert validated["source"].get("source_spec_id") == LOCAL_JSON_FILE_SOURCE_SPEC_ID
    assert validated["records"][0]["record_kind"] == "structured_record"
    assert validated["records"][0].get("source_uri") == "local_json_file://customers.json"
    artifact = _single_artifact(validated)
    assert artifact["artifact_kind"] == "raw_record_ref"
    assert artifact["content_type"] == "application/json"
    assert artifact["size_bytes"] == path.stat().st_size


def test_source_identity_set_sha_is_deterministic(tmp_path: Path) -> None:
    path = _write_text(tmp_path / "deterministic.txt", "same input\n")

    first = build_local_text_file_source_identity_set_v1(
        path=path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )
    second = build_local_text_file_source_identity_set_v1(
        path=path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    assert first["source"]["source_ref"] == second["source"]["source_ref"]
    assert first["records"][0]["record_id"] == second["records"][0]["record_id"]
    assert sha256_source_identity_set_v1(first) == sha256_source_identity_set_v1(second)


def test_source_identity_changes_when_content_changes(tmp_path: Path) -> None:
    path = tmp_path / "changing.txt"
    _write_text(path, "first\n")
    first = build_local_text_file_source_identity_set_v1(
        path=path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    _write_text(path, "second\n")
    second = build_local_text_file_source_identity_set_v1(
        path=path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    assert first["source"]["source_ref"] != second["source"]["source_ref"]
    assert first["records"][0]["record_id"] != second["records"][0]["record_id"]
    assert sha256_source_identity_set_v1(first) != sha256_source_identity_set_v1(second)


def test_source_identity_does_not_include_volatile_parent_path(tmp_path: Path) -> None:
    first_path = _write_text(tmp_path / "session-a" / "same.txt", "same input\n")
    second_path = _write_text(tmp_path / "session-b" / "same.txt", "same input\n")

    first = build_local_text_file_source_identity_set_v1(
        path=first_path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )
    second = build_local_text_file_source_identity_set_v1(
        path=second_path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    assert first == second
    serialized = json.dumps(first, sort_keys=True)
    assert str(tmp_path) not in serialized
    assert first["records"][0].get("source_uri") == "local_text_file://same.txt"


def test_source_identity_rejects_secret_metadata(tmp_path: Path) -> None:
    path = _write_text(tmp_path / "metadata.txt", "safe content\n")

    with pytest.raises(ValueError, match="secret-like"):
        build_local_text_file_source_identity_set_v1(
            path=path,
            source_id="local_text_fixture",
            discovered_at_utc=_DISCOVERED_AT,
            metadata={"api_key": "not allowed"},
        )


def test_local_source_identity_rejects_whitespace_source_id(tmp_path: Path) -> None:
    path = _write_text(tmp_path / "source-id.txt", "safe content\n")

    with pytest.raises(ValueError, match="source_id"):
        build_local_text_file_source_identity_set_v1(
            path=path,
            source_id="   ",
            discovered_at_utc=_DISCOVERED_AT,
        )


def test_local_source_identity_rejects_whitespace_discovered_at_utc(tmp_path: Path) -> None:
    path = _write_json(tmp_path / "records.json", [{"id": "001"}])

    with pytest.raises(ValueError, match="discovered_at_utc"):
        build_local_json_file_source_identity_set_v1(
            path=path,
            source_id="local_json_fixture",
            discovered_at_utc="\t  ",
        )


def test_local_text_rejects_path_traversal_url_scheme_symlink_directory_or_unsupported_extension(
    tmp_path: Path,
) -> None:
    directory = tmp_path / "folder"
    directory.mkdir()
    missing = tmp_path / "missing.txt"
    unsupported = _write_text(tmp_path / "document.pdf", "not actually a pdf\n")
    empty = _write_text(tmp_path / "empty.txt", "")
    binary = tmp_path / "binary.txt"
    binary.write_bytes(b"abc\x00def")
    cases: tuple[str | Path, ...] = (
        "https://example.invalid/document.txt",
        tmp_path / ".." / "escape.txt",
        missing,
        directory,
        unsupported,
        empty,
        binary,
    )
    for candidate in cases:
        with pytest.raises(ValueError):
            build_local_text_file_source_identity_set_v1(
                path=candidate,
                source_id="local_text_fixture",
                discovered_at_utc=_DISCOVERED_AT,
            )

    target = _write_text(tmp_path / "target.txt", "target\n")
    link = tmp_path / "link.txt"
    try:
        link.symlink_to(target)
    except (NotImplementedError, OSError):
        return
    with pytest.raises(ValueError, match="symlink"):
        build_local_text_file_source_identity_set_v1(
            path=link,
            source_id="local_text_fixture",
            discovered_at_utc=_DISCOVERED_AT,
        )


def test_local_json_rejects_non_json_or_invalid_json(tmp_path: Path) -> None:
    non_json = _write_text(tmp_path / "records.txt", "{}\n")
    invalid_json = _write_text(tmp_path / "invalid.json", "{not json")
    scalar_json = _write_text(tmp_path / "scalar.json", '"not an object or list"\n')
    empty_json = _write_text(tmp_path / "empty.json", "")

    for candidate in (non_json, invalid_json, scalar_json, empty_json):
        with pytest.raises(ValueError):
            build_local_json_file_source_identity_set_v1(
                path=candidate,
                source_id="local_json_fixture",
                discovered_at_utc=_DISCOVERED_AT,
            )


def test_identity_set_does_not_embed_file_contents_or_json_payload(tmp_path: Path) -> None:
    text_needle = "TextNeedleP1G03"
    json_needle = "JsonNeedleP1G03"
    text_path = _write_text(tmp_path / "needle.txt", f"{text_needle}\n")
    json_path = _write_json(tmp_path / "needle.json", {"records": [{"value": json_needle}]})

    text_identity = build_local_text_file_source_identity_set_v1(
        path=text_path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )
    json_identity = build_local_json_file_source_identity_set_v1(
        path=json_path,
        source_id="local_json_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    assert text_needle not in json.dumps(text_identity, sort_keys=True)
    assert json_needle not in json.dumps(json_identity, sort_keys=True)


def test_artifact_manifest_source_ref_bridge_validates(tmp_path: Path) -> None:
    path = _write_text(tmp_path / "bridge.txt", "bridge\n")
    identity = build_local_text_file_source_identity_set_v1(
        path=path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    source_ref = build_minimal_artifact_source_ref_from_source_identity_set_v1(identity)

    validated = validate_minimal_artifact_source_ref_v1(source_ref)
    identity_sha256 = sha256_source_identity_set_v1(identity)
    assert validated["source_uri"] == "local_text_file://bridge.txt"
    assert validated["source_sha256"] == identity_sha256
    assert validated["source_id"] == identity["source"]["source_ref"]
    assert validated["source_kind"] == "filesystem"
    metadata = validated.get("metadata")
    assert metadata is not None
    assert metadata["source_identity_set_sha256"] == identity_sha256
    assert metadata["source_contract_id"] == LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID
    assert metadata["content_sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert metadata["size_bytes"] == path.stat().st_size
    assert metadata["source_uri_visibility"] == "public"
    assert metadata["source_identity_visibility"] == "internal"
    assert metadata["source_path_policy"] == "logical_uri_only"


def test_local_text_and_json_direct_source_ref_helpers_align_source_facts(
    tmp_path: Path,
) -> None:
    text_path = _write_text(tmp_path / "notes.md", "# Notes\n")
    json_path = _write_json(tmp_path / "records.json", [{"id": "001"}])

    text_ref = build_minimal_artifact_source_ref_for_local_text_file_v1(
        path=text_path,
        source_id="local_text_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )
    json_ref = build_minimal_artifact_source_ref_for_local_json_file_v1(
        path=json_path,
        source_id="local_json_fixture",
        discovered_at_utc=_DISCOVERED_AT,
    )

    text_validated = validate_minimal_artifact_source_ref_v1(text_ref)
    json_validated = validate_minimal_artifact_source_ref_v1(json_ref)
    text_metadata = text_validated.get("metadata")
    json_metadata = json_validated.get("metadata")

    assert text_validated["source_uri"] == "local_text_file://notes.md"
    assert json_validated["source_uri"] == "local_json_file://records.json"
    assert text_validated["source_kind"] == "filesystem"
    assert json_validated["source_kind"] == "filesystem"
    assert text_metadata is not None
    assert json_metadata is not None
    assert text_metadata["source_contract_id"] == LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID
    assert json_metadata["source_contract_id"] == LOCAL_JSON_FILE_SOURCE_CONTRACT_ID
    assert text_metadata["source_spec_id"] == LOCAL_TEXT_FILE_SOURCE_SPEC_ID
    assert json_metadata["source_spec_id"] == LOCAL_JSON_FILE_SOURCE_SPEC_ID
    assert text_metadata["content_sha256"] == hashlib.sha256(text_path.read_bytes()).hexdigest()
    assert json_metadata["content_sha256"] == hashlib.sha256(json_path.read_bytes()).hexdigest()
    assert text_metadata["size_bytes"] == text_path.stat().st_size
    assert json_metadata["size_bytes"] == json_path.stat().st_size
    assert text_metadata["source_uri_visibility"] == "public"
    assert json_metadata["source_identity_visibility"] == "internal"


def test_task_document_bridge_uses_source_contract_id_when_present(tmp_path: Path) -> None:
    path = _write_text(tmp_path / "task.txt", "task\n")
    document = TaskDocumentInputV1(
        uri=str(path),
        source="http",
        discovered_at_utc=_DISCOVERED_AT,
        filename=path.name,
        extension=".txt",
        size_bytes=path.stat().st_size,
        source_contract_id=LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID,
    )

    identity = build_source_identity_set_from_task_document_v1(
        task_kind="uns",
        document=document,
    )

    assert identity["source"].get("source_contract_id") == LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID
    assert identity["records"][0].get("source_uri") == "local_text_file://task.txt"


def test_source_contracts_normalize_local_text_and_local_json_aliases() -> None:
    assert (
        normalize_source_contract_id(task_kind="uns", task_document_source="local_text_file")
        == LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID
    )
    assert (
        normalize_source_contract_id(task_kind="uns", task_document_source="local_markdown_file")
        == LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID
    )
    assert (
        normalize_source_contract_id(task_kind="it", task_document_source="local_json")
        == LOCAL_JSON_FILE_SOURCE_CONTRACT_ID
    )
    assert (
        source_spec_id_for_contract_id(LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID)
        == LOCAL_TEXT_FILE_SOURCE_SPEC_ID
    )
    assert (
        source_spec_id_for_contract_id(LOCAL_JSON_FILE_SOURCE_CONTRACT_ID)
        == LOCAL_JSON_FILE_SOURCE_SPEC_ID
    )
    assert (
        normalize_source_contract_id(task_kind="uns", task_document_source="http")
        == "http_document_v1"
    )
    assert (
        normalize_source_contract_id(task_kind="it", task_document_source="postgresql")
        == "postgresql_incremental_v1"
    )
