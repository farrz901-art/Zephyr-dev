from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from uns_stream import ingest_adapter
from zephyr_core import (
    DocumentMetadata,
    EngineInfo,
    PartitionResult,
    PartitionStrategy,
    ZephyrElement,
)


def _result(*, filename: str, sha256: str | None, size_bytes: int | None) -> PartitionResult:
    return PartitionResult(
        document=DocumentMetadata(
            filename=Path(filename).name,
            mime_type="text/plain",
            sha256=sha256 or "sha-test",
            size_bytes=size_bytes or 0,
            created_at_utc="2026-01-01T00:00:00Z",
        ),
        engine=EngineInfo(
            name="unstructured",
            backend="test",
            version="0",
            strategy=PartitionStrategy.AUTO,
        ),
        elements=[ZephyrElement(element_id="e1", type="NarrativeText", text="hello", metadata={})],
        normalized_text="hello",
        warnings=[],
    )


def test_ingest_adapter_processes_through_existing_uns_source_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    captured: dict[str, object] = {}

    def fake_process_file(**kwargs: Any) -> PartitionResult:
        captured.update(kwargs)
        return _result(
            filename=str(kwargs["filename"]),
            sha256=kwargs.get("sha256") if isinstance(kwargs.get("sha256"), str) else None,
            size_bytes=kwargs.get("size_bytes")
            if isinstance(kwargs.get("size_bytes"), int)
            else None,
        )

    monkeypatch.setattr(ingest_adapter, "process_file", fake_process_file)

    source = tmp_path / "doc.txt"
    source.write_text("hello", encoding="utf-8")

    result = ingest_adapter.process_uns_file_for_ingest(
        filename=str(source),
        strategy=PartitionStrategy.AUTO,
        unique_element_ids=False,
        backend=None,
        profile="fast-text",
        languages=["eng"],
        skip_infer_table_types=["pdf"],
        extract_image_block_types=["Image"],
        run_id="run-1",
        pipeline_version="pipe-1",
        sha256="sha-1",
        size_bytes=5,
    )

    assert result.normalized_text == "hello"
    assert captured["filename"] == str(source)
    assert captured["strategy"] == PartitionStrategy.AUTO
    assert captured["unique_element_ids"] is False
    assert captured["backend"] is None
    assert captured["profile"] == "fast-text"
    assert captured["languages"] == ["eng"]
    assert captured["skip_infer_table_types"] == ["pdf"]
    assert captured["extract_image_block_types"] == ["Image"]
    assert captured["run_id"] == "run-1"
    assert captured["pipeline_version"] == "pipe-1"
    assert captured["sha256"] == "sha-1"
    assert captured["size_bytes"] == 5


def test_ingest_adapter_builds_uns_api_backend_without_exposing_backend_module() -> None:
    backend = ingest_adapter.build_http_uns_api_backend_for_ingest(
        url="https://api.example.test/general/v0/general",
        api_key="key-1",
        timeout_s=3.5,
    )

    assert getattr(backend, "backend") == "uns_api"
    assert getattr(backend, "url") == "https://api.example.test/general/v0/general"
    assert getattr(backend, "api_key") == "key-1"
    assert getattr(backend, "timeout_s") == 3.5


def test_ingest_adapter_exposes_partition_profiles_as_stable_tuple() -> None:
    profiles = ingest_adapter.accepted_partition_profiles_for_ingest()

    assert isinstance(profiles, tuple)
    assert "invoice-paddle" in profiles


def test_ingest_adapter_normalizes_identity_through_existing_uns_dispatcher(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, str] = {}

    def fake_normalize_uns_input_identity_sha(*, filename: str, default_sha: str) -> str:
        captured["filename"] = filename
        captured["default_sha"] = default_sha
        return "normalized-sha"

    monkeypatch.setattr(
        ingest_adapter,
        "normalize_uns_input_identity_sha",
        fake_normalize_uns_input_identity_sha,
    )

    assert (
        ingest_adapter.normalize_uns_input_identity_sha_for_ingest(
            filename="source.json",
            default_sha="default-sha",
        )
        == "normalized-sha"
    )
    assert captured == {"filename": "source.json", "default_sha": "default-sha"}
