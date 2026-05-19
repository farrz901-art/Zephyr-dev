from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core import (
    DocumentMetadata,
    DocumentRef,
    EngineInfo,
    PartitionResult,
    PartitionStrategy,
    RunContext,
    ZephyrElement,
)
from zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1_from_run_meta_dict
from zephyr_ingest.destinations.filesystem import FilesystemDestination
from zephyr_ingest.runner import RunnerConfig, run_documents

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _doc(tmp_path: Path, *, name: str, text: str, source: str) -> DocumentRef:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return DocumentRef(
        uri=str(path),
        source=source,
        discovered_at_utc="2026-05-19T00:00:00Z",
        filename=name,
        extension=path.suffix,
        size_bytes=path.stat().st_size,
    )


def _uns_result(filename: str) -> PartitionResult:
    return PartitionResult(
        document=DocumentMetadata(
            filename=filename,
            mime_type="text/plain",
            sha256=f"sha-{filename}",
            size_bytes=5,
            created_at_utc="2026-05-19T00:00:00Z",
        ),
        engine=EngineInfo(
            name="unstructured",
            backend="local",
            version="0.22.28",
            strategy=PartitionStrategy.HI_RES,
        ),
        elements=[ZephyrElement(element_id="u1", type="Title", text="Hello", metadata={})],
        normalized_text="Hello",
    )


def _it_result(filename: str) -> PartitionResult:
    return PartitionResult(
        document=DocumentMetadata(
            filename=filename,
            mime_type="application/json",
            sha256=f"sha-{filename}",
            size_bytes=20,
            created_at_utc="2026-05-19T00:00:00Z",
        ),
        engine=EngineInfo(
            name="it-stream",
            backend="airbyte-message-json",
            version="0.1.0",
            strategy=PartitionStrategy.AUTO,
        ),
        elements=[
            ZephyrElement(
                element_id="r1",
                type="StructuredRecord",
                text='{"id":1}',
                metadata={"data": {"id": 1}},
            ),
            ZephyrElement(
                element_id="s1",
                type="StructuredState",
                text='{"cursor":"c1"}',
                metadata={"data": {"cursor": "c1"}},
            ),
            ZephyrElement(
                element_id="l1",
                type="StructuredLog",
                text="processed",
                metadata={"level": "info"},
            ),
        ],
        normalized_text='{"id":1}',
    )


def test_run_documents_creates_human_readable_run_view_for_uns_and_it(tmp_path: Path) -> None:
    out_root = tmp_path / "out"
    ctx = RunContext.new(
        pipeline_version="p6k-m3",
        run_id="run-m3-human",
        timestamp_utc="2026-05-19T00:00:00Z",
    )

    uns_cfg = RunnerConfig(
        out_root=out_root,
        strategy=PartitionStrategy.HI_RES,
        partition_options={"profile": "invoice"},
        destination=FilesystemDestination(),
    )
    uns_doc = _doc(tmp_path, name="jobs pdf.txt", text="hello", source="http_document_v1")

    def fake_uns_partition(**kwargs: Any) -> PartitionResult:
        del kwargs
        return _uns_result("jobs pdf.txt")

    uns_stats = run_documents(
        docs=[uns_doc],
        cfg=uns_cfg,
        ctx=ctx,
        partition_fn=fake_uns_partition,
        destination=FilesystemDestination(),
    )
    assert uns_stats.success == 1

    it_cfg = RunnerConfig(
        out_root=out_root,
        strategy=PartitionStrategy.AUTO,
        destination=FilesystemDestination(),
    )
    it_doc = _doc(tmp_path, name="work1.json", text='{"id":1}', source="kafka_partition_offset_v1")

    def fake_it_partition(**kwargs: Any) -> PartitionResult:
        del kwargs
        return _it_result("work1.json")

    it_stats = run_documents(
        docs=[it_doc],
        cfg=it_cfg,
        ctx=ctx,
        flow_kind="it",
        partition_fn=fake_it_partition,
        destination=FilesystemDestination(),
    )
    assert it_stats.success == 1

    run_root = out_root / "_runs" / ctx.run_id
    run_index_path = run_root / "run_index.json"
    package_index_path = run_root / "package_index.jsonl"
    run_summary_path = run_root / "run_summary.md"
    assert run_index_path.exists()
    assert package_index_path.exists()
    assert run_summary_path.exists()

    run_index = cast("dict[str, object]", json.loads(run_index_path.read_text(encoding="utf-8")))
    entries = cast("list[dict[str, object]]", run_index["entries"])
    assert len(entries) == 2
    safe_names = [cast(str, entry["safe_package_name"]) for entry in entries]
    assert any(name.startswith("jobs_pdf__txt__uns__success__pkg_") for name in safe_names)
    assert any(name.startswith("work1__json__it__success__pkg_") for name in safe_names)
    summary_text = run_summary_path.read_text(encoding="utf-8")
    assert "jobs pdf.txt" in summary_text
    assert "work1.json" in summary_text
    assert "pkg_v1_" in summary_text

    package_lines = [
        line for line in package_index_path.read_text(encoding="utf-8").splitlines() if line
    ]
    assert len(package_lines) == 2
    parsed_entries = [cast("dict[str, object]", json.loads(line)) for line in package_lines]
    assert all("package_id" in entry for entry in parsed_entries)
    assert all("manifest_path" in entry for entry in parsed_entries)

    packages_root = run_root / "packages"
    package_dirs = [path for path in packages_root.iterdir() if path.is_dir()]
    assert len(package_dirs) == 2
    for package_dir in package_dirs:
        assert (package_dir / "README.md").exists()
        assert (package_dir / "package_view.json").exists()
        assert sorted(path.name for path in package_dir.iterdir()) == [
            "README.md",
            "package_view.json",
        ]

    sha_dirs = [path for path in out_root.iterdir() if path.is_dir() and path.name != "_runs"]
    assert len(sha_dirs) == 2
    assert all((sha_dir / "package_manifest.json").exists() for sha_dir in sha_dirs)


def test_delivery_payload_package_summary_uses_run_view_when_available(tmp_path: Path) -> None:
    out_root = tmp_path / "out"
    ctx = RunContext.new(
        pipeline_version="p6k-m3",
        run_id="run-m3-payload",
        timestamp_utc="2026-05-19T00:00:00Z",
    )
    cfg = RunnerConfig(
        out_root=out_root,
        strategy=PartitionStrategy.HI_RES,
        partition_options={"profile": "invoice"},
        destination=FilesystemDestination(),
    )
    doc = _doc(tmp_path, name="invoice.pdf", text="hello", source="http_document_v1")

    def fake_partition(**kwargs: Any) -> PartitionResult:
        del kwargs
        return _uns_result("invoice.pdf")

    stats = run_documents(
        docs=[doc],
        cfg=cfg,
        ctx=ctx,
        partition_fn=fake_partition,
        destination=FilesystemDestination(),
    )
    assert stats.success == 1

    sha_dir = next(path for path in out_root.iterdir() if path.is_dir() and path.name != "_runs")
    run_meta = cast(
        "dict[str, object]",
        json.loads((sha_dir / "run_meta.json").read_text(encoding="utf-8")),
    )
    payload = build_delivery_payload_v1_from_run_meta_dict(
        out_root=out_root,
        sha256=sha_dir.name,
        run_meta=run_meta,
    )
    package = payload.get("package")
    assert package is not None
    package_id = package.get("package_id")
    source_filename = package.get("source_filename")
    safe_package_name = package.get("safe_package_name")
    artifact_count = package.get("artifact_count")
    human_view_path = package.get("human_view_path")
    assert isinstance(package_id, str)
    assert package_id.startswith("pkg_v1_")
    assert source_filename == "invoice.pdf"
    assert isinstance(safe_package_name, str)
    assert safe_package_name.startswith("invoice__pdf__uns__success__pkg_")
    assert isinstance(artifact_count, int)
    assert artifact_count >= 3
    assert isinstance(human_view_path, str)
    assert Path(human_view_path).exists()
