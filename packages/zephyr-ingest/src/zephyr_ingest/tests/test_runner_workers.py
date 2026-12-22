from __future__ import annotations

# 为测试文件放松部分检查
# pyright: reportUnknownVariableType=false
# pyright: reportUnknownMemberType=false
# pyright: reportUnknownArgumentType=false
# pyright: reportUnknownLambdaType=false
import json
import threading
import time
from pathlib import Path
from typing import Any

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
from zephyr_ingest.runner import RunnerConfig, run_documents


def _fake_ok(filename: str) -> PartitionResult:
    return PartitionResult(
        document=DocumentMetadata(
            filename=filename,
            mime_type="text/plain",
            sha256="dummy",
            size_bytes=1,
            created_at_utc="2026-03-20T00:00:00Z",
        ),
        # 修复：使用枚举对象 PartitionStrategy.AUTO 而不是字符串 "auto"
        engine=EngineInfo(
            name="test", backend="local", version="0", strategy=PartitionStrategy.AUTO
        ),
        elements=[ZephyrElement(element_id="1", type="Title", text="hi", metadata={})],
        normalized_text="hi",
        warnings=[],
    )


def test_concurrent_execution_completes(tmp_path: Path) -> None:
    # 修复：显式标注列表类型
    docs: list[DocumentRef] = []
    for i in range(3):
        f = tmp_path / f"{i}.txt"
        f.write_text(str(i))
        docs.append(
            DocumentRef(
                uri=str(f),
                source="local",
                discovered_at_utc="now",
                filename=f.name,
                extension=".txt",
                size_bytes=1,
            )
        )

    cfg = RunnerConfig(out_root=tmp_path / "out", workers=2)
    ctx = RunContext.new()

    # 修复：为 lambda 参数增加 Any 注解
    stats = run_documents(docs=docs, cfg=cfg, ctx=ctx, partition_fn=lambda **kw: _fake_ok("x"))

    assert stats.total == 3
    assert stats.success == 3


def test_concurrent_execution_retries_transient_package_manifest_access(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docs: list[DocumentRef] = []
    for i in range(3):
        source_path = tmp_path / f"retry-{i}.txt"
        source_path.write_text(str(i), encoding="utf-8")
        docs.append(
            DocumentRef(
                uri=str(source_path),
                source="local",
                discovered_at_utc="now",
                filename=source_path.name,
                extension=".txt",
                size_bytes=1,
            )
        )

    original_read_text = Path.read_text
    denial_lock = threading.Lock()
    denial_injected = False

    def _read_text(
        path: Path,
        encoding: str | None = None,
        errors: str | None = None,
    ) -> str:
        nonlocal denial_injected
        if path.name == "package_manifest.json":
            with denial_lock:
                if not denial_injected:
                    denial_injected = True
                    raise PermissionError(
                        13,
                        "injected transient manifest access denial",
                        str(path),
                    )
        return original_read_text(path, encoding=encoding, errors=errors)

    monkeypatch.setattr(Path, "read_text", _read_text)
    out_root = tmp_path / "out"
    ctx = RunContext.new()
    stats = run_documents(
        docs=docs,
        cfg=RunnerConfig(out_root=out_root, workers=2),
        ctx=ctx,
        partition_fn=lambda **kwargs: _fake_ok("x"),
    )

    assert denial_injected is True
    assert stats.total == 3
    assert stats.success == 3
    run_index = json.loads((out_root / "_runs" / ctx.run_id / "run_index.json").read_text())
    assert run_index["package_count"] == 3


def test_concurrent_same_sha_is_locked(tmp_path: Path) -> None:
    content = "same"
    f1 = tmp_path / "1.txt"
    f2 = tmp_path / "2.txt"
    f1.write_text(content)
    f2.write_text(content)

    docs = [
        DocumentRef(
            uri=str(f1),
            source="local",
            discovered_at_utc="now",
            filename="1.txt",
            extension=".txt",
            size_bytes=len(content),
        ),
        DocumentRef(
            uri=str(f2),
            source="local",
            discovered_at_utc="now",
            filename="2.txt",
            extension=".txt",
            size_bytes=len(content),
        ),
    ]

    def slow_partition(**kwargs: Any) -> PartitionResult:
        time.sleep(0.2)
        return _fake_ok("1.txt")

    cfg = RunnerConfig(out_root=tmp_path / "out", workers=2)
    ctx = RunContext.new()

    stats = run_documents(docs=docs, cfg=cfg, ctx=ctx, partition_fn=slow_partition)

    assert stats.total == 2
    assert stats.success == 1
    assert stats.skipped_existing == 1
