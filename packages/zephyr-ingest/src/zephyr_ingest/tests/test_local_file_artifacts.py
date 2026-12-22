from __future__ import annotations

from pathlib import Path

import pytest

from zephyr_ingest.sources.local_file_artifacts import build_local_file_artifact_v1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_build_local_file_artifact_v1_supports_txt_and_markdown(tmp_path: Path) -> None:
    txt_path = tmp_path / "demo.txt"
    md_path = tmp_path / "demo.md"
    txt_path.write_text("alpha\n\nbeta\n", encoding="utf-8")
    md_path.write_text("# Demo\n\n- item\n", encoding="utf-8")

    txt_artifact = build_local_file_artifact_v1(path=txt_path, source_id="src_txt")
    md_artifact = build_local_file_artifact_v1(path=md_path, source_id="src_md")

    assert txt_artifact["extension"] == ".txt"
    assert txt_artifact["media_type"] == "text/plain"
    assert md_artifact["extension"] == ".md"
    assert md_artifact["media_type"] == "text/markdown"
    assert txt_artifact["file_artifact_id"] != md_artifact["file_artifact_id"]


def test_build_local_file_artifact_v1_rejects_unsupported_and_unsafe_inputs(tmp_path: Path) -> None:
    pdf_path = tmp_path / "demo.pdf"
    pdf_path.write_bytes(b"%PDF-1.7 fake")
    binary_path = tmp_path / "binary.txt"
    binary_path.write_bytes(b"\x00\x01binary")
    directory_path = tmp_path / "nested"
    directory_path.mkdir()
    large_path = tmp_path / "large.txt"
    large_path.write_text("a" * 32, encoding="utf-8")

    with pytest.raises(ValueError, match="does not support '.pdf'"):
        build_local_file_artifact_v1(path=pdf_path, source_id="src_pdf")

    with pytest.raises(ValueError, match="path traversal"):
        build_local_file_artifact_v1(path="..\\unsafe.txt", source_id="src_traversal")

    with pytest.raises(ValueError, match="directory paths are not supported"):
        build_local_file_artifact_v1(path=directory_path, source_id="src_dir")

    with pytest.raises(ValueError, match="binary-looking content"):
        build_local_file_artifact_v1(path=binary_path, source_id="src_binary")

    with pytest.raises(ValueError, match="exceeds max_bytes"):
        build_local_file_artifact_v1(path=large_path, source_id="src_large", max_bytes=8)


def test_build_local_file_artifact_v1_is_deterministic(tmp_path: Path) -> None:
    source_path = tmp_path / "demo.markdown"
    source_path.write_text("## Heading\n\nalpha beta\n", encoding="utf-8")

    left = build_local_file_artifact_v1(path=source_path, source_id="src_deterministic")
    right = build_local_file_artifact_v1(path=source_path, source_id="src_deterministic")

    assert left["file_artifact_id"] == right["file_artifact_id"]
    assert left["content_sha256"] == right["content_sha256"]
    assert left["path_identity_sha256"] == right["path_identity_sha256"]
