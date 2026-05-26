from __future__ import annotations

from pathlib import Path

import pytest

from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    read_file_partition_manifest_v1,
    read_file_partition_payload_v1,
    run_safe_local_file_partition_v1,
)
from zephyr_ingest.sources.local_file_artifacts import build_local_file_artifact_v1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_run_safe_local_file_partition_v1_supports_txt(tmp_path: Path) -> None:
    source_path = tmp_path / "demo.txt"
    source_path.write_text("alpha paragraph\n\nbeta paragraph\n", encoding="utf-8")
    artifact = build_local_file_artifact_v1(path=source_path, source_id="src_txt_partition")

    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="basic_text"),
        output_dir=tmp_path / "txt_partition",
    )

    payload = result["payload"]
    assert result["output_artifact_kind"] == "partition_elements"
    assert len(payload["elements"]) == 2
    assert payload["elements"][0]["type"] == "NarrativeText"
    assert (tmp_path / "txt_partition" / "file_partition_payload.json").exists()
    assert (
        read_file_partition_payload_v1(
            payload_path=tmp_path / "txt_partition" / "file_partition_payload.json",
            manifest=result["manifest"],
        )
        == result["payload"]
    )


def test_run_safe_local_file_partition_v1_supports_markdown(tmp_path: Path) -> None:
    source_path = tmp_path / "demo.md"
    source_path.write_text("# Demo\n\n- first\n- second\n\nalpha beta\n", encoding="utf-8")
    artifact = build_local_file_artifact_v1(path=source_path, source_id="src_md_partition")

    result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy="markdown_blocks"),
        output_dir=tmp_path / "md_partition",
    )

    payload = result["payload"]
    types = [element["type"] for element in payload["elements"]]
    assert "Title" in types
    assert "ListItem" in types
    assert "NarrativeText" in types
    manifest = read_file_partition_manifest_v1(
        manifest_path=tmp_path / "md_partition" / "file_partition_manifest.json"
    )
    assert manifest["output_artifact_id"] == result["output_artifact_id"]


def test_run_safe_local_file_partition_v1_is_deterministic(tmp_path: Path) -> None:
    source_path = tmp_path / "demo.txt"
    source_path.write_text("alpha\n\nbeta\n", encoding="utf-8")
    artifact = build_local_file_artifact_v1(path=source_path, source_id="src_repeat")
    config = default_file_partition_config_v1()

    left = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=config,
        output_dir=tmp_path / "left",
    )
    right = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=config,
        output_dir=tmp_path / "right",
    )

    assert left["output_artifact_id"] == right["output_artifact_id"]
    assert (
        left["manifest"]["partition_payload_sha256"]
        == right["manifest"]["partition_payload_sha256"]
    )
    assert left["manifest"]["config_sha256"] == right["manifest"]["config_sha256"]
