from __future__ import annotations

from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    canonical_file_partition_json_v1,
    file_partition_result_to_pipeline_input_v1,
    sha256_file_partition_text_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _result() -> dict[str, object]:
    payload = {
        "elements": [
            {
                "element_id": "element_v1_demo",
                "type": "Title",
                "text": "Demo",
                "metadata": {"filename": "demo.md"},
            }
        ]
    }
    config = {
        "schema_version": 1,
        "partitioner_id": "safe_text_markdown_partitioner",
        "strategy": "markdown_blocks",
        "max_bytes": 1024,
        "encoding": "utf-8",
        "include_metadata": True,
        "allow_binary": False,
        "allow_ocr": False,
        "allow_pdf": False,
        "allow_images": False,
        "allow_office_docs": False,
        "allow_network": False,
        "allow_credentials": False,
    }
    return {
        "schema_version": 1,
        "input_artifact": {
            "schema_version": 1,
            "artifact_kind": "local_file_artifact",
            "file_artifact_id": "local_file_artifact_v1_demo",
            "source_id": "src2_demo",
            "filename": "demo.md",
            "stem": "demo",
            "extension": ".md",
            "media_type": "text/markdown",
            "size_bytes": 12,
            "content_sha256": "9347f7dc0f3037a903554dbf4402b9ca430b4cae175728dd2f2a51a609f23d5f",
            "path": "/tmp/demo.md",
            "path_identity_sha256": (
                "89e495e7941cf9e40e6980d14a16bf023ccd4c91ab403f0af4d4c8f7ef746ccb"
            ),
        },
        "output_artifact_kind": "partition_elements",
        "output_artifact_id": "partition_elements_v1_demo",
        "payload": payload,
        "manifest": {
            "schema_version": 1,
            "file_artifact_id": "local_file_artifact_v1_demo",
            "source_id": "src2_demo",
            "partitioner_id": "safe_text_markdown_partitioner",
            "strategy": "markdown_blocks",
            "input_extension": ".md",
            "input_media_type": "text/markdown",
            "output_artifact_kind": "partition_elements",
            "output_artifact_id": "partition_elements_v1_demo",
            "element_count": 1,
            "input_content_sha256": (
                "9347f7dc0f3037a903554dbf4402b9ca430b4cae175728dd2f2a51a609f23d5f"
            ),
            "partition_payload_sha256": sha256_file_partition_text_v1(
                canonical_file_partition_json_v1(payload)
            ),
            "config_sha256": sha256_file_partition_text_v1(
                canonical_file_partition_json_v1(config)
            ),
            "artifact_path": "file_partition_payload.json",
            "manifest_path": "file_partition_manifest.json",
            "run_id": None,
            "workflow_plan_id": None,
            "compile_id": None,
        },
        "artifact_descriptors": [
            {
                "schema_version": 1,
                "artifact_kind": "partition_elements",
                "artifact_id": "partition_elements_v1_demo",
                "path": "/tmp/file_partition_payload.json",
                "sha256": "7466ab3765b3e949bb6f6648ad31359b8f7d7d8cc355b58a0dfdf7a552f86385",
                "size_bytes": 42,
                "media_type": "application/json",
            }
        ],
        "error_code": None,
        "error_message": None,
    }


def test_file_partition_result_to_pipeline_input_maps_partition_elements() -> None:
    mapping = file_partition_result_to_pipeline_input_v1(result=cast("Any", _result()))
    pipeline_input = mapping["pipeline_input_artifact"]

    assert mapping["ok"] is True
    assert pipeline_input is not None
    payload = cast("dict[str, Any]", pipeline_input["payload"])
    assert pipeline_input["artifact_kind"] == "partition_elements"
    assert payload["elements"][0]["type"] == "Title"
