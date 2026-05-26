from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    canonical_file_partition_json_v1,
    sha256_file_partition_text_v1,
    validate_file_partition_config_v1,
    validate_file_partition_manifest_v1,
    validate_file_partition_result_v1,
    validate_local_file_artifact_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_CONTENT_SHA = "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"
_PATH_SHA = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"


def _artifact() -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": "local_file_artifact",
        "file_artifact_id": "local_file_artifact_v1_demo",
        "source_id": "src2_demo",
        "filename": "demo.txt",
        "stem": "demo",
        "extension": ".txt",
        "media_type": "text/plain",
        "size_bytes": 5,
        "content_sha256": _CONTENT_SHA,
        "path": "/tmp/demo.txt",
        "path_identity_sha256": _PATH_SHA,
    }


def _config() -> dict[str, object]:
    return {
        "schema_version": 1,
        "partitioner_id": "safe_text_markdown_partitioner",
        "strategy": "basic_text",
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


def _manifest() -> dict[str, object]:
    payload = {
        "elements": [
            {
                "element_id": "element_v1_demo",
                "type": "NarrativeText",
                "text": "alpha",
                "metadata": {"filename": "demo.txt"},
            }
        ]
    }
    config = _config()
    return {
        "schema_version": 1,
        "file_artifact_id": "local_file_artifact_v1_demo",
        "source_id": "src2_demo",
        "partitioner_id": "safe_text_markdown_partitioner",
        "strategy": "basic_text",
        "input_extension": ".txt",
        "input_media_type": "text/plain",
        "output_artifact_kind": "partition_elements",
        "output_artifact_id": "partition_elements_v1_demo",
        "element_count": 1,
        "input_content_sha256": _CONTENT_SHA,
        "partition_payload_sha256": sha256_file_partition_text_v1(
            canonical_file_partition_json_v1(payload)
        ),
        "config_sha256": sha256_file_partition_text_v1(canonical_file_partition_json_v1(config)),
        "artifact_path": "file_partition_payload.json",
        "manifest_path": "file_partition_manifest.json",
        "run_id": None,
        "workflow_plan_id": None,
        "compile_id": None,
    }


def test_src2_contracts_validate_happy_path() -> None:
    artifact = validate_local_file_artifact_v1(_artifact())
    config = validate_file_partition_config_v1(_config())
    manifest = validate_file_partition_manifest_v1(_manifest())
    result = validate_file_partition_result_v1(
        {
            "schema_version": 1,
            "input_artifact": artifact,
            "output_artifact_kind": "partition_elements",
            "output_artifact_id": "partition_elements_v1_demo",
            "payload": {
                "elements": [
                    {
                        "element_id": "element_v1_demo",
                        "type": "NarrativeText",
                        "text": "alpha",
                        "metadata": {"filename": "demo.txt"},
                    }
                ]
            },
            "manifest": manifest,
            "artifact_descriptors": [
                {
                    "schema_version": 1,
                    "artifact_kind": "partition_elements",
                    "artifact_id": "partition_elements_v1_demo",
                    "path": "/tmp/file_partition_payload.json",
                    "sha256": "3f47ce83252ad637d2e1f4f62505d716532c45b0fc1fd86ff0cb4f6b9e0f4c98",
                    "size_bytes": 1,
                    "media_type": "application/json",
                }
            ],
            "error_code": None,
            "error_message": None,
        }
    )

    assert artifact["extension"] == ".txt"
    assert config["strategy"] == "basic_text"
    assert result["manifest"]["output_artifact_kind"] == "partition_elements"


def test_src2_contracts_reject_unsafe_flags_and_extensions() -> None:
    invalid_config = _config()
    invalid_config["allow_ocr"] = True
    invalid_artifact = _artifact()
    invalid_artifact["extension"] = ".pdf"
    invalid_artifact["media_type"] = "application/pdf"

    with pytest.raises(ValueError, match="allow_ocr"):
        validate_file_partition_config_v1(invalid_config)

    with pytest.raises(ValueError, match="extension"):
        validate_local_file_artifact_v1(invalid_artifact)
