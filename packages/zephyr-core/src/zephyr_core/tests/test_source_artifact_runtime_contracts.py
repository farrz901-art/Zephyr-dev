from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    validate_source_artifact_config_v1,
    validate_source_artifact_manifest_v1,
    validate_source_artifact_read_result_v1,
    validate_source_to_pipeline_input_result_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_TEXT_SHA = "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_kind": "inline_text_documents",
        "source_id": "src1_demo",
        "source_uri": "inline://inline_text_documents/src1_demo",
        "source_sha256": _TEXT_SHA,
        "content_sha256": _TEXT_SHA,
        "size_bytes": 12,
    }


def _manifest() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_kind": "inline_text_documents",
        "source_id": "src1_demo",
        "output_artifact_kind": "text_documents",
        "output_artifact_id": "text_documents_v1_demo",
        "artifact_count": 1,
        "source_ref": _source_ref(),
        "payload_sha256": _TEXT_SHA,
        "config_sha256": _TEXT_SHA,
        "artifact_path": "source_artifact_payload.json",
        "manifest_path": "source_artifact_manifest.json",
        "run_id": None,
        "workflow_plan_id": None,
        "compile_id": None,
    }


def test_source_artifact_config_validation_accepts_local_text_file_defaults() -> None:
    config = validate_source_artifact_config_v1(
        {
            "schema_version": 1,
            "source_kind": "local_text_file",
            "source_id": "local_file_demo",
            "path": "notes.md",
            "encoding": "utf-8",
            "max_bytes": 1024,
            "allow_binary": False,
            "allow_network": False,
            "allow_credentials": False,
        }
    )

    assert config["source_kind"] == "local_text_file"
    assert config["path"] == "notes.md"


def test_source_artifact_config_rejects_secret_metadata_and_url_path() -> None:
    with pytest.raises(ValueError, match="URL scheme"):
        validate_source_artifact_config_v1(
            {
                "schema_version": 1,
                "source_kind": "local_text_file",
                "source_id": "bad_path_demo",
                "path": "https://example.invalid/demo.txt",
                "encoding": "utf-8",
                "max_bytes": 1024,
                "allow_binary": False,
                "allow_network": False,
                "allow_credentials": False,
            }
        )

    with pytest.raises(ValueError, match="secret-like"):
        validate_source_artifact_config_v1(
            {
                "schema_version": 1,
                "source_kind": "inline_chunks",
                "source_id": "secret_demo",
                "path": None,
                "encoding": "utf-8",
                "max_bytes": 1024,
                "allow_binary": False,
                "allow_network": False,
                "allow_credentials": False,
                "metadata": {"api_key": "sk-secret"},
            }
        )


def test_source_artifact_manifest_validation_enforces_output_kind_match() -> None:
    with pytest.raises(ValueError, match="output_artifact_kind"):
        validate_source_artifact_manifest_v1(
            {
                **_manifest(),
                "source_kind": "existing_vector_records",
                "output_artifact_kind": "chunks",
            }
        )


def test_source_artifact_read_result_validation_requires_manifest_consistency() -> None:
    payload: dict[str, object] = {
        "schema_version": 1,
        "source_kind": "inline_text_documents",
        "source_id": "mismatch_source",
        "output_artifact_kind": "text_documents",
        "output_artifact_id": "text_documents_v1_demo",
        "payload": {
            "text_documents": [
                {
                    "document_id": "doc_1",
                    "text": "alpha",
                    "text_sha256": _TEXT_SHA,
                    "metadata": {},
                    "source": None,
                }
            ]
        },
        "manifest": _manifest(),
        "artifact_descriptors": [
            {
                "schema_version": 1,
                "artifact_kind": "source_artifact_payload",
                "artifact_id": "payload_demo",
                "path": "source_artifact_payload.json",
                "sha256": _TEXT_SHA,
                "size_bytes": 64,
                "media_type": "application/json",
            }
        ],
        "error_code": None,
        "error_message": None,
    }
    with pytest.raises(ValueError, match="source_id must match manifest"):
        validate_source_artifact_read_result_v1(payload)


def test_source_to_pipeline_result_validation_requires_pipeline_input_when_ok() -> None:
    with pytest.raises(ValueError, match="ok=true requires pipeline_input_artifact"):
        validate_source_to_pipeline_input_result_v1(
            {
                "schema_version": 1,
                "ok": True,
                "source_kind": "inline_chunks",
                "output_artifact_kind": "chunks",
                "pipeline_input_artifact": None,
                "reason_code": None,
                "message": "mapped",
                "warnings": [],
                "errors": [],
            }
        )

    result = validate_source_to_pipeline_input_result_v1(
        {
            "schema_version": 1,
            "ok": False,
            "source_kind": "existing_vector_records",
            "output_artifact_kind": "existing_vector",
            "pipeline_input_artifact": None,
            "reason_code": "existing_vector_pipeline_mapping_deferred",
            "message": "deferred",
            "warnings": ["existing_vector preserved"],
            "errors": [],
        }
    )

    assert result["ok"] is False
    assert result["reason_code"] == "existing_vector_pipeline_mapping_deferred"
