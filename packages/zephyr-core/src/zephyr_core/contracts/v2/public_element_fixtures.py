from __future__ import annotations

from zephyr_core.contracts.v2.public_element_contracts import (
    InternalElementArtifactV1,
    PublicChunkV1,
    PublicElementV1,
    validate_internal_element_artifact_v1,
    validate_public_chunk_v1,
    validate_public_element_v1,
)


def valid_public_element_fixture_v1() -> PublicElementV1:
    return validate_public_element_v1(
        {
            "schema_version": 1,
            "type": "NarrativeText",
            "element_id": "element_demo_001",
            "text": "A normalized public narrative element.",
            "metadata": {
                "filename": "demo.md",
                "filetype": "text/markdown",
                "languages": ["en"],
                "page_number": 1,
                "record_id": "record_demo_001",
                "record_version": "version_001",
            },
        }
    )


def valid_public_chunk_fixture_v1() -> PublicChunkV1:
    return validate_public_chunk_v1(
        {
            "schema_version": 1,
            "type": "CompositeElement",
            "element_id": "chunk_demo_001",
            "text": "A normalized public chunk derived from public elements.",
            "metadata": {
                "orig_elements": ["element_demo_001"],
                "is_continuation": False,
                "chunk_index": 0,
                "chunk_strategy": "by_title",
                "source_element_ids": ["element_demo_001"],
            },
        }
    )


def valid_internal_element_artifact_fixture_v1() -> InternalElementArtifactV1:
    return validate_internal_element_artifact_v1(
        {
            "schema_version": 1,
            "artifact_id": "artifact_demo_001",
            "artifact_kind": "normalized_element_payload",
            "public_ref": "element_demo_001",
            "machine_evidence_refs": [
                {
                    "ref_kind": "pipeline_result",
                    "ref_id": "pipeline_result_demo_001",
                    "path": "evidence/pipeline_result.json",
                    "sha256": "0" * 64,
                }
            ],
            "backend_name": "fixture_backend",
            "source_artifact_ref": "source_artifact_demo_001",
            "content_hash": "1" * 64,
            "metadata_hash": "2" * 64,
            "diagnostics": {"status": "fixture_only"},
        }
    )
