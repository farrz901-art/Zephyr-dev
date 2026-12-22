from __future__ import annotations

from copy import deepcopy
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    canonical_internal_element_artifact_json_v1,
    canonical_public_chunk_json_v1,
    canonical_public_element_json_v1,
    sha256_internal_element_artifact_text_v1,
    sha256_public_chunk_text_v1,
    sha256_public_element_text_v1,
    valid_internal_element_artifact_fixture_v1,
    valid_public_chunk_fixture_v1,
    valid_public_element_fixture_v1,
    validate_internal_element_artifact_v1,
    validate_machine_evidence_ref_v1,
    validate_public_chunk_v1,
    validate_public_element_v1,
)

pytestmark = [pytest.mark.contract]


def _public_element_payload() -> dict[str, Any]:
    return dict(valid_public_element_fixture_v1())


def _public_chunk_payload() -> dict[str, Any]:
    return dict(valid_public_chunk_fixture_v1())


def test_valid_public_element_fixture_validates() -> None:
    element = validate_public_element_v1(_public_element_payload())

    assert element["type"] == "NarrativeText"
    assert element["metadata"].get("record_id") == "record_demo_001"


def test_valid_public_chunk_fixture_validates() -> None:
    chunk = validate_public_chunk_v1(_public_chunk_payload())

    assert chunk["type"] == "CompositeElement"
    assert chunk["metadata"].get("orig_elements") == ["element_demo_001"]
    assert chunk["metadata"].get("is_continuation") is False


def test_valid_internal_element_artifact_fixture_validates() -> None:
    artifact = validate_internal_element_artifact_v1(
        dict(valid_internal_element_artifact_fixture_v1())
    )

    assert artifact["artifact_kind"] == "normalized_element_payload"
    assert artifact["machine_evidence_refs"][0]["ref_kind"] == "pipeline_result"


def test_public_element_rejects_missing_schema_version() -> None:
    payload = _public_element_payload()
    payload.pop("schema_version")

    with pytest.raises(ValueError, match="schema_version"):
        validate_public_element_v1(payload)


def test_public_element_rejects_unknown_top_level_machine_evidence_keys() -> None:
    payload = _public_element_payload()
    payload["pipeline_result"] = {"status": "success"}

    with pytest.raises(ValueError, match="top-level keys"):
        validate_public_element_v1(payload)


def test_public_element_rejects_metadata_machine_evidence_payloads() -> None:
    payload = _public_element_payload()
    metadata = cast("dict[str, Any]", payload["metadata"])
    metadata["artifact_registry"] = {"registry_id": "registry_demo"}

    with pytest.raises(ValueError, match="machine evidence"):
        validate_public_element_v1(payload)


def test_public_element_allows_optional_embeddings() -> None:
    payload = _public_element_payload()
    payload["embeddings"] = [0, 0.25, 1.0]

    element = validate_public_element_v1(payload)

    assert element.get("embeddings") == [0.0, 0.25, 1.0]


@pytest.mark.parametrize("bad_embedding", ["1.0", True, None])
def test_public_element_rejects_non_numeric_or_bool_embeddings(bad_embedding: object) -> None:
    payload = _public_element_payload()
    payload["embeddings"] = [bad_embedding]

    with pytest.raises(TypeError, match="embeddings"):
        validate_public_element_v1(payload)


def test_public_element_allows_record_identity_only_in_metadata() -> None:
    payload = _public_element_payload()
    validate_public_element_v1(payload)

    payload["record_id"] = "record_top_level"
    with pytest.raises(ValueError, match="top-level keys"):
        validate_public_element_v1(payload)


def test_public_chunk_allows_orig_elements_and_continuation_metadata() -> None:
    chunk = validate_public_chunk_v1(_public_chunk_payload())

    assert chunk["metadata"].get("orig_elements") == ["element_demo_001"]
    assert chunk["metadata"].get("is_continuation") is False


def test_public_chunk_rejects_machine_evidence_leakage_at_top_level() -> None:
    payload = _public_chunk_payload()
    payload["run_lineage"] = {"lineage_id": "lineage_demo"}

    with pytest.raises(ValueError, match="top-level keys"):
        validate_public_chunk_v1(payload)


def test_internal_element_artifact_allows_machine_evidence_refs() -> None:
    artifact = validate_internal_element_artifact_v1(
        dict(valid_internal_element_artifact_fixture_v1())
    )

    assert artifact["machine_evidence_refs"]


def test_machine_evidence_ref_requires_safe_kind_and_ref_id() -> None:
    ref = validate_machine_evidence_ref_v1(
        {
            "ref_kind": "artifact_registry",
            "ref_id": "artifact_registry_demo",
            "sha256": "3" * 64,
        }
    )
    assert ref["ref_id"] == "artifact_registry_demo"

    with pytest.raises(ValueError, match="ref_kind"):
        validate_machine_evidence_ref_v1({"ref_kind": "unknown", "ref_id": "safe_ref"})

    with pytest.raises(ValueError, match="ref_id"):
        validate_machine_evidence_ref_v1({"ref_kind": "artifact_registry", "ref_id": "../bad"})


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    element = _public_element_payload()
    reordered = {
        "metadata": deepcopy(element["metadata"]),
        "text": element["text"],
        "element_id": element["element_id"],
        "type": element["type"],
        "schema_version": element["schema_version"],
    }

    canonical_a = canonical_public_element_json_v1(element)
    canonical_b = canonical_public_element_json_v1(reordered)
    assert canonical_a == canonical_b
    assert sha256_public_element_text_v1(canonical_a) == sha256_public_element_text_v1(canonical_b)

    chunk_json = canonical_public_chunk_json_v1(_public_chunk_payload())
    artifact_json = canonical_internal_element_artifact_json_v1(
        dict(valid_internal_element_artifact_fixture_v1())
    )
    assert sha256_public_chunk_text_v1(chunk_json) == sha256_public_chunk_text_v1(chunk_json)
    artifact_hash = sha256_internal_element_artifact_text_v1(artifact_json)
    assert artifact_hash == sha256_internal_element_artifact_text_v1(artifact_json)


def test_public_payload_rejects_secret_like_metadata_values() -> None:
    payload = _public_element_payload()
    metadata = cast("dict[str, Any]", payload["metadata"])
    metadata["source"] = {"authorization": "Bearer local-secret"}

    with pytest.raises(ValueError, match="secret-like"):
        validate_public_element_v1(payload)
