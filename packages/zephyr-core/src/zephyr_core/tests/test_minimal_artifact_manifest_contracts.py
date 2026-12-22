from __future__ import annotations

import json
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION,
    MINIMAL_ARTIFACT_MANIFEST_KIND,
    MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION,
    MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
    canonical_minimal_artifact_manifest_json_v1,
    compute_minimal_artifact_manifest_sha256_v1,
    validate_minimal_artifact_manifest_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": MINIMAL_ARTIFACT_SOURCE_REF_SCHEMA_VERSION,
        "source_uri": "file:///tmp/source.txt",
        "source_sha256": "1" * 64,
        "source_id": "source.local.text.demo",
        "source_kind": "local_text",
        "metadata": {"selection": "single_file"},
    }


def _descriptor(
    *,
    artifact_id: str,
    artifact_kind: str,
    relative_path: str,
    visibility: str,
    hash_status: str = "hashed",
    sha256: str | None = "2" * 64,
    size_bytes: int | None = 12,
    created: bool = True,
    required: bool = True,
) -> dict[str, object]:
    return {
        "schema_version": MINIMAL_ARTIFACT_DESCRIPTOR_SCHEMA_VERSION,
        "artifact_id": artifact_id,
        "artifact_kind": artifact_kind,
        "path": relative_path if visibility == "public" else f"/tmp/run/{relative_path}",
        "relative_path": relative_path,
        "media_type": "application/json",
        "visibility": visibility,
        "hash_status": hash_status,
        "sha256": sha256,
        "size_bytes": size_bytes,
        "created": created,
        "required": required,
        "producer": "test",
    }


def _manifest() -> dict[str, object]:
    return {
        "schema_version": MINIMAL_ARTIFACT_MANIFEST_SCHEMA_VERSION,
        "manifest_kind": MINIMAL_ARTIFACT_MANIFEST_KIND,
        "run_id": "run-p1-g01",
        "task_id": "task-p1-g01",
        "flow_kind": "uns",
        "profile": "minimal",
        "source_ref": _source_ref(),
        "artifacts": [
            _descriptor(
                artifact_id="artifact_run_meta",
                artifact_kind="run_meta",
                relative_path="run_meta.json",
                visibility="internal",
            ),
            _descriptor(
                artifact_id="artifact_elements",
                artifact_kind="public_elements",
                relative_path="elements.jsonl",
                visibility="public",
                sha256="3" * 64,
            ),
            _descriptor(
                artifact_id="artifact_optional_debug",
                artifact_kind="debug_trace",
                relative_path="debug_trace.json",
                visibility="evidence",
                hash_status="missing",
                sha256=None,
                size_bytes=None,
                created=False,
                required=False,
            ),
        ],
        "manifest_sha256": None,
        "created_at_utc": "2026-06-25T00:00:00Z",
        "metadata": {"artifact_profile": "minimal"},
    }


def test_minimal_artifact_manifest_validates_required_phase1_fields() -> None:
    manifest = validate_minimal_artifact_manifest_v1(_manifest())

    assert manifest["task_id"] == "task-p1-g01"
    assert manifest["source_ref"]["source_kind"] == "local_text"
    assert {artifact["visibility"] for artifact in manifest["artifacts"]} == {
        "evidence",
        "internal",
        "public",
    }
    assert {artifact["hash_status"] for artifact in manifest["artifacts"]} == {
        "hashed",
        "missing",
    }

    digest = compute_minimal_artifact_manifest_sha256_v1(manifest)
    manifest["manifest_sha256"] = digest
    restored = validate_minimal_artifact_manifest_v1(
        cast("dict[str, object]", json.loads(json.dumps(manifest, ensure_ascii=False)))
    )

    assert restored["manifest_sha256"] == digest
    assert compute_minimal_artifact_manifest_sha256_v1(restored) == digest


def test_minimal_artifact_manifest_canonical_json_is_deterministic() -> None:
    manifest_a = validate_minimal_artifact_manifest_v1(_manifest())
    manifest_b = validate_minimal_artifact_manifest_v1(_manifest())
    manifest_a["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest_a)
    manifest_b["manifest_sha256"] = compute_minimal_artifact_manifest_sha256_v1(manifest_b)

    canonical_a = canonical_minimal_artifact_manifest_json_v1(cast("dict[str, object]", manifest_a))
    canonical_b = canonical_minimal_artifact_manifest_json_v1(cast("dict[str, object]", manifest_b))

    assert canonical_a == canonical_b
    assert canonical_a.endswith("\n")


def test_minimal_artifact_manifest_rejects_invalid_visibility_hash_and_profile() -> None:
    invalid_visibility = _manifest()
    cast("list[dict[str, object]]", invalid_visibility["artifacts"])[0]["visibility"] = "secret"
    with pytest.raises(ValueError, match="visibility"):
        validate_minimal_artifact_manifest_v1(invalid_visibility)

    invalid_hash = _manifest()
    cast("list[dict[str, object]]", invalid_hash["artifacts"])[0]["sha256"] = None
    with pytest.raises(ValueError, match="sha256"):
        validate_minimal_artifact_manifest_v1(invalid_hash)

    invalid_profile = _manifest()
    invalid_profile["profile"] = "production"
    with pytest.raises(ValueError, match="profile"):
        validate_minimal_artifact_manifest_v1(invalid_profile)


def test_minimal_artifact_manifest_rejects_duplicate_artifact_ids_and_bad_source_hash() -> None:
    duplicate = _manifest()
    artifacts = cast("list[dict[str, object]]", duplicate["artifacts"])
    artifacts[1]["artifact_id"] = artifacts[0]["artifact_id"]
    with pytest.raises(ValueError, match="unique"):
        validate_minimal_artifact_manifest_v1(duplicate)

    bad_source_hash = _manifest()
    source_ref = cast("dict[str, Any]", bad_source_hash["source_ref"])
    source_ref["source_sha256"] = "not-sha256"
    with pytest.raises(ValueError, match="source_sha256"):
        validate_minimal_artifact_manifest_v1(bad_source_hash)


def test_artifact_manifest_rejects_secret_like_source_ref_descriptor_manifest_metadata() -> None:
    bad_source_metadata = _manifest()
    source_ref = cast("dict[str, Any]", bad_source_metadata["source_ref"])
    source_ref["metadata"] = {"access_token": "not allowed"}
    with pytest.raises(ValueError, match="secret-like"):
        validate_minimal_artifact_manifest_v1(bad_source_metadata)

    bad_descriptor_metadata = _manifest()
    descriptor = cast("list[dict[str, object]]", bad_descriptor_metadata["artifacts"])[0]
    descriptor["metadata"] = {"nested": {"password": "not allowed"}}
    with pytest.raises(ValueError, match="secret-like"):
        validate_minimal_artifact_manifest_v1(bad_descriptor_metadata)

    bad_manifest_metadata = _manifest()
    bad_manifest_metadata["metadata"] = {"note": "authorization: bearer abc"}
    with pytest.raises(ValueError, match="secret-like"):
        validate_minimal_artifact_manifest_v1(bad_manifest_metadata)


def test_artifact_manifest_rejects_public_absolute_local_path() -> None:
    public_absolute = _manifest()
    descriptor = cast("list[dict[str, object]]", public_absolute["artifacts"])[1]
    descriptor["path"] = "C:/tmp/run/elements.jsonl"
    with pytest.raises(ValueError, match="absolute local path"):
        validate_minimal_artifact_manifest_v1(public_absolute)

    public_file_uri = _manifest()
    descriptor = cast("list[dict[str, object]]", public_file_uri["artifacts"])[1]
    descriptor["path"] = "file:///tmp/run/elements.jsonl"
    with pytest.raises(ValueError, match="absolute local path"):
        validate_minimal_artifact_manifest_v1(public_file_uri)
