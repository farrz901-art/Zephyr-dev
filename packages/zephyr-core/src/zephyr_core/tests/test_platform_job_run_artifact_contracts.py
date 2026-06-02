from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from zephyr_core.contracts.v2 import (
    canonical_plat_public_artifact_view_json_v1,
    canonical_plat_public_job_run_list_view_json_v1,
    canonical_plat_public_job_view_json_v1,
    canonical_plat_public_run_view_json_v1,
    sha256_plat_public_artifact_view_v1,
    sha256_plat_public_job_run_list_view_v1,
    sha256_plat_public_job_view_v1,
    sha256_plat_public_run_view_v1,
    valid_plat_public_artifact_ref_fixture_v1,
    valid_plat_public_artifact_view_fixture_v1,
    valid_plat_public_job_run_list_view_fixture_v1,
    valid_plat_public_job_view_fixture_v1,
    valid_plat_public_run_summary_fixture_v1,
    valid_plat_public_run_view_fixture_v1,
    validate_plat_public_artifact_ref_v1,
    validate_plat_public_artifact_view_v1,
    validate_plat_public_job_run_list_view_v1,
    validate_plat_public_job_view_v1,
    validate_plat_public_run_summary_v1,
    validate_plat_public_run_view_v1,
)

pytestmark = [pytest.mark.contract]


def _artifact_payload() -> dict[str, Any]:
    return dict(valid_plat_public_artifact_view_fixture_v1())


def _run_payload() -> dict[str, Any]:
    return dict(valid_plat_public_run_view_fixture_v1())


def _job_payload() -> dict[str, Any]:
    return dict(valid_plat_public_job_view_fixture_v1())


def _list_payload() -> dict[str, Any]:
    return dict(valid_plat_public_job_run_list_view_fixture_v1())


def test_valid_plat2_fixtures_validate() -> None:
    assert (
        validate_plat_public_artifact_ref_v1(dict(valid_plat_public_artifact_ref_fixture_v1()))[
            "ref_kind"
        ]
        == "public_chunk"
    )
    assert (
        validate_plat_public_run_summary_v1(dict(valid_plat_public_run_summary_fixture_v1()))[
            "total_artifacts"
        ]
        == 1
    )
    assert validate_plat_public_artifact_view_v1(_artifact_payload())["status"] == "available"
    assert validate_plat_public_run_view_v1(_run_payload())["status"] == "succeeded"
    assert validate_plat_public_job_view_v1(_job_payload())["status"] == "succeeded"
    assert len(validate_plat_public_job_run_list_view_v1(_list_payload())["jobs"]) == 1


@pytest.mark.parametrize(
    "field",
    ["run_manifest", "pipeline_result", "artifact_registry", "diagnostics"],
)
def test_artifact_view_rejects_raw_machine_evidence_top_level_fields(field: str) -> None:
    payload = _artifact_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_artifact_view_v1(payload)


@pytest.mark.parametrize("field", ["run_manifest", "backend_request", "backend_response"])
def test_run_view_rejects_raw_machine_evidence_top_level_fields(field: str) -> None:
    payload = _run_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_run_view_v1(payload)


def test_artifact_metadata_rejects_machine_evidence_key() -> None:
    payload = _artifact_payload()
    payload["metadata"] = {"diagnostics": {"status": "internal"}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_artifact_view_v1(payload)


def test_run_metadata_rejects_nested_machine_evidence_key() -> None:
    payload = _run_payload()
    payload["metadata"] = {"nested": {"pipeline_result": {"ok": True}}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_run_view_v1(payload)


def test_job_metadata_rejects_machine_evidence_key() -> None:
    payload = _job_payload()
    payload["metadata"] = {"backend_request": {"url": "internal"}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_public_job_view_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["user", "account", "session", "auth", "rbac", "billing", "quota", "license", "hwid"],
)
def test_job_view_rejects_shell_owned_fields(field: str) -> None:
    payload = _job_payload()
    payload[field] = {"id": f"{field}_demo"}

    with pytest.raises(ValueError, match="shell-owned fields"):
        validate_plat_public_job_view_v1(payload)


@pytest.mark.parametrize("count", [-1, True])
def test_summary_rejects_negative_and_bool_count(count: object) -> None:
    payload = dict(valid_plat_public_run_summary_fixture_v1())
    payload["total_artifacts"] = count

    with pytest.raises((TypeError, ValueError), match="total_artifacts"):
        validate_plat_public_run_summary_v1(payload)


@pytest.mark.parametrize("size_bytes", [-1, True])
def test_artifact_view_rejects_negative_and_bool_size_bytes(size_bytes: object) -> None:
    payload = _artifact_payload()
    payload["size_bytes"] = size_bytes

    with pytest.raises((TypeError, ValueError), match="size_bytes"):
        validate_plat_public_artifact_view_v1(payload)


def test_job_latest_run_ref_must_be_in_run_refs_when_present() -> None:
    payload = _job_payload()
    payload["run_refs"] = ["run_ref_demo_001"]
    payload["latest_run_ref"] = "run_ref_missing"

    with pytest.raises(ValueError, match="latest_run_ref"):
        validate_plat_public_job_view_v1(payload)


def test_list_view_rejects_duplicate_job_id() -> None:
    payload = _list_payload()
    duplicate = deepcopy(payload["jobs"][0])
    payload["jobs"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate job_id"):
        validate_plat_public_job_run_list_view_v1(payload)


def test_list_view_rejects_duplicate_run_id() -> None:
    payload = _list_payload()
    duplicate = deepcopy(payload["runs"][0])
    payload["runs"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate run_id"):
        validate_plat_public_job_run_list_view_v1(payload)


def test_list_view_rejects_duplicate_artifact_id() -> None:
    payload = _list_payload()
    duplicate = deepcopy(payload["artifacts"][0])
    payload["artifacts"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate artifact_id"):
        validate_plat_public_job_run_list_view_v1(payload)


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    artifact = _artifact_payload()
    run = _run_payload()
    job = _job_payload()
    list_view = _list_payload()

    assert canonical_plat_public_artifact_view_json_v1(artifact) == (
        canonical_plat_public_artifact_view_json_v1(deepcopy(artifact))
    )
    assert canonical_plat_public_run_view_json_v1(run) == (
        canonical_plat_public_run_view_json_v1(deepcopy(run))
    )
    assert canonical_plat_public_job_view_json_v1(job) == (
        canonical_plat_public_job_view_json_v1(deepcopy(job))
    )
    assert canonical_plat_public_job_run_list_view_json_v1(list_view) == (
        canonical_plat_public_job_run_list_view_json_v1(deepcopy(list_view))
    )
    assert sha256_plat_public_artifact_view_v1(artifact) == (
        sha256_plat_public_artifact_view_v1(deepcopy(artifact))
    )
    assert sha256_plat_public_run_view_v1(run) == sha256_plat_public_run_view_v1(deepcopy(run))
    assert sha256_plat_public_job_view_v1(job) == sha256_plat_public_job_view_v1(deepcopy(job))
    assert sha256_plat_public_job_run_list_view_v1(list_view) == (
        sha256_plat_public_job_run_list_view_v1(deepcopy(list_view))
    )


def test_public_views_use_refs_and_do_not_embed_machine_evidence_payloads() -> None:
    artifact = validate_plat_public_artifact_view_v1(_artifact_payload())
    run = validate_plat_public_run_view_v1(_run_payload())
    job = validate_plat_public_job_view_v1(_job_payload())

    artifact_refs = run.get("artifact_refs")

    assert artifact.get("public_ref") == "public_chunk_ref_demo_001"
    assert artifact_refs is not None
    assert artifact_refs[0]["ref_id"] == "artifact_ref_public_chunk_demo_001"
    assert job.get("latest_run_ref") == "run_ref_demo_001"
    assert "run_manifest" not in artifact
    assert "pipeline_result" not in run
    assert "artifact_registry" not in job
