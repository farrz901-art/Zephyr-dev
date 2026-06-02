from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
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

pytestmark = [pytest.mark.fixture]

_FORBIDDEN_FIXTURE_KEYS = {
    "user",
    "account",
    "session",
    "auth",
    "rbac",
    "membership",
    "subscription",
    "billing",
    "quota",
    "license",
    "hwid",
    "entitlement",
    "secret_value",
    "credential_value",
    "api_key",
    "password",
    "bearer",
    "authorization",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
    "diagnostics",
    "backend_request",
    "backend_response",
    "provider",
    "network",
    "cloud",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret_value",
    "credential_value",
    "provider_call",
    "network_call",
    "cloud_runtime",
)


def _contains_forbidden_fixture_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if str(key).lower() in _FORBIDDEN_FIXTURE_KEYS:
                return True
            if _contains_forbidden_fixture_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_forbidden_fixture_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS)
    return False


def test_artifact_ref_fixture_validates_and_is_ref_only() -> None:
    fixture = valid_plat_public_artifact_ref_fixture_v1()

    validated = validate_plat_public_artifact_ref_v1(fixture)

    assert validated["ref_kind"] == "public_chunk"
    assert validated["ref_id"] == "artifact_ref_public_chunk_demo_001"
    assert not _contains_forbidden_fixture_data(fixture)


def test_run_summary_fixture_validates_and_contains_public_counts_only() -> None:
    fixture = valid_plat_public_run_summary_fixture_v1()

    validated = validate_plat_public_run_summary_v1(fixture)

    assert validated["total_artifacts"] == 1
    assert not _contains_forbidden_fixture_data(fixture)


def test_artifact_view_fixture_validates_and_uses_public_ref() -> None:
    fixture = valid_plat_public_artifact_view_fixture_v1()

    validated = validate_plat_public_artifact_view_v1(fixture)

    assert validated["artifact_kind"] == "public_chunk"
    assert validated.get("public_ref") == "public_chunk_ref_demo_001"
    assert "run_manifest" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_run_view_fixture_validates_and_uses_artifact_refs() -> None:
    fixture = valid_plat_public_run_view_fixture_v1()

    validated = validate_plat_public_run_view_v1(fixture)

    assert validated["status"] == "succeeded"
    artifact_refs = validated.get("artifact_refs")
    assert artifact_refs is not None
    assert artifact_refs[0]["ref_id"] == "artifact_ref_public_chunk_demo_001"
    assert not _contains_forbidden_fixture_data(fixture)


def test_job_view_fixture_validates_and_uses_run_refs() -> None:
    fixture = valid_plat_public_job_view_fixture_v1()

    validated = validate_plat_public_job_view_v1(fixture)

    assert validated.get("latest_run_ref") == "run_ref_demo_001"
    assert "user" not in fixture
    assert "account" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_job_run_list_fixture_validates_and_contains_public_views_only() -> None:
    fixture = valid_plat_public_job_run_list_view_fixture_v1()

    validated = validate_plat_public_job_run_list_view_v1(fixture)

    assert len(validated["jobs"]) == 1
    assert len(validated["runs"]) == 1
    artifacts = validated.get("artifacts")
    assert artifacts is not None
    assert len(artifacts) == 1
    assert not _contains_forbidden_fixture_data(fixture)
