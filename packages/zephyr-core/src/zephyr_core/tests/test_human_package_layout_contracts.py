from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1
from zephyr_core.contracts.v2.package_delivery_policy import (
    default_package_delivery_policy_v1,
)
from zephyr_core.contracts.v2.package_display import (
    SAFE_PACKAGE_NAME_MAX_LEN,
    build_display_name_v1,
    build_safe_package_name_v1,
)
from zephyr_core.contracts.v2.run_index import (
    validate_package_index_entry_v1,
    validate_package_view_v1,
    validate_run_index_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_run_index_and_package_view_round_trip() -> None:
    entry = validate_package_index_entry_v1(
        {
            "schema_version": 1,
            "run_id": "run-m3",
            "package_id": "pkg_v1_demo",
            "source_sha256": "sha-demo",
            "manifest_sha256": "manifest-demo",
            "source_filename": "jobs.pdf",
            "display_name": "jobs.pdf [uns/success/pkg_demo]",
            "safe_package_name": "jobs__pdf__uns__success__pkg_demo",
            "flow_kind": "uns",
            "engine_name": "unstructured",
            "engine_backend": "local",
            "profile": "invoice",
            "strategy_identity": "hi_res",
            "status": "success",
            "manifest_path": "E:/tmp/out/sha-demo/package_manifest.json",
            "human_view_path": "E:/tmp/out/_runs/run-m3/packages/jobs/package_view.json",
            "artifact_count": 3,
            "primary_artifact_kinds": ["run_meta", "elements", "normalized_text"],
            "primary_outputs": ["elements.json", "normalized.txt"],
            "created_at_utc": "2026-05-19T00:00:00Z",
        }
    )
    run_index = validate_run_index_v1(
        {
            "schema_version": 1,
            "run_id": "run-m3",
            "created_at_utc": "2026-05-19T00:00:00Z",
            "package_count": 1,
            "success_count": 1,
            "failed_count": 0,
            "entries": [entry],
            "package_index_path": "E:/tmp/out/_runs/run-m3/package_index.jsonl",
            "run_summary_path": "E:/tmp/out/_runs/run-m3/run_summary.md",
        }
    )
    package_view = validate_package_view_v1(
        {
            "schema_version": 1,
            "package_id": "pkg_v1_demo",
            "display_name": "jobs.pdf [uns/success/pkg_demo]",
            "safe_package_name": "jobs__pdf__uns__success__pkg_demo",
            "source_filename": "jobs.pdf",
            "source_sha256": "sha-demo",
            "flow_kind": "uns",
            "status": "success",
            "manifest_path": "E:/tmp/out/sha-demo/package_manifest.json",
            "artifact_summary": [
                {
                    "artifact_id": "art_v1_a",
                    "artifact_kind": "elements",
                    "role": "primary_structured_output",
                    "relative_path": "elements.json",
                    "media_type": "application/json",
                    "size_bytes": 4,
                    "required": True,
                    "producer": "zephyr-ingest",
                }
            ],
            "primary_outputs": ["elements.json", "normalized.txt"],
            "machine_identity": {
                "package_id": "pkg_v1_demo",
                "source_sha256": "sha-demo",
                "manifest_sha256": "manifest-demo",
                "primary_artifact_id": "art_v1_a",
                "artifact_ids": ["art_v1_a"],
            },
        }
    )

    assert json.loads(json.dumps(run_index, ensure_ascii=False))["package_count"] == 1
    assert json.loads(json.dumps(package_view, ensure_ascii=False))["package_id"] == "pkg_v1_demo"


@pytest.mark.parametrize(
    ("filename", "package_id", "expected_prefix"),
    [
        ("work file.md", "pkg_v1_abcdef012345", "work_file__md__uns__success__pkg_abcdef"),
        ("简历?.pdf", "pkg_v1_9876543210aa", "简历__pdf__uns__success__pkg_987654"),
        ("bad<name>.html", "pkg_v1_deadbeef1111", "bad_name__html__uns__success__pkg_deadbe"),
        (None, "pkg_v1_a1b2c3d4e5f6", "document__document__uns__success__pkg_a1b2c3"),
    ],
)
def test_safe_package_name_handles_human_filenames(
    filename: str | None,
    package_id: str,
    expected_prefix: str,
) -> None:
    safe_name = build_safe_package_name_v1(
        source_filename=filename,
        flow_kind="uns",
        status="success",
        package_id=package_id,
    )
    assert safe_name.startswith(expected_prefix)
    assert len(safe_name) <= SAFE_PACKAGE_NAME_MAX_LEN
    assert "/" not in safe_name
    assert "\\" not in safe_name


def test_safe_package_name_avoids_collisions_and_display_name_keeps_human_context() -> None:
    left = build_safe_package_name_v1(
        source_filename="jobs.pdf",
        flow_kind="uns",
        status="success",
        package_id="pkg_v1_aaaaaa111111",
    )
    right = build_safe_package_name_v1(
        source_filename="jobs.pdf",
        flow_kind="uns",
        status="success",
        package_id="pkg_v1_bbbbbb222222",
    )
    display_name = build_display_name_v1(
        source_filename="jobs.pdf",
        flow_kind="uns",
        status="success",
        package_id="pkg_v1_aaaaaa111111",
    )
    assert left != right
    assert "jobs.pdf" in display_name
    assert "[uns/success/pkg_aaaaaa]" in display_name


def test_default_package_delivery_policies_keep_full_artifacts_opt_in() -> None:
    for destination in ("filesystem", "s3", "kafka", "webhook", "opensearch", "sqlite"):
        policy = default_package_delivery_policy_v1(destination)
        assert policy["destination"] == destination
        assert policy["include_full_artifacts"] is False
        assert policy["default_policy"] is True


def test_delivery_payload_old_and_new_package_shapes_are_json_serializable() -> None:
    old_payload: DeliveryPayloadV1 = {
        "schema_version": 1,
        "sha256": "sha-old",
        "run_meta": {"run_id": "r-old"},
        "artifacts": {
            "out_dir": "out/sha-old",
            "run_meta_path": "out/sha-old/run_meta.json",
            "elements_path": "out/sha-old/elements.json",
            "normalized_path": "out/sha-old/normalized.txt",
        },
    }
    new_payload: DeliveryPayloadV1 = {
        "schema_version": 1,
        "sha256": "sha-new",
        "run_meta": {"run_id": "r-new"},
        "artifacts": {
            "out_dir": "out/sha-new",
            "run_meta_path": "out/sha-new/run_meta.json",
            "elements_path": "out/sha-new/elements.json",
            "normalized_path": "out/sha-new/normalized.txt",
            "package_manifest_path": "out/sha-new/package_manifest.json",
        },
        "package": {
            "package_id": "pkg_v1_demo",
            "source_filename": "jobs.pdf",
            "display_name": "jobs.pdf [uns/success/pkg_demo]",
            "safe_package_name": "jobs__pdf__uns__success__pkg_demo",
            "source_sha256": "sha-new",
            "manifest_sha256": "manifest-demo",
            "package_manifest_path": "out/sha-new/package_manifest.json",
            "artifact_count": 3,
            "primary_artifact_kinds": ["run_meta", "elements", "normalized_text"],
            "primary_outputs": ["elements.json", "normalized.txt"],
            "human_view_path": "out/_runs/r-new/packages/jobs/package_view.json",
        },
    }
    assert json.loads(json.dumps(old_payload, ensure_ascii=False))["sha256"] == "sha-old"
    assert json.loads(json.dumps(new_payload, ensure_ascii=False))["package"]["package_id"] == (
        "pkg_v1_demo"
    )
