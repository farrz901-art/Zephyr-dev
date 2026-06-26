from __future__ import annotations

import inspect
import json
from pathlib import Path

import pytest

import zephyr_ingest._internal.uns_local_spine as uns_local_spine_module
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.route_decision import MINIMAL_ROUTE_DECISION_FILENAME
from zephyr_ingest._internal.uns_local_spine import (
    UnsLocalSpineBuildResultV1,
    UnsLocalSpineBuildSpecV1,
    write_uns_local_slice_manifest_for_local_spine_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_uri": "local_text_file://invoice.txt",
        "source_sha256": "1" * 64,
        "source_id": "source.local_text.invoice",
        "source_kind": "filesystem",
        "metadata": {"selector": "single_local_text_fixture"},
    }


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _write_existing_uns_outputs(
    out_dir: Path,
    *,
    include_optional: bool = True,
) -> None:
    _write(
        out_dir / "elements.json",
        json.dumps(
            [
                {
                    "element_id": "element-001",
                    "type": "NarrativeText",
                    "text": "hello",
                    "metadata": {"filename": "invoice.txt"},
                }
            ],
            ensure_ascii=False,
            sort_keys=True,
        )
        + "\n",
    )
    _write(out_dir / "normalized.txt", "hello\n")
    _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g05"}\n')
    if include_optional:
        _write(out_dir / "delivery_receipt.json", '{"ok":true}\n')
        _write(out_dir / "usage_record.json", '{"records":1}\n')
        _write(out_dir / "package_manifest.json", '{"package_id":"pkg-p1-g05"}\n')


def _spec(out_dir: Path) -> UnsLocalSpineBuildSpecV1:
    return UnsLocalSpineBuildSpecV1(
        out_dir=out_dir,
        run_id="run-p1-g05",
        task_id="task-p1-g05",
        workflow_id="workflow-p1-local",
        workflow_run_id="run-p1-g05",
        source_ref=_source_ref(),
        source_identity_ref="source_identity.invoice",
        source_identity_sha256="2" * 64,
        created_at_utc="2026-06-25T00:00:00Z",
        completed_at_utc="2026-06-25T00:00:01Z",
    )


def _build(tmp_path: Path) -> UnsLocalSpineBuildResultV1:
    out_dir = tmp_path / "out" / "sha-uns"
    _write_existing_uns_outputs(out_dir)
    return write_uns_local_slice_manifest_for_local_spine_v1(_spec(out_dir))


def _artifact_by_kind(result: UnsLocalSpineBuildResultV1) -> dict[str, dict[str, object]]:
    return {
        artifact["artifact_kind"]: dict(artifact)
        for artifact in result.artifact_manifest["artifacts"]
    }


def test_builds_uns_local_slice_manifest_from_existing_outputs(tmp_path: Path) -> None:
    result = _build(tmp_path)

    assert result.route_decision_path.name == "route_decision.min.json"
    assert result.artifact_manifest_path.name == "artifact_manifest.json"
    assert result.workflow_run_path is not None
    assert result.workflow_run_path.name == "workflow_run.min.json"
    assert result.route_decision_path.exists()
    assert result.artifact_manifest_path.exists()
    assert result.workflow_run_path.exists()
    assert result.artifact_manifest["flow_kind"] == "uns"
    assert result.artifact_manifest["profile"] == "minimal"


def test_writes_route_decision_selecting_uns(tmp_path: Path) -> None:
    result = _build(tmp_path)

    assert result.route_decision["decision_status"] == "selected"
    assert result.route_decision["selected_flow_kind"] == "uns"
    assert result.route_decision["candidate_flow_kinds"] == ["it", "uns"]
    assert result.route_decision["route_policy"] == "local_source_contract_v1"
    assert result.route_decision["route_runtime_available"] is True
    assert result.route_decision["decision_reason"] == (
        "local source contract selected UNS local slice"
    )


def test_registers_elements_json_as_uns_elements_public(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifact = _artifact_by_kind(result)["uns_elements"]

    assert artifact["relative_path"] == "elements.json"
    assert artifact["path"] == "elements.json"
    assert artifact["visibility"] == "public"
    assert artifact["producer"] == "uns-stream"
    assert artifact["media_type"] == "application/json"
    assert artifact["hash_status"] == "hashed"


def test_registers_normalized_txt_as_uns_normalized_text_public(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifact = _artifact_by_kind(result)["uns_normalized_text"]

    assert artifact["relative_path"] == "normalized.txt"
    assert artifact["path"] == "normalized.txt"
    assert artifact["visibility"] == "public"
    assert artifact["producer"] == "uns-stream"
    assert artifact["media_type"] == "text/plain"
    assert artifact["hash_status"] == "hashed"


def test_registers_run_meta_as_internal(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifact = _artifact_by_kind(result)["run_meta"]

    assert artifact["relative_path"] == "run_meta.json"
    assert artifact["visibility"] == "internal"
    assert artifact["producer"] == "zephyr-ingest"


def test_registers_optional_package_manifest_if_present(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifact = _artifact_by_kind(result)["package_manifest"]

    assert artifact["relative_path"] == "package_manifest.json"
    assert artifact["visibility"] == "internal"
    assert artifact["producer"] == "zephyr-ingest"
    assert artifact["hash_status"] == "hashed"


def test_registers_optional_delivery_receipt_and_usage_record_if_present(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifacts = _artifact_by_kind(result)

    assert artifacts["delivery_receipt"]["relative_path"] == "delivery_receipt.json"
    assert artifacts["delivery_receipt"]["visibility"] == "evidence"
    assert artifacts["usage_record"]["relative_path"] == "usage_record.json"
    assert artifacts["usage_record"]["visibility"] == "evidence"


def test_writes_workflow_run_min_json_when_enabled(tmp_path: Path) -> None:
    result = _build(tmp_path)

    assert result.workflow_run is not None
    assert result.workflow_run["workflow_id"] == "workflow-p1-local"
    assert result.workflow_run["workflow_run_id"] == "run-p1-g05"
    assert result.workflow_run["artifact_manifest_ref"] == "artifact_manifest.json"
    assert [step["step_id"] for step in result.workflow_run["steps"]] == [
        "source",
        "route",
        "uns",
        "deliver",
    ]
    assert _artifact_by_kind(result)["workflow_run"]["relative_path"] == "workflow_run.min.json"


def test_workflow_route_step_is_succeeded_with_route_decision(tmp_path: Path) -> None:
    result = _build(tmp_path)
    assert result.workflow_run is not None

    route_step = result.workflow_run["steps"][1]
    assert route_step["step_kind"] == "route"
    assert route_step["status"] == "succeeded"
    assert route_step["warnings"] == []
    assert route_step["artifact_refs"] == [result.artifact_id_by_kind["route_decision"]]
    metadata = route_step.get("metadata")
    assert metadata is not None
    assert metadata["route_runtime_available"] is True
    assert metadata["route_decision_ref"] == result.artifact_id_by_kind["route_decision"]


def test_workflow_uns_step_references_registered_uns_outputs(tmp_path: Path) -> None:
    result = _build(tmp_path)
    assert result.workflow_run is not None

    uns_step = result.workflow_run["steps"][2]
    assert uns_step["step_kind"] == "uns"
    assert uns_step["flow_kind"] == "uns"
    assert uns_step["depends_on"] == ["route"]
    assert uns_step["artifact_refs"] == [
        result.artifact_id_by_kind["uns_elements"],
        result.artifact_id_by_kind["uns_normalized_text"],
    ]


def test_unregistered_output_detector_returns_empty_for_registered_slice(tmp_path: Path) -> None:
    result = _build(tmp_path)

    unregistered = find_unregistered_output_paths_v1(
        out_dir=result.artifact_manifest_path.parent,
        manifest=result.artifact_manifest,
    )

    assert unregistered == ()


def test_helper_does_not_import_runner_filesystem_destination_or_uns_runtime() -> None:
    source = inspect.getsource(uns_local_spine_module)
    forbidden_refs = (
        "zephyr_ingest.runner",
        "process_task",
        "FilesystemDestination",
        "zephyr_ingest.destinations",
        "uns_stream",
        "it_stream",
        "queue_backend",
        "worker_runtime",
    )

    assert not any(ref in source for ref in forbidden_refs)


def test_helper_does_not_touch_it_output_behavior(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha-uns"
    _write_existing_uns_outputs(out_dir, include_optional=False)

    result = write_uns_local_slice_manifest_for_local_spine_v1(_spec(out_dir))

    assert "it_records" not in result.artifact_id_by_kind
    assert not (out_dir / "records.jsonl").exists()
    assert not (out_dir / "checkpoint.json").exists()
    assert not (out_dir / "logs.jsonl").exists()
    assert (out_dir / MINIMAL_ROUTE_DECISION_FILENAME).exists()
