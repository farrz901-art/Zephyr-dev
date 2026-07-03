from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.it_local_spine as it_local_spine_module
from it_stream.artifacts import dump_it_artifacts
from it_stream.service import ItLogV1, ItProcessResultV1, ItRecordV1, ItStateV1
from zephyr_core.contracts.v2.source_identity_contracts import sha256_source_identity_set_v1
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.it_local_spine import (
    ItLocalSpineBuildResultV1,
    ItLocalSpineBuildSpecV1,
    write_it_local_cursor_manifest_for_local_spine_v1,
)
from zephyr_ingest._internal.route_decision import MINIMAL_ROUTE_DECISION_FILENAME
from zephyr_ingest._internal.source_identity import (
    build_local_json_file_source_identity_set_v1,
    build_minimal_artifact_source_ref_from_source_identity_set_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _source_ref() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_uri": "local_json_file://customers.json",
        "source_sha256": "1" * 64,
        "source_id": "source.local_json.customers",
        "source_kind": "filesystem",
        "metadata": {"selector": "single_local_json_fixture"},
    }


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _delivery_receipt() -> dict[str, object]:
    return {
        "destination": "filesystem",
        "ok": True,
        "details": {"out_dir": "local-it-run"},
        "summary": {"delivery_outcome": "delivered", "payload_count": 1},
    }


def _usage_record() -> dict[str, object]:
    return {
        "schema_version": 1,
        "record_kind": "raw_technical_usage_fact_v1",
        "non_billing": True,
        "linkage": {"run_id": "run-p1-g06"},
        "result": {"delivery_outcome": "delivered"},
        "recovery": {"recovery_kind": "none"},
        "not_claimed": ["billing", "pricing", "quota"],
    }


def _write_existing_it_outputs(
    out_dir: Path,
    *,
    include_logs: bool = True,
    include_delivery: bool = True,
) -> None:
    result = ItProcessResultV1(
        filename="customers.json",
        sha256="a" * 64,
        size_bytes=123,
        backend="airbyte-message-json",
        stream="customers",
        records=[
            ItRecordV1(
                data={
                    "customer_id": "001",
                    "updated_at": "2026-06-01T00:00:00Z",
                    "name": "Ada",
                },
                emitted_at="2026-06-01T00:00:00Z",
            ),
            ItRecordV1(
                data={
                    "customer_id": "002",
                    "updated_at": "2026-06-02T00:00:00Z",
                    "name": "Bob",
                },
                emitted_at="2026-06-02T00:00:00Z",
            ),
        ],
        states=[ItStateV1(data={"cursor": "2026-06-02T00:00:00Z"})],
        logs=[ItLogV1(level="INFO", message="processed customers")],
        warnings=[],
    )
    dump_it_artifacts(out_dir=out_dir, result=result, pipeline_version="p1-g06")
    if not include_logs:
        (out_dir / "logs.jsonl").unlink()
    _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g06"}\n')
    if include_delivery:
        _write(
            out_dir / "delivery_receipt.json",
            json.dumps(_delivery_receipt(), ensure_ascii=False, sort_keys=True) + "\n",
        )
        _write(
            out_dir / "usage_record.json",
            json.dumps(_usage_record(), ensure_ascii=False, sort_keys=True) + "\n",
        )


def _spec(
    out_dir: Path,
    *,
    include_workflow_run: bool = True,
    validate_checkpoint: bool = True,
) -> ItLocalSpineBuildSpecV1:
    return ItLocalSpineBuildSpecV1(
        out_dir=out_dir,
        run_id="run-p1-g06",
        task_id="task-p1-g06",
        workflow_id="workflow-p1-local",
        workflow_run_id="run-p1-g06",
        source_ref=_source_ref(),
        source_identity_ref="source_identity.customers",
        source_identity_sha256="2" * 64,
        created_at_utc="2026-06-25T00:00:00Z",
        completed_at_utc="2026-06-25T00:00:01Z",
        include_workflow_run=include_workflow_run,
        validate_checkpoint=validate_checkpoint,
    )


def _build(
    tmp_path: Path,
    *,
    include_logs: bool = True,
    include_delivery: bool = True,
    include_workflow_run: bool = True,
    validate_checkpoint: bool = True,
) -> ItLocalSpineBuildResultV1:
    out_dir = tmp_path / "out" / "sha-it"
    _write_existing_it_outputs(
        out_dir,
        include_logs=include_logs,
        include_delivery=include_delivery,
    )
    return write_it_local_cursor_manifest_for_local_spine_v1(
        _spec(
            out_dir,
            include_workflow_run=include_workflow_run,
            validate_checkpoint=validate_checkpoint,
        )
    )


def _build_with_source_identity(tmp_path: Path) -> ItLocalSpineBuildResultV1:
    out_dir = tmp_path / "out" / "sha-it"
    source_path = _write(
        tmp_path / "source" / "customers.json",
        json.dumps(
            {"records": [{"customer_id": "001", "updated_at": "2026-06-01T00:00:00Z"}]},
            ensure_ascii=False,
            sort_keys=True,
        )
        + "\n",
    )
    source_identity = build_local_json_file_source_identity_set_v1(
        path=source_path,
        source_id="local_json_customers",
        discovered_at_utc="2026-06-25T00:00:00Z",
    )
    source_ref = build_minimal_artifact_source_ref_from_source_identity_set_v1(source_identity)
    _write_existing_it_outputs(out_dir)
    return write_it_local_cursor_manifest_for_local_spine_v1(
        ItLocalSpineBuildSpecV1(
            out_dir=out_dir,
            run_id="run-p1-g06",
            task_id="task-p1-g06",
            workflow_id="workflow-p1-local",
            workflow_run_id="run-p1-g06",
            source_ref=source_ref,
            source_identity=source_identity,
            created_at_utc="2026-06-25T00:00:00Z",
            completed_at_utc="2026-06-25T00:00:01Z",
        )
    )


def _build_checkpoint_only(tmp_path: Path) -> ItLocalSpineBuildResultV1:
    out_dir = tmp_path / "out" / "sha-it"
    result = ItProcessResultV1(
        filename="customers.json",
        sha256="b" * 64,
        size_bytes=123,
        backend="airbyte-message-json",
        stream="customers",
        records=[],
        states=[ItStateV1(data={"cursor": "2026-06-02T00:00:00Z"})],
        logs=[],
        warnings=[],
    )
    dump_it_artifacts(out_dir=out_dir, result=result, pipeline_version="p1-g06")
    _write(out_dir / "run_meta.json", '{"run_id":"run-p1-g06"}\n')
    return write_it_local_cursor_manifest_for_local_spine_v1(_spec(out_dir))


def _artifact_by_kind(result: ItLocalSpineBuildResultV1) -> dict[str, dict[str, object]]:
    return {
        artifact["artifact_kind"]: dict(artifact)
        for artifact in result.artifact_manifest["artifacts"]
    }


def test_builds_it_local_cursor_manifest_from_existing_outputs(tmp_path: Path) -> None:
    result = _build(tmp_path)

    assert result.route_decision_path.name == "route_decision.min.json"
    assert result.artifact_manifest_path.name == "artifact_manifest.json"
    assert result.workflow_run_path is not None
    assert result.workflow_run_path.name == "workflow_run.min.json"
    assert result.route_decision_path.exists()
    assert result.artifact_manifest_path.exists()
    assert result.workflow_run_path.exists()
    assert result.artifact_manifest["flow_kind"] == "it"
    assert result.artifact_manifest["profile"] == "minimal"
    assert result.checkpoint_validation_status == "supported"


def test_writes_route_decision_selecting_it(tmp_path: Path) -> None:
    result = _build(tmp_path)

    assert result.route_decision["decision_status"] == "selected"
    assert result.route_decision["selected_flow_kind"] == "it"
    assert result.route_decision["candidate_flow_kinds"] == ["it", "uns"]
    assert result.route_decision["route_policy"] == "local_source_contract_v1"
    assert result.route_decision["route_runtime_available"] is True
    assert result.route_decision["decision_reason"] == (
        "local source contract selected IT local cursor slice"
    )


def test_route_decision_can_use_p1_g04_source_identity_selected_it(
    tmp_path: Path,
) -> None:
    result = _build_with_source_identity(tmp_path)
    route = result.route_decision
    metadata = route.get("metadata")
    assert isinstance(metadata, dict)
    rejected_routes = metadata.get("rejected_routes")
    assert isinstance(rejected_routes, list)

    assert route["decision_status"] == "selected"
    assert route["selected_flow_kind"] == "it"
    assert (
        route["decision_reason"] == "local JSON source contract selected IT local structured step"
    )
    assert metadata["selected_step_kind"] == "it_local_cursor_read"
    assert metadata["helper"] == "it_local_spine"
    assert any(
        cast("dict[str, object]", route_rejection).get("route_key") == "uns_local_document_step"
        for route_rejection in cast("list[object]", rejected_routes)
    )
    assert any(
        cast("dict[str, object]", route_rejection).get("route_key")
        == "scheduler_api_or_external_connector"
        for route_rejection in cast("list[object]", rejected_routes)
    )


def test_route_decision_source_identity_sha_matches_p1_g03_identity(
    tmp_path: Path,
) -> None:
    out_dir = tmp_path / "out" / "sha-it"
    source_path = _write(
        tmp_path / "source" / "customers.json",
        '{"records":[{"customer_id":"001"}]}\n',
    )
    source_identity = build_local_json_file_source_identity_set_v1(
        path=source_path,
        source_id="local_json_customers",
        discovered_at_utc="2026-06-25T00:00:00Z",
    )
    source_ref = build_minimal_artifact_source_ref_from_source_identity_set_v1(source_identity)
    _write_existing_it_outputs(out_dir)

    result = write_it_local_cursor_manifest_for_local_spine_v1(
        ItLocalSpineBuildSpecV1(
            out_dir=out_dir,
            run_id="run-p1-g06",
            task_id="task-p1-g06",
            workflow_id="workflow-p1-local",
            workflow_run_id="run-p1-g06",
            source_ref=source_ref,
            source_identity=source_identity,
            created_at_utc="2026-06-25T00:00:00Z",
        )
    )

    assert result.route_decision["source_identity_sha256"] == sha256_source_identity_set_v1(
        source_identity
    )


def test_registers_records_jsonl_as_it_records_operator(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifact = _artifact_by_kind(result)["it_records"]

    assert artifact["relative_path"] == "records.jsonl"
    assert artifact["visibility"] == "operator"
    assert artifact["producer"] == "it-stream"
    assert artifact["media_type"] == "application/x-ndjson"
    assert artifact["hash_status"] == "hashed"


def test_registers_checkpoint_json_as_it_checkpoint_internal(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifact = _artifact_by_kind(result)["it_checkpoint"]

    assert artifact["relative_path"] == "checkpoint.json"
    assert artifact["visibility"] == "internal"
    assert artifact["producer"] == "it-stream"
    assert artifact["media_type"] == "application/json"
    assert artifact["hash_status"] == "hashed"


def test_registers_logs_jsonl_as_it_logs_internal_if_present(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifact = _artifact_by_kind(result)["it_logs"]

    assert artifact["relative_path"] == "logs.jsonl"
    assert artifact["visibility"] == "internal"
    assert artifact["producer"] == "it-stream"
    assert artifact["media_type"] == "application/x-ndjson"


def test_registers_run_meta_as_internal(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifact = _artifact_by_kind(result)["run_meta"]

    assert artifact["relative_path"] == "run_meta.json"
    assert artifact["visibility"] == "internal"
    assert artifact["producer"] == "zephyr-ingest"


def test_preserves_delivery_and_usage_as_evidence(tmp_path: Path) -> None:
    result = _build(tmp_path)
    artifacts = _artifact_by_kind(result)

    assert artifacts["delivery_receipt"]["relative_path"] == "delivery_receipt.json"
    assert artifacts["delivery_receipt"]["visibility"] == "evidence"
    assert artifacts["delivery_receipt"]["producer"] == "zephyr-ingest"
    assert artifacts["usage_record"]["relative_path"] == "usage_record.json"
    assert artifacts["usage_record"]["visibility"] == "evidence"
    assert artifacts["usage_record"]["producer"] == "zephyr-ingest"


@pytest.mark.parametrize(
    "filename",
    ["elements.json", "normalized.txt", "package_manifest.json"],
)
def test_rejects_contaminating_outputs_in_it_output_dir(
    tmp_path: Path,
    filename: str,
) -> None:
    out_dir = tmp_path / "out" / "sha-it"
    _write_existing_it_outputs(out_dir)
    _write(out_dir / filename, "{}\n")

    with pytest.raises(ValueError, match=f"IT local spine contamination.*{filename}"):
        write_it_local_cursor_manifest_for_local_spine_v1(_spec(out_dir))


def test_validates_checkpoint_json_as_it_checkpoint(tmp_path: Path) -> None:
    result = _build(tmp_path)

    assert result.checkpoint_validation_status == "supported"


def test_checkpoint_only_run_manifest_valid(tmp_path: Path) -> None:
    result = _build_checkpoint_only(tmp_path)
    artifacts = _artifact_by_kind(result)

    assert result.checkpoint_validation_status == "supported"
    assert artifacts["it_records"]["relative_path"] == "records.jsonl"
    assert artifacts["it_records"]["created"] is True
    assert artifacts["it_checkpoint"]["relative_path"] == "checkpoint.json"
    assert result.workflow_run is not None
    it_step = result.workflow_run["steps"][2]
    assert it_step["artifact_refs"] == [
        result.artifact_id_by_kind["it_records"],
        result.artifact_id_by_kind["it_checkpoint"],
    ]


def test_can_skip_checkpoint_validation_when_requested(tmp_path: Path) -> None:
    result = _build(tmp_path, validate_checkpoint=False)

    assert result.checkpoint_validation_status == "skipped"


def test_rejects_malformed_checkpoint(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha-it"
    _write_existing_it_outputs(out_dir)
    _write(out_dir / "checkpoint.json", "{not-json\n")

    with pytest.raises(ValueError, match="valid JSON"):
        write_it_local_cursor_manifest_for_local_spine_v1(_spec(out_dir))


def test_rejects_wrong_flow_kind_checkpoint(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha-it"
    _write_existing_it_outputs(out_dir)
    _write(
        out_dir / "checkpoint.json",
        json.dumps(
            {
                "schema_version": 1,
                "flow_kind": "uns",
                "stream": None,
                "task_identity_key": "task-key",
                "provenance": None,
                "checkpoints": [],
            },
            sort_keys=True,
        )
        + "\n",
    )

    with pytest.raises(ValueError, match="flow kind"):
        write_it_local_cursor_manifest_for_local_spine_v1(_spec(out_dir))


def test_writes_workflow_run_min_json_when_enabled(tmp_path: Path) -> None:
    result = _build(tmp_path)

    assert result.workflow_run is not None
    assert result.workflow_run["workflow_id"] == "workflow-p1-local"
    assert result.workflow_run["workflow_run_id"] == "run-p1-g06"
    assert result.workflow_run["artifact_manifest_ref"] == "artifact_manifest.json"
    assert [step["step_id"] for step in result.workflow_run["steps"]] == [
        "source",
        "route",
        "it",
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


def test_workflow_it_step_references_records_and_checkpoint(tmp_path: Path) -> None:
    result = _build(tmp_path)
    assert result.workflow_run is not None

    it_step = result.workflow_run["steps"][2]
    assert it_step["step_kind"] == "it"
    assert it_step["flow_kind"] == "it"
    assert it_step["depends_on"] == ["route"]
    assert it_step["artifact_refs"] == [
        result.artifact_id_by_kind["it_records"],
        result.artifact_id_by_kind["it_checkpoint"],
    ]


def test_workflow_it_step_uses_logs_as_evidence_if_present(tmp_path: Path) -> None:
    result = _build(tmp_path)
    assert result.workflow_run is not None

    it_step = result.workflow_run["steps"][2]
    assert it_step["evidence_refs"] == [result.artifact_id_by_kind["it_logs"]]


def test_deliver_step_omitted_without_delivery_receipt(tmp_path: Path) -> None:
    result = _build(tmp_path, include_delivery=False)
    assert result.workflow_run is not None

    assert [step["step_id"] for step in result.workflow_run["steps"]] == ["source", "route", "it"]
    assert "delivery_receipt" not in result.artifact_id_by_kind


def test_deliver_step_added_when_delivery_receipt_present(tmp_path: Path) -> None:
    result = _build(tmp_path, include_delivery=True)
    assert result.workflow_run is not None

    deliver_step = result.workflow_run["steps"][3]
    assert deliver_step["step_kind"] == "deliver"
    assert deliver_step["depends_on"] == ["it"]
    assert deliver_step["evidence_refs"] == [
        result.artifact_id_by_kind["delivery_receipt"],
        result.artifact_id_by_kind["usage_record"],
    ]


def test_unregistered_output_detector_returns_empty_for_registered_it_slice(
    tmp_path: Path,
) -> None:
    result = _build(tmp_path)

    unregistered = find_unregistered_output_paths_v1(
        out_dir=result.artifact_manifest_path.parent,
        manifest=result.artifact_manifest,
    )

    assert unregistered == ()


def test_repeated_it_local_manifest_run_is_deterministic(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha-it"
    _write_existing_it_outputs(out_dir)
    spec = _spec(out_dir)

    first = write_it_local_cursor_manifest_for_local_spine_v1(spec)
    second = write_it_local_cursor_manifest_for_local_spine_v1(spec)

    assert (
        first.route_decision["route_decision_sha256"]
        == second.route_decision["route_decision_sha256"]
    )
    assert first.artifact_manifest["manifest_sha256"] == second.artifact_manifest["manifest_sha256"]
    assert first.workflow_run is not None
    assert second.workflow_run is not None
    assert first.workflow_run["workflow_run_sha256"] == second.workflow_run["workflow_run_sha256"]


def test_helper_does_not_import_runner_filesystem_destination_service_or_sources() -> None:
    source = inspect.getsource(it_local_spine_module)
    forbidden_refs = (
        "zephyr_ingest.runner",
        "process_task",
        "FilesystemDestination",
        "zephyr_ingest.destinations",
        "it_stream.service",
        "it_stream.artifact_adapter",
        "dump_it_artifacts",
        "it_stream.sources",
        "uns_stream",
        "uns_local_spine",
        "queue_backend",
        "worker_runtime",
    )

    assert not any(ref in source for ref in forbidden_refs)


def test_helper_does_not_reuse_uns_local_spine_as_generic_helper() -> None:
    source = inspect.getsource(it_local_spine_module)

    assert "UnsLocalSpine" not in source
    assert "write_uns_local_slice" not in source


def test_helper_does_not_accept_uns_or_package_manifest_outputs(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha-it"
    _write_existing_it_outputs(out_dir)

    result = write_it_local_cursor_manifest_for_local_spine_v1(_spec(out_dir))

    assert "uns_elements" not in result.artifact_id_by_kind
    assert "uns_normalized_text" not in result.artifact_id_by_kind
    assert "package_manifest" not in result.artifact_id_by_kind
    assert not (out_dir / "elements.json").exists()
    assert not (out_dir / "normalized.txt").exists()
    assert not (out_dir / "package_manifest.json").exists()
    assert (out_dir / MINIMAL_ROUTE_DECISION_FILENAME).exists()


def test_helper_does_not_register_vector_runtime_artifacts(tmp_path: Path) -> None:
    result = _build(tmp_path)
    out_dir = result.artifact_manifest_path.parent
    artifact_kinds = set(result.artifact_id_by_kind)

    assert not any("vector" in artifact_kind for artifact_kind in artifact_kinds)
    assert not any("embedding" in artifact_kind for artifact_kind in artifact_kinds)
    assert not (out_dir / "vectors.jsonl").exists()
    assert not (out_dir / "embeddings.jsonl").exists()


def test_logs_jsonl_is_optional(tmp_path: Path) -> None:
    result = _build(tmp_path, include_logs=False)
    assert result.workflow_run is not None

    assert "it_logs" not in result.artifact_id_by_kind
    it_step = result.workflow_run["steps"][2]
    assert it_step["evidence_refs"] == []


def test_workflow_run_can_be_disabled(tmp_path: Path) -> None:
    result = _build(tmp_path, include_workflow_run=False)

    assert result.workflow_run_path is None
    assert result.workflow_run is None
    assert "workflow_run" not in result.artifact_id_by_kind
