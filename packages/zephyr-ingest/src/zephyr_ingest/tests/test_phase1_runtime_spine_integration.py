from __future__ import annotations

import hashlib
import inspect
import json
from collections.abc import Mapping
from pathlib import Path
from typing import NoReturn, cast

import pytest

import zephyr_ingest._internal.phase1_runtime_spine as phase1_runtime_spine_module
from it_stream.service import ItLogV1, ItProcessResultV1, ItRecordV1, ItStateV1
from zephyr_core import (
    DocumentMetadata,
    DocumentRef,
    ErrorCode,
    PartitionResult,
    PartitionStrategy,
    RunContext,
    ZephyrElement,
    ZephyrError,
)
from zephyr_core.contracts.v1.enums import RunOutcome
from zephyr_core.contracts.v1.models import EngineInfo
from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_manifest_v1
from zephyr_core.contracts.v2.minimal_workflow_runtime import validate_minimal_workflow_run_v1
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.runtime_status import validate_runtime_status_payload_v1
from zephyr_ingest.destinations.base import DeliveryReceipt
from zephyr_ingest.flow_processor import build_processor_for_flow_kind
from zephyr_ingest.runner import RetryConfig, RunnerConfig, process_task
from zephyr_ingest.task_v1 import (
    TaskDocumentInputV1,
    TaskExecutionV1,
    TaskIdentityV1,
    TaskInputsV1,
    TaskKind,
    TaskV1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _read_json(path: Path) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return cast("dict[str, object]", payload)


def _artifact_by_kind(manifest: Mapping[str, object]) -> dict[str, dict[str, object]]:
    return {
        str(artifact["artifact_kind"]): dict(artifact)
        for artifact in cast("list[Mapping[str, object]]", manifest["artifacts"])
    }


def _blocker_kinds(payload: Mapping[str, object]) -> set[str]:
    return {
        str(blocker["blocker_kind"])
        for blocker in cast("list[Mapping[str, object]]", payload["blockers"])
    }


def _run_context() -> RunContext:
    return RunContext.new(
        pipeline_version="test",
        run_id="run-ri01",
        timestamp_utc="2026-07-03T00:00:00Z",
    )


def _task(
    tmp_path: Path,
    *,
    kind: str,
    source: str,
    source_contract_id: str,
    filename: str,
    content: str,
    sha256: str,
) -> TaskV1:
    source_path = tmp_path / "source" / filename
    source_path.parent.mkdir(parents=True, exist_ok=True)
    source_path.write_text(content, encoding="utf-8", newline="\n")
    extension = source_path.suffix.lower()
    return TaskV1(
        task_id=f"task-{sha256[:8]}",
        kind=cast("TaskKind", kind),
        inputs=TaskInputsV1(
            document=TaskDocumentInputV1(
                uri=str(source_path),
                source=source,
                source_contract_id=source_contract_id,
                discovered_at_utc="2026-07-03T00:00:00Z",
                filename=source_path.name,
                extension=extension,
                size_bytes=source_path.stat().st_size,
            )
        ),
        execution=TaskExecutionV1(strategy=PartitionStrategy.AUTO, unique_element_ids=True),
        identity=TaskIdentityV1(pipeline_version="test", sha256=sha256),
    )


class UnsSuccessProcessor:
    def process(
        self,
        *,
        doc: object,
        strategy: PartitionStrategy,
        unique_element_ids: bool,
        run_id: str | None,
        pipeline_version: str | None,
        sha256: str,
    ) -> PartitionResult:
        del strategy, unique_element_ids, run_id, pipeline_version
        source = cast("DocumentRef", doc)
        return PartitionResult(
            document=DocumentMetadata(
                filename=source.filename or "document.txt",
                mime_type="text/plain",
                sha256=sha256,
                size_bytes=source.size_bytes or 0,
                created_at_utc=source.discovered_at_utc,
            ),
            engine=EngineInfo(
                name="unstructured",
                backend="local",
                version="0.0.0",
                strategy=PartitionStrategy.AUTO,
            ),
            elements=[
                ZephyrElement(
                    element_id="element-001",
                    type="NarrativeText",
                    text="hello",
                    metadata={"filename": source.filename},
                )
            ],
            normalized_text="hello\n",
            warnings=[],
        )


class ItSuccessProcessor:
    def process(
        self,
        *,
        doc: object,
        strategy: PartitionStrategy,
        unique_element_ids: bool,
        run_id: str | None,
        pipeline_version: str | None,
        sha256: str,
    ) -> ItProcessResultV1:
        del doc, strategy, unique_element_ids, run_id, pipeline_version
        return ItProcessResultV1(
            filename="customers.json",
            sha256=sha256,
            size_bytes=123,
            backend="airbyte-message-json",
            stream="customers",
            records=[
                ItRecordV1(
                    data={"customer_id": "001", "updated_at": "2026-07-03T00:00:00Z"},
                    emitted_at="2026-07-03T00:00:00Z",
                )
            ],
            states=[ItStateV1(data={"cursor": "2026-07-03T00:00:00Z"})],
            logs=[ItLogV1(level="INFO", message="processed customers")],
            warnings=[],
        )


class FailingProcessor:
    def process(
        self,
        *,
        doc: DocumentRef,
        strategy: PartitionStrategy,
        unique_element_ids: bool,
        run_id: str | None,
        pipeline_version: str | None,
        sha256: str,
    ) -> NoReturn:
        del doc, strategy, unique_element_ids, run_id, pipeline_version, sha256
        raise ZephyrError(
            code=ErrorCode.UNS_PARTITION_FAILED,
            message="partition failed",
            details={"retryable": False},
        )


class StaticDestination:
    name = "static"

    def __init__(self, *, ok: bool = True) -> None:
        self.ok = ok

    def __call__(
        self,
        *,
        out_root: Path,
        sha256: str,
        meta: object,
        result: object | None = None,
    ) -> DeliveryReceipt:
        del out_root, sha256, meta, result
        return DeliveryReceipt(destination=self.name, ok=self.ok)


def _assert_validated_spine(out_dir: Path) -> tuple[dict[str, object], dict[str, object]]:
    manifest = validate_minimal_artifact_manifest_v1(_read_json(out_dir / "artifact_manifest.json"))
    workflow = validate_minimal_workflow_run_v1(_read_json(out_dir / "workflow_run.min.json"))
    runtime_status = _read_json(out_dir / "runtime_status.json")
    validate_runtime_status_payload_v1(runtime_status)
    assert find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest) == ()
    return dict(manifest), dict(workflow)


def test_process_task_uns_local_success_emits_contract_validated_phase1_spine(
    tmp_path: Path,
) -> None:
    sha256 = "a" * 64
    out_root = tmp_path / "out"
    result = process_task(
        task=_task(
            tmp_path,
            kind="uns",
            source="local_text_file",
            source_contract_id="local_text_file_v1",
            filename="invoice.txt",
            content="hello\n",
            sha256=sha256,
        ),
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=UnsSuccessProcessor(),
        destination=StaticDestination(),
        flow_kind="uns",
    )

    assert result.outcome == RunOutcome.SUCCESS
    manifest, workflow = _assert_validated_spine(out_root / sha256)
    artifacts = _artifact_by_kind(manifest)
    assert {
        "route_decision",
        "uns_elements",
        "uns_normalized_text",
        "run_meta",
        "delivery_receipt",
        "usage_record",
        "package_manifest",
        "runtime_status",
        "workflow_run",
    } <= set(artifacts)
    assert workflow["status"] == "succeeded"
    assert [step["step_id"] for step in cast("list[Mapping[str, object]]", workflow["steps"])] == [
        "source",
        "route",
        "uns",
        "deliver",
    ]


def test_process_task_it_local_success_emits_contract_validated_phase1_spine(
    tmp_path: Path,
) -> None:
    sha256 = "b" * 64
    out_root = tmp_path / "out"
    result = process_task(
        task=_task(
            tmp_path,
            kind="it",
            source="local_json_file",
            source_contract_id="local_json_file_v1",
            filename="customers.json",
            content='{"records":[{"customer_id":"001"}]}\n',
            sha256=sha256,
        ),
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=ItSuccessProcessor(),
        destination=StaticDestination(),
        flow_kind="it",
    )

    assert result.outcome == RunOutcome.SUCCESS
    manifest, workflow = _assert_validated_spine(out_root / sha256)
    artifacts = _artifact_by_kind(manifest)
    assert {
        "route_decision",
        "it_records",
        "it_checkpoint",
        "run_meta",
        "delivery_receipt",
        "usage_record",
        "runtime_status",
        "workflow_run",
    } <= set(artifacts)
    assert "package_manifest" not in artifacts
    assert "uns_elements" not in artifacts
    assert workflow["status"] == "succeeded"
    assert [step["step_id"] for step in cast("list[Mapping[str, object]]", workflow["steps"])] == [
        "source",
        "route",
        "it",
        "deliver",
    ]


@pytest.mark.parametrize(
    ("flow_kind", "source", "source_contract_id", "filename", "content", "engine_backend"),
    [
        (
            "uns",
            "local_text_file",
            "local_text_file_v1",
            "real.txt",
            "Real UNS local runtime proof.\n",
            "local",
        ),
        (
            "it",
            "local_json_file",
            "local_json_file_v1",
            "real.json",
            '{"stream":"customers","records":[{"data":{"id":"001"}}]}\n',
            "airbyte-message-json",
        ),
    ],
)
def test_process_task_real_flow_processor_emits_phase1_spine(
    tmp_path: Path,
    flow_kind: str,
    source: str,
    source_contract_id: str,
    filename: str,
    content: str,
    engine_backend: str,
) -> None:
    sha256 = hashlib.sha256(content.encode("utf-8")).hexdigest()
    out_root = tmp_path / f"real-{flow_kind}"
    result = process_task(
        task=_task(
            tmp_path,
            kind=flow_kind,
            source=source,
            source_contract_id=source_contract_id,
            filename=filename,
            content=content,
            sha256=sha256,
        ),
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=build_processor_for_flow_kind(flow_kind=flow_kind),
        destination=StaticDestination(),
        flow_kind=cast("TaskKind", flow_kind),
    )

    assert result.outcome == RunOutcome.SUCCESS
    manifest, _workflow = _assert_validated_spine(out_root / sha256)
    run_meta = _read_json(out_root / sha256 / "run_meta.json")
    assert cast("Mapping[str, object]", run_meta["engine"])["backend"] == engine_backend
    assert manifest["flow_kind"] == flow_kind


def test_process_task_local_failure_emits_failed_spine_and_not_success(
    tmp_path: Path,
) -> None:
    sha256 = "c" * 64
    out_root = tmp_path / "out"
    result = process_task(
        task=_task(
            tmp_path,
            kind="uns",
            source="local_text_file",
            source_contract_id="local_text_file_v1",
            filename="broken.txt",
            content="hello\n",
            sha256=sha256,
        ),
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=FailingProcessor(),
        destination=StaticDestination(),
        flow_kind="uns",
    )

    assert result.outcome == RunOutcome.FAILED
    manifest, workflow = _assert_validated_spine(out_root / sha256)
    artifacts = _artifact_by_kind(manifest)
    runtime_status = _read_json(out_root / sha256 / "runtime_status.json")
    fixture = _read_json(out_root / sha256 / "failure_fixture.json")
    expected_failure_artifacts = {
        "run_meta",
        "failure_fixture",
        "delivery_receipt",
        "usage_record",
        "runtime_status",
    }
    assert expected_failure_artifacts <= set(artifacts)
    assert workflow["status"] == "failed"
    steps = cast("list[Mapping[str, object]]", workflow["steps"])
    assert len(steps) == 1
    assert steps[0]["status"] == "failed"
    assert fixture["expected_failure"] is True
    assert "runtime_flow_failure" in _blocker_kinds(runtime_status)
    assert cast("Mapping[str, object]", runtime_status["lifecycle"])["scenario"] == (
        "flow_failure_ZephyrError"
    )


def test_non_local_source_does_not_emit_phase1_local_spine(tmp_path: Path) -> None:
    sha256 = "d" * 64
    out_root = tmp_path / "out"
    result = process_task(
        task=_task(
            tmp_path,
            kind="uns",
            source="http",
            source_contract_id="http_document_v1",
            filename="remote.txt",
            content="hello\n",
            sha256=sha256,
        ),
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=UnsSuccessProcessor(),
        destination=StaticDestination(),
        flow_kind="uns",
    )

    assert result.outcome == RunOutcome.SUCCESS
    out_dir = out_root / sha256
    assert (out_dir / "runtime_status.json").exists()
    assert not (out_dir / "artifact_manifest.json").exists()
    assert not (out_dir / "workflow_run.min.json").exists()


def test_phase1_runtime_spine_bridge_avoids_forbidden_runtime_expansion() -> None:
    source = inspect.getsource(phase1_runtime_spine_module)
    forbidden_refs = (
        "queue_backend",
        "worker_runtime",
        "provider",
        "ocr",
        "vlm",
        "Phase2",
        "exactly_once",
        "write_delivery_dlq",
    )

    assert not any(ref in source for ref in forbidden_refs)
