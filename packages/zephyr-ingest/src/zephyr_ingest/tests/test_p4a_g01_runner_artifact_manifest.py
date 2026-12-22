from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import NoReturn, cast

import pytest

from it_stream.service import ItLogV1, ItProcessResultV1, ItRecordV1, ItStateV1
from zephyr_core import (
    DocumentMetadata,
    DocumentRef,
    ErrorCode,
    PartitionResult,
    PartitionStrategy,
    RunContext,
    RunMetaV1,
    ZephyrElement,
    ZephyrError,
)
from zephyr_core.contracts.v1.enums import RunOutcome
from zephyr_core.contracts.v1.models import EngineInfo
from zephyr_core.contracts.v2.artifact_manifest import validate_minimal_artifact_manifest_v1
from zephyr_core.contracts.v2.minimal_workflow_runtime import validate_minimal_workflow_run_v1
from zephyr_ingest._internal.artifact_manifest import find_unregistered_output_paths_v1
from zephyr_ingest._internal.p4a_runner_manifest import (
    P4A_RUNNER_FLOW_STATUS_FILENAME,
    P4A_RUNNER_STEP_EVIDENCE_FILENAME,
    P4A_RUNNER_TASK_REF_FILENAME,
    P4A_UNREGISTERED_OUTPUT_REPORT_FILENAME,
)
from zephyr_ingest._internal.runtime_status import validate_runtime_status_payload_v1
from zephyr_ingest.destinations.base import DeliveryReceipt
from zephyr_ingest.destinations.filesystem import FilesystemDestination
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


def _run_context(*, run_id: str = "run-p4a-g01") -> RunContext:
    return RunContext.new(
        pipeline_version="test",
        run_id=run_id,
        timestamp_utc="2026-07-09T00:00:00Z",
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
    source_path.write_text(content, encoding="utf-8")
    return TaskV1(
        task_id=f"task-{sha256[:8]}",
        kind=cast("TaskKind", kind),
        inputs=TaskInputsV1(
            document=TaskDocumentInputV1(
                uri=str(source_path),
                source=source,
                source_contract_id=source_contract_id,
                discovered_at_utc="2026-07-09T00:00:00Z",
                filename=source_path.name,
                extension=source_path.suffix.lower(),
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
                    data={"customer_id": "001", "updated_at": "2026-07-09T00:00:00Z"},
                    emitted_at="2026-07-09T00:00:00Z",
                )
            ],
            states=[ItStateV1(data={"cursor": "2026-07-09T00:00:00Z"})],
            logs=[ItLogV1(level="INFO", message="processed customers")],
            warnings=[],
        )


class FailingProcessor:
    def process(
        self,
        *,
        doc: object,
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


class FailingFilesystemDestination:
    name = "filesystem"

    def __call__(
        self,
        *,
        out_root: Path,
        sha256: str,
        meta: RunMetaV1,
        result: object | None = None,
    ) -> DeliveryReceipt:
        del out_root, sha256, meta, result
        return DeliveryReceipt(
            destination=self.name,
            ok=False,
            details={
                "retryable": False,
                "failure_kind": "operational",
                "error_code": "ZE-DELIVERY-FAILED",
            },
        )


def _validated_outputs(out_dir: Path) -> tuple[dict[str, object], dict[str, object]]:
    manifest = validate_minimal_artifact_manifest_v1(_read_json(out_dir / "artifact_manifest.json"))
    workflow_path = out_dir / "workflow_run.min.json"
    workflow: dict[str, object] = {}
    if workflow_path.exists():
        workflow = dict(validate_minimal_workflow_run_v1(_read_json(workflow_path)))
    validate_runtime_status_payload_v1(_read_json(out_dir / "runtime_status.json"))
    assert find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest) == ()
    assert _read_json(out_dir / P4A_UNREGISTERED_OUTPUT_REPORT_FILENAME)["detector_status"] == (
        "clean"
    )
    return dict(manifest), dict(workflow)


def _required_p4a_artifact_kinds() -> set[str]:
    return {
        "runner_task_ref",
        "runner_flow_status",
        "runner_step_evidence",
        "unregistered_output_detector_result",
        "runtime_status",
        "workflow_run",
        "run_meta",
        "delivery_receipt",
        "usage_record",
    }


def test_process_task_uns_success_is_manifest_accounted(tmp_path: Path) -> None:
    sha256 = "1" * 64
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
        destination=FilesystemDestination(),
        flow_kind="uns",
    )

    assert result.outcome == RunOutcome.SUCCESS
    out_dir = out_root / sha256
    manifest, _ = _validated_outputs(out_dir)
    artifacts = _artifact_by_kind(manifest)
    assert _required_p4a_artifact_kinds() <= set(artifacts)
    assert {"uns_elements", "uns_normalized_text", "package_manifest"} <= set(artifacts)
    assert _read_json(out_dir / P4A_RUNNER_STEP_EVIDENCE_FILENAME)["status"] == "succeeded"
    assert _read_json(out_dir / P4A_RUNNER_FLOW_STATUS_FILENAME)["result_kind"] == (
        "PartitionResult"
    )


def test_process_task_it_success_is_manifest_accounted_without_vector_claim(
    tmp_path: Path,
) -> None:
    sha256 = "2" * 64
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
        destination=FilesystemDestination(),
        flow_kind="it",
    )

    assert result.outcome == RunOutcome.SUCCESS
    out_dir = out_root / sha256
    manifest, _ = _validated_outputs(out_dir)
    artifacts = _artifact_by_kind(manifest)
    assert _required_p4a_artifact_kinds() <= set(artifacts)
    assert {"it_records", "it_checkpoint", "it_logs"} <= set(artifacts)
    assert "package_manifest" not in artifacts
    flow_status = _read_json(out_dir / P4A_RUNNER_FLOW_STATUS_FILENAME)
    assert flow_status["result_kind"] == "ItProcessResultV1"
    assert "vector_DB_runtime" in cast("list[str]", flow_status["not_claimed"])


def test_process_task_ZephyrError_failure_is_manifest_accounted_and_not_success(
    tmp_path: Path,
) -> None:
    sha256 = "3" * 64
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
        destination=FilesystemDestination(),
        flow_kind="uns",
    )

    assert result.outcome == RunOutcome.FAILED
    out_dir = out_root / sha256
    manifest, _ = _validated_outputs(out_dir)
    artifacts = _artifact_by_kind(manifest)
    assert _required_p4a_artifact_kinds() <= set(artifacts)
    assert "failure_fixture" in artifacts
    flow_status = _read_json(out_dir / P4A_RUNNER_FLOW_STATUS_FILENAME)
    step_evidence = _read_json(out_dir / P4A_RUNNER_STEP_EVIDENCE_FILENAME)
    runtime_status = _read_json(out_dir / "runtime_status.json")
    assert flow_status["runtime_branch"] == "ZephyrError"
    assert flow_status["flow_status"] == "failed"
    assert step_evidence["status"] == "failed"
    assert cast("Mapping[str, object]", runtime_status["lifecycle"])["scenario"] == (
        "flow_failure_ZephyrError"
    )


def test_process_task_delivery_failure_accounts_receipt_and_dlq_boundary(
    tmp_path: Path,
) -> None:
    sha256 = "4" * 64
    out_root = tmp_path / "out"

    result = process_task(
        task=_task(
            tmp_path,
            kind="uns",
            source="local_text_file",
            source_contract_id="local_text_file_v1",
            filename="delivery.txt",
            content="hello\n",
            sha256=sha256,
        ),
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=UnsSuccessProcessor(),
        destination=FailingFilesystemDestination(),
        flow_kind="uns",
    )

    assert result.outcome == RunOutcome.SUCCESS
    assert result.delivery_receipt is not None
    assert result.delivery_receipt.ok is False
    assert result.dlq_written is True
    out_dir = out_root / sha256
    _validated_outputs(out_dir)
    report = _read_json(out_dir / P4A_UNREGISTERED_OUTPUT_REPORT_FILENAME)
    flow_status = _read_json(out_dir / P4A_RUNNER_FLOW_STATUS_FILENAME)
    step_evidence = _read_json(out_dir / P4A_RUNNER_STEP_EVIDENCE_FILENAME)
    runtime_status = _read_json(out_dir / "runtime_status.json")
    assert flow_status["delivery"] == {
        "destination": "filesystem",
        "delivery_status": "failed",
        "delivery_receipt_ok": False,
        "failure_retryability": "non_retryable",
        "failure_kind": "operational",
        "error_code": "ZE-DELIVERY-FAILED",
        "dlq_written": True,
        "dlq_manifest_policy": "out_root_non_integrated_exclusion",
    }
    assert report["documented_exclusions"]
    assert step_evidence["status"] == "failed"
    assert cast("Mapping[str, object]", runtime_status["lifecycle"])["scenario"] == (
        "delivery_failure_receipt_false"
    )


def test_malicious_task_metadata_is_not_public_manifest_metadata(
    tmp_path: Path,
) -> None:
    sha256 = "5" * 64
    out_root = tmp_path / "out"

    process_task(
        task=_task(
            tmp_path,
            kind="uns",
            source="token_secret_password_secret",
            source_contract_id="local_text_file_v1",
            filename="safe.txt",
            content="hello\n",
            sha256=sha256,
        ),
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=UnsSuccessProcessor(),
        destination=FilesystemDestination(),
        flow_kind="uns",
    )

    out_dir = out_root / sha256
    manifest, _ = _validated_outputs(out_dir)
    public_artifacts = [
        artifact
        for artifact in cast("list[Mapping[str, object]]", manifest["artifacts"])
        if artifact["visibility"] == "public"
    ]
    public_blob = json.dumps(public_artifacts, sort_keys=True)
    task_ref = _read_json(out_dir / P4A_RUNNER_TASK_REF_FILENAME)
    assert "token_secret_password_secret" not in public_blob
    assert "token_secret_password_secret" not in json.dumps(task_ref, sort_keys=True)


def test_repeated_runner_manifest_shape_is_deterministic(tmp_path: Path) -> None:
    observed: list[list[tuple[str, str, str]]] = []
    for index in (1, 2):
        sha256 = "6" * 64
        out_root = tmp_path / f"out-{index}"
        process_task(
            task=_task(
                tmp_path / f"case-{index}",
                kind="uns",
                source="local_text_file",
                source_contract_id="local_text_file_v1",
                filename="repeat.txt",
                content="hello\n",
                sha256=sha256,
            ),
            cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
            ctx=_run_context(run_id="run-p4a-repeat"),
            processor=UnsSuccessProcessor(),
            destination=FilesystemDestination(),
            flow_kind="uns",
        )
        manifest = validate_minimal_artifact_manifest_v1(
            _read_json(out_root / sha256 / "artifact_manifest.json")
        )
        observed.append(
            sorted(
                (
                    artifact["artifact_kind"],
                    artifact["relative_path"],
                    artifact["hash_status"],
                )
                for artifact in manifest["artifacts"]
            )
        )

    assert observed[0] == observed[1]
