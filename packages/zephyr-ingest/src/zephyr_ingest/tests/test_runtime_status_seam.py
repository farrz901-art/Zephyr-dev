from __future__ import annotations

import ast
import inspect
import json
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

import zephyr_ingest._internal.runtime_status as runtime_status_module
import zephyr_ingest._internal.runtime_status_seam as seam_module
import zephyr_ingest.runner as runner_module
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
from zephyr_ingest._internal.runtime_status_seam import (
    RUNTIME_STATUS_ARTIFACT_FILENAME,
    build_runtime_status_supplied_facts_v1,
    write_runtime_status_artifact_v1,
)
from zephyr_ingest.destinations.base import DeliveryReceipt
from zephyr_ingest.runner import RetryConfig, RunnerConfig, process_task
from zephyr_ingest.task_v1 import (
    TaskDocumentInputV1,
    TaskExecutionV1,
    TaskIdentityV1,
    TaskInputsV1,
    TaskV1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _success_supplied_facts() -> dict[str, object]:
    return build_runtime_status_supplied_facts_v1(
        run_id="run-d34-r",
        task_id="task-d34-r",
        task_kind="uns",
        flow_kind="uns",
        sha256="c" * 64,
        pipeline_version="test",
        created_at_utc="2026-06-28T00:00:00Z",
        source_contract_id="local_file:v1",
        execution_mode="batch",
        runtime_branch="success",
        runtime_outcome="success",
        delivery_receipt_ok=True,
        usage_record_emitted=True,
        artifact_manifest_emitted=True,
        artifact_manifest_validated=False,
        run_index_refreshed=True,
    )


def _failure_supplied_facts(*, delivery_receipt_ok: bool = True) -> dict[str, object]:
    return build_runtime_status_supplied_facts_v1(
        run_id="run-d34-r",
        task_id="task-d34-r",
        task_kind="uns",
        flow_kind="uns",
        sha256="d" * 64,
        pipeline_version="test",
        created_at_utc="2026-06-28T00:00:00Z",
        source_contract_id="local_file:v1",
        execution_mode="batch",
        runtime_branch="ZephyrError",
        runtime_outcome="failed",
        error_kind="ZephyrError",
        error_code="ZE-UNS-PARTITION-FAILED",
        delivery_receipt_ok=delivery_receipt_ok,
        usage_record_emitted=True,
    )


def _read_json(path: Path) -> dict[str, object]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    return cast("dict[str, object]", raw)


def _blocker_kinds(payload: dict[str, object]) -> set[object]:
    return {item["blocker_kind"] for item in cast("list[dict[str, object]]", payload["blockers"])}


def _nonclaim_kinds(payload: dict[str, object]) -> set[object]:
    return {item["nonclaim_kind"] for item in cast("list[dict[str, object]]", payload["nonclaims"])}


def _task(tmp_path: Path, *, sha256: str = "e" * 64) -> TaskV1:
    doc_path = tmp_path / f"{sha256[:8]}.txt"
    doc_path.write_text("hello", encoding="utf-8")
    return TaskV1(
        task_id=f"task-{sha256[:8]}",
        kind="uns",
        inputs=TaskInputsV1(
            document=TaskDocumentInputV1(
                uri=str(doc_path),
                source="local_file",
                source_contract_id="local_file:v1",
                discovered_at_utc="2026-06-28T00:00:00Z",
                filename=doc_path.name,
                extension=".txt",
                size_bytes=doc_path.stat().st_size,
            )
        ),
        execution=TaskExecutionV1(strategy=PartitionStrategy.AUTO, unique_element_ids=True),
        identity=TaskIdentityV1(pipeline_version="test", sha256=sha256),
    )


def _partition_result(doc: DocumentRef, *, sha256: str) -> PartitionResult:
    return PartitionResult(
        document=DocumentMetadata(
            filename=doc.filename,
            mime_type="text/plain",
            sha256=sha256,
            size_bytes=doc.size_bytes,
            created_at_utc=doc.discovered_at_utc,
        ),
        engine=EngineInfo(
            name="unstructured",
            backend="local",
            version="0.0.0",
            strategy=PartitionStrategy.AUTO,
        ),
        elements=[ZephyrElement(element_id="1", type="Title", text="Hello", metadata={})],
        normalized_text="Hello",
        warnings=[],
    )


class SuccessProcessor:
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
        return _partition_result(cast("DocumentRef", doc), sha256=sha256)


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
    ) -> PartitionResult:
        del doc, strategy, unique_element_ids, run_id, pipeline_version, sha256
        raise ZephyrError(
            code=ErrorCode.UNS_PARTITION_FAILED,
            message="partition failed",
            details={"retryable": False},
        )


class StaticDestination:
    name = "static"

    def __init__(self, *, ok: bool) -> None:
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


def _run_context() -> RunContext:
    return RunContext.new(
        pipeline_version="test",
        run_id="run-d34-r",
        timestamp_utc="2026-06-28T00:00:00Z",
    )


def test_seam_writes_runtime_status_json(tmp_path: Path) -> None:
    supplied_facts = _success_supplied_facts()
    out_dir = tmp_path / "out" / "sha"

    result = write_runtime_status_artifact_v1(out_dir=out_dir, supplied_facts=supplied_facts)

    assert result.path == out_dir / RUNTIME_STATUS_ARTIFACT_FILENAME
    payload = _read_json(result.path)
    assert runtime_status_module.validate_runtime_status_payload_v1(
        payload,
        supplied_facts=supplied_facts,
    )


def test_persisted_payload_uses_runtime_integrated_candidate(tmp_path: Path) -> None:
    result = write_runtime_status_artifact_v1(
        out_dir=tmp_path / "out" / "sha",
        supplied_facts=_success_supplied_facts(),
    )
    payload = _read_json(result.path)
    nonclaim_kinds = _nonclaim_kinds(payload)

    assert "status_artifact_persistence_not_claimed" not in nonclaim_kinds
    assert "runtime_reachable_not_claimed" not in nonclaim_kinds
    assert "runtime_integrated_lifecycle_not_claimed" not in nonclaim_kinds
    assert "Phase2_unblocked_not_claimed" in nonclaim_kinds
    assert "production_readiness_not_claimed" in nonclaim_kinds
    assert "status_artifact_persisted" not in json.dumps(payload, sort_keys=True)


def test_seam_failure_payload_derives_ZephyrError_status(tmp_path: Path) -> None:
    result = write_runtime_status_artifact_v1(
        out_dir=tmp_path / "out" / "sha",
        supplied_facts=_failure_supplied_facts(),
    )
    payload = _read_json(result.path)

    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "flow_failure_ZephyrError"
    )
    assert "runtime_flow_failure" in _blocker_kinds(payload)


def test_path_topology_is_per_run_runtime_status_json(tmp_path: Path) -> None:
    out_root = tmp_path / "out"
    out_dir = out_root / "sha"

    result = write_runtime_status_artifact_v1(
        out_dir=out_dir,
        supplied_facts=_success_supplied_facts(),
    )

    assert result.path == out_dir / "runtime_status.json"
    assert not (out_root / "runtime_status.json").exists()
    assert not (out_root / "_dlq").exists()


def test_no_manifest_workflow_runmeta_or_package_mutation(tmp_path: Path) -> None:
    out_dir = tmp_path / "out" / "sha"

    write_runtime_status_artifact_v1(out_dir=out_dir, supplied_facts=_success_supplied_facts())

    assert sorted(path.name for path in out_dir.iterdir()) == ["runtime_status.json"]


def test_runner_success_branch_reaches_seam(tmp_path: Path) -> None:
    sha256 = "1" * 64
    task = _task(tmp_path, sha256=sha256)
    out_root = tmp_path / "out"

    result = process_task(
        task=task,
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=SuccessProcessor(),
        destination=StaticDestination(ok=True),
    )

    assert result.outcome == RunOutcome.SUCCESS
    payload = _read_json(out_root / sha256 / "runtime_status.json")
    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "UNS_success_supported_source"
    )
    assert "status_artifact_persistence_not_claimed" not in _nonclaim_kinds(payload)


def test_process_task_explicit_flow_kind_used_in_status_facts(tmp_path: Path) -> None:
    sha256 = "5" * 64
    task = _task(tmp_path, sha256=sha256)
    out_root = tmp_path / "out"

    process_task(
        task=task,
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=SuccessProcessor(),
        destination=StaticDestination(ok=True),
        flow_kind="it",
    )

    payload = _read_json(out_root / sha256 / "runtime_status.json")
    runtime_identity = cast("Mapping[str, object]", payload["runtime_identity"])
    truth_states = cast("Mapping[str, object]", payload["truth_states"])
    assert runtime_identity["task_kind"] == "uns"
    assert runtime_identity["flow_kind"] == "it"
    assert truth_states["route_truth_mode"] == "observed_runtime_flow"
    assert truth_states["route_truth_mode"] != "route_engine_decision"


def test_direct_process_task_default_flow_kind_preserved(tmp_path: Path) -> None:
    sha256 = "6" * 64
    task = _task(tmp_path, sha256=sha256)
    out_root = tmp_path / "out"

    process_task(
        task=task,
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=SuccessProcessor(),
        destination=StaticDestination(ok=True),
    )

    payload = _read_json(out_root / sha256 / "runtime_status.json")
    runtime_identity = cast("Mapping[str, object]", payload["runtime_identity"])
    assert runtime_identity["task_kind"] == "uns"
    assert runtime_identity["flow_kind"] == "uns"
    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "UNS_success_supported_source"
    )


def test_task_execution_handler_selected_flow_kind_passed_to_process_task(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task = _task(tmp_path, sha256="7" * 64)
    captured: dict[str, object] = {}

    def capture_process_task(**kwargs: object) -> object:
        captured.update(kwargs)
        return object()

    monkeypatch.setattr(runner_module, "process_task", capture_process_task)
    handler = runner_module.TaskExecutionHandler(
        cfg=RunnerConfig(out_root=tmp_path / "out", retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        flow_kind="it",
        processor=SuccessProcessor(),
        destination=StaticDestination(ok=True),
    )

    handler(task)

    assert captured["task"] is task
    assert captured["flow_kind"] == "it"


def test_runner_ZephyrError_branch_reaches_seam(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sha256 = "2" * 64
    task = _task(tmp_path, sha256=sha256)
    captured: list[Mapping[str, object]] = []
    real_write = seam_module.write_runtime_status_artifact_v1

    def capture_write(
        *,
        out_dir: Path,
        supplied_facts: Mapping[str, object],
    ) -> object:
        captured.append(supplied_facts)
        return real_write(out_dir=out_dir, supplied_facts=supplied_facts)

    monkeypatch.setattr(runner_module, "write_runtime_status_artifact_v1", capture_write)

    result = process_task(
        task=task,
        cfg=RunnerConfig(out_root=tmp_path / "out", retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=FailingProcessor(),
        destination=StaticDestination(ok=True),
    )

    assert result.outcome == RunOutcome.FAILED
    runtime_facts = cast("Mapping[str, object]", captured[0]["runtime"])
    assert runtime_facts["runtime_branch"] == "ZephyrError"
    assert runtime_facts["runtime_outcome"] == "failed"
    payload = _read_json(tmp_path / "out" / sha256 / "runtime_status.json")
    assert cast("dict[str, object]", payload["lifecycle"])["scenario"] == (
        "flow_failure_ZephyrError"
    )
    assert "runtime_flow_failure" in _blocker_kinds(payload)


def test_runner_delivery_failure_keeps_planes_separate(tmp_path: Path) -> None:
    success_sha = "3" * 64
    failure_sha = "4" * 64

    process_task(
        task=_task(tmp_path, sha256=success_sha),
        cfg=RunnerConfig(out_root=tmp_path / "out", retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=SuccessProcessor(),
        destination=StaticDestination(ok=False),
    )
    success_payload = _read_json(tmp_path / "out" / success_sha / "runtime_status.json")
    assert "delivery_receipt_failure" in _blocker_kinds(success_payload)
    assert "runtime_flow_failure" not in _blocker_kinds(success_payload)

    process_task(
        task=_task(tmp_path, sha256=failure_sha),
        cfg=RunnerConfig(out_root=tmp_path / "out", retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=FailingProcessor(),
        destination=StaticDestination(ok=False),
    )
    failure_payload = _read_json(tmp_path / "out" / failure_sha / "runtime_status.json")
    assert "delivery_receipt_failure" in _blocker_kinds(failure_payload)
    assert "runtime_flow_failure" in _blocker_kinds(failure_payload)


def test_import_boundary() -> None:
    runtime_status_source = inspect.getsource(runtime_status_module)
    seam_source = inspect.getsource(seam_module)
    runner_source = inspect.getsource(runner_module)
    seam_tree = ast.parse(seam_source)

    assert "runtime_status_seam" not in runtime_status_source
    assert "zephyr_ingest.runner" not in runtime_status_source
    assert "zephyr_ingest._internal.runtime_status" in seam_source
    assert "zephyr_ingest.runner" not in seam_source
    assert any(
        isinstance(node, ast.ImportFrom) and node.module == "zephyr_ingest._internal.runtime_status"
        for node in ast.walk(seam_tree)
    )
    write_signature = inspect.signature(seam_module.write_runtime_status_artifact_v1)
    assert list(write_signature.parameters) == ["out_dir", "supplied_facts"]
    assert all(
        parameter.kind is inspect.Parameter.KEYWORD_ONLY
        for parameter in write_signature.parameters.values()
    )
    assert "zephyr_ingest._internal.runtime_status_seam" in runner_source
    assert "runtime_status_seam" not in Path(
        "packages/zephyr-ingest/src/zephyr_ingest/__init__.py"
    ).read_text(encoding="utf-8")
    assert "runtime_status_seam" not in Path(
        "packages/zephyr-ingest/src/zephyr_ingest/_internal/__init__.py"
    ).read_text(encoding="utf-8")
