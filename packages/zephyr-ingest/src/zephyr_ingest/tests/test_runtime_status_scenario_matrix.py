from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import pytest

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
from zephyr_ingest._internal.runtime_status import (
    derive_runtime_status_payload_from_supplied_facts_v1,
    validate_runtime_status_payload_v1,
)
from zephyr_ingest._internal.runtime_status_seam import (
    RUNTIME_STATUS_ARTIFACT_FILENAME,
    build_runtime_status_supplied_facts_v1,
    write_runtime_status_artifact_v1,
)
from zephyr_ingest.destinations.base import DeliveryReceipt
from zephyr_ingest.flow_processor import FlowKind, FlowProcessor
from zephyr_ingest.runner import RetryConfig, RunnerConfig, process_task
from zephyr_ingest.task_v1 import (
    TaskDocumentInputV1,
    TaskExecutionV1,
    TaskIdentityV1,
    TaskInputsV1,
    TaskV1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


@dataclass(frozen=True, slots=True)
class ScenarioCase:
    case_id: str
    facts: Mapping[str, object]
    scenario: str
    blockers_include: tuple[str, ...] = ()
    blockers_exclude: tuple[str, ...] = ()
    nonclaims_include: tuple[str, ...] = ()
    nonclaims_exclude: tuple[str, ...] = ()
    lifecycle_outcome: str | None = None
    task_kind: str | None = None
    flow_kind: str | None = None
    route_truth_mode: str | None = None
    source_identity_state: str | None = None
    must_not_lifecycle_outcome: str | None = None
    must_not_maturity_state: str | None = None


def _sha(seed: int) -> str:
    return f"{seed:064x}"


def _facts(
    *,
    seed: int,
    task_kind: str = "uns",
    flow_kind: str = "uns",
    source_contract_id: str | None = "local_file:v1",
    source_identity_supported: bool | None = True,
    source_contract_present: bool | None = None,
    runtime_branch: str = "success",
    runtime_outcome: str = "success",
    error_kind: str | None = None,
    error_code: str | None = None,
    delivery_receipt_ok: bool = True,
    artifact_manifest_emitted: bool = True,
    artifact_manifest_validated: bool = False,
    workflow_emitted: bool = False,
    workflow_validated: bool = False,
    dlq_written: bool = False,
    batch_usage_present: bool = False,
    run_index_refreshed: bool = True,
) -> dict[str, object]:
    return build_runtime_status_supplied_facts_v1(
        run_id=f"run-d35-{seed}",
        task_id=f"task-d35-{seed}",
        task_kind=task_kind,
        flow_kind=flow_kind,
        sha256=_sha(seed),
        pipeline_version="test",
        created_at_utc="2026-06-30T00:00:00Z",
        source_contract_id=source_contract_id,
        execution_mode="batch",
        runtime_branch=runtime_branch,
        runtime_outcome=runtime_outcome,
        error_kind=error_kind,
        error_code=error_code,
        source_identity_supported=source_identity_supported,
        source_contract_present=source_contract_present,
        delivery_receipt_ok=delivery_receipt_ok,
        usage_record_emitted=True,
        artifact_manifest_emitted=artifact_manifest_emitted,
        artifact_manifest_validated=artifact_manifest_validated,
        workflow_emitted=workflow_emitted,
        workflow_validated=workflow_validated,
        dlq_written=dlq_written,
        batch_usage_present=batch_usage_present,
        run_index_refreshed=run_index_refreshed,
    )


SCENARIO_CASES = (
    ScenarioCase(
        case_id="S01_UNS_success_delivery_ok",
        facts=_facts(seed=1),
        scenario="UNS_success_supported_source",
        blockers_exclude=("runtime_flow_failure", "delivery_receipt_failure"),
        nonclaims_include=("runtime_integrated_lifecycle_not_claimed",),
    ),
    ScenarioCase(
        case_id="S02_IT_success_selected_flow_delivery_ok",
        facts=_facts(
            seed=2,
            task_kind="uns",
            flow_kind="it",
            artifact_manifest_emitted=False,
        ),
        scenario="IT_success_supported_source",
        task_kind="uns",
        flow_kind="it",
        route_truth_mode="observed_runtime_flow",
    ),
    ScenarioCase(
        case_id="S03_success_delivery_failure",
        facts=_facts(seed=3, delivery_receipt_ok=False),
        scenario="delivery_failure_receipt_false",
        blockers_include=("delivery_receipt_failure",),
        blockers_exclude=("runtime_flow_failure",),
    ),
    ScenarioCase(
        case_id="S04_ZephyrError_failed_delivery_ok",
        facts=_facts(
            seed=4,
            runtime_branch="ZephyrError",
            runtime_outcome="failed",
            error_kind="ZephyrError",
            error_code="ZE-UNS-PARTITION-FAILED",
            delivery_receipt_ok=True,
            artifact_manifest_emitted=False,
            run_index_refreshed=False,
        ),
        scenario="flow_failure_ZephyrError",
        blockers_include=("runtime_flow_failure",),
        blockers_exclude=("delivery_receipt_failure",),
        lifecycle_outcome="emitted_partial",
    ),
    ScenarioCase(
        case_id="S05_ZephyrError_failed_delivery_failure",
        facts=_facts(
            seed=5,
            runtime_branch="ZephyrError",
            runtime_outcome="failed",
            error_kind="ZephyrError",
            error_code="ZE-UNS-PARTITION-FAILED",
            delivery_receipt_ok=False,
            artifact_manifest_emitted=False,
            dlq_written=True,
            run_index_refreshed=False,
        ),
        scenario="flow_failure_ZephyrError",
        blockers_include=("runtime_flow_failure", "delivery_receipt_failure"),
        lifecycle_outcome="emitted_partial",
    ),
    ScenarioCase(
        case_id="S06_skipped_unsupported_without_source_identity",
        facts=_facts(
            seed=6,
            runtime_branch="ZephyrError",
            runtime_outcome="skipped_unsupported",
            error_kind="ZephyrError",
            error_code="ZE-UNS-UNSUPPORTED-TYPE",
            delivery_receipt_ok=True,
            artifact_manifest_emitted=False,
            run_index_refreshed=False,
        ),
        scenario="flow_failure_ZephyrError",
        blockers_include=("runtime_flow_failure",),
        blockers_exclude=("unsupported_source_identity",),
    ),
    ScenarioCase(
        case_id="S07_skipped_unsupported_with_unsupported_source_identity",
        facts=_facts(
            seed=7,
            source_identity_supported=False,
            runtime_branch="ZephyrError",
            runtime_outcome="skipped_unsupported",
            error_kind="ZephyrError",
            error_code="ZE-UNS-UNSUPPORTED-TYPE",
            delivery_receipt_ok=True,
            artifact_manifest_emitted=False,
            run_index_refreshed=False,
        ),
        scenario="success_unsupported_source_identity",
        lifecycle_outcome="blocked_before_emission",
        blockers_include=("unsupported_source_identity",),
        blockers_exclude=("runtime_flow_failure",),
    ),
    ScenarioCase(
        case_id="S08_missing_source_contract",
        facts=_facts(
            seed=8,
            source_contract_id=None,
            source_contract_present=False,
            artifact_manifest_emitted=False,
        ),
        scenario="UNS_success_supported_source",
        blockers_include=("missing_source_contract",),
        source_identity_state="missing_source_contract",
        must_not_lifecycle_outcome="emitted_full",
        must_not_maturity_state="runtime_integrated_lifecycle",
    ),
    ScenarioCase(
        case_id="S09_DLQ_written_topology",
        facts=_facts(seed=9, dlq_written=True),
        scenario="DLQ_written",
        blockers_include=("dlq_topology_not_integrated",),
        nonclaims_include=("DLQ_integration_not_claimed",),
    ),
    ScenarioCase(
        case_id="S10_batch_usage_present",
        facts=_facts(seed=10, batch_usage_present=True),
        scenario="batch_usage_present",
        nonclaims_include=("batch_usage_integration_not_claimed",),
        must_not_maturity_state="runtime_integrated_lifecycle",
    ),
    ScenarioCase(
        case_id="S11_route_observed_flow_no_route_engine",
        facts=_facts(seed=11),
        scenario="UNS_success_supported_source",
        route_truth_mode="observed_runtime_flow",
        nonclaims_include=("route_engine_not_claimed",),
    ),
)


def _read_json(path: Path) -> dict[str, object]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    return cast("dict[str, object]", raw)


def _blocker_kinds(payload: Mapping[str, object]) -> set[object]:
    return {item["blocker_kind"] for item in cast("list[dict[str, object]]", payload["blockers"])}


def _nonclaim_kinds(payload: Mapping[str, object]) -> set[object]:
    return {item["nonclaim_kind"] for item in cast("list[dict[str, object]]", payload["nonclaims"])}


def _lifecycle(payload: Mapping[str, object]) -> Mapping[str, object]:
    return cast("Mapping[str, object]", payload["lifecycle"])


def _runtime_identity(payload: Mapping[str, object]) -> Mapping[str, object]:
    return cast("Mapping[str, object]", payload["runtime_identity"])


def _truth_states(payload: Mapping[str, object]) -> Mapping[str, object]:
    return cast("Mapping[str, object]", payload["truth_states"])


def _assert_expected(
    case: ScenarioCase,
    payload: Mapping[str, object],
    *,
    persisted_runtime_integrated_candidate: bool = False,
) -> None:
    lifecycle = _lifecycle(payload)
    truth_states = _truth_states(payload)
    blocker_kinds = _blocker_kinds(payload)
    nonclaim_kinds = _nonclaim_kinds(payload)

    assert lifecycle["scenario"] == case.scenario
    if case.lifecycle_outcome is not None:
        assert lifecycle["lifecycle_outcome"] == case.lifecycle_outcome
    if case.must_not_lifecycle_outcome is not None:
        assert lifecycle["lifecycle_outcome"] != case.must_not_lifecycle_outcome
    if case.must_not_maturity_state is not None:
        assert lifecycle["maturity_state"] != case.must_not_maturity_state
    if case.task_kind is not None:
        assert _runtime_identity(payload)["task_kind"] == case.task_kind
    if case.flow_kind is not None:
        assert _runtime_identity(payload)["flow_kind"] == case.flow_kind
    if case.route_truth_mode is not None:
        assert truth_states["route_truth_mode"] == case.route_truth_mode
    if case.source_identity_state is not None:
        assert truth_states["source_identity_state"] == case.source_identity_state
    for blocker_kind in case.blockers_include:
        assert blocker_kind in blocker_kinds
    for blocker_kind in case.blockers_exclude:
        assert blocker_kind not in blocker_kinds
    omitted_by_integrated_context = {
        "status_artifact_persistence_not_claimed",
        "runtime_reachable_not_claimed",
        "runtime_integrated_lifecycle_not_claimed",
    }
    for nonclaim_kind in case.nonclaims_include:
        if (
            persisted_runtime_integrated_candidate
            and nonclaim_kind in omitted_by_integrated_context
        ):
            continue
        assert nonclaim_kind in nonclaim_kinds
    for nonclaim_kind in case.nonclaims_exclude:
        assert nonclaim_kind not in nonclaim_kinds


def _assert_persisted_global_invariants(
    *,
    payload: Mapping[str, object],
    supplied_facts: Mapping[str, object],
    out_root: Path,
    out_dir: Path,
) -> None:
    assert validate_runtime_status_payload_v1(payload, supplied_facts=supplied_facts)
    assert (out_dir / RUNTIME_STATUS_ARTIFACT_FILENAME).exists()
    assert not (out_root / RUNTIME_STATUS_ARTIFACT_FILENAME).exists()
    assert not (out_root / "_dlq" / RUNTIME_STATUS_ARTIFACT_FILENAME).exists()

    lifecycle = _lifecycle(payload)
    truth_states = _truth_states(payload)
    nonclaim_kinds = _nonclaim_kinds(payload)
    serialized = json.dumps(payload, sort_keys=True)

    assert "status_artifact_persistence_not_claimed" not in nonclaim_kinds
    assert "runtime_reachable_not_claimed" not in nonclaim_kinds
    assert "runtime_integrated_lifecycle_not_claimed" not in nonclaim_kinds
    assert "status_artifact_persisted" not in serialized
    assert "Phase2_unblocked_not_claimed" in nonclaim_kinds
    assert "production_readiness_not_claimed" in nonclaim_kinds
    assert lifecycle["maturity_state"] != "runtime_integrated_lifecycle"
    assert truth_states["route_truth_mode"] != "route_engine_decision"


@pytest.mark.parametrize("case", SCENARIO_CASES, ids=[case.case_id for case in SCENARIO_CASES])
def test_direct_derivation_scenario_matrix(case: ScenarioCase) -> None:
    payload = derive_runtime_status_payload_from_supplied_facts_v1(case.facts)

    assert validate_runtime_status_payload_v1(payload, supplied_facts=case.facts)
    _assert_expected(case, payload)


@pytest.mark.parametrize("case", SCENARIO_CASES, ids=[case.case_id for case in SCENARIO_CASES])
def test_seam_persisted_scenario_matrix(case: ScenarioCase, tmp_path: Path) -> None:
    out_root = tmp_path / case.case_id
    out_dir = out_root / "run"

    result = write_runtime_status_artifact_v1(out_dir=out_dir, supplied_facts=case.facts)
    payload = _read_json(result.path)

    assert result.path == out_dir / RUNTIME_STATUS_ARTIFACT_FILENAME
    _assert_expected(case, payload, persisted_runtime_integrated_candidate=True)
    _assert_persisted_global_invariants(
        payload=payload,
        supplied_facts=case.facts,
        out_root=out_root,
        out_dir=out_dir,
    )


def test_all_persisted_rows_preserve_nonclaim_policy(tmp_path: Path) -> None:
    for case in SCENARIO_CASES:
        out_root = tmp_path / case.case_id
        out_dir = out_root / "run"
        result = write_runtime_status_artifact_v1(out_dir=out_dir, supplied_facts=case.facts)
        payload = _read_json(result.path)

        nonclaim_kinds = _nonclaim_kinds(payload)
        assert "status_artifact_persistence_not_claimed" not in nonclaim_kinds
        assert "runtime_reachable_not_claimed" not in nonclaim_kinds
        assert "runtime_integrated_lifecycle_not_claimed" not in nonclaim_kinds
        assert "Phase2_unblocked_not_claimed" in nonclaim_kinds
        assert "production_readiness_not_claimed" in nonclaim_kinds
        assert "status_artifact_persisted" not in json.dumps(payload, sort_keys=True)


def _task(tmp_path: Path, *, sha256: str) -> TaskV1:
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
                discovered_at_utc="2026-06-30T00:00:00Z",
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
        doc: DocumentRef,
        strategy: PartitionStrategy,
        unique_element_ids: bool,
        run_id: str | None,
        pipeline_version: str | None,
        sha256: str,
    ) -> PartitionResult:
        del strategy, unique_element_ids, run_id, pipeline_version
        return _partition_result(doc, sha256=sha256)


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
        run_id="run-d35",
        timestamp_utc="2026-06-30T00:00:00Z",
    )


@dataclass(frozen=True, slots=True)
class ProcessTaskCase:
    case_id: str
    sha_seed: int
    processor: FlowProcessor
    delivery_ok: bool
    scenario: str
    blockers_include: tuple[str, ...] = ()
    blockers_exclude: tuple[str, ...] = ()
    flow_kind: FlowKind | None = None
    expected_flow_kind: FlowKind = "uns"


PROCESS_TASK_CASES = (
    ProcessTaskCase(
        case_id="P01_process_task_success_delivery_ok",
        sha_seed=101,
        processor=SuccessProcessor(),
        delivery_ok=True,
        scenario="UNS_success_supported_source",
        blockers_exclude=("runtime_flow_failure", "delivery_receipt_failure"),
    ),
    ProcessTaskCase(
        case_id="P02_process_task_success_delivery_failure",
        sha_seed=102,
        processor=SuccessProcessor(),
        delivery_ok=False,
        scenario="delivery_failure_receipt_false",
        blockers_include=("delivery_receipt_failure",),
        blockers_exclude=("runtime_flow_failure",),
    ),
    ProcessTaskCase(
        case_id="P03_process_task_ZephyrError_delivery_ok",
        sha_seed=103,
        processor=FailingProcessor(),
        delivery_ok=True,
        scenario="flow_failure_ZephyrError",
        blockers_include=("runtime_flow_failure",),
        blockers_exclude=("delivery_receipt_failure",),
    ),
    ProcessTaskCase(
        case_id="P04_process_task_ZephyrError_delivery_failure",
        sha_seed=104,
        processor=FailingProcessor(),
        delivery_ok=False,
        scenario="flow_failure_ZephyrError",
        blockers_include=("runtime_flow_failure", "delivery_receipt_failure"),
    ),
    ProcessTaskCase(
        case_id="P05_process_task_explicit_selected_flow",
        sha_seed=105,
        processor=SuccessProcessor(),
        delivery_ok=True,
        scenario="IT_success_supported_source",
        flow_kind="it",
        expected_flow_kind="it",
    ),
)


@pytest.mark.parametrize(
    "case",
    PROCESS_TASK_CASES,
    ids=[case.case_id for case in PROCESS_TASK_CASES],
)
def test_process_task_reachable_scenario_rows(case: ProcessTaskCase, tmp_path: Path) -> None:
    sha256 = _sha(case.sha_seed)
    out_root = tmp_path / case.case_id / "out"

    result = process_task(
        task=_task(tmp_path, sha256=sha256),
        cfg=RunnerConfig(out_root=out_root, retry=RetryConfig(enabled=False)),
        ctx=_run_context(),
        processor=case.processor,
        destination=StaticDestination(ok=case.delivery_ok),
        flow_kind=case.flow_kind,
    )

    payload_path = out_root / sha256 / RUNTIME_STATUS_ARTIFACT_FILENAME
    assert payload_path.exists()
    payload = _read_json(payload_path)
    lifecycle = _lifecycle(payload)
    runtime_identity = _runtime_identity(payload)
    truth_states = _truth_states(payload)

    if isinstance(case.processor, FailingProcessor):
        assert result.outcome == RunOutcome.FAILED
    else:
        assert result.outcome == RunOutcome.SUCCESS
    assert lifecycle["scenario"] == case.scenario
    assert runtime_identity["task_kind"] == "uns"
    assert runtime_identity["flow_kind"] == case.expected_flow_kind
    assert truth_states["route_truth_mode"] == "observed_runtime_flow"
    for blocker_kind in case.blockers_include:
        assert blocker_kind in _blocker_kinds(payload)
    for blocker_kind in case.blockers_exclude:
        assert blocker_kind not in _blocker_kinds(payload)
    nonclaim_kinds = _nonclaim_kinds(payload)
    assert "runtime_reachable_not_claimed" not in nonclaim_kinds
    assert "runtime_integrated_lifecycle_not_claimed" not in nonclaim_kinds
    assert "Phase2_unblocked_not_claimed" in nonclaim_kinds
    assert "production_readiness_not_claimed" in nonclaim_kinds
    assert lifecycle["maturity_state"] != "runtime_integrated_lifecycle"
    assert not (out_root / RUNTIME_STATUS_ARTIFACT_FILENAME).exists()
    assert not (out_root / "_dlq" / RUNTIME_STATUS_ARTIFACT_FILENAME).exists()
