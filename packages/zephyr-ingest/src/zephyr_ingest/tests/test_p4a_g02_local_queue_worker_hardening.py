from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Literal

import pytest

from zephyr_core import PartitionStrategy, RunContext
from zephyr_core.contracts.v2.lifecycle import WorkerPhase
from zephyr_ingest.queue_backend import QueueBackendWorkSource
from zephyr_ingest.queue_inspect import inspect_local_queue
from zephyr_ingest.queue_recover import QueueRecoveryError, requeue_local_task
from zephyr_ingest.spool_queue import LocalSpoolQueue
from zephyr_ingest.sqlite_queue import SqliteQueueBackend
from zephyr_ingest.task_v1 import (
    TaskDocumentInputV1,
    TaskExecutionV1,
    TaskInputsV1,
    TaskV1,
)
from zephyr_ingest.worker_runtime import WorkerRuntime

BackendKind = Literal["spool", "sqlite"]


def _make_task(task_id: str, *, kind: Literal["uns", "it"] = "it") -> TaskV1:
    extension = ".json" if kind == "it" else ".txt"
    return TaskV1(
        task_id=task_id,
        kind=kind,
        inputs=TaskInputsV1(
            document=TaskDocumentInputV1(
                uri=f"/tmp/{task_id}{extension}",
                source="airbyte" if kind == "it" else "local_file",
                discovered_at_utc="2026-04-05T00:00:00Z",
                filename=f"{task_id}{extension}",
                extension=extension,
                size_bytes=64,
            )
        ),
        execution=TaskExecutionV1(
            strategy=PartitionStrategy.AUTO,
            unique_element_ids=True,
        ),
    )


def _build_backend(
    *,
    root: Path,
    kind: BackendKind,
    max_task_attempts: int = 3,
    max_orphan_requeues: int = 2,
) -> LocalSpoolQueue | SqliteQueueBackend:
    if kind == "spool":
        return LocalSpoolQueue(
            root=root,
            max_task_attempts=max_task_attempts,
            max_orphan_requeues=max_orphan_requeues,
        )
    return SqliteQueueBackend(
        root=root,
        max_task_attempts=max_task_attempts,
        max_orphan_requeues=max_orphan_requeues,
    )


def _write_corrupt_pending(*, root: Path, kind: BackendKind, task_id: str) -> None:
    if kind == "spool":
        pending_dir = root / "pending"
        pending_dir.mkdir(parents=True, exist_ok=True)
        corrupt_path = pending_dir / f"{task_id}.json"
        corrupt_path.write_text("{not-json", encoding="utf-8")
        os.utime(corrupt_path, (1, 1))
        return

    backend = SqliteQueueBackend(root=root)
    with sqlite3.connect(backend.db_path) as conn:
        conn.execute(
            """
            INSERT INTO queue_tasks (
                task_id,
                bucket,
                task_json,
                failure_count,
                orphan_count,
                claimed_at,
                created_at,
                updated_at
            ) VALUES (?, 'pending', ?, 0, 0, NULL, ?, ?)
            """,
            (task_id, "{not-json", 1.0, 1.0),
        )


@pytest.mark.parametrize("backend_kind", ["spool", "sqlite"])
def test_corrupt_pending_entry_moves_to_poison_and_does_not_block_next_claim(
    tmp_path: Path,
    backend_kind: BackendKind,
) -> None:
    root = tmp_path / f"{backend_kind}-queue"
    backend = _build_backend(root=root, kind=backend_kind)
    _write_corrupt_pending(root=root, kind=backend_kind, task_id=f"corrupt-{backend_kind}")
    backend.enqueue(_make_task(f"valid-{backend_kind}"))

    claimed = backend.claim_next()

    assert claimed is not None
    assert claimed.task_id == f"valid-{backend_kind}"
    assert backend.queue_metrics_snapshot().poison == 1
    assert backend.queue_metrics_snapshot().pending == 0
    assert backend.queue_metrics_snapshot().inflight == 1
    poison_view = inspect_local_queue(root=root, backend_kind=backend_kind, bucket="poison")
    assert poison_view.summary.poison == 1
    assert poison_view.summary.governance_problem_tasks == 1
    corrupt_task = poison_view.tasks[0]
    assert corrupt_task.task_id == f"corrupt-{backend_kind}"
    assert corrupt_task.kind == "unknown"
    assert corrupt_task.governance_labels == ("corrupt_entry",)
    assert corrupt_task.governance_problem == "poison_corrupt_entry"
    assert corrupt_task.poison_kind == "corrupt_entry"
    assert corrupt_task.handling_expectation == "none"
    assert corrupt_task.state_explanation == "operator_requeue_not_supported_for_corrupt_entry"


@pytest.mark.parametrize("backend_kind", ["spool", "sqlite"])
def test_corrupt_poison_entry_cannot_be_requeued_to_pending(
    tmp_path: Path,
    backend_kind: BackendKind,
) -> None:
    root = tmp_path / f"{backend_kind}-queue"
    backend = _build_backend(root=root, kind=backend_kind)
    _write_corrupt_pending(root=root, kind=backend_kind, task_id=f"corrupt-{backend_kind}")

    assert backend.claim_next() is None

    with pytest.raises(QueueRecoveryError, match="corrupt and cannot be requeued"):
        requeue_local_task(
            root=root,
            backend_kind=backend_kind,
            source_bucket="poison",
            task_id=f"corrupt-{backend_kind}",
        )

    summary = inspect_local_queue(root=root, backend_kind=backend_kind).summary
    assert summary.pending == 0
    assert summary.poison == 1


@pytest.mark.parametrize("backend_kind", ["spool", "sqlite"])
def test_duplicate_claim_is_prevented_across_local_backend_instances(
    tmp_path: Path,
    backend_kind: BackendKind,
) -> None:
    root = tmp_path / f"{backend_kind}-queue"
    first = _build_backend(root=root, kind=backend_kind)
    second = _build_backend(root=root, kind=backend_kind)
    first.enqueue(_make_task(f"task-duplicate-{backend_kind}"))

    first_claim = first.claim_next()
    second_claim = second.claim_next()

    assert first_claim is not None
    assert first_claim.task_id == f"task-duplicate-{backend_kind}"
    assert second_claim is None


@pytest.mark.parametrize("backend_kind", ["spool", "sqlite"])
def test_restart_recovery_reclaims_stale_inflight_task(
    tmp_path: Path,
    backend_kind: BackendKind,
) -> None:
    root = tmp_path / f"{backend_kind}-queue"
    first = _build_backend(root=root, kind=backend_kind, max_orphan_requeues=2)
    first.enqueue(_make_task(f"task-restart-{backend_kind}"))
    claimed = first.claim_next()
    assert claimed is not None

    if backend_kind == "spool":
        os.utime(Path(claimed.claim_ref), (25, 25))
    else:
        assert isinstance(first, SqliteQueueBackend)
        with sqlite3.connect(first.db_path) as conn:
            conn.execute(
                "UPDATE queue_tasks SET claimed_at = ?, updated_at = ? WHERE task_id = ?",
                (25.0, 25.0, claimed.task_id),
            )

    restarted = _build_backend(root=root, kind=backend_kind, max_orphan_requeues=2)
    recovered = restarted.recover_stale_inflight(max_age_s=10, now_epoch_s=50)
    reclaimed = restarted.claim_next()

    assert recovered == 1
    assert reclaimed is not None
    assert reclaimed.task_id == f"task-restart-{backend_kind}"


@pytest.mark.parametrize("backend_kind", ["spool", "sqlite"])
def test_poison_requeue_loop_returns_to_poison_with_incremented_failure_count(
    tmp_path: Path,
    backend_kind: BackendKind,
) -> None:
    root = tmp_path / f"{backend_kind}-queue"
    backend = _build_backend(root=root, kind=backend_kind, max_task_attempts=1)
    task_id = f"task-poison-loop-{backend_kind}"
    backend.enqueue(_make_task(task_id))
    first_claim = backend.claim_next()
    assert first_claim is not None
    backend.ack_failure(first_claim)

    requeue_local_task(
        root=root, backend_kind=backend_kind, source_bucket="poison", task_id=task_id
    )
    second_claim = backend.claim_next()
    assert second_claim is not None
    backend.ack_failure(second_claim)

    poison_view = inspect_local_queue(root=root, backend_kind=backend_kind, bucket="poison")
    assert poison_view.summary.poison == 1
    assert poison_view.tasks[0].task_id == task_id
    assert poison_view.tasks[0].failure_count == 2
    assert poison_view.tasks[0].governance_problem == "poison_attempts_exhausted"


def test_worker_drain_leaves_unclaimed_pending_work_for_later_local_restart(
    tmp_path: Path,
) -> None:
    backend = LocalSpoolQueue(root=tmp_path / "spool")
    backend.enqueue(_make_task("task-drain-first"))
    backend.enqueue(_make_task("task-drain-second"))
    handled: list[str] = []
    runtime = WorkerRuntime(
        ctx=RunContext.new(
            pipeline_version="p4a-g02",
            run_id="r-p4a-g02-drain",
            timestamp_utc="2026-04-05T00:00:00Z",
        ),
        poll_interval_ms=1,
    )

    def handle_task(task: TaskV1) -> None:
        handled.append(task.task_id)
        runtime.request_draining()

    rc = runtime.run(
        work_source=QueueBackendWorkSource(backend=backend, handler=handle_task),
        sleep_fn=lambda _: None,
    )

    assert rc == 0
    assert runtime.phase == WorkerPhase.STOPPED
    assert handled == ["task-drain-first"]
    assert (backend.done_dir / "task-drain-first.json").exists()
    assert (backend.pending_dir / "task-drain-second.json").exists()
