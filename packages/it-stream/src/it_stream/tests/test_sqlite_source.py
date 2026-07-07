from __future__ import annotations

import json
import sqlite3
from dataclasses import fields
from pathlib import Path
from typing import cast

import pytest

from it_stream import (
    ItCheckpointProvenanceV1,
    ItCheckpointResumeCursorContinuationV1,
    ItCheckpointResumeProvenanceV1,
    dump_it_artifacts,
    load_it_resume_selection,
    normalize_it_input_identity_sha,
    process_file,
    resume_file,
)
from it_stream.artifacts import load_it_checkpoint
from it_stream.sources.sqlite_source import (
    SQLITE_LOCAL_SOURCE_KIND,
    SQLiteLocalSourceConfigV1,
    load_sqlite_local_source_config,
)
from zephyr_core import ErrorCode, PartitionStrategy, ZephyrError


def _create_sqlite_fixture(
    database_path: Path,
    *,
    rows: list[tuple[str, str, str]] | None = None,
) -> None:
    selected_rows = rows or [
        ("cust-3", "2026-01-04T00:00:00Z", "Cy"),
        ("cust-1", "2026-01-02T00:00:00Z", "Ada"),
        ("cust-2", "2026-01-03T00:00:00Z", "Bob"),
    ]
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            "CREATE TABLE customers ("
            "id TEXT PRIMARY KEY, "
            "updated_at TEXT NOT NULL, "
            "name TEXT NOT NULL)"
        )
        connection.executemany(
            "INSERT INTO customers (id, updated_at, name) VALUES (?, ?, ?)",
            selected_rows,
        )


def _sqlite_source_payload(
    database_path: Path,
    *,
    cursor_start: str | None = None,
    batch_size: int = 2,
    table: str = "customers",
    columns: list[str] | None = None,
    cursor_column: str = "updated_at",
) -> dict[str, object]:
    return {
        "source": {
            "kind": SQLITE_LOCAL_SOURCE_KIND,
            "stream": "customers",
            "database_path": str(database_path),
            "table": table,
            "columns": columns or ["id", "updated_at", "name"],
            "cursor_column": cursor_column,
            "cursor_start": cursor_start,
            "batch_size": batch_size,
        }
    }


def _write_sqlite_source_spec(
    path: Path,
    *,
    database_path: Path,
    cursor_start: str | None = None,
    batch_size: int = 2,
    reverse_order: bool = False,
) -> None:
    payload = _sqlite_source_payload(
        database_path,
        cursor_start=cursor_start,
        batch_size=batch_size,
    )
    if reverse_order:
        payload = {
            "source": {
                "batch_size": batch_size,
                "cursor_start": cursor_start,
                "cursor_column": "updated_at",
                "columns": ["id", "updated_at", "name"],
                "table": "customers",
                "database_path": str(database_path),
                "stream": "customers",
                "kind": SQLITE_LOCAL_SOURCE_KIND,
            }
        }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _source_from(payload: dict[str, object]) -> dict[str, object]:
    return cast("dict[str, object]", payload["source"])


def test_sqlite_source_config_rejects_invalid_shapes(tmp_path: Path) -> None:
    database_path = tmp_path / "customers.sqlite"
    _create_sqlite_fixture(database_path)
    missing_database_path = tmp_path / "missing.sqlite"

    invalid_payloads: list[tuple[dict[str, object], str]] = []

    payload = _sqlite_source_payload(database_path)
    payload["source"] = "not-an-object"
    invalid_payloads.append((payload, "source"))

    payload = _sqlite_source_payload(database_path)
    _source_from(payload)["stream"] = ""
    invalid_payloads.append((payload, "stream"))

    payload = _sqlite_source_payload(database_path)
    _source_from(payload)["database_path"] = "file:///tmp/customers.sqlite"
    invalid_payloads.append((payload, "local path"))

    payload = _sqlite_source_payload(database_path)
    _source_from(payload)["database_path"] = f"{tmp_path.name}/../customers.sqlite"
    invalid_payloads.append((payload, "path traversal"))

    payload = _sqlite_source_payload(missing_database_path)
    invalid_payloads.append((payload, "existing file"))

    payload = _sqlite_source_payload(database_path, table="customers;drop")
    invalid_payloads.append((payload, "simple SQL identifier"))

    payload = _sqlite_source_payload(database_path, columns=["id", "id", "updated_at"])
    invalid_payloads.append((payload, "repeat"))

    payload = _sqlite_source_payload(
        database_path,
        columns=["id", "name"],
        cursor_column="updated_at",
    )
    invalid_payloads.append((payload, "must be listed"))

    payload = _sqlite_source_payload(database_path, batch_size=0)
    invalid_payloads.append((payload, "positive integer"))

    for invalid_payload, expected_message in invalid_payloads:
        with pytest.raises(ValueError, match=expected_message):
            load_sqlite_local_source_config(invalid_payload)


def test_sqlite_source_identity_sha_is_stable_and_path_safe(tmp_path: Path) -> None:
    database_path = tmp_path / "customers.sqlite"
    _create_sqlite_fixture(database_path)
    left = tmp_path / "left.json"
    right = tmp_path / "right.json"
    third = tmp_path / "third.json"

    _write_sqlite_source_spec(left, database_path=database_path)
    _write_sqlite_source_spec(right, database_path=database_path, reverse_order=True)
    _write_sqlite_source_spec(
        third,
        database_path=database_path,
        cursor_start="2026-01-05T00:00:00Z",
    )

    first = normalize_it_input_identity_sha(filename=str(left), default_sha="fallback-left")
    second = normalize_it_input_identity_sha(filename=str(right), default_sha="fallback-right")
    different = normalize_it_input_identity_sha(filename=str(third), default_sha="fallback-third")
    config = load_sqlite_local_source_config(_sqlite_source_payload(database_path))
    config_field_names = {field.name for field in fields(SQLiteLocalSourceConfigV1)}

    assert first == second
    assert first != different
    assert len(first) == 64
    assert str(database_path) not in first
    assert config.database_path_identity_sha256 != str(database_path)
    assert {"credential", "credentials", "auth", "session"}.isdisjoint(config_field_names)


def test_sqlite_full_refresh_returns_ordered_records_and_cursor_checkpoints(
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "customers.sqlite"
    _create_sqlite_fixture(database_path)
    path = tmp_path / "source.json"
    _write_sqlite_source_spec(path, database_path=database_path)

    identity_sha = normalize_it_input_identity_sha(filename=str(path), default_sha="fallback")
    result = process_file(
        filename=str(path),
        strategy=PartitionStrategy.AUTO,
        sha256=identity_sha,
        size_bytes=path.stat().st_size,
    )

    assert result.backend == "sqlite-local"
    assert [record.data["id"] for record in result.records] == ["cust-1", "cust-2", "cust-3"]
    assert [record.emitted_at for record in result.records] == [
        "2026-01-02T00:00:00Z",
        "2026-01-03T00:00:00Z",
        "2026-01-04T00:00:00Z",
    ]
    assert len(result.states) == 2
    assert result.states[0].data == {
        "cursor": "2026-01-03T00:00:00Z",
        "database_path_identity_sha256": load_sqlite_local_source_config(
            _sqlite_source_payload(database_path)
        ).database_path_identity_sha256,
        "table": "customers",
        "cursor_column": "updated_at",
        "columns": ["id", "updated_at", "name"],
        "read_direction": "asc",
        "row_count": 2,
    }

    artifacts = dump_it_artifacts(
        out_dir=tmp_path / "artifacts",
        result=result,
        pipeline_version="p3",
    )
    first_checkpoint, second_checkpoint = artifacts.checkpoint.checkpoints

    assert first_checkpoint.progress_kind == "cursor_v1"
    assert second_checkpoint.progress_kind == "cursor_v1"
    assert second_checkpoint.parent_checkpoint_identity_key == (
        first_checkpoint.checkpoint_identity_key
    )


def test_sqlite_incremental_uses_strict_greater_than_and_is_deterministic(
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "customers.sqlite"
    _create_sqlite_fixture(database_path)
    path = tmp_path / "source.json"
    _write_sqlite_source_spec(
        path,
        database_path=database_path,
        cursor_start="2026-01-03T00:00:00Z",
    )

    identity_sha = normalize_it_input_identity_sha(filename=str(path), default_sha="fallback")
    first = process_file(
        filename=str(path),
        strategy=PartitionStrategy.AUTO,
        sha256=identity_sha,
        size_bytes=path.stat().st_size,
    )
    second = process_file(
        filename=str(path),
        strategy=PartitionStrategy.AUTO,
        sha256=identity_sha,
        size_bytes=path.stat().st_size,
    )

    assert [record.data["id"] for record in first.records] == ["cust-3"]
    assert first.records == second.records
    assert first.states == second.states
    assert first.states[0].data["cursor"] == "2026-01-04T00:00:00Z"


def test_sqlite_checkpoint_resume_and_no_new_records_checkpoint_only(tmp_path: Path) -> None:
    database_path = tmp_path / "customers.sqlite"
    _create_sqlite_fixture(database_path)
    path = tmp_path / "source.json"
    _write_sqlite_source_spec(path, database_path=database_path)

    identity_sha = normalize_it_input_identity_sha(filename=str(path), default_sha="fallback")
    initial = process_file(
        filename=str(path),
        strategy=PartitionStrategy.AUTO,
        sha256=identity_sha,
        size_bytes=path.stat().st_size,
    )
    artifacts = dump_it_artifacts(
        out_dir=tmp_path / "artifacts",
        result=initial,
        pipeline_version="p3",
    )
    first_checkpoint = artifacts.checkpoint.checkpoints[0]
    selection = load_it_resume_selection(
        checkpoint_path=tmp_path / "artifacts" / "checkpoint.json",
        pipeline_version="p3",
        sha256=identity_sha,
        checkpoint_identity_key=first_checkpoint.checkpoint_identity_key,
    )

    resumed = resume_file(
        filename=str(path),
        checkpoint_path=tmp_path / "artifacts" / "checkpoint.json",
        checkpoint_identity_key=first_checkpoint.checkpoint_identity_key,
        pipeline_version="p3",
        strategy=PartitionStrategy.AUTO,
        sha256=identity_sha,
        size_bytes=path.stat().st_size,
    )
    resumed_artifacts = dump_it_artifacts(
        out_dir=tmp_path / "resumed-artifacts",
        result=resumed,
        pipeline_version="p3",
        run_provenance=selection.to_run_provenance(
            execution_mode="worker",
            task_id="task-sqlite-resume",
        ),
        resume_provenance=selection.to_checkpoint_resume_provenance(),
    )
    loaded_resumed = load_it_checkpoint(path=tmp_path / "resumed-artifacts" / "checkpoint.json")

    assert [record.data["id"] for record in resumed.records] == ["cust-3"]
    assert [state.data["cursor"] for state in resumed.states] == ["2026-01-04T00:00:00Z"]
    assert loaded_resumed.provenance == ItCheckpointProvenanceV1(
        task_identity_key=artifacts.checkpoint.task_identity_key,
        run_origin="resume",
        delivery_origin="primary",
        execution_mode="worker",
        resumed_from_checkpoint_identity_key=first_checkpoint.checkpoint_identity_key,
        resume=ItCheckpointResumeProvenanceV1(
            checkpoint_identity_key=first_checkpoint.checkpoint_identity_key,
            progress_kind="cursor_v1",
            continuation=ItCheckpointResumeCursorContinuationV1(
                exclusive_after_cursor="2026-01-03T00:00:00Z"
            ),
        ),
    )
    assert resumed_artifacts.checkpoint.provenance == loaded_resumed.provenance

    no_new_path = tmp_path / "no-new.json"
    _write_sqlite_source_spec(
        no_new_path,
        database_path=database_path,
        cursor_start="2026-01-09T00:00:00Z",
    )
    no_new = process_file(
        filename=str(no_new_path),
        strategy=PartitionStrategy.AUTO,
        sha256=normalize_it_input_identity_sha(filename=str(no_new_path), default_sha="fallback"),
        size_bytes=no_new_path.stat().st_size,
    )
    no_new_artifacts = dump_it_artifacts(
        out_dir=tmp_path / "no-new-artifacts",
        result=no_new,
        pipeline_version="p3",
    )

    assert no_new.records == []
    assert no_new.states[0].data["cursor"] == "2026-01-09T00:00:00Z"
    assert len(no_new_artifacts.checkpoint.checkpoints) == 1


@pytest.mark.parametrize(
    ("database_builder", "expected_detail"),
    [
        ("missing_table", "table"),
        ("missing_selected_column", "table"),
        ("missing_cursor_column", "cursor_column"),
    ],
)
def test_sqlite_schema_drift_errors_are_non_retryable(
    tmp_path: Path,
    database_builder: str,
    expected_detail: str,
) -> None:
    database_path = tmp_path / "customers.sqlite"
    with sqlite3.connect(database_path) as connection:
        if database_builder == "missing_selected_column":
            connection.execute(
                "CREATE TABLE customers (id TEXT PRIMARY KEY, updated_at TEXT NOT NULL)"
            )
        elif database_builder == "missing_cursor_column":
            connection.execute("CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL)")
        else:
            connection.execute("CREATE TABLE other_table (id TEXT PRIMARY KEY)")

    path = tmp_path / "source.json"
    _write_sqlite_source_spec(path, database_path=database_path)

    with pytest.raises(ZephyrError) as exc_info:
        process_file(
            filename=str(path),
            strategy=PartitionStrategy.AUTO,
            sha256=normalize_it_input_identity_sha(filename=str(path), default_sha="fallback"),
            size_bytes=path.stat().st_size,
        )

    assert exc_info.value.code == ErrorCode.IO_READ_FAILED
    assert exc_info.value.details is not None
    assert exc_info.value.details["retryable"] is False
    assert exc_info.value.details["source_kind"] == SQLITE_LOCAL_SOURCE_KIND
    assert expected_detail in exc_info.value.details


def test_sqlite_rejects_non_advancing_cursor_values(tmp_path: Path) -> None:
    database_path = tmp_path / "customers.sqlite"
    _create_sqlite_fixture(
        database_path,
        rows=[
            ("cust-1", "2026-01-02T00:00:00Z", "Ada"),
            ("cust-2", "2026-01-02T00:00:00Z", "Bob"),
        ],
    )
    path = tmp_path / "source.json"
    _write_sqlite_source_spec(path, database_path=database_path, batch_size=5)

    with pytest.raises(ZephyrError) as exc_info:
        process_file(
            filename=str(path),
            strategy=PartitionStrategy.AUTO,
            sha256=normalize_it_input_identity_sha(filename=str(path), default_sha="fallback"),
            size_bytes=path.stat().st_size,
        )

    assert exc_info.value.code == ErrorCode.IO_READ_FAILED
    assert exc_info.value.details == {
        "retryable": False,
        "source_kind": SQLITE_LOCAL_SOURCE_KIND,
        "table": "customers",
        "cursor_column": "updated_at",
        "cursor": "2026-01-02T00:00:00Z",
        "previous_cursor": "2026-01-02T00:00:00Z",
    }


def test_sqlite_dispatch_preserves_existing_airbyte_message_and_legacy_paths(
    tmp_path: Path,
) -> None:
    messages_path = tmp_path / "messages.json"
    messages_path.write_text(
        json.dumps(
            {
                "messages": [
                    {
                        "type": "RECORD",
                        "record": {
                            "stream": "customers",
                            "data": {"id": "cust-1"},
                        },
                    }
                ]
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    legacy_path = tmp_path / "legacy.json"
    legacy_path.write_text(
        json.dumps(
            {
                "stream": "legacy_customers",
                "records": [{"data": {"id": "legacy-1"}}],
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )

    messages_result = process_file(
        filename=str(messages_path),
        strategy=PartitionStrategy.AUTO,
        sha256="sha-messages",
        size_bytes=messages_path.stat().st_size,
    )
    legacy_result = process_file(
        filename=str(legacy_path),
        strategy=PartitionStrategy.AUTO,
        sha256="sha-legacy",
        size_bytes=legacy_path.stat().st_size,
    )

    assert messages_result.backend == "airbyte-message-json"
    assert legacy_result.backend == "airbyte-message-json"


def test_sqlite_source_preserves_nonclaims() -> None:
    source_text = Path("packages/it-stream/src/it_stream/sources/sqlite_source.py").read_text(
        encoding="utf-8"
    )

    assert "changefeed" not in source_text
    assert "exactly_once" not in source_text
    assert "public_api" not in source_text
    assert "vector" not in source_text
