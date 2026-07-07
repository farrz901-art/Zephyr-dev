from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Sequence, cast

from zephyr_core import ErrorCode, ZephyrError

SQLITE_LOCAL_SOURCE_KIND = "sqlite_local_source_v1"
_MAX_SQLITE_SOURCE_BATCHES = 1000


@dataclass(frozen=True, slots=True)
class SQLiteLocalSourceConfigV1:
    stream: str
    database_path: Path
    database_path_identity_sha256: str
    table: str
    columns: tuple[str, ...]
    cursor_column: str
    cursor_start: str | None
    batch_size: int


@dataclass(frozen=True, slots=True)
class SQLiteLocalSourceRecordV1:
    data: dict[str, object]
    cursor: str


@dataclass(frozen=True, slots=True)
class SQLiteLocalSourceDocumentV1:
    stream: str
    records: list[SQLiteLocalSourceRecordV1]
    states: list[dict[str, object]]
    logs: list[tuple[str, str]]


def is_sqlite_local_source_spec(raw: dict[str, object]) -> bool:
    source = raw.get("source")
    if not isinstance(source, dict):
        return False
    typed_source = cast("dict[str, object]", source)
    return typed_source.get("kind") == SQLITE_LOCAL_SOURCE_KIND


def _read_required_non_empty_string(
    *,
    source: dict[str, object],
    key: str,
    error_message: str,
) -> str:
    value = source.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(error_message)
    return value


def _is_simple_identifier(value: str) -> bool:
    if not value:
        return False
    if not (value[0].isalpha() or value[0] == "_"):
        return False
    return all(character.isalnum() or character == "_" for character in value[1:])


def _validate_database_path(value: str) -> Path:
    if "://" in value or value.lower().startswith(("file:", "sqlite:")):
        raise ValueError(
            "it-stream SQLite source field 'source.database_path' must be a local path, not a URL"
        )
    path = Path(value)
    if ".." in path.parts:
        raise ValueError(
            "it-stream SQLite source field 'source.database_path' must not contain path traversal"
        )
    if not path.is_file():
        raise ValueError(
            "it-stream SQLite source field 'source.database_path' must point to an existing file"
        )
    return path


def _path_identity_sha256(path: Path) -> str:
    resolved = path.resolve(strict=True).as_posix()
    return hashlib.sha256(resolved.encode("utf-8")).hexdigest()


def load_sqlite_local_source_config(raw: dict[str, object]) -> SQLiteLocalSourceConfigV1:
    source = raw.get("source")
    if not isinstance(source, dict):
        raise ValueError("it-stream SQLite source field 'source' must be an object")
    typed_source = cast("dict[str, object]", source)

    stream = _read_required_non_empty_string(
        source=typed_source,
        key="stream",
        error_message="it-stream SQLite source field 'source.stream' must be a non-empty string",
    )
    database_path_raw = _read_required_non_empty_string(
        source=typed_source,
        key="database_path",
        error_message=(
            "it-stream SQLite source field 'source.database_path' must be a non-empty string"
        ),
    )
    database_path = _validate_database_path(database_path_raw)
    table = _read_required_non_empty_string(
        source=typed_source,
        key="table",
        error_message="it-stream SQLite source field 'source.table' must be a non-empty string",
    )
    cursor_column = _read_required_non_empty_string(
        source=typed_source,
        key="cursor_column",
        error_message=(
            "it-stream SQLite source field 'source.cursor_column' must be a non-empty string"
        ),
    )

    for field_name, value in (("table", table), ("cursor_column", cursor_column)):
        if not _is_simple_identifier(value):
            raise ValueError(
                f"it-stream SQLite source field 'source.{field_name}' "
                "must be a simple SQL identifier"
            )

    columns_raw = typed_source.get("columns")
    if not isinstance(columns_raw, list) or not columns_raw:
        raise ValueError("it-stream SQLite source field 'source.columns' must be a non-empty list")

    columns: list[str] = []
    seen_columns: set[str] = set()
    for item in cast("list[object]", columns_raw):
        if not isinstance(item, str) or not item:
            raise ValueError("it-stream SQLite source columns must be non-empty strings")
        if not _is_simple_identifier(item):
            raise ValueError("it-stream SQLite source columns must be simple SQL identifiers")
        if item in seen_columns:
            raise ValueError("it-stream SQLite source columns must not repeat values")
        seen_columns.add(item)
        columns.append(item)

    if cursor_column not in seen_columns:
        raise ValueError(
            "it-stream SQLite source field 'source.cursor_column' must be listed in "
            "'source.columns'"
        )

    cursor_start_raw = typed_source.get("cursor_start")
    cursor_start: str | None
    if cursor_start_raw is None:
        cursor_start = None
    elif isinstance(cursor_start_raw, str) and cursor_start_raw:
        cursor_start = cursor_start_raw
    else:
        raise ValueError(
            "it-stream SQLite source field 'source.cursor_start' must be a non-empty string or null"
        )

    batch_size_raw = typed_source.get("batch_size")
    if (
        not isinstance(batch_size_raw, int)
        or isinstance(batch_size_raw, bool)
        or batch_size_raw < 1
    ):
        raise ValueError(
            "it-stream SQLite source field 'source.batch_size' must be a positive integer"
        )

    return SQLiteLocalSourceConfigV1(
        stream=stream,
        database_path=database_path,
        database_path_identity_sha256=_path_identity_sha256(database_path),
        table=table,
        columns=tuple(columns),
        cursor_column=cursor_column,
        cursor_start=cursor_start,
        batch_size=batch_size_raw,
    )


def normalize_sqlite_local_source_identity_sha(*, config: SQLiteLocalSourceConfigV1) -> str:
    canonical = json.dumps(
        {
            "kind": SQLITE_LOCAL_SOURCE_KIND,
            "stream": config.stream,
            "database_path_identity_sha256": config.database_path_identity_sha256,
            "table": config.table,
            "columns": config.columns,
            "cursor_column": config.cursor_column,
            "cursor_start": config.cursor_start,
            "batch_size": config.batch_size,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _source_error(
    *,
    message: str,
    retryable: bool = False,
    details: dict[str, object] | None = None,
) -> ZephyrError:
    merged_details: dict[str, object] = {
        "retryable": retryable,
        "source_kind": SQLITE_LOCAL_SOURCE_KIND,
    }
    if details is not None:
        merged_details.update(details)
    return ZephyrError(
        code=ErrorCode.IO_READ_FAILED,
        message=message,
        details=merged_details,
    )


def _quote_identifier(value: str) -> str:
    return f'"{value}"'


def _build_query(*, config: SQLiteLocalSourceConfigV1, after_cursor: str | None) -> str:
    select_list = ", ".join(_quote_identifier(column) for column in config.columns)
    where_clause = ""
    if after_cursor is not None:
        where_clause = f" WHERE {_quote_identifier(config.cursor_column)} > ?"
    return (
        f"SELECT {select_list} FROM {_quote_identifier(config.table)}"
        f"{where_clause} "
        f"ORDER BY {_quote_identifier(config.cursor_column)} ASC "
        "LIMIT ?"
    )


def _normalize_row_value(value: object) -> object:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, bytes):
        return value.hex()
    raise TypeError(f"Unsupported SQLite value type: {type(value).__name__}")


def _fetch_rows(
    *,
    config: SQLiteLocalSourceConfigV1,
    after_cursor: str | None,
) -> list[tuple[object, ...]]:
    try:
        with sqlite3.connect(config.database_path) as connection:
            query = _build_query(config=config, after_cursor=after_cursor)
            params: tuple[object, ...] = (
                (config.batch_size,) if after_cursor is None else (after_cursor, config.batch_size)
            )
            cursor = connection.execute(query, params)
            fetched = cursor.fetchall()
    except sqlite3.Error as err:
        raise _source_error(
            message="it-stream SQLite source query failed",
            details={
                "table": config.table,
                "cursor_column": config.cursor_column,
                "after_cursor": after_cursor,
                "sqlite_error": type(err).__name__,
            },
        ) from err

    rows: list[tuple[object, ...]] = []
    for item in fetched:
        if not isinstance(item, (list, tuple)):
            raise _source_error(
                message="it-stream SQLite source rows must be tuples or lists",
                details={"table": config.table},
            )
        typed_row = tuple(cast("Sequence[object]", item))
        if len(typed_row) != len(config.columns):
            raise _source_error(
                message="it-stream SQLite source row width must match configured columns",
                details={
                    "table": config.table,
                    "expected_columns": len(config.columns),
                    "actual_columns": len(typed_row),
                },
            )
        rows.append(typed_row)
    return rows


def _validate_sqlite_schema(*, config: SQLiteLocalSourceConfigV1) -> None:
    try:
        with sqlite3.connect(config.database_path) as connection:
            raw_schema_rows = connection.execute(
                f"PRAGMA table_info({_quote_identifier(config.table)})"
            ).fetchall()
    except sqlite3.Error as err:
        raise _source_error(
            message="it-stream SQLite source schema inspection failed",
            details={
                "table": config.table,
                "cursor_column": config.cursor_column,
                "sqlite_error": type(err).__name__,
            },
        ) from err

    schema_rows = cast("Sequence[Sequence[object]]", raw_schema_rows)
    available_columns: set[str] = set()
    for row in schema_rows:
        if len(row) < 2:
            continue
        column_name = row[1]
        if isinstance(column_name, str):
            available_columns.add(column_name)

    if not available_columns:
        raise _source_error(
            message="it-stream SQLite source table is missing or has no inspectable columns",
            details={
                "table": config.table,
                "cursor_column": config.cursor_column,
            },
        )

    missing_columns = [column for column in config.columns if column not in available_columns]
    if missing_columns:
        raise _source_error(
            message="it-stream SQLite source selected columns are missing from the table",
            details={
                "table": config.table,
                "cursor_column": config.cursor_column,
                "missing_columns": missing_columns,
            },
        )


def fetch_sqlite_local_source(
    *,
    config: SQLiteLocalSourceConfigV1,
) -> SQLiteLocalSourceDocumentV1:
    records: list[SQLiteLocalSourceRecordV1] = []
    states: list[dict[str, object]] = []
    logs: list[tuple[str, str]] = []

    _validate_sqlite_schema(config=config)

    after_cursor = config.cursor_start

    for batch_number in range(1, _MAX_SQLITE_SOURCE_BATCHES + 1):
        rows = _fetch_rows(config=config, after_cursor=after_cursor)
        if not rows:
            logs.append(("INFO", f"source exhausted after batch={batch_number}"))
            if config.cursor_start is not None and not states:
                states.append(
                    {
                        "cursor": config.cursor_start,
                        "database_path_identity_sha256": config.database_path_identity_sha256,
                        "table": config.table,
                        "cursor_column": config.cursor_column,
                        "columns": list(config.columns),
                        "read_direction": "asc",
                        "row_count": 0,
                    }
                )
            return SQLiteLocalSourceDocumentV1(
                stream=config.stream,
                records=records,
                states=states,
                logs=logs,
            )

        batch_records: list[SQLiteLocalSourceRecordV1] = []
        batch_cursor: str | None = None
        for row in rows:
            data: dict[str, object] = {}
            for column, value in zip(config.columns, row, strict=True):
                try:
                    data[column] = _normalize_row_value(value)
                except TypeError as err:
                    raise _source_error(
                        message="it-stream SQLite source row values must be JSON-compatible",
                        details={"table": config.table, "column": column},
                    ) from err

            cursor_value = data.get(config.cursor_column)
            if not isinstance(cursor_value, str) or not cursor_value:
                raise _source_error(
                    message=(
                        "it-stream SQLite source cursor column must normalize to a non-empty string"
                    ),
                    details={"table": config.table, "cursor_column": config.cursor_column},
                )
            if after_cursor is not None and cursor_value <= after_cursor:
                raise _source_error(
                    message="it-stream SQLite source cursor progression must advance strictly",
                    details={
                        "table": config.table,
                        "cursor_column": config.cursor_column,
                        "cursor": cursor_value,
                        "after_cursor": after_cursor,
                    },
                )
            if batch_cursor is not None and cursor_value <= batch_cursor:
                raise _source_error(
                    message="it-stream SQLite source cursor progression must advance strictly",
                    details={
                        "table": config.table,
                        "cursor_column": config.cursor_column,
                        "cursor": cursor_value,
                        "previous_cursor": batch_cursor,
                    },
                )

            batch_cursor = cursor_value
            batch_records.append(SQLiteLocalSourceRecordV1(data=data, cursor=cursor_value))

        final_batch_cursor = batch_cursor
        if final_batch_cursor is None:
            raise _source_error(
                message="it-stream SQLite source batch must contain at least one cursor value",
                details={"table": config.table},
            )

        records.extend(batch_records)
        states.append(
            {
                "cursor": final_batch_cursor,
                "database_path_identity_sha256": config.database_path_identity_sha256,
                "table": config.table,
                "cursor_column": config.cursor_column,
                "columns": list(config.columns),
                "read_direction": "asc",
                "row_count": len(batch_records),
            }
        )
        logs.append(
            (
                "INFO",
                f"fetched batch={batch_number} rows={len(batch_records)} "
                f"cursor={final_batch_cursor}",
            )
        )
        after_cursor = final_batch_cursor

    raise _source_error(
        message="it-stream SQLite source exceeded the maximum supported batch count",
        details={"table": config.table, "max_batches": _MAX_SQLITE_SOURCE_BATCHES},
    )
