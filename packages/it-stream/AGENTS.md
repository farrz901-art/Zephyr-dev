# AGENTS.md - it-stream

This file narrows the repository constitution for `it-stream`. Kernel-P route and gate status
remain owned by `docs/Idel_kernel`; do not duplicate phase history here.

## Package role

`it-stream` owns structured record transport, source-protocol adaptation, and IT-local
checkpoint/resume semantics. It must not become a full upstream-native connector platform or push
flow-local recovery mechanics into shared orchestration prematurely.

## Recovery governance boundary

Keep these concepts distinct:

- task identity identifies requested work;
- checkpoint identity identifies one checkpoint entry for that work;
- `parent_checkpoint_identity_key` links only the immediate prior checkpoint;
- `progress_kind` identifies the progress family and is separate from raw `progress` data;
- resume selection and resume provenance remain explicit and inspectable;
- `malformed`, `incompatible`, `unsupported`, and `blocked` recovery classes remain distinct.

Compatibility/schema validation precedes resume selection. Recognition of a progress family does
not imply resumability. Current resume support is the proven cursor-based subset. HTTP cursor-state
continuation is supported within its bounded path; record-level continuation remains blocked unless
resumable record timestamps exist.

## Current supported source surface

The supported non-enterprise source surface is this bounded set:

- `http_json_cursor_v1`
- `postgresql_incremental_v1`
- `clickhouse_incremental_v1`
- `kafka_partition_offset_v1`
- `mongodb_incremental_v1`

Support is limited to these proven subsets:

- `http_json_cursor_v1`: one explicit HTTP JSON stream, bounded URL/query and object-response
  subsets, one cursor parameter, optional next-cursor continuation, and `cursor_v1` resume.
- `postgresql_incremental_v1`: one table, selected columns, one ascending cursor, optional start,
  bounded batch size, and `cursor_v1` resume.
- `clickhouse_incremental_v1`: one bounded table-query path, selected columns, one ascending cursor,
  optional start, bounded batch size, and `cursor_v1` resume.
- `kafka_partition_offset_v1`: one explicit topic and partition, ascending offsets, optional start,
  bounded batch size, JSON-object payloads, and `cursor_v1` resume.
- `mongodb_incremental_v1`: one collection, selected projection, one ascending cursor field,
  optional start, bounded batch size, and `cursor_v1` resume.

Across this surface, task identity uses stable source selection and intended read slice, never
secrets or transient sessions. `progress_kind` remains `cursor_v1`; checkpoint identity stays
separate from task identity; lineage is immediate-parent only; resume selection/provenance remain
explicit; resumed runs preserve `run_origin="resume"`, `delivery_origin="primary"`, the source
checkpoint identity, and cursor continuation.

## Preserved local and message input surfaces

These bounded non-remote paths remain supported:

- local JSON and `airbyte-message-json` / legacy message JSON normalization;
- `sqlite_local_source_v1` for explicit local SQLite source specs, deterministic ordered reads,
  bounded full-refresh/incremental cursor behavior, and checkpoint/resume;
- the accepted SQLite-local representative artifact/workflow closure built from those contracts.

Any authenticity/reality gate covering the IT retained surface must include the preserved
message-JSON path unless explicitly narrowed. Its proof concerns protocol corpus,
checkpoint/recovery, and replay-relevant evidence rather than remote fetch. Local SQLite remains a
bounded local source and does not establish production database, CDC, or distributed-sync support.

## Authenticity and local semantics

An explicit authenticity/reality gate covers all five remote sources and the preserved local/message
paths unless it narrows scope. Baseline and later-added paths must meet the same standard.

Keep HTTP envelope/query shaping, SQL and projection details, Kafka client/partition decoding,
Mongo query/BSON mapping, warehouse batching, database consistency hints, cursor encoding, and
source-local progress detail fields inside `it-stream`. These local fields include `schema`,
`query_mode`, `topic`, `partition`, `last_offset`, `collection`, `cursor_field`, `row_count`, and
`document_count`; their presence does not make them shared cross-package vocabulary.

## Deferred boundary

Current support does not include non-cursor progress families, CDC/changefeed/oplog recovery,
record-level long-lived HTTP polling, consumer-group or multi-partition ownership, warehouse export
jobs, snapshot/session/transaction-owned recovery, additional source families, distributed sync,
exactly-once semantics, or enterprise-managed connectors.

## Change and testing discipline

When changing checkpoint, resume, or supported source behavior, update this boundary and focused
anti-drift tests in the same change. Prefer strengthening the existing identity/provenance/recovery
path over creating a parallel path. Keep tests focused on config, deterministic identity,
checkpoint lineage, resume selection, provenance, and failure classes rather than broad repetitive
invalid-input matrices.
