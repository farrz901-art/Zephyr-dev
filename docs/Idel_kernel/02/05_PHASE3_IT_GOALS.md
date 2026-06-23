# 05 Phase 3 IT Structured Sync Runtime Goals

## Phase 3 目标

把 IT 从 local JSON/cursor proof 提升为 bounded structured sync runtime。

Phase 3 不做 Airbyte-like full platform，不做 hosted catalog，不做 distributed sync，不做 exactly-once。

## P3-G01 Structured Source Identity And Spec Discipline

Capability moved: structured source facts 稳定进入 route/task/artifact。

Boundary/spec:

- source identity。
- structured source artifact。
- credential ref。
- cursor/window identity。

Development:

- narrow spec helpers。
- no live source expansion。

Tests:

- stable identity。
- volatile credentials excluded。
- invalid source spec rejected。

Code audit:

- no loose dict crossing shared boundary。

Red-team required: secret-like config values。

Performance/reliability required: no。

## P3-G02 Local JSON And Airbyte Message JSON Parity

Capability moved: preserved local structured inputs map into consistent read result/checkpoint semantics.

Boundary/spec:

- local JSON。
- Airbyte message JSON preserved path。
- no hosted source。

Development:

- adapter/fixtures/tests only where possible。

Tests:

- full_refresh。
- incremental。
- checkpoint-only。
- canonical JSON deterministic。

Code audit:

- no connector platform claim。

Red-team required: malformed message stream。

Performance/reliability required: batch size sanity。

## P3-G03 HTTP Cursor Source Bounded Runtime

Capability moved: one HTTP cursor/pagination source becomes bounded dependency/live-gated representative.

Boundary/spec:

- no hosted catalog。
- no generic connector marketplace。
- explicit cursor/window semantics。

Development:

- local mock/server or dependency-light fake。
- live external validation separate if needed。

Tests:

- pagination。
- retryable/non-retryable classification。
- cursor checkpoint。
- credential redaction。

Code audit:

- no raw response public artifact。

Red-team required: malicious response, secret headers, pagination loop。

Performance/reliability required: retry/backoff and page cap sanity。

## P3-G04 SQL/SQLite Local Structured Source

Capability moved: local SQL-style source representative without production database platform claims.

Boundary/spec:

- SQLite/local fixture first。
- stable table/query selector。
- cursor/order fields explicit。

Development:

- bounded source reader。
- no CDC/changefeed。

Tests:

- full_refresh。
- incremental keyset/watermark。
- resume from checkpoint。
- schema drift handling boundary。

Code audit:

- SQL injection guard where query templating exists。

Red-team required: malformed schema/query selector。

Performance/reliability required: row count/page size sanity。

## P3-G05 Checkpoint Resume Failure Semantics

Capability moved: checkpoint/resume behavior survives local failure scenarios.

Boundary/spec:

- local recovery only。
- no distributed exactly-once。

Development:

- use current checkpoint/resume surfaces。
- no scheduler。

Tests:

- resume after partial batch。
- checkpoint-only when no new records。
- corrupted checkpoint rejected or classified。

Code audit:

- no silent cursor regression。

Red-team required: corrupted checkpoint。

Performance/reliability required: repeated resume determinism。

## P3-G06 Projection / Staging / Vector Handoff Manifest Integration

Capability moved: IT staging artifacts join artifact manifest without becoming vector runtime.

Boundary/spec:

- projection/staging operator/internal。
- vector handoff is handoff artifact。
- no vector DB execution。

Development:

- manifest integration。
- no vector provider。

Tests:

- artifact visibility。
- source/checkpoint refs retained。
- no vector_runtime_output。

Code audit:

- no public output overclaim。

Red-team required: visibility leakage check。

Performance/reliability required: no unless large batch touched。
