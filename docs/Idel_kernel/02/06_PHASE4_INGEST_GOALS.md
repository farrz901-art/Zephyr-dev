# 06 Phase 4 Ingest Runtime And Delivery Goals

## Phase 4 目标

把 `TaskV1 -> FlowProcessor -> Delivery` 从 local proof 提升为 hardened local/operator runtime，并定义 production-candidate gates。

B4A 可在 B1 后启动。B4 full exit 依赖 B2/B3 至少各一个稳定 representative flow。

## P4A-G01 Runner Artifact Manifest Integration

Capability moved: `process_task` 输出进入 artifact manifest。

Boundary/spec:

- local runner only。
- filesystem destination。
- no queue/worker/scheduler change。

Development:

- integrate run_meta/task/flow_result/receipt with manifest。

Tests:

- success path。
- failure path。
- unregistered output detector。

Code audit:

- no receipt details marked public。

Red-team required: malicious task metadata。

Performance/reliability required: repeated run determinism。

## P4A-G02 Local Queue / Worker Hardening

Capability moved: local queue/worker has stronger deterministic and failure behavior.

Boundary/spec:

- local/operator only。
- no distributed queue。
- no worker fleet。

Development:

- targeted hardening only。

Tests:

- claim/requeue/done/failed/poison。
- orphan/stuck recovery if current source supports it。
- stop/drain behavior。

Code audit:

- no production scheduler claim。

Red-team required: corrupted queue entry, duplicate claim, poison loop。

Performance/reliability required: local concurrency/restart sanity。

## P4-G03 Dual-Flow Orchestration Proof

Capability moved: Ingest orchestrates one UNS representative flow and one IT representative flow under same artifact/evidence spine.

Boundary/spec:

- no API。
- no provider。
- no production scheduler。

Development:

- use B2/B3 representative flows。
- shared route/manifest conventions。

Tests:

- UNS task through ingest。
- IT task through ingest。
- manifests comparable。
- delivery artifacts classified。

Code audit:

- no UNS/IT private boundary leak。

Red-team required: malformed mixed flow task。

Performance/reliability required: repeated dual-flow local run。

## P4-G04 Delivery Receipt And Public View Draft Constraint

Capability moved: receipt/internal details are separated from draft public view facts.

Boundary/spec:

- draft `PublicDeliveryView` or equivalent constraint only。
- no HTTP/API。
- `DeliveryReceipt.details` not public schema。

Development:

- projection helper or docs/tests as appropriate。

Tests:

- public-safe projection excludes details/internal paths。
- operator/evidence artifacts retained。

Code audit:

- no public API surface。

Red-team required: secret-like receipt details。

Performance/reliability required: no。

## P4-G05 DLQ / Replay Local Recovery Drill

Capability moved: local delivery failure can be inspected and replayed with provenance preserved.

Boundary/spec:

- local/operator recovery。
- no exactly-once。
- no transaction/compensation。

Development:

- use current DLQ/replay surfaces。
- minimal failure fixture。

Tests:

- non-retryable vs retryable classification if supported。
- replay preserves task/source/artifact refs。
- no false success。

Code audit:

- no backend-native replay bypass。

Red-team required: tampered DLQ entry。

Performance/reliability required: replay idempotency within local scope。

## P4-G06 External Destination Integration Boundary

Capability moved: external destinations are classified as dependency/live-service-gated with tests that do not overclaim.

Boundary/spec:

- webhook/object/db/search/vector destination families each remain separate when implemented。
- no broad destination platform。

Development:

- one destination family per Goal Unit。

Tests:

- mock/local behavior。
- credential redaction。
- failure classification。

Code audit:

- no live secret in repo。

Red-team required: webhook SSRF-like URL policy where applicable。

Performance/reliability required: timeout/retry cap if touched。
