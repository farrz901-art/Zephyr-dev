# AGENTS.md - zephyr-ingest

This file narrows the repository constitution for `zephyr-ingest`. Kernel-P route and gate status
remain owned by `docs/Idel_kernel`; do not duplicate phase history here.

## Package role

`zephyr-ingest` is the flow-agnostic orchestration, runtime, delivery, and operator layer. The
primary execution chain is `TaskV1 -> FlowProcessor -> Delivery` for runner, worker, resume, replay,
and redrive-derived execution where facts are shared. Real semantic differences must remain
explicit.

Ingest owns:

- task intake, dispatch, orchestration policy, and flow selection;
- runner/worker lifecycle, concurrency, in-flight handling, queue, lock, and backend selection;
- delivery dispatch, receipts, retry classification, replay, and DLQ policy;
- config/spec projection into runtime behavior;
- task-governance inspection, recovery, metrics, provenance, and observability glue.

It does not own UNS backend/provider quirks, IT protocol/checkpoint internals, platform-wide
contracts that belong in `zephyr-core`, or flow-local state still owned by a flow package. Do not
introduce direct orchestrator dependencies on flow-internal helpers when a processor boundary
exists.

## Current supported destination surface

The retained non-enterprise destination surface is this bounded ten-destination set:

- `filesystem`
- `webhook`
- `sqlite`
- `kafka`
- `weaviate`
- `s3`
- `opensearch`
- `clickhouse`
- `mongodb`
- `loki`

Support is limited to these proven subsets:

- `filesystem`: one shared payload per local artifact write, explicit output-root and bounded
  layout subsets, shared receipt classification, and shared replay compatibility.
- `webhook`: one shared payload per HTTP attempt, bounded endpoint/header and response-normalization
  subsets, shared receipt classification, and shared replay.
- `sqlite`: one shared payload per bounded row write, explicit database/table and row-normalization
  subsets, shared receipt classification, and shared replay.
- `kafka`: one shared payload per bounded message write, explicit topic/key and acknowledgement
  subsets, shared receipt classification, and shared replay.
- `weaviate`: one shared payload per bounded object write, explicit collection/object-ID and
  response-normalization subsets, shared receipt classification, and shared replay.
- `s3`: one shared payload per object write, explicit bucket/prefix subset, identity-key object
  naming, shared receipt classification, and shared replay.
- `opensearch`: one shared payload per document write, explicit index/document-ID and response
  subsets, shared receipt classification, and shared replay.
- `clickhouse`: one shared payload per row write, explicit table/write-mode and row-normalization
  subsets, shared receipt classification, and shared replay.
- `mongodb`: one shared payload per document replace/upsert, explicit database/collection subset,
  identity-key selection, shared receipt classification, and shared replay.
- `loki`: one shared payload per bounded log push, explicit stream/tenant labels and accepted-line
  subset, shared receipt classification, and shared replay.

Historical baseline/second-round labels do not define different support standards. An explicit
authenticity or boundary-hardening gate covers all ten unless it narrows scope.

## Shared delivery boundary

Across the retained surface:

- destinations consume the shared Zephyr delivery payload and do not redefine payload ownership;
- retryability, `failure_kind`, and `error_code` use shared delivery vocabulary;
- shared summaries keep stable meanings for `delivery_outcome`, `failure_retryability`,
  `failure_kind`, `error_code`, `attempt_count`, and `payload_count`;
- delivery identity, replay, DLQ compatibility, and provenance remain Zephyr-owned;
- replay uses the shared path and records `delivery_origin="replay"` where defined;
- operator facts remain inspectable without destination-owned operator surfaces.

Different backends may require different real/local/live validation forms, but not weaker
authenticity. Keep client/auth/transport construction, request shaping, backend detail fields,
batch limits, write modes, acknowledgement enrichment, and native error details destination-local.

Current support does not include destination-owned bulk/async jobs, multi-record transaction or
partial-commit coordination, broad fan-out, backend-native replay bypasses, additional destination
families, exactly-once delivery, or enterprise-managed destinations.

## Runtime, config, and operator boundaries

Shared runtime/config includes task/orchestration mode, queue/lock selection, delivery selection,
retry policy, and reporting wiring already represented by Zephyr-owned specs. Runtime-facing
parameters must align across input spec, runtime use, snapshots, and reporting.

Keep source selectors, source-local progress/auth/request settings, destination transport/auth/write
tuning, and flow-local execution semantics in their owning adapter or flow package. Credentials do
not become shared contracts or stable identity. Real env/secrets, service state, compose overrides,
data volumes, and logs belong in the authorized external runtime plane.

The shared execution model remains one Zephyr-owned task path per unit of work through current
queue/lock/runtime boundaries and the shared delivery/replay path. This does not claim distributed
scheduling, worker fleets, autoscaling, source-owned runtimes, or destination-owned execution.

Shared operator surfaces include inspection, recovery, replay/DLQ, batch reporting, delivery
summaries, and bounded run/delivery provenance. Flow-local checkpoint/document provenance and
connector-local identifiers/counters stay local unless a stable shared contract promotes them.
Dashboards, alert policy, tracing backends, fleet analytics, SLOs, and universalized connector
metrics are not implied.

## Change discipline

Before editing, identify the exact orchestration entrypoint, affected processor/destination, and
minimum contract or local helper required. Preserve CLI behavior, config snapshots, batch reports,
delivery payload/receipt semantics, stable event fields, and public/operator/internal/evidence
visibility unless the task explicitly changes them.

Do not combine queue/runtime redesign, destination rewrites, source/spec changes, and unrelated
formatting in one patch. Strengthen the shared execution and delivery path rather than bypassing it.

## Reading and validation

Start with the exact entrypoint: `runner.py` or the relevant worker/queue/replay/destination module,
then its processor/config dependencies and focused tests. Do not scan every connector for a narrow
change unless an authenticity gate explicitly covers the full retained surface.

Validate the changed orchestration, contract, delivery/replay, failure, security, and determinism
surfaces according to the root risk level. Use focused tests during implementation, affected
package/work-group regression before review or acceptance, and the full ordinary suite only at the
defined major boundary.
