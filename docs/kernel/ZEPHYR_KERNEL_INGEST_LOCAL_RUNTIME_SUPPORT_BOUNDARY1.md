# ZEPHYR-KERNEL-INGEST-LOCAL-RUNTIME-SUPPORT-BOUNDARY1

Baseline SHA: `0105d9687c9daeba7c4603ef56a58d5dcfa1fb80`

This phase adds a non-behavioral support-boundary registry for current `zephyr-ingest`
local/runtime/operator surfaces. It classifies what exists today without changing runner, CLI,
queue, worker, SQLite, delivery, artifact, observability, config/spec, rate-limit, or job-view
behavior.

## Support Levels

- `local_dev_only`: local development helper only.
- `local_operator_supported`: supported for current local/operator workflows.
- `internal_diagnostics`: diagnostic/reporting support, not product authority.
- `production_candidate_requires_phase`: may become production-supported only after a dedicated
  policy or behavior phase.
- `production_supported`: reserved; no current surface is classified this way in this phase.
- `unknown_needs_review`: unresolved support status.

## Surface Table

| Surface | Support level | Risk | Boundary |
| --- | --- | --- | --- |
| `runner` | `local_operator_supported` | `medium` | Local orchestration, not production scheduler. |
| `cli` | `local_operator_supported` | `medium` | Operator CLI, not public API or product shell. |
| `sqlite_persistence` | `production_candidate_requires_phase` | `high` | Local SQLite queue/lock/destination persistence; production policy requires a phase. |
| `queue_spool` | `local_operator_supported` | `high` | Local spool queue; no distributed scheduler or broker-owned ack semantics. |
| `worker_runtime` | `local_operator_supported` | `high` | Local polling worker; no fleet/supervisor/backpressure guarantee. |
| `config_spec` | `local_operator_supported` | `medium` | Local config/spec projection; no hosted configuration API. |
| `observability` | `internal_diagnostics` | `medium` | Batch report/events/Prometheus text diagnostics, not managed telemetry. |
| `artifact_storage` | `local_operator_supported` | `medium` | Local `out_root` artifact layout, not durable production artifact store. |
| `max_inflight_rate_limit` | `production_candidate_requires_phase` | `high` | Config projection, not global scheduler enforcement. |
| `public_job_view_internal_report` | `production_candidate_requires_phase` | `high` | Internal job/report diagnostics; public API requires separation. |

## High-Risk Separate-Phase Surfaces

- `sqlite_persistence`: needs explicit SQLite persistence policy, queue durability/concurrency, and
  worker process-model review.
- `queue_spool`: needs queue durability/concurrency, scheduler, and worker process-model review.
- `worker_runtime`: needs worker process-model, scheduler, and queue concurrency review.
- `max_inflight_rate_limit`: needs scheduler/worker/queue review before global enforcement claims.
- `public_job_view_internal_report`: needs public API/output separation before product-facing use.

## Non-Production Claims

This phase does not classify any ingest surface as a production scheduler, public API, product
shell, production benchmark authority, provider/model/GPU runtime, durable production artifact
store, or dependency/package authority.

## Non-Modification Statement

This phase added only declarative support-boundary metadata, tests for that metadata, and
validation/report artifacts. It did not modify existing source runtime modules, existing tests,
contracts, dependencies, manifests, Makefile, CI, or prior docs/validation artifacts.
