# ZEPHYR-KERNEL-INGEST-DELIVERY-FANOUT-IDEMPOTENCY-BOUNDARY1

Baseline SHA: `df58d8955792fbc9ba74bc88fdade78bb4cc7527`

This phase adds a non-behavioral support-boundary registry for current `zephyr-ingest` delivery,
fanout, receipt, replay, retry, lock, and idempotency semantics. It classifies what exists today
without changing delivery runtime behavior.

## Support Levels

- `local_operator_supported`: supported for current local/operator workflows.
- `best_effort_supported`: supported only as best-effort behavior.
- `diagnostics_only`: diagnostic/reporting information, not stable public schema.
- `compatibility_supported`: retained compatibility surface.
- `production_candidate_requires_phase`: may become production-supported only after an explicit
  semantics phase.
- `not_supported_without_phase`: absent until a future explicit phase defines it.
- `unknown_needs_review`: unresolved support status.

## Surface Table

| Surface | Support level | Risk | Boundary |
| --- | --- | --- | --- |
| `destination_delivery` | `local_operator_supported` | `medium` | One-payload delivery and receipt reporting; no transaction/compensation claim. |
| `fanout_delivery` | `best_effort_supported` | `high` | Sequential child delivery and aggregate receipt; not atomic. |
| `delivery_receipt` | `local_operator_supported` | `medium` | Local/operator summary fields; public schema requires a phase. |
| `delivery_receipt_details` | `diagnostics_only` | `medium` | Backend diagnostic dictionaries, not public stable schema. |
| `delivery_idempotency` | `local_operator_supported` | `medium` | Deterministic local keys, not exactly-once delivery. |
| `replay_delivery` | `local_operator_supported` | `high` | Local replay/DLQ path, not production recovery platform. |
| `lock_idempotency` | `production_candidate_requires_phase` | `high` | Local locks; global duplicate guarantees require a phase. |
| `retry_classification` | `local_operator_supported` | `medium` | Local failure classification, not production retry orchestration. |
| `partial_failure_policy` | `production_candidate_requires_phase` | `high` | Diagnostic partial failure facts; policy requires a phase. |
| `transaction_compensation_policy` | `not_supported_without_phase` | `high` | No transaction, rollback, or compensation semantics are defined. |

## Boundary Statements

- Fanout is best-effort and must not be treated as atomic multi-destination delivery.
- Transaction and compensation semantics are not supported without a future explicit phase.
- Receipt `details` remain diagnostics-only and are not a public stable schema.
- Delivery idempotency and lock idempotency do not provide exactly-once or global idempotency.
- Replay and retry classification are local/operator support, not full production recovery or
  scheduler-owned retry orchestration.

## High-Risk Separate-Phase Surfaces

- `fanout_delivery`
- `replay_delivery`
- `lock_idempotency`
- `partial_failure_policy`
- `transaction_compensation_policy`

## Non-Modification Statement

This phase added only declarative delivery-boundary metadata, tests for that metadata, and
validation/report artifacts. It did not modify destinations, replay delivery, delivery idempotency,
lock providers, queue/worker/scheduler behavior, public API/product/output behavior, contracts,
dependencies, manifests, Makefile, CI, or previous docs/validation artifacts.
