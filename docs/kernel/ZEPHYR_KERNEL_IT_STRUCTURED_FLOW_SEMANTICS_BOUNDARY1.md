# ZEPHYR-KERNEL-IT-STRUCTURED-FLOW-SEMANTICS-BOUNDARY1

Baseline SHA: `d427744fd729039396f4caf653d4e66a1bc9914d`

This phase adds a non-behavioral boundary registry for `it-stream` structured-flow semantics. It does not implement an Airbyte-like platform, connector marketplace, distributed sync runtime, exactly-once runtime, public API/product surface, vector runtime platform, output behavior, dependencies, manifests, or contract changes.

## Support Levels

| Level | Meaning |
| --- | --- |
| `local_operator_supported` | Current local/operator structured-flow behavior exists and can be cited without platform claims. |
| `internal_support` | Internal package support for current bounded semantics. |
| `diagnostics_or_staging_only` | Local diagnostics or staging artifacts, not public output or runtime platform authority. |
| `public_contract_candidate` | Contract candidate support exists, but product/API/platform promotion requires a later phase. |
| `production_candidate_requires_phase` | Useful current semantics exist, but production support requires a dedicated phase. |
| `not_supported_without_phase` | Not current behavior and must not be claimed without a later explicit phase. |
| `unknown_needs_review` | Reserved for future unknowns; no current surface uses it. |

## Structured-Flow Surface Table

| Surface | Support | Risk | Boundary |
| --- | --- | --- | --- |
| `source_readers` | `local_operator_supported` | `high` | Bounded current source readers, not hosted connector marketplace. |
| `source_specific_inputs` | `internal_support` | `high` | Source-local input shapes, not generalized connector framework. |
| `discover_catalog` | `public_contract_candidate` | `medium` | Contract/fixture support, not hosted catalog platform. |
| `catalog_selection` | `internal_support` | `medium` | Internal selection facts, not product connector UI/API. |
| `cursor_checkpoint` | `local_operator_supported` | `high` | Local cursor_v1 checkpoint semantics, not distributed exactly-once. |
| `incremental_read` | `local_operator_supported` | `high` | Bounded incremental read, not global sync guarantee. |
| `resume_state` | `local_operator_supported` | `high` | Local cursor resume, not distributed recovery platform. |
| `sync_runtime` | `local_operator_supported` | `high` | Local structured sync runtime, not production distributed scheduler. |
| `service_runtime` | `local_operator_supported` | `medium` | Local service path, not hosted platform service. |
| `batch_projection` | `diagnostics_or_staging_only` | `medium` | Local projection/staging, not public output authority. |
| `vector_handoff` | `diagnostics_or_staging_only` | `high` | Artifact handoff, not vector runtime platform. |
| `staging_artifacts` | `diagnostics_or_staging_only` | `medium` | Local artifacts, not durable production output. |
| `error_recovery` | `production_candidate_requires_phase` | `high` | Local recovery classes, production recovery needs phase. |
| `ordering_idempotency` | `production_candidate_requires_phase` | `high` | Local ordering/idempotency facts, not global exactly-once. |
| `public_sync_view` | `not_supported_without_phase` | `high` | Public sync/status API is absent without a future phase. |

## Connector And Catalog Boundary

The current source set is bounded to the retained local source readers and legacy message-json path. Discover/catalog contracts and fixtures are useful, but they are not a hosted connector catalog platform, connector marketplace, or public connector selection API.

## Cursor, Checkpoint, And Resume

`cursor_checkpoint`, `incremental_read`, and `resume_state` are real local semantics around the supported cursor_v1 subset. They do not imply distributed sync, global checkpoint service, exactly-once delivery, multi-host coordination, or non-cursor progress recovery.

## Vector Handoff And Staging

Projection, staging, and vector handoff write local artifacts and preserve handoff facts. They do not execute vector database work, create a vector runtime platform, establish public output behavior, or promote product export semantics.

## Public Sync/API Non-Support

`public_sync_view` is explicitly not supported without a future public API/product phase. Local reports, manifests, summaries, staging artifacts, and handoff artifacts remain internal/operator-facing evidence.

## High-Risk Separate-Phase Surfaces

High-risk surfaces include `source_readers`, `source_specific_inputs`, `cursor_checkpoint`, `incremental_read`, `resume_state`, `sync_runtime`, `vector_handoff`, `error_recovery`, `ordering_idempotency`, and `public_sync_view`.

## Non-Modification Statement

This phase added only a declarative registry, tests, inventory, report, and this note. It did not change source readers, discover/catalog contracts, catalog selection, cursor/checkpoint behavior, incremental reads, resume state, sync runtime, service runtime, projection/staging, vector handoff, public sync views, contracts, dependencies, manifests, `uv.lock`, API/Web/product behavior, output behavior, or CI/Makefile behavior.
