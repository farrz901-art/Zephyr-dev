---
document_kind: historical_architecture_context
source_file: /AGENTS.md
source_baseline_sha: 2ddedc19f6a8fee353873fa4d5a7c8575e49a332
migrated_by: Kernel-P-Phase6-P6-T01-AGENT-CONSTITUTION-REFACTOR01
active_instruction: false
support_authority: false
acceptance_authority: false
---

# Pre-Phase6 Architecture And Connector Handoff History

This document preserves architecture rationale removed from the always-loaded repository
constitution. It records how the retained source and destination surfaces were selected and which
contract pressures they were intended to test.

It is historical context only. Current behavior comes from code and focused tests. Current support
scope comes from package `AGENTS.md` matrices plus accepted Kernel-P records. Current Phase6 route
and acceptance come from `docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md` and checked-in gate
records. Nothing in this file independently establishes support, acceptance, or production
readiness.

## Phase4 To Phase5 Handoff

At the Phase4 closeout boundary, the shared execution path was
`TaskV1 -> FlowProcessor -> Delivery`. The retained connector world was bounded by the package
source and destination matrices. Accepted behavior remained subject to current-source
revalidation.

The handoff intentionally did not claim distributed runtime ownership, deployment packaging,
benchmark or chaos platforms, dashboards/alerting/tracing systems, or broader production
guarantees. Authenticity work was expected to cover the full retained surface unless a gate
explicitly narrowed scope; baseline and later connectors were not intended to receive different
standards.

Initial measurement candidates were the existing shared path over one representative UNS flow and
one representative IT flow, plus the existing delivery path over durable/object and structured
sinks. Candidate facts included run completion, delivery success/failure totals, retries,
replay/DLQ counts, and stable stage durations. Autoscaling efficiency, fleet utilization,
backend-native throughput, and dashboard-derived SLOs were not part of that handoff.

Initial recovery drill entry points were:

- queue intake through worker execution, including stuck, requeued, and orphaned tasks;
- lock acquisition and task ownership under the then-current single-runtime/re-drive model;
- delivery failure through shared replay/DLQ with retryability and receipt provenance;
- IT checkpoint/resume and UNS document reacquisition/repartition from source provenance;
- ingest inspect, recovery, replay/DLQ, batch report, and governance summary surfaces.

Chaos platforms, broker-partition fault systems, distributed fault injection, and multi-region
failover were outside that handoff.

## Source Placement Decision

Document-native selection and acquisition belonged to `uns-stream`; structured protocol and
cursor/checkpoint progression belonged to `it-stream`; only genuinely shared source-entry logic
belonged to `zephyr-ingest`. The current source directory lock is retained in root `AGENTS.md`.

The first conceptual source candidates were:

- local document collections, keyed by stable root/relative path/content facts and producing
  Zephyr-owned document artifacts;
- object/blob document acquisition, keyed by stable object locator and version/etag facts;
- cursor/pagination structured APIs, keyed by stable resource/read-slice facts and preserving
  cursor/window provenance.

Database CDC, broker-owned streaming state, and vendor proliferation were deliberately postponed
until simpler cursor/document acquisition paths had established ownership boundaries.

## P4-M19-01 UNS Object And Git Batch

The first second-round UNS batch selected S3-compatible object acquisition and Git-compatible
repository acquisition because both remained document-native while testing different provenance
and fetch-to-partition pressures.

S3 pressure points:

- bounded bucket/prefix/key selection and fetch retries remained source-local;
- provenance preserved bucket, prefix, object key, and stable version/etag/generation facts;
- bytes entered partitioning as Zephyr-owned artifacts, not SDK responses or remote handles;
- auth, pagination, metadata mapping, and fetch tuning remained connector-local.

Git pressure points:

- explicit repository/ref/tree/path selection remained snapshot-oriented;
- provenance preserved repository locator, resolved commit/ref, relative path, and blob identity;
- blobs entered partitioning as Zephyr-owned artifacts, not working-tree handles or patch objects;
- clone/fetch, sparse filtering, credentials, ignore rules, and VCS adaptation remained local.

SaaS document suites, long-lived synchronization, webhook state, app delta tokens, and
enterprise-managed document sources remained deferred at this point.

## P4-M20-01 UNS Drive And Confluence Batch

The next UNS batch selected Google-Drive-compatible file acquisition and Confluence-compatible
page acquisition to test app-native identities without adopting workspace mirroring or app-owned
sync state.

Drive pressure points:

- bounded drive/folder/file selection and explicit export/download mode;
- provenance preserved workspace/drive locator, file ID, parent selection, revision/version, and
  chosen export MIME;
- downloaded/exported bytes entered partitioning as Zephyr-owned artifacts;
- OAuth/session, provider pagination, permissions, and export mapping remained local.

Confluence pressure points:

- explicit site/space/page selection with bounded page or attachment discovery;
- provenance preserved site, space, page ID/version, relative selection, and attachment identity;
- page/export/attachment bytes entered partitioning as Zephyr-owned artifacts;
- page expansion, ancestor traversal, auth, body mapping, and attachment strategy remained local.

Block-native workspace tools without stable revision identity, conversation/timeline sources, and
enterprise content systems remained deferred.

## P4-M16-01 IT Relational And Warehouse Batch

The first second-round IT batch selected PostgreSQL-compatible incremental table reads and
ClickHouse-compatible incremental query reads. Both tested ordered cursor/watermark progression
without introducing CDC logs or destination-owned export jobs.

PostgreSQL pressure points:

- keyset/watermark progress used stable ordered table-selection facts;
- resume used checkpoint cursor state, not transaction handles or server sessions;
- provenance preserved schema/table, ordering columns, cursor/watermark, direction, and bounded
  filter/snapshot facts;
- identity excluded credentials, sessions, and tuning hints;
- dialect, query shaping, consistency hints, and cursor encoding remained local.

ClickHouse pressure points:

- stable ordered query slices represented warehouse batch windows;
- resume used explicit slice/watermark bounds, not query IDs or background-job state;
- provenance preserved database/table or query resource, ordering and window facts;
- engine tuning, partition pruning, batching, and SQL shaping remained local.

## P4-M17-01 IT Kafka And MongoDB Batch

The next IT batch selected a bounded Kafka-compatible partition/offset source and a
MongoDB-compatible ordered document source. These tested explicit progression without claiming
consumer-group ownership or change-stream recovery.

Kafka pressure points:

- work was bounded to explicit topic, partition, offsets, and intended slice;
- resume did not depend on member IDs, generation state, or broker-owned leases;
- provenance preserved topic/partition/start/end offset, ordering, decode, and window facts;
- client construction, rebalance behavior, polling, deserialization, and commit strategy remained
  local.

MongoDB pressure points:

- ordered document watermark/keyset progression remained in the cursor family;
- resume used collection/query selectors and confirmed ordering key, not driver handles or
  transaction state;
- provenance preserved database/collection, ordering key, watermark, filters, and projection;
- BSON shaping, read concern, hints, projection mapping, and cursor encoding remained local.

CDC/changefeed/oplog families, Zephyr-owned consumer-group balancing, cross-partition ack
coordination, wide-column/key-value families, and enterprise connectors remained deferred.

## Destination Ownership Decision

A destination adapter accepted the shared Zephyr delivery payload and returned through shared
receipt, failure, replay, idempotency, provenance, and operator surfaces. Client construction,
transport/auth, request limits, option mapping, and bounded acknowledgement enrichment stayed
destination-local.

Backend SDK objects were not stable contracts. A destination could not create its own payload,
success/failure vocabulary, receipt schema, replay path, idempotency shortcut, or observability
system. Wider transaction, bulk-job, batching, and acknowledgement abstractions remained local
until proven by more than one real destination.

The original candidate classes were object/blob archive, relational row/upsert, and search/index
document destinations. They were selected because they could pressure remote durability,
structured writes, and document indexing without replacing the shared delivery model.

## P4-M13-01 S3, OpenSearch, And ClickHouse Destinations

This batch tested three distinct acknowledgement and failure shapes:

- S3 tested object locator/version facts, deterministic naming, overwrite behavior, transient
  storage failures, and replay under the same identity policy.
- OpenSearch tested mapping versus transport failures, partial bulk outcomes, attempted/accepted/
  rejected counts, document identity, and replay without a reindex workflow.
- ClickHouse tested schema/type versus cluster failures, row counts, table/write mode, bounded
  append/upsert/dedupe semantics, and replay without staged-load job ownership.

Shared payload, receipt, retryability, `failure_kind`, `error_code`, replay, provenance, and
operator reporting remained common. Multipart details, bulk request shaping, refresh/routing,
column mapping, insert batching, partitioning, and backend tuning remained local.

## P4-M14-01 MongoDB And Loki Destinations

The remaining batch selected MongoDB as the document-store representative and Loki as the
append-only observability sink.

MongoDB pressure points included collection/document identity, insert/replace/upsert mode,
duplicate-key and validation failures, matched/modified/upserted facts, deterministic replay
identity, BSON mapping, write concern, and driver session behavior.

Loki pressure points included tenant/stream/label identity, rate limiting and backpressure,
attempted/accepted/rejected line counts, append-style replay, and avoiding claims of backend-native
deduplication. Label/timestamp mapping, tenant headers, batching, and response parsing remained
local.

Key-value/wide-column/cache destinations, metrics/trace-native payloads, async bulk-load jobs,
destination-specific reconciliation frameworks, and enterprise-managed destinations remained
deferred at that boundary.

## Continuing Value And Supersession

The durable principles preserved from these decisions are:

- flow-local protocol/document mechanics remain in their owning package;
- stable identity excludes credentials and transient sessions;
- provenance preserves the selection and progress facts needed for replay and inspection;
- source content crosses package boundaries as Zephyr-owned artifacts;
- destinations use shared payload, receipt, failure, replay, and operator semantics;
- implementation breadth does not imply broad family, distributed-runtime, or production support.

The package `AGENTS.md` files now carry those active principles and exact retained support sets.
When current code, package matrices, accepted Kernel-P records, or this historical document differ,
this document yields to the current authoritative sources.
