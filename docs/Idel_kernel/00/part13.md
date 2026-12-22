# Zephyr Ideal Kernel Blueprint v1 — Part 13

# Destination / Delivery / Recovery Plane

## 13.1 本批范围

本批定义 Zephyr 理想内核中的 **Destination / Delivery / Recovery Plane**。

Part 12 已经定义 Ingest Execution Plane：Task、Runner、Worker、Queue、ArtifactWriter、DeliveryPayload、Retry、DLQ、Replay、CLI、Observability。
Part 13 继续展开 Ingest 之后最关键的侧面：**结果如何交付，交付失败如何处理，重复交付如何避免，部分成功如何记录，最终如何恢复。**

本批回答：

1. Destination、Delivery、Recovery 三者的边界。
2. Destination interface 应如何设计。
3. DeliveryPayload、DeliveryReceipt、DeliveryReceiptSummary、DeliveryReceiptDetails、PublicDeliveryView 如何分层。
4. filesystem、object store、webhook、Kafka、database、search index、vector DB、fanout、null/test destination 等应如何定位。
5. 为什么 filesystem destination 不等于 production delivery。
6. 为什么 webhook/kafka/db/vector modules 存在不等于 live-ready。
7. 为什么 fanout 不等于 atomic transaction。
8. 为什么 idempotency 不等于 exactly-once。
9. retry、backoff、DLQ、redrive、replay、compensation、partial failure 应如何设计。
10. delivery 如何区分 public output、operator artifact、machine evidence。
11. delivery 如何处理 credential、secret、PII、external service、tenant boundary。
12. delivery 如何与 Ingest、UNS、IT、Core、API/Product 分离。
13. delivery 如何测试、benchmark、observability、maturity、production readiness。

本批不展开：

* Artifact / Evidence / Public Output 总治理。这在 Part 14。
* 全局测试/benchmark authority。这在 Part 15。
* Security / governance / policy 总体系。这在 Part 16。
* 最终端到端总图。这在 Part 17。

---

## 13.2 Destination / Delivery / Recovery Plane 的一句话定义

Destination / Delivery / Recovery Plane 是：

```text id="g67w5h"
Zephyr 中负责把已生成的 public outputs、operator artifacts、machine evidence 或 structured handoff payload，按策略交付到目标系统，并在失败、重复、部分成功、外部服务异常、任务重放等情况下提供幂等、重试、DLQ、replay、compensation 和可审计 receipt 的交付恢复层。
```

它的输入是：

```text id="5fp5tu"
DeliveryPayload
ArtifactRefs
PublicOutputRefs
DestinationPolicy
IdempotencyPolicy
RetryPolicy
RuntimeContext
CredentialRef
```

它的输出是：

```text id="0yb0cr"
DeliveryReceipt
DeliveryAttempt
DeliveryFailure
FanoutReceipt
DLQRecord
ReplayReceipt
CompensationRecord
DeliveryMetrics
```

它的目标不是“把文件写出去”这么简单，而是：

```text id="6h65k0"
让 Zephyr 的每一次外部副作用都有策略、有幂等、有证据、有失败分类、有重试边界、有恢复路径、有 public/operator/internal 三层视图。
```

---

## 13.3 Destination、Delivery、Recovery 的区别

### 13.3.1 Destination

Destination 是目标系统或目标介质。

例如：

```text id="o28uup"
filesystem
S3 / MinIO
webhook
Kafka / Redpanda
SQLite
PostgreSQL
MongoDB
OpenSearch
ClickHouse
Weaviate
Loki
local vector store
remote vector DB
null/test sink
fanout
```

Destination 回答：

```text id="uayxjs"
交付到哪里？
目标系统是什么？
需要什么配置？
需要什么 credential？
支持什么 payload？
支持什么幂等？
支持什么事务？
```

### 13.3.2 Delivery

Delivery 是一次交付动作。

它回答：

```text id="9ys010"
这次要交付什么？
交付到哪个 destination？
交付用什么 idempotency key？
尝试了几次？
成功、失败还是部分成功？
目标系统返回了什么 receipt？
```

### 13.3.3 Recovery

Recovery 是交付失败或不确定后的恢复体系。

它回答：

```text id="25ulyo"
是否可重试？
何时重试？
重试是否会重复副作用？
是否进入 DLQ？
是否可以 redrive？
是否可以 replay？
是否需要 compensation？
是否需要人工处理？
```

---

## 13.4 Plane 边界

### 13.4.1 Destination Plane 不是 Ingest Runner

Ingest Runner 负责组织任务流程。

Destination Plane 负责外部写入语义。

正确关系：

```text id="86x2ln"
Runner
  -> creates DeliveryPayload
  -> DeliveryBoundary
  -> Destination.write()
  -> DeliveryReceipt
```

错误关系：

```text id="nl4rmp"
Runner 内部硬编码每个 destination 的写入细节。
```

### 13.4.2 Destination Plane 不是 UNS / IT

UNS 负责文档结果。
IT 负责结构化记录结果。
Destination 负责把这些结果交出去。

错误：

```text id="0c0cko"
UNS parser 直接写 OpenSearch。
IT reader 直接写 Kafka。
OCR pipeline 直接写 S3。
```

正确：

```text id="s9zb8p"
UNS/IT produce artifacts.
Ingest prepares payload.
Destination writes according to policy.
```

### 13.4.3 Destination Plane 不是 Public API

Destination receipt 是交付证据，不等于 public API response。

尤其：

```text id="it54w0"
DeliveryReceipt.details != PublicDeliveryView
```

### 13.4.4 Destination Plane 不是 exactly-once 魔法层

幂等、checkpoint、receipt、retry 都不自动等于 exactly-once。

Exactly-once 需要：

```text id="sg9j0e"
source checkpoint
task idempotency
delivery idempotency
destination transaction or dedup support
atomic state update
failure recovery tests
```

没有这些，只能说：

```text id="1ssnb7"
at-least-once with idempotency best effort
```

---

## 13.5 当前 Zephyr 地基与理想目标分离

当前可以作为地基的部分：

```text id="w0y971"
1. Destination protocol/source ground。
2. FilesystemDestination local delivery 地基。
3. DeliveryReceipt / shared summary 地基。
4. External-service-gated destinations 的源码面。
5. Fanout destination 源码面。
6. Delivery idempotency / boundary 地基。
7. DLQ / replay / prune 地基。
8. UsageRecord / BatchReport / RunIndex 地基。
```

当前不能宣称：

```text id="w5u0ip"
1. 所有 destination live-ready。
2. 外部服务生产交付已完成。
3. fanout 是 atomic transaction。
4. delivery exactly-once 已完成。
5. compensation 已完成。
6. public delivery schema 已稳定。
7. webhook/Kafka/DB/vector delivery 均经过 live integration。
8. all destinations 有统一幂等。
9. retry/DLQ/redrive 已生产级。
10. production delivery SLO 已证明。
```

理想目标：

```text id="c7f467"
把当前 destination/delivery 地基升级为 destination-typed、receipt-governed、idempotency-aware、retryable、recoverable、observable、production-upgradable 的交付恢复系统。
```

---

## 13.6 Delivery 总架构

理想交付路径：

```text id="uox45u"
FlowResult
  -> ArtifactManifest
  -> DeliveryPayloadBuilder
  -> DeliveryPolicyResolver
  -> IdempotencyKeyBuilder
  -> DeliveryBoundary
  -> Destination.write()
  -> DeliveryReceipt
  -> DeliveryReport
  -> RunIndex / BatchReport / PublicView
```

失败路径：

```text id="vgxj6g"
Delivery failure
  -> classify
  -> retry decision
  -> retry/backoff
  -> exhausted?
  -> DLQ
  -> redrive/replay
  -> compensation if applicable
```

Fanout 路径：

```text id="zet0uw"
DeliveryPayload
  -> FanoutDestination
  -> child destinations
  -> child receipts
  -> aggregate FanoutReceipt
```

---

## 13.7 DeliveryPayload

### 13.7.1 定义

DeliveryPayload 是交付请求的规范对象。

它不应该内嵌大文件内容，而应引用 artifacts。

```text id="4bng7h"
DeliveryPayload:
  schema_version
  payload_id
  run_id
  task_id
  flow_kind
  destination_id
  artifact_refs
  public_output_refs
  evidence_refs optional
  payload_manifest_ref
  idempotency_key
  delivery_policy
  visibility_policy
  created_at
```

### 13.7.2 artifact_refs

```text id="11xoqv"
elements.jsonl
document_tree.json
records.jsonl
checkpoint.json
document.md
document.html
table.html
chunks.jsonl
embeddings.jsonl
vector_payload.jsonl
```

### 13.7.3 public_output_refs

Only public-safe refs.

```text id="rwrv2m"
PublicElementV1
PublicChunkV1
PublicDocumentView
PublicSyncView
public derived export
```

### 13.7.4 evidence_refs

Evidence refs may be included only for internal/operator destinations.

```text id="6lvqfy"
route_decision
parser_report
ocr_report
vlm_report
postprocess_report
delivery_debug
```

### 13.7.5 Payload visibility

```text id="d536a3"
public
operator
internal
evidence_only
```

A destination must not receive artifacts outside its allowed visibility.

---

## 13.8 DeliveryPolicy

### 13.8.1 DeliveryPolicy fields

```text id="k2m82n"
DeliveryPolicy:
  destination_kind
  delivery_mode
  idempotency_required
  retry_policy
  timeout_policy
  fanout_policy
  transaction_policy
  visibility_filter
  payload_selection
  public_receipt_required
  diagnostics_level
```

### 13.8.2 delivery_mode

```text id="83c5n2"
write_artifacts
send_notification
index_documents
write_records
write_vectors
append_log
fanout
dry_run
```

### 13.8.3 visibility_filter

```text id="r0tscz"
public_only
operator_allowed
internal_allowed
evidence_allowed
```

### 13.8.4 payload_selection

```text id="6hdhxx"
all_artifacts
public_outputs_only
records_only
documents_only
chunks_only
vectors_only
reports_only
custom
```

---

## 13.9 DestinationSpec

Each destination must have a spec.

```text id="7fwg0g"
DestinationSpec:
  schema_version
  destination_id
  destination_kind
  config_schema
  secret_fields
  supported_payloads
  supported_delivery_modes
  supports_idempotency
  supports_transactions
  supports_partial_success
  supports_replay
  supports_compensation
  max_payload_size
  visibility_support
```

### 13.9.1 supported_payloads

```text id="84li6s"
artifact_bundle
document_outputs
structured_records
checkpoint
chunks
embeddings
vector_payload
logs
metrics
```

### 13.9.2 supported_delivery_modes

```text id="6abx80"
overwrite
append
upsert
merge
send
index
delete
dry_run
```

### 13.9.3 secret_fields

Destination config may contain secrets. They must be credential refs, not raw values.

---

## 13.10 Destination Interface

Ideal interface:

```text id="ezpj05"
Destination:
  destination_id
  destination_kind
  validate_config(config) -> ValidationResult
  check(config, credential_ref) -> DestinationCheckResult
  describe_capability() -> DestinationCapability
  write(payload, context) -> DeliveryReceipt
```

### 13.10.1 validate_config

Local validation only.

### 13.10.2 check

May connect to external system.

Should not write data.

### 13.10.3 describe_capability

Declares:

```text id="x8l9r3"
payload support
idempotency support
transaction support
partial success support
max size
external service
```

### 13.10.4 write

Performs side effect.

Must return DeliveryReceipt.

---

## 13.11 DeliveryReceipt

### 13.11.1 Receipt 的定位

DeliveryReceipt is machine/operator evidence of delivery.

It is not automatically public API.

### 13.11.2 Ideal structure

```text id="l7d7mb"
DeliveryReceipt:
  schema_version
  receipt_id
  delivery_id
  run_id
  task_id
  destination_id
  destination_kind
  status
  idempotency_key
  attempts
  shared_summary
  details
  artifact_refs
  warnings
  errors
  created_at
```

### 13.11.3 status

```text id="1c1sqe"
success
partial_success
failed
skipped
dry_run
idempotent_replay
unknown
```

### 13.11.4 shared_summary

Stable cross-destination summary.

```text id="ss96c0"
DeliveryReceiptSummary:
  destination_kind
  status
  items_attempted
  items_succeeded
  items_failed
  bytes_written
  external_refs
  public_message
```

### 13.11.5 details

Destination-specific diagnostics.

Examples:

```text id="6339yp"
HTTP response code
Kafka topic/partition/offset
S3 object key/version
OpenSearch index/id
Weaviate class/id
Filesystem path
SQL row count
```

Important:

```text id="9hqg06"
details is not public stable schema.
```

### 13.11.6 PublicDeliveryView

If exposed:

```text id="wnlsvq"
PublicDeliveryView:
  status
  destination_kind
  items_succeeded
  items_failed
  public_message
  public_artifact_refs
```

No raw details by default.

---

## 13.12 DeliveryAttempt

Each attempt should be tracked.

```text id="50ylng"
DeliveryAttempt:
  attempt_id
  delivery_id
  attempt_number
  started_at
  completed_at
  status
  error_code optional
  retryable
  latency_ms
  destination_response_summary
```

Attempt history supports:

```text id="q7x9fe"
debug
retry
DLQ
replay
SLO
incident analysis
```

---

## 13.13 Idempotency

### 13.13.1 Why idempotency matters

Delivery is side-effecting.

If task retries after partial failure, Zephyr may accidentally:

```text id="tdgdje"
write same file twice
send same webhook twice
append duplicate Kafka events
insert duplicate DB rows
index duplicate documents
write duplicate vectors
```

### 13.13.2 IdempotencyKey

Ideal idempotency key:

```text id="ksowzb"
IdempotencyKey:
  destination_id
  delivery_mode
  run_or_task_stable_id
  source_artifact_hash
  route_decision_hash
  payload_hash
  output_policy_hash
```

### 13.13.3 Key rules

```text id="d2ep9g"
1. Same logical delivery should have same key.
2. Different payload should have different key.
3. Key should not include secret/PII.
4. Key should be deterministic.
5. Key should be stored with receipt.
```

### 13.13.4 IdempotencyStore

```text id="pwfwga"
IdempotencyStore:
  get(key)
  put_started(key, delivery_id)
  put_success(key, receipt)
  put_failed(key, failure)
  compare_payload_hash(key, payload_hash)
```

### 13.13.5 Idempotency behavior

If same key and same payload already succeeded:

```text id="f7j9gu"
return previous receipt
status = idempotent_replay
```

If same key but different payload:

```text id="58sc8j"
fail with idempotency_conflict
```

### 13.13.6 Idempotency is not exactly-once

Idempotency can prevent duplicate side effects only when destination supports stable keys or Zephyr can check prior receipts.

It does not alone prove:

```text id="i1mtvj"
exactly-once
atomicity
no duplicates under all failures
```

---

## 13.14 Retry / Backoff for Delivery

### 13.14.1 Retryable delivery failures

```text id="xxm2sf"
network timeout
HTTP 429
HTTP 5xx
temporary broker unavailable
database connection reset
object store transient error
rate limit
destination timeout
```

### 13.14.2 Non-retryable failures

```text id="lp157n"
invalid destination config
credential invalid
permission denied
payload schema invalid
payload too large
unsupported payload type
idempotency conflict
security policy denied
```

### 13.14.3 RetryPolicy

```text id="o2258t"
RetryPolicy:
  max_attempts
  backoff_kind
  initial_delay
  max_delay
  jitter
  retryable_error_codes
  non_retryable_error_codes
```

### 13.14.4 RetryDecision

```text id="am1v54"
RetryDecision:
  should_retry
  reason
  next_attempt_at
  attempts_used
  max_attempts
  move_to_dlq
```

### 13.14.5 Retry evidence

Every retry writes:

```text id="ra4cb9"
attempt history
last error
backoff
next attempt
```

---

## 13.15 DLQ for Delivery

### 13.15.1 DLQ purpose

Delivery DLQ stores deliveries that cannot be completed after retries or due to non-retryable failure.

### 13.15.2 DeliveryDLQRecord

```text id="nrdb51"
DeliveryDLQRecord:
  dlq_id
  delivery_id
  task_id
  run_id
  destination_id
  payload_ref
  failure_kind
  error_code
  attempts
  last_error
  replayable
  created_at
```

### 13.15.3 DLQ actions

```text id="j56dtf"
inspect
redrive
replay
mark_resolved
prune
export
```

### 13.15.4 DLQ is not garbage

DLQ is part of recovery design.

It should support:

```text id="elqmv5"
operator diagnosis
manual repair
safe replay
failure pattern analysis
```

---

## 13.16 Redrive and Replay

### 13.16.1 Redrive

Redrive means taking a DLQ delivery and attempting again.

```text id="ej509c"
DLQRecord
  -> redrive policy
  -> new DeliveryAttempt
```

### 13.16.2 Replay

Replay may mean regenerating or reusing artifacts.

Modes:

```text id="5oaocb"
delivery_only_replay
task_replay
artifact_replay
route_replay
```

### 13.16.3 Delivery-only replay

Use existing artifacts and payload.

```text id="ak2z0a"
same payload
same destination
same idempotency key or new key depending policy
```

### 13.16.4 Task replay

Re-run UNS/IT flow and produce new artifacts.

Requires:

```text id="op4ajj"
source artifact still available
same provider versions or recorded difference
same route or new route
```

### 13.16.5 ReplayReceipt

```text id="q3qbjn"
ReplayReceipt:
  replay_id
  original_delivery_id
  original_run_id
  replay_mode
  new_delivery_id
  status
  changed_inputs
  warnings
```

---

## 13.17 Compensation

### 13.17.1 Compensation 的定位

Compensation is an attempt to undo or neutralize a previous side effect.

It is not guaranteed rollback.

### 13.17.2 When needed

```text id="allkp4"
fanout partial success
destination wrote wrong payload
duplicate external write
task cancellation after partial delivery
manual rollback request
```

### 13.17.3 CompensationPlan

```text id="sxm2pg"
CompensationPlan:
  original_delivery_id
  destination_id
  compensation_action
  target_external_refs
  risk
  requires_manual_approval
```

### 13.17.4 Compensation actions

```text id="5k90bo"
delete object
delete indexed documents
write tombstone
send compensating event
mark superseded
manual action only
```

### 13.17.5 Compensation limits

Not all destinations support compensation.

Example:

```text id="37rngk"
Webhook sent to third party cannot truly be undone.
Kafka event cannot be erased from consumer memory.
```

Compensation must be explicit, not assumed.

---

## 13.18 Transaction Semantics

### 13.18.1 TransactionPolicy

```text id="e7g9a0"
TransactionPolicy:
  none
  destination_native
  two_phase_like future
  best_effort_with_compensation
```

### 13.18.2 destination_native

Some destinations support transaction-like behavior:

```text id="efyrwz"
SQL transaction
object store conditional write
search index bulk partial response
Kafka transaction
```

But semantics differ per destination.

### 13.18.3 No universal transaction

Zephyr cannot guarantee one transaction across:

```text id="qid5dt"
filesystem
webhook
Kafka
OpenSearch
S3
vector DB
```

without a dedicated transaction protocol.

### 13.18.4 Best-effort with compensation

Default for multi-destination fanout.

---

## 13.19 Fanout Destination

### 13.19.1 Fanout definition

Fanout delivers one payload to multiple child destinations.

```text id="1mni1a"
FanoutDestination:
  children = [filesystem, s3, opensearch, webhook]
```

### 13.19.2 Fanout modes

```text id="t5oi0s"
best_effort
fail_fast
continue_on_error
ordered
parallel
transactional future
```

### 13.19.3 FanoutReceipt

```text id="46j2hb"
FanoutReceipt:
  fanout_id
  status
  child_receipts
  aggregate_summary
  partial_failures
  compensation_plan optional
```

### 13.19.4 Fanout statuses

```text id="top2i5"
success
partial_success
failed
compensation_required
```

### 13.19.5 Fanout overclaim

Do not claim:

```text id="q9fohm"
fanout success semantics are atomic
```

unless actual transaction protocol exists.

---

## 13.20 Filesystem Destination

### 13.20.1定位

FilesystemDestination is local/operator baseline.

It is essential for:

```text id="uuwj1x"
local development
acceptance tests
artifact inspection
operator workflows
golden output validation
```

### 13.20.2 Supported modes

```text id="0euptt"
write_bundle
write_public_outputs
write_artifacts
copy_manifest
```

### 13.20.3 Idempotency

Possible via:

```text id="bu0l72"
stable output path
payload hash
overwrite policy
skip_existing policy
force policy
```

### 13.20.4 Risks

```text id="fsn0ma"
path traversal
overwrite accidental
partial write
disk full
permission denied
```

### 13.20.5 Production boundary

Filesystem destination is not automatically production.

Production use requires:

```text id="p2ckmu"
durable storage
atomic writes
permissions
retention
monitoring
backup
```

---

## 13.21 Object Store Destination：S3 / MinIO

### 13.21.1定位

Object store destination is durable artifact delivery candidate.

### 13.21.2 Payloads

```text id="09rdu8"
artifact bundle
public outputs
large derived exports
table/image assets
manifest
```

### 13.21.3 Idempotency

```text id="mix335"
object key from idempotency key
conditional put
versioned object
etag verification
```

### 13.21.4 Receipt details

```text id="o0sbot"
bucket
key
version_id
etag
bytes_written
```

### 13.21.5 Failure modes

```text id="fr0r3m"
access_denied
bucket_missing
object_conflict
network_timeout
quota_exceeded
```

---

## 13.22 Webhook Destination

### 13.22.1定位

Webhook destination sends notification or payload to external HTTP endpoint.

### 13.22.2 Payload policy

Webhook should usually send:

```text id="bqgebd"
public summary
artifact refs
signed URLs optional
status
not full internal evidence
```

### 13.22.3 Idempotency

Use headers:

```text id="7u9h1t"
Idempotency-Key
Event-Id
Run-Id
Task-Id
Payload-Hash
```

### 13.22.4 Security

```text id="jtckr0"
HTTPS required
URL allowlist
timeout
retry limit
signature header
secret via CredentialRef
no raw credentials in body
```

### 13.22.5 Failure modes

```text id="10xn4l"
HTTP 4xx
HTTP 5xx
timeout
TLS failure
DNS failure
payload too large
```

### 13.22.6 4xx vs 5xx

```text id="g9oroc"
4xx usually non-retryable except 429.
5xx usually retryable.
```

---

## 13.23 Kafka / Redpanda Destination

### 13.23.1定位

Kafka destination emits events or records.

### 13.23.2 Payloads

```text id="p9y79i"
record envelopes
delivery events
artifact manifest refs
public job events
vector handoff events
```

### 13.23.3 Keying

```text id="cdxq00"
message key = task_id / document_id / record_id / idempotency key
```

### 13.23.4 Receipt details

```text id="0qtvl6"
topic
partition
offset
timestamp
producer_id optional
```

### 13.23.5 Ordering

Ordering only within partition/key policy.

Do not claim global ordering.

### 13.23.6 Exactly-once boundary

Kafka transactions may support stronger semantics in specific setups, but Zephyr must not claim exactly-once unless producer, consumer, checkpoint, destination, and recovery tests prove it.

---

## 13.24 Database Destinations

Database destination families:

```text id="dq3xk6"
SQLite
PostgreSQL future
ClickHouse
MongoDB
```

### 13.24.1 SQLite Destination

Use case:

```text id="ygjr1w"
local operator
local structured artifacts
testable destination
```

Not production distributed DB.

### 13.24.2 PostgreSQL Destination

Future production candidate.

Needs:

```text id="0u4554"
schema management
transaction
upsert
migration
credential
connection pool
```

### 13.24.3 ClickHouse Destination

Use case:

```text id="mxcqj9"
analytics events
large append-only records
metrics/log-like output
```

Caution:

```text id="9gmb4g"
mutations/upsert/delete semantics differ from OLTP DBs
```

### 13.24.4 MongoDB Destination

Use case:

```text id="bqa7ck"
document-like JSON records
artifact metadata
flexible schemas
```

Needs:

```text id="a6zfc0"
primary key/upsert policy
schema drift policy
index policy
```

### 13.24.5 DB Receipt

```text id="jtf0a7"
rows_attempted
rows_inserted
rows_updated
rows_failed
transaction_id optional
table/collection
```

---

## 13.25 Search Index Destination：OpenSearch

### 13.25.1定位

OpenSearch destination indexes document chunks, records, or public search documents.

### 13.25.2 Payloads

```text id="6q099d"
chunks
public elements
record projections
document summaries
metadata
```

### 13.25.3 Idempotency

```text id="qjr12t"
document_id as deterministic index id
chunk_id as deterministic index id
```

### 13.25.4 Receipt details

```text id="h6oigf"
index
document_ids
bulk_response
failed_items
```

### 13.25.5 Failure modes

```text id="pm9796"
index_missing
mapping_conflict
bulk_partial_failure
auth_failed
cluster_unavailable
```

### 13.25.6 Mapping policy

OpenSearch mapping drift must be handled explicitly.

---

## 13.26 Vector Destination：Weaviate / local_vector / remote_vector

### 13.26.1定位

Vector destination writes vectors to vector DB or local vector store.

### 13.26.2 Input

```text id="cid85t"
vector_payload.jsonl
embedding vectors
chunk refs
metadata
```

### 13.26.3 Not embedding provider

Vector destination does not compute embeddings.

EmbeddingProvider computes embeddings.
Vector destination writes them.

### 13.26.4 Idempotency

```text id="h5vhxi"
vector object id = chunk_id / embedding_id / idempotency key
```

### 13.26.5 Receipt details

```text id="9109t8"
collection/class
object_ids
vectors_written
failed_items
```

### 13.26.6 Failure modes

```text id="je03ed"
dimension_mismatch
schema_missing
auth_failed
partial_bulk_failure
vector_db_unavailable
```

### 13.26.7 Vector overclaim

```text id="bjl8xt"
vector_payload exists != vector DB runtime
vector destination exists != RAG product ready
```

---

## 13.27 Loki / Log Destination

### 13.27.1定位

Loki destination is for logs/events, not document storage.

### 13.27.2 Payloads

```text id="dxrg2r"
run events
operator logs
metrics-like logs
delivery events
```

### 13.27.3 Boundaries

Do not send:

```text id="5xhyel"
raw credentials
full sensitive documents
raw provider responses
```

---

## 13.28 Null / Test Destination

### 13.28.1定位

Null/Test destination is needed for tests.

It simulates:

```text id="g4eixa"
success
failure
partial success
timeout
retryable error
non-retryable error
```

### 13.28.2 Purpose

```text id="sgu0ee"
delivery boundary tests
retry tests
DLQ tests
fanout tests
idempotency tests
```

### 13.28.3 Not production

Null destination is never production delivery.

---

## 13.29 Public vs Operator vs Internal Delivery

Destination payload must be filtered.

### 13.29.1 Public delivery

Can include:

```text id="42z9h8"
public elements
public chunks
document.md public
document.html public
public job summary
public artifact refs
```

Must not include:

```text id="il89aj"
raw OCR report
raw VLM response
provider prompt
internal path
credential ref if sensitive
permission snapshot
```

### 13.29.2 Operator delivery

Can include:

```text id="4047rf"
run_meta
batch_report
warnings
artifact manifest
sanitized evidence refs
```

### 13.29.3 Internal delivery

Can include:

```text id="19u9sg"
machine evidence
debug reports
raw provider output if policy allows
```

But still no raw secrets.

---

## 13.30 Delivery Receipt Views

### 13.30.1 Machine receipt

Full DeliveryReceipt.

### 13.30.2 Operator receipt

Sanitized but detailed enough for debugging.

### 13.30.3 Public receipt

Minimal:

```text id="7kotad"
status
destination kind
items delivered
warnings
public artifact refs
```

### 13.30.4 Why views matter

Without views, Zephyr risks leaking:

```text id="l1u5k7"
internal paths
HTTP response bodies
provider details
object keys with sensitive names
```

---

## 13.31 Delivery and ArtifactManifest

Every delivery should reference manifest entries.

```text id="53svjo"
DeliveryReceipt:
  delivered_artifact_refs
  skipped_artifact_refs
  failed_artifact_refs
```

Delivery should not write unregistered artifacts.

---

## 13.32 Delivery and RunIndex

Delivery updates RunIndex:

```text id="5587xw"
run_id -> delivery receipt
task_id -> delivery status
destination_id -> delivered runs
artifact_id -> delivered destinations
```

Local RunIndex can be file/SQLite.
Production RunIndex requires metadata store.

---

## 13.33 Delivery Observability

Events:

```text id="op9mps"
delivery_started
delivery_attempt_started
delivery_attempt_succeeded
delivery_attempt_failed
delivery_retry_scheduled
delivery_dlq_written
delivery_replayed
delivery_compensation_started
delivery_compensation_completed
fanout_started
fanout_child_completed
fanout_completed
```

Metrics:

```text id="ssg7wj"
delivery_attempts_total
delivery_success_total
delivery_failure_total
delivery_partial_success_total
delivery_latency_ms
delivery_bytes_written
delivery_items_written
delivery_retry_total
delivery_dlq_total
delivery_idempotency_hit_total
fanout_partial_failure_total
```

Logs should include:

```text id="rb61vq"
run_id
task_id
delivery_id
destination_id
attempt
status
error_code
```

---

## 13.34 Delivery Health Checks

Destination health checks:

```text id="at1vvp"
filesystem writable
object store reachable
webhook reachable optional
Kafka broker reachable
database connection ok
OpenSearch cluster reachable
vector DB schema ok
credentials valid
```

Health check should not write data unless explicitly configured.

---

## 13.35 Delivery Security

### 13.35.1 CredentialRef only

Destination receives credentials via resolver.

Do not store raw credentials in:

```text id="nj9oxm"
DeliveryPayload
DeliveryReceipt
RunMeta
BatchReport
QueueMessage
DLQRecord
```

### 13.35.2 Destination allowlist

External destinations should require allowlist or explicit policy.

### 13.35.3 Payload filtering

Before delivery:

```text id="ejtuyv"
filter by visibility
redact secrets
drop internal evidence if public destination
```

### 13.35.4 Webhook signing

Webhook payloads should support signature.

### 13.35.5 Object path safety

Object keys and filesystem paths must be normalized.

### 13.35.6 PII policy

Public destinations may need PII scan/redaction.

---

## 13.36 Delivery Failure Taxonomy

```text id="mdmgxc"
destination_config_invalid
destination_check_failed
credential_missing
credential_invalid
permission_denied
payload_invalid
payload_too_large
unsupported_payload
idempotency_conflict
network_timeout
rate_limited
external_service_unavailable
partial_bulk_failure
transaction_failed
compensation_failed
receipt_invalid
unknown_delivery_state
```

Each failure includes:

```text id="jprzu2"
error_code
destination_id
delivery_id
attempt_id
retryable
public_message
operator_detail
fallback
```

---

## 13.37 Unknown Delivery State

Unknown state is important.

Example:

```text id="o5hvw2"
request timed out after destination may have written.
```

In this case:

```text id="hmnhgz"
status = unknown
idempotency key required before retry
destination lookup may be needed
manual review may be needed
```

Do not blindly retry unknown side effect without idempotency.

---

## 13.38 Delivery Testing Matrix

### 13.38.1 Interface tests

```text id="mlme21"
validate_config
check
describe_capability
write
receipt schema
failure schema
```

### 13.38.2 Filesystem tests

```text id="8b22uj"
write success
overwrite policy
skip existing
disk/path error
atomic temp write
```

### 13.38.3 Webhook tests

```text id="aiv7bn"
HTTP 200
HTTP 429 retry
HTTP 500 retry
HTTP 400 no retry
timeout unknown state
signature header
```

### 13.38.4 Kafka tests

```text id="94sj7n"
topic missing
broker unavailable
message key
offset receipt
partial failure
```

### 13.38.5 DB tests

```text id="ccy0sj"
insert
upsert
conflict
transaction rollback
partial write
schema mismatch
```

### 13.38.6 Search/vector tests

```text id="dlcdsd"
bulk success
bulk partial failure
mapping/dimension mismatch
idempotent object id
```

### 13.38.7 Fanout tests

```text id="e5o1zc"
all success
one child fails
fail fast
continue on error
partial receipt
compensation required
```

### 13.38.8 Idempotency tests

```text id="lsihe3"
same key same payload returns previous receipt
same key different payload errors
retry after timeout
duplicate delivery avoided where possible
```

### 13.38.9 DLQ/replay tests

```text id="n8wp27"
retry exhausted -> DLQ
redrive success
replay with same payload
replay with changed policy
prune
```

### 13.38.10 Anti-overclaim tests

Fail if docs/registry claim:

```text id="z9bhoq"
filesystem -> production delivery
idempotency -> exactly-once
fanout -> atomic transaction
DeliveryReceipt.details -> public schema
destination module -> live-ready
```

---

## 13.39 Delivery Benchmark Matrix

### 13.39.1 Local benchmark

```text id="ses6c2"
filesystem write latency
artifact bundle size
manifest write overhead
```

### 13.39.2 External benchmark

```text id="ayl303"
webhook latency
object store throughput
Kafka produce throughput
OpenSearch bulk latency
vector DB write latency
```

### 13.39.3 Recovery benchmark

```text id="n4yi5c"
retry success rate
DLQ rate
redrive time
idempotency hit rate
unknown-state resolution time
```

### 13.39.4 Fanout benchmark

```text id="lva9hp"
child latency distribution
partial failure rate
aggregate completion time
```

---

## 13.40 Delivery Maturity Levels

Each destination matures independently.

```text id="hkg64z"
L0 not present
L1 contract/planned
L2 module exists
L3 source implementation observed
L4 local behavior proven
L5 golden receipt proven
L6 integration benchmark proven
L7 operator supported
L8 production candidate
L9 production supported
```

Examples:

```text id="0bhm69"
FilesystemDestination:
  can reach L4/L7 early.

WebhookDestination:
  module exists L2
  mock server test L4
  retry/DLQ benchmark L6
  production with auth/SLO L9

KafkaDestination:
  source implementation L3
  local broker integration L4/L5
  production exactly-once only with explicit transaction proof

FanoutDestination:
  best-effort fanout may be L4
  atomic fanout is L0/L1 unless transaction protocol exists
```

---

## 13.41 Production Delivery Readiness Gates

### 13.41.1 Local behavior gate

Requires:

```text id="b9bqzc"
write succeeds in fixture
receipt validates
artifact refs match
failure case tested
```

### 13.41.2 Integration gate

Requires:

```text id="gmskyl"
real or mock external service
retryable failure
non-retryable failure
idempotency behavior
receipt detail validation
```

### 13.41.3 Operator gate

Requires:

```text id="13zllc"
CLI command
inspect receipt
replay DLQ
clear error messages
```

### 13.41.4 Production candidate gate

Requires:

```text id="g0yfqo"
secret handling
network policy
timeouts
retry/backoff
DLQ
observability
rate limit
idempotency
load test
failure injection
```

### 13.41.5 Production supported gate

Requires:

```text id="pyjsn1"
SLO
monitoring
alerts
runbook
rollback/compensation
security review
tenant isolation
long-running reliability
disaster recovery
```

---

## 13.42 Destination Module Layout

Ideal module layout:

```text id="rvu7s9"
zephyr_ingest/destinations/
  __init__.py
  base.py
  models.py
  policy.py
  receipt.py
  idempotency.py
  retry.py
  delivery_boundary.py
  filesystem.py
  object_store.py
  webhook.py
  kafka.py
  sqlite.py
  postgres.py
  mongodb.py
  opensearch.py
  clickhouse.py
  vector.py
  loki.py
  fanout.py
  null.py
  registry.py
  health.py
```

### 13.42.1 base.py

Destination protocol.

### 13.42.2 models.py

DeliveryPayload, DeliveryReceipt, DeliveryAttempt.

### 13.42.3 policy.py

DeliveryPolicy.

### 13.42.4 receipt.py

Receipt normalization and public/operator view.

### 13.42.5 delivery_boundary.py

Retry, timeout, idempotency wrapper.

### 13.42.6 registry.py

Destination registry and capability map.

---

## 13.43 Destination Registry

```text id="zap5xj"
DestinationRegistryEntry:
  destination_kind
  module
  supported_payloads
  supports_idempotency
  supports_transactions
  supports_partial_success
  requires_network
  requires_credentials
  maturity
  test_status
  production_status
  forbidden_overclaims
```

Example:

```text id="7446to"
filesystem:
  supports_idempotency = local_path_policy
  supports_transactions = false or atomic rename only
  maturity = local/operator

webhook:
  supports_idempotency = via header if receiver honors it
  supports_transactions = false
  maturity = external-service-gated

fanout:
  supports_partial_success = true
  supports_transactions = false unless explicit future protocol
```

---

## 13.44 Destination / Delivery / Recovery Plane 验收标准

This plane reaches ideal baseline when:

```text id="vwn306"
1. Destination interface exists.
2. DestinationSpec exists.
3. DeliveryPayload exists.
4. DeliveryPolicy exists.
5. DeliveryReceipt exists.
6. DeliveryReceiptSummary and details are separated.
7. PublicDeliveryView is separated from machine receipt.
8. DeliveryAttempt exists.
9. IdempotencyKey and IdempotencyStore exist.
10. RetryPolicy and RetryDecision exist.
11. Delivery DLQ exists.
12. Redrive/replay exists.
13. CompensationPlan exists where applicable.
14. FanoutReceipt exists.
15. Filesystem destination is local/operator baseline.
16. External-service destinations are gated.
17. Destination registry tracks maturity.
18. Unknown delivery state is modeled.
19. Receipt artifacts are manifest-linked.
20. RunIndex links delivery status.
21. Observability events and metrics exist.
22. CredentialRef-only rule is enforced.
23. Visibility filtering is enforced.
24. Public/operator/internal receipt views are separate.
25. Tests cover success/failure/retry/DLQ/fanout/idempotency.
26. Production readiness is separately gated.
27. Anti-overclaim tests prevent exactly-once/atomic/public-schema inflation.
```

---

## 13.45 Part 13 结论

Destination / Delivery / Recovery Plane 是 Zephyr 从“本地生成结果”走向“可靠交付系统”的关键层。

它的核心不是：

```text id="ybppgt"
把文件写到某个目录
```

也不是：

```text id="g4i4i2"
调用一个 webhook
```

而是：

```text id="m7q863"
让每一次外部副作用都有 payload、policy、idempotency、attempt、receipt、retry、DLQ、replay、compensation、observability 和 public/operator/internal 视图。
```

关键边界：

```text id="y6quuj"
Destination module exists != live-ready
Filesystem destination != production delivery
Idempotency != exactly-once
Fanout != atomic transaction
DeliveryReceipt.details != public schema
Vector destination != embedding provider
Webhook sent != recoverable side effect
Kafka write != global ordering
```

最终理想形态：

```text id="6o4k0s"
FlowResult / ArtifactManifest
  -> DeliveryPayload
  -> DestinationPolicy
  -> IdempotencyKey
  -> DeliveryBoundary
  -> Destination.write
  -> DeliveryReceipt
  -> Retry / DLQ / Replay / Compensation
  -> RunIndex / BatchReport / PublicDeliveryView
```

一句话：

```text id="03iqt8"
Ingest 让任务跑起来；
Destination / Delivery / Recovery Plane 让任务结果可靠地离开 Zephyr，并且在失败后还能被解释、重试、追踪和恢复。
```

[Part 13 完]
下一批：Part 14 — Artifact / Evidence / Public Output Plane
