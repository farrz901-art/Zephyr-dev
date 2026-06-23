# Zephyr Ideal Kernel Blueprint v1 — Part 11

# IT Structured Sync Runtime：完整结构化同步内核

## 11.1 本批范围

本批定义 Zephyr 理想内核中的 **IT Structured Sync Runtime Plane**。

前面几批已经覆盖：

```text id="fp7t8o"
Part 03:
  Source Acquisition Plane：UNS 与 IT 双 Source 体系

Part 04:
  Route / Capability Plane：调度大脑

Part 05-10:
  UNS 文档智能流、OCR/Layout、VLM、Postprocess、Derived Export
```

Part 11 转入 Zephyr 的第二条主流：**IT Structured Sync Runtime**。

IT 流解决的问题不是“解析文档”，而是：

```text id="erq8c2"
从结构化数据源中发现 schema、读取 records、维护 state/checkpoint、支持 full refresh / incremental、处理 schema drift、支持 resume、投影成下游 artifacts，并将结构化数据交给 ingest / destination / RAG handoff。
```

本批回答：

1. Zephyr IT Structured Sync Runtime 的理想定义。
2. IT Runtime 与 UNS Runtime、Source Acquisition、Ingest、Destination 的边界。
3. 为什么 Zephyr 应吸收 Airbyte-like protocol，但不能变成 Airbyte 复刻。
4. `spec / check / discover / catalog / configured catalog / read / state / checkpoint / resume / projection / handoff` 的完整分层。
5. Record、State、Log、Trace、Catalog、Stream、Schema、Cursor、Checkpoint 应如何建模。
6. Full refresh、incremental、append、dedup、snapshot-then-incremental、CDC-like future 的语义。
7. Local JSON、Airbyte-message JSON、HTTP cursor、PostgreSQL、MySQL、SQLite、ClickHouse、MongoDB、Kafka、S3 CSV/NDJSON 等 source families 如何进入 IT。
8. Schema drift、delete/tombstone、duplicate/lost record、cursor invalid、checkpoint corruption 如何处理。
9. IT Projection 如何把 structured records 投影成文本、chunks、vector handoff，但不冒充 UNS 文档解析。
10. IT Sync Runtime 如何生成 artifacts、evidence、quality report、operator report。
11. IT 当前源码地基和理想目标之间的差距。
12. IT Runtime 的测试、benchmark、maturity、production readiness 标准。

本批不展开：

* Destination delivery 的具体实现。这在 Part 13。
* Ingest runner / worker / queue 的完整执行形态。这在 Part 12。
* 全局 benchmark authority。这在 Part 15。
* Security/governance 全局策略。这在 Part 16。
* API/Product surface。这在后续 Part。

---

## 11.2 IT Structured Sync Runtime 的一句话定义

IT Structured Sync Runtime 是：

```text id="wscl1f"
Zephyr 中负责从结构化数据源发现 streams/schema、读取 records、维护 state/checkpoint、支持 sync mode、处理 schema drift、生成 structured artifacts，并向 ingest/destination/RAG handoff 交付结构化数据的运行层。
```

它的核心输入是：

```text id="5ugzyt"
StructuredSourceSpec
ConnectorConfig
Catalog
ConfiguredCatalog
State
RuntimePolicy
```

它的核心输出是：

```text id="4n8klg"
ItReadResult
RecordEnvelope
StateCheckpoint
Logs
Traces
StructuredArtifacts
ProjectionArtifacts
SyncQualityReport
```

IT 的目标不是单次读取 JSON，而是形成完整结构化同步内核：

```text id="2umhuh"
spec
  -> check
  -> discover
  -> configured catalog
  -> read
  -> state/checkpoint
  -> resume
  -> projection/handoff
  -> ingest/destination
```

---

## 11.3 IT Runtime 不是什么

### 11.3.1 IT Runtime 不是 UNS

IT 不负责：

```text id="9cyrta"
PDF OCR
DOCX parsing
HTML document reconstruction
image description
DocTree
table-to-HTML from document layout
Markdown render
OCR/VLM postprocess
```

这些属于 UNS / OCR / VLM / Postprocess / Export。

IT 可以处理 CSV、XLSX、JSON、HTML table 等结构化形态，但前提是 task intent 是 record sync，而不是 document parsing。

### 11.3.2 IT Runtime 不是 Source Acquisition

Source Acquisition 负责：

```text id="k8ek8v"
连接信息
credential ref
source identity
materialization
basic discovery candidate
source artifact
```

IT Runtime 负责：

```text id="6xdqed"
structured protocol lifecycle
spec/check/discover/read/state/checkpoint/resume
```

例如：

```text id="752yqq"
HTTP API source acquisition:
  知道 endpoint 和 credential ref。

IT HTTP cursor runtime:
  知道如何分页、解析 records、推进 cursor、生成 checkpoint。
```

### 11.3.3 IT Runtime 不是 Ingest

IT Runtime 不应该：

```text id="pyci4l"
claim queue
ack task
write DLQ
deliver destination
run worker loop
own retry queue
```

它只执行 structured read/sync，并产出结果。Ingest 负责组织任务、artifact、delivery、retry、DLQ、worker。

### 11.3.4 IT Runtime 不是 Destination

IT Runtime 可以准备 records 和 state，但不负责最终写入外部系统。

Destination Plane 负责：

```text id="7v4p9e"
filesystem
database write
Kafka write
OpenSearch write
ClickHouse write
S3 write
vector DB write
```

IT Runtime 可以提供 destination handoff payload，但不等于 destination writer。

### 11.3.5 IT Runtime 不是 Airbyte 克隆

Zephyr 可以借鉴 Airbyte-like primitives：

```text id="b710sq"
spec
check
discover
catalog
configured catalog
read
record
state
log
trace
```

但 Zephyr 目标不同：

```text id="3efz09"
Zephyr 同时有 UNS document intelligence。
Zephyr 的 IT records 可以投影成 DocTree/chunks/RAG context。
Zephyr 的 ingest/artifact/evidence/destination 层与 IT 分离。
Zephyr 不需要一开始实现 connector marketplace。
Zephyr 不应该复制 Airbyte platform complexity。
```

---

## 11.4 当前 Zephyr IT 地基与理想目标分离

当前源码地基可说明：

```text id="4e2dyw"
1. it-stream 包存在。
2. 有 local JSON / message / source spec processing 地基。
3. 有 ItRecordV1 / ItStateV1 / ItLogV1 / ItProcessResultV1 等结构化结果地基。
4. 有 sync_runtime 相关 ItReadRequestV1 / ItRecordEnvelopeV1 / ItStateCheckpointV1 / ItReadBatchV1 / ItReadResultV1 地基。
5. 有 HTTP cursor、PostgreSQL incremental、ClickHouse incremental、Kafka partition offset、MongoDB incremental 等 bounded source reader 地基。
6. 有 artifacts / resume / staging / projection / vector handoff 地基。
```

当前不能证明：

```text id="v9hvur"
1. 完整 spec/check/discover/catalog/configured catalog 平台已完成。
2. 所有 source connector 已可生产使用。
3. 有 hosted connector platform。
4. 有 connector marketplace。
5. 有 CDC runtime。
6. 有 distributed checkpoint service。
7. 有 exactly-once structured sync。
8. 有 schema drift production policy。
9. 有 delete/tombstone 完整语义。
10. 有 production sync scheduler。
```

理想目标是：

```text id="8iebuo"
把当前 bounded local structured-flow 地基升级为 protocolized、artifacted、checkpointed、resumable、quality-measured、production-upgradable structured sync runtime。
```

---

## 11.5 IT Runtime 总架构

理想 IT Runtime 分为 15 层：

```text id="v63e5u"
1. Connector Specification Layer
2. Check Layer
3. Discover Layer
4. Catalog Layer
5. Configured Catalog Layer
6. Read Planning Layer
7. Record Envelope Layer
8. State / Checkpoint Layer
9. Batch / Stream Layer
10. Resume Layer
11. Schema Drift Layer
12. Delete / Tombstone Layer
13. Projection Layer
14. Structured Artifact Layer
15. Sync Quality / Evidence Layer
```

总路径：

```text id="v0h506"
StructuredSourceSpec
  -> spec
  -> check
  -> discover
  -> catalog
  -> configured catalog
  -> read plan
  -> record envelopes
  -> state checkpoints
  -> read batches
  -> read result
  -> artifacts
  -> projection / vector handoff
  -> ingest / destination handoff
```

---

## 11.6 IT Connector Interface

理想 IT Source Connector 接口：

```text id="5engfb"
StructuredSourceConnector:
  spec() -> ConnectorSpec
  check(config, credential_ref) -> CheckResult
  discover(config, credential_ref) -> Catalog
  read(config, configured_catalog, state, context) -> Iterator[Record | State | Log | Trace]
```

### 11.6.1 spec

`spec` 描述 connector 如何配置。

应输出：

```text id="3q7i0k"
ConnectorSpec:
  connector_id
  connector_kind
  protocol_version
  config_schema
  secret_fields
  supported_features
  supported_sync_modes
  supported_state_types
  documentation
```

### 11.6.2 check

`check` 验证配置和访问权限。

应输出：

```text id="vb4nrd"
CheckResult:
  status
  error_code optional
  retryable
  public_message
  operator_detail
  required_scopes
  checked_at
```

### 11.6.3 discover

`discover` 发现 streams/schema/cursor candidates。

应输出：

```text id="6107du"
Catalog:
  streams
  warnings
  discovered_at
  source_version
```

### 11.6.4 read

`read` 按 configured catalog 和 state 读取 records，并输出 record/state/log/trace stream。

---

## 11.7 ConnectorSpec

### 11.7.1 ConnectorSpec 字段

```text id="btmn61"
ConnectorSpec:
  schema_version
  connector_id
  connector_kind
  protocol_version
  display_name
  config_schema
  secret_fields
  supported_source_sync_modes
  supported_destination_sync_modes optional
  supports_discover
  supports_incremental
  supports_full_refresh
  supports_checkpoint
  supports_resume
  supports_schema_drift
  supports_deletes
  supports_cdc
  rate_limit_policy optional
  documentation_url optional
```

### 11.7.2 config_schema

Config schema 应使用 JSON-schema-like 表达：

```text id="5mfd0t"
host
port
database
schema
table
username
password secret
api_url
api_key secret
topic
partition
start_offset
bucket
key
```

### 11.7.3 secret_fields

必须显式列出：

```text id="io1pmz"
password
api_key
token
private_key
connection_string with credentials
```

Raw secret 不进入 artifacts。

### 11.7.4 supported features

```text id="2yiz43"
full_refresh
incremental
checkpoint
resume
schema_discovery
delete_detection
cdc
partitioned_read
parallel_read
```

---

## 11.8 Check Layer

Check Layer 判断 source 是否可用。

### 11.8.1 CheckResult

```text id="setn6k"
CheckResult:
  schema_version
  connector_id
  source_id
  status: succeeded | failed
  failure_kind optional
  retryable
  public_message
  operator_detail
  checked_resources
  permission_summary
  warnings
```

### 11.8.2 Failure kinds

```text id="s6f1m2"
config_invalid
credential_missing
credential_invalid
network_unreachable
permission_denied
resource_not_found
rate_limited
source_unavailable
connector_error
unknown
```

### 11.8.3 Check 不应做的事

Check 不应：

```text id="p7310j"
读取大量 records
推进 cursor
写 checkpoint
修改 source
写 destination
```

它只验证访问与基础能力。

### 11.8.4 Check success 的语义

Check success 只说明：

```text id="k58t5k"
当前配置和权限看起来可访问。
```

它不说明：

```text id="1s4mzi"
read 一定成功
schema 不会 drift
full sync 一定完整
production ready
```

---

## 11.9 Discover Layer

Discover Layer 发现 source 结构。

### 11.9.1 Catalog

```text id="qw7r79"
Catalog:
  schema_version
  source_id
  connector_id
  streams
  discovered_at
  source_version
  warnings
```

### 11.9.2 Stream

```text id="cdddo0"
Stream:
  stream_id
  name
  namespace
  json_schema
  primary_key_candidates
  cursor_field_candidates
  supported_sync_modes
  source_defined_cursor
  default_cursor_field
  metadata
```

### 11.9.3 Field

```text id="ni5dvr"
Field:
  name
  path
  type
  nullable
  format
  is_primary_key_candidate
  is_cursor_candidate
  metadata
```

### 11.9.4 Discover examples

#### SQL

```text id="k33dwp"
tables
columns
types
primary keys
indexes
updated_at candidates
```

#### HTTP API

```text id="7u52ab"
endpoint-defined record schema
sample-based schema inference
pagination support
cursor candidates
```

#### Kafka

```text id="9pj6sc"
topics
partitions
message key/value schema if available
offset ranges
```

#### MongoDB

```text id="0nxm95"
collections
sample schema
_id
timestamp fields
```

#### S3 CSV/NDJSON

```text id="g0c8i6"
objects/prefixes
file formats
inferred schema
partition keys
```

### 11.9.5 Discover 不应过度声明

Discover 只说明发现结果，不说明 sync correctness。

---

## 11.10 Configured Catalog Layer

Catalog 表示 source 里有什么。
Configured Catalog 表示本次要怎么读。

### 11.10.1 ConfiguredCatalog

```text id="4glcwv"
ConfiguredCatalog:
  schema_version
  source_id
  connector_id
  streams
```

### 11.10.2 ConfiguredStream

```text id="amgnl8"
ConfiguredStream:
  stream_id
  name
  namespace
  selected
  selected_fields
  sync_mode
  destination_sync_mode
  primary_key
  cursor_field
  projection_policy
  checkpoint_policy
```

### 11.10.3 sync_mode

Source sync modes:

```text id="ud060a"
full_refresh
incremental
snapshot_then_incremental
cdc future
```

### 11.10.4 destination_sync_mode

Destination-oriented modes:

```text id="35xx5x"
append
append_dedup
overwrite
merge/upsert future
```

### 11.10.5 Cursor resolution

Cursor must be resolved by priority:

```text id="5lev6q"
1. source_defined_cursor if true
2. configured cursor_field
3. default_cursor_field
4. invalid if incremental without cursor
```

### 11.10.6 Primary key

Primary key is required for dedup/upsert semantics.

Without primary key:

```text id="wm9fi2"
append allowed
append_dedup not allowed
merge/upsert not allowed
```

---

## 11.11 Read Planning Layer

Before reading, IT Runtime builds ReadPlan.

### 11.11.1 ReadPlan

```text id="k8pv9f"
ReadPlan:
  schema_version
  source_id
  connector_id
  configured_catalog_ref
  state_ref
  streams_to_read
  sync_mode
  cursor_policy
  batch_policy
  rate_limit_policy
  retry_policy
  schema_drift_policy
  output_policy
```

### 11.11.2 StreamReadPlan

```text id="ap3x7q"
StreamReadPlan:
  stream_id
  selected_fields
  cursor_field
  start_cursor
  end_cursor optional
  primary_key
  read_order
  batch_size
  max_records optional
  partition optional
```

### 11.11.3 Planning rules

```text id="k876en"
1. full_refresh ignores previous cursor.
2. incremental requires state or start_cursor.
3. snapshot_then_incremental first emits snapshot then checkpoint.
4. bounded Kafka requires start/end offset or policy.
5. SQL incremental requires stable ordering.
6. HTTP cursor requires pagination policy.
```

---

## 11.12 Record Envelope Layer

Raw records from sources must be wrapped.

### 11.12.1 ItRecordEnvelope

```text id="e5no1a"
ItRecordEnvelope:
  schema_version
  record_id
  stream
  namespace
  emitted_at
  source_emitted_at optional
  operation
  data
  metadata
  source_position
  primary_key
  cursor
  source_ref
```

### 11.12.2 operation

```text id="1smrks"
insert
update
delete
snapshot
unknown
```

For sources without delete semantics:

```text id="bka32i"
operation = insert/update/unknown
```

### 11.12.3 source_position

Examples:

```text id="sfqgmz"
SQL:
  cursor value
  row number optional

Kafka:
  topic
  partition
  offset

HTTP:
  page
  cursor token

MongoDB:
  _id
  updated_at

S3 file:
  object key
  line number
```

### 11.12.4 record_id

Should be deterministic when possible:

```text id="6nzh15"
hash(stream + primary_key + source_position)
```

If no primary key:

```text id="2391oz"
hash(stream + source_position + payload hash)
```

### 11.12.5 metadata

Metadata must not contain raw secrets.

---

## 11.13 State / Checkpoint Layer

State is how IT remembers progress.

### 11.13.1 ItStateCheckpoint

```text id="z6h782"
ItStateCheckpoint:
  schema_version
  checkpoint_id
  source_id
  connector_id
  checkpoint_kind
  stream_state
  global_state optional
  created_at
  parent_checkpoint_id
  state_hash
```

### 11.13.2 checkpoint_kind

```text id="6q1jdc"
none
cursor
offset
state_token
composite
global
stream
```

### 11.13.3 StreamState

```text id="hhm39u"
StreamState:
  stream
  namespace
  cursor_field
  cursor_value
  source_position
  record_count
  last_emitted_at
```

### 11.13.4 GlobalState

```text id="5g770c"
GlobalState:
  shared_cursor
  source_snapshot_id
  transaction_id
  partition_states
```

### 11.13.5 State hash

State should be canonicalized:

```text id="iq8m46"
state_hash = sha256(canonical_state_json)
```

### 11.13.6 State principles

```text id="bdt05x"
1. State is source-owned.
2. State must be serializable.
3. State must be replayable.
4. State must be compatible with configured catalog.
5. State must not include secrets.
6. State corruption must be detected.
```

---

## 11.14 Batch / Stream Layer

IT Runtime should support streaming but persist batches.

### 11.14.1 ItReadBatch

```text id="uzn3fk"
ItReadBatch:
  batch_id
  stream
  namespace
  records
  start_position
  end_position
  checkpoint_after_batch
  logs
  warnings
```

### 11.14.2 Batch policy

```text id="vwiv4q"
max_records
max_bytes
max_time
checkpoint_every_n_records
checkpoint_every_n_seconds
```

### 11.14.3 Batch artifacts

```text id="lqkw3v"
records_batch_<n>.jsonl
checkpoint_after_batch_<n>.json
logs_batch_<n>.jsonl
```

### 11.14.4 Stream multiplexing

Multiple streams may interleave records, but artifacts should preserve stream identity.

---

## 11.15 ItReadResult

The final read output.

```text id="jmulqa"
ItReadResult:
  schema_version
  read_id
  source_id
  connector_id
  configured_catalog_ref
  status
  batches
  final_checkpoint
  records_count
  logs_count
  warnings
  errors
  artifacts
  quality_summary
```

Status:

```text id="4gnw4u"
success
partial_success
failed
cancelled
checkpoint_only
unsupported
```

---

## 11.16 Log / Trace Layer

IT Runtime needs structured logs and traces.

### 11.16.1 ItLog

```text id="qlz0s9"
ItLog:
  level
  message
  stream optional
  emitted_at
  source_position optional
  public_safe
```

### 11.16.2 ItTrace

```text id="tz385t"
ItTrace:
  trace_type
  stream optional
  error optional
  estimate optional
  emitted_at
```

### 11.16.3 Error traces

```text id="lc9q6j"
connector_error
source_error
schema_error
checkpoint_error
rate_limit
```

Logs and traces are operator/evidence artifacts, not record data.

---

## 11.17 Sync Modes

### 11.17.1 full_refresh_overwrite

Meaning:

```text id="yuopsa"
Read all source records.
Destination should replace prior target content.
```

Use when:

```text id="n82q4w"
small datasets
no cursor
snapshot desired
destination overwrite allowed
```

Risks:

```text id="1jziiu"
large data cost
accidental overwrite
long runtime
```

### 11.17.2 full_refresh_append

Meaning:

```text id="10zvsl"
Read all source records and append to destination.
```

Use when:

```text id="wnwc0h"
audit snapshots
immutable historical loads
```

Risks:

```text id="2qywzi"
duplicates
large growth
```

### 11.17.3 incremental_append

Meaning:

```text id="suxjq4"
Read records newer than previous checkpoint and append.
```

Requires:

```text id="iwiusv"
cursor
state
ordering
```

### 11.17.4 incremental_deduped

Meaning:

```text id="adgt75"
Read new/updated records and deduplicate/upsert by primary key.
```

Requires:

```text id="0wf79m"
primary key
cursor
destination support
dedup policy
```

### 11.17.5 snapshot_then_incremental

Meaning:

```text id="crmpwh"
First run full snapshot, later runs incremental.
```

Requires:

```text id="ckz7vc"
snapshot checkpoint
cursor initialization
state migration
```

### 11.17.6 CDC-like future

Meaning:

```text id="9l5q0a"
Use change logs / WAL / change streams.
```

Requires:

```text id="k59el7"
source-specific CDC
delete/tombstone semantics
ordering
transaction boundaries
resume from log position
```

Must not be claimed from normal incremental query.

### 11.17.7 checkpoint_only

Meaning:

```text id="i98re2"
Emit/validate state without full data read.
```

Useful for:

```text id="v5hm5g"
debug
resume validation
operator inspection
```

---

## 11.18 Source Families

### 11.18.1 Local JSON

Use case:

```text id="5u2o9d"
fixtures
operator local sync
Airbyte-like message replay
```

Inputs:

```text id="hi5dsc"
records array
message stream JSON
state/log messages
source spec JSON
```

Outputs:

```text id="wg17fz"
ItProcessResult
ItReadResult
records.jsonl
checkpoint.json
```

Maturity target:

```text id="6ntrix"
first-class local/operator baseline
```

### 11.18.2 Airbyte-message JSON

Use case:

```text id="09yeqf"
replay existing Airbyte-style messages
test protocol compatibility
```

Messages:

```text id="bkz6i8"
RECORD
STATE
LOG
TRACE
```

Zephyr should normalize them into its own contracts, not store raw Airbyte messages as final truth.

### 11.18.3 HTTP Cursor API

Config:

```text id="1h27ek"
base_url
headers credential ref
pagination type
cursor param
next token path
records path
max pages
rate limit
```

State:

```text id="r43m47"
last cursor
next token
page number
last record timestamp
```

Failure:

```text id="6w7kfn"
rate_limited
auth_failed
schema_changed
cursor_invalid
network_timeout
```

### 11.18.4 PostgreSQL

Config:

```text id="c2leao"
host
port
database
schema
table/query
selected fields
primary key
cursor column
where
order by
```

Modes:

```text id="svj8q2"
full_refresh
incremental
snapshot_then_incremental
```

Not implied:

```text id="9f4dri"
CDC
logical replication
exactly-once
```

### 11.18.5 MySQL

Similar to PostgreSQL.

Extra concerns:

```text id="ygvl85"
timezone handling
charset
auto-increment cursor
binlog CDC future
```

### 11.18.6 SQLite

Use case:

```text id="421o4n"
local/operator structured source
fixtures
desktop/local datasets
```

Not production distributed source.

### 11.18.7 ClickHouse

Use case:

```text id="ycrn0j"
analytical query/window read
large table export
event analytics
```

Concerns:

```text id="7yjzlb"
watermark
ORDER BY
distributed tables
query limits
memory
large result streaming
```

### 11.18.8 MongoDB

Use case:

```text id="ztft6l"
document collection incremental read
```

Cursor candidates:

```text id="5obg0h"
_id
updated_at
cluster time future
```

CDC/change streams are future separate capability.

### 11.18.9 Kafka / Redpanda

Use case:

```text id="jbgf79"
bounded topic/partition offset reads
event replay
```

Config:

```text id="xe4whi"
topic
partition
start_offset
end_offset
consumer config
deserializer
```

Not implied:

```text id="i4ey06"
consumer group production runtime
rebalance handling
exactly-once stream processing
```

### 11.18.10 S3 CSV/NDJSON

Use case:

```text id="0gxkga"
structured object files
batch data lake source
```

Needs:

```text id="ns49fr"
object listing
format detection
schema inference
partition keys
line offsets
object version checkpoint
```

### 11.18.11 XLSX / CSV structured route

Same file can be UNS or IT.

IT route:

```text id="vzv477"
sheet/table rows -> RecordEnvelope
```

UNS route:

```text id="kamcvf"
sheet/table document -> TableNode / HTML
```

Route intent decides.

### 11.18.12 SaaS API connector future

Needs full lifecycle:

```text id="r4itzk"
spec
check
discover
read
state
rate limit
auth refresh
schema drift
pagination
```

Cannot be claimed from simple HTTP cursor reader.

---

## 11.19 Schema Drift

Schema drift is expected.

### 11.19.1 Drift types

```text id="qd0zvp"
new field
removed field
type changed
nullable changed
required changed
stream missing
new stream
primary key changed
cursor field changed
```

### 11.19.2 Drift policy

```text id="k7nzsy"
ignore_extra_fields
allow_new_fields
fail_on_type_change
coerce_types
emit_schema_drift_report
require_operator_approval
```

### 11.19.3 SchemaDriftReport

```text id="y1hvee"
SchemaDriftReport:
  stream
  previous_schema_hash
  current_schema_hash
  changes
  severity
  policy_action
```

### 11.19.4 Do not silently corrupt records

If schema drift affects cursor/primary key:

```text id="1t3squ"
fail or require operator decision
```

---

## 11.20 Delete / Tombstone Semantics

Not all sources support deletes.

### 11.20.1 Delete modes

```text id="3ko6e7"
no_delete_support
soft_delete_field
hard_delete_snapshot_diff
cdc_delete_event
tombstone_record
```

### 11.20.2 Tombstone record

```text id="qjlj5z"
ItRecordEnvelope:
  operation = delete
  primary_key
  source_position
  deleted_at optional
```

### 11.20.3 Snapshot diff deletes

Dangerous:

```text id="phaa82"
full snapshot A
full snapshot B
missing key -> delete
```

Requires explicit policy.

### 11.20.4 Delete overclaim

Do not claim delete support unless source-specific delete semantics exist.

---

## 11.21 Resume Layer

Resume handles restarting from checkpoint.

### 11.21.1 ResumePlan

```text id="rgmvn3"
ResumePlan:
  source_id
  connector_id
  previous_checkpoint
  configured_catalog_hash
  compatibility_status
  resume_position
  streams_to_resume
  invalid_reason optional
```

### 11.21.2 Resume validation

Check:

```text id="x86g6w"
state schema version
configured catalog hash
stream exists
cursor field still valid
source permissions still valid
connector version compatible
```

### 11.21.3 Incompatible resume

If incompatible:

```text id="6yg35f"
fail
or require snapshot restart
or require operator migration
```

Never silently resume with incompatible cursor.

---

## 11.22 Projection Layer

Projection converts structured records into document-like representations or retrieval handoff.

### 11.22.1 Why projection exists

IT records can feed:

```text id="yi3nrr"
RAG
search
embedding
audit reports
document-like summaries
```

But projection is not UNS parsing.

### 11.22.2 Projection modes

```text id="8jkqkg"
record_json_text
selected_fields_text
template_text
key_value_text
table_row_text
event_summary_text
```

### 11.22.3 Projection artifact

```text id="n9f2qi"
projection_documents.jsonl:
  projection_id
  record_ref
  text
  metadata
  source_refs
```

### 11.22.4 Projection to chunk

```text id="qzvci0"
RecordEnvelope
  -> ProjectionDocument
  -> ChunkV1
  -> Embedding
  -> VectorPayload
```

### 11.22.5 Projection boundaries

```text id="o1b7j3"
projection != document parsing
projection != semantic extraction
projection != vector DB write
```

---

## 11.23 Vector Handoff

IT can produce vector handoff.

### 11.23.1 Input

```text id="ep0c6q"
ProjectionDocument
ChunkV1
EmbeddingResult
```

### 11.23.2 Output

```text id="8elk3c"
vector_payload.jsonl
vector_manifest.json
```

### 11.23.3 Boundary

```text id="lz3bn8"
vector handoff != vector runtime
```

Actual vector DB write belongs to destination plane.

---

## 11.24 Structured Artifacts

Ideal IT artifacts:

```text id="zaawzn"
it/
  spec.json
  check_result.json
  catalog.json
  configured_catalog.json
  read_plan.json
  records.jsonl
  records_batches/
  checkpoint.json
  checkpoints/
  logs.jsonl
  traces.jsonl
  schema_drift_report.json
  resume_plan.json
  projection_documents.jsonl
  vector_handoff.jsonl
  read_result.json
  sync_quality_report.json
  artifact_manifest.json
```

### 11.24.1 records.jsonl

Contains RecordEnvelope, not raw records only.

### 11.24.2 checkpoint.json

Final checkpoint.

### 11.24.3 read_result.json

Summary of entire sync.

### 11.24.4 artifact_manifest.json

References all artifacts.

---

## 11.25 Sync Quality Metrics

### 11.25.1 Correctness metrics

```text id="cn1gnu"
record_count_exactness
checkpoint_correctness
cursor_advancement_correctness
duplicate_rate
lost_record_rate
schema_drift_detection
resume_correctness
```

### 11.25.2 Runtime metrics

```text id="gp9gh7"
records_per_second
bytes_per_second
latency_ms
memory_peak
batch_count
checkpoint_count
retry_count
```

### 11.25.3 Connector metrics

```text id="y5r1xu"
source_request_count
source_error_count
rate_limit_count
page_count
query_count
```

### 11.25.4 Projection metrics

```text id="rk1we6"
projection_success_rate
field_coverage
text_length_distribution
embedding_ready_count
```

---

## 11.26 Failure Taxonomy

IT failures:

```text id="zq5hc2"
spec_invalid
check_failed
discover_failed
catalog_invalid
configured_catalog_invalid
cursor_missing
cursor_invalid
source_read_failed
record_schema_invalid
schema_drift_detected
checkpoint_write_failed
checkpoint_incompatible
resume_failed
rate_limited
source_timeout
permission_denied
connector_dependency_missing
projection_failed
```

Each failure must include:

```text id="7t096j"
error_code
stream optional
source_position optional
retryable
public_message
operator_detail
evidence_ref
fallback
```

---

## 11.27 Retry Policy

### 11.27.1 Retryable

```text id="x9jzax"
network timeout
rate limit
temporary source unavailable
database connection reset
Kafka broker temporary unavailable
HTTP 5xx
```

### 11.27.2 Non-retryable

```text id="ogw6q5"
invalid config
permission denied
schema incompatible
cursor field missing
primary key invalid
credential invalid
unsupported source
```

### 11.27.3 Retry evidence

```text id="xpgezk"
retry_count
backoff
last_error
next_attempt_at
```

---

## 11.28 Sync Consistency Semantics

### 11.28.1 At-least-once default

Unless proven otherwise:

```text id="2nvack"
IT read + delivery should be treated as at-least-once.
```

### 11.28.2 Exactly-once forbidden by default

Do not claim exactly-once unless:

```text id="dncfdj"
source ordering proven
checkpoint atomicity proven
destination idempotency proven
delivery transaction proven
recovery tests proven
```

### 11.28.3 Idempotency

Idempotency key:

```text id="j37qgo"
stream + primary_key + cursor/source_position + payload_hash
```

### 11.28.4 Dedup

Dedup requires:

```text id="hzaix2"
primary key
dedup policy
destination support
state tracking
```

---

## 11.29 IT Runtime and Ingest Boundary

Correct relation:

```text id="x2lh8u"
Ingest Task
  -> RouteDecision chooses IT
  -> IT Runtime reads structured data
  -> IT emits artifacts/read result/checkpoint
  -> Ingest records artifacts and delivers payload
```

Incorrect:

```text id="cy4cjq"
IT Runtime owns delivery retries.
IT Runtime writes destination directly by default.
Ingest implements cursor logic.
Ingest directly queries PostgreSQL/Kafka.
```

Ingest orchestrates. IT owns structured sync semantics.

---

## 11.30 IT Runtime and UNS Boundary

Hybrid flows must be explicit.

Examples:

### 11.30.1 Records to RAG

```text id="58cc8a"
IT records
  -> ProjectionDocument
  -> Chunk
  -> Embedding
```

This is not UNS parsing.

### 11.30.2 Document blob inside record

```text id="vmw2mh"
IT record contains PDF URL/blob
  -> IT emits record
  -> Route creates child UNS task for blob
```

### 11.30.3 XLSX ambiguity

```text id="n3ev66"
same XLSX:
  IT route for rows
  UNS route for workbook document
```

Route decides based on intent.

---

## 11.31 IT Runtime and Core Boundary

Core should define stable contracts if cross-package.

Potential core contracts:

```text id="mjltbq"
ItRecordEnvelope
ItStateCheckpoint
ItReadResult
ItReadBatch
Catalog
ConfiguredCatalog
SchemaDriftReport
ProjectionDocument
```

Core should not:

```text id="fhbtn5"
connect to database
read Kafka
page HTTP API
write checkpoint files
```

IT implementation belongs to it-stream.

---

## 11.32 IT Runtime Module Layout

Ideal module layout:

```text id="cz5ixd"
it_stream/
  __init__.py
  service.py

  protocol/
    spec.py
    check.py
    catalog.py
    configured_catalog.py
    messages.py
    state.py
    records.py

  sources/
    local_json.py
    airbyte_messages.py
    http_cursor.py
    postgres.py
    mysql.py
    sqlite.py
    clickhouse.py
    mongodb.py
    kafka.py
    s3_tabular.py

  runtime/
    read_plan.py
    reader.py
    batch.py
    checkpoint.py
    resume.py
    schema_drift.py
    delete_semantics.py
    retry.py

  projection/
    text_projection.py
    template_projection.py
    chunk_projection.py
    vector_handoff.py

  artifacts/
    writer.py
    manifest.py
    reports.py

  quality/
    correctness.py
    benchmark.py

  testing/
    fixtures.py
```

---

## 11.33 IT Public Facade

IT should expose stable public facade.

```text id="eiz11u"
run_it_read(
  request: ItReadRequest,
  context: ItRuntimeContext,
) -> ItReadResult
```

Additional facade:

```text id="g7cypz"
run_it_check(...)
run_it_discover(...)
build_configured_catalog(...)
resume_it_read(...)
project_it_records(...)
```

Ingest should use facade, not internal source modules.

---

## 11.34 ItReadRequest

```text id="xzgp1r"
ItReadRequest:
  schema_version
  source_spec_ref
  connector_config_ref
  configured_catalog
  state optional
  sync_mode
  output_policy
  runtime_policy
  checkpoint_policy
  projection_policy optional
```

---

## 11.35 ItRuntimeContext

```text id="m0m65s"
ItRuntimeContext:
  run_id
  task_id
  output_dir
  credential_resolver
  artifact_writer
  logger
  metrics
  policy
```

IT Runtime should not receive raw credentials directly from serialized task artifacts.

---

## 11.36 ItProcessResult vs ItReadResult

### 11.36.1 ItProcessResult

Local/legacy structured processing result.

Useful for:

```text id="9vdvbu"
local JSON
message normalization
simple files
```

### 11.36.2 ItReadResult

Full structured runtime output.

Use for:

```text id="5o92z5"
protocolized read
catalog-aware records
checkpoint
resume
projection
artifacts
```

Ideal evolution:

```text id="742c3w"
ItProcessResult remains compatibility/local helper.
ItReadResult becomes primary structured sync runtime contract.
```

---

## 11.37 IT Test Matrix

### 11.37.1 Protocol tests

```text id="pys9ki"
spec schema
check result
discover catalog
configured catalog validation
record envelope validation
state validation
```

### 11.37.2 Source tests

```text id="fd08po"
local JSON
Airbyte messages
HTTP mock cursor
SQLite fixture
PostgreSQL fixture
MongoDB mock
Kafka fixture
S3 local/mock
```

### 11.37.3 Sync mode tests

```text id="vfx9d6"
full_refresh_overwrite
full_refresh_append
incremental_append
incremental_deduped
snapshot_then_incremental
checkpoint_only
```

### 11.37.4 Checkpoint tests

```text id="5uatop"
cursor advancement
resume from checkpoint
checkpoint incompatibility
checkpoint corruption
state hash
```

### 11.37.5 Schema drift tests

```text id="btwuj0"
new field
missing field
type change
cursor removed
primary key changed
```

### 11.37.6 Failure tests

```text id="cb71ik"
auth failure
network failure
rate limit
source unavailable
invalid config
invalid cursor
```

### 11.37.7 Projection tests

```text id="imifom"
record -> text
record -> chunk
record -> vector handoff
```

### 11.37.8 Anti-overclaim tests

Fail if docs/registry claim:

```text id="pzx6mh"
source_reader_exists -> connector_platform_ready
local_checkpoint -> distributed exactly_once
incremental_query -> CDC
vector_handoff -> vector runtime
```

---

## 11.38 IT Benchmark Matrix

### 11.38.1 Correctness corpus

```text id="0jqyn5"
small table
large table
incremental updates
deleted rows
schema drift
out-of-order cursor
duplicate primary keys
null cursor
```

### 11.38.2 Metrics

```text id="rm29t1"
records_expected
records_emitted
records_missing
records_duplicated
checkpoint_expected
checkpoint_actual
schema_drift_detected
resume_success
```

### 11.38.3 Performance

```text id="xf9k49"
records/sec
bytes/sec
latency
memory
batch size
checkpoint frequency
```

### 11.38.4 Production-style tests

```text id="kp699a"
large dataset
long-running sync
network interruption
source restart
worker crash during sync
checkpoint replay
```

---

## 11.39 IT Maturity Levels

Each connector/runtime feature matures separately.

```text id="d7ew2b"
L0 not present
L1 contract/planned
L2 module exists
L3 source implementation observed
L4 local behavior proven
L5 golden sync proven
L6 correctness benchmark proven
L7 operator supported
L8 production candidate
L9 production supported
```

Examples:

```text id="at40dz"
local JSON processing:
  may reach L4/L5 early

PostgreSQL incremental:
  source reader observed may be L3
  fixture DB test -> L4
  correctness benchmark -> L6
  production with recovery/SLO -> L9

Kafka bounded offset:
  bounded reader L3/L4
  consumer group production runtime not implied

CDC:
  L0/L1 until actual log/change-stream implementation exists
```

---

## 11.40 IT Runtime Readiness Gates

### 11.40.1 Local behavior gate

Requires:

```text id="rwsql6"
fixture source
read result
records artifact
checkpoint artifact
logs
test pass
```

### 11.40.2 Golden sync gate

Requires:

```text id="ew8f71"
expected records
expected checkpoint
expected schema
expected logs/warnings
deterministic artifacts
```

### 11.40.3 Correctness benchmark gate

Requires:

```text id="vjiph1"
duplicate/lost record metrics
checkpoint correctness
schema drift correctness
resume correctness
```

### 11.40.4 Operator support gate

Requires:

```text id="95n69a"
CLI/runner integration
artifact output
failure report
resume command
operator-readable logs
```

### 11.40.5 Production support gate

Requires:

```text id="e79gbq"
durable state store
safe retry
source rate limit handling
observability
security
load/soak tests
recovery tests
version compatibility
```

---

## 11.41 IT Security Rules

### 11.41.1 Credential security

```text id="5asfh8"
CredentialRef only
no raw secrets in artifacts
no connection string with password in logs
```

### 11.41.2 Record security

Records may contain PII.

Policies:

```text id="0zitd4"
public output disabled by default
PII scan optional
field redaction policy
sample logging disabled
```

### 11.41.3 Schema security

Schema can reveal sensitive business data.

Catalog visibility should be controlled.

### 11.41.4 External sources

Remote APIs/DBs require:

```text id="j6fm9j"
network policy
credential scope
tenant boundary
rate limit
audit
```

---

## 11.42 IT Observability

Events:

```text id="yj03z4"
it_check_started
it_check_completed
it_discover_started
it_discover_completed
it_read_started
it_stream_started
it_batch_emitted
it_checkpoint_emitted
it_schema_drift_detected
it_read_completed
it_read_failed
it_resume_started
it_resume_completed
```

Metrics:

```text id="p9chey"
records_read_total
records_emitted_total
records_failed_total
bytes_read_total
check_latency_ms
discover_latency_ms
read_latency_ms
checkpoint_count
schema_drift_count
source_error_count
rate_limit_count
```

---

## 11.43 IT Output to Destination Handoff

IT Runtime prepares delivery payload but does not deliver.

Handoff examples:

```text id="66ti5b"
records.jsonl
checkpoint.json
read_result.json
projection_documents.jsonl
vector_handoff.jsonl
```

Destination policy decides:

```text id="q0vt9p"
filesystem
database
object store
Kafka
search index
vector DB
```

DeliveryReceipt belongs to destination/ingest plane.

---

## 11.44 IT Output to Public View

Public view should expose sanitized summary.

```text id="8ybznd"
PublicSyncView:
  sync_id
  source_id
  streams
  status
  records_count
  checkpoint_summary
  warnings
  artifact_refs
```

Do not expose:

```text id="zy6f8l"
raw credentials
full record samples by default
internal source errors with secrets
connection strings
raw checkpoint internals if sensitive
```

---

## 11.45 IT Runtime 验收标准

IT Structured Sync Runtime reaches ideal baseline when:

```text id="q6ysxf"
1. ConnectorSpec exists.
2. CheckResult exists.
3. Discover/Catalog exists.
4. ConfiguredCatalog exists.
5. ItReadRequest exists.
6. ItRecordEnvelope exists.
7. ItStateCheckpoint exists.
8. ItReadBatch exists.
9. ItReadResult exists.
10. Log/Trace contracts exist.
11. Source connector interface exists.
12. Local JSON and Airbyte-message replay are stable local baselines.
13. HTTP cursor reader is protocolized.
14. SQL source readers have cursor/primary key policy.
15. Kafka bounded offset is separated from production stream processing.
16. MongoDB incremental is separated from change-stream CDC.
17. Full refresh/incremental/snapshot modes are explicit.
18. Destination sync modes are explicit.
19. Schema drift policy exists.
20. Delete/tombstone policy exists.
21. Resume validation exists.
22. Projection layer exists.
23. Vector handoff is explicit and not vector runtime.
24. Artifacts are emitted and manifest-linked.
25. Failure taxonomy exists.
26. Retry policy exists.
27. Correctness metrics exist.
28. Golden sync fixtures exist.
29. Anti-overclaim tests exist.
30. Production readiness is separately gated.
```

---

## 11.46 Part 11 结论

IT Structured Sync Runtime 是 Zephyr 的结构化数据内核。

它不是：

```text id="t4w8pb"
local JSON parser
```

也不是：

```text id="ojv20s"
Airbyte clone
```

它应该是：

```text id="jtgmxh"
spec/check/discover/catalog/read/state/checkpoint/resume/projection/handoff 的结构化同步运行层。
```

Zephyr IT 的目标是：

```text id="2f1voz"
让结构化数据源以可验证、可恢复、可追踪、可投影、可交付的方式进入 Zephyr。
```

关键边界：

```text id="y50ih5"
Source reader exists != connector platform ready
Incremental query exists != CDC
Checkpoint artifact exists != distributed exactly-once
Projection exists != document parsing
Vector handoff exists != vector DB runtime
IT Runtime exists != Destination delivery
```

最终理想形态：

```text id="bnm3op"
Structured source
  -> spec/check/discover
  -> catalog/configured catalog
  -> read plan
  -> records/state/logs/traces
  -> checkpoint/resume
  -> schema drift/delete handling
  -> projection/vector handoff
  -> artifacts/evidence
  -> ingest/destination
```

一句话：

```text id="2p64fa"
UNS 让 Zephyr 理解文档；
IT 让 Zephyr 同步结构化世界。
两者都必须由 Core contracts、Route、Artifacts、Ingest、Evidence 和 Quality Gate 统一约束。
```

[Part 11 完]
下一批：Part 12 — Ingest Execution Plane：Runner / Worker / Queue / CLI / Pipeline
