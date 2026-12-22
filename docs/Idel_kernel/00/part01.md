# Zephyr Ideal Kernel Blueprint v1 — Part 01

# Current Baseline：当前源码地基与理想内核的分离

## 1.1 本批范围

本批定义 Zephyr 理想内核蓝图中的“当前基线层”。

Part 00 已经定义了总纲：Zephyr 理想内核不是单一文档解析库，也不是单一 ETL 工具，而是一个 source-aware、route-driven、dual-flow、contract-governed、evidence-preserving、quality-measured、provider-gated、production-upgradable 的上游数据内核。

Part 01 要解决一个更现实的问题：

```text
在描述完整理想内核之前，必须先钉死当前项目实际地基。
否则理想蓝图会再次反向污染当前能力声明。
```

本批回答：

1. 当前源码层已经有什么。
2. 当前源码层没有证明什么。
3. 当前行为层已经证明什么。
4. 当前行为层没有证明什么。
5. 当前 local/operator 能力与 production 能力之间差什么。
6. 当前 source-ledger 应如何作为后续理想内核蓝图的地基。
7. 后续每一个理想模块如何避免反向冒充当前能力。

本批不是路线规划，不定义下一步任务，不推荐实现顺序。
本批只建立“当前现实基线”和“理想目标”的隔离墙。

---

## 1.2 当前基线的正式名称

当前基线应命名为：

```text
Zephyr Current Source Reality Ledger v1
```

中文可称为：

```text
Zephyr 当前源码现实账本 v1
```

它的性质是：

```text
source-level current reality
```

它不是：

```text
behavior-test proof
production readiness proof
quality benchmark proof
runtime acceptance proof
API product readiness proof
OCR/VLM readiness proof
```

因此后续所有文档都应引用这个口径：

```text
当前源码地基以 Current Source Reality Ledger v1 为准。
当前行为证明以 tests / fixtures / local acceptance / run artifacts 为准。
完整理想内核以 Ideal Kernel Blueprint 为目标态。
```

---

## 1.3 当前基线覆盖范围

当前 source-ledger v1 覆盖的源码范围是：

```text
packages/uns-stream/src/uns_stream
packages/it-stream/src/it_stream
packages/zephyr-ingest/src/zephyr_ingest
packages/zephyr-core/src/zephyr_core
packages/zephyr-vlm/src/zephyr_vlm
```

覆盖目标不是“项目所有文件”，而是“核心内核源码”。

它有意排除：

```text
docs
validation
tests
tools
cache/temp/generated artifacts
.codex_*
.pytest_tmp_artifacts*
.venv
dist
.env*
```

这个排除很重要。它说明：

```text
source-ledger v1 负责说明源码现实；
它不负责说明测试覆盖；
它不负责说明历史治理文档；
它不负责说明 validation 报告链；
它不负责说明运行时 benchmark。
```

换言之：

```text
它是源码底账，不是全项目证明书。
```

---

## 1.4 当前源码地基的五个包

当前源码地基由五个主要包构成：

```text
zephyr-core
uns-stream
it-stream
zephyr-ingest
zephyr-vlm
```

### 1.4.1 zephyr-core 当前源码地基

`zephyr-core` 当前是基础合约、错误、版本、运行上下文与 v1/v2 contract surface 的中心。

它当前可以作为：

```text
contract center
type center
schema center
validator center
error vocabulary center
run context center
```

它当前不应被视为：

```text
runtime package
parser package
source connector package
destination package
worker package
scheduler package
API product package
```

当前真实地基包括：

```text
v1 base contracts
  DocumentRef
  PartitionStrategy
  EngineInfo
  DocumentMetadata
  ZephyrElement
  PartitionResult
  RunMetaV1
  RunProvenanceV1
  ExecutionModeV1

top-level primitives
  ErrorCode
  ZephyrError
  RunContext
  PIPELINE_VERSION
  RUN_META_SCHEMA_VERSION

v2 contract surface
  public element contracts
  file artifact partition contracts
  chunk / embedding / vector contracts
  delivery contracts
  workflow/runtime contracts
  artifact/lineage contracts
  source/destination identity contracts
  OCR/VLM/model/provider contracts
  platform/API/public plan contracts
  production/readiness plan contracts
  planning/governance contracts
  fixture/test support
  policy/helper modules
```

但 `contracts/v2` 的存在不能被解释为：

```text
所有 v2 contract 都是 runtime API
所有 v2 exported symbol 都是 stable public API
所有 VLM/provider/OCR contract 都意味着 runtime 已存在
所有 platform/API contract 都意味着 zephyr-api 已就绪
所有 production acceptance contract 都意味着 production readiness 已通过
```

当前 core 的基线结论是：

```text
zephyr-core 已经有真实 contract 地基。
但 core 的理想演进目标不是继续扩展 flat export。
它需要分层、标成熟度、明确 consumer、分离 stable runtime / internal support / fixtures / planning-governance / compatibility。
```

---

### 1.4.2 uns-stream 当前源码地基

`uns-stream` 当前是非结构化文档处理源码地基。

它当前可以作为：

```text
document source substrate
partition facade / backend adapter substrate
safe local text/Markdown partition substrate
PublicElementV1 JSONL bridge substrate
chunking substrate
embedding staging substrate
vector staging substrate
OCR seam substrate
ingest-facing public adapter substrate
```

它当前不应被视为：

```text
complete document runtime platform
high-quality universal parser suite
OCR accuracy-proven runtime
VLM runtime
full PDF/OCR/table/layout production parser
hosted connector platform
vector database runtime
public document API
Markdown/HTML canonical output platform
```

当前真实地基包括：

```text
Source modules
  HTTP document source
  S3 document source
  Git document source
  Google Drive document source
  Confluence document source

Partition surfaces
  service.partition_file
  LocalUnstructuredBackend
  HttpUnsApiBackend
  safe local file partition path
  type-specific partition wrappers
  auto router
  explicit stubs

Public output bridge
  FilePartitionResultV1 -> PublicElementV1 -> elements.jsonl

Chunk / embedding / vector
  rule-based chunking
  deterministic embedding
  provider embedding surface
  vector payload staging

OCR seam
  OCR agents
  PaddleOCR runtime helper
  PaddleOCR language mapping
  image preflight
```

当前 UNS 的核心现实：

```text
有真实 document-flow 源码基底。
有安全本地 text/Markdown 最小能力。
有 Unstructured backend facade。
有多文档类型 wrapper/stub/router。
但 wrapper existence 不等于 parser quality。
OCR seam 不等于 OCR accuracy。
VLM 不属于当前 runtime。
vector staging 不等于 vector platform。
```

当前 source-ledger 已经区分：

```text
package_entry_only
explicit_stub
special_router
real_delegating_wrapper
wrapper_exists_but_quality_not_proven
dependency_gated
ocr_gated
vlm_not_current
```

这个区分必须延续到理想内核设计中。

---

### 1.4.3 it-stream 当前源码地基

`it-stream` 当前是结构化流源码地基。

它当前可以作为：

```text
local structured-flow substrate
local JSON/message/source-spec processing substrate
ItProcessResultV1 substrate
ItReadResultV1 substrate
cursor/checkpoint substrate
incremental filtering substrate
resume/staging/projection/vector handoff substrate
bounded source reader substrate
```

它当前不应被视为：

```text
full Airbyte-like platform
hosted connector marketplace
distributed sync runtime
global exactly-once runtime
public sync API
production state service
vector runtime platform
CDC platform
```

当前真实地基包括：

```text
service.py
  local JSON / Airbyte-like message / source spec loading
  ItRecordV1 / ItStateV1 / ItLogV1 / ItProcessResultV1

sync_runtime.py
  ItReadRequestV1
  ItRecordEnvelopeV1
  ItStateCheckpointV1
  ItReadBatchV1
  ItReadResultV1
  full_refresh / incremental local sync result builder

source readers
  http_json_cursor_v1
  postgresql_incremental_v1
  clickhouse_incremental_v1
  kafka_partition_offset_v1
  mongodb_incremental_v1

artifacts / resume / staging / projection / handoff
  records.jsonl
  logs.jsonl
  checkpoint.json
  staging artifacts
  text projection
  vector handoff
```

当前 IT 的核心现实：

```text
有本地结构化流能力。
有 bounded source readers。
有 cursor/checkpoint/resume/projection/handoff 地基。
但没有 hosted spec/check/discover/catalog/write platform 全闭环。
没有 distributed checkpoint service。
没有 connector marketplace。
没有 production sync runtime。
```

---

### 1.4.4 zephyr-ingest 当前源码地基

`zephyr-ingest` 当前是最接近“内核执行器”的包。

它当前可以作为：

```text
local/operator orchestration substrate
TaskV1 substrate
FlowProcessor substrate
Runner substrate
Destination delivery substrate
Artifact dump substrate
DeliveryReceipt substrate
UsageRecord substrate
RunIndex substrate
Queue/worker local substrate
DLQ/replay substrate
Config/spec/CLI substrate
Workflow/local pipeline substrate
Observability substrate
```

它当前不应被视为：

```text
production scheduler
distributed worker fleet
global queue platform
global exactly-once delivery platform
transactional fanout delivery platform
public API/product shell
billing/quota system
production benchmark authority
```

当前真实地基包括：

```text
task_v1.py
flow_processor.py
runner.py
cli.py
worker_runtime.py
queue_backend.py
spool_queue.py
sqlite_queue.py
lock_provider.py
sqlite_lock_provider.py
delivery_idempotency.py
delivery_boundary.py
destinations/*
replay_delivery.py
dlq_prune.py
usage_record.py
obs/*
config/*
spec/*
pipeline/local_executor.py
workflow/*
_internal/*
```

当前 Ingest 的核心现实：

```text
可以组织 local task、flow、artifact、destination、receipt。
可以本地 operator 使用。
可以 queue/worker local polling。
可以 DLQ/replay local operator。
但不能生产化过度声明。
```

特别是：

```text
FilesystemDestination != production delivery layer
FanoutDestination != atomic fanout
DeliveryReceipt.details != public schema
UsageRecord != billing
Local queue != distributed queue
WorkerRuntime != worker fleet
CLI != public API
```

---

### 1.4.5 zephyr-vlm 当前源码地基

`zephyr-vlm` 当前是 inert / sentinel package。

它当前可以作为：

```text
VLM package placeholder
future runtime boundary marker
current factual sentinel
```

它当前不应被视为：

```text
VLM runtime
provider adapter
model downloader
GPU runtime
DeepSeek-OCR implementation
LocalDocumentVLM implementation
document model serving package
```

当前 VLM 的核心现实：

```text
存在 package surface。
存在 runtime flags。
runtime/provider/model/download/GPU 当前不启用。
没有实际 VLM execution behavior。
```

因此后续理想 VLM 设计必须从零定义：

```text
interface
provider gate
mock provider
no-download test
no-network test
GPU/no-GPU split
quality benchmark
evidence mapping
```

不能从当前 `zephyr-vlm` 源码直接推断 VLM 已经可用。

---

## 1.5 当前已被源码证明的能力

当前 source-ledger 层面已经可以说明一些源码能力存在。注意：这里说的是 source-level 或 local implementation observed，不代表 production。

### 1.5.1 UNS safe local text/Markdown partition

当前可作为源码地基的能力：

```text
本地 UTF-8 text / Markdown-like 文件
  -> safe local partition
  -> FilePartitionResultV1
  -> payload / manifest
```

当前 source-level 证明：

```text
存在 default_file_partition_config_v1
存在 run_safe_local_file_partition_v1
存在本地文件 size/sha 检查
存在 text/Markdown-like 切分路径
存在 payload / manifest artifact write
```

当前不证明：

```text
PDF parser quality
OCR parser quality
Office parser quality
HTML parser quality
table quality
layout quality
production artifact store
```

### 1.5.2 UNS PublicElementV1 JSONL bridge

当前可作为源码地基的能力：

```text
FilePartitionResultV1.payload.elements
  -> PublicElementV1
  -> canonical elements.jsonl
```

当前 source-level 证明：

```text
存在 public_elements_from_file_partition_result_v1
存在 write_public_elements_jsonl_v1
存在 validate_public_element_v1 调用路径
存在 canonical JSONL 写出逻辑
```

当前不证明：

```text
所有 UNS backend 输出都自动变成 PublicElementV1
Markdown 是 canonical output
HTML export 已存在
DocTree 已存在
复杂文档已稳定输出
```

### 1.5.3 UNS generic Unstructured backend facade

当前可作为源码地基的能力：

```text
partition_file
  -> backend.partition_elements
  -> PartitionResult
```

当前 source-level 证明：

```text
存在 service.partition_file
存在 PartitionBackend protocol
存在 LocalUnstructuredBackend
存在 HTTP UNS API backend
存在 dependency-gated backend path
```

当前不证明：

```text
所有 file type wrapper 质量合格
所有 optional dependencies 可用
OCR quality 达标
复杂 PDF/table/layout 输出达标
```

### 1.5.4 UNS partition type wrappers

当前可作为源码地基的能力：

```text
多种 partition module entry / wrapper / stub / router
```

当前 source-level 证明：

```text
存在 real_delegating_wrapper
存在 special_router
存在 explicit_stub
存在 package_entry_only
```

当前不证明：

```text
25 类文档全部 capability-ready
所有 wrappers 都经过测试
所有 wrappers 输出 PublicElementV1
所有 wrappers 质量可接受
```

### 1.5.5 IT local structured processing

当前可作为源码地基的能力：

```text
local JSON / message / bounded source spec
  -> ItProcessResultV1
```

当前 source-level 证明：

```text
存在 ItRecordV1
存在 ItStateV1
存在 ItLogV1
存在 ItProcessResultV1
存在 process_file
存在 normalize identity
存在 source spec branching
```

当前不证明：

```text
full connector platform
hosted catalog
production source runtime
distributed sync
exactly-once
```

### 1.5.6 IT sync result / checkpoint

当前可作为源码地基的能力：

```text
ItProcessResultV1
  -> ItReadResultV1
  -> ItStateCheckpointV1
```

当前 source-level 证明：

```text
存在 run_it_sync_from_process_result_v1
存在 build_it_read_request_v1
存在 build_it_record_envelope_v1
存在 build_it_state_checkpoint_v1
存在 incremental cursor filtering
```

当前不证明：

```text
distributed checkpoint service
CDC correctness
multi-worker state coordination
schema drift production handling
```

### 1.5.7 Ingest local orchestration

当前可作为源码地基的能力：

```text
TaskV1
  -> FlowProcessor
  -> Runner
  -> artifacts
  -> Destination
  -> DeliveryReceipt
```

当前 source-level 证明：

```text
存在 TaskV1
存在 UnsFlowProcessor
存在 ItFlowProcessor
存在 process_task
存在 artifact dump
存在 destination protocol
存在 DeliveryReceipt
存在 usage_record
```

当前不证明：

```text
production scheduler
distributed worker
transactional delivery
public job API
```

### 1.5.8 Ingest local queue / worker

当前可作为源码地基的能力：

```text
QueueBackend
LocalSpoolQueue
SqliteQueueBackend
WorkerRuntime
LockProvider
```

当前 source-level 证明：

```text
存在 enqueue / claim / ack / fail / requeue 类接口
存在 local spool bucket 形态
存在 sqlite queue 形态
存在 local polling worker
```

当前不证明：

```text
distributed queue
lease protocol
broker ack/rebalance
fleet supervisor
global backpressure
production concurrency safety
```

### 1.5.9 Ingest destination delivery

当前可作为源码地基的能力：

```text
Destination
DeliveryReceipt
filesystem / webhook / kafka / sqlite / s3 / mongodb / opensearch / clickhouse / weaviate / loki / vector / fanout
```

当前 source-level 证明：

```text
存在 destination modules
存在 DeliveryReceipt shared summary
存在 filesystem local destination
存在 fanout best-effort shape
存在 multiple external-service-gated destination paths
```

当前不证明：

```text
transaction
rollback
compensation
exactly-once
public receipt schema
all destinations live-ready
```

### 1.5.10 Core v1/v2 contract ground

当前可作为源码地基的能力：

```text
v1 base contracts
v2 public/output/runtime/workflow/artifact/delivery/chunk/embedding/vector/source/destination/provider/planning contracts
```

当前 source-level 证明：

```text
存在 schemas
存在 validators
存在 canonical/hash helpers in some files
存在 re-exported_by_v2_init
存在 direct scoped-source consumers in some files
```

当前不证明：

```text
all v2 contracts runtime critical
all v2 exports stable public API
all planning/governance contracts are real implementation
```

---

## 1.6 当前已被行为证明的能力

当前行为证明层不是本批主要证据来源，但为了和源码地基分离，必须明确当前最小行为证明只覆盖一小部分。

当前已知行为证明可归纳为三条最小切片：

```text
UNS local text/Markdown partition slice
IT local cursor/checkpoint slice
Ingest local delivery slice
```

这些切片的作用是：

```text
证明 Zephyr 不是纯空壳。
证明三个核心方向各有一个最小可执行单元。
证明 local/operator evidence path 已经存在雏形。
```

但这些切片不能外推成：

```text
完整文档解析支持
完整结构化同步支持
完整本地运行平台
完整生产 runtime
完整 OCR/VLM/embedding/vector/API 能力
```

---

## 1.7 当前明确没有证明的能力

下面这些能力属于理想内核目标，当前不能宣称已完成。

### 1.7.1 不能宣称完整 UNS document runtime

当前不能宣称：

```text
完整 PDF runtime
完整 Office runtime
完整 image OCR runtime
完整 HTML runtime
完整 table extraction runtime
完整 email attachment runtime
完整 spreadsheet-as-document runtime
完整 DocTree runtime
完整 Markdown/HTML export runtime
完整 document intelligence runtime
```

当前只能说：

```text
有 UNS source-level 地基。
有 safe local text/Markdown 最小路径。
有 generic backend facade。
有多文档类型 wrapper/stub/router。
有 OCR seam。
有 chunk/embed/vector staging source ground。
```

### 1.7.2 不能宣称 OCR quality

当前不能宣称：

```text
OCR 精度达标
PaddleOCR 生产可用
DeepSeek-OCR 已接入
OCR 后处理完整
reading order 完整
table reconstruction 完整
layout IoU 达标
```

当前只能说：

```text
OCR seam/source exists.
OCR quality unknown.
optional dependency runtime unknown.
```

### 1.7.3 不能宣称 VLM runtime

当前不能宣称：

```text
VLM runtime exists
DeepSeek-OCR/DeepSeek-OCR-2 integrated
LocalDocumentVLM exists
GPU runtime exists
provider/model download exists
VLM table repair exists
VLM DocTree repair exists
```

当前只能说：

```text
zephyr-vlm is inert/current factual source state.
VLM future plane is not current runtime.
```

### 1.7.4 不能宣称 complete IT connector platform

当前不能宣称：

```text
Airbyte-like full platform
hosted catalog
connector marketplace
public sync API
distributed sync runtime
CDC platform
exactly-once
global state service
```

当前只能说：

```text
local structured-flow source ground exists.
bounded source readers exist.
structured read/sync contracts exist.
checkpoint/resume/projection/handoff source ground exists.
```

### 1.7.5 不能宣称 production ingest runtime

当前不能宣称：

```text
production scheduler
distributed worker fleet
global queue service
durable lease protocol
exactly-once delivery
transactional fanout
public API
billing/quota
production observability/SLO
```

当前只能说：

```text
local/operator runner/queue/worker/delivery/replay source ground exists.
```

### 1.7.6 不能宣称 production benchmark authority

当前不能宣称：

```text
OCR benchmark authority
document quality benchmark authority
IT sync benchmark authority
runtime SLO authority
production scoring authority
```

当前只能说：

```text
benchmark/quality remains an ideal target unless specific corpora, metrics, thresholds, and run evidence exist.
```

---

## 1.8 当前 source-ledger 对理想内核的价值

source-ledger v1 的价值不是“证明一切”，而是提供四个基础。

### 1.8.1 防止空想

它告诉我们：

```text
当前源码实际有哪些包。
当前源码实际有哪些文件。
当前源码实际有哪些 wrappers/adapters/contracts/runtimes/destinations.
```

这防止理想蓝图完全脱离当前项目结构。

### 1.8.2 防止过度声明

它反复区分：

```text
module_exists != capability_ready
contract_exists != runtime_ready
wrapper_exists != parser_quality_proven
staging_exists != runtime_platform
```

这防止主线再次把治理 artifact 当作能力。

### 1.8.3 提供扩展锚点

它告诉后续理想能力应该接在哪里。

例如：

```text
UNS 文档类型能力应锚定 partition wrappers / service / backend / output bridge。
OCR/Layout 应锚定 OCR seam / image preflight / local_unstructured backend。
VLM 应锚定 zephyr-vlm 未来 plane，而不是污染 uns core。
IT connector 应锚定 service / sources / structured_read / sync_runtime。
Ingest runtime 应锚定 runner / worker / queue / delivery / workflow。
Core contract cleanup 应锚定 contracts/v2 usage map。
```

### 1.8.4 暴露未知项

它把未知项保留为 unknown，而不是猜。

例如：

```text
live_external_service_unknown
optional_dependency_runtime_unknown
parser_quality_unknown
OCR_quality_unknown
production_concurrency_unknown
transaction_compensation_unknown
reverse_contract_consumption_unknown
```

这些 unknown 正是后续测试、benchmark、integration、production readiness 的输入。

---

## 1.9 当前源码地基与理想内核的映射表

| 理想 plane                 | 当前源码地基                                                      |                      当前成熟度 | 不可过度声明                        |
| ------------------------ | ----------------------------------------------------------- | -------------------------: | ----------------------------- |
| Core Contract Plane      | `zephyr-core` v1/v2 contracts                               |       L2-L3，部分被 runtime 消费 | 不等于全部 stable API              |
| Source Acquisition Plane | UNS sources / IT source readers                             |                      L2-L3 | 不等于 hosted connector platform |
| Route / Capability Plane | flow_kind、partition auto、boundary registries                |                      L1-L3 | 不等于完整 route brain             |
| UNS Runtime              | service/backend/safe local partition/wrappers               |    L2-L4，局部 local behavior | 不等于完整 document runtime        |
| IT Runtime               | service/sync_runtime/sources/checkpoint                     |                   L3-L4 局部 | 不等于 Airbyte-like platform     |
| OCR/Layout               | OCR agents / PaddleOCR helper / image preflight             |                 L2-L3 seam | 不等于 OCR quality               |
| VLM/Provider             | `zephyr-vlm` inert; core provider contracts                 |                      L1-L2 | 不等于 VLM runtime               |
| Chunk/Embedding/Vector   | chunking/embedding/vector staging                           |                      L2-L3 | 不等于 vector runtime            |
| Ingest Execution         | task/runner/flow/delivery/queue/worker                      |       L3-L4 local/operator | 不等于 production scheduler      |
| Artifact/Evidence        | artifacts/run_meta/receipt/usage/batch report               |       L3-L4 local/operator | 不等于 public API                |
| Destination Delivery     | filesystem + external destinations + fanout                 | L2-L4 local/external-gated | 不等于 transaction/exactly-once  |
| API/Product              | platform/API contracts, zephyr-api excluded/empty elsewhere |                      L1-L2 | 不等于 product API               |
| Production Runtime       | local queue/worker/SQLite                                   |                L2-L4 local | 不等于 production readiness      |

---

## 1.10 当前源码地基对后续蓝图的约束

完整理想内核可以大胆，但不能无锚点。

后续设计必须遵守：

```text
1. 理想 UNS 必须解释如何从当前 partition wrappers / backend / safe local path 演进，而不是重造一个孤立系统。
2. 理想 OCR 必须解释如何与当前 OCR seam 和 output contract 对接，而不是直接让模型输出最终结果。
3. 理想 VLM 必须解释如何从 inert zephyr-vlm package 进入 provider-gated plane，而不是混入 uns-stream internals。
4. 理想 IT 必须解释如何从当前 local structured-flow 走向 spec/check/discover/read/state/write，而不是直接宣称 Airbyte-like。
5. 理想 Ingest 必须解释 local runner/queue/worker/delivery 如何升级为 production runtime，而不是跳过本地证据。
6. 理想 Core 必须解释 contracts/v2 如何分层，而不是继续平面扩张。
7. 理想 API 必须等待 public output / job view / artifact view / source/destination identity 稳定。
8. 理想 benchmark 必须定义 corpus、metric、threshold、run evidence。
```

---

## 1.11 当前基线中的主要风险

### 1.11.1 文件存在造成能力幻觉

风险：

```text
partition/pdf.py exists
=> PDF 支持
```

正确：

```text
partition/pdf.py exists
=> PDF wrapper exists
=> parser quality not proven
=> dependency/runtime behavior needs validation
```

### 1.11.2 Contract 存在造成 runtime 幻觉

风险：

```text
vlm_provider_contracts.py exists
=> VLM provider runtime exists
```

正确：

```text
VLM provider contract exists
=> provider shape represented
=> runtime not current unless zephyr-vlm/provider implementation exists and tests prove it
```

### 1.11.3 Local runner 造成 production 幻觉

风险：

```text
worker_runtime.py exists
=> production worker system exists
```

正确：

```text
local worker source exists
=> single-process/local behavior may exist
=> fleet/scheduler/lease/backpressure not proven
```

### 1.11.4 Destination modules 造成 delivery 幻觉

风险：

```text
kafka.py / s3.py / opensearch.py exists
=> production delivery supported
```

正确：

```text
destination module exists
=> source-level connector path exists
=> dependency/live service/runtime quality unknown
=> transaction/exactly-once not proven
```

### 1.11.5 PublicElement 造成 full output 幻觉

风险：

```text
PublicElementV1 exists
=> complete document public output exists
```

正确：

```text
PublicElementV1 exists
=> row-level public contract exists
=> DocTree, HTML, Markdown, table/image exports still need design and proof
```

---

## 1.12 当前基线如何用于后续 16 个 Part

后续每个 Part 都应从这三句话开始隐含执行：

```text
1. 当前源码地基是什么？
2. 理想目标是什么？
3. 中间差距是什么？
```

例如：

### Part 05 UNS Document Runtime

必须分清：

```text
当前：
  safe local text/Markdown
  generic backend facade
  wrappers/stubs

理想：
  25 类左右文档类型
  OCR/Layout/VLM/Postprocess/DocTree/Derived Export

差距：
  parser quality
  table/layout
  golden corpus
  output unification
```

### Part 07 OCR / Layout

必须分清：

```text
当前：
  OCR seam / helper / unknown quality

理想:
  OCR runtime / layout / table / reading order / benchmark

差距:
  corpus, metrics, backend integration, postprocess, evidence mapping
```

### Part 08 VLM / Model Provider

必须分清：

```text
当前:
  zephyr-vlm inert
  contracts exist

理想:
  LocalDocumentVLM / provider / DeepSeek-OCR candidate / MinerU-like postprocessor

差距:
  provider interface, mock, no-download, GPU, output mapping, benchmark
```

### Part 12 Ingest Runtime

必须分清：

```text
当前:
  local/operator runner/queue/worker/delivery

理想:
  production runtime with durability/recovery/backpressure

差距:
  lease, visibility timeout, queue backend, metadata store, artifact store, worker pool, SLO
```

---

## 1.13 当前基线的正式声明模板

后续任何文档需要引用当前现状时，应使用模板：

```text
Current baseline:
  Based on Current Source Reality Ledger v1, this capability has [source status].
  Current source proves [specific evidence].
  Current source does not prove [specific exclusions].
  Current behavior proof is [known / unknown / fixture-proven].
  Current production status is [not supported / candidate / supported].
```

示例：

```text
Current baseline:
  UNS partition type wrappers exist for many file types.
  Current source proves wrappers/stubs/routers exist and some delegate to service.partition_file.
  Current source does not prove parser quality, optional dependency availability, OCR quality, table extraction quality, or PublicElementV1 output for every type.
  Current production status is not supported from source alone.
```

---

## 1.14 当前基线与理想蓝图的最终关系

当前基线是地基。理想蓝图是目标建筑。行为证明是施工验收。生产证明是交付验收。

四者关系：

```text
Source Reality Ledger
  -> tells what source currently contains

Behavior Tests / Golden Fixtures
  -> tell what current behavior is proven

Ideal Kernel Blueprint
  -> tells what the target architecture should be

Production Readiness
  -> tells what is safe to operate in production
```

不能混用。

错误链路：

```text
Ideal blueprint says OCR/VLM should exist
  -> therefore current Zephyr has OCR/VLM
```

正确链路：

```text
Ideal blueprint says OCR/VLM should exist
  -> current ledger says OCR seam exists but VLM is inert
  -> gap is OCR/VLM runtime + benchmark + provider gate + output mapping
  -> future implementation must close that gap
```

---

## 1.15 Part 01 结论

当前 Zephyr 不是空项目，也不是完整理想内核。

当前最准确判断：

```text
Zephyr 当前拥有 local-first dual-flow source substrate：
  - zephyr-core 提供 contract/type/policy 地基
  - uns-stream 提供文档 source、partition、safe local output、chunk/embed/vector staging 地基
  - it-stream 提供 local structured read、checkpoint、resume、projection/handoff 地基
  - zephyr-ingest 提供 local/operator task、runner、delivery、queue/worker、artifact/replay 地基
  - zephyr-vlm 目前是 inert sentinel，不是 runtime
```

当前不能宣称：

```text
完整 document intelligence runtime
完整 OCR/Layout quality
完整 VLM provider runtime
完整 Airbyte-like structured sync platform
完整 production scheduler
完整 public API/product surface
完整 production benchmark authority
```

后续完整理想内核必须以当前 source-ledger 为地基，但不能被当前局部地基限制住目标设计。

最重要的分离原则：

```text
Current source reality tells us where we are.
Ideal kernel blueprint tells us where we should go.
Behavior proof tells us what truly works now.
Production readiness tells us what can be safely operated.
```

[Part 01 完]
下一批：Part 02 — Core Contract Plane：内核法典
