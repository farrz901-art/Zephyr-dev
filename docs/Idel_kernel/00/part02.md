# Zephyr Ideal Kernel Blueprint v1 — Part 02

# Core Contract Plane：内核法典

## 2.1 本批范围

本批定义 Zephyr 理想内核中的 **Core Contract Plane**。

Core Contract Plane 是 Zephyr 的“法典层”。它不是运行时，不执行 parser，不跑 worker，不连 source，不写 destination，不调用 OCR，不调用 VLM，不暴露 Web/API 产品面。它负责定义所有跨包、跨流、跨运行阶段都必须遵守的数据结构、语义边界、版本规则、校验规则、兼容性规则和成熟度规则。

本批回答：

1. `zephyr-core` 在理想内核中应该承担什么职责。
2. `zephyr-core` 不应该承担什么职责。
3. Core contracts 应该如何分层。
4. v1 / v2 / future contracts 应该如何演进。
5. public output、machine evidence、runtime state、source/destination、OCR/VLM/provider、workflow、API、production readiness 等 contract 应该如何组织。
6. contract 如何防止误读、误用和扩张失控。
7. contract 如何支持 UNS、IT、Ingest、OCR、VLM、API、Production Runtime。
8. contract 的 schema version、validator、canonical JSON、hash、migration、compatibility、deprecation 应如何设计。
9. Core 如何成为理想内核稳定演进的“法典”，而不是历史包袱和符号垃圾桶。

本批不展开：

* UNS 文档解析具体策略。
* IT source connector 具体协议。
* Ingest runner/worker 实现。
* OCR/VLM 具体模型。
* API endpoint 设计。
* 生产部署细节。

这些将在后续 Part 逐层展开。

---

## 2.2 Core Plane 的一句话定义

Core Contract Plane 是：

```text id="5ypfqz"
Zephyr 内核所有跨包语义、公共输出、机器证据、运行状态、策略、错误、版本和兼容性规则的唯一法典层。
```

它的目标是：

```text id="7wdd8a"
任何 Zephyr 能力，只要要跨 package、跨 runtime、跨 artifact、跨 API、跨版本、跨测试、跨生产部署传播，就必须有明确 contract。
```

它必须保证：

```text id="j2cm3c"
1. 每个公共输出有稳定 schema。
2. 每个内部 evidence 有可审计 shape。
3. 每个 runtime 状态有生命周期语义。
4. 每个 source/destination 有 identity 与 capability 描述。
5. 每个 error/failure/retry 有统一词汇。
6. 每个 contract 有成熟度 tier。
7. 每个 schema 有版本。
8. 每个 breaking change 有迁移路径。
9. 每个 public/internal/governance/fixture 符号边界清楚。
```

Core 的终极职责不是“多放 contract”，而是：

```text id="4qhlbt"
让 Zephyr 的每条能力路径都能被稳定描述、验证、迁移、审计和生产化。
```

---

## 2.3 Core Plane 不是什么

### 2.3.1 Core 不是 runtime

Core 不应该执行：

```text id="veimn9"
partition_file
run_ocr
run_vlm
read_source
write_destination
claim_queue
run_worker
deliver_payload
start_api_server
```

如果 core 开始持有运行时逻辑，会导致：

```text id="8mnst5"
contract 与 implementation 耦合
runtime 依赖反向污染
测试边界混乱
package ownership 失效
future compatibility 难以维护
```

### 2.3.2 Core 不是 feature package

Core 不应该变成：

```text id="5xwe2m"
document parser package
structured connector package
embedding provider package
VLM provider package
destination package
pipeline runner package
API package
```

这些属于其他 plane：

```text id="2ru47j"
UNS -> document runtime
IT -> structured sync runtime
Ingest -> execution/delivery runtime
VLM -> model/provider runtime
API -> public/operator surface
```

Core 只定义它们交互时的 lawbook。

### 2.3.3 Core 不是 planning dumping ground

理想状态下，planning/governance contract 可以存在，但必须隔离。

错误：

```text id="70qcxi"
doc_runtime_plan_contracts
vlm_runtime_plan_contracts
production_acceptance_plan_contracts
platform_api_plan_contracts
```

和真实 runtime contracts 混在同一个 public-looking export surface 下，导致：

```text id="7qbfys"
计划看起来像实现
readiness 看起来像能力
fixture 看起来像 public API
future provider 看起来像 current runtime
```

Core 的治理类 contract 必须进入 governance namespace，并带成熟度：

```text id="mnw74x"
planning_governance
not_runtime
not_public_api
not_capability_ready
```

### 2.3.4 Core 不是 fixture host

Fixtures 可以在 core 中存在，用于 contract tests、golden examples、compatibility checks，但它们不应该通过 stable runtime export 泄露给生产代码。

错误：

```text id="d1u4kv"
runtime package imports valid_*_fixture_v1
```

正确：

```text id="nb5l9a"
tests import fixtures
runtime imports validators/contracts only
```

### 2.3.5 Core 不是 API 产品层

Core 可以定义：

```text id="sjjvid"
PublicJobViewV1
PublicArtifactViewV1
SourceViewV1
SyncViewV1
```

但不能因此宣称 API 已存在。API 是 public surface implementation，属于 API/Product Plane。

---

## 2.4 Core Plane 的理想包结构

理想 `zephyr-core` 不应该长期只有一个巨大 `contracts/v2/__init__.py` 平面导出。它应该有分层 namespace。

建议目标结构：

```text id="gx8mqr"
zephyr_core/
  __init__.py

  base/
    ids.py
    versions.py
    time.py
    errors.py
    run_context.py

  public/
    elements.py
    chunks.py
    document_tree.py
    tables.py
    images.py
    records.py
    job_view.py
    artifact_view.py
    source_view.py
    sync_view.py

  runtime/
    task.py
    route.py
    worker.py
    queue.py
    runner.py
    pipeline.py
    module_runtime.py
    lifecycle.py
    health.py

  source/
    identity.py
    source_artifact.py
    source_spec.py
    credential_ref.py
    permission_snapshot.py
    source_capability.py

  destination/
    identity.py
    payload.py
    receipt.py
    destination_spec.py
    delivery_policy.py

  evidence/
    artifact_ref.py
    artifact_manifest.py
    lineage.py
    run_manifest.py
    parser_report.py
    ocr_report.py
    vlm_report.py
    layout_report.py
    retry_decision.py
    dlq_record.py
    benchmark_report.py
    trace_event.py

  quality/
    document_quality.py
    ocr_quality.py
    table_quality.py
    layout_quality.py
    sync_quality.py
    runtime_quality.py

  provider/
    provider_config.py
    model_card.py
    provider_readiness.py
    gpu_profile.py
    model_asset.py

  policy/
    retry.py
    idempotency.py
    retention.py
    visibility.py
    security.py
    provider.py
    rate_limit.py

  governance/
    plans.py
    readiness.py
    audits.py
    acceptance.py

  fixtures/
    ...

  compatibility/
    v1.py
    migrations.py
    deprecations.py
```

这个结构的目标不是立即重构当前源码，而是定义理想方向：

```text id="8k0yj3"
stable runtime contracts 与 planning/governance/fixture/support 必须长期分层。
```

---

## 2.5 Core Plane 的 contract tier 体系

每个 contract 必须有 tier。不能只靠文件名判断成熟度。

### 2.5.1 Tier 0：base primitive

基础类型，所有 package 都可安全使用。

示例：

```text id="4prxwq"
DocumentRef
RunContext
ErrorCode
ZephyrError
PartitionStrategy
PipelineVersion
SchemaVersion
```

要求：

```text id="kmqulf"
极稳定
低依赖
不引用 runtime
不引用 planning
不引用 fixtures
```

### 2.5.2 Tier 1：stable runtime contract

当前 runtime 可以依赖。

示例：

```text id="xla85m"
RunMeta
DeliveryPayload
DeliveryReceiptSummary
BatchReport
HealthCheckResult
Lifecycle
WorkerPhase
ModuleRunInput
ModuleRunOutput
```

要求：

```text id="2tsc9c"
有 schema version
有 validator
有至少一个 runtime consumer
有 compatibility policy
```

### 2.5.3 Tier 2：public output contract

面向用户/API/下游系统。

示例：

```text id="qx895q"
PublicElementV1
PublicChunkV1
PublicDocumentTreeV1
PublicJobViewV1
PublicArtifactViewV1
PublicSyncRecordV1
```

要求：

```text id="3c1j0d"
严格拒绝 unknown top-level keys
严格禁止 secret-like metadata
支持 canonical JSON
支持 public-safe error
支持 version migration
```

### 2.5.4 Tier 3：machine evidence contract

内部证据，通常不直接公开。

示例：

```text id="tax64p"
OCRReport
VLMObservation
RouteDecision
ParserReport
RetryDecision
DLQRecord
WorkerTrace
ArtifactLineage
BenchmarkEvidence
```

要求：

```text id="ce9jdp"
可审计
可重放
可脱敏
可关联 run/source/artifact
默认 internal visibility
```

### 2.5.5 Tier 4：internal support contract

支持内部 pipeline、artifact、registry、bridge、staging 的 contract。

示例：

```text id="encw2u"
ArtifactRegistry
PipelineBridge
FileArtifactPartition
SourceArtifactRuntime
VectorPayload
ChunkingStrategyRegistry
```

要求：

```text id="oy7kk7"
不承诺 public API
可被 runtime package 使用
必须标 internal_support
```

### 2.5.6 Tier 5：provider/model contract

定义 provider、model、runtime profile、GPU、download、cost、safety。

示例：

```text id="44dupr"
VLMProviderConfig
EmbeddingProviderConfig
ModelCard
GpuProfile
ModelAssetPolicy
ProviderReadiness
```

要求：

```text id="gvdwdm"
contract existence 不等于 provider runtime
必须有 no-download/no-network 默认策略
必须有 safety/license/cost boundary
```

### 2.5.7 Tier 6：governance/planning contract

只用于规划、readiness、audit、acceptance。

示例：

```text id="6b775v"
DocRuntimePlan
VlmRuntimePlan
ProductionAcceptancePlan
RouteCapabilityPlan
PlatformPublicContractPlan
```

要求：

```text id="lu5sxc"
不被 runtime package import
不得出现在 stable runtime export
必须标 not_runtime
必须标 governance
```

### 2.5.8 Tier 7：fixture/test support

测试数据、valid fixtures、example payloads。

要求：

```text id="upadd2"
tests only
not runtime
not production
not public API
```

### 2.5.9 Tier 8：legacy/compatibility

用于兼容旧 v1/v2 shape。

要求：

```text id="qp4noa"
明确 compatibility window
明确 deprecation condition
明确 migration helper
```

---

## 2.6 Core Plane 的核心 contract families

### 2.6.1 Identity contracts

所有内核对象必须有稳定 identity。

需要定义：

```text id="cqeswo"
DocumentId
SourceId
ArtifactId
RunId
TaskId
ChunkId
ElementId
RecordId
DestinationId
ProviderId
WorkerId
CheckpointId
```

原则：

```text id="w6r3o3"
1. ID 必须 path-safe when used in filesystem.
2. ID 生成必须 deterministic where possible.
3. ID 不能包含 raw secret。
4. ID 必须支持 provenance。
```

### 2.6.2 Version contracts

每个 schema 必须显式 version。

应有：

```text id="qq4hy4"
schema_version
contract_version
pipeline_version
runtime_version
producer_version
source_version
model_version
```

原则：

```text id="ac9zxy"
schema_version 用于数据结构兼容。
pipeline_version 用于处理链路可复现。
model_version 用于 provider/model evidence。
producer_version 用于 artifact 生产者追踪。
```

### 2.6.3 Error contracts

错误必须统一词汇。

需要定义：

```text id="qxvszl"
ErrorCode
FailureKind
Retryability
PublicError
OperatorError
InternalError
```

错误层次：

```text id="vdc2t2"
source_error
route_error
parser_error
ocr_error
vlm_error
it_read_error
artifact_error
delivery_error
queue_error
worker_error
provider_error
security_error
```

每个 error 必须包括：

```text id="d7dvse"
code
message
public_message
retryable
failure_kind
source_ref
artifact_ref
run_id
details_internal
```

禁止：

```text id="sgrrix"
raw exception dump into public output
secret in error details
provider raw response in public error
```

### 2.6.4 Source contracts

理想 Source contracts：

```text id="80hy0k"
SourceIdentityV1:
  source_id
  source_kind
  namespace
  external_id
  uri
  version
  owner
  permission_snapshot_ref

SourceArtifactV1:
  artifact_id
  source_id
  filename
  extension
  mime_type
  size_bytes
  sha256
  materialized_uri
  created_at
  modified_at
  credential_ref
  parent_artifact_ref

SourceCapabilityV1:
  source_kind
  supports_check
  supports_discover
  supports_read
  supports_incremental
  supports_attachments
  supports_permissions
  supports_versioning
```

必须同时覆盖 UNS sources 与 IT sources。

UNS Source 不只有 local file，理想中包括：

```text id="qf037l"
HTTP document
S3 object
Git file
Google Drive file/folder
Confluence page
SharePoint/OneDrive
Notion
Dropbox
Email/IMAP
Web page
Zip archive
```

IT Source 包括：

```text id="j1mfsh"
HTTP cursor API
PostgreSQL
MySQL
SQLite
ClickHouse
MongoDB
Kafka
S3 CSV/NDJSON
local JSON
Airbyte message JSON
```

### 2.6.5 Route contracts

Route 是决策法典。

理想 `RouteDecisionV1`：

```text id="n9w9hp"
RouteDecisionV1:
  schema_version
  route_id
  task_id
  source_ref
  flow_kind: uns | it | hybrid
  input_kind
  strategy
  backend_id
  ocr_policy
  vlm_policy
  postprocess_policy
  chunk_policy
  embedding_policy
  vector_policy
  output_policy
  fallback_policy
  unsupported_reason
  cost_estimate
  latency_estimate
  quality_target
  risk_flags
```

必须支持：

```text id="9imukc"
same file different intent
same source different output
fallback
degradation
unsupported classification
```

禁止：

```text id="0zv6sy"
根据文件后缀直接硬判所有能力 ready
根据 provider contract 直接启 VLM
根据 OCR seam 直接启 OCR
```

### 2.6.6 Public document output contracts

核心：

```text id="jo9frz"
PublicElementV1
PublicChunkV1
PublicDocumentTreeV1
PublicTableV1
PublicImageRefV1
PublicLayoutRefV1
```

#### PublicElementV1

理想字段：

```text id="3uyxu5"
schema_version
element_id
document_id
type
text
metadata
source_refs
evidence_refs
confidence
order
page_span
parent_id
```

元素类型：

```text id="m841r3"
NarrativeText
Title
ListItem
Table
Image
FigureCaption
Header
Footer
PageBreak
CodeBlock
Formula
EmailHeader
AttachmentRef
SpreadsheetTable
UncategorizedText
```

#### PublicDocumentTreeV1

理想字段：

```text id="hw95xi"
document_id
root_node_id
nodes
edges
reading_order
sections
tables
images
attachments
metadata
```

DocTree 是后处理、HTML、Markdown、RAG chunk 的关键，不应该只停在 row-level elements。

#### PublicTableV1

理想字段：

```text id="vg6cap"
table_id
caption
page_span
bbox
html
cells
row_count
column_count
header_rows
merged_cells
confidence
source_element_ids
evidence_refs
```

#### PublicImageRefV1

理想字段：

```text id="j5690o"
image_id
page_number
bbox
caption
alt_text
linked_text_refs
artifact_ref
evidence_refs
```

### 2.6.7 IT structured contracts

理想 contract families：

```text id="o5gwzy"
ItSourceSpecV1
ItCheckResultV1
ItDiscoverRequestV1
ItDiscoverResultV1
ItCatalogV1
ItConfiguredCatalogV1
ItStreamV1
ItStreamSchemaV1
ItReadRequestV1
ItRecordEnvelopeV1
ItReadBatchV1
ItStateCheckpointV1
ItReadResultV1
ItSchemaDriftReportV1
ItResumePlanV1
```

必须区分：

```text id="6wjkcy"
record data
record metadata
source position
checkpoint state
logs
errors
projection
handoff
```

### 2.6.8 OCR/Layout contracts

理想 OCR contracts：

```text id="c87c0v"
OCRPageResultV1
OCRBlockV1
OCRLineV1
OCRTokenV1
LayoutRegionV1
ReadingOrderV1
TableCandidateV1
OCRQualityReportV1
```

字段：

```text id="tvjz41"
page_number
bbox
text
confidence
language
engine
reading_order
region_type
source_image_ref
```

OCR contract 不等于 OCR runtime。它只定义 output shape。

### 2.6.9 VLM/Model Provider contracts

理想 VLM contracts：

```text id="dzhz03"
VLMProviderConfigV1
VLMRequestV1
VLMResponseV1
VLMObservationV1
VLMEnrichmentV1
VLMRepairCandidateV1
ModelCardV1
ModelAssetPolicyV1
GpuRuntimeProfileV1
ProviderReadinessV1
```

必须包含：

```text id="rd6trh"
provider_id
model_id
runtime_profile
input_modality
output_schema
timeout
cost_estimate
license_ref
safety_flags
no_download_default
no_network_default
gpu_requirement
```

禁止：

```text id="n6d1eq"
provider/model contract 被 runtime 自动使用
raw prompt/response 进入 public metadata
model download 默认开启
```

### 2.6.10 Artifact/Evidence contracts

理想 evidence contracts：

```text id="4mr4wu"
ArtifactRefV1
ArtifactManifestV1
EvidenceBundleV1
LineageEdgeV1
ParserReportV1
OCRReportV1
VLMReportV1
LayoutReportV1
RouteEvidenceV1
RetryDecisionV1
DLQRecordV1
ReplayReceiptV1
BenchmarkEvidenceV1
```

每个 evidence 必须带：

```text id="wnnb8u"
run_id
task_id
source_refs
artifact_refs
producer
timestamp
visibility
schema_version
```

### 2.6.11 Ingest/runtime contracts

理想 runtime contracts：

```text id="gzt2pr"
TaskV1
TaskInputV1
TaskExecutionV1
FlowResultV1
RunnerConfigV1
WorkerLeaseV1
WorkerHeartbeatV1
QueueMessageV1
RetryPolicyV1
BackoffPolicyV1
IdempotencyKeyV1
RunIndexV1
BatchReportV1
UsageRecordV1
```

### 2.6.12 Destination/Delivery contracts

理想 delivery contracts：

```text id="h9uvj2"
DeliveryPayloadV1
DeliveryReceiptV1
DeliveryReceiptSummaryV1
DestinationSpecV1
DestinationIdentityV1
FanoutReceiptV1
PartialFailureV1
CompensationPlanV1
```

必须区分：

```text id="e9y39q"
shared_summary = stable local/operator summary
details = destination-specific diagnostics
public_receipt = sanitized public subset
```

---

## 2.7 Contract 的生命周期

每个 contract 必须经历生命周期。

```text id="9z0jj1"
draft
experimental
internal
stable_runtime
public_stable
deprecated
removed
```

### 2.7.1 draft

只用于设计。

禁止 runtime 依赖。

### 2.7.2 experimental

可以由实验模块使用，但不得 public exposure。

### 2.7.3 internal

runtime 内部可以使用，但不承诺 public API。

### 2.7.4 stable_runtime

核心 runtime 可使用，有兼容性要求。

### 2.7.5 public_stable

可暴露给 API/product/downstream，有严格兼容要求。

### 2.7.6 deprecated

仍兼容，但有迁移路径。

### 2.7.7 removed

只在 major break 或明确 migration 后移除。

---

## 2.8 Schema versioning 规则

每个 contract 都要有版本策略。

### 2.8.1 Schema version 字段

所有序列化输出必须包含：

```text id="4xnnc7"
schema_version
```

或通过 artifact manifest 指定。

### 2.8.2 版本升级规则

```text id="pov3or"
Add optional field -> minor compatible
Add required field -> breaking
Change field type -> breaking
Remove field -> breaking
Rename field -> breaking
Widen enum -> compatible if consumer tolerant
Narrow enum -> breaking
```

### 2.8.3 Canonical JSON

需要 hash、snapshot、golden 的 contract 必须定义 canonical JSON。

例如：

```text id="5fywmb"
canonical_public_element_json_v1
canonical_it_read_result_json_v1
canonical_chunk_json_v1
canonical_artifact_manifest_json_v1
```

### 2.8.4 Hashing

Hash 必须基于 canonical representation。

```text id="ct8xg5"
sha256(canonical_json)
```

禁止基于：

```text id="n1nx7a"
dict iteration order
non-deterministic timestamp
absolute local path
random object repr
```

---

## 2.9 Validator 规则

每个 public/stable contract 应有 validator。

Validator 必须检查：

```text id="tr3eeu"
schema_version
required keys
unknown keys policy
enum values
path-safe IDs
JSON serializability
secret-like keys
metadata visibility
artifact refs
source refs
public/internal separation
```

### 2.9.1 Unknown keys

Public contracts 应默认拒绝 unknown top-level keys。

Internal evidence 可以允许 controlled extension，但必须 namespace。

### 2.9.2 Secret-like checks

所有 public metadata 必须拒绝：

```text id="6r5xnq"
token
secret
password
api_key
authorization
credential
private_key
cookie
```

### 2.9.3 Path-safe IDs

用于 filesystem/object store 的 ID 必须 path-safe。

禁止：

```text id="cd33fg"
/ \ .. null byte whitespace-heavy unicode control chars
```

### 2.9.4 Error policy

Validator failure 应输出：

```text id="z2wrde"
error code
field path
reason
public-safe message
```

---

## 2.10 Contract consumer map

Core 必须维护 consumer map。

每个 contract 应知道：

```text id="nmy3pp"
direct consumers
runtime consumers
test-only consumers
re-export only
planning-only
unknown
```

避免：

```text id="cv4o6a"
contract 存在多年，无人知道谁用
```

理想 consumer map 表：

```text id="wlkp9q"
contract_file
contract_symbols
tier
reexported
runtime_consumers
test_consumers
planning_consumers
public_exposure
risk
```

当前 QA-corrected v2 ledger 已经开始做 usage summary，这是正确方向，但理想内核需要把它制度化。

---

## 2.11 Export policy

### 2.11.1 顶层导出原则

`zephyr_core.__init__` 只应导出：

```text id="hu40fd"
base primitives
stable runtime essentials
error vocabulary
version constants
```

不应导出：

```text id="ye3on0"
planning contracts
fixtures
provider experimental contracts
platform future plans
doc runtime plan contracts
```

### 2.11.2 v2 export 原则

`contracts/v2/__init__.py` 如果保留，必须分组：

```text id="bj8ik2"
stable_runtime
public_output
internal_support
provider_contracts
governance
fixtures
compatibility
```

并且每个 group 有文档和 warning。

### 2.11.3 Future namespace export

更理想的是：

```text id="9c6qao"
from zephyr_core.public import PublicElementV1
from zephyr_core.runtime import TaskV1
from zephyr_core.evidence import ArtifactManifestV1
from zephyr_core.governance import DocRuntimePlanV1
from zephyr_core.fixtures import valid_public_element_fixture_v1
```

这样 import 路径本身表达成熟度。

---

## 2.12 Core 与 UNS 的边界

UNS 可以 import core 的：

```text id="i30ekv"
PartitionStrategy
PartitionResult
ZephyrElement
PublicElementV1
FileArtifactPartition contracts
Chunk contracts
Embedding contracts
Vector payload contracts
Module runtime contracts
ErrorCode
ZephyrError
```

UNS 不应 import core 的：

```text id="s7z2cp"
doc_runtime_plan_contracts
vlm_package_plan_contracts
production_acceptance_plan_contracts
platform_api_plan_contracts
fixtures
```

除非是在 tests 或 governance-only code。

Core 不应 import uns-stream。

---

## 2.13 Core 与 IT 的边界

IT 可以 import core 的：

```text id="noio6h"
ErrorCode
ZephyrError
RunProvenance
ArtifactRef
SourceIdentity
DestinationIdentity
```

IT 的 structured read/sync contracts 可以在 it-stream 内部定义，也可以未来升到 core。理想取决于稳定程度：

```text id="fugjmz"
如果只有 it-stream 内部使用 -> 留在 it-stream
如果 ingest/API/product/other packages 需要稳定消费 -> 升入 core public/runtime contracts
```

Core 不应依赖 it-stream runtime。

---

## 2.14 Core 与 Ingest 的边界

Ingest 可以 import core 的：

```text id="zxjwvk"
Task contracts
RunMeta
DeliveryPayload
DeliveryReceipt
BatchReport
RetryPolicy
ArtifactManifest
WorkerLifecycle
QueueMessage
ErrorCode
ZephyrError
```

Ingest 不应 import：

```text id="czscn4"
fixtures
planning/governance
VLM runtime plan as runtime capability
platform API plan as actual API
```

Ingest 自己的 local-only support boundary 不一定都要进 core。只有跨包、public、stable、API 或 production 需要共享的 shape 才应进入 core。

---

## 2.15 Core 与 VLM/OCR 的边界

Core 可以定义：

```text id="gnf5ql"
OCRPageResult
LayoutRegion
VLMObservation
VLMProviderConfig
ModelCard
ProviderReadiness
GpuProfile
ModelAssetPolicy
```

Core 不执行：

```text id="a02kxa"
run_ocr
run_vlm
download_model
load_gpu
call_provider
```

Core 的 provider/model/OCR/VLM contracts 必须标：

```text id="99dyd5"
contract only
not runtime
provider gated
```

直到对应 runtime package 真正实现、测试、readiness 通过。

---

## 2.16 Core 与 API/Product 的边界

Core 可以定义 public view：

```text id="h68dwt"
PublicJobViewV1
PublicArtifactViewV1
PublicDocumentViewV1
PublicSyncViewV1
PublicErrorV1
```

API package 实现：

```text id="w0e3gp"
HTTP endpoints
auth
tenant boundary
serialization
pagination
access control
```

Core 不得直接实现 API server。

---

## 2.17 Compatibility 与 migration

每个 breaking change 必须有 migration story。

### 2.17.1 Migration helpers

```text id="s5z9nw"
migrate_public_element_v1_to_v2
migrate_checkpoint_v1_to_v2
migrate_delivery_receipt_v1_to_v2
```

### 2.17.2 Compatibility matrix

```text id="0xbhxu"
producer_version
consumer_version
schema_version
compatible?
migration_required?
```

### 2.17.3 Deprecation metadata

```text id="31by6u"
deprecated_since
replacement
removal_not_before
migration_function
```

---

## 2.18 Contract tests

Core contract tests must cover:

```text id="k34sz7"
valid payloads
invalid payloads
unknown keys
missing required keys
secret-like metadata
canonical JSON determinism
sha256 determinism
schema version mismatch
compat migration
fixture validity
public/internal separation
```

For public contracts:

```text id="tw3sdr"
golden JSON snapshots
```

For evidence contracts:

```text id="cpt58e"
internal-only visibility checks
```

For provider contracts:

```text id="dfe5bb"
no-download/no-network default checks
```

For planning/governance contracts:

```text id="p5hlwl"
must not appear in runtime dependency map
```

---

## 2.19 Core readiness gates

A contract can move maturity tier only through gates.

### 2.19.1 Draft -> Experimental

Requirements:

```text id="no1csc"
schema defined
validator stub or explicit none
owner declared
purpose declared
not runtime public
```

### 2.19.2 Experimental -> Internal

Requirements:

```text id="rw33h2"
at least one internal consumer
validator exists
failure behavior defined
no secret leak
```

### 2.19.3 Internal -> Stable Runtime

Requirements:

```text id="qc0e5d"
runtime consumer exists
tests exist
canonical representation if serialized
compatibility policy exists
no planning/fixture dependency
```

### 2.19.4 Stable Runtime -> Public Stable

Requirements:

```text id="aa4377"
public exposure planned
security review
unknown keys policy
secret metadata policy
migration policy
golden snapshots
API/product consumer agreement
```

---

## 2.20 Core anti-drift rules

### 2.20.1 No silent export expansion

Every new export must specify:

```text id="1l0zkl"
tier
owner
consumer
public/internal
runtime/planning/fixture
```

### 2.20.2 No runtime import of governance

CI/static audit should fail if runtime packages import:

```text id="jgd8z4"
*_plan_contracts
*_plan_fixtures
production_acceptance_plan*
vlm_package_*_plan*
platform_*_plan*
```

unless explicitly marked governance-only.

### 2.20.3 No fixture import in production code

Runtime packages must not import:

```text id="64udwh"
*_fixtures.py
valid_*_fixture_v1
```

### 2.20.4 No provider enablement by contract

Provider/model/VLM/OCR contracts must not create runtime behavior.

### 2.20.5 No public exposure of internal evidence

Public contracts must not embed:

```text id="d5o5iy"
internal filesystem paths
raw credentials
provider prompts
raw responses
worker traces
debug-only details
```

---

## 2.21 Ideal Core contract registry

Core should maintain a machine-readable registry.

Example:

```text id="dc5txq"
ContractRegistryEntry:
  contract_name
  module
  symbols
  schema_version
  tier
  owner_package
  allowed_consumers
  forbidden_consumers
  public_exposure
  validator
  canonical_json
  hash_function
  migration_policy
  deprecation_status
```

Registry use cases:

```text id="c1pukp"
export policy
runtime import audit
API schema generation
documentation
compatibility checks
CI anti-drift
contract readiness report
```

---

## 2.22 Ideal Core examples

### 2.22.1 PublicElementV1

Maturity:

```text id="pqutn2"
public_output_contract
```

Required:

```text id="08ha9v"
schema_version
type enum
element_id
text
metadata
evidence refs
validator
canonical JSON
secret metadata rejection
```

Consumers:

```text id="6h3ruu"
uns-stream output bridge
chunking
API document output
derived render
```

Forbidden:

```text id="1mg0yf"
raw OCR details
raw VLM response
credentials
internal filesystem paths
```

### 2.22.2 DeliveryReceiptV1

Maturity:

```text id="mqcg73"
runtime/evidence contract
```

Required split:

```text id="m31hdc"
shared_summary:
  stable operator summary

details:
  destination-specific diagnostics

public_receipt:
  sanitized subset if exposed later
```

Forbidden:

```text id="kisk1c"
treating details dict as public stable schema
```

### 2.22.3 VLMProviderConfigV1

Maturity:

```text id="jd0sy0"
provider contract, not runtime
```

Required:

```text id="42tl17"
provider_id
model_id
input limits
output schema
timeout
cost
license
safety
download policy
network policy
gpu profile
```

Forbidden:

```text id="udc4ee"
auto-enabling provider runtime
```

### 2.22.4 CheckpointV1

Maturity:

```text id="zhl5bx"
structured runtime/evidence contract
```

Required:

```text id="j2s394"
checkpoint_kind
stream
cursor_field
cursor_value
source_position
parent_checkpoint
identity_key
compatibility
```

Forbidden:

```text id="92ecvf"
claiming distributed exactly-once from local checkpoint artifact
```

---

## 2.23 Core Plane 的最终验收标准

Core Plane 达到理想形态时，应满足：

```text id="sb9dxr"
1. 所有 contracts 有 tier。
2. 所有 serializable contracts 有 schema_version。
3. public/stable contracts 有 validator。
4. 需要 hash 的 contracts 有 canonical JSON。
5. 每个 contract 有 owner。
6. 每个 contract 有 consumer map。
7. planning/governance 与 runtime 分离。
8. fixtures 与 runtime 分离。
9. provider/model contracts 与 runtime enablement 分离。
10. v2 flat export 不再制造误解。
11. public output contract 不泄漏 internal evidence。
12. machine evidence contract 可审计、可回放、可脱敏。
13. breaking changes 有 migration。
14. deprecated contracts 有 removal policy。
15. CI 能阻止 runtime import planning/fixtures。
```

---

## 2.24 Part 02 结论

Core Contract Plane 的理想定位：

```text id="tyxhl2"
Core 是 Zephyr 的法典，不是运行时。
Core 定义稳定语言，不执行能力。
Core 约束 UNS、IT、Ingest、OCR、VLM、API、Production 的交互。
Core 的成败决定 Zephyr 是否能长期演进而不再次陷入 plan/contract/runtime 混乱。
```

当前源码地基已经有大量 core contract 面，但也暴露出 flat export、planning/governance/fixture/runtime 混合的问题。理想 Core 不应继续膨胀，而应走向：

```text id="7j7iay"
分层 namespace
明确 maturity tier
明确 schema/validator/canonical/hash
明确 consumer map
明确 compatibility/migration/deprecation
明确 public/internal/evidence/governance/fixture 边界
```

一句话：

```text id="l3a37y"
没有干净的 Core Contract Plane，就不会有稳定的 Zephyr 内核。
```

[Part 02 完]
下一批：Part 03 — Source Acquisition Plane：UNS 与 IT 双 Source 体系
