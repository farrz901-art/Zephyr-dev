# Zephyr Ideal Kernel Blueprint v1 — Part 00

# 总纲：理想内核定义、边界、成熟度体系

## 0.1 本批范围

本批是完整理想 Zephyr 内核蓝图的总纲。它负责回答：

1. Zephyr 理想内核到底是什么。
2. Zephyr 理想内核不是什么。
3. 当前源码现实、当前行为证明、理想目标之间如何分离。
4. 后续所有能力描述必须遵守哪些成熟度等级。
5. 后续所有模块、功能、文档、测试、运行时、OCR、VLM、Source、Ingest、API、生产化能力如何避免再次混淆。
6. 为什么主线过去会因为细节不足而偏航，以及新蓝图如何防止再次偏航。

本批不展开以下具体实现细节：

* UNS 文档类型矩阵。
* OCR / Layout / 表格 / 阅读顺序。
* VLM / DeepSeek-OCR / MinerU-like 路线。
* IT 结构化同步协议。
* Ingest runner / worker / queue / delivery。
* HTML / Markdown / DocTree derived export。
* API / product / production readiness。

这些会在后续批次逐一展开。

本批只建立共同语言和边界纪律。

---

## 0.2 Zephyr 理想内核的一句话定义

Zephyr 理想内核是：

```text
一个 source-aware、route-driven、dual-flow、contract-governed、evidence-preserving、quality-measured、provider-gated、production-upgradable 的上游数据内核。
```

展开后：

```text
Zephyr 是一个统一处理非结构化文档流 UNS 与结构化同步流 IT 的上游数据内核。

它从多种 Source 获取文档或结构化数据，
通过 Route / Capability Plane 判断处理路径，
通过 UNS / IT 双流执行实际处理，
通过 OCR / Layout / VLM / Post-processing / Chunk / Embedding / Vector 等能力层增强文档理解与结构化表达，
通过 Ingest Plane 组织任务、运行、artifact、delivery、recovery、observability，
通过 Core Contract Plane 约束所有公共输出、内部证据、运行时状态和兼容性，
最终产出稳定的 Public Output、Machine Evidence、Destination Delivery 与可生产化的 Runtime Profile。
```

它的核心不是“解析一个文件”，而是：

```text
让任何输入进入 Zephyr 后，都有可解释、可验证、可追踪、可回放、可交付、可升级的内核路径。
```

---

## 0.3 Zephyr 理想内核不是什么

为了避免后续再次偏航，必须先定义 Zephyr 不是什么。

### 0.3.1 Zephyr 不是单纯文档解析库

Zephyr 可以包含文档解析，但不能只等于：

```text
partition_pdf()
partition_docx()
ocr_image()
convert_to_markdown()
```

文档解析只是 UNS Document Runtime 的一部分。完整 Zephyr 还必须包含：

```text
Source acquisition
Route decision
Artifact lineage
Public output
Machine evidence
Ingest orchestration
Destination delivery
Failure recovery
Benchmark authority
Production runtime
```

### 0.3.2 Zephyr 不是单纯 ETL / ELT 工具

Zephyr 可以处理结构化同步，但不能只等于：

```text
read records from source
write records to destination
```

结构化同步只是 IT Structured Sync Runtime 的一部分。完整 Zephyr 还必须处理：

```text
非结构化文档
OCR / Layout
VLM / model provider
DocTree
HTML / Markdown derived export
RAG-oriented chunks
evidence-preserving artifacts
```

### 0.3.3 Zephyr 不是 Unstructured 的薄 wrapper

Zephyr 可以使用 Unstructured backend，但不能只等于：

```text
unstructured.partition.*
```

Unstructured backend 只能是 Zephyr 的一个 backend adapter。Zephyr 自己必须拥有：

```text
source identity
route decision
output contract
evidence contract
post-processing
quality gate
artifact model
runtime orchestration
```

### 0.3.4 Zephyr 不是 Airbyte 的简单复刻

Zephyr 可以吸收 Airbyte-like structured sync 的概念，例如 spec、check、discover、catalog、read、state、checkpoint，但 Zephyr 的目标更宽。

Airbyte-like structured sync 是 IT plane 的参考，不是 Zephyr 全部。

Zephyr 还必须覆盖：

```text
document intelligence
OCR/VLM
DocTree
HTML/Markdown derived export
RAG chunking
document evidence
multi-modal source artifacts
```

### 0.3.5 Zephyr 不是模型调用平台

VLM、OCR、embedding provider 都只是内核能力层，不是内核本身。

禁止把 Zephyr 变成：

```text
调用某个大模型 -> 输出 Markdown
```

这种路线会丢失 contract、evidence、quality、fallback、security、artifact、runtime、replay、benchmark 等内核约束。

### 0.3.6 Zephyr 不是治理文档集合

Zephyr 可以有 planning、boundary、audit、validation、readiness 文档，但它们不能冒充能力。

```text
plan exists != implementation exists
audit exists != behavior proven
contract exists != runtime ready
validation report exists != production ready
```

---

## 0.4 当前现实、行为证明、理想目标的三层分离

完整内核蓝图必须永远分清三层。

### 0.4.1 当前源码现实：Source Reality

这层回答：

```text
当前代码里有什么？
哪些文件存在？
哪些 symbols 存在？
哪些 imports 存在？
哪些 IO side effects 从源码可见？
哪些 artifacts 从源码可见？
哪些只是 wrapper、adapter、contract、policy、stub、sentinel？
```

它的证据来源是源码账本。

这层只能说明：

```text
source_observed
```

不能说明：

```text
behavior_verified
production_supported
quality_acceptable
```

### 0.4.2 当前行为证明：Behavior Proof

这层回答：

```text
哪些代码路径已经由 tests、fixtures、golden snapshots、acceptance run、local execution 证明？
```

例如：

```text
UNS local text/Markdown partition 是否跑通过？
IT local cursor/checkpoint 是否跑通过？
Ingest local delivery 是否跑通过？
```

它的证据来源是：

```text
tests
fixtures
golden outputs
actual run artifacts
CI results
acceptance reports
```

源码存在不能代替这层。

### 0.4.3 理想目标：Ideal Kernel Target

这层回答：

```text
Zephyr 最终应该长成什么？
有哪些 plane？
有哪些模块？
有哪些质量目标？
有哪些 production profile？
有哪些 API/product/output/runtime 能力？
```

它是目标蓝图，不是当前实现。

理想目标不能反向污染当前声明。

正确表述：

```text
当前源码已有 X 的地基。
当前测试已证明 Y 的最小行为。
理想内核最终需要 Z。
```

错误表述：

```text
理想内核需要 Z，所以当前项目已经具备 Z。
```

---

## 0.5 全局成熟度体系

后续所有能力都必须用统一成熟度等级描述。不能再用模糊词：

```text
支持
完成
可用
ready
done
```

必须具体说明是哪一层成熟。

### 0.5.1 L0：Not Present

定义：

```text
源码中没有对应模块、接口、contract、stub 或明确占位。
```

允许说：

```text
not present
not implemented
not represented in current source
```

禁止说：

```text
等待完善
基本可以做
应该很容易支持
```

### 0.5.2 L1：Named / Planned

定义：

```text
名字、计划、contract、readiness、boundary、governance 文档中出现，但没有实现入口。
```

示例：

```text
某个 VLM runtime plan contract
某个 production acceptance plan
某个 API public plan
```

可声明：

```text
concept represented
planning/governance surface exists
```

不可声明：

```text
runtime exists
feature supported
provider ready
```

### 0.5.3 L2：Module Exists

定义：

```text
源码文件存在，可能有函数、class、constant、stub、wrapper 或 package entrypoint。
```

例如：

```text
partition/pdf.py exists
partition/api.py exists
zephyr_vlm/runtime.py exists
```

可声明：

```text
module exists
source entry exists
```

不可声明：

```text
capability ready
parser quality proven
production supported
```

### 0.5.4 L3：Source Implementation Observed

定义：

```text
源码里可见具体执行逻辑，不只是 stub 或空入口。
```

例如：

```text
函数读取文件
函数写 artifacts
函数调用 backend
函数构造 contract
函数执行 cursor filtering
```

可声明：

```text
source implementation observed
local implementation observed from source
```

不可声明：

```text
behavior tested
quality acceptable
production safe
```

### 0.5.5 L4：Local Behavior Proven

定义：

```text
已有本地测试、fixture、acceptance 或实际运行证明这条路径可执行。
```

可声明：

```text
local behavior proven
fixture-proven
local acceptance proven
```

不可声明：

```text
production ready
external service ready
quality benchmark passed
```

### 0.5.6 L5：Golden / Regression Proven

定义：

```text
有 golden fixture、snapshot、determinism、regression baseline。
```

适用于：

```text
parser output
OCR output
HTML render
Markdown render
DocTree
checkpoint
delivery receipt
batch report
```

可声明：

```text
golden-regression proven
deterministic baseline exists
```

不可声明：

```text
high accuracy
production quality
```

### 0.5.7 L6：Quality Benchmark Proven

定义：

```text
有量化指标证明质量达到某个标准。
```

UNS/OCR/VLM 指标：

```text
element F1
reading order score
table cell F1
OCR CER/WER
layout IoU
HTML structural diff
Markdown semantic diff
DocTree hierarchy score
```

IT 指标：

```text
record count exactness
checkpoint correctness
incremental correctness
duplicate/lost record rate
resume correctness
schema drift handling
```

可声明：

```text
quality benchmark passed at threshold T
```

不可声明：

```text
production ready
general quality proven across all domains
```

除非 benchmark corpus 充分覆盖目标场景。

### 0.5.8 L7：Operator Supported

定义：

```text
可以由本地/operator 稳定运行，有 CLI 或 runner 入口，有 artifact，有错误处理，有基本 observability。
```

例如：

```text
local runner
filesystem destination
local queue
local artifacts
```

可声明：

```text
local/operator supported
```

不可声明：

```text
distributed production
multi-tenant
SLA-backed
```

### 0.5.9 L8：Production Candidate

定义：

```text
设计和实现接近生产形态，但仍需要并发、持久化、恢复、安全、SLO、部署、运维验证。
```

可声明：

```text
production candidate requiring phase
```

不可声明：

```text
production supported
```

### 0.5.10 L9：Production Supported

定义：

```text
已具备生产部署、监控、SLO、恢复、扩展、安全、版本兼容、回滚、失败预算、CI/release gates。
```

必须同时有：

```text
runtime evidence
integration evidence
load/soak evidence
security evidence
observability evidence
failure recovery evidence
release gate
```

没有这些，不允许说 production supported。

---

## 0.6 全局能力声明格式

后续所有能力都必须用固定格式声明，避免模糊。

### 0.6.1 正确格式

```text
Capability:
  UNS safe local text/Markdown partition

Current source status:
  source implementation observed

Current behavior proof:
  local fixture-proven / not proven / unknown

Current production status:
  not production supported

Current output:
  FilePartitionResultV1
  PublicElementV1 JSONL if bridge is invoked

What is proven:
  local UTF-8 text/Markdown-like partition path
  deterministic payload/manifest write
  validated PublicElementV1 JSONL bridge

What is not proven:
  PDF parser quality
  OCR quality
  office parser quality
  production artifact store
  broad document runtime platform

Forbidden overclaim:
  Do not call this a general document runtime platform.
```

### 0.6.2 禁止格式

```text
UNS 支持文档解析。
IT 支持结构化同步。
VLM 支持文档理解。
Ingest 支持生产调度。
OCR 支持高精度识别。
```

这些说法都太宽，必须拆层。

---

## 0.7 全局术语定义

### 0.7.1 Source

Source 是数据进入 Zephyr 的外部或本地来源。

分两类：

```text
UNS Source:
  文档、文件、页面、附件、图片、PDF、Office、Email、网页、对象存储文件。

IT Source:
  records、streams、tables、topics、collections、API pages、structured files。
```

Source 不等于 parser。Source 负责获取、识别、materialize、记录 identity 和 provenance。

### 0.7.2 Artifact

Artifact 是 Zephyr 内部或输出产生的可追踪文件/对象。

例如：

```text
elements.jsonl
chunks.jsonl
records.jsonl
checkpoint.json
run_meta.json
delivery_receipt.json
parser_report.json
ocr_report.json
layout_report.json
document.html
document.md
```

Artifact 必须有：

```text
artifact_id
artifact_kind
path_or_uri
sha256
schema_version
visibility
producer
source refs
```

### 0.7.3 Evidence

Evidence 是机器可审计证据，不一定对用户公开。

例如：

```text
route decision
parser warnings
OCR confidence
VLM raw observation
retry decision
DLQ record
worker heartbeat
lineage edge
benchmark measurement
```

Evidence 不能未经筛选进入 public metadata。

### 0.7.4 Public Output

Public Output 是用户、API、产品、下游系统可以稳定消费的输出。

例如：

```text
PublicElementV1
PublicChunkV1
PublicJobViewV1
PublicSyncRecordV1
Derived document.html
Derived document.md
```

Public Output 必须稳定、可版本化、可验证、可脱敏。

### 0.7.5 Derived Export

Derived Export 是从 canonical output 或 DocTree 渲染出来的人类可读格式。

例如：

```text
Markdown
HTML
TXT
LaTeX
review.html
table.html
```

Derived Export 不是 canonical source of truth。

### 0.7.6 Route

Route 是决定处理路径的决策对象。

它决定：

```text
UNS or IT
parser strategy
OCR requirement
VLM permission
post-processing policy
chunking policy
embedding policy
destination policy
fallback
unsupported reason
```

Route 是理想内核的大脑。

### 0.7.7 UNS

UNS 是非结构化文档流。

它负责：

```text
document source
file inspection
parser strategy
partition
OCR/Layout
VLM enrichment
post-processing
DocTree
PublicElement
Derived export
chunking
embedding
vector staging
```

UNS 不负责：

```text
task orchestration
queue
worker fleet
destination delivery
public API
```

### 0.7.8 IT

IT 是结构化同步流。

它负责：

```text
source spec
check
discover
catalog
configured catalog
read
record envelope
state
checkpoint
resume
projection
structured staging
```

IT 不负责：

```text
document OCR
DocTree
delivery fanout
worker scheduler
public API
```

### 0.7.9 Ingest

Ingest 是任务执行与交付编排层。

它负责：

```text
TaskV1
FlowProcessor
Runner
Worker
Queue
Lock
Idempotency
Artifact dump
Delivery
DLQ
Replay
Usage record
Batch report
Run index
Metrics
CLI/operator
```

Ingest 不负责：

```text
parser internals
OCR model internals
VLM model internals
source connector internals
core contract definition
```

### 0.7.10 OCR

OCR 是图像/扫描件文字与版面提取层。

它输出：

```text
text blocks
bbox
confidence
language
layout region
reading order
table candidate
```

OCR 不直接输出 final canonical public document。它必须经过 normalization / post-processing / PublicElement mapping。

### 0.7.11 VLM

VLM 是视觉语言模型能力层。

它负责：

```text
page understanding
layout reasoning
table repair
OCR correction
figure understanding
semantic labeling
field extraction
document-level repair
```

VLM 不直接写 public output。VLM output 必须进入 evidence 或 mapped enrichment。

### 0.7.12 DocTree

DocTree 是文档级逻辑结构。

它比 row-level elements 更高一层：

```text
document
  section
    title
    paragraph
    list
    table
    figure
    code
    formula
```

DocTree 是高质量 Markdown/HTML/LaTeX/RAG chunk 的基础。

### 0.7.13 Capability

Capability 是可声明的能力单元。

每个 capability 必须有：

```text
name
owner package
input
output
source status
behavior proof
quality proof
production status
forbidden overclaim
```

没有这些，不允许写“支持”。

---

## 0.8 理想内核十二大 Plane 总览

完整 Zephyr 理想内核包含 12 个 plane。

### 0.8.1 Core Contract Plane

职责：

```text
定义所有稳定类型、schema、policy、version、validation、canonical representation。
```

核心输出：

```text
contracts
validators
canonical JSON
schema versions
policy definitions
compatibility rules
```

### 0.8.2 Source Acquisition Plane

职责：

```text
获取、识别、materialize UNS/IT 输入。
```

核心输出：

```text
SourceArtifact
SourceIdentity
PermissionSnapshot
CredentialRef
ContentHash
```

### 0.8.3 Route / Capability Plane

职责：

```text
决定流向、策略、backend、OCR/VLM、fallback、quality target。
```

核心输出：

```text
RouteDecision
CapabilityPlan
FallbackPlan
UnsupportedReason
```

### 0.8.4 UNS Document Runtime Plane

职责：

```text
处理非结构化文档。
```

核心输出：

```text
PublicElement
DocTree
LayoutEvidence
TableNode
ImageNode
DerivedExport
```

### 0.8.5 IT Structured Sync Runtime Plane

职责：

```text
处理结构化源。
```

核心输出：

```text
RecordEnvelope
ReadResult
Checkpoint
Catalog
Projection
StructuredArtifacts
```

### 0.8.6 OCR / Layout Plane

职责：

```text
从扫描件/图片/PDF 页面提取文字、版面、表格、reading order。
```

核心输出：

```text
OCRPageResult
LayoutBlocks
TableCandidates
ConfidenceReport
```

### 0.8.7 VLM / Model Provider Plane

职责：

```text
用模型进行页面理解、表格修复、OCR纠错、语义抽取、DocTree修复。
```

核心输出：

```text
VLMObservation
VLMEnrichment
VLMRepairCandidate
ModelEvidence
```

### 0.8.8 Chunk / Embedding / Vector Plane

职责：

```text
从 public elements / DocTree / records 生成 chunks、embeddings、vector payload。
```

核心输出：

```text
ChunkV1
EmbeddingResult
VectorPayload
VectorManifest
```

### 0.8.9 Ingest Execution Plane

职责：

```text
执行 task、组织 flow、写 artifacts、调用 destination、记录 receipt、处理失败。
```

核心输出：

```text
RunMeta
DeliveryReceipt
UsageRecord
BatchReport
RunIndex
DLQRecord
```

### 0.8.10 Artifact / Evidence / Output Plane

职责：

```text
隔离 public output、operator artifacts、machine evidence。
```

核心输出：

```text
PublicView
ArtifactManifest
EvidenceBundle
LineageIndex
```

### 0.8.11 Runtime / Worker / Queue Plane

职责：

```text
本地到生产运行：queue、worker、lease、heartbeat、retry、recovery、scaling。
```

核心输出：

```text
QueueMessage
WorkerLease
Heartbeat
RetryDecision
RuntimeMetrics
```

### 0.8.12 API / Product / Production Plane

职责：

```text
把稳定 public view 暴露给用户、产品和下游系统，并支撑 production readiness。
```

核心输出：

```text
PublicJobView
ArtifactView
SourceView
SyncView
API responses
SLO reports
```

---

## 0.9 全局边界纪律

### 0.9.1 Contract 不等于 Runtime

```text
有 contract，只能说明形状存在。
不能说明执行路径存在。
```

### 0.9.2 Runtime 不等于 Production

```text
有 local runner，只能说明本地执行路径存在。
不能说明分布式调度、SLO、恢复、扩展存在。
```

### 0.9.3 Parser Wrapper 不等于 Parser Quality

```text
有 partition_pdf wrapper，只能说明入口存在。
不能说明 PDF 质量、表格质量、OCR 质量、布局质量。
```

### 0.9.4 OCR Seam 不等于 OCR Quality

```text
有 OCR 参数、OCR helper、PaddleOCR runtime seam，只能说明 seam 存在。
不能说明 OCR 精度达标。
```

### 0.9.5 VLM Contract 不等于 VLM Runtime

```text
有 VLM provider/model contract，只能说明未来边界。
不能说明 VLM 可运行。
```

### 0.9.6 Vector Staging 不等于 Vector Platform

```text
有 vector_payload.jsonl staging，只能说明本地 handoff。
不能说明 vector DB runtime。
```

### 0.9.7 Source Connector 不等于 Hosted Connector Platform

```text
有 HTTP/S3/Git/DB/Kafka source reader，只能说明 bounded source path。
不能说明 hosted connector marketplace。
```

### 0.9.8 DeliveryReceipt.details 不等于 Public Schema

```text
details 是 destination-specific diagnostics。
不能直接公开成稳定 API。
```

### 0.9.9 UsageRecord 不等于 Billing

```text
usage record 是技术事实。
不是价格、计费、额度、商业 entitlement。
```

### 0.9.10 Benchmark Artifact 不等于 Benchmark Authority

```text
有 local benchmark report，不代表 production benchmark authority。
```

---

## 0.10 全局质量纪律

理想 Zephyr 所有质量声明必须绑定 corpus、指标和阈值。

### 0.10.1 文档解析质量

必须说明：

```text
corpus
file types
language
layout complexity
expected output
metric
threshold
regression policy
```

不能写：

```text
提高 OCR 精度
提高文档解析能力
达到 MinerU 水平
```

而不定义：

```text
在什么文档集上
什么指标
什么阈值
什么对照
什么失败标准
```

### 0.10.2 IT 同步质量

必须说明：

```text
record count
checkpoint correctness
cursor advancement
schema drift
resume correctness
duplicate/lost record rate
```

### 0.10.3 Runtime 质量

必须说明：

```text
latency
throughput
memory
queue recovery
worker crash recovery
destination failure behavior
DLQ/replay correctness
```

### 0.10.4 VLM/OCR 质量

必须说明：

```text
OCR CER/WER
bbox IoU
table F1
reading order score
field extraction score
DocTree hierarchy score
HTML structural diff
Markdown semantic diff
```

---

## 0.11 全局输出纪律

所有输出必须归类。

### 0.11.1 Canonical Output

权威机器输出：

```text
elements.jsonl
document_tree.json
records.jsonl
checkpoint.json
chunks.jsonl
```

### 0.11.2 Derived Export

从 canonical output 渲染：

```text
document.md
document.html
document.txt
document.latex
table.html
review.html
```

### 0.11.3 Machine Evidence

内部证据：

```text
ocr_report.json
layout_report.json
vlm_report.json
route_decision.json
parser_report.json
retry_decision.json
lineage.json
worker_trace.json
```

### 0.11.4 Operator Artifacts

操作员使用：

```text
run_meta.json
delivery_receipt.json
usage_record.json
batch_report.json
queue_inspect.json
dlq_record.json
```

### 0.11.5 Public View

产品/API 暴露：

```text
PublicJobView
PublicArtifactView
PublicDocumentView
PublicSyncView
```

---

## 0.12 全局失败与恢复纪律

任何内核能力都必须说明失败行为。

### 0.12.1 Source Failure

```text
missing file
permission denied
network timeout
auth failure
unsupported type
size limit exceeded
hash mismatch
```

### 0.12.2 Parser Failure

```text
dependency missing
invalid file
encrypted file
OCR failure
layout failure
partial parse
timeout
```

### 0.12.3 IT Failure

```text
source check failure
schema drift
cursor invalid
checkpoint incompatible
record validation failure
source rate limited
```

### 0.12.4 Ingest Failure

```text
task invalid
flow processor error
artifact write failure
delivery failure
destination partial failure
DLQ write failure
replay failure
```

### 0.12.5 Runtime Failure

```text
worker crash
queue orphan
stale lock
duplicate task
lost heartbeat
storage unavailable
```

每类失败必须有：

```text
error code
retryability
failure kind
evidence
public-safe message
operator detail
DLQ/replay policy
```

---

## 0.13 全局安全纪律

Zephyr 必须默认安全。

禁止：

```text
raw credentials in artifacts
provider API keys in logs
secret-like metadata in PublicElement
internal path in public output
raw VLM prompts in public output
raw OCR provider payload in public metadata
unbounded URL fetch
path traversal
unreviewed model download
```

必须有：

```text
credential ref
secret redaction
metadata secret scanner
SSRF protection
path normalization
permission snapshot
dependency review
model license review
data retention policy
```

---

## 0.14 全局生产化纪律

Production support 必须同时具备：

```text
deployment profile
config management
secret management
queue durability
artifact store durability
metadata DB
worker lifecycle
observability
SLO
failure budget
load test
security review
rollback plan
release gate
```

否则只能说：

```text
local/operator
production_candidate_requires_phase
```

不能说：

```text
production ready
```

---

## 0.15 全局文档纪律

后续文档必须分类型。

### 0.15.1 Source Reality 文档

记录当前源码有什么。

### 0.15.2 Behavior Proof 文档

记录测试/fixture/acceptance 证明什么。

### 0.15.3 Ideal Blueprint 文档

记录目标态。

### 0.15.4 Implementation Plan 文档

记录下一步怎么做。

### 0.15.5 Readiness 文档

记录某能力是否允许从 lower maturity 升级。

禁止混写：

```text
当前源码事实 + 理想目标 + 实施计划 + readiness 判定
```

这种混写会再次造成主线漂移。

---

## 0.16 Part 00 的最终结论

完整理想 Zephyr 内核必须遵守：

```text
1. 当前事实、行为证明、理想目标三层分离。
2. 每个能力必须标 maturity。
3. 每个输出必须分 canonical / derived / evidence / operator / public。
4. 每个失败必须分类、可重试、可记录、可恢复。
5. OCR/VLM/Provider 必须 gated，不能由 contract 或文件名暗示启用。
6. Source connectors 同时存在 UNS 与 IT 两套体系。
7. UNS 最终目标不是 elements rows，而是 document intelligence + DocTree + derived render。
8. IT 最终目标不是 local JSON cursor，而是 structured sync runtime。
9. Ingest 最终目标不是 local runner，而是可生产化 execution plane。
10. Core 最终目标不是巨大 flat export，而是 contract lawbook。
```

Zephyr 理想内核的总定义：

```text
Zephyr Ideal Kernel =
  Source-aware acquisition
  + Route-driven dispatch
  + UNS document intelligence
  + IT structured sync
  + OCR/Layout quality layer
  + VLM/provider gated enrichment
  + DocTree/post-processing/render layer
  + Ingest execution/delivery/recovery
  + Artifact/evidence/public output governance
  + Test/benchmark/security/production readiness discipline
```

这就是后续 17 批的共同前提。

[Part 00 完]
下一批：Part 01 — Current Baseline：当前源码地基与理想内核的分离
