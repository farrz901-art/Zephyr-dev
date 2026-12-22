# Zephyr Ideal Kernel Blueprint v1 — Part 17

# 最终端到端蓝图：所有 plane 串起来

## 17.1 本批范围

本批是 `Zephyr Ideal Kernel Blueprint v1` 的最终收束部分。

前面 17 个部分已经分别定义：

```text id="zpuid5"
Part 00:
  总纲：理想内核定义、边界、成熟度体系

Part 01:
  Current Baseline：当前源码地基与理想内核的分离

Part 02:
  Core Contract Plane：内核法典

Part 03:
  Source Acquisition Plane：UNS 与 IT 双 Source 体系

Part 04:
  Route / Capability Plane：调度大脑

Part 05:
  UNS Document Runtime：文档类型全覆盖

Part 06:
  UNS Parser / Backend / Strategy Layer

Part 07:
  OCR / Layout Plane：OCR 升级、版面、表格、阅读顺序

Part 08:
  VLM / Model Provider Plane：VLM 用什么、怎么隔离、怎么升级精度

Part 09:
  Post-processing / DocTree Plane：接近 MinerU 的关键层

Part 10:
  Derived Export Plane：HTML / Markdown / TXT / LaTeX

Part 11:
  IT Structured Sync Runtime：完整结构化同步内核

Part 12:
  Ingest Execution Plane：Runner / Worker / Queue / CLI / Pipeline

Part 13:
  Destination / Delivery / Recovery Plane

Part 14:
  Artifact / Evidence / Public Output Plane

Part 15:
  Testing / Quality / Benchmark Authority

Part 16:
  Security / Governance / Policy Plane
```

Part 17 的任务是：

```text id="crulfe"
把所有 plane 连接成一张完整、可解释、可验证、可演进、可生产化的 Zephyr 理想内核总图。
```

本批回答：

1. Zephyr 最终完整内核的总结构是什么。
2. 所有 plane 如何按顺序协作。
3. 文档流 UNS 的端到端路径是什么。
4. 结构化流 IT 的端到端路径是什么。
5. Hybrid flow 如何处理文档和记录混合输入。
6. OCR/VLM/Postprocess/Export 如何插入 UNS。
7. Ingest/Delivery/Artifact/Benchmark/Security 如何包裹所有运行。
8. 每次任务从输入到输出到底产生哪些对象。
9. 每个 plane 的输入、输出、责任、禁止项如何汇总。
10. 当前地基与理想终态之间如何分清。
11. 后续任何实现任务如何避免再次因为细节缺失导致核增强偏航。
12. 最终可作为 Zephyr 内核北极星的一页式总图是什么。

本批不是 implementation plan，不给下一步任务，不给 Codex prompt。
本批是理想内核总说明的最后一章。

---

## 17.2 Zephyr 理想内核最终定义

完整理想 Zephyr 内核是：

```text id="arkr5m"
一个 source-aware、route-driven、dual-flow、contract-governed、evidence-preserving、quality-measured、provider-gated、production-upgradable 的上游数据处理内核。
```

更完整地说：

```text id="rlf6hn"
Zephyr 从多种 Source 获取文档或结构化数据，
通过 Route / Capability Plane 判断输入类型、任务意图和可用能力，
选择 UNS 文档智能流、IT 结构化同步流或 Hybrid 混合流，
在 Core Contract Plane 的约束下，
通过 OCR / Layout / VLM / Postprocess / DocTree / Derived Export / Chunk / Embedding 等能力层，
把输入变成稳定的 Public Output、Machine Evidence、Operator Artifacts 和 Destination Payload，
再由 Ingest / Delivery / Recovery Plane 执行、交付、重试、恢复、审计，
并由 Testing / Quality / Benchmark Authority 与 Security / Governance / Policy Plane 管理能力成熟度、精度、风险和生产化。
```

Zephyr 的最终目标不是：

```text id="7plwpk"
能解析一个文件
```

而是：

```text id="p5i1mn"
任何输入进入 Zephyr 后，都能被：
  识别
  路由
  处理
  结构化
  渲染
  索引
  交付
  追踪
  回放
  评估
  审计
  安全控制
  生产化升级
```

---

## 17.3 最终总架构图：Plane 级

```text id="digpjk"
┌────────────────────────────────────────────────────────────────────┐
│                         Zephyr Ideal Kernel                         │
└────────────────────────────────────────────────────────────────────┘

Input World
  │
  ▼
[03 Source Acquisition Plane]
  │  SourceIdentity / SourceArtifact / StructuredSourceArtifact
  ▼
[04 Route / Capability Plane]
  │  RouteDecision / CapabilityProfile / ExecutionPlan
  ▼
┌────────────────────────────────────────────────────────────────────┐
│                             Flow Runtime                            │
├────────────────────────────────────────────────────────────────────┤
│                                                                    │
│  UNS Document Flow                         IT Structured Flow       │
│  ─────────────────                         ─────────────────       │
│  [05 Document Runtime]                     [11 IT Sync Runtime]     │
│  [06 Parser/Backend]                       spec/check/discover      │
│  [07 OCR/Layout]                           catalog/read/state       │
│  [08 VLM Provider]                         checkpoint/resume        │
│  [09 Postprocess/DocTree]                  projection/handoff       │
│  [10 Derived Export]                                               │
│                                                                    │
└────────────────────────────────────────────────────────────────────┘
  │
  ▼
[12 Ingest Execution Plane]
  │  Task / Runner / Worker / Queue / ArtifactWriter
  ▼
[14 Artifact / Evidence / Public Output Plane]
  │  ArtifactManifest / EvidenceGraph / PublicViews
  ▼
[13 Destination / Delivery / Recovery Plane]
  │  DeliveryPayload / Receipt / Retry / DLQ / Replay / Compensation
  ▼
External Destinations / Product / Operator / RAG / Analytics

Cross-cutting:
  [02 Core Contract Plane]
  [15 Testing / Quality / Benchmark Authority]
  [16 Security / Governance / Policy Plane]
```

Core、Quality、Security 三个 plane 是横切平面：

```text id="19f25m"
Core:
  定义所有 contract。

Quality:
  判断能力是否真的可声明。

Security:
  决定什么能做、什么不能做、什么能公开。
```

---

## 17.4 最终包级职责图

```text id="u7mu9e"
zephyr-core
  内核法典。
  定义 contract、schema、error、policy、public view、evidence、runtime shape。
  不执行 parser、不跑 worker、不连 source、不写 destination。

uns-stream
  非结构化文档流。
  负责 document source、parser/backend、OCR/Layout 接口、VLM provider adapter、postprocess、DocTree、derived export、chunk/embed/vector staging。
  不负责 queue/worker/delivery/product API。

it-stream
  结构化同步流。
  负责 spec/check/discover/catalog/read/state/checkpoint/resume/projection/handoff。
  不负责文档 OCR/DocTree，也不负责 destination delivery。

zephyr-ingest
  执行编排层。
  负责 Task、Runner、FlowProcessor、ArtifactWriter、Queue、Worker、Retry、DLQ、Replay、Delivery handoff、CLI/operator。
  不实现 parser/source/provider 内部逻辑。

zephyr-vlm
  模型/provider 边界层。
  负责未来 VLM/model provider 接口、mock provider、runtime gate、model profile。
  当前不应被视为真实 VLM runtime，理想中也不能越权写 public output。

zephyr-api future
  产品/API 层。
  只暴露 public-safe view，不暴露 internal evidence。
```

---

## 17.5 文档流：UNS End-to-End

### 17.5.1 输入场景

例子：

```text id="f6sxao"
用户提交一个扫描 PDF 合同，希望：
  提取文本
  保留标题层级
  识别表格
  导出 HTML/Markdown
  生成 RAG chunks
  保存 artifacts
  交付到 filesystem + OpenSearch
```

### 17.5.2 端到端路径

```text id="uf1l35"
1. Source Acquisition
   local/upload/http/s3/drive/confluence/email source
   -> DocumentSourceArtifact

2. Route / Capability
   detect scanned PDF
   task intent = parse_document + preserve_layout + export_html + chunks
   -> RouteDecision:
        flow_kind = UNS
        strategy = pdf_hybrid / ocr_layout / mineru_like if available
        OCR policy = required
        VLM policy = optional / disabled unless allowed
        postprocess = required
        exports = html + markdown + review_html
        chunks = required

3. UNS Parser / Backend
   PDF page materialization
   parser backend selection
   OCR/Layout if scanned
   MinerU-like backend if allowed and benchmarked
   -> RawParserOutput
   -> NormalizedElement[]

4. OCR / Layout
   page images
   OCR blocks
   layout blocks
   reading order
   table candidates
   image regions
   -> OCRPageResult / LayoutReport

5. VLM Provider
   only if policy allows
   image/table/page repair candidates
   image description candidates
   -> VLMObservation / VLMRepairCandidate

6. Postprocess / DocTree
   PageGraph
   reading order repair
   header/footer cleanup
   paragraph recovery
   title hierarchy
   table recovery
   image-caption association
   DocTree assembly
   -> document_tree.json
   -> tables.jsonl
   -> images.jsonl

7. Derived Export
   DocTree -> document.html
   DocTree -> document.md
   TableNode -> table.html
   LayoutEvidence -> review.html
   -> render_report.json

8. Chunk / Embedding
   DocTree-aware chunking
   Qwen3-Embedding or fallback embedding
   -> chunks.jsonl
   -> embeddings.jsonl
   -> vector_payload.jsonl

9. Ingest
   write artifacts
   write run_meta
   write usage_record
   write batch_report
   write artifact_manifest

10. Delivery
   filesystem destination
   OpenSearch destination
   delivery receipts
   retry / DLQ if failure

11. Public Output
   PublicDocumentView
   PublicArtifactView
   PublicJobView
```

### 17.5.3 UNS 产物清单

```text id="ykw5j1"
source/source_artifact.json
route/route_decision.json
uns/parser_report.json
uns/ocr_report.json
uns/layout_report.json
uns/vlm_report.json optional
uns/elements.jsonl
uns/document_tree.json
uns/tables.jsonl
uns/images.jsonl
uns/postprocess_report.json
uns/exports/document.html
uns/exports/document.md
uns/exports/review.html
uns/chunks.jsonl
uns/embeddings.jsonl
uns/vector_payload.jsonl
delivery/delivery_receipt.json
artifact_manifest.json
```

### 17.5.4 UNS 核心不变量

```text id="v0s2sb"
1. Raw OCR/VLM output 不直接成为 public output。
2. Table HTML 从 TableNode 生成。
3. Markdown 从 DocTree 生成。
4. OCR/Layout evidence 默认 internal。
5. VLM output 是 candidate，不是 truth。
6. Chunks 保留 source refs / node refs / page refs。
7. Public output 必须 public-safe。
8. 所有 artifacts 必须 manifest-linked。
```

---

## 17.6 结构化流：IT End-to-End

### 17.6.1 输入场景

例子：

```text id="a4j79y"
用户配置 PostgreSQL source，希望：
  发现表 schema
  读取增量 records
  维护 checkpoint
  投影成文本
  生成 embeddings
  交付到 filesystem + vector destination
```

### 17.6.2 端到端路径

```text id="zhpugk"
1. Source Acquisition
   PostgreSQL source spec + CredentialRef
   -> StructuredSourceArtifact / SourceIdentity

2. IT spec/check/discover
   connector spec
   check connection
   discover tables/columns/cursor candidates
   -> catalog.json

3. Configured Catalog
   select stream/table
   select fields
   set primary key
   set cursor
   sync mode = incremental
   -> configured_catalog.json

4. Route / Capability
   task intent = sync_records + projection + embeddings
   -> RouteDecision:
        flow_kind = IT
        source_family = SQL incremental
        checkpoint required
        projection required
        embedding optional

5. IT Read Runtime
   build read plan
   execute SQL incremental read
   wrap records as ItRecordEnvelope
   emit batches
   emit checkpoint
   -> records.jsonl
   -> checkpoint.json
   -> read_result.json

6. Schema Drift / Resume
   compare schema hash
   validate checkpoint compatibility
   emit schema_drift_report if needed

7. Projection
   record -> projection document
   projection document -> chunks
   chunks -> embeddings
   vector_payload.jsonl

8. Ingest
   write artifacts
   run_meta
   usage_record
   batch_report
   artifact_manifest

9. Delivery
   filesystem destination
   vector destination
   delivery receipts
   retry / DLQ if failure

10. Public Output
   PublicSyncView
   PublicArtifactView
   PublicJobView
```

### 17.6.3 IT 产物清单

```text id="4ml4gl"
source/structured_source_artifact.json
it/spec.json
it/check_result.json
it/catalog.json
it/configured_catalog.json
it/read_plan.json
it/records.jsonl
it/checkpoint.json
it/logs.jsonl
it/traces.jsonl
it/read_result.json
it/schema_drift_report.json optional
it/projection_documents.jsonl
it/chunks.jsonl
it/embeddings.jsonl
it/vector_handoff.jsonl
delivery/delivery_receipt.json
artifact_manifest.json
```

### 17.6.4 IT 核心不变量

```text id="dzql3u"
1. Source reader exists != connector platform ready。
2. Incremental query exists != CDC。
3. Checkpoint artifact exists != exactly-once。
4. Projection exists != document parsing。
5. Vector handoff exists != vector DB runtime。
6. Catalog public exposure must be policy-controlled。
7. Records may contain PII and require visibility policy。
8. Resume must validate configured catalog compatibility。
```

---

## 17.7 Hybrid Flow：文档与结构化数据混合路径

Hybrid Flow 是 Zephyr 理想内核区别于单纯 UNS / IT 工具的关键能力。

## 17.7.1 Hybrid 类型一：结构化记录包含文档

场景：

```text id="3g9zwz"
数据库表中有 document_url / pdf_blob / attachment_id。
```

路径：

```text id="r8y477"
IT source reads records
  -> record envelope
  -> detects document reference field
  -> creates child UNS SourceArtifact or child task
  -> UNS parses document
  -> link document output back to record
  -> combined artifact/evidence graph
```

输出：

```text id="53w4e6"
records.jsonl
document_tree.json per document
record_document_link.json
combined_chunks.jsonl
```

关键：

```text id="sbqrjw"
IT 负责 records；
UNS 负责 document parsing；
Ingest 负责 child task orchestration；
EvidenceGraph 负责 link。
```

---

## 17.7.2 Hybrid 类型二：文档中抽出结构化表格

场景：

```text id="oqqs4a"
PDF 财报中包含表格，希望抽出 TableNode 并转换为 structured records。
```

路径：

```text id="0b4khq"
UNS parses PDF
  -> TableNode
  -> table.html
  -> table_records projection
  -> IT-like structured handoff
  -> destination records/vector/search
```

关键：

```text id="6gpzyh"
TableNode 是 canonical table structure；
structured projection 是 derived structured output；
不要让 OCR raw table text 直接变 records。
```

---

## 17.7.3 Hybrid 类型三：XLSX 双路线

场景：

```text id="tn6yn7"
同一个 XLSX：
  作为文档需要保留 workbook/sheet/table layout；
  作为 records 需要按行同步。
```

路径 A：

```text id="bq9ovb"
XLSX + parse_document
  -> UNS spreadsheet_document
  -> SheetNode / TableNode / table.html
```

路径 B：

```text id="n800bs"
XLSX + sync_records
  -> IT tabular_records
  -> RecordEnvelope / checkpoint
```

Route 必须显式决定。

---

## 17.7.4 Hybrid 类型四：文档解析后进入 RAG

场景：

```text id="ijyyet"
PDF/HTML/DOCX 解析后进入 RAG。
```

路径：

```text id="utbdpa"
UNS
  -> DocTree
  -> layout-aware chunks
  -> Qwen3-Embedding
  -> vector_payload
  -> vector destination
```

这里不是 IT sync，但会生成 vector handoff。

---

## 17.7.5 Hybrid 类型五：结构化 records 投影成 RAG 文档

场景：

```text id="wwbpsj"
数据库 records 需要进 RAG。
```

路径：

```text id="5a28ha"
IT
  -> records
  -> projection_documents
  -> chunks
  -> embeddings
  -> vector_payload
```

这里不是 UNS parser，但会复用 chunk/embed/vector plane。

---

## 17.8 统一对象流：从输入到输出

Zephyr 完整对象链：

```text id="wgnien"
SourceSpec
  -> SourceIdentity
  -> SourceArtifact
  -> RouteCandidate
  -> RouteDecision
  -> ExecutionPlan
  -> TaskV1
  -> RuntimeContext
  -> FlowResult
  -> ArtifactRefs
  -> ArtifactManifest
  -> EvidenceGraph
  -> PublicViews
  -> DeliveryPayload
  -> DeliveryReceipt
  -> QualityReport
  -> ReadinessReport
```

每个对象都有自己的职责：

```text id="mi9zxg"
SourceArtifact:
  输入事实。

RouteDecision:
  为什么这样处理。

ExecutionPlan:
  怎么执行。

FlowResult:
  处理结果。

ArtifactManifest:
  产物总索引。

EvidenceGraph:
  结果如何产生。

PublicView:
  什么能给用户看。

DeliveryReceipt:
  交付发生了什么。

QualityReport:
  质量是否达标。

ReadinessReport:
  能力是否可升级。
```

---

## 17.9 一次完整 Task 的生命周期

```text id="0c1pmb"
1. task_created
2. source_validated
3. source_materialized_or_checked
4. route_decided
5. execution_plan_created
6. runner_started
7. flow_started
8. flow_completed
9. artifacts_written
10. postprocess/export/projection completed
11. quality_checked
12. delivery_payload_created
13. destination_delivery_attempted
14. delivery_receipt_written
15. run_meta_finalized
16. artifact_manifest_finalized
17. public_view_created
18. batch/run index updated
19. task_completed
```

Failure path:

```text id="g1ketv"
failure_detected
  -> failure_classified
  -> retry_decision
  -> retry_or_dlq
  -> replay_or_operator_resolution
```

---

## 17.10 全局 Artifact Graph

Zephyr 最终每个 run 应该能形成这样的图：

```text id="d2rg6w"
SourceArtifact
  ├── used_by RouteDecision
  ├── used_by ParserExecution
  │     ├── generated NormalizedElements
  │     ├── generated OCRReport
  │     └── generated ParserReport
  ├── used_by Postprocess
  │     └── generated DocTree
  ├── used_by ExportRenderer
  │     ├── generated document.html
  │     └── generated document.md
  ├── used_by Chunker
  │     └── generated chunks.jsonl
  ├── used_by EmbeddingProvider
  │     └── generated embeddings.jsonl
  └── used_by Delivery
        └── generated DeliveryReceipt
```

对 IT：

```text id="gx7b4g"
StructuredSourceArtifact
  ├── generated Catalog
  ├── generated ConfiguredCatalog
  ├── used_by ReadRuntime
  │     ├── generated records.jsonl
  │     └── generated checkpoint.json
  ├── used_by Projection
  │     └── generated projection_documents.jsonl
  ├── used_by Embedding
  │     └── generated vector_handoff.jsonl
  └── used_by Delivery
        └── generated DeliveryReceipt
```

---

## 17.11 Plane 协作矩阵

| Plane             | 输入                        | 输出                       | 主要职责       | 禁止项                     |
| ----------------- | ------------------------- | ------------------------ | ---------- | ----------------------- |
| Core              | 设计语义                      | Contracts                | 定义法典       | 执行 runtime              |
| Source            | source spec               | SourceArtifact           | 获取/物化输入    | 解析文档/同步 records         |
| Route             | Source facts + intent     | RouteDecision            | 决定处理路径     | 执行 parser/provider      |
| UNS               | DocumentSourceArtifact    | Elements/DocTree/Exports | 文档智能       | queue/delivery          |
| OCR/Layout        | page image                | OCR/Layout evidence      | 文字/版面/表格候选 | 最终文档 truth              |
| VLM/Provider      | selected evidence/input   | candidates/enrichment    | 模型候选增强     | 直接写 public output       |
| Postprocess       | parser/OCR/VLM candidates | DocTree                  | 文档级结构裁决    | 业务字段抽取                  |
| Export            | DocTree/Table/Image       | HTML/MD/TXT/LaTeX        | 派生格式渲染     | canonical truth         |
| IT                | StructuredSourceSpec      | Records/Checkpoint       | 结构化同步      | 文档 OCR/DocTree          |
| Ingest            | Task/Route                | Run/Artifacts            | 执行编排       | parser/source internals |
| Delivery          | Payload                   | Receipt                  | 交付与恢复      | parser/runner logic     |
| Artifact/Evidence | all outputs               | Manifest/PublicView      | 产物治理       | 未分类 dump                |
| Quality           | outputs/corpus            | Reports                  | 质量证明       | 口头能力声明                  |
| Security          | policies/context          | Decisions/Audit          | 控制运行       | 文档摆设                    |

---

## 17.12 Final UNS Flow：高精度文档解析主路径

```text id="9lcxq3"
Document Source
  -> SourceArtifact
  -> RouteDecision
  -> ParserStrategy
  -> Backend selection
      - safe local
      - Unstructured backend
      - PP-OCRv5 canonical OCR
      - MinerU2.5-Pro / MinerU2.5 document parser
      - PP-StructureV3 / Docling table backend
      - Qwen3-VL / Qwen2.5-VL enrichment
  -> Raw outputs
  -> NormalizedElement
  -> OCR/Layout evidence
  -> TableNodeCandidate
  -> ImageNodeCandidate
  -> VLMRepairCandidate
  -> Postprocess
  -> DocTree
  -> TableNode / ImageNode / FormulaNode / CodeNode
  -> Derived Export
      - document.html
      - document.md
      - document.txt
      - table.html
      - review.html
  -> Chunker
  -> Embedding
  -> Vector handoff
  -> Artifacts / Evidence / Public Views
  -> Delivery
```

高精度关键点：

```text id="s7cyk4"
1. PP-OCRv5 作为 canonical OCR baseline。
2. MinerU2.5-Pro / MinerU2.5 作为 document parser 主干候选。
3. DeepSeek-OCR2 不作为默认主干，只保留 candidate。
4. PP-StructureV3 / Docling / MinerU 用于 table structure / table HTML。
5. Qwen3-VL / Qwen2.5-VL 用于 image description / visual repair candidate。
6. Qwen/Qwen3 用于 parsed table summary，不直接造表。
7. GLiNER2 用于 NER span detection。
8. Qwen3-Embedding 用于 embedding。
9. Zephyr 自己负责 chunker、DocTree、evidence、quality gate。
```

---

## 17.13 Final IT Flow：完整结构化同步主路径

```text id="1mjvg5"
Structured Source
  -> SourceSpec / CredentialRef
  -> Check
  -> Discover
  -> Catalog
  -> ConfiguredCatalog
  -> RouteDecision
  -> ReadPlan
  -> SourceConnector.read
  -> RecordEnvelope
  -> StateCheckpoint
  -> ReadBatch
  -> ItReadResult
  -> SchemaDriftReport
  -> ResumePlan
  -> ProjectionDocument
  -> Chunk / Embedding optional
  -> Vector handoff optional
  -> Artifacts / Evidence / PublicSyncView
  -> Delivery
```

关键点：

```text id="6yqtd7"
1. Local JSON is local baseline.
2. HTTP cursor / SQL / Mongo / Kafka / S3 readers are bounded source families.
3. Source reader exists != connector platform ready.
4. Incremental query != CDC.
5. Checkpoint artifact != exactly-once.
6. Projection != document parsing.
7. Vector handoff != vector DB runtime.
8. Production sync requires separate readiness.
```

---

## 17.14 Final Ingest / Worker / Delivery Flow

```text id="9beul9"
TaskV1
  -> QueueMessage optional
  -> Worker claim optional
  -> RuntimeContext
  -> Route binding
  -> FlowProcessor
  -> UNS or IT runtime
  -> FlowResult
  -> ArtifactWriter
  -> ArtifactManifest
  -> DeliveryPayload
  -> DeliveryBoundary
  -> Destination.write
  -> DeliveryReceipt
  -> UsageRecord
  -> BatchReport
  -> RunIndex
  -> PublicJobView
```

Failure path:

```text id="zjkbjr"
Failure
  -> classify
  -> retryable?
  -> backoff
  -> retry
  -> exhausted?
  -> DLQ
  -> redrive / replay
  -> compensation if external side effect
```

Key invariants:

```text id="oim2vq"
1. local runner != production scheduler.
2. local queue != distributed queue.
3. worker runtime != worker fleet.
4. idempotency != exactly-once.
5. delivery receipt != public schema.
6. usage record != billing.
```

---

## 17.15 Final API / Product View Flow

API/Product should expose only public-safe views.

```text id="v2ec2p"
Internal run artifacts
  -> PublicJobView
  -> PublicDocumentView
  -> PublicSyncView
  -> PublicArtifactView
  -> PublicDeliveryView
  -> PublicError
```

API must not expose:

```text id="rr0bgu"
raw provider responses
raw prompts
internal local paths
credential refs if sensitive
permission snapshots
OCR raw blocks
VLM repair candidates
worker traces
queue messages
DLQ internals
delivery details
```

Public API is downstream of:

```text id="5wjg5c"
Core contracts
Artifact visibility
Security policy
Public projection
```

not a direct window into internal artifacts.

---

## 17.16 Final Quality / Security Wrapper

Every flow is wrapped by:

```text id="lwlzx6"
PolicyEngine
QualityGate
ArtifactManifest
EvidenceGraph
SecurityScanner
ReadinessGate
```

### During source acquisition

```text id="pt3loo"
path security
SSRF protection
credential scope
permission snapshot
source hash
```

### During route

```text id="j4co4y"
capability maturity
policy denial
provider gate
runtime availability
```

### During parser/OCR/VLM

```text id="pmhlkm"
dependency gate
no-download/no-network/no-GPU
model output validation
secret scan
```

### During postprocess/export

```text id="gpcnnz"
public-safe rendering
HTML sanitization
evidence mapping
quality metrics
```

### During ingest/delivery

```text id="8mtdgq"
idempotency
retry
DLQ
visibility filter
destination allowlist
receipt view projection
```

### During release/readiness

```text id="45n7ad"
contract tests
golden tests
quality benchmarks
security tests
production readiness
```

---

## 17.17 最终能力成熟度闭环

任何能力最终按同一个闭环升级：

```text id="01mic9"
L0 not present
  -> L1 planned/contract
  -> L2 module exists
  -> L3 source implementation observed
  -> L4 local behavior proven
  -> L5 golden proven
  -> L6 quality benchmark proven
  -> L7 operator supported
  -> L8 production candidate
  -> L9 production supported
```

能力不能跳级。

例子：

```text id="68x9t3"
PDF table extraction:
  pdf.py exists -> L2
  backend implementation -> L3
  fixture PDF runs -> L4
  golden table output -> L5
  table cell F1 threshold pass -> L6
  CLI/operator supported -> L7
  production resource/security/recovery ready -> L8
  load/soak/SLO/runbook -> L9
```

---

## 17.18 最终反过度声明规则

全局禁止以下推理：

```text id="7uxcad"
contract exists -> runtime exists
module exists -> capability ready
wrapper exists -> parser quality
OCR seam exists -> OCR accuracy
VLM package exists -> model runtime
MinerU selected -> MinerU quality achieved
embedding exists -> RAG quality
checkpoint exists -> exactly-once
filesystem destination exists -> production delivery
fanout exists -> atomic transaction
usage record exists -> billing
artifact exists -> public output
benchmark report exists -> benchmark passed
security doc exists -> security enforced
```

允许的正确表述是：

```text id="csjty7"
source observed
local behavior proven
golden proven
quality benchmark passed
operator supported
production candidate
production supported
```

必须带证据层级。

---

## 17.19 最终北极星：Zephyr 不同于三类系统

### 17.19.1 不同于单纯 Unstructured wrapper

因为 Zephyr 有：

```text id="ao6527"
Source identity
Route decision
DocTree
Derived export
Evidence graph
Ingest execution
Delivery/recovery
Benchmark authority
Security/governance
```

### 17.19.2 不同于单纯 Airbyte clone

因为 Zephyr 同时有：

```text id="dxo2a5"
UNS document intelligence
OCR/Layout
VLM provider
DocTree
HTML/Markdown render
RAG chunking
Document evidence
```

### 17.19.3 不同于单纯 VLM/OCR app

因为 Zephyr 不让模型直接成为 truth。

Zephyr 要求：

```text id="b7eo8g"
model output
  -> candidate
  -> validation
  -> evidence
  -> DocTree/PublicElement
  -> quality gate
```

---

## 17.20 最终端到端示例一：扫描发票

### 输入

```text id="mrxwpj"
fapiao.jpeg / scanned invoice PDF
```

### 路径

```text id="vgzhsr"
SourceArtifact
  -> RouteDecision:
       flow = UNS
       OCR required
       table/form/field extraction required
       VLM optional
  -> PP-OCRv5 OCR baseline
  -> MinerU2.5-Pro document parser candidate if available
  -> Layout/Table detection
  -> Postprocess:
       title/key-value/table reconstruction
  -> DocTree
  -> TableNode
  -> GLiNER2 NER
  -> InvoiceExtractor future
  -> document.html / review.html
  -> elements.jsonl
  -> delivery
```

### 质量指标

```text id="y9npr8"
field exact match
amount exact match
date exact match
OCR CER
table line-item cell F1
layout bbox IoU
```

### 禁止

```text id="d2gzqh"
不能因为 VLM 输出总金额就当 truth。
必须有 source evidence / OCR evidence / field validation。
```

---

## 17.21 最终端到端示例二：合同 PDF

### 输入

```text id="fyqvj8"
multi-page contract PDF
```

### 路径

```text id="d7lb05"
SourceArtifact
  -> RouteDecision:
       flow = UNS
       preserve layout
       title hierarchy
       clause extraction future
  -> PDF parser / OCR if needed
  -> Layout blocks
  -> Header/footer cleanup
  -> Paragraph continuation recovery
  -> Title hierarchy reconstruction
  -> DocTree
  -> document.html
  -> document.md
  -> chunks by section/clause
  -> GLiNER2 for party/date/money spans
  -> Qwen/Qwen3 extractor future for clauses
  -> delivery
```

### 质量指标

```text id="7ay9ca"
section hierarchy accuracy
paragraph continuation precision/recall
party/date/money field exact match
chunk citation traceability
```

---

## 17.22 最终端到端示例三：财报 PDF 表格

### 输入

```text id="kcbs1q"
financial report PDF with multi-page tables
```

### 路径

```text id="taklfe"
SourceArtifact
  -> RouteDecision:
       flow = UNS
       table high quality required
  -> PDF hi_res / MinerU2.5-Pro
  -> PP-StructureV3 / Docling / MinerU table candidates
  -> TableRecovery
  -> TableTruncationRecovery
  -> TableNode
  -> table.html
  -> TableDescription via parsed table + Qwen/Qwen3
  -> chunks with table refs
  -> vector handoff
```

### 质量指标

```text id="uxmglv"
table detection recall
cell F1
merged cell accuracy
multi-page table linking
numeric exact match
table HTML structural diff
```

### 禁止

```text id="ks6016"
不能让 LLM summary 替代表格结构。
不能把 OCR raw text 直接变 HTML 表格。
```

---

## 17.23 最终端到端示例四：数据库增量同步

### 输入

```text id="5hdk30"
PostgreSQL table
```

### 路径

```text id="mj2r6e"
StructuredSourceSpec
  -> check
  -> discover
  -> catalog
  -> configured catalog
  -> incremental read
  -> RecordEnvelope
  -> checkpoint
  -> projection text optional
  -> chunks/embedding optional
  -> delivery to filesystem / OpenSearch / vector DB
```

### 质量指标

```text id="2re4g1"
record count exactness
checkpoint correctness
duplicate rate
lost record rate
resume correctness
schema drift detection
```

### 禁止

```text id="k9qtsk"
incremental SQL query 不等于 CDC。
checkpoint 不等于 exactly-once。
```

---

## 17.24 最终端到端示例五：Confluence 知识库 RAG

### 输入

```text id="qn9h8h"
Confluence space / page tree
```

### 路径

```text id="k3lq19"
UNS Source Connector:
  fetch pages
  fetch attachments
  materialize HTML/doc artifacts
Route:
  page HTML -> UNS html_dom
  attachments -> per file route
UNS:
  parse pages
  DocTree
  links/attachments
Export:
  document.html / markdown
Chunk:
  section-aware chunks
Embedding:
  Qwen3-Embedding
Delivery:
  vector payload + search index
Public:
  PublicDocumentView / PublicArtifactView
```

### 质量指标

```text id="defnce"
page hierarchy preservation
link preservation
attachment link accuracy
retrieval recall
citation correctness
```

---

## 17.25 最终模块交互总表

| 目标    | 主要 plane    | 核心对象                            | 质量证明                      |
| ----- | ----------- | ------------------------------- | ------------------------- |
| 获取输入  | Source      | SourceArtifact                  | source tests/security     |
| 决定路径  | Route       | RouteDecision                   | route golden tests        |
| 解析文档  | UNS         | NormalizedElement/PublicElement | parser golden/quality     |
| 识别扫描件 | OCR/Layout  | OCRPageResult/LayoutBlock       | CER/WER/IoU               |
| 视觉增强  | VLM         | VLMRepairCandidate              | hallucination/field tests |
| 形成文档树 | Postprocess | DocTree/TableNode/ImageNode     | DocTree benchmark         |
| 导出格式  | Export      | HTML/MD/TXT/LaTeX               | render diff               |
| 同步记录  | IT          | RecordEnvelope/Checkpoint       | sync correctness          |
| 执行任务  | Ingest      | RunMeta/FlowResult              | runner/worker tests       |
| 交付结果  | Delivery    | DeliveryReceipt                 | retry/DLQ/idempotency     |
| 管理产物  | Artifact    | ArtifactManifest                | manifest/evidence tests   |
| 控制风险  | Security    | PolicyDecision/AuditLog         | security tests            |
| 判断成熟  | Quality     | QualityReport                   | benchmark thresholds      |

---

## 17.26 最终 production-upgradable 路线原则

Zephyr 不应该一开始就假装 production。
但每一层都必须设计成可升级。

### Local-first

```text id="d6bsi9"
filesystem artifacts
local runner
local queue
mock providers
fixture tests
```

### Operator-supported

```text id="widk3y"
CLI
batch reports
manual replay
review.html
DLQ inspect
```

### Production-candidate

```text id="f7g52a"
durable artifact store
metadata DB
durable queue
worker lease
secret store
observability
security gates
```

### Production-supported

```text id="6f5jul"
SLO
load/soak
failure injection
backup/recovery
alerting
runbook
migration
release gate
```

No layer may skip these.

---

## 17.27 最终系统不变量

Zephyr 最终必须满足以下不变量。

```text id="9j6ee8"
1. Every input has SourceIdentity.
2. Every task has TaskV1.
3. Every route has RouteDecision.
4. Every output artifact is in ArtifactManifest.
5. Every public output passes public validation.
6. Every internal evidence has visibility.
7. Every provider call is gated.
8. Every OCR/VLM output is candidate until validated.
9. Every derived export is generated from canonical structure.
10. Every chunk preserves source refs.
11. Every delivery has DeliveryReceipt.
12. Every retry has RetryDecision.
13. Every DLQ item is inspectable and replayable if policy allows.
14. Every maturity upgrade requires evidence.
15. Every production claim requires readiness proof.
```

---

## 17.28 最终一页式总图

```text id="ibclmh"
                         ┌──────────────────────┐
                         │   Core Contract Plane │
                         │ contracts / schemas   │
                         │ errors / policies     │
                         └──────────┬───────────┘
                                    │
External Inputs                     │
  documents / records / APIs / DBs  │
        │                           │
        ▼                           │
┌──────────────────────┐            │
│ Source Acquisition    │            │
│ identity/materialize  │            │
└──────────┬───────────┘            │
           ▼                        │
┌──────────────────────┐            │
│ Route / Capability    │◄──────────┘
│ intent/policy/profile │
└──────────┬───────────┘
           │
           ├─────────────────────────────────────────┐
           ▼                                         ▼
┌──────────────────────────────┐      ┌──────────────────────────────┐
│ UNS Document Intelligence     │      │ IT Structured Sync Runtime    │
│ parser/OCR/VLM/postprocess    │      │ spec/check/discover/read      │
│ DocTree/export/chunk/embed    │      │ state/checkpoint/projection   │
└──────────┬───────────────────┘      └──────────┬───────────────────┘
           │                                      │
           └──────────────────┬───────────────────┘
                              ▼
                  ┌──────────────────────┐
                  │ Ingest Execution      │
                  │ task/runner/worker    │
                  │ queue/artifact/replay │
                  └──────────┬───────────┘
                             ▼
                  ┌──────────────────────┐
                  │ Artifact / Evidence   │
                  │ manifest/lineage/view │
                  └──────────┬───────────┘
                             ▼
                  ┌──────────────────────┐
                  │ Delivery / Recovery   │
                  │ destination/receipt    │
                  │ retry/DLQ/replay       │
                  └──────────┬───────────┘
                             ▼
            Products / Operators / RAG / Search / Analytics

Cross-cutting:
  Security / Governance / Policy
  Testing / Quality / Benchmark Authority
```

---

## 17.29 最终拼接后的文档结构建议

完整文档最终应组织为：

```text id="gh7l1b"
Zephyr Ideal Kernel Blueprint v1

00 总纲
01 当前源码地基与理想内核分离
02 Core Contract Plane
03 Source Acquisition Plane
04 Route / Capability Plane
05 UNS Document Runtime
06 UNS Parser / Backend / Strategy Layer
07 OCR / Layout Plane
08 VLM / Model Provider Plane
09 Post-processing / DocTree Plane
10 Derived Export Plane
11 IT Structured Sync Runtime
12 Ingest Execution Plane
13 Destination / Delivery / Recovery Plane
14 Artifact / Evidence / Public Output Plane
15 Testing / Quality / Benchmark Authority
16 Security / Governance / Policy Plane
17 最终端到端蓝图
```

最终文档的核心用法：

```text id="t79knz"
1. 防止路线偏航。
2. 防止能力过度声明。
3. 作为后续核增强任务的北极星。
4. 作为模块边界审查依据。
5. 作为 Codex task prompt 的上位约束。
6. 作为能力 maturity 评估标准。
7. 作为 Zephyr 真实产品架构蓝图。
```

---

## 17.30 最终结论

完整理想 Zephyr 内核不是某个单模块，也不是某个模型，也不是某套文档。

它是：

```text id="mz5rhu"
Core contracts
  + Source acquisition
  + Route decision
  + UNS document intelligence
  + IT structured sync
  + OCR/Layout
  + VLM providers
  + Postprocess/DocTree
  + Derived export
  + Ingest execution
  + Destination/recovery
  + Artifact/evidence/public output
  + Testing/benchmark authority
  + Security/governance/policy
```

共同构成的上游数据内核。

最重要的最终原则：

```text id="9cclbn"
Zephyr 不能靠“更多文件”“更多 wrapper”“更多 contract”“更多模型”变强。
Zephyr 只能靠清晰边界、稳定 contract、真实 runtime、完整 evidence、严格 benchmark、安全 policy、可恢复 delivery 和可生产化 readiness 变强。
```

最终一句话：

```text id="9ti555"
Zephyr 的理想形态，是一个把所有上游数据从 source 到 public output 的全过程都变成可路由、可解释、可验证、可追踪、可恢复、可交付、可评估、可治理的内核系统。
```

[Part 17 完]
[Zephyr Ideal Kernel Blueprint v1 完整 00–17 批次结束]
