# Zephyr Ideal Kernel Blueprint v1 — Part 06

# UNS Parser / Backend / Strategy Layer

## 6.1 本批范围

本批定义 Zephyr 理想内核中的 **UNS Parser / Backend / Strategy Layer**。

Part 05 已经定义了 UNS Document Runtime 的文档类型全覆盖目标：text、Markdown、HTML、XML、JSON、CSV/TSV、XLS/XLSX、DOC/DOCX、ODT/RTF、PPT/PPTX、PDF text、PDF layout-heavy、scanned PDF、mixed PDF、image documents、EML/MSG、EPUB、code files、archive/nested docs 等。

Part 06 进一步回答：

1. 每个文档类型背后应该由哪些 parser strategy 支撑。
2. Parser、Backend、Strategy、Capability、Provider、Postprocess 之间如何分层。
3. 当前 wrapper/stub/router/source implementation 与理想 parser readiness 如何分离。
4. 本地 parser、Unstructured backend、HTTP backend、OCR backend、VLM backend、MinerU-like backend 应如何作为不同 backend slot 存在。
5. fast、hi_res、ocr_only、vlm_enriched、hybrid、safe_local、table_aware 等 strategy 应如何设计。
6. Parser output 如何进入 normalized element、PublicElementV1、DocTree、TableNode、ImageNode、Evidence。
7. Table extraction、Table to HTML、Image Description、Table Description、Extract、NER、Generative OCR 等能力在 parser/backend/strategy 层里该如何定位。
8. 如何避免“文件存在 / wrapper 存在 / backend adapter 存在”被误读成“高质量 parser 已就绪”。
9. 如何为接近 MinerU-like 高精度文档解析建立 parser/backend/strategy 层的架构基础。

本批不展开：

* OCR 具体图像预处理、bbox、CER/WER、table cell F1，这在 Part 07。
* VLM 具体模型/provider、DeepSeek-OCR、MinerU-like model selection、GPU/no-GPU，这在 Part 08。
* Post-processing、DocTree reconstruction、cross-page repair，这在 Part 09。
* HTML/Markdown/TXT/LaTeX render 细节，这在 Part 10。
* IT sync，这在 Part 11。
* Ingest execution，这在 Part 12。

---

## 6.2 Parser / Backend / Strategy Layer 的一句话定义

UNS Parser / Backend / Strategy Layer 是：

```text id="e7r2p1"
Zephyr 中负责把 RouteDecision 选定的文档处理策略，映射到具体 parser/backend 执行，并将 backend 原始输出归一化为 Zephyr 文档中间表示、PublicElement、DocTree 候选和 evidence 的执行适配层。
```

它连接三端：

```text id="4zinjj"
上游：
  SourceArtifact
  RouteDecision
  CapabilityProfile
  Policy

中间：
  ParserStrategy
  BackendAdapter
  ParserExecution
  RawParserOutput
  Normalization

下游：
  NormalizedElement
  PublicElementV1
  DocTreeCandidate
  TableNode
  ImageNode
  ParserReport
  QualityEvidence
```

这个层的核心不是“调用某个 parser 函数”，而是：

```text id="x14i81"
让不同文档类型、不同 backend、不同质量目标、不同资源策略，在 Zephyr 内形成统一、可切换、可验证、可降级、可审计的文档解析体系。
```

---

## 6.3 为什么必须拆 Parser / Backend / Strategy

过去最容易混淆的是：

```text id="zlh7za"
文件类型 wrapper
backend adapter
parser strategy
真实 parser quality
runtime readiness
```

例如：

```text id="fqsd0r"
partition/pdf.py exists
```

只能说明：

```text id="9q7pfv"
PDF partition entry exists.
```

它不能说明：

```text id="2dkh48"
PDF text extraction is accurate.
PDF table extraction is accurate.
Scanned PDF OCR works.
PDF layout is preserved.
PDF output can render HTML.
PDF parser is production ready.
```

因此理想 UNS 必须拆成六层：

```text id="18h029"
1. DocumentType
   文件族：PDF、DOCX、HTML、XLSX、image、email 等。

2. ParserStrategy
   处理策略：fast、hi_res、ocr_only、hybrid、table_aware、vlm_enriched 等。

3. BackendAdapter
   执行后端：safe local、Unstructured local、Unstructured API、OCR engine、VLM provider、MinerU-like backend 等。

4. ParserExecution
   一次具体运行：输入、配置、依赖、超时、返回、异常。

5. Normalization
   把 backend raw output 归一到 Zephyr 中间表示。

6. Output/Evidence
   PublicElement、DocTreeCandidate、TableNode、ImageNode、parser_report、quality_report。
```

只要不拆这六层，Zephyr 就会再次出现“模块存在即能力存在”的错觉。

---

## 6.4 当前地基与理想目标的分离

当前 UNS 源码地基可以作为理想 parser/backend/strategy 的起点。

当前地基包括：

```text id="wz3jce"
1. service.partition_file
2. LocalUnstructuredBackend
3. HttpUnsApiBackend
4. safe local text/Markdown path
5. FilePartitionResultV1
6. PublicElementV1 JSONL bridge
7. 多文档类型 partition wrappers/stubs/routers
8. OCR seam
9. chunk / embedding / vector staging
```

但当前不能直接宣称：

```text id="ehiowp"
1. 所有 wrappers 都对应高质量 parser。
2. 所有 wrappers 都有 fixture/golden。
3. 所有 wrappers 都统一输出 PublicElementV1。
4. OCR backend 可稳定运行。
5. VLM backend 可稳定运行。
6. MinerU-like parser 已接入。
7. HTML/Markdown derived output 已完整。
8. DocTree reconstruction 已完整。
9. Table to HTML 已质量达标。
10. production document runtime 已形成。
```

理想目标是将当前地基升级为：

```text id="g9g830"
DocumentType Matrix
  + Strategy Matrix
  + Backend Registry
  + Capability Registry
  + Normalization Layer
  + Evidence Layer
  + Quality Gate
```

---

## 6.5 Parser / Backend / Strategy 的核心术语

### 6.5.1 DocumentType

DocumentType 是输入分类。

示例：

```text id="zp3ar3"
plain_text
markdown
html
xml_document
json_document
csv_table_document
xlsx_workbook_document
docx_document
pptx_presentation
pdf_text
pdf_layout_heavy
pdf_scanned
pdf_mixed
image_document
email_document
epub_document
code_document
archive_document
```

DocumentType 只说明输入是什么，不说明该怎么处理。

### 6.5.2 ParserStrategy

ParserStrategy 是处理方法。

示例：

```text id="nyma9c"
safe_text_basic
markdown_blocks
html_dom
office_native
spreadsheet_document
pdf_fast
pdf_hi_res
ocr_only
layout_aware
table_aware
image_ocr
vlm_enriched
hybrid_page_route
archive_expand
```

Strategy 由 Route Plane 决定。Strategy 不等于 backend。

### 6.5.3 BackendAdapter

BackendAdapter 是执行具体 parser 或 provider 的适配器。

示例：

```text id="hgzyxq"
SafeLocalTextBackend
MarkdownBackend
HtmlDomBackend
LocalUnstructuredBackend
HttpUnsApiBackend
OfficeNativeBackend
SpreadsheetBackend
OcrBackend
DocumentVlmBackend
MinerULikeBackend
```

Backend 不应该直接定义全局策略。它只执行自己能执行的任务。

### 6.5.4 ParserExecution

ParserExecution 是一次具体运行。

它包括：

```text id="090x6c"
source artifact
strategy
backend
runtime profile
dependency snapshot
timeout
warnings
raw output
normalized output
evidence
```

### 6.5.5 RawParserOutput

RawParserOutput 是 backend 原始返回。

它可能是：

```text id="mac5ly"
unstructured Element list
OCR block list
HTML DOM nodes
Office paragraph/table objects
Spreadsheet sheets/cells
VLM JSON response
MinerU-like markdown/layout/table output
Plain text blocks
```

RawParserOutput 不能直接当 PublicElement 或 DocTree。

### 6.5.6 NormalizedElement

NormalizedElement 是 Zephyr 内部统一中间表示。

它应包含：

```text id="ofqd9d"
type
text
source_span
page_span
bbox
metadata
confidence
raw_refs
evidence_refs
order
parent_hint
```

### 6.5.7 PublicElementV1

PublicElementV1 是对外稳定的 row-level 输出。

### 6.5.8 DocTreeCandidate

DocTreeCandidate 是文档级结构构建的输入。

它来自 normalized elements、layout blocks、table nodes、image nodes、postprocess hints。

### 6.5.9 ParserReport

ParserReport 记录一次 parser/backend/strategy 的执行证据。

---

## 6.6 理想 UNS Parser 调用链

理想调用链如下：

```text id="2aypx0"
SourceArtifact
  -> RouteDecision
  -> ParserStrategyResolver
  -> BackendSelector
  -> ParserExecution
  -> RawParserOutput
  -> RawOutputAdapter
  -> NormalizedElement[]
  -> TableNode[] / ImageNode[] / LayoutBlock[]
  -> ParserReport
  -> PublicElementMapper
  -> DocTreeCandidateBuilder
  -> ArtifactWriter
```

更具体：

```text id="mqcq9g"
1. Receive RouteDecision
2. Load SourceArtifact
3. Validate parser strategy
4. Resolve backend
5. Check dependencies
6. Apply runtime profile
7. Execute backend
8. Capture raw output
9. Capture warnings/errors
10. Normalize raw output
11. Sanitize metadata
12. Build table/image/layout candidates
13. Build parser report
14. Emit normalized result
15. Handoff to postprocess / public output / derived export
```

---

## 6.7 ParserStrategyResolver

### 6.7.1 Resolver 输入

```text id="1ko3kf"
RouteDecision
DocumentType
TaskIntent
CapabilityProfile
Policy
RuntimeAvailability
```

### 6.7.2 Resolver 输出

```text id="7ix9cr"
ParserStrategyPlan:
  strategy_id
  document_type
  required_backend_kind
  required_capabilities
  dependency_requirements
  output_expectations
  fallback_strategies
```

### 6.7.3 Resolver 责任

```text id="2jhrc6"
1. 确认 route decision 中的 strategy 对 document type 合法。
2. 确认 strategy 所需能力存在。
3. 确认 strategy 不违反 policy。
4. 明确 fallback。
5. 明确 output expectations。
```

### 6.7.4 Resolver 不做的事

```text id="xkfb2s"
不读取文件内容。
不执行 backend。
不跑 OCR。
不调用 VLM。
不写 artifact。
```

---

## 6.8 BackendSelector

### 6.8.1 BackendSelector 输入

```text id="8qwgsa"
ParserStrategyPlan
CapabilityRegistry
DependencySnapshot
RuntimeProfile
ProviderPolicy
```

### 6.8.2 BackendSelector 输出

```text id="sg9q9r"
BackendSelection:
  backend_id
  backend_kind
  backend_maturity
  dependency_status
  external_service_status
  runtime_profile
  selected_reason
  rejected_backends
```

### 6.8.3 BackendSelector 规则

```text id="s889b1"
1. local-only policy 下不能选 external backend。
2. no-model policy 下不能选 VLM/MinerU-like model backend。
3. no-network policy 下不能选 HTTP UNS API backend。
4. no-GPU policy 下不能选 GPU-required backend。
5. production_safe_required 下不能选 experimental backend。
6. wrapper_only backend 不能满足 quality_required route。
```

---

## 6.9 BackendAdapter 通用接口

理想 backend adapter 应有统一接口。

```text id="9tpo1m"
BackendAdapter:
  backend_id
  backend_kind
  supported_document_types
  supported_strategies
  required_dependencies
  required_runtime_profile
  execute(input, config, context) -> BackendResult
  healthcheck() -> BackendHealth
  describe_capability() -> BackendCapability
```

### 6.9.1 BackendResult

```text id="fa2832"
BackendResult:
  schema_version
  backend_id
  strategy_id
  status
  raw_output
  warnings
  errors
  metrics
  dependency_snapshot
  execution_time_ms
  evidence_refs
```

### 6.9.2 BackendHealth

```text id="u3iz1s"
BackendHealth:
  backend_id
  available
  dependency_status
  external_service_status
  model_status
  gpu_status
  notes
```

### 6.9.3 BackendCapability

```text id="1x6fx6"
BackendCapability:
  backend_id
  document_types
  strategies
  output_shapes
  supports_layout
  supports_tables
  supports_images
  supports_ocr
  supports_vlm
  supports_streaming
  maturity
```

---

## 6.10 ParserExecution 通用数据结构

一次 parser 运行应记录：

```text id="5xpht1"
ParserExecution:
  execution_id
  route_decision_id
  source_artifact_id
  document_type
  strategy_id
  backend_id
  backend_version
  dependency_snapshot
  runtime_profile
  started_at
  completed_at
  status
  warnings
  errors
  metrics
  raw_output_ref
  normalized_output_ref
  parser_report_ref
```

### 6.10.1 Metrics

```text id="1q4lmh"
bytes_read
pages_processed
elements_raw
elements_normalized
tables_detected
images_detected
ocr_pages
vlm_calls
execution_time_ms
peak_memory_mb
```

### 6.10.2 Status

```text id="322r91"
success
partial_success
unsupported
dependency_missing
failed
timeout
quality_failed
policy_denied
```

---

## 6.11 ParserReport

每次 parser 运行必须输出 ParserReport。

```text id="9cl1ei"
ParserReport:
  schema_version
  parser_execution_id
  route_decision_id
  source_artifact_id
  document_type
  strategy_id
  backend_id
  status
  warnings
  errors
  raw_output_summary
  normalized_output_summary
  artifact_refs
  quality_signals
  fallback_used
  unsupported_reason
```

ParserReport 是 machine evidence，不是 public output。

Public output 只能暴露 sanitized summary。

---

## 6.12 RawOutputAdapter

RawOutputAdapter 负责把 backend 原始输出转成 NormalizedElement。

### 6.12.1 输入类型

```text id="mzp9l6"
Unstructured element list
plain text blocks
HTML DOM nodes
Office document objects
Spreadsheet sheets/tables
OCR blocks
Layout regions
VLM JSON
MinerU-like markdown/layout/table result
```

### 6.12.2 输出

```text id="8g3kel"
NormalizedElement[]
TableNodeCandidate[]
ImageNodeCandidate[]
LayoutBlock[]
ParserWarning[]
```

### 6.12.3 规则

```text id="3czcqv"
1. 原始 output 不直接进入 PublicElement。
2. metadata 必须 sanitize。
3. bbox/page/order 必须标准化。
4. confidence 必须统一范围。
5. table/image/layout evidence 必须引用，不内嵌过量原始数据。
6. unsupported raw type 必须记录 warning。
```

---

## 6.13 Safe Local Text Backend

### 6.13.1 目标

Safe Local Text Backend 是最小、确定性、无外部依赖的文本解析 backend。

适用：

```text id="3bp7q7"
plain text
simple logs
simple markdown fallback
```

### 6.13.2 特性

```text id="shky7g"
no network
no model
no OCR
no external dependency
deterministic
fast
safe
```

### 6.13.3 输入

```text id="4txy7c"
local file path
encoding policy
max size
line split policy
paragraph split policy
```

### 6.13.4 输出

```text id="9n8ns0"
NormalizedElement:
  NarrativeText
  Title if markdown-like heading
  ListItem if simple markdown-like list
```

### 6.13.5 质量边界

可证明：

```text id="wnblgq"
text extraction from UTF-8/simple text
basic block splitting
deterministic output
```

不可证明：

```text id="q35iz2"
document layout
OCR
tables
image extraction
Office/PDF quality
```

---

## 6.14 Markdown Backend

### 6.14.1 目标

Markdown Backend 专门处理 Markdown 文档结构，而不是把 Markdown 当纯文本。

### 6.14.2 应支持

```text id="3y8g7p"
headings
paragraphs
lists
nested lists
code fences
blockquote
markdown tables
links
images
frontmatter
```

### 6.14.3 输出

```text id="4g9w6u"
Title
NarrativeText
ListItem
CodeBlock
Table
ImageRef
Metadata
DocTree hints
```

### 6.14.4 Strategy

```text id="t1v5yd"
markdown_blocks
markdown_structure_preserve
markdown_rag_mode
```

### 6.14.5 质量标准

```text id="a5ed81"
heading level accuracy
list nesting accuracy
code fence preservation
table structure preservation
frontmatter extraction
```

---

## 6.15 HTML DOM Backend

### 6.15.1 目标

HTML DOM Backend 应将 HTML 文档转成结构化文档元素，而不是粗暴抽文本。

### 6.15.2 输入

```text id="2lqtz1"
HTML file
web page artifact
Google Docs exported HTML
Confluence HTML
email HTML body
```

### 6.15.3 应支持

```text id="wevpdv"
DOM traversal
headings
paragraphs
lists
tables
images
links
metadata
main content extraction optional
script/style removal
boilerplate cleanup optional
```

### 6.15.4 输出

```text id="filqjt"
Title
NarrativeText
ListItem
TableNodeCandidate
ImageNodeCandidate
Link metadata
DocTree hints
```

### 6.15.5 Table handling

HTML table 应保留：

```text id="cl0mu3"
row/column
thead/tbody/tfoot
colspan/rowspan
caption
cell text
cell HTML
```

并生成：

```text id="kjh28y"
TableNodeCandidate
text_as_html
```

### 6.15.6 质量标准

```text id="7euz2e"
script/style filtering
DOM order correctness
table structure correctness
image alt/caption association
link preservation
```

---

## 6.16 Office Native Backend

### 6.16.1 目标

Office Native Backend 负责 DOCX/PPTX/XLSX 等 Office-like 文档的结构化读取。

### 6.16.2 DOCX

应支持：

```text id="abdocu"
paragraphs
headings
lists
tables
images
headers/footers
page breaks
comments future
track changes future
```

输出：

```text id="wnzbqt"
Title
NarrativeText
ListItem
TableNodeCandidate
ImageNodeCandidate
Header/Footer candidate
DocTree hints
```

### 6.16.3 PPTX

应支持：

```text id="q2j1og"
slide order
slide title
bullet list
speaker notes
tables
images
charts as image refs
```

输出：

```text id="wf79sx"
SlideNode candidate
Title
ListItem
NarrativeText
ImageNodeCandidate
SpeakerNote
```

### 6.16.4 XLSX

作为 UNS 文档时，应支持：

```text id="59q2p1"
workbook metadata
sheet order
table ranges
merged cells
headers
formatted values
raw values optional
formula metadata optional
hidden sheet policy
```

输出：

```text id="3yl0h0"
WorkbookNode candidate
SheetNode candidate
TableNodeCandidate
```

### 6.16.5 质量边界

Office Native Backend 成熟度必须按文件族分别声明：

```text id="y445y9"
docx != pptx != xlsx
```

不能因为 DOCX 行为通过，就宣称 Office family 全部 ready。

---

## 6.17 Spreadsheet Table Backend

### 6.17.1 目标

Spreadsheet Table Backend 专门处理 spreadsheet-as-document，不等于 IT records sync。

### 6.17.2 支持对象

```text id="ep1u1d"
CSV as document table
TSV as document table
XLS/XLSX workbook document
```

### 6.17.3 输出

```text id="3zai3s"
TableNodeCandidate
SpreadsheetMetadata
SheetMetadata
text_as_html
```

### 6.17.4 表格策略

```text id="j2egv4"
small_table_full_preserve
large_table_summary
large_table_artifact_only
header_inference
merged_cell_preserve
```

### 6.17.5 与 IT 的分界

UNS spreadsheet parser 输出 document table。

IT spreadsheet reader 输出 record envelopes。

同一文件可以按 intent route 到不同 flow。

---

## 6.18 PDF Fast Backend

### 6.18.1 目标

PDF Fast Backend 用于低成本数字 PDF 文本抽取。

### 6.18.2 适用

```text id="vdrqvj"
selectable text PDF
low-cost extraction
RAG rough ingestion
no high layout requirement
```

### 6.18.3 输出

```text id="j4o5c4"
NarrativeText
Title candidate
PageBreak
simple Table candidate optional
```

### 6.18.4 不适用

```text id="ufmz1z"
scanned PDF
table-heavy PDF
multi-column high fidelity
layout-critical document
form-heavy document
```

### 6.18.5 质量标准

```text id="sgw9zz"
text completeness
page order
basic reading order
no duplicate text
```

---

## 6.19 PDF Hi-Res / Layout-Aware Backend

### 6.19.1 目标

用于复杂 PDF：

```text id="3zgq0u"
multi-column
table-heavy
figure-heavy
academic papers
reports
forms
layout-critical documents
```

### 6.19.2 需要能力

```text id="o41vz4"
layout detection
region classification
table detection
figure detection
caption association
header/footer cleanup
reading order
```

### 6.19.3 输出

```text id="jvfmw8"
LayoutBlock
Title
NarrativeText
TableNodeCandidate
ImageNodeCandidate
FigureCaption
PageBreak
DocTree hints
```

### 6.19.4 后端候选

```text id="09b4bv"
Unstructured hi_res backend
layout model backend
MinerU-like backend candidate
OCR/Layout hybrid backend
```

### 6.19.5 质量标准

```text id="9wsgqw"
layout region accuracy
reading order score
table F1
figure-caption association
header/footer removal
```

---

## 6.20 OCR Backend Slot

### 6.20.1 目标

OCR backend slot 只负责 OCR/Layout 原始能力，不应直接冒充完整 parser。

### 6.20.2 输入

```text id="5h2mfx"
page image
scanned PDF page
standalone image
embedded image
```

### 6.20.3 输出

```text id="xvpu0a"
OCRBlock
OCRLine
OCRToken
bbox
confidence
language
layout region candidate
```

### 6.20.4 后端候选

```text id="nzed49"
TesseractBackend
PaddleOCRBackend
DeepSeekOCRBackend candidate
DocumentOCRModelBackend candidate
```

### 6.20.5 规则

```text id="znznrd"
OCR backend output must pass through normalization and postprocess.
OCR backend must not directly produce final DocTree.
OCR backend must not be enabled when policy forbids OCR/model/GPU/network.
```

---

## 6.21 VLM Backend Slot

### 6.21.1 目标

VLM backend slot 用于高复杂度视觉文档理解，但不是默认 parser。

### 6.21.2 输入

```text id="34t5ti"
page image
layout blocks
OCR blocks
table candidates
image crops
source page context
```

### 6.21.3 输出

```text id="9flpgg"
VLMObservation
VLMRepairCandidate
TableRepairCandidate
ImageDescriptionCandidate
FieldExtractionCandidate
DocTreeRepairHint
```

### 6.21.4 VLM 不直接输出

```text id="xusffq"
final PublicElement
final document.html
final document.md
production-ready extraction result
```

这些必须经过 mapping、validation、postprocess、quality gate。

### 6.21.5 使用条件

```text id="o3qoib"
policy allows VLM
provider runtime exists
mock/live tests exist
schema mapping exists
quality target justifies
cost/latency budget allows
```

---

## 6.22 MinerU-like Backend Slot

### 6.22.1 目标

MinerU-like backend slot 表示一种高质量文档解析 backend 类型，不等于当前已接入 MinerU。

它的理想职责：

```text id="z00239"
layout-aware parsing
table extraction
formula/image handling
OCR integration
markdown/html reconstruction
document structure reconstruction
```

### 6.22.2 可能输入

```text id="mfaalh"
PDF
image
Office converted to PDF/images
page images
```

### 6.22.3 可能输出

```text id="4bsvcl"
markdown candidate
layout json
tables
images
formula candidates
reading order
bbox
```

### 6.22.4 Zephyr 适配规则

MinerU-like raw output 不能直接成为 Zephyr canonical output。

必须映射到：

```text id="ys1lph"
NormalizedElement
TableNode
ImageNode
FormulaNode
DocTreeCandidate
ParserReport
QualityEvidence
```

### 6.22.5 选择条件

```text id="bp9ljm"
document complexity high
quality target high
backend available
dependencies available
runtime resources available
benchmark passed
policy allows model/dependency
```

### 6.22.6 禁止声明

```text id="l64m0v"
MinerU-like backend slot exists
  != MinerU current integration
  != MinerU quality achieved
  != all PDFs solved
```

---

## 6.23 Archive Expansion Backend

### 6.23.1 目标

Archive backend 不解析文档内容，而是展开 nested source artifacts。

### 6.23.2 输入

```text id="v8mdy5"
zip
tar
tar.gz
future 7z
```

### 6.23.3 输出

```text id="fca7l3"
child DocumentSourceArtifact[]
archive_manifest
unsupported entries
security warnings
```

### 6.23.4 安全

```text id="sqbsxx"
zip slip prevention
max depth
max entries
max uncompressed size
path normalization
```

---

## 6.24 Parser Strategy Matrix

### 6.24.1 Matrix 字段

```text id="7ln839"
strategy_id
document_types
default_backend
fallback_backends
requires_ocr
allows_vlm
requires_layout
supports_tables
supports_images
supports_doc_tree
supports_html_export
supports_markdown_export
maturity_required
quality_metrics
```

### 6.24.2 示例：safe_text_basic

```text id="2rm3ii"
strategy_id: safe_text_basic
document_types: [plain_text, log]
default_backend: SafeLocalTextBackend
requires_ocr: false
allows_vlm: false
requires_layout: false
supports_tables: false
supports_doc_tree: basic
quality_metrics: text completeness, deterministic ID
```

### 6.24.3 示例：pdf_fast

```text id="x6rn92"
strategy_id: pdf_fast
document_types: [pdf_text]
default_backend: LocalUnstructuredBackend or PDFTextBackend
requires_ocr: false
allows_vlm: false
requires_layout: optional
supports_tables: low confidence
supports_doc_tree: limited
quality_metrics: text completeness, basic reading order
```

### 6.24.4 示例：pdf_hi_res

```text id="v2jdb0"
strategy_id: pdf_hi_res
document_types: [pdf_layout_heavy, pdf_text]
requires_layout: true
supports_tables: true
supports_images: true
allows_vlm: optional
quality_metrics: reading order, table F1, layout IoU
```

### 6.24.5 示例：ocr_only

```text id="sqpcoe"
strategy_id: ocr_only
document_types: [pdf_scanned, image_document]
requires_ocr: true
requires_layout: true
allows_vlm: optional
quality_metrics: CER, WER, bbox IoU, reading order
```

### 6.24.6 示例：vlm_enriched

```text id="8c6z2r"
strategy_id: vlm_enriched
document_types: [image_document, pdf_scanned, pdf_layout_heavy]
requires_ocr_or_image: true
allows_vlm: true
supports_table_repair: true
supports_image_description: true
supports_field_extraction: true
quality_metrics: task-specific
```

### 6.24.7 示例：hybrid_page_route

```text id="5zmoh4"
strategy_id: hybrid_page_route
document_types: [pdf_mixed, long_pdf]
per_page_strategy: true
backends:
  text pages -> pdf_fast
  scanned pages -> ocr_only
  layout pages -> pdf_hi_res
  complex pages -> vlm_enriched optional
quality_metrics: cross-page order, duplicate suppression
```

---

## 6.25 Extraction capabilities 在本层的位置

用户此前提到的 Extract、NER、Image Description、Table Description、Generative OCR 等不能混为 parser。

### 6.25.1 Text extraction

属于 parser 基础能力。

```text id="3rb0ye"
document -> text elements
```

### 6.25.2 Structure extraction

属于 parser + postprocess 交界。

```text id="24dobp"
document -> headings / sections / tables / images / lists / code / formulas
```

### 6.25.3 Field extraction

例如发票字段、合同条款、简历字段。

它不应是默认 parser 输出，而应是 downstream extractor：

```text id="1s43td"
PublicElement / DocTree / Evidence
  -> Extractor
  -> FieldExtractionResult
```

字段抽取可以使用 rule-based、NER、LLM/VLM，但必须独立成能力层。

### 6.25.4 NER

NER 不应污染基础 parser。

正确位置：

```text id="4v4bwt"
Postprocess / Enrichment / Extractor layer
```

输入：

```text id="zuusjj"
PublicElement text
DocTree paragraphs
```

输出：

```text id="fk1q3d"
EntityMention
EntityType
confidence
source_element_ref
```

### 6.25.5 Image Description

Image Description 不属于普通 parser 基础能力。

层级：

```text id="h1asy7"
L0 ImageRef only
L1 source alt/caption
L2 OCR-nearby text
L3 VLM image description
L4 domain-specific image extraction
```

### 6.25.6 Table Description

Table Description 也不等于 table extraction。

分层：

```text id="pii2gu"
table extraction:
  detect rows/cells/headers

table normalization:
  build TableNode / HTML

table description:
  summarize table purpose and content

table semantic extraction:
  extract key metrics/entities/relations
```

Table Description 应在 enrichment layer，不在 raw parser layer。

### 6.25.7 Generative OCR

Generative OCR 是 OCR/VLM plane 的能力，不是普通 parser wrapper。

它可能承担：

```text id="kf33rg"
OCR correction
layout-aware transcription
table repair
formula transcription
document reconstruction candidate
```

但输出必须经过：

```text id="2ihhpk"
schema validation
normalization
evidence mapping
quality gate
```

不能直接成为 canonical output。

### 6.25.8 Table to HTML

Table to HTML 有两个阶段：

```text id="6fmcjm"
1. parser/table extraction stage:
   TableNodeCandidate carries text_as_html candidate.

2. derived export stage:
   TableNode -> tables/<table_id>.html
```

因此 Table to HTML 横跨 parser/table runtime 与 derived export plane，但 canonical source 应是 TableNode，而不是 raw HTML string。

---

## 6.26 Backend Dependency Gate

每个 backend 必须有 dependency gate。

### 6.26.1 DependencySnapshot

```text id="vg189w"
DependencySnapshot:
  package_name
  version
  installed
  import_ok
  runtime_ok
  optional
  error
```

### 6.26.2 Backend requirements

Examples:

```text id="zgbz9v"
LocalUnstructuredBackend:
  requires unstructured
  optional extras per file type

PaddleOCRBackend:
  requires paddleocr
  requires model files or no-download policy exception
  may require CPU/GPU profile

MinerULikeBackend:
  requires model/package/runtime assets
  may require GPU
  requires license/readiness check

HttpUnsApiBackend:
  requires network
  requires endpoint config
  may require credentials
```

### 6.26.3 Dependency failure

If missing:

```text id="j2grnp"
status = dependency_missing
fallback if available
parser_report records missing dependency
public-safe warning optional
```

Do not silently degrade without evidence.

---

## 6.27 Backend Runtime Profiles

Backends must declare runtime profile.

```text id="u5xjn3"
local_cpu
local_gpu
remote_http
external_service
model_local
model_remote
operator_only
production_candidate
```

### 6.27.1 local_cpu

Allowed in local deterministic runs if dependencies installed.

### 6.27.2 local_gpu

Requires explicit GPU policy and resource check.

### 6.27.3 remote_http

Requires network policy and credential handling.

### 6.27.4 model_local

Requires model asset policy.

### 6.27.5 model_remote

Requires provider policy, cost policy, data policy.

### 6.27.6 production_candidate

Requires behavior, quality, observability, security, and failure tests.

---

## 6.28 Parser Output Normalization

### 6.28.1 Type mapping

Backend raw types must map to Zephyr normalized types.

Examples:

```text id="zx4lsl"
unstructured.Title -> Title
unstructured.NarrativeText -> NarrativeText
unstructured.ListItem -> ListItem
unstructured.Table -> Table
HTML h1/h2/h3 -> Title(level)
HTML p -> NarrativeText
HTML li -> ListItem
OCR block -> NarrativeText with bbox/confidence
VLM table repair -> TableNodeCandidate with evidence
```

### 6.28.2 Metadata normalization

Normalize:

```text id="m72x6t"
page_number
filename
filetype
coordinates
language
section
parent_id
text_as_html
table_id
image_id
confidence
```

### 6.28.3 Order normalization

Need stable order:

```text id="xmlcol"
source order
page order
reading order
layout order
postprocess order
```

### 6.28.4 Confidence normalization

Different backends have different confidence scales.

Zephyr should normalize to:

```text id="bo0fzy"
0.0 - 1.0
```

and record original scale in evidence.

---

## 6.29 Parser Warnings

Warnings are first-class evidence.

```text id="5qf6tk"
partial_parse
fallback_used
unsupported_element_type
table_low_confidence
layout_order_uncertain
ocr_low_confidence
dependency_missing
provider_disabled
large_file_truncated
metadata_sanitized
secret_like_metadata_removed
```

Warnings must be:

```text id="lue9mr"
machine-readable
public-safe summary optional
linked to source artifact and parser execution
```

---

## 6.30 Parser Failure Taxonomy

Parser failures:

```text id="pvs57q"
unsupported_document_type
unsupported_strategy
dependency_missing
backend_unavailable
backend_timeout
backend_crashed
file_corrupt
file_encrypted
file_too_large
parser_output_invalid
normalization_failed
quality_below_threshold
policy_denied
```

Each failure must include:

```text id="y34dfp"
error_code
retryable
strategy_id
backend_id
source_artifact_id
route_decision_id
public_message
operator_detail
```

---

## 6.31 Parser Security Rules

### 6.31.1 Metadata sanitization

Remove or block secret-like keys:

```text id="pzoyog"
token
api_key
secret
password
authorization
cookie
private_key
credential
```

### 6.31.2 Path safety

Public metadata must not expose internal absolute paths.

### 6.31.3 Raw output isolation

Raw parser output should be internal evidence, not public.

### 6.31.4 Archive safety

Archive expansion must protect against:

```text id="lyvk2f"
zip slip
path traversal
nested bombs
huge decompression
```

### 6.31.5 Model output safety

VLM/OCR model output must not be blindly trusted.

---

## 6.32 Parser Quality Gate

A parser route can have quality gate.

### 6.32.1 Basic quality gate

```text id="ddwuga"
non-empty output
no fatal warnings
valid schema
metadata sanitized
element order deterministic
```

### 6.32.2 Document quality gate

```text id="1xtfvc"
element type accuracy
reading order
heading hierarchy
table detection
image association
```

### 6.32.3 OCR quality gate

```text id="z9752r"
CER/WER
bbox IoU
confidence threshold
```

### 6.32.4 Table quality gate

```text id="v6mvm3"
row count
column count
cell F1
merged cell accuracy
header detection
```

### 6.32.5 Gate result

```text id="3dk6vo"
passed
warning
failed
not_applicable
not_measured
```

Quality not measured must not be reported as quality passed.

---

## 6.33 Parser Test Matrix

### 6.33.1 Wrapper existence tests

Ensure wrapper calls correct facade.

```text id="qbdg29"
partition/pdf.py delegates to service.partition_file
```

This is L2/L3, not quality.

### 6.33.2 Fixture behavior tests

Run real sample files.

```text id="4vxygs"
sample.pdf
sample.docx
sample.html
sample.xlsx
sample.eml
sample.png
```

### 6.33.3 Golden output tests

Compare normalized output.

```text id="pxd2ng"
elements.jsonl
tables.jsonl
document_tree.json
document.html
```

### 6.33.4 Dependency-missing tests

Ensure clear fallback.

```text id="ek7fn5"
unstructured missing
PaddleOCR missing
VLM disabled
network disabled
```

### 6.33.5 Quality benchmark tests

Measure OCR/table/layout.

### 6.33.6 Anti-overclaim tests

Fail if docs/registry claim:

```text id="sdh7rw"
wrapper_exists -> quality_ready
```

---

## 6.34 Parser Registry

UNS should maintain parser registry.

```text id="c01oii"
ParserRegistryEntry:
  parser_id
  document_type
  strategies
  backend_candidates
  maturity
  dependencies
  test_status
  quality_status
  production_status
  supported_outputs
  unsupported_outputs
```

Example:

```text id="5kt846"
parser_id: pdf_text_parser
document_type: pdf_text
strategies: [pdf_fast]
backend_candidates: [LocalUnstructuredBackend, PDFTextBackend]
maturity: fixture_proven or wrapper_only
supported_outputs: [elements]
unsupported_outputs: [DocTree, table_high_quality] unless proven
```

---

## 6.35 Backend Registry

Backend registry separately tracks execution backends.

```text id="36rtx0"
BackendRegistryEntry:
  backend_id
  backend_kind
  package
  runtime_profile
  dependency_requirements
  external_service
  model_assets
  supported_strategies
  supported_document_types
  healthcheck
  maturity
  quality_baseline
```

Parser registry maps document/strategy to backend.

Backend registry maps backend to runtime/dependency reality.

---

## 6.36 Parser / Backend / Strategy 与 Ingest 的接口

Ingest should call UNS public facade, not private parser internals.

Correct:

```text id="4pnwlm"
Ingest:
  TaskV1 -> RouteDecision -> uns_stream public runtime facade
```

Incorrect:

```text id="jd6egs"
Ingest imports uns_stream.partition.pdf internals
Ingest imports uns_stream._internal enhanced parser
Ingest directly constructs backend-specific objects
```

UNS facade should expose:

```text id="7n9vf3"
parse_document(route_decision, source_artifact, runtime_context) -> UnsParseResult
partition_file(...) legacy/compat
```

---

## 6.37 UnsParseResult

Ideal `UnsParseResult`:

```text id="z0rpza"
UnsParseResult:
  schema_version
  route_decision_id
  source_artifact_id
  document_type
  strategy_id
  backend_id
  status
  normalized_elements
  public_elements optional
  doc_tree_candidate optional
  table_candidates
  image_candidates
  layout_blocks
  warnings
  errors
  artifact_refs
  parser_report_ref
  quality_report_ref
```

This result is the handoff from parser layer to postprocess/output/artifact layers.

---

## 6.38 Parser Layer 与 Post-processing 的边界

Parser layer should not fully own:

```text id="djsrv6"
title hierarchy reconstruction across pages
paragraph cross-page merge
table cross-page repair
figure-caption global binding
document-level section tree
semantic cleanup
```

Those belong to Part 09 Post-processing / DocTree.

Parser layer should provide:

```text id="fnm3i3"
raw elements
layout hints
table candidates
image candidates
page order
bbox/confidence
warnings
```

Postprocess builds coherent document structure.

---

## 6.39 Parser Layer 与 Derived Export 的边界

Parser layer should not own final HTML/Markdown rendering.

It can produce:

```text id="4ltufd"
TableNodeCandidate.text_as_html
raw HTML table candidate
normalized image refs
DocTree hints
```

Derived Export layer produces:

```text id="o0t9eg"
document.html
document.md
document.txt
document.latex
review.html
tables/*.html
```

This prevents raw backend output from becoming canonical output.

---

## 6.40 Parser Layer 与 Extract / NER 的边界

Parser extracts document structure.

Extractor extracts semantic fields.

Correct pipeline:

```text id="ukjhxa"
Parser:
  document -> elements / tables / images / layout

Postprocess:
  elements -> DocTree

Extractor:
  DocTree / elements -> entities / fields / relations / summaries
```

NER should consume normalized text or DocTree, not raw parser output.

---

## 6.41 Production readiness of parser backends

A backend is production-supported only if:

```text id="b3d1fw"
1. dependency lock is stable
2. resource requirements known
3. timeout behavior tested
4. memory behavior tested
5. failure behavior tested
6. fixture tests exist
7. golden outputs exist
8. quality benchmarks exist
9. security review passed
10. observability exists
11. fallback exists
12. version compatibility policy exists
```

Without these, status is at most:

```text id="zffbj3"
operator_supported
production_candidate
```

---

## 6.42 Parser / Backend / Strategy 层的验收标准

This layer reaches ideal baseline when:

```text id="3rhz4x"
1. DocumentType registry exists.
2. ParserStrategy registry exists.
3. Backend registry exists.
4. ParserStrategyResolver exists.
5. BackendSelector exists.
6. BackendAdapter interface exists.
7. ParserExecution record exists.
8. ParserReport exists.
9. RawOutputAdapter exists.
10. NormalizedElement exists.
11. TableNodeCandidate/ImageNodeCandidate/LayoutBlock handoff exists.
12. UnsParseResult exists.
13. Dependency gates exist.
14. Policy gates exist.
15. OCR/VLM backends are gated and not default.
16. MinerU-like backend slot is modeled but not overclaimed.
17. Table to HTML is routed through TableNode, not raw output.
18. Image/Table Description and NER are downstream enrichment/extraction, not base parser.
19. Tests distinguish wrapper existence from parser quality.
20. Quality gates distinguish not_measured from passed.
```

---

## 6.43 Part 06 结论

UNS Parser / Backend / Strategy Layer 的核心结论：

```text id="rq614u"
文档类型不是 parser readiness。
parser strategy 不是 backend。
backend adapter 不是质量证明。
OCR/VLM/MinerU-like backend slot 不是当前 runtime。
raw parser output 不是 canonical public output。
```

理想 UNS 必须形成：

```text id="wnqi70"
DocumentType Matrix
  + ParserStrategy Matrix
  + Backend Registry
  + Dependency Gate
  + Runtime Profile
  + RawOutputAdapter
  + NormalizedElement
  + Table/Image/Layout candidates
  + ParserReport
  + Quality Gate
```

这样 Zephyr 才能从当前 wrapper/backend facade 地基，走向真正的高质量文档解析内核。

一句话：

```text id="g1yq48"
Part 06 的目标是让 Zephyr 不再按文件名或 wrapper 幻觉解析文档，而是按 strategy、backend、maturity、policy、quality 和 evidence 解析文档。
```

[Part 06 完]
下一批：Part 07 — OCR / Layout Plane：OCR 升级、版面、表格、阅读顺序
