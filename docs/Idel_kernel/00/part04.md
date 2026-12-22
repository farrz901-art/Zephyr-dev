# Zephyr Ideal Kernel Blueprint v1 — Part 04

# Route / Capability Plane：调度大脑

## 4.1 本批范围

本批定义 Zephyr 理想内核中的 **Route / Capability Plane**。

Route / Capability Plane 是 Zephyr 的调度大脑。它负责把 Source Acquisition Plane 交出的输入事实，转换成可执行的处理路径：

```text
SourceArtifact / StructuredSourceArtifact / TaskIntent / Policy
  -> RouteCandidate
  -> CapabilityRequirement
  -> CapabilityProfile
  -> RouteDecision
  -> ExecutionPlan
```

它解决的问题不是“某个文件该用哪个函数解析”这么简单，而是：

```text
1. 这个输入到底是什么？
2. 用户或系统想从它得到什么？
3. 它应该走 UNS、IT，还是 hybrid？
4. 当前可用的 source、parser、OCR、VLM、postprocess、chunk、embedding、destination 能力有哪些？
5. 哪些能力只是源码入口存在，哪些行为已证明，哪些可用于生产？
6. 该选择 fast、hi_res、ocr_only、vlm、hybrid、safe_local 还是 unsupported？
7. 失败时如何 fallback？
8. 输出应该是 PublicElement、DocTree、HTML、Markdown、Records、Chunks、Evidence，还是只做 dry-run？
9. 是否允许联网、下载模型、使用 GPU、调用外部 provider、访问 credential？
10. 是否满足 quality target、latency budget、cost budget、security policy？
```

Route / Capability Plane 的根本职责是：

```text
让 Zephyr 的每一次运行都有明确、可解释、可审计、可复现的处理决策。
```

---

## 4.2 Route Plane 的一句话定义

Route / Capability Plane 是：

```text
Zephyr 中根据输入事实、任务意图、能力状态、策略约束、质量目标和运行资源，选择 UNS / IT / OCR / VLM / postprocess / chunk / embedding / delivery 路径的内核决策层。
```

它输出的不是最终结果，而是：

```text
RouteDecision
ExecutionPlan
FallbackPlan
UnsupportedReason
RouteEvidence
```

Route 只决定“应该怎么处理”，不直接执行 parser、OCR、VLM、delivery、worker 或 API。

---

## 4.3 Route Plane 不是什么

### 4.3.1 Route 不是 Source

Source Acquisition 负责获取、materialize、fingerprint 输入。

Route 不应该直接：

```text
下载文件
拉取 S3 object
连接 PostgreSQL
读取 Kafka
调用 Google Drive API
解析 Confluence page
```

Route 只消费 Source Plane 产出的事实：

```text
source_kind
mime_type
extension
size_bytes
sha256
structured_candidate
document_candidate
permission_snapshot
content_sample
source_capability
```

### 4.3.2 Route 不是 Parser

Route 不应该直接：

```text
partition_pdf
partition_docx
run_ocr
extract_table
convert_html
```

Route 只选择：

```text
parser strategy
backend
OCR policy
VLM policy
postprocess policy
```

### 4.3.3 Route 不是 Ingest Runner

Route 不应该直接：

```text
process_task
write artifacts
deliver destination
ack queue
write DLQ
```

Route 输出决策，Ingest 执行。

### 4.3.4 Route 不是 Provider Runtime

Route 不应该因为发现有 VLM contract 就调用模型。

Route 可以说：

```text
vlm_allowed = true
vlm_provider_candidate = local_deepseek_ocr_candidate
runtime_required = gpu_optional
```

但不能执行：

```text
download_model
load_gpu
call_provider
```

### 4.3.5 Route 不是 Quality Benchmark

Route 可以选择 quality target，但不能证明 quality 达标。

例如：

```text
quality_target = table_structure_high
```

这只是要求，不是结果。

---

## 4.4 为什么 Route Plane 是 Zephyr 的调度大脑

没有 Route Plane，Zephyr 会退化成：

```text
按文件后缀调用 parser
按 flow_kind 硬切 UNS / IT
按模块存在误判能力
按当前源码入口误判 production readiness
按上一次任务的边界文档误判成熟度
```

这正是过去内核增强容易偏航的根源。

Route Plane 的作用是建立一个中间决策层：

```text
文件存在
  不直接变成能力

能力存在
  不直接变成默认启用

模型存在
  不直接变成 provider runtime

source reader 存在
  不直接变成 hosted connector

local runner 存在
  不直接变成 production scheduler
```

Route 必须显式判断：

```text
当前能力成熟度
当前策略允许项
当前任务意图
当前资源可用性
当前质量目标
当前风险
```

---

## 4.5 Route Plane 的核心输入

Route 输入来自多个 plane。

### 4.5.1 Source facts

来自 Source Acquisition Plane：

```text
SourceArtifact:
  source_id
  source_kind
  filename
  extension
  mime_type
  detected_mime_type
  size_bytes
  sha256
  modified_at
  version_id
  permission_snapshot_ref
  credential_ref
  local_path
  object_uri
  attachment_refs
  parent_source_ref
```

IT source facts：

```text
StructuredSourceArtifact:
  connector_kind
  stream_name
  schema
  primary_key
  cursor_field
  checkpoint
  sync_mode
  record_count_candidate
```

### 4.5.2 Input inspection facts

由 lightweight inspection 产生：

```text
FileInspection:
  extension
  mime_type
  magic_type
  binary_or_text
  encoding
  file_size
  page_count_candidate
  image_count_candidate
  table_candidate
  scanned_candidate
  encrypted_candidate
  malformed_candidate
```

重要原则：

```text
Route inspection 可以做轻量探测；
不能做完整解析；
不能产生最终 public output；
不能调用 OCR/VLM。
```

### 4.5.3 Task intent

来自用户、API、CLI、workflow 或 system policy。

```text
TaskIntent:
  parse_document
  extract_text
  preserve_layout
  extract_tables
  extract_images
  generate_markdown
  generate_html
  build_rag_chunks
  embed_chunks
  sync_records
  project_records_to_text
  deliver_to_destination
  dry_run
  benchmark
```

同一输入在不同 intent 下路线不同。

示例：

```text
xlsx + parse_document
  -> UNS spreadsheet-as-document

xlsx + sync_records
  -> IT tabular records

pdf + extract_text_low_cost
  -> UNS pdf_fast

pdf + preserve_tables_high_quality
  -> UNS pdf_hi_res or pdf_hybrid

scanned_pdf + extract_text
  -> UNS OCR route

scanned_pdf + table_understanding
  -> UNS OCR + Layout + VLM/Postprocess candidate
```

### 4.5.4 Policy constraints

来自 config、operator、tenant、environment：

```text
Policy:
  allow_network
  allow_external_service
  allow_model_provider
  allow_model_download
  allow_gpu
  allow_ocr
  allow_vlm
  allow_embedding_provider
  allow_remote_destination
  max_file_size
  max_pages
  max_cost
  max_latency
  require_deterministic
  require_public_safe_output
  require_no_secret_leak
```

### 4.5.5 Capability registry

Route 必须读取 capability registry，而不是从文件名猜能力。

```text
CapabilityRegistry:
  capability_id
  owner_package
  source_status
  behavior_status
  quality_status
  production_status
  dependencies
  allowed_profiles
  forbidden_profiles
  input_kinds
  output_kinds
```

### 4.5.6 Runtime availability

运行时资源状态：

```text
RuntimeAvailability:
  local_cpu_available
  local_gpu_available
  memory_limit
  disk_limit
  queue_available
  worker_available
  provider_available
  credential_available
  dependency_available
  external_service_available
```

### 4.5.7 Quality target

质量目标：

```text
QualityTarget:
  low_cost
  deterministic
  fast
  high_accuracy
  preserve_layout
  preserve_tables
  preserve_images
  OCR_required
  VLM_allowed
  no_model
  no_network
  production_safe
```

---

## 4.6 Route Plane 的核心输出

### 4.6.1 RouteCandidate

Source Acquisition 后的初始候选。

```text
RouteCandidate:
  source_artifact_id
  source_kind
  input_kind_candidates
  document_candidate
  structured_candidate
  binary_candidate
  table_candidate
  image_candidate
  scanned_candidate
  email_candidate
  archive_candidate
  supported_flow_candidates
  inspection_warnings
```

示例：

```text
CSV file:
  document_candidate = true
  structured_candidate = true
  supported_flow_candidates = [UNS_TABLE_DOCUMENT, IT_TABULAR_RECORDS]
```

### 4.6.2 CapabilityRequirement

任务要求。

```text
CapabilityRequirement:
  required_flow
  required_output
  required_quality
  required_artifacts
  required_evidence
  required_destination
  required_runtime_profile
  required_security_level
```

示例：

```text
extract tables from scanned PDF:
  required_flow = UNS
  required_capabilities = [OCR, layout, table_reconstruction]
  required_output = [PublicElementV1, TableNode, table.html]
  required_quality = table_structure_high
```

### 4.6.3 CapabilityProfile

当前能力画像。

```text
CapabilityProfile:
  capability_id
  maturity
  owner_package
  input_support
  output_support
  dependency_state
  provider_state
  test_state
  quality_state
  production_state
```

示例：

```text
UNS partition type wrappers:
  maturity = wrapper_exists_but_quality_not_proven
  owner_package = uns-stream
  production_state = not_supported_from_source
```

### 4.6.4 RouteDecision

核心决策对象。

```text
RouteDecision:
  schema_version
  route_id
  task_id
  source_artifact_id
  flow_kind
  input_kind
  selected_strategy
  selected_backend
  selected_runtime_profile
  selected_output_policy
  selected_evidence_policy
  selected_destination_policy
  ocr_policy
  vlm_policy
  postprocess_policy
  chunk_policy
  embedding_policy
  vector_policy
  fallback_policy
  unsupported_reason
  rejected_alternatives
  decision_rationale
  risk_flags
  quality_target
  cost_estimate
  latency_estimate
```

### 4.6.5 ExecutionPlan

ExecutionPlan 将 RouteDecision 转为 Ingest 可执行结构。

```text
ExecutionPlan:
  task_id
  route_decision_id
  flow_plan
  module_steps
  artifact_plan
  evidence_plan
  destination_plan
  retry_plan
  cleanup_plan
```

RouteDecision 是“为什么这么选”；ExecutionPlan 是“如何交给 runtime 执行”。

### 4.6.6 FallbackPlan

```text
FallbackPlan:
  primary_strategy
  fallback_strategies
  fallback_conditions
  degradation_allowed
  output_degradation
  evidence_required
```

示例：

```text
PDF table extraction:
  primary = pdf_hi_res
  fallback = pdf_fast + table_unavailable_warning
  fallback condition = missing dependency / timeout
```

### 4.6.7 UnsupportedReason

不支持也必须结构化。

```text
UnsupportedReason:
  unsupported_code
  input_kind
  required_capability
  missing_dependency
  disabled_policy
  maturity_too_low
  security_blocked
  user_action
  public_message
  operator_detail
```

---

## 4.7 Route 的完整决策流程

理想 Route 流程：

```text
1. Receive SourceArtifact / StructuredSourceArtifact
2. Inspect input facts
3. Resolve task intent
4. Generate RouteCandidates
5. Query CapabilityRegistry
6. Filter by policy
7. Filter by maturity
8. Filter by runtime availability
9. Match quality target
10. Select flow kind
11. Select strategy
12. Select backend/provider/runtime profile
13. Build fallback plan
14. Build output/evidence policy
15. Build destination policy
16. Emit RouteDecision
17. Emit ExecutionPlan
18. Record RouteEvidence
```

每一步都必须可审计。

---

## 4.8 Flow kind 决策

### 4.8.1 UNS

选择 UNS 的情况：

```text
document-like input
text extraction
layout preservation
table-as-document
image/scanned file
HTML document
email body/attachments
Office document
PDF document
RAG document preparation
derived Markdown/HTML export
```

### 4.8.2 IT

选择 IT 的情况：

```text
record-like input
structured JSON
database table
API record pages
Kafka topic messages
MongoDB documents
ClickHouse query results
CSV/XLSX as rows
incremental sync
checkpoint/resume
```

### 4.8.3 Hybrid

Hybrid 情况：

```text
email with structured attachment
XLSX both document and records
PDF containing tables to extract as records
database record containing document blobs
web page with embedded data tables
document parsing followed by structured extraction
IT records projected into document chunks for RAG
```

Hybrid 必须显式建模，不能暗中从 UNS 结果塞进 IT，或从 IT records 偷走文档处理。

### 4.8.4 Unsupported

选择 unsupported 的情况：

```text
no matching parser
capability maturity too low
dependency missing
policy forbids network/model/GPU/OCR/VLM
file too large
security risk
unknown encrypted file
```

Unsupported 是合法输出，不是失败逃避。

---

## 4.9 UNS Route 细分

### 4.9.1 Text / log

```text
input:
  .txt / .log / text/plain

route:
  UNS safe text / basic_text

requirements:
  encoding detection
  null-byte rejection
  paragraph split

output:
  NarrativeText elements
```

### 4.9.2 Markdown

```text
input:
  .md / .markdown

route:
  markdown_blocks

requirements:
  headings
  lists
  paragraphs
  code fence future
  table future

output:
  Title / ListItem / NarrativeText
```

### 4.9.3 HTML

```text
input:
  .html / text/html / web page

route:
  html_dom / unstructured_html

requirements:
  title
  headings
  paragraphs
  lists
  tables
  links
  images
  boilerplate cleanup optional

output:
  PublicElements + optional DocTree + derived HTML review
```

### 4.9.4 PDF text

```text
input:
  text PDF

route options:
  pdf_fast
  pdf_hi_res if layout/table target

requirements:
  page metadata
  text order
  table candidate
```

### 4.9.5 PDF layout-heavy

```text
input:
  multi-column / table-heavy / academic PDF

route:
  pdf_hi_res
  layout analysis
  table extraction
  postprocess

fallback:
  pdf_fast with quality warning
```

### 4.9.6 Scanned PDF

```text
input:
  scanned PDF

route:
  pdf_ocr_only
  OCR/Layout
  optional VLM if allowed

requirements:
  page image extraction
  OCR blocks
  reading order
  confidence
```

### 4.9.7 Image document

```text
input:
  png / jpg / tiff / bmp / heic

route:
  image_ocr
  image_layout
  optional VLM

requirements:
  orientation
  OCR
  bbox
  reading order
```

### 4.9.8 DOC/DOCX/ODT/RTF

```text
route:
  office_parser / unstructured_backend

requirements:
  paragraphs
  headings
  lists
  tables
  headers/footers
  embedded images
```

### 4.9.9 PPT/PPTX

```text
route:
  presentation_parser

requirements:
  slides
  titles
  bullets
  speaker notes
  tables
  images
  slide order
```

### 4.9.10 CSV/TSV/XLS/XLSX as document

```text
route:
  spreadsheet_document

requirements:
  sheet metadata
  table elements
  text_as_html
  cell structure
```

### 4.9.11 EML/MSG

```text
route:
  email_document

requirements:
  subject/from/to/cc/bcc/date
  body plain/html
  attachments
  inline images
  thread metadata
```

### 4.9.12 EPUB

```text
route:
  ebook_document

requirements:
  chapters
  headings
  paragraphs
  metadata
  embedded images
```

### 4.9.13 Code files

```text
route:
  code_document

requirements:
  language detection
  code block preservation
  comments/docstrings
  line metadata optional
```

### 4.9.14 Archive

```text
route:
  archive_expand
  nested_route

requirements:
  safe extraction
  file count limit
  depth limit
  nested source artifacts
```

---

## 4.10 IT Route 细分

### 4.10.1 Local JSON

```text
route:
  it_local_json

input:
  local JSON records or message JSON

requirements:
  validate shape
  normalize records
  produce ItProcessResult
```

### 4.10.2 Airbyte-like messages

```text
route:
  it_airbyte_message_json

requirements:
  RECORD
  STATE
  LOG
  normalize to Zephyr contracts
```

### 4.10.3 HTTP cursor API

```text
route:
  it_http_cursor

requirements:
  page fetch
  cursor / next token
  retry classification
  max pages
```

### 4.10.4 PostgreSQL / MySQL / SQLite

```text
route:
  it_sql_incremental

requirements:
  check
  table/query
  primary key
  cursor column
  selected fields
  full_refresh / incremental
```

### 4.10.5 ClickHouse

```text
route:
  it_clickhouse_window

requirements:
  query/window
  watermark
  ordering
```

### 4.10.6 Kafka / Redpanda

```text
route:
  it_kafka_offset

requirements:
  topic
  partition
  start/end offset
  bounded read
  offset checkpoint
```

### 4.10.7 MongoDB

```text
route:
  it_mongodb_incremental

requirements:
  collection
  filter
  cursor field
  sort
  document projection
```

### 4.10.8 S3 CSV/NDJSON as records

```text
route:
  it_object_tabular

requirements:
  object listing
  schema inference
  row parsing
  checkpoint by object/version/row
```

---

## 4.11 Capability Registry

Route must consult a registry.

### 4.11.1 CapabilityRegistryEntry

```text
CapabilityRegistryEntry:
  capability_id
  owner_package
  capability_kind
  input_kinds
  output_kinds
  maturity
  source_files
  behavior_tests
  quality_tests
  dependencies
  external_services
  runtime_profiles
  policy_requirements
  forbidden_overclaims
```

### 4.11.2 Capability kinds

```text
source_connector
parser
ocr
layout
vlm
postprocess
chunker
embedder
vector_staging
it_reader
checkpoint
projection
ingest_runner
destination
delivery
worker
queue
api
benchmark
```

### 4.11.3 Maturity fields

```text
source_status:
  module_exists
  implementation_observed
  wrapper_only
  stub
  contract_only

behavior_status:
  unproven
  fixture_proven
  local_acceptance_proven
  integration_proven

quality_status:
  no_quality_baseline
  golden_baseline
  metric_threshold_passed

production_status:
  not_supported
  candidate
  supported
```

### 4.11.4 Registry anti-overclaim

A registry entry must explicitly say:

```text
what is proven
what is not proven
forbidden overclaim
```

Example:

```text
UNS partition wrappers:
  proven:
    wrapper callable exists
    some wrappers delegate to service.partition_file
  not proven:
    parser quality
    optional dependency availability
    PublicElement output for every wrapper
  forbidden:
    do not say 25 document types are production-supported
```

---

## 4.12 Policy filters

Before selecting a route, apply policies.

### 4.12.1 SecurityPolicy

```text
allow_network
allow_private_ip
allow_external_url
allow_credentials
allow_untrusted_archive
allow_large_file
allow_secret_metadata
```

### 4.12.2 ProviderPolicy

```text
allow_vlm
allow_ocr_model
allow_embedding_provider
allow_model_download
allow_gpu
allow_remote_provider
```

### 4.12.3 RuntimePolicy

```text
local_only
operator_only
production_safe_required
deterministic_required
max_latency
max_cost
max_memory
max_pages
```

### 4.12.4 OutputPolicy

```text
require_public_elements
require_doc_tree
require_markdown
require_html
require_tables
require_images
require_chunks
require_embeddings
evidence_internal_only
```

### 4.12.5 DestinationPolicy

```text
filesystem_only
allow_external_destinations
allow_fanout
require_idempotency
require_transaction
require_public_receipt
```

If a policy forbids a capability, Route must not silently override.

---

## 4.13 Strategy selection

### 4.13.1 StrategySelector inputs

```text
file type
source kind
task intent
quality target
capability maturity
dependency availability
policy
runtime resource
historical benchmark
```

### 4.13.2 StrategySelector outputs

```text
selected_strategy
reason
rejected_strategies
fallback
risk
```

### 4.13.3 Strategy examples

```text
txt + extract_text:
  selected = safe_text_basic
  rejected = OCR, VLM

pdf + low_cost:
  selected = pdf_fast
  rejected = hi_res due cost

pdf + scanned + allow_ocr:
  selected = pdf_ocr_only

pdf + scanned + no_ocr:
  unsupported = OCR_REQUIRED_BUT_DISABLED

pdf + table_high_quality + allow_vlm:
  selected = pdf_hi_res + table_postprocess + optional_vlm_repair

xlsx + sync_records:
  selected = IT structured table route

xlsx + preserve workbook layout:
  selected = UNS spreadsheet document route
```

---

## 4.14 Backend selection

Backend selection is separate from strategy selection.

### 4.14.1 UNS backend candidates

```text
safe_local_text_backend
local_unstructured_backend
http_unstructured_backend
ocr_backend
vlm_backend
future_mineru_backend
```

### 4.14.2 IT backend candidates

```text
local_json_backend
http_cursor_backend
sql_backend
mongo_backend
kafka_backend
object_tabular_backend
```

### 4.14.3 Backend decision fields

```text
backend_id
backend_type
dependency_required
external_service_required
runtime_profile_required
maturity
quality_baseline
fallback_backend
```

### 4.14.4 Backend forbidden shortcut

Do not say:

```text
partition/pdf.py exists -> pdf backend ready
```

Say:

```text
pdf wrapper exists;
selected backend depends on service/backend availability and quality status.
```

---

## 4.15 OCR / VLM route gates

### 4.15.1 OCR gate

OCR route allowed only if:

```text
allow_ocr = true
OCR capability exists
OCR backend dependency available
input requires or benefits from OCR
quality target justifies OCR
runtime profile supports OCR
security policy allows image/page processing
```

OCR route denied if:

```text
allow_ocr = false
dependency missing
file too large
runtime unavailable
quality target does not require OCR
```

### 4.15.2 VLM gate

VLM route allowed only if:

```text
allow_vlm = true
provider/model runtime exists
provider policy allows model use
no-download/no-network policy satisfied
GPU/runtime constraints satisfied
task requires VLM-level understanding
quality target justifies VLM
mock/provider tests exist for this path
```

VLM route denied if:

```text
current VLM is inert
provider unavailable
model download disabled
GPU required but unavailable
policy forbids model
output mapping undefined
quality baseline missing
```

### 4.15.3 OCR vs VLM distinction

OCR extracts visual text/layout facts.

VLM interprets or repairs higher-level semantics.

Route must not use VLM as a shortcut for missing parser/OCR pipeline unless policy explicitly allows.

---

## 4.16 Output route

Route decides outputs.

### 4.16.1 UNS output candidates

```text
elements.jsonl
document_tree.json
tables.jsonl
images.jsonl
layout.jsonl
chunks.jsonl
embeddings.jsonl
vector_payload.jsonl
document.md
document.html
review.html
```

### 4.16.2 IT output candidates

```text
records.jsonl
logs.jsonl
checkpoint.json
read_result.json
projection_text_documents.jsonl
projection_chunks.jsonl
vector_handoff.jsonl
```

### 4.16.3 Evidence outputs

```text
route_decision.json
parser_report.json
ocr_report.json
vlm_report.json
quality_report.json
artifact_manifest.json
```

### 4.16.4 Output rules

```text
canonical output != derived export
public output != evidence
operator artifact != product API
receipt details != public schema
```

Route must specify which outputs are required, optional, or forbidden.

---

## 4.17 Destination route

Route may select destination policy, not perform delivery.

Destination route fields:

```text
destination_kind
delivery_mode
fanout_allowed
idempotency_required
transaction_required
public_receipt_required
diagnostics_allowed
```

Examples:

```text
local capability proof:
  destination = filesystem
  delivery_mode = local_operator
  fanout = false

external search delivery:
  destination = opensearch
  external_service_required = true
  production_status = candidate/unknown

multi-destination:
  fanout = best_effort unless transaction contract exists
```

---

## 4.18 Failure and fallback routing

### 4.18.1 Failure categories

```text
unsupported_input
dependency_missing
policy_denied
quality_target_unavailable
backend_failed
OCR_failed
VLM_failed
external_service_failed
timeout
security_blocked
```

### 4.18.2 Fallback examples

```text
PDF hi_res dependency missing:
  fallback to pdf_fast with warning if quality target allows

OCR disabled for scanned PDF:
  unsupported, not silent fallback to empty output

VLM unavailable:
  fallback to OCR/layout only if output quality target allows

HTML parser failure:
  fallback to text extraction if acceptable

IT incremental cursor invalid:
  fallback to checkpoint error, not full refresh unless policy allows
```

### 4.18.3 Fallback evidence

Fallback must record:

```text
primary strategy
failure reason
fallback selected
output degradation
warnings
public-safe message
operator detail
```

---

## 4.19 Route evidence

Every route decision should produce evidence.

```text
RouteEvidence:
  route_id
  input facts
  task intent
  policy snapshot
  capabilities considered
  selected capability
  rejected alternatives
  selected fallback
  maturity levels
  quality target
  dependency availability
  provider availability
  risk flags
```

Route evidence is internal by default.

Public view may expose sanitized summary:

```text
flow_kind
strategy
status
unsupported_reason
warnings
```

---

## 4.20 Route determinism

Route should be deterministic for same input facts and policy.

Determinism inputs:

```text
source artifact hash
task intent
policy snapshot
capability registry version
runtime profile
provider availability snapshot
```

Route decision hash:

```text
route_decision_sha256 = sha256(canonical_route_decision_json)
```

This enables:

```text
replay
audit
debug
regression
golden route tests
```

---

## 4.21 Route testing

### 4.21.1 Unit route tests

```text
extension/mime classification
intent classification
policy deny
capability maturity filter
strategy selection
fallback selection
unsupported reason
```

### 4.21.2 Golden route tests

Fixture table:

```text
input facts + task intent + policy
  -> expected RouteDecision
```

Examples:

```text
txt + extract_text + no_network -> safe_text_basic
scanned_pdf + allow_ocr=false -> unsupported OCR_REQUIRED
xlsx + sync_records -> IT tabular route
xlsx + preserve_layout -> UNS spreadsheet document route
```

### 4.21.3 Anti-overclaim tests

Tests must fail if:

```text
wrapper_exists -> capability_ready
contract_exists -> runtime_ready
vlm contract -> VLM enabled
ocr seam -> OCR quality passed
vector staging -> vector platform ready
```

### 4.21.4 Policy tests

```text
no_network
no_model
no_download
no_gpu
local_only
production_safe_required
```

---

## 4.22 Route observability

Route should emit events:

```text
route_candidate_created
route_capability_filtered
route_strategy_selected
route_fallback_selected
route_unsupported
route_decision_emitted
```

Metrics:

```text
route_decisions_total
route_unsupported_total
route_fallback_total
route_by_flow_kind
route_by_strategy
route_policy_denied_total
route_dependency_missing_total
```

---

## 4.23 Route security

Route must enforce security before execution.

Security checks:

```text
SSRF risk
private IP URL
path traversal risk
archive risk
credential scope
secret metadata risk
model/provider policy
public output visibility
```

Route can block execution:

```text
SECURITY_POLICY_DENIED
CREDENTIAL_SCOPE_INVALID
UNSAFE_URL
UNSAFE_PATH
UNTRUSTED_ARCHIVE
```

---

## 4.24 Route and current source-ledger

Current source-ledger informs Route registry initial state.

Examples:

```text
UNS safe local text/Markdown partition:
  registry status = local_implementation_observed

UNS partition wrappers:
  registry status = wrapper_exists_but_quality_not_proven

UNS OCR seam:
  registry status = ocr_gated / quality_unknown

VLM:
  registry status = vlm_not_current

IT source readers:
  registry status = bounded/local source reader observed

Ingest local delivery:
  registry status = local/operator source ground

Destinations:
  registry status varies by filesystem/local vs external_service_gated

Core contracts:
  registry status = contract/policy, not runtime
```

The registry must never upgrade status without behavior/quality evidence.

---

## 4.25 Route Plane 验收标准

Route Plane 达到理想状态时，应满足：

```text
1. RouteDecision contract exists.
2. CapabilityRegistry exists.
3. Source facts and task intent are separated.
4. UNS/IT/hybrid/unsupported are explicit.
5. Same file different intent is supported.
6. Strategy selection is deterministic.
7. Policy filters are enforced.
8. OCR/VLM/provider gates are explicit.
9. Fallback is structured.
10. Unsupported is structured.
11. Output policy is explicit.
12. Evidence policy is explicit.
13. Destination policy is explicit.
14. Capability maturity is consulted.
15. Module existence never implies readiness.
16. Contract existence never implies runtime.
17. Route decisions have golden tests.
18. Route evidence is emitted.
19. Public route summary is sanitized.
20. Route does not execute parser/OCR/VLM/delivery itself.
```

---

## 4.26 Part 04 结论

Route / Capability Plane 是 Zephyr 理想内核的调度大脑。

它必须解决：

```text
输入事实
任务意图
能力成熟度
策略约束
质量目标
资源可用性
fallback
输出要求
destination 要求
安全要求
```

之间的匹配问题。

没有 Route Plane，Zephyr 会再次退化成：

```text
文件名驱动
模块存在驱动
contract 存在驱动
历史任务惯性驱动
```

理想 Zephyr 必须是：

```text
source-aware
intent-aware
capability-aware
policy-aware
quality-aware
runtime-aware
evidence-aware
```

的 route-driven kernel。

一句话：

```text
Route Plane 决定 Zephyr 做什么、为什么这么做、哪些能力允许用、哪些能力不能冒充 ready。
```

[Part 04 完]
下一批：Part 05 — UNS Document Runtime：文档类型全覆盖
