# Zephyr Ideal Kernel Blueprint v1 — Part 15

# Testing / Quality / Benchmark Authority

## 15.1 本批范围

本批定义 Zephyr 理想内核中的 **Testing / Quality / Benchmark Authority**。

前面几批已经定义：

```text id="gf5tn8"
Part 03:
  Source Acquisition Plane

Part 04:
  Route / Capability Plane

Part 05-10:
  UNS Document Runtime、Parser、OCR/Layout、VLM、Postprocess、Derived Export

Part 11:
  IT Structured Sync Runtime

Part 12:
  Ingest Execution Plane

Part 13:
  Destination / Delivery / Recovery Plane

Part 14:
  Artifact / Evidence / Public Output Plane
```

Part 15 解决一个更根本的问题：

```text id="c1xsb7"
Zephyr 如何知道自己真的变强了？
Zephyr 如何防止“源码存在”“模型接入”“输出看起来不错”被误判为能力成熟？
Zephyr 如何让 OCR / VLM / MinerU-like / UNS / IT / Ingest / Delivery / RAG 的质量有统一权威？
```

本批回答：

1. Zephyr 的测试体系应该如何分层。
2. Zephyr 的质量体系应该如何定义。
3. Zephyr 的 benchmark authority 应该如何建立。
4. 为什么 benchmark artifact 不等于 benchmark authority。
5. 为什么 OCR/VLM 质量不能只靠肉眼样例。
6. 为什么文档解析不能只看 Markdown 相似度。
7. 为什么 IT structured sync 不能只看 records count。
8. 为什么 ingest/delivery 不能只看一次 happy path。
9. 为什么 RAG 不能只看 embedding 是否生成。
10. 如何建立 corpus、golden、metrics、threshold、profile、report、release gate。
11. 如何让 Part 05-14 的每个 plane 都有对应测试。
12. 如何防止 overclaim：module exists -> capability ready、wrapper exists -> parser quality、provider exists -> accuracy、local runner -> production。
13. 如何区分 unit、fixture、golden、quality benchmark、integration、live、production readiness。
14. 如何把测试结果反向写入 capability registry / maturity tier。
15. 如何用 benchmark 推动 Zephyr 精度逐步接近 MinerU-like 文档解析系统。

本批不展开：

* Security/governance/policy 总体系。这在 Part 16。
* 最终端到端总图。这在 Part 17。

---

## 15.2 Testing / Quality / Benchmark Authority 的一句话定义

Testing / Quality / Benchmark Authority 是：

```text id="kcbujy"
Zephyr 中负责定义测试层级、质量指标、golden corpus、benchmark protocol、readiness gate、release gate 和 capability maturity 升级规则的内核质量权威层。
```

它的目标不是“跑一些 pytest”，而是：

```text id="zkrw79"
让每一个 Zephyr 能力都能回答：
  有源码吗？
  有行为证明吗？
  有 golden 吗？
  有质量指标吗？
  有真实场景 benchmark 吗？
  有失败恢复证明吗？
  有生产 readiness 吗？
  能不能升级 maturity？
```

一句话：

```text id="2xbzvu"
Testing 证明能跑；
Quality 证明跑得对；
Benchmark 证明在目标场景下达到阈值；
Readiness 证明可以进入下一个成熟度阶段。
```

---

## 15.3 为什么 Zephyr 必须有 Quality Authority

没有统一质量权威，Zephyr 会再次陷入以下错误：

```text id="9vqtqo"
1. 文件存在 -> 能力完成。
2. wrapper 调通 -> parser 支持。
3. OCR 输出文本 -> OCR 精度足够。
4. VLM 输出 Markdown -> 文档解析完成。
5. MinerU 接入 -> 接近 MinerU 精度。
6. elements.jsonl 有内容 -> DocTree/HTML/RAG 可用。
7. records.jsonl 有记录 -> IT sync 正确。
8. checkpoint.json 有值 -> resume 正确。
9. delivery_receipt.json 存在 -> delivery 可靠。
10. local queue 能跑 -> production worker ready。
```

Quality Authority 的职责就是阻止这些跳跃。

它必须强制所有能力声明使用：

```text id="6w1fl7"
source status
behavior status
golden status
quality status
integration status
production status
```

而不是简单写：

```text id="b8pmxt"
支持
完成
ready
可用
```

---

## 15.4 三层证明：Source / Behavior / Quality

Zephyr 所有能力都必须至少按三层证明。

### 15.4.1 Source Proof

说明源码里有什么。

```text id="c98e07"
module exists
function exists
wrapper exists
contract exists
adapter exists
```

Source proof 只能证明：

```text id="1w3c4e"
源码存在。
```

不能证明：

```text id="nluyyq"
行为正确
质量达标
生产可用
```

### 15.4.2 Behavior Proof

说明代码在受控条件下能跑。

```text id="d3qs3p"
unit test
fixture test
integration test
acceptance run
local artifact produced
```

Behavior proof 只能证明：

```text id="yxzgcv"
某条路径在某个输入上能执行。
```

不能证明：

```text id="sb5tjm"
高精度
泛化能力
生产可靠性
```

### 15.4.3 Quality Proof

说明代码在目标 corpus 上达到明确指标。

```text id="1zlt17"
metric
threshold
corpus
profile
baseline
comparison
report
```

Quality proof 才能支持：

```text id="5rjq5j"
OCR 精度达标
table extraction 达标
DocTree 达标
IT sync correctness 达标
RAG retrieval 达标
```

---

## 15.5 Zephyr 测试分层总览

理想 Zephyr 至少需要 12 类测试。

```text id="qvc1e3"
1. Contract tests
2. Unit tests
3. Fixture tests
4. Golden output tests
5. Route decision tests
6. Parser/backend tests
7. OCR/Layout tests
8. VLM/provider tests
9. Postprocess/DocTree tests
10. IT sync correctness tests
11. Ingest/delivery/recovery tests
12. Benchmark/release gate tests
```

另外还需要：

```text id="tvqoru"
Security tests
Performance tests
Stress/load tests
Failure injection tests
Live/external-service tests
Production readiness tests
Anti-overclaim tests
```

---

## 15.6 Test Taxonomy

### 15.6.1 Unit tests

Scope:

```text id="3er50o"
single function
single class
single local behavior
no external service
no heavy model
```

Examples:

```text id="t2apbd"
normalize metadata
build artifact ref
compute idempotency key
parse route policy
validate PublicElement
```

### 15.6.2 Fixture tests

Scope:

```text id="6y5thj"
small realistic input
local run
deterministic output shape
```

Examples:

```text id="2wefng"
sample.txt -> elements
sample.md -> headings/lists
sample.json -> records
mock webhook -> receipt
```

### 15.6.3 Golden tests

Scope:

```text id="kmlyrg"
expected output snapshot must match
```

Golden artifacts:

```text id="1p8bo7"
elements.jsonl
document_tree.json
tables.jsonl
document.html
records.jsonl
checkpoint.json
delivery_receipt.json
```

Golden tests prove determinism and regression stability.

### 15.6.4 Integration tests

Scope:

```text id="904eo4"
multiple components together
may use local service
may use Docker service
```

Examples:

```text id="rj2oqj"
it-stream -> ingest -> filesystem
uns-stream -> postprocess -> export
queue -> worker -> runner -> delivery
```

### 15.6.5 Live tests

Scope:

```text id="4zgrhf"
real external service
real credential
real network
```

Examples:

```text id="rttmwp"
real S3
real Google Drive
real PostgreSQL
real OpenSearch
real vector DB
remote model API
```

Live tests must be marked and excluded from normal CI.

### 15.6.6 Benchmark tests

Scope:

```text id="dv8n8x"
fixed corpus
fixed metrics
fixed thresholds
repeatable reports
```

Examples:

```text id="tzz1dn"
OCR CER/WER benchmark
table cell F1 benchmark
DocTree benchmark
IT sync correctness benchmark
RAG retrieval benchmark
runtime throughput benchmark
```

### 15.6.7 Production readiness tests

Scope:

```text id="8s9y66"
long-running
failure injection
load/soak
security
observability
recovery
```

---

## 15.7 Test Marker Policy

Tests must be tagged by purpose.

Recommended markers:

```text id="cd8nu7"
unit
fixture
golden
integration
live
external
slow
ocr
vlm
model
gpu
network
database
queue
destination
benchmark
security
production
failure_injection
```

### 15.7.1 Normal local gate

Should include:

```text id="gmg5mn"
unit
fixture
small golden
contract
anti-overclaim
```

Should exclude by default:

```text id="vrftdi"
live
external
slow
gpu
large_model
production
```

### 15.7.2 Benchmark gate

Runs only benchmark suites.

### 15.7.3 Release gate

Runs selected integration, golden, quality, security, and readiness tests.

### 15.7.4 Production gate

Runs load/soak/failure/security/observability tests.

---

## 15.8 Contract Test Authority

Contract tests protect Core Contract Plane.

### 15.8.1 Targets

```text id="6nsddr"
PublicElementV1
PublicChunkV1
DocTree
TableNode
ImageNode
ItRecordEnvelope
ItStateCheckpoint
DeliveryReceipt
ArtifactManifest
RouteDecision
ProviderProfile
```

### 15.8.2 Required checks

```text id="i1llk3"
schema_version required
required fields
unknown key policy
enum values
JSON serializable
canonical JSON
hash determinism
secret-like metadata rejection
visibility validation
public/internal separation
```

### 15.8.3 Contract golden

Public/stable contracts require golden JSON fixtures.

### 15.8.4 Contract migration tests

For schema upgrades:

```text id="9km4k5"
v1 -> v2
old artifact -> new reader
deprecated field handling
```

---

## 15.9 Source Acquisition Tests

### 15.9.1 UNS source tests

Targets:

```text id="1jlpmx"
local file
folder
archive
HTTP document
S3 object
Git file
Google Drive
Confluence
Email/IMAP
```

Tests:

```text id="km7tx5"
validate source spec
check reachable
discover children
materialize file
hash content
detect mime
permission snapshot
failure classification
credential ref only
```

### 15.9.2 IT source tests

Targets:

```text id="s8nqu7"
local JSON
HTTP cursor
PostgreSQL
SQLite
ClickHouse
MongoDB
Kafka
S3 CSV/NDJSON
```

Tests:

```text id="q9lpd7"
check
discover
catalog
read
state
checkpoint
resume
schema drift
```

### 15.9.3 Security tests

```text id="jgf5c5"
path traversal
SSRF
archive zip-slip
oversized file
invalid credential
secret leakage
```

---

## 15.10 Route Tests

Route tests prove decision correctness.

### 15.10.1 Basic route cases

```text id="4e8nes"
txt + extract_text -> UNS safe_text
md + parse_document -> UNS markdown
xlsx + sync_records -> IT tabular
xlsx + preserve_layout -> UNS spreadsheet document
json + records -> IT
json + document -> UNS
scanned_pdf + no_ocr -> unsupported
scanned_pdf + allow_ocr -> OCR route
```

### 15.10.2 Policy route tests

```text id="a5lqtd"
no_network
no_model
no_gpu
no_ocr
no_vlm
production_safe_required
deterministic_required
```

### 15.10.3 Capability maturity tests

Ensure:

```text id="6l1m7k"
wrapper_exists does not satisfy quality_required.
contract_only does not satisfy runtime_required.
inert_vlm does not satisfy VLM route.
external_service_gated does not satisfy local_only.
```

### 15.10.4 Route golden tests

Input:

```text id="swnc64"
source facts + task intent + policy + registry snapshot
```

Expected:

```text id="a483zo"
RouteDecision
rejected alternatives
fallback
unsupported reason
```

---

## 15.11 UNS Parser / Backend Tests

### 15.11.1 Wrapper tests

Prove wrapper delegates correctly.

This is low maturity proof.

```text id="lwiuql"
partition_pdf wrapper calls service facade.
```

It does not prove parser quality.

### 15.11.2 Backend tests

```text id="iugrd7"
safe local backend
local unstructured backend
HTTP UNS API backend
OCR backend
MinerU-like backend mock
VLM backend mock
```

### 15.11.3 File family fixture tests

```text id="3765ia"
txt
markdown
html
xml
json
csv
xlsx
docx
pptx
pdf text
pdf scanned
image
eml
msg
epub
code
archive
```

### 15.11.4 Output shape tests

```text id="g4p34u"
NormalizedElement
PublicElementV1
TableNodeCandidate
ImageNodeCandidate
ParserReport
ArtifactManifest
```

### 15.11.5 Dependency missing tests

```text id="f63qii"
unstructured missing
paddleocr missing
mineru missing
network disabled
model disabled
```

### 15.11.6 Parser quality tests

Only when golden exists.

```text id="mc8iqx"
text completeness
element type accuracy
table structure
layout order
```

---

## 15.12 OCR / Layout Tests

### 15.12.1 OCR unit tests

```text id="es6crs"
bbox normalization
confidence normalization
language mapping
OCRPageResult validation
image preflight
```

### 15.12.2 OCR fixture tests

```text id="r5knz8"
simple scan
rotated page
low contrast page
invoice image
contract scan
table image
mixed language page
```

### 15.12.3 OCR golden tests

Expected:

```text id="tdfs7g"
OCR text
OCR boxes
layout regions
reading order
table candidates
```

### 15.12.4 OCR benchmark metrics

```text id="w8zqln"
CER
WER
numeric exact match
field exact match
bbox IoU
layout region accuracy
reading order score
```

### 15.12.5 Robustness tests

```text id="hlf5h4"
blur
noise
skew
warping
screen photo
low light
shadow
watermark
compression artifacts
```

### 15.12.6 Backend comparison

```text id="dtqe28"
PP-OCRv5 vs Tesseract-like
PP-OCRv5 vs MinerU-like
generative OCR vs canonical OCR
OCR-only vs VLM-assisted
```

---

## 15.13 VLM / Provider Tests

### 15.13.1 Provider contract tests

```text id="2hjigg"
ProviderProfile
ProviderPolicy
ProviderGateDecision
ProviderReport
raw output visibility
```

### 15.13.2 Mock provider tests

```text id="n1rpaj"
fake MinerU output
fake PP-OCR output
fake Qwen-VL output
fake GLiNER output
fake embedding output
```

### 15.13.3 Provider gate tests

```text id="4cgzv0"
no-download
no-network
no-gpu
remote provider disabled
sensitive document blocked
production-safe-required
```

### 15.13.4 Mapping tests

```text id="ymon43"
MinerU raw -> NormalizedElement / TableNode / DocTreeCandidate
Qwen-VL image description -> ImageNode enrichment
GLiNER output -> EntityMention
Qwen3 embedding -> EmbeddingResult
```

### 15.13.5 Hallucination tests

For generative OCR / VLM:

```text id="ht8aeh"
numeric hallucination
missing field invention
table row invention
date/amount mutation
unsupported semantic repair
```

### 15.13.6 Provider quality tests

Per provider family:

```text id="w8tj7i"
document parser metrics
OCR metrics
table metrics
image description metrics
NER metrics
embedding retrieval metrics
```

---

## 15.14 Postprocess / DocTree Tests

### 15.14.1 Unit tests

```text id="2ztbzt"
PageGraph
ReadingOrderResolver
HeaderFooterCleaner
ParagraphRecovery
TitleHierarchyBuilder
SectionTreeBuilder
TableRecovery
ImageTextAssociation
ConfidenceMerger
```

### 15.14.2 Golden DocTree tests

Expected:

```text id="51ulpp"
document_tree.json
section_tree.json
table recovery
image-caption links
paragraph continuations
reading order
```

### 15.14.3 Metrics

```text id="xiwttr"
DocTree tree edit distance
section parent accuracy
paragraph continuation precision/recall
table continuation precision/recall
caption binding accuracy
reading order accuracy
```

### 15.14.4 Model repair tests

```text id="g9w2pg"
valid repair accepted
invalid repair rejected
numeric mutation rejected
unseen text rejected
low-confidence repair warning
```

---

## 15.15 Derived Export Tests

### 15.15.1 Markdown tests

```text id="84w9yf"
heading hierarchy
paragraph order
list nesting
code fence
simple table
complex table fallback
image refs
source maps
```

### 15.15.2 HTML tests

```text id="w4v6c6"
valid HTML
sanitized HTML
section render
table render
image render
node refs
confidence classes
```

### 15.15.3 table.html tests

```text id="6h8016"
rowspan
colspan
header rows
caption
cell refs
HTML structural diff
```

### 15.15.4 review.html tests

```text id="8vsvwa"
bbox overlays
confidence badges
evidence links
internal-only visibility
sanitization
```

### 15.15.5 TXT/LaTeX tests

```text id="9jsxl3"
plain text order
formula fallback
LaTeX escape
compile optional
```

---

## 15.16 IT Structured Sync Tests

### 15.16.1 Protocol tests

```text id="sil5vp"
spec
check
discover
catalog
configured catalog
read request
record envelope
state checkpoint
read result
```

### 15.16.2 Source fixture tests

```text id="yvv8gp"
local JSON
Airbyte-like messages
HTTP cursor mock
SQLite fixture
PostgreSQL fixture
ClickHouse fixture
MongoDB fixture
Kafka fixture
S3 CSV/NDJSON fixture
```

### 15.16.3 Sync correctness tests

```text id="3cj8z7"
full refresh
incremental append
incremental deduped
snapshot then incremental
checkpoint-only
resume
```

### 15.16.4 Schema drift tests

```text id="c7jyol"
new field
removed field
type change
cursor removed
primary key change
stream missing
```

### 15.16.5 Delete/tombstone tests

```text id="7z7mg6"
soft delete
snapshot diff delete
CDC delete future
tombstone record
```

### 15.16.6 Metrics

```text id="3lyhcr"
record count exactness
duplicate rate
lost record rate
checkpoint correctness
resume correctness
schema drift detection
```

---

## 15.17 Ingest Execution Tests

### 15.17.1 Task tests

```text id="t6bd1p"
valid TaskV1
invalid TaskV1
missing source ref
invalid destination policy
unsupported route
```

### 15.17.2 Runner tests

```text id="dx3psj"
process_task success
flow failure
artifact write
usage record
run meta
batch report
run index
```

### 15.17.3 Queue tests

```text id="hj2l63"
enqueue
claim
ack success
ack failure
retry
DLQ
recover stale inflight
```

### 15.17.4 Worker tests

```text id="264tgy"
poll loop
heartbeat
lease renewal
graceful shutdown
worker crash
stale lock recovery
```

### 15.17.5 Replay tests

```text id="urpi5p"
replay same task
replay delivery only
replay from DLQ
replay with changed policy
```

---

## 15.18 Destination / Delivery / Recovery Tests

### 15.18.1 Destination interface tests

```text id="i1akqp"
validate_config
check
describe_capability
write
receipt validation
```

### 15.18.2 Destination-specific tests

```text id="lx9s0s"
filesystem write
object store mock
webhook mock
Kafka mock/local
SQLite destination
OpenSearch mock/local
vector destination mock
fanout
null destination
```

### 15.18.3 Delivery recovery tests

```text id="si71ll"
retryable failure
non-retryable failure
unknown delivery state
idempotency hit
idempotency conflict
DLQ after retries
redrive
compensation
```

### 15.18.4 Anti-overclaim tests

```text id="fg73nc"
idempotency != exactly-once
fanout != atomic
destination module != live-ready
receipt details != public schema
```

---

## 15.19 Artifact / Evidence / Public Output Tests

### 15.19.1 Artifact tests

```text id="59cf7c"
ArtifactRef
ArtifactManifest
hash
visibility
producer
source refs
schema version
```

### 15.19.2 Evidence tests

```text id="ywjaqm"
EvidenceBundle
LineageEdge
source-to-output trace
provider evidence visibility
OCR evidence visibility
```

### 15.19.3 Public view tests

```text id="jgkwa6"
PublicJobView
PublicDocumentView
PublicSyncView
PublicArtifactView
PublicDeliveryView
PublicError
```

### 15.19.4 Secret safety tests

```text id="5fmf20"
no raw credentials
no internal paths
no provider prompts
no raw provider response
no sensitive permission snapshot
```

---

## 15.20 Security Tests

Security tests cut across all planes.

### 15.20.1 Source security

```text id="sl86xa"
path traversal
SSRF
zip-slip
oversized input
invalid credential
permission denied
```

### 15.20.2 Artifact security

```text id="8wfqyd"
secret-like metadata
raw credential in artifact
public view leakage
internal path leakage
```

### 15.20.3 Provider security

```text id="s2o2ky"
no-download
no-network
remote provider blocked
raw response hidden
prompt redaction
```

### 15.20.4 Delivery security

```text id="u2gp0i"
destination allowlist
webhook signature
credential ref only
public payload filtering
```

### 15.20.5 Runtime security

```text id="7sdd4d"
queue message no secrets
DLQ no secrets
logs redacted
config validation
```

---

## 15.21 Performance / Load / Soak Tests

### 15.21.1 Local performance

```text id="ix1ltm"
single document parse latency
single sync latency
artifact write latency
export render latency
```

### 15.21.2 Throughput

```text id="1k7gr2"
documents/min
records/sec
pages/min
chunks/sec
embeddings/sec
delivery writes/sec
```

### 15.21.3 Memory

```text id="sy8fz8"
peak memory per document
peak memory per page
peak memory per model provider
queue worker memory
```

### 15.21.4 Soak

```text id="wr8lrg"
long-running worker
large batch
many small documents
mixed UNS/IT load
delivery retries over time
```

### 15.21.5 Regression

Performance regressions should have thresholds.

---

## 15.22 Failure Injection Tests

Zephyr must test failure paths, not only happy path.

### 15.22.1 Source failures

```text id="8hdzrj"
file missing
permission denied
network timeout
rate limit
invalid MIME
archive bomb
```

### 15.22.2 Parser failures

```text id="9m6dx5"
dependency missing
corrupt PDF
encrypted PDF
OCR timeout
VLM unavailable
quality below threshold
```

### 15.22.3 IT failures

```text id="f0sfr2"
cursor invalid
schema drift
DB disconnect
Kafka broker down
checkpoint corruption
```

### 15.22.4 Ingest failures

```text id="a5gvmt"
artifact write failure
worker crash
queue lock expires
idempotency conflict
retry exhausted
DLQ write failure
```

### 15.22.5 Delivery failures

```text id="qdvf7i"
HTTP 500
HTTP 429
partial bulk failure
object store conflict
unknown delivery state
fanout child failure
```

---

## 15.23 Benchmark Authority

### 15.23.1 Benchmark Authority 的职责

Benchmark Authority defines:

```text id="o1xkfl"
corpus
tasks
metrics
thresholds
baselines
profiles
run protocol
report schema
promotion rules
```

It prevents:

```text id="0qadsy"
cherry-picked examples
single sample demos
manual visual judgment
uncited accuracy claims
benchmark drift
model/provider overclaim
```

### 15.23.2 BenchmarkRun

```text id="lz4ifk"
BenchmarkRun:
  benchmark_id
  corpus_version
  profile
  model/provider versions
  code version
  runtime environment
  metrics
  thresholds
  pass/fail
  artifacts
```

### 15.23.3 BenchmarkReport

```text id="fip4sx"
BenchmarkReport:
  schema_version
  run_id
  benchmark_id
  corpus
  profile
  metrics
  threshold_results
  comparisons
  failures
  warnings
  artifact_refs
```

### 15.23.4 Benchmark profile

```text id="9ra0p8"
baseline
ocr_only
mineru_like
vlm_assisted
production_candidate
```

---

## 15.24 Document Parsing Benchmark Corpus

### 15.24.1 Corpus families

```text id="090aiz"
plain text
Markdown
HTML
DOCX
PPTX
XLSX
text PDF
layout-heavy PDF
scanned PDF
mixed PDF
invoice
contract
financial report
academic paper
manual
email
image receipt
screenshot
form
code document
```

### 15.24.2 Degradation profiles

```text id="l93vxb"
clean digital
scanned
skewed
warped
screen photo
low light
blur
noise
compression
watermark
mixed language
```

### 15.24.3 Golden annotations

```text id="vzfl7g"
text
elements
layout regions
tables
cell grids
images
captions
reading order
DocTree
HTML
key fields
```

---

## 15.25 Document Parsing Metrics

### 15.25.1 Text metrics

```text id="b1had9"
CER
WER
text completeness
numeric exact match
```

### 15.25.2 Element metrics

```text id="krvx65"
element precision
element recall
element F1
element type accuracy
```

### 15.25.3 Layout metrics

```text id="3glrev"
bbox IoU
region class accuracy
reading order score
header/footer suppression
multi-column order score
```

### 15.25.4 Table metrics

```text id="jwnbma"
table detection precision/recall
cell precision/recall
merged cell accuracy
header accuracy
HTML tree edit distance
numeric cell exact match
```

### 15.25.5 DocTree metrics

```text id="bma607"
tree edit distance
section hierarchy accuracy
paragraph continuation accuracy
table continuation accuracy
image-caption binding accuracy
```

### 15.25.6 Derived export metrics

```text id="b8m0zp"
Markdown semantic diff
HTML structural diff
node coverage
citation traceability
render warning rate
```

### 15.25.7 Field extraction metrics

```text id="rzu4mb"
field exact match
strict question accuracy
entity span F1
entity type accuracy
```

---

## 15.26 OCR/VLM Benchmark Profiles

### 15.26.1 Canonical OCR baseline

```text id="o6l1pv"
PaddleOCR PP-OCRv5
no VLM
no generative repair
```

Metrics:

```text id="s5g90h"
CER
WER
bbox IoU
numeric exact match
latency
memory
```

### 15.26.2 MinerU-like document parser

```text id="j9h36u"
MinerU2.5-Pro / MinerU2.5 profile
```

Metrics:

```text id="m8uz8i"
layout
table
DocTree
Markdown/HTML
formula/image
```

### 15.26.3 VLM-assisted repair

```text id="q65wfe"
OCR/Layout baseline
+ Qwen3-VL repair candidate
```

Metrics:

```text id="o4z2o6"
repair acceptance rate
hallucination rate
field exact match
table repair improvement
```

### 15.26.4 Generative OCR candidate

```text id="gj95rr"
MinerU2.5-Pro generative OCR
DeepSeek-OCR2 candidate if enabled
```

Metrics:

```text id="tsbfvm"
CER/WER
hallucination
semantic perturbation robustness
numeric exact match
layout/table preservation
```

---

## 15.27 IT Sync Benchmark

### 15.27.1 Corpus

```text id="ihmsmm"
small records
large records
incremental updates
duplicates
deletes
schema drift
out-of-order cursors
checkpoint corruption
```

### 15.27.2 Metrics

```text id="2yc8cn"
record_count_exactness
duplicate_rate
lost_record_rate
checkpoint_correctness
resume_success
schema_drift_detection
delete_semantics_correctness
```

### 15.27.3 Profiles

```text id="3sjj3n"
local JSON
HTTP cursor
SQL incremental
Mongo incremental
Kafka bounded offset
S3 NDJSON
```

---

## 15.28 Ingest / Delivery Benchmark

### 15.28.1 Runtime metrics

```text id="x5zel7"
task latency p50/p95/p99
documents/min
records/sec
queue latency
worker heartbeat delay
artifact write latency
delivery latency
```

### 15.28.2 Recovery metrics

```text id="2svixu"
retry success rate
DLQ rate
redrive success
stale lock recovery time
worker crash recovery
idempotency hit rate
```

### 15.28.3 Destination metrics

```text id="yc1qjk"
filesystem throughput
webhook latency
Kafka produce throughput
object store throughput
OpenSearch bulk latency
vector write latency
```

---

## 15.29 RAG / Retrieval Benchmark

### 15.29.1 Inputs

```text id="66xecw"
DocTree chunks
layout-aware chunks
table-aware chunks
image-description-aware chunks
record projections
```

### 15.29.2 Metrics

```text id="2cujqq"
retrieval recall
MRR
NDCG
answer faithfulness
citation correctness
context precision
context recall
table retrieval score
cross-lingual retrieval score
```

### 15.29.3 Provider comparison

```text id="l454vk"
Qwen3-Embedding
deterministic test embedding
future reranker
```

### 15.29.4 Key warning

Embedding generated does not imply RAG quality.

---

## 15.30 Threshold Policy

Benchmarks need thresholds.

### 15.30.1 Absolute thresholds

Example:

```text id="fjcmkf"
OCR CER <= X
table cell F1 >= Y
checkpoint correctness = 100%
```

### 15.30.2 Relative thresholds

Example:

```text id="xffv23"
new parser must not regress > 2% from baseline
new VLM repair must improve table F1 by >= 5%
```

### 15.30.3 Profile-specific thresholds

Different profiles have different expectations.

```text id="9w9835"
local_cpu baseline
high_quality_gpu
production_candidate
```

### 15.30.4 No threshold, no quality claim

If no threshold exists, claim status:

```text id="xr1mxf"
measured, no pass/fail
```

not:

```text id="zoezw2"
passed
```

---

## 15.31 Capability Promotion Rules

Capability maturity can only increase through evidence.

### 15.31.1 L2 module exists -> L3 implementation observed

Requires:

```text id="okdxdv"
non-stub implementation
source audit
```

### 15.31.2 L3 -> L4 local behavior proven

Requires:

```text id="2d90yv"
fixture test
actual run
artifact output
```

### 15.31.3 L4 -> L5 golden proven

Requires:

```text id="v56m67"
golden output
deterministic comparison
```

### 15.31.4 L5 -> L6 quality benchmark proven

Requires:

```text id="ray4yz"
corpus
metric
threshold
report
pass
```

### 15.31.5 L6 -> L7 operator supported

Requires:

```text id="54sbeq"
CLI/operator path
clear failure output
docs/runbook
```

### 15.31.6 L7 -> L8 production candidate

Requires:

```text id="26rzhp"
integration
security
observability
failure injection
resource profile
```

### 15.31.7 L8 -> L9 production supported

Requires:

```text id="e6p6si"
load/soak
SLO
alerting
recovery
migration
release gate
```

---

## 15.32 Quality Report Schema

### 15.32.1 QualityReport

```text id="cwzi1x"
QualityReport:
  schema_version
  report_id
  capability_id
  corpus_id
  corpus_version
  profile
  code_version
  runtime_environment
  metrics
  thresholds
  pass_fail
  regressions
  artifact_refs
  generated_at
```

### 15.32.2 MetricResult

```text id="0xm6o9"
MetricResult:
  metric_name
  value
  threshold
  passed
  higher_is_better
  sample_count
  confidence_interval optional
```

### 15.32.3 RegressionResult

```text id="zdye7g"
RegressionResult:
  baseline_report_ref
  metric_name
  baseline_value
  current_value
  delta
  allowed_delta
  passed
```

---

## 15.33 Benchmark Artifact Management

Benchmark artifacts must be reproducible.

Required:

```text id="8d1c5m"
input corpus hash
golden hash
code version
dependency versions
model versions
provider versions
runtime profile
random seed
hardware profile if relevant
```

Without these, benchmark reports are weak evidence.

---

## 15.34 Live / External Test Policy

Live tests must be isolated.

### 15.34.1 Requirements

```text id="3g13s7"
explicit marker
credential requirement documented
not run by default
safe cost limits
cleanup policy
rate limit
```

### 15.34.2 Live test artifacts

Must redact:

```text id="6ozke3"
tokens
connection strings
raw sensitive data
```

### 15.34.3 Live test result meaning

Live pass proves:

```text id="pjpcwz"
external integration worked at that time with that credential/environment.
```

It does not prove general production readiness.

---

## 15.35 CI Gate Structure

### 15.35.1 Fast gate

Runs on every commit.

```text id="p1j0hq"
unit
contract
small fixture
anti-overclaim
lint/type checks
```

### 15.35.2 Integration gate

Runs on PR or scheduled.

```text id="zl8cbe"
local services
Docker services
filesystem delivery
SQLite queue
mock HTTP/Kafka/DB
```

### 15.35.3 Benchmark gate

Runs on demand or scheduled.

```text id="xz94uv"
document benchmark
OCR benchmark
IT sync benchmark
RAG benchmark
runtime benchmark
```

### 15.35.4 Release gate

Runs before release.

```text id="z5jw1z"
golden
integration
benchmark subset
security
migration
readiness
```

### 15.35.5 Production gate

Runs in staging.

```text id="dndaiq"
load
soak
failure injection
observability
backup/recovery
SLO
```

---

## 15.36 Anti-overclaim Tests

Zephyr must have tests that fail documentation or registry overclaims.

Examples:

```text id="03xcbx"
If capability status is parser_quality_proven,
then benchmark report with threshold pass must exist.

If capability status is production_supported,
then production readiness report must exist.

If route allows VLM default,
then provider readiness and policy gate tests must exist.

If destination says exactly_once,
then idempotency + transaction + recovery tests must exist.

If docs say HTML export supported,
then renderer golden tests must exist.

If docs say table-to-HTML supported,
then TableNode + table.html golden tests must exist.

If docs say OCR high accuracy,
then OCR benchmark threshold must exist.
```

This prevents documentation drift.

---

## 15.37 Quality Dashboard

Quality Authority should produce dashboard artifacts.

```text id="xkvwcr"
quality_dashboard.json
capability_maturity_report.json
benchmark_summary.md
regression_summary.json
```

Dashboard fields:

```text id="n8xbhz"
capability_id
current_maturity
latest_test_status
latest_benchmark_status
regressions
blocked_promotions
unknowns
```

---

## 15.38 Unknowns Ledger Integration

Benchmark authority should update unknowns.

Unknown categories:

```text id="4h9ei8"
parser_quality_unknown
OCR_quality_unknown
VLM_quality_unknown
optional_dependency_runtime_unknown
live_external_service_unknown
production_concurrency_unknown
transaction_compensation_unknown
RAG_quality_unknown
```

When a benchmark passes, unknown may be reduced.

When no benchmark exists, unknown remains.

---

## 15.39 Model / Provider Evaluation Matrix

Each model/provider should be evaluated on:

```text id="46lzhs"
accuracy
latency
memory
GPU requirement
CPU feasibility
dependency complexity
license
cost
privacy
hallucination risk
fallback
mapping reliability
```

For current recommended matrix:

```text id="vmjblx"
MinerU2.5-Pro / MinerU2.5:
  document parser benchmark

PP-OCRv5:
  OCR benchmark

PP-StructureV3 / Docling / MinerU:
  table structure / HTML benchmark

Qwen3-VL / Qwen2.5-VL:
  image description / VLM repair benchmark

Qwen/Qwen3:
  table description factuality benchmark

GLiNER2:
  NER benchmark

Qwen3-Embedding:
  retrieval benchmark

Zephyr rule-based layout-aware chunker:
  chunking / retrieval / citation benchmark
```

No provider becomes default without passing its gate.

---

## 15.40 Release Decision Model

Release should be based on readiness.

### 15.40.1 Release inputs

```text id="orkblg"
test results
benchmark reports
security reports
maturity report
unknowns ledger
migration report
documentation consistency
```

### 15.40.2 Release status

```text id="bji0zj"
pass
pass_with_known_risks
block
not_applicable
```

### 15.40.3 Release block examples

```text id="w6wasq"
public output secret leak
contract breaking change without migration
OCR benchmark regression beyond threshold
table extraction quality below threshold
checkpoint correctness failure
delivery idempotency failure
production readiness missing for production claim
```

---

## 15.41 Testing / Quality / Benchmark Authority Module Layout

Ideal layout:

```text id="cldego"
validation/
  contracts/
  source/
  route/
  uns/
  ocr_layout/
  vlm_provider/
  postprocess/
  export/
  it/
  ingest/
  delivery/
  artifact/
  security/
  benchmark/
  readiness/
```

Possible package code:

```text id="j8bbx5"
zephyr_core/quality/
zephyr_ingest/quality/
uns_stream/quality/
it_stream/quality/
```

But actual test files should remain under tests/validation, not runtime packages.

---

## 15.42 Benchmark Corpus Layout

Ideal corpus layout:

```text id="u23w7z"
benchmarks/
  document_parsing/
    corpus/
    annotations/
    expected/
    metrics/
  ocr/
    corpus/
    ground_truth/
  tables/
    corpus/
    expected_html/
    expected_cells/
  doctree/
    corpus/
    expected_tree/
  it_sync/
    scenarios/
    expected_records/
    expected_checkpoints/
  rag/
    queries/
    judgments/
  runtime/
    scenarios/
```

Each corpus version must be hashed.

---

## 15.43 Quality Authority Outputs

Quality Authority should emit:

```text id="h8t9dl"
quality_report.json
benchmark_report.json
capability_maturity_report.json
regression_report.json
release_gate_report.json
unknowns_update.json
```

These reports are artifacts, not public API by default.

---

## 15.44 Part 15 验收标准

Testing / Quality / Benchmark Authority reaches ideal baseline when:

```text id="v0wjvx"
1. Test taxonomy exists.
2. Test markers exist.
3. Contract tests cover public/stable contracts.
4. Source tests cover UNS and IT sources.
5. Route golden tests exist.
6. UNS parser tests distinguish wrapper from quality.
7. OCR/Layout benchmarks exist.
8. VLM/provider mock and quality tests exist.
9. Postprocess/DocTree golden tests exist.
10. Derived export golden tests exist.
11. IT sync correctness tests exist.
12. Ingest runner/queue/worker tests exist.
13. Delivery/recovery tests exist.
14. Artifact/evidence/public view tests exist.
15. Security tests exist.
16. Performance/load/soak tests exist.
17. Failure injection tests exist.
18. Benchmark corpus is versioned.
19. Metrics and thresholds are explicit.
20. QualityReport schema exists.
21. Capability promotion rules exist.
22. Anti-overclaim tests exist.
23. CI gates are separated.
24. Live tests are isolated.
25. Release gate consumes quality reports.
26. Unknowns ledger integrates with benchmark status.
27. Model/provider default selection is benchmark-gated.
28. Production readiness cannot be claimed from source or local tests alone.
```

---

## 15.45 Part 15 结论

Testing / Quality / Benchmark Authority 是 Zephyr 防止再次“核增强崩溃”的质量中枢。

它的核心不是：

```text id="7n77pm"
跑测试
```

而是：

```text id="zy24qf"
建立从 source proof -> behavior proof -> golden proof -> quality proof -> production readiness 的升级制度。
```

最重要的边界：

```text id="9u1j9g"
Source exists != behavior works
Behavior works != quality passes
Quality passes on small fixture != production ready
Benchmark artifact exists != threshold passed
Provider integrated != model is default
Embedding generated != RAG quality
Checkpoint exists != exactly-once
Delivery receipt exists != reliable recovery
```

最终理想形态：

```text id="0i2ge5"
Contract tests
  + Fixture tests
  + Golden tests
  + Quality benchmarks
  + Integration tests
  + Failure injection
  + Security tests
  + Performance tests
  + Release gates
  + Production readiness gates
```

一句话：

```text id="in1hfo"
Zephyr 的能力不是由代码行数、模型名字或输出样例决定的；
Zephyr 的能力由可复现测试、可量化指标、可追踪证据和严格 readiness gate 决定。
```

[Part 15 完]
下一批：Part 16 — Security / Governance / Policy Plane
