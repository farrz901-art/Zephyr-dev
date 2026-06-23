# Zephyr Ideal Kernel Blueprint v1 — Part 14

# Artifact / Evidence / Public Output Plane

## 14.1 本批范围

本批定义 Zephyr 理想内核中的 **Artifact / Evidence / Public Output Plane**。

前面几批已经定义：

```text id="o6lpy5"
Part 03:
  Source Acquisition Plane

Part 04:
  Route / Capability Plane

Part 05-10:
  UNS 文档智能流、OCR/Layout、VLM、Postprocess、Derived Export

Part 11:
  IT Structured Sync Runtime

Part 12:
  Ingest Execution Plane

Part 13:
  Destination / Delivery / Recovery Plane
```

Part 14 解决 Zephyr 内核里最容易被混淆的一组概念：

```text id="yctw4a"
Artifact
Evidence
Public Output
Operator Artifact
Machine Evidence
Public View
Lineage
Manifest
Receipt
Report
Debug payload
```

本批回答：

1. Artifact、Evidence、Public Output 三者的边界。
2. 为什么 Zephyr 不能把所有 JSON 文件都叫 public output。
3. 为什么 `elements.jsonl`、`document_tree.json`、`document.html`、`ocr_report.json`、`delivery_receipt.json`、`run_meta.json`、`batch_report.json` 都属于不同语义层。
4. 为什么 raw OCR / raw VLM / raw provider response 默认只能是 internal evidence。
5. 为什么 PublicElementV1 是 public row-level output，但不等于完整 public document view。
6. 为什么 DeliveryReceipt.details 不能直接成为 public API。
7. 为什么 UsageRecord 不是 billing。
8. 为什么 ArtifactManifest 是内核可追踪性的核心。
9. 为什么 lineage / evidence graph 是后续 production、RAG citation、debug、replay、benchmark 的基础。
10. Zephyr 如何设计 public/operator/internal/evidence/debug 五层 visibility。
11. Zephyr 如何保证 artifact hash、schema version、producer、source refs、run refs、evidence refs、node refs。
12. Zephyr 如何把 UNS、IT、Ingest、Delivery、Benchmark 的产物统一治理。
13. Zephyr 如何避免把当前源码地基误读为完整 public output/evidence 平台。

本批不展开：

* 全局测试/benchmark authority 的完整指标体系。这在 Part 15。
* Security/governance/policy 的完整制度。这在 Part 16。
* 最终端到端总图。这在 Part 17。

---

## 14.2 Artifact / Evidence / Public Output Plane 的一句话定义

Artifact / Evidence / Public Output Plane 是：

```text id="5d47dq"
Zephyr 中负责对所有运行产物进行分类、版本化、哈希、索引、可见性控制、来源追踪、证据关联、公共视图生成和审计治理的内核产物层。
```

它的核心目标是：

```text id="3hr8zs"
任何由 Zephyr 生成、读取、转换、传递、交付、渲染、评估、重放的东西，都必须知道：
  它是什么；
  谁生成的；
  基于什么输入生成；
  使用什么 route / parser / provider / runner 生成；
  schema 是什么；
  hash 是什么；
  visibility 是什么；
  能否公开；
  能否重放；
  能否作为证据；
  能否作为 public output。
```

一句话：

```text id="dr3kfz"
没有 Artifact / Evidence / Public Output Plane，Zephyr 就只是在生成一堆文件；
有了这个 plane，Zephyr 才有可审计的数据内核。
```

---

## 14.3 三个核心概念

## 14.3.1 Artifact

Artifact 是 Zephyr 运行过程中产生或登记的文件、对象、记录、manifest、report、view 或 payload。

Artifact 可以是 public，也可以是 internal。

示例：

```text id="4sp6uf"
source_artifact.json
route_decision.json
elements.jsonl
document_tree.json
tables.jsonl
document.html
document.md
ocr_report.json
vlm_report.json
postprocess_report.json
records.jsonl
checkpoint.json
delivery_receipt.json
run_meta.json
batch_report.json
usage_record.json
artifact_manifest.json
```

Artifact 回答：

```text id="g3ckme"
这个产物在哪里？
它的 schema 是什么？
它由谁生成？
它的 hash 是什么？
它属于哪个 run/task/source？
它能否公开？
```

## 14.3.2 Evidence

Evidence 是用于解释、审计、调试、验证、重放、质量评估的机器证据。

Evidence 可以是 artifact，也可以是 artifact 内的一部分。

示例：

```text id="dp3qij"
route decision
parser warnings
OCR confidence
layout regions
VLM raw response
postprocess repair candidate
checkpoint state
delivery attempt
retry decision
DLQ record
benchmark measurement
```

Evidence 回答：

```text id="6v6750"
为什么会得到这个结果？
这个结果来自哪个 source？
哪个步骤生成了它？
中间发生了什么？
失败在哪里？
置信度是多少？
是否有 fallback？
是否有模型候选？
```

## 14.3.3 Public Output

Public Output 是稳定、可暴露、可供 API/product/downstream 消费的输出。

示例：

```text id="vj9bve"
PublicElementV1
PublicChunkV1
PublicDocumentView
PublicSyncView
PublicJobView
document.html public-safe
document.md public-safe
public table.html
public artifact references
```

Public Output 回答：

```text id="ic7z20"
用户或下游系统能安全消费什么？
这个输出 schema 是否稳定？
是否脱敏？
是否隐藏内部 evidence？
是否可版本化？
```

---

## 14.4 三者的区别

```text id="7xb9ls"
Artifact:
  一个产物。

Evidence:
  能解释产物如何产生的证据。

Public Output:
  可以稳定暴露给用户或下游系统的产物视图。
```

同一个文件可以同时属于多个类别，但不能自动属于所有类别。

示例：

```text id="68dbny"
elements.jsonl:
  Artifact = yes
  Evidence = partially, because it references source/evidence
  Public Output = yes if PublicElementV1 validated and sanitized

ocr_report.json:
  Artifact = yes
  Evidence = yes
  Public Output = no by default

document.html:
  Artifact = yes
  Evidence = no, unless review mode
  Public Output = yes if public-safe render

review.html:
  Artifact = yes
  Evidence = yes
  Public Output = no by default

delivery_receipt.json:
  Artifact = yes
  Evidence = yes
  Public Output = only sanitized view
```

---

## 14.5 Plane 不是什么

### 14.5.1 不是简单 output directory

错误：

```text id="qxv9vu"
把所有文件写到 out/ 就算 artifacts。
```

正确：

```text id="e16x2t"
每个 artifact 必须有：
  artifact_id
  artifact_kind
  schema_version
  visibility
  producer
  sha256
  refs
  manifest entry
```

### 14.5.2 不是 public API

Artifact 存在不等于 API 可暴露。

```text id="hm64nk"
internal artifact != public view
```

### 14.5.3 不是 debug dump

Debug dump 可以存在，但必须是 debug visibility。

不能把 debug JSON 当成 stable schema。

### 14.5.4 不是 billing

UsageRecord 是技术使用证据，不是商业账单。

### 14.5.5 不是 benchmark authority

Benchmark artifact 存在不等于质量达标。
Benchmark authority 需要 corpus、metric、threshold、run protocol、comparison。

---

## 14.6 当前 Zephyr 地基与理想目标分离

当前地基可以说明：

```text id="jml5le"
1. UNS 有 PublicElementV1 JSONL bridge 地基。
2. Ingest 有 run_meta / delivery_receipt / usage_record / batch_report / run_index 地基。
3. IT 有 records / checkpoint / read_result / projection / vector handoff 地基。
4. Delivery 有 receipt / destination details / fanout receipt 地基。
5. Source-ledger 已经把 capability evidence 与 unknowns 分开。
```

当前不能宣称：

```text id="eu42za"
1. 完整 ArtifactManifest 系统已生产化。
2. 完整 Evidence Graph 已实现。
3. PublicDocumentView / PublicJobView / PublicArtifactView 已稳定。
4. Raw OCR/VLM evidence 已有完整可见性控制。
5. Lineage store 已完成。
6. Artifact retention 已生产化。
7. API product view 已完成。
8. benchmark authority 已完成。
9. production metadata store 已完成。
10. artifact access control 已完成。
```

理想目标：

```text id="urlo8t"
把当前分散 artifacts / reports / receipts / public outputs 升级为统一 artifact/evidence/public-view governance system。
```

---

## 14.7 Artifact 分类体系

Zephyr 理想 artifact 至少分 12 类。

```text id="2mdmkw"
1. Source Artifacts
2. Route Artifacts
3. UNS Artifacts
4. OCR/Layout Artifacts
5. VLM/Provider Artifacts
6. Postprocess/DocTree Artifacts
7. Derived Export Artifacts
8. IT Structured Artifacts
9. Ingest Runtime Artifacts
10. Delivery/Recovery Artifacts
11. Quality/Benchmark Artifacts
12. Security/Governance Artifacts
```

每类 artifact 都必须有：

```text id="qfp3tm"
artifact_kind
schema_version
producer
visibility
source_refs
run_refs
hash
retention_policy
```

---

## 14.8 Source Artifacts

Source Artifacts 来自 Source Acquisition Plane。

### 14.8.1 Examples

```text id="x3j4sj"
document_source_artifact.json
structured_source_artifact.json
permission_snapshot.json
source_discovery.json
materialized_file
archive_manifest.json
attachment_manifest.json
```

### 14.8.2 Purpose

```text id="gz1rmb"
记录输入来自哪里；
记录输入版本；
记录输入 hash；
记录 materialization；
记录权限；
记录附件/嵌套结构。
```

### 14.8.3 Visibility

通常：

```text id="pruv6n"
source metadata:
  operator/internal

raw source file:
  internal/operator depending policy

permission snapshot:
  internal/evidence

public source summary:
  sanitized public view only
```

### 14.8.4 Required refs

```text id="xefpfm"
source_id
credential_ref
permission_snapshot_ref
parent_source_ref
content_hash
```

---

## 14.9 Route Artifacts

Route Artifacts 来自 Route / Capability Plane。

### 14.9.1 Examples

```text id="4ylbqm"
route_decision.json
route_evidence.json
capability_profile_snapshot.json
fallback_plan.json
unsupported_reason.json
```

### 14.9.2 Purpose

```text id="ad8y68"
解释为什么选择 UNS/IT/hybrid；
解释为什么启用或禁用 OCR/VLM；
解释为什么选择某 backend；
解释 fallback；
解释 unsupported。
```

### 14.9.3 Visibility

```text id="o77l0z"
route_decision:
  operator/internal by default

public route summary:
  public-safe optional

capability profile:
  internal/operator
```

### 14.9.4 Required fields

```text id="pvfvt8"
route_id
task_id
source_artifact_ref
flow_kind
strategy
backend
policy_snapshot
capability_snapshot
decision_rationale
rejected_alternatives
```

---

## 14.10 UNS Artifacts

UNS Artifacts 来自文档解析流。

### 14.10.1 Canonical UNS artifacts

```text id="n6jvnz"
elements.jsonl
elements.manifest.json
document_tree.json
tables.jsonl
images.jsonl
layout.jsonl
chunks.jsonl
embeddings.jsonl
vector_payload.jsonl
```

### 14.10.2 Evidence UNS artifacts

```text id="doc4ge"
parser_report.json
normalization_report.json
table_recovery_report.json
image_association_report.json
```

### 14.10.3 Derived UNS artifacts

```text id="0vf0xv"
document.md
document.html
document.txt
document.latex
review.html
tables/<table_id>.html
```

### 14.10.4 Key rule

```text id="0pdbnc"
elements.jsonl is public row-level output.
document_tree.json is canonical document structure.
document.html/document.md are derived exports.
parser_report.json is evidence.
```

Do not collapse them.

---

## 14.11 OCR / Layout Artifacts

### 14.11.1 Examples

```text id="imz4x4"
page_images/
preprocessed_images/
ocr_blocks.jsonl
layout_blocks.jsonl
reading_order.json
table_candidates.jsonl
image_regions.jsonl
ocr_report.json
layout_report.json
ocr_quality_report.json
```

### 14.11.2 Purpose

```text id="du6p9h"
保留 OCR/Layout 的中间证据；
支持 review.html overlay；
支持 OCR quality benchmark；
支持 rerun/postprocess/debug；
支持低置信节点定位。
```

### 14.11.3 Visibility

默认：

```text id="58fi0a"
internal/evidence
```

Public output should only expose sanitized confidence summary or warnings.

### 14.11.4 Raw images

Page images may contain sensitive content.

They are not public by default.

---

## 14.12 VLM / Provider Artifacts

### 14.12.1 Examples

```text id="wpar0u"
provider_request_summary.json
provider_raw_response.json
provider_report.json
vlm_observations.jsonl
vlm_repair_candidates.jsonl
image_descriptions.jsonl
table_descriptions.jsonl
ner_entities.jsonl
embedding_results.jsonl
```

### 14.12.2 Purpose

```text id="66hcnb"
记录模型输入输出；
记录 provider、model、version；
记录 latency、token、cost estimate；
记录 repair candidates；
记录 output mapping；
支持质量分析和 debug。
```

### 14.12.3 Visibility

```text id="eg1d6z"
raw provider response:
  internal/evidence

mapped validated enrichment:
  public or operator depending policy

provider usage:
  operator/internal

prompts:
  internal or disabled
```

### 14.12.4 Key rule

```text id="z5pikd"
Raw provider output is never canonical output.
```

---

## 14.13 Postprocess / DocTree Artifacts

### 14.13.1 Examples

```text id="t57rpw"
document_tree.json
section_tree.json
paragraph_recovery.json
title_hierarchy.json
table_recovery_report.json
image_association.json
postprocess_report.json
doc_tree_quality.json
```

### 14.13.2 Purpose

```text id="c1d785"
记录文档级结构；
记录标题层级；
记录跨页段落和表格修复；
记录图文关联；
记录 postprocess repairs。
```

### 14.13.3 Visibility

```text id="t153p2"
DocTree:
  public candidate if sanitized and schema-stable

recovery reports:
  operator/internal

model repair evidence:
  internal/evidence
```

---

## 14.14 Derived Export Artifacts

### 14.14.1 Examples

```text id="2q3vkq"
document.md
document.md.map.json
document.html
document.html.map.json
document.txt
document.txt.map.json
document.tex
review.html
tables/<table_id>.html
tables/<table_id>.json
assets_manifest.json
render_report.json
```

### 14.14.2 Purpose

```text id="8f3d0c"
为人类、LLM、RAG、review、审计提供派生视图。
```

### 14.14.3 Visibility

```text id="mub02x"
document.md:
  public/operator depending policy

document.html:
  public/operator depending policy

review.html:
  internal/operator by default

render maps:
  operator/internal unless public citation needs
```

### 14.14.4 Key rule

```text id="o0scl2"
Derived exports can be regenerated from canonical structures.
```

---

## 14.15 IT Structured Artifacts

### 14.15.1 Examples

```text id="13h0t9"
spec.json
check_result.json
catalog.json
configured_catalog.json
read_plan.json
records.jsonl
checkpoint.json
logs.jsonl
traces.jsonl
read_result.json
schema_drift_report.json
resume_plan.json
projection_documents.jsonl
vector_handoff.jsonl
sync_quality_report.json
```

### 14.15.2 Purpose

```text id="m6ox9x"
记录结构化同步的 schema、records、state、checkpoint、projection、quality。
```

### 14.15.3 Visibility

```text id="tgoh4q"
records:
  public/operator/internal depending source policy

checkpoint:
  internal/operator

catalog:
  operator/internal, public only if allowed

logs/traces:
  operator/internal
```

### 14.15.4 Key rule

```text id="wt3n4b"
checkpoint is evidence of progress, not proof of exactly-once.
```

---

## 14.16 Ingest Runtime Artifacts

### 14.16.1 Examples

```text id="sglrpr"
task.json
run_meta.json
flow_result.json
artifact_manifest.json
usage_record.json
batch_report.json
run_index.json
worker_heartbeat.json
queue_message.json
```

### 14.16.2 Purpose

```text id="5ko78q"
记录任务执行；
记录运行状态；
记录输出索引；
记录 technical usage；
记录 worker/queue 状态。
```

### 14.16.3 Visibility

```text id="lxfk6w"
run_meta:
  operator/internal

batch_report:
  operator/public summary possible

usage_record:
  operator/internal technical usage

worker heartbeat:
  internal

queue message:
  internal
```

### 14.16.4 Key rule

```text id="es17rv"
UsageRecord is technical usage, not billing.
```

---

## 14.17 Delivery / Recovery Artifacts

### 14.17.1 Examples

```text id="otbx97"
delivery_payload.json
delivery_receipt.json
delivery_attempts.jsonl
fanout_receipt.json
dlq_record.json
replay_receipt.json
compensation_plan.json
compensation_record.json
```

### 14.17.2 Purpose

```text id="il8cz4"
记录交付；
记录外部副作用；
记录失败；
支持重试、DLQ、replay、compensation。
```

### 14.17.3 Visibility

```text id="hfw6io"
delivery_receipt:
  operator/internal

public_delivery_view:
  public-safe summary only

details:
  internal/operator, destination-specific
```

### 14.17.4 Key rule

```text id="99aey7"
DeliveryReceipt.details is not public schema.
```

---

## 14.18 Quality / Benchmark Artifacts

### 14.18.1 Examples

```text id="auxk9j"
ocr_benchmark_report.json
table_benchmark_report.json
layout_benchmark_report.json
doc_tree_benchmark_report.json
sync_correctness_report.json
runtime_benchmark_report.json
retrieval_benchmark_report.json
```

### 14.18.2 Purpose

```text id="qm1k7f"
记录质量指标；
记录 corpus；
记录 threshold；
记录 run environment；
记录 pass/fail。
```

### 14.18.3 Visibility

```text id="l3opwa"
operator/internal by default
public if sanitized and intended
```

### 14.18.4 Key rule

```text id="14uq85"
Benchmark artifact exists != quality threshold passed.
```

---

## 14.19 Security / Governance Artifacts

### 14.19.1 Examples

```text id="0cqh3b"
security_scan_report.json
secret_redaction_report.json
policy_snapshot.json
permission_snapshot.json
provider_policy_snapshot.json
readiness_report.json
audit_report.json
```

### 14.19.2 Purpose

```text id="o0krla"
记录安全、策略、权限、readiness、治理状态。
```

### 14.19.3 Visibility

Usually internal/operator.

Public only after explicit sanitization.

---

## 14.20 ArtifactRef

Every artifact must have a reference object.

```text id="601k80"
ArtifactRef:
  schema_version
  artifact_id
  artifact_kind
  path_or_uri
  sha256
  size_bytes
  mime_type
  schema_ref
  visibility
  producer
  run_id
  task_id
  source_refs
  created_at
  metadata
```

### 14.20.1 artifact_id

Should be deterministic where possible.

```text id="pyp8rh"
artifact_id = hash(run_id + artifact_kind + relative_path + content_hash)
```

### 14.20.2 path_or_uri

Could be:

```text id="sjikmy"
local path
object store URI
database record ref
artifact store ref
```

Public views should not expose internal local path directly.

### 14.20.3 sha256

Every immutable artifact should have hash.

### 14.20.4 visibility

Visibility is mandatory.

---

## 14.21 ArtifactManifest

ArtifactManifest is the run-level artifact index.

```text id="sfqzwo"
ArtifactManifest:
  schema_version
  manifest_id
  run_id
  task_id
  source_refs
  route_decision_ref
  artifacts
  lineage_edges
  visibility_summary
  created_at
  producer
```

### 14.21.1 Manifest purpose

```text id="19tkma"
1. Find every artifact from a run.
2. Verify hashes.
3. Trace source to output.
4. Filter public/operator/internal artifacts.
5. Support replay.
6. Support delivery.
7. Support cleanup/retention.
```

### 14.21.2 Manifest invariants

```text id="q94oev"
1. Every produced artifact appears in manifest.
2. Every manifest entry has artifact_id.
3. Every immutable artifact has hash.
4. Every artifact has visibility.
5. Every public artifact must pass public validation.
6. Every internal evidence artifact must not leak into public view.
```

### 14.21.3 Manifest is not optional

A run without manifest is not fully auditable.

---

## 14.22 EvidenceBundle

EvidenceBundle groups evidence for one run or one output.

```text id="d3x6rp"
EvidenceBundle:
  schema_version
  evidence_bundle_id
  run_id
  task_id
  output_ref
  evidence_refs
  lineage_edges
  confidence_summary
  warnings
```

### 14.22.1 Use cases

```text id="flqm6p"
manual review
debugging
RAG citation audit
quality analysis
replay validation
production incident review
```

### 14.22.2 Evidence visibility

EvidenceBundle may have public-safe projection, but raw evidence remains internal.

---

## 14.23 Lineage Model

Zephyr should maintain lineage edges.

### 14.23.1 LineageEdge

```text id="mjvawb"
LineageEdge:
  edge_id
  from_ref
  to_ref
  relation
  activity_ref
  confidence
  created_at
```

### 14.23.2 Relations

```text id="d4wzno"
was_derived_from
was_generated_by
used
contains
rendered_from
normalized_from
chunked_from
embedded_from
delivered_from
replayed_from
```

### 14.23.3 Activity

```text id="pibvx1"
Activity:
  activity_id
  activity_kind
  run_id
  task_id
  producer
  started_at
  completed_at
  status
```

### 14.23.4 Agent

```text id="qlrw72"
Agent:
  agent_id
  agent_kind
  package
  version
  provider_id optional
  model_id optional
```

### 14.23.5 Example lineage

```text id="uik7lk"
source.pdf
  -> was used by pdf_parse activity
  -> generated elements.jsonl

elements.jsonl
  -> used by postprocess activity
  -> generated document_tree.json

document_tree.json
  -> used by render activity
  -> generated document.html

document.html
  -> used by delivery activity
  -> generated delivery_receipt.json
```

---

## 14.24 Public Output Families

Public output must be deliberately generated.

### 14.24.1 PublicElementV1

Row-level document elements.

```text id="gogr90"
element_id
type
text
metadata
embeddings optional
```

Use:

```text id="q5nnom"
RAG
search
basic document ingestion
downstream element processing
```

Limit:

```text id="hxrwtc"
flat rows do not fully express document structure.
```

### 14.24.2 PublicChunkV1

Retrieval chunk.

```text id="0t5aub"
chunk_id
text
source_element_refs
section_path
page_span
table_refs
image_refs
embedding_ref optional
```

### 14.24.3 PublicDocumentView

User-facing document view.

```text id="cxrojy"
document_id
title
summary optional
public_artifact_refs
elements_ref
doc_tree_ref optional
markdown_ref optional
html_ref optional
warnings
```

### 14.24.4 PublicSyncRecordV1

Structured record public output.

```text id="mqqimj"
record_id
stream
data
metadata
source_position optional public-safe
```

### 14.24.5 PublicSyncView

Sync summary.

```text id="sexeij"
sync_id
source_id
streams
status
records_count
checkpoint_summary public-safe
warnings
```

### 14.24.6 PublicJobView

Job/run public summary.

```text id="34das4"
job_id
run_id
status
started_at
completed_at
outputs
warnings
public_errors
```

### 14.24.7 PublicArtifactView

Public-safe artifact listing.

```text id="3kg8dq"
artifact_id
artifact_kind
display_name
size_bytes
mime_type
download_url optional
visibility
```

### 14.24.8 PublicDeliveryView

Public-safe delivery summary.

```text id="jjbepv"
status
destination_kind
items_succeeded
items_failed
public_message
```

---

## 14.25 Public Output Rules

### 14.25.1 Public output must be validated

Before public exposure:

```text id="qfk2hp"
schema validation
secret scan
visibility check
path sanitization
metadata sanitization
size policy
```

### 14.25.2 Public output must be stable

Public schemas need versioning and compatibility.

### 14.25.3 Public output must be source-linked

Public output should preserve source refs where safe.

### 14.25.4 Public output must not expose raw evidence

Public views should reference evidence only through safe IDs or summaries.

### 14.25.5 Public output must not expose internal paths

Use artifact IDs or signed/public URLs, not local absolute paths.

---

## 14.26 Visibility Model

Zephyr should enforce five visibility tiers.

```text id="6x67uj"
public
operator
internal
evidence
debug
```

### 14.26.1 public

Safe for API/product/downstream.

Examples:

```text id="4tj0ci"
PublicElementV1
document.md public-safe
document.html public-safe
PublicJobView
```

### 14.26.2 operator

Safe for human operator with project access.

Examples:

```text id="78fqxl"
run_meta
batch_report
delivery_receipt summary
render_report
warnings
```

### 14.26.3 internal

Internal system artifacts.

Examples:

```text id="n9is1b"
route_decision
checkpoint
permission snapshot
provider usage
```

### 14.26.4 evidence

Machine evidence, often sensitive.

Examples:

```text id="9682k0"
OCR blocks
layout blocks
VLM repair candidates
raw parser output
retry decisions
```

### 14.26.5 debug

Deep debug dumps.

Examples:

```text id="7vkdbt"
raw provider response
raw prompts
raw HTTP responses
stack traces
```

Debug artifacts should be disabled or heavily restricted by default.

---

## 14.27 Visibility Transitions

Artifacts can have derived public views.

Example:

```text id="b0bbbc"
internal delivery_receipt.json
  -> public PublicDeliveryView
```

```text id="bv415t"
evidence ocr_report.json
  -> public warning summary
```

```text id="0ho8ti"
internal artifact manifest
  -> public artifact listing
```

Transition requires:

```text id="txm4b9"
redaction
schema projection
path hiding
secret scan
policy approval
```

---

## 14.28 Artifact Store Profiles

### 14.28.1 local filesystem store

Use:

```text id="wjji1u"
local_dev
local_operator
tests
golden outputs
```

Limit:

```text id="a5n2ea"
not distributed
path-sensitive
backup not guaranteed
```

### 14.28.2 object store

Use:

```text id="zes5ji"
production artifact storage
large files
shared workers
delivery bundle
```

Needs:

```text id="cx43lo"
bucket
prefix
object version
etag/hash
retention
access control
```

### 14.28.3 metadata DB

Use:

```text id="oi6eep"
artifact index
run index
lineage graph
visibility policy
public views
```

### 14.28.4 hybrid store

```text id="bkyu0k"
large bytes in object store
metadata in DB
local cache optional
```

---

## 14.29 Artifact Lifecycle

Artifacts should have lifecycle states.

```text id="n7vhju"
created
validated
indexed
delivered
retained
expired
deleted
corrupted
quarantined
```

### 14.29.1 Retention policy

```text id="g3rur8"
retain_forever
retain_days
retain_until_delivery
retain_until_review
delete_after_run
```

### 14.29.2 Cleanup

Cleanup must respect:

```text id="13zjnk"
public artifacts
delivery receipts
audit requirements
replay requirements
DLQ requirements
```

Do not delete replay-critical artifacts silently.

---

## 14.30 Artifact Integrity

### 14.30.1 Hash

Immutable artifacts should have sha256.

### 14.30.2 Size

Record size bytes.

### 14.30.3 Schema

Record schema version or schema ref.

### 14.30.4 Validation

Artifact validation should check:

```text id="2kv6al"
hash match
schema valid
visibility valid
refs resolvable
no forbidden secrets
```

### 14.30.5 Corruption handling

If hash mismatch:

```text id="ht5veq"
mark corrupted
block public exposure
block replay unless policy allows
emit artifact_corrupted error
```

---

## 14.31 Artifact Producer Model

Every artifact needs producer.

```text id="4m5c0k"
Producer:
  package
  module
  function optional
  version
  runtime_profile
  provider_id optional
  model_id optional
```

Examples:

```text id="iv14fw"
uns-stream/parser
uns-stream/postprocess
uns-stream/export
it-stream/runtime
zephyr-ingest/runner
zephyr-ingest/destination
zephyr-vlm/provider
```

Producer supports:

```text id="kjzww1"
debug
lineage
replay
compatibility
regression
```

---

## 14.32 Artifact Naming Policy

Artifact names should be stable but not leak sensitive data.

Good:

```text id="0q10w6"
elements.jsonl
document_tree.json
tables/table_<table_id>.html
run_meta.json
delivery_receipt.json
```

Risky:

```text id="9k5bih"
raw user filename with secrets
full local path
email subject with PII in filename
URL query params in filename
```

Use display names separately from storage names.

---

## 14.33 Artifact Manifest Directory Layout

Ideal local run layout:

```text id="47u4j7"
run_<run_id>/
  task.json
  run_meta.json
  route/
    route_decision.json
    route_evidence.json
  source/
    source_artifact.json
  uns/
    elements.jsonl
    document_tree.json
    tables.jsonl
    images.jsonl
    parser_report.json
    postprocess_report.json
    exports/
      document.md
      document.html
      document.txt
      review.html
      tables/
  it/
    records.jsonl
    checkpoint.json
    read_result.json
  delivery/
    delivery_payload.json
    delivery_receipt.json
    attempts.jsonl
  metrics/
    usage_record.json
    quality_report.json
  artifact_manifest.json
```

Not every run has every directory.

---

## 14.34 Output Selection Policy

Not every artifact should always be produced.

OutputPolicy controls:

```text id="sk7m07"
require_elements
require_doc_tree
require_tables
require_images
require_markdown
require_html
require_review_html
require_txt
require_latex
require_chunks
require_embeddings
require_vector_payload
require_records
require_checkpoint
require_delivery_receipt
```

### 14.34.1 Minimal UNS output

```text id="bbgps5"
elements.jsonl
parser_report.json
artifact_manifest.json
```

### 14.34.2 High-quality document output

```text id="7flwpr"
elements.jsonl
document_tree.json
tables.jsonl
images.jsonl
document.html
document.md
review.html
quality_report.json
```

### 14.34.3 RAG output

```text id="v3d255"
document_tree.json
chunks.jsonl
embeddings.jsonl
vector_payload.jsonl
source maps
```

### 14.34.4 IT sync output

```text id="yka47j"
records.jsonl
checkpoint.json
read_result.json
logs.jsonl
```

---

## 14.35 Evidence Graph

Zephyr should be able to reconstruct:

```text id="6g1eq7"
source -> route -> parser -> postprocess -> render -> chunk -> embedding -> delivery
```

### 14.35.1 EvidenceGraph

```text id="j1caa8"
EvidenceGraph:
  graph_id
  nodes
  edges
  run_id
  task_id
```

### 14.35.2 Node types

```text id="g4kqxs"
source_artifact
route_decision
parser_execution
ocr_execution
vlm_execution
postprocess_execution
render_execution
it_read_execution
delivery_execution
artifact
provider
```

### 14.35.3 Edge types

```text id="xvakwa"
used
generated
derived_from
normalized_from
rendered_from
chunked_from
embedded_from
delivered_from
replayed_from
validated_by
```

### 14.35.4 Uses

```text id="hofk3y"
debugging
audit
RAG citation
quality benchmark
replay
impact analysis
security review
```

---

## 14.36 RAG Citation Traceability

RAG requires traceability.

### 14.36.1 Chunk refs

Each chunk should preserve:

```text id="82wehn"
chunk_id
source_element_refs
doc_node_refs
page_span
section_path
table_refs
image_refs
artifact_refs
```

### 14.36.2 Embedding refs

Embedding should preserve:

```text id="pk1rg4"
embedding_id
chunk_id
model_id
dimension
source_text_hash
```

### 14.36.3 Retrieval source view

When a chunk is retrieved, Zephyr should be able to show:

```text id="cxm2dp"
document title
section path
page number
source snippet
table/image context
public artifact link
```

### 14.36.4 No orphan chunks

Chunks without source refs are not acceptable for high-trust RAG.

---

## 14.37 Public Job View

### 14.37.1 Purpose

PublicJobView is the product/API-safe representation of a run.

### 14.37.2 Structure

```text id="ighb0q"
PublicJobView:
  job_id
  run_id
  status
  flow_kind
  created_at
  started_at
  completed_at
  public_outputs
  public_artifacts
  warnings
  public_errors
```

### 14.37.3 Status

```text id="nvqrcn"
queued
running
succeeded
partial_success
failed
cancelled
```

### 14.37.4 Must not expose

```text id="cl2kxv"
internal stack traces
raw provider responses
absolute paths
credentials
DLQ internals
```

---

## 14.38 Public Artifact View

```text id="kb0s4v"
PublicArtifactView:
  artifact_id
  artifact_kind
  display_name
  mime_type
  size_bytes
  created_at
  download_ref optional
  preview_ref optional
```

Public artifact view should not expose:

```text id="rfieb8"
local filesystem path
object store internal key if sensitive
secret metadata
internal producer details
```

---

## 14.39 Public Document View

```text id="4ezbp4"
PublicDocumentView:
  document_id
  title
  source_summary
  elements_ref
  document_tree_ref optional
  markdown_ref optional
  html_ref optional
  tables
  images
  chunks_ref optional
  warnings
```

### 14.39.1 Public document warnings

```text id="jujgrs"
ocr_low_confidence
table_low_confidence
partial_parse
fallback_used
unsupported_embedded_object
```

### 14.39.2 Public document must not expose

```text id="87u5lk"
raw OCR blocks
raw VLM observations
raw parser debug
provider prompt
internal evidence graph
```

---

## 14.40 Public Sync View

```text id="jtc981"
PublicSyncView:
  sync_id
  source_id
  status
  streams
  records_count
  checkpoint_summary
  warnings
  public_artifacts
```

Checkpoint summary should be sanitized.

Do not expose raw source credentials, full connection strings, or sensitive cursor internals.

---

## 14.41 Public Error View

Errors must have public-safe projection.

```text id="a4o71a"
PublicError:
  code
  message
  retryable
  user_action optional
```

Operator error can include more details.

Internal error can include stack trace.

Public error must not include:

```text id="aldx95"
raw secrets
stack trace
connection string
internal path
raw external response with sensitive data
```

---

## 14.42 Artifact Validation

Validation should run per artifact kind.

### 14.42.1 Generic validation

```text id="2vdwe8"
file exists
hash matches
schema version present
JSON/JSONL valid
visibility valid
refs resolvable
no raw secret where forbidden
```

### 14.42.2 Public output validation

```text id="c78h2b"
public schema valid
metadata sanitized
no internal refs unless allowed
no raw evidence
```

### 14.42.3 Evidence validation

```text id="a344rx"
evidence refs valid
producer present
run/task/source linked
visibility not public by default
```

### 14.42.4 Delivery validation

```text id="8f4jme"
receipt schema valid
destination kind present
attempts linked
details visibility controlled
```

---

## 14.43 Artifact Failure Taxonomy

```text id="1pr1it"
artifact_write_failed
artifact_hash_mismatch
artifact_schema_invalid
artifact_missing
artifact_visibility_invalid
artifact_ref_broken
artifact_secret_leak_detected
artifact_public_projection_failed
artifact_manifest_incomplete
artifact_corrupted
artifact_cleanup_failed
```

Each failure should include:

```text id="4xkvo0"
artifact_id
artifact_kind
run_id
task_id
error_code
retryable
public_message
operator_detail
```

---

## 14.44 Artifact Retention Policy

RetentionPolicy:

```text id="srs74z"
retain_forever
retain_days
retain_until_delivery
retain_until_review
retain_until_benchmark_complete
delete_after_run
```

### 14.44.1 Retention by visibility

```text id="glxfu6"
public:
  longer retention

operator:
  configurable

internal/evidence:
  audit-dependent

debug:
  short retention by default
```

### 14.44.2 Retention by role

```text id="pxj14i"
source artifact:
  needed for replay

provider raw response:
  short retention or disabled

delivery receipt:
  audit retention

benchmark report:
  release retention
```

### 14.44.3 Cleanup safety

Do not delete artifacts referenced by:

```text id="o4qh76"
public view
delivery receipt
DLQ record
benchmark record
replay plan
audit hold
```

---

## 14.45 Artifact Access Control

Access should check:

```text id="ay9wxg"
visibility
user role
tenant/project
artifact kind
source permission
retention state
public-safe projection
```

Roles:

```text id="mzz9wm"
public consumer
operator
developer
admin
system
```

Sensitive artifacts require elevated access.

---

## 14.46 Artifact / Evidence Observability

Events:

```text id="vjygbe"
artifact_write_started
artifact_write_completed
artifact_validation_failed
artifact_manifest_finalized
artifact_public_projection_created
artifact_deleted
evidence_bundle_created
lineage_edge_created
```

Metrics:

```text id="t7rn33"
artifacts_written_total
artifact_bytes_total
artifact_write_latency_ms
artifact_validation_failures_total
public_artifact_count
internal_evidence_count
manifest_incomplete_total
```

---

## 14.47 Testing Matrix

### 14.47.1 ArtifactRef tests

```text id="8z1gcd"
path/URI
hash
visibility
producer
refs
```

### 14.47.2 Manifest tests

```text id="j2c5xx"
all artifacts included
hashes match
refs valid
visibility summary correct
```

### 14.47.3 Evidence tests

```text id="op7cen"
lineage edges valid
evidence bundle complete
source-to-output trace works
```

### 14.47.4 Public view tests

```text id="h16pbi"
no internal path
no raw evidence
no secrets
schema stable
warnings public-safe
```

### 14.47.5 Retention tests

```text id="08vnhl"
delete eligible
keep audit-held
keep replay-needed
debug expires
```

### 14.47.6 Anti-overclaim tests

Fail if docs/registry claim:

```text id="wfkjuj"
artifact exists -> public output
evidence exists -> public API
usage record -> billing
delivery details -> public schema
benchmark report exists -> benchmark passed
```

---

## 14.48 Artifact / Evidence / Public Output Maturity Levels

Each artifact family matures independently.

```text id="lxm7qv"
L0 not present
L1 contract/planned
L2 writer module exists
L3 source implementation observed
L4 local artifact proven
L5 golden artifact proven
L6 validation/quality proven
L7 operator supported
L8 production candidate
L9 production supported
```

Examples:

```text id="qbm6dp"
elements.jsonl:
  may reach L4/L5 earlier.

document_tree.json:
  requires DocTree implementation.

review.html:
  requires layout/evidence overlay and security.

artifact manifest:
  requires all producers integrate.

public job view:
  requires public schema and projection layer.

lineage graph:
  requires cross-plane edge capture.
```

---

## 14.49 Readiness Gates

### 14.49.1 Local artifact gate

Requires:

```text id="qy12sy"
artifact written
hash recorded
manifest entry present
local test passes
```

### 14.49.2 Golden artifact gate

Requires:

```text id="nvimgk"
deterministic artifact
golden comparison
schema validation
hash stable where expected
```

### 14.49.3 Public output gate

Requires:

```text id="pn0lr8"
public schema
secret scan
visibility validation
public-safe error/warning
path hiding
compat policy
```

### 14.49.4 Evidence graph gate

Requires:

```text id="x3j9a8"
source -> activity -> output edges
producer metadata
artifact refs
queryable graph or manifest-linked graph
```

### 14.49.5 Production artifact store gate

Requires:

```text id="92qniz"
durable store
metadata index
access control
retention
backup
observability
cleanup
migration
```

---

## 14.50 Plane 验收标准

Artifact / Evidence / Public Output Plane reaches ideal baseline when:

```text id="y4tr8x"
1. ArtifactRef exists.
2. ArtifactManifest exists.
3. Every run emits manifest.
4. Every artifact has kind, schema version, hash, visibility, producer, refs.
5. Source/Route/UNS/OCR/VLM/Postprocess/Export/IT/Ingest/Delivery/Benchmark artifacts are classified.
6. EvidenceBundle exists.
7. LineageEdge exists.
8. Source-to-output trace is possible.
9. PublicElementV1 is separated from DocTree.
10. Public views are separated from internal artifacts.
11. Raw provider output is internal evidence.
12. OCR/Layout reports are not public by default.
13. DeliveryReceipt.details is not public schema.
14. UsageRecord is not billing.
15. Benchmark report is not benchmark pass unless threshold says so.
16. Visibility model is enforced.
17. Public projection validates.
18. Artifact retention policy exists.
19. Access control policy exists.
20. Artifact validation exists.
21. Corruption/hash mismatch handling exists.
22. Render maps and chunk refs support citation traceability.
23. Artifact store profiles exist.
24. Tests cover manifest/evidence/public projection.
25. Production store readiness is separately gated.
```

---

## 14.51 Part 14 结论

Artifact / Evidence / Public Output Plane 是 Zephyr 从“跑出文件”升级为“可审计数据内核”的关键。

它的核心不是：

```text id="vy0y7a"
把结果放进 out/
```

而是：

```text id="br3l1z"
给每个产物定义身份、类型、schema、hash、producer、source refs、run refs、visibility、lineage、retention 和 public projection。
```

最重要的边界：

```text id="pnlqo4"
Artifact != Public Output
Evidence != Public API
Raw provider output != Canonical Output
OCR report != Public Document
DeliveryReceipt.details != Public Schema
UsageRecord != Billing
Benchmark artifact != Quality Pass
```

最终理想形态：

```text id="f9a358"
SourceArtifact
  -> RouteEvidence
  -> Parser/OCR/VLM/Postprocess Evidence
  -> Canonical Outputs
  -> Derived Exports
  -> Delivery Receipts
  -> Public Views
  -> Evidence Graph
  -> Artifact Manifest
```

一句话：

```text id="eppf1i"
Zephyr 的可信度不来自“模型输出看起来对”，而来自 artifact、evidence、lineage、public projection 和 validation 的完整闭环。
```

[Part 14 完]
下一批：Part 15 — Testing / Quality / Benchmark Authority
