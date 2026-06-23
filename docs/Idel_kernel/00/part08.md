# Zephyr Ideal Kernel Blueprint v1 — Part 08

# VLM / Model Provider Plane：VLM 用什么、怎么隔离、怎么升级精度

## 8.1 本批范围

本批定义 Zephyr 理想内核中的 **VLM / Model Provider Plane**。

本批必须解决一个核心问题：Zephyr 的 VLM 不能再被抽象地写成“未来接一个 VLM”。必须明确：

1. 哪些能力应该由 MinerU2.5-Pro / MinerU2.5 承担。
2. 哪些能力应该由 PaddleOCR PP-OCRv5 承担。
3. 哪些能力应该由 PP-StructureV3 / Docling / MinerU 承担。
4. 哪些能力应该由 Qwen2.5-VL / Qwen3-VL 承担。
5. 哪些能力应该由 Qwen/Qwen3 LLM 承担。
6. 哪些能力应该由 GLiNER2 承担。
7. 哪些能力应该由 Qwen3-Embedding 承担。
8. 哪些能力应该由 Zephyr 自己的 rule-based + layout-aware chunker 承担。
9. 为什么 DeepSeek-OCR2 不作为当前第一选择。
10. 如何把这些模型/工具隔离成 provider，而不是污染 UNS runtime。
11. 如何通过 benchmark、golden corpus、post-processing、DocTree、TableNode、Evidence，把精度逐步推近 MinerU-like 文档解析水平。
12. 如何防止 OCR/VLM/NER/embedding/table-description/image-description 互相混淆。

本批不是简单“推荐模型表”。本批是把工具/模型放进 Zephyr 理想内核的 provider architecture。

---

## 8.2 本批采用的推荐矩阵

根据当前目标，Zephyr UNS 的模型/工具第一选择矩阵应暂定为：

```text id="mrfd1r"
UNS 功能                    推荐第一选择

文档解析主干                 MinerU2.5-Pro / MinerU2.5

OCR canonical                PaddleOCR PP-OCRv5

Generative OCR               MinerU2.5-Pro

Table to HTML                PP-StructureV3 / Docling / MinerU

Image Description            Qwen2.5-VL / Qwen3-VL

Table Description            parsed table + Qwen/Qwen3 LLM summary

NER                          GLiNER2

Embedder                     Qwen3-Embedding

Chunker                      Zephyr rule-based + layout-aware
```

这个矩阵的核心判断是：

```text id="fbm8fz"
Zephyr 不应该押注一个巨型端到端 OCR/VLM 模型解决全部问题。
Zephyr 应该采用分层、多后端、可验证、可降级、可替换的 document intelligence stack。
```

因此当前放弃 DeepSeek-OCR2 是合理的，理由不是“它一定不好”，而是：

```text id="w8q6s9"
DeepSeek-OCR2 不应作为 Zephyr 第一阶段默认主干；
它更适合作为未来 OCR/VLM 候选 backend，经过 corpus benchmark 后再决定是否纳入。
```

---

## 8.3 VLM / Model Provider Plane 的一句话定义

VLM / Model Provider Plane 是：

```text id="i4syj0"
Zephyr 中负责把 OCR、文档解析、表格结构、图片描述、表格描述、NER、embedding、generative OCR 等模型能力封装成可插拔、可关闭、可测量、可降级、可审计 provider 的内核模型层。
```

它不直接等于：

```text id="w8mlxl"
VLM runtime
OCR runtime
文档解析 runtime
NER runtime
embedding runtime
```

它的职责是：

```text id="x9u5g2"
定义 provider interface
定义 model profile
定义 runtime gate
定义 no-download / no-network / no-GPU 默认边界
定义 raw output isolation
定义 output mapping
定义 quality benchmark
定义 fallback
定义 provider readiness
```

模型可以很强，但在 Zephyr 里永远只是 provider，不是内核法典本身。

---

## 8.4 当前 Zephyr VLM 地基与理想目标的分离

当前 source baseline 里，`zephyr-vlm` 应被视为 inert/sentinel package。

当前可说：

```text id="yqrd56"
1. Zephyr 有 VLM package 位置。
2. Core 中存在部分 provider/model/VLM-related contract 地基。
3. UNS 中存在 OCR seam 与 image preflight 地基。
4. 当前有能力把未来 OCR/VLM 接到 UNS route/backend/evidence 框架里。
```

当前不可说：

```text id="wylqt4"
1. Zephyr 已有 VLM runtime。
2. Zephyr 已接入 DeepSeek-OCR2。
3. Zephyr 已接入 MinerU2.5-Pro。
4. Zephyr 已接入 Qwen3-VL。
5. Zephyr 已有 GPU model serving。
6. Zephyr 已有 image/table description。
7. Zephyr 已有 model download/runtime manager。
8. Zephyr 当前 OCR/VLM 精度接近 MinerU。
```

理想目标是：

```text id="c1nu6q"
把 zephyr-vlm 从 inert sentinel 升级为 provider-gated model plane，
但不让 provider runtime 反向污染 core / uns / ingest。
```

---

## 8.5 为什么 DeepSeek-OCR2 不作为第一选择

DeepSeek-OCR / DeepSeek-OCR2-like 模型在概念上属于：

```text id="yqu3sk"
Generative OCR / OCR-VLM / visual text compression backend candidate
```

它的潜在优势：

```text id="w9e5ea"
1. 对图像化文本有较强生成式识别能力。
2. 可能适合高压缩 OCR 场景。
3. 可能适合某些页面级 visual-to-text reconstruction。
4. 可作为 OCR correction candidate。
```

但作为 Zephyr 当前第一选择有几个问题：

```text id="ozfgbs"
1. 模型更笨重，部署成本高。
2. 端到端生成式 OCR 容易把 OCR、layout、postprocess、semantic prior 混在一起。
3. 对表格、公式、字段、数字、金额、日期这类 exact-match 场景，需要额外鲁棒性验证。
4. 它输出的文本可能看起来流畅，但不一定忠于原图。
5. 它不能天然替代 TableNode、DocTree、HTML export、Evidence。
6. 它必须经过 hallucination / semantic perturbation / field exact-match benchmark 后才能成为默认路径。
```

因此 Zephyr 当前理想路线应是：

```text id="ftv9ol"
PaddleOCR PP-OCRv5 作为 canonical OCR baseline；
MinerU2.5-Pro / MinerU2.5 作为 document parsing 主干；
Qwen2.5-VL / Qwen3-VL 作为 image/table/page semantic enrichment；
Qwen/Qwen3 LLM 负责 parsed table 的描述和 summary；
GLiNER2 负责 NER；
Qwen3-Embedding 负责 embedding；
Zephyr 自己负责 chunker、DocTree、evidence、route、fallback、quality gate。
```

DeepSeek-OCR2 可以保留为：

```text id="ggdvgw"
future backend candidate:
  generative_ocr_candidate
  ocr_correction_candidate
  visual_text_compression_candidate
```

但不是第一阶段默认主干。

---

## 8.6 Provider Plane 的总体分层

Zephyr 的模型能力应拆成 10 类 provider。

```text id="a2hwol"
1. DocumentParserProvider
2. CanonicalOCRProvider
3. GenerativeOCRProvider
4. TableStructureProvider
5. TableToHTMLProvider
6. ImageDescriptionProvider
7. TableDescriptionProvider
8. NERProvider
9. EmbeddingProvider
10. RerankerProvider future
```

这些 provider 不应该互相越界。

错误设计：

```text id="xyx7cb"
一个 VLMProvider 负责 OCR、表格、NER、embedding、chunking、HTML、DocTree。
```

正确设计：

```text id="a3h1qu"
每类能力有自己的 provider interface、input/output schema、quality metric、fallback。
```

---

## 8.7 Provider 统一接口

所有 provider 应遵守统一基础接口。

```text id="b2zz6d"
ModelProvider:
  provider_id
  provider_kind
  model_id
  model_version
  runtime_profile
  dependency_profile
  policy_requirements
  healthcheck()
  describe_capability()
  run(request, context) -> response
```

### 8.7.1 ProviderProfile

```text id="vfnk21"
ProviderProfile:
  provider_id
  provider_kind
  model_id
  model_version
  license
  input_modalities
  output_schema
  max_input_size
  max_pages
  max_tokens
  requires_gpu
  requires_network
  requires_model_download
  memory_requirement
  latency_class
  cost_class
  maturity
```

### 8.7.2 ProviderRuntimePolicy

```text id="48dc7s"
ProviderRuntimePolicy:
  allow_network
  allow_model_download
  allow_gpu
  allow_remote_provider
  allow_sensitive_document
  allow_prompt_logging
  allow_raw_response_storage
  max_cost
  max_latency
  data_retention_policy
```

### 8.7.3 ProviderHealth

```text id="mqqhv9"
ProviderHealth:
  available
  dependency_ok
  model_asset_ok
  gpu_ok
  network_ok
  credential_ok
  version
  warnings
```

### 8.7.4 ProviderEvidence

```text id="5t2iiy"
ProviderEvidence:
  request_id
  provider_id
  model_id
  model_version
  input_refs
  output_ref
  latency_ms
  token_usage optional
  confidence optional
  warnings
  error
```

---

## 8.8 Provider 的全局禁令

所有模型 provider 必须遵守以下禁令。

```text id="4j7e3w"
1. Provider 不得直接写 PublicElementV1。
2. Provider 不得直接写 document.html / document.md。
3. Provider 不得绕过 DocTree / TableNode / ImageNode / NormalizedElement。
4. Provider raw response 默认 internal evidence。
5. Provider prompt 默认不进入 public output。
6. Provider 不得默认下载模型。
7. Provider 不得默认联网。
8. Provider 不得默认启用 GPU。
9. Provider 不得把 confidence 编造成事实。
10. Provider 不得在 field extraction 中补写原文不存在的值。
```

模型输出永远是：

```text id="tvnwv8"
candidate
```

不是：

```text id="w3zm2u"
truth
```

最终 truth 必须由：

```text id="bmpmxw"
schema validation
source evidence
quality gate
postprocess validation
human review optional
```

共同决定。

---

## 8.9 文档解析主干：MinerU2.5-Pro / MinerU2.5

### 8.9.1 定位

MinerU2.5-Pro / MinerU2.5 应作为 Zephyr 的第一文档解析主干候选：

```text id="dd224b"
DocumentParserProvider:
  provider_kind = document_parser
  preferred_backend = MinerU2.5-Pro / MinerU2.5
```

它负责的不是单纯 OCR，而是：

```text id="9vf3cs"
layout-aware document parsing
text recognition
table/formula/image candidate extraction
reading order candidate
document structure candidate
Markdown-like reconstruction candidate
```

### 8.9.2 为什么适合作为主干

它更贴近 Zephyr UNS 的目标：

```text id="qg2672"
document-like input
  -> layout
  -> text
  -> tables
  -> formulas/images
  -> structured output candidate
```

而不是只输出 plain OCR text。

### 8.9.3 Zephyr 接入方式

MinerU output 不能直接作为 Zephyr canonical output。

正确路径：

```text id="k6jfqs"
MinerU raw output
  -> MinerURawAdapter
  -> NormalizedElement[]
  -> TableNodeCandidate[]
  -> ImageNodeCandidate[]
  -> FormulaNodeCandidate[]
  -> LayoutBlock[]
  -> DocTreeCandidate
  -> ParserReport
  -> QualityReport
```

### 8.9.4 MinerU Provider Request

```text id="kk7vdy"
MinerUDocumentParseRequest:
  source_artifact_ref
  page_range
  output_mode
  need_tables
  need_formulas
  need_images
  need_markdown_candidate
  runtime_profile
  quality_target
```

### 8.9.5 MinerU Provider Response

```text id="nldjl4"
MinerUDocumentParseResponse:
  raw_layout
  raw_text_blocks
  raw_tables
  raw_formulas
  raw_images
  markdown_candidate
  page_metadata
  warnings
  confidence
```

### 8.9.6 MinerU 的边界

MinerU 适合作为文档解析主干，但它不能替代：

```text id="7bcza1"
Core contracts
Source acquisition
Route decision
Credential policy
Zephyr artifacts
PublicElement validation
DocTree final builder
HTML render policy
Ingest delivery
Quality benchmark authority
```

### 8.9.7 MinerU 的验收

必须有：

```text id="e4k3sj"
PDF text benchmark
scanned PDF benchmark
Chinese invoice benchmark
contract scan benchmark
table-heavy report benchmark
formula-heavy paper benchmark
layout-heavy PDF benchmark
HTML/Markdown render diff
DocTree hierarchy score
```

只有通过 Zephyr corpus，才能把 MinerU provider 从 candidate 升级为 default。

---

## 8.10 OCR canonical：PaddleOCR PP-OCRv5

### 8.10.1 定位

PaddleOCR PP-OCRv5 应作为 Zephyr 的 canonical OCR baseline。

```text id="flsq1p"
CanonicalOCRProvider:
  provider_kind = ocr
  preferred_backend = PaddleOCR PP-OCRv5
```

它负责：

```text id="o6xjyq"
text detection
text recognition
bbox
confidence
language support
OCR page result
```

### 8.10.2 为什么不让 MinerU 直接包办 OCR canonical

MinerU 可作为文档解析主干，但 canonical OCR baseline 应该单独存在。

原因：

```text id="7v2wyo"
1. OCR baseline 需要可单独评估 CER/WER。
2. OCR baseline 需要和 generative OCR / MinerU output 对照。
3. OCR baseline 是 VLM repair 的原始证据。
4. OCR baseline 更适合定位文本区域、数字、字段。
5. 传统 OCR 更容易做 exact-match 和 hallucination 控制。
```

### 8.10.3 PP-OCRv5 Request

```text id="4lzj7x"
CanonicalOCRRequest:
  page_image_ref
  language_hint
  orientation_policy
  detection_policy
  recognition_policy
  return_boxes
  return_confidence
```

### 8.10.4 PP-OCRv5 Response

```text id="v6qgct"
CanonicalOCRResponse:
  page_number
  text_units
  lines
  boxes
  confidences
  language
  warnings
  engine_info
```

### 8.10.5 输出映射

```text id="bzldlh"
CanonicalOCRResponse
  -> OCRPageResult
  -> OCRTextUnit
  -> Layout/ReadingOrder/Postprocess
```

### 8.10.6 验收指标

```text id="t3rtp7"
CER
WER
numeric exact match
field exact match
bbox IoU
low confidence rate
runtime latency
memory usage
```

---

## 8.11 Generative OCR：MinerU2.5-Pro 优先

### 8.11.1 定位

Generative OCR 不作为 baseline OCR，而作为高级文档重建候选。

```text id="8w2el5"
GenerativeOCRProvider:
  provider_kind = generative_ocr
  preferred_backend = MinerU2.5-Pro
```

### 8.11.2 适用场景

```text id="rdwmbd"
complex scanned PDF
table-heavy scanned report
formula-heavy page
layout-heavy page
OCR baseline low confidence
需要 Markdown/structure candidate 的页面
```

### 8.11.3 不适用场景

```text id="2v3gnk"
简单纯文本页
数字 exact-match 要求极高但未做校验
不允许模型/下载/GPU 的 local-only 场景
需要 deterministic-only 的测试路径
```

### 8.11.4 Generative OCR 输出原则

Generative OCR 输出不能直接作为 truth。

必须走：

```text id="1du90d"
Generative output
  -> schema parse
  -> source alignment
  -> OCR baseline comparison
  -> layout consistency check
  -> confidence estimation
  -> DocTree candidate
  -> quality gate
```

### 8.11.5 DeepSeek-OCR2 的位置

DeepSeek-OCR2 当前不进入第一选择矩阵。

保留为：

```text id="t2x6yy"
GenerativeOCRCandidateProvider:
  backend_id = deepseek_ocr2_candidate
  status = candidate
  default_enabled = false
```

启用前必须通过：

```text id="a616zs"
semantic perturbation benchmark
numeric field exact match benchmark
table structure benchmark
hallucination benchmark
latency/memory benchmark
```

---

## 8.12 Table to HTML：PP-StructureV3 / Docling / MinerU

### 8.12.1 定位

Table to HTML 不是简单字符串转换。它是从 table structure 生成可审计 HTML。

```text id="6oq5co"
TableToHTMLProvider:
  provider_kind = table_structure_or_render
  preferred_backends = [PP-StructureV3, Docling, MinerU]
```

### 8.12.2 三个候选的分工

#### PP-StructureV3

适合：

```text id="3mbqbp"
OCR/table structure pipeline
图片/扫描件中的表格结构识别
文档结构化解析配套
```

#### Docling

适合：

```text id="jd68ii"
PDF/Office conversion
layout + table structure
文档转换 pipeline
HTML/Markdown-oriented export
```

#### MinerU

适合：

```text id="m987jk"
复杂 PDF/table/formula/layout 统一解析
作为主干解析结果中的 table candidate source
```

### 8.12.3 Zephyr canonical table path

```text id="hgsr16"
Raw table output
  -> TableStructure
  -> TableNode
  -> tables.jsonl
  -> tables/<table_id>.html
```

禁止：

```text id="jiekfb"
raw OCR text -> direct HTML
raw model markdown table -> canonical table
```

### 8.12.4 TableToHTML Request

```text id="ga66dr"
TableToHTMLRequest:
  table_node_ref
  cell_grid
  merged_cells
  header_rows
  caption
  source_evidence_refs
  render_policy
```

### 8.12.5 TableToHTML Response

```text id="id0sns"
TableToHTMLResponse:
  html
  structural_warnings
  unsupported_features
  render_confidence
```

### 8.12.6 验收指标

```text id="b7fwye"
cell_precision
cell_recall
row_count_accuracy
column_count_accuracy
merged_cell_accuracy
header_detection_accuracy
HTML tree edit distance
numeric cell exact match
```

---

## 8.13 Image Description：Qwen2.5-VL / Qwen3-VL

### 8.13.1 定位

Image Description 是 enrichment，不是 base parser。

```text id="pmxnd2"
ImageDescriptionProvider:
  provider_kind = image_description
  preferred_backends = [Qwen2.5-VL, Qwen3-VL]
```

### 8.13.2 输入

```text id="ne2cjv"
ImageNodeCandidate
image crop
page context
caption candidate
surrounding text
task instruction
```

### 8.13.3 输出

```text id="twbb1a"
ImageDescriptionCandidate:
  image_id
  short_description
  detailed_description optional
  visual_entities
  uncertainty
  source_refs
```

### 8.13.4 适用场景

```text id="n1lu9b"
figures in reports
diagrams in papers
charts in slides
document screenshots
invoice seals/stamps/signatures
image-heavy docs
```

### 8.13.5 不适用场景

```text id="ijb847"
不需要图片语义的纯文本 RAG
隐私敏感图片且 policy 禁止 VLM
需要 deterministic-only 的 pipeline
```

### 8.13.6 输出边界

Image description 不能直接写 PublicElement truth。

正确路径：

```text id="6jtbve"
ImageDescriptionCandidate
  -> validation
  -> ImageNode enrichment
  -> evidence
  -> optional public alt_text
```

---

## 8.14 Table Description：parsed table + Qwen/Qwen3 LLM summary

### 8.14.1 定位

Table Description 不是 table extraction。它是对已解析表格的语义摘要。

```text id="l21gjm"
TableDescriptionProvider:
  provider_kind = table_description
  preferred_input = parsed TableNode
  preferred_model = Qwen/Qwen3 LLM summary
```

### 8.14.2 为什么不能直接让 VLM 看表格图片生成描述

直接图像描述表格的问题：

```text id="88tirr"
容易漏行漏列
容易编造数字
难以追踪 cell evidence
不能稳定生成 HTML/table structure
```

正确做法：

```text id="s84m45"
table image/PDF
  -> table structure extraction
  -> TableNode
  -> TableDescriptionProvider
  -> summary with cell references
```

### 8.14.3 输入

```text id="cecvic"
TableNode:
  caption
  headers
  rows
  cells
  page_span
  surrounding_text
  source_element_refs
```

### 8.14.4 输出

```text id="27z6l4"
TableDescription:
  table_id
  short_summary
  key_columns
  key_metrics
  row_group_summary
  caveats
  referenced_cells
  confidence
```

### 8.14.5 验收指标

```text id="wcm6ca"
factual consistency
numeric consistency
cell reference correctness
summary usefulness
hallucination rate
```

### 8.14.6 禁止项

```text id="w9asc4"
不允许 summary 改写原始表格数据。
不允许 summary 生成原表没有的数值。
不允许 summary 替代表格结构。
```

---

## 8.15 NER：GLiNER2

### 8.15.1 定位

NER 是 text/DocTree enrichment，不是 parser。

```text id="bmug46"
NERProvider:
  provider_kind = named_entity_recognition
  preferred_backend = GLiNER2
```

### 8.15.2 适用输入

```text id="k1t3te"
PublicElement text
DocTree paragraph
table cell text
email body
contract clauses
invoice fields
```

### 8.15.3 输出

```text id="2wp9vw"
EntityMention:
  entity_id
  entity_type
  text
  start_offset
  end_offset
  source_element_ref
  confidence
```

### 8.15.4 Entity schema

Zephyr 应支持 schema-driven NER：

```text id="gy9pv3"
person
organization
location
date
money
invoice_number
tax_id
contract_party
email
phone
address
product
policy_name
custom_entity
```

### 8.15.5 为什么 GLiNER2 适合第一选择

GLiNER2 的价值在于：

```text id="p61qce"
轻量
schema-driven
适合多任务 IE/NER
比大 LLM 低成本
适合做 local/operator enrichment
```

### 8.15.6 NER 与 extraction 的边界

NER 只识别 span。

字段抽取还需要：

```text id="u8r7br"
field schema
context relation
table relation
normalization
validation
```

例如：

```text id="36zr8a"
NER 找到金额 span；
InvoiceExtractor 判断哪个金额是 total_amount。
```

---

## 8.16 Embedder：Qwen3-Embedding

### 8.16.1 定位

Embedding 是 retrieval/chunk plane 的 provider，不是 parser。

```text id="vp42lt"
EmbeddingProvider:
  provider_kind = text_embedding
  preferred_backend = Qwen3-Embedding
```

### 8.16.2 输入

```text id="j33kao"
ChunkV1
PublicElement text
DocTree section text
record projection text
table description
image description
```

### 8.16.3 输出

```text id="8jhu6i"
EmbeddingResult:
  embedding_id
  source_ref
  vector
  dimension
  model_id
  normalization
  metadata
```

### 8.16.4 为什么适合

Qwen3-Embedding 适合作为第一选择，因为：

```text id="c5wkjd"
多语言能力强
适合中英混合文档
可用于 RAG 检索
有不同规模可做效率/效果权衡
```

### 8.16.5 注意事项

Embedding 不能直接证明 RAG 效果。

必须评估：

```text id="zw2c3u"
retrieval recall
MRR/NDCG
chunk noise sensitivity
table retrieval
cross-lingual retrieval
query prompting robustness
```

### 8.16.6 Embedding 与 vector runtime 边界

Embedding 输出 vector。

Vector DB 写入属于 destination/vector plane。

```text id="obeh1c"
EmbeddingProvider != vector database runtime
```

---

## 8.17 Chunker：Zephyr rule-based + layout-aware

### 8.17.1 定位

Chunker 应由 Zephyr 自己主导，不应外包给 VLM。

```text id="5hvu9b"
Chunker:
  Zephyr rule-based
  + layout-aware
  + DocTree-aware
```

### 8.17.2 为什么 chunker 不能完全交给模型

Chunking 是系统行为，需要：

```text id="s4gl6r"
determinism
reproducibility
citation traceability
source refs
page refs
table refs
token budget
stable chunk_id
```

模型生成 chunk 容易导致：

```text id="vo4xuz"
不稳定
不可复现
引用漂移
chunk_id 不稳定
表格/图片 refs 丢失
```

### 8.17.3 Chunk 输入

```text id="ykkvyv"
DocTree
PublicElement
TableNode
ImageDescription
TableDescription
OCR/Layout refs
```

### 8.17.4 Chunk 策略

```text id="94343b"
by_title
by_section
by_page
by_paragraph
by_table
by_slide
by_email_thread
layout_aware
semantic_boundary_aware
token_budget_aware
```

### 8.17.5 Chunk 输出

```text id="3uybkb"
ChunkV1:
  chunk_id
  text
  source_element_refs
  page_span
  section_path
  table_refs
  image_refs
  token_count
  metadata
```

---

## 8.18 DocumentParserProvider：完整接口

### 8.18.1 Request

```text id="6p9tyk"
DocumentParseRequest:
  request_id
  source_artifact_ref
  document_type
  page_range
  parse_mode
  need_layout
  need_tables
  need_images
  need_formulas
  need_markdown_candidate
  need_html_candidate
  quality_target
  runtime_profile
```

### 8.18.2 Response

```text id="18rm2r"
DocumentParseResponse:
  provider_id
  model_id
  raw_blocks
  raw_layout
  raw_tables
  raw_images
  raw_formulas
  markdown_candidate
  html_candidate optional
  warnings
  confidence
  raw_output_ref
```

### 8.18.3 Adapter

```text id="dl4w3u"
DocumentParseResponse
  -> NormalizedElement[]
  -> TableNodeCandidate[]
  -> ImageNodeCandidate[]
  -> FormulaNodeCandidate[]
  -> LayoutBlock[]
  -> DocTreeCandidate
```

---

## 8.19 CanonicalOCRProvider：完整接口

### 8.19.1 Request

```text id="e7vixx"
OCRRequest:
  page_image_ref
  language_hint
  detect_orientation
  detect_text_boxes
  recognize_text
  return_confidence
  return_polygons
```

### 8.19.2 Response

```text id="1olpgq"
OCRResponse:
  page_number
  text_units
  lines
  boxes
  polygons
  confidences
  language
  engine_info
  warnings
```

### 8.19.3 Mapping

```text id="m2b2x0"
OCRResponse
  -> OCRPageResult
  -> Layout/ReadingOrder
  -> NormalizedElement
```

---

## 8.20 GenerativeOCRProvider：完整接口

### 8.20.1 Request

```text id="0l7959"
GenerativeOCRRequest:
  page_image_ref
  OCR_baseline_ref optional
  layout_ref optional
  target_output_schema
  allowed_generation_scope
  hallucination_policy
```

### 8.20.2 Response

```text id="75vjfk"
GenerativeOCRResponse:
  generated_text
  generated_structure
  alignments
  uncertainty
  warnings
  raw_response_ref
```

### 8.20.3 Validation

```text id="h3b7t0"
must align with image/OCR evidence
must pass field exact checks where applicable
must not invent absent values
```

---

## 8.21 ImageDescriptionProvider：完整接口

### 8.21.1 Request

```text id="3vk40p"
ImageDescriptionRequest:
  image_ref
  page_context
  caption_candidate
  surrounding_text
  description_level
```

### 8.21.2 Response

```text id="qd37cc"
ImageDescriptionResponse:
  short_description
  detailed_description
  visual_entities
  uncertainty
  warnings
```

### 8.21.3 Mapping

```text id="kl9cs9"
ImageDescriptionResponse
  -> ImageNode.alt_text
  -> ImageNode.description
  -> Evidence
```

---

## 8.22 TableDescriptionProvider：完整接口

### 8.22.1 Request

```text id="3fwpc5"
TableDescriptionRequest:
  table_node_ref
  table_html_ref
  surrounding_text
  summary_policy
  numeric_strictness
```

### 8.22.2 Response

```text id="ew51al"
TableDescriptionResponse:
  short_summary
  key_columns
  key_metrics
  caveats
  referenced_cells
  confidence
```

### 8.22.3 Numeric strictness

For tables:

```text id="ks7v5o"
Never generate numeric claims without cell references.
```

---

## 8.23 NERProvider：完整接口

### 8.23.1 Request

```text id="fzyxux"
NERRequest:
  text
  source_element_ref
  entity_schema
  language_hint
```

### 8.23.2 Response

```text id="7jsd72"
NERResponse:
  entities:
    entity_type
    text
    span
    confidence
```

### 8.23.3 Mapping

```text id="qe6guj"
NERResponse
  -> EntityMention
  -> Evidence
  -> Extractor input
```

---

## 8.24 EmbeddingProvider：完整接口

### 8.24.1 Request

```text id="ntds9e"
EmbeddingRequest:
  texts
  source_refs
  embedding_model
  dimension_policy
  normalize
```

### 8.24.2 Response

```text id="gdymln"
EmbeddingResponse:
  embeddings
  model_id
  dimension
  token_count
  warnings
```

### 8.24.3 Mapping

```text id="t56nf2"
EmbeddingResponse
  -> ChunkV1.embedding
  -> embeddings.jsonl
  -> vector_payload.jsonl
```

---

## 8.25 Model Provider Registry

Zephyr should maintain a provider registry.

```text id="fz3btq"
ProviderRegistryEntry:
  provider_id
  provider_kind
  recommended_model
  alternatives
  runtime_profile
  dependency_profile
  maturity
  quality_benchmark_status
  default_enabled
  policy_requirements
  forbidden_overclaims
```

### 8.25.1 Recommended registry draft

```text id="1gox7f"
document_parser:
  primary = MinerU2.5-Pro
  fallback = MinerU2.5
  alternatives = Docling / PP-StructureV3 / local unstructured for lower target

canonical_ocr:
  primary = PaddleOCR PP-OCRv5
  fallback = Tesseract-like local baseline

generative_ocr:
  primary = MinerU2.5-Pro
  candidate = DeepSeek-OCR2 disabled by default

table_to_html:
  primary = PP-StructureV3
  fallback = Docling
  alternative = MinerU table output

image_description:
  primary = Qwen3-VL
  fallback = Qwen2.5-VL

table_description:
  primary = parsed table + Qwen3 LLM summary
  fallback = deterministic table metadata summary

ner:
  primary = GLiNER2
  fallback = rule-based patterns for high-precision limited fields

embedding:
  primary = Qwen3-Embedding
  fallback = deterministic local embedding for tests

chunker:
  primary = Zephyr rule-based + layout-aware
  fallback = by-title / by-page / by-character
```

---

## 8.26 Provider Gating

Provider 使用必须经过 gate。

### 8.26.1 Gate inputs

```text id="23pgm4"
RouteDecision
ProviderPolicy
RuntimeProfile
CapabilityRegistry
ProviderHealth
QualityRequirement
CostBudget
SecurityPolicy
```

### 8.26.2 Gate decision

```text id="wfs9g3"
ProviderGateDecision:
  allowed
  provider_id
  reason
  denied_reason
  required_dependencies
  required_runtime
  expected_artifacts
```

### 8.26.3 Deny reasons

```text id="q2zq7t"
policy_denied
provider_unavailable
dependency_missing
model_not_downloaded
download_forbidden
network_forbidden
gpu_required_but_unavailable
quality_not_benchmarked
cost_exceeds_budget
sensitive_data_forbidden
```

### 8.26.4 No-download default

All local model providers default to:

```text id="bjsnvl"
allow_model_download = false
```

Model assets must be explicit.

### 8.26.5 No-network default

All remote providers default to disabled unless route policy allows.

---

## 8.27 Raw Provider Output Isolation

Raw provider output must be internal.

```text id="ewe5yx"
provider_raw/
  mineru_raw.json
  paddleocr_raw.json
  qwen_vl_raw.json
  gliner_raw.json
```

Public output receives only:

```text id="8fk4d5"
validated mapped fields
public-safe summary
evidence refs
confidence
warnings
```

Forbidden:

```text id="jkb6nu"
raw model response in PublicElement metadata
raw prompt in public artifact
raw table summary as table truth
```

---

## 8.28 Provider Quality Benchmarks

Each provider family has its own metrics.

### 8.28.1 Document parser

```text id="m1akgk"
element F1
layout IoU
reading order score
table cell F1
formula accuracy
DocTree hierarchy score
Markdown/HTML structural diff
```

### 8.28.2 Canonical OCR

```text id="bbltgt"
CER
WER
numeric exact match
field exact match
bbox IoU
low-confidence rate
```

### 8.28.3 Generative OCR

```text id="o909ij"
CER/WER compared to ground truth
field exact match
hallucination rate
semantic perturbation robustness
alignment score
```

### 8.28.4 Table to HTML

```text id="xzsgx3"
row/column count accuracy
cell F1
merged cell accuracy
HTML tree edit distance
numeric cell exact match
```

### 8.28.5 Image description

```text id="bl3hnu"
caption relevance
visual entity precision
hallucination rate
human review score
```

### 8.28.6 Table description

```text id="pyf0ez"
factual consistency
numeric consistency
referenced cell correctness
summary usefulness
hallucination rate
```

### 8.28.7 NER

```text id="nzr1ib"
span precision
span recall
span F1
entity type accuracy
PII recall
false positive rate
```

### 8.28.8 Embedding

```text id="hdh9yt"
retrieval recall
MRR
NDCG
cross-lingual retrieval
table retrieval
query noise robustness
```

### 8.28.9 Chunker

```text id="g6cny8"
chunk boundary accuracy
retrieval recall
citation traceability
token budget adherence
section coherence
table preservation
```

---

## 8.29 Precision Upgrade Path Toward MinerU-like Quality

Zephyr should improve precision through staged system upgrades.

### 8.29.1 Stage 0：Deterministic baseline

```text id="mpptdk"
safe text
basic markdown
rule-based chunker
deterministic embedding for tests
```

Purpose:

```text id="dceuru"
建立稳定 contract/artifact/evidence pipeline。
```

### 8.29.2 Stage 1：Canonical OCR baseline

```text id="fpbomg"
PaddleOCR PP-OCRv5
OCRPageResult
bbox/confidence
CER/WER corpus
```

Purpose:

```text id="yohh84"
建立 OCR 可测量基础。
```

### 8.29.3 Stage 2：Document parser mainline

```text id="8b4kj3"
MinerU2.5 / MinerU2.5-Pro
NormalizedElement mapping
TableNode/ImageNode/LayoutBlock mapping
ParserReport
```

Purpose:

```text id="q9vnkf"
建立 layout-aware document parsing 主干。
```

### 8.29.4 Stage 3：Table structure and HTML

```text id="ukpoo9"
PP-StructureV3 / Docling / MinerU
TableNode
tables.jsonl
table.html
HTML structural diff benchmark
```

Purpose:

```text id="2iuwmi"
提升表格保真和可审计性。
```

### 8.29.5 Stage 4：DocTree and postprocess

```text id="ls8pok"
Title hierarchy
paragraph recovery
cross-page table repair
image/caption binding
reading order correction
```

Purpose:

```text id="3ipw5j"
从 page-level parsing 进入 document-level structure。
```

### 8.29.6 Stage 5：VLM enrichment

```text id="k8q1mg"
Qwen3-VL / Qwen2.5-VL
image description
layout semantic repair
OCR/table repair candidate
```

Purpose:

```text id="l53ly9"
补足视觉语义，但不替代 canonical evidence。
```

### 8.29.7 Stage 6：Semantic extraction

```text id="3cqd79"
GLiNER2 NER
Qwen/Qwen3 table description
field extraction
entity/relation extraction
```

Purpose:

```text id="fqlaxe"
从文档结构进入业务信息抽取。
```

### 8.29.8 Stage 7：Retrieval quality

```text id="cu1r5p"
Zephyr layout-aware chunker
Qwen3-Embedding
reranker future
retrieval benchmark
```

Purpose:

```text id="vvhiza"
将解析质量转化为 RAG 检索质量。
```

---

## 8.30 DeepSeek-OCR2 保留但禁用的设计

DeepSeek-OCR2 不进入第一矩阵，但可以建 disabled provider entry。

```text id="7jpb0f"
ProviderRegistryEntry:
  provider_id = deepseek_ocr2_candidate
  provider_kind = generative_ocr
  default_enabled = false
  status = candidate
  reason = heavy_not_first_choice
```

### 8.30.1 未来启用条件

```text id="zbwo16"
1. 小样本 Zephyr corpus 对比超过 PP-OCRv5 + MinerU2.5-Pro。
2. 数字/金额/日期 field exact match 不低于 baseline。
3. hallucination rate 可控。
4. 表格结构不弱于 PP-StructureV3/MinerU table output。
5. 运行成本可接受。
6. 可被 no-download/no-network policy 管控。
7. raw output 可稳定映射到 Zephyr contracts。
```

### 8.30.2 启用方式

只能作为：

```text id="uukbh9"
experimental backend
manual benchmark profile
repair candidate
not default production route
```

---

## 8.31 Provider 与 UNS Runtime 的接口

UNS Runtime 不直接依赖具体模型包，而依赖 provider interfaces。

Correct:

```text id="f1m2wh"
UNS parser strategy
  -> ProviderRegistry
  -> ProviderGate
  -> ProviderInterface
  -> raw provider response
  -> Adapter
  -> Zephyr normalized output
```

Incorrect:

```text id="3uyz60"
uns_stream.partition.pdf imports MinerU directly everywhere
uns_stream.ocr imports Qwen3-VL directly
ingest imports PaddleOCR directly
core imports model runtime
```

Provider-specific code 应在：

```text id="3feqwf"
zephyr_vlm/providers/
uns_stream/providers/
or separate zephyr-models package future
```

但必须通过 public interface 接入。

---

## 8.32 Provider 与 Core 的接口

Core defines:

```text id="0w3rgg"
ProviderProfile
ProviderPolicy
ProviderGateDecision
ModelCard
ModelAssetPolicy
OCRPageResult
VLMObservation
NERResult
EmbeddingResult
```

Core must not:

```text id="dosn6r"
load model
download weights
call provider
perform inference
```

---

## 8.33 Provider 与 Ingest 的接口

Ingest should only see:

```text id="myjsyp"
artifacts
provider evidence
runtime status
warnings
usage metrics
```

Ingest should not:

```text id="nqwfq9"
choose model
load model
call Qwen/MinerU/PaddleOCR directly
parse raw provider response
```

Route + UNS runtime select and run providers. Ingest orchestrates execution/artifacts/delivery.

---

## 8.34 Provider Evidence Artifacts

Each provider call should produce evidence.

```text id="361f6t"
provider_report.json
provider_raw_response.json internal
provider_request_summary.json internal/sanitized
provider_usage.json
provider_quality_signals.json
```

### 8.34.1 ProviderReport

```text id="5t8i4x"
ProviderReport:
  provider_id
  provider_kind
  model_id
  model_version
  request_id
  input_artifact_refs
  output_artifact_refs
  latency_ms
  memory_usage optional
  token_usage optional
  warnings
  errors
  quality_signals
```

### 8.34.2 Visibility

```text id="k7k56q"
raw response: internal
prompt: internal or disabled
summary: public-safe optional
mapped output: public if validated
```

---

## 8.35 Provider Runtime Profiles

### 8.35.1 local_cpu

```text id="fo3v7l"
PaddleOCR CPU
GLiNER2 CPU
Qwen3-Embedding small CPU maybe
rule-based chunker
```

### 8.35.2 local_gpu

```text id="tvzbxk"
MinerU2.5-Pro
Qwen3-VL
larger embedding/reranker
generative OCR
```

### 8.35.3 remote_api

```text id="ksgpu6"
remote Qwen/Qwen3
remote VLM
remote embedding
cloud OCR
```

### 8.35.4 benchmark_profile

```text id="fbb02z"
fixed input corpus
fixed model versions
fixed environment
fixed thresholds
```

### 8.35.5 production_profile

Requires:

```text id="ua0iz9"
observability
timeouts
resource limits
fallback
security
quality gates
artifact policy
```

---

## 8.36 Provider Failure Taxonomy

Failures:

```text id="9f0coz"
provider_unavailable
model_not_found
model_download_forbidden
gpu_unavailable
network_forbidden
credential_missing
timeout
out_of_memory
schema_invalid
raw_output_unparseable
quality_below_threshold
hallucination_detected
policy_denied
```

Each failure must include:

```text id="gb9mhv"
provider_id
model_id
request_id
retryable
fallback_available
public_message
operator_detail
evidence_ref
```

---

## 8.37 Provider Fallback Strategy

### 8.37.1 Document parser fallback

```text id="l06s1l"
MinerU2.5-Pro unavailable
  -> MinerU2.5
  -> Docling/PP-StructureV3 for layout/table if suitable
  -> Unstructured backend
  -> safe text fallback if quality target allows
```

### 8.37.2 OCR fallback

```text id="l7xf1n"
PP-OCRv5 unavailable
  -> Tesseract-like baseline
  -> unsupported if OCR required and no fallback
```

### 8.37.3 Generative OCR fallback

```text id="x97ltn"
MinerU2.5-Pro generative route unavailable
  -> canonical OCR + postprocess
  -> VLM repair if allowed
  -> manual review flag
```

### 8.37.4 Table to HTML fallback

```text id="tio4ev"
PP-StructureV3 fails
  -> Docling
  -> MinerU table candidate
  -> raw table text + low-confidence warning
```

### 8.37.5 Image description fallback

```text id="jt38tf"
Qwen3-VL unavailable
  -> Qwen2.5-VL
  -> source caption/alt text
  -> no description, image ref only
```

### 8.37.6 NER fallback

```text id="e9mzqu"
GLiNER2 unavailable
  -> rule-based high-precision limited patterns
  -> no NER
```

### 8.37.7 Embedding fallback

```text id="k14vq6"
Qwen3-Embedding unavailable
  -> deterministic test embedding
  -> no vector payload
```

---

## 8.38 Provider Security

### 8.38.1 Sensitive document routing

For sensitive docs:

```text id="5973ik"
remote provider disabled by default
raw provider response internal
prompt logging disabled
data retention controlled
```

### 8.38.2 Credential handling

Providers must receive only credential material from secret store at runtime.

Artifacts store only CredentialRef.

### 8.38.3 Prompt safety

Prompts should not include:

```text id="rtn6p0"
raw secrets
credential values
unredacted PII unless policy allows
internal absolute paths
```

### 8.38.4 Model license

Every local model must have:

```text id="gz9uwk"
license
usage constraints
commercial/non-commercial status
redistribution rule
download source
hash
```

---

## 8.39 Provider Observability

Events:

```text id="fl8qg7"
provider_gate_checked
provider_request_started
provider_request_completed
provider_request_failed
provider_output_mapped
provider_quality_measured
provider_fallback_used
```

Metrics:

```text id="26ycj7"
provider_calls_total
provider_latency_ms
provider_failures_total
provider_fallback_total
provider_quality_pass_total
provider_quality_fail_total
model_memory_usage
gpu_usage optional
```

---

## 8.40 Provider Test Matrix

### 8.40.1 Interface tests

```text id="8yizxq"
request schema
response schema
adapter mapping
failure classification
policy gate
```

### 8.40.2 Mock provider tests

```text id="jpu1cl"
fake MinerU output
fake PaddleOCR output
fake Qwen-VL output
fake GLiNER output
fake embedding output
```

### 8.40.3 Golden mapping tests

```text id="c0t8zx"
provider raw output
  -> expected NormalizedElement / TableNode / ImageNode / EntityMention / EmbeddingResult
```

### 8.40.4 Quality benchmark tests

```text id="ikjy5w"
OCR corpus
table corpus
layout corpus
image description corpus
NER corpus
retrieval corpus
```

### 8.40.5 Policy tests

```text id="2psrad"
no-network
no-download
no-GPU
no-remote-provider
sensitive-doc-block
production-safe-required
```

---

## 8.41 Provider Readiness Levels

Each provider has readiness.

```text id="q03qsa"
L0 not_present
L1 contract_only
L2 adapter_exists
L3 mock_provider_proven
L4 local_runtime_proven
L5 golden_mapping_proven
L6 quality_benchmark_proven
L7 operator_supported
L8 production_candidate
L9 production_supported
```

Example:

```text id="46mjxw"
MinerU2.5-Pro:
  L1 if only selected in blueprint
  L2 if adapter exists
  L3 if mock outputs map
  L4 if local runtime works
  L6 if benchmark passes
```

No provider may skip readiness levels.

---

## 8.42 Recommended First-Choice Matrix with Boundaries

### 8.42.1 Document parsing mainline

```text id="82c2jg"
Primary:
  MinerU2.5-Pro

Fallback:
  MinerU2.5

Boundary:
  must map output to Zephyr NormalizedElement / TableNode / DocTreeCandidate.
  not allowed to directly replace Zephyr contracts.
```

### 8.42.2 OCR canonical

```text id="hmguu0"
Primary:
  PaddleOCR PP-OCRv5

Fallback:
  Tesseract-like baseline

Boundary:
  OCR baseline produces OCRPageResult, not final document.
```

### 8.42.3 Generative OCR

```text id="tdtnma"
Primary:
  MinerU2.5-Pro

Disabled candidate:
  DeepSeek-OCR2

Boundary:
  generative output is candidate, not truth.
```

### 8.42.4 Table to HTML

```text id="cgg95h"
Primary:
  PP-StructureV3

Fallback:
  Docling

Alternative:
  MinerU table output

Boundary:
  table.html rendered from TableNode.
```

### 8.42.5 Image Description

```text id="qs18h0"
Primary:
  Qwen3-VL

Fallback:
  Qwen2.5-VL

Boundary:
  image description enriches ImageNode.
```

### 8.42.6 Table Description

```text id="yjo3zs"
Primary:
  parsed table + Qwen/Qwen3 LLM summary

Fallback:
  deterministic metadata summary

Boundary:
  summary cannot invent numbers.
```

### 8.42.7 NER

```text id="h1f4au"
Primary:
  GLiNER2

Fallback:
  rule-based patterns

Boundary:
  NER identifies spans; field extraction is separate.
```

### 8.42.8 Embedder

```text id="vx6ij6"
Primary:
  Qwen3-Embedding

Fallback:
  deterministic embedding for tests

Boundary:
  embedding provider != vector DB runtime.
```

### 8.42.9 Chunker

```text id="9qs1dq"
Primary:
  Zephyr rule-based + layout-aware

Fallback:
  by-title / by-page / by-character

Boundary:
  chunking is deterministic system behavior, not VLM behavior.
```

---

## 8.43 Part 08 验收标准

VLM / Model Provider Plane reaches ideal baseline when:

```text id="x84dmq"
1. ProviderRegistry exists.
2. Each provider has provider_kind.
3. MinerU2.5-Pro / MinerU2.5 are modeled as DocumentParserProvider.
4. PP-OCRv5 is modeled as CanonicalOCRProvider.
5. MinerU2.5-Pro is modeled as GenerativeOCRProvider.
6. DeepSeek-OCR2 is modeled only as disabled candidate.
7. PP-StructureV3 / Docling / MinerU are modeled as TableToHTML/TableStructure backends.
8. Qwen2.5-VL / Qwen3-VL are modeled as ImageDescription/VLM enrichment providers.
9. Qwen/Qwen3 LLM is modeled as TableDescription provider over parsed table, not raw table image truth.
10. GLiNER2 is modeled as NER provider.
11. Qwen3-Embedding is modeled as EmbeddingProvider.
12. Chunker remains Zephyr rule-based + layout-aware.
13. no-download/no-network/no-GPU gates exist.
14. provider raw outputs are internal evidence.
15. provider output adapters exist.
16. quality benchmark per provider family exists.
17. fallback per provider exists.
18. production readiness is separate.
19. model license/resource/security policy exists.
20. provider cannot directly write PublicElement/DocTree/HTML.
```

---

## 8.44 Part 08 结论

Zephyr 的 VLM / Model Provider Plane 不能再写成抽象“未来接 VLM”。它必须是一个分层模型系统：

```text id="wlp7zy"
MinerU2.5-Pro / MinerU2.5:
  文档解析主干

PaddleOCR PP-OCRv5:
  canonical OCR baseline

MinerU2.5-Pro:
  generative OCR candidate

PP-StructureV3 / Docling / MinerU:
  table structure / table to HTML

Qwen2.5-VL / Qwen3-VL:
  image description / visual enrichment

parsed table + Qwen/Qwen3:
  table description

GLiNER2:
  NER

Qwen3-Embedding:
  embedding

Zephyr:
  chunker、route、contracts、DocTree、evidence、quality gate、fallback、production discipline
```

最重要的原则：

```text id="kca8qq"
模型不是内核。
模型是 provider。
Provider 输出不是 truth。
Zephyr contracts + evidence + validation + postprocess + quality gate 才决定最终输出。
```

放弃 DeepSeek-OCR2 作为当前第一选择是合理的。它可以保留为未来 generative OCR candidate，但不能作为当前 UNS/VLM 主干。

Zephyr 的精度升级路线应该是：

```text id="iv8zol"
PaddleOCR PP-OCRv5 canonical OCR
  + MinerU2.5-Pro / MinerU2.5 document parser
  + PP-StructureV3 / Docling table structure
  + Zephyr postprocess / DocTree
  + Qwen3-VL enrichment
  + GLiNER2 extraction
  + Qwen3-Embedding retrieval
  + quality benchmark
```

而不是：

```text id="0h4q3h"
一个大 OCR/VLM 模型包打天下。
```

[Part 08 完]
下一批：Part 09 — Post-processing / DocTree Plane：接近 MinerU 的关键层
