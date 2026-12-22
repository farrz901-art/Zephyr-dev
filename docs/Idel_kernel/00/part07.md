# Zephyr Ideal Kernel Blueprint v1 — Part 07

# OCR / Layout Plane：OCR 升级、版面、表格、阅读顺序

## 7.1 本批范围

本批定义 Zephyr 理想内核中的 **OCR / Layout Plane**。

OCR / Layout Plane 是 UNS Document Runtime 的高精度视觉文档基础层。它负责处理 scanned PDF、图片文档、复杂 PDF 页面、低质量截图、表格图像、票据、合同扫描件、发票、报告、论文等需要视觉理解的输入。

本批回答：

1. OCR / Layout Plane 在 Zephyr 中的准确职责。
2. OCR、Layout、Table Detection、Reading Order、Table Reconstruction、Post-processing、VLM 的边界。
3. 为什么 OCR 升级不是“换一个 OCR 模型”。
4. 如何把 OCR 从普通文字识别升级为 MinerU-like 高质量文档解析基础。
5. DeepSeek-OCR-like、PaddleOCR-like、Tesseract-like、MinerU-like backend 在 Zephyr 中应处于什么位置。
6. 如何设计 OCR pipeline、layout pipeline、table pipeline、reading-order pipeline。
7. 如何把 OCR/Layout 结果映射到 PublicElementV1、DocTree、TableNode、ImageNode、Evidence。
8. 如何定义 CER、WER、bbox IoU、table cell F1、reading order score、layout accuracy、field exact match 等质量指标。
9. 如何避免当前 OCR seam 被误称为 OCR quality。
10. 如何让 Zephyr 最终接近 MinerU-like 高精度文档解析，而不是陷入“模型调用即完成”的假象。

本批不展开：

* VLM provider、DeepSeek-OCR / MinerU2.5 / Qwen-VL / InternVL 等具体选型细节。这在 Part 08。
* Post-processing / DocTree reconstruction 细节。这在 Part 09。
* HTML / Markdown / review.html 渲染细节。这在 Part 10。
* Chunk / embedding / vector 细节。这在后续 Part。
* Ingest worker / queue / delivery 细节。这在 Part 12 / 13。

---

## 7.2 OCR / Layout Plane 的一句话定义

OCR / Layout Plane 是：

```text id="1e20tk"
Zephyr 中负责从图像化文档页面中提取文字、位置、版面、表格、图片区域、阅读顺序和置信度证据的视觉文档基础层。
```

它的输出不是最终文档，而是：

```text id="pz5b30"
OCR blocks
Layout blocks
Table candidates
Image regions
Reading order
Bounding boxes
Confidence signals
Page-level evidence
```

这些结果必须再经过：

```text id="lqstps"
Normalization
Post-processing
DocTree construction
PublicElement mapping
Quality gate
Derived export rendering
```

才能成为稳定的 Zephyr 文档输出。

---

## 7.3 OCR / Layout Plane 不是什么

### 7.3.1 OCR 不是完整文档解析

OCR 只解决：

```text id="lzrv7i"
图片上有什么文字？
文字在哪里？
置信度多少？
行块如何排列？
```

OCR 不直接解决：

```text id="n6wr69"
标题层级
章节结构
表格跨页延续
图文关系
合同条款结构
发票字段语义
论文引用结构
HTML / Markdown 输出
RAG chunk tree
```

这些属于 Layout + Table + Post-processing + DocTree + Extraction 层。

### 7.3.2 Layout 不是 OCR

Layout 解决的是：

```text id="g0vljt"
页面上有哪些区域？
这些区域是什么类型？
阅读顺序是什么？
表格/图片/标题/段落在哪里？
```

OCR 解决的是：

```text id="lhmabx"
每个文字块的字符内容是什么？
```

两者必须协作，但不能混为一谈。

### 7.3.3 Table Detection 不是 Table Reconstruction

Table Detection 只判断：

```text id="3z03nr"
哪里有表格？
表格 bbox 是什么？
```

Table Reconstruction 还要判断：

```text id="ev0p6g"
行列结构
单元格
表头
合并单元格
跨页延续
cell text
HTML structure
```

### 7.3.4 Reading Order 不是文件顺序

PDF 或图片页面中的文字物理顺序不一定是阅读顺序。

Reading Order 要解决：

```text id="cgg4nf"
多栏文档
页眉页脚
侧边栏
脚注
图注
跨页段落
表格前后关系
```

### 7.3.5 Generative OCR 不是最终答案

Generative OCR 可以生成文本或结构候选，但不能直接作为 canonical output。

它必须经过：

```text id="vfbc60"
schema validation
evidence mapping
hallucination checks
confidence checks
post-processing
quality gate
```

### 7.3.6 MinerU-like 不是单一 OCR backend

MinerU-like 目标代表的是一整套：

```text id="cvwgy1"
layout model
OCR model
table model
formula/image handling
preprocessing
postprocessing
Markdown/HTML reconstruction
quality rules
```

所以 Zephyr 不能把“接一个 OCR 模型”误认为“接近 MinerU”。

---

## 7.4 当前 Zephyr OCR 地基与理想目标的分离

当前源码地基可以说明：

```text id="tci9yg"
1. UNS 中存在 OCR seam。
2. 存在 OCR agent 概念。
3. 存在 PaddleOCR runtime helper。
4. 存在 PaddleOCR language mapping。
5. 存在 image preflight。
6. 存在部分 image / PDF wrapper 地基。
```

当前不能说明：

```text id="wmeby9"
1. OCR backend 可稳定运行。
2. PaddleOCR 已在目标环境稳定工作。
3. DeepSeek-OCR 或 DeepSeek-OCR-2 已接入。
4. MinerU2.5 或 MinerU-like backend 已接入。
5. OCR 精度已达到阈值。
6. 表格结构恢复已达标。
7. 阅读顺序已达标。
8. scanned PDF 已可靠解析。
9. image document 已可靠解析。
10. OCR 输出已稳定映射到 DocTree / HTML / Markdown。
```

理想目标是：

```text id="xwlc8w"
把当前 OCR seam 升级成可测试、可切换、可度量、可回退、可进入 DocTree 的 OCR/Layout 子系统。
```

---

## 7.5 OCR / Layout Plane 的分层架构

理想 OCR / Layout Plane 应拆为 12 个子层。

```text id="ctv52g"
1. Page Materialization
2. Image Preflight
3. Image Preprocessing
4. OCR Text Detection
5. OCR Text Recognition
6. Layout Detection
7. Reading Order Reconstruction
8. Table Detection
9. Table Structure Reconstruction
10. Image/Figure Region Detection
11. Confidence Aggregation
12. OCR/Layout Normalization and Evidence
```

完整路径：

```text id="ekqo68"
PDF page / image source
  -> page image materialization
  -> preflight
  -> preprocessing
  -> OCR detection/recognition
  -> layout detection
  -> reading order
  -> table detection/reconstruction
  -> figure/image region detection
  -> confidence aggregation
  -> normalized OCR/Layout blocks
  -> postprocess / DocTree / PublicElement / TableNode / ImageNode
```

---

## 7.6 Page Materialization

OCR/Layout Plane 的第一步是把输入变成可处理的页面图像或图像区域。

### 7.6.1 输入

```text id="pq7k8n"
scanned PDF
mixed PDF
image file
PDF page crop
embedded image
screenshot
photo document
```

### 7.6.2 输出

```text id="rvr7c8"
PageImageArtifact:
  page_number
  image_uri
  width
  height
  dpi
  color_mode
  source_artifact_ref
  sha256
```

### 7.6.3 PDF page rendering

对 PDF，需要 page renderer：

```text id="13gfqy"
PDF page
  -> image at target DPI
```

DPI policy：

```text id="yv30sj"
low_cost: 150 DPI
default_ocr: 200-300 DPI
high_quality_table/form: 300+ DPI
```

注意：

```text id="13u3q6"
DPI 越高不一定越好。
高 DPI 会增加显存、内存、延迟和模型输入尺寸。
```

### 7.6.4 Mixed PDF page-level materialization

Mixed PDF 不应整本统一 OCR。

应做：

```text id="drm68a"
digital text page -> text/layout path
scanned page -> OCR path
image-heavy page -> OCR/Layout/VLM candidate
```

Page-level route evidence 必须记录。

---

## 7.7 Image Preflight

Image Preflight 是 OCR 之前的轻量检查。

### 7.7.1 Preflight 输入

```text id="td10o6"
PageImageArtifact
ImageSourceArtifact
```

### 7.7.2 Preflight 输出

```text id="yhro61"
ImagePreflightResult:
  width
  height
  dpi
  aspect_ratio
  color_mode
  estimated_rotation
  blur_score
  contrast_score
  noise_score
  brightness_score
  text_density_estimate
  table_candidate
  form_candidate
  screenshot_candidate
  photo_candidate
  quality_warnings
```

### 7.7.3 Preflight 作用

```text id="niyqgx"
1. 判断是否值得 OCR。
2. 判断是否需要旋转。
3. 判断是否需要去噪/二值化。
4. 判断是否需要 layout/table path。
5. 判断是否需要 VLM fallback。
6. 判断是否应直接 unsupported。
```

### 7.7.4 Preflight 不做的事

```text id="6usjbm"
不做最终 OCR。
不做最终 table extraction。
不做最终 document structure。
```

---

## 7.8 Image Preprocessing

Preprocessing 是 OCR 质量的关键。

### 7.8.1 基础预处理

```text id="kfl62l"
orientation correction
deskew
denoise
deblur candidate
contrast enhancement
binarization optional
resize
padding
crop margins
background cleanup
```

### 7.8.2 文档图像场景

#### 扫描件

```text id="30kcj7"
deskew
denoise
contrast
binarization optional
```

#### 手机拍照

```text id="ss2j1z"
perspective correction
shadow removal candidate
blur warning
background removal candidate
```

#### 截图

```text id="x7kh28"
no binarization by default
preserve UI boundaries
detect small fonts
```

#### 表格图像

```text id="82z1bo"
preserve grid lines
avoid aggressive denoise destroying borders
```

#### 发票/票据

```text id="1khq7v"
preserve stamps
preserve numeric fields
preserve layout
```

### 7.8.3 Preprocessing evidence

每一步应记录：

```text id="rx0qdi"
operation
parameters
input image ref
output image ref
quality warning
```

### 7.8.4 Preprocessing forbidden behavior

禁止静默覆盖原图：

```text id="hktuu6"
preprocessed image 必须是新 artifact。
original source image 必须保留。
```

---

## 7.9 OCR Text Detection

Text Detection 找出文字区域。

### 7.9.1 输出

```text id="wa9lli"
TextDetectionBox:
  box_id
  page_number
  bbox
  polygon optional
  orientation
  detection_confidence
```

### 7.9.2 检测目标

```text id="d2kzxt"
text block
text line
word region
table cell text
stamp text
rotated text
small font text
```

### 7.9.3 检测挑战

```text id="n3cfnp"
multi-column
rotated stamps
vertical text
low contrast
watermark
background noise
dense tables
handwritten text optional/future
```

### 7.9.4 Detection quality

```text id="o8xaqn"
bbox IoU
detection precision
detection recall
missed text regions
false positive regions
```

---

## 7.10 OCR Text Recognition

Text Recognition 识别文字内容。

### 7.10.1 输出

```text id="i5s4vk"
OCRTextUnit:
  unit_id
  page_number
  text
  bbox
  confidence
  language
  detection_ref
  recognition_engine
```

### 7.10.2 粒度

Zephyr 应支持多粒度：

```text id="bp6jb2"
token
word
line
block
paragraph candidate
```

最小必须支持：

```text id="w8ykye"
line-level OCR
block-level grouping
```

### 7.10.3 语言

必须记录：

```text id="cbb91q"
language_hint
detected_language
mixed_language_flag
```

尤其要考虑：

```text id="ly5u8s"
中文
英文
中英混排
数字
金额
日期
代码/公式
```

### 7.10.4 Recognition quality

```text id="u2w1eh"
CER
WER
numeric exact match
field exact match
language-specific CER
```

对发票/票据/合同，数字、金额、日期的 exact match 比普通 WER 更重要。

---

## 7.11 Layout Detection

Layout Detection 识别页面区域类型。

### 7.11.1 LayoutRegion

```text id="2kxnn2"
LayoutRegion:
  region_id
  page_number
  region_type
  bbox
  polygon optional
  confidence
  children_refs
```

### 7.11.2 Region types

```text id="ndom7g"
title
paragraph
list
table
figure
caption
header
footer
page_number
footnote
formula
code
seal_stamp
watermark
sidebar
unknown
```

### 7.11.3 Layout quality

```text id="jtyj52"
region classification accuracy
bbox IoU
region split/merge correctness
header/footer classification
table/figure detection precision/recall
```

### 7.11.4 Layout 与 OCR 的关系

两种路线：

```text id="gcv1vd"
OCR-first:
  OCR blocks -> infer layout

Layout-first:
  layout regions -> OCR per region

Hybrid:
  layout detection + OCR blocks -> mutual correction
```

Zephyr 应允许不同 backend 选择不同路线，但输出必须统一。

---

## 7.12 Reading Order Reconstruction

Reading order 是复杂文档解析的关键。

### 7.12.1 输入

```text id="zovmq0"
OCR blocks
layout regions
page geometry
column candidates
table/figure regions
header/footer regions
caption regions
```

### 7.12.2 输出

```text id="n5y5ta"
ReadingOrder:
  page_number
  ordered_region_ids
  ordered_text_unit_ids
  confidence
  unresolved_ambiguities
```

### 7.12.3 需要处理

```text id="7hljc2"
single column
multi-column
sidebars
headers/footers
footnotes
figure captions
table captions
cross-page paragraph continuation
page number removal
watermark suppression
```

### 7.12.4 Reading order 错误类型

```text id="1u33wk"
column interleaving
caption misplaced
footer inserted into body
header repeated
table cells read row-wise incorrectly
footnote inserted mid-paragraph
cross-page continuation broken
```

### 7.12.5 质量指标

```text id="vexctv"
reading_order_pairwise_accuracy
block_order_accuracy
section_order_accuracy
caption_binding_accuracy
header_footer_suppression_score
```

---

## 7.13 Table Detection

Table Detection 判断页面中哪些区域是表格。

### 7.13.1 输入

```text id="9wjfh0"
page image
layout regions
OCR boxes
line/grid detection
visual features
```

### 7.13.2 输出

```text id="d35cxz"
TableDetectionCandidate:
  table_candidate_id
  page_number
  bbox
  confidence
  table_type
  source
```

### 7.13.3 Table types

```text id="7q9itf"
wired table
wireless table
financial table
form table
invoice line-items
spreadsheet-like table
multi-page table
nested table
```

### 7.13.4 Detection quality

```text id="9pe8ln"
table_detection_precision
table_detection_recall
bbox_IoU
false_table_rate
missed_table_rate
```

---

## 7.14 Table Structure Reconstruction

Table Reconstruction 是从表格区域恢复行列单元格结构。

### 7.14.1 输入

```text id="4t83hf"
table bbox
OCR text units
grid lines
layout features
VLM/table model hints optional
```

### 7.14.2 输出

```text id="ldkhrm"
TableStructure:
  table_id
  rows
  columns
  cells
  merged_cells
  header_rows
  header_columns
  page_span
  confidence
```

### 7.14.3 Cell

```text id="ctt9k7"
TableCell:
  cell_id
  row_index
  col_index
  row_span
  col_span
  text
  bbox
  confidence
  source_ocr_refs
```

### 7.14.4 Multi-page table

Multi-page tables require:

```text id="w724gx"
continuation detection
header repetition detection
same_table_as relation
page break handling
row continuity
caption preservation
```

### 7.14.5 Table to HTML

OCR/Layout Plane can produce table structure candidate and optional raw HTML candidate.

But canonical path should be:

```text id="s7tehi"
TableStructure / TableNode
  -> tables/<table_id>.html
```

not:

```text id="7ein53"
OCR raw text -> direct HTML
```

### 7.14.6 Table quality

```text id="2t7217"
cell_precision
cell_recall
row_count_accuracy
column_count_accuracy
header_detection_accuracy
merged_cell_accuracy
table_html_tree_edit_distance
numeric_cell_exact_match
```

---

## 7.15 Image / Figure Region Detection

OCR/Layout Plane should detect non-text visual regions.

### 7.15.1 ImageRegion

```text id="5ixim4"
ImageRegion:
  image_region_id
  page_number
  bbox
  image_type
  confidence
  caption_candidate_refs
```

### 7.15.2 Types

```text id="3ut85j"
figure
chart
photo
diagram
logo
seal
signature
screenshot
unknown_image
```

### 7.15.3 Output

```text id="riz2u4"
ImageNodeCandidate
artifact crop optional
caption association candidate
```

### 7.15.4 Image Description

Image Description is not required for all images.

Levels:

```text id="sftwv1"
L0 image region only
L1 source alt/caption
L2 nearby OCR text
L3 VLM description
L4 domain-specific visual extraction
```

OCR/Layout Plane only owns L0-L2. VLM Plane owns L3-L4.

---

## 7.16 Formula / Symbol Region Detection

Scientific and technical documents require formula handling.

### 7.16.1 FormulaRegion

```text id="dlb2ui"
FormulaRegion:
  formula_id
  page_number
  bbox
  formula_type
  confidence
  source_image_ref
```

### 7.16.2 Types

```text id="ckd278"
inline_formula
block_formula
equation_numbered
chemical_formula
math_symbol_region
```

### 7.16.3 OCR/Layout responsibility

OCR/Layout Plane can detect formula regions and preserve image/evidence.

Formula recognition into LaTeX may require dedicated model or VLM and should be provider-gated.

---

## 7.17 Confidence Aggregation

Different components produce different confidence values.

Zephyr must normalize them.

### 7.17.1 Confidence sources

```text id="cw88p8"
text detection confidence
text recognition confidence
layout classification confidence
table detection confidence
cell reconstruction confidence
reading order confidence
VLM repair confidence
postprocess confidence
```

### 7.17.2 Normalized confidence

```text id="c8hwcx"
0.0 - 1.0
```

### 7.17.3 ConfidenceSummary

```text id="bk9o8l"
ConfidenceSummary:
  text_confidence
  layout_confidence
  table_confidence
  reading_order_confidence
  overall_confidence
  low_confidence_regions
  quality_warnings
```

### 7.17.4 Public vs internal

Public output may expose summary confidence.

Internal evidence keeps full details.

---

## 7.18 OCR / Layout Normalization

### 7.18.1 OCRPageResult

```text id="ibokts"
OCRPageResult:
  schema_version
  page_number
  page_image_ref
  width
  height
  dpi
  text_units
  layout_regions
  reading_order
  table_candidates
  image_regions
  formula_regions
  confidence_summary
  warnings
  engine_info
```

### 7.18.2 OCRTextUnit

```text id="m6h241"
OCRTextUnit:
  unit_id
  page_number
  text
  bbox
  polygon optional
  confidence
  language
  order_index
  region_ref
```

### 7.18.3 LayoutBlock

```text id="sx6b69"
LayoutBlock:
  block_id
  page_number
  block_type
  bbox
  children_refs
  confidence
```

### 7.18.4 TableCandidate

```text id="7zdw13"
TableCandidate:
  table_candidate_id
  page_number
  bbox
  structure optional
  confidence
  source_refs
```

### 7.18.5 Mapping to NormalizedElement

OCR/Layout result maps to:

```text id="6fk8tu"
NarrativeText
Title candidate
ListItem candidate
Table candidate
Image candidate
FigureCaption candidate
Header/Footer candidate
PageBreak
```

But final type assignment may require postprocess.

---

## 7.19 OCR / Layout Evidence

Every OCR/Layout run must emit evidence artifacts.

```text id="gxl6dv"
ocr_report.json
layout_report.json
page_images/
preprocessed_images/
ocr_blocks.jsonl
layout_blocks.jsonl
table_candidates.jsonl
reading_order.json
quality_signals.json
```

### 7.19.1 OCRReport

```text id="vxd7bh"
OCRReport:
  source_artifact_id
  route_decision_id
  backend_id
  pages_processed
  pages_failed
  text_units_count
  avg_confidence
  low_confidence_pages
  warnings
  metrics_if_available
```

### 7.19.2 LayoutReport

```text id="i27qcq"
LayoutReport:
  pages_processed
  region_counts_by_type
  table_candidates
  image_regions
  reading_order_confidence
  warnings
```

### 7.19.3 Visibility

OCR/Layout reports are internal machine evidence by default.

Public output may include sanitized warnings.

---

## 7.20 OCR Backend Families

Zephyr should treat OCR engines as backend slots, not hardcoded destiny.

### 7.20.1 Tesseract-like backend

Role:

```text id="ezk92y"
baseline OCR fallback
CPU-friendly
simple text extraction
```

Pros:

```text id="2vnfre"
mature
local
low dependency complexity compared with model-heavy stacks
```

Cons:

```text id="g29q50"
layout/table quality limited
complex documents weak
requires language data
```

Best use:

```text id="wdl4s5"
fallback
simple scans
local deterministic baseline
```

### 7.20.2 PaddleOCR-like backend

Role:

```text id="fg6ccr"
general OCR engine with detection/recognition and document-layout ecosystem possibilities
```

Pros:

```text id="ecncgv"
stronger OCR/layout ecosystem than simple OCR
good candidate for local OCR backend
```

Cons:

```text id="5vfxhn"
dependency/runtime environment can be heavy
Windows/CPU/GPU behavior must be separately validated
table/layout still requires dedicated pipeline
```

Best use:

```text id="mk4lh7"
local OCR candidate
Chinese/English document OCR
forms/tables with additional structure module
```

### 7.20.3 DeepSeek-OCR-like backend

Role:

```text id="2zqe4n"
OCR-VLM / visual text compression / generative OCR candidate
```

Pros:

```text id="2n452k"
can be efficient in token/page compression settings
potentially useful for scanned pages and visual-text transformation
```

Risks:

```text id="whulpb"
may rely on language priors
may hallucinate or normalize text incorrectly
needs robustness tests
needs field exact-match tests
needs semantic perturbation tests
```

Best use in Zephyr:

```text id="dgjp6d"
not as default OCR truth source
use as optional OCR/VLM candidate
compare against traditional OCR baseline
use for OCR correction or document-level reconstruction only after benchmark
```

### 7.20.4 MinerU-like backend

Role:

```text id="eakqlt"
high-quality document parsing suite candidate, combining layout/OCR/table/formula/image/postprocess
```

Pros:

```text id="5r3vj6"
closer to full document extraction system
better conceptual match for PDF/table/layout/Markdown reconstruction
```

Risks:

```text id="v170xt"
model/runtime/dependency integration
license/resource constraints
quality must be validated on Zephyr corpus
raw output must be mapped into Zephyr contracts
```

Best use in Zephyr:

```text id="8b7x2x"
high-quality backend candidate for complex PDF/image documents
not a replacement for Zephyr Core/Route/Evidence/Postprocess
```

### 7.20.5 Cloud OCR backend

Role:

```text id="t3eoj4"
external OCR service candidate
```

Requires:

```text id="g9uoq8"
network policy
credential policy
data privacy review
cost control
rate limit
public/private data classification
```

---

## 7.21 OCR Backend Selection Policy

Route should select OCR backend based on:

```text id="ongmnr"
document type
quality target
language
table/form requirements
runtime profile
dependency availability
policy
cost/latency budget
benchmark status
```

### 7.21.1 Default local policy

```text id="hs11m0"
local simple scan:
  Tesseract-like or PaddleOCR-like baseline

Chinese/English mixed document:
  PaddleOCR-like candidate

complex PDF/table:
  MinerU-like candidate if available and benchmarked

generative OCR:
  DeepSeek-OCR-like candidate only if robustness benchmark passed
```

### 7.21.2 High-accuracy policy

```text id="deoqcy"
complex layout/table/form:
  MinerU-like or layout-aware stack
  plus table reconstruction
  plus postprocess
  plus DocTree
```

### 7.21.3 No-model policy

```text id="lrblt2"
forbid VLM/generative OCR
allow traditional OCR only
or unsupported if OCR requires model backend
```

### 7.21.4 Production-safe policy

Only choose backend with:

```text id="tos26n"
dependency validation
fixture tests
quality benchmark
observability
fallback
security review
runtime profile
```

---

## 7.22 OCR / Layout and VLM Boundary

VLM can assist OCR/Layout but must not erase evidence boundaries.

### 7.22.1 OCR/Layout provides

```text id="3ygwhf"
text candidates
bbox
layout regions
tables
reading order
confidence
```

### 7.22.2 VLM may provide

```text id="9qiwf7"
OCR correction candidate
table repair candidate
image description
layout semantic label
field extraction hint
DocTree repair hint
```

### 7.22.3 VLM must not

```text id="c3x389"
overwrite OCR text without evidence
invent missing table rows
invent field values
hide uncertainty
write final PublicElement directly
write final HTML/Markdown directly
```

VLM output must be:

```text id="w2b6m1"
candidate
evidence-linked
validated
quality-gated
```

---

## 7.23 OCR / Layout to PublicElement Mapping

### 7.23.1 Text mapping

```text id="xz6g3z"
OCRTextUnit groups
  -> paragraph candidate
  -> NarrativeText
```

### 7.23.2 Title mapping

```text id="3p82xs"
large font / layout title region / top position
  -> Title candidate
  -> confirmed by postprocess
```

### 7.23.3 List mapping

```text id="bg6qci"
bullet/number pattern + layout indentation
  -> ListItem candidate
```

### 7.23.4 Table mapping

```text id="p5isrd"
TableStructure
  -> TableNode
  -> PublicElement(type=Table)
  -> table.html derived later
```

### 7.23.5 Image mapping

```text id="u71775"
ImageRegion
  -> ImageNode
  -> PublicElement(type=Image) optional
```

### 7.23.6 Header/Footer mapping

```text id="qy3x55"
header/footer region
  -> internal region
  -> public output only if policy requires
```

Most headers/footers should not pollute body text.

---

## 7.24 OCR / Layout to DocTree Handoff

OCR/Layout should not finalize DocTree, but should provide enough hints.

Handoff:

```text id="dzl2jf"
OCRPageResult
LayoutBlock
ReadingOrder
TableCandidate
ImageRegion
ConfidenceSummary
  -> DocTreeBuilder
```

DocTreeBuilder needs:

```text id="xm5u1o"
ordered blocks
page boundaries
section/title candidates
table/image/caption candidates
header/footer marks
cross-page continuation hints
confidence signals
```

---

## 7.25 OCR / Layout Quality Framework

### 7.25.1 Character Error Rate

```text id="5a7wpm"
CER = character-level OCR error
```

Use for:

```text id="t3uoee"
Chinese text
mixed language text
dense OCR pages
```

### 7.25.2 Word Error Rate

```text id="swl8sj"
WER = word-level OCR error
```

Use for:

```text id="hu2p4t"
English prose
contracts
reports
```

### 7.25.3 Field exact match

Use for:

```text id="dczf8z"
invoice numbers
dates
amounts
tax IDs
contract IDs
names
addresses
```

A low WER is not enough if key fields are wrong.

### 7.25.4 Bbox IoU

Use for:

```text id="nb5xrs"
text region detection
layout region detection
table bbox
figure bbox
```

### 7.25.5 Reading order score

Use for:

```text id="8t4nvs"
multi-column docs
papers
reports
contracts
scanned pages
```

### 7.25.6 Table cell F1

Use for:

```text id="dvxab6"
table extraction quality
invoice line items
financial reports
spreadsheets rendered as PDF
```

### 7.25.7 Layout class accuracy

Use for:

```text id="gnq76z"
title/paragraph/table/figure/header/footer/caption
```

### 7.25.8 HTML structural diff

Use for:

```text id="nzc38l"
table-to-HTML
review HTML
document HTML structure
```

---

## 7.26 OCR / Layout Golden Corpus

Zephyr needs its own document corpus.

### 7.26.1 Core corpus families

```text id="fgv46t"
simple scanned page
Chinese invoice
English invoice
contract scan
multi-page contract
academic paper
financial report with tables
multi-column PDF
form document
image receipt
screenshot document
low-quality photo document
mixed PDF
table-heavy report
```

### 7.26.2 Golden artifacts

Each sample should have:

```text id="50tfu2"
source file
expected OCR text
expected layout regions
expected reading order
expected tables
expected key fields if applicable
expected PublicElement
expected DocTree if applicable
expected HTML table
```

### 7.26.3 Corpus metadata

```text id="6qff5g"
language
document_type
scan_quality
layout_complexity
table_complexity
field_extraction_required
OCR_required
VLM_allowed
```

---

## 7.27 OCR / Layout Benchmark Profiles

### 7.27.1 Baseline profile

```text id="6n20b8"
traditional OCR backend
no VLM
no generative correction
```

Purpose:

```text id="97x3eo"
establish deterministic baseline
```

### 7.27.2 OCR-enhanced profile

```text id="8xgfln"
PaddleOCR-like / stronger OCR backend
layout detection
table detection
```

### 7.27.3 MinerU-like profile

```text id="13krxm"
layout-aware high-quality parser/backend
table/formula/image support
postprocess
```

### 7.27.4 VLM-assisted profile

```text id="47z6rp"
OCR/Layout baseline
+ VLM repair candidates
+ validation
```

### 7.27.5 Generative OCR profile

```text id="kkch31"
DeepSeek-OCR-like or document OCR model
+ robustness checks
+ hallucination checks
```

### 7.27.6 Profile comparison

Every profile should report:

```text id="ka7jda"
accuracy
latency
memory
GPU requirement
cost
failure rate
hallucination risk
dependency complexity
```

---

## 7.28 Toward MinerU-like Accuracy

To approach MinerU-like quality, Zephyr needs a system path, not a single model.

### 7.28.1 Required components

```text id="l8qf7j"
1. Page-level rendering and preflight.
2. OCR backend baseline.
3. Layout detection.
4. Table detection and reconstruction.
5. Reading-order reconstruction.
6. Image/figure/caption association.
7. Formula/code region preservation.
8. Post-processing rules.
9. DocTree construction.
10. HTML/Markdown derived render.
11. Quality benchmark corpus.
12. Backend comparison harness.
13. VLM repair as optional candidate, not default truth.
```

### 7.28.2 MinerU-like should be a backend profile

Zephyr should model MinerU-like capability as:

```text id="43j7y5"
BackendProfile:
  mineru_like_document_parser
```

with:

```text id="mvdteh"
input: PDF/page images
output: layout/table/image/text/markdown candidates
mapping: Zephyr NormalizedElement + TableNode + DocTreeCandidate
quality: benchmark-required
policy: dependency/model/runtime gated
```

### 7.28.3 Why not just DeepSeek-OCR-like default

A DeepSeek-OCR-like model may be useful for certain compression/OCR scenarios, but Zephyr should not make it the default source of truth without:

```text id="r7a3ph"
semantic perturbation tests
field exact match tests
hallucination tests
layout/table benchmark
low-confidence rejection
traditional OCR comparison
postprocess validation
```

### 7.28.4 Correct model strategy

```text id="2ty11q"
traditional OCR baseline
  -> layout/table pipeline
  -> MinerU-like parser profile if available
  -> VLM/generative OCR as repair/candidate
  -> quality gate decides acceptance
```

---

## 7.29 OCR / Layout Failure Taxonomy

Failures:

```text id="gh228g"
page_render_failed
image_preflight_failed
image_too_large
image_quality_too_low
ocr_dependency_missing
ocr_backend_unavailable
ocr_timeout
ocr_low_confidence
layout_detection_failed
reading_order_uncertain
table_detection_failed
table_structure_low_confidence
formula_unrecognized
vlm_repair_unavailable
quality_below_threshold
```

Each failure must include:

```text id="us3q5l"
error_code
retryable
page_number
backend_id
strategy_id
public_message
operator_detail
evidence_ref
fallback_available
```

---

## 7.30 OCR / Layout Fallback Policy

### 7.30.1 OCR backend failure

Fallback options:

```text id="u1hkoy"
try alternate OCR backend
try lower DPI
try page crop strategy
mark page failed
unsupported if OCR required
```

### 7.30.2 Low confidence OCR

Fallback:

```text id="ia33o1"
VLM correction candidate if allowed
manual review flag
public warning
```

### 7.30.3 Table low confidence

Fallback:

```text id="gde9cb"
emit table image region
emit raw OCR text
emit table_low_confidence warning
avoid fake structured table
```

### 7.30.4 Reading order uncertain

Fallback:

```text id="on8p9j"
preserve page-level order
emit uncertainty warning
review.html with layout evidence
```

### 7.30.5 VLM disabled

Fallback:

```text id="85o00g"
OCR/Layout only
or unsupported if task requires semantic visual reasoning
```

---

## 7.31 OCR / Layout Security

### 7.31.1 Sensitive documents

OCR can expose sensitive data.

Need:

```text id="sr3o9v"
PII detection hook
secret-like text scan
public metadata redaction
credential isolation
retention policy
```

### 7.31.2 Model/provider privacy

If OCR/VLM uses remote provider:

```text id="q0713i"
data classification required
credential ref required
network policy required
tenant/data boundary required
```

### 7.31.3 Artifact visibility

Page images and OCR raw text are internal by default.

Public output must be sanitized.

---

## 7.32 OCR / Layout Observability

Events:

```text id="dwgxt1"
page_render_started
page_render_completed
image_preflight_completed
ocr_started
ocr_completed
layout_started
layout_completed
table_detection_completed
reading_order_completed
ocr_quality_measured
ocr_failed
```

Metrics:

```text id="gl4tsp"
ocr_pages_total
ocr_pages_failed
ocr_latency_ms
layout_latency_ms
table_detection_latency_ms
avg_text_confidence
low_confidence_pages_total
ocr_backend_errors_total
```

---

## 7.33 OCR / Layout Runtime Profiles

### 7.33.1 local_cpu_basic

```text id="1sfp4m"
small documents
simple OCR
no GPU
low cost
```

### 7.33.2 local_cpu_enhanced

```text id="qi01py"
PaddleOCR-like CPU path
medium documents
higher latency
```

### 7.33.3 local_gpu_high_quality

```text id="6513p3"
layout/OCR/model-heavy path
requires GPU
explicit policy
```

### 7.33.4 remote_provider

```text id="8gt7kc"
external OCR/VLM
network
credentials
privacy/cost policy
```

### 7.33.5 benchmark_profile

```text id="z1c9ve"
repeatable corpus evaluation
fixed dependencies
fixed model versions
fixed thresholds
```

---

## 7.34 OCR / Layout Test Matrix

### 7.34.1 Unit tests

```text id="ei7wms"
bbox normalization
confidence normalization
page image artifact creation
failure classification
metadata sanitization
```

### 7.34.2 Fixture tests

```text id="8uxd36"
simple scan
rotated page
low contrast image
table image
invoice
contract
multi-column page
mixed PDF
```

### 7.34.3 Golden tests

```text id="sbhnyx"
expected OCR text
expected layout blocks
expected reading order
expected tables
expected PublicElements
```

### 7.34.4 Backend comparison tests

```text id="7s0j61"
Tesseract-like vs PaddleOCR-like
PaddleOCR-like vs MinerU-like
traditional OCR vs generative OCR
OCR-only vs VLM-assisted
```

### 7.34.5 Robustness tests

```text id="wfxua7"
blur
noise
rotation
semantic perturbation
low-resolution
watermark
dense tables
mixed language
```

### 7.34.6 Policy tests

```text id="gy424c"
OCR disabled
VLM disabled
network disabled
GPU disabled
model download disabled
```

---

## 7.35 OCR / Layout Output Contract Readiness

OCR/Layout contracts can mature independently.

### L1 contract only

```text id="ypk3we"
OCRPageResult shape exists
```

### L2 backend seam

```text id="p5952w"
OCR backend adapter exists
```

### L3 local implementation observed

```text id="2c7g5n"
OCR function executes in source path
```

### L4 fixture proven

```text id="h62bvp"
sample image/PDF OCR test passes
```

### L5 golden proven

```text id="efmnyk"
expected OCR/layout output snapshot matches
```

### L6 quality benchmark proven

```text id="jiz9og"
CER/WER/table/layout metrics meet thresholds
```

### L7 operator supported

```text id="4vrfyk"
CLI/runner can process OCR docs with artifacts/warnings
```

### L8 production candidate

```text id="lkissb"
observability/fallback/resource/security ready
```

### L9 production supported

```text id="szkiv7"
load/soak/security/SLO/recovery validated
```

---

## 7.36 OCR / Layout 与 Ingest 的接口

Ingest should not run OCR directly.

Correct:

```text id="u3t2z3"
Ingest Task
  -> RouteDecision says OCR required
  -> UNS runtime invokes OCR/Layout through public OCR interface
  -> Ingest receives artifacts/evidence/results
```

Incorrect:

```text id="qtcvo9"
Ingest imports paddleocr_runtime directly
Ingest handles OCR page images internally
Ingest writes OCR raw output without UNS normalization
```

Ingest orchestrates; UNS/OCR owns OCR semantics.

---

## 7.37 OCR / Layout 与 Core 的接口

Core defines:

```text id="fe2vkh"
OCRPageResult
OCRTextUnit
LayoutBlock
TableCandidate
ImageRegion
ReadingOrder
OCRReport
LayoutReport
OCRQualityReport
```

Core does not:

```text id="wfebvq"
run OCR
load PaddleOCR
download models
render PDF pages
```

---

## 7.38 OCR / Layout 与 Derived Export 的接口

Derived Export layer consumes:

```text id="wncvrj"
DocTree
TableNode
ImageNode
LayoutEvidence
```

OCR/Layout should not directly write final:

```text id="snz5l8"
document.md
document.html
```

It may write:

```text id="fvm3qf"
review evidence
layout json
table candidate html for internal review
```

Final render comes later.

---

## 7.39 OCR / Layout 与 Extraction / NER 的接口

OCR/Layout outputs text and structure evidence.

Extractor consumes:

```text id="lgwh2o"
PublicElement
DocTree
TableNode
OCR evidence
```

Field extraction examples:

```text id="zdlfuo"
invoice number
tax amount
contract parties
dates
names
addresses
line items
```

Extractor may use rules/NER/VLM, but should not bypass OCR/Layout evidence.

---

## 7.40 OCR / Layout Plane 验收标准

OCR / Layout Plane reaches ideal baseline when:

```text id="n0y3z0"
1. Page materialization exists.
2. Image preflight exists.
3. Preprocessing pipeline exists.
4. OCR backend interface exists.
5. Layout backend interface exists.
6. OCRPageResult contract exists.
7. LayoutBlock contract exists.
8. ReadingOrder contract exists.
9. TableCandidate / TableStructure contracts exist.
10. ImageRegion / FormulaRegion contracts exist.
11. OCR reports and layout reports are emitted.
12. OCR/Layout raw evidence is internal by default.
13. PublicElement mapping is explicit.
14. DocTree handoff is explicit.
15. Table to HTML path uses TableNode, not raw OCR text.
16. Backend selection is policy-gated.
17. OCR/VLM boundary is explicit.
18. MinerU-like backend is a backend profile, not a shortcut.
19. DeepSeek-OCR-like generative OCR is benchmark-gated.
20. CER/WER/bbox IoU/table F1/reading order metrics exist.
21. Golden corpus exists.
22. Low-confidence and fallback behavior is structured.
23. Security and secret redaction are enforced.
24. Runtime profiles are explicit.
25. Production readiness is separate from source presence.
```

---

## 7.41 Part 07 结论

OCR / Layout Plane 是 Zephyr 从“能解析简单文本”走向“高精度文档智能”的核心基础层。

它不是简单 OCR，而是：

```text id="gd9gdk"
page image materialization
+ image preflight
+ preprocessing
+ OCR detection/recognition
+ layout detection
+ reading order
+ table detection/reconstruction
+ figure/formula region detection
+ confidence aggregation
+ evidence
+ quality benchmark
```

Zephyr 要接近 MinerU-like 效果，必须走系统路线：

```text id="eorjca"
传统 OCR baseline
  -> layout/table pipeline
  -> postprocess/DocTree
  -> HTML/Markdown render
  -> MinerU-like backend profile if available
  -> VLM/generative OCR repair candidate if benchmark allows
  -> quality gate
```

不要走错误路线：

```text id="5090fc"
接一个 OCR/VLM 模型
  -> 直接宣称接近 MinerU
```

Part 07 的核心原则：

```text id="h7hgoe"
OCR 提供文字与位置；
Layout 提供区域与顺序；
Table reconstruction 提供结构；
Postprocess/DocTree 提供文档逻辑；
VLM 只能提供候选增强；
Quality benchmark 才能证明精度。
```

[Part 07 完]
下一批：Part 08 — VLM / Model Provider Plane：VLM 用什么、怎么隔离、怎么升级精度
