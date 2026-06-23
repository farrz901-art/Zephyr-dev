# Zephyr Ideal Kernel Blueprint v1 — Part 05

# UNS Document Runtime：文档类型全覆盖

## 5.1 本批范围

本批定义 Zephyr 理想内核中的 **UNS Document Runtime Plane**。

UNS 是 Zephyr 的非结构化文档流。它负责把各种 document-like 输入转成稳定、可验证、可索引、可渲染、可交付、可追踪的文档结构。

本批重点解决：

1. Zephyr 理想 UNS 到底要覆盖哪些文档类型。
2. 每类文档应该如何 route、parse、OCR、layout、postprocess、export。
3. 文档类型覆盖和 parser wrapper 存在之间如何区分。
4. `PublicElementV1`、`DocTree`、`TableNode`、`ImageNode`、`Derived Export` 如何分层。
5. Markdown、HTML、TXT、LaTeX、table.html、review.html 应该如何定位。
6. OCR / Layout / VLM / Post-processing 在 UNS 中如何与 parser 协作。
7. 每类文档的质量验收标准是什么。
8. 如何避免把当前源码 wrapper、stub、backend seam 误称为完整文档能力。
9. 如何让 Zephyr 最终向 MinerU-like / high-accuracy document parsing 靠近，但不把模型调用当作唯一方案。

本批不展开：

* OCR backend 具体实现细节。
* VLM provider 具体模型选型。
* Post-processing / DocTree 算法细节。
* Chunk / embedding / vector 细节。
* Ingest runner / worker / destination 细节。
* Production API / product surface。

这些会在后续 Part 展开。

---

## 5.2 UNS Document Runtime 的一句话定义

UNS Document Runtime 是：

```text
Zephyr 中负责将 document-like 输入解析、归一化、结构化、增强、校验、渲染并产出公共文档输出与机器证据的文档智能运行层。
```

它的目标不是：

```text
把文件转成纯文本
```

而是：

```text
把文件转成稳定的文档结构：
  SourceArtifact
    -> RouteDecision
    -> Parser/OCR/Layout/VLM/Postprocess
    -> PublicElementV1
    -> DocTree
    -> Tables / Images / Layout refs
    -> Derived HTML / Markdown / TXT / LaTeX
    -> Chunks / Embeddings / Vector staging
    -> Evidence / Quality reports
```

完整 UNS 不是一个 parser，而是一条文档智能流水线。

---

## 5.3 UNS 当前地基与理想目标的分离

当前源码地基中，UNS 已经有：

```text
1. source modules
   http / s3 / git / google_drive / confluence

2. service / backend
   partition_file
   LocalUnstructuredBackend
   HttpUnsApiBackend

3. safe local partition
   local_file_partition.py
   .txt / .md / .markdown path

4. public output bridge
   FilePartitionResultV1 -> PublicElementV1 -> elements.jsonl

5. partition wrappers
   csv / doc / docx / email / epub / html / image / json / md / msg / odt / org / pdf / ppt / pptx / rst / rtf / text / tsv / xlsx / xml 等

6. stubs / helpers
   api / audio / model_init / strategies / text_type 等

7. chunk / embedding / vector staging
   rule-based chunking
   deterministic embedding
   provider embedding surface
   vector payload staging

8. OCR seam
   ocr_agents
   paddleocr_runtime
   paddleocr_languages
   image_preflight
```

但当前源码地基不能直接证明：

```text
1. 所有文档类型 parser 质量已达标。
2. 所有 wrapper 都有行为测试。
3. 所有 wrapper 都能稳定输出 PublicElementV1。
4. PDF / scanned PDF / image / table / layout 的精度可接受。
5. OCR backend 可稳定运行。
6. VLM 已接入。
7. HTML / Markdown derived export 已完整。
8. DocTree 已存在。
9. MinerU-like document structure reconstruction 已实现。
10. production document runtime 已达成。
```

理想蓝图必须建立在这个边界上。

---

## 5.4 UNS Document Runtime 的核心职责

UNS 理想运行时至少包含 12 个职责。

```text
1. Document source normalization
2. File inspection
3. Route strategy binding
4. Parser/backend execution
5. OCR/Layout execution when needed
6. VLM/provider enrichment when allowed
7. Element normalization
8. Document-level post-processing
9. DocTree construction
10. Public output generation
11. Derived export rendering
12. Quality/evidence reporting
```

每个职责都必须分清输入、输出、所有者、失败模式和验收标准。

---

## 5.5 UNS 完整文档类型覆盖范围

Zephyr 理想 UNS 至少要覆盖以下文档族。

### 5.5.1 Plain text / logs

扩展：

```text
.txt
.text
.log
.out
.err
```

输入特点：

```text
纯文本
无布局
可能有编码问题
可能有日志行结构
可能有超长行
```

默认策略：

```text
safe_text_basic
```

应输出：

```text
NarrativeText
CodeBlock candidate for logs/code-like content
metadata:
  encoding
  line_count
  paragraph_count
```

质量标准：

```text
1. UTF-8 / encoding 处理稳定。
2. 段落切分稳定。
3. 空行、超长行处理确定。
4. element_id deterministic。
5. 不误触 OCR/VLM。
```

禁止误解：

```text
text path 成熟不代表 document runtime 成熟。
```

---

### 5.5.2 Markdown

扩展：

```text
.md
.markdown
.mdx future
```

输入特点：

```text
heading
paragraph
list
code fence
table
blockquote
link
image reference
frontmatter
```

默认策略：

```text
markdown_blocks
```

理想输出：

```text
Title
NarrativeText
ListItem
CodeBlock
Table
ImageRef
Metadata frontmatter
```

当前最小地基可处理 heading/list/paragraph，但理想 runtime 应覆盖：

```text
code fence
inline code
markdown table
link/image syntax
frontmatter
nested list
blockquote
footnote
```

质量标准：

```text
1. heading level 正确映射到 DocTree。
2. list nesting 保持。
3. markdown table 保持表格结构。
4. code fence 不被当普通段落。
5. link/image metadata 可保留。
```

---

### 5.5.3 RST / Org / lightweight markup

扩展：

```text
.rst
.org
```

输入特点：

```text
技术文档
标题层级
列表
代码块
引用
表格
链接
```

默认策略：

```text
lightweight_markup_parser
```

理想输出：

```text
Title
NarrativeText
ListItem
CodeBlock
Table
Link metadata
```

质量标准：

```text
1. 标题层级正确。
2. 代码块保持。
3. 表格尽量结构化。
4. 不丢失段落顺序。
```

---

### 5.5.4 HTML / HTM

扩展：

```text
.html
.htm
```

输入特点：

```text
DOM
heading
paragraph
table
image
link
script/style/boilerplate
metadata
```

策略：

```text
html_dom
html_main_content
html_table_aware
```

理想输出：

```text
Title
NarrativeText
ListItem
Table
Image
FigureCaption
Header/Footer candidate
Link metadata
```

应支持：

```text
1. DOM traversal
2. boilerplate cleanup
3. table extraction
4. image/caption association
5. link preservation
6. HTML source metadata
```

Derived export：

```text
clean document.html
review.html with evidence
```

质量标准：

```text
1. script/style 不进 public text。
2. table structure 保持。
3. image alt/caption 关联。
4. heading order 正确。
```

---

### 5.5.5 XML

扩展：

```text
.xml
```

XML 有双重身份：

```text
UNS:
  文档化 XML / 配置 XML / 页面 XML

IT:
  record-like XML / feed-like XML
```

UNS 路线：

```text
xml_document_parser
```

IT 路线：

```text
xml_records_parser future
```

理想 UNS 输出：

```text
Title / NarrativeText / CodeBlock / Table candidate
metadata:
  root_tag
  namespace
  schema_ref optional
```

质量标准：

```text
1. 可解析 XML 保持结构。
2. 不可解析 XML 明确失败。
3. 大 XML 有 size/depth limit。
4. secret-like tags 不进入 public metadata。
```

---

### 5.5.6 JSON as document

扩展：

```text
.json
```

JSON 也有双重身份：

```text
UNS:
  文档 blob / 配置文档 / schema 文档

IT:
  records / Airbyte-like messages / source spec
```

UNS 策略：

```text
json_document_pretty_text
json_tree_document
```

理想输出：

```text
CodeBlock
NarrativeText summary
KeyValue elements future
```

禁止：

```text
不要把 JSON 文档路线误认为 IT records sync。
```

---

### 5.5.7 NDJSON as document

扩展：

```text
.ndjson
.jsonl
```

双重身份：

```text
UNS:
  文档化 logs / events text

IT:
  records stream
```

UNS 输出：

```text
CodeBlock
NarrativeText
Event-like elements future
```

IT 输出：

```text
RecordEnvelope
```

Route 必须基于 intent 决定。

---

### 5.5.8 CSV / TSV as document table

扩展：

```text
.csv
.tsv
```

双重身份：

```text
UNS:
  table document

IT:
  structured records
```

UNS 理想输出：

```text
Table
text_as_html
table_id
row_count
column_count
header_rows
```

Derived export：

```text
table.html
document.html
Markdown table if safe
```

质量标准：

```text
1. delimiter detection
2. quote handling
3. encoding
4. header inference
5. row/column count correctness
6. large table truncation policy
```

禁止：

```text
CSV module exists 不等于 record sync ready。
```

---

### 5.5.9 XLS / XLSX as document spreadsheet

扩展：

```text
.xls
.xlsx
```

双重身份：

```text
UNS:
  spreadsheet as workbook document

IT:
  sheets as records/tables
```

UNS 理想输出：

```text
SpreadsheetDocument
SheetNode
Table
text_as_html
cell ranges
sheet metadata
merged cell metadata
formula metadata optional
```

质量标准：

```text
1. 多 sheet 保留。
2. 表格区域识别。
3. header rows 判断。
4. merged cells 处理。
5. hidden sheets policy。
6. formulas 是否保留或计算明确。
7. large workbook policy。
```

Derived export：

```text
tables/*.html
document.html
tables/*.csv optional
```

---

### 5.5.10 DOC / DOCX

扩展：

```text
.doc
.docx
```

输入特点：

```text
paragraph
heading
list
table
image
header/footer
page breaks
comments/track changes future
```

策略：

```text
office_document_parser
unstructured_docx_backend
```

理想输出：

```text
Title
NarrativeText
ListItem
Table
Image
Header/Footer
PageBreak
DocTree
```

质量标准：

```text
1. heading hierarchy 保持。
2. list nesting 保持。
3. tables 保持结构。
4. images/captions 保留。
5. header/footer 不污染正文。
6. comments/track changes 有 policy。
```

---

### 5.5.11 ODT / RTF

扩展：

```text
.odt
.rtf
```

理想定位：

```text
office-like document
```

输出：

```text
Title
NarrativeText
ListItem
Table candidate
```

质量标准：

```text
1. 基础文本完整。
2. 列表/标题尽量保留。
3. 表格如果无法结构化，必须降级并记录 warning。
```

---

### 5.5.12 PPT / PPTX

扩展：

```text
.ppt
.pptx
```

输入特点：

```text
slides
titles
bullet lists
speaker notes
tables
images
charts
shapes
```

理想输出：

```text
SlideNode
Title
ListItem
NarrativeText
Table
Image
FigureCaption
SpeakerNote
```

DocTree：

```text
document
  slide 1
    title
    bullets
    image
    notes
  slide 2
    ...
```

质量标准：

```text
1. slide order 正确。
2. title/bullets 分离。
3. notes 可选保留。
4. images 与 captions 关联。
5. charts 至少输出 image ref + alt/description candidate。
```

---

### 5.5.13 PDF text

输入特点：

```text
digital text PDF
selectable text
possibly tables
possibly multi-column
```

策略：

```text
pdf_fast
pdf_text_layout_light
```

输出：

```text
Title candidate
NarrativeText
ListItem
Table candidate
PageBreak
metadata:
  page_number
```

质量标准：

```text
1. text extraction 完整。
2. page order 正确。
3. multi-column 不乱序。
4. table 不被严重打碎。
```

---

### 5.5.14 PDF layout-heavy

输入特点：

```text
academic paper
financial report
multi-column
headers/footers
figures/tables
footnotes
```

策略：

```text
pdf_hi_res
layout_aware
table_aware
postprocess_required
```

理想输出：

```text
DocTree
Title hierarchy
Paragraphs
Tables
Figures
Captions
Footnotes
References
```

质量标准：

```text
1. reading order score。
2. title hierarchy。
3. table extraction。
4. figure-caption association。
5. header/footer cleanup。
6. cross-page paragraph continuation。
```

---

### 5.5.15 Scanned PDF

输入特点：

```text
page images
no reliable selectable text
```

策略：

```text
pdf_ocr_only
ocr_layout
ocr_postprocess
optional_vlm_repair
```

理想输出：

```text
OCR blocks
Layout blocks
PublicElements
DocTree
OCR evidence
quality report
```

质量标准：

```text
1. OCR CER/WER。
2. bbox IoU。
3. reading order。
4. table extraction。
5. confidence threshold。
6. failure fallback。
```

---

### 5.5.16 Mixed PDF

输入特点：

```text
some pages digital text
some pages scanned
some embedded images
some tables
```

策略：

```text
pdf_hybrid
page_level_route
```

关键能力：

```text
per-page route decision
digital page -> fast/text path
scanned page -> OCR path
layout-heavy page -> hi_res path
```

质量标准：

```text
1. page-level strategy 记录在 evidence。
2. output order across mixed pages 正确。
3. fallback 不造成重复文本。
```

---

### 5.5.17 Image documents

扩展：

```text
.png
.jpg
.jpeg
.tiff
.tif
.bmp
.heic
```

输入类型：

```text
scanned document
photo document
screenshot
form
receipt
invoice
table image
```

策略：

```text
image_preflight
image_ocr
image_layout
optional_vlm
```

理想输出：

```text
OCR blocks
ImageRef
PublicElements
LayoutEvidence
TableCandidate
```

质量标准：

```text
1. orientation detection。
2. blur/noise handling。
3. OCR CER/WER。
4. bbox accuracy。
5. form/table recognition。
```

---

### 5.5.18 EML

扩展：

```text
.eml
```

输入特点：

```text
headers
plain body
HTML body
attachments
inline images
thread metadata
```

理想输出：

```text
EmailDocument
EmailHeader
NarrativeText
HTML body elements
AttachmentRef
ImageRef
```

Metadata：

```text
subject
from
to
cc
bcc
date
message_id
thread_id
attachments
```

安全：

```text
raw email headers may contain secrets
public metadata must be sanitized
```

---

### 5.5.19 MSG

扩展：

```text
.msg
```

类似 EML，但依赖 Outlook MSG parser。

质量标准：

```text
1. subject/from/to/date 正确。
2. body plain/html 提取。
3. attachment extraction。
4. unsupported encryption 明确失败。
```

---

### 5.5.20 EPUB

扩展：

```text
.epub
```

输入特点：

```text
packaged chapters
HTML content
metadata
images
table of contents
```

理想输出：

```text
BookDocument
Chapter nodes
Title
NarrativeText
ImageRef
TOC metadata
```

质量标准：

```text
1. chapter order。
2. TOC mapping。
3. embedded images。
4. metadata。
```

---

### 5.5.21 Code files

扩展示例：

```text
.py
.js
.ts
.java
.go
.rs
.cpp
.c
.h
.sql
.yaml
yml
toml
ini
sh
ps1
```

UNS 视角：

```text
code as document
```

输出：

```text
CodeBlock
NarrativeText for comments/docstrings
metadata:
  language
  line_count
```

质量标准：

```text
1. 保持 indentation。
2. 不破坏代码块。
3. 可按 functions/classes future segmentation。
4. 不把 code 当普通自然语言段落。
```

---

### 5.5.22 Archive / zip

扩展：

```text
.zip
.tar
.tar.gz
.7z future
```

Archive 不是文档本体，而是 source container。

处理：

```text
safe extraction
nested source artifacts
route each child file
preserve parent-child provenance
```

安全：

```text
zip-slip protection
max entries
max total size
max depth
unsupported entries
```

---

### 5.5.23 Audio / video transcript candidate

当前 UNS partition 中可能存在 audio stub。理想中 audio/video 不应混入普通文档 parser。

如果支持，应作为：

```text
transcription source/runtime
```

输出：

```text
TranscriptSegment
timestamp
speaker
confidence
```

但这是 future capability，不属于当前 document parser baseline。

---

## 5.6 文档类型覆盖矩阵

理想 UNS 应维护一张机器可读矩阵：

```text
DocumentTypeCapability:
  file_family
  extensions
  mime_types
  route_candidates
  default_strategy
  fallback_strategies
  parser_backend
  requires_ocr
  supports_layout
  supports_table
  supports_image
  supports_attachments
  supports_doctree
  supports_html_export
  supports_markdown_export
  evidence_outputs
  quality_metrics
  maturity
```

示例：

```text
PDF scanned:
  route_candidates: [UNS]
  default_strategy: pdf_ocr_only
  fallback: unsupported_if_ocr_disabled
  requires_ocr: true
  supports_layout: true
  supports_table: candidate
  supports_vlm: optional
  quality_metrics: CER, WER, bbox IoU, reading order, table F1
  maturity: depends on OCR backend and tests
```

```text
XLSX:
  route_candidates: [UNS, IT]
  default_strategy:
    if intent=parse_document -> UNS spreadsheet_document
    if intent=sync_records -> IT tabular_records
  supports_table: true
  supports_html_export: true
```

---

## 5.7 UNS Parser Strategy 层

文档类型只是输入分类，真正执行要靠 strategy。

### 5.7.1 safe_text_basic

适用：

```text
txt/log/simple text
```

特点：

```text
deterministic
no OCR
no network
no model
low risk
```

### 5.7.2 markdown_blocks

适用：

```text
md/markdown
```

特点：

```text
headings/lists/paragraphs/code/table future
```

### 5.7.3 html_dom

适用：

```text
HTML/web page/exported docs
```

特点：

```text
DOM parsing
boilerplate cleanup optional
table/image/link preservation
```

### 5.7.4 office_native

适用：

```text
docx/pptx/xlsx/odt/rtf
```

特点：

```text
preserve structure where possible
dependency-gated
fallback to unstructured backend
```

### 5.7.5 pdf_fast

适用：

```text
digital text PDF
low cost
text extraction
```

### 5.7.6 pdf_hi_res

适用：

```text
layout-heavy/table-heavy PDF
```

需要：

```text
layout model
table parser
higher cost
quality report
```

### 5.7.7 ocr_only

适用：

```text
scanned PDF
image documents
```

需要：

```text
OCR backend
image preprocessing
layout reconstruction
```

### 5.7.8 vlm_enriched

适用：

```text
high-complexity page
table repair
figure understanding
OCR correction
field extraction
```

条件：

```text
VLM policy allows
provider available
quality target requires
benchmark exists
```

### 5.7.9 hybrid_page_route

适用：

```text
mixed PDF
complex long documents
```

特点：

```text
per-page strategy
combine digital text/OCR/layout/VLM
dedupe text
preserve ordering
```

---

## 5.8 UNS Backend 层

Parser strategy 需要 backend。

### 5.8.1 Safe local backend

职责：

```text
text/markdown deterministic parser
no dependency
no network
no OCR
no model
```

### 5.8.2 Local Unstructured backend

职责：

```text
delegate to unstructured partition functions
support many document wrappers
dependency-gated
```

边界：

```text
backend available != all parser quality proven
```

### 5.8.3 HTTP Unstructured API backend

职责：

```text
send document to external/internal UNS API
receive partition result
```

边界：

```text
external service required
network policy required
credential policy required
```

### 5.8.4 OCR backend

职责：

```text
image/page OCR
layout blocks
confidence
```

### 5.8.5 MinerU-like backend candidate

职责：

```text
high-quality document parsing
layout/table/formula/image extraction
Markdown/HTML candidate
```

边界：

```text
must be provider-gated/dependency-gated
must pass corpus benchmark
```

### 5.8.6 VLM backend candidate

职责：

```text
page understanding
OCR correction
table repair
semantic structure
```

边界：

```text
not default
not canonical output writer
must map through DocTree/PublicElement
```

---

## 5.9 Element Normalization

不同 backend 输出必须归一化。

### 5.9.1 Normalization input

```text
raw parser element
OCR block
layout block
table candidate
VLM observation
office paragraph
HTML DOM node
spreadsheet cell range
email header/body
```

### 5.9.2 Normalization output

```text
NormalizedElement:
  source_element_id
  type
  text
  metadata
  evidence_refs
  order
  parent_hint
  page_span
  bbox
  confidence
```

### 5.9.3 Normalization rules

```text
1. stable type mapping
2. stable element_id
3. metadata sanitization
4. evidence refs not raw evidence
5. no secret-like keys
6. preserve source order when possible
7. preserve page and layout refs
```

---

## 5.10 PublicElementV1 层

`PublicElementV1` 是 row-level canonical public output。

### 5.10.1 Required fields

```text
schema_version
element_id
type
text
metadata
embeddings optional
```

### 5.10.2 Ideal additional refs

未来可通过 metadata 或 next version 支持：

```text
document_id
source_ref
evidence_ref
parent_id
order
page_span
bbox_ref
confidence
```

### 5.10.3 PublicElement 类型

```text
NarrativeText
Title
ListItem
Table
Image
PageBreak
UncategorizedText
CodeBlock future
FigureCaption future
Formula future
EmailHeader future
AttachmentRef future
SpreadsheetTable future
```

### 5.10.4 PublicElement 不应包含

```text
raw OCR payload
raw VLM response
provider prompt
credentials
internal trace
absolute internal path
debug-only data
```

---

## 5.11 DocTree 层

UNS 理想内核不能只停留在 flat elements。

### 5.11.1 为什么需要 DocTree

Flat elements 无法完整表达：

```text
标题层级
章节结构
列表嵌套
表格归属
图文关系
跨页段落
页眉页脚
脚注
引用
附录
```

DocTree 是：

```text
document-level coherent structure
```

### 5.11.2 DocTree 节点

```text
DocumentNode
SectionNode
TitleNode
ParagraphNode
ListNode
ListItemNode
TableNode
ImageNode
FigureNode
CaptionNode
CodeNode
FormulaNode
PageBreakNode
FootnoteNode
AttachmentNode
```

### 5.11.3 DocTree edges

```text
contains
follows
caption_of
references
continues
derived_from
same_table_as
same_section_as
```

### 5.11.4 DocTree 输出

```text
document_tree.json
document_tree.manifest.json
```

### 5.11.5 DocTree 是 HTML/Markdown 质量的基础

Markdown/HTML 不应从 raw parser elements 拼接，而应从 DocTree 渲染。

---

## 5.12 Table Runtime

表格必须是一等对象。

### 5.12.1 Table 输入来源

```text
HTML table
PDF table
DOCX table
XLSX sheet/table
CSV/TSV
OCR table image
VLM table candidate
```

### 5.12.2 TableNode

```text
TableNode:
  table_id
  caption
  rows
  columns
  cells
  header_rows
  header_columns
  merged_cells
  bbox
  page_span
  text_as_html
  confidence
  source_refs
```

### 5.12.3 Table output

```text
PublicElement(type=Table)
tables.jsonl
tables/<table_id>.html
tables/<table_id>.json
```

### 5.12.4 Table quality

```text
table detection precision/recall
cell precision/recall
merged cell accuracy
header detection
row/column count accuracy
HTML structure diff
```

---

## 5.13 Image / Figure Runtime

### 5.13.1 Image sources

```text
embedded image in PDF
embedded image in DOCX/PPTX
HTML img
standalone image file
email inline image
```

### 5.13.2 ImageNode

```text
ImageNode:
  image_id
  artifact_ref
  page_number
  bbox
  caption
  alt_text
  surrounding_text_refs
  detected_type
  confidence
```

### 5.13.3 Image Description

Image description is not always VLM-required.

Levels:

```text
L0 image ref only
L1 alt text / caption from source
L2 OCR around image
L3 VLM image description
L4 task-specific visual extraction
```

### 5.13.4 Output

```text
images.jsonl
images/<image_id>.png
PublicElement(type=Image)
FigureCaption
```

---

## 5.14 Formula / Code Runtime

### 5.14.1 Formula

Sources:

```text
PDF math
LaTeX source
OCR/VLM formula candidate
HTML MathML
```

Output:

```text
FormulaNode
PublicElement(type=Formula future)
LaTeX string
evidence refs
```

Quality:

```text
formula recognition accuracy
render equivalence
inline/block classification
```

### 5.14.2 Code

Sources:

```text
Markdown code fence
HTML pre/code
plain code file
PDF code block
DOCX code block
```

Output:

```text
CodeBlock
language
text
line_range
```

---

## 5.15 Email Runtime

Email must preserve both document and message semantics.

### 5.15.1 EmailDocument

```text
EmailDocument:
  subject
  from
  to
  cc
  bcc
  date
  message_id
  thread_id
  plain_body
  html_body
  attachments
  inline_images
```

### 5.15.2 Output

```text
EmailHeader element
NarrativeText body
HTML body parsed
AttachmentRef elements
ImageRef for inline images
```

### 5.15.3 Security

```text
headers can contain tokens
attachments can contain unsafe files
HTML can contain tracking pixels/scripts
```

---

## 5.16 Spreadsheet-as-document Runtime

Spreadsheet UNS route is not the same as IT records route.

### 5.16.1 SpreadsheetDocument

```text
WorkbookNode
SheetNode
TableNode
CellNode optional
FormulaRef optional
ChartImageRef optional
```

### 5.16.2 Key concerns

```text
multiple sheets
hidden sheets
merged cells
formulas
formatted values
raw values
wide tables
large files
```

### 5.16.3 Output

```text
tables.jsonl
sheet metadata
table.html
document.html
```

---

## 5.17 Presentation Runtime

### 5.17.1 Slide structure

```text
PresentationDocument
SlideNode
Title
BulletList
Image
Chart
SpeakerNote
Table
```

### 5.17.2 Output

```text
slide_order
slide titles
speaker notes optional
image refs
table refs
```

### 5.17.3 Quality

```text
slide order
title extraction
bullet grouping
speaker note handling
chart/image association
```

---

## 5.18 Post-parser Warnings

Every parser route should emit warnings.

Examples:

```text
dependency_missing
fallback_used
ocr_required_but_disabled
table_structure_low_confidence
layout_order_uncertain
truncated_large_table
unsupported_embedded_object
encrypted_document
partial_parse
```

Warnings go into:

```text
parser_report.json
quality_report.json
Public output warnings if public-safe
```

---

## 5.19 UNS Runtime Failure Taxonomy

UNS failures:

```text
unsupported_file_type
dependency_missing
file_too_large
binary_rejected
encrypted_document
parser_failed
ocr_failed
layout_failed
vlm_failed
postprocess_failed
artifact_write_failed
quality_below_threshold
```

Each failure must have:

```text
error_code
retryable
public_message
operator_detail
source_artifact_ref
route_decision_ref
evidence_ref
```

---

## 5.20 UNS Artifacts

Ideal UNS artifacts:

```text
source_artifact.json
route_decision.json
parser_report.json
elements.jsonl
elements.manifest.json
document_tree.json
tables.jsonl
images.jsonl
layout.jsonl
ocr_report.json
vlm_report.json
quality_report.json
chunks.jsonl
embeddings.jsonl
vector_payload.jsonl
document.md
document.html
document.txt
review.html
artifact_manifest.json
```

Each artifact has:

```text
artifact_id
artifact_kind
schema_version
producer
source_refs
sha256
visibility
```

---

## 5.21 Derived Export Requirements

### 5.21.1 Markdown

Purpose:

```text
LLM ingestion
RAG
simple review
portable text
```

Must preserve:

```text
title hierarchy
paragraphs
lists
tables if simple
code blocks
image refs
```

Limitations:

```text
complex layout may degrade
complex tables may need HTML
```

### 5.21.2 HTML

Purpose:

```text
human review
table preservation
layout-aware inspection
image/table/caption association
manual QA
```

HTML variants:

```text
document.html
table.html
review.html
```

`review.html` can include:

```text
bbox overlays
confidence badges
evidence refs
page navigation
source artifact refs
```

### 5.21.3 TXT

Purpose:

```text
search
fallback NLP
simple downstream
```

### 5.21.4 LaTeX

Purpose:

```text
scientific/math-heavy documents
formula preservation
```

Future-only unless formula runtime exists.

---

## 5.22 UNS Quality Matrix

Every document type must have quality entries.

### 5.22.1 General metrics

```text
element_count_match
element_type_accuracy
reading_order_score
metadata_accuracy
text_completeness
stable_element_id
```

### 5.22.2 Table metrics

```text
table_detection_precision
table_detection_recall
cell_precision
cell_recall
merged_cell_accuracy
header_detection_accuracy
html_structure_diff
```

### 5.22.3 OCR metrics

```text
CER
WER
field_exact_match
bbox_IoU
language_accuracy
confidence_calibration
```

### 5.22.4 Layout metrics

```text
region_class_accuracy
reading_order_score
multi_column_order_score
header_footer_filter_score
figure_caption_link_score
```

### 5.22.5 Render metrics

```text
markdown_semantic_diff
html_structure_diff
html_visual_review_score
doc_tree_hierarchy_score
```

---

## 5.23 UNS Test Matrix

Each document family should eventually have:

```text
unit tests
fixture tests
golden output tests
negative tests
dependency-missing tests
fallback tests
quality benchmark tests
artifact tests
security tests
```

Examples:

```text
PDF scanned:
  OCR fixture
  layout fixture
  golden elements
  OCR quality
  fallback when OCR disabled

XLSX:
  multi-sheet fixture
  merged cell fixture
  large table fixture
  UNS vs IT route test

Email:
  eml fixture
  msg fixture
  attachment fixture
  HTML body fixture
  secret header redaction test
```

---

## 5.24 UNS Runtime Readiness Levels

For every document type:

```text
L0 not present
L1 module entry only
L2 wrapper/stub exists
L3 source implementation observed
L4 local fixture proven
L5 golden output proven
L6 quality benchmark proven
L7 operator supported
L8 production candidate
L9 production supported
```

Example:

```text
pdf.py wrapper exists:
  L2 wrapper exists

PDF parser with fixture tests:
  L4 local fixture proven

PDF table benchmark:
  L6 quality benchmark proven

Production PDF pipeline:
  L9 production supported
```

---

## 5.25 UNS 与当前 source-ledger 的关系

Current source ledger proves:

```text
1. uns-stream package exists with source/backend/partition/chunk/embed/vector/OCR seam modules.
2. safe local text/Markdown partition has local implementation observed.
3. PublicElementV1 JSONL bridge has local implementation observed.
4. many partition modules are wrappers or stubs.
5. VLM is not current runtime.
6. OCR quality is unknown.
```

Ideal UNS requires:

```text
1. file-type matrix
2. parser strategy matrix
3. backend maturity matrix
4. OCR/Layout runtime
5. VLM/provider gate
6. postprocess / DocTree
7. table/image/formula/code/email/spreadsheet runtime
8. HTML/Markdown/TXT/LaTeX derived exports
9. quality benchmark
10. production readiness
```

The gap is explicit and must not be hidden.

---

## 5.26 UNS 不可过度声明列表

Do not claim:

```text
1. all 25+ document types are supported because wrappers exist.
2. PDF quality is good because pdf.py exists.
3. image OCR works because image.py exists.
4. OCR quality is proven because OCR seam exists.
5. VLM works because VLM contracts exist.
6. Markdown is canonical output because Markdown input exists.
7. HTML export works because HTML parser exists.
8. table extraction is reliable because Table element exists.
9. vector runtime exists because vector staging exists.
10. document runtime platform exists because partition_file exists.
```

Allowed claims must be narrow:

```text
wrapper exists
backend facade exists
dependency-gated parser path exists
local implementation observed
quality unknown
production not supported from source
```

---

## 5.27 UNS 理想完成标准

UNS Document Runtime reaches ideal baseline when:

```text
1. All target file families have explicit route entries.
2. All parser strategies are registered with maturity.
3. All wrappers/stubs are classified.
4. All parser outputs normalize to PublicElementV1 or explicit unsupported.
5. DocTree exists for structured documents.
6. Table/Image/Formula/Code/Email/Spreadsheet are first-class nodes.
7. OCR/Layout pipeline exists with quality metrics.
8. VLM enrichment is gated and mapped, not raw.
9. HTML/Markdown/TXT exports are derived from DocTree.
10. Artifacts/evidence are versioned and linked.
11. Golden fixtures exist per document family.
12. Quality benchmarks exist for OCR/table/layout/DocTree.
13. Fallback/unsupported behavior is structured.
14. Security redaction is enforced.
15. Production readiness is separately gated.
```

---

## 5.28 Part 05 结论

UNS 理想内核不是：

```text
partition_file + elements
```

而是完整文档智能运行时：

```text
SourceArtifact
  -> RouteDecision
  -> Parser/Backend
  -> OCR/Layout when needed
  -> VLM when allowed
  -> Element normalization
  -> Post-processing
  -> DocTree
  -> PublicElementV1
  -> Tables/Images/Layout refs
  -> Derived HTML/Markdown/TXT/LaTeX
  -> Chunks/Embeddings/Vector staging
  -> Quality/Evidence reports
```

UNS 的目标是：

```text
把所有 document-like 输入变成可验证、可追踪、可渲染、可索引、可交付的文档结构。
```

最重要的原则：

```text
文档类型覆盖必须是 matrix；
parser strategy 必须有 maturity；
OCR/VLM 必须 gated；
postprocess/DocTree 是高质量文档解析的核心；
HTML/Markdown 是 derived export；
source evidence、behavior proof、quality benchmark、production readiness 必须分开。
```

[Part 05 完]
下一批：Part 06 — UNS Parser / Backend / Strategy Layer
