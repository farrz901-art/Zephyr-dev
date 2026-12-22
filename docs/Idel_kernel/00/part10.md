# Zephyr Ideal Kernel Blueprint v1 — Part 10

# Derived Export Plane：HTML / Markdown / TXT / LaTeX

## 10.1 本批范围

本批定义 Zephyr 理想内核中的 **Derived Export Plane**。

前面几批已经定义：

```text id="p4n7d8"
Part 05:
  UNS Document Runtime：文档类型全覆盖

Part 06:
  UNS Parser / Backend / Strategy Layer

Part 07:
  OCR / Layout Plane

Part 08:
  VLM / Model Provider Plane

Part 09:
  Post-processing / DocTree Plane
```

Part 10 解决下一个关键问题：

```text id="3thqh2"
Zephyr 最终如何把 canonical document structure 渲染成 HTML、Markdown、TXT、LaTeX、table.html、review.html 等可用格式？
```

本批必须明确：

1. Derived Export 是从 canonical output / DocTree / TableNode / ImageNode 渲染出来的派生产物。
2. Markdown、HTML、TXT、LaTeX 不是同一层能力。
3. HTML 不只是“把文本包进 `<p>`”，而是表格、图片、标题、证据、review UI 的关键格式。
4. Markdown 适合 RAG / LLM ingestion，但不适合作为复杂表格、版面、图文关系的唯一真相。
5. TXT 是 fallback/search/simple NLP 格式，不应保留复杂结构。
6. LaTeX 是公式/论文/技术文档的高保真可选导出，不应默认启用。
7. table.html 应从 TableNode 生成，而不是从 OCR raw text 或 LLM summary 生成。
8. review.html 应从 DocTree + LayoutEvidence + Confidence + Evidence refs 生成，服务人工校验。
9. Derived Export 必须保留 source refs / evidence refs / node refs，以服务审计、RAG citation、debug。
10. Derived Export 的质量必须有 render diff / structural diff / semantic diff / citation traceability 指标。

本批不展开：

* IT structured sync。
* Ingest execution / destination delivery。
* 全局 benchmark authority。
* API product surface。
* Security governance 全量设计。

这些会在后续 Part 展开。

---

## 10.2 Derived Export Plane 的一句话定义

Derived Export Plane 是：

```text id="2tj0vr"
Zephyr 中负责把 canonical document structures 渲染成面向人类阅读、LLM ingestion、RAG 检索、人工校验、审计和下游系统消费的派生格式的输出层。
```

它的输入是：

```text id="rihj1j"
PublicElementV1
DocTree
SectionTree
TableNode
ImageNode
FormulaNode
CodeNode
LayoutEvidence
OCR/VLM/Postprocess evidence
```

它的输出是：

```text id="avx82n"
document.md
document.html
document.txt
document.latex
tables/<table_id>.html
tables/<table_id>.json
images manifest
review.html
render_report.json
```

它的核心原则是：

```text id="z96u2d"
Derived Export 是渲染结果，不是 canonical truth。
```

canonical truth 应该是：

```text id="d2i2r5"
PublicElementV1
DocTree
TableNode
ImageNode
Artifact/Evidence
```

而不是：

```text id="1cvdqy"
某个模型输出的 Markdown
某个 OCR 拼接的 TXT
某个 parser raw HTML
某个 LLM summary
```

---

## 10.3 Derived Export Plane 不是什么

### 10.3.1 Derived Export 不是 parser

错误：

```text id="24ko0x"
PDF -> model -> Markdown
Markdown 就是 parser output
```

正确：

```text id="xgahxq"
PDF
  -> parser/OCR/layout/VLM candidates
  -> NormalizedElement
  -> DocTree/TableNode/ImageNode
  -> Derived Markdown
```

### 10.3.2 Derived Export 不是 canonical data

Markdown/HTML/TXT/LaTeX 都是视图。

如果需要回溯 truth，应回到：

```text id="hq2a6h"
DocTree node
PublicElement
TableNode
EvidenceRef
SourceArtifact
```

### 10.3.3 Derived Export 不是 VLM raw output

错误：

```text id="0ec3q5"
Qwen3-VL 输出一段 Markdown
  -> 直接保存 document.md
```

正确：

```text id="6nrpua"
Qwen3-VL 输出 repair/description candidate
  -> validation
  -> DocTree enrichment
  -> MarkdownRenderer 生成 document.md
```

### 10.3.4 Derived Export 不是 Table Description

Table Description 是表格摘要。
Table HTML 是表格结构渲染。
二者不同。

```text id="e696pf"
TableNode
  -> table.html

TableNode
  -> TableDescriptionProvider
  -> table summary
```

### 10.3.5 Derived Export 不是 Chunker

Chunker 面向 retrieval；Derived Export 面向格式渲染。

虽然 Markdown 可以用于 LLM ingestion，但 chunking 应该基于 DocTree，而不是直接把 Markdown 切片。

---

## 10.4 当前 Zephyr 地基与理想目标分离

当前可以作为地基的能力：

```text id="wcnngu"
1. PublicElementV1 JSONL bridge 源码地基。
2. UNS parser/backend/wrapper 源码地基。
3. OCR seam 和 image preflight 源码地基。
4. Chunk/embedding/vector staging 源码地基。
5. Core 中 public/output/artifact 相关 contract 地基。
```

当前不能宣称：

```text id="4b6yfm"
1. document.html 已完整生成。
2. document.md 已作为 DocTree render 完成。
3. table.html 已从 TableNode 稳定生成。
4. review.html 已存在。
5. LaTeX export 已存在。
6. HTML/Markdown render 有 golden benchmark。
7. Derived export 能完整保留图文/表格/公式/脚注。
8. Markdown 输出接近 MinerU 质量。
9. HTML 输出接近人工排版质量。
10. Derived export 已 production-supported。
```

理想目标：

```text id="v18mbr"
以 DocTree + TableNode + ImageNode + Evidence 为 canonical structure，
稳定生成 HTML / Markdown / TXT / LaTeX / review.html / table.html 等派生格式。
```

---

## 10.5 Derived Export 的输出分类

Zephyr 理想导出至少分 7 类。

```text id="ymewrx"
1. document.md
2. document.html
3. document.txt
4. document.latex
5. tables/<table_id>.html
6. review.html
7. render_report.json
```

此外可以配套：

```text id="uuktwd"
tables/<table_id>.json
images manifest
assets/
page thumbnails
layout overlay assets
```

---

## 10.6 Canonical vs Derived

### 10.6.1 Canonical outputs

Canonical outputs 是可计算真相层。

```text id="dpa1hj"
elements.jsonl
document_tree.json
tables.jsonl
images.jsonl
layout.jsonl
chunks.jsonl
```

它们应该：

```text id="8svgox"
schema-stable
versioned
machine-readable
validated
diffable
traceable
```

### 10.6.2 Derived outputs

Derived outputs 是视图层。

```text id="r799xv"
document.md
document.html
document.txt
document.latex
review.html
table.html
```

它们应该：

```text id="x5j8qb"
reproducible
source-linked
render-policy-specific
quality-measured
safe to regenerate
```

### 10.6.3 Derived outputs 不应承担

```text id="e92tcf"
唯一真相
唯一 evidence
唯一 public API schema
唯一 RAG source
唯一 table structure
```

尤其是 Markdown：

```text id="l1u7vp"
Markdown 适合 RAG/LLM ingestion，
但复杂表格/布局/图文关系不能只靠 Markdown 表达。
```

---

## 10.7 ExportRenderer 总接口

理想渲染器接口：

```text id="uz0sth"
ExportRenderer:
  renderer_id
  output_format
  supported_node_types
  render(input, policy, context) -> RenderResult
  validate(render_result) -> RenderValidationResult
```

### 10.7.1 ExportInput

```text id="m5gi2d"
ExportInput:
  document_id
  doc_tree
  public_elements
  tables
  images
  formulas
  code_blocks
  layout_evidence
  evidence_refs
  source_artifact_refs
```

### 10.7.2 ExportPolicy

```text id="f61da4"
ExportPolicy:
  output_format
  include_metadata
  include_evidence_refs
  include_confidence
  include_page_breaks
  include_images
  include_tables
  include_layout_overlays
  include_internal_debug
  public_safe
  max_table_rows_inline
  large_table_policy
  image_policy
  formula_policy
  citation_policy
```

### 10.7.3 RenderResult

```text id="yh2toj"
RenderResult:
  schema_version
  document_id
  output_format
  artifact_ref
  node_ref_map
  source_ref_map
  evidence_ref_map
  warnings
  metrics
  render_policy_hash
```

### 10.7.4 RenderValidationResult

```text id="50ekvk"
RenderValidationResult:
  valid
  errors
  warnings
  missing_nodes
  unsupported_nodes
  broken_refs
  unsafe_content_removed
```

---

## 10.8 Markdown Export

### 10.8.1 Markdown 的定位

Markdown 是：

```text id="8tzhfg"
面向 LLM/RAG/simple review 的轻量派生格式。
```

适合：

```text id="lxwv5x"
标题层级
段落
列表
简单表格
代码块
引用
轻量图片引用
RAG ingestion
human-readable text review
```

不适合单独表达：

```text id="vlrrwv"
复杂表格
复杂版面
多栏布局
bbox
图片区域
公式高保真
跨页证据
置信度 overlay
```

### 10.8.2 Markdown 输入

MarkdownRenderer 应消费：

```text id="aw3tv7"
DocTree
SectionTree
TableNode
ImageNode
FormulaNode
CodeNode
PublicElement
```

不应消费：

```text id="b1govi"
raw OCR text
raw VLM markdown
raw parser markdown
```

除非这些 raw outputs 已经被映射到 DocTree。

### 10.8.3 Markdown 输出规则

#### TitleNode

```text id="j59gbp"
H1 -> # title
H2 -> ## title
H3 -> ### title
```

#### ParagraphNode

```text id="ls3m9o"
paragraph text separated by blank line
```

#### ListNode

```text id="huxxre"
ordered / unordered / nested list
```

#### TableNode

Policy-driven:

```text id="5nmf13"
small simple table:
  render Markdown table

complex table:
  insert table reference and link to table.html

large table:
  summary + table artifact link
```

#### ImageNode

```text id="xzomb9"
![caption or alt](images/<id>)
```

or if images are not included:

```text id="ncpqzc"
[Image: caption, see image artifact <id>]
```

#### FormulaNode

Policy-driven:

```text id="mucv25"
inline formula -> $...$
block formula -> $$...$$
unknown formula -> [Formula image: ref]
```

#### CodeNode

````text id="wvp47f"
```language
code
````

````

The actual fenced code block must be escaped correctly in implementation.

### 10.8.4 Markdown metadata

At top, optional frontmatter:

```text id="udl6xe"
---
document_id: ...
source_id: ...
schema_version: ...
generated_at: ...
---
````

For public-safe output, avoid:

```text id="0psn5f"
internal local paths
raw credentials
provider prompts
raw evidence
```

### 10.8.5 Markdown node map

Markdown export must emit a sidecar map:

```text id="phkyyx"
document.md.map.json:
  markdown_span
  doc_node_ref
  source_element_refs
  page_span
  evidence_refs
```

This is needed for RAG citation and debug.

### 10.8.6 Markdown quality metrics

```text id="cbjdy6"
heading_preservation
paragraph_order
list_nesting_accuracy
table_render_policy_correctness
image_ref_integrity
citation_traceability
semantic_diff
```

### 10.8.7 Markdown forbidden shortcuts

```text id="e5bmmg"
Do not accept raw model Markdown as final.
Do not render complex table as broken Markdown table.
Do not drop table/image/formula without warning.
Do not remove page/source refs.
```

---

## 10.9 HTML Export

### 10.9.1 HTML 的定位

HTML 是 Zephyr 高保真文档视图的核心 derived export。

适合：

```text id="c249ev"
table preservation
human review
document preview
layout-aware display
image/table/caption association
manual QA
debugging
```

HTML 比 Markdown 更适合：

```text id="12p1t5"
复杂表格
图片与图注
嵌套结构
保留 node refs
review overlays
confidence badges
```

### 10.9.2 HTML 输入

HTMLRenderer 应消费：

```text id="jmpz0v"
DocTree
TableNode
ImageNode
FormulaNode
CodeNode
LayoutEvidence
ConfidenceSummary
```

### 10.9.3 HTML 输出结构

理想 document.html：

```text id="h11qwi"
<html>
  <head>
    metadata
    styles
  </head>
  <body>
    <article data-document-id="...">
      sections
      paragraphs
      lists
      tables
      figures
      formulas
      code
    </article>
  </body>
</html>
```

### 10.9.4 HTML node attributes

Each rendered block should include:

```text id="cyfvjh"
data-node-id
data-source-element-refs
data-page-span
data-confidence
data-evidence-ref optional
```

Public-safe mode may reduce or hash some refs.

### 10.9.5 Section render

```text id="8rg4vq"
<section data-node-id="...">
  <h1>...</h1>
  ...
</section>
```

### 10.9.6 Paragraph render

```text id="legfgk"
<p data-node-id="...">...</p>
```

### 10.9.7 List render

```text id="nrywi5"
<ul> / <ol>
  <li>...</li>
</ul>
```

### 10.9.8 Table render

Tables should render from TableNode.

```text id="vfeeeh"
<table data-table-id="...">
  <caption>...</caption>
  <thead>...</thead>
  <tbody>...</tbody>
</table>
```

Support:

```text id="61n28z"
rowspan
colspan
header rows
caption
source cell refs
confidence class
```

### 10.9.9 Image render

```text id="l8ywzg"
<figure data-image-id="...">
  <img src="..." alt="..." />
  <figcaption>...</figcaption>
</figure>
```

### 10.9.10 Formula render

```text id="jqukb9"
<span class="formula-inline">...</span>
<div class="formula-block">...</div>
```

If LaTeX confidence low:

```text id="f4i4qr"
render formula image ref with warning
```

### 10.9.11 Code render

```text id="f5maj6"
<pre><code class="language-...">...</code></pre>
```

### 10.9.12 HTML sanitization

HTML export must sanitize:

```text id="z8g9p0"
script tags
inline event handlers
external tracking links
unsafe URLs
raw embedded credentials
```

### 10.9.13 HTML quality metrics

```text id="0oad9q"
HTML structural diff
table HTML tree edit distance
node coverage
broken refs
image refs valid
caption binding correctness
render warning count
```

---

## 10.10 table.html Export

### 10.10.1 table.html 的定位

table.html 是表格结构的高保真派生输出。

它不是 summary，不是 OCR raw text，不是 Markdown table fallback。

它从：

```text id="gakpva"
TableNode
```

生成。

### 10.10.2 输入

```text id="lok1vg"
TableNode:
  caption
  rows
  columns
  cells
  header_rows
  merged_cells
  page_span
  source_refs
  confidence
```

### 10.10.3 输出

```text id="w4ozvt"
tables/<table_id>.html
tables/<table_id>.json
```

### 10.10.4 table.html 必须保留

```text id="f0rw61"
rowspan
colspan
header rows
caption
cell source refs
page refs
low confidence cell class
```

### 10.10.5 Large table policy

For large tables:

```text id="iul0vv"
full table artifact
document.html inline preview
Markdown summary/reference
```

### 10.10.6 Table render warnings

```text id="v3284e"
merged_cell_uncertain
header_low_confidence
truncated_large_table
multi_page_table_merged
cell_text_low_confidence
```

### 10.10.7 Table HTML quality

```text id="xeo9kj"
row_count_accuracy
column_count_accuracy
cell_F1
merged_cell_accuracy
header_accuracy
HTML tree diff
numeric exact match
```

---

## 10.11 review.html Export

### 10.11.1 review.html 的定位

review.html 是 Zephyr 人工校验与调试视图。

它不是普通 public document view。

用途：

```text id="gd7eij"
manual QA
OCR/Layout review
table review
image-caption review
low-confidence inspection
source evidence inspection
```

### 10.11.2 输入

```text id="qs8zv2"
DocTree
LayoutEvidence
OCRPageResult
TableNode
ImageNode
ConfidenceSummary
ParserReport
PostprocessReport
```

### 10.11.3 功能

```text id="4kpvpe"
page thumbnails
bbox overlays
confidence highlights
node-to-source mapping
table cell evidence
image/caption relation
warnings panel
raw evidence links internal
```

### 10.11.4 Visibility

review.html 默认是 operator/internal artifact。

不应公开给普通 end user，除非经过安全模式裁剪。

### 10.11.5 review.html 安全

必须隐藏：

```text id="c59gye"
raw credentials
internal absolute paths
raw provider prompts
raw provider responses
sensitive permission snapshots
```

---

## 10.12 TXT Export

### 10.12.1 TXT 的定位

TXT 是最简单派生输出。

适合：

```text id="4rrkuq"
fallback search
simple NLP
debug
plain text archive
```

不适合：

```text id="jmbmic"
tables
images
layout
formulas
code formatting
DocTree hierarchy
citation-rich RAG
```

### 10.12.2 TXT 输入

```text id="jpd5wg"
DocTree reading order
```

### 10.12.3 TXT 输出规则

```text id="4zinvg"
headings as plain lines
paragraphs separated by blank lines
lists as plain bullets
tables as TSV-like fallback or reference
images as [Image: caption]
formulas as plain text or [Formula]
```

### 10.12.4 TXT sidecar map

TXT should also have:

```text id="tldrrn"
document.txt.map.json
```

Mapping text spans to node refs.

### 10.12.5 TXT quality

```text id="y02ouv"
text completeness
reading order
section boundary preservation
table fallback warning
```

---

## 10.13 LaTeX Export

### 10.13.1 LaTeX 的定位

LaTeX 是高保真技术/学术文档派生格式。

适合：

```text id="2apozq"
formula-heavy papers
scientific documents
math-heavy notes
technical reports
```

不适合默认所有文档。

### 10.13.2 输入要求

LaTeX export 需要：

```text id="9lk7ta"
FormulaNode
SectionTree
TableNode
FigureNode
Citation/Reference nodes optional
```

如果 FormulaNode 不可靠，不应强行生成 LaTeX。

### 10.13.3 输出

```text id="6u7967"
document.tex
figures/
tables/
references optional
```

### 10.13.4 Render policy

```text id="9pm4lv"
inline formulas
block equations
section headings
tables
figures
captions
references optional
```

### 10.13.5 Low-confidence formula

If formula recognition confidence is low:

```text id="ixhwkb"
render as image ref or comment
```

Do not hallucinate LaTeX.

### 10.13.6 LaTeX quality

```text id="ed813b"
compile success
formula accuracy
table compile/render quality
figure refs
section hierarchy
```

---

## 10.14 Image / Asset Export

Derived export needs asset handling.

### 10.14.1 Image assets

```text id="xkkfhc"
images/<image_id>.png
images/<image_id>.jpg
```

### 10.14.2 Asset manifest

```text id="qxu3ff"
assets_manifest.json:
  asset_id
  asset_kind
  path
  sha256
  source_ref
  public_safe
```

### 10.14.3 Policies

```text id="5no7qp"
embed images
link images
omit images
thumbnail only
internal only
```

### 10.14.4 Image descriptions

Image descriptions can appear in Markdown/HTML only if validated and policy allows.

---

## 10.15 Formula Export

Formula export depends on FormulaNode.

### 10.15.1 Markdown

```text id="rem98r"
inline: $...$
block: $$...$$
```

### 10.15.2 HTML

```text id="vrh7z5"
<span class="formula-inline">
<div class="formula-block">
```

May include MathJax-compatible syntax if policy allows.

### 10.15.3 LaTeX

Native formula output.

### 10.15.4 Low confidence

```text id="5rw2ah"
fallback to image ref
emit formula_low_confidence warning
```

---

## 10.16 Code Export

CodeNode should render consistently.

### Markdown

```text id="gxku1t"
fenced code block
language hint
```

### HTML

```text id="mwz5jp"
pre/code block
escaped HTML
```

### TXT

```text id="ywq0v6"
plain code with indentation preserved
```

### LaTeX

```text id="3qt99x"
verbatim/listings/minted depending policy
```

Must preserve:

```text id="x65dw7"
indentation
line breaks
special characters escaped
```

---

## 10.17 Footnotes / References Export

### Markdown

```text id="k83z67"
footnote syntax if policy supports
or plain reference block
```

### HTML

```text id="kqm6ed"
sup links
footnote section
```

### TXT

```text id="37mrea"
inline marker + footnote block
```

### LaTeX

```text id="9fgyy3"
\footnote{}
bibliography optional
```

Footnote evidence should remain linked to original source nodes.

---

## 10.18 Export Mapping Sidecars

Every derived export should include sidecar mapping.

### 10.18.1 Markdown map

```text id="uxm3ds"
document.md.map.json
```

Fields:

```text id="9ij6pk"
markdown_start
markdown_end
doc_node_id
source_element_refs
page_span
evidence_refs
```

### 10.18.2 HTML map

HTML can embed attributes and also emit sidecar:

```text id="hxow8z"
document.html.map.json
```

### 10.18.3 TXT map

```text id="4mh5h6"
document.txt.map.json
```

### 10.18.4 Table map

```text id="41gr9l"
tables/<id>.html.map.json
```

### 10.18.5 Purpose

```text id="2xqbsh"
RAG citation
manual review
debug
source traceability
layout overlay
field extraction grounding
```

---

## 10.19 RenderReport

Every export run should emit RenderReport.

```text id="d0lt7j"
RenderReport:
  schema_version
  document_id
  output_format
  renderer_id
  input_doc_tree_ref
  output_artifact_ref
  node_count
  rendered_node_count
  skipped_node_count
  unsupported_node_types
  warnings
  errors
  render_policy_hash
  validation_result
```

### 10.19.1 Warning examples

```text id="nv95lr"
complex_table_rendered_as_link
image_omitted_by_policy
formula_low_confidence
unsupported_node_type
missing_asset
low_confidence_node
public_sanitization_applied
```

---

## 10.20 Render Validation

Derived export must be validated.

### 10.20.1 Common checks

```text id="inlhdy"
all required nodes considered
no broken asset links
no broken table links
no raw internal path in public output
no secret-like metadata
output file exists
map file exists
artifact hash exists
```

### 10.20.2 Markdown checks

```text id="epkcr8"
heading hierarchy valid
code fences balanced
table fallback policy applied
image refs valid
```

### 10.20.3 HTML checks

```text id="apgqrv"
sanitized HTML
valid links
table tags balanced
no scripts
no unsafe event handlers
```

### 10.20.4 LaTeX checks

```text id="wsookh"
escape special chars
formula syntax confidence
compile optional
```

---

## 10.21 Export Quality Metrics

### 10.21.1 Node coverage

```text id="8j4yx9"
rendered_nodes / total_doc_nodes
```

### 10.21.2 Structure preservation

```text id="08y090"
heading hierarchy preservation
list nesting preservation
table structure preservation
image-caption preservation
formula preservation
```

### 10.21.3 HTML structure diff

Compare rendered HTML to golden.

### 10.21.4 Markdown semantic diff

Compare Markdown structure to golden Markdown or DocTree projection.

### 10.21.5 Citation traceability

```text id="jjdsfg"
percentage of rendered blocks with valid source refs
```

### 10.21.6 Large table handling correctness

```text id="4ribdo"
large table linked
not truncated silently
not rendered as broken Markdown
```

---

## 10.22 Derived Export for RAG

### 10.22.1 Markdown for RAG

Markdown is useful for LLM ingestion, but should not be only source.

Correct RAG input should include:

```text id="pfnsgf"
chunk text
source node refs
page refs
table refs
image description refs
evidence refs
```

### 10.22.2 HTML for RAG review

HTML is useful for human inspection and table review.

### 10.22.3 Table-aware RAG

Tables should enter RAG as:

```text id="uh59fw"
TableNode structure
table.html
table description
selected table chunks
cell refs
```

not only as plain Markdown table.

### 10.22.4 Image-aware RAG

Images enter RAG as:

```text id="obkx9c"
ImageNode
caption
validated image description
source refs
```

---

## 10.23 Export Policies

### 10.23.1 Public export policy

```text id="4f6jya"
public_safe = true
include_internal_evidence = false
include_raw_provider = false
include_absolute_paths = false
sanitize_html = true
```

### 10.23.2 Operator export policy

```text id="br5z32"
include_confidence = true
include_warnings = true
include_node_refs = true
include_layout_refs = true
```

### 10.23.3 Review export policy

```text id="hpeali"
include_bbox = true
include_confidence = true
include_evidence_refs = true
include_overlay_assets = true
internal_only = true
```

### 10.23.4 RAG export policy

```text id="mhi1it"
include_section_paths = true
include_source_refs = true
preserve_tables_as_refs = true
include_image_descriptions = if validated
```

---

## 10.24 Export Failure Taxonomy

Failures:

```text id="cdr9ao"
doc_tree_missing
unsupported_node_type
table_render_failed
image_asset_missing
formula_render_failed
html_sanitization_failed
markdown_render_failed
latex_compile_failed
map_generation_failed
secret_safety_failed
output_write_failed
```

Each failure includes:

```text id="40nsg7"
error_code
retryable
node_ref
renderer_id
public_message
operator_detail
fallback_available
```

---

## 10.25 Export Fallbacks

### 10.25.1 HTML render fails

Fallback:

```text id="l0of1r"
try minimal HTML
or emit render_failed report
```

### 10.25.2 Markdown table too complex

Fallback:

```text id="6mzh1z"
link to table.html
insert summary
emit warning
```

### 10.25.3 Image missing

Fallback:

```text id="k03ov5"
render image placeholder
keep caption
emit missing_asset warning
```

### 10.25.4 Formula low confidence

Fallback:

```text id="icqcl6"
render formula image reference
emit warning
```

### 10.25.5 LaTeX unsupported node

Fallback:

```text id="2fw9eh"
comment block
plain text fallback
emit unsupported_node warning
```

---

## 10.26 Export Security

### 10.26.1 HTML security

Must remove:

```text id="jdqo67"
script
iframe unless allowed
event handlers
javascript: URLs
tracking pixels if policy requires
```

### 10.26.2 Metadata security

Must not expose:

```text id="uk6jmc"
raw credentials
internal filesystem absolute paths
provider prompts
raw provider responses
permission snapshots
```

### 10.26.3 Link security

External links should be marked and optionally disabled.

### 10.26.4 Review artifact security

review.html is internal by default.

---

## 10.27 Export Artifacts

Ideal artifacts:

```text id="q7b5mr"
exports/
  document.md
  document.md.map.json
  document.html
  document.html.map.json
  document.txt
  document.txt.map.json
  document.tex
  document.tex.map.json
  review.html
  review.html.map.json
  tables/
    table_<id>.html
    table_<id>.html.map.json
    table_<id>.json
  assets/
    images/
    page_thumbnails/
  render_report.json
```

### 10.27.1 Manifest integration

ArtifactManifest should include all exports.

```text id="7nhnky"
artifact_kind
visibility
sha256
producer
source_refs
schema_version
```

---

## 10.28 ExportRenderer Module Layout

Ideal module layout:

```text id="wsmn06"
uns_stream/export/
  __init__.py
  models.py
  policy.py
  renderer_base.py
  markdown.py
  html.py
  text.py
  latex.py
  table_html.py
  review_html.py
  assets.py
  maps.py
  validation.py
  report.py
```

### 10.28.1 models.py

Defines RenderInput, RenderResult, RenderReport.

### 10.28.2 policy.py

Defines ExportPolicy.

### 10.28.3 renderer_base.py

Defines renderer interface.

### 10.28.4 markdown.py

DocTree -> Markdown.

### 10.28.5 html.py

DocTree -> document.html.

### 10.28.6 table_html.py

TableNode -> table.html.

### 10.28.7 review_html.py

DocTree + evidence -> review.html.

### 10.28.8 maps.py

Generates span/node/source maps.

### 10.28.9 validation.py

Checks rendered output.

---

## 10.29 Export Interface

```text id="o8efkb"
render_document_exports(
  postprocess_result: DocumentPostprocessResult,
  export_policy: ExportPolicy,
  context: ExportContext,
) -> ExportBundle
```

### 10.29.1 ExportBundle

```text id="ork5et"
ExportBundle:
  schema_version
  document_id
  artifacts
  render_reports
  warnings
  errors
```

### 10.29.2 ExportContext

```text id="557sr1"
ExportContext:
  output_dir
  public_safe
  asset_policy
  evidence_policy
  path_policy
```

---

## 10.30 Derived Export 与 Ingest 的边界

Ingest should not implement render logic.

Correct:

```text id="ht4jv8"
UNS export layer renders artifacts.
Ingest receives artifact refs and delivers them.
```

Incorrect:

```text id="4vetcs"
Destination renders table.html.
Ingest runner builds Markdown.
Worker writes review.html manually.
```

Ingest orchestrates. Export layer renders.

---

## 10.31 Derived Export 与 Core 的边界

Core should define:

```text id="qgcozk"
ExportArtifactRef
RenderReport
ExportPolicy maybe
PublicArtifactView
```

Core should not implement:

```text id="r3gpqg"
MarkdownRenderer
HTMLRenderer
LaTeXRenderer
review.html generation
```

---

## 10.32 Derived Export 与 Model Provider 的边界

Provider may generate candidates.

Renderer produces final export.

Example:

```text id="6kxs04"
MinerU markdown candidate
  -> adapter
  -> DocTreeCandidate
  -> DocTree
  -> MarkdownRenderer
  -> document.md
```

Do not:

```text id="44bx77"
save MinerU raw markdown directly as canonical document.md
```

unless explicitly marked:

```text id="xxts2i"
raw_provider_candidate.md internal evidence
```

---

## 10.33 Derived Export Maturity Levels

```text id="r2oerv"
L0 not present
L1 contract only
L2 renderer module exists
L3 source implementation observed
L4 fixture-proven render
L5 golden render proven
L6 render quality benchmark proven
L7 operator-supported
L8 production candidate
L9 production-supported
```

Each format matures independently.

```text id="thys1y"
Markdown L5 does not imply HTML L5.
HTML L5 does not imply LaTeX L5.
table.html L5 does not imply document.html L5.
```

---

## 10.34 Derived Export Test Matrix

### 10.34.1 Unit tests

```text id="7kr0c4"
node render
table render
image render
formula render
code render
escaping
sanitization
```

### 10.34.2 Fixture tests

```text id="l1iuts"
simple document
table-heavy document
image document
formula document
code document
multi-section document
```

### 10.34.3 Golden tests

```text id="9qjr42"
expected document.md
expected document.html
expected table.html
expected txt
expected map.json
```

### 10.34.4 Security tests

```text id="lkz33h"
script stripping
secret metadata rejection
unsafe link rejection
internal path removal
```

### 10.34.5 Quality tests

```text id="i28s2g"
HTML structural diff
Markdown semantic diff
table render diff
citation traceability
```

---

## 10.35 Derived Export Plane 验收标准

Derived Export Plane reaches ideal baseline when:

```text id="3mjr96"
1. ExportRenderer interface exists.
2. ExportPolicy exists.
3. RenderResult and RenderReport exist.
4. MarkdownRenderer consumes DocTree.
5. HTMLRenderer consumes DocTree.
6. TableHTMLRenderer consumes TableNode.
7. TextRenderer consumes DocTree reading order.
8. LaTeXRenderer is gated by formula readiness.
9. review.html consumes layout/evidence and is internal by default.
10. All exports emit map sidecars.
11. All exports integrate with ArtifactManifest.
12. HTML output is sanitized.
13. Markdown does not silently break complex tables.
14. table.html preserves row/colspan/header/caption/cell refs.
15. TXT declares structural loss.
16. LaTeX does not hallucinate formulas.
17. Raw provider Markdown/HTML is internal evidence, not final export.
18. Render validation exists.
19. Golden render tests exist.
20. Render quality metrics exist.
21. Public/operator/review/RAG policies are separated.
22. Ingest does not render.
23. Core does not render.
24. Export maturity is tracked per format.
```

---

## 10.36 Part 10 结论

Derived Export Plane 的核心结论：

```text id="rc6fsv"
HTML / Markdown / TXT / LaTeX 都是派生视图；
DocTree / PublicElement / TableNode / ImageNode / Evidence 才是结构化真相。
```

Zephyr 的理想导出路径应该是：

```text id="yxjtzn"
Parser/OCR/VLM
  -> NormalizedElement
  -> Postprocess
  -> DocTree / TableNode / ImageNode
  -> Markdown / HTML / TXT / LaTeX / table.html / review.html
```

而不是：

```text id="47rh8k"
模型直接输出 Markdown
  -> 当最终结果
```

最重要的格式分工：

```text id="rnwldh"
Markdown:
  RAG / LLM ingestion / simple review

HTML:
  high-fidelity human review / table preservation / image-caption relation

TXT:
  search / fallback / simple NLP

LaTeX:
  formula-heavy scientific output, gated

table.html:
  table structure truth render from TableNode

review.html:
  internal QA/debug view with bbox/confidence/evidence
```

一句话：

```text id="b7wg35"
Derived Export 的价值不是“生成漂亮文本”，而是把 Zephyr 的 canonical document structure 可靠地投影成不同消费场景需要的格式。
```

[Part 10 完]
下一批：Part 11 — IT Structured Sync Runtime：完整结构化同步内核
