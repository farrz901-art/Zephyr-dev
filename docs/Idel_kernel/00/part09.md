# Zephyr Ideal Kernel Blueprint v1 — Part 09

# Post-processing / DocTree Plane：接近 MinerU 的关键层

## 9.1 本批范围

本批定义 Zephyr 理想内核中的 **Post-processing / DocTree Plane**。

Part 05 已经定义 UNS Document Runtime 的文档类型全覆盖。
Part 06 已经定义 Parser / Backend / Strategy Layer。
Part 07 已经定义 OCR / Layout Plane。
Part 08 已经定义 VLM / Model Provider Plane。

Part 09 要解决的是更高一层的问题：

```text id="7e1l3e"
parser / OCR / layout / VLM 给出的只是页面级、块级、候选级结果；
Zephyr 最终需要的是 document-level coherent structure。
```

也就是：

```text id="5dvvmt"
page-level elements
  -> document-level structure
```

本批回答：

1. 为什么 Post-processing / DocTree 是接近 MinerU-like 精度的关键层。
2. 为什么不能只依赖 OCR、VLM、MinerU 或 parser raw output。
3. NormalizedElement、OCRBlock、LayoutBlock、TableCandidate、ImageCandidate、VLMRepairCandidate 如何进入 DocTree。
4. 如何恢复跨页段落、跨页表格、标题层级、列表层级、图文关联。
5. 如何消除页眉页脚、重复页码、水印、噪声块。
6. 如何生成稳定的 DocTree、TableNode、ImageNode、FormulaNode、CodeNode。
7. 如何把 DocTree 作为 HTML / Markdown / TXT / LaTeX / Chunk / RAG 的基础。
8. 如何用 deterministic rules + model repair + validation gate 组合，而不是让模型直接决定最终 truth。
9. 如何为后处理定义质量指标、golden corpus、fallback、evidence、artifact。
10. 如何防止 Zephyr 再次把 “elements.jsonl 有了” 误认为 “高质量文档结构完成”。

本批不展开：

* HTML / Markdown / TXT / LaTeX 的具体渲染规则。这在 Part 10。
* IT structured sync。这在 Part 11。
* Ingest runner / worker / delivery。这在 Part 12 / Part 13。
* Benchmark Authority 全局设计。这在 Part 15。
* Security / governance 全局设计。这在 Part 16。

---

## 9.2 Post-processing / DocTree Plane 的一句话定义

Post-processing / DocTree Plane 是：

```text id="ei6yit"
Zephyr 中负责把 parser/OCR/Layout/VLM 产生的页面级候选结果，重建为文档级逻辑结构、稳定节点树、跨页关系、表格结构、图文关系和可渲染语义结构的后处理层。
```

它的输入是：

```text id="2phf0y"
NormalizedElement
OCRPageResult
LayoutBlock
ReadingOrder
TableCandidate
ImageRegion
FormulaRegion
VLMRepairCandidate
ParserReport
RouteDecision
SourceArtifact
```

它的输出是：

```text id="00nige"
DocTree
SectionTree
TableNode
ImageNode
FormulaNode
CodeNode
PostprocessReport
DocTreeQualityReport
DerivedExportInput
ChunkingInput
```

它的目标不是“清理一下文本”，而是：

```text id="0gm3nl"
把一堆页面级碎片变成一个可阅读、可渲染、可索引、可引用、可回放、可审计的文档级结构。
```

---

## 9.3 为什么 Post-processing 是接近 MinerU-like 精度的关键

单独 parser/OCR/VLM 的问题在于：

```text id="4487k3"
1. 页面级输出容易打断跨页段落。
2. 页面级输出容易把跨页表格拆成多个无关表格。
3. 标题层级往往只在局部页面里可见，无法恢复全局目录树。
4. 图片、图注、正文引用关系可能跨区域甚至跨页。
5. 页眉、页脚、页码、水印会污染正文。
6. 多栏阅读顺序会错乱。
7. 表格、公式、代码、脚注、引用可能被当成普通文本。
8. VLM 输出可能语义流畅但缺乏 evidence alignment。
9. OCR 输出可能字符准确但结构错误。
10. Parser 输出可能结构部分正确但没有全局文档树。
```

因此，理想 Zephyr 不能只停在：

```text id="97trq1"
elements.jsonl
```

而必须建设：

```text id="xkd0oh"
document_tree.json
section_tree.json
tables.jsonl
images.jsonl
layout.jsonl
postprocess_report.json
quality_report.json
```

也就是说：

```text id="nl9a98"
Parser/OCR/VLM 是候选生成层；
Post-processing / DocTree 是结构裁决层。
```

---

## 9.4 Post-processing Plane 不是什么

### 9.4.1 不是简单 text cleanup

简单 cleanup 只做：

```text id="x3u2n3"
strip whitespace
normalize newline
remove empty lines
```

DocTree 后处理要做：

```text id="ghavqj"
heading hierarchy
paragraph continuation
table continuation
image-caption binding
list nesting
header/footer removal
reading order repair
cross-page structure
node identity
evidence links
```

### 9.4.2 不是 VLM 直接重写文档

错误路线：

```text id="n9d1xr"
把 OCR blocks 全部喂给 VLM
  -> 让 VLM 输出 Markdown
  -> 当最终文档
```

风险：

```text id="dfqb73"
幻觉
漏字段
改写数字
破坏引用
不可追踪
不可复现
无法稳定 diff
无法定位原文 evidence
```

正确路线：

```text id="x61wdj"
OCR/Layout/Parser output
  -> deterministic structure graph
  -> model repair candidates if allowed
  -> validation
  -> DocTree
  -> derived render
```

### 9.4.3 不是 parser backend 的内部小函数

Post-processing 是独立 plane，因为它跨 backend：

```text id="f00h5i"
Unstructured output
PaddleOCR output
MinerU output
Docling output
PP-Structure output
Qwen-VL repair output
```

都必须进入同一个 DocTree 裁决层。

### 9.4.4 不是 Chunker

DocTree 和 Chunker 相关，但不等价。

```text id="ys5icl"
DocTree:
  文档逻辑结构。

Chunker:
  面向 RAG/retrieval 的切片策略。
```

Chunker 应该消费 DocTree，而不是替代 DocTree。

### 9.4.5 不是 Extractor / NER

NER 和字段抽取消费 DocTree。

```text id="d90lkd"
DocTree tells where text/table/image lives.
Extractor tells what business entity/field it represents.
```

---

## 9.5 当前 Zephyr 地基与理想目标分离

当前可作为地基的部分：

```text id="9ctxiv"
1. UNS 有 Normalized/PublicElement 输出地基。
2. UNS 有 parser/backend/wrapper 地基。
3. OCR/Layout 有 seam 和 helper 地基。
4. VLM 有 future package/contract 位置。
5. Table/Image/Layout 相关 contract 可以在 Core/V2 中找到地基。
6. Chunk/embedding/vector staging 有源码地基。
```

当前不能证明：

```text id="dy89fw"
1. DocTree 已实现。
2. 标题层级重建已实现。
3. 跨页段落恢复已实现。
4. 跨页表格恢复已实现。
5. 图文关联已实现。
6. Header/Footer cleanup 已实现。
7. HTML/Markdown render 由 DocTree 生成。
8. OCR/VLM repair 已接入。
9. 后处理质量已 benchmark。
10. RAG 准确率已因 DocTree 提升。
```

理想目标：

```text id="fp04mb"
把当前 PublicElement / parser / OCR / VLM 地基上升为 DocTree-centered document intelligence runtime。
```

---

## 9.6 Post-processing 的总流水线

理想流水线：

```text id="a4t0ti"
Raw parser/OCR/Layout/VLM outputs
  -> NormalizedElement[]
  -> PageGraph
  -> ReadingOrder repair
  -> Header/Footer cleanup
  -> Text continuation recovery
  -> Table continuation recovery
  -> Title hierarchy reconstruction
  -> List nesting recovery
  -> Image-text association
  -> Formula/code preservation
  -> SectionTree
  -> DocTree
  -> Quality gate
  -> Derived export / Chunk / Extraction handoff
```

更细：

```text id="j91rjo"
1. Load normalized elements and evidence.
2. Build page-level graph.
3. Normalize spatial/order signals.
4. Remove or demote repeated noise.
5. Recover paragraphs across lines/pages.
6. Recover section hierarchy.
7. Recover lists.
8. Recover tables and cross-page continuations.
9. Associate images/figures with captions and references.
10. Preserve formula/code blocks.
11. Merge confidence and uncertainty.
12. Assemble DocTree.
13. Validate DocTree.
14. Emit DocTree artifacts.
15. Emit postprocess report.
```

---

## 9.7 Core 输入对象

### 9.7.1 NormalizedElement

来自 Parser Layer。

```text id="si0ev1"
NormalizedElement:
  element_id
  provisional_type
  text
  page_number
  bbox
  order_index
  confidence
  metadata
  evidence_refs
  parent_hint
```

### 9.7.2 OCRPageResult

来自 OCR Plane。

```text id="y8a2tc"
OCRPageResult:
  page_number
  text_units
  layout_regions
  reading_order
  table_candidates
  image_regions
  confidence_summary
```

### 9.7.3 LayoutBlock

```text id="vgmeia"
LayoutBlock:
  block_id
  page_number
  block_type
  bbox
  children_refs
  confidence
```

### 9.7.4 TableCandidate

```text id="rwxkl3"
TableCandidate:
  candidate_id
  page_number
  bbox
  cells optional
  text_as_html optional
  confidence
```

### 9.7.5 ImageRegion

```text id="rcin4e"
ImageRegion:
  image_region_id
  page_number
  bbox
  caption_candidates
  surrounding_text_refs
```

### 9.7.6 VLMRepairCandidate

来自 VLM provider，但只是候选。

```text id="bztlog"
VLMRepairCandidate:
  candidate_id
  candidate_type
  target_refs
  proposed_change
  confidence
  provider_evidence_ref
  validation_status
```

---

## 9.8 Core 输出对象

### 9.8.1 DocTree

```text id="hmv8hk"
DocTree:
  schema_version
  document_id
  root_node_id
  nodes
  edges
  reading_order
  source_refs
  evidence_refs
  quality_summary
```

### 9.8.2 DocNode

```text id="35q2bg"
DocNode:
  node_id
  node_type
  text optional
  children
  source_element_refs
  evidence_refs
  page_span
  bbox_span
  confidence
  metadata
```

### 9.8.3 DocEdge

```text id="wsoarj"
DocEdge:
  edge_id
  edge_type
  from_node
  to_node
  confidence
  evidence_refs
```

Edge types:

```text id="79glgv"
contains
follows
continues
caption_of
references
derived_from
same_table_as
same_section_as
footnote_of
```

### 9.8.4 SectionTree

```text id="qojdip"
SectionTree:
  section_id
  title_node_ref
  level
  parent_section
  child_sections
  content_node_refs
```

### 9.8.5 TableNode

```text id="twk197"
TableNode:
  table_id
  caption
  page_span
  rows
  columns
  cells
  header_rows
  merged_cells
  source_table_candidates
  continuation_refs
  confidence
```

### 9.8.6 ImageNode

```text id="ed6jsy"
ImageNode:
  image_id
  artifact_ref
  page_number
  bbox
  caption_node_ref
  surrounding_text_refs
  image_description optional
  confidence
```

### 9.8.7 PostprocessReport

```text id="0ev5np"
PostprocessReport:
  document_id
  input_counts
  output_counts
  repairs_applied
  repairs_rejected
  warnings
  quality_signals
  unresolved_ambiguities
```

---

## 9.9 PageGraphBuilder

PageGraphBuilder 把页面内元素转成图。

### 9.9.1 输入

```text id="9l5jra"
NormalizedElement
LayoutBlock
OCRTextUnit
TableCandidate
ImageRegion
```

### 9.9.2 输出

```text id="bpv8s1"
PageGraph:
  page_number
  nodes
  spatial_edges
  reading_order_edges
  containment_edges
  candidate_type_edges
```

### 9.9.3 节点类型

```text id="ivtokt"
text_block
title_candidate
list_candidate
table_candidate
image_candidate
caption_candidate
header_candidate
footer_candidate
page_number_candidate
formula_candidate
code_candidate
```

### 9.9.4 图边

```text id="h7tref"
above
below
left_of
right_of
contains
near
aligned_with
same_column
same_row
follows
```

PageGraph 是所有后续推理的基础。

---

## 9.10 ReadingOrderResolver

ReadingOrderResolver 修正页面和跨页阅读顺序。

### 9.10.1 输入

```text id="2zabne"
PageGraph
layout regions
parser order
OCR order
bbox
column candidates
```

### 9.10.2 输出

```text id="hx1m6u"
DocumentReadingOrder:
  ordered_node_ids
  confidence
  ambiguous_regions
```

### 9.10.3 规则

```text id="bwoq6y"
1. 页眉页脚不应进入正文顺序。
2. 表格内部有自己的 cell order。
3. 图注应跟随对应图片。
4. 脚注应归到 footnote 区域。
5. 多栏正文应按列阅读，而不是简单 y/x 排序。
6. 跨页段落应连接，不应被页码断开。
```

### 9.10.4 质量指标

```text id="xl6sfs"
pairwise_order_accuracy
block_order_accuracy
multi_column_order_score
caption_position_accuracy
header_footer_suppression_score
```

---

## 9.11 HeaderFooterCleaner

页眉页脚是文档解析污染源。

### 9.11.1 识别依据

```text id="j5ubtd"
same text repeated across pages
same bbox band
font/size similarity
page top/bottom location
page number pattern
document title repetition
section header repetition
```

### 9.11.2 处理策略

```text id="xmoour"
remove_from_body
keep_as_header_footer_node
preserve_if_semantically_required
public_output_policy
```

### 9.11.3 不应暴力删除

有些法律合同或报告页眉可能包含关键信息。

因此应支持：

```text id="krvpcj"
demote_to_metadata
retain_internal_evidence
exclude_from_body_text
```

### 9.11.4 输出

```text id="rfavcf"
HeaderFooterCleanupResult:
  removed_nodes
  demoted_nodes
  retained_nodes
  confidence
```

---

## 9.12 TextTruncationRecovery

跨页文本截断恢复是高质量 DocTree 的关键。

### 9.12.1 问题

页面级解析常产生：

```text id="84hxll"
上一页段落未结束
下一页开头继续
中间被页码/页脚/页眉打断
```

错误输出：

```text id="osscga"
两个段落
顺序中插入 header/footer
chunk 被切断
```

### 9.12.2 恢复依据

```text id="ibp9br"
末尾标点
首行缩进
bbox continuity
font/size/style
section continuity
language model candidate
hyphenation
line spacing
page boundary position
```

### 9.12.3 输出

```text id="hhxxd3"
ContinuationEdge:
  from_node
  to_node
  confidence
  reason
```

### 9.12.4 合并策略

```text id="qg4qup"
merge_text
keep_page_boundary_ref
preserve original nodes as evidence
create combined paragraph node
```

### 9.12.5 质量指标

```text id="j29c94"
paragraph_continuation_precision
paragraph_continuation_recall
false_merge_rate
false_split_rate
```

---

## 9.13 HyphenationRepair

PDF/OCR 常见问题：

```text id="7jilsc"
inter-
national
```

应恢复为：

```text id="kgc7gz"
international
```

但不能误修：

```text id="f2wrfs"
well-known
state-of-the-art
```

### 9.13.1 依据

```text id="xngj1a"
line break
hyphen at line end
dictionary
language
next token casing
source bbox
```

### 9.13.2 输出

```text id="p3iw5o"
TextRepair:
  repair_type = hyphenation
  original_text_refs
  repaired_text
  confidence
```

---

## 9.14 ParagraphRecovery

ParagraphRecovery 从 OCR/Parser lines 恢复自然段。

### 9.14.1 输入

```text id="cen5rn"
line-level OCR
block-level parser output
layout paragraph region
reading order
```

### 9.14.2 判断依据

```text id="9i16sn"
line spacing
indentation
punctuation
font style
bbox continuity
layout region
language-specific punctuation
```

### 9.14.3 输出

```text id="7u7y52"
ParagraphNode
  text
  source_line_refs
  page_span
  confidence
```

### 9.14.4 风险

错误合并会破坏：

```text id="758um3"
列表
表格
标题
代码块
公式
脚注
```

因此需要 type-aware merging。

---

## 9.15 TitleHierarchyBuilder

标题层级重建是 DocTree 的核心。

### 9.15.1 输入

```text id="3mja1h"
Title candidates
font size
font weight
numbering pattern
position
TOC hints
parser element type
layout region type
VLM repair candidate optional
```

### 9.15.2 标题判断信号

```text id="xmhw1w"
font size larger
bold
numbered heading
short line
vertical spacing
same style repeated
matches TOC entry
top-of-section position
```

### 9.15.3 标题层级

应识别：

```text id="m43w1n"
H1
H2
H3
H4
Appendix
Chapter
Section
Subsection
```

### 9.15.4 编号模式

```text id="s756xk"
1
1.1
1.1.1
I.
A.
(a)
第1章
一、
（一）
```

### 9.15.5 输出

```text id="6uopdh"
TitleNode
SectionNode
SectionTree
```

### 9.15.6 质量指标

```text id="p1pq47"
title_detection_precision
title_detection_recall
hierarchy_TEDS
section_parent_accuracy
TOC_alignment_score
```

---

## 9.16 SectionTreeBuilder

SectionTree 是标题层级的结构化表达。

### 9.16.1 输入

```text id="njdvrz"
TitleNode
ParagraphNode
TableNode
ImageNode
ListNode
FormulaNode
reading order
```

### 9.16.2 输出

```text id="y376be"
SectionNode:
  section_id
  title_node
  level
  parent_section
  children
  content_nodes
  page_span
```

### 9.16.3 规则

```text id="hdwyxh"
1. content belongs to nearest preceding title of appropriate level.
2. appendix can be separate hierarchy.
3. abstract/references may have special section types.
4. title-less documents get synthetic root section.
```

### 9.16.4 用途

```text id="1sgvlg"
HTML heading render
Markdown heading render
RAG by-section chunking
field extraction context
citation path
```

---

## 9.17 ListNestingRecovery

列表不能只当普通文本。

### 9.17.1 输入

```text id="87g9r6"
list item candidates
indentation
numbering pattern
bullet symbols
bbox x-position
line spacing
```

### 9.17.2 输出

```text id="0unlrm"
ListNode
ListItemNode
nested children
```

### 9.17.3 支持

```text id="1zjhf0"
ordered list
unordered list
nested list
mixed list
legal clauses
contract subclauses
```

### 9.17.4 质量指标

```text id="1dl85p"
list_item_detection_accuracy
nesting_accuracy
numbering_continuity
```

---

## 9.18 TableRecovery

TableRecovery 是表格结构从 candidate 到 final TableNode 的裁决层。

### 9.18.1 输入

```text id="v6dbz0"
TableCandidate
OCR cells
layout table bbox
parser table element
VLM table repair candidate
source HTML table
spreadsheet table
```

### 9.18.2 输出

```text id="aqcsoq"
TableNode:
  table_id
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

### 9.18.3 TableRecovery 任务

```text id="h7ms9z"
1. 选择最可信 table candidate。
2. 合并来自 parser/OCR/VLM 的 table evidence。
3. 恢复 cell grid。
4. 恢复 header rows。
5. 处理 merged cells。
6. 处理空单元格。
7. 处理数字、日期、金额。
8. 生成 text_as_html。
9. 标记低置信表格。
```

### 9.18.4 不应做的事

```text id="msuj6i"
不应让 LLM summary 替代表格结构。
不应把 OCR raw text 直接包装成 HTML 表格。
不应在低置信下伪造 merged cells。
```

---

## 9.19 TableTruncationRecovery

跨页表格恢复是 MinerU-like 精度关键。

### 9.19.1 问题

常见场景：

```text id="qzh97u"
表格从第 3 页延续到第 4 页。
第 4 页重复表头。
第 4 页没有 caption。
parser 把它当成两个表。
```

### 9.19.2 判断依据

```text id="1dw70h"
same caption
same header rows
same column count
same column names
same x positions
page adjacency
continued markers
row numbering continuity
style similarity
```

### 9.19.3 输出

```text id="qp9smj"
ContinuationEdge:
  edge_type = same_table_as / continues
  from_table
  to_table
  confidence
```

### 9.19.4 合并策略

```text id="710mq4"
single logical TableNode
multiple page spans
preserve per-page cell evidence
dedupe repeated headers
```

### 9.19.5 质量指标

```text id="pvrnt4"
multi_page_table_link_precision
multi_page_table_link_recall
header_dedup_accuracy
row_continuity_accuracy
```

---

## 9.20 ImageTextAssociation

ImageTextAssociation 负责图文关联。

### 9.20.1 输入

```text id="5e0zwn"
ImageRegion
FigureCaption candidate
surrounding paragraphs
layout region
text references
VLM image description candidate
```

### 9.20.2 输出

```text id="7s4iw1"
ImageNode:
  image_id
  artifact_ref
  caption_node_ref
  surrounding_text_refs
  referenced_by_nodes
  description optional
```

### 9.20.3 关联依据

```text id="lq1mz4"
caption pattern
bbox proximity
figure numbering
same page
same column
text reference e.g. "Figure 2"
reading order
VLM candidate optional
```

### 9.20.4 质量指标

```text id="d4bilf"
caption_binding_precision
caption_binding_recall
image_reference_accuracy
false_association_rate
```

---

## 9.21 FormulaPostprocessor

公式不应被当普通文本。

### 9.21.1 输入

```text id="72akq7"
FormulaRegion
OCR text
VLM formula candidate
LaTeX candidate
surrounding text
```

### 9.21.2 输出

```text id="e6fulb"
FormulaNode:
  formula_id
  formula_type
  text_or_latex
  page_span
  bbox
  evidence_refs
  confidence
```

### 9.21.3 规则

```text id="8jzzig"
1. formula recognition low confidence -> preserve image region.
2. LaTeX candidate must be marked candidate unless validated.
3. inline formula and block formula must be distinguished.
```

---

## 9.22 CodeBlockPostprocessor

代码块必须保留格式。

### 9.22.1 输入

```text id="6y29nr"
CodeBlock candidate
monospace layout region
markdown code fence
HTML pre/code
plain code file
```

### 9.22.2 输出

```text id="fky6lq"
CodeNode:
  code
  language
  line_range
  indentation_preserved
  source_refs
```

### 9.22.3 规则

```text id="5ztu4h"
不要合并代码行成自然段。
不要做 hyphenation repair。
不要去掉缩进。
```

---

## 9.23 Footnote / Reference Recovery

复杂报告和论文需要脚注/引用处理。

### 9.23.1 Footnote

```text id="nzg27g"
FootnoteNode:
  marker
  text
  referenced_by
  page_number
```

### 9.23.2 Reference section

```text id="rbrq3t"
ReferenceSection:
  citation_entries
  numbering
  source_refs
```

### 9.23.3 质量问题

```text id="opobjn"
footnote inserted into body
reference split across pages
citation marker lost
```

---

## 9.24 Entity-neutral Structural Layer

Post-processing 不应过早做业务抽取。

它只恢复结构，不直接断言：

```text id="9lvi3f"
这是合同甲方
这是发票总金额
这是简历学校
```

这些属于 Extractor / NER / domain parser。

Post-processing 可以提供：

```text id="q3v79c"
section context
table context
nearby labels
key-value layout candidate
```

Extractor 再使用这些结构。

---

## 9.25 Model-assisted Repair

VLM/LLM 可以辅助后处理，但必须作为候选。

### 9.25.1 可辅助任务

```text id="tvg5p6"
text truncation recovery
table truncation recovery
title hierarchy reconstruction
image-text association
layout semantic labeling
OCR correction candidate
```

### 9.25.2 输入

```text id="b5rh2z"
bounded context window
selected evidence refs
layout summaries
candidate nodes
not raw whole document by default
```

### 9.25.3 输出

```text id="ehu73d"
RepairCandidate:
  target_nodes
  proposed_operation
  rationale
  confidence
  provider_ref
```

### 9.25.4 验证

每个 repair candidate 必须经过：

```text id="7ke9vk"
schema validation
source evidence alignment
no hallucinated text
numeric preservation check
structural consistency check
confidence threshold
```

### 9.25.5 禁止

```text id="bmscmq"
LLM 直接重写全文。
VLM 直接生成最终 Markdown。
模型提出的表格行直接当 truth。
模型生成不存在的标题。
模型改写金额/日期/编号。
```

---

## 9.26 Dynamic Chunking for Long-document Post-processing

这里的 dynamic chunking 不是 RAG chunking，而是长文档后处理分块。

### 9.26.1 为什么需要

长文档无法一次放进模型或规则窗口。

必须分块处理：

```text id="z0nc5t"
page ranges
section ranges
overlap windows
table-aware windows
caption-aware windows
```

### 9.26.2 Overlap synchronization

分块输出必须对齐：

```text id="zhe5f3"
chunk A says paragraph continues
chunk B says paragraph starts
overlap region validates relation
```

### 9.26.3 全局一致性

动态分块后必须做：

```text id="9f0s2b"
node id reconciliation
duplicate node removal
cross-window table merge
title hierarchy global reconciliation
image-caption dedupe
```

### 9.26.4 输出

```text id="q7e993"
PostprocessChunkResult
GlobalAssemblyResult
SynchronizationReport
```

---

## 9.27 DocTree Assembly

DocTreeAssembly 是最终裁决。

### 9.27.1 输入

```text id="xlv25o"
ParagraphNode
TitleNode
SectionNode
ListNode
TableNode
ImageNode
FormulaNode
CodeNode
FootnoteNode
ReadingOrder
ContinuationEdges
CaptionEdges
```

### 9.27.2 输出

```text id="p58nqe"
DocTree:
  root
  nodes
  edges
  section_tree
  reading_order
  metadata
  evidence_refs
  quality_summary
```

### 9.27.3 Assembly rules

```text id="gl924y"
1. root always exists.
2. title hierarchy defines section structure where available.
3. body nodes attach to nearest section.
4. tables/images attach to surrounding section.
5. captions attach to table/image.
6. footnotes attach to referenced node.
7. continuation edges preserve original page boundaries.
8. all nodes keep source evidence refs.
```

### 9.27.4 Node IDs

DocTree node IDs must be deterministic where possible.

```text id="m96zjx"
node_id = hash(document_id + node_type + source_refs + order)
```

Avoid random IDs except for temporary internal candidates.

---

## 9.28 EvidenceLinker

Every DocTree node must trace back to source evidence.

### 9.28.1 Evidence refs

```text id="0lg0i2"
source_artifact_ref
parser_element_ref
ocr_text_unit_ref
layout_block_ref
table_candidate_ref
image_region_ref
vlm_candidate_ref
postprocess_repair_ref
```

### 9.28.2 Why evidence matters

Evidence supports:

```text id="4o8hkz"
manual review
debugging
quality benchmark
HTML review overlays
citation traceability
RAG source grounding
production audit
```

### 9.28.3 Public exposure

Public output may expose evidence IDs, but not raw internal evidence unless policy allows.

---

## 9.29 ConfidenceMerger

DocTree confidence comes from multiple sources.

### 9.29.1 Inputs

```text id="nyzwf0"
parser confidence
OCR confidence
layout confidence
table confidence
VLM repair confidence
postprocess rule confidence
quality gate result
```

### 9.29.2 Output

```text id="hdd8vs"
NodeConfidence:
  overall
  text
  layout
  structure
  relation
  table
  image_association
  warnings
```

### 9.29.3 Confidence policy

```text id="ms7gyd"
Low confidence nodes remain output if useful,
but must carry warnings and review flags.
```

Do not hide uncertainty.

---

## 9.30 Postprocess Quality Metrics

### 9.30.1 Text truncation recovery

```text id="p4w1hp"
continuation_precision
continuation_recall
false_merge_rate
false_split_rate
```

### 9.30.2 Table truncation recovery

```text id="f3l0gw"
multi_page_table_link_precision
multi_page_table_link_recall
header_dedup_accuracy
row_continuity_accuracy
```

### 9.30.3 Title hierarchy

```text id="q1qlqo"
title_detection_precision
title_detection_recall
hierarchy_TEDS
section_parent_accuracy
```

### 9.30.4 Image-text association

```text id="150lyo"
caption_binding_precision
caption_binding_recall
image_reference_accuracy
false_association_rate
```

### 9.30.5 Reading order repair

```text id="r0pt79"
pairwise_order_accuracy
block_order_accuracy
multi_column_order_score
```

### 9.30.6 DocTree overall

```text id="hazcqz"
DocTree_TEDS
node_type_accuracy
edge_accuracy
section_tree_accuracy
render_structure_diff
retrieval_context_score
```

---

## 9.31 Golden Corpus for Post-processing

Post-processing needs its own corpus, not just OCR corpus.

### 9.31.1 Corpus families

```text id="b7c7b7"
multi-page contract
financial report with continued tables
academic paper with figures/tables
scanned invoice
multi-column report
presentation export
long markdown doc
DOCX with nested lists
PDF with headers/footers
image-heavy manual
```

### 9.31.2 Golden annotations

Each sample should have:

```text id="v0pxuw"
expected DocTree
expected section hierarchy
expected paragraph continuations
expected table continuations
expected image-caption links
expected reading order
expected header/footer suppression
expected table.html
expected document.html optional
```

### 9.31.3 Comparison artifacts

```text id="iios3z"
doctree_diff.json
section_tree_diff.json
table_recovery_diff.json
image_association_diff.json
render_diff.json
```

---

## 9.32 Postprocess Artifacts

Ideal artifacts:

```text id="b02ri4"
postprocess_report.json
document_tree.json
section_tree.json
reading_order_repaired.json
paragraph_recovery.json
table_recovery_report.json
image_association.json
formula_nodes.jsonl
code_nodes.jsonl
doc_tree_quality.json
```

### 9.32.1 PostprocessReport fields

```text id="w8j9np"
input_element_count
output_node_count
repairs_applied
repairs_rejected
low_confidence_nodes
warnings
quality_metrics
fallbacks
```

### 9.32.2 Visibility

Most postprocess artifacts are internal/operator evidence.

DocTree can be public if sanitized and schema-stable.

---

## 9.33 Postprocess Failure Taxonomy

Failures:

```text id="vpiwts"
reading_order_unresolved
title_hierarchy_low_confidence
paragraph_recovery_conflict
table_recovery_failed
image_association_failed
model_repair_invalid
doc_tree_validation_failed
quality_below_threshold
```

Each failure must record:

```text id="3d54ye"
error_code
affected_nodes
confidence
fallback
public_message
operator_detail
evidence_refs
```

---

## 9.34 Fallback Policy

### 9.34.1 Title hierarchy uncertain

Fallback:

```text id="5y1n2e"
use flat document root
preserve Title candidates
emit hierarchy_low_confidence warning
```

### 9.34.2 Paragraph continuation uncertain

Fallback:

```text id="gm5rw1"
do not merge
preserve separate nodes
emit possible_continuation warning
```

### 9.34.3 Table continuation uncertain

Fallback:

```text id="kjtnle"
keep separate tables
link as possible_same_table
emit warning
```

### 9.34.4 Image-caption uncertain

Fallback:

```text id="3p6lma"
keep image and caption separate
record candidate relation internally
```

### 9.34.5 Model repair invalid

Fallback:

```text id="3k5757"
reject model candidate
use deterministic structure
record rejected repair
```

---

## 9.35 Security and Redaction

Post-processing handles rich text and model candidates, so it must enforce security.

### 9.35.1 Secret-like text

Detect and tag:

```text id="hl5uh5"
API keys
tokens
passwords
private keys
authorization headers
cookies
```

### 9.35.2 Public metadata

Do not expose:

```text id="wstyem"
raw internal path
raw provider prompt
raw provider response
secret-like metadata
full permission snapshot
```

### 9.35.3 Model repair safety

Reject repairs that:

```text id="dgabfr"
insert unseen text
alter numbers
alter dates
alter IDs
remove source evidence
change table values without cell evidence
```

---

## 9.36 Relationship with Derived Export

Derived export must consume DocTree.

Correct:

```text id="tgcdqk"
DocTree
  -> MarkdownRenderer
  -> document.md

DocTree + TableNode + ImageNode
  -> HTMLRenderer
  -> document.html

TableNode
  -> TableHTMLRenderer
  -> tables/<id>.html
```

Incorrect:

```text id="9vr0ad"
OCR raw text -> document.md
VLM raw markdown -> final document.md
raw table string -> table.html
```

Part 10 will define render rules.

---

## 9.37 Relationship with Chunker

Chunker should consume DocTree.

Correct:

```text id="d1klk2"
DocTree
  -> section-aware chunks
  -> table-aware chunks
  -> image-description-aware chunks
```

Chunking should preserve:

```text id="1yubvm"
source_element_refs
node_refs
page_span
section_path
table_refs
image_refs
```

Post-processing may create dynamic processing chunks for long-doc repair, but retrieval chunking is a later plane.

---

## 9.38 Relationship with Extraction / NER

Extractors should consume:

```text id="0d9864"
DocTree
TableNode
ParagraphNode
Section context
EntityMention
```

Post-processing provides structure.

NER/extraction provides semantic labels.

Example:

```text id="78o0rg"
Postprocess:
  identifies invoice table and surrounding section.

NER:
  identifies organization/date/money spans.

Extractor:
  maps spans to invoice_number, seller, buyer, total_amount.
```

---

## 9.39 Relationship with Ingest

Ingest should not implement DocTree logic.

Correct:

```text id="k5l07h"
Ingest task
  -> UNS parse
  -> Postprocess/DocTree
  -> artifacts
  -> delivery
```

Incorrect:

```text id="uwf4tc"
Ingest runner merges paragraphs.
Ingest destination constructs table HTML.
Ingest worker edits DocTree nodes.
```

Ingest orchestrates. UNS/Postprocess owns document structure.

---

## 9.40 Relationship with Core

Core should define stable contracts:

```text id="7ws0i0"
DocTree
DocNode
DocEdge
SectionNode
TableNode
ImageNode
FormulaNode
CodeNode
PostprocessReport
DocTreeQualityReport
```

Core should not implement algorithms.

---

## 9.41 Post-processing Maturity Levels

```text id="2uqezo"
L0 not present
L1 contract only
L2 module exists
L3 deterministic rules observed
L4 fixture-proven
L5 golden DocTree proven
L6 quality benchmark proven
L7 operator-supported
L8 production candidate
L9 production-supported
```

Each subtask has its own maturity:

```text id="lp1dnu"
text truncation recovery
table truncation recovery
title hierarchy
image-text association
reading order repair
header/footer cleanup
DocTree assembly
```

Do not claim the whole plane is ready because one subtask works.

---

## 9.42 Implementation Architecture

Ideal module layout:

```text id="9p73ll"
uns_stream/postprocess/
  __init__.py
  pipeline.py
  models.py
  page_graph.py
  reading_order.py
  header_footer.py
  paragraph_recovery.py
  title_hierarchy.py
  section_tree.py
  list_recovery.py
  table_recovery.py
  image_association.py
  formula.py
  code.py
  model_repair.py
  confidence.py
  validation.py
  quality.py
  artifacts.py
```

### 9.42.1 pipeline.py

Coordinates postprocess steps.

### 9.42.2 models.py

Defines internal candidates.

### 9.42.3 page_graph.py

Builds PageGraph.

### 9.42.4 reading_order.py

Repairs reading order.

### 9.42.5 header_footer.py

Demotes/removes repeated noise.

### 9.42.6 paragraph_recovery.py

Merges lines/pages into paragraphs.

### 9.42.7 title_hierarchy.py

Builds title levels.

### 9.42.8 section_tree.py

Builds section tree.

### 9.42.9 table_recovery.py

Finalizes tables and cross-page tables.

### 9.42.10 image_association.py

Links images/captions/references.

### 9.42.11 model_repair.py

Consumes VLM/LLM candidates and validates them.

### 9.42.12 quality.py

Computes postprocess metrics.

---

## 9.43 Postprocess Pipeline Interface

```text id="ly5iz9"
run_document_postprocess(
  parse_result: UnsParseResult,
  route_decision: RouteDecision,
  source_artifact: SourceArtifact,
  policy: PostprocessPolicy,
) -> DocumentPostprocessResult
```

### 9.43.1 DocumentPostprocessResult

```text id="jjdt8v"
DocumentPostprocessResult:
  schema_version
  document_id
  doc_tree
  section_tree
  tables
  images
  formulas
  code_blocks
  warnings
  quality_summary
  artifact_refs
  postprocess_report_ref
```

### 9.43.2 PostprocessPolicy

```text id="tn3n6w"
PostprocessPolicy:
  enable_text_recovery
  enable_table_recovery
  enable_title_hierarchy
  enable_image_association
  enable_model_repair
  require_deterministic
  max_model_context
  low_confidence_policy
```

---

## 9.44 Validation Rules

DocTree validation must check:

```text id="buzahl"
1. root exists.
2. all nodes reachable from root.
3. no cycles unless explicitly allowed relation graph separate.
4. reading order references valid nodes.
5. table cells have valid coordinates.
6. image captions reference valid image nodes.
7. evidence refs exist.
8. node IDs unique.
9. no raw secret metadata.
10. no public node includes raw provider response.
```

Invalid DocTree should not be silently emitted as public-stable output.

---

## 9.45 Quality Gate

Postprocess quality gate states:

```text id="slg90e"
passed
passed_with_warnings
failed
not_measured
```

Gate examples:

```text id="r9f5it"
title hierarchy low confidence -> passed_with_warnings
table recovery failed but table not required -> passed_with_warnings
table required and recovery failed -> failed
model repair rejected -> passed with fallback if deterministic structure valid
```

Quality not measured is not quality passed.

---

## 9.46 Post-processing Plane 验收标准

Post-processing / DocTree Plane reaches ideal baseline when:

```text id="21fj2p"
1. DocTree contract exists.
2. DocNode / DocEdge / SectionNode / TableNode / ImageNode contracts exist.
3. Postprocess pipeline exists.
4. PageGraphBuilder exists.
5. ReadingOrderResolver exists.
6. HeaderFooterCleaner exists.
7. ParagraphRecovery exists.
8. TextTruncationRecovery exists.
9. TitleHierarchyBuilder exists.
10. SectionTreeBuilder exists.
11. ListNestingRecovery exists.
12. TableRecovery exists.
13. TableTruncationRecovery exists.
14. ImageTextAssociation exists.
15. Formula/Code preservation exists.
16. EvidenceLinker exists.
17. ConfidenceMerger exists.
18. Model repair candidate interface exists.
19. Dynamic long-document postprocess chunking exists.
20. Postprocess artifacts are emitted.
21. DocTree validation exists.
22. Golden corpus exists.
23. Quality metrics exist.
24. Fallback policy exists.
25. Derived export consumes DocTree.
26. Chunker consumes DocTree.
27. Extraction/NER consumes DocTree.
28. Ingest does not implement DocTree logic.
29. Public output is sanitized.
30. Current source/behavior/quality/production maturity are separately declared.
```

---

## 9.47 Part 09 结论

Post-processing / DocTree Plane 是 Zephyr 接近 MinerU-like 高质量文档解析的关键层。

它的核心不是：

```text id="t3am2m"
清理文本
```

也不是：

```text id="lmrp65"
让 VLM 直接输出 Markdown
```

而是：

```text id="ph5lqx"
把 page-level parser/OCR/Layout/VLM candidates
重建成 document-level coherent DocTree。
```

Zephyr 的高精度文档解析必须走：

```text id="xq4d8n"
Parser/OCR/Layout
  -> NormalizedElement
  -> PageGraph
  -> ReadingOrder
  -> Paragraph/Table/Title/Image recovery
  -> DocTree
  -> Quality gate
  -> HTML/Markdown/Chunk/Extraction
```

最重要的原则：

```text id="hfxluc"
OCR 决定文字和位置；
Layout 决定区域和顺序；
VLM 提供候选修复；
Post-processing 决定文档逻辑结构；
DocTree 是 derived export、RAG chunk、NER/extraction 的共同基础。
```

没有 Post-processing / DocTree，Zephyr 最多是“多 parser 输出聚合器”。
有了 Post-processing / DocTree，Zephyr 才能成为真正的 document intelligence kernel。

[Part 09 完]
下一批：Part 10 — Derived Export Plane：HTML / Markdown / TXT / LaTeX
