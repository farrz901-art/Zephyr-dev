# 10 Phase 5: OCR, VLM, DocTree, Provider

## 阶段定位

Phase 5 是目标内核中风险最高的能力层之一。它把 Zephyr 从 parser/backend substrate 推向 document intelligence。

该阶段必须独立于普通 UNS parser 扩展。不能在普通 partition patch 中顺手引入 OCR backend switch、VLM runtime、provider/model/GPU。

## 当前地基

当前已有：

- OCR config/runtime seam。
- PaddleOCR-related helper/source files。
- image preflight substrate。
- VLM/provider contracts。
- inert `zephyr-vlm` package。
- UNS document runtime boundary。
- public output discipline。

当前限制：

- OCR quality unknown。
- optional dependency runtime unknown。
- `zephyr-vlm` is inert。
- VLM/provider contracts 不等于 runtime。
- OCR/VLM output 不能直接成为 public output。

## 推荐工具/模型矩阵

该矩阵是路线约束，不是当前实现声明。

| UNS 功能 | 推荐第一选择 | 说明 |
| --- | --- | --- |
| 文档解析主干 | MinerU2.5-Pro / MinerU2.5 | 作为 document parser 主干候选，需要 Zephyr corpus benchmark 后才能提升支持等级。 |
| OCR canonical | PaddleOCR PP-OCRv5 | 作为 canonical OCR baseline 候选，输出仍是 evidence/candidate。 |
| Generative OCR | MinerU2.5-Pro | 用于生成式 OCR 候选，不直接作为 truth。 |
| Table to HTML | PP-StructureV3 / Docling / MinerU | 产出 table candidate，再由 DocTree/postprocess 决定最终结构。 |
| Image Description | Qwen2.5-VL / Qwen3-VL | 作为 image description candidate provider。 |
| Table Description | parsed TableNode + Qwen/Qwen3 LLM summary | summary 是 candidate/enrichment，不替代 table truth。 |
| NER | GLiNER2 | 用于实体候选，需 evidence refs 和质量 gate。 |
| Embedder | Qwen3-Embedding | 只在 embedding/chunking phase 通过 provider gate 后使用。 |
| Chunker | Zephyr rule-based + layout-aware | 默认应先用 Zephyr 可解释规则，逐步接入 layout-aware。 |
| DeepSeek-OCR2 | disabled candidate only | 不作为默认主干，只保留 future `GenerativeOCRCandidateProvider`。 |

## DeepSeek-OCR2 边界

DeepSeek-OCR2 不作为当前第一选择。它可以保留为 future `GenerativeOCRCandidateProvider`：

- `default_enabled = false`。
- `status = candidate`。
- 只有通过 Zephyr corpus benchmark 后才能启用。

原因：

- 模型更重。
- generative OCR 可能混合 OCR、语义先验和重写。
- 数字、金额、日期、表格等 exact-match 场景需要严格 benchmark。
- 不能直接作为 canonical truth。

## Provider discipline

模型不是内核。模型是 provider。

Provider output 是 candidate，不是 truth。

Zephyr contracts + evidence + validation + postprocess + quality gate 才能决定最终输出。

## 目标拆分

### 5A：OCR baseline gate

目标：

- 建立一个最小 OCR baseline。
- 明确 supported inputs、languages、dependency/runtime conditions。

验收：

- no-download / dependency policy 清晰。
- OCR output 是 evidence，不是 final truth。
- OCR quality 有 corpus/metric 起点。

### 5B：Layout / reading order / table candidates

目标：

- 从 OCR/parser evidence 产生 layout/table/reading order candidates。

验收：

- candidate 与 source/page/element refs 绑定。
- 不直接替代 `PublicElementV1`。
- table reconstruction 有质量标记。

### 5C：VLM provider gate

目标：

- 建立 provider interface、mock provider、model profile、no-download default。
- 把 VLM 定义为 candidate generator。
- 让 Qwen2.5-VL / Qwen3-VL 等 VLM 只能在 provider gate、profile、visibility、benchmark 允许时运行。

验收：

- provider/model/GPU/download/license/safety gate。
- VLM output 不直接写 public output。
- 没有 gate 不能启用真实 provider。

### 5D：DocTree truth layer

目标：

- 将 parser/OCR/VLM candidates 汇总成可验证 DocTree。
- DocTree 才是 derived export 的基础。
- GLiNER2、Qwen summary、table/image descriptions 都只能作为 candidates/enrichment 输入 DocTree 决策。

验收：

- DocTree nodes 有 evidence refs。
- conflicts 可解释。
- confidence/provenance 可检查。

### 5E：Derived export

目标：

- HTML/Markdown/TXT/LaTeX 等从 DocTree 派生。

验收：

- derived export 不替代 canonical public output。
- Markdown 不成为 canonical truth。
- export artifacts 标记为 derived。

## Phase 5 不做什么

- 不绕过 provider gate。
- 不默认下载模型。
- 不直接启用 GPU。
- 不让 OCR/VLM 直接写 public output。
- 不把 VLM candidate 当 truth。
- 不把 derived Markdown 当 canonical。
- 不把 DeepSeek-OCR2 设为默认主干。
- 不让 embedding/chunker 输出升级为 vector runtime platform。

## Phase 5 退出标准

Phase 5 完成时，可以声明：

```text
Zephyr has provider-gated OCR/VLM candidate generation and a DocTree-based document intelligence layer for selected scenarios, with benchmarked quality boundaries.
```

不能声明：

```text
All OCR/VLM/document intelligence scenarios are production supported.
```
