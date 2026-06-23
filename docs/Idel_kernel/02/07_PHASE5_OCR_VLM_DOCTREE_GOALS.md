# 07 Phase 5 OCR / VLM / DocTree / Provider Goals

## Phase 5 目标

在 provider gate 下引入 document intelligence。

Phase 5 不允许模型直接成为内核真相。Provider output 是 candidate，不是 truth。

## P5-G01 Provider Gate And Mock Provider

Capability moved: 建立 provider-gated execution discipline。

Boundary/spec:

- provider interface。
- mock provider。
- no-download default。
- model profile。
- license/safety metadata。

Development:

- narrow provider boundary。
- no real model download。

Tests:

- default disabled。
- mock deterministic。
- raw provider output internal/evidence only。

Code audit:

- no GPU/download side effects。

Red-team required: prompt injection / raw output leakage。

Performance/reliability required: provider timeout/cap policy。

## P5-G02 PaddleOCR PP-OCRv5 Baseline Candidate

Capability moved: OCR canonical baseline candidate behind gate.

Boundary/spec:

- PaddleOCR PP-OCRv5 candidate。
- output evidence/candidate。
- no public truth。

Development:

- dependency-gated adapter。
- no lockfile change unless authorized。

Tests:

- dependency missing。
- fixture if available。
- OCR output visibility。

Code audit:

- no OCR raw blocks public。

Red-team required: image with adversarial/secret text。

Performance/reliability required: page/image cap。

## P5-G03 MinerU2.5 Parser / Generative OCR Candidate

Capability moved: MinerU2.5-Pro / MinerU2.5 becomes candidate parser/generative OCR option.

Boundary/spec:

- candidate only。
- benchmark required before default。
- no automatic model download。

Development:

- provider adapter skeleton or mock first。

Tests:

- disabled by default。
- output candidate typed。
- exact-match fields not trusted without validation。

Code audit:

- no model asset side effects。

Red-team required: hallucinated number/date/table cases。

Performance/reliability required: resource/time cap design。

## P5-G04 Table/Layout Candidate Layer

Capability moved: PP-StructureV3 / Docling / MinerU table/layout candidates enter DocTree pipeline.

Boundary/spec:

- candidate tables/layout。
- no final truth。
- no public output direct。

Development:

- candidate shape and evidence refs。

Tests:

- table candidate refs source/page。
- malformed table handled。

Code audit:

- no HTML injection into public output。

Red-team required: table with formula/script-like content。

Performance/reliability required: table/page cap。

## P5-G05 Qwen2.5-VL / Qwen3-VL Candidate Provider

Capability moved: VLM image/table description candidates behind provider gate.

Boundary/spec:

- Qwen providers disabled by default。
- candidate/enrichment only。
- no direct public output。

Development:

- mock profile first。
- real provider separate if needed。

Tests:

- default disabled。
- candidate visibility internal/evidence。
- prompt injection document content does not become instruction。

Code audit:

- no raw response public。

Red-team required: prompt injection, hallucinated facts。

Performance/reliability required: timeout/resource cap。

## P5-G06 GLiNER2 NER Candidate

Capability moved: entity extraction candidate with evidence refs.

Boundary/spec:

- GLiNER2 candidate。
- entities not truth until postprocess validation。

Development:

- gated provider/adapter。

Tests:

- deterministic mock。
- entity refs source text span。
- no PII leak to public unless allowed。

Code audit:

- no secret-like entity public by default。

Red-team required: adversarial entity text。

Performance/reliability required: long text cap。

## P5-G07 Qwen3-Embedding Provider Gate

Capability moved: embedding provider becomes gated candidate, not vector runtime.

Boundary/spec:

- Qwen3-Embedding。
- embedding artifact internal/operator。
- no vector DB。

Development:

- mock embedding provider first。

Tests:

- deterministic mock vector。
- no vector_runtime_output。
- artifact visibility。

Code audit:

- no provider call by default。

Red-team required: sensitive text embedding visibility。

Performance/reliability required: batch size/resource cap。

## P5-G08 Zephyr Rule-Based + Layout-Aware Chunker

Capability moved: chunker becomes explainable and layout-aware without model dependency.

Boundary/spec:

- rule-based default。
- layout-aware when layout candidates exist。
- no embedding required。

Development:

- deterministic chunker。

Tests:

- stable chunk IDs。
- source/node/page refs。
- large document cap。

Code audit:

- no provider import。

Red-team required: pathological long/empty/duplicate text。

Performance/reliability required: large document performance sanity。

## P5-G09 DocTree Truth Layer

Capability moved: parser/OCR/VLM/entity candidates are reconciled into DocTree.

Boundary/spec:

- DocTree is truth layer for derived export。
- candidates remain traceable。

Development:

- node model / postprocess rules。

Tests:

- evidence refs。
- conflict resolution。
- derived export source is DocTree。

Code audit:

- no raw candidate direct public output。

Red-team required: conflicting candidates and prompt-injected candidate text。

Performance/reliability required: large document tree cap。

## P5-G10 Derived Export From DocTree

Capability moved: HTML/Markdown/TXT/LaTeX generated as derived outputs.

Boundary/spec:

- derived only。
- not canonical truth。
- public-safe projection rules。

Development:

- selected export first, one format per Goal Unit if needed。

Tests:

- export refs DocTree。
- no raw OCR/VLM leak。
- sanitization for HTML。

Code audit:

- Markdown not canonical。

Red-team required: HTML/script injection。

Performance/reliability required: large export cap if applicable。
