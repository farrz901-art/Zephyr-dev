# 04 Phase 2 UNS Document Runtime Goals

## Phase 2 目标

把 UNS 从 local text/Markdown-like slice 和 wrapper substrate，提升为 selected document runtime depth。

Phase 2 不做 production OCR/VLM，不做 provider/model/GPU，不把 Markdown 变 canonical output。

## P2-G01 Partition Capability Matrix With Behavior Fixtures

Capability moved: 区分 explicit stub、thin wrapper、dependency-gated、behavior-proven partition paths。

Boundary/spec:

- 每个 partition module 只声明实际证明的状态。
- 不声明 parser quality。

Development:

- 可新增 fixture matrix 或 narrow test helpers。
- 不重写 parser。

Tests:

- text/md/html selected fixtures。
- unsupported/stub behavior explicit。
- dependency missing errors clear。

Code audit:

- wrapper 不被写成 full support。

Red-team required: malformed fixture smoke for selected parsers。

Performance/reliability required: no, except large text sanity if touched。

## P2-G02 Text / Markdown / HTML Stable PublicElement Path

Capability moved: 扩展当前 text/Markdown-like path 到 HTML selected path。

Boundary/spec:

- output remains `PublicElementV1` / `elements.jsonl`。
- Markdown/HTML are input or derived, not canonical truth。

Development:

- narrow adapters around existing partition behavior。
- no OCR/VLM。

Tests:

- deterministic rows。
- public metadata safe。
- no derived export generated unless explicitly profile-gated。

Code audit:

- no raw parser evidence in public metadata。

Red-team required: HTML/script-like content visibility/sanitization assertions。

Performance/reliability required: repeated deterministic run。

## P2-G03 PDF / Office Dependency-Gated Minimal Proof

Capability moved: selected PDF/DOCX/XLSX/PPTX wrappers get dependency-gated behavior proof.

Boundary/spec:

- dependency absent -> clear skip/error。
- dependency present -> contract-valid output。
- no quality claim。

Development:

- smallest fixture-driven path。
- no OCR/VLM production。

Tests:

- dependency missing behavior。
- fixture if dependency available。
- no table/layout quality overclaim。

Code audit:

- no dependency/lockfile change unless separate authorized task。

Red-team required: malformed file handling。

Performance/reliability required: file size/time guard if parser is expensive。

## P2-G04 UNS Artifact Provenance Discipline

Capability moved: UNS output artifacts have source refs and visibility.

Boundary/spec:

- public elements。
- operator partition artifacts。
- internal raw backend evidence。
- derived exports only profile-gated。

Development:

- manifest/provenance integration。
- no public API。

Tests:

- all outputs registered。
- raw evidence internal。
- hash stable。

Code audit:

- no source path/secret leakage in public metadata。

Red-team required: secret-like source path / metadata.

Performance/reliability required: repeated run.

## P2-G05 Chunker Baseline Without Vector Platform

Capability moved: Zephyr rule-based chunker with source refs.

Boundary/spec:

- chunks reference elements/nodes/source。
- no embedding provider。
- no vector DB/runtime。

Development:

- rule-based chunker only。
- layout-aware hooks allowed only if local and deterministic。

Tests:

- chunk boundaries deterministic。
- chunk refs valid。
- no vector runtime artifacts。

Code audit:

- no provider/model imports。

Red-team required: oversized element / empty element。

Performance/reliability required: large document chunk count/time sanity。

## P2-G06 UNS Source Acquisition Representative Local/Folder Path

Capability moved: local file/folder source identity and materialization enter UNS path.

Boundary/spec:

- local file/folder only。
- no S3/Git/Drive/Confluence live source。

Development:

- source identity and artifact alignment。
- bounded traversal if folder included。

Tests:

- deterministic source identity。
- traversal filter behavior。
- no path traversal outside root。

Code audit:

- credential-free local source。

Red-team required: path traversal, symlink/hidden file policy if supported。

Performance/reliability required: folder size cap if traversal implemented。
