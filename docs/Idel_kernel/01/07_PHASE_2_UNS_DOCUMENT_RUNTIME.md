# 07 Phase 2: UNS Document Runtime

## 阶段定位

Phase 2 的目标是把 UNS 从 local text/Markdown-like partition 和 thin wrappers，提升为可验证的 document runtime。

这不是 VLM 阶段，不是 OCR 生产阶段，也不是 public export 阶段。

UNS 是统一 Workflow 下的 document-intelligence StepRuntime，不是独立系统。它负责文档理解、解析、OCR/Layout seam、VLM candidates、DocTree、derived export、chunks；Delivery 仍属于 Ingest + Destination。

## 当前地基

当前已有：

- local file partition。
- `PublicElementV1` JSONL bridge。
- generic Unstructured backend facade。
- partition type wrappers。
- source dispatch substrate。
- OCR seam。
- chunk/embed/vector staging。

当前限制：

- wrapper 不等于 parser quality。
- backend facade 不等于所有文档类型可用。
- OCR seam 不等于 OCR quality。
- vector staging 不等于 vector platform。
- Markdown 不是 canonical output。

## Source Acquisition 横向约束

UNS source 不是 IT connector 的附属问题。UNS document runtime 必须能接收 document-native source facts：

- local file。
- folder。
- HTTP document。
- S3 object。
- Git file。
- Google Drive。
- Confluence。
- SharePoint/OneDrive future。
- Notion future。
- Email/IMAP future。
- archive。

Phase 2 不要求完整 source platform，但每个 UNS representative flow 应能追溯：

- `SourceIdentity`。
- `SourceArtifact`。
- `CredentialRef` where applicable。
- optional `PermissionSnapshot`。
- content hash。
- materialization evidence。
- `RouteCandidate`。

## 目标拆分

### 2A：Parser capability inventory as runtime evidence

目标：

- 针对每个 partition type，建立真实 callable path evidence。
- 区分 explicit stub、thin wrapper、backend-gated、dependency-gated、behavior-proven。

验收：

- 每个类型有最小 fixture 或明确 not-supported reason。
- 不因模块存在而提升支持等级。

### 2B：Text / Markdown / HTML stable path

目标：

- 从当前 text/Markdown-like slice 扩展到 HTML。
- 坚持 `PublicElementV1` canonical output。
- Markdown/HTML 仍可作为输入或 derived export，不替代 canonical output。

验收：

- deterministic elements。
- metadata public-safe。
- no OCR/VLM。

### 2C：PDF / Office dependency-gated path

目标：

- 证明 PDF/DOCX/XLSX/PPTX 等 wrapper 在依赖可用时的最小行为。
- 明确 parser quality unknown 与 supported subset。

验收：

- dependency missing 时错误清晰。
- dependency present 时输出 contract-valid。
- 不宣称 full layout/table quality。

### 2D：Artifact graph and provenance

目标：

- 为 UNS 输出建立清晰 artifact graph。
- 区分 public elements、machine evidence、operator artifacts、raw backend evidence。

验收：

- raw backend/OCR evidence 不进入 public metadata。
- source path/hash/partition config 可追溯。

### 2E：Chunk / embedding / vector staging boundary

目标：

- 明确 chunking 和 staging 的真实支持范围。
- 如有 embedding/vector 行为，保持 staging，不升级成 vector runtime platform。

验收：

- chunks 可追溯到 elements/source refs。
- no vector DB/runtime claim。

## Phase 2 不做什么

- 不做 DeepSeek-OCR。
- 不做 VLM repair。
- 不做 production OCR。
- 不做 DocTree truth layer。
- 不做 Markdown canonical output。
- 不做 public API。
- 不做 provider/model/GPU。

## Phase 2 退出标准

Phase 2 完成时，可以声明：

```text
UNS has documented, tested, contract-validated local document runtime paths for selected document types, with explicit dependency and quality boundaries.
```

仍不能声明：

```text
UNS has production OCR/VLM document intelligence.
UNS supports all document types at high quality.
UNS is a hosted document processing platform.
```
