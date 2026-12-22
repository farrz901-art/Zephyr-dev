# 12 Batch And Dependency Matrix

## 执行批次总览

| 批次 | 所属阶段 | 目标 | 依赖 | 风险 |
| --- | --- | --- | --- | --- |
| B0 | Phase 0 | Reality/governance lock | 已完成审计和 ledger | 低 |
| B1 | Phase 1 | Local capability spine | 当前三条最小切片 | 中 |
| B2 | Phase 2 | UNS document runtime depth | UNS local partition + JSONL bridge | 中到高 |
| B3 | Phase 3 | IT structured runtime depth | IT local cursor slice | 中到高 |
| B4A | Phase 4 early | Ingest local hardening | B1 local spine | 中到高 |
| B4 | Phase 4 full | Ingest dual-flow runtime/delivery hardening | B2 + B3 representative flows | 高 |
| B5 | Phase 5 | OCR/VLM/DocTree/provider | UNS runtime depth + benchmark discipline | 高 |
| B6 | Phase 6 | API/security/benchmark/production | stable public/output/runtime facts | 高 |

## 依赖关系

```text
B0 -> B1
B1 -> B2
B1 -> B3
B1 -> B4A
B2 -> B4
B3 -> B4
B2 -> B5
B4 -> B6
B5 -> B6
```

B4A 可以在 B1 后启动，用于 local ingest hardening。

B4 full exit 必须依赖 B2/B3 至少各有一个稳定 representative flow：

- 一个 UNS representative flow。
- 一个 IT representative flow。

否则 Ingest hardening 只能证明本地 runner 自身，不能证明 dual-flow orchestration。

## B0：Reality/governance lock

状态：基本完成。

继续维护方式：

- 只更新事实错误。
- 不继续机械扩张 P6K chain。
- 新治理必须服务于真实实现。

## B1：Local capability spine

目标：

- 连接 UNS、IT、Ingest 三个已证明切片。
- 形成 local artifact/evidence graph。
- 建立 minimal artifact/evidence spine，防止 B2/B3/B4 各写各的 artifact。
- 对 local file 和 local JSON source 做最小 source identity / source artifact 对齐。

可接受文件类型：

- focused tests。
- narrow source helper。
- local artifact writer。
- report/doc only if服务于能力验收。

禁止：

- API。
- provider/model。
- production scheduler。
- dependency expansion。

## B2：UNS document runtime depth

目标：

- 从 text/Markdown-like 扩展到 selected document type coverage。
- 让 parser wrapper 有行为证据。

依赖：

- `PublicElementV1` output 稳定。
- artifact graph discipline。

禁止：

- 把 OCR/VLM 混入普通 parser。
- 把 Markdown 变 canonical。

## B3：IT structured runtime depth

目标：

- 把 local JSON/cursor 扩展到 bounded source runtime。

依赖：

- cursor/checkpoint semantics。
- source identity/provenance。

禁止：

- hosted connector marketplace。
- distributed sync。
- exactly-once。

## B4：Ingest runtime/delivery hardening

目标：

- 让 TaskV1 -> FlowProcessor -> Delivery 成为稳定 shared execution spine。
- 让 UNS representative flow 和 IT representative flow 都通过统一 manifest/step result 进入 Ingest。

依赖：

- B4A 只依赖 B1，可先做 local runner/delivery hardening。
- B4 full exit 依赖 B2 和 B3。
- 至少一个 UNS representative flow 和一个 IT representative flow 有稳定 local evidence。
- delivery receipt/local artifacts 可复现。

禁止：

- transaction/compensation 顺手实现。
- public job view 顺手实现。
- production scheduler 顺手实现。

## B5：OCR/VLM/DocTree/provider

目标：

- 在 provider gate 下引入 document intelligence。

依赖：

- UNS parser/artifact boundaries。
- benchmark discipline。
- output safety。

禁止：

- model auto-download。
- GPU 默认启用。
- VLM output 直接 public。

## B6：API/security/benchmark/production

目标：

- 对稳定内核事实做 public/product/security/benchmark/production 投影。

依赖：

- stable public facts。
- security policy runtime。
- benchmark corpus/metrics。

禁止：

- 用 API 掩盖底层未完成。
- 用 benchmark 文档替代 benchmark evidence。

## 并行性

可以并行：

- B2 和 B3 可以在 B1 稳定后并行。
- B4A 的 local delivery hardening 可以与 B2/B3 的部分工作交错。

不应并行：

- B5 不应早于 B2 的 artifact/output discipline。
- B4 full exit 不应早于 B2/B3 representative flows。
- B6 不应早于 B4/B5 的 public-safe facts。

## 批次升级规则

一个批次完成后，只能提升它实际证明的声明。

示例：

```text
完成 B2 text/html parser slice
=> 可以声明 selected local document parser paths validated
=> 不能声明 full PDF/OCR production parser
```
