# 05 Phase 0: Reality And Governance Lock

## 阶段定位

Phase 0 是当前项目已经基本完成的基础阶段。它的目标不是增加能力，而是建立正确的现实边界。

## 已完成内容

| 工作 | 状态 | 当前价值 |
| --- | --- | --- |
| Reality Audit 1 | 完成 | 确认 P6K guardrails 不等于 kernel capability。 |
| Reality Audit 2 | 完成 | 包级列出 ingest/UNS/IT/core 的 P1/P2/P3 现实问题。 |
| Debt Cut Plan | 完成 | 将 50 个 findings 归入具体 repair batches。 |
| Contract Export Policy Fence | 完成 | 给 `contracts/v2` export surface 加 policy fence。 |
| Test Signal Taxonomy | 完成 | 区分行为测试和治理/报告/边界测试。 |
| Docs/Validation Index Freeze | 完成 | 冻结 P6K 机械治理链，防止继续扩张。 |
| Source Ledger | 完成 | 文件级说明当前源码现实，并修正 QA 分类误差。 |

## 阶段产物的正确用法

这些产物应该作为：

- guardrail。
- source reality reference。
- anti-overclaim control。
- future implementation acceptance context。

不应该作为：

- runtime capability。
- production readiness。
- parser/OCR/VLM quality proof。
- API/product readiness。
- benchmark authority。

## 已经沉淀的边界纪律

Phase 0 已经把以下错误推理压住：

```text
contract exists -> runtime exists
boundary registry exists -> production support exists
wrapper exists -> parser quality exists
OCR seam exists -> OCR quality exists
VLM package exists -> VLM runtime exists
local queue exists -> distributed scheduler exists
DeliveryReceipt.details exists -> public schema exists
benchmark artifact exists -> benchmark authority exists
```

## Phase 0 的完成判定

可以认为 Phase 0 已经完成，因为：

- 当前现实已有审计。
- P6K artifacts 已经冻结/索引。
- 核心边界已有 registry。
- source ledger 已经存在。
- 最小能力切片已经开始。

## Phase 0 之后的纪律

后续不应继续以 “再做一个 P6K boundary/QA/matrix” 作为主线。

允许新增治理文档的条件：

- 支撑一个真实实现 phase。
- 明确对应一个运行时风险。
- 有具体验收门槛。
- 不重复已有 freeze/index/taxonomy。

## 不应继续投入的方向

- 继续扩大 docs/validation 链条。
- 继续增加 planning-only contract。
- 继续写没有实现对象的 readiness matrix。
- 继续把测试用例主要投向报告字段存在性。
- 继续绕开 local capability spine。

## Phase 0 对后续阶段的硬约束

后续每个阶段必须引用：

- 当前源码事实。
- 当前边界 registry。
- 当前 capability evidence。
- 当前 unknowns。

如果一个阶段无法说明它提升了哪个真实能力，就不应该启动。
