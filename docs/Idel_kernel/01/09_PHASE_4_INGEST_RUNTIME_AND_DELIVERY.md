# 09 Phase 4: Ingest Runtime And Delivery

## 阶段定位

Phase 4 的目标是把 `zephyr-ingest` 从 local runner/delivery substrate，提升到 production-candidate orchestration runtime。

它不是直接做 production scheduler，也不是公共 API 阶段。

Ingest 是统一 Workflow 的执行与交付外壳。UNS 和 IT 是 StepRuntime；Delivery 是 Ingest + Destination Plane，不属于 IT。

正确模型：

```text
Task / WorkflowRun
-> Source step
-> Route step
-> UNS or IT step
-> optional export/chunk/embed step
-> deliver step
-> receipt/replay/recovery
```

## 当前地基

当前已有：

- TaskV1。
- FlowProcessor。
- UNS/IT flow dispatch。
- runner `process_task`。
- local artifact dump。
- `FilesystemDestination`。
- delivery receipt。
- usage record。
- queue/spool/SQLite/worker/lock。
- DLQ/replay。
- delivery and runtime boundary registries。

当前限制：

- local runner 不等于 production scheduler。
- local queue 不等于 distributed queue。
- worker runtime 不等于 worker fleet。
- fanout 不等于 transaction。
- `DeliveryReceipt.details` 不等于 public schema。

## 目标拆分

### 4A：Task / route / flow execution contract

目标：

- 让 TaskV1、WorkflowStepResult、route decision、flow result、delivery payload 之间形成稳定 local/operator evidence chain。

验收：

- UNS 和 IT task 都能产生解释性 execution evidence。
- 至少一个 UNS representative flow 和一个 IT representative flow 都通过同一 artifact manifest 约束。
- failed/skipped/delivered 状态可追溯。

### 4B：Queue / worker local hardening

目标：

- 强化 local queue/worker/SQLite 的 deterministic behavior 和 failure handling。
- 保持 local/operator 声明。

验收：

- claim/requeue/poison/orphan/stuck 行为有测试。
- concurrency 限制明确。
- no distributed scheduler claim。

### 4C：Production-candidate runtime boundary

目标：

- 明确从 local runtime 升级 production-candidate 需要哪些事实。

验收：

- durability。
- lease/lock semantics。
- backpressure。
- graceful drain。
- restart/recovery。
- observability。
- config/deployment boundary。

本子阶段可以先定义和测试 candidate gates，但不能直接宣称 production-supported。

### 4D：Delivery semantics hardening

目标：

- 把 destination delivery、receipt、retry、DLQ、replay 的 local/operator 语义做实。

验收：

- success receipt stable。
- retryable/non-retryable classification。
- DLQ/replay provenance preserved。
- fanout partial failure policy 明确。

### 4E：External destination integration boundary

目标：

- 对 webhook、object store、DB/search/vector 等 external destinations 做 dependency/live-service 分层。

验收：

- local tests 不冒充 live integration。
- integration evidence 单独标记。
- secret/config 不泄漏。

### 4F：Public view contract draft constraint

Public API 仍属于 Phase 6。但 draft public view contracts 可以在 Phase 4 作为 artifact/public-safe projection 约束出现：

- `PublicJobView` draft。
- `PublicArtifactView` draft。
- `PublicDocumentView` draft。
- `PublicSyncView` draft。
- `PublicDeliveryView` draft。

这些 draft 不是 HTTP/API 实现。它们只约束哪些 artifact facts 可以公开，哪些 receipt details、internal paths、raw evidence、provider output 必须保持 internal/evidence。

No HTTP/API surface should be introduced before Phase 6。

## Phase 4 不做什么

- 不做 public API。
- 不做 dashboard/product status。
- 不做 global scheduler。
- 不做 exactly-once。
- 不做 delivery transaction/compensation，除非单独 phase。
- 不做 provider/model/VLM/OCR。

## Phase 4 退出标准

Phase 4 完成时，可以声明：

```text
Ingest has a hardened local/operator orchestration and delivery runtime, plus explicit production-candidate gates for queue/worker/delivery recovery.
```

完整退出依赖：

- 至少一个稳定 UNS representative flow。
- 至少一个稳定 IT representative flow。
- 两者都通过同一 artifact/evidence spine。

否则 Phase 4 只能证明本地 runner 自身，不能证明 dual-flow orchestration。

仍不能声明：

```text
Ingest is a production scheduler or exactly-once delivery platform.
```
