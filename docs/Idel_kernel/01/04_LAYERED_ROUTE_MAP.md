# 04 Layered Route Map

## 顶层路线

从当前项目到目标内核，应按七层推进。

```text
Layer 0: Reality / Governance Lock
Layer 1: Local Capability Spine
Layer 2: Flow Runtime Depth
Layer 3: Orchestration / Delivery Runtime
Layer 4: Quality / Provider / Doc Intelligence
Layer 5: Public / Product / Security Surface
Layer 6: Production Readiness / Benchmark Authority
```

## 统一 Workflow 模型

路线层必须先把 UNS、IT、Export、Delivery 都约束为 Workflow steps，而不是让每个包自然形成自己的产物和恢复习惯。

```text
Workflow
-> Source Acquisition
-> Route / Capability Decision
-> Step Runtime
   -> UNS step
   -> IT step
   -> postprocess/export/chunk/embed step
   -> deliver step
-> Artifact / Evidence Graph
-> Ingest / Recovery
```

### Minimum workflow vocabulary

Phase 1 不需要实现完整 workflow engine，但需要让最小切片能被同一种语言描述。

`WorkflowSpec` 最小字段：

- `workflow_id`。
- `steps`。
- `step_id`。
- `step_kind`: `source | route | uns | it | postprocess | export | chunk | embed | deliver`。
- `input_refs`。
- `output_policy`。
- `depends_on`。
- `failure_policy`。

`WorkflowRun` 最小字段：

- `workflow_run_id`。
- `task_id`。
- `steps`。
- `status`。
- `artifact_manifest_ref`。
- `evidence_graph_ref`。

`WorkflowStepResult` 最小字段：

- `step_id`。
- `step_kind`。
- `flow_kind`。
- `status`。
- `output_refs`。
- `artifact_refs`。
- `evidence_refs`。
- `warnings`。
- `errors`。

Phase 1 只需要让 UNS local slice、IT local slice、Ingest local delivery slice 能被同一种 artifact/evidence spine 描述。

## Source Acquisition 横向层

Source Acquisition 是横向 foundation，不属于 IT 独占。

- UNS source 负责 document materialization。
- IT source 负责 structured progression。
- 两者都应产生 source identity、credential boundary、content hash、materialization evidence、route candidate。

## Layer 0：Reality / Governance Lock

目标：

- 防止继续把 P6K 文档链误读成能力。
- 冻结旧治理痕迹。
- 保留 source ledger 和边界 registry 作为 guardrail。

当前状态：

- 基本完成。

退出条件：

- 每个未来实现都引用 source reality，而不是引用旧 plan 作为能力证明。

## Layer 1：Local Capability Spine

目标：

- 证明一条最小、可运行、可验证的内核能力脊柱。

当前已完成的脊柱片段：

- UNS local document -> `PublicElementV1` / `elements.jsonl`。
- IT local JSON -> `ItReadResultV1` / cursor checkpoint。
- Ingest local JSON -> IT flow -> filesystem delivery receipt。

下一步方向：

- 把这些片段连接成更完整的 local dual-flow evidence graph。
- 建立最小 artifact manifest，防止 UNS、IT、Ingest 各自写不同产物约定。
- 对 local file 和 local JSON 先做 source identity / artifact spine 对齐。
- 保持无 API、无 provider、无 production scheduler、无 output schema 扩张。

## Layer 2：Flow Runtime Depth

目标：

- UNS 和 IT 各自从 local slice 深化为可持续扩展的 flow runtime。

UNS 重点：

- parser/backend capability map。
- document type coverage。
- PublicElement/DocTree/artifact separation。
- OCR seam 使用边界。

IT 重点：

- bounded connector runtime。
- source specs。
- cursor/checkpoint/resume。
- error/retry/lineage。

退出条件：

- 每个 flow 都有至少一个真实代表路径通过 golden/regression 和 artifact inspection。

## Layer 3：Orchestration / Delivery Runtime

目标：

- 把 flow 能力通过 `zephyr-ingest` 统一编排和交付。

重点：

- TaskV1 identity。
- route/flow processor。
- queue/worker local to production-candidate transition。
- delivery receipt and replay/DLQ。
- operator artifacts。

退出条件：

- local/operator 交付和失败恢复路径可复现。
- production-candidate 声明有并发、durability、recovery evidence 支撑。

## Layer 4：Quality / Provider / Doc Intelligence

目标：

- 引入 OCR/Layout/VLM/DocTree/derived export，但必须 provider-gated。

重点：

- OCR baseline。
- layout/table/reading order。
- VLM as candidate generator。
- DocTree as document truth layer。
- derived exports from DocTree, not canonical replacement。

退出条件：

- OCR/VLM 不直接写 public output。
- 每个模型/provider 行为有 no-download、license、安全、benchmark gate。

## Layer 5：Public / Product / Security Surface

目标：

- 将稳定内核事实投影为 public/product surface。

重点：

- public job view。
- public artifact view。
- source/destination identity。
- authn/authz。
- visibility policy。
- safe errors。

退出条件：

- public API 只暴露稳定 public-safe facts。
- internal evidence、OCR/VLM candidates、worker traces 不泄漏。

Public API 保持在后置阶段；但 public view contract draft 可更早作为 artifact visibility 和 public-safe projection 约束。

## Layer 6：Production Readiness / Benchmark Authority

目标：

- 将 local/operator/prod-candidate 能力升级为 production-supported。

重点：

- benchmark corpus。
- SLO/SLI。
- failure drills。
- deployment packaging。
- observability。
- release readiness。

退出条件：

- 生产声明有可重复 evidence，而不是文档意图。

## 横向纪律

每一层都必须遵守：

- contract 不等于 runtime。
- wrapper 不等于 quality。
- seam 不等于 provider/runtime。
- local runner 不等于 scheduler。
- receipt details 不等于 public schema。
- benchmark artifact 不等于 benchmark authority。
- source module 不等于 source platform。
- UNS/IT runtime 不等于各自独立 workflow。
