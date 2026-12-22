# 01 Sufficiency And Architecture Assessment

## 结论

信息充足：是，足以做路线级任务分割。

架构支撑：是，足以支撑从当前 local/operator kernel substrate 演化到目标 Zephyr kernel。

限制：不足以跳过每个任务的源码读取、细化设计、测试验证、审计和风险验证。

## 信息为什么足够

当前已有四类信息源。

### 1. 目标蓝图

`docs/Idel_kernel/00/` 已经定义：

- Zephyr 理想内核。
- Core / Source / Route / UNS / IT / OCR / VLM / Ingest / Delivery / Artifact / Benchmark / Security planes。
- 当前事实、行为证明、理想目标三层分离。
- 反过度声明规则。

### 2. 路线约束

`docs/Idel_kernel/01/` 已经定义：

- 统一 Workflow 模型。
- UNS/IT 作为 StepRuntime。
- Source Acquisition 横向底座。
- Phase 1 minimal Artifact/Evidence Spine。
- artifact profiles。
- B2/B3/B4 依赖。
- Phase 5 provider recommendation matrix。
- security/benchmark discipline 前置。
- public API 后置，public view draft 可前置。

### 3. 当前源码现实

`docs/kernel-old/source-ledger/` 已经提供：

- 文件级源码台账。
- cross-package import ledger。
- IO/artifact side-effect ledger。
- capability evidence ledger。
- unknowns and unproven claims。
- QA correction report。

### 4. 当前 kernel 阶段产物

`docs/kernel/` 和 `validation/` 已经证明：

- reality audit。
- debt cut plan。
- boundary registries。
- contract export policy fence。
- test taxonomy。
- docs/validation freeze。
- minimal capability slices。

## 信息仍然不足的地方

这些不足不阻止任务分割，但会阻止直接实现或直接升级 maturity：

| 不足 | 影响 | 处理方式 |
| --- | --- | --- |
| 每个未来 source/provider 的 live integration 细节不完整 | 不能直接实现 live support | 每个 connector/provider 独立 Goal Unit 内重新读取源码和配置。 |
| benchmark corpus/metrics/threshold 尚未建立 | 不能宣称 quality authority | Phase 6 或 Phase 5 quality-gated tasks 建立。 |
| public view contract 还只是路线约束 | 不能启动 API | Phase 4 draft，Phase 6 稳定。 |
| provider/model/GPU/download policy 未实现 | 不能启用真实 VLM/OCR provider | Phase 5 provider gate tasks。 |
| production queue/worker/delivery readiness 未证明 | 不能宣称 production runtime | Phase 4/6 reliability tasks。 |

## 架构为什么足够

当前架构有正确演化支点。

### 1. 包边界是可演化的

- `zephyr-core`：合同和基础事实。
- `uns-stream`：document intelligence runtime。
- `it-stream`：structured sync runtime。
- `zephyr-ingest`：Task / FlowProcessor / Delivery orchestration。
- `zephyr-vlm`：future provider boundary marker。

### 2. 执行链已存在

当前已经有：

```text
TaskV1 -> FlowProcessor -> Delivery
```

这是目标 Workflow 的最小脊柱。

### 3. 双 runtime 模型合理

UNS 和 IT 不需要互相吞并。

- UNS 处理 document parsing / OCR / VLM candidates / DocTree / chunks。
- IT 处理 structured record sync / checkpoint / resume / projection。
- Delivery 统一归 Ingest + Destination。

### 4. Guardrails 已经足够

已有 boundary registry、export policy、test taxonomy、source ledger 和 docs freeze，可防止后续实现过度声明。

## 架构风险

架构可以支撑路线，但有几个必须先补的关键点：

- Phase 1 必须先落 minimal artifact manifest。
- Source Acquisition 必须横向统一，否则 UNS/IT source 会分裂。
- Public View draft 必须早于 API。
- Provider output 必须始终是 candidate，不是 truth。
- Benchmark discipline 必须从早期 gate 开始，而不是 Phase 6 才出现。

## 是否进入任务分割

可以进入。

但任务分割必须遵守：

- 每个 Goal Unit 都有窄边界。
- 每个 Goal Unit 都有 no-go list。
- 每个 Goal Unit 都有测试与审计。
- 高风险任务必须包含 red-team。
- 性能/可靠性任务必须包含规模或故障验证。
- 任何任务完成都不自动提升 production maturity。
