# Zephyr Kernel Route 02

## 目的

本目录把 `docs/Idel_kernel/01/` 的路线拆成可执行的单次 Goal Unit 任务。

每个 Goal Unit 都按一次 Codex goal 的能力范围设计，必须能在一个明确边界内完成：

- 任务设计。
- 边界与规范设定。
- 开发。
- 测试验证。
- 代码审计。
- 必要时红队破坏性验证。
- 必要时性能与可靠性验证。
- 文档沉淀。

本目录不实现源码能力，不修改 runtime、tests、validation、lockfile 或 CI。

## 判断结论

当前项目信息 **足够支撑任务分割**。

当前架构设计 **足够支撑按路线演化到目标内核**，条件是后续执行严格遵守 `docs/Idel_kernel/01/` 的统一 Workflow、Source Acquisition、Artifact/Evidence Spine、artifact profile、provider gate 和 phase gate。

这不是说当前实现已经足够。当前实现仍处于 local/operator 能力脊柱阶段。这里的“足够”只表示：

- 信息足够做工程级任务拆分。
- 架构足够作为演化路线。
- 每个具体任务执行前仍必须重新读取对应源码和测试。

## 文件结构

| 文件 | 内容 |
| --- | --- |
| `00_INDEX.md` | 本索引。 |
| `01_SUFFICIENCY_AND_ARCHITECTURE_ASSESSMENT.md` | 信息充足性和架构支撑性判断。 |
| `02_SINGLE_GOAL_TASK_UNIT_STANDARD.md` | 单次 Goal Unit 任务标准。 |
| `03_PHASE1_LOCAL_SPINE_GOALS.md` | Phase 1 local capability spine 任务拆分。 |
| `04_PHASE2_UNS_GOALS.md` | Phase 2 UNS document runtime 任务拆分。 |
| `05_PHASE3_IT_GOALS.md` | Phase 3 IT structured sync runtime 任务拆分。 |
| `06_PHASE4_INGEST_GOALS.md` | Phase 4 Ingest runtime/delivery 任务拆分。 |
| `07_PHASE5_OCR_VLM_DOCTREE_GOALS.md` | Phase 5 OCR/VLM/DocTree/provider 任务拆分。 |
| `08_PHASE6_PUBLIC_SECURITY_BENCHMARK_GOALS.md` | Phase 6 API/security/benchmark/production authority 任务拆分。 |
| `09_DEPENDENCY_ORDER_AND_RELEASE_GATES.md` | 跨阶段依赖、并行性、停止规则。 |

## 总体任务形态

任务不按“做完整 Phase”拆分，而按窄能力闭环拆分。

正确任务形态：

```text
一个输入/边界
一个 runtime path
一个 artifact/output
一组 contract/tests
一组 no-go assertions
一个文档沉淀
```

错误任务形态：

```text
实现完整 UNS runtime
实现完整 IT platform
实现全部 OCR/VLM
实现 production scheduler
实现 public API
```

## 当前不应启动的大任务

- 完整 production scheduler。
- 完整 OCR/VLM provider platform。
- 完整 Airbyte-like connector marketplace。
- 完整 public API/product surface。
- 完整 benchmark authority。

这些能力必须在前置 Goal Units 提供 source、artifact、workflow、quality、安全和 readiness evidence 后才能进入。
