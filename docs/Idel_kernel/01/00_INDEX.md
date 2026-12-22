# Zephyr Kernel Route 01

## 文档目的

本目录从当前 Zephyr 内核现实出发，自顶向下拆分到目标 Zephyr 理想内核的工程路线。

它不是对 `docs/Idel_kernel/00/` 的重复改写。`00` 是目标内核蓝图，本目录回答另一个问题：

```text
当前项目已经到哪里？
距离目标内核还缺什么？
应该按什么工程层级、批次、阶段去补齐？
每一阶段怎样避免把治理文件、合同、适配器、边界登记误读成真实能力？
```

## 输入依据

- `docs/Idel_kernel/00/part00.md` 到 `part17.md`：目标 Zephyr 理想内核蓝图。
- `docs/kernel/ZEPHYR_KERNEL_REALITY_AUDIT1.md`：P6K 后的宏观现实审计。
- `docs/kernel/ZEPHYR_KERNEL_REALITY_AUDIT2_PACKAGE_DEEPDIVE.md`：包级现实深挖。
- `docs/kernel/ZEPHYR_KERNEL_DEBT_CUT_PLAN1.md`：AUDIT2 发现到 repair batch 的映射。
- `docs/kernel/*.md` 中的边界、冻结、能力切片文档。
- `docs/kernel-old/source-ledger/*.md`：当前源码文件级现实台账。
- 当前源码事实：`zephyr-core`、`uns-stream`、`it-stream`、`zephyr-ingest`、`zephyr-vlm` 的现有边界。

## 分卷结构

| 文件 | 作用 |
| --- | --- |
| `00_INDEX.md` | 本索引，说明路线文档的边界和阅读顺序。 |
| `01_ENGINEERING_METHOD.md` | 适合 Zephyr 当前阶段的工程思想。 |
| `02_CURRENT_KERNEL_BASELINE.md` | 当前内核已到达的位置。 |
| `03_TARGET_KERNEL_GAP_MAP.md` | 当前现实到目标内核的缺口图。 |
| `04_LAYERED_ROUTE_MAP.md` | 顶层层级路线：从事实层到生产内核层。 |
| `05_PHASE_0_REALITY_AND_GOVERNANCE_LOCK.md` | 阶段 0：已完成/应冻结的现实审计和治理层。 |
| `06_PHASE_1_LOCAL_CAPABILITY_SPINE.md` | 阶段 1：本地可运行能力脊柱。 |
| `07_PHASE_2_UNS_DOCUMENT_RUNTIME.md` | 阶段 2：UNS 文档运行时。 |
| `08_PHASE_3_IT_STRUCTURED_SYNC_RUNTIME.md` | 阶段 3：IT 结构化同步运行时。 |
| `09_PHASE_4_INGEST_RUNTIME_AND_DELIVERY.md` | 阶段 4：Ingest 运行时与交付。 |
| `10_PHASE_5_OCR_VLM_DOCTREE_PROVIDER.md` | 阶段 5：OCR、VLM、DocTree、Provider。 |
| `11_PHASE_6_PUBLIC_API_SECURITY_BENCHMARK.md` | 阶段 6：Public API、安全治理、benchmark authority。 |
| `12_BATCH_AND_DEPENDENCY_MATRIX.md` | 分批执行矩阵与依赖关系。 |
| `13_ACCEPTANCE_GATES_AND_STOP_RULES.md` | 验收门槛、停止规则、反过度声明规则。 |

## 总体判断

当前项目已经完成了大量 P6K 边界、治理、QA、索引、冻结、源码台账和最小能力切片工作。其价值是把项目从“文档/边界扩张”拉回到“真实可运行能力”。

但当前仍不是目标理想内核。当前最强的真实能力是：

- UNS 本地 text/Markdown-like partition 到 `PublicElementV1` / `elements.jsonl`。
- IT 本地 JSON fixture 到 `ItReadResultV1` / cursor checkpoint。
- Ingest 本地 IT flow 到 filesystem delivery / receipt / local artifacts。

目标内核还需要逐层补齐：

- document runtime quality。
- OCR/Layout quality。
- VLM/provider runtime。
- DocTree/postprocess/derived export。
- bounded but real IT connector/runtime platform。
- production-candidate ingest queue/worker/delivery。
- public API/product view。
- security/governance runtime。
- benchmark authority。

## Route 01 Correction 约束

本目录的路线应按统一 Workflow 模型理解：

```text
Workflow
-> Source Acquisition
-> Route / Capability Decision
-> Step Runtime
   -> UNS step
   -> IT step
   -> export/chunk/embed step
   -> deliver step
-> Artifact / Evidence Graph
-> Ingest / Recovery
```

UNS 和 IT 不是两个互不相关的执行孤岛。它们是同一个 Task / Route / Artifact / Policy 约束下的两类 StepRuntime：

- UNS 负责 document intelligence step：document parsing、OCR/Layout、VLM candidates、DocTree、derived export、chunks。
- IT 负责 structured sync step：spec/check/discover、read records、state/checkpoint、resume、projection。
- Delivery 不属于 IT。交付到 filesystem、S3、webhook、Kafka、DB、OpenSearch、vector DB 属于 Ingest + Destination / Delivery Plane。

## 阅读顺序

先读 `01_ENGINEERING_METHOD.md`，再读 `02_CURRENT_KERNEL_BASELINE.md` 和 `03_TARGET_KERNEL_GAP_MAP.md`，最后按 `05` 到 `11` 的阶段顺序阅读。

`12_BATCH_AND_DEPENDENCY_MATRIX.md` 用于查看批次和依赖。

`13_ACCEPTANCE_GATES_AND_STOP_RULES.md` 用于判断每一阶段是否可以升级能力声明。
