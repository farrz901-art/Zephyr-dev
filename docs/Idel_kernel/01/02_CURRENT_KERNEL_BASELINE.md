# 02 Current Kernel Baseline

## 当前状态一句话

当前 Zephyr 已经不是空壳，也不是纯治理文档集合。它有真实的本地内核能力地基，但主要仍处于 local/operator 和 contract/policy/boundary 阶段。

## 已完成的 P6K/治理面

| 领域 | 当前状态 | 工程意义 |
| --- | --- | --- |
| Reality audit | AUDIT1/AUDIT2 已完成 | 确认真实能力集中在 `zephyr-ingest`、`uns-stream`、`it-stream`。 |
| Debt cut plan | AUDIT2 50 findings 已被映射到 repair batches | 避免泛泛 cleanup。 |
| Contract export fence | `contracts/v2` export policy 已建立 | 防止 planning/fixture/support contract 被误读为 runtime API。 |
| Test taxonomy | 测试信号已分类 | 区分 behavior、contract、fixture、boundary、report、governance。 |
| Docs/validation freeze | governance artifacts 已索引/冻结 | 防止继续机械生成 P6K 链。 |
| Source ledger | file-level source ledger 和 QA correction 已完成 | 当前源码现实有可查台账。 |

这些成果很重要，但它们主要是 guardrail，不是目标内核运行能力本身。

## 已完成的边界收紧

| 边界 | 当前产物 | 能力声明 |
| --- | --- | --- |
| Ingest local runtime support | `support_boundary.py` 与测试 | runner/CLI/queue/worker/SQLite 等被分类为 local/operator 或需单独 phase。 |
| Delivery/fanout/idempotency | `delivery_boundary.py` 与测试 | fanout、receipt details、exactly-once、transaction 被明确限制。 |
| UNS document runtime substrate | `document_runtime_boundary.py` 与测试 | source dispatch、partition、OCR seam、VLM、vector staging 边界清楚。 |
| IT structured-flow semantics | `structured_flow_boundary.py` 与测试 | local sync/cursor/checkpoint 与 hosted connector/distributed sync 分离。 |

这些边界让后续实现更安全，但它们不等于生产实现。

## 已证明的真实能力切片

| 切片 | 已证明内容 | 仍不证明 |
| --- | --- | --- |
| UNS local text partition | 本地 UTF-8 text/Markdown-like 输入，经 UNS local partition，产生 `PublicElementV1` rows 和 deterministic `elements.jsonl`。 | PDF/OCR/Office/table/layout/parser quality。 |
| IT local cursor | 本地 JSON fixture 经 `process_file` 和 `run_it_sync_from_process_result_v1`，产生 deterministic `ItReadResultV1` 和 cursor checkpoint。 | hosted connector platform、distributed sync、exactly-once。 |
| Ingest local delivery | 本地 JSON fixture 经 `process_task`、IT flow、`FilesystemDestination`，产生 receipt/run_meta/usage/local artifacts。 | production scheduler、fanout transaction、public API、public receipt schema。 |

## 当前各包事实

### zephyr-core

当前角色：

- 基础 contracts。
- versioning / run context / errors。
- 大量 v2 contracts、fixtures、policies、planning/governance surface。

当前限制：

- contract 存在不等于 runtime。
- v2 export surface 仍大。
- 反向消费关系需要持续保持清晰。

### uns-stream

当前角色：

- 文档/非结构化流的本地 substrate。
- local file partition。
- service/backend facade。
- partition wrapper。
- PublicElementV1 JSONL bridge。
- OCR seam 和 vector/chunk staging。

当前限制：

- wrapper 不等于 parser quality。
- OCR seam 不等于 OCR quality。
- VLM 不属于当前 runtime。
- Markdown 不是 canonical public output。

### it-stream

当前角色：

- 本地结构化处理。
- bounded source readers。
- sync runtime。
- cursor/checkpoint/incremental behavior。
- staging/projection/vector handoff artifacts。

当前限制：

- 不是 Airbyte-like platform。
- 不是 hosted connector catalog。
- 不是 distributed sync。
- vector handoff 不是 vector runtime platform。

### zephyr-ingest

当前角色：

- TaskV1 -> FlowProcessor -> Delivery 编排核心。
- runner / CLI / queue / worker / lock / SQLite / DLQ / replay / destinations。
- local/operator delivery and artifacts。

当前限制：

- runner 不是 production scheduler。
- queue/worker 不是 distributed runtime。
- delivery receipt details 不是 public schema。
- fanout 不是 transaction/compensation。

### zephyr-vlm

当前角色：

- inert/sentinel package。
- future VLM boundary marker。

当前限制：

- 没有 provider/model/GPU/download/runtime behavior。
- 没有 DeepSeek-OCR/DeepSeek-OCR2/LocalDocumentVLM implementation。

## 当前最重要判断

项目已经完成“边界降噪”和“最小能力证明”的起点，但还没进入大规模目标内核实现阶段。

路线应从当前三个本地能力切片继续垂直加深，而不是回到 P6K 文档扩张。

## 当前尚未统一的关键底座

当前 UNS、IT、Ingest 都各自有真实本地产物，但还没有完整统一的 Workflow / Artifact / Evidence 语言。

当前不能假设：

- UNS artifact、IT artifact、Ingest receipt 天然属于同一个 artifact graph。
- Delivery 是 IT 的一部分。
- route decision 已经是运行时事实。
- public view contract 已经存在。

Route 01 后续阶段必须先把这些事实纳入共同约束：

- UNS 和 IT 是同一 Workflow 下的 StepRuntime。
- Source Acquisition 横跨 UNS 和 IT。
- Ingest + Destination 负责 delivery。
- Phase 1 需要最小 artifact manifest，而不是完整 evidence graph。
