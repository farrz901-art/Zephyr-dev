# 06 Phase 1: Local Capability Spine

## 阶段定位

Phase 1 的目标是把 Zephyr 从治理/边界状态拉回真实内核：先形成最小可运行、可验证、可复现的 local capability spine。

Phase 1 还必须建立最小 Workflow / Artifact / Evidence 约束。它不实现完整 workflow engine，也不输出完整 evidence graph；它只让 UNS local slice、IT local slice、Ingest local delivery slice 能被同一种 manifest 和 step result 语言描述。

UNS 和 IT 不是两个互不相关的执行孤岛：

- 需要文档理解、解析、OCR、DocTree、HTML/Markdown 的 step 走 UNS。
- 需要结构化 records 读取、同步、checkpoint、resume 的 step 走 IT。
- 需要把结果交付到外部系统的 step 走 Ingest + Destination。

## 当前已经证明的三段能力

### 1. UNS local document slice

已证明：

- local UTF-8 `.txt` / Markdown-like input。
- existing local partition。
- `PublicElementV1` rows。
- deterministic `elements.jsonl`。

不证明：

- PDF/Office/image parser quality。
- OCR quality。
- DocTree。
- Markdown canonical output。
- production artifact store。

### 2. IT local cursor slice

已证明：

- local JSON fixture。
- `process_file`。
- `run_it_sync_from_process_result_v1`。
- deterministic `ItReadResultV1`。
- full_refresh / incremental previous_cursor filtering。
- checkpoint-only empty incremental。

不证明：

- live connector platform。
- hosted catalog。
- distributed sync。
- exactly-once。
- vector runtime。

### 3. Ingest local delivery slice

已证明：

- local JSON fixture。
- `process_task`。
- IT flow processor。
- `FilesystemDestination`。
- `DeliveryReceipt(ok=True)`。
- `delivery_receipt.json`、`run_meta.json`、usage、IT artifacts。

不证明：

- production scheduler。
- fanout transaction。
- public job view。
- public receipt details schema。
- queue/worker production semantics。

## Phase 1 还应补齐的能力脊柱

| 子方向 | 目标 | 不允许顺手引入 |
| --- | --- | --- |
| Dual-flow local evidence | UNS 和 IT 均可通过 ingest 进入统一 local artifact graph。 | hosted platform、API、scheduler。 |
| Route decision evidence | 对一个 local input 产生明确 route decision artifact。 | broad route engine、production planner。 |
| Artifact graph | 把 elements/read-result/receipt/run-meta/usage 串成可检查链。 | public API、dashboard。 |
| Failure slice | 证明本地失败可分类、可记录、不会伪装成功。 | global retry orchestration、exactly-once。 |
| Golden fixtures | 为三条切片形成稳定 fixture/golden。 | benchmark authority。 |
| Source identity alignment | local file 和 local JSON source 都有最小 source identity / source artifact 描述。 | full connector platform。 |
| Minimal artifact/evidence spine | 每次 local run 常驻 manifest，登记核心 artifact、visibility、producer、hash。 | full evidence graph、raw OCR/VLM/debug dump。 |

## Why Phase 1 needs minimal artifact/evidence spine

如果 Phase 1 不先定义最小 artifact manifest，后续阶段会自然分裂：

- Phase 2 UNS 会按 parser 习惯写 elements/parser/chunks。
- Phase 3 IT 会按 sync 习惯写 records/state/checkpoint。
- Phase 4 Ingest 会按 runner/delivery 习惯写 run_meta/receipt/usage。

短期看都能跑，长期会导致：

- API 不知道哪些 artifact 可以公开。
- Delivery 不知道哪些 artifact 可以交付。
- Replay 不知道哪些 artifact 可复用。
- Benchmark 不知道如何读取统一输出。
- Security 不知道 visibility 如何判断。
- EvidenceGraph 无法从 source 串到 output 和 delivery。

因此 Phase 1 必须先建立 minimal artifact/evidence spine。这不是治理扩张，而是后续真实能力的共同底座。

## Artifact profiles

Phase 1 必须避免把每次运行产物做得过重。

| Profile | 用途 | 输出原则 |
| --- | --- | --- |
| `minimal` | 默认 profile，用于普通本地开发和 CI。 | 只输出 run_meta、task、route_decision.min、flow_result、artifact_manifest、核心 output。 |
| `operator` | 本地 operator 调试。 | minimal + delivery_receipt、usage_record、batch_report、warnings。 |
| `golden` | 回归测试。 | 输出 deterministic artifacts 和 manifest，不输出 raw debug。 |
| `debug` | 疑难排查。 | 可输出 parser/OCR/VLM raw evidence、trace、review.html，默认关闭。 |
| `benchmark` | 质量评估。 | 输出 corpus、metrics、threshold、quality_report，独立运行。 |

原则：

- `artifact_manifest.json` 必须常驻。
- raw provider response / raw OCR / full evidence graph / review.html 必须 profile-gated。
- Phase 1 只要求 minimal spine，不要求 full evidence graph。

## 工程批次建议

### Batch 1A：Local dual-flow fixture spine

目标：

- 一个 UNS local doc fixture。
- 一个 IT local JSON fixture。
- 都通过现有 flow/ingest/local artifacts 路径。
- 输出保持本地 operator evidence。

验收：

- deterministic artifacts。
- contract validation。
- no API / no provider / no VLM / no scheduler。

### Batch 1B：Route evidence minimal runtime

目标：

- 不做完整调度大脑。
- 仅为 local task 产出 route decision evidence。
- route result 可解释：为什么走 UNS/IT，为什么不走 OCR/VLM/API。

验收：

- route evidence 是 operator artifact。
- 不改变 public output schema。

### Batch 1C：Local failure and recovery facts

目标：

- 一个 UNS failure。
- 一个 IT failure。
- 一个 delivery failure。
- 均产生可检查 local evidence。

验收：

- failure 不需要 distributed recovery。
- DLQ/replay 只证明 local/operator path。

### Batch 1D：Minimal Artifact / Evidence Spine

目标：

- UNS local document slice、IT local cursor slice、Ingest local delivery slice 都必须输出同一种最小 artifact manifest。
- 不要求完整 EvidenceGraph。
- 不要求 raw OCR/VLM/debug evidence。
- 不要求 production artifact store。
- 只要求每个核心 artifact 可登记、可追踪、可分类。

最小退出标准：

1. 每个 local run 都产生 `artifact_manifest.json`。
2. `artifact_manifest.json` 至少登记 `artifact_kind`、`path`、`schema_version`、`visibility`、`producer`、`run_id`、`task_id`、`source_ref`、`hash` 或 `hash_status`。
3. 每个 run 至少有 `run_meta.json`、`task.json`、`route_decision.min.json` 或 `route_decision.json`、`flow_result.json`。
4. UNS local slice 的 `elements.jsonl` 必须登记为 public-capable artifact。
5. IT local slice 的 `read_result.json` / `checkpoint.json` 必须登记为 operator/internal artifact。
6. Ingest delivery 的 `delivery_receipt.json` 必须登记为 operator/evidence artifact，且 `details` 不被标记为 public schema。
7. 同输入同配置下，artifact 列表和关键 hash 稳定；`run_id`、timestamp 等允许波动。
8. 至少有一个 failure fixture，失败时也能产生 run_meta、flow_result、artifact_manifest 或 failure_report。
9. 测试或验证脚本应能发现未登记输出文件。
10. 测试或验证脚本应能检查 public/operator/internal/evidence visibility 不混淆。

## Phase 1 退出标准

Phase 1 完成时，应能声明：

```text
Zephyr has a local, deterministic, dual-flow kernel spine:
local input -> source identity -> route decision -> flow runtime -> contract-validated artifact -> artifact manifest -> ingest local delivery -> receipt/evidence.
```

仍不能声明：

```text
Zephyr is production-ready.
Zephyr has OCR/VLM runtime.
Zephyr has a public API product.
Zephyr has distributed scheduler or exactly-once delivery.
```
