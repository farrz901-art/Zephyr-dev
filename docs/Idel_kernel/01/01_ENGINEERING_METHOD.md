# 01 Engineering Method

## 核心工程思想

Zephyr 当前最需要的不是继续扩展治理链，而是用严格工程方法把本地真实能力逐层抬升到目标内核。

路线采用以下原则。

## 1. Evidence-first

每个能力只能从三类证据升级：

| 证据层 | 可声明内容 | 不可声明内容 |
| --- | --- | --- |
| Source reality | 源码里存在某个函数、类、适配器、合同、边界登记。 | 行为已经正确、质量已经达标、生产可用。 |
| Behavior proof | 本地测试或可复现运行证明某条路径工作。 | 生产运行时、外部服务稳定性、性能/SLO。 |
| Readiness proof | corpus、benchmark、failure drill、operator evidence、security gate 都通过。 | 超出门槛的泛化能力。 |

工程路线中任何阶段都必须先给出证据，再提升声明。

## 2. Local-first, then operator, then production

当前项目已经有真实 local/operator substrate。目标路线不应跳过本地能力，直接做 API、生产调度器或 VLM 平台。

升级顺序应为：

```text
local runnable slice
-> deterministic behavior
-> golden/regression coverage
-> operator artifacts and recovery facts
-> production-candidate runtime boundaries
-> production readiness gates
```

## 3. Contract-first, but not contract-only

`zephyr-core` 的 contract 是边界语言，不是运行时实现。

正确做法：

- 先确认合同是否是真正 runtime/public/artifact/output contract。
- 再确认哪个包消费它。
- 再确认运行时是否产生、验证、持久化或交付该 shape。
- 最后才允许把它写入能力声明。

错误做法：

- 因为 `contracts/v2` 有 VLM/provider/API/plan contract，就宣称 VLM/provider/API 已实现。
- 因为 fixture 存在，就宣称行为已覆盖。
- 因为 export surface 很大，就宣称 public API 成熟。

## 4. Capability spine before platform breadth

Zephyr 目标内核很大，不能按功能表横向铺开。当前应先打造一条能力脊柱：

```text
local source/input
-> flow runtime
-> contract-validated artifact
-> canonical/local output
-> ingest orchestration
-> delivery receipt
-> deterministic tests
```

当前已经开始形成三段脊柱：

- UNS local document partition。
- IT local cursor/checkpoint。
- Ingest local delivery。

后续扩展应优先让这些脊柱更完整，而不是先做更多治理面。

## 4.1 Unified workflow before isolated flow growth

UNS 和 IT 不应各自形成独立产物习惯、路由习惯和恢复习惯。它们应被约束为同一 Workflow / Task / Route / Artifact / Policy 体系下的 StepRuntime。

正确拆分是：

- 需要文档理解、解析、OCR、DocTree、HTML/Markdown 派生输出的 step 走 UNS。
- 需要结构化 records 读取、同步、checkpoint、resume 的 step 走 IT。
- 需要把结果交付到外部系统的 step 走 Ingest + Destination。

错误拆分是按“处理 vs 传输”粗暴二分，把 IT 误当成 delivery/transmission plane，或把 UNS 误当成所有非结构化工作的独立系统。

IT 不是 delivery plane。UNS 也不是全部非结构化文件的万能平台。两者都必须服务于统一 Workflow。

## 4.2 Source acquisition is cross-cutting

Source Acquisition 不是 IT 独有问题。UNS 和 IT 都有 Source。

UNS source 更偏 document/materialization：

- local file / folder。
- HTTP document。
- S3 object。
- Git file。
- Google Drive / Confluence。
- archive。

IT source 更偏 structured progression：

- local JSON。
- Airbyte message JSON。
- HTTP cursor。
- PostgreSQL / SQLite / ClickHouse / MongoDB。
- Kafka。
- S3 CSV/NDJSON。

两类 source 最终都应产生可路由事实：

- `SourceIdentity`。
- `SourceArtifact` 或 `StructuredSourceArtifact`。
- `CredentialRef`。
- optional `PermissionSnapshot`。
- content hash。
- materialization evidence。
- `RouteCandidate`。

## 5. Boundary registry is guardrail, not runtime

当前已有多个 boundary registry：

- ingest local runtime support boundary。
- ingest delivery/fanout/idempotency boundary。
- UNS document runtime substrate boundary。
- IT structured-flow semantics boundary。

这些文件的作用是防止过度声明。它们不自动提供生产能力。

后续实现必须遵守这些 registry，但不能把 registry 本身当成果。

## 6. Narrow vertical slices beat broad horizontal rewrites

每次真实能力增强应尽量是窄的垂直切片：

- 一个输入类型。
- 一个 flow。
- 一个 canonical/local output。
- 一个可复现测试。
- 一个明确不支持清单。

不应一次性改造：

- 所有 parser。
- 所有 connector。
- 所有 destination。
- 全局 scheduler。
- VLM/provider/model/GPU。
- API/product。

## 6.1 Artifact profile discipline

每次运行不能默认输出完整 evidence graph、raw OCR/VLM、review.html、benchmark report。路线必须采用分级 artifact profile：

| Profile | 用途 | 默认输出 |
| --- | --- | --- |
| `minimal` | 普通本地开发和 CI 默认 | run_meta、task、route_decision.min、flow_result、artifact_manifest、核心 output。 |
| `operator` | 本地 operator 调试 | minimal + delivery_receipt、usage_record、batch_report、warnings。 |
| `golden` | 回归测试 | deterministic artifacts 和 manifest，不输出 raw debug。 |
| `debug` | 疑难排查 | parser/OCR/VLM raw evidence、trace、review.html，默认关闭。 |
| `benchmark` | 质量评估 | corpus、metrics、threshold、quality_report，独立运行。 |

`artifact_manifest.json` 必须常驻；raw provider response、raw OCR、full evidence graph、review.html 必须 profile-gated。

## 6.2 Security and quality gates start early

Security 和 benchmark discipline 不是 Phase 6 才第一次出现。Phase 6 是完整 authority。

早期阶段已经必须执行：

- Task/Queue/Artifacts 不含 raw credentials。
- public/operator/internal/evidence visibility 不混淆。
- raw OCR/VLM/provider output 不进入 public artifacts。
- metadata 有最小 secret-like 检查。
- quality boundary 显式写明。
- 必要路径有 fixture/golden。

## 7. No-go areas require explicit phase

以下能力不得顺手进入普通切片：

- production scheduler。
- distributed queue。
- worker fleet。
- transaction/compensation。
- exactly-once/global idempotency。
- public API/product surface。
- VLM/provider/model/GPU。
- OCR backend switch。
- dependency/manifest/lockfile change。
- public output schema change。
- production benchmark authority。

这些能力必须有独立 phase、独立 acceptance、独立 rollback/stop rule。

## 8. 每阶段必须回答的问题

每个阶段都必须回答：

1. 它提升了哪个真实内核能力？
2. 它使用哪个现有 source truth？
3. 它产生哪个可验证 output/artifact？
4. 它改变了哪些能力声明？
5. 它明确没有改变哪些能力声明？
6. 它的验收证据是什么？
7. 它失败时应该停止在哪里？
