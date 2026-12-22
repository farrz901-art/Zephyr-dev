# 03 Target Kernel Gap Map

## 目标内核定义

目标 Zephyr 是：

```text
source-aware
route-driven
dual-flow
contract-governed
evidence-preserving
quality-measured
provider-gated
production-upgradable
```

当前项目只覆盖了其中一部分。

## 总体缺口表

| 目标层 | 当前状态 | 主要缺口 |
| --- | --- | --- |
| Source-aware | UNS/IT 有本地 source/read substrate | Source Acquisition 还未成为横向底座；source identity、materialization evidence、credential boundary 仍不统一。 |
| Route-driven | 有路线/能力矩阵和边界文档 | 缺真实 runtime route engine、capability selector、fallback policy、readiness-based routing。 |
| Dual-flow | UNS/IT 都有真实本地切片 | 缺同一 Workflow / Task / Route / Artifact / Policy 下的 StepRuntime 约束。 |
| Contract-governed | core contracts 丰富，export policy 已 fence | 缺稳定 tier 收敛、runtime consumption proof、public/internal/planning 分层消肿。 |
| Evidence-preserving | local artifacts、receipt、run_meta、usage 已存在 | 缺统一 artifact graph、provenance query、public/internal visibility policy 实现。 |
| Quality-measured | 有测试和 taxonomy | 缺正式 corpus、metrics、threshold、benchmark authority。 |
| Provider-gated | 有 VLM/OCR/provider contracts 与 inert marker | 缺 provider runtime、mock/no-download gate、model profile、GPU/download policy。 |
| Production-upgradable | 有 local queue/worker/SQLite/runner | 缺 distributed runtime、production SLO、failure drills、deployment packaging。 |

## 统一 Workflow 约束缺口

UNS 和 IT 不是两个互不相关的执行孤岛。目标内核中，它们应该是同一个 Workflow / Task / Route / Artifact / Policy 体系下的两类 StepRuntime。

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

职责边界应写清：

- UNS 负责 document intelligence：document parsing、OCR/Layout、VLM candidates、DocTree、derived export、chunks。
- IT 负责 structured sync：spec/check/discover、read records、state/checkpoint、resume、projection。
- Delivery 不属于 IT。交付到 filesystem、S3、webhook、Kafka、DB、OpenSearch、vector DB 属于 Ingest + Destination / Delivery Plane。

## 缺口一：路线层从计划到运行时

当前 P6K route/capability 主要是：

- plan。
- matrix。
- QA report。
- boundary lock。

目标 route plane 需要：

- 输入 source/task/document facts。
- 判断 UNS/IT/Hybrid route。
- 根据 maturity/readiness 选择 parser/OCR/VLM/provider/destination。
- 在不满足 readiness 时降级或拒绝。
- 产出 route decision evidence。

缺口不是更多 route 文档，而是真实 route decision runtime。

## 缺口一补充：Source Acquisition 横向底座

Source Acquisition 不能只作为 IT connector 的问题。UNS 和 IT 都有 source path。

UNS source 目标范围包括：

- local file。
- folder。
- HTTP document。
- S3 object。
- Git file。
- Google Drive。
- Confluence。
- SharePoint/OneDrive future。
- Notion future。
- Email/IMAP future。
- archive。

IT source 目标范围包括：

- local JSON。
- Airbyte message JSON。
- HTTP cursor。
- PostgreSQL。
- SQLite。
- ClickHouse。
- MongoDB。
- Kafka。
- S3 CSV/NDJSON。

两类 source 最终都应产生：

- `SourceIdentity`。
- `SourceArtifact` 或 `StructuredSourceArtifact`。
- `CredentialRef`。
- optional `PermissionSnapshot`。
- content hash。
- materialization evidence。
- `RouteCandidate`。

## 缺口二：UNS 从 wrapper 到质量文档运行时

当前 UNS 已有：

- local text/Markdown-like partition。
- generic backend facade。
- partition type wrappers。
- PublicElementV1 JSONL bridge。
- OCR seam。

目标 UNS 需要：

- PDF/Office/HTML/image/table/layout 的质量证明。
- parser backend capability matrix。
- table/image/layout/reading order evidence。
- DocTree。
- derived export。
- public-safe output separation。

最大风险是把 wrapper 数量误读成文档质量。

## 缺口三：OCR/VLM 从 seam 到 provider-gated runtime

当前只有 OCR seam 和 inert VLM marker。

目标需要：

- OCR baseline。
- OCR quality corpus。
- layout/table/reading-order benchmark。
- VLM provider interface。
- mock provider。
- no-download default。
- model profile。
- GPU/download/safety/license gate。
- VLM output as candidate, not truth。

这个缺口必须独立推进，不能混入普通 UNS parser patch。

## 缺口四：IT 从本地 cursor 到 bounded connector runtime

当前 IT 已证明：

- local JSON process。
- `ItReadResultV1`。
- cursor checkpoint。
- incremental filtering。

目标 IT 需要：

- spec/check/discover/read/state/write 语义。
- source-specific bounded connectors。
- live/integration validation。
- checkpoint/resume provenance。
- error/retry classification。
- projection/staging/vector handoff boundaries。

不能直接宣称 Airbyte-like platform。

## 缺口五：Ingest 从 local runner 到 production-candidate runtime

当前 Ingest 已有：

- `process_task`。
- flow processor。
- filesystem destination。
- receipt/run_meta/usage。
- queue/worker/SQLite/lock substrate。

目标 Ingest 需要：

- production-candidate scheduler model。
- queue durability policy。
- worker ownership/backpressure/drain。
- concurrency/lease safety。
- delivery retry/replay/DLQ drills。
- observability/SLO。
- config/deployment handoff。

这不能靠边界 registry 自动完成。

## 缺口六：Delivery 从 local/best-effort 到明确交付语义

当前交付主要是 local/operator 和 external-service-gated。

目标需要：

- destination contract tier。
- retry semantics。
- receipt public/internal split。
- fanout partial failure policy。
- idempotency scope。
- transaction/compensation 如果需要，必须单独设计。

不能把 `DeliveryReceipt.details` 当 public schema。

## 缺口七：Public API / Product 还未进入实现层

当前 API/product 不能从 CLI、artifact 文件、receipt 推断。

目标需要：

- public job view。
- public artifact view。
- source/destination identity view。
- authn/authz。
- visibility policy。
- stable error/output model。

API 必须等待 output、job、artifact、identity 和 security 边界稳定。

Public API 仍应后置到 Phase 6。但 Public View contract draft 可以更早作为 artifact/public-safe projection 约束出现，例如 `PublicJobView`、`PublicArtifactView`、`PublicDocumentView`、`PublicSyncView`、`PublicDeliveryView` draft。它们不是 HTTP/API 实现。

## 缺口八：Benchmark authority 未建立

当前测试很多，但不是 benchmark authority。

目标需要：

- corpus。
- metric。
- threshold。
- reproducible runner。
- report schema。
- release gate。
- regression baseline。

没有这些就不能宣称 OCR/parser/IT/runtime production quality。
