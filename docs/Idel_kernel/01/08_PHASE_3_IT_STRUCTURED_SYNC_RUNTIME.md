# 08 Phase 3: IT Structured Sync Runtime

## 阶段定位

Phase 3 的目标是把 IT 从 local JSON/cursor proof，提升为 bounded structured sync runtime。

它不是完整 Airbyte clone，不是 connector marketplace，不是 distributed sync platform。

IT 是统一 Workflow 下的 structured-sync StepRuntime。它负责 spec/check/discover、read records、state/checkpoint、resume、projection。Delivery 不属于 IT；把 structured result 写入 filesystem、S3、webhook、Kafka、DB、OpenSearch 或 vector DB 仍属于 Ingest + Destination / Delivery Plane。

## 当前地基

当前已有：

- local JSON `process_file`。
- `ItProcessResultV1`。
- `run_it_sync_from_process_result_v1`。
- `ItReadResultV1`。
- cursor checkpoint。
- incremental filtering。
- staging/projection/vector handoff artifacts。
- bounded source modules。

当前限制：

- source modules 不等于 hosted connector platform。
- cursor checkpoint 不等于 distributed exactly-once。
- vector handoff 不等于 vector runtime platform。
- projection/staging 不等于 public output authority。

## Source Acquisition 横向约束

IT source 负责 structured progression，但仍必须进入统一 Source Acquisition 纪律。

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

Phase 3 不做 hosted connector platform，但每个 representative source 应能产生：

- `SourceIdentity`。
- `StructuredSourceArtifact`。
- `CredentialRef` where applicable。
- optional `PermissionSnapshot`。
- content hash or cursor/window identity。
- materialization evidence。
- `RouteCandidate`。

## 目标拆分

### 3A：Structured source spec discipline

目标：

- 为每个 bounded source 明确 config shape、identity facts、provenance facts。
- 禁止 loose dict 穿透 orchestration boundary。

验收：

- local fixture 和 source spec 都能解释 task identity。
- volatile auth/session 不进入 identity。

### 3B：Discover / catalog / selection as bounded contract

目标：

- 实现或收敛 discover/catalog/selection 的当前 bounded 范围。
- 明确不是 hosted catalog UI/API。

验收：

- discover result 可验证。
- selection 影响 read result。
- no product/API surface。

### 3C：Read / state / checkpoint continuum

目标：

- 将 full_refresh、incremental、resume、checkpoint-only 行为做成稳定语义。

验收：

- previous cursor exclusive behavior 稳定。
- final checkpoint 可验证。
- parent checkpoint/ref 可追溯。
- no exactly-once/global idempotency claim。

### 3D：Source connector depth, not marketplace breadth

目标：

- 选择少量代表源深化：local JSON、HTTP/paginated、SQL/warehouse 或 queue-like bounded source。
- 每个源都证明 config、read、cursor、error、provenance。

验收：

- live/dependency-gated 与 local behavior 分开。
- integration evidence 不被替代为 unit test。

### 3E：Projection/staging/vector handoff discipline

目标：

- 保持 projection/staging 为 artifact boundary。
- vector handoff 是 handoff，不是 vector runtime。

验收：

- artifact shape 稳定。
- downstream vector execution 不在本阶段引入。

## Phase 3 不做什么

- 不做 Airbyte-like complete platform。
- 不做 hosted connector catalog。
- 不做 distributed sync。
- 不做 exactly-once。
- 不做 vector runtime。
- 不做 public sync API。

## Phase 3 退出标准

Phase 3 完成时，可以声明：

```text
IT has bounded, contract-validated structured sync runtime semantics for selected local/dependency-gated sources, including cursor/checkpoint/resume evidence.
```

仍不能声明：

```text
IT is a full connector marketplace or distributed sync platform.
```
