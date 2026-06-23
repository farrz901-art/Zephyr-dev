# 11 Phase 6: Public API, Security, Benchmark

## 阶段定位

Phase 6 才适合把内核事实投影成 public/product surface，并建立 production readiness 和 benchmark authority。

如果 Phase 1 到 Phase 5 没有足够行为证据，不应提前进入本阶段。

Security and benchmark discipline begin earlier as gates. Phase 6 implements full public/security/benchmark authority.

Earlier phases must already enforce:

- no raw credentials in Task/Queue/Artifacts。
- public/operator/internal/evidence visibility。
- no raw OCR/VLM/provider output in public artifacts。
- minimal secret-like metadata checks。
- explicit quality boundary。
- fixture/golden where required。

Phase 6 adds:

- public API authn/authz。
- full visibility policy runtime。
- audit log。
- benchmark corpus/metric/threshold authority。
- production readiness gates。
- SLO/failure drills/release gates。

## 当前地基

当前已有：

- contract/policy/security/governance 规划面。
- local artifacts。
- receipt/run_meta/usage。
- test taxonomy。
- docs/validation freeze。
- source ledger。

当前限制：

- CLI 不等于 API。
- artifact 文件不等于 product view。
- receipt details 不等于 public schema。
- governance contract 不等于 security runtime。
- benchmark artifact 不等于 benchmark authority。

## 目标拆分

### 6A：Public view contract

目标：

- 定义 public job view、artifact view、source/destination identity view。
- 接收早期阶段产生的 draft public view contracts，并将其升级为稳定 public/product contract。

验收：

- 只暴露 public-safe facts。
- internal evidence 不泄漏。
- OCR/VLM candidates 默认 internal。

Public API remains Phase 6. However, draft public view contracts can appear earlier as constraints:

- `PublicJobView` draft。
- `PublicArtifactView` draft。
- `PublicDocumentView` draft。
- `PublicSyncView` draft。
- `PublicDeliveryView` draft。

These drafts are not API implementation. They exist to constrain artifact visibility and public-safe projection.

No HTTP/API surface should be introduced before Phase 6.

### 6B：API surface

目标：

- 在稳定 public view contract 上提供 API。

验收：

- authn/authz。
- validation。
- stable error model。
- no internal artifact leak。
- API 不改变 flow semantics。

### 6C：Security runtime

目标：

- 实现 credential policy、secret handling、visibility policy、audit log。

验收：

- secrets 不进入 public artifacts。
- tenant/project isolation 清楚。
- provider/model/download policy 强制执行。

### 6D：Benchmark authority

目标：

- 为 parser/OCR/VLM/IT/runtime/delivery 建立 benchmark authority。

验收：

- corpus。
- metric。
- threshold。
- reproducible runner。
- regression baseline。
- release gate。

### 6E：Production readiness

目标：

- 把 production-candidate 能力升级为 production-supported。

验收：

- deployment packaging。
- SLO/SLI。
- observability。
- failure drills。
- load/scale evidence。
- rollback/incident process。

## Phase 6 不做什么

- 不用 API 弥补底层能力缺口。
- 不把本地 artifact 当 public product。
- 不把 benchmark 草稿当 authority。
- 不把 policy contract 当 runtime enforcement。
- 不把 debug/raw evidence profile 暴露为 public view。

## Phase 6 退出标准

Phase 6 完成时，可以声明：

```text
Zephyr exposes selected stable kernel facts through public/product/security/benchmark surfaces, with production readiness evidence for explicitly supported capabilities.
```

不能声明：

```text
Every target blueprint capability is production supported.
```
