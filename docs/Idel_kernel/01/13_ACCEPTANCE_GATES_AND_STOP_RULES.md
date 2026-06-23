# 13 Acceptance Gates And Stop Rules

## 总原则

Zephyr 的每个阶段必须用 gate 控制能力声明。

没有 gate，就不能升级 maturity。

## 通用验收门槛

| Gate | 必须回答 |
| --- | --- |
| Source gate | 哪个源码文件和符号提供能力？ |
| Behavior gate | 哪个测试或运行证明它工作？ |
| Contract gate | 产生/消费了哪个 contract？是否验证？ |
| Artifact gate | 产生了什么 artifact？它是 public、operator、evidence 还是 derived？ |
| Artifact profile gate | 使用 `minimal`、`operator`、`golden`、`debug` 还是 `benchmark`？raw evidence 是否被 profile-gated？ |
| Determinism gate | 同输入同配置是否稳定？哪些字段允许波动？ |
| Failure gate | 失败如何表达？是否可恢复/可诊断？ |
| Boundary gate | 哪些能力明确没有引入？ |
| Readiness gate | 是否足够升级 maturity？升级到哪一级？ |
| Workflow constraint gate | 是否保持 UNS/IT/Delivery 都是共享 Task/Route/Artifact/Policy 下的 workflow steps？ |
| Source acquisition gate | 是否有 source identity / source artifact / credential boundary / hash 或 cursor identity？ |
| Public view gate | 这是 public view draft 还是 API 实现？是否只暴露 public-safe facts？ |

## Artifact profile gate

每个阶段必须说明使用的 artifact profile：

- `minimal`。
- `operator`。
- `golden`。
- `debug`。
- `benchmark`。

检查项：

- raw evidence/debug artifacts 是否默认关闭。
- `artifact_manifest.json` 是否常驻。
- raw OCR/VLM/provider response、full evidence graph、review.html 是否只有 `debug` 或明确 profile 才输出。
- benchmark artifacts 是否只在 `benchmark` profile 中生成。

## Workflow constraint gate

每个阶段必须确认：

- UNS、IT、Delivery 是否仍处于 shared Task / Route / Artifact / Policy 约束下。
- 是否避免某个包创建独立 artifact convention。
- Delivery 是否仍属于 Ingest + Destination，而不是 IT。
- route decision 是否能解释 step_kind 和 flow_kind。

## Source acquisition gate

每个 source-facing 能力必须确认：

- 是否有 `SourceIdentity`。
- 是否有 `SourceArtifact` 或 `StructuredSourceArtifact`。
- 是否有 `CredentialRef` where applicable。
- 是否有 content hash、hash_status、cursor/window identity 或 materialization evidence。
- 是否避免把 source module existence 误读成 connector platform readiness。

## Public view gate

每个 public-facing draft 必须确认：

- 这是 public view contract draft，还是 API implementation。
- 是否只暴露 public-safe facts。
- 是否避免 raw evidence、internal paths、receipt details、provider raw output。
- 是否没有引入 HTTP/API surface unless Phase 6。

## Security / quality gate across all phases

Security/quality gate is present in all phases. Phase 6 is not the first time security/quality appears. Phase 6 is where these gates become full product/production authority.

早期阶段最低要求：

- no raw credentials in Task/Queue/Artifacts。
- public/operator/internal/evidence visibility 不混淆。
- no raw OCR/VLM/provider output in public artifacts。
- minimal secret-like metadata checks。
- explicit quality boundary。
- fixture/golden where required。

## 能力成熟度升级规则

| 当前证据 | 可升级到 | 不可升级到 |
| --- | --- | --- |
| 文件/模块存在 | module exists | behavior proven、production supported |
| wrapper 调用 backend | wrapper observed | parser quality proven |
| 本地测试通过 | local behavior proven | production ready |
| external dependency import | dependency-gated | live service supported |
| OCR seam 存在 | OCR seam observed | OCR quality proven |
| VLM contract/package 存在 | VLM boundary exists | VLM runtime |
| queue/worker local tests | local/operator runtime | distributed scheduler |
| benchmark report 草稿 | benchmark artifact | benchmark authority |

## Phase-specific gates

### Phase 1 local spine

必须：

- local input。
- source identity / source artifact minimal alignment。
- deterministic output。
- contract validation。
- `artifact_manifest.json` 常驻。
- 使用 `minimal` artifact profile，除非明确请求 operator/golden/debug/benchmark。
- route decision 和 flow result 可登记。
- no provider/API/scheduler。

停止条件：

- 需要依赖/lockfile 修改。
- 需要 public output schema 修改。
- 需要 provider/model/GPU。
- 要求 full evidence graph 或 raw OCR/VLM/debug evidence。

### Phase 2 UNS runtime

必须：

- 每个 document type 有 fixture 或 unsupported reason。
- parser quality 与 wrapper existence 分离。
- `PublicElementV1` output safe。

停止条件：

- 需要 OCR/VLM 才能通过普通 parser acceptance。
- raw backend/OCR evidence 泄漏进 public metadata。
- Markdown 被提升为 canonical output。

### Phase 3 IT runtime

必须：

- source config shape 明确。
- checkpoint/resume behavior 可验证。
- incremental semantics 稳定。

停止条件：

- 需要 distributed sync。
- 需要 hosted catalog。
- 需要 exactly-once/global idempotency。

### Phase 4 Ingest runtime/delivery

必须：

- TaskV1 -> FlowProcessor -> Delivery 证据链完整。
- receipt/run_meta/usage/local artifacts 可检查。
- failure/retry/DLQ/replay 语义明确。
- B4 full exit 前，至少一个 UNS representative flow 和一个 IT representative flow 都通过统一 artifact/evidence spine。
- Public view draft 只能约束 projection，不能引入 HTTP/API。

停止条件：

- 需要 production scheduler。
- 需要 transaction/compensation。
- 需要 public API。
- 需要 public receipt details schema。

### Phase 5 OCR/VLM/DocTree/provider

必须：

- provider gate。
- no-download default。
- model profile。
- safety/license boundary。
- benchmark corpus 起点。
- candidate 与 truth 分离。

停止条件：

- 模型默认下载。
- GPU 默认启用。
- VLM output 直接 public。
- OCR/VLM 绕过 DocTree/output policy。

### Phase 6 API/security/benchmark/production

必须：

- public-safe facts。
- authn/authz。
- visibility policy runtime。
- benchmark corpus/metrics/threshold。
- production failure drills。

停止条件：

- API 暴露 internal evidence。
- benchmark 无 corpus/threshold。
- production 声明没有 SLO/failure drill。

## 反过度声明清单

禁止声明：

- `contract exists -> runtime exists`
- `wrapper exists -> parser quality`
- `OCR seam exists -> OCR quality`
- `zephyr-vlm exists -> VLM runtime`
- `local queue exists -> production scheduler`
- `DeliveryReceipt.details exists -> public schema`
- `vector handoff exists -> vector platform`
- `source module exists -> connector platform`
- `benchmark artifact exists -> benchmark authority`
- `CLI exists -> public API`

## 文档和实现的关系

路线文档只能指导实现，不能替代实现。

每个未来阶段完成时，应产出：

- changed source/test summary。
- behavior proof。
- generated artifacts。
- explicit non-goals。
- updated capability statement。

如果阶段只增加文档而没有真实能力提升，应标记为 governance-only，不能提升 kernel maturity。
