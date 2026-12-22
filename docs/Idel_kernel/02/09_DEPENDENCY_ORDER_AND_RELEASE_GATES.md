# 09 Dependency Order And Release Gates

## 总依赖顺序

```text
P1-G01 -> P1-G02 -> P1-G03 -> P1-G04
P1-G04 -> P1-G05
P1-G04 -> P1-G06
P1-G05 + P1-G06 -> P1-G07
P1-G01 -> P1-G08

P1 complete -> P2-G01
P1 complete -> P3-G01
P1 complete -> P4A-G01

P2 representative flow + P3 representative flow -> P4-G03
P2 artifact discipline -> P5
P4 public-safe draft constraints -> P6 public API
P5 provider/DocTree evidence -> P6 benchmark authority
P4 reliability evidence -> P6 production readiness
```

## Phase 1 release gate

Phase 1 不能退出，除非：

- artifact manifest exists for local runs。
- route decision minimal artifact exists。
- source identity alignment exists for local file and local JSON。
- UNS local slice registered。
- IT local slice registered。
- Ingest local delivery registered。
- one failure fixture produces evidence。
- unregistered output detector exists。

## Phase 2 release gate

Phase 2 不能退出，除非：

- at least one non-trivial UNS representative flow is stable。
- parser wrappers are not overclaimed。
- public/operator/internal/evidence visibility is respected。
- selected document type artifacts are registered。
- no OCR/VLM production claim。

## Phase 3 release gate

Phase 3 不能退出，除非：

- at least one structured source representative flow is stable。
- cursor/checkpoint/resume semantics are tested。
- source identity and credential boundary are explicit。
- vector handoff remains handoff。
- no Airbyte-like platform claim。

## Phase 4 release gate

B4A 可早启，但 Phase 4 full exit 必须满足：

- one stable UNS representative flow。
- one stable IT representative flow。
- both enter Ingest through shared artifact/evidence spine。
- delivery receipt is operator/evidence。
- public view draft excludes internal details。
- local failure/replay drill exists。
- no production scheduler claim。

## Phase 5 release gate

Phase 5 不能退出，除非：

- provider gate exists。
- mock/no-download default exists。
- OCR/VLM/model output is candidate/evidence only。
- DocTree reconciles candidates before derived export。
- recommended model/tool choices are benchmark-gated。
- DeepSeek-OCR2 remains disabled candidate until benchmark proves otherwise。

## Phase 6 release gate

Phase 6 不能退出，除非：

- public view contracts stable。
- API exposes only public-safe facts。
- security/visibility runtime enforced。
- benchmark corpus/metrics/thresholds exist。
- production readiness evidence exists for exactly the supported capabilities。

## 并行规则

可以并行：

- P2 and P3 after Phase 1 manifest/route/source identity foundation。
- P4A with P2/P3 local hardening。
- P5 provider mock design with P2 artifact discipline, but not real model enablement。

不应并行：

- Public API before public view contract stabilization。
- Real provider runtime before provider gate。
- Production readiness before local reliability drills。
- Benchmark authority before corpus/metric/threshold design。

## Stop rules

任何任务出现以下情况必须停止或降级：

- 需要修改 lockfile/dependencies 但任务未授权。
- 需要 public output schema change 但任务不是 contract phase。
- 需要 provider/model/GPU/download 但任务不是 Phase 5 provider gate。
- 需要 API surface 但任务不是 Phase 6 API。
- 需要 distributed scheduler/exactly-once/transaction 但任务不是对应 high-risk phase。
- raw OCR/VLM/provider output 进入 public artifact。
- receipt details 被标记为 public schema。
- source connector existence 被宣称为 platform readiness。

## 当前输出声明

本目录只是任务分割。

```text
No runtime capability changed.
No maturity level upgraded.
No source/test/validation/lockfile changed.
```
