# 03 Phase 1 Local Capability Spine Goals

## Phase 1 目标

Phase 1 建立最小本地内核脊柱：

```text
local source
-> source identity
-> route decision
-> UNS or IT step
-> artifact manifest
-> ingest delivery
-> receipt/evidence
```

Phase 1 不实现完整 workflow engine，不实现 API，不引入 provider/model/OCR/VLM，不做 production scheduler。

## P1-G01 Minimal Artifact Manifest Contract

Capability moved: 为本地能力切片定义共同 artifact manifest 形状。

Why this unit: 没有 manifest，B2/B3/B4 会各自写各自的产物。

Boundary/spec:

- 定义 `artifact_manifest.json` 最小字段。
- 定义 `artifact_kind`、`visibility`、`producer`、`hash_status` 枚举。
- 定义 `minimal` profile 输出规则。

Development:

- 允许新增窄 source helper 或 contract-like local module。
- 不改 public API。
- 不改 zephyr-core contract，除非单独授权。

Tests:

- manifest field validation。
- deterministic manifest ordering。
- unknown visibility rejected。
- unregistered output detection fixture。

Code audit:

- no raw internal path marked public。
- no provider/OCR/VLM imports。

Red-team required: yes, visibility/secret-like metadata check。

Performance/reliability required: hash determinism over repeated runs。

Docs/report: update Route 02 task report or local docs note。

Acceptance:

- local run 可以登记核心 artifacts。
- no runtime maturity upgraded。

Stop conditions:

- 需要 public output schema change。
- 需要 broad core contract rewrite。

## P1-G02 Minimal Workflow Vocabulary Adapter

Capability moved: 让现有切片可被 `WorkflowSpec`、`WorkflowRun`、`WorkflowStepResult` 语言描述。

Boundary/spec:

- 不实现完整 workflow engine。
- 只定义 minimum vocabulary 和 conversion helpers。
- Step kinds 限于 `source`、`route`、`uns`、`it`、`deliver`。

Development:

- 新增窄 helper 或 local shape module。
- 不改 runner scheduling semantics。

Tests:

- UNS local slice step result。
- IT local cursor step result。
- Ingest delivery step result。
- invalid step kind rejected。

Code audit:

- no package-private import leak。
- no new runtime side effects。

Red-team required: no, unless public visibility is included。

Performance/reliability required: no。

Docs/report: document vocabulary mapping。

Acceptance:

- 三个当前能力切片可被同一种 step result 表达。

## P1-G03 Local Source Identity Alignment

Capability moved: local file 和 local JSON source 进入统一 Source Acquisition 纪律。

Boundary/spec:

- UNS local file source identity。
- IT local JSON source identity。
- content hash / size / source_ref。
- no connector platform。

Development:

- 最小 helper 或 adapter。
- 不引入 HTTP/S3/Git/DB。

Tests:

- same file -> same source identity。
- modified content -> hash changes。
- volatile path/session data 不进入 stable identity。

Code audit:

- no credentials in identity。
- source facts public/internal classification。

Red-team required: yes, path traversal and secret-like path metadata check。

Performance/reliability required: large local file hash sanity if helper streams content。

## P1-G04 Route Decision Minimal Artifact

Capability moved: 从“路线计划”进入最小 route decision evidence。

Boundary/spec:

- `route_decision.min.json` or `route_decision.json`。
- explains selected step kind and rejected high-risk routes。
- no full route engine。

Development:

- deterministic local route decision for known local file/local JSON。
- no scheduler/API/provider。

Tests:

- text/md -> UNS。
- local structured JSON -> IT。
- delivery step remains Ingest/Destination。
- no OCR/VLM selected by default。

Code audit:

- no target blueprint claim becomes runtime claim。

Red-team required: no。

Performance/reliability required: no。

## P1-G05 UNS Local Slice Manifest Integration

Capability moved: UNS local text/Markdown partition registers `elements.jsonl` and partition artifacts.

Boundary/spec:

- profile: `minimal` or `golden`。
- `elements.jsonl` public-capable。
- partition payload/manifest operator/internal。

Development:

- integrate existing UNS local partition + JSONL bridge with artifact manifest。
- no parser expansion。

Tests:

- manifest includes `elements.jsonl`。
- row hash stable。
- no Markdown canonical output。
- raw backend evidence not public。

Code audit:

- no OCR/VLM/provider imports。

Red-team required: metadata visibility/secret-like check。

Performance/reliability required: repeated deterministic run。

## P1-G06 IT Local Cursor Manifest Integration

Capability moved: IT local cursor slice registers read result and checkpoint artifacts.

Boundary/spec:

- `read_result.json` operator/internal。
- `checkpoint.json` operator/internal。
- route decision identifies IT step。

Development:

- integrate existing `process_file` + sync runtime outputs with manifest。
- no connector expansion。

Tests:

- full refresh and incremental manifests stable。
- checkpoint-only run manifest valid。
- no vector runtime artifact。

Code audit:

- no external source fetch。

Red-team required: no, unless source identity exposes paths。

Performance/reliability required: deterministic repeated run。

## P1-G07 Ingest Local Delivery Manifest Integration

Capability moved: Ingest local delivery registers receipt/run_meta/usage/artifacts without public schema overclaim.

Boundary/spec:

- `delivery_receipt.json` operator/evidence。
- `details` not public schema。
- delivery remains filesystem local。

Development:

- use existing `process_task` + `FilesystemDestination`。
- no fanout/transaction/API。

Tests:

- receipt registered。
- run_meta registered。
- usage registered when current behavior writes it。
- no public_job_status/API output。

Code audit:

- no queue/worker/scheduler change。

Red-team required: yes, receipt details visibility check。

Performance/reliability required: repeated delivery with volatile field exclusions。

## P1-G08 Failure Fixture For Local Spine

Capability moved: failure also produces minimal evidence instead of disappearing.

Boundary/spec:

- one UNS failure or IT failure。
- run_meta + flow_result + artifact_manifest or failure_report。
- no distributed recovery。

Development:

- use existing error paths where possible。
- no broad exception rewrite。

Tests:

- failure artifact visibility。
- no false success。
- deterministic error category if supported。

Code audit:

- no stack trace leakage into public artifacts。

Red-team required: yes, malformed input。

Performance/reliability required: no。
