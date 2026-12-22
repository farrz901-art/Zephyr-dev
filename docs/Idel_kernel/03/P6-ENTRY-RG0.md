# Kernel-P-Phase6 Entry RG0

---
goal_id: Kernel-P-Phase6-ENTRY-RG0
phase: Kernel-P-Phase6
name: Phase6 Entry Source And Evidence Reconciliation
mode: Read_Only_Source_And_Evidence_Reconciliation
status: accepted
baseline_sha: 805c37bd6f200c1d97fbbfce8fa6d87a6cf7b60a
accepted_sha: 1d1b214359605a4de4d24287d4d168a80bca9943
record_only: true
---

## Scope

This gate reconciles the accepted Kernel-P-Phase1 through Kernel-P-Phase5 chain against current
source, focused runtime replays, retained connector tests, the external runtime plane, and the
revised Phase6 route.

The governing Phase6 plan is
`docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md`. Phase6 is the final implementation and
independent-revalidation phase for the selected and registered Kernel-P target kernel. It is not a
new candidate-only phase and it may not silently defer a mandatory selected capability.

This gate changes no runtime code, test, dependency, lockfile, CI workflow, model asset, external
runtime, or public API.

## Preflight

```yaml
head: 805c37bd6f200c1d97fbbfce8fa6d87a6cf7b60a
branch: master
staged_files: []
tracked_dirty_files: []
untracked_source_truth_inputs:
  - docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md
pre_existing_untracked_non_source_outputs:
  - .codex_tmp_*
  - .pytest_tmp_artifacts_*
  - validation/wf2_compile_artifacts/_roundtrip_check/
pre_existing_untracked_editor_state:
  - .idea/
```

The untracked temporary and editor paths are excluded from source truth. Their ownership,
retention, and cleanup rules are mandatory `Kernel-P-Phase6-MIG01` work.

## Accepted Ancestry

| Phase | Accepted record | Accepted SHA | Current HEAD ancestry |
| --- | --- | --- | --- |
| Kernel-P-Phase1 | `P1-FINAL-POST-RI01-CLOSEOUT.md` | `bb66332500643f516579613f599979c292e723a1` | PASS |
| Kernel-P-Phase2 | `P2-FINAL-CLOSEOUT.md` | `292eab9b02e022964bc239b17cd132ea4701cc3b` | PASS |
| Kernel-P-Phase3 | `P3-FINAL-CLOSEOUT.md` | `d2caee34748df7f6225336ad21bfbd993159ccfd` | PASS |
| Kernel-P-Phase4 | `P4-FINAL-CLOSEOUT.md` | `71f17f6ac87a47a39c90deafe34a06592eff0a48` | PASS |
| Kernel-P-Phase5 revalidation | `P5-FINAL-REVALIDATION-RG1.md` | `ea6e0a7d6380c25da5232f165c7a8db3c94fc9af` | PASS |
| Kernel-P-Phase5 closeout | `P5-FINAL-CLOSEOUT.md` | `61d581e7c8e8a31a930443502a6cea32a6af2040` | PASS |

Accepted records establish the historical gate chain. The current-source tests below establish
that the representative implementations have not obviously drifted at this entry baseline.

## Current-Source Capability Matrix

| Capability | Current owner and source evidence | Current test/runtime evidence | Entry classification |
| --- | --- | --- | --- |
| Local runtime spine | `zephyr-ingest/_internal/phase1_runtime_spine.py` | success/failure integration replayed | source-defined and focused-test proven |
| UNS representative closure | `phase2_uns_representative_runtime.py` | artifact/workflow/detector replayed | source-defined and focused-test proven |
| IT representative closure | `phase3_it_representative_runtime.py` | SQLite, sync, staging, projection, handoff replayed | source-defined and focused-test proven |
| Dual-flow ingest closure | `p4_g03_dual_flow_orchestration.py` plus P4 runner/delivery/recovery helpers | UNS and IT local/operator focused suite replayed | source-defined and focused-test proven |
| Document-intelligence closure | `p5_document_intelligence_representative_runtime.py` | portable P5 representative suite replayed | bounded candidate/evidence runtime proven |
| Artifact/workflow discipline | `artifact_manifest.py`, `minimal_workflow_runtime.py`, unregistered detector | present in Phase1-5 replays | reusable mandatory foundation |
| Public/product contract plans | `zephyr-core/contracts/v2/*public*` and credential plan contracts | contract and boundary tests exist | reusable only after MIG01/G01 revalidation |
| Public HTTP API | `packages/zephyr-api` contains only package metadata, README, and `__init__.py` | no API runtime tests or routes | NOT_IMPLEMENTED |
| Unified security runtime | redaction and secret guards exist across flow-local modules | no accepted authn/authz, tenant isolation, audit-log runtime | PARTIAL_FOUNDATION_ONLY |
| Benchmark authority | P5-Q01 metric/evidence contracts | three English metric fixtures, no acceptance threshold | NOT_AUTHORITY |
| Production readiness | local/operator runtime and selected external model proofs | no complete packaging/SLO/load/rollback/incident matrix | NOT_IMPLEMENTED |

## Mandatory Selected Capability Inventory

Every row is mandatory. `Allowed deferral` is `no` for the selected Phase6 target.

| Selected capability | Owner / source symbol | Current evidence | Required Phase6 closure | Allowed deferral |
| --- | --- | --- | --- | --- |
| Shared task-to-evidence spine | `zephyr-ingest.runner.process_task`, Phase1/P4 helpers | current representative replays | `MIG01`, `R01`, `R02` | no |
| UNS selected document runtime | Phase2 and P5 representative writers | current portable replay | `Q01-Q04`, `R01`, `R02` | no |
| IT bounded structured runtime | Phase3 representative writer | current portable replay | `Q05`, `R01`, `R02` | no |
| Artifact manifest, workflow, lineage, unregistered detector | `zephyr-core` v2 contracts and ingest helpers | current Phase1-5 replay | `MIG01`, `R01`, `R02`, `MATRIX-CLOSE` | no |
| Public view contracts | existing plan/draft contracts | source/test candidates only | `P6-G01` | no |
| Public API | `zephyr-api` package shell | absent | `P6-G02` after G01/G03 | no |
| Authn/authz, visibility, secret, audit runtime | distributed draft/guard surfaces | partial only | `P6-G03` | no |
| Corpus, metrics, thresholds, anti-gaming | P5-Q01 starting point | metrics only | `DATA01`, `G04A`, `Q01-Q06`, `Q-CLOSE` | no |
| Connector authenticity and delivery correctness | retained source/destination implementations | portable suites pass | `C01`, `Q05`, `Q06`, `MATRIX-CLOSE` | no |
| Unified real runtime closure | no single production-mode composition today | absent | `P6-R01`, `P6-R02` | no |
| Threat model and adversarial suite | scattered negative tests | no phase-wide authority | `P6-T01` | no |
| Packaging, observability, SLO, drills, rollback | local/operator pieces only | partial | `OPS01`, `OPS02`, `OPS03`, `P6-G05` | no |
| Selected capability registry and final support statement | no accepted Phase6 registry | absent | `P6-G06` and final closeout | no |

Candidate provider alternatives may be rejected by benchmark evidence. The functional capability
that uses the selected winning provider/profile may not be deferred.

## Retained Connector Matrix

### IT Sources

| Retained entry | Source implementation | Portable evidence at entry | Phase6 requirement |
| --- | --- | --- | --- |
| local JSON / `airbyte-message-json` | `it_stream.service` | `test_service.py` included in source suite | preserve parity and add matrix evidence |
| SQLite local | `sources/sqlite_source.py` | focused source test passed | local-real representative |
| `http_json_cursor_v1` | `sources/http_source.py` | focused source test passed | bounded live-service/auth/recovery tiers |
| `postgresql_incremental_v1` | `sources/postgresql_source.py` | focused source test passed | local/service authenticity and resume |
| `clickhouse_incremental_v1` | `sources/clickhouse_source.py` | focused source test passed | local/service authenticity and resume |
| `kafka_partition_offset_v1` | `sources/kafka_source.py` | focused source test passed | bounded partition/offset reality, no platform overclaim |
| `mongodb_incremental_v1` | `sources/mongodb_source.py` | focused source test passed | bounded cursor reality, no CDC claim |

### UNS Sources

| Retained entry | Source implementation | Portable evidence at entry | Phase6 requirement |
| --- | --- | --- | --- |
| local file/folder | `local_source_acquisition.py` | Phase2/P5 representative replayed | corpus and cross-environment proof |
| `http_document_v1` | `sources/http_source.py` | focused source test passed | service-live/auth/recovery tiers |
| `s3_document_v1` | `sources/s3_source.py` | focused source test passed | object identity and live-compatible proof |
| `git_document_v1` | `sources/git_source.py` | focused source test passed | repository/ref provenance proof |
| `google_drive_document_v1` | `sources/google_drive_source.py` | focused source test passed | bounded SaaS-live proof |
| `confluence_document_v1` | `sources/confluence_source.py` | focused source test passed | bounded SaaS-live proof |

### Destinations

The retained matrix is:

```text
filesystem, webhook, sqlite, kafka, weaviate,
s3, opensearch, clickhouse, mongodb, loki
```

Each has a tracked implementation under `zephyr_ingest/destinations/` and portable focused tests.
This entry does not treat those tests as live-service, credential, replay, load, or production
support. `P6-C01`, `P6-Q05`, `P6-Q06`, and `P6-MATRIX-CLOSE` must cover every retained entry.

## Focused Revalidation

```yaml
phase1_to_phase4_representative_suite:
  result: PASS
  passed: 64
  duration_seconds: 54.16

phase5_representative_and_p5_q01_suite:
  result: PASS
  passed: 83
  skipped: 1
  duration_seconds: 222.01
  skip_reason: explicit external PP-OCRv5 runtime opt-in not enabled

retained_it_and_uns_source_portable_suite:
  result: PASS
  passed: 107
  duration_seconds: 5.23

retained_destination_portable_suite:
  result: PASS
  passed: 75
  duration_seconds: 18.39
```

The portable source/destination suites prove current contract and bounded behavior, not complete
mock/local/live-service/SaaS/recovery authenticity. That matrix remains mandatory Phase6 work.

## Legacy P6K And P4.5 Classification

The tracked legacy path inventory is closed by deterministic path classification at this entry:

| Path class | Count | Classification | Rule |
| --- | ---: | --- | --- |
| `docs/p6k/**` | 168 | `historical_only` | historical planning/report material; never current Kernel-P route SSOT |
| `validation/p6k*` | 197 | `historical_only` | retained evidence snapshots; not current-source acceptance |
| `tools/p6k*` plus `tools/_p6k_m0_common.py` | 45 | `blocking_debt` | no tool may be reused until MIG01 proves owner, current inputs, deterministic output, and CI role |
| `test_p6k*` | 37 | `blocking_debt` | audit tests are not Phase6 acceptance until MIG01 maps them to current runtime behavior |
| all tracked `p45`-named assets | 36 | `blocking_debt` | useful authenticity behavior may be migrated, but the obsolete route name cannot remain authoritative |

The 447 tracked `p6k` paths are therefore fully covered as 365 `historical_only` and 82
`blocking_debt`. No legacy `p6k` path is accepted as `reusable_after_revalidation` at entry. MIG01
may promote a path only after current-source validation; conflicting claims become `superseded`.

The 36 `p45` paths include 25 tests/helpers, five tools, two validation files, two testing modules,
`.env.p45.example`, and `docker-compose.p45-validation.yml`. Root `Makefile` targets and
`pyproject.toml` marker descriptions also retain `P4.5` wording. They are migration debt, not a
separate phase.

## Route, CI, And Workspace Drift

| Finding | Classification | Required closure |
| --- | --- | --- |
| Root and package `AGENTS.md` files still say Phase5 final closeout is pending | stale route metadata | MIG01 |
| `Makefile` and pytest marker descriptions retain `p45/P4.5` names | obsolete taxonomy | MIG01 |
| Existing CI uses `ubuntu-latest` and portable/default suites | Linux portable evidence only | Q06/OPS01 |
| No Windows CI job is present | cross-environment gap | Q06/OPS01 |
| External real-model tests are opt-in and not default CI | intentional current boundary | Q01-Q04/Q06 |
| Numerous untracked temp/test outputs exist | non-source state with unclear lifecycle | MIG01 |
| `zephyr-api` has no implemented HTTP application | product surface gap | G01/G03 before G02 |

## External Runtime And Model Inventory

The authorized external plane exists at `E:\Zephyr_Runtime`. Direct entry inspection found:

| Capability | External asset/runtime evidence | Source-bound identity | Entry boundary |
| --- | --- | --- | --- |
| PP-OCRv5 | `models/paddleocr/ppocrv5/server-det` and `server-rec`; 7 files, 173,200,532 bytes | Apache-2.0; accepted runtime records PaddleOCR 3.5.0 / PaddlePaddle 3.3.1 | present, real proof not rerun in this gate |
| MinerU2.5-Pro | model cache at `cache/mineru/3.4.0/modelscope/.../snapshots/master`; isolated runtime `runtimes/mineru/3.4.0/.venv` | `OpenDataLab/MinerU2.5-Pro-2605-1.2B`, tree hash pinned in source, `LicenseRef-MinerU-Open-Source-License` | present; mutable label is not integrity authority |
| Qwen2.5-VL | `models/qwen-vl/Qwen2.5-VL-7B-Instruct/cc594898...`; 16 files, 16,595,981,281 bytes | approved revision/tree/runtime pinned by P5 gate | present, bounded CPU proof only |
| GLiNER2 | `models/gliner2/fastino--gliner2-multi-v1/cc151f5...`; 25 files, 1,253,508,919 bytes | immutable revision, Apache-2.0, isolated GLiNER2 runtime | present, selected corpus proof only |
| Qwen3-Embedding | `models/qwen3-embedding/Qwen3-Embedding-0.6B/97b0c614...`; 12 files, 1,207,489,041 bytes | immutable revision, Apache-2.0, exact runtime/distribution inventory | present, selected corpus proof only |

The external plane has no `benchmarks/` directory at entry. Model trees also do not provide one
uniform acquisition/license manifest format. DATA01 must create the external corpus registry and
asset/license/version/hash governance; G04A must create benchmark authority. Existing accepted
model proofs remain bounded evidence and are not quality thresholds.

## Blocking Debt For Phase6

The following do not block entry, but they block Phase6 final revalidation and closeout:

1. MIG01 must reconcile route naming, legacy assets, AGENTS status, CI/test taxonomy, and generated
   output ownership.
2. DATA01 must create a legally attributable, hash-pinned, split-governed external corpus registry.
3. G04A and Q01-Q06 must define mandatory slices, metrics, thresholds, anti-gaming, and
   cross-environment evidence.
4. C01 and MATRIX-CLOSE must cover the complete retained connector matrix at every applicable
   authenticity tier.
5. G01/G03/G02 must implement stable public contracts, security runtime, and the public API in that
   dependency order.
6. R01/R02 must prove one unified real runtime and public-surface composition without bypassing the
   shared evidence spine.
7. T01 and OPS01-OPS03/G05 must prove adversarial, packaging, observability, SLO, load, recovery,
   rollback, and incident boundaries.
8. G06 must produce the selected capability registry and exact support/non-support statement.

## Entry Decision

```yaml
result: PASS
decision: PASS_ENTER_MIG01_AND_DATA01
rationale:
  - Phase5 final revalidation and closeout are ancestors of the current baseline.
  - Phase1 through Phase5 representative runtime paths replay successfully from current source.
  - Every retained source and destination has a current implementation and passing portable focused evidence.
  - Known gaps are explicitly owned by mandatory Phase6 gates and are not hidden as accepted capability.
  - No Phase5 or lower-phase source repair blocker was found by the focused entry replay.
  - Legacy p6k and p45 assets are isolated from current acceptance until MIG01 revalidates or retires them.
next_gates:
  primary:
    id: Kernel-P-Phase6-MIG01
    name: Route, Legacy Asset, CI, And Workspace Reconciliation
  parallel:
    id: Kernel-P-Phase6-DATA01
    name: Dataset Acquisition And Ground-Truth Governance
```

Implementation work must not start until this record and the Phase6 master plan are checked in and
reviewed as the active route.

## Nonclaims

This entry does not claim:

- Kernel-P-Phase6 complete or production ready;
- public API, authn/authz, tenant isolation, or audit-log runtime;
- benchmark authority, quality parity, quality superiority, or any provider acceptance threshold;
- complete real-model composition;
- complete connector authenticity or live-service support;
- distributed queue, worker fleet, global exactly-once, or transactional delivery;
- every target-blueprint capability or every possible connector family;
- historical `p6k` or `P4.5` artifacts as accepted Phase6 evidence.

## Acceptance Matrix

| Check | Status |
| --- | --- |
| baseline and branch verified | PASS |
| no staged or tracked dirty files before record | PASS |
| Phase5 accepted SHAs are current HEAD ancestors | PASS |
| Phase1-5 representative current-source replay | PASS |
| mandatory selected capability inventory closed | PASS |
| retained connector inventory closed | PASS |
| portable retained source suite | PASS |
| portable retained destination suite | PASS |
| legacy `p6k` path classes exhaustively covered | PASS |
| obsolete `P4.5` assets classified as migration debt | PASS |
| external model/runtime plane inventoried | PASS |
| benchmark authority correctly classified as absent | PASS |
| public API correctly classified as absent | PASS |
| Phase6 quality/security/production claims withheld | PASS |
| code changes | NONE |
| test changes | NONE |
| dependency/lockfile/CI changes | NONE |

## Next Boundary

Proceed with `Kernel-P-Phase6-MIG01` and `Kernel-P-Phase6-DATA01` in parallel. Do not begin G02,
R01/R02, production-readiness, or final-closeout work before their dependency gates in the Phase6
master plan are accepted.
