# Zephyr External Runtime Layout

---
document_kind: external_runtime_layout_reference
route: Kernel-P-Phase
status: current_source_reconciled
source_baseline_sha: 2ddedc19f6a8fee353873fa4d5a7c8575e49a332
acceptance_authority: false
support_authority: false
---

## 1. Purpose And Authority

This document is the discoverable inventory for directories that Zephyr needs outside the
repository. It covers benchmark corpora, model assets, isolated model runtimes, connector and
live-service configuration, logs, data volumes, caches, quarantine, custody, and temporary runtime
files.

The repository remains the control plane for code, tests, schemas, registries, policies, small
redistributable fixtures, and aggregate evidence. Large corpora, model weights, credentials,
service state, private holdout labels, and live logs belong in an explicitly authorized external
runtime plane.

This file records current source behavior. It does not establish dataset rights, provider quality,
connector support, benchmark authority, or production readiness. When this file conflicts with
code, typed contracts, focused tests, or an accepted gate record, those sources remain
authoritative in the order defined by `AGENTS.md`.

## 2. Directory Classes

| Class | Contents | Repository policy | Visibility |
| --- | --- | --- | --- |
| control plane | code, schemas, registries, policies, templates, small fixtures | checked in | repository |
| model assets | model weights, tokenizer/config files, model manifests | external only | internal |
| isolated runtimes | provider-specific Python environments and executable manifests | external only | internal |
| benchmark authority | acquired corpus, ground truth, role membership, custody material | external only | internal/evidence |
| quarantine and cache | unpromoted downloads, archives, Hugging Face caches, recovery journals | external only | internal |
| connector substrate | env files, compose override, service volumes, logs | external only | internal |
| runtime output | candidate, evidence, manifests, reports, temporary files | external unless a bounded test fixture | per artifact contract |
| repository test temp | `.pytest_tmp_artifacts`, `.tmp`, `.codex_tmp_*` | ignored, disposable | internal |

External absolute paths must not enter public metadata, stable task identity, public manifests, or
portable benchmark results. Persisted evidence should use logical refs and relative paths wherever
the owning contract allows it.

## 3. Current External Roots

There is not yet one implemented `ZEPHYR_RUNTIME_HOME` resolver for every subsystem. The current
roots below are independently implemented and must not be treated as aliases.

| Domain | Current configuration | Current default or accepted layout | Current limitation |
| --- | --- | --- | --- |
| connector authenticity substrate | `ZEPHYR_P45_HOME` | `%USERPROFILE%\.config\zephyr\p45` when unset | `p45` is a compatibility name retained by current code |
| Phase6 DATA01 benchmark plane | `ZEPHYR_BENCHMARK_ROOT` or `--runtime-root` | `E:\Zephyr_Runtime\benchmarks` | acquisition write validation still requires the exact E-drive root |
| PaddleOCR | `ZEPHYR_PADDLEOCR_MODEL_ROOT`, `ZEPHYR_PADDLEOCR_TEMP_ROOT` | `E:\Zephyr_Runtime\models\paddleocr\ppocrv5` | no shared model-root resolver or central env template |
| MinerU | `ZEPHYR_MINERU_RUNTIME_PYTHON`, `ZEPHYR_MINERU_MODEL_ROOT`, `ZEPHYR_MINERU_TEMP_ROOT`, `ZEPHYR_MINERU_CUDA_TOOLKIT_ROOT` | explicit task-authorized external paths | all paths are provider-specific and must be supplied explicitly |
| Qwen-VL | `ZEPHYR_QWEN_VL_RUNTIME_PYTHON`, `ZEPHYR_QWEN_VL_MODEL_ROOT`, `ZEPHYR_QWEN_VL_TEMP_ROOT` plus pinned profile/revision/hash/version facts | `E:\Zephyr_Runtime\models\qwen-vl\...` and `E:\Zephyr_Runtime\runtimes\qwen-vl\...` | no repository or user-home fallback |
| GLiNER2 | `ZEPHYR_GLINER2_NER_RUNTIME_PYTHON`, `ZEPHYR_GLINER2_NER_MODEL_ROOT`, `ZEPHYR_GLINER2_NER_TEMP_ROOT` plus revision/hash facts | explicit task-authorized external paths | provider-specific resolver |
| Qwen3 Embedding | `ZEPHYR_QWEN3_EMBEDDING_EXTERNAL_RUNTIME_ROOT`, runtime Python, model root, temp root, revision/hash/version facts | one explicit external runtime root containing runtime/model/temp paths | provider-specific resolver |
| Chinese Q01 corpus | `ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT` | operator-authorized external root | no global benchmark-root inheritance |
| public HF Chinese Q01 quarantine | `ZEPHYR_P6_Q01_HF_CHINESE_QUARANTINE_ROOT` | explicit external root containing `cache` and atomic `materialized/corpus` plus `materialized/evidence` | no default; independent from the private Chinese corpus lane |

An environment variable being accepted by a parser does not by itself prove that every downstream
validator permits relocation. In particular, current DATA01 code reads `ZEPHYR_BENCHMARK_ROOT` but
still rejects acquisition writes outside the exact `E:\Zephyr_Runtime\benchmarks` authority root.

## 4. Connector And Live-Service Layout

The connector authenticity substrate has the most complete current directory resolver. Its layout
is:

```text
${ZEPHYR_P45_HOME}\
  env\
    .env
    .env.p45
    .env.p45.local
  data\
  logs\
  docker-compose.yml
```

Resolution and configuration precedence are:

1. operating-system environment values;
2. files under `${ZEPHYR_P45_HOME}\env`;
3. repository-root env files only as fallback/bootstrap inputs;
4. checked-in non-secret defaults for the local validation substrate.

The checked-in `.env.p45.example` is a template, not a live secret store. Real credentials and
tokens must stay under the external runtime home or the operator's secret-management environment.
The compose file under the external home is the active override when present; the repository
compose file is a bootstrap example.

Current operator discovery commands:

```powershell
uv run --locked --no-sync python tools/p45_substrate_healthcheck.py --print-runtime-home
uv run --locked --no-sync python tools/p45_substrate_healthcheck.py --print-env-dir
uv run --locked --no-sync python tools/p45_substrate_healthcheck.py --print-compose-path
```

The substrate covers local PostgreSQL, Kafka/Redpanda, MinIO S3, OpenSearch, ClickHouse, MongoDB,
Loki, Weaviate, HTTP fixture, and webhook-echo configuration. Google Drive and Confluence settings
are retained as explicitly gated SaaS inputs. Presence in the env template is not a support or
live-service acceptance claim.

## 5. Phase6 Benchmark Layout

The Phase6 planning root is:

```text
E:\Zephyr_Runtime\benchmarks\
  registry\
  omnidocbench\<revision>\
  doclaynet\<revision>\
  pubtables1m\<revision>\
  cord\v2\<revision>\
  mteb\<task>\<revision>\
  beir\<task>\<revision>\
  zephyr-private\<corpus-version>\
  reports\<benchmark-run-id>\
```

`benchmarks/registry/kernel_p_phase6_data01.json` is the repository-side dataset inventory. Dataset
entries use `external_relative_path` to bind a pinned dataset revision beneath the benchmark root.
Acquisition receipts and authority policies under `benchmarks/registry` record hashes, source
revisions, rights decisions, selection rules, and nonclaims. They do not contain the corpus itself.

### 5.1 Current multi-drive exceptions

Disk-pressure and custody work introduced explicit paths that are not represented by the single
planning root:

```text
D:\Zephyr_Runtime-P\benchmarks\quarantine\puredocbench\1.0\parts
D:\Zephyr_Runtime-P\benchmarks\quarantine\ccocrv2\<revision>
D:\Zephyr_Runtime-P\cache\huggingface\ccocrv2\<revision>
D:\Zephyr_Runtime-P\benchmarks\quarantine\historical-newspapers-gt\1.0

E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\corpus
E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\evidence
E:\Zephyr_Runtime\benchmarks\historical-newspapers-gt\1.0
```

These paths are current source facts, not a portable layout. Some are embedded in acquisition,
adapter, role-authority, or custody code and policy receipts. Moving them requires updating the
owning contract, authority binding, tests, receipts, and hashes together. Merely moving files in
Explorer does not migrate benchmark authority.

The scan-authority replacement acquisition also currently requires the exact
`E:\Zephyr_Runtime\benchmarks` root. CC-OCR-V2 quarantine policy intentionally records absolute D
drive quarantine and cache paths. These are known compatibility debts for a future central path
resolver.

## 6. Model And Provider Layout

Model providers are disabled by default and must not download assets implicitly. Each real-provider
gate requires explicit external runtime, model, and temporary paths plus the provider-specific
revision, tree hash, executable identity, and package/runtime version evidence required by its
contract.

A representative physical layout is:

```text
E:\Zephyr_Runtime\
  models\
    paddleocr\ppocrv5\
    mineru\<approved-revision>\
    qwen-vl\<approved-revision>\
    gliner2\<approved-revision>\
    qwen3-embedding\<approved-revision>\
  runtimes\
    mineru\<runtime-profile>\
    qwen-vl\<runtime-profile>\
    gliner2\<runtime-profile>\
    qwen3-embedding\<runtime-profile>\
  temp\
    <provider>\<invocation-id>\
```

This tree is explanatory. The provider-specific environment variables and validators remain the
implemented authority. There is currently no checked-in unified model environment template and no
single command that prints every model/runtime asset requirement.

## 7. Portability And Migration Rules

External-path changes fall into two categories:

- ordinary operator relocation: permitted only where the current resolver and tests accept an
  explicit environment or CLI root;
- authority-bound relocation: requires a contract migration when code, receipts, custody seals,
  or accepted evidence bind an exact absolute path.

An authority-bound migration must update, as applicable:

1. the owning path resolver and closed validation;
2. machine-readable registry or policy records;
3. acquisition, adapter, role, custody, and benchmark consumers;
4. path traversal, symlink, containment, and secret-leak tests;
5. hashes or seals whose canonical payload includes the path;
6. the relevant accepted gate record after independent review.

Tests must use temporary roots unless they are explicitly marked and authorized as real external
runtime tests. GitHub CI must not depend on the operator's D/E drive layout. Real model, corpus,
GPU, live-service, and custody evidence must fail closed or remain explicitly unselected when the
required external plane is absent; it must not silently become a passing mock.

## 8. Known Consolidation Debt

The following work remains intentionally unclaimed by this document:

- one cross-platform `ZEPHYR_RUNTIME_HOME` hierarchy and typed resolver;
- inheritance from a common benchmark/model/runtime root into every Q01 and provider gate;
- migration of exact E/D-drive authority bindings to logical root plus sealed relative path;
- one non-secret environment template for all real model providers;
- one operator command that inventories required, configured, present, verified, and missing
  external assets without exposing secrets;
- reconciliation of the legacy `P45` compatibility name with current Kernel-P operator naming.

Until those changes are implemented and tested, this document is the discovery map for current
behavior, not evidence that the external runtime plane is centrally configured or portable.
