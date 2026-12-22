# P6K-CH2 Rule-Based Chunker Strategy Split

## Phase summary

- phase: P6K-CH2
- baseline SHA: ed2530f34c9e8701392fcde9cac7e9a93cd94fc0
- task type: uns-stream runtime refactor / behavior-preserving registry integration
- latest completed phase: P6K-EL1
- current route: P6K-CH2

## Why CH2 follows ART1 / OSS1 / EL1

ART1 defined the Public Elements View versus Machine Evidence View split. OSS1 defined
Unstructured OSS as a replaceable backend, not Zephyr's production product boundary. EL1 added
Zephyr-owned public/internal element contracts.

CH2 only cleans the existing rule-based chunker runtime and integrates the existing CH1 strategy
registry gate. It does not convert chunk output to `PublicChunkV1`; that adapter belongs to a later
phase.

## Files created/modified

- `packages/uns-stream/src/uns_stream/chunking/rule_based.py`
- `packages/uns-stream/src/uns_stream/chunking/rule_based_strategies.py`
- `packages/uns-stream/src/uns_stream/chunking/strategy_registry.py`
- `packages/uns-stream/src/uns_stream/tests/test_rule_based_chunker_strategy_split.py`
- `docs/p6k/P6K_CH2_RULE_BASED_CHUNKER_STRATEGY_SPLIT.md`
- `validation/p6k_ch2_report.json`

## Strategy split summary

`rule_based_strategies.py` now owns the focused, pure strategy computation for the three existing
runtime-ready rule-based strategies:

- `by_title`
- `by_character`
- `by_page`

The split module contains normalized-unit/span helpers, deterministic chunk ID construction,
strategy-specific chunk construction, and a narrow strategy dispatcher. It performs no file IO,
manifest writing, receipt assembly, destination logic, embedding, provider logic, OCR/Layout/VLM
logic, or public chunk adaptation.

`rule_based.py` remains the public runtime entrypoint for input payload normalization, config
validation, registry resolution, output JSONL and manifest writing, artifact refs, module
input/output/receipt assembly, and `ChunkingResultV1` assembly.

## Registry integration summary

`run_rule_based_chunker_v1` now gates strategy execution through
`resolve_runtime_chunking_strategy_v1` before dispatching to rule-based strategy computation.
Execution requires:

- `ok == true`
- `runtime_ready == true`
- `resolved_strategy_id` matching the validated config strategy
- no model, network, or embedding allowance

Only `by_title`, `by_character`, and `by_page` can execute. Deferred strategies remain metadata-only:

- `similarity`
- `contextual`
- `table_aware`
- `table_merging`
- `semantic_section`
- `model_contextual`
- `image_or_table_description_aware`

## Boundary assertions

- no zephyr-core changed
- no zephyr-ingest changed
- no it-stream changed
- no tools changed
- no dependency changed
- uv.lock unchanged
- no `PublicChunkV1` output adapter
- no OCR/Layout/VLM/MODEL/GPU/provider runtime
- no PLAT/Web/account/auth/billing/tenant/cloud runtime
- no Cloud/K8s/Helm runtime
- no new chunking algorithms implemented

## Validation commands run

- `git status --short`: PASS, with unrelated pre-existing dirty files present
- `git diff --stat`: PASS
- global `git diff --check`: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped CH2 diff check: PASS
- `make test-uns`: PASS
- `make test-core`: PASS
- `make test-contracts`: PASS
- `make test-fixtures`: PASS
- `make check`: PASS

## Known local validation condition

Global `git diff --check` may fail due to known local dirty personal files:

- `docs/PHASE.md`
- `docs/archive/legacy-p0-p4/PHASE.md`
- `docs/archive/transcripts/3.md`

The scoped CH2 diff check must pass.

## Near-term follow-up route

- CH2-FIX0 only if package-boundary or behavior regression is found
- later CH3 PublicChunk-compatible output adapter
- later IT-stream structured sync kernel boundary
- later PLAT shell-core public boundary
- later local/domestic/self-hostable MODEL/OCR/VLM planning
