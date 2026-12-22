# P6K-EL1 Public Element Contracts

## 1. Phase summary

- phase: `P6K-EL1`
- baseline SHA: `0fdf1aa42affd09431bf403f1b4e46095010297f`
- task type: core contract / validator / fixture / contract-test
- latest completed phase: `P6K-OSS1`
- current route: `P6K-EL1 -> P6K-CH2`

## 2. Why EL1 follows ART1 and OSS1

ART1 defined Public Elements View vs Machine Evidence View. OSS1 defined Unstructured OSS as a
replaceable backend rather than Zephyr's production product boundary.

EL1 creates the first Zephyr-owned public/internal element contracts before CH2 so future chunker
work can align output with `PublicChunkV1` without leaking Machine Evidence into public output.

## 3. Files created/modified

- `packages/zephyr-core/src/zephyr_core/contracts/v2/public_element_contracts.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/public_element_fixtures.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/public_element_policy.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_public_element_contracts.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_public_element_fixtures.py`
- `docs/p6k/P6K_EL1_PUBLIC_ELEMENT_CONTRACTS.md`
- `validation/p6k_el1_report.json`

## 4. Contract summary

- `PublicElementV1`: user/downstream-facing public element shape with `schema_version`, `type`,
  `element_id`, `text`, `metadata`, and optional `embeddings`.
- `PublicChunkV1`: user/downstream-facing public chunk shape with public chunk metadata hooks such
  as `orig_elements` and `is_continuation`.
- `InternalElementArtifactV1`: internal artifact shape for backend/normalized/public payload
  lineage, diagnostics, and references to Machine Evidence.
- `MachineEvidenceRefV1`: reference-only pointer to machine evidence such as pipeline results,
  artifact registries, run lineage, retry plans, diagnostics, or backend request/response evidence.

## 5. Boundary assertions

- no runtime behavior changed
- no `uns-stream` changed
- no `zephyr-ingest` changed
- no `it-stream` changed
- no tools changed
- no dependency changed
- `uv.lock` unchanged
- no OCR/Layout/VLM/MODEL/GPU/provider runtime
- no PLAT/Web/account/auth/billing/tenant/cloud runtime
- no CH2 chunker runtime

## 6. Validation commands run

- `git status --short`: PASS, with pre-existing unrelated dirty/untracked files outside the EL1
  staged set
- `git diff --stat`: PASS for the command, but the global output includes pre-existing unrelated
  worktree changes; the EL1 file set was reviewed separately
- global `git diff --check`: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY due only to known unrelated whitespace
  files
- scoped EL1 diff check: PASS
- `make test-core`: PASS
- `make test-contracts`: PASS
- `make test-fixtures`: PASS
- `make check`: PASS

## 7. Known local validation condition

Global `git diff --check` may fail due to known local dirty personal files:

- `docs/PHASE.md`
- `docs/archive/legacy-p0-p4/PHASE.md`
- `docs/archive/transcripts/3.md`

The scoped EL1 diff check must pass.

## 8. Near-term follow-up route

- `P6K-CH2`
- later IT-stream structured sync kernel boundary
- later PLAT shell-core public boundary
- later local/domestic/self-hostable MODEL/OCR/VLM planning
