# P6K-OSS1 Unstructured OSS Capability Boundary Audit

## 1. Phase summary

- phase: `P6K-OSS1`
- baseline SHA: `a7f5ab26d3a4c67bebdf54282300373e6c8c977b`
- task type: planning docs / architecture audit only
- latest completed phase: `P6K-ART1`
- current route: `P6K-OSS1 -> P6K-EL1 -> P6K-CH2`

## 2. Why OSS1 follows ART1

ART1 defined Public Elements View and Machine Evidence View. OSS1 now classifies what
Unstructured OSS can provide and what Zephyr must own.

EL1 contracts should not be written until OSS backend limits are recorded. CH2 runtime work should
not proceed until Public View and OSS backend boundaries are clear.

## 3. OSS capability audit summary

- partition / element normalization: OSS can provide backend reference behavior, but Zephyr must
  normalize outputs before they become public elements.
- basic chunking: OSS concepts can inform future chunk semantics; current Zephyr
  `by_title`, `by_character`, and `by_page` remain bootstrap strategies.
- OCR / layout / VLM limits: these are separate paths; OCR-only paths such as PaddleOCR are not
  VLM, and VLM requires future provider gates.
- tables / images / enrich limits: table HTML, image description, NER, and extraction should be
  focused capabilities, not a mega-module.
- embeddings / provider limits: embeddings require Zephyr-owned provider policy and gates.
- connectors / destinations / jobs / observability / worker limits: OSS does not define Zephyr
  source identity, destination idempotency, job runtime, observability, or backpressure policy.

## 4. Files created/modified

- `docs/architecture/ZEPHYR_UNSTRUCTURED_OSS_BACKEND_BOUNDARY.md`
- `docs/p6k/P6K_OSS1_UNSTRUCTURED_OSS_CAPABILITY_BOUNDARY_AUDIT.md`
- `validation/p6k_oss1_report.json`

## 5. Boundary assertions

- no source code changed
- no runtime behavior changed
- no tools changed
- no tests changed
- no dependency changed
- `uv.lock` unchanged
- no Unstructured dependency change
- no provider, OCR, Layout, VLM, cloud, vector DB, network, worker, job, webhook, or observability
  runtime introduced
- no EL1 contracts implemented
- no CH2 runtime implemented
- original EPIC-A~K names and official names preserved
- OSS is a replaceable backend, not the production product boundary

## 6. Validation commands run

- `git status --short`: PASS, with pre-existing unrelated dirty/untracked files outside the OSS1
  staged set
- `git diff --stat`: PASS for the command, but the global output includes pre-existing unrelated
  worktree changes; the OSS1 file set was reviewed separately
- global `git diff --check`: FAIL_GLOBAL_PREEXISTING due only to known unrelated whitespace files
- scoped OSS1 diff check for allowed files: PASS
- `make check`: PASS

## 7. Known pre-existing validation issue

Global `git diff --check` may fail due to pre-existing unrelated whitespace in:

- `docs/PHASE.md`
- `docs/archive/legacy-p0-p4/PHASE.md`
- `docs/archive/transcripts/3.md`

OSS1 scoped diff check must pass.

## 8. Near-term follow-up route

- `P6K-EL1`
- `P6K-CH2`
