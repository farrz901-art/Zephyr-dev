# P6K-ART1 Public Output / Machine Evidence Split

## 1. Phase summary

- phase: `P6K-ART1`
- baseline SHA: `303109d4b3e85ae002f5c53dea57e957d03a3704`
- task type: planning docs only
- latest completed phase: `P6K-CH1-FIX0`
- current pause point: before `P6K-CH2`

ART1 records the Public Elements View vs Machine Evidence View architecture boundary. It is not a
runtime implementation phase.

## 2. Why ART1 precedes CH2

CH2 is expected to touch the rule-based chunker structure and registry integration. Before that
happens, Zephyr needs an explicit record of Public Elements and Public Chunk semantics so chunker
work does not accidentally treat run manifests, artifact registries, lineage files, or retry
evidence as the user-facing product output.

## 3. What changed after Unstructured documentation recalibration

- Elements are the user-facing primary output.
- Machine Evidence is internal evidence for replay, resume, lineage, diagnostics, audit, and
  operator analysis.
- Unstructured OSS is a replaceable backend and prototyping reference, not Zephyr's production
  product boundary.
- OCR, Layout, and VLM are separate capability lines and must stay separately named.
- Transform and Enrich are categories, not mega-modules such as `transform.py`, `enrich.py`, or
  `all_strategies.py`.
- Future chunking needs `CompositeElement`, `TableChunk`, `metadata.orig_elements`,
  `metadata.is_continuation`, `include_original_elements`, table standalone policy, and large table
  chunking semantics.

## 4. Files created/modified

- `docs/architecture/ZEPHYR_PUBLIC_OUTPUT_AND_MACHINE_EVIDENCE_VIEW.md`
- `docs/p6k/P6K_ART1_PUBLIC_OUTPUT_EVIDENCE_SPLIT.md`
- `validation/p6k_art1_report.json`

## 5. Boundary assertions

- no source code changed
- no runtime behavior changed
- no tools changed
- no tests changed
- no dependency changed
- `uv.lock` unchanged
- no provider, OCR, Layout, VLM, cloud, vector DB, network, worker, job, webhook, or observability
  runtime introduced
- original EPIC-A~K names and official names preserved
- refreshed capability planes are only crosswalk categories

## 6. Validation commands run

- `git status --short`: PASS, with pre-existing unrelated dirty/untracked files outside the ART1
  staged set
- `git diff --stat`: PASS for the command, but the global output includes pre-existing unrelated
  worktree changes; the ART1 file set was reviewed separately
- `git diff --check`: FAIL globally due to pre-existing unrelated whitespace in
  `docs/PHASE.md`, `docs/archive/legacy-p0-p4/PHASE.md`, and
  `docs/archive/transcripts/3.md`; PASS for the ART1 file set
- `make check`: PASS

## 7. Near-term follow-up route

- `P6K-OSS1`
- `P6K-EL1`
- `P6K-CH2`
