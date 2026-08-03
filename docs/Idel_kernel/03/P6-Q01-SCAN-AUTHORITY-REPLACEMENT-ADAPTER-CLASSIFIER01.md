---
goal_id: Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ADAPTER-CLASSIFIER01
phase: Kernel-P-Phase6
name: Scan Authority Replacement Adapter Classifier
mode: Implementation_Gate
status: accepted
baseline_sha: 2e6a5c5ba318643112cc2432d1757a766d4ce4a3
accepted_sha: 654aa9da3c21fa03e340924545f091294b62948c
record_only: false
latest_hotfix: Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ADAPTER-CLASSIFIER01-HF01
hotfix_status: accepted
hotfix_baseline_sha: 32599eeafbf2446ee4ea85197f4061b1a320139f
hotfix_implementation_sha: 654aa9da3c21fa03e340924545f091294b62948c
---

# Scope

This gate adapts the accepted `OCR-D-GT-VD-SBB v1` acquisition into deterministic, hash-only
scan-authority candidate evidence. It binds every selected TIF/PAGE-XML pair to the accepted
acquisition controls, preserves PAGE structural truth, classifies all verified pairs as `scan`
from source acquisition evidence, and keeps role assignment deferred.

This gate does not persist input bytes or transcription content, assign evaluation roles, prove a
`degraded`, `clean`, or language slice, execute an OCR provider, calibrate thresholds, complete the
mandatory slice authority, or claim Kernel-P-Phase6 completion.

# Source Binding

The checked-in policy is
`benchmarks/registry/kernel_p_phase6_scan_authority_replacement_adapter_classifier_policy.json`.
Its SHA256 is
`e002bc31b43e394a70b85adac9fb47dac530282f924022ba3a5c2bea3b14e3e3`.
The accepted acquisition record is bound at
`5827b812bac57774acc18324597045d8cfd24f5a`.

The policy fixes the accepted acquisition evidence:

| Control | SHA256 |
| --- | --- |
| acquisition manifest | `bdc07493ef3c4caebbfd5017a944d3111841343770fa822378462c193fd80324` |
| archive inspection | `7a6bf2598c48e62c0e541307dc9117829db7fd885874e970f4daca86933ee82a` |
| corpus file manifest | `138367cdc5254fb7c810172a7a1cff4130e773c4967ddc22bbaabdb105da96e8` |
| page-pair manifest | `70164052efbcbb0807c2234014566fc8113e0a7831d5753ef9e0bbe62e2c68c6` |
| source receipt | `6edc3bf6903bd3d4fb9ca50efc7ef6dd5b92cd5c276afa68a19fd29f1e18bef5` |
| work-group manifest | `073d183f2955819969ce89e562b5d578982b4571e389eca20cf6e28d65711ef7` |

Runtime reconstruction calls the public acquisition verifier, then independently rereads all fixed
controls and every selected TIF/XML pair. Linked files, multi-link files, descriptor/path
replacement, duplicate JSON keys, source hash drift, pair drift, and work-group closure drift fail
closed.

# Implementation

The control module is
`packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_scan_authority_replacement_adapter_classifier.py`.

It provides closed load, run, validate, verify, and atomic-write APIs. Public runtime APIs do not
accept caller-supplied policy, source controls, role assignments, provider facts, or slice labels.
The manifest contains stable source/case/work references, TIF and PAGE-XML hashes, structural truth
hashes and counts, scan classification evidence, explicit role deferral, nonclaims, a case-set seal,
and a manifest seal. It contains no image bytes, GT text, raw path, source work name, provider
output, model result, or public artifact.

# PAGE Truth Semantics

The adapter validates one PAGE image binding, positive dimensions, bounded identifiers, region and
line truth cardinality, reading-order indexes, duplicate references, nested groups, nested
`TextRegion` nodes, and DTD/entity rejection.

It does not invent truth where the accepted corpus is less specific:

- direct region-level `TextEquiv/Unicode` is the only source of linear region text;
- nested `TextRegion` truth records its parent region id and kind;
- line-only region truth is retained structurally but is not linearized because the source has no
  explicit line index/order;
- regions on a page without `ReadingOrder` are retained but are not linearized;
- non-blank pages without text-region truth remain `no_text_truth`, not inferred blank pages;
- unreferenced regions remain in the structural truth and are counted, not silently discarded;
- `reference_text_sha256` is null whenever the source does not prove a complete linear reference.

# Real Runtime Evidence

The authorized local-real root was verified read-only. No corpus output was written into the
repository.

| Fact | Verified value |
| --- | ---: |
| PAGE-XML/TIF cases | 348 |
| work groups | 67 |
| source-declared blank pages | 6 |
| non-blank pages without text truth | 6 |
| ordered-root pages | 331 |
| ordered pages with line-level fallback | 7 |
| pages with regions but no reading order | 5 |
| pages with a safe linear reference, including blank | 330 |
| text regions | 2,659 |
| reading-order references | 2,475 |
| unreferenced regions | 184 |
| empty direct region truths | 153 |
| line-level fallback regions | 7 |

The fixed case-set SHA256 is
`4d9b42783bf0ccd2efdcb106c045e7a95514e64c7e68eca74a24ead4087cff99`.
The checked-in policy requires this exact seal, so adapter semantics or accepted-source drift fails
closed.

# Role And Slice Boundary

Every case is positively classified only as `scan`, based on the accepted full-page TIF source
acquisition. `degraded` remains unclassified because no independent degradation annotation or
frozen image-measurement profile exists.

All 348 cases have `evaluation_role: null`. Page-level random split is forbidden. A later role
authority gate must use the hashed publisher work-group reference to assign calibration, candidate,
and holdout groups without cross-role document leakage. Holdout GT is not authorized by this gate.

# Validation

Focused hermetic coverage proves policy binding, closed public signatures, deterministic case
construction, atomic persistence and reconstruction, image/XML tamper rejection, DTD/entity
rejection, reading-order index rejection, nested table-region truth, explicit empty truth,
line-level truth non-linearization, missing-reading-order non-linearization, work-group closure,
control-manifest drift, role injection rejection, and persisted-manifest tamper rejection.

The authorized local-real test revalidates the fixed acquisition, all 348 pairs, all 67 groups, the
exact case-set seal, and the complete aggregate PAGE truth summary.

# HF01 Source Boundary Hardening

Independent source review found two fail-closed gaps. Raw-byte marker inspection could miss a
DTD/entity declaration encoded as UTF-16 before `ElementTree` expanded it, and source files were
reread after acquisition verification without checking every lexical ancestor for a symlink or
Windows junction.

HF01 restricts PAGE XML input to strict UTF-8, performs the DTD/entity marker check on decoded
text, and parses only that checked text. It also snapshots every source-relative directory from the
acquisition root to each control, image, and PAGE-XML parent before and after the descriptor-bound
file read. Linked components, invalid directories, or directory identity/mtime replacement now
fail closed. Focused regressions cover UTF-16 entity input and verifier-after link substitution for
both `evidence` and `corpus` ancestors.

The policy file, fixed 348-case seal, source controls, role deferral, persisted hash-only evidence,
and all nonclaims are unchanged.

Independent source review accepted implementation SHA
`654aa9da3c21fa03e340924545f091294b62948c`. Review reproduced and rejected a real Windows
junction introduced after the verifier boundary, a byte-identical directory identity replacement,
and the original UTF-16 entity input. Focused tests, strict static checks, and the authorized
348-page local-real corpus verification passed without changing the case-set seal.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted acquisition controls fixed | PASS |
| all 348 TIF/PAGE-XML pairs rebound and verified | PASS |
| 67 work groups close over pair membership | PASS |
| PAGE structural truth deterministic | PASS |
| missing/partial order not synthesized | PASS |
| scan classification source-derived | PASS |
| provider output forbidden from classification | PASS |
| input and GT content absent from persisted manifest | PASS |
| role assignment deferred and page random split forbidden | PASS |
| case-set seal fixed in policy | PASS |
| tamper and reconstruction checks fail closed | PASS |
| HF01 encoding and source-ancestor boundary review | PASS |
| OCR provider execution | NOT CLAIMED |
| mandatory slice coverage | NOT CLAIMED |
| threshold calibration | NOT CLAIMED |

# Nonclaims

- degraded, clean, and language slice authority are not claimed;
- calibration, candidate, and sealed-holdout membership are not claimed;
- mandatory slice coverage completion is not claimed;
- OCR provider execution and OCR quality are not claimed;
- threshold calibration and promotion are not claimed;
- production readiness and Kernel-P-Phase6 completion are not claimed.

# Next Boundary

HF01 is accepted. The next required gate is scan-authority work-group role assignment, followed by
mandatory slice-authority reconciliation.
