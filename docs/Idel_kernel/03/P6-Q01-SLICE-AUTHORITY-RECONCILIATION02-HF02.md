---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION02-HF02
phase: Kernel-P-Phase6
name: OCR Authority Direct Consumer Anti-Drift Reconciliation
mode: Benchmark_Authority_Test_Hotfix
status: implemented_pending_review
baseline_sha: 6a5c7e9f0973106de288651bbe914cb7444f9b1d
accepted_sha: pending_review
record_only: false
---

# Scope

This hotfix closes two stale direct-consumer assertions found by the independent HF01 source
review. It changes tests and this record only; authority source, registries, evidence artifacts,
and accepted claims remain unchanged.

# Root Cause

The CORD adapter test still pinned corpus authority revision 5 after the parent reconciliation had
already advanced it to revision 6. The OCR-D terms test still treated global authorized coverage
as only receipt/scan after PureDocBench clean/degraded promotion. Both defects predated HF01, but
HF01 changed the same authority consumer boundary and therefore could not accept them as unrelated
historical failures.

# Repair

- The CORD adapter consumer now binds revision 7 and the exported schema-version constant while
  preserving its runtime-profile and nonclaim assertions.
- The OCR-D terms consumer now distinguishes global coverage from dataset-specific authority:
  global coverage is clean/degraded/scan/receipt, while the revision-7 typed resolver grants
  OCR-D only scan through `ocrd_scan_authority_v1`.
- Blocked language and numeric slices remain exact and fail closed.

# Nonclaims

- authority registry behavior changed by HF02
- mandatory slice coverage complete
- OCR provider execution or quality promotion
- holdout evaluation
- frozen thresholds
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Rerun the complete OCR authority producer/direct-consumer work group, then perform an independent
HF02 source review before accepting the RECONCILIATION02 repair chain.
