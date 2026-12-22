---
goal_id: Kernel-P-Phase6-P6-Q01-AUTH01
phase: Kernel-P-Phase6
name: OCR Domain Authority Executor And Private Runtime Context
mode: Implementation_Gate
status: accepted
baseline_sha: db348c51a54d97b874e25ceeabe8ff500b3b8e8b
accepted_sha: f67bacc4254451feb4a997512d4f5370df8ccdd7
record_only: false
---

# Scope

This gate extends the accepted P6-G04A framework authority with a closed, non-quality OCR
authority boundary. It does not run PaddleOCR or MinerU, adapt benchmark corpora, define OCR
quality metrics, freeze provider-promotion thresholds, or claim provider quality.

# Implementation

- Added the registered `p6-q01-ocr-authority-boundary-v1` executor.
- Bound the executor to its checked-in module, top-level function, HEAD source bytes, and semantic
  function code.
- Added a bounded private runtime context loader.
- Persisted only `context_id`, revision, byte size, and SHA-256 in executor evidence.
- Passed the private config path only through the isolated control plane.
- Required independent re-execution to receive the same private config and match its persisted
  digest.
- Added closed candidate and supervisor operations for OCR boundary run and verification.
- Kept the existing framework operations and framework authority scope as the default.

# Frozen Boundary

`p6-q01-ocr-authority-boundary-v1` is a fixture-only threshold set with authority scope
`ocr_authority_boundary_only`. It uses framework integrity metrics solely to prove domain
registration, context binding, artifact registration, secret safety, and release blocking.

The threshold definition was committed before the current-source revisions evaluated by this gate.
It remains a boundary-only bootstrap and does not authorize an OCR quality claim or reuse as a
PaddleOCR or MinerU promotion threshold.

# Security And Integrity

- Private runtime config must be a bounded, non-empty regular file.
- Symlinks, missing files, oversized files, and changed content fail closed.
- Absolute model/corpus paths and secret-like config values are not persisted.
- The external supervisor independently hashes the private config.
- Candidate output must report the same digest and the operation-specific authority scope.
- A framework operation cannot accept a private runtime config.
- An OCR boundary operation cannot run without one.

# Compatibility

P6-G04A framework self-test, bundle verification, comparison, frozen framework threshold, and
external-supervisor behavior remain available. The registry check now reports both the framework
threshold and the non-quality OCR boundary threshold.

# AUTH01-HF01 Closed Profile Binding

The independent source review found that generic authority construction could attach an unused
canonical corpus while the OCR candidate summary continued to report only the fixed boundary
fixture. The external supervisor could therefore attest a corpus summary that differed from the
persisted report.

HF01 closes that elevation path:

- corpus refs must exactly match the corpora referenced by benchmark cases;
- the OCR executor accepts only its fixed benchmark ID, source-bound run ID, corpus, case set,
  runtime profile, threshold scope, raw-evidence policy, and private-context identity;
- the same profile is enforced before execution, during release-decision construction, and during
  persisted bundle verification;
- the OCR candidate summary derives corpus and identity facts from the validated report;
- the external supervisor independently checks OCR benchmark, run, executor, threshold, and corpus
  identities;
- extra-corpus and closed-profile mutation tests fail closed.

# Acceptance Boundary

This gate is complete only when focused current-source tests, G04A regression tests, lint, format,
typing, diff checks, and the externally supervised OCR boundary fixture pass from a committed HEAD.

# Nonclaims

- OCR provider quality
- parser quality
- PaddleOCR promotion
- MinerU promotion
- release-authority OCR corpus availability
- OCR metrics completeness
- calibration or holdout completion
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

The next gate is `Kernel-P-Phase6-P6-Q01-DATA01`: define the legal release-authority OCR corpus
surface, deterministic selectors, split isolation, and the external Parquet adapter/runtime
decision before implementing provider metrics or viewing holdout results.
