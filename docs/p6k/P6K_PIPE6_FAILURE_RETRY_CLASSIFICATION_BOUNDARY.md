# P6K-PIPE6 Failure Retry Classification Boundary

PIPE6 follows PIPE5 by consuming the existing controlled workflow run, replay, resume, artifact
registry, and run lineage evidence without changing how PIPE3, PIPE4, or PIPE5 execute work.

PIPE6 adds a classification-only boundary:
- `failure_classification.json` records deterministic failure taxonomy and evidence refs.
- `retry_decision.json` records retry eligibility and execution mode.
- `retry_plan.json` records a future-only retry plan with `execution_allowed_now=false`.

The failure taxonomy covers deterministic validation, contract errors, missing or corrupt evidence,
registry or lineage inconsistency, replay mismatch, transient IO, reserved provider and destination
classes, and unknown failures. Provider and destination classes remain reserved planning outputs
only; PIPE6 does not run live retry.

Retry eligibility is bounded:
- success runs map to `not_needed`
- deterministic validation and contract failures are `not_retryable`
- missing required evidence, replay mismatch, and registry inconsistency route to blocked or manual
  review paths
- transient IO and reserved provider timeout or rate-limit classes are future-only

PIPE6 does not add:
- retry executor
- partial resume executor
- destination compensation
- workflow or stage re-execution runtime
- cloud, Kubernetes, live provider, or live vector retry

Artifacts stay local JSON only. PIPE6 reads existing run and registry evidence, writes compact
classification outputs, and verifies hash and policy consistency without mutating source run
directories.

Validation stays compact under ARCH6:
- focused tests for contracts, policy, store, classifier, and audit
- compact audit report at `validation/p6k_pipe6_failure_retry_classification_report.json`
- no bulky example trees committed by default

Recommended next phase:
- `P6K-CH1 chunking strategy registry / placement / capability metadata`
