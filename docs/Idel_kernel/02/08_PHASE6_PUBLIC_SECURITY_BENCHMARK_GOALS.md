# 08 Phase 6 Public / Security / Benchmark Goals

## Phase 6 目标

把稳定内核事实投影为 public/product/security/benchmark/production authority。

Phase 6 不是安全和质量第一次出现。早期阶段已有 gates；Phase 6 将这些 gates 升级成完整 authority。

## P6-G01 Public View Contract Stabilization

Capability moved: draft public views become stable public-safe contracts.

Boundary/spec:

- PublicJobView。
- PublicArtifactView。
- PublicDocumentView。
- PublicSyncView。
- PublicDeliveryView。
- no HTTP API yet if split needed。

Development:

- contract/projection helper。

Tests:

- excludes internal paths。
- excludes raw evidence。
- excludes receipt details unless stabilized。

Code audit:

- no public leakage。

Red-team required: secret-like artifact metadata。

Performance/reliability required: no。

## P6-G02 Public API Surface

Capability moved: expose stable public views via API.

Boundary/spec:

- only public-safe facts。
- authn/authz required。
- stable error model。

Development:

- narrow API endpoint group。
- no flow behavior change。

Tests:

- auth。
- validation。
- error safety。
- no internal artifact leak。

Code audit:

- API does not import runtime internals directly without adapter。

Red-team required: auth bypass, path traversal, artifact ID guessing, error leakage。

Performance/reliability required: basic request concurrency/timeout sanity。

## P6-G03 Visibility And Security Runtime

Capability moved: visibility policy and secret handling become runtime enforcement.

Boundary/spec:

- credential refs。
- secret material not persisted。
- visibility tiers。
- audit events。

Development:

- policy enforcement helpers。

Tests:

- secret redaction。
- public/internal/evidence isolation。
- audit event creation。

Code audit:

- no env/secret dump。

Red-team required: secret injection in metadata/artifacts/provider output。

Performance/reliability required: no unless policy cache introduced。

## P6-G04 Benchmark Authority Framework

Capability moved: benchmark artifacts become benchmark authority with corpus/metrics/thresholds.

Boundary/spec:

- corpus registry。
- metric definitions。
- threshold definitions。
- reproducible runner。
- quality report。

Development:

- benchmark framework only; specific parser/OCR/VLM benchmarks can be separate Goal Units。

Tests:

- deterministic scoring。
- failed threshold blocks readiness。
- report schema stable。

Code audit:

- local benchmark not confused with production authority until gate set。

Red-team required: benchmark tampering / metric gaming check。

Performance/reliability required: required by definition。

## P6-G05 Production Runtime Readiness Gates

Capability moved: local/operator runtime can be evaluated for production-candidate or production-supported status.

Boundary/spec:

- queue/worker/delivery/replay readiness。
- SLO/SLI。
- failure drills。
- deployment facts。

Development:

- readiness gate artifacts and drill runner。

Tests:

- failure drill scenarios。
- restart/recovery。
- observability output。

Code audit:

- no production claim without evidence。

Red-team required: queue corruption, replay tamper, concurrent ownership conflict。

Performance/reliability required: required。

## P6-G06 Release Gate And Capability Registry

Capability moved: capability maturity is managed by evidence, not docs.

Boundary/spec:

- capability registry。
- evidence refs。
- maturity labels。
- release block conditions。

Development:

- registry/policy helper。

Tests:

- cannot promote without required evidence。
- stale evidence detected。
- planning-only contract cannot promote runtime。

Code audit:

- no circular self-approval。

Red-team required: fake evidence / tampered report。

Performance/reliability required: no。
