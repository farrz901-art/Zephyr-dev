---
goal_id: Kernel-P-Phase6-P6-Q01-PROVIDER01
phase: Kernel-P-Phase6
name: PP-OCRv5 Development Provider Observed Baseline
mode: Implementation_Gate
status: accepted
baseline_sha: 4f49e949e26e376e7ed54e79ccc8e016a7ab197b
accepted_sha: 00fe3e398c6cc758519ae42fddfad1340aa432c8
record_only: false
---

# Scope

This gate executes the accepted local PaddleOCR PP-OCRv5 provider against bounded CORD v2
development selections produced by accepted P6-Q01-ADAPTER01. It establishes a source-bound,
metrics-only observed-runtime report for one calibration case from `train` and one candidate case
from `validation`, with three provider invocations per case.

This gate does not evaluate the CORD `test` holdout, freeze acceptance thresholds, promote an OCR
provider, establish receipt OCR quality, complete mandatory OCR slice authority, or complete
P6-Q01.

# Implementation

The repository control plane adds:

- a fixed-path CORD materializer that reuses the accepted locked PyArrow worker bootstrap without
  widening `sys.path`;
- bounded private materialization of selected image bytes and canonical ground truth under the
  external work plane;
- execution of the accepted P5 PP-OCRv5 candidate with approved server detection and recognition
  model identities;
- three observations per selected case with explicit `processed`, `empty`, `timeout`, and `failed`
  outcomes;
- CER, WER, numeric exact-token, and numeric sequence metrics over every evaluated repeat rather
  than an arbitrary first repeat;
- explicit failure, timeout, empty-output, and provider-execution rates so aggregate results cannot
  hide provider failures;
- a closed, sealed report containing hashes, counts, metrics, statuses, versions, and nonclaims,
  but no image bytes, OCR text, ground-truth text, or absolute runtime paths;
- removal of all private materializer output before the report is returned;
- cross-field revalidation that recomputes repeat determinism, aggregate metrics, and execution
  status even when a modified report is resealed.

The materializer and accepted adapter worker execute from source-bound files under the locked
external CPython/PyArrow runtime. The PP-OCRv5 provider executes offline with PaddleOCR `3.5.0`,
PaddlePaddle `3.3.1`, and the approved `PP-OCRv5_server_det` and
`PP-OCRv5_server_rec` model trees. No dependency or lockfile changed.

# Historical Pre-HF01 Real Observed Runtime

The following v1 report was generated before the HF01 trust-boundary repair. It remains useful as
a historical diagnostic, but HF01 intentionally invalidates it as current-source evidence because
the old schema did not reconstruct source, adapter, model, case, and metric facts.

The final development run used one calibration case and one candidate case, with three repeats per
case and a 120-second per-invocation timeout. The sealed report SHA-256 is
`80b463ac8e05f0f5b63f47bfb9861440daa27df54efec00fb2e50eb8dbe6e792`.

Observed aggregate:

| Fact | Value |
| --- | ---: |
| selected cases | 2 |
| provider invocations | 6 |
| evaluated cases | 1 |
| processed cases | 1 |
| successful provider invocations | 1 / 6 |
| timeout invocations | 5 / 6 |
| failed invocations | 0 / 6 |
| empty invocations | 0 / 6 |
| repeat-deterministic cases | 1 / 2 |
| CER over evaluated repeats | 0.373737373737 |
| WER over evaluated repeats | 0.666666666667 |
| numeric exact-token rate | 0.777777777778 |
| numeric sequence exact-case rate | 0.0 |

The calibration case produced one processed result and two timeouts. The candidate case timed out
on all three invocations. The report therefore correctly records
`execution_status: observed_runtime_failed`,
`quality_gate_status: metrics_only_no_acceptance_threshold`, and
`release_readiness: blocked`.

These results are not accepted OCR quality. They expose a material CPU-runtime/timeout and
repeatability problem that must be resolved before threshold or provider-promotion work.

# HF01 Reconstructive Evidence Repair

Independent source review at `c5896f3a2f716bd7568bed7c3bd9ce50a3e0dbdf` proved that the v1
structural validator accepted coherently modified source, adapter, model, case, and metric facts
after the caller recomputed the report seal. The seal established JSON self-consistency, not
current-source observed-runtime authenticity.

HF01 advances the report to
`kernel_p_phase6_q01_provider_observed_baseline_v2` and closes that gap:

- every direct provider, adapter, corpus-authority, metric, and worker source dependency is included
  in the source closure and compared with the current checkout during structural validation;
- the approved model manifest and tree identities are validated before provider execution and stay
  present even when every invocation fails or times out;
- the effective timeout is persisted;
- per-repeat wall-clock latency is removed because it cannot be reproduced exactly and is not
  authoritative in this development baseline;
- persisted-report revalidation reruns the complete locked adapter/materializer/provider protocol
  with the recorded case-role counts, repetition count, and timeout, then requires complete stable
  report equality;
- coherent adapter/model/case/metric changes that retain valid shapes and recompute the report seal
  are rejected by locked-protocol reconstruction;
- structural validation remains explicitly distinct from external supervisor attestation and
  provider quality authority.

# HF01 Real Observed Runtime

HF01 ran the v2 protocol twice against the same accepted external CORD v2, PyArrow runtime, and
approved PP-OCRv5 model assets. The first run persisted a metrics-only report in the external
benchmark evidence plane; the second run was the reconstructive validator. Both produced the same
report seal:

`6e43af914586e0e702b0052c724bca489843a3cecc862abb5415c434166036e0`.

The persisted pretty-printed evidence file SHA-256 is
`d78d3bcdbaedf695030e35610020ec12299367be7275d233179a9f8b8a730067`.

| Fact | HF01 observed value |
| --- | ---: |
| selected cases | 2 |
| provider invocations per run | 6 |
| reconstructive runs | 1 |
| evaluated cases | 0 |
| processed invocations | 0 / 6 |
| timeout invocations | 6 / 6 |
| failed invocations | 0 / 6 |
| empty invocations | 0 / 6 |
| reconstructed report equality | PASS |
| current-source closure | PASS |
| model manifest retained on all-timeout result | PASS |
| execution status | `observed_runtime_failed` |
| release readiness | `blocked` |

This was a valid current-source failure observation, not an OCR quality baseline. No CER, WER, or numeric
quality metric exists for the HF01 run because no invocation produced an evaluable output. The
existing provider CPU runtime/timeout problem is now a separate blocking repair and is not hidden by
HF01.

Subsequent independent HF01 source review did not accept the durable reconstructive-equality claim.
A third real execution retained identical adapter, provider/model, and source bindings but produced
five timeouts and one processed observation. Complete report equality therefore conflated runtime
observation drift with evidence forgery. The v2 report remains historical evidence of that run; it
is not a stable reconstruction authority.

# HF02 Observation And Comparison Repair

HF02 advances the observation report to
`kernel_p_phase6_q01_provider_observed_baseline_v3` and adds the separate
`kernel_p_phase6_q01_provider_reproduction_comparison_v1` artifact.

- each provider invocation validates the approved model manifest and model-tree closure before and
  after execution, including timeout and failed outcomes;
- each repeat records the model manifest and successful pre/post closure without exposing model
  paths;
- `repeat_outcome_stable` describes only same-run outcome stability;
- `processed_output_repeat_deterministic` is true only when every repeat produced the same processed
  OCR evidence, so repeated timeouts are not called OCR determinism;
- the comparison embeds independently valid baseline and current reports, hashes the deterministic
  control plane separately from runtime observations, and records either exact reproduction,
  observation drift, or control-plane drift;
- observation drift is inspectable and sealed instead of being misclassified as historical report
  forgery;
- persisted report loading is bounded before JSON decoding and rejects links, junctions,
  non-regular files, multi-link files, oversized files, and invalid report closure;
- historical runtime attestation and external supervisor attestation remain explicitly not claimed.

# HF02 Real Observed Runtime And Drift Comparison

HF02 generated a v3 baseline and then a separate comparison run against the same accepted CORD v2,
locked PyArrow runtime, current source closure, and approved PP-OCRv5 model closure.

| Artifact | Seal | Persisted file SHA-256 |
| --- | --- | --- |
| v3 observed baseline | `8949c5c6dc3f54b9ecbf0e38b8ad33f53ff83aa617493d52ea76329448f4a9f3` | `9084d4eacfde1f9c8f9d60ab6518a8200702688b342c12d5629353eb2e4bc5c9` |
| reproduction comparison | `2808096b14e3c471a27370abda5e315751868120ece6756cd4ca855fc1862042` | `40c7d00bc794431c8c09f28b7fe9321b24f9f012d93d863857af0197fa91369d` |

The baseline processed all six invocations. Both cases had same-run processed-output determinism.
Its bounded development metrics were CER `0.365482233503`, WER `0.515151515152`, numeric exact-token
rate `0.888888888889`, and numeric sequence exact-case rate `0.0`.

The comparison run timed out on all six invocations. Its control-plane hash still matched the
baseline exactly, while the observation hashes differed. The comparison therefore records:

- `comparison_status: controls_match_observations_drifted`;
- `control_plane_match: true`;
- `observation_match: false`;
- changed top-level fields: `aggregate`, `cases`, and `execution_status`.

This is the intended HF02 result: the artifact proves that source, adapter, selected cases, timeout,
metric contract, and model controls stayed aligned while the provider runtime observation changed.
It also proves that the current CPU provider is not cross-run stable and remains blocked from
quality acceptance or promotion.

# HF03 Persisted Evidence Boundary Repair

Independent HF02 source review reproduced two persisted-evidence boundary defects:

- a valid report reached through a Windows parent junction was accepted because the loader checked
  link components only after `resolve()` had removed the junction from the path;
- the new comparison artifact had an object validator but no bounded regular-file loader, so callers
  had to decode persisted JSON before applying its comparison byte limit and path boundary.

HF03 replaces both disk-entry paths with one strict bounded JSON loader:

- the unresolved absolute path is checked before opening, including every parent component;
- parent and leaf symlinks or junctions, parent traversal, non-regular files, and multi-link files
  are rejected;
- the opened handle is checked with `fstat` before and after a `limit + 1` bounded read;
- the opened handle and path identity must remain the same single-link regular file across the read;
- oversized input is rejected before UTF-8 or JSON decoding;
- duplicate JSON object keys are rejected;
- report and comparison files use separate 8 MiB and 16 MiB limits and then pass their complete
  existing semantic/seal validators.

Focused tests reproduce the Windows parent-junction path from the independent review and now reject
it. They also cover parent symlink behavior where the host permits symlink creation, hardlinks,
oversized report and comparison files before decode, duplicate keys, file-identity drift, valid
report loading, and valid comparison loading. The real integration test now uses the bounded
comparison loader instead of direct `read_text`/`json.loads`.

# HF03 Real Current-Source Evidence

Because the report binds the PROVIDER01 source file, HF02 evidence became historical as soon as HF03
changed the loader. HF03 therefore generated a fresh baseline and comparison under the same
accepted CORD v2 revision, locked PyArrow runtime, approved PP-OCRv5 model closure, and 120-second
per-invocation timeout.

| Artifact | Seal | Persisted file SHA-256 |
| --- | --- | --- |
| HF03 v3 observed baseline | `a045af754b6dc1170bbb3a8fddcdb568c66ca7036ddc52326d51eb266797850e` | `74daaf81ba99257b579b29b3e76a59c7dc5474d42c5ad2c53daec8ab6968eb2f` |
| HF03 reproduction comparison | `46758b76b008493822f4355fc8577479b469f4295bbc1bbda94cda9df075f9a8` | `8ac4f72de1d5d11063a9f52b916fda21ba55c80f6284647608eb936974aa8d88` |

The HF03 source binding is
`faf248ede50e9368d22336b0b1e4f37a0574960d93354666e7ccfc5fc941c73d`.
The baseline produced five processed observations and one timeout, so it correctly recorded
`observed_runtime_failed`; its bounded development metrics were CER `0.363821138211`, WER
`0.488095238095`, numeric exact-token rate `0.911111111111`, and numeric sequence exact-case rate
`0.0`.

The comparison run produced six processed observations and recorded `observed_runtime_pass`. Its
bounded development metrics were CER `0.365482233503`, WER `0.515151515152`, numeric exact-token
rate `0.888888888889`, and numeric sequence exact-case rate `0.0`. The comparison result is:

- `comparison_status: controls_match_observations_drifted`;
- `control_plane_match: true`;
- `observation_match: false`;
- changed top-level fields: `aggregate`, `cases`, and `execution_status`.

Both persisted artifacts load through the HF03 bounded loaders. The differing baseline/comparison
outcomes preserve the existing conclusion that cross-run provider stability is not proven.

# HF04 Pre-Open Non-Regular File Rejection

Independent HF03 source review found that the shared persisted-evidence loader obtained the
unresolved path `lstat` before opening but deferred its regular-file check until after opening the
path. On POSIX, opening a FIFO for reading can block while waiting for a writer; opening a device
node may also have effects before the later opened-handle rejection.

HF04 makes the unresolved-path check fail closed before `resolve()` or `open()`:

- the initial `lstat` must identify a single-link regular file;
- the initial size must fit the report or comparison byte limit;
- only then may the loader resolve and open the path;
- the existing pre/post `fstat`, path identity, link-component, bounded-read, duplicate-key, and
  complete semantic/seal validation remain unchanged.

Focused tests use an `open()` sentinel to prove that a directory is rejected before opening on every
host. A real FIFO receives the same proof on POSIX hosts where `os.mkfifo` is available. The FIFO
test is explicitly skipped on hosts without that primitive rather than substituting a weaker file
kind.

# HF04 Real Current-Source Evidence

The HF04 implementation commit is `661590d`. Because `provider01_source_sha256` is a direct report
binding, the HF03 evidence remains historical and HF04 generated a new baseline and comparison
without overwriting it:

| Artifact | Seal | Persisted file SHA-256 |
| --- | --- | --- |
| HF04 v4 observed baseline | `f6e916fc83dec5a5c26cba0156466c0444ed704ee60208c6358c2cdf8c7a7d5f` | `7880bba05c7252eed06fe2f9446f7ab97a5bf272398bc998a0e6d1ddb278ace1` |
| HF04 reproduction comparison | `992a41980ddee223b668624f4d8cb3450934f41e60ab076d0a44ab4e9a261688` | `44d80b6cd7a7134a32154f8a4ad018ee871d4856c9bc9b98cef4145f24731b28` |

Both files are under the external runtime plane at
`benchmarks/evidence/p6-q01-provider01-hf04`; the record intentionally does not embed an absolute
host path. The HF04 provider source binding is
`7ee8bcf50ebde05c16205aac560b30d5ff1c61963b09bf7dab1bc409ec956d81`.

The baseline processed one of six invocations and timed out five. It records
`observed_runtime_failed`, CER `0.357142857143`, WER `0.388888888889`, numeric exact-token rate
`1.0`, and numeric sequence exact-case rate `0.0`. The comparison processed two invocations and
timed out four; it also records `observed_runtime_failed`. Its control plane matches while its
observations differ:

- `comparison_status: controls_match_observations_drifted`;
- `control_plane_match: true`;
- `observation_match: false`;
- changed top-level fields: `aggregate` and `cases`.

This evidence closes only the HF04 persisted-file boundary. It further confirms that provider
execution completeness and cross-run stability remain blocked.

# HF05 Descriptor-Level Open Race Boundary

Independent HF04 source review confirmed the pre-existing directory/FIFO rejection but found a
remaining race between initial `lstat` and path-based `open()`. A regular file could be replaced
with a FIFO after the check, causing a blocking open before the opened-handle `fstat` could reject
the replacement.

HF05 replaces `Path.open()` with a descriptor opener that adds every applicable host safety flag:

- POSIX opens add `O_NONBLOCK`, `O_NOFOLLOW`, `O_NOCTTY`, and `O_CLOEXEC`;
- Windows opens retain binary and non-inheritable descriptor behavior;
- opened-handle regular-file, single-link, size, pre/post identity, and bounded-read checks remain
  mandatory;
- a replacement FIFO therefore opens without waiting for a writer and is rejected by the immediate
  `fstat` before any read.

The focused race test starts with a regular file, replaces it with a real FIFO inside the descriptor
open seam, requires `O_NONBLOCK` and `O_NOFOLLOW`, and proves the loader rejects the replacement
without reading it. Hosts without the required POSIX primitives skip that platform-specific test;
the cross-platform initial directory/FIFO pre-open sentinels remain in place.

# HF05 Real Current-Source Evidence

The HF05 implementation commit is
`00fe3e398c6cc758519ae42fddfad1340aa432c8`. Because the report binds the PROVIDER01
source file directly, HF04 evidence became historical when HF05 changed the persisted-evidence
loader. HF05 therefore generated a fresh baseline and comparison under the same accepted external
CORD v2 and PP-OCRv5 runtime controls.

The stable external evidence location, relative to the authorized benchmark runtime root, is
`benchmarks/evidence/p6-q01-provider01-hf05`:

| Artifact | File SHA-256 | Sealed payload SHA-256 |
| --- | --- | --- |
| `provider01-observed-v5.json` | `93b093487c85e211c3a85016916c81cf2fa6d0ff1364731edd37d5610cdafdb8` | `c7a649ee6944f326bd1fbd928fdc6471ad70503c37d0c7fcbd1bc0a9e6367788` |
| `provider01-reproduction-comparison-v3.json` | `5669721ef4173a0b470b0f5e60f17845e2fefefda973605688bb4ba8e9d6e578` | `0934678725bfe228502c2a76c33fa8ae721ce0cbd5ab7e787422d1b898099e31` |

Both artifacts load through the HF05 descriptor-level bounded loaders. Their direct PROVIDER01
source binding is
`c53254d12958de4bb722145a89cf2d55deb522646cd9091db6cea759a376ab99`.

The baseline remains bounded development evidence:

- `execution_status: observed_runtime_failed`;
- five of six selected observations produced evaluated output and one timed out;
- success rate `0.833333333333`;
- CER `0.363821138211`;
- WER `0.488095238095`;
- numeric exact-token rate `0.911111111111`;
- numeric sequence exact-case rate `0.0`.

The independent comparison preserves the same control plane but not the same observations:

- `comparison_status: controls_match_observations_drifted`;
- `control_plane_match: true`;
- `observation_match: false`;
- changed top-level fields: `aggregate` and `cases`;
- four of six observations produced evaluated output and two timed out;
- success rate `0.666666666667`;
- CER `0.369620253165`;
- WER `0.587301587302`;
- numeric exact-token rate `0.833333333333`;
- numeric sequence exact-case rate `0.0`.

This evidence closes only the HF05 descriptor-open boundary. It again proves that provider execution
completeness, cross-run stability, numeric sequence accuracy, and provider quality acceptance remain
blocked.

# HF05 Independent Review And Acceptance

Independent source review at
`bd990b171e00bdd019b5d5b8661c74af8cc378d6` accepts the HF05 implementation commit
`00fe3e398c6cc758519ae42fddfad1340aa432c8` for its bounded descriptor-open scope.

The review verified that host-available safety flags reach the real descriptor open, opened-handle
regular-file and single-link checks occur before the first read, bounded-read and post-read
fd/path-identity checks remain active, and the persisted HF05 evidence validates against current
source. Focused provider, adjacent OCR/provider, committed-source authority, Ruff, format, Pyright,
and mypy checks pass.

This acceptance does not promote the POSIX-only race test from source-defined to observed CI
evidence. It remains `SOURCE_DEFINED_POSIX_CI_PENDING` until a compatible Linux CI result is
available, and it does not change any provider quality, stability, release, or Phase6 nonclaim.

# Evidence Boundaries

- CORD `train` is calibration-only.
- CORD `validation` is candidate-development-only.
- CORD `test` was not requested, materialized, or evaluated.
- Public report fields contain only stable identifiers, hashes, metrics, counts, statuses, versions,
  and nonclaims.
- Image bytes, OCR text, and canonical ground-truth text exist only in the bounded temporary
  materializer plane and are removed after execution.
- Absolute corpus, model, runtime, work, and temporary paths are absent from the report.
- Provider errors and timeouts cannot be converted to success metrics.
- Empty predictions, when present, remain evaluated predictions for CER/WER and are also counted as
  explicit empty-output failures.

# Tests

Focused source tests prove:

- metrics-only, text-free, and path-free report behavior;
- empty output and provider failure do not become false success;
- resealed aggregate, status, stability, metric, provider identity, and source-binding tampering
  fail closed;
- atomic report persistence refuses overwrite;
- the materializer is source-bound, has no network imports, and does not widen `sys.path`;
- the real external CORD and PP-OCRv5 integration executes the six-observation development protocol.
- all ten direct current-source bindings reject report-only resealing;
- model closure changes during an invocation fail closed;
- timeout-only repeats remain outcome-stable but are not labeled processed-output deterministic;
- exact deterministic fake observations produce an exact comparison;
- changed runtime observations produce a sealed observation-drift comparison while preserving
  control-plane equality;
- coherently changed adapter, model, case, and metric facts are classified into control-plane or
  observation drift instead of being misrepresented as historical attestation;
- persisted input boundaries, comparison closure, and comparison tampering fail closed.

The HF01 PROVIDER01 unit suite passed with `27 passed, 1 deselected`. The separately enabled real
integration executed all six invocations and correctly failed its minimum evaluated-case assertion
because all six timed out. A separate complete reconstructive invocation then reproduced the sealed
all-timeout report exactly. This preserves the distinction between evidence authenticity and
provider usability.

Focused HF01 authority, adapter, corpus, P5 OCR benchmark, ingest provider, and UNS PaddleOCR
regressions passed with `125 passed, 2 skipped, 2 deselected`. Ruff, focused Pyright, and focused
mypy passed.

The HF02 PROVIDER01 unit suite passes with `31 passed, 1 skipped`; the skipped test is the explicit
real external runtime test. Focused adapter, corpus, P5 OCR benchmark, ingest provider, and UNS
PaddleOCR regressions pass with `98 passed, 3 skipped`. Ruff, Pyright, and mypy pass for both touched
Python files. Authority-boundary tests must be rerun after commit because release authority correctly
rejects runtime-relevant dirty source.

The HF03 focused provider and affected OCR regression suite passes with `134 passed, 5 skipped`.
Ruff, focused Pyright, and focused mypy pass. The Windows junction test executes and passes on the
review host; the ordinary symlink test is explicitly skipped there because the account lacks
symlink-creation privilege. After the HF03 implementation commit, the provider plus
committed-source authority suite passes with `46 passed, 2 skipped`.

The HF04 provider suite passes with `37 passed, 3 skipped`; the directory pre-open sentinel executes
on Windows, while the POSIX FIFO and unavailable ordinary-symlink paths are explicit host skips.
The separately enabled real external provider proof passes and emits the HF04 baseline and
comparison after twelve bounded provider invocations. Corpus/adapter regressions pass with
`44 passed, 2 skipped`; P5 and UNS provider/PaddleOCR regressions pass with `124 passed, 1 skipped`.
Four committed-source authority tests pass, including clean-source release decision and rejection
of dirty or stale runtime source. Ruff, format, focused Pyright, focused mypy, and targeted
pre-commit hooks pass.

The HF05 provider suite passes with `38 passed, 4 skipped`. The added descriptor-opener test proves
that every safety flag available on the host is applied. The regular-to-FIFO replacement test is
source-defined and explicitly skipped on Windows because the required POSIX FIFO/open flags are not
available; it must execute on a compatible POSIX CI host before a cross-platform runtime claim.
Corpus/adapter regressions pass with `44 passed, 2 skipped`; P5 and UNS provider/PaddleOCR
regressions pass with `124 passed, 1 skipped`. Four committed-source authority tests pass. The
separately enabled current-source real provider proof passes with `1 passed` in 26 minutes 16
seconds and emits the HF05 baseline and comparison above. Ruff, format, focused Pyright, focused
mypy, targeted `git diff --check`, and targeted pre-commit hooks pass.

# Check Outcomes

The full repository `make check` passes formatting, Ruff, Pyright, mypy over 909 source files, and
tool compilation. The MIG01 inventory check stops first on a 742-to-743 path-count drift caused by
this record's then-present negated deprecated route-namespace sentence. The separate user-owned
Phase6 master-plan edit would also change the full-context digest after the count check.

`make test` completes with 8390 passed, 27 skipped, and 4 failed. Three failures are the same
unrelated MIG01 inventory drift. One is the pre-existing repository boundary assertion that expects
five `make install-ci` workflow entries while the current workflow contains six. No HF03 test
fails. PROVIDER01 introduces no runtime dependency on a deprecated route namespace; the negated
literal that caused the inventory entry is removed by the dedicated MIG01 reconciliation.

For HF04, `make check` again passes package formatting, Ruff, Pyright, mypy over 909 source files,
and tool compilation before the same record-local deprecated-namespace literal causes the MIG01
`742`-to-`743` inventory failure. `make test` completes with `8390 passed, 28 skipped, 5 failed`: three failures
are that MIG01 drift, one is the existing six-versus-five CI install-target assertion, and one is an
unrelated MinerU worker-launch timing assertion under the full xdist load. The MinerU test passes
when rerun in isolation with `1 passed`. No HF04 provider, loader, corpus, adapter, authority, P5
provider, or UNS PaddleOCR test fails.

For HF05, `make check` passes formatting over 908 files, Ruff, Pyright, mypy over 909 source files,
and tool compilation before the same record-local deprecated-namespace literal causes the MIG01
`742`-to-`743` inventory failure. `make test` completes with `8392 passed, 29 skipped, 4 failed`: three failures
are that MIG01 drift and one is the existing six-versus-five CI install-target assertion. No HF05
provider, loader, corpus, adapter, authority, P5 provider, or UNS PaddleOCR test fails. GitHub's
commit-status and pull-request workflow-run interfaces expose no status for the HF05 implementation
commit at record time, so POSIX CI execution is not claimed.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted CORD adapter reused | PASS |
| real PP-OCRv5 runtime invoked | PASS |
| approved provider/model/runtime identity recorded | PASS |
| calibration and candidate development roles separated | PASS |
| three repeats per selected case | PASS |
| test holdout not accessed | PASS |
| input and ground-truth hashes bound | PASS |
| CER/WER/numeric metrics emitted for evaluated repeats | PASS |
| timeout/failure/empty outcomes exposed | PASS |
| aggregate-only masking rejected | PASS |
| every direct current-source binding checked | PASS |
| per-invocation model pre/post closure | PASS |
| timeout excluded from processed-output determinism | PASS |
| deterministic control plane separated from runtime observations | PASS |
| observation drift persisted without false forgery classification | PASS |
| parent junction path rejected before report decode | PASS |
| non-regular path rejected before open | PASS |
| real FIFO rejected before open on POSIX | PASS_HOST_GATED |
| descriptor opener applies all host-available safety flags | PASS |
| regular-to-FIFO replacement cannot block before rejection | SOURCE_DEFINED_POSIX_CI_PENDING |
| bounded report and comparison disk loaders | PASS |
| hardlink and file-identity drift rejected | PASS |
| oversized persisted JSON rejected before decode | PASS |
| duplicate persisted JSON keys rejected | PASS |
| HF01 complete-report equality as durable authority | REJECTED_AND_SUPERSEDED |
| private image/OCR/ground-truth material absent from report | PASS |
| private materializer output removed | PASS |
| current v4 baseline produced evaluable OCR metrics | PASS_BOUNDED_DEVELOPMENT_ONLY |
| provider execution fully successful across repeated runs | FAIL |
| cross-run provider determinism | FAIL |
| historical runtime attestation | NOT_CLAIMED |
| provider quality accepted | NOT_CLAIMED |
| promotion thresholds frozen | NOT_CLAIMED |
| release readiness | BLOCKED |

# Nonclaims

- complete mandatory OCR slice authority
- CORD test holdout evaluation
- PP-OCRv5 quality acceptance or default-provider promotion
- MinerU comparison
- clean, degraded, scan, Chinese, English, numeric-dense, or mixed-language quality
- exact-line, exact-page, detection, bbox, memory, or throughput authority
- frozen provider-promotion thresholds
- external supervisor attestation
- historical runtime attestation
- cross-run provider determinism
- latency authority
- production readiness
- P6-Q01 completion
- Kernel-P-Phase6 completion

# Next Boundary

Independent HF05 source review must verify descriptor flags, regular-to-FIFO replacement behavior,
opened-handle identity and bounded-read defenses, fresh current-source evidence, and execution of
the POSIX race test on a compatible CI host. After review, P6-Q01 still requires targeted provider
runtime/performance repair that produces cross-run stable outputs, complete mandatory slice
authority, threshold definition on development roles, and a separately authorized sealed holdout
evaluation before provider promotion can be considered.
