---
goal_id: Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ACQUISITION01-HF05
phase: Kernel-P-Phase6
name: Scan Authority Replacement Acquisition Reentry Durability Hotfix
mode: Hotfix_Implementation_Gate
status: accepted
baseline_sha: dd88a734563c6ecf3051d501252ab445bab8f4f7
accepted_sha: 5827b812bac57774acc18324597045d8cfd24f5a
record_only: false
parent_gate: Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ACQUISITION01-HF04
---

# Scope

This gate acquires the exact `OCR-D-GT-VD-SBB v1` release selected by the accepted scan
replacement selector, verifies every published file from local bytes, safely extracts the corpus,
and emits a closed acquisition evidence set. Corpus bytes remain in the authorized external runtime
plane.

This gate does not implement PAGE-XML adaptation, classify scan/degradation slices, assign
calibration/candidate/holdout roles, alter OCR slice authority, execute an OCR provider, calibrate a
quality threshold, or claim Kernel-P-Phase6 completion.

# Source Binding

The implementation consumes the accepted selector rather than defining a second source registry.
It fails closed unless the selector still identifies:

- dataset `ocr-d-gt-vd-sbb`, release `1`, Zenodo record `17395956`;
- selector semantic SHA256
  `cc3c39d93af866f235b59e15cc0d57bc202a91cdc4606e6cb9706d979332ffe8`;
- selector file SHA256
  `18b94b685b5e8bd35f70e57c8965240cc6d48637755605879310cd66d170c28b`;
- 696 corpus files, 348 image/PAGE-XML pairs, and 67 publisher work groups;
- the one reviewed alias from `glauanno_66072944X_Erster Teil I` to
  `glauanno_66072944X_Erster_Teil_I`;
- the exact four Zenodo files, byte sizes, MD5 values, SHA256 values, and HTTPS download endpoints.

The corpus archive is pinned to 796,742,989 bytes and SHA256
`19490ee8b2f945d44bbbca053f931c0e18678513838f486184e4a325c3223975`.

# Runtime Plane

The authorized runtime root is `E:\Zephyr_Runtime\benchmarks`. Source files are quarantined under
`quarantine/ocr-d-gt-vd-sbb/1` and become usable only after promotion from resumable `.partial`
files to size/MD5/SHA256-verified `.verified` files. Extracted bytes and evidence live below the
same quarantine root in `acquired`.

No downloaded corpus bytes, extracted images, PAGE-XML truth, credentials, or machine-local cache
state are checked into the repository. The repository contains the typed acquisition control plane,
hermetic tests, an opt-in local-real verifier, and this record.

# Implementation

The acquisition helper:

- permits only the selector-pinned Zenodo HTTPS hosts and endpoints;
- supports bounded retries and strict resumable range responses;
- rejects incomplete, oversized, undersized, or hash-mismatched files before promotion;
- rejects linked runtime roots, quarantine paths, destinations, and output entries;
- applies fixed ZIP member-count, member-size, total-expansion, compression-ratio, encryption,
  duplicate/case-collision, special-file, and path-containment checks;
- requires the extracted regular-file inventory to exactly match the official file listing;
- requires every PAGE-XML file to pair with exactly one TIF by publisher work and page id;
- reconciles only the one selector-pinned directory alias and rejects arbitrary normalization;
- hashes every extracted file and writes complete corpus, pair, work-group, archive, and source
  evidence;
- independently revalidates the verified source archive, all source metadata, every corpus file,
  every evidence reference, and the exact output tree;
- rejects coordinated evidence rewrites even when a caller recomputes a mutable evidence hash;
- exposes no caller-supplied source binding through the public materialize or verify APIs.

# HF01 Source-Binding Hardening

Independent source review blocked the initial implementation after reproducing four verification
gaps. A coordinated corpus-byte, corpus-manifest, and acquisition-evidence rewrite was accepted;
work-group PPN and source URL facts could be rewritten without matching the fixed mapping CSV; a
complete acquisition tree could be relocated outside the authorized runtime root; and duplicate
JSON keys were accepted after a local evidence-hash rewrite.

HF01 closes those gaps without changing the selected release or real corpus bytes:

- each source file is hashed from an open regular-file descriptor and remains open through its
  dependent operation;
- ZIP size/MD5/SHA256 validation, safe inspection, member hashing, and initial extraction share the
  same descriptor, with path identity rechecked before it closes;
- every verification reopens the selector-pinned ZIP, recomputes all 696 member sizes and hashes,
  and requires the corpus manifest and promoted bytes to match those source-derived facts exactly;
- archive-inspection evidence is recomputed from the fixed ZIP rather than trusted from a locally
  resealed manifest;
- the fixed listing and directory-mapping metadata are reparsed during verification, and every
  work-group directory, PPN, source URL, page set, and reviewed alias must match them exactly;
- the public verifier requires the exact authorized runtime path and rejects lexical ancestor
  symlinks and Windows junctions before resolving paths;
- JSON evidence is size-bounded, read once from a stable file descriptor, duplicate-key rejecting,
  canonical-byte enforcing, and compared to its expected hash from those same bytes;
- regressions cover coordinated corpus resealing, archive-inspection resealing, work-mapping
  resealing, duplicate-key and oversized JSON, relocated trees, and archive-path replacement while
  the source descriptor is open.

The external acquisition was independently reverified with the HF01 source-derived verifier. The
existing 696 files, 348 pairs, 67 work groups, archive identity, evidence hashes, and acquisition
manifest hash remain unchanged.

# HF02 Closure Hardening

Independent HF01 review found three remaining closure defects. A regular corpus file could be
replaced by an external hardlink and still pass verification; an existing zero-byte `.partial`
file exhausted all four retries before writing valid response bytes; and page-pair or work-group
arrays could be reordered, locally resealed, and accepted despite the source-derived deterministic
ordering contract.

HF02 closes those defects without changing the selected release or external corpus bytes:

- every bound source, JSON evidence, corpus output, and scanned regular output must have exactly
  one filesystem link; symlinks, junctions, hardlinked partials, and hardlinked promoted outputs
  fail closed;
- partial downloads are opened once for append, validated from that descriptor before network
  reads, retained through response streaming and `fsync`, and identity-checked again before close;
- an existing zero-byte partial now resumes as an empty prefix instead of retrying an exclusive
  create against the same path;
- page-pair evidence must retain canonical `(work_group, page_id)` ordering;
- work-group evidence must retain canonical corpus-directory ordering;
- regressions use only the public download and verification APIs for zero-byte recovery, partial
  hardlink rejection, promoted corpus hardlink rejection, and locally resealed order drift.

The authorized E-drive acquisition was reverified after the single-link and canonical-order
constraints were enabled. Its 696 files, 348 pairs, 67 work groups, source archive identity, and
existing evidence hashes remain valid and unchanged.

# HF03 Retry Convergence

Independent HF02 review reproduced one remaining resumable-download state defect. A response could
write and `fsync` the complete fixed body, then raise a retryable connection error while reading
EOF. The next retry issued a second request from `Range: bytes=<complete-size>-` instead of locally
validating and promoting the already complete, hash-correct partial.

HF03 makes complete-partial promotion a single retry-state transition:

- the initial state, normal response completion, and every retryable exception all call the same
  size/MD5/SHA256 validation and promotion helper;
- a complete, fixed-hash partial is promoted without another network request, including when EOF or
  connection teardown reports a transient error after the full body was persisted;
- an incomplete partial alone proceeds to bounded retry and strict range continuation;
- a complete partial with the wrong fixed hash fails closed before any network request and is never
  promoted;
- `_download_once` also returns to local promotion if another local actor completes the same bound
  partial before request construction;
- public-API regressions cover complete-body retryable EOF recovery, exact nonzero `Range` and
  `Content-Range` continuation, and complete wrong-hash rejection without network access.

No upstream file, selector binding, external corpus byte, evidence schema, or accepted evidence
hash changes in HF03.

# HF04 Durability Classification

Independent HF03 review found that the partial-file context collapsed response-side connection
errors and local file persistence errors into the same retryable exception. A complete response
body could therefore be hash-validated and promoted even after `fsync` explicitly failed, which
did not prove that the bound bytes were durably persisted.

HF04 separates transport recovery from local durability failure:

- response read, EOF, and connection-teardown errors remain retryable only after the partial file
  successfully flushes, `fsync`s, closes, and retains descriptor/path identity;
- partial open, descriptor inspection, write, flush, `fsync`, final identity, and close failures
  fail closed as acquisition errors and cannot enter complete-partial promotion;
- partial writes must report the complete requested byte count;
- a local durability failure removes the failed partial under the existing fatal-error policy and
  does not produce a `.verified` artifact;
- the HF03 complete-body retryable EOF proof remains unchanged and still converges without a second
  network request.

No selector binding, network source, external corpus byte, evidence schema, or accepted evidence
hash changes in HF04.

# HF05 Reentry Durability

Independent HF04 review found a cross-invocation escape. If local `fsync` failed and fatal partial
cleanup also failed, the raw cleanup exception escaped and left a complete partial. A later call
could hash and promote that partial without retrying the durability barrier.

HF05 closes the reentry path:

- every complete-partial promotion, including initial process reentry, reopens the partial through
  the single-link descriptor boundary and must successfully flush, `fsync`, close, and retain path
  identity before hash validation and replacement;
- fatal cleanup failure remains a `ScanAuthorityReplacementAcquisitionError` and records the
  original acquisition failure in the bounded message instead of leaking a raw filesystem error;
- a complete partial left after `fsync` and cleanup failure remains unpromotable while the
  durability barrier continues to fail;
- when local durability later recovers, the same fixed-hash partial may pass a fresh barrier and be
  promoted without another network request;
- a public-API regression proves the initial failure, cleanup failure, rejected second invocation,
  and safe recovery as one closed state sequence.

No selector binding, download endpoint, external corpus byte, evidence schema, or accepted evidence
hash changes in HF05.

# Real Acquisition Evidence

The exact Zenodo release was downloaded and materialized on 2026-08-03. Independent verification
was run twice after acquisition and returned identical results:

| Fact | Verified value |
| --- | --- |
| corpus files | 696 |
| PAGE-XML/TIF pairs | 348 |
| publisher work groups | 67 |
| ZIP members | 830 |
| ZIP regular files | 696 |
| total uncompressed bytes | 974,223,629 |
| archive bytes | 796,742,989 |
| archive SHA256 | `19490ee8b2f945d44bbbca053f931c0e18678513838f486184e4a325c3223975` |
| acquisition manifest SHA256 | `bdc07493ef3c4caebbfd5017a944d3111841343770fa822378462c193fd80324` |
| unregistered output paths | `[]` |

The closed output tree contains one root acquisition manifest, 696 corpus files, five evidence
manifests, and three copied source-metadata files. The original verified ZIP remains outside the
promoted tree and is rechecked by the public verifier.

# Evidence Manifests

| Evidence | SHA256 |
| --- | --- |
| `source_receipt.json` | `6edc3bf6903bd3d4fb9ca50efc7ef6dd5b92cd5c276afa68a19fd29f1e18bef5` |
| `archive_inspection.json` | `7a6bf2598c48e62c0e541307dc9117829db7fd885874e970f4daca86933ee82a` |
| `corpus_file_manifest.json` | `138367cdc5254fb7c810172a7a1cff4130e773c4967ddc22bbaabdb105da96e8` |
| `page_pair_manifest.json` | `70164052efbcbb0807c2234014566fc8113e0a7831d5753ef9e0bbe62e2c68c6` |
| `work_group_manifest.json` | `073d183f2955819969ce89e562b5d578982b4571e389eca20cf6e28d65711ef7` |

# Test Evidence

The hermetic focused suite covers the accepted binding, public materialize/verify/download entry
points, repeated verification, path escapes, official-listing drift, missing pair sides, alias
drift, corpus-byte tampering, rehashed pair/alias/source-receipt tampering, unregistered output,
partial promotion, runtime-root rejection, and linked output rejection.

An explicit `auth_local_real` test reads the external runtime root only when
`ZEPHYR_P6_Q01_SCAN_AUTHORITY_REPLACEMENT_ROOT` is configured and the `local-real` authenticity
tier is selected. It revalidates the full corpus and fixed archive; ordinary CI does not depend on
a developer-specific drive.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted selector consumed without a second source registry | PASS |
| exact four upstream files locally verified | PASS |
| exact archive size/MD5/SHA256 verified | PASS |
| resumable partial files fail closed | PASS |
| bounded archive inspection and extraction | PASS |
| official 696-file inventory reconciled | PASS |
| 348 TIF/PAGE-XML pairs reconciled | PASS |
| 67 publisher work groups reconciled | PASS |
| pinned alias explicitly reconciled | PASS |
| complete corpus/evidence output registration | PASS |
| unregistered output detector clean | PASS |
| repeated public verification deterministic | PASS |
| real external runtime acquisition verified | PASS |
| hermetic focused tests | PASS, 32 passed and 2 skipped |
| explicit local-real test | PASS, 1 passed and 33 deselected |
| Ruff check and format | PASS |
| Pyright focused | PASS |
| mypy focused | PASS |
| PAGE-XML adapter implemented | NOT_CLAIMED |
| scan slice authority assigned | NOT_CLAIMED |
| evaluation roles assigned | NOT_CLAIMED |
| provider quality evaluated | NOT_CLAIMED |

# Nonclaims

- scan slice authority;
- scan adapter or OCR-evaluation case materialization;
- calibration, candidate, or sealed-holdout role membership;
- mandatory OCR slice coverage completion;
- OCR provider execution or provider quality;
- threshold calibration;
- production readiness;
- Kernel-P-Phase6 completion.

# Decision

```yaml
result: PASS_IMPLEMENTED_PENDING_REVIEW
dataset: ocr-d-gt-vd-sbb
record_id: 17395956
archive_locally_verified: true
corpus_file_count: 696
page_pair_count: 348
work_group_count: 67
unregistered_output_paths: []
scan_slice_authority: not_claimed
evaluation_roles: not_assigned
provider_executed: false
```

# Next Boundary

Independent source review must inspect source-binding reuse, resume and network fail-closed
behavior, archive/file-descriptor integrity, path containment, alias reconciliation, complete
manifest semantics, coordinated tamper resistance, local-real evidence, and nonclaims.

Only after that review and record acceptance should a separate adapter/classifier gate convert the
verified PAGE-XML/TIF pairs into Zephyr-owned OCR evaluation cases. Role assignment, sealed holdout,
slice-authority reconciliation, provider comparison, and thresholds remain later gates.
