# Kernel-P-Phase6 DATA01

---
goal_id: Kernel-P-Phase6-DATA01-DOCLAYNET-SELECTOR01-HF01
phase: Kernel-P-Phase6
name: DocLayNet Selector Review Hotfix 01
mode: Review_Hotfix_Implementation_Gate
status: accepted
baseline_sha: 67f3c2e7db60a81596cdbbfad6abccc291a40c05
accepted_sha: 00bb8ec39ee4beb7b09d8a5b4c09d07c0237d7e5
record_only: false
implementation_result: independent_source_review_findings_repaired_fail_closed_boundaries_preserved
---

## Scope

DATA01 establishes the control plane that must exist before Zephyr downloads or trusts a public
benchmark corpus. It pins source/revision, split selection, license disposition, expected file
count/size/manifest SHA, external storage path, truth immutability policy, intended metrics, known
contamination, and prohibited uses.

This gate is not a quality result. It does not claim that any initial corpus has been acquired, that
any model has been benchmarked, or that a release threshold exists.

## Preflight

```yaml
head: 67f3c2e7db60a81596cdbbfad6abccc291a40c05
branch: master
tracked_dirty_files_before_DOCLAYNET_SELECTOR01:
  - docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md
dirty_file_treatment: unrelated_user_change_preserved_and_excluded
large_dataset_write_in_repository: forbidden
external_runtime_root: E:\Zephyr_Runtime\benchmarks
network_policy: only_after_manifest_and_license_preflight
```

The Phase6 entry record remains `implemented_pending_review`. MIG01 is accepted. DATA01 was entered
by direct user instruction and does not retroactively accept the entry record.

## Implementation Summary

- `benchmarks/registry/kernel_p_phase6_data01.json` is the pinned initial corpus registry.
- `zephyr_ingest.testing.kernel_p_phase6_data01` provides strict registry parsing, exact-key and
  duplicate-key rejection, immutable per-corpus legal policy, commit-bound Hugging Face source
  validation, canonical remote file-manifest hashing, local file/hash validation, scalable archive
  inspection, safe atomic extraction, and external runtime registry/acquisition helpers.
- `tools/kernel_p_phase6_data01.py --check` is an offline registry check. The tool is covered by
  the existing `make check` tool-compilation gate; registry semantics run in the default focused
  pytest suite without changing the MIG01-pinned Makefile.
- `--verify-upstream` is an explicit network operation that compares pinned Hugging Face metadata
  to the declared file count, byte count, and canonical file-manifest SHA.
- `--acquire DATASET_ID` permits only a preflight-authorized dataset. It downloads to a staging
  directory, validates every file size/SHA, inspects archives, writes acquisition/file manifests,
  validates the final file set, and atomically promotes the directory.
- Direct archives require a pre-existing trusted SHA256 and archive limits. There is no
  trust-on-first-use override.
- Restricted research corpora require an explicit CLI acknowledgement and still remain prohibited
  from public artifacts and commercial/release-authority use. The acquisition manifest persists
  the legal decision, notice, and acknowledgement result under
  `kernel_p_phase6_data01_acquisition_v2`.
- Archive path collision checks use an ancestor index rather than scanning every prior path.
  Member count, cumulative size, and TAR compression-ratio limits fail during traversal.
- HF01 adds mocked-network acquisition proofs for successful atomic promotion, partial-download
  cleanup, DocLayNet pre-network blocking, and runtime registry round-trip/drift handling.
- HF02 makes the legal trust-root mapping read-only and additionally pins the persisted license
  notice, sensitive-data policy, and prohibited-use list for every initial corpus.
- HF02 rejects Windows console and superscript COM/LPT device aliases and adds explicit ZIP/TAR
  member-count, per-member-size, and cumulative-size limit regression tests.
- SELECTOR01 adds a read-only DocLayNet `validation`/`test` selector driven exclusively by
  `COCO/val.json` and `COCO/test.json`. It records annotation and selected PNG sizes/SHA256 values,
  rejects split overlap, duplicate IDs/paths, dangling annotation references, unsafe paths,
  missing/symlinked/spoofed PNG files, and validates persisted selection manifests against current
  source truth.
- SELECTOR01 does not read `COCO/train.json`, does not copy or mutate source truth, and does not
  remove the independent trusted-archive-SHA256 acquisition blocker.
- SELECTOR01-HF01 pins the DocLayNet adapter version in both registry parsing and runtime
  authorization, and preserves an independent blocker until the selector is integrated into the
  direct-archive extraction/acquisition closure. A forged checksum plus `preflight_ready` state
  therefore remains blocked before network access.
- SELECTOR01-HF01 requires persisted selection manifests to use canonical JSON bytes and validates
  a newly written manifest while it is still a staging file. Failed validation cleans staging and
  cannot leave a promoted stale manifest.

No dependency, lockfile, model, provider, parser, runtime flow, public API, or CI workflow changed.

## Initial Corpus Registry

| Dataset | Pinned source | Selected scope | File facts | License decision | Acquisition state |
| --- | --- | --- | --- | --- | --- |
| OmniDocBench | `opendatalab/OmniDocBench@aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec` | official evaluation JSON plus `images/*` | 1,652 files; 1,488,530,162 bytes; manifest `4231d09d...` | custom research-only; non-commercial; no redistribution | explicit research-only acknowledgement required |
| DocLayNet | official `1.0.0` core archive; loader metadata `docling-project/DocLayNet@5656dbae...` | validation/test COCO-driven PNG selector source-defined and synthetic-fixture proven | archive size 30,012,083,650 bytes; SHA unavailable | CDLA-Permissive-1.0 | blocked: no trusted archive SHA256 and selector not yet integrated into direct-archive acquisition closure |
| PubTables-1M | `bsmock/pubtables-1m@35b1c097807e0b07ec5313879b85956b7b3890db` | detection/structure validation/test images and annotations; no train | 8 archives; 20,450,970,386 bytes; manifest `c63da66e...` | CDLA-Permissive-2.0 | preflight ready |
| CORD v2 | `naver-clova-ix/cord-v2@7f0115a4b758a71d6473b8d085751692da2fef98` | train/validation/test parquet | 6 files; 2,307,284,272 bytes; manifest `fbe3786f...` | CC-BY-4.0 with attribution | preflight ready |

The DocLayNet Hugging Face namespace resolves from historical `ds4sd/DocLayNet` naming to
`docling-project/DocLayNet`. That repository contains the loader and metadata, not the 30 GB core
payload. The core payload remains tied to the official versioned IBM COS URL and is not
acquisition-ready without an independently trusted SHA256. Its official structure has shared
`PNG/` content plus `COCO/train.json`, `val.json`, and `test.json`; validation/test acquisition
therefore requires a COCO-driven image selector rather than a filename glob. HF01 records this as
an independent blocker instead of treating the archive checksum as the only missing fact.
SELECTOR01 closes that selector implementation blocker with
`kernel_p_phase6_doclaynet_selection_v1`, while leaving archive acquisition fail-closed until an
independently trusted archive SHA256 is available. HF01 additionally prevents checksum availability
alone from authorizing acquisition: extraction, selection-manifest production, and validated
promotion must be integrated in a separate gate before the integration blocker can be removed.

## License And Data Boundary

OmniDocBench's pinned upstream notice states research-only and non-commercial terms. DATA01 records
that restriction instead of converting repository accessibility into a permissive license claim.
An acknowledgement authorizes only a bounded internal research download; it does not authorize
commercial use, redistribution, public CI artifacts, or release-authority use.

HF02 pins repository, license id/source/decision/notice, redistribution, commercial-use, public
artifact, sensitive-data policy, and prohibited-use facts for every initial corpus in a read-only
code trust root. Registry self-description cannot alter the persisted legal/audit narrative or
turn a restricted corpus into `preflight_ready`.

DocLayNet, PubTables-1M, and CORD retain their pinned license references. Redistributable license
status does not make source pages, annotations, or receipt text public Zephyr artifacts. DATA01
keeps every initial corpus on the external runtime plane and permits only aggregate non-source
reports to cross the public evidence boundary.

## Manifest And Truth Invariants

Every acquisition manifest retains the Phase6-required fields:

```text
dataset_id, dataset_family, source_url, repository_id, revision_or_release, retrieved_at,
license_id, license_source, redistribution_allowed, commercial_use_allowed, splits,
selection_filter, expected_file_count, expected_size_bytes, file_manifest_sha256,
adapter_version, ground_truth_format, pii_or_sensitive_data_policy, known_contamination,
intended_metrics, prohibited_uses
```

Canonical file-manifest identity is the SHA256 of the path-sorted compact JSON list of
`path/size/sha256` records. Upstream revision, repository identity, count, total size, and canonical
manifest digest must all match. Missing LFS SHA facts, a floating revision, an unknown field,
duplicate JSON key, incomplete ready state, or hash drift fails closed.

Adapters are bound to `read_only_source_truth_sha256_guarded`. Local verification rejects missing,
extra, symlinked, resized, or mutated truth files.

## Archive Safety

ZIP and TAR validation rejects:

- absolute, drive-qualified, parent-traversal, backslash, ADS, trailing-dot/space, or Windows
  reserved paths, including console and superscript COM/LPT device aliases;
- case-insensitive path collisions;
- symbolic links, hard links, devices, FIFOs, encrypted ZIP members, and unsupported entries;
- member count, member size, total uncompressed size, and compression-ratio limit violations.

Extraction validates the complete archive before writing, uses a fresh sibling staging directory,
writes regular files only, and atomically promotes the result. A failed extraction removes staging
output and never promotes a partial corpus.

## Upstream Metadata Verification

The explicit network preflight on 2026-07-24 matched all three checksum-addressable Hugging Face
selections:

```yaml
omnidocbench:
  revision: aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec
  file_count: 1652
  expected_size_bytes: 1488530162
  file_manifest_sha256: 4231d09d30226f7669cf1ea3e6a4eed5416f19bfdf0952e41eb84c1ffa105b00
pubtables1m:
  revision: 35b1c097807e0b07ec5313879b85956b7b3890db
  file_count: 8
  expected_size_bytes: 20450970386
  file_manifest_sha256: c63da66e283840c210353da0c735e6cb032f6b90dc343ee34d2af3a931a6bdef
cord-v2:
  revision: 7f0115a4b758a71d6473b8d085751692da2fef98
  file_count: 6
  expected_size_bytes: 2307284272
  file_manifest_sha256: fbe3786f627248993ee4e8de3a283bfcbd8620a917406bb7e3b279957dbc0f78
doclaynet:
  status: blocked_missing_upstream_checksum
```

No corpus bytes were downloaded during this implementation gate.

The validated control-plane registry was atomically copied to
`E:\Zephyr_Runtime\benchmarks\registry\kernel_p_phase6_data01.json`. Its SHA256 matches the
repository registry at `367509c5f5b3fa3f62b3d8ffff325385d8599b1aeddc3b53b153734cf853c8d0`.

## Focused Proof

The focused test suite proves:

- mandatory corpus coverage and exact external/runtime/network policy;
- legal/revision/source/file-manifest boundaries and research-only acknowledgement;
- fixed initial-corpus legal/audit policy and exact required nonclaim policy;
- lowercase 40-character Hugging Face commit and repository/API/download URL binding;
- upstream repository/revision/count/size/SHA drift rejection;
- required acquisition-manifest fields and explicit quality nonclaims;
- local missing/unexpected/mutated truth rejection;
- ZIP/TAR safe inspection, 20,000-member scale sanity, explicit count/member/total limit failure,
  and atomic extraction;
- path traversal, Windows alias, symlink/hardlink, case collision, and compression-bomb rejection;
- successful and failed HF acquisition staging/promotion behavior with network substitutes;
- DocLayNet rejection before network and runtime registry snapshot round-trip/drift rejection;
- DocLayNet validation/test selection from synthetic official-shape COCO fixtures, deterministic
  selected-file ordering and digest, train/unreferenced image exclusion, annotation/image hash
  accounting, source immutability, persisted-manifest revalidation, and split/path/ID/reference/
  PNG-signature failure boundaries;
- forged DocLayNet checksum-ready state rejection before network, adapter-version and integration-
  blocker drift rejection, non-canonical manifest rejection, and failed staging-validation cleanup;
- absence of secret-bearing temporary URLs and large corpus payloads in the repository registry.

## Acceptance Matrix

```yaml
registry_schema_and_required_fields: PASS
mandatory_initial_corpus_entries: PASS
pinned_non_floating_sources: PASS
license_preflight_recorded: PASS
immutable_initial_corpus_legal_policy: PASS
immutable_initial_corpus_audit_narrative: PASS
restricted_acknowledgement_persisted: PASS
required_nonclaim_policy_locked: PASS
external_runtime_plane_enforced: PASS
repository_large_dataset_write_forbidden: PASS
network_before_preflight_forbidden: PASS
canonical_file_manifest_validation: PASS
archive_safe_extraction_boundary: PASS
archive_path_index_scale_sanity: PASS
archive_limits_fail_during_traversal: PASS
windows_reserved_device_aliases_rejected: PASS
truth_mutation_detection: PASS
acquisition_atomic_success_and_failure_proof: PASS
runtime_registry_round_trip_and_drift_proof: PASS
offline_registry_CLI_and_default_test_integration: PASS
omnidocbench_upstream_manifest_verified: PASS
pubtables1m_upstream_manifest_verified: PASS
cord_v2_upstream_manifest_verified: PASS
doclaynet_trusted_archive_sha256: BLOCKED
doclaynet_validation_test_selection_adapter: PASS
doclaynet_selection_source_truth_manifest: PASS
doclaynet_train_split_excluded: PASS
doclaynet_selector_adapter_version_pinned: PASS
doclaynet_selection_manifest_canonical_bytes: PASS
doclaynet_selection_manifest_atomic_promotion: PASS
doclaynet_selector_acquisition_integration: BLOCKED
doclaynet_archive_acquisition: BLOCKED
omnidocbench_research_terms_acknowledged: NOT_DONE
initial_corpora_downloaded: NOT_CLAIMED
benchmark_quality_authority: NOT_CLAIMED
Phase6_complete: NOT_CLAIMED
production_readiness: NOT_CLAIMED
```

## Nonclaims

- No initial corpus acquisition-complete claim.
- No benchmark-quality authority, threshold, parser/model quality, or release decision.
- No permission to expose benchmark pages, annotations, receipt text, private documents, or
  restricted corpus content as public artifacts.
- No model download, provider switch, OCR/VLM runtime, public API, or production-readiness claim.
- No Kernel-P-Phase6 completion claim.

## Next Boundary

DATA01 code and registry governance are implemented, but DATA01 acquisition closure is not accepted.
Before acquisition closure:

1. obtain and independently verify a trusted DocLayNet `1.0.0` core archive SHA256;
2. integrate safe direct-archive extraction, the DocLayNet selector, canonical selection-manifest
   production, and validated atomic promotion into acquisition before removing the explicit
   integration blocker;
3. explicitly decide whether OmniDocBench will be downloaded under its internal research-only,
   non-commercial, non-public boundary;
4. execute governed downloads into `E:\Zephyr_Runtime\benchmarks`, validate archive/file manifests,
   and preserve generated acquisition manifests in the external runtime registry;
5. only then enter P6-G04A benchmark authority. P6-G04A must not treat registry readiness as a
   quality result.
