# Kernel-P-Phase6 DATA01

---
goal_id: Kernel-P-Phase6-DATA01
phase: Kernel-P-Phase6
name: Dataset Acquisition And Ground-Truth Governance
mode: Dataset_Acquisition_And_Registry_Gate
status: implemented_pending_review
baseline_sha: f82d840cea02c281f1f7e386116f499061cd7fac
accepted_sha: pending_review
record_only: false
implementation_result: governance_implemented_with_explicit_acquisition_blockers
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
head: f82d840cea02c281f1f7e386116f499061cd7fac
branch: master
tracked_dirty_files_before_DATA01: []
large_dataset_write_in_repository: forbidden
external_runtime_root: E:\Zephyr_Runtime\benchmarks
network_policy: only_after_manifest_and_license_preflight
```

The Phase6 entry record remains `implemented_pending_review`. MIG01 is accepted. DATA01 was entered
by direct user instruction and does not retroactively accept the entry record.

## Implementation Summary

- `benchmarks/registry/kernel_p_phase6_data01.json` is the pinned initial corpus registry.
- `zephyr_ingest.testing.kernel_p_phase6_data01` provides strict registry parsing, exact-key and
  duplicate-key rejection, URL/revision/license policy enforcement, canonical remote file-manifest
  hashing, local file/hash validation, archive inspection, safe atomic extraction, and external
  runtime registry/acquisition helpers.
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
  from public artifacts and commercial/release-authority use.

No dependency, lockfile, model, provider, parser, runtime flow, public API, or CI workflow changed.

## Initial Corpus Registry

| Dataset | Pinned source | Selected scope | File facts | License decision | Acquisition state |
| --- | --- | --- | --- | --- | --- |
| OmniDocBench | `opendatalab/OmniDocBench@aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec` | official evaluation JSON plus `images/*` | 1,652 files; 1,488,530,162 bytes; manifest `4231d09d...` | custom research-only; non-commercial; no redistribution | explicit research-only acknowledgement required |
| DocLayNet | official `1.0.0` core archive; loader metadata `docling-project/DocLayNet@5656dbae...` | validation/test pages and COCO truth | archive size 30,012,083,650 bytes; SHA unavailable | CDLA-Permissive-1.0 | blocked: no trusted first-party archive SHA256 |
| PubTables-1M | `bsmock/pubtables-1m@35b1c097807e0b07ec5313879b85956b7b3890db` | detection/structure validation/test images and annotations; no train | 8 archives; 20,450,970,386 bytes; manifest `c63da66e...` | CDLA-Permissive-2.0 | preflight ready |
| CORD v2 | `naver-clova-ix/cord-v2@7f0115a4b758a71d6473b8d085751692da2fef98` | train/validation/test parquet | 6 files; 2,307,284,272 bytes; manifest `fbe3786f...` | CC-BY-4.0 with attribution | preflight ready |

The DocLayNet Hugging Face namespace resolves from historical `ds4sd/DocLayNet` naming to
`docling-project/DocLayNet`. That repository contains the loader and metadata, not the 30 GB core
payload. The core payload remains tied to the official versioned IBM COS URL and is not
acquisition-ready without an independently trusted SHA256.

## License And Data Boundary

OmniDocBench's pinned upstream notice states research-only and non-commercial terms. DATA01 records
that restriction instead of converting repository accessibility into a permissive license claim.
An acknowledgement authorizes only a bounded internal research download; it does not authorize
commercial use, redistribution, public CI artifacts, or release-authority use.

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
  reserved paths;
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
repository registry at `2d79bd527ed33cd4ab5adacd82999d3ee545563ac33e2e29e29020b0a2016e01`.

## Focused Proof

The focused test suite proves:

- mandatory corpus coverage and exact external/runtime/network policy;
- legal/revision/source/file-manifest boundaries and research-only acknowledgement;
- upstream repository/revision/count/size/SHA drift rejection;
- required acquisition-manifest fields and explicit quality nonclaims;
- local missing/unexpected/mutated truth rejection;
- ZIP/TAR safe inspection and atomic extraction;
- path traversal, Windows alias, symlink/hardlink, case collision, and compression-bomb rejection;
- absence of secret-bearing temporary URLs and large corpus payloads in the repository registry.

## Acceptance Matrix

```yaml
registry_schema_and_required_fields: PASS
mandatory_initial_corpus_entries: PASS
pinned_non_floating_sources: PASS
license_preflight_recorded: PASS
external_runtime_plane_enforced: PASS
repository_large_dataset_write_forbidden: PASS
network_before_preflight_forbidden: PASS
canonical_file_manifest_validation: PASS
archive_safe_extraction_boundary: PASS
truth_mutation_detection: PASS
offline_registry_CLI_and_default_test_integration: PASS
omnidocbench_upstream_manifest_verified: PASS
pubtables1m_upstream_manifest_verified: PASS
cord_v2_upstream_manifest_verified: PASS
doclaynet_trusted_archive_sha256: BLOCKED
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

1. obtain and independently verify a trusted DocLayNet `1.0.0` core archive SHA256, then update the
   pinned direct-archive and canonical file-manifest SHA facts;
2. explicitly decide whether OmniDocBench will be downloaded under its internal research-only,
   non-commercial, non-public boundary;
3. execute governed downloads into `E:\Zephyr_Runtime\benchmarks`, validate archive/file manifests,
   and preserve generated acquisition manifests in the external runtime registry;
4. only then enter P6-G04A benchmark authority. P6-G04A must not treat registry readiness as a
   quality result.
