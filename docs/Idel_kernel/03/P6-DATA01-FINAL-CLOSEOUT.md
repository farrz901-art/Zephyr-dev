# Kernel-P-Phase6 DATA01 Final Closeout

---
goal_id: Kernel-P-Phase6-DATA01-FINAL-CLOSEOUT
phase: Kernel-P-Phase6
name: DATA01 Final Closeout
mode: Record_Only_Closeout
status: accepted
baseline_sha: d7a58503d621c09a9cf5fb3b009b1015c7b358b2
accepted_sha: 8facf10ffddc82aa943c933dd4962b52b7a40feb
record_only: true
---

## Scope

This record closes the implementation review boundary for the mandatory initial DATA01 corpus
acquisition chain. It reconciles the checked-in registry, accepted acquisition gates, current
validation code, and the promoted external-runtime datasets.

The bounded DATA01 claim is data governance and acquisition only:

- official or otherwise explicitly governed source identity;
- fixed revision or release;
- explicit split and selection policy;
- license and redistribution boundary;
- expected file count, size, and SHA256 manifests;
- external-runtime storage rather than repository payload storage;
- fail-closed acquisition and offline revalidation;
- immutable source-truth handling by later adapters.

DATA01 does not establish benchmark authority, metric thresholds, parser or model quality, release
authority, Kernel-P-Phase6 completion, or production readiness.

## Source Reality

The DATA01 control plane is implemented in current source:

- `benchmarks/registry/kernel_p_phase6_data01.json` pins exactly the four mandatory initial
  corpora and their source, revision, split, license, selection, count, size, and hash facts;
- `zephyr_ingest.testing.kernel_p_phase6_data01` validates the registry and implements governed
  Hugging Face acquisition, strict promoted-corpus verification, bounded archive handling,
  legal-policy checks, single-writer behavior, resumable PubTables acquisition, and fail-closed
  control manifests;
- `zephyr_ingest.testing.kernel_p_phase6_doclaynet_selector` validates the DocLayNet validation/test
  selection against current annotation and image bytes;
- `zephyr_ingest.testing.kernel_p_phase6_doclaynet_acquisition` binds the DocLayNet archive
  identity, safe extraction, selected truth, and acquisition evidence;
- `tools/kernel_p_phase6_data01.py` exposes registry checks, acquisition actions, legal
  acknowledgement, upstream checks, runtime-registry writes, and promoted-corpus verification;
- focused tests cover registry drift, source substitution, legal boundaries, unsafe archives,
  interrupted downloads, retry/resume, concurrent writers, selected truth, canonical manifests,
  and external-runtime isolation.

No corpus payload or model weight is tracked in the repository.

## Accepted Chain

```yaml
P6_ENTRY_RG0:
  name: Phase6 Entry Source And Evidence Reconciliation
  status: accepted
  accepted_sha: 1d1b214359605a4de4d24287d4d168a80bca9943

DATA01_DOCLAYNET:
  name: DocLayNet Archive Binding And Selected Acquisition
  record: docs/Idel_kernel/03/P6-DATA01.md
  status: accepted
  accepted_sha: b22b46b65393fb035c0618480a551c37cbfeb068

DATA01_OMNIDOCBENCH_TERMS:
  name: OmniDocBench Terms Dispatch And Snapshot Consistency
  status: accepted
  accepted_sha: 6ba657a5f57cf3e5259045cd7708920837273b3a

DATA01_OMNIDOCBENCH_ACQUISITION:
  name: OmniDocBench Strict Receipt And Bounded Tree Verification
  status: accepted
  accepted_sha: d174783b3c47b821161fce02cbd7d76c99ff5d4c

DATA01_PUBTABLES1M_ACQUISITION:
  name: PubTables-1M Single-Writer And Retry Capacity
  status: accepted
  accepted_sha: 6c238afb5ee2ab7c2888fb3abed94de81f2e9094

DATA01_CORDV2_ACQUISITION:
  name: CORD v2 Controlled Acquisition
  status: accepted
  accepted_sha: c6e6690f882b8ad3c3080acd742680e377ccb92f

MIG01_TRUST_INVENTORY_RECONCILIATION:
  name: MIG01 Trust Inventory Reconciliation
  status: accepted
  accepted_sha: db2b24cf175dcf81e7544995f8752a987159d70f
```

Every accepted SHA above is an ancestor of this closeout baseline.

## Mandatory Corpus Reconciliation

| Corpus | Accepted selection | Current offline evidence | Boundary |
| --- | --- | --- | --- |
| OmniDocBench | pinned official evaluation revision | 1,652 files and 1,488,530,162 bytes rehashed; control snapshots and restricted-terms receipt consistent | internal non-commercial research only; no redistribution |
| DocLayNet | validation/test annotations and referenced PNG files | 11,490 selected files and 4,406,449,595 bytes rehashed; selection hash and exact selected tree consistent | no train extraction; source archive SHA is locally reproduced, not upstream-published |
| PubTables-1M | detection/structure validation and test archives only | 8 files and 20,450,970,386 bytes rehashed; control snapshots consistent | no train archives; no table/layout quality claim |
| CORD v2 | pinned train/validation/test parquet files | 6 files and 2,307,284,272 bytes rehashed; control snapshots consistent | aggregate evaluation only; no general receipt-quality claim |

All four promoted corpus directories remain under the canonical
`E:\Zephyr_Runtime\benchmarks` runtime root.

## Current Offline Revalidation

The closeout revalidated current external bytes rather than relying only on acquisition-time
records.

```yaml
registry_check:
  result: PASS
  dataset_count: 4
  network_used: false
  external_runtime_written: false

omnidocbench:
  destination: E:\Zephyr_Runtime\benchmarks\omnidocbench\aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec
  file_count: 1652
  size_bytes: 1488530162
  file_manifest_sha256: 4231d09d30226f7669cf1ea3e6a4eed5416f19bfdf0952e41eb84c1ffa105b00
  acquisition_manifest_sha256: c6c4a9ca02743eef2bda35cf0d9a2a36edc0322e556772116f688bb2de821a89
  acquisition_receipt_sha256: 5774b4b2f68da50aaaef64a61b13a05605588014944bc8488edafcdd688147d8
  restricted_terms_decision_sha256: 82824f2cc4782d56bc953e8bcd5defdec7a1d3933b06a00f09f92ad56f8c341e
  control_snapshot_consistent: true

doclaynet:
  destination: E:\Zephyr_Runtime\benchmarks\doclaynet\1.0.0
  selected_file_count: 11490
  selected_image_count: 11488
  selected_total_bytes: 4406449595
  canonical_selection_sha256: 17e82e68cdea922e3aa1687d683dbd1444adcc1383ceaf2825ba4b9ee40e0022
  selected_file_manifest_sha256: 71ce116cfb0b876d8a6d1b98616a7c1a54ea411ef14cf35e98560cb463ba7f44
  acquisition_manifest_sha256: a08864bd7921d606ec78045d5fb40ff91d330a87a239d4b78c74fea427e46d1d
  selected_tree_exact: true
  linked_path_count: 0

pubtables1m:
  destination: E:\Zephyr_Runtime\benchmarks\pubtables1m\35b1c097807e0b07ec5313879b85956b7b3890db
  file_count: 8
  size_bytes: 20450970386
  file_manifest_sha256: c63da66e283840c210353da0c735e6cb032f6b90dc343ee34d2af3a931a6bdef
  acquisition_manifest_sha256: e4886b8e4c10541648496ce67e56edfecd00cbfef1f0b8db2755b0f74779636d
  control_snapshot_consistent: true

cord_v2:
  destination: E:\Zephyr_Runtime\benchmarks\cord\v2\7f0115a4b758a71d6473b8d085751692da2fef98
  file_count: 6
  size_bytes: 2307284272
  file_manifest_sha256: fbe3786f627248993ee4e8de3a283bfcbd8620a917406bb7e3b279957dbc0f78
  acquisition_manifest_sha256: b0a844eb4b70c02fb5725e55550a14c50d4d429303377a6117bb0167cc9afef0
  control_snapshot_consistent: true
```

The generic `--verify-acquired` action validates OmniDocBench, PubTables-1M, and CORD v2.
DocLayNet uses its checked-in selected-corpus selector and acquisition evidence contract because
its promoted shape is a selected extracted tree rather than the generic downloaded-file manifest
shape. This closeout does not claim one uniform verifier format across all corpus families.

## External Archive Retention Boundary

The canonical DocLayNet selected corpus remains under the declared E-drive runtime root. An
operator-retained copy of the original verified archive was moved outside that root for disk-space
management and was rehashed during this closeout:

```yaml
operator_retained_archive_copy:
  canonical_corpus_authority: false
  size_bytes: 30012083650
  sha256: af4cd16150209ee1df353c1b619489668408257e72f5e6bfbb906f1059506d2a
  source_binding_match: true
```

The relocated archive copy does not change the accepted selected-corpus path, does not become a
second corpus authority, and is not relied on by this closeout. Future acquisition tooling must
continue to use an explicitly authorized runtime root rather than infer authority from this
operator-retained copy.

## Bounded Closeout Claim

The maximum claim established by this record is:

```yaml
Kernel_P_Phase6_DATA01_initial_corpus_acquisition:
  status: implemented_pending_review
  scope:
    - four mandatory initial corpora registered with fixed source and revision facts
    - legal, redistribution, commercial-use, and public-artifact boundaries recorded
    - required initial splits and selections acquired in the external runtime plane
    - promoted corpus bytes and control manifests independently revalidated offline
    - source truth remains read-only and hash guarded
    - repository remains free of large corpus payloads
```

This establishes governed, reproducible, and auditable corpus acquisition. It does not establish
that any Zephyr runtime meets a benchmark threshold.

## Verification

```yaml
focused_DATA01_tests:
  result: PASS
  passed: 170
  skipped: 6
  scope:
    - registry and acquisition governance
    - DocLayNet selection and acquisition

repository_make_check:
  result: PASS

repository_make_test:
  result: PASS
  passed: 8228
  skipped: 25

MIG01_inventory:
  legacy_reference_path_count: 742
  legacy_reference_inventory_sha256: ae65b9d2daecfa7d84ae489389c51c70725b6e89021571e2de4619daaead0d8a
```

The repository-wide checks above were completed at this closeout baseline before this record-only
change. The pre-existing user edit to the Phase6 master plan remains unmodified and unstaged.

## Acceptance Matrix

| Check | Status |
| --- | --- |
| docs-only closeout change | PASS |
| no code or test change | PASS |
| exact four-corpus registry | PASS |
| fixed sources and revisions | PASS |
| legal and redistribution boundaries recorded | PASS |
| OmniDocBench restricted terms bound | PASS |
| DocLayNet validation/test selected corpus present and revalidated | PASS |
| PubTables-1M validation/test subset present and revalidated | PASS |
| CORD v2 pinned corpus present and revalidated | PASS |
| all promoted corpus roots remain in canonical E-drive runtime plane | PASS |
| external bytes absent from repository | PASS |
| focused DATA01 tests pass | PASS |
| accepted gate SHAs are ancestors of baseline | PASS |
| benchmark authority not claimed | PASS |
| parser/model quality not claimed | PASS |
| Phase6 completion not claimed | PASS |
| production readiness not claimed | PASS |

## Nonclaims

DATA01 does not claim:

- benchmark authority or release authority;
- an accepted metric registry, threshold, comparison policy, or regression budget;
- parser, OCR, layout, table, formula, receipt, embedding, retrieval, or model quality;
- generalization beyond the pinned datasets, domains, revisions, and splits;
- public redistribution of restricted corpus content;
- a public or CI corpus artifact;
- MTEB, BEIR, or a Zephyr private holdout acquisition;
- one uniform corpus storage or verifier format for all dataset families;
- Kernel-P-Phase6 completion;
- public API or production readiness.

## Next Boundary

After independent review and record acceptance, DATA01 may feed
`Kernel-P-Phase6-P6-G04A`. P6-G04A must consume these immutable corpus identities and establish the
benchmark authority framework before any benchmark result becomes release-authoritative.
