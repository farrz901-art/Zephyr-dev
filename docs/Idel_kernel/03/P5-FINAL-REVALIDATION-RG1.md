# Kernel-P-Phase5 Final Revalidation RG1 HF04

---
goal_id: Kernel-P-Phase5-FINAL-REVALIDATION-RG1-HF04
phase: Kernel-P-Phase5
name: Phase5 Final Revalidation Test Coverage Semantics Reconciliation
mode: Record_Metadata_Hotfix
status: accepted
baseline_sha: 63cfd09001d57946effbe0cef8cf1a19f8c9f44a
accepted_sha: ea6e0a7d6380c25da5232f165c7a8db3c94fc9af
record_only: true
---

## Scope

HF04 resolves the test-coverage wording finding from the independent HF03 source review without
changing Phase5 runtime, validation configuration, or test behavior. It preserves the HF01 through
HF03 corrections:

- reconcile the stale P5-G05 nonclaim with its accepted bounded real Qwen CPU fixture;
- align the root and package `AGENTS.md` files with the accepted P5-G01 through P5-G10, P5-Q01,
  and P5-R01 chain;
- prevent repository-local generated `.codex_tmp_*` and `.pytest_tmp_artifacts*` test trees from
  entering bare Pyright workspace enumeration.

The transient trees are not deleted or treated as source. The new transient-prefix exclusions do
not additionally exclude tracked package source. Existing Pyright exclusions, including
`**/tools` and `validation/local_only`, are unchanged; tools remain covered by `check-tools`.

## RG1 Source And Runtime Evidence

The initial RG1 review was performed at
`bd4a0ebe89508392c36079d50921cefd372576cd`. Its runtime source matched
`3434654c8728a067820ad575ea60e56b1dff7d29`; `bd4a0ebe89508392c36079d50921cefd372576cd`
differed from that source commit only by the accepted P5-R01 record update. The review established:

- P5-G01 through P5-G10, P5-Q01, and P5-R01 accepted commits are ancestors of the reviewed HEAD;
- focused Phase5 portable coverage: `493 passed, 10 skipped`;
- repository core/default test gate, excluding `auth_local_real`, `auth_service_live`,
  `auth_recovery_drill`, and `slow`: `7833 passed, 17 skipped`;
- real PP-OCRv5 G02 plus real PP-OCRv5-through-R01: `2 passed`;
- real MinerU CUDA selected fixture: `1 passed`;
- real Qwen2.5-VL bounded CPU fixture: `1 passed`;
- real GLiNER2 selected CPU corpus: `1 passed`;
- real Qwen3-Embedding selected CPU corpus and complete runtime audit: `1 passed`.

All external model/runtime proofs used explicitly authorized assets under `E:\Zephyr_Runtime`,
except the separately validated system CUDA toolkit path. No model download or network provider
authority was enabled.

## HF01 Changes

The P5-G05 record now distinguishes the accepted single bounded CPU fixture from any general Qwen
runtime-availability or model-quality claim. All five tracked `AGENTS.md` files now identify final
revalidation as the current gate and keep final closeout unaccepted.

HF01 added only the generated transient-prefix patterns `.codex_tmp_*` and
`.pytest_tmp_artifacts*`, at repository root or nested locations, to the existing
`tool.pyright.exclude` list. Bare `pyright` therefore checks the intended workspace without parsing
deliberately malformed attack fixtures retained under untracked test output directories.

## HF02 Review Corrections

The P5-G05 nonclaim now states unambiguously that no selected-model quality authority is accepted;
the accepted real-Qwen evidence remains one bounded CPU functional fixture only. This aligns the
prose with the existing `real_Qwen_output_quality: NOT_CLAIMED` acceptance entry.

The workspace-check description now scopes its statement to the transient-prefix exclusions added
by HF01. It records the pre-existing `**/tools` and `validation/local_only` Pyright exclusions
without implying that tools are part of bare Pyright enumeration. No `pyproject.toml`, runtime,
test, or `AGENTS.md` file changes are part of HF02.

## HF03 Review Corrections

The RG1 evidence paragraph now identifies `bd4a0ebe89508392c36079d50921cefd372576cd`
as the reviewed baseline and limits the record-only comparison with
`3434654c8728a067820ad575ea60e56b1dff7d29` to those two historical commits. It no longer describes
the later HF01, HF02, or current HF03 HEAD as differing only by P5-R01 record acceptance.

The HF01 Pyright paragraph now says that HF01 added only the transient-prefix patterns to an
existing exclusion list. It does not imply that `tool.pyright.exclude` contains no other entries.
No `pyproject.toml`, runtime, test, or `AGENTS.md` file changes are part of HF03.

## HF04 Review Correction

The RG1 evidence list now describes `make test` according to its source-defined scope:
`make test` delegates to `test-core`, whose marker expression excludes `auth_local_real`,
`auth_service_live`, `auth_recovery_drill`, and `slow`. The separately listed authorized external
runtime proofs remain individual evidence runs; they do not imply that every excluded marker family
was executed. No `Makefile`, runtime, test, validation configuration, or `AGENTS.md` file changes
are part of HF04.

## Independent HF04 Source Review

HF04 was independently source-reviewed at
`ea6e0a7d6380c25da5232f165c7a8db3c94fc9af` with no blocking finding. The review confirmed that the
record matches the source-defined `make test -> test-core` scope and its four excluded marker
families, preserves the earlier G05, Git-history, and Pyright corrections, and changes no runtime,
configuration, or test behavior. HF04 is accepted by this record update.

## Verification

```yaml
bare_pyright:
  result: PASS
  summary: 0_errors_0_warnings_0_informations
make_check:
  result: PASS
  format: 889_files_already_formatted
  ruff: all_checks_passed
  pyright: 0_errors_0_warnings_0_informations
  mypy: no_issues_in_890_source_files
  tools_compile: PASS
make_test:
  result: PASS
  target: test-core
  scope: repository_core_default_gate
  marker_exclusion: not_auth_local_real_and_not_auth_service_live_and_not_auth_recovery_drill_and_not_slow
  passed: 7833
  skipped: 17
HF02_record_checks:
  pre_commit_target_files: PASS
  git_diff_check: PASS
  make_tidy: 889_files_left_unchanged
HF03_record_checks:
  git_history_reconciliation: PASS
  pre_commit_target_file: PASS
  git_diff_check: PASS
  make_tidy: 889_files_left_unchanged
HF04_record_checks:
  make_test_scope_reconciliation: PASS
  pre_commit_target_file: PASS
  git_diff_check: PASS
  make_tidy: 889_files_left_unchanged
tracked_source_changes:
  runtime: none
  tests: none
  validation_configuration: none
untracked_transient_trees_deleted: false
```

## Acceptance Matrix

```yaml
G05_real_fixture_record_consistent: PASS
G05_model_quality_authority_not_claimed: PASS
root_AGENTS_phase_state_current: PASS
package_AGENTS_phase_state_current: PASS
P5_G01_through_G10_Q01_R01_chain_preserved: PASS
bare_pyright_ignores_generated_attack_fixtures: PASS
tracked_packages_remain_strictly_type_checked: PASS
pyright_exclusion_description_matches_configuration: PASS
HF02_docs_only_change: PASS
RG1_historical_SHA_statement_accurate: PASS
HF01_pyright_addition_wording_accurate: PASS
HF03_docs_only_change: PASS
make_test_scope_accurately_recorded: PASS
excluded_marker_families_not_claimed_as_fully_covered: PASS
HF04_docs_only_change: PASS
HF04_independent_source_review: PASS
HF04_record_acceptance: PASS
make_check_exact_command: PASS
make_test_exact_command: PASS
runtime_or_test_behavior_changed: false
model_download_or_network_authority_added: false
Phase5_final_closeout: NOT_CLAIMED
production_readiness: NOT_CLAIMED
```

## Nonclaims

- no general OCR, VLM, NER, embedding, parser, or document-quality authority;
- no all-provider real-model composition in one P5-R01 invocation;
- no automatic `process_task` or runner P5 artifact emission;
- no OS-level network sandbox, model fleet, provider platform, or GPU fleet;
- no vector database runtime, public API, or production readiness;
- no complete all-marker repository test coverage claim;
- no Kernel-P-Phase5 final closeout from this record acceptance; final closeout remains a separate
  gate.

## Next Boundary

RG1-HF04 is accepted at `ea6e0a7d6380c25da5232f165c7a8db3c94fc9af`. The next gate is
`Kernel-P-Phase5-FINAL-CLOSEOUT`, which must separately evaluate the accepted Phase5 chain and
preserved nonclaims before any phase-close decision.
