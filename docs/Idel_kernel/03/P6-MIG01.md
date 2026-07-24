# Kernel-P-Phase6 MIG01

---
goal_id: Kernel-P-Phase6-MIG01
phase: Kernel-P-Phase6
name: Route, Docs, Tests And Validation Reconciliation
mode: Route_Docs_Tests_Validation_Reconciliation_Gate
status: accepted
baseline_sha: 805c37bd6f200c1d97fbbfce8fa6d87a6cf7b60a
accepted_sha: 1d1b214359605a4de4d24287d4d168a80bca9943
record_only: false
latest_hotfix: Kernel-P-Phase6-MIG01-CLASSIFIER-BOUNDARY-REFACTOR-HF05
latest_revision: Kernel-P-Phase6-MIG01-CLASSIFIER-BOUNDARY-REFACTOR-HF05
kernel_p_route_declaration_v1: current_route=Kernel-P-Phase6; legacy_reference_disposition=route_governance
---

## Scope

MIG01 reconciles route naming, historical audit assets, test discovery, build targets, fixture
ownership, and generated-output lifecycle. It does not change runtime behavior or promote any
historical validation report to runtime evidence.

`Kernel-P-Phase` is the only active route namespace. Plain-P, `P4.5`, and `P6K` terms remain only
where a tracked path, environment variable, compose file, import, or historical record requires a
compatibility spelling.

HF01 extends that rule from legacy-looking filenames to every current-source text file containing a
legacy token. It also distinguishes current compatibility tests from historical report tests rather
than hiding every old reference behind one filename rule.

HF02 closes the remaining enforcement gaps: retained repository guards are promoted into current
default tests, every historical test node has a frozen disposition, legacy-reference inventory
identity includes matched content and classification, and inventory validation runs under
`make check`.

HF03 closes the independent HF02 review findings. Legacy route-authority checks now run before
current governance/compatibility classification, cover direct multiline and reverse-assignment
claims, and fingerprint complete normalized source content. The current benchmark guard no longer
imports a historical audit helper. Historical audit/report nodes are no longer described as
semantically replaced merely because a current capability test file exists.

HF04 closes the independent HF03 review findings. Route-authority detection now uses bounded
relationship patterns rather than simple keyword co-occurrence and covers possessive, continuation,
status-after-noun, use/follow/adopt, and reverse-assignment statements. The old benchmark-path test
is historical diagnostic evidence, not a current compatibility capability. Historical node
collection includes test methods declared inside top-level classes.

HF05 closes the independent HF04 review findings. Route relationships now distinguish compatibility
use from route-follow/adopt assertions, recognize `stays`, `roadmap`, and `actively` forms, and
evaluate status and action negation within bounded clause scope. Explicit old-route assertions fail
closed while negated statements and current compatibility-identifier use remain allowed.

HF06 closes the independent HF05 review findings. Copula relationships no longer cross semicolon
boundaries, action assignment uses `as` rather than generic `for`, ownership phrases establish an
affirmative route relation without a redundant status word, and `anything but` remains negated.

HF07 adds a direct route-assignment grammar for `is`, `as`, and `to`, and distinguishes route
authority objects from route compatibility labels, fixtures, values, identifiers, fields, and
tokens. Direct negation is evaluated before an assertion is promoted to blocking debt.

HF08 binds compatibility qualifiers and negated route actions to the route assertion's own clause.
A neighboring compatibility sentence, a preceding negated action, or a second compatibility object
in the same clause can no longer mask an independent affirmative legacy-route assertion.

HF09 binds negation to the specific copula, action, or reverse-assignment predicate. A negated
historical or compatibility relation in the same clause can no longer suppress a later affirmative
`is`, `remains`, `use`, `follow`, or `adopt` route relationship.

HF10 prevents a wide legacy match from inheriting a route predicate whose explicit subject is
`Kernel-P-Phase6`. It also adds bounded fail-closed grammar for `make`, `promote`, `replace`,
`change`, `switch`, and status-qualified `use ... for` route assignments while preserving
predicate-bound negation and compatibility objects.

HF11 closes the independent HF10 review finding by applying the status-qualified `use ... for`
assignment grammar consistently to `use`, `uses`, and `used`. Focused tests cover affirmative and
predicate-negated forms across the `P4.5`, `P6K`, and `P45` legacy namespaces.

HF12 closes the independent HF11 review finding by centralizing action-negation prefixes and adding
perfect-tense `has`, `have`, and `had` negation, including contractions. The shared grammar covers
direct route actions and reverse-assignment prefixes without allowing a negated predicate to mask a
later affirmative assignment.

HF13 closes the independent HF12 review finding by segmenting reverse-assignment prefixes at
predicate coordinators and explicit comma-rebound assignment subjects. Negation can no longer cross
`yet`, `although`, `whereas`, `while`, `though`, `because`, or a rebound subject to suppress a later
affirmative `set` or `assign` route statement.

HF14 closes the independent HF13 review finding by distinguishing predicate `and` from route-noun
modifier coordination. An `and` boundary now requires a recognizable following predicate, while
bounded modifiers between a negated reverse-assignment action and its route status remain in the
same predicate.

HF15 closes the independent HF14 review finding by using one bounded predicate-prelude grammar for
coordinated route assignments. Temporal adverbs may occur before or after the rebound subject, and
affirmative perfect/modal auxiliaries no longer let an earlier negated predicate mask a later
affirmative `set` or `assign`. Predicate-local negation and route-noun coordination remain
preserved.

HF16 closes the independent HF15 review findings by allowing a bounded two-component
modal-plus-perfect auxiliary chain and aligning `may`, `might`, and `shall` with the same
affirmative/negative modal vocabulary.
Modal-plus-perfect route assignments can no longer inherit negation from an earlier predicate, and
predicate-local modal negation remains compatibility evidence rather than a current-route claim.

HF17 closes the independent HF16 review findings by recognizing bounded positive `it/we` modal
contractions and making contrastive `yet` require a complete explicit-subject predicate. Temporal
`yet` after the perfect component no longer cuts modal negation away from its assignment, while
contrastive `yet it ...` continues to establish a new predicate boundary.

HF18 closes the independent HF17 review findings with contextual implicit-subject `yet` detection
and a bounded contracted-subject bare-`not` branch. Shared-subject contrastive predicates such as
`changed x yet set ...` fail closed without turning temporal `not yet set` into a new predicate,
and `it'll not`/`we'd not` keep negation bound to their own route assignment.

The classifier-boundary refactor supersedes the HF03-HF18 prose grammar as acceptance authority.
The complete path/status/content-hash inventory remains the fail-closed disposition ledger, while
the record's `kernel_p_route_declaration_v1` line is the only machine-readable route declaration.
Natural-language matching remains available only as a best-effort diagnostic and cannot change an
entry's accepted disposition. Malformed, duplicate, legacy-current-route, unknown-disposition, and
non-governance self-promotion declarations fail closed.

Classifier-boundary-refactor HF01 makes that declaration rule structurally enforceable. Declaration
discovery is independent of legacy tokens, exactly one valid declaration must exist across source
truth, and it must be owned by `docs/Idel_kernel/03/P6-MIG01.md`. A valid declaration at any other
path is blocking debt. Recursive digest normalization is path-aware: only the helper's pinned
constant and this record's inventory digest fields are normalized; an identically named field in
any ordinary file remains fully hash-significant.

Classifier-boundary-refactor HF02 closes the independent HF01 review findings. Route declaration
discovery now scans every source-truth file for an actual declaration line and no longer inherits
the legacy-reference text suffix allowlist. Extensionless files, dotfiles, and HTML/XML text cannot
hide a second authority declaration. The two recursively normalized inventory digest fields in this
record are also validated independently for exact count and equality with the pinned digest, so
normalization cannot hide a stale or tampered acceptance record.

Classifier-boundary-refactor HF03 closes the independent HF02 review findings. Git source-truth
paths now use NUL-delimited output and UTF-8 decoding, so `core.quotePath` cannot turn real Unicode
paths into unreadable quoted escape strings. UTF-8 BOM declaration lines are normalized and counted.
Null-interleaved UTF-16/UTF-32 declaration candidates are detected and rejected as unsupported
source text instead of being silently omitted.

Classifier-boundary-refactor HF04 closes the independent HF03 review finding by separating exact
Git source-truth path validation from legacy/user-input normalization. NUL-delimited Git paths are
no longer stripped or slash-rewritten before file access, so legal leading whitespace cannot hide a
second declaration. Legacy classification retains its existing normalization contract.

Classifier-boundary-refactor HF05 closes the independent HF04 review finding. Exact Git paths now
reject POSIX and Windows absolute, drive-relative, rooted, UNC, and parent-traversal forms before
file access. Both declaration and content-reference scanners share repository-root containment;
symbolic-link files are rejected and parent-link targets cannot resolve outside the repository.

The Phase6 entry record is still `implemented_pending_review`; it has no accepted SHA. MIG01 was
entered by direct user authorization and this implementation record does not retroactively accept
the entry record.

## Preflight

```yaml
head: 805c37bd6f200c1d97fbbfce8fa6d87a6cf7b60a
branch: master
staged_files: []
tracked_dirty_files_before_mig01: []
entry_record_status: implemented_pending_review
entry_accepted_sha: pending_review
transition_authority: direct_user_instruction
```

## Implementation Summary

- Root and package `AGENTS.md` files identify Phase1 through Phase5 as accepted and
  `Kernel-P-Phase6` as the current route.
- Pytest authenticity markers use capability names. The unused `p45` marker was removed.
- Make exposes canonical `auth-*` targets. Existing `p45-*` targets remain compatibility aliases
  instead of route authority.
- Default pytest discovery excludes historical `test_p6k_*` report/audit tests and
  `test_p45_closeout_audit.py`, while seven still-current repository boundary guards have been
  promoted into a current-named default test module.
- `--include-legacy-audits` provides an explicit opt-in path for historical replay.
- `make check` validates the MIG01 inventory in the ordinary CI quality path. `make offline-proof`
  reuses that target and no longer runs a historical P6K report generator as current proof.
- A typed, read-only inventory classifies every tracked legacy path and fails closed on path-set or
  classification drift.
- HF01 adds a content-reference inventory across tracked, staged, and untracked non-ignored source
  files. HF02 expands token matching to underscore-delimited identifiers. The inventory fingerprints
  complete normalized content plus classification, so new or changed references fail closed even
  when their filenames do not contain `p6k` or `p45`.
- The classifier-boundary refactor makes the pinned inventory the acceptance ledger and parses one
  closed `kernel_p_route_declaration_v1` shape. HF03-HF18 prose grammar is retained only for
  diagnostics and cannot grant or revoke route authority.
- Classifier-boundary-refactor HF01 inventories declarations without requiring a legacy token,
  enforces one declaration at the fixed MIG01 record path, and limits recursive digest
  normalization to the helper and record that own those recursive values.
- Classifier-boundary-refactor HF02 separates route-declaration discovery from the legacy text
  inventory entirely. It scans all source-truth files, fails closed on malformed UTF-8 declaration
  candidates, and independently validates the count and value of this record's normalized digest
  fields.
- Classifier-boundary-refactor HF03 transports Git paths with `git ls-files -z`, proves tracked and
  untracked Unicode paths remain addressable, accepts UTF-8 BOM as UTF-8 text, and fails closed when
  null-interleaved declaration encodings attempt to bypass the UTF-8 declaration contract.
- Classifier-boundary-refactor HF04 preserves exact Git path characters from enumeration through
  declaration scanning. A separate source-truth validator rejects only empty, absolute, NUL-bearing,
  or parent-traversal paths and does not trim valid leading whitespace.
- Classifier-boundary-refactor HF05 makes those absolute/traversal checks host-independent and
  applies one resolved repository-root boundary to declaration and content-reference reads.
  Source-truth symlink files are rejected rather than followed as mutable external authority.
- All 37 `test_p6k_*` files and all 90 collected function/class-method test nodes have explicit
  dispositions. Seven repository boundary guards are promoted to exact current test nodes. The
  other 83 audit/report
  nodes remain historical diagnostics; current capability replacement suites are tracked
  separately at file level and are not represented as semantic replacements for report behavior.
- P6K benchmark helpers and their path-configurability test remain historical/opt-in. No current
  helper or default test claims that historical benchmark behavior as a retained capability.
- Current default tests that preserve historical serialized contracts remain collected and are
  classified as compatibility guards, not route or runtime evidence.
- Local unregistered UNS fixture imports are quarantined and cannot be required by CI.
- Temporary, editor, and generated round-trip outputs are excluded from source truth.

No queue, worker, runner, flow, destination, connector, model/provider, public API, CI workflow,
dependency, or lockfile behavior changed.

## Legacy Asset Inventory

The inventory source is
`zephyr_ingest.testing.kernel_p_phase6_mig01`. The read-only CLI is
`tools/kernel_p_phase6_mig01_inventory.py`.

```yaml
tracked_legacy_path_count: 483
tracked_p6k_path_count: 447
tracked_p45_path_count: 36
path_set_sha256: fa5963242798dad6767e23e875020f70a80a5b6e17ae57bdf6d0f07be53b395d
classification:
  reusable_after_revalidation: 34
  historical_only: 449
  superseded: 0
  delete_candidate: 0
  blocking_debt: 0
runtime_evidence_claimed: false
```

All 447 P6K paths are historical planning, validation, report, tool, or audit assets. They remain
available for inspection or explicit replay but do not establish current capability.

Of the 36 P4.5-named paths, 34 implement retained connector-authenticity compatibility surfaces.
They are reusable only through current `auth_*` marker/target semantics and remain subject to
`P6-C01`, `P6-Q05`, `P6-Q06`, and `P6-MATRIX-CLOSE`. The old closeout audit and closeout exit
matrix are historical only.

Any new unclassified legacy path fails inventory validation. Any tracked path addition or removal
also changes the pinned path-set digest and requires an explicit MIG01 classification update.

HF05 content-reference inventory:

```yaml
source_truth_scope:
  - tracked
  - staged
  - untracked_nonignored
legacy_reference_path_count: 742
legacy_reference_inventory_sha256: 8b42400f9289f8a4ade19dfbc46b4643c2a10eab3cebd0ef8569337c701dbaf2
classification:
  route_governance: 19
  historical_dependency: 524
  compatibility_dependency: 199
  blocking_debt: 0
runtime_evidence_claimed: false
```

This second inventory includes active source or default-test files whose filenames do not carry a
legacy token, including underscore-delimited compatibility identifiers. Its digest includes each
path, detected namespace, classification, and a hash of the complete normalized file content.
Only the helper's pinned constant and this record's own recorded inventory digest fields are
normalized to avoid recursive hashes. The exemption is selected by exact repository path; ordinary
files cannot obtain it by copying the field name. Changing adjacent context or changing an existing
reference from compatibility language into an unqualified current-route claim therefore changes
the ledger digest and fails validation until explicit review. Prose interpretation is diagnostic
only; the one fixed-path structured declaration and reviewed ledger disposition establish
authority. Retained `zephyr-vlm` skeleton phase constants and current-named core tests that
reference historical P6K serialized contracts remain compatibility-only and do not establish
current route status.

## Owner And Status Matrix

| Surface | Owner | Current status | Required Phase6 closure |
| --- | --- | --- | --- |
| Root/package `AGENTS.md` | repository and package maintainers | Kernel-P-Phase6 route authority | MIG01 |
| Make authentication targets | repository build | canonical `auth-*` targets plus legacy aliases | MIG01 |
| Pytest authentication markers | repository testing | capability-based auth tiers | MIG01 |
| GitHub Actions | repository CI | Linux portable/default coverage only | Q06, OPS01, T01 |
| Legacy P6K assets | repository governance | historical and explicit opt-in only | MIG01 |
| Legacy P4.5 authenticity substrate | `zephyr-ingest` testing | compatibility paths behind current auth tiers | C01, Q05, Q06, MATRIX-CLOSE |
| Generated/temp outputs | invoking test or validation owner | ignored non-source state | MIG01 |
| External corpus imports | DATA01 | unregistered local imports quarantined | DATA01 |

## Capability Coverage Map

Retained tests are mapped to current capability rather than counted by historical gate name:

| Capability | Current test surface | Evidence tier | Next closure |
| --- | --- | --- | --- |
| Phase1 local runtime spine | `test_phase1_runtime_spine_integration.py` | portable representative runtime | R01, R02 |
| Phase2 UNS representative runtime | `test_phase2_uns_representative_runtime.py` | portable representative runtime | Q01-Q04, R01, R02 |
| Phase3 IT representative runtime | `test_phase3_it_representative_runtime.py` | portable representative runtime | Q05, R01, R02 |
| Phase4 ingest/delivery | focused `test_p4*` and `test_p4a*` suites | portable local/operator runtime | Q05, Q06, R01, R02 |
| Phase5 document intelligence | `test_p5_document_intelligence_representative_runtime.py` | portable candidate/evidence runtime | Q01-Q04, R01 |
| Retained connector contracts | current source/destination focused suites | portable contract/bounded behavior | C01, Q05, Q06, MATRIX-CLOSE |

This map records present test ownership. It does not prove quality thresholds, connector
authenticity, live-service behavior, public API, security enforcement, or production readiness.

HF01 adds a 37-entry historical-file disposition matrix. HF02 adds a frozen 90-entry test-node
matrix, HF03 corrects its semantics so only exact promoted guards count as current, HF04 includes
test methods declared inside top-level classes, and HF05 hardens route relationship semantics:

```yaml
historical_test_nodes: 90
node_dispositions:
  historical_diagnostic_only: 83
  promoted_current_guard: 7
```

Promoted nodes map to exact current `path::test_name` replacements in
`test_kernel_p_repository_boundary_guards.py`. Validation requires each replacement node to exist
and forbids replacement links back into historical audit files. All other nodes are explicitly
historical diagnostics with no replacement-node claim. The current guards cover flow-adapter
boundaries, lazy IT imports, test-helper isolation, lean CI installation, active-doc hygiene,
neutral spec examples, and pytest cleanup ownership. Benchmark path configuration remains an
opt-in historical audit behavior.

## Test Discovery Policy

Historical audit suites are report generators with long-running repository scans. They are not
part of default capability testing:

```text
default pytest discovery
  -> excludes test_p6k_* and test_p45_closeout_audit.py

explicit historical inspection
  -> pytest --include-legacy-audits ...

retained current repository guards
  -> test_kernel_p_repository_boundary_guards.py
```

Replay observations during MIG01:

- the first 12 P6K audit files completed with 26 passing tests in 100.76 seconds;
- larger combined batches exceeded bounded 180/240/300-second review windows;
- explicit opt-in collection found 97 historical tests across 37 P6K test files;
- default all-package collection found zero P6K audit node IDs and zero P4.5 closeout-audit node
  IDs.

These observations justify historical/opt-in classification. They are not a full historical suite
PASS and are not runtime evidence.

An explicitly named historical file can still be run directly; naming the file is itself an
explicit operator action. Ordinary repository discovery excludes it. Current-named compatibility
tests that read historical serialized fixtures and the seven promoted repository guards remain in
ordinary discovery. They are separately classified by the HF05 content-reference and
node-disposition inventories.

## Fixture And Golden Lifecycle

`packages/uns-stream/src/uns_stream/tests/fixtures/example-docs/` is an ignored local corpus. Only
its README is source-controlled. Its current imported files have no complete source/license/version
registry and therefore:

- cannot be required by default CI;
- cannot establish parser or model quality;
- cannot be promoted to a golden corpus;
- cannot have generated reports written beside source fixtures.

DATA01 owns registration of any retained corpus. A tracked corpus must record source URL, license,
revision, split, file hashes, owner, update policy, and redistribution boundary. Generated outputs
must use isolated output directories and remain non-source unless an authorized gate promotes a
small deterministic golden with provenance.

## CI And Generated Output Boundary

Current GitHub Actions remains Linux portable evidence only. The existing CI path invokes
`make check`, which now includes `check-mig01-inventory`; route/content classification drift can no
longer pass ordinary static validation while only failing an optional offline target. MIG01 does
not add Windows, GPU, external-model, live-service, scheduled benchmark, or release-candidate
workflows. Those remain Q06/OPS01/T01 work.

The following local outputs are explicitly non-source state:

- `.codex_tmp_*/`
- `.pytest_tmp_artifacts_*/`
- `.idea/`
- `validation/**/_roundtrip_check/`

Ignoring these paths prevents workspace residue from being interpreted as accepted evidence. It
does not provide cleanup, artifact retention, or CI publication policy; T01/OPS gates own those
operational requirements.

## Verification

```yaml
mig01_and_retained_auth_tests:
  result: PASS
  passed: 22

hf01_focused_tests:
  result: PASS
  passed: 34
  skipped: 5

hf02_focused_tests:
  result: PASS
  passed: 24

hf02_test_observation:
  status: resolved_transient_windows_process_start_race
  affected_test: test_worker_timeout_terminates_nested_process_before_it_can_continue
  exact_rerun: PASS
  subsequent_full_rerun: PASS

hf03_focused_tests:
  result: PASS
  passed: 29

hf04_focused_tests:
  result: PASS
  passed: 28
  route_relationship_bypass_cases: PASS
  class_method_node_collection: PASS
  historical_benchmark_test_only_helper_removed: PASS

hf05_focused_tests:
  result: PASS
  passed: 28
  positive_route_relationship_cases: 12
  negated_or_compatibility_cases: 6
  existing_reference_classification_counts_preserved: PASS

hf06_route_semantics:
  result: PASS
  positive_route_relationship_cases: 16
  negated_or_compatibility_cases: 10
  semicolon_subject_rebinding_rejected: PASS
  generic_for_compatibility_use_preserved: PASS

hf07_direct_route_semantics:
  result: PASS
  positive_route_relationship_cases: 20
  negated_or_compatibility_cases: 14
  direct_is_as_to_assignments: PASS
  compatibility_qualifiers_preserved: PASS

hf08_clause_bound_route_semantics:
  result: PASS
  mixed_claim_and_compatibility_cases: 7
  neighboring_clause_masking_rejected: PASS
  preceding_negated_action_masking_rejected: PASS
  unrelated_same_clause_qualifier_masking_rejected: PASS
  pure_negation_and_compatibility_preserved: PASS

hf09_predicate_bound_negation:
  result: PASS
  coordinated_affirmative_route_cases: 12
  exact_action_negation_binding: PASS
  copula_predicate_negation_binding: PASS
  reverse_assignment_negation_binding: PASS
  pure_negation_and_compatibility_preserved: PASS

hf10_subject_and_assignment_semantics:
  result: PASS
  explicit_current_subject_rebinding_cases: 4
  direct_assignment_cases: 8
  negated_assignment_cases: 5
  compatibility_assignment_cases: 4
  reverse_transition_cases: 3
  current_subject_binding_preserved: PASS
  assignment_negation_binding_preserved: PASS

hf11_use_assignment_conjugation:
  result: PASS
  affirmative_alias_and_inflection_cases: 6
  negated_alias_and_inflection_cases: 9
  legacy_namespaces:
    - P4.5
    - P6K
    - P45
  compatibility_negation_preserved: PASS

hf12_perfect_action_negation:
  result: PASS
  perfect_use_negation_alias_cases: 18
  shared_action_family_negation_cases: 8
  affirmative_perfect_assignment_cases: 8
  mixed_negated_then_affirmative_cases: 3
  perfect_negation_contractions: PASS
  reverse_assignment_prefix_negation: PASS
  later_affirmative_predicate_binding: PASS

hf13_reverse_assignment_predicate_binding:
  result: PASS
  coordinator_rebound_affirmative_cases: 27
  current_predicate_negation_cases: 6
  legacy_namespaces:
    - P4.5
    - P6K
    - P45
  explicit_comma_subject_rebinding: PASS
  later_set_assign_fail_closed: PASS
  current_predicate_negation_preserved: PASS

hf14_and_predicate_vs_noun_coordination:
  result: PASS
  noun_coordination_negation_cases: 18
  explicit_and_rebinding_affirmative_cases: 12
  rebound_current_predicate_negation_cases: 6
  legacy_namespaces:
    - P4.5
    - P6K
    - P45
  noun_modifier_coordination_preserved: PASS
  explicit_and_predicate_rebinding_preserved: PASS
  bounded_reverse_assignment_modifiers: PASS

hf15_bounded_predicate_prelude:
  result: PASS
  focused_mig_and_boundary_tests_passed: 195
  affirmative_rebinding_cases: 30
  rebound_current_predicate_negation_cases: 21
  legacy_namespaces:
    - P4.5
    - P6K
    - P45
  subject_following_temporal_adverbs: PASS
  affirmative_perfect_modal_auxiliaries: PASS
  predicate_local_negation_preserved: PASS
  temporal_yet_vs_contrastive_yet: PASS
  noun_modifier_coordination_preserved: PASS

hf16_bounded_auxiliary_chain:
  result: PASS
  focused_mig_and_boundary_tests_passed: 225
  auxiliary_chain_max_components: 2
  affirmative_rebinding_cases: 45
  rebound_current_predicate_negation_cases: 36
  legacy_namespaces:
    - P4.5
    - P6K
    - P45
  modal_plus_perfect_rebinding: PASS
  may_might_shall_vocabulary: PASS
  modal_negation_binding: PASS
  noun_modifier_coordination_preserved: PASS

hf17_contracted_subject_and_predicate_aware_yet:
  result: PASS
  focused_mig_and_boundary_tests_passed: 255
  contracted_subject_affirmative_cases: 15
  modal_perfect_temporal_yet_negation_cases: 12
  contrastive_yet_contracted_subject_cases: 3
  legacy_namespaces:
    - P4.5
    - P6K
    - P45
  positive_it_we_modal_contractions: PASS
  temporal_yet_preserves_predicate_negation: PASS
  contrastive_yet_explicit_subject_boundary: PASS
  auxiliary_chain_bound_preserved: PASS

hf18_contextual_implicit_yet_and_contracted_negation:
  result: PASS
  focused_mig_and_boundary_tests_passed: 276
  shared_subject_contrastive_yet_cases: 9
  contracted_subject_bare_not_cases: 12
  legacy_namespaces:
    - P4.5
    - P6K
    - P45
  implicit_yet_requires_preceding_predicate_action: PASS
  temporal_yet_remains_in_current_predicate: PASS
  contracted_subject_bare_not_binding: PASS
  bounded_auxiliary_chain_preserved: PASS

classifier_boundary_refactor:
  result: PASS
  focused_mig_and_boundary_tests_passed: 290
  authority_source: kernel_p_route_declaration_v1
  current_route: Kernel-P-Phase6
  disposition_ledger_identity:
    - path
    - namespaces
    - status
    - complete_normalized_content_sha256
  natural_language_scanner: diagnostic_only
  malformed_declaration: blocking_debt
  duplicate_declaration: blocking_debt
  legacy_current_route_declaration: blocking_debt
  unknown_disposition: blocking_debt
  structured_disposition_matches_path_owned_disposition: PASS
  unclassified_path_self_authorization: REJECTED
  prose_variant_status_influence: NONE

classifier_boundary_refactor_hf01:
  result: PASS
  focused_mig_and_boundary_tests_passed: 294
  declaration_discovery_requires_legacy_token: false
  route_declaration_count: 1
  route_declaration_path: docs/Idel_kernel/03/P6-MIG01.md
  route_declaration_current_route: Kernel-P-Phase6
  route_declaration_legacy_reference_disposition: route_governance
  marker_only_authority_discovered: PASS
  marker_only_rogue_declaration: blocking_debt
  missing_declaration: REJECTED
  duplicate_declaration: REJECTED
  helper_recursive_digest_normalization_path_scoped: PASS
  record_recursive_digest_normalization_path_scoped: PASS
  ordinary_file_recursive_digest_bypass: REJECTED

classifier_boundary_refactor_hf02:
  result: PASS
  focused_mig_and_boundary_tests_passed: 304
  declaration_scan_scope: all_source_truth_files
  declaration_scan_uses_legacy_text_suffix_allowlist: false
  extensionless_declaration_bypass: REJECTED
  dotfile_declaration_bypass: REJECTED
  html_xml_declaration_bypass: REJECTED
  malformed_extensionless_declaration: blocking_error
  recorded_inventory_digest_expected_occurrences: 2
  recorded_inventory_digest_count_validated: PASS
  recorded_inventory_digest_values_validated: PASS
  tampered_recorded_inventory_digest: REJECTED

classifier_boundary_refactor_hf03:
  result: PASS
  focused_mig_and_boundary_tests_passed: 309
  git_source_truth_transport: nul_delimited_utf8
  tracked_unicode_path_preserved: PASS
  untracked_unicode_path_preserved: PASS
  current_repository_unicode_paths_scanned:
    - docs/商业模式.md
    - 项目执行记录（Zephyr）.md
  utf8_bom_declaration_counted: PASS
  utf16_declaration_candidate: REJECTED
  utf16_le_declaration_candidate: REJECTED
  utf16_be_declaration_candidate: REJECTED
  utf32_declaration_candidate: REJECTED
  declaration_text_encoding: utf8_or_utf8_bom_only

classifier_boundary_refactor_hf04:
  result: PASS
  focused_mig_and_boundary_tests_passed: 315
  exact_git_path_validation_separate_from_legacy_normalization: PASS
  leading_whitespace_git_path_preserved: PASS
  leading_whitespace_declaration_bypass: REJECTED
  source_truth_path_empty: REJECTED
  source_truth_path_absolute: REJECTED
  source_truth_path_nul: REJECTED
  source_truth_path_parent_traversal: REJECTED
  legacy_path_normalization_changed: false

classifier_boundary_refactor_hf05:
  result: PASS
  focused_mig_and_boundary_tests_passed: 324
  focused_mig_and_boundary_tests_skipped: 2
  windows_drive_absolute_path: REJECTED
  windows_drive_relative_path: REJECTED
  windows_rooted_path: REJECTED
  windows_unc_path: REJECTED
  windows_backslash_parent_traversal: REJECTED
  repository_external_file_read: REJECTED
  source_truth_file_symlink_policy: reject
  source_truth_parent_symlink_escape: REJECTED
  portable_symlink_tests_present: 2
  local_windows_symlink_tests: SKIPPED_PRIVILEGE_UNAVAILABLE
  declaration_and_content_scanners_share_containment: PASS
  leading_whitespace_git_path_preserved: PASS
  legacy_path_normalization_changed: false

inventory_cli:
  result: PASS
  legacy_paths: 483
  legacy_path_blocking_debt: 0
  legacy_reference_paths: 742
  legacy_reference_inventory_sha256: 8b42400f9289f8a4ade19dfbc46b4643c2a10eab3cebd0ef8569337c701dbaf2
  legacy_reference_status_counts:
    route_governance: 19
    historical_dependency: 524
    compatibility_dependency: 199
    blocking_debt: 0
  route_declaration_count: 1
  route_declaration_path: docs/Idel_kernel/03/P6-MIG01.md
  route_declaration_current_route: Kernel-P-Phase6
  route_declaration_legacy_reference_disposition: route_governance
  recorded_legacy_reference_inventory_sha256_count: 2
  recorded_legacy_reference_inventory_sha256_matches: true
  historical_test_dispositions: 37
  historical_test_nodes: 90
  historical_test_node_set_sha256: 496e6c5ace45a60ccb2c0f11244be5a097b4fb6ab146647ceac9ec5cf1cabc17
  historical_test_node_status_counts:
    historical_diagnostic_only: 83
    promoted_current_guard: 7
  runtime_evidence_claimed: false

default_legacy_audit_discovery:
  result: PASS
  p6k_nodes: 0
  p45_closeout_audit_nodes: 0

explicit_legacy_audit_collection:
  result: PASS
  files: 37
  tests: 97

make_check:
  result: PASS
  ruff_format_files: 892
  ruff_errors: 0
  pyright_errors: 0
  mypy_source_files: 893
  mypy_errors: 0
  inventory_check: PASS

make_test:
  result: PASS
  passed: 8058
  skipped: 19
  duration_seconds: 325.71

make_test_hf04_initial_attempt:
  result: RETRIED_AFTER_TRANSIENT_WINDOWS_TIMING_FAILURE
  passed: 8048
  skipped: 17
  failed_node: packages/uns-stream/src/uns_stream/tests/test_p5_mineru_candidate.py::test_worker_launch_timeout_settles_and_reaps_before_reraise
  isolated_rerun: PASS
  complete_rerun: PASS
  hf04_files_involved: false

make_offline_proof:
  result: PASS
  tool_compile: PASS
  inventory_check: PASS

make_tidy:
  result: PASS
  formatted_files_changed: 0
  ruff_fixes: 0

pre_commit_all_files:
  result: PASS
  hooks:
    - added_large_files
    - toml
    - yaml
    - json
    - end_of_files
    - trailing_whitespace
    - ruff
    - ruff_format
```

These implementation-gate results were independently source-reviewed through HF05. MIG01 acceptance
is anchored to implementation commit `1d1b214359605a4de4d24287d4d168a80bca9943`; the record does
not claim acceptance for the still-pending Phase6 entry record.

## Acceptance Matrix

| Requirement | Result |
| --- | --- |
| Kernel-P namespace is authoritative | PASS |
| Root and package AGENTS status reconciled | PASS |
| Make targets have current capability names | PASS |
| Pytest markers have current capability names | PASS |
| CI ownership and current Linux-only boundary recorded | PASS |
| Every tracked P6K/P4.5 asset classified | PASS |
| Every current-source legacy content reference classified | PASS |
| Legacy reference identity includes matched content and classification | PASS |
| Structured route declaration is closed and typed | PASS |
| Structured route declaration is discovered without legacy tokens | PASS |
| Exactly one fixed-path route declaration is enforced | PASS |
| Route declaration discovery scans all source-truth file types | PASS |
| Git Unicode source-truth paths remain addressable | PASS |
| Exact Git path whitespace is preserved for declaration scanning | PASS |
| Cross-platform absolute and parent-traversal paths are rejected | PASS |
| Source-truth file reads remain contained by repository root | PASS |
| Source-truth symlink files are rejected | PASS |
| UTF-8 BOM declarations participate in uniqueness checks | PASS |
| Null-interleaved declaration encodings fail closed | PASS |
| Invalid or legacy-current-route declarations fail closed | PASS |
| Recursive digest normalization is limited to authority-owned paths | PASS |
| Normalized record digest count and values are independently validated | PASS |
| Natural-language route scanner is diagnostic-only | PASS |
| Prose variants cannot change reviewed disposition | PASS |
| Historical benchmark behavior remains diagnostic-only | PASS |
| Tracked, staged, and untracked non-ignored source paths inspected | PASS |
| Historical P6K tests have per-file dispositions | PASS |
| Historical P6K tests have per-node dispositions | PASS |
| Still-current historical guards promoted into default tests | PASS |
| Current behavior dispositions reference existing replacement tests | PASS |
| Current-named legacy contract tests classified as compatibility | PASS |
| Inventory fails closed on legacy path drift | PASS |
| Inventory validation runs under `make check` | PASS |
| Retained tests mapped to current capabilities | PASS |
| Historical audits excluded from default discovery | PASS |
| Historical audits remain explicitly inspectable | PASS |
| Fixture/golden lifecycle recorded | PASS |
| Generated-output lifecycle recorded | PASS |
| Validation reports treated as runtime evidence | FAIL_BY_DESIGN |
| Runtime behavior changed | NO |
| MIG01 accepted | PASS |

## Nonclaims

- No historical P6K report is current runtime evidence.
- No P4.5 route exists.
- No legacy authenticity path is accepted as complete connector authenticity.
- No unregistered fixture corpus is quality authority.
- No Windows/GPU/live-service CI matrix is complete.
- No DATA01 corpus registry or benchmark authority is complete.
- No public API, security runtime, production readiness, or Kernel-P-Phase6 completion is claimed.

## Next Boundary

With classifier-boundary-refactor-HF05 source-reviewed and MIG01 accepted:

1. enter `Kernel-P-Phase6-DATA01` for corpus acquisition and truth governance;
2. continue non-runtime `P6-C01` inventory work if separately authorized;
3. enter `P6-G04A` only after DATA01 defines corpus identity and acquisition discipline;
4. leave Q06/OPS01/T01 responsible for CI environment, installation, and release-tier expansion.
