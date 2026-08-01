---
goal_id: Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ROLE-AUTHORITY-DECISION01-HF04
phase: Kernel-P-Phase6
name: Historical Newspapers Slice Authority Blocker Integration
mode: Implementation_Gate
status: accepted
baseline_sha: 78775ef18632f6a1b27ea1ffdc5f80609d0a61be
accepted_sha: 2078848bbd4f49b58ac3721607801bd4ad92fd25
record_only: false
parent_gate: Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ROLE-AUTHORITY-DECISION01-HF03
---

# Scope

This gate closes the Historical Newspapers role-authority and document-grouping
gap without inventing evidence. It binds the accepted CC0 acquisition and the
accepted PAGE-XML adapter evidence, records the absence of authoritative
document/work grouping in the accepted release, and prevents the 50 pages from
being promoted into calibration, candidate, or sealed-holdout roles.

This is a fail-closed authority decision. It is not a role assignment, scan
release authority, OCR provider run, quality result, or Phase6 completion gate.

# Source Reality

The accepted source remains the CC0 `Historical Newspapers Ground Truth v1`
record at `https://zenodo.org/records/2583866`. The accepted acquisition binds
only `img_full.zip` and `gt_page.zip`. Those assets provide 50 full-resolution
page images and corresponding PAGE-XML truth.

The accepted PAGE-XML metadata exposes editor/timestamp facts and image file,
height, and width attributes. It does not expose a trusted newspaper issue,
document, work, publication, or other leakage-safe grouping identity that can
separate related pages before role assignment.

# Official Metadata Investigation

The broader European Newspapers Project describes metadata and complete issue
material outside the accepted Zenodo asset pair. The PRImA repository access
path requires separate registration and carries separate use conditions. That
material is not part of the accepted CC0 source binding and is therefore not
silently imported or treated as authority by this gate.

The following are explicitly forbidden as substitute grouping evidence:

- page identifier hash buckets;
- PAGE-XML serialization or archive order;
- image filename sequence or image dimensions;
- OCR ground-truth text;
- provider output or provider errors.

# Decision Contract

The checked-in canonical decision registry binds:

- accepted source-binding SHA256;
- accepted adapter-policy SHA256;
- accepted adapter case-set and manifest SHA256 values;
- 50 unassigned cases and zero calibration/candidate/holdout cases;
- `page_level_random_split_allowed: false`;
- `release_slice_authority: blocked`;
- no trusted document-group field;
- no provider execution, persisted ground-truth content, or public artifact.

The decision permits only provider-independent scan-candidate diagnostics. A
release-authority role split requires either separately authorized
document/work grouping metadata or a replacement scan corpus with trustworthy
source grouping and role authority.

The grouping evidence is machine-derived from all 50 accepted PAGE-XML files.
It records a deterministic metadata-inventory SHA256, the exact reviewed
metadata element and Page attribute names, zero declared metadata keys, zero
metadata attribute fields, and zero grouping candidates. Every per-page input
to that seal includes the PAGE-XML SHA256 and its bounded field-shape inventory;
ground-truth text and metadata values are not persisted.

# Implementation Summary

The implementation adds a strict canonical-JSON validator and reconstruction
gate under `zephyr_ingest.testing`. It rejects duplicate keys, non-canonical
control files, symlink/junction controls, read-time mutation, source/policy hash
drift, adapter identity drift, any positive evaluation role, and invented
`document_group_id`, `issue_id`, or `work_id` fields.

HF01 reuses the adapter's complete manifest validator before accepting any
adapter facts. Claimed manifest or case-set SHA values no longer substitute for
exact manifest keys, case shapes, case ordering, recomputed seals, source
controls, policy binding, role state, or nonclaims.

HF01 also reconciles this decision with the checked-in OCR slice authority on
every role-decision build and load. The `scan` slice must remain
`blocked_pending_authority_data`, have no authorized datasets, remain in the
blocked-slice set, and Historical Newspapers must not appear in any authorized
dataset set. Any drift fails closed.

HF02 closes the dependency direction: the OCR slice authority closed-policy
validator now directly loads and validates this role-decision registry. It
binds decision seal
`4491b5dccfe848f51525ea201bae5c5bdeb5da4dfe2cc65854e387062eac3e5b`,
dataset identity, blocked role status, zero assigned cases, and the prohibition
on page-level random splitting. Missing, malformed, tampered, or semantically
drifted role-decision evidence causes `load_ocr_slice_authority_registry_v1()`
itself to fail.

The checked-in decision is sealed over all unsigned fields. Re-sealing a
modified payload cannot authorize page-level random splitting, positive role
counts, release authority, or removal of the replacement-evidence requirement,
because validation also compares the complete payload against the frozen
decision contract.

HF03 makes that direct consumer equivalent to the role-authority file loader
for canonical JSON bytes, so alternate whitespace or key ordering cannot bypass
the checked-in control-file discipline. It also binds the blocked Historical
Newspapers dataset to the already validated case-membership authority: neither
the authority identity nor any membership case may assign this dataset while
the role decision remains blocked.

The blocker is dataset-scoped rather than a permanent global scan lock. The
current checked-in scan policy remains blocked. Both dependency directions add
no Historical-specific rejection to a future replacement scan corpus after it
has been authorized by a separate slice-authority gate. This gate does not
authorize that replacement corpus or change the current scan closed policy.

HF04 narrows the proof language to this actual boundary. The replacement tests
exercise the Historical-specific validators in isolation; they do not bypass
or claim satisfaction of the checked-in OCR slice authority closed policy.

The CLI supports checked-in validation, reconstruction from the external
runtime source, and equality verification between persisted and reconstructed
evidence.

# Real Evidence

The accepted adapter evidence contains 50 deterministic page cases with:

- `evaluation_role: null` for every case;
- `assigned_case_count: 0`;
- `unassigned_case_count: 50`;
- `assignment_status: blocked_missing_document_group_identity`;
- no provider execution and no persisted truth text.

The real-source metadata inventory covers all 50 PAGE-XML files and seals to
`c89909566ea07020b5805435402bc99457b79f15c5a16617eeac57c54706dca9`.

The local-real verification path reruns the accepted adapter against the
explicit external Historical Newspapers runtime root and requires exact
equality with the checked-in fail-closed decision.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted acquisition binding preserved | PASS |
| accepted adapter policy/case/manifest binding preserved | PASS |
| document/work grouping absence recorded | PASS |
| page-level random split prohibited | PASS |
| calibration/candidate/holdout counts remain zero | PASS |
| invented grouping fields rejected | PASS |
| full adapter manifest shape and seals revalidated | PASS |
| PAGE-XML metadata inventory machine-derived | PASS |
| all 50 PAGE-XML files included in metadata seal | PASS |
| OCR scan slice remains blocked and unassigned | PASS |
| OCR slice authority directly consumes role decision | PASS |
| missing or tampered role decision blocks slice registry load | PASS |
| role-decision semantic seal is bound by slice authority | PASS |
| role-decision canonical bytes enforced by slice authority | PASS |
| Historical Newspapers membership assignment rejected | PASS |
| Historical blocker adds no independent replacement-corpus rejection | PASS |
| replacement scan corpus currently authorized | NOT_CLAIMED |
| resealed role overclaim rejected | PASS |
| replacement or separately authorized metadata required | PASS |
| provider execution absent | PASS |
| ground-truth content absent from control evidence | PASS |
| public artifact emission absent | PASS |
| scan release authority | BLOCKED |

# Nonclaims

- Historical Newspapers role authority is not claimed.
- Scan or degraded release-slice authority is not claimed.
- A sealed holdout is not authorized.
- OCR provider execution or provider quality is not claimed.
- Mandatory OCR slice coverage is not complete.
- Kernel-P-Phase6 completion and production readiness are not claimed.

# Next Boundary

Historical Newspapers may remain a bounded provider-independent diagnostic
corpus. The scan authority path must next select one of two explicit routes:

1. authorize and bind trustworthy document/work grouping metadata under its
   own license and acquisition gate; or
2. replace this role-authority dependency with a corpus that already provides
   trustworthy source groups and role membership authority.

Chinese authority source work may proceed independently, but final mandatory
slice reconciliation must continue to reject scan authority until this
grouping/role boundary is satisfied by one of those routes.
