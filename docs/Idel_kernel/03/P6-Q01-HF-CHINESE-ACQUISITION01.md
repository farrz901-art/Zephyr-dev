---
goal_id: Kernel-P-Phase6-P6-Q01-HF-CHINESE-ACQUISITION01
phase: Kernel-P-Phase6
name: Hugging Face Chinese OCRFlux Controlled Acquisition
mode: Implementation_Gate
status: accepted
baseline_sha: 663497d7fb932c08b9d793cb9a8c4c01f12afb71
accepted_sha: e1aefd5cc1bbb30cec1f8883060a5a068cbd60fc
record_only: false
---

# Scope

This gate materially acquires the accepted public Hugging Face Chinese OCR source into an external
quarantine plane. It binds `ChatDOC/OCRFlux-bench-single` to immutable revision
`2ef2080038c7ce9696e34d2b59a7e81c3eb0c600`, rechecks the live Hugging Face terms boundary before
repository access, validates the exact four-file remote inventory, verifies all local bytes, safely
extracts the PDF archive, and proves the 2,000 JSONL rows map one-to-one to 2,000 local PDFs.

This gate does not assign benchmark roles, create or access a sealed holdout, authorize the Chinese
slice, execute an OCR provider, qualify OCR quality, grant redistribution or commercial-product
rights, or amend the independent private Chinese authority-source policy.

# Accepted Inputs

- source selection evidence:
  `c65a6b5b04c9d6cbedf48c1b5115552435b0f2896861b6a9082b9a464a850bd7`;
- terms/source-policy reconciliation evidence:
  `30a2eb359f04ad284fa9df657c826e43e23b248ba2edfb6f99a2159622087445`;
- repository id: `ChatDOC/OCRFlux-bench-single`;
- immutable revision: `2ef2080038c7ce9696e34d2b59a7e81c3eb0c600`;
- external-root control: `ZEPHYR_P6_Q01_HF_CHINESE_QUARANTINE_ROOT`.

The external root is mandatory and must resolve outside the repository. The public-HF corpus is not
materialized into the private Chinese corpus root. Corpus bytes, PDF names, ground truth, absolute
paths, cache state, and credentials are absent from the checked-in receipt.

# Implementation

`kernel_p_phase6_hf_chinese_acquisition.py` provides a closed production entrypoint, an explicit
test seam, a fixed-revision Hub inventory observer, a bounded live-terms recheck, resumable parallel
range transfer for the LFS archive, strict local byte verification, transaction-marker recovery,
safe TAR validation, one-to-one JSONL/PDF mapping, atomic materialization, and an offline verifier.

Archive handling rejects traversal, absolute or Windows-like paths, links, special files,
duplicates, unreferenced files, missing files, oversized members, excessive expansion, and changed
bytes. Extraction uses one complete validation pass followed by one sequential extraction pass;
the verified archive remains in the external cache so an interrupted extraction does not repeat the
network transfer. Only a matching gate/repository/revision transaction marker permits stale staging
recovery.

The checked-in receipt is strict JSON with its own semantic seal and file seal. It binds the remote
inventory, source-selection and terms-policy evidence, live terms hashes, archive hash and counts,
dataset-card and JSONL hashes, aggregate PDF manifest hash, source statement, and authority
nonclaims. The offline verifier binds every materialized PDF to the external manifest and confirms
the local receipt has the same trusted authority identity as the repository receipt. For a fresh
acquisition, only the canonical `observed_at_utc` run observation and its consequent receipt seal
may differ.

# Real Runtime Evidence

The controlled acquisition completed on 2026-09-17 with these observed facts:

| Fact | Result |
| --- | --- |
| remote repository revision | `2ef2080038c7ce9696e34d2b59a7e81c3eb0c600` |
| archive bytes | `655152927` |
| archive SHA-256 | `4cd5b1815cc59c69a64038c7dde7bef418f60e00c4b6e512c9b0dd445f28c95f` |
| archive members | `2001` |
| archive PDF bytes | `680646141` |
| JSONL rows / PDFs | `2000 / 2000` |
| Chinese-labelled rows | `1000` |
| candidate source groups | `853` |
| materialized corpus bytes | `686563873` |
| PDF asset manifest SHA-256 | `4d1283a32289df710a5fad20dd07b83a8be708bbccf32462d8dc0effcf1b9c6c` |
| acquisition evidence SHA-256 | `54b58a6145e71cea71eb2becd899c4526636c808ebba70aa211a7a2f7e684f7a` |

An independent no-network verification rehashed the 2,000 materialized PDFs and confirmed that the
external acquisition receipt equals the checked-in hash-only receipt. The dataset-card statement
`sampled_from_private_document_datasets` remains preserved as a source limitation.

# Recovery Finding

The initial Hub large-file path stalled before receiving archive bytes. A bounded range probe proved
the pinned CDN object was reachable. The implementation therefore retains Hub API revision and
inventory identity while using verified parallel HTTP ranges for the LFS archive. A later interrupted
extraction exposed random seeking in compressed TAR; the final implementation validates and extracts
with two linear passes and preserves the verified archive in external cache. Neither failed attempt
published a materialized corpus.

# HF01 Source Review Repair

Independent source review found that the first candidate trusted locally resealed corpus evidence,
reopened the archive between validation and extraction, and renamed staging before final offline
verification. HF01 closes those authority and transaction gaps without changing the selected
repository, revision, external corpus, checked-in receipt, or nonclaims.

Production verification now loads the file-sealed checked-in receipt and requires the complete local
dataset identity, including the aggregate PDF manifest hash, to match it. The extractor uses one open
archive identity across both passes, compares the validated and extracted member sequences, and
rehashes the archive after extraction. The offline verifier scans for links before reading evidence,
requires the JSONL and PDF-manifest identity sets to match exactly, and validates staging before the
atomic rename publishes `materialized/`. A failed prepublication verification removes staging and
cannot leave a formal materialized corpus.

Focused negative tests cover locally resealed PDF/manifest/receipt tampering, post-extraction archive
hash drift, duplicate manifest identities, unsafe materialized-root links where the host permits
creating them, and forced prepublication verification failure. The repaired candidate produced
`22 passed, 1 skipped`; the Chinese Q work-group produced `165 passed, 4 skipped`. The directory-link
test is skipped on Windows hosts without symlink privilege. A no-network verification of the real
external corpus again confirmed all 2,000 PDFs and the accepted archive/PDF-manifest hashes.

# HF02 Source Review Repair

HF01 re-review found two remaining trust-window gaps. The verifier compared only the local and
checked-in `dataset` objects, so locally resealed terms evidence could pass, and it reused the file
tree captured before hashing all PDFs, so a file introduced during verification was absent from the
final exact-set decision.

HF02 requires the complete validated local acquisition receipt to equal the file-sealed checked-in
receipt. A fresh terms observation or any other receipt change therefore creates a new acquisition
candidate requiring review rather than silently inheriting this accepted evidence. File-tree scans
now produce stable relative-path/device/inode/size/mtime/ctime snapshots both before and after all
content verification. Both snapshots must be identical and must equal the expected materialized
file set before staging can be published.

Negative evidence now covers a jointly resealed terms observation and receipt, a file introduced
during verification, and a real Windows directory junction. The repaired focused suite produced
`25 passed, 1 skipped`; the remaining skip is the separate directory-symlink test on a Windows host
without symlink privilege, while the no-privilege junction path executed and passed. The real
external 2,000-PDF corpus also passed complete receipt and dual-snapshot verification.

# HF03 Source Review Repair

HF02 re-review proved that complete receipt equality made the production acquisition entrypoint
non-reproducible on a fresh runtime root: `observed_at_utc` is generated for each live terms check,
so an otherwise identical reconstruction could never equal the historical checked-in receipt.

HF03 defines the trusted acquisition identity explicitly. Dataset and corpus hashes, remote/source
identity, terms-document hashes, terms semantic status, source-policy/input bindings, authority
effect, nonclaims, schema, gate, and decision remain immutable and must match the checked-in
receipt. The strictly formatted UTC `observed_at_utc` field is run provenance rather than authority
identity; the receipt seal may consequently differ only as a result of that fresh observation.
Malformed timestamps and any terms-content hash or policy change remain fail-closed.

A deterministic fresh-root test materializes the same fixed corpus at two distinct observation
times and proves the second production-shaped acquisition succeeds with identical authority
identity and a new run receipt. Existing jointly resealed terms/hash and corpus tamper tests remain
negative.

# HF04 Canonical Observation Timestamp Repair

Independent HF03 source review found that Python's permissive `strptime` parsing accepted
noncanonical timestamp spellings even though the receipt contract requires fixed-width UTC seconds.
HF04 adds an exact `YYYY-MM-DDTHH:MM:SSZ` lexical boundary before calendar validation. Lowercase
`z`, missing zero padding, numeric offsets, fractional seconds, and impossible calendar dates now
fail closed even when the local terms evidence and receipt are jointly resealed.

The authority/runtime-observation split introduced by HF03 is otherwise unchanged. A freshly
generated canonical observation time may differ from the checked-in authority receipt, while all
dataset, corpus, terms-document, source-policy, authority-effect, and nonclaim fields remain bound.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted source and terms controls loaded and hash-bound | PASS |
| live Hugging Face terms semantics rechecked before repository access | PASS |
| immutable repository revision and exact remote inventory | PASS |
| dataset card, JSONL, and archive local bytes verified | PASS |
| TAR traversal/link/special-file/expansion guards | PASS |
| 2,000 JSONL names map one-to-one to 2,000 archive PDFs | PASS |
| extracted PDF size/hash manifest generated | PASS |
| local acquisition authority identity bound to checked-in trusted receipt | PASS |
| fresh-root reconstruction permits only validated observation-time drift | PASS |
| observation timestamps use canonical UTC-second form and valid calendar dates | PASS |
| archive identity stable across validation and extraction | PASS |
| transaction recovery and atomic materialization | PASS |
| final verification completes before publication | PASS |
| materialized file identity and exact set stable across verification | PASS |
| offline corpus/evidence verification | PASS |
| repository receipt contains only bounded hash/count evidence | PASS |
| private Chinese source policy remains unchanged | PASS |
| roles, holdout, Chinese authority, provider execution, quality | NOT CLAIMED |

# Nonclaims

- legal opinion or per-asset rights clearance;
- original-document redistribution or commercial-product use;
- Chinese versus mixed-language classifier authority;
- evaluation-role membership or sealed-holdout custody;
- Chinese mandatory-slice authority;
- OCR provider execution, quality, threshold, or promotion;
- production readiness or Kernel-P-Phase6 completion.

# Next Boundary

After independent source review, enter
`Kernel-P-Phase6-P6-Q01-HF-CHINESE-ADAPTER-CLASSIFIER01`. That gate must define and validate the
ground-truth adapter, source-document grouping, and a ground-truth-derived Chinese/mixed classifier
before role authority or holdout custody is considered.
