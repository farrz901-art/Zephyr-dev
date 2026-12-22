---
goal_id: Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ACQUISITION01-HF03
phase: Kernel-P-Phase6
name: Historical Newspapers Promoted Root Identity Hardening
mode: Implementation_Gate
status: accepted
baseline_sha: c01a8e8ceb59db53ca2665a5fce046ee0cbdd84c
accepted_sha: 7087aaa49cd0c6ec94664a0ea0845c34435a0cf3
record_only: false
parent_gate: Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ACQUISITION01-HF02
---

# Scope

This gate replaces the blocked, unaccepted IMPACT CC0 acquisition draft with a
license-clear and operationally reachable OCR ground-truth source. It acquires
the selected full-resolution scan and PAGE-XML archives from the fixed Zenodo
record for Historical Newspapers Ground Truth v1, verifies their published MD5
identities and independently pinned SHA256 identities, validates all archive
members and TIF/PAGE-XML pairs, and promotes only the selected ground-truth
material into the external benchmark runtime plane.

It does not update the OCR corpus or slice authority registries, assign
calibration/candidate/holdout roles, freeze a degradation classifier, execute
an OCR provider, evaluate quality, or authorize a release claim.

# Source And License

The authoritative record is:

- title: `Historical Newspapers Ground Truth`
- record: `https://zenodo.org/records/2583866`
- DOI: `10.5281/zenodo.2583866`
- version: `v1`
- access: `open`
- license: `CC0-1.0` (`cc-zero` in the Zenodo API)
- creator: `Clemens Neudecker`

The record describes 50 digitized historical newspaper pages with
full-resolution TIF scans and PAGE-XML ground truth. No account, application,
case-by-case permission, or credential is needed to use the fixed HTTPS
download endpoints.

# Selected Assets

Only these upstream files are selected:

| File | Bytes | Published MD5 | Pinned SHA256 |
| --- | ---: | --- | --- |
| `img_full.zip` | 31,033,789 | `d2d9168cefcec0ca16c4582e06d8ef61` | `6742e74813aef9d9284cce48dcae1860e4c67b1deeeec3a3e4d7e24172f6a4ec` |
| `gt_page.zip` | 813,883 | `02598a36eb09d50ccb6276f87d81be6c` | `bdcc267a2839cd91419b68f69c6f460416999c604312c092a2ca109af476fed2` |

The following upstream files are deliberately excluded:

- `img_bin.zip`: derived binarized images are not needed for real scan
  authority.
- `ocr_bin.zip`: provider OCR output is forbidden as truth or selection
  evidence.
- `ocr_full.zip`: provider OCR output is forbidden as truth or selection
  evidence.

# Runtime Plane

Downloaded archives are quarantined at:

`D:\Zephyr_Runtime-P\benchmarks\quarantine\historical-newspapers-gt\1.0`

Verified selected material is promoted to:

`E:\Zephyr_Runtime\benchmarks\historical-newspapers-gt\1.0`

Corpus bytes and extracted ground truth remain outside the repository. The
repository stores only the source binding, acquisition code, tests, CLI, and
this gate record.

# Implementation

The source binding pins the record identity, CC0 license, exact selected
download endpoints, byte sizes, published MD5 values, independently observed
SHA256 values, archive limits, external paths, excluded upstream files,
candidate-only slices, and mandatory nonclaims.

The acquisition implementation:

- rejects duplicate/unknown source-binding keys and identity drift;
- rejects paths inside the repository or outside the bound D/E runtime paths;
- verifies every archive by size, MD5, and SHA256;
- rejects ZIP links, encryption, path traversal, duplicate/case-colliding
  paths, unsafe member counts, oversized members, excessive expansion, and
  wrong extensions;
- requires exactly 50 TIF files and 50 PAGE-XML files;
- rejects PAGE-XML DTD/entity declarations and malformed or empty truth;
- requires each `pc-<id>.xml` to reference exactly one `<id>.tif`;
- writes deterministic source, acquisition, exclusion, pairing, and complete
  file manifests;
- revalidates every promoted file and rejects unregistered output.

The CLI supports binding validation, pinned download, archive inspection,
promotion, and promoted-dataset verification.

# HF01 Integrity Hardening

Independent review found two integrity gaps in the initial implementation. An
archive was hashed and inspected before being closed and reopened for
extraction, so a path-level replacement between those phases could change the
promoted TIF bytes. Promoted verification also validated files against a
mutable local file/pairing-manifest chain rather than against the pinned source
archives, so coordinated corpus and manifest modification could be resealed
locally.

HF01 closes both gaps without changing the source-binding bytes or invalidating
the downstream adapter policy seal:

- each quarantine archive is opened once, hashed through that file descriptor,
  inspected as a ZIP through the same descriptor, and retained open through
  pair derivation and extraction;
- promoted verification reopens the two source archives, validates their
  binding-pinned size/MD5/SHA256 identities, derives the authoritative pair
  inventory from those verified handles, and compares every promoted TIF/XML
  file to its archive member hash;
- promoted verification requires the exact source-derived artifact inventory
  in addition to file-manifest registration, so adding a separately registered
  corpus path cannot widen the promoted dataset;
- a cross-platform replacement regression proves extraction retains the
  verified bytes whether the operating system blocks archive replacement or
  permits replacing the pathname while the original descriptor remains open;
- a coordinated TIF, pairing-manifest, and file-manifest tamper regression now
  fails against the verified archive bytes.

The checked-in source-binding SHA256 remains
`22a29000457f9f94166f9abec4ecc5c6807696a5145674eb6cb13b1bc15803b5`,
which still matches the dependent adapter/classifier policy. No adapter policy
re-seal or authority expansion is part of HF01.

# HF02 Promoted Path Containment Hardening

Independent HF01 review showed that Windows `rglob()` follows junctioned
directories. Replacing `images/` with a junction to an external directory that
contained byte-identical files therefore allowed promoted verification to
return `verified: true`, even though the corpus bytes no longer lived inside
the bound promoted tree.

HF02 closes that path-containment gap:

- promoted verification performs an explicit directory scan that does not
  trust recursive glob traversal and rejects every symlink, Windows junction,
  and non-regular filesystem entry before reading control or corpus files;
- every registered and archive-derived file is checked from the final file
  through each parent component back to the reviewed promoted root before it
  is hashed;
- broken links are rejected because link checks no longer depend on
  `Path.exists()`;
- focused tests cover portable directory symlinks where the operating system
  permits their creation and execute a dedicated Windows junction regression;
- the archive-rooted file-content proof, exact artifact inventory, source
  binding SHA, and adapter policy seal remain unchanged.

# HF03 Promoted Root Identity Hardening

Independent HF02 review showed that promoted verification resolved the caller
path before checking whether the promoted root itself was a symlink or Windows
junction. Replacing the entire bound promoted root with a junction therefore
discarded the link identity and allowed the external target tree to verify.

HF03 closes both variants of that root-level bypass:

- external runtime paths are converted to absolute lexical paths and every
  component is checked for symlink or junction identity before resolution;
- the caller-supplied path and the path pinned in the source binding are
  validated independently before their resolved identities are compared, so a
  caller cannot bypass a junctioned binding by passing its target directly;
- portable promoted-root symlink and Windows promoted-root junction tests cover
  both the bound path and direct-target call forms;
- archive identities, promoted bytes, source-binding SHA, adapter policy seal,
  authority boundaries, and all existing nonclaims remain unchanged.

# Real Acquisition And Promotion Evidence

The official Zenodo endpoints were successfully downloaded on 2026-07-31 into
the D-drive quarantine plane. Both downloaded files matched the published
Zenodo byte sizes and MD5 values. Two independent local SHA256 reads produced
the pinned SHA256 values in the source binding.

Read-only archive inspection found:

- `img_full.zip`: 50 regular flat `.tif` members;
- `gt_page.zip`: 50 regular flat `.xml` members;
- all PAGE-XML names and internal `imageFilename` references align with the
  corresponding TIF identifiers.

The tested acquisition implementation then promoted all 50 pairs to the bound
E-drive runtime path. Independent post-promotion verification reported:

- page count: `50`
- registered file count: `104`
- unregistered paths: `[]`
- verification: `true`
- `source_receipt.json` SHA256:
  `05ab1dddb3b55e766eaff099c80f81b16d443dc2208ac92ce185950f3bab3173`
- `acquisition_manifest.json` SHA256:
  `76497f7f5222c0e2c7661a5eaff0b1cb18348e2fe11cb4fcae4612a4eccaef68`
- `exclusion_manifest.json` SHA256:
  `d6628404694d97ba57eb25032feba3292948c18661667cc4aa5b07e2eb7b17f2`
- `pairing_manifest.json` SHA256:
  `286de77f3b07b17b77934ec9cb0fae350d92fdac9708d18093693b9b33a7a0a9`
- `file_manifest.json` SHA256:
  `f5326fee1842d96fecece207e10f4de7e2d25e971c1465945b2b2ffaeaeeffb0`

The focused suite remains hermetic. A separate `auth_local_real` test validates
these external assets only when
`ZEPHYR_P6_Q01_HISTORICAL_NEWSPAPERS_GT_ROOT` is explicitly set, so ordinary
CI does not depend on a developer-specific drive.

# Authority Boundary

This dataset is a real `scan` slice authority candidate. It may support a
future `degraded` slice only after a separate, provider-independent classifier
gate freezes positive degradation evidence and proves role counts.

This acquisition does not establish English, Chinese, mixed-language, clean,
receipt, handwriting, parser-quality, or layout-quality authority. German
historical print does not satisfy an English slice merely because it uses
Latin-derived script.

# Acceptance Matrix

| Check | Result |
| --- | --- |
| official fixed record and DOI | PASS |
| open CC0 license recorded | PASS |
| no application or credential required | PASS |
| selected HTTPS download chain operational | PASS |
| published MD5 and local SHA256 pinned | PASS |
| bounded real archives downloaded | PASS |
| 50 TIF and 50 PAGE-XML members observed | PASS |
| exact TIF/PAGE-XML pairing observed | PASS |
| promoted file manifest validates | PASS |
| unregistered output detector clean | PASS |
| verified archive handles retained through extraction | PASS |
| promoted corpus revalidated against pinned archives | PASS |
| coordinated corpus/manifest tamper rejected | PASS |
| adapter source-binding seal unchanged | PASS |
| promoted child symlink rejected | PASS_OR_PLATFORM_SKIP |
| promoted Windows junction rejected | PASS |
| promoted root symlink rejected | PASS_OR_PLATFORM_SKIP |
| promoted Windows root junction rejected | PASS |
| direct junction target cannot bypass bound-path validation | PASS |
| promoted non-regular path rejected | PASS |
| registered-file parent components checked | PASS |
| explicit real-runtime revalidation hook | PASS |
| OCR output archives excluded | PASS |
| external runtime plane enforced | PASS |
| provider execution absent | PASS |
| benchmark roles not assigned | PASS |
| slice authority not granted | PASS |
| corpus/slice authority registries unchanged | PASS |

# Nonclaims

- mandatory OCR slice coverage complete
- scan slice authority accepted
- degraded slice authority accepted
- English OCR authority
- Chinese OCR authority
- mixed-language OCR authority
- OCR provider quality
- OCR provider promotion
- sealed holdout evaluation
- parser or layout quality
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

After independent HF03 source review and successful real promotion
reverification, record acceptance may close this acquisition gate. A separate
`Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ADAPTER-CLASSIFIER01` gate
must then freeze document grouping, role assignment, reference-side slice
labels, holdout sealing, and positive per-role counts before any slice
authority registry update or provider threshold evaluation.
