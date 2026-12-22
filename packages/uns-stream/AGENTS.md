# AGENTS.md - uns-stream

This file narrows the repository constitution for `uns-stream`. Kernel-P route and gate status
remain owned by `docs/Idel_kernel`; do not duplicate phase history here.

## Package role

`uns-stream` owns document-native acquisition and non-structured document processing. It provides
bounded document execution to shared orchestration and is not the orchestration owner.

It owns:

- document source acquisition and selection semantics;
- partition/backend selection and adaptation;
- document normalization into Zephyr-owned typed outputs;
- UNS-local provenance and evidence;
- retryable versus non-retryable document-processing errors.

## Ownership boundary

`uns-stream` may depend on `zephyr-core` contracts and error vocabulary. It must not own cross-flow
orchestration, queue/worker lifecycle, platform-wide delivery semantics, structured protocol
checkpoint/resume semantics, or ingest runner policy.

Keep backend and provider quirks local. Do not export upstream-native types into `zephyr-core`, make
ingest depend on UNS internals, or hide orchestration inside service helpers. Stable outputs consumed
by ingest must remain backward compatible unless a task authorizes contract/version work.

## Preserved local input surface

The accepted bounded local representative path remains supported:

- one local `.txt`, `.md`, or `.markdown` file materialized as `LocalFileArtifactV1`;
- bounded local-folder acquisition for those extensions with deterministic ordering, explicit
  hidden-file and symlink policy, traversal containment, and configured limits;
- handoff through the local partition/PublicElement/provenance/chunk evidence path already proven
  by code and focused tests.

This local path is foundational input behavior, not an additional remote connector family. The
selected HTML bridge remains a bounded document-input path and is not a local-folder acquisition
claim.

## Current supported source surface

The supported non-enterprise source surface is this bounded set:

- `http_document_v1`
- `s3_document_v1`
- `git_document_v1`
- `google_drive_document_v1`
- `confluence_document_v1`

Support is limited to these proven subsets:

- `http_document_v1`: one explicit HTTP(S) document URL per task, bounded request headers,
  filename/MIME inference subset, and direct partition-path handoff.
- `s3_document_v1`: one explicit bucket/key object per task, optional version ID, bounded fetch, and
  direct partition-path handoff.
- `git_document_v1`: one explicit repository root, commit, and relative path per task, bounded blob
  fetch, resolved commit/blob provenance, and direct partition-path handoff.
- `google_drive_document_v1`: one explicit file per task, bounded export/download and export-MIME
  subsets, optional drive locator, and direct partition-path handoff.
- `confluence_document_v1`: one explicit site/page per task, optional requested page version,
  bounded page-body fetch, and direct partition-path handoff.

Across this surface:

- identity derives from stable document selection, never secrets, transient sessions, or
  inspect-only toggles;
- acquisition is snapshot-style and bounded to one selected document/blob/page unit per task;
- fetched content enters through Zephyr-owned document artifacts, not provider-native handles;
- provenance preserves stable locator/version/selection facts needed for inspection and replay;
- shared outputs are Zephyr-owned document metadata, partition results, and normalized elements,
  not source-native response envelopes.

## Authenticity and local semantics

An explicit authenticity/reality gate covers all five sources unless it explicitly narrows scope.
Baseline and later-added sources must meet the same standard. Where a source claims partition-path
support, authenticity evidence must combine real fetch evidence with the real partition entry path.

Keep these details source-local:

- HTTP request/redirect/auth/content-type shaping;
- object-store client/auth/listing/fetch/header adaptation;
- Git clone/fetch/path filtering and VCS-native blob handling;
- Google Drive OAuth/session, export mapping, drive scope, and request shaping;
- Confluence auth/session, page expansion, body mapping, and traversal;
- locator details such as URL, bucket/key/version, commit/blob/path, file/drive ID, export MIME,
  page ID/version, and body format.

## Deferred boundary

Current support does not include remote multi-document directory/folder/prefix/space discovery
beyond the explicitly proven local bounded path, long-lived sync or delta/webhook mirrors,
attachment/child-page
recursion, broad document-suite workflow state, timeline-native email/chat/ticket families,
additional source families, or enterprise-managed connectors.

Module presence, a mock, or a single helper fixture must not be promoted to parser quality,
provider-runtime, connector-family, or production support.

## Reading, change, and testing

Start with the exact service/source entrypoint, backend base, concrete adapter, normalization or
evidence helper, and direct tests. Expand only through real dependencies.

Preserve artifact semantics and public/operator/internal/evidence visibility. Keep source paths,
secrets, and raw backend/parser/provider evidence out of public outputs. Do not combine unrelated
backend, provider, source, and orchestration refactors.

Tests should focus on output contracts, deterministic behavior, public safety, provenance,
dependency/provider boundaries, and error semantics. Avoid broad golden churn and repetitive
invalid-input matrices when a small anti-drift test proves the boundary.
