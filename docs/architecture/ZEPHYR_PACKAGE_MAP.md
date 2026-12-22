# ZEPHYR Package Map

## Scope
ARCH1 defines package ownership and naming rules for the P6K local-kernel line. It is audit-first and does not move historical code or validation evidence.

## Package Ownership
- `packages/zephyr-core`: stable contracts, validators, canonical JSON/hash helpers, pure planning diagnostics, pure bridge/policy helpers, pure registries. No runtime IO, network clients, source execution, destination execution, OCR, model runtime, pipeline execution, or workflow runner runtime.
- `packages/uns-stream`: UNS transform/enrich runtime categories and focused runtimes such as `partitioning/`, `chunking/`, `embedding/`, `extraction/`, `tables/`, `images/`, `ner/`, `ocr/`, and `postprocess/`. No global orchestration or destination ownership.
- `packages/it-stream`: structured sync kernel, record/state/log runtime, discover/read/checkpoint/resume boundaries, and future structured-to-vector bridge entrypoints only through explicit bridge contracts.
- `packages/zephyr-ingest`: orchestration glue, source artifact runtime, destination runtime, local pipeline execution, controlled workflow runner, and source/plan/destination integration.
- `tools/`: audit tools, gate scripts, and maintenance utilities.
- `validation/`: compact reports and lightweight release evidence. Bulky examples belong under `validation/local_only/` when they are needed at all.
- `docs/`: architecture, phase, operator, and developer documentation.

## Transform And Enrich
`Transform` and `Enrich` are categories, not mega-modules.

- Transform category: `partition`, `embedder`
- Enrich category: `chunker`, `extract`, `table description`, `image description`, `table to HTML`, `NER`, `generative OCR`

Do not create `transform.py` or `enrich.py`. Future runtime modules should stay focused under category-specific directories.

## IT-Stream Vector Rule
Structured data must not jump directly from `it-stream` into a destination-side embed/write shortcut.

Required shape:
- `structured_record` or `structured_batch`
- explicit text projection or record-to-document mapping
- segmentation or chunking
- embedder
- `vector_stager`
- vector destination

Destinations must not secretly embed. `it-stream` must not call embedder runtime ad hoc outside an explicit bridge boundary.

## Naming Conventions
- Audit tools: `tools/p6k_<phase>_<name>_audit.py`
- Compact reports: `validation/p6k_<phase>_<name>_report.json`
- Phase docs: `docs/p6k/P6K_<PHASE>_<NAME>.md`
- Architecture docs: `docs/architecture/<TOPIC>.md`
- Contract tests: close to the contract-owning package
- Runtime tests: close to the runtime-owning package
- Cross-boundary integration tests: prefer `packages/zephyr-ingest/.../tests/`

Avoid ambiguous names such as `1.txt`, `phase.txt`, or opaque milestone filenames unless they are explicitly marked historical.

## Lifecycle Draft
- `tools/`: classify as `active_gate`, `active_audit`, `historical_phase_tool`, `local_only_candidate`, `archive_candidate`, or `unknown_needs_review`
- `validation/`: classify as `active_compact_report`, `release_evidence_candidate`, `local_only_candidate`, `archive_candidate`, or `unknown_needs_review`
- `docs/`: classify as `architecture_doc`, `phase_doc`, `operator_doc`, `developer_doc`, `transcript_or_scratch_candidate`, `archive_candidate`, or `unknown_needs_review`

ARCH1 records the classifications. It does not move or delete historical files.

## EPIC Placement Guide
- EPIC-A Architecture Hygiene: `docs/architecture/`, `docs/p6k/`, `tools/`
- EPIC-B Controlled Local Runtime: `packages/zephyr-ingest/src/zephyr_ingest/pipeline/`, `workflow/`
- EPIC-C Source Artifact System: `packages/zephyr-ingest/src/zephyr_ingest/sources/` plus core contracts
- EPIC-D UNS Partition / OCR / Element Normalization: `packages/uns-stream/src/uns_stream/partitioning/`
- EPIC-E Chunking System: `packages/uns-stream/src/uns_stream/chunking/`
- EPIC-F Embedding / Vector / Destination: UNS embedding/vector-stage runtime plus `packages/zephyr-ingest/src/zephyr_ingest/destinations/`
- EPIC-G Enrich: `packages/uns-stream/src/uns_stream/extraction/`, `tables/`, `images/`, `ner/`, `ocr/`, `postprocess/`
- EPIC-H IT-stream Sync Kernel: `packages/it-stream/src/it_stream/`
- EPIC-I Local Release / Observability / Operator Runtime: `packages/zephyr-ingest/src/zephyr_ingest/obs/` and adjacent operator surfaces
- EPIC-J Model Provider / AI Runtime Kernel: core provider contracts plus future runtime adapters outside `zephyr-core`
- EPIC-K Cloud Native / Kubernetes Runtime Kernel: future deployment/runtime package, not the current core local kernel

## External Reference Policy
External forks are optional, read-only comparison inputs for package naming, module grouping, test layout, and runtime-vs-contract vocabulary. Do not copy code, vendor code, add dependencies, or require those repositories for a passing ARCH1 audit.

## What ARCH1 Does Not Change
- no runtime behavior
- no dependency changes
- no `uv.lock` changes
- no mass file moves or renames
- no deletion of historical tools or evidence

## Follow-On Phases
- ARCH2: source/runtime ownership charter and package-boundary clarifications
- ARCH3: tools lifecycle index and archive policy
- ARCH4: root-file and scratch-document cleanup policy
- ARCH6: Codex task output and validation budget policy
