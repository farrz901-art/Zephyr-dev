# P6K-UNS2-S0/S1 Module Runtime Boundary

## Why UNS2 Starts After WF2

WF2 already made workflow plans:

- versioned
- canonical
- hashable
- persistable
- loadable
- dry-run compilable

But WF2 did not make compiled workflows executable. `CompiledWorkflowPlanV1.executable` remains
`false`.

UNS2 starts after WF2 because Zephyr now has a stable planning and compile boundary, so the next
safe step is to define:

- module runtime boundary contracts
- module artifact references
- placement rules for linear module chains
- chunking strategy policy
- deferral policy for unstable enrichment/runtime families

UNS2-S0/S1 is still contract and diagnostic only.

## What UNS2-S0/S1 Adds

### ModuleRuntimeContractV1

`ModuleRuntimeContractV1` declares:

- module family
- accepted artifact kinds
- produced artifact kinds
- whether the module is currently implemented
- whether it is runtime-ready
- whether it is side-effect-free
- whether it requires model, network, external service, or credentials
- whether it is deterministic

This is a truthful boundary contract, not a runtime executor.

### ModuleRunInputV1 / Output / Context / Receipt

UNS2-S0/S1 adds:

- `ModuleArtifactRefV1`
- `ModuleRunContextV1`
- `ModuleRunInputV1`
- `ModuleRunOutputV1`
- `ModuleRunReceiptV1`

These define how future module runtime may describe inputs, outputs, and receipts without claiming
that runtime execution already exists.

### ModulePlacementRuleV1

`ModulePlacementRuleV1` declares how linear module chains may be arranged. It does not execute
anything. It only validates placement.

### ModulePlacementDiagnosticV1

`diagnose_module_placement_v1()` checks linear module sequences and returns deterministic
diagnostics:

- `ok`
- `errors`
- `warnings`
- `message`
- `severity`

Placement validation does not imply runtime execution works.

## Placement Rules

### Source Starts Lane

`source_file_loader` must be lane start.

### Destination Ends Lane

`destination_boundary` is a pseudo module that must be lane end.

### Partitioner Placement

`uns_partitioner` must:

- be after source when source is present
- be before chunk, enrichment, extract, staging, and destination boundary

### Chunker Placement

`chunker` must:

- be after partition or enrichment
- be before embedder, extract, stage, and destination boundary

### Embedder Placement

`embedder` must:

- be after partition, chunker, or enrichment
- be before extract, stage, and destination boundary

### Extract Placement

`extract` must:

- be after partition
- be after `chunker` if chunker is present
- be after `table_description` if that module is present
- be after `image_description` if that module is present
- be before destination boundary

### Enrichment Placement

Deferred enrichment modules must stay after partition:

- `ner`
- `generative_ocr`
- `image_description`
- `table_description`
- `table_to_html`

## Chunker First-Batch Strategies

Declared as first-batch allowed, but still not implemented in S0/S1:

- `by_title`
- `by_character`
- `by_page`

These are policy declarations only.

## Deferred Chunker Strategies

Deferred out of UNS2-S0/S1:

- `similarity`
- `contextual_chunker`
- `table_merging`

Reasons:

- similarity scoring contract is not yet defined
- contextual chunking depends on model/prompt/fallback design
- table merging depends on model/table semantics and belongs to a later table/enrichment phase

## Deferred Enrichment Modules

Deferred out of UNS2-S0/S1:

- `NER`
- `Generative OCR`
- `Image Description`
- `Table Description`
- `Table to HTML`

Why deferred:

- model and prompt design are not stable
- fallback policy is not stable
- quality bar is not stable
- cost/runtime governance is not stable

## Hidden Compensation Remains Forbidden

Destinations must not:

- chunk internally
- embed internally
- stage internally

This remains forbidden because hidden compensation is not auditable, not reproducible, and not
cacheable.

## What UNS2-S0/S1 Does Not Implement

UNS2-S0/S1 does not implement:

- workflow runtime
- executable compiled workflow plans
- chunker runtime
- embedder runtime
- vector stager runtime
- package stager runtime
- extract runtime
- enrichment runtime
- Docker OCR worker
- PaddleOCR Chinese production runtime
- destination compensation runtime

## Relationship to WF2

WF2 compile remains static:

- `CompiledWorkflowPlanV1.executable` is still `false`
- compile still means dry-run static validation plus deterministic artifact build
- compile still does not execute runtime

`contract_path_reachable != runtime_ready` remains true for UNS2 as well.

## Next Phase

Recommended next phase:

- `P6K-UNS2-S2`: rule-based chunker runtime v1

Later phases:

- deterministic local embedder and vector stager
- `ENRICH1`
- `OCR2`
