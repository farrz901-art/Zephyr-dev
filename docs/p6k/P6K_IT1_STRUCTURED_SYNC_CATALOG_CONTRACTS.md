# P6K-IT1 Structured Sync Catalog Contracts

## Phase summary

- phase: P6K-IT1
- baseline SHA: 3a4adec2bbe8cc2ff89fd9f27fd30d1facc0cbca
- task type: it-stream pure contract / validator / fixture / contract-test
- latest completed phase: P6K-ARCH7
- current route: P6K-IT1 -> P6K-IT2 / P6K-PLAT1

## Why IT1 follows ARCH7

ARCH7 recorded the UNS + IT dual-kernel route and made IT-stream a formal structured sync kernel
track. IT1 creates the first IT-stream structured sync contract boundary for catalog / discover /
stream schema. IT1 does not implement runtime.

## Files created/modified

- `packages/it-stream/src/it_stream/structured_sync_contracts.py`
- `packages/it-stream/src/it_stream/structured_sync_fixtures.py`
- `packages/it-stream/src/it_stream/__init__.py`
- `packages/it-stream/src/it_stream/tests/test_structured_sync_contracts.py`
- `packages/it-stream/src/it_stream/tests/test_structured_sync_fixtures.py`
- `docs/p6k/P6K_IT1_STRUCTURED_SYNC_CATALOG_CONTRACTS.md`
- `validation/p6k_it1_report.json`

## Contract summary

- `ItStreamFieldV1`: one structured stream field with supported primitive/object/array/null type
  metadata.
- `ItStreamSchemaV1`: schema version plus a non-empty unique field list and optional bounded JSON
  schema/metadata.
- `ItStreamV1`: stream id, name, schema, supported sync modes, optional primary key, cursor field,
  cursor kind, and source-defined flags.
- `ItCatalogV1`: connector-scoped stream catalog with unique stream ids.
- `ItDiscoverRequestV1`: discover request with connector ref and optional opaque shell refs.
- `ItDiscoverResultV1`: discover status plus catalog, warnings, and bounded errors.

## Boundary assertions

- no connector IO
- no source runtime
- no sync runtime
- no checkpoint runtime
- no destination runtime
- no partition
- no OCR/VLM/MODEL/GPU runtime
- no hidden embed
- no vector DB
- no PLAT/Web/account/auth/billing/tenant/commercial logic
- no Cloud/K8s/Helm
- no zephyr-core changed
- no uns-stream changed
- no zephyr-ingest changed
- no tools changed
- no dependency changed
- `uv.lock` unchanged

## Explicit future route

- P6K-IT2: read / record envelope / state checkpoint boundary
- P6K-IT3: sync batch / cursor / incremental state runtime
- P6K-IT5: structured_record -> text_documents / chunks projection boundary
- P6K-IT6: vector handoff gate, no hidden embed
- P6K-IT-QA1: must-not-partition / must-not-hidden-embed audit
- P6K-PLAT1 can follow after or alongside IT2 planning

## Validation commands run

- `git status --short`: PASS, with unrelated pre-existing dirty files present
- `git diff --stat`: PASS
- global `git diff --check`: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped IT1 diff check: PASS
- `make test-it`: PASS
- `make test-contracts`: PASS
- `make test-fixtures`: PASS
- `make check`: PASS

## Known local validation condition

Global `git diff --check` may fail due to known local dirty personal files:

- `docs/PHASE.md`
- `docs/archive/legacy-p0-p4/PHASE.md`
- `docs/archive/transcripts/3.md`

The scoped IT1 diff check must pass.
