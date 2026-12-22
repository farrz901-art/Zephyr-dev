# Kernel Old Source Ledger Index

This collection upgrades `docs/kernel-old` from broad current-state notes into a file-level source ledger. Current source files are the source of truth. Existing broad Markdown files are context only.

## Scope

- `packages/uns-stream/src/uns_stream`
- `packages/it-stream/src/it_stream`
- `packages/zephyr-ingest/src/zephyr_ingest`
- `packages/zephyr-core/src/zephyr_core`
- `packages/zephyr-vlm/src/zephyr_vlm`

Excluded: tests, validation, docs outside this collection, tools, temp/cache/generated artifacts, `.codex_*`, `.pytest_tmp_artifacts*`, `.venv`, `dist`, `.env*`.

## Source Counts

- scoped source files total: 327
- it-stream: 21
- uns-stream: 78
- zephyr-core: 140
- zephyr-ingest: 85
- zephyr-vlm: 3

## Required Files

- `00_LEDGER_INDEX.md`
- `01_INVENTORY_LOCK.md`
- `02_UNS_STREAM_FILE_LEDGER.md`
- `03_UNS_PARTITION_TYPE_LEDGER.md`
- `04_IT_STREAM_FILE_LEDGER.md`
- `05_ZEPHYR_INGEST_FILE_LEDGER.md`
- `06_ZEPHYR_INGEST_DESTINATION_LEDGER.md`
- `07_ZEPHYR_INGEST_RUNTIME_LEDGER.md`
- `08_ZEPHYR_CORE_FILE_LEDGER.md`
- `09_ZEPHYR_CORE_V2_CONTRACT_LEDGER.md`
- `10_ZEPHYR_VLM_FILE_LEDGER.md`
- `11_CROSS_PACKAGE_IMPORT_LEDGER.md`
- `12_IO_ARTIFACT_SIDE_EFFECT_LEDGER.md`
- `13_CURRENT_CAPABILITY_EVIDENCE_LEDGER.md`
- `14_UNKNOWNS_AND_UNPROVEN_CLAIMS.md`
- `15_SOURCE_LEDGER_SELF_AUDIT.md`

## QA Correction Note

`ZEPHYR-KERNEL-OLD-SOURCE-LEDGER-QA-CORRECTION1` corrected regex-only IO classifications, support labels, import-edge categories, v2 usage language, UNS partition precision, capability evidence, and unknown categories. No source code was changed.

## Ledger Discipline

- A module entry is not treated as capability readiness.
- A contract is not treated as runtime implementation by itself.
- An adapter/facade is not treated as broad API/product support.
- Unknowns remain marked as unknown or unproven.
