# Zephyr VLM File Ledger

Every tracked source/sentinel file under `zephyr_vlm`; current state only.

Ledgered files: 3

## `packages/zephyr-vlm/src/zephyr_vlm/__init__.py`

### 1. Path
`packages/zephyr-vlm/src/zephyr_vlm/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: PACKAGE_NAME; PACKAGE_STATUS; PACKAGE_PHASE; RUNTIME_AVAILABLE; WORKER_AVAILABLE; PROVIDER_ADAPTER_AVAILABLE; DEPENDENCIES_DECLARED; MODEL_DOWNLOAD_AVAILABLE; GPU_RUNTIME_AVAILABLE
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None observed from source.
- filesystem writes: None observed from source.
- network IO: None observed from source.
- database IO: None observed from source.
- queue IO: None observed from source.
- lock IO: None observed from source.
- subprocess calls: None observed from source.
- environment variables: None observed from source.
- import-time side effects: None observed from source.
- runtime side effects: Observed only if the listed entrypoints are executed; source scan does not execute them.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
inert_sentinel, vlm_not_current, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. VLM package state does not prove provider/model/download/GPU behavior.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-vlm/src/zephyr_vlm/__init__.py`
- symbols: PACKAGE_NAME; PACKAGE_STATUS; PACKAGE_PHASE; RUNTIME_AVAILABLE; WORKER_AVAILABLE; PROVIDER_ADAPTER_AVAILABLE; DEPENDENCIES_DECLARED; MODEL_DOWNLOAD_AVAILABLE; GPU_RUNTIME_AVAILABLE


## `packages/zephyr-vlm/src/zephyr_vlm/py.typed`

### 1. Path
`packages/zephyr-vlm/src/zephyr_vlm/py.typed`

### 2. Current factual role
PEP 561 type marker; no runtime symbols.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: None observed from source.
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None observed from source.
- filesystem writes: None observed from source.
- network IO: None observed from source.
- database IO: None observed from source.
- queue IO: None observed from source.
- lock IO: None observed from source.
- subprocess calls: None observed from source.
- environment variables: None observed from source.
- import-time side effects: None observed from source.
- runtime side effects: Observed only if the listed entrypoints are executed; source scan does not execute them.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
inert_sentinel, vlm_not_current, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. VLM package state does not prove provider/model/download/GPU behavior.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-vlm/src/zephyr_vlm/py.typed`
- symbols: None observed from source.


## `packages/zephyr-vlm/src/zephyr_vlm/runtime.py`

### 1. Path
`packages/zephyr-vlm/src/zephyr_vlm/runtime.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: RUNTIME_SKELETON_SCHEMA_VERSION; RUNTIME_SKELETON_STATUS; RUNTIME_SKELETON_PHASE; RUNTIME_READY; RUNTIME_BEHAVIOR_AVAILABLE; WORKER_AVAILABLE; PROVIDER_ADAPTER_AVAILABLE; MODEL_CONNECTION_AVAILABLE; MODEL_DOWNLOAD_AVAILABLE; GPU_RUNTIME_AVAILABLE; DEPENDENCIES_AVAILABLE; PROVIDER_CALL_AVAILABLE
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Final
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None observed from source.
- filesystem writes: None observed from source.
- network IO: None observed from source.
- database IO: None observed from source.
- queue IO: None observed from source.
- lock IO: None observed from source.
- subprocess calls: None observed from source.
- environment variables: None observed from source.
- import-time side effects: None observed from source.
- runtime side effects: Observed only if the listed entrypoints are executed; source scan does not execute them.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=RUNTIME_SKELETON_SCHEMA_VERSION; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
inert_sentinel, vlm_not_current, production_not_supported_from_source, runtime_component_observed

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. VLM package state does not prove provider/model/download/GPU behavior.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-vlm/src/zephyr_vlm/runtime.py`
- symbols: RUNTIME_SKELETON_SCHEMA_VERSION; RUNTIME_SKELETON_STATUS; RUNTIME_SKELETON_PHASE; RUNTIME_READY; RUNTIME_BEHAVIOR_AVAILABLE; WORKER_AVAILABLE; PROVIDER_ADAPTER_AVAILABLE; MODEL_CONNECTION_AVAILABLE; MODEL_DOWNLOAD_AVAILABLE; GPU_RUNTIME_AVAILABLE; DEPENDENCIES_AVAILABLE; PROVIDER_CALL_AVAILABLE
