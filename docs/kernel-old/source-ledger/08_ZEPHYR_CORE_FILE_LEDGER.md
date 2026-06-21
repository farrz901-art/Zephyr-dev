# Zephyr Core Base File Ledger

Top-level core files, errors, contracts package entrypoint, and v1 contracts.

Ledgered files: 12

## `packages/zephyr-core/src/zephyr_core/__init__.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: None observed from source.
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts import DocumentMetadata,EngineInfo,PartitionResult,PartitionStrategy,ZephyrElement; zephyr_core.contracts.v1.document_ref import DocumentRef; zephyr_core.contracts.v1.run_meta import ExecutionModeV1,RunMetaV1,RunProvenanceV1; zephyr_core.contracts.v2 import HealthCheckKind,HealthCheckProvider,HealthCheckResult,Lifecycle,WorkerPhase; zephyr_core.errors import ErrorCode,ZephyrError; zephyr_core.run_context import RunContext; zephyr_core.versioning import PIPELINE_VERSION,RUN_META_SCHEMA_VERSION
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts import DocumentMetadata,EngineInfo,PartitionResult,PartitionStrategy,ZephyrElement; zephyr_core.contracts.v1.document_ref import DocumentRef; zephyr_core.contracts.v1.run_meta import ExecutionModeV1,RunMetaV1,RunProvenanceV1; zephyr_core.contracts.v2 import HealthCheckKind,HealthCheckProvider,HealthCheckResult,Lifecycle,WorkerPhase; zephyr_core.errors import ErrorCode,ZephyrError; zephyr_core.run_context import RunContext; zephyr_core.versioning import PIPELINE_VERSION,RUN_META_SCHEMA_VERSION
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-core/src/zephyr_core/contracts/__init__.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/contracts/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: None observed from source.
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v1 import DocumentMetadata,EngineInfo,PartitionResult,PartitionStrategy,ZephyrElement
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v1 import DocumentMetadata,EngineInfo,PartitionResult,PartitionStrategy,ZephyrElement
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
package_entrypoint, contract_or_policy_only

### 11. What source proves
Source proves typed contract/policy/helper symbols and validators/helpers listed here exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Contract existence does not prove producer/consumer runtime implementation.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/contracts/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-core/src/zephyr_core/contracts/v1/__init__.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/contracts/v1/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: None observed from source.
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v1.document_ref import DocumentRef; zephyr_core.contracts.v1.enums import PartitionStrategy,RunOutcome; zephyr_core.contracts.v1.models import DocumentMetadata,EngineInfo,PartitionResult,ZephyrElement; zephyr_core.contracts.v1.run_meta import RunMetaV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v1.document_ref import DocumentRef; zephyr_core.contracts.v1.enums import PartitionStrategy,RunOutcome; zephyr_core.contracts.v1.models import DocumentMetadata,EngineInfo,PartitionResult,ZephyrElement; zephyr_core.contracts.v1.run_meta import RunMetaV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
package_entrypoint, contract_or_policy_only

### 11. What source proves
Source proves typed contract/policy/helper symbols and validators/helpers listed here exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Contract existence does not prove producer/consumer runtime implementation.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/contracts/v1/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-core/src/zephyr_core/contracts/v1/document_ref.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/contracts/v1/document_ref.py`

### 2. Current factual role
Core v1/base contract module or contract package entrypoint.

### 3. Defined symbols
- classes: DocumentRef
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=DocumentRef; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: DocumentRef
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
contract_or_policy_only, production_not_supported_from_source

### 11. What source proves
Source proves typed contract/policy/helper symbols and validators/helpers listed here exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Contract existence does not prove producer/consumer runtime implementation.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/contracts/v1/document_ref.py`
- symbols: DocumentRef


## `packages/zephyr-core/src/zephyr_core/contracts/v1/enums.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/contracts/v1/enums.py`

### 2. Current factual role
Core v1/base contract module or contract package entrypoint.

### 3. Defined symbols
- classes: PartitionStrategy; RunOutcome
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; enum import StrEnum
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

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
contract_or_policy_only, production_not_supported_from_source

### 11. What source proves
Source proves typed contract/policy/helper symbols and validators/helpers listed here exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Contract existence does not prove producer/consumer runtime implementation.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/contracts/v1/enums.py`
- symbols: PartitionStrategy; RunOutcome


## `packages/zephyr-core/src/zephyr_core/contracts/v1/models.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/contracts/v1/models.py`

### 2. Current factual role
Core v1/base contract module or contract package entrypoint.

### 3. Defined symbols
- classes: EngineInfo; DocumentMetadata; ZephyrElement; PartitionResult
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=EngineInfo; DocumentMetadata; ZephyrElement; PartitionResult; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; typing import Any
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v1.enums import PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v1.enums import PartitionStrategy
- contracts produced/returned: EngineInfo; DocumentMetadata; ZephyrElement; PartitionResult
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
contract_or_policy_only, production_not_supported_from_source

### 11. What source proves
Source proves typed contract/policy/helper symbols and validators/helpers listed here exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Contract existence does not prove producer/consumer runtime implementation.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/contracts/v1/models.py`
- symbols: EngineInfo; DocumentMetadata; ZephyrElement; PartitionResult


## `packages/zephyr-core/src/zephyr_core/contracts/v1/run_meta.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/contracts/v1/run_meta.py`

### 2. Current factual role
Core v1/base contract module or contract package entrypoint.

### 3. Defined symbols
- classes: EngineMetaV1; MetricsV1; ErrorInfoV1; RunProvenanceV1Dict; RunProvenanceV1; RunMetaV1
- functions: _empty_warnings
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=EngineMetaV1; MetricsV1; ErrorInfoV1; RunProvenanceV1; RunMetaV1; TypedDict/models=RunProvenanceV1Dict

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; typing import Any,Literal,NotRequired,TypedDict
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v1.enums import RunOutcome; zephyr_core.contracts.v1.models import DocumentMetadata; zephyr_core.versioning import RUN_META_SCHEMA_VERSION
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: _empty_warnings
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v1.enums import RunOutcome; zephyr_core.contracts.v1.models import DocumentMetadata; zephyr_core.versioning import RUN_META_SCHEMA_VERSION
- contracts produced/returned: RunProvenanceV1Dict; EngineMetaV1; MetricsV1; ErrorInfoV1; RunProvenanceV1; RunMetaV1; EngineMetaV1; MetricsV1; ErrorInfoV1; RunProvenanceV1; RunMetaV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
contract_or_policy_only, production_not_supported_from_source

### 11. What source proves
Source proves typed contract/policy/helper symbols and validators/helpers listed here exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Contract existence does not prove producer/consumer runtime implementation.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/contracts/v1/run_meta.py`
- symbols: EngineMetaV1; MetricsV1; ErrorInfoV1; RunProvenanceV1Dict; RunProvenanceV1; RunMetaV1; _empty_warnings


## `packages/zephyr-core/src/zephyr_core/errors/__init__.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/errors/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: None observed from source.
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.errors.codes import ErrorCode; zephyr_core.errors.exceptions import ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.errors.codes import ErrorCode; zephyr_core.errors.exceptions import ZephyrError
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/errors/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-core/src/zephyr_core/errors/codes.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/errors/codes.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ErrorCode
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; enum import StrEnum
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/errors/codes.py`
- symbols: ErrorCode


## `packages/zephyr-core/src/zephyr_core/errors/exceptions.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/errors/exceptions.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ZephyrError
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ZephyrError; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; typing import Any
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.errors.codes import ErrorCode
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.errors.codes import ErrorCode
- contracts produced/returned: ZephyrError
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/errors/exceptions.py`
- symbols: ZephyrError


## `packages/zephyr-core/src/zephyr_core/run_context.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/run_context.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: RunContext
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=RunContext; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import datetime,timezone; uuid
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.versioning import PIPELINE_VERSION,RUN_META_SCHEMA_VERSION
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.versioning import PIPELINE_VERSION,RUN_META_SCHEMA_VERSION
- contracts produced/returned: RunContext
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/run_context.py`
- symbols: RunContext


## `packages/zephyr-core/src/zephyr_core/versioning.py`

### 1. Path
`packages/zephyr-core/src/zephyr_core/versioning.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: PIPELINE_VERSION; RUN_META_SCHEMA_VERSION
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
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=RUN_META_SCHEMA_VERSION; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-core/src/zephyr_core/versioning.py`
- symbols: PIPELINE_VERSION; RUN_META_SCHEMA_VERSION
