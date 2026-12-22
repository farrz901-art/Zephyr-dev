# UNS Partition Type Ledger

Every tracked source file under `packages/uns-stream/src/uns_stream/partition`. Module existence is kept separate from parser capability.

Ledgered files: 29

## QA-Corrected Compact Partition Classification

| file | defines callable | callable name | fixed kind | delegates_to_service_partition_file | raises_not_implemented | imports optional dependency | has OCR logic in file | has table/layout logic in file | has PublicElementV1 mapping in file | current source status | overclaim guard |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `packages/uns-stream/src/uns_stream/partition/__init__.py` | no | None | None | no | no | no | no | no | no | package_entry_only | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/api.py` | yes | partition_api | None | no | yes | no | no | no | no | explicit_stub | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/audio.py` | yes | partition_audio | None | no | yes | no | no | no | no | explicit_stub | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/auto.py` | yes | partition | None | yes | no | no | yes | yes | no | special_router | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/csv.py` | yes | partition_csv | csv | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/doc.py` | yes | partition_doc | doc | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/docx.py` | yes | partition_docx | docx | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/email.py` | yes | partition_email | email | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/epub.py` | yes | partition_epub | epub | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/html.py` | yes | partition_html | html | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/image.py` | yes | partition_image | image | yes | no | no | yes | yes | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/json.py` | yes | partition_json | json | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/md.py` | yes | partition_md | md | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/model_init.py` | yes | partition_model_init | None | no | yes | no | no | no | no | explicit_stub | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/msg.py` | yes | partition_msg | msg | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/ndjson.py` | yes | partition_ndjson | ndjson | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/odt.py` | yes | partition_odt | odt | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/org.py` | yes | partition_org | org | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/pdf.py` | yes | partition_pdf | pdf | yes | no | no | no | yes | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/ppt.py` | yes | partition_ppt | ppt | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/pptx.py` | yes | partition_pptx | pptx | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/rst.py` | yes | partition_rst | rst | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/rtf.py` | yes | partition_rtf | rtf | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/strategies.py` | yes | partition_strategies | None | no | yes | no | no | no | no | explicit_stub | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/text.py` | yes | partition_text | text | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/text_type.py` | yes | partition_text_type | None | no | yes | no | no | no | no | explicit_stub | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/tsv.py` | yes | partition_tsv | tsv | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/xlsx.py` | yes | partition_xlsx | xlsx | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |
| `packages/uns-stream/src/uns_stream/partition/xml.py` | yes | partition_xml | xml | yes | no | no | no | no | no | real_delegating_wrapper | module/callable existence is not parser quality or dependency readiness |

## `packages/uns-stream/src/uns_stream/partition/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/__init__.py`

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
package_entrypoint, source_entry_exists_only

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/__init__.py`
- symbols: None observed from source.

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: module entry exists; no parser delegation observed.
- backend/function called: None observed from source.
- delegates to `service.partition_file`: no
- fixed `kind` if any: None observed from source.
- strategy handling: no strategy handling observed
- dependency handling: not proven
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: no output behavior beyond stub/module entry
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/api.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/api.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_api
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any,NoReturn
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_api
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
- raises: NotImplementedError('uns_stream.partition.api.partition_api is not implemented yet.')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
source_entry_exists_only, explicit_stub, production_not_supported_from_source

### 11. What source proves
Source proves a callable stub exists and raises NotImplementedError; it does not prove runtime capability.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/api.py`
- symbols: partition_api

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: raises NotImplementedError stub.
- backend/function called: None observed from source.
- delegates to `service.partition_file`: no
- fixed `kind` if any: None observed from source.
- strategy handling: no strategy handling observed
- dependency handling: not proven
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: no output behavior beyond stub/module entry
- error behavior: raises NotImplementedError
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/audio.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/audio.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_audio
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any,NoReturn
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_audio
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
- raises: NotImplementedError('uns_stream.partition.audio.partition_audio is not implemented yet.')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
source_entry_exists_only, explicit_stub, production_not_supported_from_source

### 11. What source proves
Source proves a callable stub exists and raises NotImplementedError; it does not prove runtime capability.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/audio.py`
- symbols: partition_audio

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: raises NotImplementedError stub.
- backend/function called: None observed from source.
- delegates to `service.partition_file`: no
- fixed `kind` if any: None observed from source.
- strategy handling: no strategy handling observed
- dependency handling: not proven
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: no output behavior beyond stub/module entry
- error behavior: raises NotImplementedError
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/auto.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/auto.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition
- constants: _KIND_BY_EXT
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; pathlib import Path; typing import Mapping
- third-party imports: None observed from source.
- cross-package imports: uns_stream._internal.enhanced_partition import UNSET_PARTITION_OPTION; uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import ErrorCode,PartitionResult,PartitionStrategy,ZephyrError
- private/internal imports: uns_stream._internal.enhanced_partition import UNSET_PARTITION_OPTION

### 5. Entry points
- public entrypoints: partition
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
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,PartitionStrategy,ZephyrError
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ZephyrError(code=ErrorCode.UNS_UNSUPPORTED_TYPE, message=f'Unsupported file extension: {ext}', details={'filename': filename, 'ext': ext})
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/auto.py`
- symbols: partition; _KIND_BY_EXT

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: None observed from source.
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: OCR/table OCR args forwarded
- table/layout/image handling: table/image options forwarded
- metadata behavior: metadata args forwarded
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: raises ZephyrError for invalid auto path inputs
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/csv.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/csv.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_csv
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_csv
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/csv.py`
- symbols: partition_csv

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: csv
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/doc.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/doc.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_doc
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_doc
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/doc.py`
- symbols: partition_doc

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: doc
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/docx.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/docx.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_docx
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_docx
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/docx.py`
- symbols: partition_docx

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: docx
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/email.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/email.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_email
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_email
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/email.py`
- symbols: partition_email

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: email
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/epub.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/epub.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_epub
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_epub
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/epub.py`
- symbols: partition_epub

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: epub
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/html.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/html.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_html
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_html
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/html.py`
- symbols: partition_html

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: html
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/image.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/image.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_image
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_image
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/image.py`
- symbols: partition_image

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: image
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: OCR/table OCR args forwarded
- table/layout/image handling: table/image options forwarded
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/json.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/json.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_json
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_json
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/json.py`
- symbols: partition_json

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: json
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/md.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/md.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_md
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_md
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/md.py`
- symbols: partition_md

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: md
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/model_init.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/model_init.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_model_init
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any,NoReturn
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_model_init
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
- raises: NotImplementedError('uns_stream.partition.model_init.partition_model_init is not implemented yet.')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
source_entry_exists_only, explicit_stub, production_not_supported_from_source

### 11. What source proves
Source proves a callable stub exists and raises NotImplementedError; it does not prove runtime capability.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/model_init.py`
- symbols: partition_model_init

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: raises NotImplementedError stub.
- backend/function called: None observed from source.
- delegates to `service.partition_file`: no
- fixed `kind` if any: None observed from source.
- strategy handling: no strategy handling observed
- dependency handling: not proven
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: no output behavior beyond stub/module entry
- error behavior: raises NotImplementedError
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/msg.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/msg.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_msg
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_msg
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/msg.py`
- symbols: partition_msg

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: msg
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/ndjson.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/ndjson.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_ndjson
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_ndjson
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/ndjson.py`
- symbols: partition_ndjson

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: ndjson
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/odt.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/odt.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_odt
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_odt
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/odt.py`
- symbols: partition_odt

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: odt
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/org.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/org.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_org
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_org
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/org.py`
- symbols: partition_org

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: org
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/pdf.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/pdf.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_pdf
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_pdf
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/pdf.py`
- symbols: partition_pdf

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: pdf
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: table/image options forwarded
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/ppt.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/ppt.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_ppt
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_ppt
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/ppt.py`
- symbols: partition_ppt

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: ppt
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/pptx.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/pptx.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_pptx
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_pptx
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/pptx.py`
- symbols: partition_pptx

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: pptx
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/rst.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/rst.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_rst
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_rst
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/rst.py`
- symbols: partition_rst

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: rst
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/rtf.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/rtf.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_rtf
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_rtf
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/rtf.py`
- symbols: partition_rtf

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: rtf
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/strategies.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/strategies.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_strategies
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any,NoReturn
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_strategies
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
- raises: NotImplementedError('uns_stream.partition.strategies.partition_strategies is not implemented yet.')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
source_entry_exists_only, explicit_stub, production_not_supported_from_source

### 11. What source proves
Source proves a callable stub exists and raises NotImplementedError; it does not prove runtime capability.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/strategies.py`
- symbols: partition_strategies

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: raises NotImplementedError stub.
- backend/function called: None observed from source.
- delegates to `service.partition_file`: no
- fixed `kind` if any: None observed from source.
- strategy handling: no strategy handling observed
- dependency handling: not proven
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: no output behavior beyond stub/module entry
- error behavior: raises NotImplementedError
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/text.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/text.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_text
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_text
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/text.py`
- symbols: partition_text

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: text
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/text_type.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/text_type.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_text_type
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any,NoReturn
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_text_type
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
- raises: NotImplementedError('uns_stream.partition.text_type.partition_text_type is not implemented yet.')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
source_entry_exists_only, explicit_stub, production_not_supported_from_source

### 11. What source proves
Source proves a callable stub exists and raises NotImplementedError; it does not prove runtime capability.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/text_type.py`
- symbols: partition_text_type

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: raises NotImplementedError stub.
- backend/function called: None observed from source.
- delegates to `service.partition_file`: no
- fixed `kind` if any: None observed from source.
- strategy handling: no strategy handling observed
- dependency handling: not proven
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: no output behavior beyond stub/module entry
- error behavior: raises NotImplementedError
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/tsv.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/tsv.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_tsv
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_tsv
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/tsv.py`
- symbols: partition_tsv

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: tsv
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/xlsx.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/xlsx.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_xlsx
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_xlsx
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/xlsx.py`
- symbols: partition_xlsx

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: xlsx
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.


## `packages/uns-stream/src/uns_stream/partition/xml.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partition/xml.py`

### 2. Current factual role
UNS partition API wrapper or stub for a file/content type.

### 3. Defined symbols
- classes: None observed from source.
- functions: partition_xml
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.service import partition_file; zephyr_core import PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: partition_xml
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
parser_wrapper_observed, wrapper_exists_but_quality_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Partition wrapper existence does not prove parser quality, optional dependency availability, OCR quality, or PublicElementV1 output.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partition/xml.py`
- symbols: partition_xml

### Partition-specific source facts
- actual parser/wrapper/adapter behavior: delegates to service.partition_file wrapper.
- backend/function called: partition_file
- delegates to `service.partition_file`: yes
- fixed `kind` if any: xml
- strategy handling: accepts/forwards strategy parameter
- dependency handling: delegated to backend/service; no direct optional dependency import in this file
- OCR handling: not implemented in this file
- table/layout/image handling: not implemented in this file
- metadata behavior: no metadata behavior observed
- output behavior: returns zephyr_core.PartitionResult from service.partition_file
- error behavior: delegates backend/service errors
- PublicElementV1 mapping occurs here: no
- what is not proven by source: parser quality, optional dependency availability, OCR/table extraction quality, and PublicElementV1/elements.jsonl output unless a separate bridge is called.
