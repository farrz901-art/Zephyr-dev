# ZEPHYR-KERNEL-CAPABILITY-SLICE-WAVE1

## Wave Summary

Baseline SHA: `edfbede7bbcc121cb94a52d4d80698578498482a`

This controlled planning wave selects one minimal real kernel capability slice after the ingest, UNS, IT, contract export, test taxonomy, and docs/validation freeze phases. It does not implement runtime behavior and does not modify source, tests, contracts, existing docs, existing validation, dependencies, manifests, Makefile, CI, or workspace residue.

## Selected Slice

Selected slice: `local_uns_text_partition_capability`

Name: Local UNS Text Partition To Public Elements

Capability: run one local UTF-8 text or Markdown-like document through the existing UNS local partition path and produce canonical `PublicElementV1` rows in `elements.jsonl`, plus local operator artifacts where already supported.

This slice uses `uns-stream` as the real document-processing package and `zephyr-core` as the contract context for `PublicElementV1`. It is first because it is the smallest runnable document preprocessing path that can produce a canonical public output without API, provider/model, OCR/VLM, dependency, scheduler, delivery, fanout, or output-schema expansion.

## Rejected Alternatives

Structured sync with IT cursor/checkpoint/resume is real but has more moving parts: source readers, cursor state, projection/staging, and vector handoff. It should follow after one document slice is visibly runnable.

Ingest local delivery through runner/flow/delivery is real but risks overclaiming scheduler, delivery, receipt, fanout, and public job-view semantics. It should follow after the canonical document output slice is deterministic.

Dual-flow UNS plus IT convergence is important but too broad for Wave1.

OCR/VLM document runtime is explicitly out of scope. PaddleOCR, DeepSeek-OCR, LocalDocumentVLM, provider/model/GPU, dependency, and package expansion remain rejected for this wave.

## Acceptance Summary

The selected input is one explicit local UTF-8 `.txt` or `.md` fixture. Markdown-like input is allowed only as local document input; Markdown output is not canonical.

The execution path must use existing UNS local file partition behavior or the existing UNS ingest adapter seam. It must not add OCR, VLM, provider/model, GPU, API/Web, queue, worker, scheduler, delivery, fanout, dependency, or schema behavior.

Canonical output is `elements.jsonl` with `PublicElementV1` rows. Local operator outputs may include partition manifests, result summaries, local artifact metadata, and diagnostic failure facts. Those local artifacts are not public output schema.

Pass/fail checks must verify deterministic output rows, public element contract validity, absence of forbidden outputs, and preservation of local-only/operator-only artifact boundaries.

## Test Map Summary

Behavior confidence comes primarily from:

- `packages/uns-stream/src/uns_stream/tests/test_local_file_partition.py`
- `packages/uns-stream/src/uns_stream/tests/test_artifacts_writer.py`
- `packages/uns-stream/src/uns_stream/tests/test_ingest_adapter.py`
- `packages/uns-stream/src/uns_stream/tests/test_text_smoke.py`
- `packages/uns-stream/src/uns_stream/tests/test_service_smoke.py`

Contract and fixture confidence comes from:

- `packages/zephyr-core/src/zephyr_core/tests/test_public_element_contracts.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_public_element_fixtures.py`

Boundary and governance tests remain useful but must not be overinterpreted as behavior coverage. The main future missing test is a deterministic end-to-end local text fixture to `PublicElementV1`/`elements.jsonl`.

## Risk Gates

Future implementation must stop if it needs any of these:

- API/Web/product behavior
- provider/model/GPU behavior
- VLM runtime or DeepSeek-OCR implementation
- OCR backend switching
- dependency, manifest, or `uv.lock` changes
- public output schema changes
- Markdown canonical output
- delivery/fanout/transaction/exactly-once changes
- queue/worker/scheduler behavior
- vector runtime platform behavior
- hosted connector/catalog platform behavior
- production benchmark/scoring authority
- workspace residue cleanup

## Future Recommendation

Recommended next wave: `ZEPHYR-KERNEL-MINIMAL-CAPABILITY-SLICE-UNS-LOCAL-PARTITION1`

The next wave should be a real code/test tightening slice around one local UTF-8 document to `PublicElementV1`/`elements.jsonl`. It should remain narrow, deterministic, and dependency-neutral.

Alternative later waves:

- `ZEPHYR-KERNEL-MINIMAL-CAPABILITY-SLICE-IT-LOCAL-CURSOR1`
- `ZEPHYR-KERNEL-INGEST-LOCAL-DELIVERY-CAPABILITY-SLICE1`

## Non-Modification Statement

This wave created only static planning, acceptance, test map, risk gate, report, and human-readable documentation artifacts. It did not modify source code, tests, contracts, existing docs, existing validation artifacts, dependencies, package manifests, `pyproject.toml`, `uv.lock`, `Makefile`, CI, runtime behavior, API/Web/product behavior, provider/model/GPU behavior, output behavior, or workspace residue.
