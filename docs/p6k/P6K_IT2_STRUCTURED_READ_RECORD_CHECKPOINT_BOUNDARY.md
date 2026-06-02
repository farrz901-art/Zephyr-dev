# P6K-IT2 Structured Read Record Checkpoint Boundary

## Phase summary

- phase: P6K-IT2
- baseline SHA: 960a4fed62fdeaf43830bead409749f3c17f7988
- task type: it-stream pure contract / validator / fixture / contract-test
- latest completed phase: P6K-IT1
- current route: P6K-IT2 -> P6K-PLAT1 or P6K-IT-QA1

## Why IT2 follows IT1

IT1 defined the catalog / discover / stream schema contracts. IT2 defines the read-side contract
boundary for read requests, record envelopes, read batches, state checkpoints, and read results.
IT2 does not implement runtime.

## Files created/modified

- `packages/it-stream/src/it_stream/structured_read_contracts.py`
- `packages/it-stream/src/it_stream/structured_read_fixtures.py`
- `packages/it-stream/src/it_stream/__init__.py`
- `packages/it-stream/src/it_stream/tests/test_structured_read_contracts.py`
- `packages/it-stream/src/it_stream/tests/test_structured_read_fixtures.py`
- `docs/p6k/P6K_IT2_STRUCTURED_READ_RECORD_CHECKPOINT_BOUNDARY.md`
- `validation/p6k_it2_report.json`

## Contract summary

- `ItRecordEnvelopeV1`: structured record envelope with stream id, record id, data, optional
  operation, primary key values, cursor values, hash, and metadata.
- `ItStateCheckpointV1`: in-memory checkpoint contract shape with connector ref, stream id,
  checkpoint kind, state mapping, and record count.
- `ItReadRequestV1`: read request contract with connector ref, stream id, sync mode, optional
  opaque refs, checkpoint ref, and limit.
- `ItReadBatchV1`: batch contract binding one request, one stream, record envelopes, final flag,
  and optional checkpoint.
- `ItReadResultV1`: read result contract binding a request, status, batches, optional final
  checkpoint, errors, warnings, and metadata.

## Boundary assertions

- no connector IO
- no source runtime
- no read runtime
- no sync runtime
- no checkpoint persistence
- no resume runtime
- no destination runtime
- no structured staging runtime
- no projection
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

- P6K-IT3: sync batch / cursor / incremental state runtime
- P6K-IT5: structured_record -> text_documents / chunks projection boundary
- P6K-IT6: vector handoff gate, no hidden embed
- P6K-IT-QA1: must-not-partition / must-not-hidden-embed audit
- P6K-PLAT1 can follow after IT2 to define public API boundary over UNS + IT surfaces

## Validation commands run

- `git status --short`: PASS, with unrelated pre-existing dirty files present
- `git diff --stat`: PASS
- global `git diff --check`: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped IT2 diff check: PASS
- `make test-it`: PASS
- `make test-contracts`: PASS
- `make test-fixtures`: PASS
- `make check`: PASS

## Known local validation condition

Global `git diff --check` may fail due to known local dirty personal files:

- `docs/PHASE.md`
- `docs/archive/legacy-p0-p4/PHASE.md`
- `docs/archive/transcripts/3.md`

The scoped IT2 diff check must pass.
