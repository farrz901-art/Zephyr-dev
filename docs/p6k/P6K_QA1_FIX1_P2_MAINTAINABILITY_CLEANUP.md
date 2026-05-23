# P6K-QA1-FIX1 P2 Maintainability Cleanup

## Why FIX1 Exists

`P6K-QA1-FIX0` closed the four P1 boundary findings. `P6K-QA1-FIX1` follows with a narrow cleanup of selected low-risk P2 maintainability noise before `P6K-WF3`.

This phase is audit-aligned cleanup only. It does not change runtime behavior, dependencies, `uv.lock`, Base boundaries, or commercial logic.

## What FIX1 Changed

- Removed transcript-style residue from the active root `docs/` surface by archiving `docs/1.txt` and `docs/phase.txt` under `docs/archive/transcripts/`.
- Replaced the machine-local repository example in `packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py` with a neutral path example.
- Added explicit pytest residue cleanup support through `make pytest-clean` / `make test-clean` backed by `tools/pytest_tmp_cleanup.py`.
- Regenerated the QA1 audit report after the selected cleanup changes.

## What FIX1 Deferred

- Duplicate artifact/hash helper consolidation remains deferred.
- Large phase tool inventory and decomposition remains deferred.
- Cross-package runtime test coupling cleanup remains deferred.
- Validation `local_only` pruning remains deferred.
- Broad validation local-path cleanup remains deferred except for keeping the active QA1/FIX1 reporting truthful about the remaining debt.

## Why These Items Stay Deferred

Duplicate helper consolidation still needs a post-WF3 ownership decision across `zephyr-core`, `uns-stream`, `it-stream`, and `zephyr-ingest`.

Large tool-surface cleanup is not a safe quick edit. It needs a dedicated inventory and authoritative-vs-archive policy.

Validation `local_only` pruning and broader validation noise cleanup need an evidence-retention policy, not an opportunistic maintainability pass.

## What FIX1 Did Not Change

- No workflow runtime was added.
- No compiled workflow executable flag changed.
- No source or destination runtime behavior changed.
- No dependency or `uv.lock` changes were made.
- No Base or commercial logic was added.

## Next Phase

`P6K-WF3 runtime-readiness integration`
