## P6K-QA1-FIX0 P1 Boundary Cleanup

FIX0 exists to close the four `P1` findings from QA1 without turning the phase into a general
repository cleanup.

Scope kept intentionally narrow:

- ordinary CI install profile no longer pulls the heavy root `dev` group for every job
- shared benchmark tooling no longer hardcodes a workstation-local path
- `zephyr-ingest` no longer embeds direct IT artifact dumping imports inline
- `tools/p5_nm_representative_smoke.py` no longer imports helper code from test modules

What changed:

- `.github/workflows/ci.yml` now uses `make install-ci`
- `Makefile` adds `install-ci` as the lean ordinary-CI install path
- full local install paths remain available through `install-all`, `install-full`, and
  `install-dev-full`
- `tools/_p6k_m0_common.py` now resolves benchmark roots from
  `ZEPHYR_P6K_BENCHMARK_INPUT_ROOT` and `ZEPHYR_P6K_BENCHMARK_OUTPUT_ROOT`, with neutral
  local-only defaults under `validation/local_only/`
- `packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py` now delegates flow-specific
  artifact emission through `flow_artifact_adapters.py`
- `packages/it-stream/src/it_stream/artifact_adapter.py` holds the IT-owned adapter entrypoint
- `tools/p5_nm_representative_smoke.py` now imports reusable helpers from `tools/_p5_nm_support.py`
  instead of `*.tests.*`

QA1 rerun outcome after FIX0:

- `P0`: 0
- `P1`: 0
- `P2`: 7
- `P3`: 1

The four original `P1` findings are resolved by evidence, not by suppressing QA1 checks.

Deferred on purpose:

- duplicate artifact/hash helper consolidation
- transcript-style docs cleanup
- validation surface pruning
- repo-local pytest cache redesign
- broader test-coupling cleanup
- broader tool inventory and decomposition

FIX0 does not:

- change runtime behavior
- change dependencies or `uv.lock`
- change workflow/runtime/source/destination architecture
- archive historical docs or validation trees
- implement broad `P2`/`P3` cleanup

Recommended next phases:

- `P6K-WF3 runtime-readiness integration`
- or `P6K-QA1-FIX1 P2 maintainability cleanup`
