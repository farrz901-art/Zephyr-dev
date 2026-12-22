# P6K-ARCH7 IT-Stream PLAT Route Refresh

## Phase summary

- phase: P6K-ARCH7
- baseline SHA: 4f05dd4945b03f9129d59ee7beb944248703e61b
- task type: architecture documentation / route refresh only
- latest completed phase: P6K-CH2
- current route: ARCH7 -> IT-stream boundary / PLAT boundary / SRC-DEST identity / CH3 later if appropriate

## Why ARCH7 follows CH2

The ART/OSS/EL/CH front-loaded correction path is closed. ART1 recorded the Public Elements View /
Machine Evidence View split, OSS1 recorded Unstructured OSS as a replaceable backend, EL1 added
public/internal element contracts, and CH2 split the rule-based chunker strategy runtime while
preserving behavior.

Before CH3 or runtime productionization, the repository must record IT-stream, PLAT,
Cloud-future-track, and local/domestic/self-hostable model-route constraints.

## Files created/modified

- `docs/architecture/ZEPHYR_IT_STREAM_AND_PLAT_BOUNDARY_ROUTE.md`
- `docs/p6k/P6K_ARCH7_IT_STREAM_PLAT_ROUTE_REFRESH.md`
- `validation/p6k_arch7_report.json`

## Boundary assertions

- no packages changed
- no runtime behavior changed
- no tools changed
- no tests changed
- no dependency changed
- `uv.lock` unchanged
- no contracts changed
- no CH3 implemented
- no IT runtime implemented
- no PLAT runtime implemented
- no MODEL/OCR/VLM/GPU runtime introduced
- no Web/account/auth/billing/tenant/license/quota/commercial logic
- no Cloud/K8s/Helm
- local/domestic/self-hostable first recorded as route policy

## Validation commands run

- `git status --short`: PASS, with unrelated pre-existing dirty files present
- `git diff --stat`: PASS
- global `git diff --check`: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped ARCH7 diff check: PASS
- `make check`: PASS

## Known local validation condition

Global `git diff --check` may fail due to known local dirty personal files:

- `docs/PHASE.md`
- `docs/archive/legacy-p0-p4/PHASE.md`
- `docs/archive/transcripts/3.md`

The scoped ARCH7 diff check must pass.

## Follow-up route

- P6K-IT1
- P6K-PLAT1
- P6K-SRC3 / P6K-DEST3
- P6K-CH3 later if still appropriate
- P6K-MODEL1 / P6K-OCR1 / P6K-VLM1 planning
- Cloud track future only
