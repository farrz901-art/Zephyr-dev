# AGENTS.md — zephyr-core

`zephyr-core` is the contract and vocabulary center of the monorepo.

It owns stable platform primitives such as:
- versioning
- run context
- typed errors / error codes
- contract models that are shared across packages

## Kernel-P phase route namespace
Use `docs/Idel_kernel` as the authority for phase and gate status. The active roadmap uses
`Kernel-P-Phase1` through `Kernel-P-Phase5` naming. Kernel-P-Phase1 through Kernel-P-Phase4 are
accepted; Kernel-P-Phase5 is current, with its entry, P5-G01 through P5-G10, P5-Q01, and P5-R01
accepted. Final revalidation is current and final closeout is not yet accepted. Short forms such as
`P3-G01` or `P4-G04` are gate IDs inside the Kernel-P route, not a separate older plain-P route.

There is no accepted `Kernel-P-Phase4.5` stage in the checked-in Kernel-P route. Do not introduce
core contracts just because stale wording suggests a `P4.5` phase.

## What belongs here
Put things here only if they are genuinely cross-package and stable:
- typed contracts shared by multiple packages
- schema/version constants
- platform-neutral lifecycle or task vocabulary
- stable run metadata and error semantics

## What does NOT belong here
Do not put these in `zephyr-core` unless explicitly required:
- uns-specific execution logic
- ingest runtime orchestration logic
- queue backend implementations
- HTTP server/service framework code
- destination implementation details
- airbyte- or unstructured-native runtime objects

`zephyr-core` should describe the platform, not run the platform.

## Design bar
Anything added here must be:
- small
- typed
- dependency-light
- easy to version
- robust under pyright strict
- anti-drift testable

Prefer:
- `Protocol`
- `TypedDict`
- `dataclass(frozen=True)` where appropriate
- explicit field names and narrow unions
- compatibility shims only when migration is real and justified

Avoid:
- runtime-heavy abstractions
- convenience wrappers that hide semantics
- importing package-specific implementation types

## Backward compatibility discipline
Changes here have wide blast radius.

Before changing a public contract:
- identify all importing packages
- identify shape-sensitive tests
- preserve existing stable fields unless version work is explicitly part of the task
- prefer additive change over breaking change

If a shape must change:
- make the versioning story explicit
- add or update anti-drift tests
- document compatibility intent in the patch summary

## Kernel-P-Phase3 guidance
For Kernel-P-Phase3, `zephyr-core` may own only the minimum flow-agnostic vocabulary needed by orchestration, such as:
- task / flow kind vocabulary
- lifecycle states
- health result contracts
- processor-facing stable request/outcome contracts

But keep this package platform-neutral.
Do not let `zephyr-core` become a dumping ground for ingest runtime mechanics.

## Kernel-P-Phase3 End-State Boundary Decisions
After Kernel-P-Phase3, treat these as explicit repository decisions:

Stable enough for `zephyr-core`:
- `RunContext`
- `RunMetaV1`
- `RunProvenanceV1`
- execution-mode vocabulary used across batch, worker, resume, and replay reporting
- lifecycle / health contracts already shared by more than one runtime path

Stable enough for Kernel-P-Phase4 to depend on from `zephyr-core`:
- shared run/provenance vocabulary
- cross-package lifecycle and health contracts
- versioning and error vocabulary already used by more than one real path

Not ready for promotion yet:
- queue backend protocols and backend implementations
- lock provider protocols and backend implementations
- delivery replay orchestration helpers
- task-governance recovery actions
- `it-stream` checkpoint / state / resume contracts

Promotion bar at Kernel-P-Phase3 end:
- proven across more than one real execution context, and
- not shaped by a single flow/backend/runtime implementation, and
- versionable without importing ingest-local mechanics

If a concept fails any of those tests, keep it local even if it looks reusable.

## Reading guidance
When working in this package, start from:
- `versioning.py`
- exported package `__init__`
- relevant `contracts/`
- error code definitions
- direct importers in `zephyr-ingest` / `uns-stream`

Do not broad-scan the entire monorepo from here unless necessary.

## Testing guidance
Prefer targeted anti-drift tests for:
- field shape
- enum / literal stability
- import/export stability
- compatibility behavior

Keep tests narrow and structural.
