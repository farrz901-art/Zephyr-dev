# AGENTS.md - zephyr-core

This file narrows the repository constitution for `zephyr-core`. Kernel-P route and gate status
remain owned by `docs/Idel_kernel`; do not duplicate phase history here.

## Package role

`zephyr-core` is the stable contract and vocabulary center of the monorepo. It owns:

- versioning and schema constants;
- run context and stable run metadata;
- typed errors and error codes;
- platform-neutral contracts proven across package boundaries.

Established shared primitives include `RunContext`, `RunMetaV1`, `RunProvenanceV1`, shared
execution-mode vocabulary, and lifecycle/health contracts already used by multiple runtime paths.

It describes the platform; it does not run the platform.

## Ownership boundary

Put a concept here only when it is genuinely cross-package, implementation-neutral, versionable,
and proven by more than one real execution context. Suitable examples include shared task/flow
vocabulary, lifecycle/health results, run/provenance shapes, and processor-facing request/outcome
contracts.

Do not put these here without an explicitly authorized contract migration:

- UNS partition, parser, model, or provider mechanics;
- IT source protocol, checkpoint, progress, or resume mechanics;
- ingest orchestration, queue, lock, worker, replay, or delivery implementations;
- HTTP/service framework code;
- destination-specific behavior;
- upstream-native runtime objects.

Queue/lock protocols, replay orchestration, task recovery actions, and flow-local checkpoint/state
contracts remain in their owning runtime package until they satisfy the promotion bar. Apparent
reuse by two call sites is not sufficient by itself.

## Contract design bar

Anything added here must be small, typed, dependency-light, easy to version, compatible with strict
type checking, and covered by structural anti-drift tests.

Prefer `Protocol`, `TypedDict`, frozen dataclasses where appropriate, explicit fields, narrow unions,
and explicit error semantics. Avoid runtime-heavy abstractions, convenience wrappers that hide
meaning, package-specific imports, `Any`, and broad ignores.

## Compatibility and promotion

Before changing a stable contract:

- identify every importing package and shape-sensitive test;
- preserve stable fields unless version work is explicitly authorized;
- prefer additive or versioned migration over breaking replacement;
- state compatibility intent and migration behavior;
- add anti-drift coverage for shape, version, imports/exports, and compatibility.

A concept may move into core only when it is proven across more than one real execution context,
is not shaped by one flow/backend/runtime, and can be versioned without importing runtime
mechanics. Otherwise keep it local.

## Reading and testing

Start with the relevant contract module, `versioning.py`, error definitions, exported `__init__`,
and direct importers. Do not broad-scan the monorepo without a demonstrated dependency.

Prefer narrow structural tests for field shape, enum/literal stability, serialization, export
stability, and compatibility behavior. Stable cross-package, public, versioned, or persisted-schema
contract changes are at least `L3` under the root risk model and require negative/compatibility
evidence plus independent review. Package-internal helpers or local non-public types use their
actual `L1`/`L2` blast radius instead of being promoted to `L3` by name alone.
