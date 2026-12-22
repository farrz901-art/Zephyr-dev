# P6K-ARCH1 Repository Package Map

## Purpose
ARCH1 is an architecture hygiene pass for Zephyr-dev. It establishes a formal package map, naming convention, and lifecycle vocabulary before the next EPIC expansions add more tools, reports, and local runtime boundaries.

## Outputs
- `tools/p6k_arch1_repository_package_map_audit.py`
- `validation/p6k_arch1_repository_package_map_report.json`
- `docs/architecture/ZEPHYR_PACKAGE_MAP.md`

## What The Audit Defines
- package ownership for `zephyr-core`, `uns-stream`, `it-stream`, `zephyr-ingest`, `tools`, `validation`, and `docs`
- naming conventions for audit tools, compact reports, phase docs, and architecture docs
- EPIC-A..K placement guidance
- Transform and Enrich as categories rather than mega-modules
- the explicit `it-stream -> projection -> chunk/embed/stage -> vector destination` rule
- lifecycle classifications for tools, validation evidence, and docs

## What ARCH1 Leaves Alone
- historical phase tools
- historical validation evidence
- retained connector/runtime code
- runtime behavior

ARCH1 is intentionally audit-first. It marks ambiguity and debt; it does not refactor the repository around those findings.

## Current Audit Themes
- current P6K local-kernel code is package-shaped well enough to keep moving
- historical tools and committed artifact trees are beginning to crowd active surfaces
- package ownership around source runtime needs a clearer future charter so new Codex tasks do not place code inconsistently

## Future ARCH Follow-Ups
- ARCH2: package-boundary clarifications for source/runtime ownership
- ARCH3: tool lifecycle and archive policy
- ARCH4: root-file and scratch-document cleanup rules
- ARCH6: validation/output budget policy for future Codex phases
