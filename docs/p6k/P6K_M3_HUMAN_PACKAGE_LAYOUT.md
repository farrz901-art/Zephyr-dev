# P6K-M3 Human Package Layout

P6K-M3 keeps machine-stable artifact storage exactly where M2 left it:

- `<out_root>/<source_sha256>/...`

That remains the authoritative local workspace for scripts, replay, manifests, and artifact IDs.
M3 adds a separate human-readable layer so users no longer need to browse SHA directories first.

## Why SHA stays but stops being primary UX

Source SHA is stable and useful for identity, dedup, replay, and manifest linkage. It is poor as the
first thing a human sees. M3 keeps SHA for machine workflows and adds a run/package view for people.

## Three layers

1. Local artifact workspace:
   - `<out_root>/<source_sha256>/...`
   - unchanged machine-stable artifacts and `package_manifest.json`
2. Human-readable local run view:
   - `<out_root>/_runs/<run_id>/...`
   - `run_index.json`, `package_index.jsonl`, `run_summary.md`, package README/view files
3. Destination outputs:
   - destinations still receive one package-level delivery payload by default
   - package summary is additive; full artifact bundling remains opt-in

## Safe package naming

M3 builds a safe package directory name using:

- `<sanitized_source_stem>__<ext_or_kind>__<flow_kind>__<status>__<short_package_id>`

Examples:

- `jobs__pdf__uns__success__pkg_a1b2c3`
- `work1__json__it__success__pkg_9812ff`

The helper:

- strips path separators and Windows-illegal characters
- normalizes whitespace
- bounds name length
- preserves collision safety through the package ID suffix

## Human-readable run view

Each run now gets:

- `<out_root>/_runs/<run_id>/run_index.json`
- `<out_root>/_runs/<run_id>/package_index.jsonl`
- `<out_root>/_runs/<run_id>/run_summary.md`
- `<out_root>/_runs/<run_id>/packages/<safe_package_name>/package_view.json`
- `<out_root>/_runs/<run_id>/packages/<safe_package_name>/README.md`

The human view references the real artifacts under the SHA directory. It does not copy large
artifacts by default.

## Script entrypoint

Scripts should use `package_index.jsonl` as the human-to-machine bridge:

- lookup `display_name` or `source_filename`
- resolve `package_id`
- follow `manifest_path`

This preserves M2 machine identity while making local browsing understandable.

## Delivery payload and destination defaults

`DeliveryPayloadV1` remains backward compatible. M3 adds optional `package` summary data and keeps
old payloads valid.

Default package delivery policies are now explicit:

- `filesystem -> package_view`
- `s3 -> package_object`
- `kafka -> package_event`
- `webhook -> package_event`
- `opensearch -> package_document`

Critical default:

- `include_full_artifacts = false`

M3 does not default to one event/object/document per artifact. The default is still one package
delivery unit per package.

## What M3 does not do

M3 does not:

- rewrite the existing SHA artifact layout
- replace `package_id`, `source_sha256`, or `artifact_id`
- copy all artifacts into the human-readable view
- rewrite every destination into a new package-specific backend contract
- add workflow runtime, commercial logic, or Base changes

## M4 boundary

M4 can build on M3 by using package summaries and manifests for deeper destination-aware mapping,
operator surfaces, or workflow/node-aware package views. M3 only lays the stable human/package
foundation.
