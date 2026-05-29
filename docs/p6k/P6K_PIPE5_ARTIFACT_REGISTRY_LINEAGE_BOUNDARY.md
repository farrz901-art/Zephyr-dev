# P6K-PIPE5 Artifact Registry Lineage Boundary

PIPE5 follows PIPE4 by indexing controlled local run evidence into a deterministic local JSON registry. It adds a local `artifact_registry.json` plus `run_lineage.json` boundary without changing PIPE3/PIPE4 execution semantics.

PIPE5 scope:
- index artifacts from controlled source runs and PIPE4 replay runs
- connect replay runs back to source runs through `replay_of` lineage edges
- expose local lineage query and verification helpers
- verify registry consistency and deterministic hashes

PIPE5 does not add:
- artifact payload copying
- database or object-storage registry backends
- runtime execution beyond existing PIPE3/PIPE4 runs
- retry engine or partial resume executor
- DAG, multi-lane, cloud, live provider, or live vector DB runtime

Registry model:
- local JSON only
- registry entries point at existing run evidence paths
- lineage edges describe parent/child, stage-derived, bundle-inclusion, and replay links
- replay links stay explicit rather than inferred from opaque directory layout

Validation policy:
- compact report only
- no bulky example trees committed by default
- optional local-only examples only through explicit `--out-dir`

Next recommended phase:
- `P6K-PIPE6 failure policy / retry classification boundary`
