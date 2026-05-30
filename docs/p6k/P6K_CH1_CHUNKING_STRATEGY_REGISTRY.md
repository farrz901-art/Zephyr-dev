## P6K-CH1 Chunking Strategy Registry

CH1 follows PIPE6 by adding a contract-first metadata boundary around UNS chunking strategies before any new algorithm work starts. The boundary is registry-only: it documents what exists today, what is deferred, and what placement/capability constraints must gate future expansion.

Current runtime-ready strategies remain exactly `by_title`, `by_character`, and `by_page`, all owned by `uns_stream` and still executed by the existing UNS2 S2/S2.5 rule-based runtime. Deferred metadata-only strategies are `similarity`, `contextual`, `table_aware`, `table_merging`, `semantic_section`, `model_contextual`, and `image_or_table_description_aware`; CH1 does not implement any of them.

Capability metadata records readiness, dependency class, risk level, runtime ownership, determinism, side-effect profile, and input support. Placement metadata keeps chunker strategies after partition or prior enrich outputs and before embedder, extract, vector staging, and destination boundaries. Model, embedding, and network gates are explicit at resolution time so future strategies cannot route into runtime accidentally.

The registry aligns with the current UNS taxonomy rule: chunker is an Enrich-category module in the broader workflow model, but runtime code stays under focused package paths rather than a `transform.py`, `enrich.py`, or mega-strategy module. CH1 adds no new chunking algorithms, no provider/runtime expansion, and no rule-based output changes.

Recommended next phase: `P6K-CH2 rule-based chunker strategy split / registry integration`.
