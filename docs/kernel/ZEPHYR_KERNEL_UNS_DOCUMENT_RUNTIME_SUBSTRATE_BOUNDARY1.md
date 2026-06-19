# ZEPHYR-KERNEL-UNS-DOCUMENT-RUNTIME-SUBSTRATE-BOUNDARY1

Baseline SHA: `a2782367548b4c4ded0342cd796156bf7d7f3622`

This phase adds a non-behavioral boundary registry for `uns-stream` document runtime substrate surfaces. It does not implement parser runtime, OCR runtime, VLM runtime, provider/model/GPU behavior, API/Web/product behavior, dependency changes, or public output changes.

## Support Levels

| Level | Meaning |
| --- | --- |
| `local_operator_supported` | Current local/operator behavior exists and can be cited without production platform claims. |
| `backend_internal` | Current behavior is real, but backend details are internal implementation concerns. |
| `public_contract_supported` | A stable public contract is supported. Today this is `PublicElementV1` / `elements.jsonl`. |
| `public_adapter_supported` | A narrow package seam exists for another Zephyr package, not a product API. |
| `diagnostics_or_staging_only` | Useful for local diagnostics or staging, not platform authority. |
| `future_provider_candidate` | Candidate for a future explicit provider/runtime phase only. |
| `not_supported_without_phase` | Not current behavior and must not be claimed without a later phase. |
| `unknown_needs_review` | Reserved for future unknowns; no current surface uses it. |

## Surface Table

| Surface | Support | Risk | Boundary |
| --- | --- | --- | --- |
| `source_dispatch` | `local_operator_supported` | `medium` | Suffix/spec dispatch, not production route platform. |
| `local_file_partition` | `local_operator_supported` | `medium` | Safe local partition path, not generalized document runtime. |
| `unstructured_backend_adapter` | `backend_internal` | `high` | Backend detail, not public backend API. |
| `partition_option_surface` | `backend_internal` | `high` | Broad options remain backend-internal. |
| `ingest_public_adapter` | `public_adapter_supported` | `medium` | Narrow ingest seam, not general public API. |
| `public_element_output` | `public_contract_supported` | `medium` | Canonical `PublicElementV1` / `elements.jsonl` output. |
| `markdown_derived_export` | `not_supported_without_phase` | `medium` | Markdown export is not canonical public output. |
| `ocr_runtime_seam` | `backend_internal` | `high` | OCR/Layout/OCR-agent seam, not VLM. |
| `vlm_document_runtime` | `future_provider_candidate` | `high` | No current VLM runtime; DeepSeek-OCR candidates remain future-only. |
| `chunking_strategy` | `local_operator_supported` | `medium` | Rule-based chunking, not route planner platform. |
| `embedding_provider_surface` | `diagnostics_or_staging_only` | `high` | No production provider/model runtime claim. |
| `vector_staging` | `diagnostics_or_staging_only` | `high` | Local vector payload staging, not vector runtime platform. |
| `source_connectors` | `local_operator_supported` | `high` | Bounded document sources, not hosted connector platform. |
| `observability_logging` | `diagnostics_or_staging_only` | `medium` | Local diagnostics, not managed telemetry. |
| `artifact_writer` | `local_operator_supported` | `medium` | Local artifacts, not durable production artifact store. |

## Canonical Output

`PublicElementV1` serialized as `elements.jsonl` remains the canonical public UNS element output. Markdown remains a future derived export only and is not a canonical public output. Vector staging artifacts are staging artifacts, not public output behavior.

## OCR And VLM Boundary

The OCR seam covers OCR/Layout/OCR-agent integration and PaddleOCR helper paths where current partition code uses them. It does not imply VLM, LocalDocumentVLM, provider/model, GPU, model download, or DeepSeek-OCR implementation behavior. DeepSeek-OCR and DeepSeek-OCR-2 remain future LocalDocumentVLM/VLMProvider candidates only.

## High-Risk Separate-Phase Surfaces

High-risk surfaces requiring explicit future phases include `unstructured_backend_adapter`, `partition_option_surface`, `ocr_runtime_seam`, `vlm_document_runtime`, `embedding_provider_surface`, `vector_staging`, and `source_connectors`.

## Non-Modification Statement

This phase added only a declarative registry, tests, inventory, report, and this note. It did not change source dispatch, partitioning, backend behavior, OCR behavior, VLM behavior, chunking, embedding, vector staging, source connectors, artifact writing, `PublicElementV1`, `elements.jsonl`, Markdown export behavior, dependencies, package manifests, `uv.lock`, API/Web/product behavior, or contracts.
