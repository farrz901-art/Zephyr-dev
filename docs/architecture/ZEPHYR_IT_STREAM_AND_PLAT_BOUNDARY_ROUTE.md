# Zephyr IT-Stream And PLAT Boundary Route

## Purpose

This document records the post-CH2 route refresh. Zephyr's long-term kernel is a dual UNS + IT
kernel, not only an UNS document-processing kernel.

It also records the PLAT shell-core public boundary, and keeps Cloud/K8s/Helm as a future
deployment track rather than a current kernel-enhancement prerequisite. This document is
architecture guidance only. It does not implement runtime, contracts, adapters, providers, workers,
cloud deployment, or tests.

## Non-goals

ARCH7 does not:

- modify packages, tests, tools, dependencies, `uv.lock`, or CI
- implement IT-stream runtime
- implement PLAT runtime
- implement Web/account/auth/billing/tenant/license/quota behavior
- implement source or destination runtime
- implement MODEL/OCR/VLM/GPU runtime
- implement Cloud/K8s/Helm
- implement CH3 or a `PublicChunkV1` output adapter
- add remote SaaS provider defaults

## Current completed foundation

- ART1: recorded the Public Elements View / Machine Evidence View split.
- OSS1: recorded Unstructured OSS as a replaceable backend boundary, not Zephyr's production
  product boundary.
- EL1: added `PublicElementV1`, `PublicChunkV1`, `MachineEvidenceRefV1`, and
  `InternalElementArtifactV1` core contracts.
- CH2: split existing rule-based chunker strategy computation and gated execution through the CH1
  strategy registry without changing chunker behavior.

## IT-stream structured sync kernel boundary

`it-stream` is an Airbyte-like structured sync kernel track. It owns structured sync semantics, not
document partitioning or hidden vector processing.

IT-stream owns:

- catalog / discover
- read
- stream schema
- state checkpoint
- sync batch
- cursor / incremental state
- record normalization
- structured staging
- destination handoff
- structured_record -> text_documents / chunks projection when vector processing is explicitly
  requested

IT-stream forbids:

- partition
- OCR
- document VLM
- hidden embedder calls
- hidden vector DB calls
- structured_record -> vector destination secretly embeds
- mixing Airbyte-like record sync and UNS document processing into one module

Required explicit vector route:

```text
structured_record
-> text_documents / chunks projection
-> optional chunker
-> embedder
-> vector_stager
-> vector destination
```

Forbidden shortcut:

```text
structured_record
-> vector destination secretly embeds
```

## IT-stream future route entries

These are future current-mainline route entries, not ARCH7 implementations:

- P6K-IT1: it-stream catalog / discover / stream schema contract
- P6K-IT2: it-stream read / record envelope / state checkpoint boundary
- P6K-IT3: sync batch / cursor / incremental state runtime
- P6K-IT4: structured staging / destination handoff
- P6K-IT5: structured_record -> text_documents / chunks projection boundary
- P6K-IT6: it-stream vector handoff gate, no hidden embed
- P6K-IT-QA1: it-stream must-not-partition / must-not-hidden-embed audit

## PLAT shell-core public boundary

PLAT is the kernel's stable public-facing boundary for future Zephyr-Web-core, Zephyr-Web,
Zephyr-Pro, and Zephyr-Cloud shells.

PLAT is not Cloud/K8s/Helm. PLAT is not Web implementation. PLAT is not commercial
implementation. PLAT must keep shell-core separation.

Kernel may define only:

- public API contract
- public view contract
- shell policy reference
- credential reference
- webhook / public event schema
- workflow / job / artifact / connector public surface
- SDK / CLI compatibility surface
- shell-core separation audit

Kernel must not implement:

- user account
- login/session
- workspace membership enforcement
- tenant provisioning
- subscription
- billing
- quota
- license entitlement
- HWID
- commercial API gate
- Web route handler
- UI component
- cloud tenant provisioning
- remote SaaS provider default integration

Shell owns:

- User / Account / Workspace / Tenant
- Auth / RBAC / Session
- Secret Manager / Credential Storage
- Billing / Subscription / Quota / License
- Web API routes
- UI canvas
- Cloud deployment / tenant provisioning
- Commercial policy decisions

Kernel may only carry opaque refs:

- `actor_ref`
- `workspace_ref`
- `credential_ref`
- `policy_context_ref`
- `external_secret_ref`
- `tenant_ref` as opaque string only, if needed

Kernel can validate formats, propagate refs, and record audit fields. Kernel cannot authorize,
rate-limit, bill, enforce subscription, resolve secrets, provision tenants, or make commercial
decisions.

## PLAT future route entries

These are future current-mainline boundary entries, not ARCH7 implementations.

Bundle-PLAT-A:

- P6K-PLAT1: Public API contract boundary
- P6K-PLAT2: Public Job / Run / Artifact View contract
- P6K-PLAT3: Shell policy reference boundary
- P6K-PLAT4: CredentialRef / SecretRef contract
- P6K-PLAT-QA1: Shell-Core separation audit

Bundle-PLAT-B:

- P6K-PLAT5: Workflow template / preset / UI data model boundary
- P6K-PLAT6: Webhook / notification public event contract
- P6K-PLAT7: SDK / CLI compatibility surface
- P6K-PLAT8: Release profile / compatibility surface

PLAT should not be inserted before ART1 / EL1. PLAT may be planned after the ART / OSS / EL / CH
front-loaded correction, before or around SRC / DEST identity, and before MODEL/OCR/VLM runtime
implementation.

## MODEL / OCR / VLM route policy

Zephyr's product route is local / domestic / self-hostable first. Foreign SaaS model APIs are not
default paths. OpenAI, Anthropic, Google, Bedrock, Vertex, and similar remote providers are future
optional adapters only. Remote providers require explicit live-provider gates and are disabled by
default.

OCR path:

- Preferred OCR-agent path is PaddleOCR agent / PaddleOCR pipeline.
- PaddleOCR belongs to OCR/Layout/OCR-agent path.
- PaddleOCR must not be named or treated as VLM.
- Windows-native PaddleOCR is not the production main path.
- Docker/Linux worker is the preferred future planning target.

VLM path:

- Preferred local VLM/document-understanding planning target is DeepSeek-OCR / DeepSeek-OCR family.
- Treat DeepSeek-OCR as a LocalDocumentVLM / VLMProvider candidate, not OCRAgent.
- Do not download model weights, add dependencies, or integrate runtime in early phases.
- Exact model ids must be verified from model card/repo during MODEL/VLM planning, not asserted in
  ARCH7.

GPU path:

- GPU support is separate optional acceleration.
- Do not mix GPU dependencies into ART1 / OSS1 / EL1 / CH2 / ARCH7.
- GPU belongs to MODEL / VLM / OCR worker phases.
- Future profile vocabulary may include `local_cpu`, `local_gpu`, `docker_gpu`, `k8s_gpu`, and
  `remote_api`.

## Cloud / K8s / Helm future track

Cloud/K8s/Helm is not a current kernel enhancement prerequisite.

Current phases must not introduce:

- Kubernetes
- Helm
- HPA / KEDA
- GPU node pool
- Ingress
- Service
- PVC
- Secret Manager
- ConfigMap
- cloud tenant provisioning
- cloud artifact store implementation

Future Cloud track:

- P6K-CLOUD1: cloud deployment planning gate
- P6K-CLOUD2: container image / runtime profile boundary
- P6K-CLOUD3: artifact store / metadata store abstraction
- P6K-CLOUD4: Helm chart boundary / values schema
- P6K-CLOUD5: K8s worker deployment model
- P6K-CLOUD6: GPU node profile / VLM worker scheduling
- P6K-CLOUD7: ConfigMap / Secret / provider credential boundary
- P6K-CLOUD8: observability stack integration
- P6K-CLOUD9: upgrade / migration / rollback policy

Cloud entry conditions:

- Public Elements View / Machine Evidence View stable
- Unstructured OSS boundary stable
- IT-stream boundary stable
- Source/Destination identity stable
- Model/OCR/VLM provider boundary stable
- Worker/cache/backpressure boundary stable
- PLAT shell-core boundary stable

## Revised post-CH2 route

Compact recommended route:

- ARCH7 route refresh
- IT-stream boundary track
- PLAT shell-core boundary track
- SRC / DEST identity
- CH3 only after route refresh, as PublicChunk-compatible output adapter if still appropriate
- MODEL / OCR / LAYOUT / VLM planning, local/domestic/self-hostable first
- JOB / WORKER / CACHE / BP
- Cloud/K8s/Helm future track only

Do not blindly proceed from CH2 to CH3 without acknowledging IT-stream and PLAT insertion points.

## Original EPIC -> route implication crosswalk

Original EPIC-A~K names and official names are preserved. Refreshed capability planes remain
crosswalk categories only; they do not rename, replace, supersede, or reorder EPIC-A~K.

| original EPIC | official EPIC name | ARCH7 route implication |
| --- | --- | --- |
| EPIC-A | Architecture Hygiene | Keep package-boundary and route-refresh docs/audits narrow. |
| EPIC-B | Controlled Local Runtime | Preserve controlled local execution as the kernel runtime base. |
| EPIC-C | Source Artifact System | Plan SRC identity after ARCH7 without shell or cloud leakage. |
| EPIC-D | UNS Partition / OCR / Element Normalization | Keep OCR/Layout/VLM separated under UNS planning. |
| EPIC-E | Chunking System | CH3 may follow only after acknowledging IT-stream and PLAT insertion points. |
| EPIC-F | Embedding / Vector / Destination | Require explicit projection/embed/stage routes; destinations must not secretly embed. |
| EPIC-G | Enrich: Extract / Table / Image / NER | Keep Enrich as category-level planning, not a mega-module. |
| EPIC-H | IT-stream Sync Kernel | Formal current long-mainline IT-stream structured sync kernel route. |
| EPIC-I | Local Release / Observability / Operator Runtime | Adjacent to PLAT boundary, but shell/commercial runtime remains outside kernel. |
| EPIC-J | Model Provider / AI Runtime Kernel | Local/domestic/self-hostable first; remote providers optional and gated. |
| EPIC-K | Cloud Native / Kubernetes Runtime Kernel | Future Cloud/K8s/Helm track, not current kernel tasks. |

## Guardrails

- No packages changed by ARCH7.
- No tools changed by ARCH7.
- No tests changed by ARCH7.
- No runtime changed by ARCH7.
- No contracts changed by ARCH7.
- No dependency or `uv.lock` changed by ARCH7.
- No Web/account/auth/billing/tenant/license/quota/commercial gate.
- No Cloud/K8s/Helm.
- No provider/model/OCR/VLM/GPU runtime.
- No CH3 implementation.
