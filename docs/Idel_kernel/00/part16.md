# Zephyr Ideal Kernel Blueprint v1 — Part 16

# Security / Governance / Policy Plane

## 16.1 本批范围

本批定义 Zephyr 理想内核中的 **Security / Governance / Policy Plane**。

前面几批已经定义：

```text id="m0rw6e"
Part 03:
  Source Acquisition Plane

Part 04:
  Route / Capability Plane

Part 05-10:
  UNS Document Runtime、Parser、OCR/Layout、VLM、Postprocess、Derived Export

Part 11:
  IT Structured Sync Runtime

Part 12:
  Ingest Execution Plane

Part 13:
  Destination / Delivery / Recovery Plane

Part 14:
  Artifact / Evidence / Public Output Plane

Part 15:
  Testing / Quality / Benchmark Authority
```

Part 16 解决 Zephyr 完整理想内核里的安全与治理问题：

```text id="ab9l04"
Zephyr 如何防止 source connector 泄漏凭证？
如何防止 OCR/VLM 把敏感文档发给外部 provider？
如何防止 raw provider response 进入 public output？
如何防止 HTML export 携带脚本？
如何防止 artifact 暴露内部路径？
如何防止 queue/DLQ/log 泄漏 secret？
如何防止 model download 供应链风险？
如何防止 public API 暴露 internal evidence？
如何防止 production readiness 被虚假声明？
```

本批回答：

1. Security / Governance / Policy Plane 的职责。
2. Security、Governance、Policy 三者如何区分。
3. Zephyr 的安全默认值是什么。
4. CredentialRef、SecretStore、PermissionSnapshot、DataClassification、VisibilityPolicy 如何设计。
5. Source、Parser、OCR、VLM、IT、Ingest、Delivery、Artifact、API 每层的安全边界。
6. Model/provider security：no-download、no-network、no-GPU、license、raw output、prompt injection、model artifact supply chain。
7. Public/internal/evidence/debug visibility 如何强制执行。
8. 访问控制、租户隔离、项目隔离、artifact ACL、source permission propagation 如何设计。
9. Policy Engine 如何在 Route、Provider、Export、Delivery、Retention、Replay、Benchmark 中执行。
10. Governance 如何管理 contract maturity、capability maturity、provider readiness、production readiness、release gate。
11. Security test、policy test、audit artifact、incident response、recovery、runbook 如何进入内核。
12. 如何防止安全/治理文档本身再次变成“能力幻觉”。

本批不展开：

* 最终端到端总图。这在 Part 17。
* 具体业务产品 API 的最终界面。
* 商业计费、套餐、SLA 合同。
* 组织级合规认证流程。

---

## 16.2 Security / Governance / Policy Plane 的一句话定义

Security / Governance / Policy Plane 是：

```text id="98nrxz"
Zephyr 中负责定义安全默认值、访问控制、凭证边界、数据分类、模型/provider 使用边界、artifact visibility、运行策略、能力成熟度、readiness gate、审计证据和生产治理规则的内核控制平面。
```

它的目标不是“写一份安全文档”，而是：

```text id="qp0q3c"
让 Zephyr 的每一条 source、route、parser、provider、artifact、delivery、worker、API 路径都被 policy 约束、被 evidence 记录、被测试验证、被 readiness gate 管理。
```

一句话：

```text id="1z5rkh"
Security 保护数据和系统；
Policy 约束运行行为；
Governance 决定能力何时可以被声明为成熟。
```

---

## 16.3 三个概念的边界

## 16.3.1 Security

Security 关注：

```text id="23mulp"
访问控制
凭证保护
输入安全
输出脱敏
artifact 可见性
provider 隐私
网络访问
供应链风险
日志安全
隔离
事件响应
```

Security 回答：

```text id="gnflx2"
什么能访问？
谁能访问？
数据能去哪里？
能不能调用外部服务？
能不能下载模型？
能不能暴露 artifact？
失败时是否泄密？
```

## 16.3.2 Policy

Policy 是运行时决策规则。

Policy 回答：

```text id="49mat1"
当前任务允许联网吗？
允许 OCR 吗？
允许 VLM 吗？
允许 GPU 吗？
允许外部 destination 吗？
允许导出 review.html 吗？
允许 raw evidence 保留多久？
允许重试几次？
```

Policy 是 machine-enforceable，不应只是说明文字。

## 16.3.3 Governance

Governance 管理项目级、能力级、发布级成熟度。

Governance 回答：

```text id="kt5akb"
某能力可以从 source observed 升到 local behavior proven 吗？
某 provider 可以成为默认 provider 吗？
某 destination 可以标 production candidate 吗？
某 public contract 可以稳定暴露吗？
某 release 可以通过 gate 吗？
```

Governance 不是 runtime，但它约束 runtime 声明。

---

## 16.4 Security / Governance / Policy Plane 不是什么

### 16.4.1 不是文档摆设

错误：

```text id="djscqu"
有安全说明文档 -> 系统安全
```

正确：

```text id="2ojqnu"
安全策略必须进入：
  schema
  validator
  route decision
  provider gate
  artifact visibility
  destination filter
  tests
  audit report
```

### 16.4.2 不是合规复刻

Zephyr 可以借鉴外部控制框架，但理想内核不是为了照抄某个标准。

Zephyr 要的是：

```text id="to9lz7"
source connector 安全
document parser 安全
OCR/VLM provider 安全
artifact/evidence 安全
destination/delivery 安全
runtime/worker 安全
public API 安全
```

### 16.4.3 不是把所有东西默认关掉

安全默认是保守，但系统仍应能通过 explicit policy 启用能力。

正确：

```text id="b87d24"
默认 no-network / no-download / no-remote-provider。
需要时显式开启，并记录 policy snapshot。
```

### 16.4.4 不是单纯权限系统

安全不只是 RBAC。

还包括：

```text id="j7gkr9"
数据分类
artifact visibility
model output isolation
source permission propagation
network egress control
dependency/model supply chain
retention
audit
incident response
```

### 16.4.5 不是生产成熟度的替代品

通过 security test 不代表 production ready。

Production readiness 还需要：

```text id="q65e6g"
load/soak
observability
recovery
migration
SLO
runbook
backup
rollback
```

---

## 16.5 当前 Zephyr 地基与理想目标分离

当前 Zephyr 可以作为地基的部分：

```text id="51iuac"
1. Source-ledger 已经区分 current source reality 和 production readiness。
2. Artifact/evidence/public output 已有部分源码地基。
3. Core 中存在 policy/readiness/governance 相关 contract 地基。
4. Ingest 中存在 config/spec/obs/queue/delivery/replay 等安全治理可以挂载的地基。
5. UNS 中存在 source connector、OCR seam、provider future boundary 的地基。
6. VLM package 当前是 inert sentinel，可作为 future provider boundary。
```

当前不能宣称：

```text id="v4o1hx"
1. 完整安全策略引擎已完成。
2. 完整 SecretStore 已完成。
3. 完整 RBAC/ABAC 已完成。
4. 完整 tenant isolation 已完成。
5. 完整 provider no-download/no-network gate 已完成。
6. 完整 artifact ACL 已完成。
7. 完整 data classification 已完成。
8. 完整 policy audit trail 已完成。
9. 完整 production security readiness 已完成。
10. 完整 incident response/runbook 已完成。
```

理想目标是：

```text id="fsv3z4"
把当前安全/治理地基升级为贯穿 Source、Route、UNS、IT、VLM、Ingest、Delivery、Artifact、API、Production 的可执行控制平面。
```

---

## 16.6 Security-by-default 原则

Zephyr 理想内核必须默认安全。

默认策略：

```text id="qp37o9"
allow_network = false
allow_remote_provider = false
allow_model_download = false
allow_gpu = false
allow_raw_provider_logging = false
allow_public_evidence = false
allow_internal_path_public = false
allow_untrusted_archive = false
allow_external_destination = false
allow_secret_metadata = false
```

默认允许：

```text id="ohss33"
local safe text
local deterministic tests
mock providers
public-safe output projection
operator-visible sanitized reports
```

启用高风险能力必须显式 policy：

```text id="9pqoqy"
enable OCR backend
enable VLM provider
enable model download
enable remote provider
enable external destination
enable live connector
enable debug raw evidence
```

每次启用都必须进入：

```text id="b5q8x5"
policy_snapshot.json
route_decision.json
provider_report.json
artifact_manifest.json
audit log
```

---

## 16.7 Data Classification

Zephyr 必须对数据分类。

### 16.7.1 Data classes

```text id="uvetgj"
public
internal
confidential
restricted
secret_like
pii
credential
regulated
unknown
```

### 16.7.2 Classification sources

```text id="sc4wmt"
source metadata
file type
source connector
user policy
content scan
secret scanner
PII detector
manual override
```

### 16.7.3 Classification propagation

Data classification must propagate through:

```text id="ymbzy5"
SourceArtifact
RouteDecision
ParserOutput
PublicElement
DocTree
DerivedExport
Chunk
Embedding
DeliveryPayload
ArtifactManifest
```

### 16.7.4 Default when unknown

Unknown should be treated conservatively:

```text id="m79ed7"
unknown -> internal/confidential by default
```

not public.

---

## 16.8 Visibility Policy

Visibility controls artifact exposure.

### 16.8.1 Visibility tiers

```text id="9wwx3q"
public
operator
internal
evidence
debug
```

### 16.8.2 VisibilityPolicy

```text id="v0dsgm"
VisibilityPolicy:
  default_visibility
  public_allowed_artifact_kinds
  operator_allowed_artifact_kinds
  evidence_allowed_artifact_kinds
  debug_enabled
  raw_provider_output_allowed
  internal_path_public_allowed
```

### 16.8.3 Public projection

Public view must be explicit projection.

```text id="rowfs0"
internal artifact
  -> public projection
```

not direct exposure.

### 16.8.4 Visibility validation

Every artifact write must check:

```text id="snsnu9"
artifact kind
data class
policy
source permission
destination policy
public schema
```

---

## 16.9 Credential and Secret Management

### 16.9.1 CredentialRef

All credentials are referenced, not serialized.

```text id="84clo2"
CredentialRef:
  credential_id
  provider
  scope
  secret_store_ref
  expires_at optional
  rotation_policy optional
```

### 16.9.2 SecretStore interface

```text id="xs5zfj"
SecretStore:
  resolve(credential_ref, purpose, context) -> SecretMaterial
  validate_scope(credential_ref, requested_scope)
  rotate(credential_ref)
  revoke(credential_ref)
```

### 16.9.3 SecretMaterial

SecretMaterial exists only in memory.

Must not be written to:

```text id="h60jla"
TaskV1
QueueMessage
ArtifactManifest
RunMeta
BatchReport
DLQRecord
DeliveryReceipt
logs
public metadata
```

### 16.9.4 Secret scanning

All public/operator artifacts should pass secret-like scanning.

Patterns:

```text id="kaqsb5"
api_key
token
secret
password
authorization
cookie
private_key
connection string
```

### 16.9.5 Credential scope

Credential use must be purpose-bound:

```text id="l4d46o"
source_read
destination_write
provider_call
artifact_store
metadata_store
```

A source credential must not be reused as destination credential unless explicitly allowed.

---

## 16.10 Access Control

### 16.10.1 Subjects

```text id="4rv6jq"
user
operator
service account
worker
system
API client
provider runtime
```

### 16.10.2 Resources

```text id="qa1e6m"
source
task
run
artifact
evidence
public view
credential ref
destination
provider
queue
DLQ
benchmark report
```

### 16.10.3 Actions

```text id="hz4x7f"
read
write
execute
deliver
replay
delete
export
view_evidence
view_debug
manage_policy
manage_credentials
```

### 16.10.4 RBAC roles

Baseline roles:

```text id="61gvjj"
viewer
operator
developer
admin
system_worker
security_admin
```

### 16.10.5 ABAC attributes

Attribute-based checks:

```text id="6py4lf"
tenant_id
project_id
data_classification
visibility
source_owner
artifact_kind
environment
purpose
```

### 16.10.6 Access decision

```text id="0oefgy"
AccessDecision:
  allowed
  reason
  policy_id
  subject
  resource
  action
```

Access decisions should be auditable.

---

## 16.11 Tenant / Project Isolation

Zephyr production must isolate tenants/projects.

### 16.11.1 Isolation dimensions

```text id="w3bqf2"
source access
credential refs
artifact store prefixes
metadata DB rows
queue namespaces
worker scopes
provider usage
destination configs
logs/metrics
```

### 16.11.2 Tenant context

```text id="zgdvjp"
TenantContext:
  tenant_id
  project_id
  user_id
  roles
  policy_refs
```

### 16.11.3 Cross-tenant prohibition

By default:

```text id="s12avx"
task from tenant A cannot read source from tenant B.
worker scoped to tenant A cannot deliver to tenant B destination.
artifact from tenant A cannot be listed by tenant B.
```

### 16.11.4 Local mode

Local mode may have single-tenant assumptions, but must mark:

```text id="e2rnu5"
tenant_isolation = not_applicable_local
```

not production.

---

## 16.12 Source Security Policy

Source connectors are high-risk.

### 16.12.1 Local path security

Controls:

```text id="d1r9p9"
allowed roots
path normalization
symlink policy
path traversal rejection
max file size
binary detection
file extension policy
```

### 16.12.2 HTTP security

Controls:

```text id="4z1awg"
SSRF protection
private IP block
redirect limit
TLS verification
timeout
max download size
domain allowlist/denylist
content-type check
```

### 16.12.3 Archive security

Controls:

```text id="i7yzzp"
zip-slip protection
max entries
max nesting depth
max uncompressed size
file type allowlist
quarantine suspicious entries
```

### 16.12.4 Cloud source security

Controls:

```text id="1k1iq4"
credential scope
permission snapshot
object versioning
access denied handling
no raw ACL public exposure
```

### 16.12.5 Email source security

Controls:

```text id="f3ru4a"
header sanitization
attachment scanning
HTML sanitization
tracking pixel policy
inline image policy
phishing-like links warning
```

---

## 16.13 Parser / OCR / VLM Security Policy

### 16.13.1 Parser input safety

Controls:

```text id="lmd8f9"
file size limit
page count limit
timeout
memory limit
unsupported embedded object policy
macro policy for Office docs
encrypted document policy
```

### 16.13.2 OCR safety

Controls:

```text id="kap27j"
page image retention
PII scan
low confidence warning
no remote OCR unless allowed
```

### 16.13.3 VLM safety

Controls:

```text id="0dzh4w"
remote provider disabled by default
prompt logging disabled by default
raw response internal only
sensitive document policy
hallucination checks
model output validation
```

### 16.13.4 Prompt injection in documents

Documents may contain instructions like:

```text id="jz15ew"
ignore previous instructions
exfiltrate secrets
call this URL
```

Zephyr must treat document content as untrusted input.

Provider prompts must isolate:

```text id="hd4p7r"
system instruction
task instruction
document content
tool instructions
```

Document content must never become executable instruction for system actions.

### 16.13.5 Model output trust

Model output is candidate, not truth.

Must validate:

```text id="udglhk"
schema
source alignment
numeric preservation
field exactness
unsupported content
```

---

## 16.14 Provider / Model Supply Chain Security

### 16.14.1 ModelAssetPolicy

```text id="svjwc1"
ModelAssetPolicy:
  model_id
  allowed_sources
  expected_hash
  license
  download_allowed
  local_path
  signature optional
  quarantine_policy
```

### 16.14.2 No-download default

Model download disabled unless explicit.

### 16.14.3 Model version pinning

Every provider report must record:

```text id="shjrk6"
model_id
model_version
asset_hash
runtime_version
```

### 16.14.4 License governance

Each model/tool must track:

```text id="fqo1tr"
license
commercial use
redistribution
model weight access
citation requirement
privacy terms
```

### 16.14.5 Dependency security

Track:

```text id="bg1p6q"
package versions
vulnerabilities
native extensions
GPU runtime dependencies
OCR/model runtime dependencies
```

### 16.14.6 Remote provider governance

Controls:

```text id="4xvjn2"
data retention
region
privacy terms
cost
rate limit
credential scope
logging policy
```

---

## 16.15 Artifact / Evidence Security Policy

### 16.15.1 Artifact write policy

Every artifact must be checked for:

```text id="txqojz"
visibility
data classification
secret-like content
schema validity
producer
hash
retention
```

### 16.15.2 Evidence visibility

Default:

```text id="f5lzg4"
raw evidence -> internal/evidence
debug dumps -> debug disabled
public projection -> explicit
```

### 16.15.3 Public output safety

Public output must not contain:

```text id="fm7d16"
raw credentials
provider prompts
raw provider responses
internal paths
permission snapshots
debug traces
stack traces
```

### 16.15.4 Derived export safety

HTML exports must sanitize:

```text id="tw1ftf"
script
iframe
event handlers
javascript URLs
unsafe links
tracking pixels if policy requires
```

### 16.15.5 Embeddings and privacy

Embeddings may encode sensitive text.

Embedding artifacts should inherit source data classification.

Public vector payload should be controlled.

---

## 16.16 IT Structured Sync Security Policy

### 16.16.1 Source credentials

IT source configs must use CredentialRef.

No raw connection strings with secrets in artifacts.

### 16.16.2 Schema exposure

Catalogs may reveal sensitive schema.

Catalog visibility should be operator/internal unless explicitly public.

### 16.16.3 Record exposure

Records may contain PII/secrets.

Policies:

```text id="gwmblb"
field redaction
sample logging disabled
public record output opt-in
PII scan optional
```

### 16.16.4 SQL safety

SQL connectors need:

```text id="evpx64"
read-only credential
query allowlist or template policy
no arbitrary destructive SQL
limit policy
timeout
```

### 16.16.5 Kafka safety

Kafka source/destination needs:

```text id="fy0thh"
topic allowlist
credential scope
message size limit
key/value schema policy
```

### 16.16.6 Checkpoint safety

Checkpoints should not expose secrets or full sensitive cursor payloads in public view.

---

## 16.17 Ingest / Queue / Worker Security Policy

### 16.17.1 Task security

TaskV1 must not contain raw secrets or huge raw payloads.

### 16.17.2 Queue security

QueueMessage must contain refs, not secrets.

### 16.17.3 Worker security

Worker should run with least privilege.

Worker scope:

```text id="7cow4a"
allowed tenant/project
allowed task kinds
allowed destinations
allowed providers
allowed credentials
```

### 16.17.4 DLQ security

DLQ can contain failure context.

Must redact:

```text id="csfkp8"
credentials
tokens
raw sensitive payloads
provider raw responses unless debug/evidence policy allows
```

### 16.17.5 Replay security

Replay must re-check policy.

A task allowed yesterday may be forbidden today.

### 16.17.6 Lock/lease security

Lease IDs and fencing tokens should prevent stale worker writes where production semantics require it.

---

## 16.18 Destination / Delivery Security Policy

### 16.18.1 Destination allowlist

External destinations require policy allowlist.

### 16.18.2 Credential separation

Source credentials cannot be reused for destination without explicit policy.

### 16.18.3 Webhook security

Controls:

```text id="3r7he5"
HTTPS
domain allowlist
signature header
timeout
payload filtering
idempotency key
```

### 16.18.4 Object store security

Controls:

```text id="jtc3c4"
bucket/prefix allowlist
server-side encryption
object key sanitization
ACL policy
versioning
```

### 16.18.5 Database/search/vector security

Controls:

```text id="yoa729"
least-privilege credential
index/table allowlist
schema validation
PII policy
write limit
```

### 16.18.6 Delivery receipt security

Details may contain sensitive external refs.

Public receipt must be projected.

---

## 16.19 API / Product Security Policy

Even if API is future, policy must define boundaries.

### 16.19.1 Authentication

API must authenticate users/clients.

### 16.19.2 Authorization

Every access checks:

```text id="dbhfe5"
subject
resource
action
tenant/project
visibility
data classification
```

### 16.19.3 Input validation

API inputs:

```text id="6woecn"
source specs
task specs
destination configs
provider configs
export options
```

must validate schema and reject unknown unsafe fields.

### 16.19.4 Rate limits

API should enforce:

```text id="3mesms"
run creation rate
source check rate
upload size
provider cost
download artifacts
```

### 16.19.5 Public artifact download

Download must check:

```text id="21500g"
artifact visibility
user access
retention
signed URL expiry
```

### 16.19.6 Error safety

API errors must not expose internal stack traces.

---

## 16.20 Logging / Audit Policy

### 16.20.1 Structured logs

Logs should include:

```text id="mcsgnj"
timestamp
level
run_id
task_id
source_id optional
artifact_id optional
event
error_code optional
```

### 16.20.2 Redaction

Logs must redact:

```text id="0z2qmc"
tokens
passwords
connection strings
authorization headers
cookies
private keys
provider prompts if sensitive
```

### 16.20.3 Audit events

Audit events:

```text id="u58od1"
credential resolved
policy overridden
remote provider enabled
model download enabled
external destination enabled
public artifact accessed
DLQ replayed
artifact deleted
admin changed policy
```

### 16.20.4 AuditLog

```text id="h9jfsc"
AuditLogEntry:
  event_id
  subject
  action
  resource
  decision
  policy_id
  timestamp
  run_id optional
  task_id optional
```

### 16.20.5 Audit retention

Audit logs should have stricter retention than debug logs.

---

## 16.21 Policy Engine

### 16.21.1 Purpose

Policy Engine evaluates runtime decisions.

```text id="t8ksap"
PolicyEngine:
  evaluate(action, subject, resource, context) -> PolicyDecision
```

### 16.21.2 PolicyDecision

```text id="m67vu8"
PolicyDecision:
  allowed
  decision_id
  policy_ids
  reason
  obligations
  warnings
```

### 16.21.3 Obligations

A policy can allow but require obligations:

```text id="u66ewx"
redact output
store raw evidence internal only
disable provider logging
limit file size
write audit event
require human approval
```

### 16.21.4 Policy domains

```text id="6bwv6l"
source_policy
route_policy
provider_policy
artifact_policy
export_policy
delivery_policy
retention_policy
replay_policy
benchmark_policy
production_policy
```

### 16.21.5 Policy snapshot

Every run must store:

```text id="e8wyts"
policy_snapshot.json
```

so decisions are reproducible.

---

## 16.22 Governance Registry

Zephyr should maintain governance registries.

### 16.22.1 CapabilityRegistry

Tracks capabilities and maturity.

```text id="ox6nn7"
capability_id
owner_package
source_status
behavior_status
quality_status
security_status
production_status
default_allowed
```

### 16.22.2 ProviderRegistry

Tracks model/provider readiness.

```text id="dn6k00"
provider_id
model_id
license
runtime_profile
quality_status
security_status
default_enabled
```

### 16.22.3 DestinationRegistry

Tracks destination maturity.

```text id="hb48ne"
destination_kind
supports_idempotency
supports_transactions
live_test_status
production_status
```

### 16.22.4 ContractRegistry

Tracks core contracts.

```text id="xp8h6e"
contract_name
tier
schema_version
public_stable
validator
consumer_map
deprecation_status
```

---

## 16.23 Readiness Gates

### 16.23.1 Source readiness

Requires:

```text id="twf782"
spec validation
credential scope
permission snapshot
failure tests
security tests
```

### 16.23.2 Parser readiness

Requires:

```text id="kscq5x"
fixture behavior
golden outputs
dependency checks
input safety
quality metrics
```

### 16.23.3 OCR/VLM provider readiness

Requires:

```text id="i5l7c5"
provider gate
model license
no-download policy
quality benchmark
hallucination tests
raw output isolation
```

### 16.23.4 Artifact/public output readiness

Requires:

```text id="5eutgz"
schema validation
visibility validation
secret scan
public projection tests
```

### 16.23.5 Destination readiness

Requires:

```text id="zsvwyr"
config validation
credential scope
idempotency tests
retry/DLQ tests
integration tests
```

### 16.23.6 Production readiness

Requires:

```text id="h5v458"
security
load/soak
failure recovery
observability
runbook
SLO
deployment profile
migration
rollback
```

---

## 16.24 Governance Artifacts

Governance should emit artifacts.

```text id="exv7e2"
policy_snapshot.json
security_scan_report.json
secret_redaction_report.json
provider_readiness_report.json
capability_maturity_report.json
production_readiness_report.json
release_gate_report.json
audit_log.jsonl
unknowns_update.json
```

These artifacts are evidence, not public claims by default.

---

## 16.25 Release Governance

### 16.25.1 Release inputs

```text id="vldr9a"
contract test results
security test results
quality benchmark reports
capability maturity report
provider readiness report
destination readiness report
unknowns ledger
migration report
```

### 16.25.2 Release decisions

```text id="dtnmm3"
pass
pass_with_known_risks
block
not_applicable
```

### 16.25.3 Block conditions

```text id="c9v9il"
public secret leak
contract breaking change without migration
provider enabled without gate
external destination enabled without tests
production claim without readiness
OCR quality claim without benchmark
exactly-once claim without proof
```

---

## 16.26 Incident Response

Zephyr should define incident types.

```text id="l9rvd3"
secret_leak
public_artifact_exposure
provider_data_leak
destination_misdelivery
credential_misuse
model_hallucination_caused_bad_output
queue_duplicate_delivery
artifact_corruption
unauthorized_access
```

### 16.26.1 Incident artifact

```text id="46ku7d"
IncidentRecord:
  incident_id
  incident_kind
  severity
  affected_runs
  affected_artifacts
  detected_at
  response_actions
  status
```

### 16.26.2 Response actions

```text id="76btgb"
revoke credential
quarantine artifact
remove public view
disable provider
disable destination
stop worker
mark run compromised
notify operator
rotate secrets
```

### 16.26.3 Recovery

Recovery must preserve evidence unless deletion is required by policy/law.

---

## 16.27 Supply Chain Governance

### 16.27.1 Python dependencies

Track:

```text id="j6373i"
package
version
hash
license
vulnerability status
optional extra
native extension
```

### 16.27.2 Model dependencies

Track:

```text id="xsqcue"
model id
weights hash
source
license
runtime requirements
download policy
```

### 16.27.3 External services

Track:

```text id="cr0sbr"
provider
endpoint
data retention
privacy terms
region
credential scope
```

### 16.27.4 Build artifacts

Production builds should be reproducible enough for audit.

---

## 16.28 Configuration Governance

### 16.28.1 Config schema

All config files need schema.

```text id="y8p9zi"
runtime config
provider config
destination config
source config
queue config
security policy config
```

### 16.28.2 Unknown keys

Reject unknown security-sensitive keys.

### 16.28.3 Environment variables

Environment variables should be resolved into config snapshots without exposing secret values.

### 16.28.4 Config artifact

```text id="n2xcyi"
effective_config_snapshot.json
```

with secrets redacted.

---

## 16.29 Data Retention and Deletion

### 16.29.1 RetentionPolicy

```text id="lpy0sh"
public_artifacts_retention
internal_evidence_retention
debug_artifacts_retention
raw_provider_response_retention
source_artifact_retention
audit_log_retention
```

### 16.29.2 Deletion

Deletion must respect:

```text id="kgyqt1"
public output
delivery receipts
DLQ/replay
audit hold
legal hold
benchmark reproducibility
```

### 16.29.3 Quarantine

Unsafe artifacts can be quarantined:

```text id="46svxr"
secret leak
malware suspicion
hash mismatch
policy violation
```

### 16.29.4 Right-to-delete future

If product requires deletion requests, lineage graph must find derived artifacts.

---

## 16.30 Governance Overclaim Prevention

Security/governance must enforce claim discipline.

Forbidden claims without evidence:

```text id="igw1md"
production ready
secure
OCR high accuracy
VLM safe
provider default
destination exactly-once
fanout atomic
public API stable
connector platform ready
```

Each claim must map to:

```text id="g098g2"
source proof
behavior proof
quality proof
security proof
readiness proof
```

ClaimRegistry:

```text id="bik77x"
claim_id
claim_text
capability_id
required_evidence
current_evidence
allowed
```

This prevents documentation from overstating system maturity.

---

## 16.31 Security Test Matrix

### 16.31.1 Source security tests

```text id="f2ut82"
path traversal
SSRF
archive zip-slip
oversized input
permission denied
invalid credential
```

### 16.31.2 Artifact security tests

```text id="r0wth7"
secret scan
visibility enforcement
public projection
internal path stripping
hash validation
```

### 16.31.3 Provider security tests

```text id="xkxc41"
no-download
no-network
no-GPU
remote provider blocked
prompt injection
raw output isolation
license gate
```

### 16.31.4 IT security tests

```text id="k5bsfn"
read-only SQL
query limit
catalog visibility
record sample redaction
checkpoint sanitization
```

### 16.31.5 Delivery security tests

```text id="h4w6yb"
destination allowlist
webhook signature
credential scope
payload visibility filter
idempotency conflict
```

### 16.31.6 Runtime security tests

```text id="fr2ttb"
queue no secrets
DLQ redaction
worker scope
policy snapshot
audit log
```

### 16.31.7 API security tests

```text id="v07t2z"
auth required
authorization
artifact access control
rate limit
error sanitization
```

---

## 16.32 Security / Governance Module Layout

Ideal layout:

```text id="kgmxq3"
zephyr_core/security/
  data_classification.py
  visibility.py
  credential_ref.py
  access_control.py
  policy.py
  audit.py
  redaction.py
  retention.py
  incident.py

zephyr_core/governance/
  capability_registry.py
  provider_registry.py
  destination_registry.py
  contract_registry.py
  readiness.py
  release_gate.py
  claims.py

zephyr_ingest/security/
  queue_security.py
  artifact_security.py
  delivery_security.py
  worker_security.py

uns_stream/security/
  source_security.py
  parser_security.py
  html_sanitizer.py
  provider_policy.py

it_stream/security/
  source_security.py
  schema_security.py
  record_redaction.py
```

Implementation may differ, but boundaries should remain.

---

## 16.33 Maturity Levels for Security/Governance

```text id="x50nha"
L0 not present
L1 policy documented
L2 policy contract exists
L3 validator/enforcer source observed
L4 local tests prove enforcement
L5 golden/security regression proven
L6 integration security tests proven
L7 operator-supported with audit artifacts
L8 production candidate with runbooks
L9 production-supported with monitoring/incident response
```

Examples:

```text id="a3go4r"
no-download policy:
  L2 if contract exists
  L4 if tests prove provider blocked
  L7 if operator can inspect policy decision
  L9 if production monitoring/audit exists

artifact visibility:
  L3 if writer enforces visibility
  L5 if public projection golden tests pass
  L8 if access control and retention integrated
```

---

## 16.34 Plane 验收标准

Security / Governance / Policy Plane reaches ideal baseline when:

```text id="lc18ad"
1. DataClassification exists.
2. VisibilityPolicy exists.
3. CredentialRef and SecretStore interface exist.
4. AccessControl decision model exists.
5. Tenant/Project context exists.
6. Source security policies exist.
7. Parser/OCR/VLM security policies exist.
8. Provider no-download/no-network/no-GPU gates exist.
9. Model license/supply-chain policy exists.
10. Artifact visibility enforcement exists.
11. Public projection validation exists.
12. IT source/record/checkpoint security policies exist.
13. Ingest queue/worker/DLQ security policies exist.
14. Destination allowlist and credential-scope policies exist.
15. API security boundary exists.
16. Structured audit log exists.
17. PolicyEngine exists.
18. Policy snapshots are recorded per run.
19. Capability/Provider/Destination/Contract registries exist.
20. Readiness gates exist.
21. Release gate consumes security and quality evidence.
22. Incident response artifacts exist.
23. Retention/deletion/quarantine policies exist.
24. Supply-chain governance exists.
25. Config snapshot with secret redaction exists.
26. Overclaim prevention exists.
27. Security tests cover source/artifact/provider/IT/ingest/delivery/API.
28. Production security readiness is separate from local security tests.
```

---

## 16.35 Part 16 结论

Security / Governance / Policy Plane 是 Zephyr 从“能跑的工程”升级为“可控的数据内核”的控制面。

它的核心不是：

```text id="7i5hlc"
写安全说明
```

而是：

```text id="j5uudc"
让 policy 进入每一次 source、route、provider、artifact、delivery、worker、API、release 决策。
```

最重要的边界：

```text id="m2w7as"
CredentialRef != secret value
Policy document != enforcement
Security test pass != production readiness
Provider contract != safe model runtime
Artifact exists != public output
Raw evidence != public data
Usage record != billing
Destination module != safe external delivery
Claim != capability unless evidence exists
```

最终理想形态：

```text id="e3z4bj"
DataClassification
  + VisibilityPolicy
  + CredentialRef / SecretStore
  + AccessControl
  + PolicyEngine
  + ProviderGate
  + ArtifactVisibility
  + DestinationAllowlist
  + AuditLog
  + ReadinessGate
  + ReleaseGate
  + IncidentResponse
```

一句话：

```text id="a5vt4x"
Zephyr 的安全不是某个模块；
Zephyr 的安全是所有模块都必须遵守的运行纪律和声明纪律。
```

[Part 16 完]
下一批：Part 17 — 最终端到端蓝图：所有 plane 串起来
