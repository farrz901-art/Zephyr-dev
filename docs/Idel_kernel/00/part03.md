# Zephyr Ideal Kernel Blueprint v1 — Part 03

# Source Acquisition Plane：UNS 与 IT 双 Source 体系

## 3.1 本批范围

本批定义 Zephyr 理想内核中的 **Source Acquisition Plane**。

Source Acquisition Plane 是 Zephyr 的输入层。它负责把外部世界中的文档、文件、页面、数据库、消息流、API、对象存储、知识库、协作平台、邮件、归档包等输入，转成 Zephyr 内核可处理、可追踪、可校验、可回放的 source artifact。

本批解决几个核心问题：

1. Source 不只属于 IT 流，UNS 流也有 Source Connector。
2. UNS Source 和 IT Source 的语义完全不同，不能混为一套。
3. Source Acquisition 不是 parser，不是 sync，不是 delivery，不是 API。
4. Source Acquisition 必须先解决 identity、materialization、credential、permission、version、hash、metadata、failure、security。
5. 同一个物理文件可以根据任务意图走 UNS，也可以走 IT。
6. Source Connector 的存在不等于 hosted connector platform。
7. Source Acquisition 的理想目标是让后续 Route / UNS / IT / Ingest 都能基于稳定 source artifact 工作，而不是各包自行偷拿外部输入。

本批不展开：

* UNS parser 如何解析 PDF/DOCX/HTML/Image。
* IT read runtime 如何做 checkpoint/incremental。
* OCR/VLM 如何处理文档。
* Ingest runner/worker 如何执行。
* Destination 如何交付。
* Public API 如何暴露 source。

这些在后续 Part 展开。

---

## 3.2 Source Acquisition Plane 的一句话定义

Source Acquisition Plane 是：

```text id="3d1ilb"
Zephyr 中负责发现、获取、识别、校验、版本化、物化和登记输入数据的内核输入层。
```

它将外部输入转成内部稳定对象：

```text id="e73kb0"
External Source
  -> SourceIdentity
  -> SourceArtifact
  -> SourceMetadata
  -> PermissionSnapshot
  -> CredentialRef
  -> MaterializedInput
  -> RouteCandidate
```

它的最终目标不是“读到文件”这么简单，而是：

```text id="pp8l60"
让每一个进入 Zephyr 的输入都有身份、来源、版本、权限、hash、类型、大小、时间、失败原因和可追踪 artifact。
```

---

## 3.3 Source Acquisition Plane 不是什么

### 3.3.1 Source Acquisition 不是 parser

Source Acquisition 负责拿到输入，不负责最终解析内容。

错误：

```text id="6p774d"
HTTP document source 下载 HTML 后，直接承担 HTML parser 的全部职责。
```

正确：

```text id="0xo32o"
HTTP document source 下载和登记 HTML SourceArtifact。
Route 决定是否走 UNS HTML parser。
UNS parser 负责解析 HTML。
```

### 3.3.2 Source Acquisition 不是 sync runtime

IT Source 可以支持结构化读取，但 Source Acquisition 本身不应该把完整 sync runtime 和 connector platform 混进来。

错误：

```text id="6f126f"
PostgreSQL source file exists
=> Zephyr 已经有完整 PostgreSQL sync platform。
```

正确：

```text id="47b11i"
PostgreSQL source reader 是 IT Source Acquisition / bounded read 地基。
完整 sync 仍需要 check、discover、catalog、configured catalog、read、state、checkpoint、resume、write policy。
```

### 3.3.3 Source Acquisition 不是 credential system

Source 可以引用 credential，但不能持有 raw secret。

正确做法：

```text id="rxesw7"
CredentialRef:
  provider
  secret_id
  scope
  redaction_policy
```

禁止：

```text id="ha5np8"
raw API key
raw password
raw OAuth token
raw cookie
raw private key
```

进入 artifact、metadata、public output。

### 3.3.4 Source Acquisition 不是 hosted connector marketplace

UNS 或 IT 有 source reader，不代表有 hosted connector platform。

Source Connector 成熟度必须分层：

```text id="imxry9"
source module exists
bounded local source reader
operator-supported source connector
production candidate connector
hosted connector platform
connector marketplace
```

不能跳级。

---

## 3.4 UNS Source 与 IT Source 的根本区别

Zephyr 必须明确区分两套 Source 语义。

## 3.4.1 UNS Source

UNS Source 的对象是：

```text id="o0a6os"
document-like input
file-like input
page-like input
attachment-like input
image-like input
web-page-like input
knowledge-base-page-like input
```

UNS Source 的核心问题是：

```text id="xy2al5"
这个文档是什么？
从哪里来？
版本是什么？
文件类型是什么？
大小多少？
能否下载或导出？
是否有附件？
是否有权限信息？
是否要物化为本地文件？
是否要展开 nested documents？
```

UNS Source 输出一般是：

```text id="z6m5vz"
DocumentSourceArtifact
FileSourceArtifact
PageSourceArtifact
AttachmentSourceArtifact
ImageSourceArtifact
ArchiveSourceArtifact
```

## 3.4.2 IT Source

IT Source 的对象是：

```text id="lbf0sr"
record stream
table
collection
topic
API page
database query result
structured file
event log
message stream
```

IT Source 的核心问题是：

```text id="vkz6zj"
这个 source 有哪些 stream？
schema 是什么？
primary key 是什么？
cursor 是什么？
支持 full refresh 还是 incremental？
当前 checkpoint 是什么？
如何 resume？
如何处理 schema drift？
如何处理 delete/tombstone？
```

IT Source 输出一般是：

```text id="e039le"
StructuredSourceSpec
StructuredStream
StructuredRecordBatch
StructuredCheckpoint
StructuredCatalog
StructuredReadResult
```

## 3.4.3 同一输入可能有双重身份

某些输入既可以走 UNS，也可以走 IT。

典型例子：

```text id="1phkzl"
CSV
  UNS: 当成文档表格，输出 Table element / HTML table
  IT: 当成 records，输出 record envelopes

XLSX
  UNS: 当成 spreadsheet document，保留 sheet/table/format
  IT: 当成 structured table source，按 rows 输出 records

JSON
  UNS: 当成 document blob 或配置文档
  IT: 当成 records/messages/source spec

HTML
  UNS: 当成页面文档
  IT: 当成 table feed 或 structured scrape source candidate

Email
  UNS: 当成文档正文 + 附件
  IT: 当成 message event stream candidate
```

所以 Source Acquisition 不能只按扩展名定流。必须将 source facts 交给 Route / Capability Plane 决策。

---

## 3.5 Source Acquisition 的统一生命周期

所有 source，无论 UNS 还是 IT，都应遵循统一生命周期。

```text id="9ztb2r"
1. Declare
2. Validate
3. Check
4. Discover
5. Materialize / Read
6. Fingerprint
7. Register
8. Emit SourceArtifact
9. Route Candidate
10. Cleanup / Retention
```

### 3.5.1 Declare

定义 source spec。

```text id="z2uyy5"
source_kind
source_uri
credential_ref
options
scope
expected_type
max_size
recursion_policy
attachment_policy
```

### 3.5.2 Validate

只做本地结构校验，不触碰外部服务。

```text id="e805qh"
required fields
field types
enum values
secret field placement
path safety
URL safety
credential ref shape
```

### 3.5.3 Check

连接性或可访问性检查。

UNS check：

```text id="hz8vux"
local file exists
object exists
HTTP reachable
Drive file accessible
Confluence page accessible
Git ref/path accessible
permission snapshot retrievable
```

IT check：

```text id="266yda"
database connect
API auth
Kafka broker reachable
MongoDB collection accessible
ClickHouse query valid
schema permission exists
```

### 3.5.4 Discover

UNS discover：

```text id="5b50im"
folder listing
archive entries
email attachments
Google Drive folder files
Confluence child pages
Git tree entries
object store prefix listing
```

IT discover：

```text id="q2or48"
streams
tables
collections
topics
schemas
primary keys
cursor candidates
supported sync modes
```

### 3.5.5 Materialize / Read

UNS materialize：

```text id="2j4ajc"
download file
export cloud doc to file
clone/read git blob
fetch HTML page
extract archive
store temporary local path
write source artifact manifest
```

IT read:

```text id="7jgs9p"
read records
page API
query DB
consume bounded Kafka range
fetch MongoDB documents
return record batch
emit checkpoint
```

### 3.5.6 Fingerprint

All sources require identity evidence:

```text id="jso0z3"
sha256
size_bytes
modified_at
etag
version_id
source revision
row count candidate
schema hash
permission hash
```

### 3.5.7 Register

Create internal source artifact entry.

```text id="g6sy0j"
source_artifact_id
source_id
source_kind
artifact_kind
materialized_path_or_uri
metadata
credential_ref
permission_snapshot_ref
content_hash
```

### 3.5.8 Emit SourceArtifact

UNS emits `DocumentSourceArtifact`.

IT emits `StructuredSourceArtifact` or `StructuredReadArtifact`.

### 3.5.9 Route Candidate

After source acquisition, the source is ready for route decision.

### 3.5.10 Cleanup / Retention

Temporary materialized files must have retention policy.

```text id="5sddkx"
delete after run
retain for replay
retain for audit
retain by artifact store policy
```

---

## 3.6 UNS Source Connector System

UNS Source Connectors acquire document-like inputs.

### 3.6.1 UNS Source Connector base interface

Ideal interface:

```text id="t4j00m"
DocumentSourceConnector:
  validate_spec(spec) -> ValidationResult
  check(spec, credential_ref) -> SourceCheckResult
  discover(spec, credential_ref) -> DocumentDiscoveryResult
  materialize(item, credential_ref, output_dir) -> DocumentSourceArtifact
  fingerprint(artifact) -> SourceFingerprint
```

### 3.6.2 UNS SourceArtifact

Ideal shape:

```text id="wt1h6o"
DocumentSourceArtifact:
  schema_version
  source_artifact_id
  source_id
  source_kind
  source_uri
  parent_source_artifact_id
  filename
  extension
  mime_type
  detected_mime_type
  size_bytes
  content_sha256
  etag
  modified_at
  created_at
  version_id
  local_path
  object_uri
  credential_ref
  permission_snapshot_ref
  attachment_refs
  archive_entry_path
  warnings
  materialization_status
```

### 3.6.3 UNS local file source

Purpose:

```text id="sxzioz"
Local file / local folder ingestion.
```

Must handle:

```text id="sh85w5"
path traversal
symlink policy
max file size
extension allowlist
mime sniffing
hash calculation
folder recursion
hidden files
unsupported files
```

Failure modes:

```text id="y81ty7"
file_not_found
permission_denied
too_large
unsupported_extension
hash_mismatch
binary_rejected
path_traversal_rejected
```

### 3.6.4 UNS upload source

Purpose:

```text id="8kpzr5"
User-uploaded file to Zephyr API/product.
```

Must handle:

```text id="oa29ph"
upload stream
temporary storage
virus/malware scanning hook
file size limit
content hash
original filename
safe filename
tenant isolation
```

### 3.6.5 UNS HTTP document source

Purpose:

```text id="i6i3dt"
Fetch a document from HTTP/HTTPS URL.
```

Must handle:

```text id="o7pvmn"
GET/HEAD
redirect policy
content-type
content-length
filename from header
timeout
max bytes
SSRF protection
domain allowlist/denylist
TLS verification
auth header via credential ref
```

Must not become:

```text id="3uvfv3"
web crawler
browser renderer
site mirror
unbounded scrape engine
```

unless explicitly promoted.

### 3.6.6 UNS S3 / object store source

Purpose:

```text id="o1t2d9"
Fetch object by bucket/key/version.
```

Must handle:

```text id="yqofez"
bucket
key
version_id
etag
content length
object metadata
credential ref
range read optional
prefix listing optional
```

Failure modes:

```text id="e0vhmu"
object_not_found
access_denied
bucket_not_found
version_not_found
credential_invalid
```

### 3.6.7 UNS Git source

Purpose:

```text id="1k4lkd"
Fetch file/blob from Git repository.
```

Must handle:

```text id="a5z95t"
repo URL
ref
path
commit SHA
submodule policy
large file policy
binary rejection
archive materialization
```

Must not become:

```text id="xa7gqz"
full VCS platform
workspace sync service
CI trigger service
```

### 3.6.8 UNS Google Drive source

Purpose:

```text id="ei24gc"
Fetch/export Drive files.
```

Must handle:

```text id="7es9jx"
file id
folder id
mime type
export format
native Google Docs export
permissions
modified time
owner
shared drive
attachment-like related files
```

Materialization:

```text id="w6sh49"
Google Doc -> DOCX/PDF/HTML/TXT
Google Sheet -> XLSX/CSV/PDF
Google Slide -> PPTX/PDF
binary file -> original
```

### 3.6.9 UNS Confluence source

Purpose:

```text id="j6h633"
Fetch Confluence page as document.
```

Must handle:

```text id="tyqeh0"
space
page id
title
version
body.storage
body.export_view
attachments
child pages
permissions
last updated
```

Must produce:

```text id="wbyemr"
HTML document artifact
attachment artifacts
page metadata
```

### 3.6.10 UNS SharePoint / OneDrive source

Purpose:

```text id="y0dfdf"
Fetch enterprise documents from Microsoft ecosystem.
```

Must handle:

```text id="ycwf2c"
site
drive
item id
path
version
permissions
Office file export
large file
tenant isolation
```

### 3.6.11 UNS Notion source

Purpose:

```text id="qt39na"
Fetch Notion pages/databases as document-like artifacts.
```

Must handle:

```text id="ajzxgc"
page tree
blocks
database rows
attachments
markdown/html export
permissions
modified time
```

### 3.6.12 UNS Dropbox source

Purpose:

```text id="1nxdmo"
Fetch files/folders from Dropbox.
```

Must handle:

```text id="f9be4k"
file id/path
rev
shared link
folder listing
metadata
download
```

### 3.6.13 UNS Email / IMAP source

Purpose:

```text id="edcqbn"
Fetch emails as documents.
```

Must handle:

```text id="a2zfgz"
message id
thread id
subject
from/to/cc/bcc
date
plain body
HTML body
attachments
inline images
headers
mailbox/folder
```

UNS email output should include:

```text id="b6saky"
email document artifact
body artifact
attachment artifacts
header metadata
```

### 3.6.14 UNS Web page source

Purpose:

```text id="v3ofid"
Fetch web page as document.
```

Must handle:

```text id="u15jfi"
HTML
title
canonical URL
content-type
charset
main content extraction optional
linked assets policy
```

Must not become full crawling unless explicit crawler phase.

### 3.6.15 UNS Archive source

Purpose:

```text id="4nmuzg"
Handle zip/tar archive containing nested documents.
```

Must handle:

```text id="n01ifj"
archive entries
path traversal
nested depth
max total size
file count limit
unsupported entries
parent-child provenance
```

---

## 3.7 IT Source Connector System

IT Source Connectors acquire structured records.

### 3.7.1 IT Source Connector base interface

Ideal interface:

```text id="bl8ia3"
StructuredSourceConnector:
  spec() -> ConnectorSpec
  check(config, credential_ref) -> CheckResult
  discover(config, credential_ref) -> Catalog
  read(configured_catalog, state, credential_ref) -> Iterator[RecordOrStateOrLog]
```

### 3.7.2 IT source spec

```text id="epk5fa"
StructuredSourceSpec:
  source_kind
  config_schema
  secret_fields
  supported_sync_modes
  supported_destination_modes
  supported_cursor_types
  supports_discover
  supports_incremental
  supports_schema_drift
  supports_deletes
```

### 3.7.3 IT check

Check must classify:

```text id="ov3kou"
ok
auth_failed
network_failed
permission_denied
config_invalid
source_unavailable
rate_limited
unknown_error
```

### 3.7.4 IT discover

Discover must output:

```text id="b35bhc"
stream
namespace
json_schema
primary_key
cursor_field
supported_sync_modes
source_defined_cursor
field metadata
```

### 3.7.5 IT read

Read emits:

```text id="qhrgs5"
record
state
log
trace/error candidate
```

### 3.7.6 IT local JSON source

Purpose:

```text id="najqij"
Local structured fixture / records.
```

Support:

```text id="he9ebw"
legacy JSON shape
Airbyte-like message JSON
records array
state/log messages
```

### 3.7.7 IT HTTP cursor source

Purpose:

```text id="kyy1sm"
Read paginated JSON API.
```

Must handle:

```text id="u5bs5c"
URL
headers via credential ref
pagination
cursor field
next token
max pages
retryable statuses
rate limit
timeout
```

### 3.7.8 IT PostgreSQL source

Purpose:

```text id="fs3kym"
Read table/query incrementally.
```

Must handle:

```text id="x0vu88"
DSN credential ref
schema/table
selected columns
primary key
cursor column
watermark
where clause
limit
ordering
type conversion
```

Must not claim CDC unless WAL/log-based CDC implemented.

### 3.7.9 IT MySQL source

Same conceptual requirements as PostgreSQL:

```text id="v6oob5"
table/query
primary key
cursor field
incremental mode
type mapping
timezone handling
```

CDC is separate.

### 3.7.10 IT SQLite source

Useful for local/operator structured source:

```text id="pa6f48"
file path
table
query
cursor column
local-only profile
```

Must not be production connector by default.

### 3.7.11 IT ClickHouse source

Purpose:

```text id="w4n0nw"
Analytical source read/query.
```

Must handle:

```text id="m6uc8p"
query
window
watermark
ORDER BY
limit
cluster considerations
types
```

### 3.7.12 IT MongoDB source

Purpose:

```text id="u7fccz"
Incremental document collection read.
```

Must handle:

```text id="e6zz3h"
collection
filter
sort
cursor field
ObjectId / timestamp cursor
projection
batch size
```

Change streams are separate future mode.

### 3.7.13 IT Kafka / Redpanda source

Purpose:

```text id="ejmspu"
Bounded topic/partition/offset read.
```

Must handle:

```text id="m2xtcz"
topic
partition
start_offset
end_offset
consumer config
key/value deserialization
timestamp
headers
```

Consumer group ownership / rebalance is production runtime, not basic source read.

### 3.7.14 IT S3 CSV/JSON/NDJSON source

Structured object source.

Must handle:

```text id="mh63ps"
bucket/key/prefix
format
schema inference
header row
delimiter
encoding
compression
partition discovery
```

### 3.7.15 IT SaaS connector source

Future platform class.

Must support:

```text id="1z5ru5"
spec
check
discover
read
state
rate limit
auth refresh
backoff
schema drift
```

Cannot be declared from simple HTTP reader alone.

---

## 3.8 Source Identity Model

Every source must have stable identity.

### 3.8.1 Common fields

```text id="6boqwv"
source_id
source_kind
connector_id
external_id
uri
namespace
version
credential_ref
permission_snapshot_ref
created_at
modified_at
content_hash
metadata_hash
```

### 3.8.2 UNS identity

```text id="tbggzk"
document_id
file_artifact_id
filename
extension
mime_type
size_bytes
sha256
etag
version_id
parent_document_id
attachment_id
archive_entry_path
```

### 3.8.3 IT identity

```text id="d0mycb"
stream_id
stream_name
namespace
schema_hash
primary_key
cursor_field
checkpoint_id
source_position
record_id
```

### 3.8.4 Identity rules

```text id="8mro8s"
1. No raw secret in ID.
2. Deterministic where possible.
3. Stable across retry.
4. Includes source-specific version when available.
5. Supports lineage.
6. Supports dedupe.
7. Path-safe when used in filesystem.
```

---

## 3.9 Source Permission Snapshot

UNS and IT source should support permission evidence when available.

### 3.9.1 UNS permission snapshot

```text id="zqjfj5"
owner
shared_with
visibility
drive permissions
confluence restrictions
git access mode
s3 bucket/object ACL
email mailbox scope
```

### 3.9.2 IT permission snapshot

```text id="t9qlpc"
database user
schema privileges
table privileges
API scopes
Kafka ACL
MongoDB role
ClickHouse grants
```

### 3.9.3 Public output rule

Permission snapshot is machine evidence by default, not public metadata.

---

## 3.10 CredentialRef Model

CredentialRef must be opaque.

```text id="njwxi6"
CredentialRef:
  credential_id
  provider
  scope
  secret_store_ref
  redaction_policy
  expires_at optional
```

Forbidden:

```text id="bvi0lr"
raw token
raw password
raw private key
raw cookie
raw OAuth refresh token
```

### 3.10.1 Credential usage

Source connector receives credential material only at runtime from secret store.

Artifacts only store:

```text id="9g5j86"
credential_ref
credential_scope
credential_provider
```

not secret values.

---

## 3.11 Source Materialization

### 3.11.1 UNS materialization

UNS source usually materializes to file-like artifact.

```text id="7rp39k"
downloaded file
exported file
git blob file
archive extracted file
email body file
attachment file
HTML file
image file
PDF file
```

### 3.11.2 IT materialization

IT source may not materialize full raw input; it may stream records.

```text id="4lzwnz"
record batch
checkpoint
read result
staging artifact
```

### 3.11.3 Materialization policy

Must specify:

```text id="qm0ekm"
temp vs persistent
retention
hash
visibility
cleanup
replay availability
```

---

## 3.12 Source Security

All source connectors must enforce security.

### 3.12.1 Local path security

```text id="sxsx9t"
path traversal rejection
symlink policy
absolute path policy
allowed roots
max size
binary detection
```

### 3.12.2 HTTP security

```text id="ov1ci6"
SSRF protection
redirect limit
domain allowlist/denylist
private IP blocking
TLS verification
timeout
max download size
content-type validation
```

### 3.12.3 Archive security

```text id="55jbor"
zip-slip protection
nested depth limit
file count limit
total uncompressed size limit
unsupported entry policy
```

### 3.12.4 Credential security

```text id="2h9atk"
no raw credential in artifact
no credential in logs
no credential in public metadata
credential ref only
```

---

## 3.13 Source Failure Taxonomy

Source failures must use unified error categories.

```text id="mdrgxd"
source_spec_invalid
credential_missing
credential_invalid
permission_denied
not_found
timeout
rate_limited
too_large
unsupported_type
hash_mismatch
mime_mismatch
network_error
external_service_error
materialization_failed
archive_extraction_failed
schema_discovery_failed
```

Each failure must record:

```text id="p6u4z0"
error_code
retryable
public_message
operator_detail
source_ref
credential_ref redacted
timestamp
```

---

## 3.14 Source Artifacts

### 3.14.1 DocumentSourceArtifact

```text id="8ka0sz"
DocumentSourceArtifact:
  schema_version
  artifact_kind = document_source_artifact
  artifact_id
  source_id
  source_kind
  filename
  extension
  mime_type
  detected_mime_type
  size_bytes
  sha256
  materialized_path_or_uri
  source_uri
  modified_at
  version_id
  permission_snapshot_ref
  credential_ref
  parent_artifact_ref
  attachment_refs
  warnings
```

### 3.14.2 StructuredSourceArtifact

```text id="k2lq1w"
StructuredSourceArtifact:
  schema_version
  artifact_kind = structured_source_artifact
  artifact_id
  source_id
  connector_kind
  stream_name
  namespace
  schema_hash
  primary_key
  cursor_field
  read_mode
  checkpoint_ref
  record_count
  records_artifact_ref
  logs_artifact_ref
  state_artifact_ref
```

### 3.14.3 PermissionSnapshotArtifact

```text id="9yurfj"
PermissionSnapshotArtifact:
  source_id
  snapshot_id
  permission_kind
  principal_summary
  visibility
  raw_permission_evidence_internal
  hash
```

### 3.14.4 SourceDiscoveryArtifact

```text id="aojhns"
SourceDiscoveryArtifact:
  source_id
  discovered_items
  discovered_streams
  schemas
  warnings
  unsupported_items
```

---

## 3.15 Source to Route Handoff

Source Acquisition does not decide final processing alone. It emits route candidates.

```text id="z8lrh3"
SourceArtifact
  -> RouteCandidate:
       source_artifact_id
       inferred_input_kind
       detected_filetype
       detected_mime
       structured_candidate
       document_candidate
       size
       risk_flags
       recommended_flow_candidates
```

Example:

```text id="8kszcf"
xlsx file:
  document_candidate = true
  structured_candidate = true
  recommended_flow_candidates = [UNS_SPREADSHEET_DOCUMENT, IT_TABULAR_RECORDS]
```

Route Plane decides based on task intent.

---

## 3.16 Source Connector Maturity Levels

Each source connector must have a maturity status.

```text id="49egva"
L0 not_present
L1 planned
L2 module_exists
L3 source_implementation_observed
L4 local_behavior_proven
L5 fixture/golden proven
L6 operator_supported
L7 production_candidate
L8 production_supported
```

Example:

```text id="krorcd"
UNS HTTP document source:
  module_exists + source implementation observed
  live behavior unknown until integration tests

IT PostgreSQL source:
  source implementation observed
  production CDC not supported unless separate implementation
```

---

## 3.17 Source Connector Test Requirements

### 3.17.1 Source unit tests

```text id="2w513h"
spec validation
identity normalization
hash calculation
metadata extraction
failure classification
```

### 3.17.2 Source fixture tests

```text id="f4insn"
local file
folder
archive
email sample
JSON source
CSV source
database fixture
HTTP mock
```

### 3.17.3 Mock integration tests

```text id="6i6ybm"
mock HTTP server
mock S3
mock Git repo
mock Drive API
mock Confluence API
mock PostgreSQL
mock MongoDB
mock Kafka
```

### 3.17.4 Live tests

Live tests are optional and must be marked:

```text id="9g7j13"
auth_service_live
source_live
slow
external
```

They must not run in normal local gate.

---

## 3.18 Source Connector Observability

Each source operation should emit:

```text id="btj39j"
source_check_started
source_check_completed
source_discover_started
source_discover_completed
source_materialize_started
source_materialize_completed
source_read_started
source_read_completed
source_failure
```

Metrics:

```text id="qe7gsg"
source_bytes_read
source_records_read
source_files_discovered
source_download_latency
source_check_latency
source_error_count
source_retry_count
```

---

## 3.19 Source Connector Retry Policy

Retry should be source-specific.

### Retryable

```text id="bwft5o"
timeout
rate limit
transient network error
temporary external service error
database connection reset
broker unavailable
```

### Non-retryable

```text id="xt5f2d"
invalid config
permission denied
not found
unsupported file type
hash mismatch
schema incompatible
credential invalid unless refreshed
```

Retry evidence must be recorded.

---

## 3.20 UNS Source Examples

### 3.20.1 Local PDF document

```text id="hu2y1s"
local file path
  -> validate path
  -> sniff mime
  -> hash
  -> DocumentSourceArtifact
  -> RouteCandidate(pdf, document_candidate=true)
```

### 3.20.2 Google Drive folder

```text id="4g07r5"
drive folder id
  -> check credential
  -> list files
  -> export native docs
  -> create one DocumentSourceArtifact per file
  -> preserve parent folder provenance
```

### 3.20.3 Confluence page with attachments

```text id="nkceae"
page id
  -> fetch page body
  -> materialize HTML
  -> fetch attachments if allowed
  -> parent page artifact
  -> child attachment artifacts
```

### 3.20.4 Email with attachments

```text id="tzj81c"
message id
  -> fetch headers/body
  -> create email document artifact
  -> create attachment artifacts
  -> preserve thread/message metadata
```

---

## 3.21 IT Source Examples

### 3.21.1 PostgreSQL incremental

```text id="duf77k"
config
  -> check connection
  -> discover table schema
  -> configured catalog selects table/cursor
  -> read rows where cursor > previous_cursor
  -> emit record envelopes
  -> emit checkpoint
```

### 3.21.2 HTTP cursor API

```text id="vifqs4"
URL + cursor param
  -> check auth
  -> read pages
  -> parse records
  -> next cursor
  -> checkpoint
```

### 3.21.3 Kafka bounded offset

```text id="s5yn79"
topic/partition/start/end offset
  -> consume bounded messages
  -> record envelope
  -> offset checkpoint
```

### 3.21.4 MongoDB incremental

```text id="x5n1mm"
collection + cursor field
  -> query sorted documents
  -> record envelope
  -> checkpoint cursor
```

---

## 3.22 Source Boundary with Ingest

Ingest should not fetch arbitrary source internals directly.

Correct:

```text id="g2vzup"
Ingest creates TaskV1 with SourceArtifact / DocumentRef / StructuredSourceRef.
FlowProcessor calls UNS or IT public facade.
UNS/IT own source-specific behavior.
Ingest records artifacts and delivery.
```

Incorrect:

```text id="3oa4r8"
Ingest imports UNS private source internals.
Ingest embeds PostgreSQL source semantics.
Ingest directly knows Drive/Confluence APIs.
```

Ingest may orchestrate, but source package owns source semantics.

---

## 3.23 Source Boundary with Core

Core defines:

```text id="ls343q"
SourceIdentity
SourceArtifact
CredentialRef
PermissionSnapshot
SourceCapability
SourceFailure
```

Core does not:

```text id="3tkoet"
download files
connect databases
query APIs
read Kafka
```

---

## 3.24 Source Boundary with API/Product

API can expose:

```text id="5emy2f"
create source
check source
discover source
list source artifacts
trigger sync/run
```

API must not expose:

```text id="c30xg8"
raw credential
internal materialized file path
full permission raw evidence
internal connector debug trace
```

---

## 3.25 Source Acquisition Plane 验收标准

Source Acquisition Plane 达到理想状态时，应满足：

```text id="iw0h6e"
1. UNS 和 IT source connector 体系分开。
2. 每个 source connector 有 source spec。
3. 每个 source connector 有 validate/check/discover/materialize-or-read 边界。
4. 每个 source artifact 有 stable identity。
5. 每个 materialized artifact 有 sha256、size、mime、version。
6. Credential 只通过 CredentialRef 表达。
7. Permission snapshot 不进入 public metadata。
8. Local file / HTTP / S3 / Git / Drive / Confluence / DB / Kafka 等 source 都有明确 maturity。
9. 同一文件类型可根据 intent 路由到 UNS 或 IT。
10. 所有 source failure 有统一 taxonomy。
11. 所有 live/external behavior 与 local/source evidence 分离。
12. Source Acquisition 不执行 parser/runtime/delivery 越界职责。
```

---

## 3.26 Part 03 结论

Source Acquisition Plane 是 Zephyr 理想内核的输入地基。它不是 IT 专属，也不是 UNS 附属工具。

最重要的结论：

```text id="z3tkpk"
UNS 有自己的 Document Source Connector 体系。
IT 有自己的 Structured Source Connector 体系。
二者都必须先产出稳定 SourceArtifact / SourceIdentity / CredentialRef / PermissionSnapshot / RouteCandidate。
Route Plane 再决定走 UNS、IT 或 hybrid。
```

如果 Source Plane 没有设计清楚，后续会出现：

```text id="2n8gao"
文件类型和任务意图混乱
UNS/IT 流边界混乱
ingest 偷拿 source internals
credential 泄漏
artifact 无法回放
source version 无法追踪
permission 无法审计
production connector 过度声明
```

完整理想 Zephyr 必须把 Source Acquisition Plane 当成独立内核平面建设，而不是把 source 逻辑散落到 parser、sync、runner、CLI 或 destination 里。

[Part 03 完]
下一批：Part 04 — Route / Capability Plane：调度大脑
