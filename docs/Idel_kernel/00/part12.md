# Zephyr Ideal Kernel Blueprint v1 — Part 12

# Ingest Execution Plane：Runner / Worker / Queue / CLI / Pipeline

## 12.1 本批范围

本批定义 Zephyr 理想内核中的 **Ingest Execution Plane**。

前面几批已经定义：

```text id="ng2wfm"
Part 03:
  Source Acquisition Plane

Part 04:
  Route / Capability Plane

Part 05-10:
  UNS Document Runtime、Parser、OCR/Layout、VLM、Postprocess、Derived Export

Part 11:
  IT Structured Sync Runtime
```

Part 12 进入 Zephyr 的执行中枢：**Ingest Execution Plane**。

它解决的问题不是“如何解析文档”或“如何同步 records”，而是：

```text id="c7p5rg"
如何把一次用户任务、系统任务、批处理任务、队列任务、workflow task，稳定地组织成可执行、可观察、可恢复、可重试、可交付、可审计的运行过程。
```

本批回答：

1. Ingest Execution Plane 在理想 Zephyr 中的职责。
2. Ingest 与 UNS、IT、Source、Destination、Core、API、Worker 的边界。
3. TaskV1 / FlowProcessor / Runner / ControlledRunner / WorkerRuntime / QueueBackend / LockProvider / PipelineExecutor / CLI 的完整定位。
4. local_dev、local_operator、single_host_service、production_worker、distributed_worker 等 runtime profile 的区别。
5. task lifecycle、run lifecycle、worker lifecycle、queue lifecycle 如何建模。
6. artifact dump、run_meta、usage_record、batch_report、run_index、delivery_receipt 如何由 Ingest 管理。
7. retry、DLQ、replay、idempotency、stale lock recovery、orphan requeue 应如何进入理想内核。
8. 为什么 local runner 不等于 production scheduler。
9. 为什么 local queue / sqlite queue 不等于 distributed queue。
10. 为什么 worker_runtime 不等于 worker fleet。
11. 为什么 CLI 不等于 public API。
12. Ingest 如何作为 UNS / IT 的统一执行面，同时不侵入 parser/source/destination 内部。
13. Ingest Execution Plane 的测试、artifact、observability、maturity 和 readiness 标准。

本批不展开：

* Destination writer 的完整语义。这在 Part 13。
* Artifact / Evidence / Public Output 总治理。这在 Part 14。
* 全局测试/benchmark authority。这在 Part 15。
* Security / governance / policy 全局体系。这在 Part 16。
* 端到端总图。这在 Part 17。

---

## 12.2 Ingest Execution Plane 的一句话定义

Ingest Execution Plane 是：

```text id="6e16o1"
Zephyr 中负责把 Source、Route、UNS、IT、Artifacts、Destination、Retry、Queue、Worker、CLI、Observability 串成一次可执行运行过程的任务执行编排层。
```

它的输入是：

```text id="h24b7j"
TaskV1
SourceArtifact / StructuredSourceArtifact
RouteDecision
ExecutionPolicy
RuntimeProfile
DestinationPolicy
```

它的输出是：

```text id="5bi8ti"
RunMeta
FlowResult
ArtifactManifest
DeliveryReceipt
UsageRecord
BatchReport
RunIndex
DLQRecord
ReplayReceipt
RuntimeMetrics
OperatorReport
```

一句话：

```text id="89xz2x"
UNS 和 IT 负责“处理数据”；
Ingest 负责“把处理变成一次可运行、可交付、可恢复、可审计的任务”。
```

---

## 12.3 Ingest Execution Plane 不是什么

### 12.3.1 Ingest 不是 Parser

Ingest 不应该直接：

```text id="864a30"
partition_pdf
run_ocr
call_mineru
call_qwen_vl
build_doc_tree
render_html
```

正确关系：

```text id="jcnj4a"
Ingest
  -> 调用 UNS public facade
  -> 接收 UNS result / artifacts / evidence
  -> 负责保存、索引、交付、恢复
```

### 12.3.2 Ingest 不是 IT Source Connector

Ingest 不应该直接：

```text id="lna3ox"
query PostgreSQL
consume Kafka
call HTTP cursor API
read MongoDB
advance IT checkpoint
```

正确关系：

```text id="rlol5g"
Ingest
  -> 调用 IT public facade
  -> 接收 ItReadResult / checkpoint / records artifacts
```

### 12.3.3 Ingest 不是 Destination 内部实现

Ingest 不应该把每个 destination 的写入细节写死在 runner 中。

正确关系：

```text id="2dggul"
Ingest
  -> 根据 DestinationPolicy 构造 DeliveryPayload
  -> 调用 Destination interface
  -> 接收 DeliveryReceipt
```

Destination 的具体写入属于 Destination Plane。

### 12.3.4 Ingest 不是 Public API

CLI/operator runner 可以触发任务，但这不等于 public API。

```text id="d69vri"
CLI command != HTTP API
local batch report != public job view
operator artifact != product response
```

API/Product Plane 应只暴露经过整理的 public view，而不是直接暴露 ingest 内部结构。

### 12.3.5 Ingest 不是 Production Scheduler 的同义词

当前或未来的 local runner、local queue、sqlite queue、worker loop，只能证明本地或单机运行能力。

Production Scheduler 还需要：

```text id="umvkhk"
durable queue
lease / visibility timeout
worker fleet
heartbeat
backpressure
rate limits
artifact store
metadata store
recovery
observability
security
SLO
load/soak tests
```

---

## 12.4 当前 Ingest 地基与理想目标分离

当前 Ingest 源码地基可以作为理想执行面的起点。

当前地基可概括为：

```text id="ctxd0c"
1. TaskV1 地基。
2. FlowProcessor 地基。
3. UNS / IT flow processor 地基。
4. process_task / runner 地基。
5. CLI operator 地基。
6. filesystem destination / delivery receipt 地基。
7. external destination modules 地基。
8. usage_record / batch_report / run_index 地基。
9. local queue / spool queue / sqlite queue 地基。
10. worker_runtime 地基。
11. lock provider / sqlite lock provider 地基。
12. idempotency / delivery boundary 地基。
13. DLQ / replay / prune 地基。
14. config / spec / pipeline / local executor / workflow 地基。
15. obs / health / metrics 地基。
```

当前不能直接宣称：

```text id="emz5v1"
1. production scheduler 已完成。
2. distributed worker fleet 已完成。
3. queue exactly-once 已完成。
4. destination transaction/compensation 已完成。
5. fanout atomicity 已完成。
6. public API 已完成。
7. billing/quota 已完成。
8. production SLO 已完成。
9. all destinations live-ready。
10. worker crash recovery 已经生产级可靠。
```

理想目标是：

```text id="g43525"
把当前 local/operator ingest 地基升级为 task-driven、artifacted、recoverable、observable、production-upgradable execution plane。
```

---

## 12.5 Ingest Execution Plane 总架构

理想 Ingest 分 16 个子层：

```text id="c4mbn2"
1. Task Model Layer
2. Runtime Context Layer
3. Route Binding Layer
4. Flow Processor Layer
5. Runner Layer
6. Pipeline Executor Layer
7. Artifact Writer Layer
8. Destination Handoff Layer
9. Delivery Boundary Layer
10. Idempotency Layer
11. Retry / Backoff Layer
12. DLQ / Replay Layer
13. Queue Layer
14. Worker Runtime Layer
15. CLI / Operator Layer
16. Observability / Health Layer
```

完整路径：

```text id="z2qn03"
TaskV1
  -> RouteDecision
  -> FlowProcessor
  -> UNS / IT runtime
  -> FlowResult
  -> ArtifactWriter
  -> DeliveryPayload
  -> Destination
  -> DeliveryReceipt
  -> UsageRecord
  -> BatchReport
  -> RunIndex
  -> Metrics / Logs / Evidence
```

Queue/worker 路径：

```text id="o5pkfr"
TaskV1
  -> QueueMessage
  -> QueueBackend.enqueue
  -> WorkerRuntime.claim
  -> Runner.process_task
  -> QueueBackend.ack / fail / retry / DLQ
```

---

## 12.6 Task Model Layer

### 12.6.1 TaskV1 的定位

TaskV1 是 Ingest 的最小执行单位。

它不应该包含全部 runtime 逻辑，而应该描述：

```text id="wyim02"
要处理什么输入
任务类型是什么
用什么 route
产出什么 output
交付到哪里
运行策略是什么
失败策略是什么
```

### 12.6.2 TaskV1 理想结构

```text id="9ukqft"
TaskV1:
  schema_version
  task_id
  task_kind
  source_refs
  route_ref optional
  route_hints optional
  input_payload
  output_policy
  destination_policy
  runtime_policy
  retry_policy
  idempotency_policy
  created_at
  created_by
  metadata
```

### 12.6.3 task_kind

```text id="ffobz4"
uns_document
it_sync
hybrid
delivery_only
replay_delivery
benchmark
health_check
maintenance
```

### 12.6.4 source_refs

Task 不应内嵌 raw file bytes 或 raw credentials。

正确：

```text id="bdw7bb"
source_artifact_ref
document_ref
structured_source_ref
credential_ref
```

错误：

```text id="704eoj"
raw API token
raw DB password
raw file content
large binary payload
```

### 12.6.5 output_policy

```text id="ob11qq"
output_policy:
  require_elements
  require_doc_tree
  require_records
  require_checkpoint
  require_markdown
  require_html
  require_chunks
  require_embeddings
  require_vector_payload
  evidence_level
```

### 12.6.6 destination_policy

```text id="oeruwj"
destination_policy:
  destination_kind
  destination_config_ref
  fanout_policy
  idempotency_required
  delivery_mode
  public_receipt_required
```

### 12.6.7 runtime_policy

```text id="s2l70p"
runtime_policy:
  local_only
  allow_network
  allow_model
  allow_gpu
  max_runtime_seconds
  max_memory_mb
  max_artifact_bytes
  production_safe_required
```

### 12.6.8 retry_policy

```text id="hceyo5"
retry_policy:
  max_attempts
  backoff
  retryable_errors
  non_retryable_errors
  dlq_on_exhausted
```

---

## 12.7 Runtime Context Layer

### 12.7.1 RuntimeContext 的职责

RuntimeContext 是一次运行的上下文，不是全局配置垃圾桶。

它提供：

```text id="in40em"
run_id
task_id
output root
artifact writer
credential resolver
logger
metrics sink
policy snapshot
runtime profile
clock
```

### 12.7.2 RuntimeContext 理想结构

```text id="adz8bz"
RuntimeContext:
  run_id
  task_id
  runtime_profile
  output_dir
  artifact_writer
  credential_resolver
  policy
  logger
  metrics
  trace_context
  cancellation_token
```

### 12.7.3 RuntimeContext 禁止

不应持有：

```text id="9mxy0f"
raw global secrets
model instances
DB connections that outlive run
unbounded mutable state
public API response object
```

### 12.7.4 Context propagation

RuntimeContext 应传给：

```text id="d62qk6"
FlowProcessor
UNS facade
IT facade
ArtifactWriter
Destination
Metrics
```

但具体 package 只能消费自己需要的部分。

---

## 12.8 Route Binding Layer

Ingest 不应该自己猜 UNS/IT。

它应该消费 RouteDecision。

### 12.8.1 Route binding

```text id="a532lk"
TaskV1
  -> route_hints
  -> RouteDecision
  -> FlowProcessor selection
```

### 12.8.2 Flow kind

```text id="b7xsri"
uns
it
hybrid
delivery_only
unsupported
```

### 12.8.3 Unsupported behavior

如果 route unsupported：

```text id="ry2v25"
Ingest 应生成 failed FlowResult
记录 unsupported reason
写 run_meta / batch_report
不应伪造空成功
```

---

## 12.9 Flow Processor Layer

### 12.9.1 FlowProcessor 的定位

FlowProcessor 是 Ingest 调用具体流的适配层。

```text id="o0xl0s"
FlowProcessor:
  process(task, route_decision, context) -> FlowResult
```

它不应包含 parser 或 source connector 内部逻辑。

### 12.9.2 UNS FlowProcessor

职责：

```text id="vybpxn"
1. 接收 UNS route decision。
2. 调用 uns-stream public facade。
3. 接收 UNS result。
4. 规范化成 FlowResult。
5. 记录 artifacts。
```

不应：

```text id="muyamm"
import uns_stream._internal
直接调用 private parser
直接调用 OCR/VLM provider
直接构造 DocTree
```

### 12.9.3 IT FlowProcessor

职责：

```text id="yyzlnf"
1. 接收 IT route decision。
2. 调用 it-stream public facade。
3. 接收 ItReadResult。
4. 规范化成 FlowResult。
5. 记录 records/checkpoint/projection artifacts。
```

不应：

```text id="t0dyf5"
直接查询数据库
直接推进 checkpoint
直接实现 cursor filtering
```

### 12.9.4 Hybrid FlowProcessor

Hybrid 任务必须显式建模。

示例：

```text id="ia6fz5"
IT record contains document URL:
  IT FlowProcessor 读取 records
  Hybrid planner 生成 child UNS tasks
  Ingest 汇总 artifacts
```

或者：

```text id="rnc63e"
UNS parses PDF table
  output TableNode
  structured projection creates record-like table rows
```

Hybrid 不应暗中跨层偷调用。

---

## 12.10 FlowResult

### 12.10.1 FlowResult 理想结构

```text id="6exgtg"
FlowResult:
  schema_version
  task_id
  run_id
  flow_kind
  status
  output_refs
  artifact_refs
  evidence_refs
  warnings
  errors
  metrics
  quality_summary
```

### 12.10.2 Flow status

```text id="b9z18f"
success
partial_success
unsupported
failed
cancelled
quality_failed
policy_denied
```

### 12.10.3 UNS output_refs

```text id="j7b0ol"
elements_jsonl_ref
doc_tree_ref
markdown_ref
html_ref
chunks_ref
embeddings_ref
vector_payload_ref
```

### 12.10.4 IT output_refs

```text id="iwc280"
records_jsonl_ref
checkpoint_ref
read_result_ref
projection_ref
vector_handoff_ref
```

### 12.10.5 FlowResult 不应包含

```text id="xpu0ks"
raw credentials
raw provider response
large inline artifacts
internal absolute paths in public mode
```

---

## 12.11 Runner Layer

### 12.11.1 Runner 的定位

Runner 是执行单个 TaskV1 的本地或服务端执行器。

```text id="s87ji7"
Runner:
  validate task
  bind route
  create runtime context
  run flow processor
  write artifacts
  deliver results if requested
  emit reports
```

### 12.11.2 process_task

`process_task` 是最小任务执行入口。

理想流程：

```text id="e1m9ty"
process_task(task):
  1. validate task schema
  2. create run_id
  3. create output directory / artifact context
  4. resolve route decision
  5. select flow processor
  6. execute flow
  7. write run_meta
  8. prepare delivery payload
  9. call delivery if enabled
  10. write delivery receipt
  11. write usage record
  12. write batch report
  13. update run index
  14. return ProcessTaskResult
```

### 12.11.3 ProcessTaskResult

```text id="xtae5f"
ProcessTaskResult:
  run_id
  task_id
  status
  flow_result_ref
  artifact_manifest_ref
  delivery_receipt_ref optional
  usage_record_ref
  batch_report_ref
  warnings
  errors
```

### 12.11.4 Runner 不做的事

Runner 不应该：

```text id="r9kl2o"
解析 PDF internals
实现 cursor logic
管理 worker fleet
承担 destination transaction semantics
暴露 public API
```

---

## 12.12 ControlledRunner

### 12.12.1 定位

ControlledRunner 是更严格的本地/operator runner。

用途：

```text id="4z4cks"
repeatable local validation
dry run
bounded execution
debug
controlled artifact output
```

### 12.12.2 功能

```text id="6dk4px"
fixed runtime profile
fixed output root
dry-run mode
strict policy
deterministic route
max files/pages/records
artifact manifest enforcement
```

### 12.12.3 输出

```text id="rqswrs"
controlled_run_report.json
artifact_manifest.json
warnings/errors
```

### 12.12.4 不是 production runner

ControlledRunner 能帮助测试和验证，但不等于 production scheduler。

---

## 12.13 DryRunRunner

### 12.13.1 定位

DryRunRunner 只做计划，不执行重型 runtime。

流程：

```text id="8etnag"
validate task
resolve source facts
resolve route
estimate outputs
estimate capabilities
emit dry_run_report
```

不做：

```text id="v1asxk"
parser execution
OCR/VLM calls
destination write
queue ack
```

### 12.13.2 DryRunReport

```text id="wivlgv"
DryRunReport:
  route_decision
  expected_artifacts
  required_capabilities
  missing_dependencies
  policy_blocks
  estimated_cost
  estimated_latency
```

---

## 12.14 ReplayRunner

### 12.14.1 定位

ReplayRunner 用于重放失败或已完成任务。

类型：

```text id="m7ko1n"
replay_flow
replay_delivery
replay_from_artifacts
replay_from_dlq
```

### 12.14.2 Replay constraints

Replay 必须说明：

```text id="9mto6m"
same source artifact?
same route decision?
same provider versions?
same destination?
same idempotency key?
same policy?
```

否则不能声称可复现。

### 12.14.3 ReplayReceipt

```text id="q6vddg"
ReplayReceipt:
  replay_id
  original_run_id
  original_task_id
  replay_mode
  artifacts_reused
  artifacts_regenerated
  status
  warnings
```

---

## 12.15 BatchRunner

### 12.15.1 定位

BatchRunner 执行多个 tasks。

```text id="vdu38l"
BatchRunner:
  tasks[]
  concurrency policy
  failure policy
  aggregation policy
```

### 12.15.2 Batch failure policy

```text id="d40yez"
fail_fast
continue_on_error
best_effort
all_or_nothing future
```

### 12.15.3 BatchReport

```text id="j7ej6x"
BatchReport:
  batch_id
  total_tasks
  succeeded
  failed
  partial
  skipped
  task_results
  aggregate_warnings
  aggregate_metrics
```

### 12.15.4 Batch 不等于 workflow DAG

Batch 是任务集合。Workflow DAG 是有依赖的步骤图。

---

## 12.16 Pipeline Executor Layer

### 12.16.1 Pipeline 的定位

Pipeline 是多 step 执行图。

不同于单个 task：

```text id="cp38rn"
Task:
  一个执行单元。

Pipeline:
  多个有依赖关系的 steps。
```

### 12.16.2 PipelineStep

```text id="in9b0w"
PipelineStep:
  step_id
  step_kind
  input_refs
  output_refs
  depends_on
  retry_policy
  timeout
```

### 12.16.3 Step kinds

```text id="z5dke4"
source_acquire
route
uns_parse
it_read
postprocess
export
chunk
embed
deliver
benchmark
```

### 12.16.4 LocalExecutor

LocalExecutor 可以执行简单 DAG。

但：

```text id="3sokj5"
local pipeline executor != production workflow engine
```

### 12.16.5 Workflow compiled plan

如果存在 compiled plan，它必须是计划，不是直接执行 runtime，除非有明确 executor 绑定。

---

## 12.17 Artifact Writer Layer

### 12.17.1 ArtifactWriter 的定位

ArtifactWriter 是 Ingest 执行的关键基础设施。

它负责：

```text id="jbtyaz"
write artifact
hash artifact
register artifact
link artifact to run/task/source
enforce visibility
write manifest
```

### 12.17.2 Artifact write API

```text id="ipumzz"
ArtifactWriter:
  write_json(kind, data, visibility) -> ArtifactRef
  write_jsonl(kind, rows, visibility) -> ArtifactRef
  write_bytes(kind, bytes, visibility) -> ArtifactRef
  write_text(kind, text, visibility) -> ArtifactRef
  finalize_manifest() -> ArtifactManifest
```

### 12.17.3 ArtifactRef

```text id="i53jk5"
ArtifactRef:
  artifact_id
  artifact_kind
  path_or_uri
  sha256
  schema_version
  visibility
  producer
  run_id
  task_id
  source_refs
```

### 12.17.4 Artifact visibility

```text id="0dl640"
public
operator
internal
evidence
debug
secret_prohibited
```

### 12.17.5 Artifact rules

```text id="birtuf"
1. Never write artifact without manifest entry.
2. Never expose internal path in public view.
3. Never store raw credentials.
4. Large outputs should be file artifacts, not inline payloads.
5. Every artifact should be hashable.
```

---

## 12.18 Destination Handoff Layer

### 12.18.1 Handoff 的定位

Ingest prepares delivery payload; Destination Plane performs concrete write.

### 12.18.2 DeliveryPayload

```text id="txlizv"
DeliveryPayload:
  schema_version
  run_id
  task_id
  flow_kind
  artifact_refs
  public_output_refs
  evidence_refs optional internal
  destination_policy
  idempotency_key
```

### 12.18.3 Handoff rules

```text id="vi5zsj"
1. DeliveryPayload references artifacts, not inline huge content.
2. Destination sees only what policy allows.
3. Evidence refs may be withheld from external destinations.
4. Public outputs and internal evidence must be separated.
```

### 12.18.4 Boundary

Delivery semantics are covered in Part 13.

Part 12 only defines handoff and runner coordination.

---

## 12.19 Delivery Boundary Layer

### 12.19.1 DeliveryBoundary 的职责

DeliveryBoundary wraps destination calls with:

```text id="9zgut3"
idempotency
retry
timeout
receipt normalization
failure classification
```

### 12.19.2 DeliveryBoundaryResult

```text id="uf5tct"
DeliveryBoundaryResult:
  status
  delivery_receipt
  retry_decision
  warnings
  errors
```

### 12.19.3 Boundary 不负责

```text id="uq35js"
destination-specific transaction
destination schema evolution
destination credential internals
```

Those belong to Destination Plane.

---

## 12.20 Idempotency Layer

### 12.20.1 Why idempotency matters

Ingest tasks may retry.

Without idempotency:

```text id="lpgz6x"
duplicate files
duplicate records
duplicate webhooks
duplicate vector writes
duplicate search documents
```

### 12.20.2 IdempotencyKey

```text id="0fuqwx"
IdempotencyKey:
  task_id
  source_artifact_hash
  route_decision_hash
  output_policy_hash
  destination_id
  payload_hash
```

### 12.20.3 IdempotencyStore

```text id="qzsy7y"
IdempotencyStore:
  get(key)
  put_pending(key)
  put_success(key, receipt)
  put_failed(key, error)
```

### 12.20.4 Local vs production

Local:

```text id="nr9ax5"
filesystem/sqlite idempotency store
```

Production:

```text id="rcjq7w"
durable metadata DB
transaction/lease integration
```

### 12.20.5 Boundary

Idempotency does not equal exactly-once.

It only reduces duplicate side effects when correctly implemented with destination semantics.

---

## 12.21 Retry / Backoff Layer

### 12.21.1 RetryPolicy

```text id="6qwuae"
RetryPolicy:
  max_attempts
  backoff_kind
  initial_delay
  max_delay
  jitter
  retryable_error_codes
  non_retryable_error_codes
```

### 12.21.2 Retryable failures

```text id="tqlg0k"
temporary network error
rate limit
destination timeout
transient DB unavailable
worker interruption
lock conflict
```

### 12.21.3 Non-retryable failures

```text id="5uk8kz"
invalid task
unsupported type
policy denied
credential invalid
schema incompatible
quality below required threshold
```

### 12.21.4 RetryDecision

```text id="7qbogl"
RetryDecision:
  retry
  reason
  next_attempt_at
  attempts_used
  max_attempts
  send_to_dlq
```

### 12.21.5 Retry evidence

Every retry should be artifacted or logged.

---

## 12.22 DLQ Layer

### 12.22.1 DLQ 的定位

DLQ 是 dead-letter queue，用于保存最终失败、需要人工处理或未来 replay 的任务。

### 12.22.2 DLQRecord

```text id="dgubpg"
DLQRecord:
  dlq_id
  task_id
  run_id
  failure_kind
  error_code
  original_task_ref
  artifact_refs
  route_decision_ref
  retry_history
  created_at
  replayable
  operator_notes optional
```

### 12.22.3 DLQ reasons

```text id="56o62t"
max_retries_exhausted
non_retryable_error
policy_denied
quality_failed
destination_failed
worker_crash_unrecoverable
checkpoint_incompatible
```

### 12.22.4 DLQ operations

```text id="3yi0zo"
list
inspect
replay
prune
mark_resolved
export
```

### 12.22.5 DLQ safety

DLQ must not include raw secrets.

---

## 12.23 Replay Layer

### 12.23.1 Replay modes

```text id="1f1pk8"
replay_same_task
replay_with_new_policy
replay_delivery_only
replay_from_artifacts
replay_from_checkpoint
```

### 12.23.2 Replay constraints

Replay must record differences:

```text id="gg6rjh"
route changed
policy changed
provider version changed
destination changed
source artifact changed
```

### 12.23.3 ReplayReceipt

```text id="7dd5j1"
ReplayReceipt:
  replay_id
  dlq_id optional
  original_run_id
  new_run_id
  replay_mode
  status
  changed_inputs
  artifacts
  warnings
```

---

## 12.24 Queue Layer

### 12.24.1 Queue 的定位

Queue stores executable work.

```text id="786mbj"
TaskV1
  -> QueueMessage
  -> worker claim
```

### 12.24.2 QueueMessage

```text id="6w6b0p"
QueueMessage:
  message_id
  task_ref
  task_snapshot optional
  priority
  attempts
  visible_at
  status
  created_at
  updated_at
  lease_id optional
```

### 12.24.3 QueueBackend interface

```text id="4h9a3x"
QueueBackend:
  enqueue(task) -> message_id
  claim_next(worker_id, lease_ttl) -> QueueClaim
  ack_success(message_id, result_ref)
  ack_failure(message_id, error, retry_decision)
  requeue(message_id, visible_at)
  move_to_dlq(message_id, dlq_record)
  inspect(message_id)
  recover_stale_inflight(now)
```

### 12.24.4 Queue states

```text id="cfwwdr"
queued
leased
running
succeeded
failed_retryable
failed_final
dlq
cancelled
```

### 12.24.5 LocalSpoolQueue

LocalSpoolQueue can use filesystem buckets.

It is useful for:

```text id="zvq2dx"
local operator
debug
single-machine tasks
```

It does not imply:

```text id="m4m28u"
distributed queue
multi-worker consistency
high availability
```

### 12.24.6 SQLiteQueue

SQLiteQueue can provide stronger local durability.

It is useful for:

```text id="ah7xk4"
single-host durable queue
local worker tests
operator workflows
```

It does not imply:

```text id="fh86y4"
distributed broker
cloud-scale queue
horizontal fleet
```

### 12.24.7 Production queue candidates

Future production queue could use:

```text id="kx71bi"
PostgreSQL queue table
Redis streams
SQS
Kafka/Redpanda
Temporal-like workflow engine
```

Each requires separate readiness.

---

## 12.25 Lock / Lease Layer

### 12.25.1 Why locks exist

Without locks:

```text id="w6t91z"
two workers may process same task
duplicate delivery
corrupted artifacts
race condition in queue state
```

### 12.25.2 LockProvider interface

```text id="b8xqh0"
LockProvider:
  acquire(resource_id, owner_id, ttl)
  renew(lock_id, ttl)
  release(lock_id)
  inspect(lock_id)
  recover_expired(now)
```

### 12.25.3 Lease

Queue claims should use leases:

```text id="h0xbaa"
lease_id
worker_id
expires_at
renewed_at
```

### 12.25.4 Stale lock recovery

If worker dies:

```text id="qx5cjp"
heartbeat expires
lease expires
message becomes reclaimable
```

### 12.25.5 Production requirement

Production locks need:

```text id="lv9n7o"
durable store
clock skew policy
fencing token
idempotency integration
recovery tests
```

---

## 12.26 Worker Runtime Layer

### 12.26.1 WorkerRuntime 的定位

WorkerRuntime polls queue and executes tasks through Runner.

It does:

```text id="i9b5n5"
poll
claim
heartbeat
execute
ack
fail
retry
shutdown
recover
```

### 12.26.2 Worker lifecycle

```text id="6c8544"
starting
idle
claiming
running
heartbeat
draining
stopping
stopped
failed
```

### 12.26.3 Worker loop

```text id="vmp7os"
while running:
  claim task
  if none: sleep/backoff
  start heartbeat
  run task
  ack success or failure
  stop heartbeat
```

### 12.26.4 Heartbeat

```text id="ur7wsz"
WorkerHeartbeat:
  worker_id
  run_id optional
  task_id optional
  state
  timestamp
  lease_id
  metrics
```

### 12.26.5 Graceful shutdown

Worker should:

```text id="7jzw38"
stop claiming new work
finish current task if possible
renew lease while running
or mark task retryable if interrupted
```

### 12.26.6 Worker failure

Failure handling:

```text id="boi3ts"
heartbeat lost
lease expires
queue recovers stale inflight
task requeued or DLQ depending attempts
```

### 12.26.7 Worker fleet

A single WorkerRuntime implementation does not equal fleet.

Fleet requires:

```text id="txof7t"
supervisor
deployment
scaling
distributed queue
distributed lock
metrics aggregation
health management
```

---

## 12.27 CLI / Operator Layer

### 12.27.1 CLI 的定位

CLI 是本地/operator 控制面，不是 public API。

CLI should support:

```text id="vdyns9"
run task
run document
run sync
enqueue task
inspect queue
run worker
inspect run
list artifacts
replay DLQ
prune DLQ
health
dry-run
```

### 12.27.2 CLI output modes

```text id="7jn2ie"
human text
json
jsonl
quiet
verbose
debug
```

### 12.27.3 CLI must print

```text id="vb9p4y"
run_id
task_id
status
artifact paths/refs
delivery status
warnings
error code
```

### 12.27.4 CLI must not print by default

```text id="358ma3"
raw credentials
raw provider prompts
full raw OCR/VLM response
internal secret metadata
```

### 12.27.5 CLI vs API

```text id="juc2xq"
CLI is operator surface.
API is product/service surface.
```

CLI can be early. API should wait for public view contracts.

---

## 12.28 Config / Spec Layer

### 12.28.1 Runtime config

```text id="xw4u4c"
RuntimeConfig:
  output_root
  artifact_policy
  queue_backend
  destination_defaults
  retry_defaults
  provider_policy
  security_policy
  logging_policy
```

### 12.28.2 Task spec

Task spec can be file-based:

```text id="dtolbt"
task.json
batch.json
pipeline.json
```

### 12.28.3 Config validation

Must validate:

```text id="uh4si5"
paths
credential refs
queue backend
destination config refs
policy fields
unknown keys
```

### 12.28.4 Config visibility

Config artifacts may contain sensitive references. Public views must sanitize.

---

## 12.29 UsageRecord

### 12.29.1 UsageRecord 的定位

UsageRecord records technical resource usage.

It is not billing.

### 12.29.2 Fields

```text id="1cectu"
UsageRecord:
  run_id
  task_id
  documents_processed
  records_processed
  bytes_read
  bytes_written
  pages_processed
  OCR_pages
  VLM_calls
  embedding_tokens
  runtime_ms
  peak_memory_mb optional
  destination_writes
```

### 12.29.3 Not billing

Do not interpret:

```text id="9tnw5l"
UsageRecord
```

as:

```text id="ft64sc"
invoice
quota
entitlement
commercial billing
```

Billing requires separate product/business layer.

---

## 12.30 RunMeta

### 12.30.1 RunMeta 的定位

RunMeta describes one run.

```text id="il9pb6"
RunMeta:
  run_id
  task_id
  started_at
  completed_at
  status
  runtime_profile
  pipeline_version
  route_decision_ref
  source_refs
  artifact_manifest_ref
  warnings
  errors
```

### 12.30.2 Run status

```text id="487ge9"
created
running
success
partial_success
failed
cancelled
replayed
```

### 12.30.3 RunMeta visibility

Operator artifact by default. Public view should be sanitized.

---

## 12.31 RunIndex

### 12.31.1 Purpose

RunIndex enables lookup.

```text id="026vpo"
run_id -> artifacts
task_id -> run_ids
source_id -> runs
status -> runs
```

### 12.31.2 Local RunIndex

Can be filesystem or SQLite.

### 12.31.3 Production RunIndex

Requires metadata store.

### 12.31.4 RunIndex is not API

RunIndex helps API later but is internal/operator until exposed via PublicJobView.

---

## 12.32 BatchReport

### 12.32.1 Purpose

BatchReport aggregates multiple task results.

### 12.32.2 Fields

```text id="b0olbb"
BatchReport:
  batch_id
  started_at
  completed_at
  total
  succeeded
  failed
  partial
  skipped
  task_summaries
  aggregate_metrics
  artifact_refs
  warnings
```

### 12.32.3 BatchReport is operator artifact

It should not expose raw secrets or internal debug unless operator mode.

---

## 12.33 Observability Layer

### 12.33.1 Events

Ingest should emit:

```text id="vtyjm0"
task_created
task_validated
route_bound
flow_started
flow_completed
artifact_written
delivery_started
delivery_completed
retry_scheduled
dlq_written
queue_enqueued
queue_claimed
worker_heartbeat
worker_stopped
run_completed
```

### 12.33.2 Metrics

```text id="hmfmap"
tasks_total
tasks_succeeded
tasks_failed
task_runtime_ms
queue_depth
queue_claim_latency_ms
worker_heartbeat_age
artifacts_written_total
delivery_success_total
delivery_failure_total
retries_total
dlq_total
```

### 12.33.3 Logs

Logs should be structured:

```text id="l1zxnf"
timestamp
level
run_id
task_id
worker_id
event
message
error_code
```

### 12.33.4 Traces

Trace spans:

```text id="e9po9p"
ingest.validate_task
ingest.route
uns.parse
it.read
artifact.write
delivery.write
queue.ack
```

---

## 12.34 Health Layer

### 12.34.1 Health checks

```text id="8ei7p7"
artifact store writable
queue backend available
destination config valid
credential resolver available
worker heartbeat fresh
disk space sufficient
```

### 12.34.2 HealthResult

```text id="jnas8g"
HealthResult:
  status
  checks
  warnings
  errors
```

### 12.34.3 Health server

A local health server can be operator support.

It is not product API.

---

## 12.35 Pipeline Local Executor

### 12.35.1 Purpose

LocalExecutor executes pipeline DAG locally.

### 12.35.2 Pipeline graph

```text id="utmcse"
nodes:
  source
  route
  uns_parse
  postprocess
  export
  it_read
  chunk
  embed
  deliver

edges:
  artifact dependencies
```

### 12.35.3 Execution states

```text id="681hr0"
pending
ready
running
succeeded
failed
skipped
```

### 12.35.4 Limitations

LocalExecutor does not imply:

```text id="snubvw"
distributed workflow engine
durable DAG scheduler
multi-tenant orchestration
```

---

## 12.36 Ingest Runtime Profiles

### 12.36.1 local_dev

Purpose:

```text id="0ne9rf"
developer testing
small files
local artifacts
no external services by default
```

Properties:

```text id="yu7zqa"
filesystem output
safe local routes
mock providers
deterministic
```

### 12.36.2 local_operator

Purpose:

```text id="1x798e"
operator runs local jobs with real files and selected destinations.
```

Properties:

```text id="e4nojb"
CLI
local queue optional
filesystem artifacts
config files
manual replay
```

### 12.36.3 single_host_service

Purpose:

```text id="2exjpa"
one machine service mode.
```

Properties:

```text id="t05a76"
SQLite queue
local/object artifact store
worker process
health endpoint
metrics
```

### 12.36.4 production_worker

Purpose:

```text id="1onipo"
production job execution worker.
```

Requires:

```text id="6rvpin"
durable queue
metadata store
artifact store
secret store
observability
security
recovery
```

### 12.36.5 distributed_worker

Purpose:

```text id="i72sr3"
fleet of workers.
```

Requires:

```text id="0i5vwz"
distributed queue
lease/fencing
autoscaling
global metrics
failure recovery
backpressure
```

---

## 12.37 Production Scheduler Gap

To move from current/local to production, missing pieces usually include:

```text id="9v8usx"
1. Durable queue backend.
2. Durable metadata store.
3. Durable artifact store.
4. Worker lease/fencing.
5. Heartbeat monitor.
6. Stale task recovery.
7. Backpressure.
8. Rate limiting.
9. Secret store integration.
10. Tenant isolation.
11. SLO metrics.
12. Load/soak tests.
13. Failure injection.
14. Rollback/replay policy.
15. Versioned migrations.
```

Local queue and worker are valuable, but they are not this full system.

---

## 12.38 Ingest Error Taxonomy

Ingest-level errors:

```text id="f6q5ui"
task_invalid
route_failed
flow_unsupported
flow_failed
artifact_write_failed
delivery_failed
delivery_partial_failed
queue_enqueue_failed
queue_claim_failed
worker_crashed
lock_acquire_failed
lock_expired
retry_exhausted
dlq_write_failed
replay_failed
config_invalid
policy_denied
```

Each error should include:

```text id="wzyhp2"
error_code
run_id
task_id
retryable
public_message
operator_detail
artifact_refs
evidence_refs
```

---

## 12.39 Ingest Security Rules

### 12.39.1 Credentials

Ingest must use CredentialRef and credential resolver.

Do not serialize raw credentials into:

```text id="i9w802"
TaskV1
QueueMessage
RunMeta
BatchReport
DLQRecord
DeliveryReceipt public summary
```

### 12.39.2 Artifacts

Internal artifacts must not be delivered to public destinations unless allowed.

### 12.39.3 Logs

Logs must redact:

```text id="chjcvk"
tokens
passwords
connection strings
Authorization headers
cookies
private keys
```

### 12.39.4 Queue

Queue messages should not contain large sensitive payloads. Use refs.

### 12.39.5 DLQ

DLQ records must be safe for operator inspection.

---

## 12.40 Ingest Test Matrix

### 12.40.1 Task tests

```text id="moxyuy"
valid task
invalid task
unknown flow kind
missing source ref
invalid destination policy
```

### 12.40.2 Flow tests

```text id="tdo947"
UNS flow success
IT flow success
unsupported route
flow failure
partial success
```

### 12.40.3 Runner tests

```text id="72pqv8"
process_task success
artifact write
delivery disabled
delivery enabled
usage record
batch report
run index
```

### 12.40.4 Queue tests

```text id="1ehsgb"
enqueue
claim
ack success
ack failure
retry
DLQ
recover stale inflight
```

### 12.40.5 Worker tests

```text id="gphe2i"
poll loop
heartbeat
graceful shutdown
task failure
worker crash simulation
lease expiry
```

### 12.40.6 Idempotency tests

```text id="osbn6r"
same task same key
retry does not duplicate delivery
changed destination changes key
changed route changes key
```

### 12.40.7 Replay tests

```text id="kcbqng"
replay from DLQ
replay delivery only
replay with changed policy
replay preserves provenance
```

### 12.40.8 Security tests

```text id="f7p5gu"
secret redaction
no raw credential in queue
no raw credential in artifact
no internal path in public summary
```

### 12.40.9 Anti-overclaim tests

Fail if docs/registry claim:

```text id="q16s0b"
local queue -> distributed queue
worker runtime -> worker fleet
CLI -> public API
DeliveryReceipt.details -> public schema
UsageRecord -> billing
```

---

## 12.41 Ingest Benchmark Matrix

### 12.41.1 Local benchmark

```text id="x4dj22"
single document task
single IT sync task
batch of N tasks
artifact write throughput
filesystem delivery latency
```

### 12.41.2 Queue benchmark

```text id="n2b4jl"
enqueue/sec
claim latency
ack latency
retry overhead
stale recovery time
```

### 12.41.3 Worker benchmark

```text id="zzp6h1"
tasks/sec
runtime p50/p95/p99
heartbeat overhead
memory peak
graceful shutdown time
```

### 12.41.4 Delivery benchmark

```text id="mwy1op"
delivery latency
failure rate
retry success rate
idempotency hit rate
```

### 12.41.5 Production benchmark

Requires production-like backend and is separate.

---

## 12.42 Ingest Maturity Levels

Each ingest capability must be tracked independently.

```text id="4m7fc5"
L0 not present
L1 contract/planned
L2 module exists
L3 source implementation observed
L4 local behavior proven
L5 golden artifact proven
L6 benchmark proven
L7 operator supported
L8 production candidate
L9 production supported
```

Examples:

```text id="6s7vfw"
process_task:
  may be L4 if local tests prove behavior.

filesystem destination:
  may be L4/L7 local operator supported.

spool queue:
  may be L4 local queue.

distributed worker fleet:
  L0/L1 unless production queue/lease/fleet exists.

UsageRecord:
  technical usage artifact, not billing.
```

---

## 12.43 Ingest Readiness Gates

### 12.43.1 Local behavior gate

Requires:

```text id="zylgcs"
TaskV1 fixture
process_task run
artifacts written
run_meta
batch_report
status asserted
```

### 12.43.2 Operator support gate

Requires:

```text id="p9rm6f"
CLI command
clear output
artifact paths
failure messages
manual replay
documentation
```

### 12.43.3 Production candidate gate

Requires:

```text id="l8kuv2"
durable queue
metadata store
artifact store
lease
heartbeat
idempotency
retry/DLQ
observability
security
load tests
```

### 12.43.4 Production supported gate

Requires:

```text id="97eqyx"
SLO
load/soak
failure injection
recovery tests
migration strategy
deployment profile
monitoring
alerting
rollback
security review
```

---

## 12.44 Ingest Plane 验收标准

Ingest Execution Plane reaches ideal baseline when:

```text id="na8ejg"
1. TaskV1 is stable.
2. RuntimeContext is stable.
3. RouteDecision is consumed, not guessed.
4. UNS and IT FlowProcessors use public facades.
5. Runner produces FlowResult.
6. ArtifactWriter writes manifest-linked artifacts.
7. DeliveryPayload is separated from Destination internals.
8. DeliveryBoundary handles timeout/retry/idempotency wrapper.
9. UsageRecord exists as technical usage only.
10. RunMeta exists.
11. BatchReport exists.
12. RunIndex exists.
13. QueueBackend interface exists.
14. LocalSpoolQueue and SQLiteQueue are local/operator, not overclaimed.
15. Lock/Lease abstraction exists.
16. WorkerRuntime has lifecycle and heartbeat.
17. DLQRecord exists.
18. ReplayRunner exists.
19. CLI supports run/queue/worker/replay/inspect.
20. Pipeline LocalExecutor exists for local DAG, not production scheduler.
21. Observability events/metrics/logs exist.
22. Security redaction exists.
23. Retry/backoff policy exists.
24. Stale inflight recovery exists.
25. Tests distinguish local from production.
26. Production readiness remains separately gated.
```

---

## 12.45 Part 12 结论

Ingest Execution Plane 是 Zephyr 的任务执行中枢。

它的理想职责是：

```text id="cd7k8c"
把 TaskV1、RouteDecision、UNS/IT runtime、Artifacts、Destination、Queue、Worker、Retry、DLQ、Replay、CLI、Observability 串成一次可执行、可恢复、可交付、可审计的运行过程。
```

它不是：

```text id="xgkp1e"
parser
OCR runtime
VLM runtime
source connector
destination writer internals
public API
production scheduler by default
```

当前 local/operator 地基是正确方向，但不能过度声明。

关键边界：

```text id="7s3bu6"
local runner != production scheduler
local queue != distributed queue
worker runtime != worker fleet
CLI != public API
DeliveryReceipt.details != public schema
UsageRecord != billing
idempotency != exactly-once
```

最终理想形态：

```text id="ekd3kc"
Task
  -> Route
  -> FlowProcessor
  -> UNS / IT
  -> ArtifactWriter
  -> DeliveryPayload
  -> Destination
  -> Receipt
  -> UsageRecord
  -> BatchReport
  -> RunIndex
  -> Queue/Worker/Retry/DLQ/Replay
```

一句话：

```text id="zmsr22"
UNS 和 IT 让 Zephyr 具备数据处理能力；
Ingest 让这些能力变成可运行、可观察、可恢复、可交付的内核执行系统。
```

[Part 12 完]
下一批：Part 13 — Destination / Delivery / Recovery Plane
