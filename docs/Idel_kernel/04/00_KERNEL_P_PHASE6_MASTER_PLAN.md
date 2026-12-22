# Kernel-P-Phase6 完整执行计划

---
goal_id: Kernel-P-Phase6-MASTER-PLAN
phase: Kernel-P-Phase6
name: Public, Security, Benchmark And Production Authority
mode: Planning_And_Dependency_Contract
status: revised_ready_for_entry_review
record_only: true
source_phase5_closeout_sha: 61d581e7c8e8a31a930443502a6cea32a6af2040
phase6_accepted_sha: not_applicable
---

## 1. 文档地位

本文把 `docs/Idel_kernel/01/11_PHASE_6_PUBLIC_API_SECURITY_BENCHMARK.md`、
`docs/Idel_kernel/02/08_PHASE6_PUBLIC_SECURITY_BENCHMARK_GOALS.md` 和
`docs/Idel_kernel/02/09_DEPENDENCY_ORDER_AND_RELEASE_GATES.md` 展开为可执行的
`Kernel-P-Phase6` 主计划。

本文是 planning contract，不是实现证据，也不升级任何能力成熟度。后续每个 gate 必须有独立
任务合同、源码、测试、运行产物、source review、record acceptance 和 accepted SHA。短名称
`P6-Gxx`、`P6-Qxx` 只表示 `Kernel-P-Phase6` 内的 gate，不代表另一条旧路线。

仓库中已有的 `validation/p6k_*`、`docs/p6k/*`、`tools/p6k_*` 或其他历史 P6K 材料，在
`Kernel-P-Phase6-ENTRY-RG0` 逐项核验前，不自动成为本阶段的 accepted evidence。可以复用
经过当前源码重放和独立审查的实现，但不能继承旧名称或历史报告的成熟度声明。

## 2. 已接受输入与当前事实

`Kernel-P-Phase5` final closeout 已接受，接受提交为
`61d581e7c8e8a31a930443502a6cea32a6af2040`。Phase5 提供：

- provider gate、no-download default 和外部 runtime plane；
- PaddleOCR、MinerU、Qwen-VL、GLiNER2、Qwen3-Embedding 的 bounded candidate 路径；
- candidate/evidence 与 DocTree truth 分离；
- DocTree 驱动的 derived export；
- UNS/IT/Ingest 的 artifact、workflow、delivery、failure/replay 基础；
- P5-Q01 最小 OCR corpus、CER/WER/数字指标和可复现报告格式；
- 一个经过 artifact manifest、workflow 和 unregistered-output detector 约束的 Phase5
  representative runtime closure。

这些事实只证明已接受的 bounded behavior。它们没有证明：

- OCR、parser、layout、table、VLM、NER、embedding 或 retrieval 的广泛质量；
- 默认 provider 或默认模型已经由 benchmark 选出；
- public API、完整 authn/authz 或 tenant isolation；
- production scheduler、distributed queue、exactly-once 或 transaction semantics；
- production readiness 或所有 connector/model/platform 组合均受支持。

P5-Q01 当前三个英文 project-generated fixture 的主要作用是验证 metric/evidence contract。
其 checked-in `metric_fixture` 不是 provider runtime 输出，不得作为模型质量分数。

## 3. Phase6 总目标

Phase6 把 Phase1 到 Phase5 已稳定的内核事实提升为四类可审计 authority：

1. **Benchmark authority**：公共 corpus、明确 metric、冻结 threshold、真实 runtime runner、
   regression baseline 和 release blocking。
2. **Public/product authority**：稳定 public view 和只暴露 public-safe facts 的 API。
3. **Security authority**：authn/authz、credential/secret policy、visibility enforcement、audit 和
   tenant/project boundary。
4. **Production authority**：针对明确 supported capability 的 packaging、SLI/SLO、failure drill、
   load/scale、rollback 和 release gate。

Phase6 的执行原则是先证明质量，再扩大产品暴露面。原路线中的 `P6-G01..P6-G06` 保留，
但编号不表示执行顺序。Benchmark authority 的数据、框架和真实质量 gates 应在 public API 和
production-supported 声明前完成。

### 3.1 Kernel-P 完成承诺

`Kernel-P-Phase6` 是 `Kernel-P-Phase1` 到 `Kernel-P-Phase6` 目标路线的最终实现与验收阶段，
不是另一个只建立 candidate/prototype 的过渡阶段。Phase6 final closeout 必须表示：

- `docs/Idel_kernel/00`、`01` 和已接受 Kernel-P gate 明确选择并登记的目标内核能力全部完成；
- 当前 package-level AGENTS support matrix 中保留的 source、destination 和 input paths 全部按
  其 bounded supported subset 完成 current-source、真实运行和恢复/交付重验证；
- UNS、IT、Ingest、model/provider、public/security、benchmark 和 production evidence 已经由
  同一 capability registry 约束；
- 任何 mandatory selected capability 未通过时，Phase6 保持 open，不允许静默移到未来阶段；
- future connector、新 progress family、企业能力和未登记蓝图扩展不属于本次完成承诺。

Phase6 中增加的 MIG、C、R、T、OPS 和 MATRIX closure 是原 `P6-G01..P6-G06` 的内部实现与
验收拆分，不形成新的长期阶段，也不改变 Kernel-P-Phase1 到 Phase6 完成目标内核的承诺。

Phase6 完成后允许的最大声明是：

```text
The selected and registered Kernel-P target kernel is implemented and independently revalidated.
Its bounded UNS, IT, Ingest, provider, public, security, benchmark, connector, and production
surfaces are backed by pinned corpora, real runtime evidence, frozen thresholds, and
release-blocking policy.
```

Phase6 仍不能声明：

```text
Unselected future blueprint capabilities, unregistered connector families, every possible
document/model/platform combination, distributed scheduling, or enterprise platform capabilities
are production supported.
```

## 4. 核心执行顺序

```text
Kernel-P-Phase6-ENTRY-RG0
  -> Kernel-P-Phase6-MIG01
  -> Kernel-P-Phase6-DATA01
  -> Kernel-P-Phase6-P6-G04A
  -> P6-Q01 + P6-Q02 + P6-Q03 + P6-Q04 + P6-Q05
  -> P6-Q06
  -> P6-Q-CLOSE

P6-G04A -> P6-G01
P6-G01 + P6-G03 -> P6-G02
P6-Q-CLOSE + P6-C01 + P6-T01 -> P6-R01
P6-R01 + P6-G01 + P6-G03 + P6-G02 -> P6-R02
P6-R02 -> P6-OPS01 -> P6-OPS02 -> P6-OPS03
P6-OPS03 -> P6-MATRIX-CLOSE -> P6-G05
P6-G05 -> P6-G06
P6-G06 -> Kernel-P-Phase6-FINAL-REVALIDATION-RG1
        -> Kernel-P-Phase6-FINAL-CLOSEOUT
```

允许并行：

- Q01 OCR 与 Q04 embedding/retrieval 可以在 G04A 稳定后并行；
- Q02 parser/layout/table 与 Q03 VLM/NER/DocTree 可以共享 corpus，但必须分别计分；
- G01 public view contract 可与后半段质量运行并行，但 G02 API 不能早于 G01 和 G03；
- MIG01、DATA01 和不修改 runtime 的 C01 inventory 部分可以在 ENTRY 通过后并行；
- connector mock/local/live 证据可以按 family 并行，但 C01 closure 必须覆盖完整 retained matrix；
- G05 可提前设计 drill contract，但不能在质量阈值和安全 runtime 之前给出 production claim。

禁止并行或倒序：

- 无 acquisition manifest 时下载并使用未知 revision 的数据；
- 无真实 provider/runtime 输出时定义 provider quality；
- 在 threshold schema 和 holdout policy 之后反向修改 corpus 以让结果通过；
- public API 早于 public view 和 security enforcement；
- production readiness 早于 benchmark threshold、failure drill 和部署事实；
- 用一个 representative connector 替代完整 retained connector matrix；
- 用分散 helper 测试替代 P6-R01/R02 真实统一 runtime closure；
- 把旧 docs/tests/validation 命名漂移留到 final closeout 之后；
- capability registry 自行引用自己生成的 acceptance 作为晋级证据。

## 5. Gate 0：Kernel-P-Phase6-ENTRY-RG0

### 5.1 目的

建立 Phase6 的真实代码基线和证据边界，不直接修改 runtime。

### 5.2 必须核验

- Phase5 final revalidation 和 final closeout accepted SHA 均为当前 HEAD 祖先；
- Phase1 到 Phase5 关键 representative flow 能在当前源码重放；
- `docs/Idel_kernel/00`、`01`、accepted gate records 和 package-level AGENTS 中已选择/登记的
  capability、source、destination、provider 和 runtime path 形成闭合 mandatory inventory；
- `p6k` 历史代码、工具、报告和 validation 文件逐项分类为：
  `reusable_after_revalidation`、`historical_only`、`superseded` 或 `blocking_debt`；
- P5-Q01 的 metric contract 可复用，但其 corpus 和 fixture report 不构成 quality authority；
- 当前模型资产、runtime 版本、许可证和 E 盘路径有可验证 inventory；
- 当前 CI、本地 Windows、Linux CI 和 external runtime 能力边界明确；
- 当前未跟踪测试输出和临时目录不进入 source truth。

### 5.3 输出

- `docs/Idel_kernel/03/P6-ENTRY-RG0.md`；
- current-source capability matrix；
- mandatory selected capability inventory，包含 owner、source symbol、test、runtime evidence、
  expected Phase6 closure 和禁止延期标记；
- legacy `p6k` reuse/supersession matrix；
- Phase6 blocker/debt list；
- 第一实现 gate 指向 `Kernel-P-Phase6-MIG01`，数据准备并行入口指向
  `Kernel-P-Phase6-DATA01`。

### 5.4 决策

- `PASS_ENTER_MIG01_AND_DATA01`
- `PASS_WITH_TARGETED_REVALIDATION_INSIDE_PHASE6`
- `BLOCKED_PENDING_PHASE5_OR_SOURCE_REPAIR`
- `STOP_ROUTE_AMBIGUITY`

## 6. DATA01：数据集获取与真值治理

### 6.1 目的

在下载大文件前建立 corpus registry、合法来源、版本、split、hash 和外部存储纪律。DATA01
不是质量结论，它只证明数据资产可重复获取和可审计。

### 6.2 外部存储位置

真实 benchmark 数据只进入外部 runtime plane：

```text
E:\Zephyr_Runtime\benchmarks\
  registry\
  omnidocbench\<revision>\
  doclaynet\<revision>\
  pubtables1m\<revision>\
  cord\v2\<revision>\
  mteb\<task>\<revision>\
  beir\<task>\<revision>\
  zephyr-private\<corpus-version>\
  reports\<benchmark-run-id>\
```

仓库只允许保存：

- acquisition/corpus manifest；
- dataset adapter 和 schema；
- license notice 或许可证引用；
- SHA256/file list；
- 小型、可分发、许可明确的 CI sample；
- aggregate quality report 和不含受限原文的 evidence；
- 下载脚本或命令模板，但不保存 credential。

不得提交：

- 大型 corpus；
- 模型权重；
- 私有文档；
- access token、cookie、session 或临时下载 URL；
- 来源不明或许可证不明确的数据镜像。

### 6.3 第一批公共 corpus

| Corpus | 主要用途 | 初始下载范围 | 获取入口 | 许可证/边界 |
| --- | --- | --- | --- | --- |
| OmniDocBench | 端到端解析、layout、reading order、table、formula | 固定官方 evaluation revision | `opendatalab/OmniDocBench` | 下载前记录 dataset terms 和 revision |
| DocLayNet | 页面布局定位和分类 | validation/test 优先 | `docling-project/DocLayNet` | CDLA-Permissive-1.0 |
| PubTables-1M | table detection/structure/HTML | test/validation archives，禁止首轮全量 train | `bsmock/pubtables-1m` 和 Microsoft 官方入口 | CDLA-Permissive-2.0；体积较大 |
| CORD v2 | receipt OCR、字段、金额和数字 | train/validation/test | `naver-clova-ix/cord-v2` | CC-BY-4.0 |
| MTEB selected tasks | embedding/retrieval | 任务白名单 | MTEB 官方 task registry | 按 task 记录许可证 |
| BEIR selected tasks | chunk + embedding 检索 | 2 至 4 个任务起步 | BEIR 官方 loader/source | 按 task 记录许可证 |
| `example-docs` | 格式兼容、malformed、安全和 determinism | 仓库已有样本 | 本地 | 不是 accuracy authority |

研究用途可选：

- FUNSD：仅在许可证允许的内部研究边界使用；
- XFUND：CC BY-NC-SA，只能作为非商业研究证据；
- SROIE、MultiNERD：在官方来源和许可证核验前不得进入 release authority。

### 6.4 Zephyr 私有真值集

公共 corpus 是当前质量建设的第一优先级。Zephyr 私有真值集在公共 baseline 建立后补充，
用于以下公共数据不足：

- 中文业务合同、财报、发票、扫描件和复杂跨页表格；
- DOCX/PPTX/XLSX/HTML/EML 的结构与 malformed 真值；
- Qwen image/table description factuality；
- Zephyr 业务 NER label；
- 真实 source-to-destination、manifest、delivery 和 replay 场景。

若个人收集数据与公共 corpus 重合，它只能进入 development/regression split，不能同时作为
独立 private holdout。最终 holdout 必须未参与 prompt、provider、threshold 或后处理调优。

### 6.5 Acquisition manifest 必需字段

```yaml
dataset_id:
dataset_family:
source_url:
repository_id:
revision_or_release:
retrieved_at:
license_id:
license_source:
redistribution_allowed:
commercial_use_allowed:
splits:
selection_filter:
expected_file_count:
expected_size_bytes:
file_manifest_sha256:
adapter_version:
ground_truth_format:
pii_or_sensitive_data_policy:
known_contamination:
intended_metrics:
prohibited_uses:
```

下载完成后必须验证：

- revision 不为浮动 `main`；
- 文件数、大小和 SHA256 与 manifest 一致；
- archive 解压不允许 path traversal、absolute path、symlink escape 或 zip bomb；
- dataset adapter 不修改原始真值；
- 许可受限 corpus 不进入公开 CI artifact 或可再分发包；
- 下载失败、缺文件或 hash drift 必须 fail closed。

## 7. P6-G04A：Benchmark Authority Framework

### 7.1 目的

把 P5-Q01 的 OCR metric starting point 扩展为跨 UNS、IT、model 和 ingest runtime 的通用
benchmark framework。Specific benchmark 由 Q01 至 Q06 提供；G04A 不自行宣称 provider
quality。

### 7.2 责任划分

- `zephyr-core`：只承载真正跨域稳定的 report/evidence 引用和 maturity vocabulary；
- `uns-stream`：document parser、layout、table、DocTree、chunk 和 model output adapters；
- `it-stream`：structured read、checkpoint、schema、projection 和 handoff adapters；
- `zephyr-ingest`：benchmark orchestration、artifact manifest、run evidence、delivery/runtime
  observation；
- `zephyr-api`：后续只读取已稳定的 public quality view，不拥有 scoring；
- `tools/`：离线 acquisition、runner 或 report 工具，必须有 `check-tools` 和测试；
- `benchmarks/`：小型 registry/manifest/CI sample，不能放外部大数据。

### 7.3 Framework contracts

- `BenchmarkCorpusRefV1`
- `BenchmarkCaseRefV1`
- `BenchmarkRuntimeProfileV1`
- `BenchmarkMetricDefinitionV1`
- `BenchmarkThresholdSetV1`
- `BenchmarkRunManifestV1`
- `BenchmarkCaseResultV1`
- `BenchmarkSliceResultV1`
- `BenchmarkQualityReportV1`
- `BenchmarkComparisonReportV1`
- `BenchmarkReleaseDecisionV1`

最终名称可在实现 gate 中调整，但必须 versioned、closed-key、typed 和 fail-closed。

### 7.4 Report 必需事实

- corpus ID、revision、manifest hash、split 和 filter；
- code SHA、dirty-worktree policy 和 dependency lock hash；
- provider/model ID、model revision、runtime/library version；
- device、OS、Python、CPU/GPU、VRAM/RAM 和 deterministic settings；
- input count、processed、failed、skipped、timeout 和 OOM；
- per-case、per-slice、macro 和 micro metrics；
- latency、throughput、peak memory 和 artifact size；
- threshold set ID、threshold revision、pass/fail 和 failure reasons；
- produced artifact refs、manifest hash 和 raw evidence policy；
- `observed_runtime` 与 fixture/simulated/imported result 的严格区分；
- explicit nonclaims。

### 7.5 Threshold governance

- threshold 必须在 release evaluation 前冻结；
- baseline、candidate 和 holdout split 分开；
- 不允许在同一 change 中降低 threshold 并用降低后的阈值接受失败 candidate；
- threshold 变化必须说明业务理由、历史分布和 regression 影响；
- aggregate pass 不能掩盖 mandatory slice failure；
- safety、numeric exactness、secret leak、artifact validity 等 hard gate 不能被平均分抵消；
- imported upstream benchmark 只能作为参考，Zephyr 必须保留自身真实 runtime run；
- benchmark runner、metric 和 report 版本变化必须触发 baseline invalidation 或 migration。

### 7.6 Anti-gaming 与 tamper tests

- ground truth mutation；
- prediction/metric omission；
- duplicate case；
- missing difficult slice；
- provider/profile spoof；
- model revision drift；
- result resealing；
- threshold downgrade；
- aggregate-only masking；
- absolute path/secret injection；
- imported report 冒充 observed runtime；
- stale evidence 冒充 current-source evidence。

## 8. P6-Q01：OCR 真实质量基线

### 8.1 范围

- PaddleOCR PP-OCRv5 canonical candidate；
- MinerU OCR/parse path 中可独立比较的 OCR 输出；
- 经单独授权的其他候选 provider；
- clean、degraded、scan、receipt、中文、英文、数字密集和 mixed-language slices。

### 8.2 指标

- CER、WER，均为 error rate，越低越好；
- exact line rate、exact page rate；
- numeric exact-token rate、numeric sequence exact-case rate；
- detection precision/recall/F1 和 bbox IoU（有 bbox 真值时）；
- timeout、failure、empty-output 和 hallucinated-extra-text rate；
- latency/page、pages/s、peak memory 和 warm/cold start。

`1 - WER` 只能作为粗略辅助，不得命名为 word accuracy。WER 可超过 1，必须保留原始
edit counts 和 reference counts。

### 8.3 必须证明

- prediction 来自真实 provider runtime；
- provider/model/runtime revision 可追踪；
- 输入与 ground truth SHA 绑定；
- 按语言、文档类、退化类型和数字密集度分层；
- public report 不包含 ground-truth 原文、私有路径或 secret；
- provider 失败不会被空输出或 skip 掩盖；
- 至少三次重复运行验证确定性或记录允许波动；
- threshold failure 阻止默认 provider 晋级。

## 9. P6-Q02：Parser、Layout、Table、Formula 与阅读顺序

### 9.1 范围

- selected text/Markdown/HTML；
- PDF、DOCX、PPTX、XLSX 的 dependency-gated paths；
- MinerU、PP-StructureV3、Docling 或当前已授权 parser candidates；
- PublicElement、DocTree、table HTML/LaTeX 和 reading order。

### 9.2 指标

- element/class precision、recall、F1；
- layout bbox mAP/IoU/F1；
- reading-order edit distance、Kendall-style order score 或固定等价定义；
- table TEDS、cell precision/recall/F1、row/column span accuracy；
- formula recognition metric 和 exact match；
- text coverage、duplicate element、missing element、cross-page linkage；
- malformed/unsupported/dependency-missing 的正确分类率；
- artifact validity、hash、determinism 和 unregistered output count。

### 9.3 必须证明

- wrapper/module existence 不等于 parser quality；
- dependency missing 和 malformed 输入明确失败；
- script/style/raw backend evidence 不进入 public element；
- Markdown/HTML remain input or derived，不成为 canonical truth；
- DocTree reconciliation 不隐藏 candidate conflict；
- table/formula/layout 分数分开，不以 OCR 文本分数代替；
- PDF/Office 只能按被测 subset 宣称。

## 10. P6-Q03：VLM、描述、NER 与 DocTree 语义质量

### 10.1 范围

- Qwen image description；
- table description；
- GLiNER2 NER；
- candidate-to-DocTree reconciliation；
- derived export factual consistency。

### 10.2 指标与 hard gates

- entity span/entity/type precision、recall、F1；
- factual entity/numeric exactness；
- image/table description grounded fact coverage；
- unsupported claim、hallucination 和 contradiction rate；
- candidate conflict retention；
- DocTree source/page/element lineage completeness；
- derived Markdown/HTML/TXT/LaTeX 与 DocTree 的 content consistency；
- prompt injection、secret echo 和 raw evidence leak 必须为零容忍 hard gate。

通用文本相似度不能单独证明 factuality。涉及金额、日期、ID、行列或实体的描述必须有
结构化 exactness/grounding 指标。

## 11. P6-Q04：Chunking、Embedding 与 Retrieval

### 11.1 范围

- rule-based chunker；
- layout-aware chunker；
- Qwen3-Embedding；
- selected MTEB/BEIR tasks；
- Zephyr 文档问答/检索 holdout。

### 11.2 指标

- chunk source/page/element ref integrity；
- boundary determinism、overlap 和 coverage；
- orphan/dangling/duplicate ref count；
- retrieval Recall@k、nDCG@k、MRR 和 MAP where applicable；
- multilingual/domain slices；
- embedding dimension、NaN/Inf、normalization 和 deterministic tolerance；
- throughput、batch latency、memory 和 maximum document behavior。

### 11.3 必须证明

- chunk quality 与 embedding quality 分开评估；
- no vector DB runtime 可继续作为边界，必要时只测试 in-memory evaluator；
- provider/model metadata 不进入 public content；
- source refs 与 P2/P5 provenance 对齐；
- oversized/empty element 行为明确；
- benchmark-only vector index 不构成 vector platform 支持。

## 12. P6-Q05：Structured Runtime、Connector 与 Delivery 正确性

### 12.1 范围

- local JSON、SQLite 和 preserved `airbyte-message-json`；
- 完整 retained IT source matrix：
  `http_json_cursor_v1`、`postgresql_incremental_v1`、
  `clickhouse_incremental_v1`、`kafka_partition_offset_v1`、
  `mongodb_incremental_v1`；
- 完整 retained UNS source matrix：
  `http_document_v1`、`s3_document_v1`、`git_document_v1`、
  `google_drive_document_v1`、`confluence_document_v1`；
- 完整 retained destination matrix：
  `filesystem`、`webhook`、`sqlite`、`kafka`、`weaviate`、`s3`、
  `opensearch`、`clickhouse`、`mongodb`、`loki`；
- checkpoint/resume、schema drift、retry/replay；
- projection/staging/vector handoff；
- 所有 retained destination 的 shared delivery payload、receipt、failure/retry、DLQ/replay 和
  credential-redaction discipline。

以上名称表示 package-level AGENTS 中已经登记的 bounded subset，不扩大为 vendor 全功能支持。
Phase6 必须完成每个 retained entry 的 current-source 与适用 authenticity tier；不能只验证一个
representative connector 后把其余 entry 留作未记录债务。

### 12.2 指标与场景

- record completeness、field fidelity 和 canonical ordering；
- duplicate/missing record rate；
- cursor monotonicity、checkpoint exactness 和 resume equivalence；
- checkpoint-only、no-new-record 和 corrupted checkpoint；
- retryable/non-retryable classification accuracy；
- source-to-destination reconciliation counts 和 hashes；
- replay provenance preservation；
- schema drift detection；
- delivery receipt/artifact manifest consistency；
- 每个 retained connector 的 config、identity、credential boundary、provenance、runtime
  observation、failure classification 和 recovery evidence；
- mock/local/live-service 分层及不可运行 live tier 的明确环境 blocker，不允许 mock 冒充 live；
- latency、throughput、memory 和 bounded batch behavior。

### 12.3 边界

- 不把 cursor proof 宣称为 CDC/changefeed；
- 不把 vector handoff 宣称为 vector execution；
- 不把单机 retry/replay 宣称为 exactly-once；
- 不把 connector subset 宣称为 Airbyte-like platform；
- live-service benchmark 必须与 mock/local benchmark 分层。

如果 package-level AGENTS 已登记的 entry 无法按其 bounded subset 通过，必须在 Phase6 内修复。
在修改支持声明前必须单独获得架构和路线授权；不得由某个实现 gate 静默删除 entry 来获得
Phase6 PASS。

## 13. P6-Q06：性能、可靠性与跨环境验证

### 13.1 运行矩阵

- Windows local external runtime；
- Linux CI portable path；
- CPU-only selected profiles；
- 已授权 CUDA/GPU profiles；
- cold start、warm run 和 repeated batch；
- small、medium、large 与 adversarial bounded inputs。

### 13.2 SLI candidates

- end-to-end completion rate；
- stage success/failure/timeout totals；
- p50/p95/p99 stage latency；
- documents/pages/records per second；
- peak RSS、VRAM、disk growth；
- queue wait、claim、retry、requeue、poison 和 orphan recovery；
- delivery success/failure、DLQ/replay outcome；
- artifact count/bytes、unregistered output count；
- deterministic hash agreement；
- provider crash/timeout/restart recovery。

### 13.3 Drills

- process crash；
- worker restart；
- stale lock；
- queue corruption；
- duplicate claim；
- provider timeout/OOM；
- disk full/permission failure；
- destination transient/permanent failure；
- DLQ tamper/replay；
- checkpoint corruption/regression；
- model/dataset missing或revision drift；
- secret injection 和 malicious artifact metadata。

除非另行授权，Phase6 不通过这些本地/单机 drills 宣称 multi-region、distributed scheduler、
fleet autoscaling 或 exactly-once。

## 14. P6-Q-CLOSE：质量权威收口

Q-CLOSE 只在 Q01 至 Q06 的 mandatory gates 通过后进行。必须：

- 冻结 corpus registry revision；
- 冻结 metric definitions 和 threshold sets；
- 记录每个 provider/profile 的 supported、candidate、failed 或 deferred 状态；
- 记录 mandatory slice failures 和 waivers；
- 生成 cross-provider comparison，但不以单一平均分代替场景选择；
- 给出默认 provider/profile 路由依据；
- 给出 quality debt、known regressions 和 evidence expiry；
- 明确哪些能力可进入 public/product surface。

Provider/profile 候选集合用于选择实现，不等于每个候选都属于 mandatory target capability。
ENTRY-RG0 必须区分 `mandatory_selected_capability` 与 `evaluation_candidate`。候选可以因质量失败
保持 disabled，但被 Kernel-P 路线选定的最终 OCR、document intelligence、NER、embedding 等
能力必须至少有一个达到冻结 threshold 的受支持实现，否则 Q-CLOSE 和 Phase6 不得通过。

允许的最大声明：

```text
Selected provider and runtime profiles are benchmark-qualified for explicitly named corpora,
slices, metrics, thresholds, hardware/runtime profiles, and supported output contracts.
```

不允许声明：

- all-document quality；
- all-language quality；
- all-provider superiority；
- benchmark 数据之外的 production quality；
- 因单一 fixture 通过而成为默认 provider。

## 15. P6-G01：Public View Contract Stabilization

### 15.1 稳定对象

- `PublicJobView`
- `PublicArtifactView`
- `PublicDocumentView`
- `PublicSyncView`
- `PublicDeliveryView`
- `PublicQualityView`
- `PublicCapabilityView`

### 15.2 必须满足

- 只包含 stable public-safe facts；
- public IDs 不泄漏本地路径、credential、raw source config 或 backend handle；
- artifact visibility 在 projection 时再次强制执行；
- `DeliveryReceipt.details` 继续属于 operator/evidence，不能直接成为 public schema；
- raw OCR/VLM/provider output、prompt、response、debug、stack trace 默认不可见；
- benchmark public view 只展示经允许的 aggregate 指标和 evidence refs；
- internal artifact ID 不能通过枚举或错误响应泄漏；
- contract versioning、compatibility 和 deprecation policy 明确。

此 gate 可以不引入 HTTP。若 public view 无法在纯 projection 层安全稳定，必须 STOP，不能用
API 层临时过滤掩盖 contract 问题。

## 16. P6-G03：Visibility And Security Runtime

G03 在 G02 API 前完成 runtime enforcement。

### 16.1 能力

- authn identity、project/tenant scope 和 authorization decision；
- `CredentialRef` 与 secret material 分离；
- public/operator/internal/evidence/derived/benchmark visibility enforcement；
- artifact access decision；
- audit event；
- provider/model/download/network policy；
- security-sensitive config validation 和 redaction。

### 16.2 Red-team

- token/password/api_key/authorization/cookie/private_key metadata；
- absolute path、UNC path 和 path traversal；
- artifact ID guessing；
- tenant/project crossover；
- forged visibility；
- receipt details leak；
- raw provider output leak；
- prompt injection/HTML/script content；
- SSRF 和 malicious source URL；
- oversized body、decompression bomb 和 parser resource abuse；
- audit suppression 或 forged actor；
- error/stack trace leak。

### 16.3 安全证据

- deny decision 必须可审计但不回显 secret；
- audit log 必须 tamper-evident 或至少 hash/accounting-bound；
- credential rotation 不改变 stable task/source identity；
- secret material 不进入 task、queue、artifact、report、log 或 public response；
- test secret 和 live secret 分层，live secret 不进入仓库。

## 17. P6-G02：Public API Surface

G02 只投影已稳定 public view，不改变 UNS、IT、Delivery 或 provider semantics。

### 17.1 最小 API surface

- submit selected job；
- get job status；
- list/get permitted artifacts；
- get selected document/sync/delivery/quality views；
- cancel where current runtime truthfully supports；
- health/readiness 分离；
- capability discovery 读取 accepted capability registry。

具体 endpoint 在 G02 gate 冻结，本计划不提前固定 URL。

### 17.2 必须证明

- authn/authz 和 project/tenant boundary；
- closed request validation 和 request size limits；
- stable versioned error model；
- idempotency 只按明确支持的 request subset 声明；
- timeout/cancellation 不产生 false success；
- API 不直接导入 flow/runtime internals，必须经过 adapter/application boundary；
- internal path、artifact、receipt、provider 和 stack trace 不泄漏；
- concurrency/timeout/rate-limit sanity；
- OpenAPI/schema 与实际 response 一致；
- API 只暴露 capability registry 中 accepted 且未过期的能力。

### 17.3 非声明

- public API 不等于 hosted platform；
- local runner 不等于 production scheduler；
- request idempotency 不等于 exactly-once；
- artifact download 不等于 public raw evidence access。

## 18. P6-G05：Production Runtime Readiness Gates

### 18.1 目的

只对明确 supported capability 从 `local/operator proven` 或 `benchmark-qualified` 评估到
`production-candidate`，再由完整 evidence 决定是否可成为 `production-supported`。

### 18.2 必需事实

- deployment/package/install/upgrade/uninstall；
- clean machine 和 offline/controlled-network installation；
- runtime/model/data location；
- config/secrets lifecycle；
- queue/worker/lock/delivery/replay operational limits；
- health、readiness、metrics、logs、audit 和 runbooks；
- SLI/SLO、error budget 和 alert ownership；
- capacity/load profile 和 resource envelope；
- backup/restore where state exists；
- rollback、incident、evidence retention 和 evidence expiry；
- supported OS/device/provider/dataset/connector matrix。

G05 通过依赖 `P6-OPS01`、`P6-OPS02`、`P6-OPS03` 和 `P6-MATRIX-CLOSE`。这些是 G05 的
mandatory implementation closures，不是可以留到 Phase6 之后的建议项。

### 18.3 Production maturity

```text
module_exists
  -> behavior_proven
  -> representative_runtime_proven
  -> benchmark_qualified
  -> production_candidate
  -> production_supported
```

每次晋级必须引用不同层面的外部证据。不能由同一 helper 同时生成结果、批准结果并更新
capability maturity。

## 19. P6-G06：Release Gate And Capability Registry

### 19.1 Registry 必需字段

```yaml
capability_id:
capability_version:
owner:
flow_family:
supported_subset:
maturity:
source_evidence:
contract_evidence:
test_evidence:
runtime_evidence:
benchmark_evidence:
security_evidence:
production_evidence:
code_sha:
dependency_lock_sha:
model_revisions:
dataset_revisions:
threshold_set:
supported_environments:
nonclaims:
known_debts:
evidence_created_at:
evidence_expires_at:
promotion_decision:
promotion_approver:
```

### 19.2 Release blocking

Release 必须因以下情况失败：

- mandatory quality threshold failure；
- mandatory slice 缺失；
- corpus/model/dependency revision drift；
- stale/expired evidence；
- public/security leak；
- critical failure drill failure；
- artifact manifest/unregistered output failure；
- unsupported environment 被标为 supported；
- capability 只有 docs/plan/fixture 而没有 current-source runtime evidence；
- acceptance evidence 自引用或被篡改。

Registry 是证据索引，不是事实制造器。文档状态不能覆盖代码、测试和真实运行失败。

## 20. Phase6 必须完成的内部 Closure Gates

这些 closure 不增加 Phase6 之外的新路线。它们把 G01 至 G06 中容易被笼统文字掩盖的工作
变成有限、可测试、不可静默延期的验收单元。

### 20.1 P6-MIG01：路线、文档、测试与验证资产对账

必须：

- 统一 `Kernel-P-Phase` 命名，清点并处理与当前路线冲突的旧 plain-P、P4.5、P6K 状态文字；
- 对根和 package-level `AGENTS.md`、Makefile targets、pytest markers、CI workflow、docs、
  validation、tools 和 generated reports 建立 owner/status matrix；
- 旧 `p6k` 资产逐项标为复用并重放、历史保留、已替代或删除候选；
- 将 retained test coverage 映射到当前 capability，而不是仅按历史 gate 名称计数；
- 检查 fixture/golden 的来源、license、owner、更新规则和 generated-output lifecycle；
- 修复会使当前 source truth、test discovery、CI 或 release gate 产生歧义的漂移。

MIG01 不得通过批量改名隐藏仍在运行的旧行为，也不得把 validation report 当作 runtime evidence。

### 20.2 P6-C01：完整 Retained Connector Revalidation

必须覆盖 Q05 列出的全部 retained source、destination 和 preserved input path。每个 entry 至少证明：

- config/spec closed validation；
- stable task/source/delivery identity；
- credential 不进入 identity、artifact、log 或 public view；
- Zephyr-owned artifact/payload；
- provenance/checkpoint 或 document selection facts；
- retryable/non-retryable 和 timeout behavior；
- shared delivery、receipt、DLQ/replay compatibility where applicable；
- mock/local/live-service tier truth；
- current source、focused test、runtime evidence、supported subset 和 nonclaims。

C01 可以分 source/destination family 子任务执行，但最终 C01 record 必须汇总完整矩阵。它不新增
未登记 connector，不实现当前明确 deferred 的 CDC、long-lived sync、async bulk job 或
enterprise connector。

### 20.3 P6-R01：统一双流 Source-To-Destination Runtime Closure

必须至少执行：

- 一个真实 selected UNS source，通过 route、UNS runtime、PublicElement/DocTree/chunk、
  artifact/workflow、shared delivery 到一个 durable destination；
- 一个真实 selected IT source，通过 route、IT read/checkpoint/projection/handoff、
  artifact/workflow、shared delivery 到一个 structured destination；
- UNS failure、IT checkpoint/resume failure 和 delivery failure/replay 场景；
- repeated run determinism 和 source/output reconciliation；
- artifact manifest、workflow、receipt、runtime status、quality evidence 和 unregistered detector；
- public/operator/internal/evidence visibility；
- no UNS/IT private type leakage across shared orchestration。

P6-R01 必须调用正式 runtime owner，不能用直接串联 helper 的测试冒充。其目的不是测试所有
connector 笛卡尔积，而是证明所有选定内核层在同一主干中真实组合。

### 20.4 P6-R02：API 驱动的 Job/Workflow Lifecycle Closure

在 G01、G02、G03 和 R01 通过后，必须证明：

- authenticated submit -> task/run identity -> route -> selected flow -> delivery；
- job status、artifact view、quality/capability view 和 allowed result retrieval；
- cancel/timeout/failed/partial/replayed 状态不产生 false success；
- API、queue、worker、runtime、artifact、delivery 和 audit 的 run refs 一致；
- concurrent requests、duplicate request、restart 和 recovery 的 bounded behavior；
- public response 与 internal evidence 分离；
- API 不创建第三条 execution path。

### 20.5 P6-T01：测试体系与 CI 升级

必须建立：

- capability-to-test inventory；
- unit、contract、fixture、integration、authenticity、benchmark、load、recovery 和 live-service
  marker taxonomy；
- Windows/Linux、CPU/GPU、portable/external-runtime matrix；
- PR、scheduled、release-candidate 和 manually authorized live gates；
- flaky test、timeout、artifact cleanup 和 test isolation policy；
- public benchmark 小样本 CI 与完整外部 corpus scheduled run；
- stale golden、orphan fixture、uncollected test 和 silently skipped mandatory tier detector；
- current `make tidy`、`make check`、`make test` 与 Phase6 release commands 的一致入口。

已有测试不因历史数量多而自动满足 T01；必须证明它们仍命中当前 source 和 capability contract。

### 20.6 P6-OPS01：部署、安装与配置 Closure

必须证明：

- clean-machine install、upgrade、uninstall 和 rollback；
- Windows 和声明支持的 Linux package/runtime；
- offline/no-download default 与 controlled-network model/data acquisition；
- model、dataset、cache、state、logs 和 secrets 的外部 runtime layout；
- config schema、environment override、credential reference 和 permission boundary；
- version/lock/model/corpus compatibility preflight；
- service/process startup、health、readiness 和 graceful shutdown。

### 20.7 P6-OPS02：Observability、Load 与 SLO Closure

必须证明：

- shared run/task/workflow/source/destination/provider correlation；
- metrics、structured logs、audit 和 operator inspectability；
- selected UNS、IT 和 API load profiles；
- concurrency、queue depth、backpressure、timeout 和 resource caps；
- p50/p95/p99、throughput、error rate、recovery time 和 capacity envelope；
- SLI/SLO、error budget、alert threshold、owner 和 runbook；
- raw/secret/internal evidence 不进入 public telemetry。

### 20.8 P6-OPS03：Failure、Recovery、Upgrade 与 Incident Closure

必须执行：

- process/worker/provider crash；
- stale lock、orphan、duplicate claim 和 queue corruption；
- checkpoint corruption、resume 和 source reacquisition；
- destination outage、DLQ、tamper rejection 和 replay；
- disk/permission/resource exhaustion；
- deployment upgrade failure 和 rollback；
- state backup/restore where applicable；
- incident evidence、operator action、recovery objective 和 post-run reconciliation。

### 20.9 P6-MATRIX-CLOSE：已登记目标内核覆盖矩阵

MATRIX-CLOSE 汇总但不替代前述 gates。必须：

- 每个 mandatory selected capability 至少有 current source、contract、test、runtime、security、
  quality 和 production evidence，或明确标记某类 evidence 为合理 N/A；
- 每个 retained connector 至少完成自身真实性 tier，并在至少一个 shared runtime/delivery
  组合中被验证；
- 用 risk-based/pairwise matrix 覆盖关键 source-flow-destination-provider-environment 组合；
- 所有 critical boundary 和 failure family 都有负向证明；
- 不要求无意义的完整笛卡尔积，但不能用 pairwise 原则遗漏唯一实现路径或高风险组合；
- 未通过的 mandatory entry 阻止 G05、G06 和 final closeout。

## 21. 每个实现 Gate 的固定验收结构

每个 Phase6 implementation gate 至少包含：

1. Mandatory preflight：HEAD、branch、dirty/staged、baseline SHA。
2. Source scope：允许/禁止文件和 package ownership。
3. Contract：输入、输出、version、closed keys、error semantics。
4. Behavior：真实路径，不以 mock 代替被声明能力。
5. Artifact：路径、kind、visibility、producer、hash、source/run/workflow refs。
6. Determinism：重复运行和允许波动字段。
7. Failure：negative、malformed、timeout、tamper、partial failure。
8. Security：secret/path/raw evidence/tenant boundary。
9. Performance：该 gate 要求的 bounded load 或明确 N/A。
10. Regression：受影响 package 和上游 accepted spine。
11. Independent source review：按 severity 给出 finding。
12. Record acceptance：只能在 finding 关闭和 required checks 通过后更新 accepted SHA。

## 22. Test 与运行分层

### 22.1 普通 CI

- unit/contract；
- 小型 fixture/golden；
- benchmark schema/metric determinism；
- security red-team；
- API contract；
- portable mock/no-download；
- artifact/manifest/unregistered detector；
- 不依赖大型模型、GPU、私有数据或 live service。

### 22.2 Scheduled benchmark

- 固定公共 corpus；
- 固定 provider/model revision；
- CPU/GPU matrix；
- 真实 quality report；
- regression comparison；
- 阈值判定；
- 外部 `E:\Zephyr_Runtime` 或 Linux benchmark runtime plane；
- aggregate artifact 上传，不上传受限 corpus 或 secret。

### 22.3 Live/service 与 production-candidate

- 使用显式 marker 和审批；
- credential 从外部 secret plane 注入；
- 与 mock/local result 分开；
- 记录服务版本、region、配置和费用边界；
- 不允许 live pass 掩盖 local/portable failure。

## 23. 最低质量报告切片

任何文档质量报告至少按以下切片输出：

- language；
- document family；
- native digital / scan / photo；
- clean / blur / low contrast / rotation / compression；
- text density；
- numeric density；
- table/formula presence；
- page count；
- provider/profile/model revision；
- CPU/GPU runtime；
- success/failure/timeout/OOM。

任何 structured runtime 报告至少按以下切片输出：

- source family；
- full refresh / incremental；
- record count/batch size；
- checkpoint/resume；
- schema stable/drift；
- retryable/non-retryable；
- destination family；
- mock/local/live-service。

## 24. Phase6 全局停止条件

遇到以下情况必须 STOP 或降级声明：

- 数据来源、许可证、revision 或 hash 不明确；
- benchmark 只使用 synthetic fixture 却宣称 provider quality；
- 真实运行被 imported/hand-built report 冒充；
- threshold 在看到 holdout 结果后为通过而修改；
- API 暴露 internal/evidence/raw provider facts；
- credential material 被持久化；
- public API 绕过 G01/G03；
- production claim 没有 benchmark、SLO 或 failure drill；
- connector/model/module existence 被升级为广泛支持；
- benchmark 只报告 aggregate，不报告 mandatory slices；
- corpus 或模型下载默认写入仓库/C 盘；
- lockfile/dependency/model download 未获对应 gate 授权；
- 旧 `p6k` 报告未经 current-source 重放被当作 Kernel-P accepted evidence；
- source review finding 未关闭就进行 record acceptance。

## 25. Phase6 Final Revalidation

`Kernel-P-Phase6-FINAL-REVALIDATION-RG1` 必须独立完成：

- accepted chain ancestry；
- current-source review，不只读取记录；
- public API auth/security red-team；
- benchmark corpus/metric/threshold/revision replay；
- mandatory quality thresholds；
- MIG01 路线/docs/tests/validation 对账；
- C01 完整 retained connector matrix；
- R01 统一 UNS/IT source-to-destination runtime；
- R02 API-driven job/workflow lifecycle；
- T01 test/CI matrix；
- UNS、IT、Delivery representative runtime；
- queue/worker/replay/failure drills；
- OPS01 package/install/clean-machine proof；
- OPS02 observability/load/SLO proof；
- OPS03 failure/recovery/upgrade/rollback proof；
- MATRIX-CLOSE mandatory capability coverage；
- capability registry anti-tamper/stale-evidence tests；
- Windows/Linux 和已声明 device/runtime matrix；
- `make tidy`、`make check`、`make test`、focused external-runtime gates；
- tracked/untracked/generated output reconciliation。

任何 required gate 失败都不得通过文档修辞降级为 PASS。

## 26. Phase6 Final Closeout

Final closeout 必须列出：

- accepted gate chain 和每个 accepted SHA；
- supported capability/subset；
- public API surface；
- security enforcement boundary；
- corpus、metric、threshold 和 provider/profile qualification；
- production-supported 与 production-candidate 的区别；
- supported environment matrix；
- non-mandatory remaining debts、evidence expiry 和目标内核完成后的增量演进边界；
- explicit nonclaims。

Final closeout 是 record-only，不能替代 final revalidation，也不能在同一个未审查实现提交中
自我接受。任何 mandatory selected capability、retained connector 或 required closure 未通过时，
Final closeout 必须 STOP。Phase6 accepted final closeout 的含义是已选择和登记的 Kernel-P 目标
内核完成，不是 preliminary v1，也不是把承诺范围推迟到未定义的下一阶段。

## 27. 建议的首批任务

### 27.1 第一任务

```yaml
goal_id: Kernel-P-Phase6-ENTRY-RG0
mode: Read_Only_Source_And_Evidence_Reconciliation
code_change_allowed: false
test_change_allowed: false
docs_change_allowed: true
decision:
  - PASS_ENTER_MIG01_AND_DATA01
  - PASS_WITH_TARGETED_REVALIDATION_INSIDE_PHASE6
  - BLOCKED_PENDING_PHASE5_OR_SOURCE_REPAIR
  - STOP_ROUTE_AMBIGUITY
```

### 27.2 第二任务

```yaml
goal_id: Kernel-P-Phase6-MIG01
mode: Route_Docs_Tests_Validation_Reconciliation_Gate
required:
  - mandatory selected capability inventory
  - Kernel-P namespace reconciliation
  - legacy p6k asset classification
  - AGENTS/Makefile/pytest/CI/docs/validation ownership matrix
  - current test discovery and capability coverage map
```

### 27.3 第三任务

```yaml
goal_id: Kernel-P-Phase6-DATA01
mode: Dataset_Acquisition_And_Registry_Gate
external_runtime_write_allowed:
  - E:\Zephyr_Runtime\benchmarks
repository_large_dataset_write_allowed: false
network_download_allowed: only_after_manifest_and_license_preflight
required_initial_corpora:
  - OmniDocBench
  - DocLayNet validation/test
  - PubTables-1M test/validation subset
  - CORD v2
```

### 27.4 第四任务

```yaml
goal_id: Kernel-P-Phase6-P6-G04A
mode: Benchmark_Authority_Framework_Implementation_Gate
required:
  - corpus registry
  - metric registry
  - threshold registry
  - observed-runtime runner
  - deterministic report
  - tamper and gaming rejection
  - release-blocking decision
```

## 28. 最终边界

本计划不表示 Phase6 已开始或已完成，不授权网络下载、dependency/lockfile 变化、模型切换、
public API 发布或 production claim。它只确定接下来采用 Kernel-P-Phase6 命名和质量优先依赖
顺序：

```text
entry reconciliation
-> route/docs/tests/validation reconciliation
-> governed dataset acquisition
-> benchmark authority and real quality qualification
-> complete retained connector revalidation
-> unified UNS/IT source-to-destination runtime closure
-> stable public views and security runtime
-> public API-driven lifecycle closure
-> deployment, observability, load, failure, recovery, upgrade, and rollback closures
-> mandatory target-kernel coverage matrix
-> evidence-backed capability registry
-> independent final revalidation and closeout
```

Phase6 accepted final closeout 即 Kernel-P 路线已选择和登记的目标内核完成。之后可以进行新的
增量演进，但不能用后续演进补交 Kernel-P-Phase1 到 Phase6 已承诺的 mandatory capability。
