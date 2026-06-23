# 02 Single Goal Task Unit Standard

## Goal Unit 定义

Goal Unit 是路线执行的最小工程任务单位。

一个 Goal Unit 必须足够小，可以在一次 Codex goal 中完成，但又必须足够完整，不能只做半截实现。

## 必备结构

每个 Goal Unit 必须包含以下部分。

| 部分 | 必须回答 |
| --- | --- |
| Task design | 本任务提升哪个内核能力？为什么现在做？ |
| Boundary/spec | 输入、输出、合同、artifact profile、no-go 是什么？ |
| Development | 允许修改哪些源码？禁止修改哪些源码？ |
| Test validation | 哪些行为测试、contract 测试、negative assertions 必须通过？ |
| Code audit | 是否有 import 泄漏、output 泄漏、secret 泄漏、contract drift？ |
| Red-team | 该任务是否需要破坏性验证？需要时测试什么攻击/错误路径？ |
| Performance/reliability | 是否涉及规模、并发、重试、恢复、资源使用？需要时如何验证？ |
| Documentation | 需要沉淀什么 docs/report？是否更新 capability statement？ |

## 标准模板

```text
Goal ID:
Phase:
Name:
Capability moved:
Why this unit:
Dependencies:
Allowed files:
Forbidden files:
Input shape:
Output/artifact shape:
Artifact profile:
Contracts:
Design/spec work:
Development work:
Tests:
Negative assertions:
Code audit checklist:
Red-team required:
Performance/reliability required:
Docs/report:
Acceptance:
Stop conditions:
Maturity change:
```

## 任务大小限制

一个 Goal Unit 不应同时跨越：

- 多个 runtime plane。
- 多个 provider/model。
- 多个 connector family。
- public API + runtime behavior。
- schema change + production runtime。
- benchmark authority + provider implementation。

如果出现这些组合，应拆成多个 Goal Units。

## 风险等级

| 风险 | 特征 | 必须附加 |
| --- | --- | --- |
| Low | docs-only、policy-only、small test-only | diff check、scope audit。 |
| Medium | narrow helper、artifact writer、single flow behavior | behavior tests、negative assertions、code audit。 |
| High | provider/OCR/VLM、queue/worker、delivery/recovery、security/public view | red-team、reliability/performance checks、strict stop conditions。 |

## Red-team 触发条件

以下任务必须包含红队或破坏性验证：

- secret/credential handling。
- public view/API。
- OCR/VLM/provider raw output。
- parser input safety。
- delivery webhook/object store/external service。
- queue/worker/replay/DLQ。
- artifact visibility。
- benchmark/report authority。

## Performance/reliability 触发条件

以下任务必须包含性能或可靠性验证：

- queue/worker。
- retry/replay/DLQ。
- large document / large record batch。
- artifact manifest hash stability。
- OCR/VLM/provider runtime。
- benchmark runner。
- delivery destination throughput or failure behavior。

## Maturity 声明规则

一个 Goal Unit 完成后只能提升它实际证明的能力。

示例：

```text
Goal completes artifact_manifest for UNS local text slice
=> can claim UNS local text slice has manifest registration
=> cannot claim complete artifact graph or public API
```

所有 Goal Unit 默认：

```text
No production maturity upgraded unless explicitly proven by readiness gates.
```
