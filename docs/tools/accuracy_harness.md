# `accuracy_harness` 通用精度与退化评测规范

> **定位与零硬编码约束**：本文档定义 `tools/openai_accuracy_harness.py` 的无场景绑定调用协议、评测模式、配对统计口径及自然终止接受长度 $\tau$ 测量规范。严禁在文档或调用中硬编码任何特定 Case ID、模型名称、推理引擎名称、硬件型号或主机名；所有模型标识、端点 URL、题库路径与阈值均由外部参数与 `cases/<case_id>/accuracy_subset_lock.json` 动态注入。

---

## 1. 评测模式边界：逐元素严格对齐 vs 非逐元素评测

`tools/openai_accuracy_harness.py` 通过 `--mode` 参数严格区分两类不同性质的精度校验，严禁混用或越级声明：

| `--mode` 取值 | 适用改动性质 | 核心判定口径 | 越界约束 |
|---|---|---|---|
| `pixelwise_exact` | 声称**数学完全等价**的改动（如纯通信优化、内存布局重排、调度逻辑重构） | 逐题比对候选输出与基线的 `raw_token_ids` 与 `response_text`，要求 **`pixelwise_mismatches == 0`**（逐 token 完全一致） | 存在浮点近似、量化、投机采样或非确定性核函数修改时，禁止声明 `pixelwise_exact` |
| `sampled_eval` | 非数学逐元素等价改动（如近似计算、量化、采样/草稿模型相关改动、跨架构 bringup） | 基于完整响应文本与标准答案/基线进行统计配对验收，综合校验主集相对准确率、长文净少对、`zlib` 复读率与最小解码长度 | 禁止仅比对单个局部字段或跳过解码内容校验 |

---

## 2. 最小集 `accuracy_min.jsonl` 与完整集 `full_accuracy.jsonl` 配对协议

使用 `--subset-lock` 锁定题号，`--mode min` 只取 `min_subset_ids`，`--mode full` 取 `full_subset_ids`。提供 `--dataset` 只改变题目来源。验收按阶段锁定的题号配对，卷外题不计分。锁内重复题不选取任一答案；重复、缺题、缺答或提供基线但缺配对时返回 `G14` 和 `is_complete=false`，不补造答卷。

1. **阶段分工与产出路径**：
   - **`S1_PREPARE`（基线冻结）**：`e2e` 锁定 `cases/<case_id>/accuracy_subset_lock.json`（含完整客观标准答案 Gold Labels、最小解码长度 `min_decode_tokens` 与 `zlib` 复读率上限）。当基线可运行时，采集并冻结只读基线 **`cases/<case_id>/accuracy/frozen_base.jsonl`**。
   - **`S2_OPTIMIZE`（Worker 最小冒烟集）**：`worker` 在抽样锁定的最小集上运行并输出 **`accuracy_min.jsonl`**，用于快速阻断明显精度退化。
   - **`S3_INTEGRATE`（合流完整集）**：`e2e` 在完整锁定题库上运行并输出 **`full_accuracy.jsonl`**，作为进入 `S4_FORMAL` 前的硬性准入依据。
2. **配对与准确率门禁**：
   - 当 `frozen_base.jsonl` 存在时，`accuracy_min.jsonl` 与 `full_accuracy.jsonl` 均必须传入 `--baseline-jsonl <path>`，按 **`question_id`** 与只读基线逐题精确配对（`paired_questions`）。
   - 配对主集相对准确率比率必须满足：
     $$\text{relative\_acc\_ratio} = \frac{\text{candidate\_correct}}{\max(\text{base\_correct}, 1)} \ge 0.98$$
   - 严禁修改、覆盖或过滤只读 `frozen_base.jsonl` 与题库 `--dataset`；若评测被信号中断，仅允许在 `.tmp` 落盘 `is_complete=false, was_cancelled=true`，不可用于通过门禁。

---

## 3. `NOT_RUNNABLE` 首轮客观标准答案（Gold Labels）无环验收机制

当原装基线在当前目标物理环境下确认不可运行（`loop_state.y0_status == "NOT_RUNNABLE"`，不以 `0` 冒充测得零吞吐）时，系统尚未拥有 `accuracy/frozen_base.jsonl`。为防止“没有基线就无法验精度”的死锁，执行以下无环验收协议：

1. **首轮无基线直验客观标准答案**：
   - 在 `S1_PREPARE` 阶段，`accuracy_subset_lock.json` 已预先锁定包含客观标准答案（`expected_answer`，即 Gold Labels）的评测集。
   - 在首个可运行版本到达前（`frozen_base.jsonl` 尚不存在），调用 `openai_accuracy_harness.py` 时省略 `--baseline-jsonl`，直接对照 `--subset-lock` / `--dataset` 中的客观标准答案 `expected_answer` 判定每题 `correct`（仅提取剥离 `<think>...</think>` 后的最后一次显式答案标记如 `Final answer:` / `\boxed{}` 或末行最终答案，绝不将推理过程中途提及的金标误判为正确），同时强制执行最小解码长度与 `zlib` 复读率上限校验（默认字节下限 `128B`、压缩比阈值 `0.25`，与 `rsi.verifier` 单源一致）。
2. **首轮 PASS 后固化基准**：
   - 一旦该首个可运行版本通过 `S4_FORMAL` 正式压测与 `auditor` 独立盲审（`verdict == "PASS"`），微内核随即将该版本在 `S3` 产出的 `full_accuracy.jsonl` 正式固化为 `cases/<case_id>/accuracy/frozen_base.jsonl`。
   - 自此之后的所有后续轮次均自动切换回标准 `frozen_base.jsonl` 逐题配对验收口径。

---

## 4. 长文净少对（Long-Context Net Loss）

为防止模型在短题上持平甚至略微提升、但在长上下文推理上发生隐性退化（如注意力截断、位置编码异常或 KV 驱逐错误），必须单独统计长文子集指标：

1. **长文子集界定**：
   - 依据 `--long-context-threshold` 或题库自带标记 `is_long_context == true` 筛选长上下文题目集合（`long_context_total`）。
2. **净少对计算口径**：
   - 统计长文子集中“基线答对但候选答错”的题数减去“基线答错但候选答对”的题数，即 **`long_context_net_loss`**。
   - 硬门禁要求：净少对题数不得超过 **`max(2 题, 3%)`**（按 `long_context_total` 折算）；超出即触发 **`G14_ACCURACY_OR_TAU_FAILED`**。

---

## 5. `zlib` 复读率与最小解码长度校验

针对推理优化中常见的“死循环复读退化”和“空输出/极短早退作弊”，强制执行双重内容完整性校验：

1. **`zlib` 复读率检测**：
   - 从每题的 `response_text` 重算 `zlib_ratio`，不以自报标记代替原文。达到最小字节数且压缩比低于阈值时标记 `is_repetition = true`。
   - 硬门禁要求：与基线配对相比，**新增复读题数 `zlib_new_repetitions <= max(3 题, 0.3%)`**，且候选集**总复读占比 `zlib_total_ratio < 1%`**。
2. **最小解码长度（`min_decode_tokens`）**：
   - 强制校验每题有效生成长度 **`decode_tokens >= min_decode_tokens`**（默认约束如 `>= 2`）。
   - 记录全集观测最小值 `min_decode_tokens_observed`，防止通过提前输出结束符或空响应刷高吞吐或规避复读检测。

---

## 6. 关闭 `ignore_eos` 自然终止接受长度 $\tau$ 测量规范

涉及投机采样、草稿验证或任何影响序列提前终止行为的优化时，严禁在强制打满长度的设置下虚增平均接受长度 $\tau$：

1. **强制关闭 `ignore_eos`**：
   - 测量自然接受长度 $\tau$ 时，必须显式确保 **`--ignore-eos` 关闭（`ignore_eos = false`）** 并开启 `--measure-tau`，使请求在真实生成结束符（EOS）时自然终止。
2. **输出与门禁核验**：
   - `--ignore-eos` 只控制在线请求；离线 `--candidates-jsonl` 保留逐题设置，缺失或混合时汇总的 `ignore_eos` 为 `null`。锁内每题都须有 `ignore_eos: false`、`finish_reason: "stop"` 和接受长度实测值，才按题平均得到 `natural_tau_mean`。证据不足时不报告自然终止成绩，普通精度仍可独立评测。
   - 任何修改了生成逻辑或采样接受机制的方案，若未在 `ignore_eos=false` 下重测 $\tau$ 或 `natural_tau_mean` 与有效输出一致性不达标，均直接触发 **`G14_ACCURACY_OR_TAU_FAILED`**。
