# `trace_replay` 通用轨迹分析与受控回放规范

> **定位与零硬编码约束**：本文档定义 `tools/replay_aiperf_trace.py` 的轨迹输入校验、缓存块对齐统计口径、长度分位数计算及物理边界说明规范，主要服务于 `S1_PREPARE` 阶段 `sizing`（`s1_sizing`）离线分析轨迹生成 `cases/<case_id>/workload_replay.json` 及受控回放序列生成。全文严禁硬编码任何 Case ID、模型名、推理引擎名、硬件型号或固定窗口参数。

---

## 1. 轨迹时间单位核验（Time Unit Verification）

原始流量轨迹（Trace）在不同采集来源下可能使用不同的时间精度，任何静默假设都会导致到达率与回放时长出现数量级错误：

1. **显式单位声明与 `--time-unit` 参数**：
   - 工具支持 `--time-unit <ms|us|s|ns|auto>`。
   - 输入轨迹 JSONL 每条记录格式为：`{"request_id": "<str>", "arrival_offset": <float>, "unit": "<ms|us|s|ns>", "input_tokens": <int>, "prompt_token_ids": [<int>], "output_tokens": <int>, "session_id": "<str|null>"}`。
2. **禁止静默按单一单位硬算**：
   - 当 `--time-unit auto` 时，解析器必须从文件头或每条记录的 `unit` 字段显式读取时间戳物理单位；若缺失 `unit` 字段或存在无法识别的单位值，立即返回非零退出码并报错退出，**严禁默认当作 `ms` 或 `s` 硬算**。
   - 当显式指定 `--time-unit` 时，若与记录内 `unit` 冲突，同样必须校验并报告单位不一致错误。
   - 核验通过后，结合 `--scale` 缩放因子（`1.0` 为原速）统一归一化并输出 `detected_time_unit` 与 `normalized_duration_s`（单位：`s`），同时记录原始文件指纹 `source_trace_sha256`。

---

## 2. 块大小对齐与输入/输出长度分位数（Block Alignment & Length Quantiles）

为支撑 `architect` 与 `sizing` 在同一物理口径下进行内存容量规划与算力/访存瓶颈建模，轨迹分析必须执行严格的分块对齐与分位数统计：

1. **前缀缓存块对齐（`--block-size`）**：
   - 按目标系统配置的缓存分页粒度 `--block-size <int>`（单位：token 数，由外部从合同或勘察配置注入，禁止工具内写死常数）对 `prompt_token_ids` 进行整块切分与前缀哈希匹配。
   - 仅整块完全匹配的前缀计入可复用前缀长度，未对齐的尾部残余 token 与未命中块合并计入 **`uncached_miss_len`**。
2. **三组核心长度分位数输出**：
   - 在 `workload_replay.json` 中统一输出以下三组长度分布的 **`{p50, p90, p99, max}`** 分位数（单位：tokens）：
     - `input_len_quantiles`：原始输入序列总长度分布。
     - `output_len_quantiles`：目标输出生成长度分布。
     - `uncached_miss_len_quantiles`：分别置于 `reference_cache` 与 `cold_cache_estimate` 内。前者按服务端计数，后者按块对齐估算。
   - 若指定 `--emit-replay-jsonl <path>`，则同步生成标准化的时间轴缩放回放请求序列。

---

## 3. 历史参考轨迹、冷缓存估算与本案实测

`total_requests`、时间跨度、长度分布及回放序列只包含成功的计分请求，不含预热、取消或失败请求。两组统计均按输入 token 加权，不能平均每条请求的命中率。

1. `reference_cache`：统计原始轨迹中成功的 `warmup_request_count`，但只对计分请求取服务端 `usage_prompt_tokens` 与 `usage_prompt_cache_read_tokens`（`unit=tokens`）。每条必须满足 `0 <= cached <= prompt`。`observed_requests` 表示有效计数对数。仅覆盖全部计分请求且分母大于零时报告 `hit_rate = sum(cached) / sum(prompt)`，否则为 `null`，不能把缺失当零。计数完整时输出 `input_tokens`、`hit_tokens`、`miss_tokens` 和逐请求 `prompt - cached` 的分位数。
2. `cold_cache_estimate`：只将计分请求按轨迹顺序加入空的前缀树，不做预热或驱逐，按相同字段报告估算。优先用块哈希或 token ID；仅有会话标识与长度时只能推测同一会话的前缀延续，无法判断跨会话共享或改写。未提供可比前缀的请求不假设命中。旧字段 `infinite_cache_reuse_upper_bound` 与 `block_aligned_prefix_hit_upper_bound` 不再输出，估算不是物理上界。
3. 两组数据都不代表本次部署。合同要求在客户端启动前清空缓存时，场景仍可在计分前执行已声明的原生预热；模型应考虑保留的 KV、并发、路由、容量、驱逐和窗口差异。本案命中率必须取自本案实际请求，不可用参考轨迹或冷缓存估算作为 `activation_proof`。

**S1 交付**：工具输出不是完整的 `workload_replay.json`。`normalized_duration_s` 是首末发送时间之差，不能代替计分窗长。按派单在同一文件中补 `generation_rule`、`joint_distributions`、`observed_supply`、`conditional_supply` 和适用边界。轨迹不能支持某项推导时，保留可核实的数据并注明 `reason`、`scope`；`--scale` 缩放到达时间不等于重放闭环补位。

---

## 4. 只读流式处理与原子落盘规范

- `--trace` 原始文件全程以只读方式流式读取；正式 `S1_PREPARE` 分析禁止使用 `--max-requests` 截断（`--max-requests` 仅限调试预览）。
- 所有输出先写入 `<path>.<run_tag>.tmp`，完结后执行原子 `os.replace`；收到 `SIGTERM`/`SIGINT` 时立即清理 `.tmp` 残片，绝不污染原轨迹或留存半截 JSON。
