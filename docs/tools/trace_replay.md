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
     - `uncached_miss_len_quantiles`：扣除块对齐前缀命中后的真实未命中计算长度分布。
   - 若指定 `--emit-replay-jsonl <path>`，则同步生成标准化的时间轴缩放回放请求序列。

---

## 3. 离线无限缓存复用上界 vs 在线真实命中率边界说明

`workload_replay.json` 中的 `block_aligned_prefix_hit_upper_bound` 与 `infinite_cache_reuse_upper_bound` 仅代表**离线静态分析的理论上界**，使用方（尤其是 `architect`、`sizing` 与评估报告）必须明确其与在线真实运行命中率的物理边界差异：

1. **离线无限缓存假设的理想化条件**：
   - 离线 Trace 统计默认假设系统拥有**无限容量的前缀/KV 缓存池**且**无并发交错驱逐**（即历史出现过的所有前缀块均可永久驻留并在后续任意时刻被零损耗命中）。
2. **在线真实运行中的物理折损因素**：
   - **容量受限驱逐（LRU/LFU 等）**：真实服务设备的显存与主机内存 KV 缓存容量有限，热点前缀在长间隔后可能已被淘汰。
   - **请求交错与批处理调度**：高并发下多条长请求同时处于解码阶段会挤占可用 KV 块配额，进一步压缩前缀缓存驻留窗口。
   - **并发同时到达**：若多个共享相同前缀的请求在同一调度批次内并发到达，首包尚未完成预填充落盘前，后续同批请求可能无法复用其 KV 结果。
3. **口径使用纪律**：
   - `workload_replay.json` 的 `boundary_notes` 字段必须明确标注上述物理上界差异；**实际在线前缀缓存命中率必低于或等于 `infinite_cache_reuse_upper_bound`**。
   - 严禁将离线无限缓存复用上界直接当作在线实测命中率写入性能预测模型或作为生效证明（`activation_proof`）。

---

## 4. 只读流式处理与原子落盘规范

- `--trace` 原始文件全程以只读方式流式读取；正式 `S1_PREPARE` 分析禁止使用 `--max-requests` 截断（`--max-requests` 仅限调试预览）。
- 所有输出先写入 `<path>.<run_tag>.tmp`，完结后执行原子 `os.replace`；收到 `SIGTERM`/`SIGINT` 时立即清理 `.tmp` 残片，绝不污染原轨迹或留存半截 JSON。
