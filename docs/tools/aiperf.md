# `aiperf` 通用压测客户端与导出解析规范

> **定位与零硬编码约束**：本文档为跨硬件、跨引擎、跨负载的通用压测工具操作与解析规范，供 `profiler`、`worker`、`e2e`、`auditor` 及适配器 `rsi/adapters/aiperf.py` 遵循。全文严禁绑定或假设任何具体 Case ID、加速设备型号、模型名称、推理引擎名称或集群主机名；所有端点、物理设备分母（`physical_device_count`）、并发档位与窗口时长均由 `case_spec.json` 与派单环境变量动态注入。

---

## 1. 版本与包络兼容（Version & Envelope Compatibility）

不同版本的 `aiperf` 导出的原始汇总 JSON 在顶层包络与嵌套结构上存在差异，下游禁止对未归一化原始导出做脆弱硬路径索引，必须统一通过 `rsi/adapters/aiperf.py` 解析：

1. **版本握手与包络识别（`detect_envelope_version`）**：
   - 解析原始汇总 JSON 时，首先探测工具主/次版本（`tool_version`）及包络形态：
     - **`flat_summary`**：扁平汇总字典结构，关键指标与配置直接位于顶层或浅层字典。
     - **`nested_metrics`**：嵌套结构，指标分布在 `metrics` / `records` 子对象中，且部分可选字段可能缺失或键名随次版本变化。
   - 若遇到未知的破坏性包络结构，适配器直接抛出 `AdapterSchemaError`，严禁静默回退或跳过校验。
2. **标准输出与哈希存证**：
   - 客户端原始逐请求与汇总导出文件必须完整落盘至 `${RSI_CLIENT_RAW_DIR}/`。
   - 适配器 `parse_aiperf_export(client_raw_dir, physical_device_count=...)` 负责计算原始导出文件的 `raw_sha256` 并输出结构统一的 `NormalizedBenchExport`。

---

## 2. 动态读取 `unit` 元数据换算、严禁硬猜 `ms`/`s`（Dynamic Unit Normalization）

不同版本的 `aiperf` 或不同指标（例如 `TTFT`、`TPOT`、`ITL`、总耗时、吞吐率）可能分别以 `ms`、`s`、`us`、`ns` 或 `tokens/sec`、`req/s` 输出，绝对不允许凭数值量级猜测物理单位：

1. **显式元数据驱动（`normalize_metrics_units`）**：
   - 解析器必须逐项读取指标同级或元数据字典中的显式 `unit` 字段，并按精确换算因子归一化至系统标准物理单位：
     - **延迟类指标（`ttft_ms`、`tpot_ms`、`itl_ms`）**：统一归一化为 **`ms`**（毫秒）。
     - **时长类指标（`duration_s`）**：统一归一化为 **`s`**（秒）。
     - **吞吐类指标（`total_tok_s`、`tok_s_per_unit`、`req_s`）**：统一归一化为 **`tok/s`** 与 **`req/s`**。
   - 同时保留原始单位映射表 `unit_map: dict[str, str]` 供审计溯源。
2. **缺失即失败原则**：
   - 任何关键指标缺失 `unit` 元数据或出现无法识别的单位字符串时，适配器必须立即抛出 `SCHEMA_UNIT_MISSING`（由 `rsi/verifier.py` 转译为 `G15_FORMAL_CONTRACT_VIOLATION`），严禁通过“数值大于某阈值就当成毫秒”的启发式规则猜测单位。
3. **实际部署使用的物理 GPU 分母折算（`used_gpus`）**：
   - 全阶段（`S1 Y0`、`S2`、`S3`、`S4`）归一化后的系统总吞吐 `total_tok_s` 统一除以**本次部署实际占用的物理加速卡总数 `used_gpus`**（必须 `> 0`，未参与本次部署的池内空闲节点不计入分母；部署未占满所列节点全部物理卡时，在 `handoff_manifest.json` 顶层填写整数 `used_gpus`，包含 P、D 两侧及已部署实例组内的空闲秩，严禁瞒报减半）。

---

## 3. 短于默认基准窗时 `--unsafe-override` 与 `submission_valid=false` 的原生机制

`aiperf` 内置了针对正式基准压测的最短窗口时长保护机制，防止过短窗口导致稳态吞吐与尾部延迟失真：

1. **工具原生行为**：
   - 当传入的压测窗口短于工具默认的正式基准窗要求时，`aiperf` 默认拒绝普通正式提交。
   - 若在开发调试（`S2_OPTIMIZE` 单点实验）或受控短窗演练中需要运行短窗口，必须显式传入 `--unsafe-override` 方可执行；此时工具会在导出 JSON 中强制写入 **`submission_valid = false`**。
2. **`verifier` 分级核验与门禁拦截**：
   - **正式基准与正式验收窗口**（`S1_PREPARE` 的 `Y0` 运行与 `S4_FORMAL` 的正式压测）：`rsi/verifier.py` 强制要求导出结果满足 **`submission_valid == true`**（且窗口时长符合合同规定）。
   - 仅当合同或用户明确声明的短窗演练模式才允许 `submission_valid == false` 放行；在任何未授权短窗模式下，若检测到 `submission_valid == false` 或擅自使用 `--unsafe-override` 冒充正式窗口，立即触发 **`G15_FORMAL_CONTRACT_VIOLATION`** 拦截入账。

---

## 4. 离线 `HF_DATASETS_OFFLINE=1` 下同级 `*.incomplete` 脏目录报错机理与干净缓存映射规避法

在受限离线集群环境中运行 `aiperf` 加载本地数据集时，常见非预期校验失败源于共享缓存父目录的污染：

1. **报错机理**：
   - 当设置 `HF_DATASETS_OFFLINE=1` 时，数据集加载器不仅检查目标数据集子目录本身，还会扫描 `HF_DATASETS_CACHE` 指向的缓存父目录。
   - 若同级目录中存在历史遗留的 **`*.incomplete`** 残缺目录、未清理的下载锁文件（`.lock`）或半成品临时目录，即使目标数据集快照本身完全健康完整，离线校验逻辑仍可能触发异常报错并中止压测。
2. **干净软链投影目录与本地分词器离线环境变量规避法**：
   - 严禁将 `HF_DATASETS_CACHE` 直接指向多人/多任务共享的脏缓存根目录。
   - 每次运行应在按 `--run-tag` 隔离的独立临时工作区中创建一个干净的投影目录（例如 `<isolated_work_dir>/hf_cache_<run_tag>/`），仅对经校验确认完整的只读数据集快照目录建立符号链接，并将 `HF_DATASETS_CACHE` 指向该干净投影目录，确保同级目录零 `*.incomplete` 与零锁文件干扰。
   - **本地路径 `--tokenizer` 离线注意事项**：向 `aiperf` 传入本地绝对目录路径作为 `--model` / `--tokenizer` 时，仅设置 `HF_DATASETS_OFFLINE=1` 即可限制数据集离线加载；**切勿**同时设置 `HF_HUB_OFFLINE=1` 或 `TRANSFORMERS_OFFLINE=1`（部分 `aiperf` 版本在检测到这两个变量时会把本地目录路径误作为 Hub Repo ID 传入 `snapshot_download()` 触发 `HFValidationError`）。同时建议传入 `--benchmark-grace-period inf` 确保窗口结束时在途请求 100% 自然排空（`in_flight_at_exit == 0`）。

---

## 5. `is_complete / was_cancelled / cancelled_request_count / PhaseRunner in_flight` 四重完赛排空核对

压测进程退出码为 `0` 并不等价于压测窗完整且无在途请求截断。所有正式或准入成绩在入账或参与对比前，必须同时通过以下四重完赛排空核对：

| 核对字段 | 合法值约束 | 物理含义与失败判定 |
|---|---|---|
| `is_complete` | 必须为 `true` | 确认压测阶段完整走完预定窗口或请求配额，未因异常提前结束 |
| `was_cancelled` | 必须为 `false` | 确认运行期间未收到取消信号（`SIGTERM`/`SIGINT`）或内部强制中止 |
| `cancelled_request_count` | 必须为 `0` | 确认没有任何已发出的请求在结束阶段被强行取消或丢弃 |
| `PhaseRunner` `in_flight` (`in_flight_at_exit`) | 必须为 `0` | 确认退出时刻执行器中已无在途未排空请求，避免慢请求被截断导致尾延迟偏低、吞吐虚高 |

- 任一字段不满足上述条件，均判定为截断残包或未排空运行，禁止参与吞吐/延迟对比与统计门禁；在正式流程中直接触发 `G15_FORMAL_CONTRACT_VIOLATION`（或中断核销分支 `INTERRUPTED_INCOMPLETE`）。

---

## 6. 正式零缓存起跑时配合 `RSI_DISABLE_CLIENT_WARMUP=1` 关闭客户端内置预热防污染清零证据

在合同要求“零缓存起跑”的正式压测（如 `Y0` 与 `S4_FORMAL`）中，服务端清零与客户端零预热必须严格协同：

1. **污染机理**：
   - 纯 Python 微内核在正式计分前会执行服务端缓存清零（前缀缓存 / KV 缓存等），并落盘 `pre_score_cache_zero.json` 作为零缓存起跑证据。
   - 若客户端仍保留默认的内置 warmup 请求，客户端会在正式计时窗开启前抢先向服务端发送预热请求，瞬间重新填充前缀缓存或预热计算图，直接污染零缓存基线并使 `pre_score_cache_zero.json` 的物理语义失效。
2. **强制协同规范**：
   - 控制面微内核注入环境变量 **`RSI_DISABLE_CLIENT_WARMUP=1`**。
   - `client_bench.sh` 必须检测并严格遵守 `RSI_DISABLE_CLIENT_WARMUP`：当其值为 `1` 时，**硬禁止**任何形式的前置试跑、探活发压或缓存填充，关闭客户端预热（若所用 `aiperf` 版本的 `--warmup-request-count` 校验要求正整数且缺省即为零预热，则不传该参数使预热数保持 `0`；若支持 `0` 则显式传 `--warmup-request-count 0`）。容器化运行 `aiperf` 时注意部分官方镜像默认使用非 `root` UID，挂载宿主机 `--artifact-dir` 时需传入 `--user "$(id -u):$(id -g)"` 或赋予写权限以避免导出落盘失败。
   - `rsi/verifier.py` 会交叉核对 `pre_score_cache_zero.json` 与 `aiperf` 导出配置中的 `warmup_request_count`：若 `RSI_DISABLE_CLIENT_WARMUP=1` 时发现 `warmup_request_count != 0`，立即触发 **`G15_FORMAL_CONTRACT_VIOLATION`**。

---

## 7. 流式服务端分词 `--streaming --use-server-token-count` 与客户端 CPU 事件循环自限流自检

为保证输出 token 计量的精确性并排除发压端自身成为性能瓶颈，流式压测必须遵守以下两项自检与参数规范：

1. **流式与服务端权威分词**：
   - 流式推理场景必须同时启用 **`--streaming`** 与 **`--use-server-token-count`**。
   - 启用后，输出 token 计数以服务端流式终包返回的权威 `usage` 字段为准，避免客户端本地 tokenizer 版本差异、特殊控制符切分偏差或 SSE 分片合并导致的 TTFT/TPOT/ITL 与吞吐失真。
2. **发压端 CPU 与事件循环自限流自检**：
   - 压测期间与导出解析阶段应同步检查发压宿主机的 CPU 利用率、异步事件循环调度延迟（event-loop lag）及客户端发送队列积压情况（可结合 `tools/timeline_clean_pdl.py` 辅助分析请求发送时间轴漂移）。
   - 当发压端自身 CPU 饱和、事件循环阻塞或发送间隔出现显著正向漂移超过阈值时，适配器应标记 **`client_bottleneck_suspected = true`**（`CLIENT_BOTTLENECK_SUSPECTED`），严禁将客户端发压能力不足误判为被测推理服务端的吞吐上限。
