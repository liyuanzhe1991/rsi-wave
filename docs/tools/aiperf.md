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
   - 在声明最短时长的场景中，若仅作不计分调试或受控短窗演练，可显式传入 `--unsafe-override` 方可执行；此时工具会在导出 JSON 中强制写入 **`submission_valid = false`**。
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
   - **区分分词器路径和仓库 ID**：先在客户端实际版本与挂载环境中验证 `--tokenizer` 解析。部分版本在 `HF_HUB_OFFLINE=1` 或 `TRANSFORMERS_OFFLINE=1` 下会把本地绝对路径交给 `snapshot_download()`，报 `HFValidationError`。`HF_DATASETS_OFFLINE=1` 只约束数据集。若必须完全离线，可在本次私有缓存内映射已有分词器快照，用与之匹配的仓库 ID，核对实际文件与模型版本；见 `kb show e2e.incidents.offline_tokenizer`。不要修改共享缓存或放宽离线约束。
   - **排空预算**：按当前合同和场景设置 `--benchmark-grace-period`，不能为消除取消记录自行改成无限等待。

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

## 6. 客户端启动前清零与场景原生预热

`benchmark.formal_window_spec` 定义的是计分阶段，不是引擎或客户端的总耗时。`Y0` 和 `S4_FORMAL` 使用同一合同；指定 `native_warmup_phase` 时，每次 `S3` 试次也要独立执行下列步骤。

1. 精度或探活结束后，`zero_cache_required` 要求在**启动客户端前**清空服务端缓存。实测每个实例的缓存及在途请求均为零，保留 `pre_score_cache_zero.json` 和 `observed_at`。缺指标或清零失败不得发压。不要复用先前试次的回执。
2. 在 `run_invocation.json` 记录本次 `run_id`、`invoked_at` 和实际 `env.RSI_DISABLE_CLIENT_WARMUP`。S3 两份回执均放在对应的 `client_raw/<run_id>/`，按试次顺序记录同一时钟的 UTC 时间。
3. 默认正式运行 `RSI_DISABLE_CLIENT_WARMUP=1`，不设置任何预热时长、会话数或请求数。仅当该客户端支持显式零值时才可传 `--warmup-request-count 0`。
4. 若合同声明 `native_warmup_phase`，`RSI_DISABLE_CLIENT_WARMUP=0` **只允许** `benchmark.scenario` 自动生成该阶段。必须真正启用该场景，而不是仅选同名数据集。不得另发请求、设置手工预热选项或在预热与计分之间再次清缓存。不要将原生预热填入 `workload.phases`，该字段按导出的计分配置核对。
5. 保留 `logs/aiperf.log`、`warmup_metrics` 和逐请求原件。阶段日志须显示指定预热成功完成后才开始 `profiling`，预热目标（如有）、实际完成数和导出计数须一致，不能有取消或错误。仅计 `profiling` 的请求、延迟和吞吐。原生预热场景按同一 `PhaseRunner` 计分阶段的 `started` 到 `sending complete` 核验发压时长；保留完整时间戳。`complete` 包括排空，`benchmark_duration` 用于原有统计，二者都不能补足发压时间。原生预热不豁免 `submission_valid`、计分配置和四重排空校验。

容器内运行时，事先确认实际用户可写挂载的 `--artifact-dir`，确保回收到完整原件。

---

## 7. 流式服务端分词 `--streaming --use-server-token-count` 与客户端 CPU 事件循环自限流自检

为保证输出 token 计量的精确性并排除发压端自身成为性能瓶颈，流式压测必须遵守以下两项自检与参数规范：

1. **流式与服务端权威分词**：
   - 流式推理场景必须同时启用 **`--streaming`** 与 **`--use-server-token-count`**。
   - 启用后，输出 token 计数以服务端流式终包返回的权威 `usage` 字段为准，避免客户端本地 tokenizer 版本差异、特殊控制符切分偏差或 SSE 分片合并导致的 TTFT/TPOT/ITL 与吞吐失真。
2. **发压端 CPU 与事件循环自限流自检**：
   - 压测期间与导出解析阶段应同步检查发压宿主机的 CPU 利用率、异步事件循环调度延迟（event-loop lag）及客户端发送队列积压情况（可结合 `tools/timeline_clean_pdl.py` 辅助分析请求发送时间轴漂移）。
   - 当发压端自身 CPU 饱和、事件循环阻塞或发送间隔出现显著正向漂移超过阈值时，适配器应标记 **`client_bottleneck_suspected = true`**（`CLIENT_BOTTLENECK_SUSPECTED`），严禁将客户端发压能力不足误判为被测推理服务端的吞吐上限。
