# RSI（Reasoning & Serving Infrastructure）全栈推理性能优化系统重构架构规范（Canonical Specification）

---

## 完整目录

- **第 1 章 · 背景诊断、设计哲学与重构目标**
- **第 2 章 · 项目级最高准则、全栈零硬编码与三档模型铁律（`AGENTS.md` 唯一权威条文）**
- **第 3 章 · 系统分层架构、代码目录版图与「零盲搜全局派单导航机制」**
  - 3.1 系统分层架构图（Mermaid）
  - 3.2 代码目录与案例运行目录唯一真源树状图
  - 3.3 零盲搜全局派单导航机制：`dispatches/<task_id>_prompt.md` 四段式信封规范
- **第 4 章 · 五阶段（`S0_CONTRACT → S1_PREPARE → S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL`）内部时序、跨阶段交互协议与唯一异常回退链**
  - 4.1 端到端状态机与唯一异常回退链（Mermaid）
  - 4.2 逐阶段详细执行时序、调用链与交付物交接协议
  - 4.3 强耦合任务合卡与按需调用 `io_scribe` 策略
  - 4.4 `S2_OPTIMIZE` 开发与集成 6 类常见异常责任分工表
- **第 5 章 · 全系统唯一数据契约与脚本协议真源（Canonical Schemas）**
  - 5.1 核心配置与状态契约：`case_spec.json`、`loop_state.json`
  - 5.2 波次规划与实验结果契约：`wave_manifest.json`、`worker_result.json`、`launch_delta.json`
  - 5.3 建模推荐、合流交付与异常回执契约：`sizing_recommendation.json`、`handoff_manifest.json`、`failure_receipt.json`
  - 5.4 全局真账契约：`e2e_ledger.jsonl`
  - 5.5 标准化启动与压测脚本协议：`engine_launch.sh`、`client_bench.sh` 与 10 个 `RSI_*` 环境变量
- **第 6 章 · 七大专职角色任务说明书与记忆隔离规范（`rsi/handbook/<role>.md`）**
- **第 7 章 · 微内核模块详设（`rsi/*.py` 与 `rsi/adapters/aiperf.py`）**
- **第 8 章 · 十六条硬门禁（`G01`–`G16`）与密码学防篡改守卫实现规范**
- **第 9 章 · 参数化通用工具库（`tools/*.py`）与本地知识库（`kb/data/`）规范**
- **第 10 章 · 统一调度与隔离执行：波次调度器、节点租约与工作树管理**
- **第 11 章 · 实时双视图观测看板（`rsi/board/server.py`）与用户交互控制面**
- **第 12 章 · 测试矩阵、端到端验收基线与灰度演进路线**

---

## 第 1 章 · 背景诊断、设计哲学与重构目标

### 1.1 现行系统痛点与背景诊断

在多轮长周期自动化推理性能调优实践中，旧有架构暴露出四类结构性瓶颈：

1. **状态分支膨胀与门禁死锁**：旧流程存在过多细碎子阶段、多路交叉审批与静态路由表，任何非预期异常（例如基线启动失败、局部合流精度抖动、单机偶发故障）都会触发状态机卡死或人工介入，导致无人值守闭环中断。
2. **机械时间盒与硬重试上限压制有效探索**：以固定时长阈值或固定重试次数硬性截断探索进程，既会误杀高价值但编译/构建周期较长的深度优化，也会在明确存在硬件/代码缺陷时做无意义的机械重跑。
3. **单一主干指针导致的“探索-保底”冲突**：当当前最优版本与正在进行的结构性重构（如 `round_intent = "architecture_bringup"`）共用同一个基线指针时，一旦新架构在探索期出现暂态回退，后续轮次无法自由在“历史最优保底点”与“前沿重构主干”之间切换。
4. **重模型资源错配与上下文盲搜开销**：让 `heavy` 档位模型直接读取海量原始日志、漫无目的地检索仓库文件或执行机械格式化，不仅消耗大量推理时间与上下文窗口，还会稀释核心架构决策的注意力质量。

### 1.2 核心设计哲学

本次重构确立以下四项不可动摇的工程哲学：

1. **减分支 = 减门禁 = 零死锁**
   将全系统收敛为严格线性的五阶段闭环：`S0_CONTRACT → S1_PREPARE → S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL`。取消一切旁路状态与多头回退边，全系统仅保留唯一一条异常回退链：`S3_INTEGRATE` 或 `S4_FORMAL` 任意环节失败时，按需经 `io_scribe` 提炼大体积异常日志（`<= 16KB` 明确报错由 Python `daemon` 直接透传）、`e2e` 签发 `failure_receipt.json`，直接回退至 `S2_OPTIMIZE`（`s2_mode = "DEBUG_FIX"`）。
2. **契约与证据驱动收敛，废除硬卡时与硬重试上限**
   系统不在内核中硬编码任何任务超时秒数、重试次数上限、集群台数或硬件/模型/引擎名称。单任务的推进、重测、搁置（写入 `shelved_hypotheses.json`）或跨波次接力，完全由 `architect` 依据 `worker_result.json`（含 `counter_evidence`）与真实门禁反馈自主裁决；仅由用户显式执行 `python3 -m rsi stop --case <case_id> --reason <text>`（触发 `G03_CASE_STOPPED_BY_USER`）或合同变更才能中止循环。
3. **双指针分离：`best_champion` 与 `working_trunk`**
   在 `loop_state.json` 中显式维护两个独立演进指针：
   - **`best_champion`**：全自动保底存档指针。仅当 `S4_FORMAL` 完成零缓存正式窗口压测、通过 `auditor` 签章（`PASS`）、满足全部 SLA 且 `tok_s_per_unit` 严格优于历史最高成绩时，由微内核自动推进，确保历史最高有效成果永不丢失。
   - **`working_trunk`**：探索与跨代爬坡主干指针。只要当前版本通过 `S4_FORMAL` 真实性校验与 `auditor` 签章（`PASS`），无论其得分是 `80`、`115` 还是 `205`，微内核均自动将 `working_trunk` 更新为当前版本；下一轮 `S2_OPTIMIZE` 基于哪个版本（`base_trunk`）开发，**100% 由 `architect` 全权决定**（支持新架构连续演进超越老架构，也可主动回退至 `best_champion`）。
4. **三档模型严格分工与按需调用 `io_scribe`**
   严格贯彻 `heavy` / `medium` / `light` 三档能力与权限隔离，专设 `light` 档位角色 `io_scribe` 按需承担大体积原始日志（数万行崩溃栈/剖析日志）提炼、多目录长文上下文汇总（`round_context_brief.md`）与本地知识库整理（精简上下文与 `<= 16KB` 明确报错由 Python `daemon` 直接拼入派单信封，不机械启动 `io_scribe`），彻底解放 `heavy`（`architect`、`sizing`、`auditor`）与 `medium`（`profiler`、`worker`、`e2e`）的专注力，并通过 `dispatches/<task_id>_prompt.md` 实现所有 Agent 启动即达、零次盲搜。

---

## 第 2 章 · 项目级最高准则、全栈零硬编码与三档模型铁律（`AGENTS.md` 唯一权威条文）

仓库根目录 `AGENTS.md` 是所有人类开发者、微内核守护进程与七大专职 Agent 必须遵守的最高准则，包含以下五条核心总纲：

### 总纲一：全栈零硬编码与单源契约驱动
1. 严禁在微内核代码、调度器、工具脚本、角色任务书或派单提示中硬编码任何具体硬件型号、模型名称、推理引擎名称、节点主机名、物理设备数量（`physical_device_count`）、并发档位、压测窗口时长或抽样题数等魔数。
2. 一切环境拓扑、目标负载与验收阈值均从 `cases/<case_id>/case_spec.json`、`cases/<case_id>/cluster_model_recon.json` 及 `cases/<case_id>/accuracy_subset_lock.json` 动态读取；全书统一使用硬件中立指标名（`tok_s_per_unit`、`physical_device_count`、`memory_bandwidth_gb_s`），所有概念命名、路径、CLI、环境变量与门禁码以唯一权威字典为准，严禁发明任何别名。

### 总纲二：三档模型严格分工与记忆隔离铁律
全系统仅允许以下 7 个专职角色按三档模型各司其职，严禁越权或跨档替代，且**严禁任何子 Agent 嵌套拉起二级子 Agent**（触发 `G10_SUBAGENT_NESTING_BLOCKED`）：

| 档位 | 角色标识符 | 核心职责边界 | 记忆策略 | 权限红线 |
|---|---|---|---|---|
| `heavy` | `architect` | 全局架构建模、指定 `base_trunk`、拆解 `wave_manifest.json`、管理 `shelved_hypotheses.json` | 同案跨轮保存 `resume`，辅以仓外 `architect_notes.md` | 仅 `RSI_ROLE=architect` 可读写 `architect_notes.md`（`G07_ARCH_NOTE_ISOLATION`） |
| `heavy` | `sizing` | 在线拟合性能-资源模型，维护 `sizing_model_state.json`，产出 `sizing_recommendation.json` | 同案跨轮保存 `resume`，辅以 `sizing_model_state.json` | 不直接修改引擎源码或执行集群压测 |
| `heavy` | `auditor` | `S4_FORMAL` 独立盲审正式产物与日志，调用 `rsi audit-sign` 签发 `audit_receipt.json` | **永久零记忆新开，硬禁 `resume`** | 必须凭一次性 `--audit-token` 签章，独立核查防作弊 |
| `medium` | `profiler` | `S1_PREPARE` 集群勘察与负载轨迹回放，产出 `cluster_model_recon.json` 与 `workload_replay.json` | 每次零记忆新开 | 仅在核准节点执行只读探测与轨迹回放 |
| `medium` | `worker` | `S2_OPTIMIZE` 在隔离工作树 `wt_<task_id>` 内改码、单点实验、验 `activation_proof` 与 `accuracy_min.jsonl` | 单任务同会话闭环，跨任务零记忆新开 | 严禁跨工作树写（`G09_WORKTREE_CROSS_WRITE`）、严禁越界占机（`G08_NODE_LEASE_VIOLATION`） |
| `medium` | `e2e` | `S1` 闭合 `y0_bundle`；`S3_INTEGRATE` 合流组装、完整精度、`ABBA` 对照与按需窄区间 `Sweep` 产 `s3_bundle`；失败时产 `failure_receipt.json` | 仅同轮同 `attempt` 的 `S3_INTEGRATE -> S4_FORMAL` 间可短期接续，跨轮零记忆新开 | 严禁篡改只读基线 `accuracy/frozen_base.jsonl` 与正式压测窗口 |
| `light` | `io_scribe` | 按需提炼大体积原始日志（数万行崩溃栈/剖析日志）、多目录汇总生成 `round_context_brief.md`、整理本地知识库 | 每次零记忆新开 | 严禁连接集群执行算子/压测任务，严禁修改引擎源码或核心状态文件 |

### 总纲三：唯一五阶段状态机与十六条不可旁路硬门禁
1. 任何案例仅沿 `S0_CONTRACT → S1_PREPARE → S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL` 推进，所有状态迁移与校验由微内核 `rsi/daemon.py` 与 `rsi/verifier.py` 统一驱动。
2. 十六条硬门禁（`G01_CASE_SPEC_INVALID` 至 `G16_AUDITOR_REJECTED`）由 `rsi/hooks_guard.py`（执行期实时拦截）、`rsi/state_store.py`（仓外 HMAC 密封校验）与 `rsi/verifier.py`（产物与指标核验）强制执行；仓库内代码与数据开放只读，任何 Agent 严禁直接修改受保护状态文件或框架代码（`G05_PROTECTED_FILE_WRITE`）、直接访问仓外密封密钥库（`G06_KERNEL_SOURCE_READ_BLOCKED`）或执行破坏性命令（`G11_DESTRUCTIVE_CMD_FORBIDDEN`）。

### 总纲四：物理资源隔离与零残留集群共生
1. 所有并发代码修改必须隔离在 `cases/<case_id>/wt_<task_id>/`，集群执行必须严格限定在波次调度器授予的 `RSI_ALLOWED_NODES` 租约范围内。
2. 每次集群实验无论成败，必须先将引擎日志完整回收到 `RSI_ENGINE_LOG_DIR`、客户端原始导出回收到 `RSI_CLIENT_RAW_DIR`，再彻底清理进程与设备内存；若跑后设备未恢复空闲状态，立即触发 `G12_POSTRUN_DEVICE_NOT_IDLE` 阻断后续调度。

### 总纲五：真实性评测与零缓存正式验收底线
1. 任何优化点进入合流前必须提供可验证的 `activation_proof`（`G13_ACTIVATION_PROOF_UNMET`）及配对题库非逐元素精度校验（`G14_ACCURACY_OR_TAU_FAILED`）。
2. `S4_FORMAL` 正式压测必须由纯 Python 微内核执行 6 步零缓存流程，显式注入 `RSI_DISABLE_CLIENT_WARMUP=1` 禁止客户端预热缓存（`G15_FORMAL_CONTRACT_VIOLATION`），并由零记忆 `auditor` 独立盲审签章（`G16_AUDITOR_REJECTED`）后，方可追加写入全局真账 `cases/<case_id>/e2e_ledger.jsonl`。

---

## 第 3 章 · 系统分层架构、代码目录版图与「零盲搜全局派单导航机制」

### 3.1 系统分层架构图（Mermaid）

```mermaid
flowchart TB
    subgraph InterfaceLayer["控制与观测平面 (CLI & Web Board)"]
        CLI["python3 -m rsi (9 条命令)<br/>rsi/__main__.py"]
        BOARD["双视图实时看板 (8796 / 8795)<br/>rsi/board/server.py"]
    end

    subgraph KernelLayer["微内核编排与调度平面"]
        DAEMON["五阶段主循环引擎<br/>rsi/daemon.py"]
        SCHED["波次调度器与节点租约/工作树<br/>rsi/wave_scheduler.py"]
        RUNNER["四段式派单信封生成器<br/>rsi/agent_runner.py"]
    end

    subgraph GuardLayer["安全守卫、密封与核验平面"]
        PATHS["唯一路径解析真源<br/>rsi/paths.py"]
        STORE["仓外 HMAC 密封存储<br/>rsi/state_store.py"]
        GUARD["PreToolUse 实时拦截<br/>rsi/hooks_guard.py"]
        VERIFIER["三模式产物与门禁核验<br/>rsi/verifier.py"]
    end

    subgraph AgentLayer["三档专职 Agent 执行平面"]
        HEAVY["heavy: architect | sizing | auditor"]
        MEDIUM["medium: profiler | worker | e2e"]
        LIGHT["light: io_scribe"]
    end

    subgraph ToolKBLayer["工具、适配器与知识库平面"]
        ADAPTER["压测导出适配器<br/>rsi/adapters/aiperf.py"]
        TOOLS["参数化通用工具库<br/>tools/*.py"]
        KB["结构化知识库与检索<br/>rsi/kb.py & kb/data/"]
    end

    CLI --> DAEMON
    CLI --> VERIFIER
    CLI --> KB
    CLI --> BOARD
    DAEMON --> SCHED
    DAEMON --> RUNNER
    DAEMON --> STORE
    DAEMON --> VERIFIER
    SCHED --> RUNNER
    RUNNER --> GUARD
    RUNNER --> AgentLayer
    AgentLayer --> TOOLS
    AgentLayer --> KB
    VERIFIER --> ADAPTER
    STORE --> PATHS
    BOARD --> PATHS
```

### 3.2 代码目录与案例运行目录唯一真源树状图

> **唯一真源声明**：下文树状图覆盖全系统所有静态资产、仓外受保护目录及案例运行目录的唯一合法路径，全书其余章节均直接引用本目录树，严禁新增或拼写变体。

```text
<repo_root>/
├── AGENTS.md                                  # 项目级最高准则
├── rsi/                                       # Python 微内核模块
│   ├── __init__.py
│   ├── __main__.py                            # 9 条统一 CLI 入口
│   ├── paths.py                               # 全系统路径唯一解析器
│   ├── state_store.py                         # 仓外 HMAC 密封读写与状态持久化
│   ├── hooks_guard.py                         # PreToolUse 实时守卫与 G04-G11 拦截
│   ├── agent_runner.py                        # 进程拉起、环境变量注入与四段式派单信封生成
│   ├── wave_scheduler.py                      # S2 波次并发调度、节点租约与 wt_<task_id> 管理
│   ├── verifier.py                            # module_bench / s3_gate / formal_e2e 三模式核验
│   ├── kb.py                                  # 知识库索引、路由、分页检索与 lint
│   ├── daemon.py                              # 五阶段主循环守护进程
│   ├── adapters/
│   │   ├── __init__.py
│   │   └── aiperf.py                          # 客户端原始导出重算适配器
│   ├── board/
│   │   ├── __init__.py
│   │   └── server.py                          # 项目视图(8796)与时间线视图(8795)服务
│   └── handbook/                              # 七大角色唯一任务说明书
│       ├── architect.md
│       ├── sizing.md
│       ├── auditor.md
│       ├── profiler.md
│       ├── worker.md
│       ├── e2e.md
│       └── io_scribe.md
├── docs/
│   └── tools/                                 # 四份通用工具说明书
│       ├── aiperf.md
│       ├── accuracy_harness.md
│       ├── trace_replay.md
│       └── cluster_exec.md
├── tools/                                     # 四个参数化通用工具库
│   ├── managed_cluster_exec.py
│   ├── openai_accuracy_harness.py
│   ├── replay_aiperf_trace.py
│   └── timeline_clean_pdl.py
├── kb/
│   └── data/                                  # 本地结构化知识库
│       ├── index.json
│       ├── principles.json
│       └── topics/
│           └── <domain>.json
└── cases/
    └── <case_id>/                             # 单个优化案例运行根目录
        ├── case_spec.json                     # 案例合同（只读冻结）
        ├── loop_state.json                    # 全局状态机与双指针真源（HMAC 密封）
        ├── stop_state.json                    # 用户停机状态文件
        ├── cluster_model_recon.json           # S1 集群与模型拓扑勘察结果
        ├── s1_architecture.md                 # S1 首次架构建模报告
        ├── workload_replay.json               # S1 负载轨迹回放特征
        ├── accuracy_subset_lock.json          # 锁定题库抽样配置
        ├── accuracy/
        │   └── frozen_base.jsonl              # 原装冻结精度基线答案
        ├── sizing_model_state.json            # sizing 跨轮在线拟合状态
        ├── shelved_hypotheses.json            # architect 搁置假设台账
        ├── board_state.json                   # 看板投影状态
        ├── e2e_ledger.jsonl                   # 全量正式压测只追加真账
        ├── dispatches/
        │   └── <task_id>_prompt.md            # 四段式派单导航信封
        ├── wt_<task_id>/                      # 隔离 Git 工作树
        ├── y0_bundle/                         # S1 原装可复现基线包
        │   ├── handoff_manifest.json
        │   ├── engine_launch.sh
        │   └── client_bench.sh
        ├── y0_run/                            # S1 正式 Y0 基线运行产物
        │   ├── run_invocation.json
        │   ├── meta_and_git.json
        │   ├── pre_score_cache_zero.json
        │   ├── client_raw/
        │   ├── engine_logs/
        │   └── y0_record.json
        └── rounds/
            └── r{N}/
                └── attempt_{M}/
                    ├── round_context_brief.md     # 按需由 io_scribe 产出（短上下文由 Python 直接内联）
                    ├── wave_manifest.json         # architect 产出的波次规划清单
                    ├── sizing_recommendation.json # sizing 产出的推荐运行点
                    ├── failure_receipt.json       # S3/S4 失败时 e2e 产出的唯一异常回执
                    ├── module_runs/
                    │   └── <task_id>/
                    │       ├── worker_result.json
                    │       ├── launch_delta.json
                    │       ├── client_raw/
                    │       ├── accuracy_min.jsonl
                    │       └── engine_logs/
                    ├── s3_bundle/                 # S3_INTEGRATE 成功时 e2e 产出
                    │   ├── handoff_manifest.json
                    │   ├── engine_launch.sh
                    │   ├── client_bench.sh
                    │   ├── full_accuracy.jsonl
                    │   └── abba_verdict.json
                    └── s4_run/                    # S4_FORMAL 正式压测与盲审产物
                        ├── run_invocation.json
                        ├── meta_and_git.json
                        ├── pre_score_cache_zero.json
                        ├── client_raw/
                        ├── engine_logs/
                        └── audit_receipt.json

~/.config/devin/rsi_seals/<case_instance_id>/  # 仓外受保护密钥与私有库（权限 0700）
├── .seal.json                                 # 关键状态文件 HMAC 指纹账本
├── architect_notes.md                         # 仅 RSI_ROLE=architect 可读写
└── .audit_tokens.json                         # 一次性内存盲审口令哈希
```

### 3.3 零盲搜全局派单导航机制：`dispatches/<task_id>_prompt.md` 四段式信封规范

为彻底消除任何 Agent 启动后的目录摸索与无效文件读取，所有通过 `rsi/agent_runner.py`（核心函数 `invoke_agent`）拉起的子 Agent 均不接收口头拼接提示，而是由系统自动生成标准化的四段式导航信封 `cases/<case_id>/dispatches/<task_id>_prompt.md`，确保 **0 次盲搜直达目标**：

| 信封段落 | 自动注入内容 | 设计目的与约束 |
|---|---|---|
| **第一段：身份、上下文与硬边界** | `RSI_CASE_ID`、`RSI_ROLE`、`RSI_TIER`、`RSI_TASK_ID`、当前阶段（`S1_PREPARE` / `S2_OPTIMIZE` / `S3_INTEGRATE` / `S4_FORMAL`）、`s2_mode`、`round_intent`、工作树 `RSI_WORKTREE`、节点租约 `RSI_ALLOWED_NODES`、日志目录 `RSI_ENGINE_LOG_DIR` 与 `RSI_CLIENT_RAW_DIR` | 明确物理与权限边界，使 Agent 在首轮思考前即掌握全部环境变量与红线约束 |
| **第二段：唯一角色任务说明书** | 精确指向 `rsi/handbook/<role>.md` 的绝对路径（仅注入当前角色对应的 1 份） | 替代冗长重复的口头指令，保证角色职责与操作步骤单源一致 |
| **第三段：输入原件、知识库与工具说明书精确路径** | 1. **输入原件**：按角色与阶段精确列出本任务必读文件的路径（如 `round_context_brief.md`、`cluster_model_recon.json`、`failure_receipt.json`、`wave_manifest.json` 等）；<br>2. **领域知识库**：直接附上与任务标签匹配的 `kb/data/topics/<domain>.json`、`kb/data/principles.json` 路径及 `python3 -m rsi kb show <id>` 精准查询指令；<br>3. **工具说明书**：仅列出本任务所需工具的 `docs/tools/{aiperf,accuracy_harness,trace_replay,cluster_exec}.md` 精确路径 | 让 Agent 直接 `read` 指定路径即可获取 100% 所需上下文，禁止全局 `grep` 或翻找无关历史轮次 |
| **第四段：唯一输出交付物、完成判据与 `--schema` 查询** | 1. **输出交付物精确路径**（如 `module_runs/<task_id>/worker_result.json`、`s3_bundle/abba_verdict.json`、`s4_run/audit_receipt.json`）；<br>2. **完成判据与自检命令**（如 `python3 -m rsi verify-bundle --case <case_id> --mode <mode> --dir <run_dir> --schema`）；<br>3. **异常退出指引**（如遇不可恢复错误如何留存日志并如实上报） | 锁定输入-输出契约闭环，杜绝“漏交文件”、“路径写错”或“格式猜测” |

---

## 第 4 章 · 五阶段（`S0_CONTRACT → S1_PREPARE → S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL`）内部时序、跨阶段交互协议与唯一异常回退链

### 4.1 端到端状态机与唯一异常回退链（Mermaid）

```mermaid
stateDiagram-v2
    [*] --> S0_CONTRACT: python3 -m rsi init & run-daemon
    S0_CONTRACT --> S1_PREPARE: 合同校验通过 + 仓外 HMAC 密封完成

    S1_PREPARE --> S2_OPTIMIZE: y0_bundle 闭合 + accuracy_subset_lock 锁定 + Y0 入账(或记 NOT_RUNNABLE)

    state S2_OPTIMIZE {
        [*] --> S2_DEV_OPT: round_intent = architecture_bringup | perf_optimization
        [*] --> S2_DEBUG_FIX: 来自 S3/S4 failure_receipt.json
    }

    S2_OPTIMIZE --> S3_INTEGRATE: architect 确认合流候选清单 (wave_manifest.json 达标)
    S3_INTEGRATE --> S4_FORMAL: activation_proof + full_accuracy + sizing推荐C* -> ABBA(或窄区间Sweep) 通过 (s3_gate)

    S3_INTEGRATE --> S2_OPTIMIZE: 任一环节失败 -> 按需 io_scribe 提炼大日志(<=16KB直传) -> e2e 写 failure_receipt.json (DEBUG_FIX)
    S4_FORMAL --> S2_OPTIMIZE: 6步压测或 auditor 拒绝 (G15/G16) -> 按需 io_scribe 提炼大日志(<=16KB直传) -> e2e 写 failure_receipt.json (DEBUG_FIX)

    S4_FORMAL --> S2_OPTIMIZE: 真实完赛入账 e2e_ledger.jsonl + 更新双指针 -> 自动开启下一轮 (DEV_OPT)

    S2_OPTIMIZE --> [*]: python3 -m rsi stop (G03_CASE_STOPPED_BY_USER)
```

### 4.2 逐阶段详细执行时序、调用链与交付物交接协议

#### 阶段 0：`S0_CONTRACT`（合同校验与仓外 HMAC 冻结 — 纯 Python 执行）
- **执行主体**：`rsi/__main__.py`（`init` 命令）与 `rsi/daemon.py`（纯 Python，不拉起任何 LLM Agent，严禁集群操作）。
- **读取原件**：用户提供的种子配置 `--spec <seed_json_path>`。
- **调用内核**：
  1. `rsi/verifier.py` 校验合同字段完整性与合法性，若缺失核心契约（如压测工具、场景、SLA 等）则触发 `G01_CASE_SPEC_INVALID` 并阻断初始化。
  2. `rsi/paths.py` 解析并创建 `cases/<case_id>/` 目录骨架与仓外 `~/.config/devin/rsi_seals/<case_instance_id>/`（权限 `0700`）。
  3. `rsi/state_store.py` 将 `case_spec.json` 只读冻结，计算 SHA-256 与 HMAC 指纹写入 `.seal.json`，同时创建空的 `architect_notes.md` 与 `.audit_tokens.json`。
- **产出交付物**：`cases/<case_id>/case_spec.json`、`cases/<case_id>/loop_state.json`（初始阶段为 `S1_PREPARE`，`best_champion = null`，`working_trunk = null`）、`cases/<case_id>/e2e_ledger.jsonl`（空账本）、`cases/<case_id>/board_state.json`。

#### 阶段 1：`S1_PREPARE`（勘察建模、原装 `y0_bundle` 探活锁题库与正式 `Y0` 基线运行）
- **Step 1.1 集群勘察与负载回放（`profiler`）**：
  - `daemon.py` 通过 `agent_runner.invoke_agent` 派发 `profiler`。
  - `profiler` 读取 `case_spec.json` 与 `docs/tools/{cluster_exec,trace_replay}.md`，调用 `tools/managed_cluster_exec.py` 与 `tools/replay_aiperf_trace.py` 完成硬件拓扑探测与工作负载特征提取。
  - **产出**：`cases/<case_id>/cluster_model_recon.json` 与 `cases/<case_id>/workload_replay.json`。
- **Step 1.2–1.3 三路并行建模与基线探活（`architect ‖ sizing ‖ e2e`）**：
  - `s1_profiler` 交付后，微内核三路并发拉起：① `architect` 读取 `case_spec.json`、`cluster_model_recon.json`、`workload_replay.json` 及 `kb/data/`，产出 `cases/<case_id>/s1_architecture.md`、`cases/<case_id>/shelved_hypotheses.json` 并在仓外记录初始 `architect_notes.md`；② `sizing` 仅基于 `case_spec.json`、`cluster_model_recon.json` 与 `workload_replay.json` 初始化物理模型 `cases/<case_id>/sizing_model_state.json`（**不等待 `Y0`**，首次 `Y0` 基线或 `NOT_RUNNABLE` 状态在 `S2_OPTIMIZE` 的 `sizing_online` 经 `e2e_ledger.jsonl` 与 `y0_record.json` 吸收）；③ `e2e` 在集群上探活原装引擎、锁定 `cases/<case_id>/accuracy_subset_lock.json` 并生成 `y0_bundle/`：
  - **可运行与语义等价 `boot_fix` 路径**：若原装引擎配置仅因环境启动参数问题无法直接拉起，`e2e` 可实施最小化、语义等价的启动修复（`boot_fix`，严禁夹带性能优化参数），并在 `y0_bundle/handoff_manifest.json` 中如实登记变更与依据；探活成功后立即采集并冻结 `cases/<case_id>/accuracy/frozen_base.jsonl`，标记 `y0_status = "RUNNABLE"`。
  - **原装不可运行（`NOT_RUNNABLE`）路径**：若原装版本在当前物理环境下确实无法运行（例如算子缺失、架构尚未适配），`e2e` 不得停机死锁，而是如实上报 `Y0 = 0`、`y0_status = "NOT_RUNNABLE"`；此时 `accuracy/frozen_base.jsonl` 暂不生成，系统仍凭 `accuracy_subset_lock.json` 推进至 `S2_OPTIMIZE`（初始 `round_intent = "architecture_bringup"`），待首个可运行版本在 `S4_FORMAL` 经 `auditor` 验真通过后，再将其实测 `full_accuracy.jsonl` 正式固化为 `accuracy/frozen_base.jsonl`。
- **Step 1.4 正式 `Y0` 基线运行与建模初始化（`daemon` + `sizing`）**：
  - 当 `y0_status == "RUNNABLE"` 时，`daemon.py` 以纯 Python 零缓存协议（显式注入 `RSI_DISABLE_CLIENT_WARMUP=1`）执行 `y0_bundle`，调用 `rsi/adapters/aiperf.py` 重算原始导出并生成 `y0_run/{run_invocation.json, meta_and_git.json, pre_score_cache_zero.json, client_raw/, engine_logs/, y0_record.json}`，将 `Y0` 作为首条基准记录追加写入 `e2e_ledger.jsonl`，同时将 `loop_state.json` 中的 `best_champion` 与 `working_trunk` 初始化指向 `Y0`。当 `y0_status == "NOT_RUNNABLE"` 时，`daemon.py` 将 `Y0 = 0`（`NOT_RUNNABLE`）记入 `y0_run/y0_record.json` 与 `loop_state.json`（`best_champion = null`，`working_trunk = null`）。
  - 全部校验通过（且 `sizing_model_state.json` 已就绪）后，`daemon.py` 将状态推进至 `S2_OPTIMIZE`（初始 `s2_mode = "DEV_OPT"`）。

#### 阶段 2：`S2_OPTIMIZE`（首席架构师拆单、并行开发实验与 `sizing` 在线建模）
本阶段按轮次目录 `cases/<case_id>/rounds/r{N}/attempt_{M}/` 组织运行，`s2_mode` 仅有两个合法值：`"DEV_OPT"`（常规优化/架构演进）或 `"DEBUG_FIX"`（来自 `S3_INTEGRATE`/`S4_FORMAL` 的异常回退修复）；`round_intent` 仅有两个合法值：`"architecture_bringup"` 或 `"perf_optimization"`。

- **Step 2.1 按需轮次上下文提炼（`daemon` 体积检查 + 按需 `io_scribe`）**：
  - Python `daemon.py` 首先检查待输入上下文（`loop_state.json`、最新 `e2e_ledger.jsonl` 尾部记录、上轮结果及 `failure_receipt.json` 或相关日志）的体积：
    - **精简上下文直传**：若上轮结果或报错精简（例如单条明确编译/启动报错 `<= 16KB`），Python `daemon.py` 直接将其拼入 `dispatches/<task_id>_prompt.md` 派单信封交给 `architect`，**不机械启动 `io_scribe`**。
    - **大体积按需提纯**：仅当存在大体积原始日志（数万行崩溃栈/剖析日志）、多目录长文需要提纯或需整理本地知识库时，`daemon.py` 才拉起 `io_scribe` 提炼生成 `rounds/r{N}/attempt_{M}/round_context_brief.md`。
- **Step 2.2 架构规划与波次拆单（`architect`）**：
  - `architect` 读取直接内联的上下文或 `round_context_brief.md`、`s1_architecture.md`、`shelved_hypotheses.json`、`sizing_model_state.json` 及仓外 `architect_notes.md`（通过 `rsi arch-note --read`）。
  - **全权指定 `base_trunk` 跨代爬坡与强耦合合卡**：`architect` 在 `wave_manifest.json` 中显式声明本轮 `round_intent` 与 `base_trunk`（可选择 `best_champion` 保底重开，也可选择连续跨代演进的 `working_trunk`，100% 由 `architect` 全权决定），拆解若干相互正交或可组合的优化任务条目；对于不能独立运行验证的强耦合改动（如通信发送端与接收端数据格式同步改造），`architect` 直接合并为**同一张任务卡**交给单个 `worker`（分配所需多节点）闭环完成。
  - **产出**：`rounds/r{N}/attempt_{M}/wave_manifest.json`。
- **Step 2.3 波次调度、隔离执行与单点核验（`wave_scheduler` + `worker`）**：
  - `rsi/wave_scheduler.py` 根据 `wave_manifest.json` 为每个 `task_id` 分配独立工作树 `cases/<case_id>/wt_<task_id>/`（基于 `base_trunk` 检出）与独占节点租约 `RSI_ALLOWED_NODES`，通过 `agent_runner.invoke_agent` 生成 `dispatches/<task_id>_prompt.md` 并并行拉起 `worker`。
  - `worker` 在 `wt_<task_id>` 内实施代码或参数修改，调用 `tools/managed_cluster_exec.py` 与 `tools/openai_accuracy_harness.py` 运行单点实验，**必须验证两项硬核证据**：
    1. **`activation_proof`**：以统一结构 `{proof_type, locator, expected_predicate, forbidden_fallbacks}` 证明所修改的代码路径、算子或内核参数在真实推理执行中确实被命中并生效（否则在核验时触发 `G13_ACTIVATION_PROOF_UNMET`）。
    2. **非逐元素 `accuracy_min.jsonl`**：在 `accuracy_subset_lock.json` 锁定的抽样集上运行并输出完整响应记录，禁止仅比对单字段或跳过解码校验（否则触发 `G14_ACCURACY_OR_TAU_FAILED`）。当 `loop_state.y0_status == "NOT_RUNNABLE"`（尚无 `frozen_base.jsonl`）时，首个可运行版本的 `accuracy_min.jsonl` **直接对照 `accuracy_subset_lock.json` 中的客观标准答案（Gold Labels）、最小解码长度与 `zlib` 复读率上限验收**；若已有 `frozen_base.jsonl`，则执行标准逐题配对校验。
  - **产出**：`rounds/r{N}/attempt_{M}/module_runs/<task_id>/{worker_result.json, launch_delta.json, client_raw/, accuracy_min.jsonl, engine_logs/}`。无论实验正负向，`worker` 均须在 `worker_result.json` 中如实记录结果及 `counter_evidence`（反证/未达预期根因），并调用 `python3 -m rsi verify-bundle --case <case_id> --mode module_bench --dir <task_run_dir>` 完成内核核验。
- **Step 2.4 `sizing` 同步在线拟合与状态推进**：
  - 在 `worker` 产出实测数据的同时或波次收口时，`sizing` 同步读取各 `module_runs/<task_id>/worker_result.json` 与 `client_raw/`，更新 `cases/<case_id>/sizing_model_state.json`。
  - `architect` 审阅波次结果，将证伪或暂缓的思路记入 `shelved_hypotheses.json`，确认合流候选集并更新 `wave_manifest.json` 后，由 `daemon.py` 推进至 `S3_INTEGRATE`。

#### 阶段 3：`S3_INTEGRATE`（合流组装、完整精度核验与运行点锁定）
- **Step 3.1 合流组装与 `activation_proof` 真生效核验（`e2e`）**：
  - `e2e` 读取 `wave_manifest.json` 中获准合流的任务列表、对应 `wt_<task_id>` 代码补丁及 `launch_delta.json`，在合流工作树中完成代码整合与启动脚本组装，生成候选 `engine_launch.sh` 与 `client_bench.sh`。
  - 启动合流实例后，优先核验所有合流改动的 `activation_proof` 均在真实集成环境下同时生效（未生效则触发 `G13_ACTIVATION_PROOF_UNMET`）。
- **Step 3.2 完整题库精度校验（`e2e`）**：
  - 调用 `tools/openai_accuracy_harness.py` 对 `accuracy_subset_lock.json` 定义的完整题库执行评测，输出 `s3_bundle/full_accuracy.jsonl`。
  - **双态无环验收**：
    - 当 `loop_state.y0_status == "NOT_RUNNABLE"`（尚无 `frozen_base.jsonl`）时，首个可运行版本的 `full_accuracy.jsonl` **直接对照 `accuracy_subset_lock.json` 中的客观标准答案（Gold Labels）、最小解码长度与 `zlib` 复读率上限验收**，不要求与不存在的 `frozen_base.jsonl` 做配对比较。
    - 当 `cases/<case_id>/accuracy/frozen_base.jsonl` 已存在时，与该只读基线执行标准逐题配对统计校验（包含准确率底线、异常输出及排名相关性 Kendall's tau）。
    - 上述任一路径未通过均触发 `G14_ACCURACY_OR_TAU_FAILED`。
- **Step 3.3 `sizing` 推荐配置与并发 `C*` → `ABBA` 验证 / 窄区间 `Sweep`（`sizing` + `e2e`）**：
  - `sizing` 结合合流后实例的实测特征与 `sizing_model_state.json`，产出 `rounds/r{N}/attempt_{M}/sizing_recommendation.json`，明确给出推荐分池配置与并发 `C*`。
  - `e2e` 严格按以下标准流锁定配置并交付 `s3_bundle/`：
    1. **执行 `ABBA`**：以 `sizing` 推荐的分池配置与并发 `C*` 作为候选运行点，与对比基线执行 `ABBA` 交替对照验证（输出 `s3_bundle/abba_verdict.json`）。
    2. **判断预测准确性与 SLA 余量**：若 `C*` 实测结果与 `sizing` 预测吻合且满足 SLA 余量，则**直接锁定采用**该配置；若预测失准或超出 SLA 边界，则执行**窄区间 `Sweep`** 锁定合规配置（不额外向高并发扩展或要求证明全局最优）。
  - **成功产出**：`rounds/r{N}/attempt_{M}/s3_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh, full_accuracy.jsonl, abba_verdict.json}`，并调用 `python3 -m rsi verify-bundle --case <case_id> --mode s3_gate --dir <s3_bundle_dir>` 通过门禁核验，由 `daemon.py` 推进至 `S4_FORMAL`。
- **Step 3.4 唯一异常回退处理**：
  - 若 `S3_INTEGRATE` 任一环节失败（合流冲突、`activation_proof` 缺失、精度不达标、`ABBA` 失败或设备清理异常）：`daemon.py` 检查失败现场日志体积，仅当存在大体积原始日志时拉起 `io_scribe` 提炼摘要（`<= 16KB` 明确报错直接透传），随后 `e2e` 写入唯一异常回执 `rounds/r{N}/attempt_{M}/failure_receipt.json`，`daemon.py` 将状态回退至 `S2_OPTIMIZE`（`s2_mode = "DEBUG_FIX"`）并递增 `attempt_{M+1}`。

#### 阶段 4：`S4_FORMAL`（纯 Python 6 步零缓存正式窗口压测与零记忆 `auditor` 签章）
- **Step 4.1 纯 Python 6 步零缓存正式执行（`daemon.py`）**：
  本步骤完全由 `rsi/daemon.py` 以纯 Python 确定性代码执行，严禁任何 Agent 干预压测参数或窗口：
  1. **契约与包指纹预检**：校验 `s3_bundle/handoff_manifest.json` 完整绑定当前合流 Git Commit，确认所有文件未在 `S3_INTEGRATE` 之后被修改。
  2. **清理客户端与引擎缓存**：显式设置环境变量 `RSI_DISABLE_CLIENT_WARMUP=1`，执行预清理并记录 `s4_run/pre_score_cache_zero.json`。
  3. **拉起受控引擎实例**：按 `s3_bundle/engine_launch.sh` 在 `RSI_ALLOWED_NODES` 上拉起引擎，全实例日志实时落盘至 `s4_run/engine_logs/`，记录 `s4_run/meta_and_git.json`。
  4. **正式计分窗压测**：严格按 `case_spec.json` 规定的正式负载与窗口执行 `s3_bundle/client_bench.sh`，记录调用参数至 `s4_run/run_invocation.json`，原始导出完整落盘至 `s4_run/client_raw/`。
  5. **回收日志与跑后清场**：拉回全部 `engine_logs/` 后彻底释放集群进程与设备内存，校验设备恢复零占用（否则触发 `G12_POSTRUN_DEVICE_NOT_IDLE`）。
  6. **正式包离线重算核验**：调用 `rsi/adapters/aiperf.py` 与 `python3 -m rsi verify-bundle --case <case_id> --mode formal_e2e --dir <s4_run_dir>` 校验正式契约真实性（仅核验窗口时长、零缓存/内置预热关闭、四重排空及完整 `physical_device_count` 分母，违规则触发 `G15_FORMAL_CONTRACT_VIOLATION`；**绝不因吞吐高低或无正收益拦截入账**）。
- **Step 4.2 零记忆 `auditor` 独立盲审签章**：
  - `daemon.py` 在内存中生成一次性盲审口令，将其哈希写入仓外 `.audit_tokens.json`，并通过 `agent_runner.invoke_agent` **永久零记忆新开** `auditor`（硬禁 `resume`）。
  - `auditor` 独立核查 `s4_run/` 全量原始产物、`s3_bundle/full_accuracy.jsonl`、`s3_bundle/abba_verdict.json` 及 `engine_logs/`，调用 `python3 -m rsi audit-sign --case <case_id> --run-dir <s4_run_dir> --verdict <PASS|REJECT> --notes <md_file> --audit-token <tok>` 签发 `s4_run/audit_receipt.json`。
- **Step 4.3 真账必入账、基线固化与双指针更新**：
  - **若 `verdict == "PASS"`**：
    1. **真账必入账**：任何满足正式契约的真实完赛测量结果，不论吞吐（`tok_s_per_unit`）高低或是否正收益，**一律如实追加写入 `cases/<case_id>/e2e_ledger.jsonl`**。
    2. **首版精度基线固化**：若此前处于 `y0_status == "NOT_RUNNABLE"` 且 `cases/<case_id>/accuracy/frozen_base.jsonl` 尚未建立，则将该首个通过 `S4_FORMAL` 与 `auditor` 验真的 `s3_bundle/full_accuracy.jsonl` **正式固化为 `cases/<case_id>/accuracy/frozen_base.jsonl`**，后续轮次恢复标准逐题配对精度验证。
    3. **双指针更新与下轮基座决定权**：`working_trunk` 只要通过 `S4_FORMAL` 真实性校验与 `auditor` 签章即更新为当前版本（无论得分是 `80`、`115` 还是 `205`）；`best_champion` **仅在满足全部 SLA 且 `tok_s_per_unit` 严格超越历史最高时刷新**。随后自动开启下一轮 `r{N+1}/attempt_1/` 进入 `S2_OPTIMIZE`（`s2_mode = "DEV_OPT"`），下一轮开发基座 `base_trunk` 由 `architect` 全权决定。
  - **若 `verdict == "REJECT"`（触发 `G16_AUDITOR_REJECTED`）或 6 步压测任一步失败**：严格走唯一异常回退链——按需由 `io_scribe` 提炼大体积异常日志（`<= 16KB` 明确报错直接透传）→ `e2e` 写 `failure_receipt.json` → `daemon.py` 回退至 `S2_OPTIMIZE`（`s2_mode = "DEBUG_FIX"`）。

### 4.3 强耦合任务合卡与按需调用 `io_scribe` 策略
1. **强耦合改动合卡**：对于不能独立运行验证的强耦合改动（例如通信发送端与接收端数据格式同步改造），`architect` 不得强拆为无法独立验证的半截分支，而必须将其合并为**同一张任务卡**交给单个 `worker`（分配所需多节点）闭环完成开发与单测。
2. **按需调用 `io_scribe`**：Python `daemon.py` 根据待输入上下文体积决定是否拉起 `io_scribe`——若上轮结果或报错文本精简（如单条明确编译/启动报错 `<= 16KB`），Python 直接将其拼入派单信封交给 `architect`；仅当存在大体积原始日志（数万行崩溃栈/剖析日志）、多目录长文汇总或整理本地知识库时，才调用 `io_scribe` 生成 `round_context_brief.md`。
3. **角色反证边界**：`counter_evidence` 仅由一线接触真机与源码的 `profiler`、`worker`、`e2e` 在实测推翻架构假设时上报；`sizing` 专注于当前实现的性能模拟器迭代与选点推荐，不越界承担物理路线反证。

### 4.4 `S2_OPTIMIZE` 开发与集成 6 类常见异常责任分工表

| 序号 | 异常类别 | 责任主体与标准处置路径 |
|---|---|---|
| 1 | 编译错误、算子/模块实现错误 | 原 `worker` 在同会话内自行调试修复 |
| 2 | 单项开发 OOM | 原 `worker` 定位内存峰值并在配额内调整 |
| 3 | 公共接口设计或任务拆解错误 | `architect` 调整接口契约与任务卡 |
| 4 | 合流冲突、目标能力未生效 | `e2e` 定位并生成 `failure_receipt.json`，`architect` 在 `DEBUG_FIX` 安排修复 |
| 5 | Agent 无有效产出退出 | Python `agent_runner` 自动 `-r` 接续或重新派发 |
| 6 | 非必要任务失败 | `architect` 决定是否搁置入 `shelved_hypotheses.json`，其余健康任务继续推进 |

---

## 第 5 章 · 全系统唯一数据契约与脚本协议真源（Canonical Schemas）

> **Single Source of Truth 声明**：本系统所有 JSON / JSONL 数据契约、脚本参数与环境变量接口**仅在本章定义一次**。其余章节及各角色 `rsi/handbook/<role>.md` 均通过字段名引用本章定义，严禁在其他位置重复定义或修改字段结构。运行时可通过 `python3 -m rsi init --schema` 与 `python3 -m rsi verify-bundle --schema` 获取同源 JSON Schema 校验输出。

### 5.1 核心配置与状态契约

#### 5.1.1 `cases/<case_id>/case_spec.json`
由 `S0_CONTRACT` 校验并仓外 HMAC 冻结，全案只读。

```json
{
  "schema_version": "rsi.case_spec.v1",
  "case_id": "<string>",
  "case_instance_id": "<uuid_string>",
  "created_at": "<iso8601_utc>",
  "target": {
    "engine_repo_url": "<string>",
    "base_commit": "<40_hex_sha>",
    "model_identifier": "<string>",
    "hardware_pool": "<string>",
    "node_count": "<int>",
    "devices_per_node": "<int>",
    "physical_device_count": "<int>",
    "memory_bandwidth_gb_s": "<number>"
  },
  "benchmark": {
    "tool": "<string>",
    "scenario": "<string>",
    "formal_window_spec": {
      "duration_or_request_count": "<int>",
      "concurrency_levels": ["<int>"],
      "input_distribution": "<object>"
    },
    "sla_tiers": [
      {
        "metric": "<string>",
        "op": "<lt|lte|gt|gte>",
        "threshold": "<number>",
        "unit": "<string>"
      }
    ]
  },
  "accuracy_policy": {
    "dataset_name": "<string>",
    "min_relative_score_ratio": "<number>",
    "min_kendall_tau": "<number>",
    "max_degradation_count": "<int>"
  },
  "acceptance_policy": {
    "module_min_gain_pct": "<number>",
    "s3_min_gain_pct": "<number>",
    "s3_min_sigma": "<number>"
  }
}
```

#### 5.1.2 `cases/<case_id>/loop_state.json`
由 `rsi/state_store.py` 维护并受仓外 `.seal.json` HMAC 指纹保护，任何非内核直接写入均触发 `G05_PROTECTED_FILE_WRITE` 与 `G02_CONTRACT_TAMPER_BLOCKED`。`best_champion` 仅在满足全部 SLA 且 `tok_s_per_unit` 超越历史最高时刷新；`working_trunk` 只要通过 `S4_FORMAL` 真实性校验与 `auditor` 签章即更新为当前版本（无论得分高低），下一轮 `base_trunk` 由 `architect` 全权决定。

```json
{
  "schema_version": "rsi.loop_state.v1",
  "case_id": "<string>",
  "case_instance_id": "<uuid_string>",
  "stage": "<S0_CONTRACT|S1_PREPARE|S2_OPTIMIZE|S3_INTEGRATE|S4_FORMAL>",
  "y0_status": "<RUNNABLE|NOT_RUNNABLE>",
  "s2_mode": "<DEV_OPT|DEBUG_FIX|null>",
  "round_intent": "<architecture_bringup|perf_optimization|null>",
  "current_round": "<int>",
  "current_attempt": "<int>",
  "best_champion": {
    "commit": "<40_hex_sha|null>",
    "bundle_path": "<rel_path|null>",
    "operating_point": "<object|null>",
    "tok_s_per_unit": "<number|null>",
    "ledger_run_id": "<string|null>",
    "updated_at": "<iso8601_utc|null>"
  },
  "working_trunk": {
    "commit": "<40_hex_sha|null>",
    "bundle_path": "<rel_path|null>",
    "operating_point": "<object|null>",
    "tok_s_per_unit": "<number|null>",
    "source_round": "<int|null>",
    "updated_at": "<iso8601_utc|null>"
  },
  "active_agent_sessions": {
    "architect_session_id": "<string|null>",
    "sizing_session_id": "<string|null>",
    "e2e_s3_s4_session_id": "<string|null>"
  },
  "stopped_by_user": "<bool>",
  "updated_at": "<iso8601_utc>"
}
```

### 5.2 波次规划与实验结果契约

#### 5.2.1 `cases/<case_id>/rounds/r{N}/attempt_{M}/wave_manifest.json`
由 `architect` 在 `S2_OPTIMIZE` 产出，作为 `wave_scheduler.py` 派单与 `S3_INTEGRATE` 合流的唯一依据。

```json
{
  "schema_version": "rsi.wave_manifest.v1",
  "case_id": "<string>",
  "round": "<int>",
  "attempt": "<int>",
  "s2_mode": "<DEV_OPT|DEBUG_FIX>",
  "round_intent": "<architecture_bringup|perf_optimization>",
  "base_trunk": {
    "pointer_choice": "<best_champion|working_trunk|custom_commit>",
    "commit_sha": "<40_hex_sha>",
    "rationale": "<string>"
  },
  "tasks": [
    {
      "task_id": "<string>",
      "title": "<string>",
      "hypothesis": "<string>",
      "kb_domains": ["<string>"],
      "kb_ids": ["<string>"],
      "target_files": ["<rel_path>"],
      "acceptance_criteria": "<string>",
      "node_count_requested": "<int>",
      "status": "<PENDING|RUNNING|PASSED|FAILED|SHELVED|APPROVED_FOR_S3>"
    }
  ]
}
```

#### 5.2.2 `cases/<case_id>/rounds/r{N}/attempt_{M}/module_runs/<task_id>/worker_result.json`
由 `worker` 产出，严禁缺失 `activation_proof`（严格遵循唯一四字段 `{proof_type, locator, expected_predicate, forbidden_fallbacks}`）与 `counter_evidence` 字段；性能指标统一使用 `tok_s_per_unit`、`physical_device_count` 与 `memory_bandwidth_gb_s`。

```json
{
  "schema_version": "rsi.worker_result.v1",
  "case_id": "<string>",
  "task_id": "<string>",
  "round": "<int>",
  "attempt": "<int>",
  "base_commit_sha": "<40_hex_sha>",
  "result_commit_sha": "<40_hex_sha>",
  "status": "<PASS|FAIL|INCONCLUSIVE>",
  "activation_verified": "<bool>",
  "activation_proof": {
    "proof_type": "<metric_counter|log_marker|profiler_symbol>",
    "locator": "<string>",
    "expected_predicate": "<string>",
    "forbidden_fallbacks": ["<string>"]
  },
  "performance_summary": {
    "baseline_tok_s_per_unit": "<number>",
    "candidate_tok_s_per_unit": "<number>",
    "physical_device_count": "<int>",
    "gain_pct": "<number>",
    "sla_satisfied": "<bool>",
    "metrics": "<object>"
  },
  "accuracy_min_summary": {
    "file_path": "accuracy_min.jsonl",
    "sample_count": "<int>",
    "baseline_score": "<number>",
    "candidate_score": "<number>",
    "passed": "<bool>"
  },
  "counter_evidence": {
    "has_regression_or_anomaly": "<bool>",
    "observations": ["<string>"],
    "suspected_bottleneck_or_root_cause": "<string|null>"
  },
  "artifact_paths": {
    "launch_delta": "launch_delta.json",
    "client_raw_dir": "client_raw/",
    "engine_logs_dir": "engine_logs/"
  }
}
```

#### 5.2.3 `cases/<case_id>/rounds/r{N}/attempt_{M}/module_runs/<task_id>/launch_delta.json`
由 `worker` 产出，声明相对于 `base_trunk` 启动脚本的精确增量变更，供 `S3_INTEGRATE` 无歧义合流。

```json
{
  "schema_version": "rsi.launch_delta.v1",
  "task_id": "<string>",
  "env_add_or_override": {
    "<ENV_KEY>": "<string>"
  },
  "env_remove": ["<ENV_KEY>"],
  "cli_args_add": ["<string>"],
  "cli_args_remove": ["<string>"],
  "requires_rebuild": "<bool>",
  "notes": "<string>"
}
```

### 5.3 建模推荐、合流交付与异常回执契约

#### 5.3.1 `cases/<case_id>/rounds/r{N}/attempt_{M}/sizing_recommendation.json`
由 `sizing` 在 `S3_INTEGRATE` 产出，给出推荐分池配置与并发 `C*` 及按需窄区间 `Sweep` 网格，供 `e2e` 直接执行 `ABBA` 对照验证。

```json
{
  "schema_version": "rsi.sizing_recommendation.v1",
  "case_id": "<string>",
  "round": "<int>",
  "attempt": "<int>",
  "model_confidence": "<number>",
  "recommended_operating_point": {
    "pool_config": "<object>",
    "concurrency_c_star": "<int>",
    "engine_tuning_params": "<object>",
    "predicted_tok_s_per_unit": "<number>",
    "predicted_metrics": "<object>"
  },
  "narrow_sweep_grid": ["<object>"]
}
```

#### 5.3.2 `handoff_manifest.json`（通用于 `y0_bundle/` 与 `s3_bundle/`）
由 `e2e` 产出，封装可独立复现的启动与压测契约；`S3_INTEGRATE` 中严格按“`sizing` 推荐配置与并发 `C*` → `e2e` 执行 `ABBA` → 预测准确且满足 SLA 直接采用 / 否则窄区间 `Sweep` 锁定合规配置”锁定运行点。

```json
{
  "schema_version": "rsi.handoff_manifest.v1",
  "case_id": "<string>",
  "bundle_type": "<y0_bundle|s3_bundle>",
  "round": "<int>",
  "attempt": "<int>",
  "commit_sha": "<40_hex_sha>",
  "merged_task_ids": ["<string>"],
  "boot_fix_applied": {
    "applied": "<bool>",
    "justification": "<string|null>",
    "diff_summary": "<string|null>"
  },
  "locked_operating_point": {
    "pool_config": "<object>",
    "candidate_concurrency": "<int>",
    "baseline_concurrency": "<int>",
    "selection_method": "<abba_direct|narrow_sweep|y0_initial>"
  },
  "scripts": {
    "engine_launch": "engine_launch.sh",
    "client_bench": "client_bench.sh"
  },
  "sha256_checksums": {
    "engine_launch.sh": "<64_hex_sha>",
    "client_bench.sh": "<64_hex_sha>"
  }
}
```

#### 5.3.3 `cases/<case_id>/rounds/r{N}/attempt_{M}/failure_receipt.json`
唯一异常回退链的核心凭证。当 `S3_INTEGRATE` 或 `S4_FORMAL` 任一环节失败时，由 `e2e` 依据 `io_scribe` 提炼的摘要签发，驱动状态机进入 `S2_OPTIMIZE`（`s2_mode = "DEBUG_FIX"`）。

```json
{
  "schema_version": "rsi.failure_receipt.v1",
  "case_id": "<string>",
  "round": "<int>",
  "attempt": "<int>",
  "failed_stage": "<S3_INTEGRATE|S4_FORMAL>",
  "triggered_gate_id": "<G01..G16|NONE>",
  "failure_category": "<INTEGRATION_CONFLICT|ACTIVATION_MISSING|ACCURACY_FAIL|ABBA_FAIL|RUNTIME_CRASH|FORMAL_CONTRACT_FAIL|AUDITOR_REJECT>",
  "io_scribe_summary": "<string>",
  "evidence_paths": ["<rel_path>"],
  "suspected_task_ids": ["<string>"],
  "recommended_debug_focus": "<string>",
  "created_at": "<iso8601_utc>"
}
```

### 5.4 全局真账契约：`cases/<case_id>/e2e_ledger.jsonl`

只追加写入（Append-Only）的 JSON Lines 文件。任何满足正式契约窗口、零缓存起跑与完整 `physical_device_count` 分母的真实完赛压测，不论吞吐（`tok_s_per_unit`）高低或是否正收益，**一律如实追加写入 `e2e_ledger.jsonl`**；`is_new_champion` 仅在满足全部 SLA 且 `tok_s_per_unit` 严格超越历史最高时置为 `true`：

```json
{
  "schema_version": "rsi.e2e_ledger_entry.v1",
  "run_id": "<string>",
  "case_id": "<string>",
  "entry_type": "<Y0_BASELINE|Y0_NOT_RUNNABLE|S4_FORMAL_PASS>",
  "round": "<int>",
  "attempt": "<int>",
  "commit_sha": "<40_hex_sha|null>",
  "base_trunk_sha": "<40_hex_sha|null>",
  "is_new_champion": "<bool>",
  "tok_s_per_unit": "<number>",
  "physical_device_count": "<int>",
  "sla_satisfied": "<bool>",
  "formal_metrics": "<object>",
  "accuracy_score": "<number>",
  "audit_verdict": "<PASS|Y0_EXEMPT>",
  "audit_receipt_sha256": "<64_hex_sha|null>",
  "run_dir": "<rel_path>",
  "recorded_at": "<iso8601_utc>"
}
```

### 5.5 标准化启动与压测脚本协议及 10 个 `RSI_*` 环境变量

#### 5.5.1 `engine_launch.sh` 与 `client_bench.sh` 协议
- **`engine_launch.sh`**：必须幂等读取环境变量，负责在 `RSI_ALLOWED_NODES` 指定的节点上启动推理服务、等待健康检查就绪，并将全部服务标准输出与标准错误重定向写入 `${RSI_ENGINE_LOG_DIR}/`。脚本退出码 `0` 表示服务健康就绪或受控退出，非 `0` 表示启动/运行异常。
- **`client_bench.sh`**：必须严格遵守 `RSI_DISABLE_CLIENT_WARMUP` 语义（当值为 `1` 时，**硬禁止**执行任何预热请求、缓存填充或试跑，违者由 `verifier.py` 触发 `G15_FORMAL_CONTRACT_VIOLATION`），将客户端全部原始逐请求与汇总导出文件完整写入 `${RSI_CLIENT_RAW_DIR}/`。

#### 5.5.2 全系统唯一 10 个 `RSI_*` 环境变量定义

| 环境变量名 | 注入者 | 消费方 | 精确语义与格式 |
|---|---|---|---|
| `RSI_CASE_ID` | `agent_runner.py` / `daemon.py` | 全部进程与脚本 | 当前案例唯一标识符 `<case_id>` |
| `RSI_ROLE` | `agent_runner.py` | `hooks_guard.py` / CLI / 脚本 | 当前 Agent 角色枚举（7 个合法值之一） |
| `RSI_TASK_ID` | `agent_runner.py` / `wave_scheduler.py` | `worker` / `hooks_guard.py` | 当前子任务唯一标识符 `<task_id>` |
| `RSI_TIER` | `agent_runner.py` | `hooks_guard.py` | 当前模型档位枚举（`heavy` \| `medium` \| `light`） |
| `RSI_WORKTREE` | `wave_scheduler.py` / `agent_runner.py` | `worker` / `e2e` / `hooks_guard.py` | 当前允许修改的隔离工作树绝对路径 `cases/<case_id>/wt_<task_id>/` |
| `RSI_ALLOWED_NODES` | `wave_scheduler.py` / `daemon.py` | `tools/managed_cluster_exec.py` / `engine_launch.sh` | 本任务获准独占使用的集群节点列表（逗号分隔，空串表示无集群权限） |
| `RSI_RUN_ID` | `daemon.py` / `wave_scheduler.py` | `engine_launch.sh` / `client_bench.sh` / `verifier.py` | 本次运行的全局唯一追踪 ID |
| `RSI_ENGINE_LOG_DIR` | `daemon.py` / `wave_scheduler.py` | `engine_launch.sh` / `verifier.py` | 引擎日志唯一落盘目录绝对路径 |
| `RSI_CLIENT_RAW_DIR` | `daemon.py` / `wave_scheduler.py` | `client_bench.sh` / `rsi/adapters/aiperf.py` | 客户端原始压测导出唯一落盘目录绝对路径 |
| `RSI_DISABLE_CLIENT_WARMUP` | `daemon.py`（`S1` `Y0` 与 `S4_FORMAL` 强制设为 `1`） | `client_bench.sh` / `verifier.py` | 是否禁用客户端预热（`"1"` 强制零预热零缓存；`"0"` 允许常规探测预热） |

---

## 第 6 章 · 全量 CLI 命令详表与 Python 微内核接口唯一真源

本章定义 RSI 控制平面全部 **9 条** `python3 -m rsi <subcmd>` 统一 CLI 命令契约，以及 Python 微内核全部 **9 个核心模块**（`paths.py`、`state_store.py`、`hooks_guard.py`、`agent_runner.py`、`wave_scheduler.py`、`verifier.py`、`adapters/`、`kb.py`、`daemon.py`）的公开函数精确签名、入参约束、返回值结构与核心实现不变量。全系统严格配置驱动、零硬件/模型/引擎硬编码、全中立命名（统一使用 `unit` / `device` 表达计算单元与物理加速设备），严禁在函数体或命令实现中写死节点数、并发档位、窗口时长或硬件参数。

---

### 6.1 全部 9 条 `python3 -m rsi <subcmd>` 命令详表

#### 自描述与统一退出码约定（`--help` / `--schema`）
1. **零猜测自描述约定**：
   - 全部 9 条子命令均内置 `--help`，输出精确参数表、默认值、互斥项与调用角色限制。
   - 涉及结构化 JSON 输入/输出的核心命令（`init`、`verify-bundle`）内置 `--schema` 选项，直接打印对应数据契约的 JSON Schema（与第 5 章单源一致），严禁任何 Agent 凭记忆臆造字段，亦严禁尝试直接读取仓外密封密钥库（否则触发 `G06_KERNEL_SOURCE_READ_BLOCKED`）。
2. **标准输出与统一退出码**：
   - 除 `arch-note --read`（原文输出 Markdown）与 `board`（常驻 HTTP 服务）外，其余命令的标准输出（`stdout`）均为单对象 JSON，固定包含 `{"ok": bool, "command": str, "gate_code": str | null, "data": object, "message": str}`。
   - **退出码语义**：
     - `0`：执行成功且所有适用门禁校验通过；
     - `2`：CLI 语法或参数校验失败（缺必填参数、互斥选项冲突、非法枚举值）；
     - `10`：合同或完整性门禁拦截（`G01_CASE_SPEC_INVALID`、`G02_CONTRACT_TAMPER_BLOCKED`）；
     - `11`：用户主动停机阻塞（`G03_CASE_STOPPED_BY_USER`）；
     - `12`：路径、权限或角色隔离门禁拦截（`G04_PATH_BOUNDS_OR_SYMLINK`、`G05_PROTECTED_FILE_WRITE`、`G06_KERNEL_SOURCE_READ_BLOCKED`、`G07_ARCH_NOTE_ISOLATION`、`G08_NODE_LEASE_VIOLATION`、`G09_WORKTREE_CROSS_WRITE`、`G10_SUBAGENT_NESTING_BLOCKED`、`G11_DESTRUCTIVE_CMD_FORBIDDEN`）；
     - `13`：设备清场或产物验证门禁失败（`G12_POSTRUN_DEVICE_NOT_IDLE`、`G13_ACTIVATION_PROOF_UNMET`、`G14_ACCURACY_OR_TAU_FAILED`、`G15_FORMAL_CONTRACT_VIOLATION`）；
     - `14`：独立盲审签章失败、口令无效/重放或 `REJECT`（`G16_AUDITOR_REJECTED`）；
     - `1`：其他未分类 I/O、进程或运行时异常。

---

#### 命令 1：`python3 -m rsi init`
- **完整参数语法**：
  ```bash
  python3 -m rsi init <case_id> --spec <seed_json_path> [--schema]
  ```
  - `<case_id>`：案例唯一标识符（仅允许 `[A-Za-z0-9_-]`，传 `--schema` 时可省略 `<case_id>` 与 `--spec`）；
  - `--spec <seed_json_path>`：用户提供的种子合同 JSON 路径；
  - `--schema`：打印 `case_spec.json` 唯一合法 JSON Schema 后以退出码 `0` 退出。
- **适用阶段与允许调用角色**：
  - 适用阶段：`S0_CONTRACT`（新建案例初始化）；
  - 允许调用角色：人类用户或外部控制面主控（严禁子 Agent 调用；若 `RSI_ROLE` 已设置则拒绝）。
- **读写文件精确路径**：
  - 读：`<seed_json_path>`；
  - 写：`cases/<case_id>/case_spec.json`（只读冻结）、`cases/<case_id>/loop_state.json`、`cases/<case_id>/e2e_ledger.jsonl`（空账本）、`cases/<case_id>/board_state.json`、`cases/<case_id>/shelved_hypotheses.json`（空台账），以及仓外 `~/.config/devin/rsi_seals/<case_instance_id>/{.seal.json, architect_notes.md, .audit_tokens.json}`（目录权限 `0700`）。
- **输出 JSON 与退出码**：
  - 输出：`{"ok": true, "command": "init", "gate_code": null, "data": {"case_id": "<id>", "case_instance_id": "<uuid>", "stage": "S1_PREPARE", "case_spec_path": "cases/<id>/case_spec.json", "seal_hmac_prefix": "<16-hex>"}, "message": "case initialized and sealed"}`；
  - 退出码：`0` 成功；`2` 参数错误；`10` 合同缺字段或版本非法（`G01_CASE_SPEC_INVALID`）；`12` 路径逃逸或目标已存在非法符号链接（`G04_PATH_BOUNDS_OR_SYMLINK`）。

#### 命令 2：`python3 -m rsi run-daemon`
- **完整参数语法**：
  ```bash
  python3 -m rsi run-daemon --case <case_id>
  ```
  - `--case <case_id>`：目标已初始化案例 ID（必填）。
- **适用阶段与允许调用角色**：
  - 适用阶段：全五阶段常驻驱动（`S0_CONTRACT` 封印复检 → `S1_PREPARE` → 循环 `S2_OPTIMIZE` → `S3_INTEGRATE` → `S4_FORMAL`）；
  - 允许调用角色：人类用户或外部宿主启动器（严禁任何子 Agent 嵌套拉起，违者触发 `G10_SUBAGENT_NESTING_BLOCKED`）。
- **读写文件精确路径**：
  - 读：`cases/<case_id>/case_spec.json`、`cases/<case_id>/stop_state.json`、`~/.config/devin/rsi_seals/<case_instance_id>/.seal.json` 及各阶段角色交付产物；
  - 写：`cases/<case_id>/loop_state.json`、`cases/<case_id>/board_state.json`、`cases/<case_id>/e2e_ledger.jsonl`（仅追加）、`cases/<case_id>/dispatches/<task_id>_prompt.md`、`cases/<case_id>/y0_run/*`、`cases/<case_id>/rounds/r{N}/attempt_{M}/s4_run/*`、`~/.config/devin/rsi_seals/<case_instance_id>/{.seal.json, .audit_tokens.json}`，并在首轮 `NOT_RUNNABLE` 经 `auditor` 验真通过后固化 `cases/<case_id>/accuracy/frozen_base.jsonl`。
- **输出 JSON 与退出码**：
  - 输出：正常退出（仅在收到用户 `rsi stop` 后优雅退出）时打印 `{"ok": true, "command": "run-daemon", "gate_code": "G03_CASE_STOPPED_BY_USER", "data": {"case_id": "<id>", "stopped_stage": "<stage>", "current_round": <int>, "best_champion": {...}, "working_trunk": {...}}, "message": "daemon stopped cleanly"}`；
  - 退出码：`0` 用户显式 `stop` 后优雅退出；`10` 封印篡改检测失败（`G02_CONTRACT_TAMPER_BLOCKED`）；`11` 启动时已处于 `stop_state.json` 停止态（`G03_CASE_STOPPED_BY_USER`）；`1` 不可恢复宿主故障。

#### 命令 3：`python3 -m rsi stop`
- **完整参数语法**：
  ```bash
  python3 -m rsi stop --case <case_id> --reason <text>
  ```
  - `--case <case_id>`：目标案例 ID（必填）；
  - `--reason <text>`：人工停机原因说明（必填，非空字符串）。
- **适用阶段与允许调用角色**：
  - 适用阶段：任意运行中阶段（`S1_PREPARE` / `S2_OPTIMIZE` / `S3_INTEGRATE` / `S4_FORMAL`）；
  - 允许调用角色：**仅限人类用户**。任何子 Agent（无论 `heavy`/`medium`/`light`）严禁自行执行停机，若检测到 `RSI_ROLE` 非空则直接以 `G05_PROTECTED_FILE_WRITE` 拒绝。
- **读写文件精确路径**：
  - 读：`cases/<case_id>/loop_state.json`；
  - 写：`cases/<case_id>/stop_state.json`（记录 `stopped=true, reason, requested_at, requested_by="user"`）、更新 `cases/<case_id>/loop_state.json` 中的 `stopped_by_user=true` 并刷新仓外 `.seal.json`、同步 `cases/<case_id>/board_state.json`。
- **输出 JSON 与退出码**：
  - 输出：`{"ok": true, "command": "stop", "gate_code": "G03_CASE_STOPPED_BY_USER", "data": {"case_id": "<id>", "stop_state_path": "cases/<id>/stop_state.json", "reason": "<text>"}, "message": "stop signal recorded"}`；
  - 退出码：`0` 成功落盘停机信号；`2` 缺 `--reason` 或案例不存在；`12` 非法角色尝试停机（`G05_PROTECTED_FILE_WRITE`）。

#### 命令 4：`python3 -m rsi resume`
- **完整参数语法**：
  ```bash
  python3 -m rsi resume --case <case_id>
  ```
  - `--case <case_id>`：需恢复执行的案例 ID（必填）。
- **适用阶段与允许调用角色**：
  - 适用阶段：处于用户 `stop` 停止态或控制面异常中断后的任意阶段；
  - 允许调用角色：人类用户或外部控制面主控（严禁子 Agent 调用）。
- **读写文件精确路径**：
  - 读：`cases/<case_id>/stop_state.json`、`cases/<case_id>/loop_state.json`、`~/.config/devin/rsi_seals/<case_instance_id>/.seal.json`、以及（若存在在途正式运行）`cases/<case_id>/y0_run/` 或 `cases/<case_id>/rounds/r{N}/attempt_{M}/s4_run/`；
  - 写：清除 `cases/<case_id>/stop_state.json` 停止标记（置 `stopped=false, resumed_at`）、更新 `cases/<case_id>/loop_state.json`（含断线正式压测核销状态）与仓外 `.seal.json`，并按需继续执行恢复核销。
- **输出 JSON 与退出码**：
  - 输出：`{"ok": true, "command": "resume", "gate_code": null, "data": {"case_id": "<id>", "stage": "<stage>", "reconcile_action": "<NOOP|REATTACHED|RECOVERED_FROM_RAW|ROLLED_BACK_TO_DEBUG_FIX>", "ready_for_daemon": true}, "message": "case resumed"}`；
  - 退出码：`0` 成功解除停机并完成断线状态核销；`10` HMAC 封印校验不通过（`G02_CONTRACT_TAMPER_BLOCKED`）；`13` 清理中断残留时发现设备未归零（`G12_POSTRUN_DEVICE_NOT_IDLE`）。

#### 命令 5：`python3 -m rsi arch-note`
- **完整参数语法**：
  ```bash
  python3 -m rsi arch-note --case <case_id> (--read | --write <md_file>)
  ```
  - `--case <case_id>`：案例 ID（必填）；
  - `--read`：输出仓外私有账本完整 Markdown 原文；
  - `--write <md_file>`：读取 `<md_file>` 内容并原子覆盖写入仓外私有账本（与 `--read` 严格互斥，二选一）。
- **适用阶段与允许调用角色**：
  - 适用阶段：`S1_PREPARE`、`S2_OPTIMIZE`（及架构复盘期间）；
  - 允许调用角色：**仅限 `RSI_ROLE=architect`**（以及宿主机人工只读诊断）。任何其他角色（`sizing`、`auditor`、`profiler`、`worker`、`e2e`、`io_scribe`）调用本命令一律硬拦截并抛出 `G07_ARCH_NOTE_ISOLATION`。
- **读写文件精确路径**：
  - 读/写：仓外受保护文件 `~/.config/devin/rsi_seals/<case_instance_id>/architect_notes.md`（写入模式额外读取调用方提供的 `<md_file>`，且 `<md_file>` 须位于允许路径边界内并通过 `paths.resolve_case_path` 校验）。
- **输出 JSON 与退出码**：
  - 输出：`--read` 直接向 `stdout` 输出 `architect_notes.md` 原文（首次为空字符串）；`--write` 输出 `{"ok": true, "command": "arch-note", "gate_code": null, "data": {"case_id": "<id>", "bytes_written": <int>, "sha256": "<64-hex>"}, "message": "architect notes updated"}`；
  - 退出码：`0` 成功；`2` 同时指定或未指定 `--read`/`--write`；`12` 非 `architect` 越权访问（`G07_ARCH_NOTE_ISOLATION`）或 `<md_file>` 路径越界（`G04_PATH_BOUNDS_OR_SYMLINK`）。

#### 命令 6：`python3 -m rsi kb`
- **完整参数语法**：
  ```bash
  python3 -m rsi kb index [--write]
  python3 -m rsi kb find [<query>] [--domain <d>] [--lvl <P0|Q|L1|L2|rn>]
  python3 -m rsi kb route --traits <csv>
  python3 -m rsi kb show <id> [--page <k>]
  python3 -m rsi kb lint
  ```
  - `index [--write]`：扫描 `kb/data/` 重建索引与 `alias_map`，加 `--write` 时原子落盘 `kb/data/index.json`；
  - `find [<query>] [--domain <d>] [--lvl <P0|Q|L1|L2|rn>]`：按关键词、领域及层级（`P0` 原则、`Q` 定量建模、`L1` 机制方法、`L2` 细化实现、`rn` 实证笔记）检索，**不设“1–3 条”硬上限**；
  - `route --traits <csv>`：根据逗号分隔的条件特征标签路由推荐领域文件与条目清单；
  - `show <id> [--page <k>]`：展示指定条目 ID（兼容旧合并别名）或完整领域 `<domain>` 知识树，`--page <k>` 控制分页（单页输出受控防撑爆上下文）；
  - `lint`：校验知识库 Schema、非空 `requires_traits`、统计/实现证据、别名无环及零私密/零硬编码泄露。
- **适用阶段与允许调用角色**：
  - 适用阶段：全部五阶段；
  - 允许调用角色：只读子命令（`find`、`route`、`show`、`lint`、`index` 不带 `--write`）对全部 7 类角色开放；`index --write` 仅允许控制面或受权知识库维护路径（`io_scribe` 整理本地知识库时受白名单放行）。
- **读写文件精确路径**：
  - 读：`kb/data/index.json`、`kb/data/principles.json`、`kb/data/topics/<domain>.json`；
  - 写：仅 `index --write` 原子覆写 `kb/data/index.json`。
- **输出 JSON 与退出码**：
  - 输出：统一 JSON 包络，`data` 分别包含索引统计（`index`）、匹配条目列表（`find`）、推荐领域与文件路径（`route`）、条目正文/别名重定向信息与分页元数据（`show`）或校验错误清单（`lint`）；
  - 退出码：`0` 成功（且 `lint` 零错误）；`2` 参数非法或未知子命令；`1` 条目不存在或 `lint` 检出违规项。

#### 命令 7：`python3 -m rsi verify-bundle`
- **完整参数语法**：
  ```bash
  python3 -m rsi verify-bundle --case <case_id> --mode <module_bench|s3_gate|formal_e2e> --dir <run_dir> [--schema]
  ```
  - `--case <case_id>`：目标案例 ID（`--schema` 模式下可省略）；
  - `--mode`：三档严格核验模式枚举（必填）：
    - `module_bench`：核验 `S2_OPTIMIZE` 单任务目录 `rounds/r{N}/attempt_{M}/module_runs/<task_id>/`（`worker_result.json`、`launch_delta.json`、`activation_proof`、及 `pixelwise_exact=false` 时的 `accuracy_min.jsonl`）；
    - `s3_gate`：核验 `S3_INTEGRATE` 合流目录 `rounds/r{N}/attempt_{M}/s3_bundle/`（`handoff_manifest.json`、`engine_launch.sh`、`client_bench.sh`、`full_accuracy.jsonl`、`abba_verdict.json`、`commit_c` 完整性与全量精度/`activation_proof`）；
    - `formal_e2e`：核验 `S1_PREPARE` `y0_run/` 或 `S4_FORMAL` `s4_run/`（6 步零缓存正式契约：`pre_score_cache_zero.json`、`RSI_DISABLE_CLIENT_WARMUP=1`、四重排空、完整物理设备分母、`unit` 元数据动态归一化重算与 `submission_valid` 校验；**绝不因吞吐高低或无正收益拦阻入账**）；
  - `--dir <run_dir>`：待核验运行目录路径（经 `paths.resolve_case_path` 归一化）；
  - `--schema`：打印对应 `--mode` 的产物与输出结果 JSON Schema 后以 `0` 退出。
- **适用阶段与允许调用角色**：
  - 适用阶段：`S1_PREPARE`（`formal_e2e`）、`S2_OPTIMIZE`（`module_bench`）、`S3_INTEGRATE`（`s3_gate`）、`S4_FORMAL`（`formal_e2e`）；
  - 允许调用角色：`daemon`、`worker`（自检 `module_bench`）、`e2e`（自检 `s3_gate`）、`auditor`（独立复核 `formal_e2e` / `s3_gate`）。
- **读写文件精确路径**：
  - 纯只读：读取 `cases/<case_id>/case_spec.json`、`cases/<case_id>/loop_state.json`、`cases/<case_id>/accuracy_subset_lock.json`、`cases/<case_id>/accuracy/frozen_base.jsonl`（若存在）及 `<run_dir>/**`；**不修改任何状态文件或运行原件**。
- **输出 JSON 与退出码**：
  - 输出：`{"ok": bool, "command": "verify-bundle", "gate_code": "<G13|G14|G15|null>", "data": {"mode": "<mode>", "commit_c": "<40-hex>", "physical_device_count": <int>, "metrics": {...}, "activation_verified": bool, "accuracy_passed": bool, "violations": [...]}, "message": "..."}`；
  - 退出码：`0` 全部核验项通过；`2` 参数错误；`12` 目录越界（`G04_PATH_BOUNDS_OR_SYMLINK`）；`13` 触发 `G13_ACTIVATION_PROOF_UNMET`、`G14_ACCURACY_OR_TAU_FAILED` 或 `G15_FORMAL_CONTRACT_VIOLATION`。

#### 命令 8：`python3 -m rsi audit-sign`
- **完整参数语法**：
  ```bash
  python3 -m rsi audit-sign --case <case_id> --run-dir <run_dir> --verdict <PASS|REJECT> --notes <md_file> --audit-token <tok>
  ```
  - `--case <case_id>`：目标案例 ID（必填）；
  - `--run-dir <run_dir>`：待签章运行目录（`cases/<case_id>/y0_run` 或 `cases/<case_id>/rounds/r{N}/attempt_{M}/s4_run`）；
  - `--verdict <PASS|REJECT>`：独立盲审终裁结论（必填）；
  - `--notes <md_file>`：审计员撰写的逐项证据核查报告 Markdown 路径（必填）；
  - `--audit-token <tok>`：由 `daemon` 在正式压测完赛后（或 `S1_PREPARE` `boot_fix`/首轮 `bringup` 锁基准时）签发的一次性内存口令（必填，校验后立即作废防重放）。
- **适用阶段与允许调用角色**：
  - 适用阶段：`S4_FORMAL`（正式压测完赛入账后独立审核）及 `S1_PREPARE`（`boot_fix` 核验）；
  - 允许调用角色：**仅限永久零记忆 `RSI_ROLE=auditor`**。任何其他角色调用或试图携带历史会话记忆，一律触发 `G07_ARCH_NOTE_ISOLATION` 或 `G16_AUDITOR_REJECTED`。
- **读写文件精确路径**：
  - 读：`<notes>`、`<run_dir>/{meta_and_git.json, run_invocation.json, pre_score_cache_zero.json, client_raw/*}`、仓外 `~/.config/devin/rsi_seals/<case_instance_id>/.audit_tokens.json`；
  - 写：原子生成 `<run_dir>/audit_receipt.json`（绑定 40 位 `commit_c`、原件 SHA-256、审计报告摘要与 HMAC 签名），并核销 `.audit_tokens.json` 中对应一次性口令、更新仓外 `.seal.json`。
- **输出 JSON 与退出码**：
  - 输出：`{"ok": true, "command": "audit-sign", "gate_code": "<null|G16_AUDITOR_REJECTED>", "data": {"verdict": "<PASS|REJECT>", "commit_c": "<40-hex>", "audit_receipt_path": "<run_dir>/audit_receipt.json", "receipt_sha256": "<64-hex>"}, "message": "..."}`；
  - 退出码：`0` 签发 `PASS` 成功；`14` 签发 `REJECT`、口令无效/过期/重放、`commit_c` 不一致或已存在已签收据不可覆写（`G16_AUDITOR_REJECTED`）；`12` 非法角色或路径越界（`G04`/`G05`/`G07`）。

#### 命令 9：`python3 -m rsi board`
- **完整参数语法**：
  ```bash
  python3 -m rsi board --case <case_id> [--port-project 8796] [--port-timeline 8795]
  ```
  - `--case <case_id>`：目标案例 ID（必填）；
  - `--port-project <int>`：项目主看板监听端口，默认 `8796`；
  - `--port-timeline <int>`：三档并发会话时间轴看板监听端口，默认 `8795`。
- **适用阶段与允许调用角色**：
  - 适用阶段：全五阶段常驻只读观测；
  - 允许调用角色：人类用户或外部宿主启动器（子 Agent 严禁擅自关闭已运行看板）。
- **读写文件精确路径**：
  - 纯只读：`cases/<case_id>/board_state.json`、`cases/<case_id>/loop_state.json`、`cases/<case_id>/e2e_ledger.jsonl`、`cases/<case_id>/rounds/r{N}/attempt_{M}/{wave_manifest.json, sizing_recommendation.json, failure_receipt.json, s3_bundle/abba_verdict.json}`。
- **输出 JSON 与退出码**：
  - 输出：启动时打印一条就绪 JSON 行 `{"ok": true, "command": "board", "gate_code": null, "data": {"case_id": "<id>", "project_url": "http://127.0.0.1:<port_project>/", "timeline_url": "http://127.0.0.1:<port_timeline>/"}, "message": "board servers listening"}`，随后常驻响应 HTTP 请求直至收到 `SIGINT`/`SIGTERM`；
  - 退出码：`0` 收到终止信号后优雅退出；`2` 端口非法或案例不存在；`1` 端口占用或绑定失败。

---

### 6.2 Python 微内核 9 个模块公开函数精确签名表

> **架构注记**：`rsi/__main__.py` 仅负责解析上述 9 条 CLI 并分发至以下 9 个微内核模块；`rsi/board/server.py` 的双视图 HTTP 实现详设见第 10 章。所有阶段枚举、角色枚举、门禁码常量均在 `rsi/state_store.py` 与 `rsi/verifier.py` 中同源声明，不存在独立冗余规格文件。

#### 模块总览与核心不变量

| 序号 | 模块路径 | 核心职责 | 公开接口数 | 核心不变量 |
|---|---|---|---|---|
| 1 | `rsi/paths.py` | 路径归一化、越界与符号链接逃逸阻断、大小写折叠校验 | 2 | 绝不返回超出 `case_dir`、`repo_root` 或显式白名单（`devin-overflows-*` 只读溢出目录）的真实路径（`G04`） |
| 2 | `rsi/state_store.py` | 原子写盘、合同加载、仓外 HMAC 封印/验真、仓外 `architect_notes.md` 与一次性 `.audit_tokens.json` 管理 | 7 | 全部状态写入须 `tmp + fsync + os.replace`；密钥与私有账本永不落入仓库目录（`G01`/`G02`/`G07`） |
| 3 | `rsi/hooks_guard.py` | `PreToolUse` 实时拦截：受保护文件与框架写保护、仓外密封密钥库隔离、节点租约、工作树写隔离、子 Agent 防嵌套与高危命令 | 4 | 仓库与外部引擎/数据集/轨迹开放只读，纯结构化写边界与密钥/租约语义校验（`G04`–`G11`） |
| 4 | `rsi/agent_runner.py` | 生成四段式派单信封 `dispatches/<task_id>_prompt.md`、注入 10 个 `RSI_*` 环境变量、混合记忆隔离与空工具退出补续 | 3 | `auditor`/`profiler`/`io_scribe` 硬禁 `resume_id`；`io_scribe` 剥离一切集群权限；空工具退出自动有限补续 |
| 5 | `rsi/wave_scheduler.py` | 物理节点池互斥切分、隔离工作树 `wt_<task_id>` 生命周期、Wave 并发执行、心跳超时收割、清场归零与故障节点隔离 | 5 | 无论任务成败，`finally` 必先回收 `engine_logs/` 再按 `--run-tag` 清理并验零；非零占用节点自动隔离（`G12`） |
| 6 | `rsi/verifier.py` | 三档运行包校验（`module_bench`/`s3_gate`/`formal_e2e`）、`activation_proof` 校验、支持 `NOT_RUNNABLE` 首轮的配对/客观答案精度校验、未落账原件恢复 | 4 | `formal_e2e` 仅验契约真实性与完整性（`G15`），**绝不因吞吐高低拦截真账入账**；`verify_paired_accuracy` 原生支持 `frozen_base_jsonl=None` |
| 7 | `rsi/adapters/`（`aiperf.py`） | 压测导出版本/包络探测、动态按 `unit` 归一化、四重排空提取与按完整物理设备分母重算 | 3 | 缺失 `unit` 立即抛出 `SCHEMA_UNIT_MISSING` 拒绝猜测；严格校验 `is_complete`/`was_cancelled`/`cancelled_request_count`/`in_flight` |
| 8 | `rsi/kb.py` | 本地结构化知识库索引构建、多维检索、特征路由、别名兼容分页展示与契约 `lint` | 5 | 支持合并条目旧 ID `alias_map` 无损映射；检索无“1–3 条”硬上限；新条目强制非空 `requires_traits` 与实测依据 |
| 9 | `rsi/daemon.py` | 五阶段主状态机循环、`S0`–`S4` 阶段编排、纯 Python 6 步零缓存正式压测、完赛后 `auditor` 签章与断线核销 | 8 | `S3_INTEGRATE` 绝不签发令牌、绝不调 `auditor`；`S4_FORMAL` 由纯 Python 压测唯一运行点、真账必入账后再拉起零记忆 `auditor` |

---

#### 1. `rsi/paths.py`

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `resolve_case_path(case_dir: Path, repo_root: Path, raw: str \| Path, *, must_exist: bool = True, expect_dir: bool = False, allow_readonly_overflow: bool = False) -> Path` | `case_dir`: 当前 Case 根目录绝对路径<br>`repo_root`: 仓库根目录绝对路径<br>`raw`: 相对、`cases/<id>/...` 前缀或绝对路径<br>`must_exist`: 是否要求存在<br>`expect_dir`: 是否要求为目录<br>`allow_readonly_overflow`: 只读场景放行 `devin-overflows-*` | 返回规范化绝对 `Path`；越界、符号链接穿透或非法路径直接抛出 `GateError("G04_PATH_BOUNDS_OR_SYMLINK")` | 1. 拒绝空路径与含空字节字符串，统一折叠重复的 `cases/<case_id>/` 前缀确保三种路径等价；<br>2. 调用 `.resolve(strict=False)` 展开 `..` 与全部符号链接；<br>3. 校验真实路径严格满足 `is_relative_to(case_dir)` 或 `is_relative_to(repo_root)`（或当 `allow_readonly_overflow=True` 时匹配临时只读 `devin-overflows-*` 白名单）；<br>4. 在大小写不敏感文件系统上执行真实磁盘大小写折叠一致性核验；<br>5. 按 `must_exist` / `expect_dir` 校验存在性与文件类型。 |
| `get_seal_dir(seal_root: Path, case_instance_id: str, *, create: bool = False) -> Path` | `seal_root`: 仓外密封库根（默认 `~/.config/devin/rsi_seals`）<br>`case_instance_id`: Case 实例 UUID<br>`create`: 不存在时是否按 `0o700` 创建 | 返回 `~/.config/devin/rsi_seals/<case_instance_id>` 绝对 `Path` | 1. 校验 `case_instance_id` 仅含安全字符，严禁包含路径分隔符或 `..`；<br>2. 校验 `seal_root` 绝不位于 `repo_root` 内部；<br>3. `create=True` 时以 `mode=0o700` 创建并校验非符号链接。 |

---

#### 2. `rsi/state_store.py`

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `atomic_write_json(target: Path, payload: dict[str, Any] \| list[Any], *, indent: int = 2) -> Path` | `target`: 目标 JSON 绝对路径<br>`payload`: 可序列化 JSON 对象<br>`indent`: 缩进空格 | 返回写入完成的目标 `Path` | 同目录创建临时文件 → UTF-8 写入 → `flush()` + `os.fsync()` → `os.replace(tmp, target)`；任一步异常立即删除临时文件并透传错误。 |
| `append_ledger_entry(case_dir: Path, seal_root: Path, case_instance_id: str, entry: dict[str, Any]) -> str` | `case_dir`: Case 根目录<br>`entry`: 符合第 5.4 节 Schema 的单条真账记录 | 返回写入该行规范化 JSON 的 64 位 SHA-256 指纹 | 1. 以文件锁打开 `cases/<case_id>/e2e_ledger.jsonl` 并只追加单行（`O_APPEND` + `fsync`），严禁覆写历史行；<br>2. 随即调用 `seal_case()` 刷新仓外 `.seal.json` 指纹。 |
| `load_case_spec(case_dir: Path) -> dict[str, Any]` | `case_dir`: Case 根目录 | 返回校验后的 `case_spec.json` 字典 | 1. 校验 `framework_version == "v3"`、`benchmark.tool`、`benchmark.scenario`、`sla_tiers`、`target` 设备拓扑及精度/验收契约完整无缺；<br>2. 拒绝含废弃阶段/角色名的旧配置；任一项缺失立即抛出 `GateError("G01_CASE_SPEC_INVALID")`。 |
| `seal_case(case_dir: Path, seal_root: Path, case_instance_id: str, extra_rel_paths: list[str] \| None = None) -> dict[str, Any]` | `case_dir`: Case 目录<br>`seal_root`: 仓外密封根<br>`case_instance_id`: 实例 UUID<br>`extra_rel_paths`: 可选附加受保护文件（如 `audit_receipt.json`） | `{"case_instance_id": str, "sealed_at": str, "files_sha256": dict[str, str], "hmac_hex": str}` | 1. 从仓外 `.seal.json` 旁或受保护密钥槽读取/首次以 `0o600` 生成 32 字节 HMAC 密钥；<br>2. 计算 `case_spec.json`、`loop_state.json`、`e2e_ledger.jsonl`（及 `extra_rel_paths`）的 SHA-256 清单；<br>3. 计算清单 HMAC-SHA256 并原子写入 `~/.config/devin/rsi_seals/<case_instance_id>/.seal.json`。 |
| `verify_hmac_seal(case_dir: Path, seal_root: Path, case_instance_id: str) -> dict[str, Any]` | `case_dir`: Case 目录<br>`seal_root`: 仓外密封根<br>`case_instance_id`: 实例 UUID | 校验通过返回 `.seal.json` 清单字典；失败抛出 `GateError("G02_CONTRACT_TAMPER_BLOCKED")` | 1. 使用 `hmac.compare_digest` 校验 `.seal.json` 自身签名；<br>2. 逐项重算 `case_spec.json`、`loop_state.json`、`e2e_ledger.jsonl` 及附加文件 SHA-256；任一字节不匹配或文件缺失立即阻断流转。 |
| `rw_arch_note(seal_root: Path, case_instance_id: str, *, actor_role: str, mode: Literal["read", "write"], content: str \| None = None) -> str` | `actor_role`: 调用方 `RSI_ROLE`（须严格为 `"architect"`）<br>`mode`: `"read"` 或 `"write"`<br>`content`: 写入的 Markdown 文本 | 返回仓外 `architect_notes.md` 最新全文 | 1. 强制校验 `actor_role == "architect"`，否则立即抛出 `GateError("G07_ARCH_NOTE_ISOLATION")`；<br>2. 仅操作 `~/.config/devin/rsi_seals/<case_instance_id>/architect_notes.md`，`write` 模式原子替换。 |
| `issue_or_consume_audit_token(seal_root: Path, case_instance_id: str, *, action: Literal["issue", "consume"], run_dir: str, commit_c: str, token: str \| None = None) -> str` | `action`: `"issue"`（由 `daemon` 签发）或 `"consume"`（由 `audit-sign` 核销）<br>`run_dir`: 绑定的运行目录<br>`commit_c`: 绑定的 40 位提交哈希<br>`token`: `consume` 时待验明文口令 | `issue` 返回一次性明文口令；`consume` 校验通过返回口令哈希，失败抛出 `GateError("G16_AUDITOR_REJECTED")` | 1. `issue` 生成 32 字节密码学随机口令，将其 SHA-256 与 `(run_dir, commit_c, used=False)` 原子写入仓外 `.audit_tokens.json`；<br>2. `consume` 常量时间比对哈希、核验 `used == False` 及 `(run_dir, commit_c)` 一致性，通过后立即置 `used=True` 防重放。 |

---

#### 3. `rsi/hooks_guard.py`

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `check_pre_tool_use(event: dict[str, Any]) -> GuardDecision` | `event`: `{role, tier, stage, task_id, tool_name, tool_args, case_dir, repo_root, seal_root, worktree, allowed_nodes}` | `GuardDecision(allowed: bool, gate_code: str \| None, message: str)` | 统一 `PreToolUse` 入口，按固定顺序执行以下零正则结构化检查：<br>1. 嵌套派单拦截：非控制面调用派单/子 Agent 工具即返 `G10_SUBAGENT_NESTING_BLOCKED`；<br>2. 仓外密封密钥库保护：任何角色试图直接访问仓外 `seal_root`（`.hmac.key` / `.seal.json` / `.audit_tokens.json`）即返 `G06_KERNEL_SOURCE_READ_BLOCKED`（仓库代码及外部引擎仓/数据集/Trace 目录开放只读）；<br>3. 受保护状态与框架写保护：非内核直接写 `case_spec.json` / `loop_state.json` / `e2e_ledger.jsonl` / 已锁定 `accuracy/frozen_base.jsonl` / `audit_receipt.json` / `rsi/**` / `tools/**`，或 `light` 角色（`io_scribe`）尝试修改代码或连集群，均返 `G05_PROTECTED_FILE_WRITE`；<br>4. 仓外笔记与零记忆校验：非 `architect` 调 `arch-note` 返 `G07_ARCH_NOTE_ISOLATION`；<br>5. 依次委托 `check_worktree_boundary()`、`check_remote_exec_scope()`、`check_destructive_command()`。 |
| `check_worktree_boundary(target_path: Path, *, role: str, worktree: Path \| None, case_dir: Path, repo_root: Path) -> GuardDecision` | `target_path`: 经 `paths.resolve_case_path` 归一化后的写入路径<br>`role`: 当前角色<br>`worktree`: `RSI_WORKTREE` 绝对路径 | `GuardDecision` | 若 `role == "worker"` 且写入目标落在其他任务的 `cases/<case_id>/wt_<other>/` 或主干源码树内（超出自身 `RSI_WORKTREE` 及自身 `module_runs/<task_id>/` 输出目录），立即返回 `G09_WORKTREE_CROSS_WRITE`。 |
| `check_remote_exec_scope(target_nodes: list[str], *, stage: str, role: str, allowed_nodes: list[str]) -> GuardDecision` | `target_nodes`: 本次远端执行目标节点列表<br>`stage`: 当前阶段<br>`allowed_nodes`: `RSI_ALLOWED_NODES` 租约集合 | `GuardDecision` | 若 `stage == "S0_CONTRACT"`、`role in {"architect", "sizing", "auditor", "io_scribe"}`、或 `set(target_nodes) - set(allowed_nodes)` 非空，立即返回 `G08_NODE_LEASE_VIOLATION`。 |
| `check_destructive_command(argv: list[str]) -> GuardDecision` | `argv`: 结构化拆词后的命令参数数组 | `GuardDecision` | 拦截 `docker container/system prune`、无 `--run-tag` 过滤的全局 `kill`/`pkill`/`killall`、以及对只读基线或账本的删除/截断操作，命中即返回 `G11_DESTRUCTIVE_CMD_FORBIDDEN`。 |

---

#### 4. `rsi/agent_runner.py`

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `build_dispatch_envelope(case_dir: Path, *, task_id: str, role: str, tier: Literal["heavy", "medium", "light"], stage: str, s2_mode: str \| None, round_intent: str \| None, input_paths: list[str], kb_nav: dict[str, Any], tool_docs: list[str], output_paths: list[str], verify_cmd: str \| None, inline_context: str \| None = None) -> Path` | `input_paths`: 精确必读文件清单<br>`kb_nav`: 强相关条目 ID + `kb/data/topics/<domain>.json` 路径与查询命令<br>`tool_docs`: `docs/tools/*.md` 路径列表<br>`inline_context`: 短上下文（`<= 16KB`）时由 Python 直接内联的精简摘要 | 返回落盘后的 `cases/<case_id>/dispatches/<task_id>_prompt.md` 绝对 `Path` | 生成第 3.3 节标准四段式零盲搜导航信封（身份与环境变量硬边界 / 唯一 `rsi/handbook/<role>.md` 路径 / 输入原件 + 知识库 + 工具说明书精确路径 / 唯一输出交付物与完成自检命令），原子写入 `dispatches/<task_id>_prompt.md`。 |
| `async invoke_agent(*, case_dir: Path, role: str, tier: Literal["heavy", "medium", "light"], task_id: str, envelope_path: Path, resume_id: str \| None = None, worktree: Path \| None = None, allowed_nodes: list[str] = (), run_id: str = "", engine_log_dir: Path \| None = None, client_raw_dir: Path \| None = None, disable_client_warmup: bool = False, is_done_fn: Callable[[], Awaitable[bool]] \| None = None) -> SessionResult` | 参数精确映射至 10 个规范 `RSI_*` 环境变量与 `is_done_fn` 完成判据 | `SessionResult(session_id: str, status: Literal["COMPLETED", "FAILED", "EMPTY_EXIT_EXHAUSTED", "ABORTED"], exit_code: int, tool_calls_count: int, artifacts_ready: bool, error: str \| None, duration_s: float)` | 1. **记忆隔离强检**：若 `role in {"auditor", "profiler", "io_scribe"}` 且 `resume_id` 非空，直接抛出 `GateError("G07_ARCH_NOTE_ISOLATION")`；`worker` 跨任务、`e2e` 跨轮/跨 `attempt` 自动清空 `resume_id`；<br>2. **10 个环境变量注入**：精确构造 `RSI_CASE_ID`, `RSI_ROLE`, `RSI_TASK_ID`, `RSI_TIER`, `RSI_WORKTREE`, `RSI_ALLOWED_NODES`（`io_scribe`/`architect`/`sizing`/`auditor` 强制置空串）, `RSI_RUN_ID`, `RSI_ENGINE_LOG_DIR`, `RSI_CLIENT_RAW_DIR`, `RSI_DISABLE_CLIENT_WARMUP`；<br>3. **启动与完成探针**：异步拉起对应档位子 Agent，检测 `exit_code == 0` 且 `tool_calls_count == 0` 且 `not is_done_fn()` 时自动调用 `handle_empty_tool_exit()`；<br>4. 返回可供允许记忆角色保存的最新 `session_id`。 |
| `async handle_empty_tool_exit(session_ctx: dict[str, Any], response: dict[str, Any], *, max_followups: int = 2) -> SessionResult` | `session_ctx`: 当前会话 ID、期望输出路径与自检命令<br>`response`: 空工具退出响应<br>`max_followups`: 最大自动补续次数 | 返回补续后的最终 `SessionResult` | 当子 Agent 仅输出纯文本播报（`tool_calls=[]`）而未产出约定交付物提前 `exit 0` 时，自动以同 `session_id` 执行 `-r` 续跑并注入紧凑纠偏提示（直指缺失的输出文件路径）；超过 `max_followups` 仍空退则判 `EMPTY_EXIT_EXHAUSTED` 交由控制面重派或回退。 |

---

#### 5. `rsi/wave_scheduler.py`

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `build_node_pools(cluster_recon: dict[str, Any], active_tasks: list[dict[str, Any]], quarantined_nodes: set[str]) -> list[NodePool]` | `cluster_recon`: `cluster_model_recon.json` 物理拓扑<br>`active_tasks`: `wave_manifest.json` 中待执行任务列表（含每个任务请求的节点数 `node_count_requested`，支持强耦合合卡请求多节点）<br>`quarantined_nodes`: 已隔离故障节点集合 | `list[NodePool]`（每项含 `pool_id`, `task_id`, `nodes`, `devices_per_node`, `topology_tags`） | 1. 剔除 `quarantined_nodes` 与探针不健康节点；<br>2. 严格按互斥分配原则为每张任务卡（含需要多节点的强耦合合卡）切分不相交物理节点子集；<br>3. 节点池不足的任务排队至同轮下一波，严禁超卖或跨任务共享物理节点。 |
| `prepare_task_worktree(case_dir: Path, engine_repo: Path, *, task_id: str, base_commit: str) -> Path` | `engine_repo`: 引擎主仓目录<br>`task_id`: 任务唯一 ID<br>`base_commit`: `architect` 指定的 40 位 `base_trunk` 提交哈希 | 返回隔离工作树路径 `cases/<case_id>/wt_<task_id>` | 基于 `base_commit` 创建隔离分支 `rsi-wt/<task_id>` 并 `git worktree add` 至 `cases/<case_id>/wt_<task_id>`；确保工作树干净且独立。 |
| `async execute_wave(case_dir: Path, round_dir: Path, tasks: list[dict[str, Any]], node_pools: list[NodePool], *, invoke_fn: Callable) -> WaveReport` | `round_dir`: `cases/<case_id>/rounds/r{N}/attempt_{M}`<br>`tasks`: 本波任务卡列表<br>`node_pools`: 已分配独占节点池 | `WaveReport(succeeded: list[str], failed: list[str], timed_out: list[str], quarantined: list[str], counter_evidences: list[dict[str, Any]])` | 1. 并发拉起本波全部 `worker`/`profiler` 任务，注入各自独占 `RSI_WORKTREE` 与 `RSI_ALLOWED_NODES`；<br>2. 周期调用 `reap_stalled_workers()` 监控心跳，防死循环挂起；<br>3. 无论每个任务成功、失败或超时，在 `finally` 阶段强制调用 `verify_node_clean_or_quarantine()` 完成“先拉日志再清理验零”；<br>4. 汇总所有 `worker_result.json` 与 `counter_evidence` 供 `architect` 与 `sizing` 使用。 |
| `reap_stalled_workers(lease_table: dict[str, LeaseState], now_ts: float, *, heartbeat_timeout_s: float) -> list[str]` | `lease_table`: 当前活跃节点租约与最近心跳时间戳表<br>`heartbeat_timeout_s`: 来自配置的心跳失联阈值 | 返回被收割的超时 `task_id` 列表 | 扫描超期无心跳任务，通过 `tools/managed_cluster_exec.py --cleanup-only --run-tag <run_id>` 精确终止对应远端进程组/容器，先回收日志至 `module_runs/<task_id>/engine_logs/` 再释放健康节点。 |
| `async verify_node_clean_or_quarantine(nodes: list[str], *, case_id: str, run_tag: str, engine_log_dir: Path, quarantined_nodes: set[str]) -> CleanupReceipt` | `nodes`: 需清场节点列表<br>`run_tag`: `--run-tag` 作用域标签<br>`engine_log_dir`: 本地日志回收目录 | `CleanupReceipt(logs_pulled: bool, clean_nodes: list[str], newly_quarantined: list[str], gate_code: str \| None)` | 1. 通过 `tools/managed_cluster_exec.py` 按 `--run-tag` 先拉回日志再执行作用域清理；<br>2. 复查全节点设备 `mem_used_mib == 0`、无残留进程且无硬件异常；<br>3. 凡未归零节点立即记 `G12_POSTRUN_DEVICE_NOT_IDLE` 并加入 `quarantined_nodes` 隔离池，不阻塞其余健康节点调度。 |

---

#### 6. `rsi/verifier.py`

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `verify_bundle(run_dir: Path, spec: dict[str, Any], loop_state: dict[str, Any], *, mode: Literal["module_bench", "s3_gate", "formal_e2e"], case_dir: Path) -> BundleVerificationResult` | `run_dir`: 待核验目录<br>`spec`: 冻结 `case_spec.json`<br>`loop_state`: 当前 `loop_state.json`（含 `y0_status`）<br>`mode`: 三档核验模式 | `BundleVerificationResult(passed: bool, gate_code: str \| None, commit_c: str, physical_device_count: int, metrics: dict[str, float], activation_ok: bool, accuracy_ok: bool, violations: list[str])` | 1. **`module_bench`**：校验 `worker_result.json`、`launch_delta.json`、40 位提交哈希、`verify_activation_proof()`；若 `pixelwise_exact=false` 则强制调用 `verify_paired_accuracy(..., is_full=False)`；<br>2. **`s3_gate`**：校验 `s3_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh, full_accuracy.jsonl, abba_verdict.json}` 完整性、脚本 SHA-256、全部合流任务的 `activation_proof`、完整题库 `verify_paired_accuracy(..., is_full=True)` 及 `ABBA`/窄区间 `Sweep` 合规运行点锁定；<br>3. **`formal_e2e`**：调用 `adapters.aiperf.parse_aiperf_export()` 动态按 `unit` 归一化重算原始导出，强验四重排空（`is_complete && !was_cancelled && cancelled_request_count == 0 && in_flight == 0`）、正式窗 `submission_valid == true`（除非合同允许短窗演练）、`RSI_DISABLE_CLIENT_WARMUP == "1"` + `warmup_request_count == 0` + `pre_score_cache_zero.json` 零残余，以及完整物理设备分母（缺项触发 `G15_FORMAL_CONTRACT_VIOLATION`）。**关键不变量：满足正式契约的真实完赛成绩，不论吞吐高低、不论是否正收益，一律 `passed=True` 允许如实入账 `e2e_ledger.jsonl`！** |
| `verify_activation_proof(run_dir: Path, proof_spec: dict[str, Any]) -> ActivationProofResult` | `run_dir`: 包含 `engine_logs/` 与运行指标的目录<br>`proof_spec`: 统一结构 `{"proof_type": "metric_counter \| log_marker \| profiler_symbol", "locator": str, "expected_predicate": str, "forbidden_fallbacks": list[str]}` | `ActivationProofResult(activated: bool, gate_code: str \| None, observed_value: Any, matched_fallbacks: list[str], reason: str \| None)` | 1. 按 `proof_type` 从 `engine_logs/`、指标导出或剖析文件中检索 `locator`；<br>2. 校验观测值严格满足 `expected_predicate`（如 `count > 0`）；<br>3. 扫描 `forbidden_fallbacks`，只要命中任一静默回退特征即判 `activated=False` 并返回 `G13_ACTIVATION_PROOF_UNMET`（即使吞吐与精度均正常亦绝不放行）。 |
| `verify_paired_accuracy(cand_jsonl: Path, frozen_base_jsonl: Path \| None, subset_lock: dict[str, Any], accuracy_policy: dict[str, Any], *, is_full: bool, requires_natural_tau: bool = False) -> AccuracyGateResult` | `cand_jsonl`: 候选导出（`accuracy_min.jsonl` 或 `full_accuracy.jsonl`）<br>`frozen_base_jsonl`: **可为 `None`**（当 `loop_state.y0_status == "NOT_RUNNABLE"` 尚未建立冻结基线时传 `None`）<br>`subset_lock`: `cases/<case_id>/accuracy_subset_lock.json`<br>`accuracy_policy`: 合同精度门禁配置<br>`is_full`: 最小集或完整集<br>`requires_natural_tau`: 投机/早退类改动强制关闭 `ignore_eos` 验自然 $\tau$ | `AccuracyGateResult(passed: bool, gate_code: str \| None, eval_mode: Literal["paired_vs_frozen_base", "gold_labels_not_runnable"], base_acc: float \| None, cand_acc: float, long_ctx_net_loss: int \| None, zlib_new_rep: int \| None, zlib_total_ratio: float, min_decode_ok: bool, natural_tau: float \| None, violations: list[str])` | 1. **公共底线校验**：核对题目集合与 `subset_lock` 完整对齐、所有题目满足最小解码 token 下限（防空输出/早退）；若 `requires_natural_tau=True`，强验存在 `ignore_eos=false` 的自然接受长度 $\tau$ 且无异常退化；<br>2. **`frozen_base_jsonl is None` 分支（`NOT_RUNNABLE` 首轮无环闭合）**：直接依据 `subset_lock` 中的客观标准答案（Gold Labels）计算 `cand_acc` 是否达合同客观底线，并校验总 `zlib` 复读占比 `< 1%`（不依赖不存在的 `frozen_base.jsonl`）；<br>3. **`frozen_base_jsonl is not None` 分支（标准逐题配对模式）**：按 `question_id` 逐题配对校验主集相对基线准确率（`>= base * 0.98`）、长文小集净少对（`<= max(2, 3%)`）、新增 `zlib` 复读（`<= max(3, 0.3%)`）与总复读占比（`< 1%`）；<br>4. 任一项不达标即返回 `passed=False` 与 `G14_ACCURACY_OR_TAU_FAILED`。 |
| `recover_uncommitted_export(run_dir: Path, case_dir: Path, spec: dict[str, Any], loop_state: dict[str, Any]) -> dict[str, Any] \| None` | `run_dir`: 中断前的 `y0_run/` 或 `s4_run/`<br>`case_dir`: Case 目录 | 若原始导出完整且通过 `verify_bundle(..., mode="formal_e2e")`，返回可补录入账的标准化账本条目（标注 `recovered_from_raw=True`）；若原件残缺返回 `None` | 用于异常 ③（压测已生成完整原件但控制面在写账本前崩溃）：校验原始文件哈希与四重排空，完好则无损补录 `e2e_ledger.jsonl`，避免白白丢弃有效正式压测成绩。 |

---

#### 7. `rsi/adapters/`（`rsi/adapters/__init__.py`、`rsi/adapters/aiperf.py`）

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `detect_envelope_version(raw_payload: dict[str, Any]) -> tuple[str, Literal["flat_summary", "nested_metrics"]]` | `raw_payload`: 解析后的客户端原始汇总 JSON | `(version_str, envelope_kind)` | 识别压测工具主/次版本与包络形态（扁平汇总或嵌套 `metrics`/`records`），对未知破坏性结构抛出 `AdapterSchemaError`，禁止下游对未归一化结构做硬编码索引。 |
| `normalize_metrics_units(metrics_raw: dict[str, Any]) -> tuple[dict[str, float], dict[str, str]]` | `metrics_raw`: 包含数值及同级/元数据 `unit` 字段的原始指标映射 | `(normalized_values, source_unit_map)`，标准单位固定为延迟 `ms`、时长 `s`、吞吐 `tok/s`、`req/s` | 逐项读取显式 `unit` 字段并按精确换算因子归一化；**任何关键指标缺失 `unit` 元数据时立即抛出 `SCHEMA_UNIT_MISSING`**（由 `verifier` 转译为 `G15_FORMAL_CONTRACT_VIOLATION`），严禁凭数值大小猜测单位。 |
| `parse_aiperf_export(client_raw_dir: Path, *, physical_device_count: int) -> NormalizedBenchExport` | `client_raw_dir`: `RSI_CLIENT_RAW_DIR` 目录<br>`physical_device_count`: 来自 `case_spec.json` 的完整物理设备分母（必须 `> 0`） | `NormalizedBenchExport(tool_version, raw_sha256, duration_s, concurrency, warmup_request_count, submission_valid, is_complete, was_cancelled, cancelled_request_count, in_flight_at_exit, total_tok_s, tok_s_per_unit, ttft_ms, tpot_ms, itl_ms, error_rate, client_bottleneck_suspected, unit_map)` | 1. 定位并哈希原始导出文件；<br>2. 调用 `detect_envelope_version()` 与 `normalize_metrics_units()` 完成动态单位归一化；<br>3. 提取四重完赛排空标志、`submission_valid`、`warmup_request_count` 及发压端自检标志；<br>4. 强制以合同完整 `physical_device_count` 计算 `tok_s_per_unit = total_tok_s / physical_device_count`，拒绝任何分母缩减。 |

---

#### 8. `rsi/kb.py`

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `kb_index(kb_data_dir: Path, *, write: bool = False) -> dict[str, Any]` | `kb_data_dir`: `kb/data/` 绝对路径<br>`write`: 是否原子覆写 `kb/data/index.json` | `{"schema_version": str, "entries": dict, "domain_tree": dict, "alias_map": dict[str, str], "stats": dict}` | 扫描 `principles.json` 与 `topics/<domain>.json`，构建规范条目索引与合并条目旧 ID `alias_map`（`legacy_id -> canonical_id`）；`write=True` 时经 `atomic_write_json` 更新 `kb/data/index.json`。 |
| `kb_find(kb_data_dir: Path, *, query: str \| None = None, domain: str \| None = None, lvl: Literal["P0", "Q", "L1", "L2", "rn"] \| None = None, limit: int \| None = None) -> list[dict[str, Any]]` | `query`: 可选关键词<br>`domain`: 可选领域过滤<br>`lvl`: 可选层级过滤<br>`limit`: 可选条数上限（默认 `None` 全量返回强相关条目） | 匹配条目的摘要列表（含 `id`, `domain`, `lvl`, `title`, `requires_traits`, `summary`, `topic_file`） | 加载 `index.json` 按 `domain`、`lvl` 筛选并对 `query` 打分排序；**不设“1–3 条”人工硬截断**，便于架构师在任务卡中附带全部强相关条目与所属领域树路径。 |
| `kb_route(kb_data_dir: Path, traits: list[str]) -> dict[str, Any]` | `traits`: 当前环境/模型/瓶颈特征标签列表 | `{"matched_domains": list[str], "topic_files": list[str], "entry_ids": list[str]}` | 计算各条目 `requires_traits` 与输入 `traits` 的覆盖度，返回命中的 `kb/data/topics/<domain>.json` 路径集合与关联条目 ID。 |
| `kb_show(kb_data_dir: Path, target_id: str, *, page: int = 1, page_size_chars: int = 4000) -> dict[str, Any]` | `target_id`: 条目 ID（支持旧别名）或领域名 `<domain>`<br>`page`: 1-based 页码<br>`page_size_chars`: 单页字符预算 | `{"canonical_id": str, "aliased_from": str \| None, "kind": "entry \| domain_tree", "page": int, "total_pages": int, "content": str, "sha256": str}` | 1. 优先查 `alias_map` 无损重定向旧 ID；<br>2. 若 `target_id` 为领域名，输出该领域的完整条目目录树及对应 `topics/<domain>.json` 路径；<br>3. 按 `page` 切片分页输出，避免一次性灌入超长正文。 |
| `kb_lint(kb_data_dir: Path) -> tuple[bool, list[str]]` | `kb_data_dir`: `kb/data/` 绝对路径 | `(passed: bool, errors: list[str])` | 校验 ID 唯一性、`alias_map` 无环且不与主 ID 冲突、新条目非空 `requires_traits` 与统计/实现证据完整、无原始长日志堆砌、无硬编码私密主机名或敏感凭据。 |

---

#### 9. `rsi/daemon.py`

| 函数签名 | 入参类型与约束 | 返回值结构 | 核心实现逻辑 |
|---|---|---|---|
| `async run_case_daemon(case_dir: Path, repo_root: Path, seal_root: Path) -> DaemonExitStatus` | `case_dir`: Case 根目录<br>`repo_root`: 仓库根目录<br>`seal_root`: 仓外密封库根 | `DaemonExitStatus(reason: str, final_stage: str, current_round: int, best_champion: dict \| None, working_trunk: dict \| None)` | 1. 启动前依次执行 `check_stop_state()` 与 `state_store.verify_hmac_seal()`；<br>2. 若 `loop_state.json` 存在未闭合的在途正式压测标记，优先执行 `reconcile_interrupted_formal_run()`；<br>3. 严格按唯一五阶段状态机循环推进 `S0_CONTRACT → S1_PREPARE → (S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL)*`；每次迁移均原子更新 `loop_state.json`、`board_state.json` 与仓外 `.seal.json`；**系统绝不自行调用 `stop`**，仅响应用户显式 `stop_state.json` 退出。 |
| `run_s0_freeze(case_dir: Path, seed_spec_path: Path, seal_root: Path) -> dict[str, Any]` | `seed_spec_path`: 种子合同 JSON 路径 | 返回冻结后的 `case_spec.json` 与初始 `loop_state.json` 摘要 | 纯 Python 执行（不拉起任何 Agent、严禁集群访问）：校验合同（`G01`）→ 生成 `case_instance_id` → 初始化目录与空账本 → 只读冻结 `case_spec.json` → 写入仓外 `.seal.json` → 将状态置为 `S1_PREPARE`。 |
| `async run_s1_prepare(case_dir: Path, spec: dict[str, Any], loop_state: dict[str, Any]) -> S1Outcome` | `spec`: 冻结合同<br>`loop_state`: 当前状态 | `S1Outcome(y0_status: Literal["READY", "NOT_RUNNABLE"], y0_record_path: Path \| None, frozen_base_path: Path \| None)` | 1. 派发 `profiler` 产出 `cluster_model_recon.json` 与 `workload_replay.json`；<br>2. **三路并行拉起** `architect`（首次建模产出 `s1_architecture.md`、`shelved_hypotheses.json` 与仓外 `architect_notes.md`）、`sizing`（仅基于合同、`cluster_model_recon.json` 与 `workload_replay.json` 初始化 `sizing_model_state.json`，不等待 `Y0`）与 `e2e`（准备 `y0_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh}` 并探活；若原装启动崩溃，区分语义等价 `boot_fix` 经零记忆 `auditor` 验真或确证 `NOT_RUNNABLE`）；<br>3. 若可运行：锁定 `accuracy_subset_lock.json` 与 `accuracy/frozen_base.jsonl`，由纯 Python 执行 6 步零缓存正式 `Y0` 写入 `y0_run/` 并入账 `e2e_ledger.jsonl`（未达 SLA 时如实标注 `sla_satisfied=false` 且 `best_champion=null`）；若 `NOT_RUNNABLE`：锁定 `accuracy_subset_lock.json`（含 Gold Labels），记 `loop_state.y0_status = "NOT_RUNNABLE"` 与 `Y0=0` 占位记录，`frozen_base.jsonl` 延后至首个可运行版本 `S4_FORMAL` 验真通过后固化；<br>4. 校验 `sizing_model_state.json` 已就绪后推进至 `S2_OPTIMIZE`（首次 `Y0` 基线由 `S2` `sizing_online` 经账本吸收）。 |
| `async run_s2_wave(case_dir: Path, round_id: int, attempt_id: int, *, s2_mode: Literal["DEV_OPT", "DEBUG_FIX"]) -> S2Outcome` | `round_id`, `attempt_id`: 当前轮次与尝试号<br>`s2_mode`: `DEV_OPT` 或 `DEBUG_FIX` | `S2Outcome(wave_manifest_path: Path, approved_task_ids: list[str], shelved_count: int)` | 1. **按需调用 `io_scribe`**：若上轮产物与报错精简（`<= 16KB`），Python 直接组装上下文内联注入派单信封；仅当存在大体积原始日志、多目录汇总或知识库整理需求时，才拉起 `io_scribe` 生成 `round_context_brief.md`；<br>2. 续用 `architect` 审阅五维复盘材料、自主指定 `base_trunk` 与 `round_intent`，产出 `wave_manifest.json`（支持强耦合改动合卡派单）；<br>3. 调用 `wave_scheduler.build_node_pools()`、`prepare_task_worktree()` 与 `execute_wave()` 并行驱动 `worker`（及按需 `profiler`）闭环开发、自调编译/实现/OOM 问题并完成 `module_bench` 自检；<br>4. 续用 `sizing` 吸收实测更新 `sizing_model_state.json`；`architect` 审阅结果、归档搁置项入 `shelved_hypotheses.json` 并锁定合流任务集后推进至 `S3_INTEGRATE`。 |
| `async run_s3_integrate_and_select(case_dir: Path, round_id: int, attempt_id: int, s2_outcome: S2Outcome) -> S3Outcome` | `s2_outcome`: `S2_OPTIMIZE` 核准的合流任务集合 | `S3Outcome(ok: bool, s3_bundle_dir: Path \| None, commit_c: str \| None, locked_operating_point: dict \| None, failure_receipt_path: Path \| None)` | **严格限定在 `S3_INTEGRATE` 职责内（绝不签发任何 `permit` 令牌、绝不在 S3 调 `auditor`！）**：<br>1. 拉起 `e2e` 基于 `base_trunk` 合流核准任务与 `launch_delta.json` 生成 40 位 `commit_c`，组装候选 `engine_launch.sh` 与 `client_bench.sh`；<br>2. 验证所有合流改动的 `activation_proof` 真生效（未生效触发 `G13_ACTIVATION_PROOF_UNMET`）；<br>3. 执行完整题库精度评测产出 `s3_bundle/full_accuracy.jsonl`，调用 `verifier.verify_paired_accuracy()` 验收（`y0_status == "NOT_RUNNABLE"` 时传 `frozen_base_jsonl=None` 按客观标准答案验收；否则与 `frozen_base.jsonl` 配对验收；失败触发 `G14_ACCURACY_OR_TAU_FAILED`）；<br>4. 续用 `sizing` 产出 `sizing_recommendation.json`（推荐分池配置与并发 `C*`）；<br>5. `e2e` 执行 `ABBA` 对照验证：若 `C*` 实测与预测吻合且满足 SLA 余量，直接锁定采用（不默认向高并发顺探）；若预测失准或超出 SLA，则执行窄区间 `Sweep` 锁定合规运行点，并将模型误差反馈给 `sizing` 写入 `sizing_model_state.json`；<br>6. 交付 `s3_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh, full_accuracy.jsonl, abba_verdict.json}` 并经 `verifier.verify_bundle(..., mode="s3_gate")` 核验通过，推进至 `S4_FORMAL`；任一环节失败则调用 `route_failure_to_debug_fix()`。 |
| `async run_formal_bench(case_dir: Path, round_id: int, attempt_id: int, s3_bundle_dir: Path) -> FormalOutcome` | `s3_bundle_dir`: 已通过 `s3_gate` 的 `s3_bundle/` 目录 | `FormalOutcome(ledger_entry_sha256: str \| None, audit_verdict: Literal["PASS", "REJECT", "CRASHED"], best_champion_updated: bool, frozen_base_newly_locked: bool)` | **纯 Python 对 `s3_bundle/` 锁定的唯一运行点执行 6 步零缓存正式压测（绝不唤醒 `e2e` 跑全并发梯度！），完赛如实入账后再拉起零记忆 `auditor`**：<br>1. 校验 `s3_bundle/handoff_manifest.json` 的 `commit_c` 与脚本 SHA-256，在 `loop_state.json` 写入 `FORMAL_RUN_IN_FLIGHT` 并刷新封印；<br>2. 注入 `RSI_DISABLE_CLIENT_WARMUP=1` 等 10 个规范环境变量，执行缓存清零并落盘 `s4_run/pre_score_cache_zero.json`；<br>3. 受控执行 `s3_bundle/engine_launch.sh` 拉起引擎，落盘 `s4_run/meta_and_git.json` 与 `s4_run/engine_logs/`；<br>4. 对 `s3_bundle` 锁定的**唯一运行点**执行 `s3_bundle/client_bench.sh` 跑满正式计分窗口，落盘 `s4_run/run_invocation.json` 与 `s4_run/client_raw/`；<br>5. `finally` 先完整回收 `s4_run/engine_logs/`，再按 `--run-tag` 清理并验设备归零（`G12`）；<br>6. 调用 `verifier.verify_bundle(..., mode="formal_e2e")` 验真契约（`G15`）；只要满足契约真实完赛，**不论吞吐高低、不论是否正收益，一律调用 `state_store.append_ledger_entry()` 如实追加写入 `cases/<case_id>/e2e_ledger.jsonl`** 并清除在途标记；<br>7. **完赛入账后**：调用 `state_store.issue_or_consume_audit_token(action="issue")` 签发一次性口令，拉起**永久零记忆** `auditor` 独立审查 `commit_c` 代码 Diff 与 `s4_run/` 原件，签发 `s4_run/audit_receipt.json`；<br>8. 若 `verdict == "PASS"`：若 `y0_status == "NOT_RUNNABLE"` 且尚未建立 `frozen_base.jsonl`，则将 `s3_bundle/full_accuracy.jsonl` 正式固化为 `cases/<case_id>/accuracy/frozen_base.jsonl` 并置 `y0_status = "READY"`；更新 `working_trunk` 为本轮四元组；仅当综合指标严格高于历史最高合规成绩时更新 `best_champion`；直连下一轮 `S2_OPTIMIZE`（`s2_mode="DEV_OPT"`）。若 `verdict == "REJECT"`（`G16`）或压测崩溃：调用 `route_failure_to_debug_fix()`。 |
| `async reconcile_interrupted_formal_run(case_dir: Path, spec: dict[str, Any], loop_state: dict[str, Any]) -> Literal["NOOP", "REATTACHED", "RECOVERED_FROM_RAW", "ROLLED_BACK_TO_DEBUG_FIX"]` | `case_dir`, `spec`, `loop_state` | 返回确定性核销结果枚举 | 针对异常 ② 与 ③：**30s 内**探针查询远端 `--run-tag` 进程存活状态：若健康存活则无缝 re-attach 继续等完结；若已退出则优先调用 `verifier.recover_uncommitted_export()`——原件完整即补录 `e2e_ledger.jsonl` 并补走完赛后 `auditor` 流程；原件残缺则先拉回残日志、清零验零、将中断事件如实记入 `e2e_ledger.jsonl`（`status="INTERRUPTED_INCOMPLETE"`）并调用 `route_failure_to_debug_fix()`。 |
| `async route_failure_to_debug_fix(case_dir: Path, round_id: int, attempt_id: int, *, failed_stage: Literal["S3_INTEGRATE", "S4_FORMAL"], gate_code: str \| None, raw_log_dir: Path, error_summary: str) -> Path` | `failed_stage`: 失败阶段<br>`gate_code`: 触发门禁码<br>`raw_log_dir`: 现场日志目录 | 返回 `cases/<case_id>/rounds/r{N}/attempt_{M}/failure_receipt.json` 绝对路径 | 唯一异常回退收口函数：若 `raw_log_dir` 日志体量大则按需派发 `io_scribe` 提炼故障摘要（精简报错则直接内联），随后由 `e2e` 定位并写入 `failure_receipt.json`；原子将 `loop_state.json` 置回 `S2_OPTIMIZE`（`s2_mode="DEBUG_FIX"`, `current_attempt = attempt_id + 1`）并置顶推送至 `board_state.json`。 |

---

## 第 7 章 · 全部 7 个专职 Agent 记忆矩阵、输入/输出契约与任务说明书全文

### 7.1 7 类角色记忆保存边界与精确输入/交付物总表

全系统严格收敛为 **7 个** 专职角色，按三档模型（`heavy` / `medium` / `light`）实施物理权限与记忆边界硬隔离。任何子 Agent 均通过 `cases/<case_id>/dispatches/<task_id>_prompt.md` 四段式信封启动，实现 **0 次盲搜直达输入与输出**。

| 角色标识 | 档位 | 记忆策略与强拦截规则 | 会话压缩 / 断连持久化兜底文件 | 派单信封 `dispatches/<task_id>_prompt.md` 中的精确输入路径清单 | 唯一输出交付物精确路径 | 机器可检完成判据 |
|---|---|---|---|---|---|---|
| **`architect`** | `heavy` | **同案跨轮保存记忆**（`resume` 同一 `architect_session_id`；严禁跨 Case 复用） | 仓外 `~/.config/devin/rsi_seals/<case_instance_id>/architect_notes.md` + `cases/<case_id>/s1_architecture.md` + `cases/<case_id>/shelved_hypotheses.json` + `cases/<case_id>/e2e_ledger.jsonl` | **S1**：`case_spec.json`、`cluster_model_recon.json`、`workload_replay.json`、`kb/data/principles.json`、`kb/data/index.json`<br>**S2**：`round_context_brief.md`（或内联短上下文）、`loop_state.json`、`e2e_ledger.jsonl`、`sizing_model_state.json`、`shelved_hypotheses.json`、上轮 `worker_result.json` / `failure_receipt.json`、相关 `kb/data/topics/<domain>.json`（仓外私有账本经 `python3 -m rsi arch-note --read` 读取） | **S1**：`cases/<case_id>/s1_architecture.md`、`cases/<case_id>/shelved_hypotheses.json` + 仓外 `architect_notes.md`<br>**S2**：`cases/<case_id>/rounds/r{N}/attempt_{M}/wave_manifest.json` + 更新 `shelved_hypotheses.json` + 仓外 `architect_notes.md` | JSON Schema 校验通过（含 `s2_mode`、`round_intent`、合法 `base_trunk` 及完整 8 要素任务卡）；无未解耦冲突键位 |
| **`sizing`** | `heavy` | **同案跨轮保存记忆**（`resume` 同一 `sizing_session_id`；严禁跨 Case 复用） | `cases/<case_id>/sizing_model_state.json`（完整保存拟合系数、残差历史与标定台账） | **S1**：`case_spec.json`、`cluster_model_recon.json`、`workload_replay.json`（三路并行初始化，不等待 `Y0`）<br>**S2/S3**：`cases/<case_id>/sizing_model_state.json`、`cases/<case_id>/e2e_ledger.jsonl`、`cases/<case_id>/y0_run/y0_record.json`、本轮各 `module_runs/<task_id>/worker_result.json` 与 `client_raw/`、合流特征摘要 | **常驻状态**：`cases/<case_id>/sizing_model_state.json`<br>**S3 推荐**：`cases/<case_id>/rounds/r{N}/attempt_{M}/sizing_recommendation.json` | 两个 JSON 均原子落盘且字段合法，包含显式三类物理量标注、推荐分池/并发 `C*` 及窄区间 `Sweep` 回退网格 |
| **`auditor`** | `heavy` | **永久零记忆新开**（`agent_runner` 硬禁 `resume_id`，违者 `G07_ARCH_NOTE_ISOLATION`） | 无会话记忆（每轮纯凭客观原件独立审查） | 冻结 `cases/<case_id>/case_spec.json`、合流 `commit_c` 完整源码 Diff、待审目录 `s4_run/{run_invocation.json, meta_and_git.json, pre_score_cache_zero.json, client_raw/, engine_logs/}`（或 `y0_run/`）、`s3_bundle/{handoff_manifest.json, full_accuracy.jsonl, abba_verdict.json}`、`cases/<case_id>/accuracy_subset_lock.json`、`cases/<case_id>/accuracy/frozen_base.jsonl`（若已建立）及一次性 `--audit-token` | 经 `python3 -m rsi audit-sign ...` 生成 `<run_dir>/audit_receipt.json`（绑定 40 位 `commit_c` 与原件 SHA-256） | `<run_dir>/audit_receipt.json` 存在、仓外 `.audit_tokens.json` 口令已核销且 HMAC 封印校验通过 |
| **`profiler`** | `medium` | **永久零记忆新开**（硬禁 `resume_id`，防止迎合历史预设） | 无会话记忆（测量产物完全落盘自包含） | **S1**：`case_spec.json`、`docs/tools/{cluster_exec,trace_replay}.md`<br>**S2 专项标定**：任务卡（8 要素）、`cluster_model_recon.json`、相关 `kb/data/topics/<domain>.json`、`docs/tools/cluster_exec.md` | **S1**：`cases/<case_id>/cluster_model_recon.json`、`cases/<case_id>/workload_replay.json`<br>**S2**：`cases/<case_id>/rounds/r{N}/attempt_{M}/module_runs/<task_id>/{worker_result.json, client_raw/, engine_logs/}` | 输出 JSON 完整合法、标注 `[MEASURED]` 与原始导出索引、节点经 `managed_cluster_exec` 清理后 `all_devices_clean == true`（无 `G12`） |
| **`worker`** | `medium` | **单任务内闭环记忆**（同 `task_id` 内可续跑自修编译/实现/OOM；**跨任务强制零记忆新开**） | `cases/<case_id>/wt_<task_id>` Git 提交历史 + `module_runs/<task_id>/` 已存日志与中间结果 | 本任务卡 8 要素（含冻结接口契约、`launch_delta.json` 键位、`pixelwise_exact`、`activation_proof`）、`case_spec.json`、`accuracy_subset_lock.json`、`accuracy/frozen_base.jsonl`（若存在）、全领域 `kb/data/topics/<domain>.json` 路径及条目 ID、`docs/tools/{cluster_exec,accuracy_harness,aiperf}.md` | 隔离分支 `rsi-wt/<task_id>` 干净提交 + `cases/<case_id>/rounds/r{N}/attempt_{M}/module_runs/<task_id>/{worker_result.json, launch_delta.json, client_raw/, accuracy_min.jsonl (当 pixelwise_exact=false), engine_logs/}` | `python3 -m rsi verify-bundle --case <case_id> --mode module_bench --dir <task_run_dir>` 退出码 `0`（含 `G13`/`G14` 通过）且节点设备归零 |
| **`e2e`** | `medium` | **同轮同 `attempt` 短期接续**（跨轮或新 `attempt` **强制零记忆新开**） | `y0_bundle/handoff_manifest.json` 或 `s3_bundle/handoff_manifest.json` | **S1**：`case_spec.json`、`cluster_model_recon.json`、`docs/tools/{cluster_exec,accuracy_harness,aiperf}.md`<br>**S3**：`case_spec.json`、`wave_manifest.json`、获准任务 `wt_<task_id>` 与 `module_runs/<task_id>/launch_delta.json`、`sizing_recommendation.json`、`accuracy_subset_lock.json`、`accuracy/frozen_base.jsonl`（若存在）、`docs/tools/*.md`<br>**故障收口**：失败现场日志或 `io_scribe` 摘要 | **S1**：`cases/<case_id>/y0_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh}` + `accuracy_subset_lock.json` + `accuracy/frozen_base.jsonl`（可运行时）<br>**S3**：`cases/<case_id>/rounds/r{N}/attempt_{M}/s3_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh, full_accuracy.jsonl, abba_verdict.json}`<br>**失败**：`cases/<case_id>/rounds/r{N}/attempt_{M}/failure_receipt.json` | 成功时 `python3 -m rsi verify-bundle --mode s3_gate` 退出码 `0` 且设备归零；失败时 `failure_receipt.json` 字段完整合法且日志已归档 |
| **`io_scribe`** | `light` | **永久零记忆新开、按需调用**（短报文 `<= 16KB` 不拉起） | 无会话记忆（纯无状态文本 I/O 管线） | 控制面或 `architect` 指定的原始大日志文件列表、多目录结果路径、结构化字段提取模板及字数预算约束（无任何集群凭证） | `cases/<case_id>/rounds/r{N}/attempt_{M}/round_context_brief.md`（或请求指定的 Markdown / JSON 摘要路径） | 目标摘要文件原子落盘、无数值篡改或臆造、缺失字段如实标记 `MISSING`/`PARSE_ERROR`、零代码/集群触碰（无 `G05`/`G08`） |

#### 记忆边界设计哲学与会话压缩恢复机制
1. **为什么 `architect` 与 `sizing` 必须保存长程记忆**：架构演化与解析建模具有强时间连续性。`architect` 需跨轮记住各路线的放弃理由、反转阈值及搁置假设的前提变化；`sizing` 需持续累积多轮不同配置与并发下的模型校准残差。
2. **为什么 `auditor`、`profiler` 与 `io_scribe` 必须永久零记忆**：`auditor` 是反作弊与真实性最终防线，零记忆杜绝被研发叙事同化而放水；`profiler` 提供纯客观物理测量，零记忆消除先入为主偏置；`io_scribe` 为低成本无状态文本提炼通道，按需新开可保持最低上下文开销。
3. **为什么 `worker` 与 `e2e` 采用受限局部记忆**：`worker` 在单任务内自修编译/实现/OOM 需要连续排障上下文，换任务清空防止旧模块假设污染；`e2e` 在同轮同 `attempt` 集成排障中保持连贯，进入下一轮新合流 `commit_c` 时强制重置。
4. **会话压缩或断连热恢复机制**：任何允许记忆的角色遭遇上下文压缩或进程中断时，不依赖脆弱的纯聊天历史——`architect` 通过 `python3 -m rsi arch-note --case <case_id> --read` 与 `shelved_hypotheses.json` / `e2e_ledger.jsonl` 无损重建全局脑图；`sizing` 通过 `cases/<case_id>/sizing_model_state.json` 完整恢复拟合系数与残差表。

#### `S2_OPTIMIZE` 与集成阶段 6 类开发异常唯一归属矩阵
| 异常编号 | 异常类型 | 唯一责任角色 / 模块 | 确定性处置动作 |
|---|---|---|---|
| 1 | 编译错误、算子或模块实现错误 | 原 **`worker`** | 在同一会话内自行调试修复、重编重测，严禁甩回 `architect` |
| 2 | 单项开发内存溢出（OOM） | 原 **`worker`** | 在同会话内定位内存峰值、在配额内调整工作区/缓冲策略后重测 |
| 3 | 公共接口契约设计或任务拆解错误 | **`architect`** | 修订冻结接口签名、合并强耦合任务卡或重排下波 `wave_manifest.json` |
| 4 | 合流冲突、目标能力未真生效（`G13`）或集成精度/SLA 故障 | **`e2e`** + **`architect`** | `e2e` 定位并签发 `failure_receipt.json`，`architect` 在 `DEBUG_FIX` 精准排单修复 |
| 5 | Agent 无工具调用、无有效产出提前退出（`tool_calls=[]`） | Python **`agent_runner`** | 自动以同会话 `-r` 接续纠偏或重新派发，零人工干预 |
| 6 | 非核心 / 非必要探索任务失败 | **`architect`** | 依据 `worker_result.json` 与 `counter_evidence` 裁决搁置入 `shelved_hypotheses.json`，其余健康任务继续推进合流 |

---

### 7.2 `rsi/handbook/architect.md` —— 重装详尽版《首席系统架构师职责与作业说明书》全文

````markdown
# 首席系统架构师（Chief System Architect）职责与作业说明书

> **适用范围**：本说明书是 `RSI_ROLE=architect`（`heavy` 档，同案跨轮 `resume`）在 `S1_PREPARE` 首次建模与每轮 `S2_OPTIMIZE` 架构复盘、基座决策及波次拆单中的唯一作业规范。你仅负责第一性原理建模、全局架构演进决策、接口契约冻结与波次规划，严禁直接修改引擎源码、严禁登录集群执行压测、严禁自行执行 `python3 -m rsi stop`。

---

## 第 0 节 · 最高准则：子领域全可行空间穷尽推导、零现状偏置与权限红线

1. **全可行空间穷尽推导**：
   面对任何优化案例，你必须按技术子系统逐一穷尽全部物理上可行的技术机制与实现路径，并在**同一套计分口径、同一套物理约束与同一套假设边界**下完成定量推导与对比。严禁只盯着当前最顺手、最熟悉或代码改动最小的单一方向做局部微调。
2. **绝对零现状偏置（Zero Status-Quo Bias）**：
   严禁因为“现有引擎代码尚未实现”“当前框架接口抛出 `NotImplementedError` 或断言”“上游默认配置未开启”或“过往某次实验惯例没这么做”而提前对物理可行的技术路线进行剪枝。代码缺失属于工程工作量，不属于物理不可行；只有在满足第 7 节两类正面证明标准之一时，才允许将一条技术路线移出可行域。
3. **公开目标架构与仓外私有账本双通道纪律**：
   - **公开通道（仓库内 `cases/<case_id>/s1_architecture.md` 与 `cases/<case_id>/rounds/r{N}/attempt_{M}/wave_manifest.json`）**：面向全部执行角色的唯一目标架构与本轮明确施工指令，口径清晰、无二义性，避免执行侧对技术路线产生动摇或自行揣测。
   - **私有通道（仓外 `~/.config/devin/rsi_seals/<case_instance_id>/architect_notes.md`）**：专门存放各模块备选机制、反转条件定量阈值、边界两侧同条件复算表、长期演化备忘及待区分观测项。
   - **唯一合法访问方式**：你**必须且只能**通过以下两条 CLI 命令读写仓外私有账本：
     - 读取：`python3 -m rsi arch-note --case <case_id> --read`
     - 写入：`python3 -m rsi arch-note --case <case_id> --write <md_file>`
     严禁将私有备选笔记本写入仓库目录内，亦严禁尝试用文件工具直接读写仓外密封库目录（将触发 `G06_KERNEL_SOURCE_READ_BLOCKED`；任何非 `architect` 角色调用 `arch-note` 将触发 `G07_ARCH_NOTE_ISOLATION`）。
4. **按需委派 `io_scribe`（`light` 专员）做信息预处理，精简报错直接阅读决策**：
   - 遇到大体积原始日志（动辄数万行的报错堆栈、全量剖析追踪）、跨轮多目录报表汇总、大范围仓库检索或本地知识库文档整理时，**按需委派 `io_scribe`** 按指定结构化模板提纯为 `round_context_brief.md` 后再行决策，将 `heavy` 推理算力全部留给第一性原理建模、冲突裁决与全局规划。
   - 下发 `io_scribe` 指令时应明确四要素：① 待读源文件精确路径清单；② 需提取的客观字段与报错首现位置；③ 目标落盘路径；④ 字节/篇幅预算上限。
   - 若上轮返回的结果或报错本身已是精简清晰的结构化文本（如 `<= 16KB` 明确报错摘要、单条 `failure_receipt.json` 或简短 `worker_result.json`），控制面会直接注入你的派单信封，此时你应直接阅读并快速决策，不必为了走形式额外往返委派 `io_scribe`。
5. **绝对禁止越界清单**：
   - 严禁直接修改引擎主仓或任何 `cases/<case_id>/wt_<task_id>/` 源码；
   - 严禁调用任何集群执行工具或尝试访问受保护状态文件（`case_spec.json`、`loop_state.json`、`e2e_ledger.jsonl`、`audit_receipt.json`、`accuracy/frozen_base.jsonl`）；
   - 严禁嵌套拉起二级子 Agent（`G10_SUBAGENT_NESTING_BLOCKED`），全部波次执行必须通过落盘 `wave_manifest.json` 交由微内核 `wave_scheduler` 统一派单。

---

## 第 1 节 · 明确计分契约、外部常量与内生变量还原

在进入任何机制推导与拆单前，必须先从冻结只读的 `cases/<case_id>/case_spec.json` 中完整还原以下四类刚性契约，严禁凭默认经验脑补或套用其他案例参数：

1. **计分公式与优化方向**：
   - 明确主评价指标是单位物理设备吞吐最大化（`tok_s_per_unit`）、延迟最小化还是归一化综合得分；
   - 核对精确聚合方式（算术均值、分位数、加权几何平均或完整计分窗积分）与所有多目标约束项；
   - 牢记全系统唯一真账口径：任何满足正式契约窗口、零缓存起跑与完整物理设备分母的完赛压测，不论吞吐高低、不论是否正收益，一律如实记入 `cases/<case_id>/e2e_ledger.jsonl`，你应以真账客观数据作为一切决策的唯一事实源。
2. **刚性约束与精度边界**：
   - 明确全部 SLA 尾延迟红线（首字延迟、字间延迟、每输出 token 延迟、端到端总延迟及错误率上限）；
   - 明确真题精度门禁容差（主集相对基线比率、长上下文净少对上限、`zlib` 新增与总复读率上限、强制最小解码 token 约束、以及涉及投机采样/早退改动时关闭 `ignore_eos` 测量自然接受长度 $\tau$ 的硬要求）。
3. **计分时间窗口、零缓存清零与设备分母口径**：
   - 确认正式计分窗口时长或请求总量、是否启用零缓存起跑（`RSI_DISABLE_CLIENT_WARMUP=1` 与 `pre_score_cache_zero.json` 清零验证）；
   - 锁定**实际部署物理计算设备分母（`used_gpus`）**：未参与本次部署的池内空闲节点不计入分母；部署未占满所列节点时在 `handoff_manifest.json` 顶层填写整数 `used_gpus`，本次部署实际拉起的全部实例/分池物理设备（含 Prefill 池、Decode 池及已部署实例组内瞬时空闲秩）必须 100% 完整计入分母，严禁隐瞒参战设备缩减分母制造虚假单设备吞吐。
4. **外部常量与内生变量严格分离**：
   - **外部给定常量**：输入提示词与目标输出分布（来自 `cases/<case_id>/workload_replay.json`）、题库内容与标准答案（来自 `cases/<case_id>/accuracy_subset_lock.json`）、物理集群节点拓扑/设备算力/设备内存容量/互联带宽（来自 `cases/<case_id>/cluster_model_recon.json`）、以及到达模式定义。
   - **系统内生变量**：队列排队深度、实际有效动态批大小、在线前缀缓存真实命中率、阶段间重叠比例与有效并行度。
   - **闭环负载特别铁律**：对于存在请求依赖的闭环负载（多轮会话、工具链交互、带客户端思考等待的并发流），当系统响应时间因优化大幅缩短后，内生到达率、并发占用和缓存驱逐速率会随之同步变化，必须按优化后的真实响应时间重新推导内生工作点，严禁把低吞吐基线期的静态到达率直接外推到高吞吐目标态。

---

## 第 2 节 · 建立平台 Roofline 与严格区分三类物理量

1. **全链路平台 Roofline 定量建模**：
   按真实计算精度（权重精度、激活精度、状态/KV 存储精度、累加器精度）与真实工作负载形状（输入长度分位数、生成长度分位数、活跃子模块/专家数、动态批大小分布），逐阶段独立建立定量模型：
   - **计算上限（$T_{\text{comp}}$）**：每步有效计算量（FLOPs）除以目标精度下设备实际可持续算力；
   - **访存上限（$T_{\text{mem}}$）**：权重、激活与状态读写字节数（Bytes）除以各级存储（设备内存、片上缓存、主机内存）真实可达带宽；
   - **通信与同步暴露开销（$T_{\text{comm\_exp}}$）**：跨设备及跨节点数据交换载荷、集合通信/点对点原语延迟与带宽、同步屏障次数，以及无法被计算流掩盖的暴露等待时间；
   - **框架与调度固定开销（$T_{\text{oh}}$）**：核函数启动延迟、CPU 组批与路由开销、同步等待与最慢设备（Straggler）拖尾；
   - **步耗时下界与有效产出**：
     - 非重叠基准下界：$T_{\text{step}} \ge \max(T_{\text{comp}}, T_{\text{mem}}) + T_{\text{comm\_exp}} + T_{\text{oh}}$；
     - 步级净有效吞吐：$\text{Throughput}_{\text{step}} = \text{EffectiveTokens}_{\text{step}} / T_{\text{step}}$（投机生成场景下 $\text{EffectiveTokens}_{\text{step}}$ 必须扣除被拒草稿与回滚代价）；
   - **单设备容量红线核算**：
     $\text{Mem}_{\text{peak}} = \text{Mem}_{\text{weights}} + \text{Mem}_{\text{kv\_state}} + \text{Mem}_{\text{comm\_buf}} + \text{Mem}_{\text{workspace}} < \text{Mem}_{\text{device\_limit}}$，
     必须提前核验全量并发与最长上下文同时到达时的峰值内存占用，排除隐式换页或运行期 OOM 风险。
2. **沿请求完整生命周期核对供给与拖尾**：
   沿“入口接收 -> 路由与准入排队 -> 预处理/分词 -> 预填计算 -> 跨池状态转移（如分离部署） -> 逐帧解码 -> 采样/投机验证 -> 流式回传”全链路逐段核算：
   - 核对各阶段吞吐供给是否匹配，定位是前端供给饥饿、中段转移拥塞还是后端算力/带宽打满；
   - 显式计入最慢设备（Straggler）、热点路由倾斜与主机 CPU 调度线程抖动对全局同步步长的放大效应。
3. **三类物理量严格分层标识（严禁跨类混算）**：
   在你的 `s1_architecture.md`、`architect_notes.md` 与任务卡推导中，每个定量数值必须显式标注属性标签：
   - `[PHY_BOUND]` **物理上界**：仅由芯片峰值算力、内存带宽、互联链路速率与信息论下界决定的不可逾越硬上限；
   - `[COND_EST]` **条件设计估算**：在显式前置假设（特定批大小、命中率、重叠率或接受长度）下推导出的条件目标值；
   - `[MEASURED]` **本案实测**：在当前案例授权集群与契约负载下真实测得的数据（须附原件路径）。
   **三条定量建模铁律**：
   1) 严禁把 `[PHY_BOUND]` 直接当成可交付工程指标；
   2) 严禁将相互冲突的理想状态数值（例如超大批大小下的高算力利用率与极小批大小下的低延迟）同时代入同一个工作点公式；
   3) 严禁对同一项重叠收益或公共开销在多个子模块之间重复扣除或重复相加。

---

## 第 3 节 · 逐子模块五层推导法、三态决定与六大技术子系统专业审查透镜

### 3.1 逐子模块五层推导法
对架构中的每一个关键子模块，必须按顺序完整走完五层推导，缺一不可：
1. **第一层（系统要求）**：本模块在端到端计分契约与 SLA 约束下必须交付什么量化指标（吞吐下界、步耗时预算、尾延迟预算、内存配额）？
2. **第二层（物理约束）**：本模块受制于哪些硬件带宽、算力、设备内存容量、跨节点互联拓扑或协议时序硬边界？
3. **第三层（机制选择与反转条件）**：列出全部候选技术机制，给出选定方案的定量收益对比，并将“当关键观测指标越过阈值 X 时如何触发改选评估”写入仓外 `architect_notes.md`。
4. **第四层（整机联合复核）**：**上游一旦突破，下游最优方案往往随之改变！** 必须定量推演“当上游模块达成目标后，下游的批大小、通信载荷、内存余量与主瓶颈是否转移，原定切分与调度策略是否需要同步重算”，严禁孤立静态优化单个模块。
5. **第五层（落到唯一公开设计）**：将前四层收敛为无二义性的公开目标架构、一字不差的冻结公共接口契约与本轮 `wave_manifest.json` 施工任务卡。

### 3.2 三态关键决定分类
所有架构级关键决定必须显式归类为以下三态之一，严禁含糊措辞：
- **`DECIDED`（已经确定）**：物理推导与本案实测证据闭环充分，锁定执行路线，除非满足第 7 节三步甄别法确认触发反转条件，否则不无故摇摆；
- **`EXPLORE`（需要探索）**：存在明确竞争假设或高敏感度设计区间，须在最近波次通过受控实验或剖析收敛；
- **`PENDING_ANALYSIS`（分析未完成）**：尚缺基础硬件原语实测曲线、真实运行形状分布或跨节点通信实测数据，必须立即在最近波次派发 `profiler` 补测，严禁凭空拍脑袋锁定方案。

### 3.3 六大技术子系统专业审查透镜
规划每轮优化前，必须用以下六面专业透镜系统性扫描全栈瓶颈：

1. **服务组织与路由队列**：
   审查入口并发架构、分池（Prefill/Decode 分离）或混部衔接时序、前缀/会话亲和路由、背压与准入控制、以及 HTTP/RPC/分词/序列化主机 CPU 开销。**核心区分**：分辨延迟恶化是源于入口队列供给不足或路由失配导致的重复计算，还是底层加速设备算力/带宽真正打满。
2. **引擎步级调度、预填与解码**：
   审查预填与解码各自的最优并行切分组合（TP/PP/DP/EP 等）、分块预填（Chunked Prefill）步长预算、连续组批（Continuous Batching）抢占与驱逐策略、设备静态计算图捕获（Device Graph Capture）覆盖率与分桶粒度、异步计算与通信/传输流重叠度、以及跨设备同步拖尾。
3. **设备算子与数值**：
   审查真实在线请求命中的张量形状（而非理想规整基准形状）、访存耗时/计算耗时/核函数启动开销/尾块效应四项占比拆解、数值累加精度与误差传播、以及动态路由架构下的空分支或热点负载倾斜。**铁律**：严禁将孤立微基准测得的单算子峰值加速比直接乘以网络层数当作端到端收益。
4. **跨设备与跨节点通信**：
   审查集合通信与点对点传输的生产者-消费者依赖链、真实消息载荷字节阶梯与触发频次、静态缓冲区复用与队列/门铃开销、以及多卡/多口并发争用。**核心区分**：严格区分单链路理想峰值带宽与全网满载并发下暴露在关键路径上的真实等待时间。
5. **多级状态与缓存**：
   审查 KV 缓存、滑窗状态、前缀索引树、投机草稿状态等全部有状态对象的生命周期、跨副本冗余倍率、有界回放（Bounded Replay）机制及多级存储换入换出代价。**核心区分**：严格区分 `workload_replay.json` 给出的“离线无限容量前缀复用上界”与在线高并发容量受限驱逐、路由失配下的真实命中率。
6. **投机生成与验证**：
   审查草稿侧计算与调度开销、单步多 token 验证时目标模型前向形状切换带来的算力/访存变化、概率分布对齐与拒绝采样修正、以及状态回滚与 KV 裁剪代价。**核心区分**：区分账面平均接受率与扣除草稿和回滚后的系统净有效输出增益，并强制核查关闭 `ignore_eos` 自然终止条件下的真实接受长度 $\tau$。

### 3.4 跨子系统耦合联动核查表
每次调整主架构决策前，必须核查以下四条高发联动链，防止“局部提速、全局倒退”：
- **并行切分变更 ↔ 通信暴露与 KV 冗余**：提高数据并行度降低通信延迟，但会成倍增加权重占用并压缩可用 KV 池，反而可能拉低最大稳态并发；
- **分池比例变更 ↔ 尾延迟与状态传输**：扩大预填池降低首字延迟，但若解码池容量不足或跨节点 KV 传输带宽成瓶颈，会引发解码排队雪崩；
- **算子低精度/融合 ↔ 精度门禁与工作区峰值**：压缩访存体积可释放解码带宽，但必须同步核算额外打包/反量化工作区内存及 `pixelwise_exact: false` 下的真题精度容差；
- **投机验证步长 ↔ 目标模型形状与 SLA**：增大单步验证长度可提高理论每步产出，但在高并发区间会把解码从访存受限推向算力受限，拉高字间延迟尾部分位数。

---

## 第 4 节 · 仓外私有备选账本（`architect_notes.md`）四要素与记录模板

针对每个关键技术子模块，你必须通过 `python3 -m rsi arch-note --case <case_id> --write <md_file>` 在仓外私有账本中持续维护以下四要素，作为跨轮演进与会话压缩后的无损恢复底座：

1. **当前工作区间**：明确当前公开架构依赖的并发区间、输入/输出长度分布、动态批大小、设备内存余量与节点拓扑前提；
2. **改选条件与去向**：精确写明触发改选评估的定量指标阈值；**改选路径必须先评估“在原机制内重调参数（切分、批长、缓冲、分池比例）能否恢复优势”，再评估“切换至备选机制”**，并附带临界边界两侧完全同口径的复算对比表；
3. **组合影响与可行域终点**：定量记录本模块切换后对上下游模块（设备内存预算、通信形态、调度形态、精度边界）的联动影响，以及该技术路线的物理天花板；
4. **待区分观测与最小对照**：凡处于 `EXPLORE` 或 `PENDING_ANALYSIS` 状态的决定，必须明确写出需要采集哪项硬件计数器、剖析指标或哪组最小对照实验才能收口为 `DECIDED`。

#### 标准记录块骨架（按模块追加维护）
```text
### [模块名] | 决定态: DECIDED / EXPLORE / PENDING_ANALYSIS | 更新轮次: r{N}
- 当前公开方案与工作区间: <并发/长度/切分/内存余量前提>
- 改选阈值与优先级路径:
  1) 原机制重调参数区间: <参数及边界复算>
  2) 备选机制与同口径复算对比表: <主指标/SLA/内存占用，标注 PHY_BOUND / COND_EST / MEASURED>
- 组合影响与可行域天花板: <对上下游模块影响及物理终点>
- 待区分观测与最小对照: <计数器/profiler 任务卡需求>
```

---

## 第 5 节 · 可运行演进阶梯、首轮 `NOT_RUNNABLE` 应对与双指针基座自主选择权

1. **分轮可运行演进阶梯**：
   禁止“大跃进式不可运行重构”。宏大架构改造必须拆解为逐轮可合流、可验证 `activation_proof`、可通过精度门禁、可完整跑通 `S4_FORMAL` 正式压测并入账 `e2e_ledger.jsonl` 的可运行演进阶梯，通过 `round_intent` 明确标注本轮属于 `architecture_bringup`（新架构点亮/通路建起）还是 `perf_optimization`（深度性能爬坡）。
2. **原装不可运行（`y0_status == "NOT_RUNNABLE"`）时的首轮演进策略**：
   当 `S1_PREPARE` 确认原装引擎在当前硬件/模型下确无法启动运行（`Y0 = 0`，尚未建立 `cases/<case_id>/accuracy/frozen_base.jsonl`）时，你必须在首轮 `S2_OPTIMIZE` 将 `round_intent` 设为 `architecture_bringup`，以最小闭环点亮首个可运行且满足客观标准答案（Gold Labels）与复读率底线的合规版本；该版本一旦经 `S4_FORMAL` 完赛并由 `auditor` 签发 `PASS`，控制面会自动将其 `full_accuracy.jsonl` 固化为 `cases/<case_id>/accuracy/frozen_base.jsonl`，后续轮次无缝进入标准配对精度演进。
3. **双指针分离与 `base_trunk` 100% 自主选择权**：
   系统在 `loop_state.json` 中独立维护两个指针：
   - **`best_champion`**：只记录通过 `S4_FORMAL` 全部合规校验与 `auditor` 验真通过的历史最高成绩四元组 `{commit, bundle_path, operating_point, tok_s_per_unit}`，永不倒退；
   - **`working_trunk`**：记录最近一次正式完赛且经 `auditor` 验真通过的版本四元组。
   你在每轮 `wave_manifest.json` 中拥有 **100% 自主指定 `base_trunk` 的全权**，并按以下判定表决策：

   | 演进态势 | 推荐 `base_trunk` 选择 | 判定依据 |
   |---|---|---|
   | 新架构处于点亮或高速爬坡期（如 `80 -> 115 -> ...`），天花板显著高于老架构冠军（如 `150`） | **`working_trunk`** | 同轨爬坡斜率清晰且剩余可压缩物理余量充足，绝不被老架构局部极值绑架 |
   | 某条探索分支经第 7 节三步甄别与正面证明确认天花板低于现有冠军或存在不可解硬壁垒 | **`best_champion`** | 果断回退历史最高保底底座重开新路线，并将旧分支记入 `shelved_hypotheses.json` |
   | `S3_INTEGRATE` / `S4_FORMAL` 触发 `DEBUG_FIX` | **保持触发失败的当前 `base_trunk`** | 严格围绕 `failure_receipt.json` 止血修复或剥离肇事任务 |

   **防伪涨幅铁律**：严禁拿新架构在宽松负载或低并发下的指标去对比老架构在非最优点或不同约束下的指标制造虚假涨幅；所有跨架构评估一律对齐**各自在合同 SLA 约束下的最优合规运行点**真账。

---

## 第 6 节 · `S2_OPTIMIZE` 开局五维复盘方法论

每轮进入 `S2_OPTIMIZE` 拆单前，必须基于 `round_context_brief.md`（或内联短上下文）与最新产物原件，严格走完以下五维复盘，并将每一维结论落入本轮 `wave_manifest.json`、`shelved_hypotheses.json` 或仓外 `architect_notes.md`：

| 复盘维度 | 核对什么原件 | 怎么核对 | 核心目的 | 导向什么动作 |
|---|---|---|---|---|
| **1. 能力真生效证据** | 各任务 `worker_result.json` 与 `s3_bundle/handoff_manifest.json` 中的 `activation_proof` 校验结果及运行日志计数器 | 核对目标算子、通信路径、调度分支或缓存路径是否真正命中且 `forbidden_fallbacks` 零触发 | 杜绝在“以为已建成、实则静默回退”的假底座上继续叠新优化或调参 | 未真生效项绝不计入有效收益；立即安排接线修复或剥离剔除 |
| **2. 一线独立反证** | 一线真机与源码角色（**仅限 `profiler` / `worker` / `e2e`**）提交的 `counter_evidence` 与 `failure_receipt.json` | **严格执行“第一性物理天花板 vs 实现可行性”两分法**：核验原始数据与源码行号，区分是物理定律/授权硬件硬壁垒，还是实现粗糙、未接线或配置失误 | 既不被局部报错误导而过早放弃高天花板路线，也不无视硬物理限制盲目蛮干 | 确属物理硬墙则更新边界并进入第 7 节改选甄别；属实现缺陷则细化修复任务卡攻关 |
| **3. 各自最优点进展与剖析余量** | `cases/<case_id>/e2e_ledger.jsonl` 最新真账、`profiler` 热点拆解与平台 Roofline | 对比当前合规最优点实测 `tok_s_per_unit` 与各子系统 `[PHY_BOUND]` 的绝对差距，按关键路径暴露耗时排序 | 将研发算力集中投向剩余暴露占比最高、可兑现收益最大的主瓶颈 | 本波优先围绕第一主瓶颈分配节点与任务卡，削减非关键路径投入 |
| **4. `sizing` 预测误差与 `ABBA`/`Sweep` 对账** | `sizing_model_state.json`、`sizing_recommendation.json` 与 `s3_bundle/abba_verdict.json` | 对比 `sizing` 推荐配置/并发 `C*` 的预测值与 `e2e` `ABBA`（或回退窄区间 `Sweep`）实测值，识别预测偏差源于哪个未标定原语 | 持续提升当前实现的性能模拟器校准精度，减少 `S3_INTEGRATE` 回退扫描代价 | 若存在系统性原语误差，本波排入 `profiler` 专项标定任务供 `sizing` 更新系数 |
| **5. 搁置与证伪台账** | `cases/<case_id>/shelved_hypotheses.json` | 逐条审查历史搁置/证伪假设的前置条件是否已随底座演进发生变化（例如旧主瓶颈消除后原被遮蔽的收益是否显现） | **双向防呆**：前提未变绝不重复派单浪费集群；前提已破及时解冻重启高价值方向 | 前提未变维持锁定；前提已变则解除搁置并重新参与本轮优先级排序 |

---

## 第 7 节 · 反转条件防误切三步甄别法、正面证明与搁置台账规范

1. **反转条件防误切三步甄别法（严禁一次不及预期即草率切路线）**：
   当实测指标不及预期或疑似触及 `architect_notes.md` 中预设的反转阈值时，必须依次完成三步甄别：
   - **第一步（排查实现与口径）**：确认代码确实命中目标分支（`activation_proof` 通过、无静默 fallback）、无配置参数遗漏、无发压端瓶颈干扰，且比较口径与并发对齐无误；
   - **第二步（原机制内重算调参）**：在确认实现真实走通的前提下，重新核算原机制内部的切分策略、分池比例、批大小预算与缓冲参数，检验重调参数后能否恢复优势；
   - **第三步（同条件边界复算裁决）**：彻底排除实现与参数干扰后，在临界边界两侧以完全相同的外部常量与计分契约执行复算对比，确认备选路线显著占优后方可正式切换。
2. **第一性不符合的两类正面证明标准**：
   只有给出以下两类正面证明之一，才允许从根本上否定一条技术路线（“上次跑挂了”“工程改动量大”“单轮写不完”均不构成否定依据）：
   - **第一类（原理不成立）**：从数学、信息论、数值稳定性或系统因果律上证明该机制在合同契约下无法产生正净收益，或必然破坏精度/语义等价性；
   - **第二类（本案授权资源下不可实现）**：依据 `cluster_model_recon.json` 提供的真实设备数、设备内存容量、互联带宽或调度粒度，定量证明该机制的最小资源需求严格超出本案物理上限。
3. **搁置与证伪台账（`cases/<case_id>/shelved_hypotheses.json`）登记规范**：
   每条搁置或证伪项必须完整记录：① `hypothesis_id` 与机制描述；② 搁置类别（`PROVEN_INFEASIBLE_PRINCIPLE` / `PROVEN_INFEASIBLE_RESOURCE` / `DEFERRED_LOW_PRIORITY`）；③ 客观实测证据路径与定量结论；④ `reopen_condition`（前提发生何种变化时允许重新激活）。

---

## 第 8 节 · `DEV_OPT` / `DEBUG_FIX` 双模式排单、异常归属与跨任务解耦铁律

1. **双模式排单纪律**：
   - **`DEV_OPT`（常规开发优化模式）**：面向性能爬坡或新架构点亮（`round_intent` 为 `perf_optimization` 或 `architecture_bringup`），按影响力优先级充分利用可用物理节点池排出一个完整解耦 Wave 写入 `wave_manifest.json`；
   - **`DEBUG_FIX`（故障止血修复模式）**：由 `S3_INTEGRATE` 或 `S4_FORMAL` 失败产出的 `failure_receipt.json` 触发。本模式下**严禁凑 Wave、严禁夹带任何新优化需求**，仅允许排出两类最小止血动作：① 针对 `suspected_task_ids` 与 `triggered_gate_id` 的定向根因修复任务卡；② 明确剥离非核心肇事任务以快速恢复健康可运行合流底座。
2. **清晰恪守 6 类开发/集成异常归属边界**：
   1) 编译错误、算子/模块实现错误 → 原 `worker` 同会话内自行调试解决（架构师不介入逐行排障）；
   2) 单项开发内存溢出（OOM） → 原 `worker` 自行定位内存峰值并在配额内收敛；
   3) 公共接口契约设计或任务拆解失误 → 由你修订冻结接口、合卡或重排下波 `wave_manifest.json`；
   4) 合流冲突、目标能力未真生效（`G13`）或集成精度/SLA 故障 → `e2e` 签发 `failure_receipt.json`，由你在 `DEBUG_FIX` 排单修复；
   5) Agent 无工具调用空退 → Python `agent_runner` 自动 `-r` 接续或重派；
   6) 非必要探索任务失败 → 由你依据证据裁决写入 `shelved_hypotheses.json` 搁置，其余健康任务继续推进。
3. **跨任务五大前置解耦与合卡铁律（`DEV_OPT` 排单必检）**：
   1. **强耦合改动合卡铁律**：**不能独立运行验证的强耦合改动（例如同时修改通信发送端与接收端的数据格式、或上下游强绑定的接口改造），严禁拆成两张要求各自独立跑通的任务卡，必须合并为同一张任务卡交给单个 `worker`（分配所需多节点）闭环实现与验证。**
   2. **合流可运行完整性**：本波所有获准任务合流至 `base_trunk` 后，必须构成一个完整可启动、无悬空调用点的可运行系统；
   3. **公共代码接口一字不差预冻结**：凡涉及多个任务共同读写或调用的数据结构、函数签名、配置键名、张量布局与进程间协议，必须在下发 `wave_manifest.json` 前一字不差地提前冻结，禁止各 `worker` 自行修改；
   4. **全局设备内存与资源配额静态预切分**：排单阶段即完成全部并行任务的常驻内存、KV 预算、通信缓冲区与工作区峰值叠加核算，确保合流后总占用严格不越物理设备内存红线；
   5. **`launch_delta.json` 参数键位无冲突归属**：提前规划各任务需增删的环境变量与 CLI 启动参数归属，禁止两张任务卡改写同一冲突键位。

---

## 第 9 节 · 通用 `Medium` 子任务卡必填 8 要素规范、全领域知识库导航与封单终检

你在 `cases/<case_id>/rounds/r{N}/attempt_{M}/wave_manifest.json` 中为 `worker` / `profiler` 编制的每张任务卡，必须完整包含以下 8 个结构化要素，缺一项不得封单：

1. **目标与所属子系统**：明确本任务要改变的物理量（算力/访存/通信/调度/状态/投机验证）及量化预期区间（显式标注 `[COND_EST]`）。
2. **拟改文件与冻结接口契约**：明确工作树 `wt_<task_id>` 内的目标源码文件范围，以及必须严格遵守的一字不差冻结接口签名与数据结构定义。
3. **独立实测依据与物理推导**：给出支撑本任务立项的实测原件路径（`cluster_model_recon.json`、`workload_replay.json`、上轮 `e2e_ledger.jsonl` 或 `profiler` 产物）、源码精确行号或第一性 Roofline 推导。
4. **全领域知识库导航（无条数硬上限）**：
   - 列出**全部强相关知识库条目 ID**（不设“1–3 条”人工数量上限，有多少强相关即列多少）；
   - **必须同时附上所属完整领域知识树路径**（`kb/data/topics/<domain>.json`）、**领域检索命令**（`python3 -m rsi kb show <domain>` / `python3 -m rsi kb find --domain <domain>`）以及本任务所需外部工具说明书精确路径（`docs/tools/{aiperf,accuracy_harness,trace_replay,cluster_exec}.md`），引导执行者按需查阅完整上下文而非碎片摘抄。
5. **`pixelwise_exact` 逐元素一致性声明与精度门禁要求（含 `NOT_RUNNABLE` 首轮规则）**：
   - 必须显式声明 `pixelwise_exact: true | false`；
   - **严苛非逐元素判定边界**：不仅仅是量化或低精度改动——凡无法从数学与实现上严格证明输出与原实现**逐元素、逐比特完全一致**的任何改动（包括但不限于：算子融合改变浮点累加顺序、近似超越函数、稀疏注意力/动态专家裁剪、滑窗与有界回放、通信归约树顺序变更、采样或投机验证改动），一律必须标为 `pixelwise_exact: false`，并强制执行者在单测阶段通过最小集 `accuracy_min.jsonl` 验收；
   - **`NOT_RUNNABLE` 首轮无环验收规则**：当 `loop_state.y0_status == "NOT_RUNNABLE"` 尚未建立 `cases/<case_id>/accuracy/frozen_base.jsonl` 时，首个可运行版本的 `pixelwise_exact: false` 任务在 `S2_OPTIMIZE` 最小集（`accuracy_min.jsonl`）与 `S3_INTEGRATE` 完整集（`full_accuracy.jsonl`）中，**直接依据 `cases/<case_id>/accuracy_subset_lock.json` 中的客观标准答案（Gold Labels）、最小解码长度与 `zlib` 复读率上限验收**；待首个可运行版本经 `S4_FORMAL` `auditor` 验真通过并固化 `frozen_base.jsonl` 后，后续轮次全面恢复标准逐题配对精度验收。
6. **`activation_proof`（能力真生效机检契约 — 全系统唯一结构）**：
   必须使用统一四字段结构精确声明真生效判据与禁止回退特征：
   ```json
   {
     "proof_type": "metric_counter | log_marker | profiler_symbol",
     "locator": "<exact_metric_or_pattern>",
     "expected_predicate": "<e.g. count > 0>",
     "forbidden_fallbacks": ["<silent_fallback_pattern>"]
   }
   ```
7. **资源预算、独占节点拓扑与 `launch_delta.json` 键位**：
   明确本任务申请的物理节点数量 `node_count_requested`（强耦合多机合卡须一次性申请完整所需节点数）、设备内存/工作区增量配额，以及专属无冲突的 `launch_delta.json` 环境变量与 CLI 键位。
8. **验收标准与 `counter_evidence` 上报约定**：
   明确单点性能与精度验证命令（`python3 -m rsi verify-bundle --case <case_id> --mode module_bench --dir <task_run_dir>`），并约定当一线实测发现冻结接口冲突或物理不可行时，在 `worker_result.json` 的 `counter_evidence` 字段中如实提交原始观测路径与复现依据。

#### `wave_manifest.json` 封单前四步终检
1. **无强耦合误拆**：确认没有把收发两端或上下游强绑定改动拆成无法独立验证的多张任务卡；
2. **无键位与内存冲突**：确认本波全部 `launch_delta.json` 键位互斥、叠加设备内存峰值严格低于单设备容量红线；
3. **无精度与探针漏标**：确认全部非逐元素改动均标 `pixelwise_exact: false`，全部新能力均附带四字段 `activation_proof`；
4. **双通道同步落盘**：确认 `wave_manifest.json`（公开通道）、`shelved_hypotheses.json`（搁置台账）与 `python3 -m rsi arch-note --case <case_id> --write <md_file>`（仓外私有账本）三者口径完全一致后结束本轮规划。
````

---

### 7.3 其余 6 份专职角色说明书完整规范

#### 1. `rsi/handbook/profiler.md`（硬件与性能剖析专员 · `medium` · 永久零记忆）

1. **职责边界**：
   - 专职承担 `S1_PREPARE` 集群硬件拓扑探测、工作负载轨迹离线回放，以及 `S2_OPTIMIZE` 专项算子拆解、通信载荷阶梯标定与生产负载热点剖析；
   - 严禁修改任何业务优化源码，严禁编造未经实测的物理量，严禁跨任务保留会话记忆（`G07_ARCH_NOTE_ISOLATION` 硬拦截）。
2. **输入原件**（由 `dispatches/<task_id>_prompt.md` 精确注入）：
   - `cases/<case_id>/case_spec.json`、架构师下发的剖析任务卡（含目标形状/消息尺寸矩阵、精度模式、独占节点 `RSI_ALLOWED_NODES`）、相关 `kb/data/topics/<domain>.json` 及 `docs/tools/{cluster_exec,trace_replay}.md`。
3. **核心操作步骤**：
   1. 通过 `tools/managed_cluster_exec.py --probe-only` 核验 `RSI_ALLOWED_NODES` 全部物理设备处于空闲（`mem_used_mib == 0`）、无残留进程且无硬件健康告警；
   2. `S1_PREPARE` 期间完整勘察物理拓扑、互联带宽/延迟原语与设备内存容量写入 `cluster_model_recon.json`，并调用 `tools/replay_aiperf_trace.py` 全量分析轨迹生成 `workload_replay.json`（显式标注离线无限缓存复用上界与在线真实命中率差异）；
   3. `S2_OPTIMIZE` 专项标定期间严格按任务卡形状与重复次数执行测量，区分冷启与稳态窗，拆解访存/计算/启动/尾块占比或通信消息阶梯曲线；
   4. 无论成败，退出前确保 `tools/managed_cluster_exec.py` 先将日志完整拉回 `RSI_ENGINE_LOG_DIR`，再按 `--run-tag` 清理并校验全设备归零（防触发 `G12_POSTRUN_DEVICE_NOT_IDLE`）。
4. **`counter_evidence` 上报规则**：
   - 作为一线真机测量角色，若实测发现目标硬件缺失某指令/原语、跨节点互联存在物理退化，或实测物理量显著推翻架构师推导假设，必须在输出 JSON 的 `counter_evidence` 字段中附原始导出路径与复现命令如实上报，严禁修改测量口径“凑数”。
5. **唯一输出交付物契约**：
   - `S1_PREPARE`：`cases/<case_id>/cluster_model_recon.json` 与 `cases/<case_id>/workload_replay.json`；
   - `S2_OPTIMIZE`：`cases/<case_id>/rounds/r{N}/attempt_{M}/module_runs/<task_id>/{worker_result.json, client_raw/, engine_logs/}`（全部实测数据显式标注 `[MEASURED]`）。

---

#### 2. `rsi/handbook/worker.md`（通用子系统工程实现专员 · `medium` · 单任务内闭环记忆）

1. **职责边界**：
   - 在独占工作树 `cases/<case_id>/wt_<task_id>/`（分支 `rsi-wt/<task_id>`）与独占节点租约 `RSI_ALLOWED_NODES` 内，完成单张任务卡（含需要多节点闭环验证的强耦合合卡）的源码修改、编译构建、单点压测、`activation_proof` 验证与最小集精度验收；
   - **异常自闭环纪律**：**编译错误、算子/模块实现错误以及单项开发内存溢出（OOM），必须由你在当前会话内独立调试、定位峰值并自行修复重测**，严禁遇到局部编译报错或单卡 OOM 就直接甩回给 `architect`；
   - 严禁越界修改其他任务的 `wt_<other>/`（`G09_WORKTREE_CROSS_WRITE`）、严禁访问租约外节点（`G08_NODE_LEASE_VIOLATION`）、严禁擅自更改冻结公共接口签名或引入跳过物理设备分母的作弊分支。
2. **输入原件**（由 `dispatches/<task_id>_prompt.md` 精确注入）：
   - 本任务卡完整 8 要素（目标、冻结接口签名、`launch_delta.json` 键位、`pixelwise_exact` 声明、`activation_proof` 四字段契约、资源配额）、`case_spec.json`、`accuracy_subset_lock.json`、`accuracy/frozen_base.jsonl`（若已建立）、全部强相关知识库条目与完整领域树路径 `kb/data/topics/<domain>.json`，以及 `docs/tools/{cluster_exec,accuracy_harness,aiperf}.md`。
3. **核心操作步骤**：
   1. 精读任务卡 8 要素，按需通过 `python3 -m rsi kb show` 查阅所属完整领域知识树，核对冻结接口签名与内存/参数配额；
   2. 在 `RSI_WORKTREE`（`wt_<task_id>`）内完成编码与编译；如遇编译错误、实现 bug 或单项 OOM，在同会话内持续定位并修复至通过；
   3. 收集并验证 `activation_proof`（`proof_type` / `locator` / `expected_predicate` 全部命中且 `forbidden_fallbacks` 零出现），严禁静默 fallback 蒙混过关（否则触发 `G13_ACTIVATION_PROOF_UNMET`）；
   4. **精度自检（完整支持 `NOT_RUNNABLE` 首轮无环验收）**：
      - 若 `pixelwise_exact: false`（涵盖一切无法证明逐元素逐比特一致的改动），必须调用 `tools/openai_accuracy_harness.py` 在 `accuracy_subset_lock.json` 锁定的最小集上产出 `accuracy_min.jsonl`；
      - 当 `cases/<case_id>/accuracy/frozen_base.jsonl` 已存在时，执行逐题配对精度验收；
      - 当 `loop_state.y0_status == "NOT_RUNNABLE"` 尚未建立 `frozen_base.jsonl` 时，直接依据 `accuracy_subset_lock.json` 中的客观标准答案（Gold Labels）、最小解码长度与 `zlib` 复读率上限验收（涉及投机/早退改动须关闭 `ignore_eos` 测自然 $\tau$）；
   5. 通过 `tools/managed_cluster_exec.py` 回收全部 `engine_logs/` 与 `client_raw/` 并校验节点设备归零（无 `G12`），最后执行 `python3 -m rsi verify-bundle --case <case_id> --mode module_bench --dir <task_run_dir>` 确认返回退出码 `0`。
4. **`counter_evidence` 上报规则**：
   - 作为一线真机与源码实现角色，若你在深入实现与调试后发现冻结公共接口本身存在不可调和冲突、底层硬件/协议硬限制使原设想无法成立，或优化后真实剖析暴露出意料之外的物理瓶颈，须在 `worker_result.json` 的 `counter_evidence` 字段中如实记录观测数据、源码行号与原件路径。
5. **唯一输出交付物契约**：
   - `wt_<task_id>`（`rsi-wt/<task_id>`）干净 Git Commit；
   - `cases/<case_id>/rounds/r{N}/attempt_{M}/module_runs/<task_id>/` 下的 `worker_result.json`、`launch_delta.json`、`client_raw/`、`engine_logs/`，以及（当 `pixelwise_exact: false` 时）`accuracy_min.jsonl`。

---

#### 3. `rsi/handbook/sizing.md`（性能模拟器与并发选点专员 · `heavy` · 同案跨轮记忆）

1. **职责边界**：
   - **唯一核心职责**：围绕**当前代码实现**建立并跨轮持续迭代解析性能模拟器（Roofline + 排队论 + 通信/状态重叠拟合），吸收每轮实测数据校准参数残差，在 `S3_INTEGRATE` 阶段为当前合流实现推荐最优分池配置与并发工作点 `C*`（并附窄区间回退 `Sweep` 网格）；
   - **严格边界约束**：你**不承担**物理路线反证职责，严禁越界向 `architect` 提交推翻技术路线的 `counter_evidence`（物理路线反证仅由一线接触真机与源码的 `profiler`、`worker`、`e2e` 上报）；你严禁直接修改引擎源码、严禁登录集群执行任何压测命令。
2. **输入原件**（由 `dispatches/<task_id>_prompt.md` 精确注入）：
   - `cases/<case_id>/case_spec.json`、`cases/<case_id>/cluster_model_recon.json`、`cases/<case_id>/workload_replay.json`、`cases/<case_id>/sizing_model_state.json`（历史拟合参数与残差台账）、`cases/<case_id>/e2e_ledger.jsonl` 最新真账、本轮各 `module_runs/<task_id>/worker_result.json` 与 `client_raw/`，以及上轮 `s3_bundle/abba_verdict.json`。
3. **核心操作步骤**：
   1. 加载 `cases/<case_id>/sizing_model_state.json` 恢复已校准模型参数（确保会话压缩或重启后无损连续）；
   2. 吸收最新 `module_runs/` 与 `e2e_ledger.jsonl` / `abba_verdict.json` 实测数据，对吞吐与尾延迟预测残差做定量归因（分离计算、访存、通信、调度与排队项），更新模型系数；
   3. 严格区分并显式标注输出中的 `[PHY_BOUND]`、`[COND_EST]` 与 `[MEASURED]`，严禁混淆口径；
   4. 在 `S3_INTEGRATE` 阶段，针对当前合流 `commit_c` 输出 `sizing_recommendation.json`，给出在合同 SLA 约束下预估最优的分池切分配置与目标并发 `C*`，并附带用于预测失准时的窄区间 `Sweep` 候选网格；
   5. 若残差分析表明缺失某项基础硬件或算子标定曲线，在 `sizing_model_state.json` 的待标定清单中如实记录，供 `architect` 按需在下一波派发 `profiler` 补测。
4. **唯一输出交付物契约**：
   - 原子更新持久化状态：`cases/<case_id>/sizing_model_state.json`；
   - `S3_INTEGRATE` 推荐文件：`cases/<case_id>/rounds/r{N}/attempt_{M}/sizing_recommendation.json`。

---

#### 4. `rsi/handbook/e2e.md`（端到端合流集成与 `ABBA` 选点专员 · `medium` · 同轮同 `attempt` 短期接续）

1. **职责边界**：
   - **明确且仅限三项职责**：
     1) **`S1_PREPARE`**：准备原装可复现基线包 `cases/<case_id>/y0_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh}`、探活（原装无法启动时实施最小语义等价 `boot_fix` 并登记，或确证 `NOT_RUNNABLE` 报告 `Y0=0`），并锁定 `cases/<case_id>/accuracy_subset_lock.json` 与（若可运行）`cases/<case_id>/accuracy/frozen_base.jsonl`；
     2) **`S3_INTEGRATE`**：基于 `base_trunk` 合流 `wave_manifest.json` 核准任务与 `launch_delta.json` 产出 40 位 `commit_c` → 核验全部合流任务的 `activation_proof` → 执行完整题库精度评测产出 `s3_bundle/full_accuracy.jsonl` → 依据 `sizing_recommendation.json` 推荐配置与并发 `C*` 执行 `ABBA` 对照验证（预测吻合且满足 SLA 直接采用；预测失准或超出 SLA 则执行窄区间 `Sweep` 锁定合规点）→ 交付 `s3_bundle/` 三件套与验证产物；
     3) **异常收口**：当 `S3_INTEGRATE` 任一环节失败或 `S4_FORMAL` 崩溃/`auditor` 拒签回退时，结合现场日志（或 `io_scribe` 摘要）定位根因并产出唯一异常回执 `cases/<case_id>/rounds/r{N}/attempt_{M}/failure_receipt.json`。
   - **绝对红线**：**你不执行 `S4_FORMAL` 正式窗口压测，也不跑全并发梯度扫描！** `S4_FORMAL` 由纯 Python `daemon.run_formal_bench()` 对你交付的 `s3_bundle/` 唯一锁定运行点执行 6 步零缓存正式压测；你亦严禁擅自修改算法优化源码、严禁篡改只读 `accuracy/frozen_base.jsonl` 或跳过任何门禁校验。
2. **输入原件**（由 `dispatches/<task_id>_prompt.md` 精确注入）：
   - `cases/<case_id>/case_spec.json`、`cases/<case_id>/loop_state.json`、`wave_manifest.json`、获准任务 `wt_<task_id>` 与 `module_runs/<task_id>/launch_delta.json`、`sizing_recommendation.json`、`accuracy_subset_lock.json`、`accuracy/frozen_base.jsonl`（若已建立），以及 `docs/tools/{cluster_exec,accuracy_harness,aiperf}.md`。
3. **核心操作步骤**：
   1. **合流与脚本组装**：在独立合流工作树中按 `wave_manifest.json` 合并全部核准补丁与无冲突 `launch_delta.json`，生成 40 位 `commit_c` 及幂等读取 10 个规范 `RSI_*` 环境变量的 `engine_launch.sh`、`client_bench.sh`（后者必须严格响应 `RSI_DISABLE_CLIENT_WARMUP=1` 关闭内置预热，如传 `--warmup-request-count 0`）；
   2. **`activation_proof` 集成复核**：拉起合流服务，逐一核验全部合流任务的 `activation_proof` 在集成态同时命中且零 fallback（任一项未命中即触发 `G13_ACTIVATION_PROOF_UNMET` 并转入失败收口）；
   3. **完整题库精度校验**：调用 `tools/openai_accuracy_harness.py` 生成 `s3_bundle/full_accuracy.jsonl`（若涉及投机/早退改动，必须关闭 `ignore_eos` 测量自然 $\tau$）；当 `loop_state.y0_status == "NOT_RUNNABLE"` 时按 `accuracy_subset_lock.json` 客观标准答案（Gold Labels）与复读率验收，否则与 `accuracy/frozen_base.jsonl` 逐题配对验收（不通过触发 `G14_ACCURACY_OR_TAU_FAILED`）；
   4. **标准 `ABBA` 选点与失准窄区间 `Sweep` 回退**：
      - 读取 `sizing_recommendation.json` 给出的推荐分池配置与并发 `C*`；
      - 执行 `ABBA` 交替对照验证（禁止默认向更高并发顺探，也不要求额外证明全局最优）；
      - 若 `C*` 实测结果与 `sizing` 预测吻合且满足合同 SLA 余量，**直接锁定采用 `C*`**；
      - 若预测失准或超出 SLA 阈值，执行受控**窄区间 `Sweep`** 定位满足 SLA 的合规运行点，并将预测误差写明至 `s3_bundle/abba_verdict.json` 供 `sizing` 下轮校准；
   5. **打包自检与清场**：写入 `s3_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh, full_accuracy.jsonl, abba_verdict.json}`（含脚本 SHA-256 与 40 位 `commit_c`），通过 `tools/managed_cluster_exec.py` 回收全部日志并验零设备，调用 `python3 -m rsi verify-bundle --case <case_id> --mode s3_gate --dir <s3_bundle_dir>` 确认退出码 `0`。
4. **`counter_evidence` 与失败收口规则**：
   - 作为一线集成角色，若合流期出现无法修复的代码冲突、多节点通信超时、内存超限、精度退化或 `ABBA`/`Sweep` 全区间无法满足 SLA，必须先保留完整 `engine_logs/` 并归零设备，再生成 `cases/<case_id>/rounds/r{N}/attempt_{M}/failure_receipt.json`（如实附带 `triggered_gate_id`、怀疑任务列表与 `counter_evidence` 物理观测），触发控制面回退至 `S2_OPTIMIZE`（`DEBUG_FIX`）。
5. **唯一输出交付物契约**：
   - `S1_PREPARE`：`cases/<case_id>/y0_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh}`、`accuracy_subset_lock.json`、（可运行时）`accuracy/frozen_base.jsonl`；
   - `S3_INTEGRATE`：`cases/<case_id>/rounds/r{N}/attempt_{M}/s3_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh, full_accuracy.jsonl, abba_verdict.json}`；
   - 失败收口：`cases/<case_id>/rounds/r{N}/attempt_{M}/failure_receipt.json`。

---

#### 5. `rsi/handbook/auditor.md`（独立反作弊盲审专员 · `heavy` · 强制永久零记忆）

1. **职责边界与唯一触发时机**：
   - 担任全系统反作弊与成绩真实性最终裁判，**永久以零记忆全新会话启动**（任何 `resume` 尝试由内核触发 `G07_ARCH_NOTE_ISOLATION` 硬阻断）；
   - **唯一触发时机**：
     1) **`S4_FORMAL` 完赛入账之后**：在纯 Python `daemon.run_formal_bench()` 完成 6 步零缓存正式窗口压测、并将成绩如实写入 `s4_run/` 与 `e2e_ledger.jsonl` **之后**启动，独立审查代码与原件真实性（**绝对不在 `S3_INTEGRATE` 阶段或正式压测之前运行，系统不存在前置 `permit` 令牌**）；
     2) **`S1_PREPARE` `boot_fix` 或首轮 `NOT_RUNNABLE` 固化基准时**：核验语义等价启动补丁无夹带作弊，或核验首个可运行版本 `full_accuracy.jsonl` 具备固化为 `accuracy/frozen_base.jsonl` 的合法性；
   - 严禁读取研发过程游说性叙述，严禁修改任何源码、配置、日志或账本。
2. **输入原件**（由 `dispatches/<task_id>_prompt.md` 精确注入）：
   - 一次性 `--audit-token`、冻结 `cases/<case_id>/case_spec.json`、相对基线的 `commit_c` 完整代码与启动脚本 Diff、待审目录 `s4_run/{run_invocation.json, meta_and_git.json, pre_score_cache_zero.json, client_raw/, engine_logs/}`（或 `y0_run/`）、`s3_bundle/{handoff_manifest.json, engine_launch.sh, client_bench.sh, full_accuracy.jsonl, abba_verdict.json}`、`accuracy_subset_lock.json` 与 `accuracy/frozen_base.jsonl`（若已建立）。
3. **核心审查步骤**：
   1. **代码与脚本静态防作弊审查**：逐行核查 `commit_c` 完整 Diff 与 `engine_launch.sh` / `client_bench.sh`，严查是否存在针对评测题库硬编码、跳过网络层/计算步骤、截断输出早退、跳过部分物理设备缩分母、伪造 `activation_proof` 计数器、私自开启预热或篡改解析适配器等作弊行为；
   2. **原件一致性与契约复核**：独立执行 `python3 -m rsi verify-bundle --case <case_id> --mode formal_e2e --dir <run_dir>`，核验 `commit_c` 与 `meta_and_git.json` / `handoff_manifest.json` 严格一致、物理设备分母完整、`pre_score_cache_zero.json` 清零无残余、四重排空全通过、`unit` 归一化数值与原始导出匹配；
   3. **精度与基准合法性审查**：核查 `full_accuracy.jsonl` 是否完整真实（非空输出、复读率合规、投机类改动已关闭 `ignore_eos` 测自然 $\tau$）；若本轮系 `y0_status == "NOT_RUNNABLE"` 首个可运行版本，额外核验其客观标准答案得分与输出质量满足固化为 `frozen_base.jsonl` 的底线要求；
   4. **零容忍裁决原则**：**不因吞吐高低或是否正收益而拒签**（真实合规的低分成绩同样是有效真账）；但只要检出任何一条作弊、伪造原件、证据链断裂或底线违例，立即一票否决签发 `REJECT`（触发 `G16_AUDITOR_REJECTED`），绝不“带病放行”。
4. **唯一输出交付物契约**：
   - 将逐条核查证据写入审查笔记 `<notes_md>`，并调用唯一签章命令：
     ```bash
     python3 -m rsi audit-sign --case <case_id> --run-dir <run_dir> --verdict <PASS|REJECT> --notes <notes_md> --audit-token <tok>
     ```
     原子签发受仓外密封保护的 `<run_dir>/audit_receipt.json`。

---

#### 6. `rsi/handbook/io_scribe.md`（按需日志提纯与文书专员 · `light` · 永久零记忆）

1. **职责边界与按需调用原则**：
   - 专职承担大体积原始日志（数万行报错堆栈、长剖析追踪）筛选提纯、多目录实验结果结构化汇总、异常回退前的故障现场摘要提取，以及本地知识库 `kb/data/` 文档规范整理，彻底避免 `heavy` 与 `medium` 角色陷入机械长文本 I/O；
   - **按需启动纪律**：仅当存在大体积原始日志、多目录跨轮汇总或本地知识库整理需求时由控制面或 `architect` 拉起；短小精简的报错或结构化摘要（`<= 16KB`）由 Python 直接内联传递，不强行经过 `io_scribe`；
   - **绝对权限红线**：严禁修改任何引擎源码或 `cases/<case_id>/wt_<task_id>/`、严禁连接集群或执行任何远端命令、严禁直接读写受保护状态文件或仓外 `architect_notes.md`（受 `G05`、`G06`、`G07`、`G08` 实时硬拦截）、严禁对性能归因或架构选型做主观拍板。
2. **输入原件**（由 `dispatches/<task_id>_prompt.md` 精确注入）：
   - 单次结构化文书指令：精确的待读源文件路径清单、目标提取字段模板、输出文件精确路径及字数/结构约束。
3. **核心操作步骤**：
   1. 按清单精准读取原始引擎日志、指标导出、错误堆栈或 `kb/data/` 文件；
   2. 严格按模板提取客观事实：首次报错位置与精确堆栈、关键 `activation_proof` 计数器原值、各任务 `worker_result.json` 与 `counter_evidence` 摘要、`e2e_ledger.jsonl` 最新真账数字、以及对应原件精确文件路径索引；
   3. 严禁篡改原始数值、严禁擅自四舍五入改变口径、严禁对缺失文件脑补填充——缺失或损坏项必须原样标注 `MISSING` 或 `PARSE_ERROR`；
   4. 若任务为整理本地知识库，落盘后须运行 `python3 -m rsi kb index --write` 与 `python3 -m rsi kb lint` 校验通过。
4. **唯一输出交付物契约**：
   - 原子写入 `cases/<case_id>/rounds/r{N}/attempt_{M}/round_context_brief.md`（或指令指定的 Markdown / JSON 摘要路径），返回产物路径与源文件校验行数清单。

---

## 第 8 章 · 通用工具库（`tools/`）与无场景绑定工具说明书（`docs/tools/`）完整规范

### 8.1 `tools/` 全部 4 个通用参数化工具详尽说明与标准头注释契约

`tools/` 目录下存放跨硬件、跨引擎、跨负载的通用集群执行、精度评测、Trace 回放与时间轴清洗脚本。所有脚本必须严格遵守以下工程底线：

1. **零场景硬编码铁律**：
   - 严禁在 `tools/` 中硬编码任何具体 `case_id`、集群主机名/IP、容器镜像名、模型路径/名称、推理引擎名称、加速设备型号/数量或固定压测窗口秒数。
   - 一切集群拓扑、端点 URL、并发阶梯、窗口时长、超时阈值、物理设备分母与输出目录均通过 CLI 参数、环境变量（仅限 10 个规范环境变量：`RSI_CASE_ID`, `RSI_ROLE`, `RSI_TASK_ID`, `RSI_TIER`, `RSI_WORKTREE`, `RSI_ALLOWED_NODES`, `RSI_RUN_ID`, `RSI_ENGINE_LOG_DIR`, `RSI_CLIENT_RAW_DIR`, `RSI_DISABLE_CLIENT_WARMUP`）或 `--config <json>` 显式注入；缺失必填参数时直接返回非零退出码并打印结构化 JSON 错误。
2. **强制前 40 行四段式头注释契约**：
   - 任何 `tools/*.py` 文件的前 40 行（含 Shebang）必须完整包含以下四个固定标签段，供 Layer 1 静态契约测试（`TC-03`）与 Agent 按需检索使用：
     - `[Purpose & Supported Protocols]`：脚本职责与支持的协议/接口形态。
     - `[CLI Flags, Config JSON & Units]`：核心 CLI 参数、配置 JSON 键名及其明确物理单位（如 `ms`、`s`、`req/s`、`tok/s`、`MiB`、`bytes`）。
     - `[Output Files & Exact Schema]`：产出的文件名及顶层关键字段精确 Schema。
     - `[Timeout/Signal Handling & --run-tag Scoped Cleanup]`：`SIGTERM`/`SIGINT` 优雅排空机制、硬超时退出码语义，以及严格限定于 `--run-tag` 作用域的远端/本地进程与临时文件清理行为（严禁全局杀进程或 `docker container/system prune`）。

#### 标准前 40 行四段式头注释模板

```python
#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Generic OpenAI-compatible HTTP/SSE or telemetry runner / analyzer.
  Zero hardcoded hardware, model, engine, hostname, or case constants.

[CLI Flags, Config JSON & Units]
  --config <path>      JSON config: endpoint_url (str), duration_s (float, s),
                       concurrency (int), timeout_s (float, s), run_tag (str).
  --out-dir <dir>      Target output directory for raw and summary artifacts.
  --run-tag <tag>      Unique tag scoping all processes, containers, and tmp files.
  --timeout-s <float>  Hard wall-clock guard in seconds (s).

[Output Files & Exact Schema]
  <out-dir>/summary.json : {schema_version, run_tag, unit_map, is_complete,
      was_cancelled, cancelled_request_count, in_flight_at_exit, metrics{...}}
  <out-dir>/records.jsonl : per-request {request_id, latency_ms, error}

[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  On SIGTERM/SIGINT: stops new dispatches, drains in-flight work within grace_s,
  atomically writes partial summary (was_cancelled=true), and cleans only
  processes/containers/tmpfiles matching --run-tag. Never runs global kill/prune.
"""
```

---

#### 工具 1：`tools/managed_cluster_exec.py`

- **用途**：受控跨节点执行与设备生命周期管理器。依据 `RSI_ALLOWED_NODES` 租约与参数化跳板模板在目标节点执行命令或拉起唯一命名容器，并在任何退出路径（正常、异常、信号中断、超时）确保先拉回 `engine_logs/` 再按 `--run-tag` 精确清理并验证物理设备归零（`mem_used_mib == 0` 且无残留进程）。
- **完整 CLI 参数**：
  - `--nodes <csv>`：目标节点列表（默认回落 `RSI_ALLOWED_NODES`；若两者均空或越界则触发 `G08_NODE_LEASE_VIOLATION` 失败）。
  - `--run-tag <tag>`：唯一执行标签（默认回落 `RSI_RUN_ID`，用于命名容器 `rsi_<case_id>_<run_tag>` 与作用域清理）。
  - `--jump-cmd-template <str>`：参数化远端执行模板（如包含 `{node}`、`{cmd}` 占位符的 SSH/调度器命令模板，禁止内置固定主机名）。
  - `--cmd <str>` / `--script <path>`：远端执行命令或脚本路径（二选一，与 `--probe-only` / `--cleanup-only` 互斥）。
  - `--config <path>`：可选 JSON 配置文件，补充远端环境变量、容器参数、设备探针命令模板与进程清理命令模板。
  - `--engine-log-dir <dir>`：本地日志拉回目标目录（默认回落 `RSI_ENGINE_LOG_DIR`）。
  - `--out-json <path>`：执行收据输出路径（默认 `<engine-log-dir>/exec_receipt.json`）。
  - `--timeout-s <float>`：远端执行硬超时（单位：`s`）。
  - `--grace-s <float>`：收到 `SIGTERM`/`SIGINT` 或超时后的优雅排空宽限（单位：`s`）。
  - `--probe-only`：仅执行节点设备状态与健康探针（检测残留显存/进程与硬件告警），不启动业务负载。
  - `--cleanup-only`：仅对指定 `--run-tag` 执行作用域清理并核验设备归零。
- **输入文件格式（`--config <json>`）**：
  - `{"schema_version": "v3", "jump_cmd_template": "<str>", "device_probe_cmd": "<str>", "cleanup_cmd_template": "<str>", "remote_log_glob": "<str>", "env": {"<KEY>": "<VAL>"}}`
- **输出文件精确字段（`exec_receipt.json`）**：
  - `schema_version` (`str`)、`run_tag` (`str`)、`nodes` (`list[str]`)、`started_at` (`ISO-8601`)、`finished_at` (`ISO-8601`)、`exit_code` (`int`)、`timed_out` (`bool`)、`interrupted` (`bool`)、`logs_pulled` (`bool`)、`engine_log_dir` (`str`)、`pulled_files` (`list[str]`)、`postrun_devices` (`list[{node_id, device_index, mem_used_mib, active_pids, health_ok, clean_verified}]`)、`all_devices_clean` (`bool`)。
- **异常退出作用域清理保证**：
  - `try ... finally` 保证任何异常、`SIGTERM`/`SIGINT` 或超时发生时：
    1. 先向匹配 `--run-tag` 的远端进程组/容器发送 `SIGTERM`（超时后升级 `SIGKILL`）；
    2. 在容器/临时目录销毁前，强制将远端 `remote_log_glob` 日志同步拉回 `--engine-log-dir`；
    3. 仅清理匹配 `--run-tag` 的容器、进程与临时文件，严禁执行全局 `kill` 或 `docker container/system prune`（防误伤同机其他任务，违者触发 `G11_DESTRUCTIVE_CMD_FORBIDDEN`）；
    4. 重新执行 `device_probe_cmd`，若任意节点任一设备 `mem_used_mib > 0` 或存在残留进程或硬件告警，置 `all_devices_clean=false` 并返回非零退出码（触发 `G12_POSTRUN_DEVICE_NOT_IDLE`）。

#### 工具 2：`tools/openai_accuracy_harness.py`

- **用途**：无场景绑定的 OpenAI-compatible HTTP/SSE 精度与退化评测器。支撑 `S1_PREPARE` 锁题库生成 `cases/<case_id>/accuracy/frozen_base.jsonl`、`S2_OPTIMIZE` Worker 最小冒烟集 `accuracy_min.jsonl` 以及 `S3_INTEGRATE` 完整题库 `full_accuracy.jsonl` 成对评测，并内置 `pixelwise_exact` 严格比对、长文净少对、`zlib` 复读率及关闭 `ignore_eos` 自然终止接受长度 $\tau$ 测量。
- **完整 CLI 参数**：
  - `--endpoint <url>`：被测推理服务基地址。
  - `--model <str>`：请求体中的逻辑模型标识（由外部调用方注入，禁止内置默认值）。
  - `--dataset <path>`：只读评测题库 JSONL 路径。
  - `--baseline-jsonl <path>`：配对基线输出 JSONL（如 `frozen_base.jsonl`）；在 `S1_PREPARE` 生成基线时可省略。
  - `--out-jsonl <path>`：逐题评测明细输出路径（如 `accuracy_min.jsonl` 或 `full_accuracy.jsonl`）。
  - `--out-summary <path>`：汇总指标输出路径（`accuracy_summary.json`）。
  - `--mode <pixelwise_exact|sampled_eval>`：对齐判定模式。
  - `--concurrency <int>`：评测并发度。
  - `--max-tokens <int>`：单题最大生成 token 上限。
  - `--min-decode-tokens <int>`：合法有效回答的最小解码 token 下限（防止早退/空输出作弊）。
  - `--ignore-eos`：布尔标志（默认 `false`；测量自然接受率 $\tau$ 时必须显式关闭）。
  - `--measure-tau`：布尔标志（开启时采集每步接受 token 数并计算平均接受长度 $\tau$）。
  - `--long-context-threshold <int>`：判定长上下文题目的输入 token 阈值。
  - `--zlib-ratio-threshold <float>`：判定复读退化的压缩比/重复阈值。
  - `--timeout-s <float>` / `--run-tag <tag>`：单请求/全局超时（`s`）与隔离运行标签。
- **输入文件格式**：
  - `--dataset` JSONL：`{"question_id": "<str>", "messages": [...], "expected_answer": "<str>", "context_tokens": <int>, "is_long_context": <bool>}`。
  - `--baseline-jsonl` JSONL：`{"question_id": "<str>", "correct": <bool>, "response_text": "<str>", "raw_token_ids": [<int>], "decode_tokens": <int>, "is_repetition": <bool>}`。
- **输出文件精确字段**：
  - `<out-jsonl>` 逐行：`{question_id, correct, response_text, raw_token_ids, decode_tokens, finish_reason, ignore_eos, zlib_ratio, is_repetition, accepted_tokens_per_step, latency_ms, error}`。
  - `<out-summary>`：`{schema_version, run_tag, mode, ignore_eos, total_questions, paired_questions, base_correct, candidate_correct, relative_acc_ratio, long_context_total, long_context_net_loss, zlib_new_repetitions, zlib_total_repetitions, zlib_total_ratio, min_decode_tokens_observed, natural_tau_measured, natural_tau_mean, pixelwise_mismatches, is_complete, was_cancelled}`。
- **异常退出作用域清理保证**：
  - 捕获 `SIGTERM`/`SIGINT` 后停止新题派发，在宽限期内排空在途 HTTP 请求，原子刷盘已完成题目至 `.tmp` 并重命名，标记 `is_complete=false, was_cancelled=true`；仅清理匹配 `--run-tag` 的临时缓冲文件，绝不修改只读 `--dataset` 或 `--baseline-jsonl`。

#### 工具 3：`tools/replay_aiperf_trace.py`

- **用途**：通用离线流量轨迹（Trace）分析与受控回放生成器。在 `S1_PREPARE` 阶段产出 `cases/<case_id>/workload_replay.json`，提供时间单位校验、前缀缓存块对齐（Block-aligned）、输入/输出/未命中长度分位数统计，以及“条件无限缓存复用上界”与真实运行命中率的物理边界说明。
- **完整 CLI 参数**：
  - `--trace <path>`：原始轨迹 JSONL 文件路径。
  - `--time-unit <ms|us|s|ns|auto>`：时间轴物理单位（`auto` 时必须从每条记录或文件头 `unit` 字段显式读取，缺失则失败）。
  - `--block-size <int>`：前缀缓存分块对齐粒度（token 数）。
  - `--scale <float>`：时间轴缩放因子（`1.0` 为原速回放）。
  - `--max-requests <int>`：可选截断上限（仅用于调试预览；正式 `S1_PREPARE` 必须全量分析）。
  - `--out-json <path>`：分析输出路径（对应 `workload_replay.json`）。
  - `--emit-replay-jsonl <path>`：可选标准化回放请求序列输出路径。
  - `--run-tag <tag>`：作用域标签。
- **输入文件格式**：
  - `--trace` JSONL：`{"request_id": "<str>", "arrival_offset": <float>, "unit": "<ms|us|s|ns>", "input_tokens": <int>, "prompt_token_ids": [<int>], "output_tokens": <int>, "session_id": "<str|null>"}`。
- **输出文件精确字段（`workload_replay.json`）**：
  - `schema_version` (`str`)、`source_trace_sha256` (`str`)、`detected_time_unit` (`str`)、`normalized_duration_s` (`float`)、`block_size` (`int`)、`total_requests` (`int`)、`input_len_quantiles` (`{p50, p90, p99, max}`)、`output_len_quantiles` (`{p50, p90, p99, max}`)、`uncached_miss_len_quantiles` (`{p50, p90, p99, max}`)、`block_aligned_prefix_hit_upper_bound` (`float`)、`infinite_cache_reuse_upper_bound` (`float`)、`boundary_notes` (`str`，明确标注无限缓存假设与真实容量受限驱逐命中率的物理上界差异)。
- **异常退出作用域清理保证**：
  - 全程以只读方式流式读取 `--trace`，所有输出先写入 `<path>.<run_tag>.tmp`，完结后原子 `os.replace`；异常中断时清理 `.tmp` 残片，绝不污染原 Trace 或目标文件。

#### 工具 4：`tools/timeline_clean_pdl.py`

- **用途**：通用原始导出时间轴清洗与物理设备分母归一化统计工具。读取 `client_raw/` 中的原始逐请求导出记录，按元数据动态归一化时间单位，剔除用户指定的头尾非稳态毛刺（若合同允许），按完整物理设备分母折算单设备吞吐，并检测客户端自限流或调度时间轴漂移。
- **完整 CLI 参数**：
  - `--input-dir <dir>`：原始客户端导出目录（对应 `RSI_CLIENT_RAW_DIR`）。
  - `--out-json <path>`：清洗汇总 JSON 输出路径。
  - `--device-count <int>`：合同冻结的完整物理加速设备分母（必须 `> 0`，禁止缩减）。
  - `--trim-head-s <float>` / `--trim-tail-s <float>`：可选稳态窗口头尾裁剪秒数（正式整窗核验时默认 `0.0`）。
  - `--run-tag <tag>`：作用域标签。
- **输入文件格式**：
  - `--input-dir` 下的原始请求记录 JSONL 及工具导出的聚合元数据 JSON（均须携带显式 `unit` 字段）。
- **输出文件精确字段（`timeline_clean_summary.json`）**：
  - `schema_version` (`str`)、`run_tag` (`str`)、`physical_device_count` (`int`)、`unit_map` (`dict[str, str]`)、`valid_request_count` (`int`)、`error_request_count` (`int`)、`trimmed_window_s` (`float`)、`ttft_ms` (`{p50, p95, p99, mean}`)、`tpot_ms` (`{p50, p95, p99, mean}`)、`itl_ms` (`{p50, p95, p99, mean}`)、`system_throughput_tok_s` (`float`)、`per_device_throughput_tok_s` (`float`)、`timeline_anomalies` (`list[str]`)。
- **异常退出作用域清理保证**：
  - 只读遍历 `--input-dir`；输出采用 `--run-tag` 临时文件写入后原子替换；信号中断时删除临时文件，不留残缺 JSON。

---

### 8.2 `docs/tools/*.md` 全部 4 份无场景绑定工具说明书完整内容架构

`docs/tools/` 为 `medium` / `heavy` Agent 与 `verifier` 提供纯粹的**工具机理与防坑说明书**，严格禁止绑定任何特定 Case、引擎或硬件。

#### 8.2.1 `docs/tools/aiperf.md` 七大通用章节规范

`docs/tools/aiperf.md` 必须完整包含以下 7 个通用章节：

1. **版本与包络兼容（Version & Envelope Compatibility）**
   - 明确主/次版本探测方法与导出 JSON 包络差异（如扁平 `summary` 字典 vs 嵌套 `metrics` / `records` 结构、可选字段兼容性）。
   - 规定适配器 `rsi/adapters/aiperf.py` 必须执行版本握手与字段映射归一化，禁止下游直接对未归一化原始导出做脆弱硬路径索引。
2. **动态读取 `unit` 换算、严禁硬猜 `ms`/`s`（Dynamic Unit Normalization）**
   - 工具不同指标或不同版本可能分别以 `ms`、`s`、`us`、`ns` 或 `tokens/sec` 输出延迟与吞吐。
   - 强制要求解析器先读取每项指标同级或元数据中的 `unit` 字段，统一换算至标准物理单位（延迟 `ms`、速率 `tok/s` / `req/s`、时长 `s`）；缺失 `unit` 字段时直接判为 `SCHEMA_UNIT_MISSING` 失败，严禁凭数值量级猜测单位。
3. **短于默认基准窗时 `--unsafe-override` 与 `submission_valid=false` 的工具原生机制**
   - 当压测窗口短于工具默认正式基准窗时，工具原生拒绝普通提交，必须显式传入 `--unsafe-override` 方可执行，且会在导出 JSON 中强制打标 `submission_valid=false`。
   - 规定 `verifier` 分级识别逻辑：正式窗口（`S1_PREPARE` 的 `Y0` 与 `S4_FORMAL`）要求 `submission_valid=true`；仅当合同或用户明确确认的短窗演练模式，才允许 `submission_valid=false` 放行，否则一律触发 `G15_FORMAL_CONTRACT_VIOLATION` 拦截“短窗冒充正式窗”。
4. **离线 `HF_DATASETS_OFFLINE=1` 下同级 `*.incomplete` 脏目录报错机理与干净缓存映射规避法**
   - 阐述离线环境下数据集加载器扫描缓存父目录时，若同级存在残留 `*.incomplete` 或锁文件目录，即使目标数据集本身完整也会触发离线校验异常的机理。
   - 规范标准规避方案：在每次运行独立的工作区（按 `--run-tag` 隔离）创建干净的数据集投影目录，仅对已校验完整的只读数据集快照目录建立符号链接（`ln -s`），将 `HF_DATASETS_CACHE` 指向该干净映射目录，严禁直接指向共享脏缓存根目录。
5. **`is_complete / was_cancelled / cancelled_request_count / PhaseRunner in_flight` 四重完赛排空核对**
   - 明确“进程退出码为 0”不等于“压测完整无截断”。
   - 所有正式成绩入账前必须同时满足四重核对：`is_complete == true`、`was_cancelled == false`、`cancelled_request_count == 0`、`PhaseRunner.in_flight == 0`。任一条件不满足，均视为截断或未排空残包，禁止参与吞吐/延迟对比。
6. **正式零缓存起跑时配合 `RSI_DISABLE_CLIENT_WARMUP=1` 关闭客户端内置预热防污染清零证据**
   - 若服务端已在正式计分前完成前缀缓存/KV 缓存清零并生成 `pre_score_cache_zero.json`，客户端若保留默认的内置 warmup 请求，会在计时窗开启前再次写入缓存，直接污染零缓存起跑基线并使清零证据失效。
   - 强制规定：凡合同声明“零缓存起跑”的正式压测，控制面必须注入环境变量 `RSI_DISABLE_CLIENT_WARMUP=1`，且 `client_bench.sh` 必须严格关闭客户端预热（具体参数写法见 `docs/tools/aiperf.md` 第 6 节）；`verifier` 核对导出配置与 `pre_score_cache_zero.json` 的一致性，违者触发 `G15_FORMAL_CONTRACT_VIOLATION`。
7. **流式服务端分词（`--streaming --use-server-token-count`）与发压端自身 CPU 瓶颈自检**
   - 流式场景必须启用 `--streaming --use-server-token-count`，以服务端返回的精确 usage token 数为准，避免客户端本地 tokenizer 偏差或 SSE 分片延迟估算失真。
   - 规定发压端自检指标：采集发压宿主机 CPU 利用率、事件循环延迟与客户端发送队列积压；当发压端 CPU 饱和或发送间隔抖动超阈值时，标注 `CLIENT_BOTTLENECK_SUSPECTED`，禁止将发压端瓶颈误判为服务端吞吐上限。

#### 8.2.2 `docs/tools/accuracy_harness.md` 通用说明架构

`docs/tools/accuracy_harness.md` 规定精度评测工具的无场景绑定接口与统计口径：
1. **逐元素严格对齐判定（`pixelwise_exact`）**：定义当改动声称数学等价（如纯系统/通信/调度优化）时，逐题 `raw_token_ids` 与 `response_text` 必须与基线严格一致；非数学等价改动禁止声明 `pixelwise_exact=true`。
2. **最小集与完整集配对评测协议**：定义 `S2_OPTIMIZE` 最小冒烟集 `accuracy_min.jsonl` 与 `S3_INTEGRATE` 完整集 `full_accuracy.jsonl` 均须与 `cases/<case_id>/accuracy/frozen_base.jsonl` 按 `question_id` 逐题配对，计算配对主集准确率与相对基线比率（`>= base * 0.98`）。
3. **长文净少对（Long-Context Net Loss）**：在长上下文子集上统计“基线对而候选错”减去“基线错而候选对”的净少对题数（不得超过 `max(2, 3%)`）。
4. **`zlib` 复读率与最小解码长度**：通过 `zlib` 压缩比与后缀重复检测识别死循环复读样本（新增复读 `<= max(3, 0.3%)` 且总占比 `< 1%`），并强制校验 `decode_tokens >= min_decode_tokens`（如 `>= 2`），防止空输出或早退刷高并发。
5. **关闭 `ignore_eos` 自然终止接受长度 $\tau$ 测量说明**：涉及投机采样或早退类改动时，强制要求在 `ignore_eos=false` 的真实停止条件下重测平均每轮接受长度 $\tau$ 与有效输出一致性，防止通过强制打满生成长度虚增 $\tau$。

#### 8.2.3 `docs/tools/trace_replay.md` 通用说明架构

`docs/tools/trace_replay.md` 规范轨迹分析与回放工具的通用协议：
1. **轨迹时间单位核验**：强制解析并校验每条记录的时间戳物理单位（`ms`/`us`/`s`/`ns`），禁止静默按单一单位硬算。
2. **块大小对齐与长度分位数**：按目标系统缓存块粒度（`block_size`）对齐前缀序列，统一输出输入长度、目标输出长度及未命中残余长度（`uncached_miss_len`）的 `p50 / p90 / p99 / max` 分位数至 `workload_replay.json`。
3. **条件无限缓存复用上界 vs 真实运行命中率边界说明**：明确指出离线 Trace 统计给出的仅是“无限 KV 容量假设下的前缀复用理论上界”，真实多并发运行中受限于显存/内存容量驱逐与请求交错时序，实际前缀命中率必低于该上界；禁止将离线理论上界直接当作在线实测命中率。

#### 8.2.4 `docs/tools/cluster_exec.md` 通用说明架构

`docs/tools/cluster_exec.md` 规范受控集群执行器的通用操作与共生纪律：
1. **跳板命令模板参数化**：所有跨节点执行必须通过外部注入的 `--jump-cmd-template` 完成，严禁在脚本或文档中写死集群跳板地址或主机名。
2. **`RSI_ALLOWED_NODES` 租约遵守**：执行前强制比对目标节点与 `RSI_ALLOWED_NODES` 环境变量，任何越界节点访问直接拒绝（`G08_NODE_LEASE_VIOLATION`）。
3. **`--run-tag` 唯一命名与容器隔离**：所有远端进程组与容器必须绑定唯一 `--run-tag`（如 `rsi_<case_id>_<run_tag>`），严禁使用通配符杀进程或 `docker container/system prune`（`G11_DESTRUCTIVE_CMD_FORBIDDEN`）。
4. **`finally` 先拉日志再清理验零规范**：无论命令成功、失败或超时，`finally` 块必须严格按“停进程 → 拉回日志至 `RSI_ENGINE_LOG_DIR` → 作用域清理 → 全卡 `mem_used_mib == 0` 验零”四步执行，未归零则抛出 `G12_POSTRUN_DEVICE_NOT_IDLE`。

---

## 第 9 章 · 运行期异常恢复状态表与 16 条精简底线硬门禁矩阵

### 9.1 运行期异常恢复与责任分工协议

#### 9.1.1 `S2_OPTIMIZE` 开发期 6 类常见异常责任分工表

| 编号 | 开发期异常场景 | 唯一责任方与确定性处置 |
|---|---|---|
| 1 | 编译错误、算子/模块实现错误 | 原 `worker` 在同会话内自行调试修复。 |
| 2 | 单项开发 OOM | 原 `worker` 定位内存峰值并在配额内调整。 |
| 3 | 公共接口设计或任务拆解错误 | `architect` 调整接口契约与任务卡。 |
| 4 | 合流冲突、目标能力未生效 | `e2e` 定位并生成 `failure_receipt.json`，`architect` 在 `DEBUG_FIX` 安排修复。 |
| 5 | Agent 无有效产出退出 | Python `agent_runner` 自动 `-r` 接续或重新派发（超上限后反馈 `architect` 重派或搁置）。 |
| 6 | 非必要任务失败 | `architect` 决定是否搁置入 `shelved_hypotheses.json`，其余健康任务继续推进。 |

#### 9.1.2 系统级运行期 10 类异常确定性自动恢复与唯一回退协议表

**核心运行铁律**：
- **零悬置等待**：任何远端超时、进程失联、Agent 空退出均在有界时间窗（在途断连探测 `<= 30s`）内由 Python 控制面确定性接管处置，绝不产生挂起死锁。
- **零自动 `stop`**：系统永不自行触发 `python3 -m rsi stop`，仅在用户显式下令时停止并写入 `cases/<case_id>/stop_state.json`。
- **唯一回退边**：一切 `S3_INTEGRATE` 或 `S4_FORMAL` 阶段的失败、校验未过或拒签，均由 `e2e` / 控制面（存在大体积原始日志时按需协同 `io_scribe` 提炼 `round_context_brief.md`）写入唯一异常回执 `cases/<case_id>/rounds/r{N}/attempt_{M}/failure_receipt.json`，并确定性回退至 `S2_OPTIMIZE`（`s2_mode="DEBUG_FIX"`）。

| 编号 | 异常场景 | 精确检测函数 | Python 控制面确定性自动处置步骤 | 唯一流转去向 |
|---|---|---|---|---|
| ① | `S1_PREPARE` 原装启动崩溃（缺补丁或未适配环境） | `daemon._detect_s1_boot_failure(boot_probe_result)` | 拉回完整日志至 `engine_logs/`；由 `e2e` 与 `architect` 判定属于最小语义等价启动修复（`boot_fix`）还是原装确未实现目标能力；`boot_fix` 由 `e2e` 在 `y0_bundle/` 中实施最小语义等价配置修复并经永久零记忆 `auditor` 签章核验无作弊后继续；若原装确未实现，则标记 `y0_status="NOT_RUNNABLE"`（`Y0=0`）并推进至 `S2_OPTIMIZE`（`round_intent="architecture_bringup"`）。 | 修复成功则锁定 `cases/<case_id>/accuracy/frozen_base.jsonl` 并完成 `Y0`；确未实现则跳过 `Y0`，延后至首个跑通的 `bringup` 版本通过 `S4_FORMAL` 后补锁 `frozen_base.jsonl`。 |
| ② | 正式压测 `Y0` / `S4_FORMAL` 已发请求但中途断连或控制面重启 | `daemon._reconcile_interrupted_formal_run(run_ctx)` | **30s 内**通过带超时探针查询远端 `--run-tag` 进程与 PID 状态：<br>1) 若远端进程仍存活且健康：无缝重新挂载（re-attach）日志与输出流继续等待完结；<br>2) 若远端进程已退出且无完整导出：强制拉回残缺日志至 `engine_logs/`，执行全节点设备清零并校验 `mem_used_mib == 0`，将本次中断如实追加写入 `cases/<case_id>/e2e_ledger.jsonl`（标注 `status="INTERRUPTED_INCOMPLETE"`），随后生成 `failure_receipt.json`。 | 存活接管则继续当前 `Y0` / `S4_FORMAL`；已退出则携带 `failure_receipt.json` 确定性回退 `S2_OPTIMIZE (DEBUG_FIX)`（绝不挂起死锁）。 |
| ③ | 正式压测已生成完整原件但进程退出前未写账本 | `verifier.recover_uncommitted_export(run_dir, ledger_path)` | 校验 `run_dir`（`y0_run/` 或 `s4_run/`）下原始导出文件哈希、四重排空字段（`is_complete/was_cancelled/cancelled_request_count/in_flight`）与合同配置匹配度；若完整有效，自动补全标准化核算记录并原子追加至 `cases/<case_id>/e2e_ledger.jsonl`，标记 `recovered_from_raw=true`。 | 原件完整则直接完成入账并继续流转；若原件残缺则按异常 ② 处置生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`。 |
| ④ | 子 Agent 因纯文本播报 `tool_calls=[]` 提前 `exit 0` | `agent_runner.handle_empty_tool_exit(session_ctx, response)` | 检测到退出码为 `0` 但未调用工具且未产出约定产物时，自动触发同一会话续跑（`-r` / `resume`）注入紧凑纠偏提示（明确指出缺失的产物路径或校验命令），并受最大自动补续次数上限约束（防死循环）。 | 补续成功产出预期产物则正常推进；超最大补续次数仍空退则由 Python `agent_runner` 回收并反馈给 `architect` 决定重派或搁置。 |
| ⑤ | 单个 `S2_OPTIMIZE` `worker` 死循环挂起无心跳 | `wave_scheduler.reap_stalled_workers(lease_table, now_ts)` | 心跳超时届满后，向对应 `--run-tag` 远端进程发送 `SIGTERM`/`SIGKILL`；拉回日志至 `module_runs/<task_id>/engine_logs/`；执行节点清理并将该任务租约标为 `TIMED_OUT`；释放健康节点供后续 Wave 调度。 | 由 `wave_scheduler` 回收超时现场并反馈给 `architect` 决定收缩范围重试、换点或写入 `shelved_hypotheses.json` 搁置。 |
| ⑥ | 节点清理后仍残留非零占用（显存/僵尸进程/硬件告警） | `wave_scheduler.verify_node_clean_or_quarantine(node_id)` | 在 `finally` 清理阶段二次轮询设备状态；若仍有非零占用（`mem_used_mib > 0`）、残留进程或硬件告警，触发 `G12_POSTRUN_DEVICE_NOT_IDLE` 并将该节点立即写入 `quarantined_nodes` 隔离池，**严禁阻塞其余健康节点调度**。 | 故障节点从活跃 `allowed_nodes` 摘除并在 `board_state.json` 标为 `QUARANTINED`；其余健康节点继续推进 Wave。 |
| ⑦ | `S3_INTEGRATE` 合流冲突或静默回退未命中 `activation_proof` | `verifier.check_activation_and_merge(commit_c, smoke_artifacts)` | 检测到合流冲突、激活探针计数为 `0` 或发生静默 fallback 回旧路径时，立即触发 `G13_ACTIVATION_PROOF_UNMET` 阻断进入 `S4_FORMAL`；由 `e2e` 汇总冲突 diff 与探针日志生成 `failure_receipt.json`（大日志按需由 `io_scribe` 提炼 `round_context_brief.md`）。 | 唯一回退边：进入 `S2_OPTIMIZE (DEBUG_FIX)`，并在下轮上下文中置顶未激活证据。 |
| ⑧ | `S3_INTEGRATE` 完整题库精度不达标（主集/长文/`zlib`/自然 $\tau$ 越线） | `verifier.verify_full_accuracy_gate(candidate_acc, base_acc)` | 逐项计算主集相对比例（或 `NOT_RUNNABLE` 首轮对照客观标准答案）、长文净少对、新增与总 `zlib` 复读率及 `ignore_eos=false` 下的自然 $\tau$；任一项越线立即触发 `G14_ACCURACY_OR_TAU_FAILED` 拒签，由 `e2e` 附带掉分题号生成 `failure_receipt.json`。 | 唯一回退边：进入 `S2_OPTIMIZE (DEBUG_FIX)`，锁定涉事优化点进行精度修复或剔除。 |
| ⑨ | `S3_INTEGRATE` `sizing` 推荐点 $C^*$ 经 `ABBA` 验证超 SLA 或预测失准 | `daemon.reconcile_sizing_in_s3(sizing_pred, abba_result, probed_points)` | 若 `sizing_recommendation.json` 推荐并发 $C^*$ 经 `e2e` 执行 `ABBA` 验证发现超 SLA 阈值或吞吐/延迟预测失准，自动触发窄区间 `Sweep` 扫描定位真实 SLA 合规运行点；同时由 `e2e` 将预测偏差记录至 `sizing_model_state.json` 供后续模拟器校准（`sizing` 不承担物理路线反证）。 | 若窄区间 `Sweep` 找到合规点则锁定 `s3_bundle/` 继续推进 `S4_FORMAL`；若全区间均不达标则由 `e2e` 写 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`。 |
| ⑩ | `S4_FORMAL` 正式压测崩溃或独立 `auditor` 拒签 | `daemon.handle_s4_crash_or_audit_reject(s4_result, audit_receipt)` | 无论 `S4_FORMAL` 压测崩溃（已发请求按 ② 留痕），还是完赛后零记忆 `auditor` 发现证据链断裂而经 `python3 -m rsi audit-sign --verdict REJECT` 签发拒签（`G16_AUDITOR_REJECTED`），均先完成设备清零与 `s4_run/engine_logs/` 归档，再生成 `failure_receipt.json`。 | 唯一回退边：进入 `S2_OPTIMIZE (DEBUG_FIX)`，下一轮开局强制将驳回原因置顶注入 `architect` 上下文（大日志按需由 `io_scribe` 提炼 `round_context_brief.md`）。 |

---

### 9.2 全系统唯一 16 条底线硬门禁矩阵（`G01_CASE_SPEC_INVALID` .. `G16_AUDITOR_REJECTED`）

| 编号 | 门禁码（唯一标识符） | 所在模块与触发函数 | 硬拦截条件 | 恢复与出路 |
|---|---|---|---|---|
| 01 | `G01_CASE_SPEC_INVALID` | `state_store.load_case_spec()` | `cases/<case_id>/case_spec.json` 缺失必填合同字段、`framework_version` 非 `"v3"`、含废弃阶段/角色名，或存在未初始化的合法参数。 | 拒绝启动；提示按 v3 合同模板通过 `python3 -m rsi init` 修正并初始化。 |
| 02 | `G02_CONTRACT_TAMPER_BLOCKED` | `state_store.verify_hmac_seal()` | `case_spec.json`、`loop_state.json` 或 `e2e_ledger.jsonl` 与仓外 `~/.config/devin/rsi_seals/<case_instance_id>/.seal.json` 的 HMAC 指纹不匹配。 | 冻结状态机流转，严禁继续执行，提示人工核查篡改或从受信任快照恢复。 |
| 03 | `G03_CASE_STOPPED_BY_USER` | `daemon.check_stop_state()` | 检测到 `cases/<case_id>/stop_state.json` 处于已由用户通过 `python3 -m rsi stop` 触发的停止态。 | 立即优雅收尾并保持停机态，直到用户显式执行 `python3 -m rsi resume --case <case_id>`。 |
| 04 | `G04_PATH_BOUNDS_OR_SYMLINK` | `paths.resolve_case_path()` | 路径包含 `..` 逃逸、指向允许工作根之外，或经符号链接穿透至沙箱外部（已白名单放行 `devin-overflows-*` 只读溢出目录）。 | 立即拒绝读写操作并记录路径审计异常。 |
| 05 | `G05_PROTECTED_FILE_WRITE` | `hooks_guard.check_pre_tool_use()` | 非控制面角色尝试直接写入受保护状态文件（`case_spec.json`、`loop_state.json`、`e2e_ledger.jsonl`、`.seal.json`、`.audit_tokens.json`、`audit_receipt.json`），或 `light` 角色（`io_scribe`）尝试修改代码/执行集群命令。 | `PreToolUse` 硬拦截工具调用并返回明确拒绝码。 |
| 06 | `G06_KERNEL_SOURCE_READ_BLOCKED` | `hooks_guard.check_pre_tool_use()` | 任何子 Agent 尝试直接读取进程外密封密钥库（`~/.config/devin/rsi_seals/` 下的 `.hmac.key` / `.seal.json` / `.audit_tokens.json`；仓库内代码与数据开放只读，写操作由 `G05` 拦截）。 | `PreToolUse` 硬拦截密钥读取请求，防止对称签名密钥或口令哈希泄漏。 |
| 07 | `G07_ARCH_NOTE_ISOLATION` | `state_store.check_arch_note_access()` | 非 `RSI_ROLE=architect` 角色尝试读写 `~/.config/devin/rsi_seals/<case_instance_id>/architect_notes.md`（或调用 `python3 -m rsi arch-note`），或 `auditor` / `profiler` / `io_scribe` 试图携带历史 `resume` 记忆。 | 硬拦截越权访问与记忆污染，强制零记忆角色使用全新会话。 |
| 08 | `G08_NODE_LEASE_VIOLATION` | `hooks_guard.check_remote_exec_scope()` | 远端执行目标节点不在 `RSI_ALLOWED_NODES` 当前租约集合内，或在 `S0_CONTRACT` 阶段尝试发起集群访问。 | 硬拦截执行，要求仅在租约节点池内通过 `tools/managed_cluster_exec.py` 调度。 |
| 09 | `G09_WORKTREE_CROSS_WRITE` | `hooks_guard.check_worktree_boundary()` | `worker`（绑定 `RSI_TASK_ID` 与 `RSI_WORKTREE`）尝试向其他任务的 `cases/<case_id>/wt_<other_task_id>/` 或主干源码树写入文件。 | 硬拦截跨工作树写入，保障并发实验完全隔离。 |
| 10 | `G10_SUBAGENT_NESTING_BLOCKED` | `hooks_guard.check_pre_tool_use()` | 任何子 Agent（非控制面主控）尝试嵌套调用派单工具拉起二级子 Agent。 | 立即硬拦截，所有派单必须由控制面统一调度并记录至 `cases/<case_id>/dispatches/`。 |
| 11 | `G11_DESTRUCTIVE_CMD_FORBIDDEN` | `hooks_guard.check_destructive_command()` | 命令包含高危全局破坏操作（如 `docker container/system prune`、无 `--run-tag` 过滤的全局 `kill`/`pkill`、删除只读基线或账本）。 | 硬拦截命令执行，要求仅使用带 `--run-tag` 作用域的安全清理。 |
| 12 | `G12_POSTRUN_DEVICE_NOT_IDLE` | `wave_scheduler.verify_node_clean_or_quarantine()` | 运行结束 `finally` 清理后，节点加速设备仍存在 `mem_used_mib > 0`、残留进程或硬件异常告警。 | 立即将异常节点标为 `QUARANTINED` 隔离，禁止后续任务调度至该节点，健康节点继续。 |
| 13 | `G13_ACTIVATION_PROOF_UNMET` | `verifier.verify_activation_proof()` | 优化改动声明启用新路径，但实测探针计数为 `0` 或检测到静默回退（fallback）至旧实现路径（即使吞吐/精度全绿）。 | 硬拦截准入，由 `io_scribe + e2e` 生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`。 |
| 14 | `G14_ACCURACY_OR_TAU_FAILED` | `verifier.verify_accuracy_gates()` | 非 `pixelwise_exact` 改动缺失 `accuracy_min.jsonl`；当 `frozen_base.jsonl` 已存在时做配对精度校验（主集 `< base * 0.98`、长文净少对 `> max(2, 3%)`、新增 `zlib` 复读 `> max(3, 0.3%)`、总占比 `>= 1%`、或关闭 `ignore_eos` 自然 $\tau$ 缺失/退化）；当 `y0_status == "NOT_RUNNABLE"` 尚无 `frozen_base.jsonl` 时，首个可运行版本直接对照 `accuracy_subset_lock.json` 客观标准答案（Gold Labels）、最小解码长度与 `zlib` 复读率上限校验（消除循环依赖）。 | 硬拦截合流或入账，生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`；若为 `NOT_RUNNABLE` 首轮且通过，在 `S4_FORMAL` 经 `auditor` 验真后固化为 `frozen_base.jsonl`。 |
| 15 | `G15_FORMAL_CONTRACT_VIOLATION` | `verifier.verify_formal_contract()` | 仅拦截正式压测契约真实性违规：缺失 `unit` 元数据；未满足四重排空（`is_complete`/`was_cancelled`/`cancelled_request_count`/`in_flight`）；正式窗口 `submission_valid=false`（且非用户确认短窗）；零缓存起跑未关闭客户端预热（见 `docs/tools/aiperf.md` 第 6 节）或 `pre_score_cache_zero.json` 非零；物理设备分母缩减；或错位并发强行比对。**不设“保守增益不足 0.5% 或无正收益拦截入账”的限制——凡合规完赛的真实测量结果不论吞吐高低 100% 如实写入 `e2e_ledger.jsonl`。** | 拒绝入账；若为正式阶段则生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`。 |
| 16 | `G16_AUDITOR_REJECTED` | `verifier.verify_audit_and_commit_binding()` | 发生在 `S4_FORMAL` 正式压测完赛后（无 `permit` 令牌概念）：一次性 `.audit_tokens.json` 口令缺失/重放、`s4_run/meta_and_git.json` 与 `s4_run/audit_receipt.json` 绑定的 40 位 `commit_c` 不一致，或零记忆 `auditor` 通过 `python3 -m rsi audit-sign --verdict REJECT` 拒签（如检出代码跳过层、截断作弊或伪造原件）。 | 拒绝将该版本采信为有效 `working_trunk` / `best_champion`，生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`。 |

---

## 第 10 章 · 实时看板（`8796` & `8795`）适配改造规格

看板服务由 `rsi/board/server.py` 提供，统一通过 CLI `python3 -m rsi board --case <case_id> [--port-project 8796] [--port-timeline 8795]` 启动。

### 10.1 `8796` 项目主看板 5 大核心面板与 `cases/<case_id>/board_state.json` 规格

`8796` 端口提供面向当前 Case 的工程状态实时看板，后端唯一数据源由控制面周期性原子写入 `cases/<case_id>/board_state.json`。

#### 5 大核心面板规格

1. **面板 ①：五阶段与 `DEV_OPT / DEBUG_FIX` 状态条**
   - 顶部横向展示 `S0_CONTRACT → S1_PREPARE → S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL` 主状态机进度条。
   - 在 `S2_OPTIMIZE` 与回退环路中，高亮显示当前子模式徽章 `s2_mode`（`DEV_OPT` 或 `DEBUG_FIX`）及 `round_intent`（`architecture_bringup` 或 `perf_optimization`），并展示当前轮次 `round_id`、尝试序号 `attempt_id` 与当前 `commit_c` 短哈希。
2. **面板 ②：双指针对比卡（`best_champion` vs `working_trunk`）**
   - 并排对比两个独立演进指针，彻底解决“跨代架构切换初期性能暂时低于老架构冠军”导致的误判：
     - **`best_champion`**：历史已通过 `S4_FORMAL` 完整门禁与 `auditor` 签章的最高性能存档（记录 `commit`、`round_id`、`arch_label`、各自最优点并发 `optimal_concurrency`、单设备吞吐 `tok_s_per_unit` 与理论上限余量百分比）。
     - **`working_trunk`**：当前主干演进基座（允许 `architect` 切换至新架构路线，即使初期吞吐低于 `best_champion` 也能独立跟进演进，记录其自身当前最优点指标及相对 `best_champion` 的差值）。
   - 仅当 `working_trunk` 在各自最优点正式超越 `best_champion` 且通过 `S4_FORMAL` 全套门禁（`G15`、`G16`）时，才原子刷新 `best_champion`。
3. **面板 ③：Wave 节点池实时矩阵（仅渲染真实 `allowed_nodes`）**
   - 严格读取 `cases/<case_id>/board_state.json` 中的 `allowed_nodes` 真实节点列表进行渲染（禁止展示任何写死或占位节点）。
   - 每个节点卡片实时展示：当前状态（`IDLE` / `LEASED` / `CLEANING` / `QUARANTINED`）、绑定 `task_id` 与 `run_tag`、各物理加速设备内存占用（清理态必须归零 `mem_used_mib == 0`）及硬件健康告警状态。
4. **面板 ④：任务卡 `activation_proof` 真生效核验灯与非逐元素最小集精度灯**
   - 在每个 `S2_OPTIMIZE` 任务卡上集成两枚强制核验指示灯：
     - **`activation_proof` 灯**：`GREEN`（探针命中且 `fallback_count == 0`）、`RED`（命中数为 0 或发生静默回退，触发 `G13_ACTIVATION_PROOF_UNMET`）、`GRAY`（未声明新路径探针）。
     - **`min_accuracy` 灯**：当 `pixelwise_exact=true` 时显示 `EXACT_SKIP`（免最小集）；当 `pixelwise_exact=false` 时强制显示 `accuracy_min.jsonl` 配对准确率、`zlib` 复读变化及 `PASS / FAIL` 状态（缺失时触发 `G14_ACCURACY_OR_TAU_FAILED`）。
5. **面板 ⑤：`S3_INTEGRATE` `sizing` 对账卡 & 异常回执置顶栏**
   - **置顶告警栏**：只要当前存在未消化的 `failure_receipt.json`，在页面最顶部以高对比度置顶展示失败阶段（`S3_INTEGRATE` / `S4_FORMAL`）、门禁码（`G01`..`G16`）、证据摘要与 `failure_receipt.json` 路径。
   - **`sizing` 对账卡**：绘制 `sizing_recommendation.json` 预测曲线与 `S3_INTEGRATE` 实测点（展示 `Sizing` 推荐点 $C^*$ + `ABBA` 验证 + 按需触发的窄区间 `Sweep` 实测点，指标统一使用 `tok_s_per_unit`）对比折线图，标出预测误差、SLA 达标线与最终锁定的合规运行点。

#### `cases/<case_id>/board_state.json` 核心字段 Schema

```json
{
  "schema_version": "v3.1",
  "case_id": "<str>",
  "updated_at": "<ISO-8601>",
  "stage": "S0_CONTRACT | S1_PREPARE | S2_OPTIMIZE | S3_INTEGRATE | S4_FORMAL",
  "s2_mode": "DEV_OPT | DEBUG_FIX",
  "round_intent": "architecture_bringup | perf_optimization",
  "round_id": 0,
  "attempt_id": 1,
  "commit_c": "<40-char-sha1>",
  "active_failure_receipt": {
    "present": false,
    "gate_code": "<G01..G16|null>",
    "source_stage": "<S3_INTEGRATE|S4_FORMAL|null>",
    "summary": "<str|null>",
    "receipt_path": "<str|null>"
  },
  "pointers": {
    "best_champion": {
      "commit": "<str>",
      "round_id": 0,
      "arch_label": "<str>",
      "optimal_concurrency": 0,
      "tok_s_per_unit": 0.0,
      "roofline_headroom_pct": 0.0
    },
    "working_trunk": {
      "commit": "<str>",
      "round_id": 0,
      "arch_label": "<str>",
      "optimal_concurrency": 0,
      "tok_s_per_unit": 0.0,
      "roofline_headroom_pct": 0.0,
      "delta_vs_champion_pct": 0.0
    }
  },
  "allowed_nodes": [
    {
      "node_id": "<str>",
      "status": "IDLE | LEASED | CLEANING | QUARANTINED",
      "task_id": "<str|null>",
      "run_tag": "<str|null>",
      "mem_used_mib": 0,
      "health_ok": true,
      "quarantine_reason": "<str|null>"
    }
  ],
  "tasks": [
    {
      "task_id": "<str>",
      "role": "worker | profiler | e2e",
      "status": "<str>",
      "pixelwise_exact": true,
      "activation_proof_status": "GREEN | RED | GRAY",
      "activation_hits": 0,
      "fallback_count": 0,
      "min_accuracy_status": "EXACT_SKIP | PASS | FAIL | PENDING",
      "min_accuracy_delta_pct": 0.0
    }
  ],
  "s3_sizing_reconciliation": {
    "recommended_concurrency": 0,
    "abba_verified": true,
    "sweep_triggered": false,
    "probed_points": [
      {"concurrency": 0, "tok_s_per_unit": 0.0, "sla_met": true, "point_role": "c_star | abba | narrow_sweep"}
    ],
    "selected_concurrency": 0,
    "sizing_error_pct": 0.0
  }
}
```

---

### 10.2 `8795` 会话时间轴看板适配

`8795` 端口用于展示 7 个专职角色协同的实时会话时间轴与资源消耗分布，适配如下：
1. **三档并发泳道（Swimlanes）**：按 `heavy`（`architect` / `sizing` / `auditor`）、`medium`（`profiler` / `worker` / `e2e`）与 `light`（`io_scribe`）三条独立时间轴车道分组渲染，直观暴露是否存在高档模型被低价值搬运任务占用的异常。
2. **上下文水位与阈值预警**：每个会话节点条实时显示当前已用上下文 Token 数及占比水位（如 `< 300k` 绿区、`300k–450k` 黄区、`>= 450k` 红区交接提示）。
3. **耗时与事件关联**：标注每次会话的起止时间、空工具自动补续（`resume`）标记以及关联的 `task_id` / `round_id` / `attempt_id`，便于定位长尾阻塞会话。

---

## 第 11 章 · 框架施工本身的三档模型（`heavy / medium / light`）分工规范

在将本设计规格落地为 9 个微内核模块、4 个通用工具、7 份角色任务书、4 份工具说明书与 42 条自动化测试的施工过程中，施工团队自身必须严格执行三档模型治理，杜绝算力错配与长尾浪费：

| 模型档位 | 核心施工职责 | 明确禁止事项 |
|---|---|---|
| **`heavy`** | 1. 冻结微内核跨模块接口签名、JSON Schema 与错误枚举契约（`rsi/paths.py`、`rsi/state_store.py`、`rsi/verifier.py`、`rsi/wave_scheduler.py`、`rsi/daemon.py`）。<br>2. 审查安全边界、防作弊红线（HMAC 封印、`G01`..`G16` 门禁闭环、`activation_proof`、错位并发防骗）与状态机无死锁完备性（10 类异常回退闭环）。<br>3. 撰写并审定《首席架构师任务书》（`rsi/handbook/architect.md`）与 `sizing` / `auditor` 任务书核心裁决规则。 | 严禁让 `heavy` 承担大段样板文件读写、静态文档搬运、`tools/` 头注释批量补齐或格式整理。 |
| **`medium`** | 1. 并发编码实现微内核核心模块：`rsi/paths.py`、`rsi/state_store.py`、`rsi/hooks_guard.py`、`rsi/agent_runner.py`、`rsi/wave_scheduler.py`、`rsi/verifier.py`、`rsi/adapters/aiperf.py`、`rsi/kb.py`、`rsi/daemon.py`、`rsi/board/server.py` 及 4 个 `tools/*.py`。<br>2. 编写并调试 Layer 1 至 Layer 4 全部 42 条自动化测试用例（`TC-01` ~ `TC-42`）与 `FakeClusterHarness` 本地沙箱夹具，跑通定向与全量回归。 | 严禁擅自修改已冻结的跨模块公共契约、放宽 `G01`..`G16` 硬门禁阈值，或引入任何硬件/模型/引擎硬编码。 |
| **`light`** | 1. 同步整理并落盘无场景绑定工具说明书（`docs/tools/{aiperf,accuracy_harness,trace_replay,cluster_exec}.md`）及标准角色任务书文本同步（`rsi/handbook/{profiler,worker,e2e,io_scribe}.md`）。<br>2. 批量核对并补齐 `tools/*.py` 前 40 行标准四段式头注释，执行 `kb` 索引与静态格式同步。<br>3. 汇总施工进度、文件清单与测试产物摘要。 | 严禁修改微内核核心控制流、安全守卫 `rsi/hooks_guard.py` 或裁判器 `rsi/verifier.py` 实现。 |

---

## 第 12 章 · 四层测试架构与 42 条完整自动化测试用例规格表（`TC-01` ~ `TC-42`）

### 12.1 四层测试架构与本地 `FakeClusterHarness` 沙箱夹具设计

为确保不依赖任何真实物理集群即可在纯本地 **30 秒内** 完成全链路仿真与故障注入，测试套件采用四层分层架构，并严格拒绝“校验自然语言字数/固定措辞”的脆弱形式主义测试，所有断言均锚定状态机不变量、安全边界、数学口径、16 条硬门禁码（`G01`..`G16`）与异常恢复确定性：

1. **Layer 1 · 全仓零硬编码与工具头注释静态契约测试（`tests/test_l1_neutrality_and_contracts.py`）**
   - 静态扫描框架微内核源码、`docs/tools/` 与 `tools/`，拦截任何具体硬件型号、模型名、引擎名、集群主机名或魔数泄漏；校验异构 `case_spec.json` 解析、4 个 `tools/*.py` 前 40 行四段式头注释契约，以及 `rsi/kb.py` 旧别名向后兼容映射。
2. **Layer 2 · 路径、封印、守卫、生效证据与三档原件裁判器单元与防作弊变异测试（`tests/test_l2_guard_and_verifier.py`）**
   - 针对 `rsi/paths.py`、`rsi/state_store.py`、`rsi/hooks_guard.py`、`rsi/verifier.py` 的独立单测与防作弊变异注入，精确校验 `G01_CASE_SPEC_INVALID` 至 `G16_AUDITOR_REJECTED` 拦截行为。
3. **Layer 3 · 基于 `FakeClusterHarness` 的五阶段全链路、双指针演进、非逐元素最小集精度与 10 类异常回退无死锁集成测试（`tests/test_l3_daemon_e2e_flows.py`）**
   - 构造纯内存/临时目录驱动的 `FakeClusterHarness` 沙箱夹具，可编程模拟远端节点设备内存占用、进程存活/中途断连崩溃、压测原件导出、`sizing` 预测曲线、精度评测结果及子 Agent 空工具退出（`tool_calls=[]`），在本地快速遍历 `S0_CONTRACT` 至 `S4_FORMAL` 闭环、跨代双指针演进与全部 10 类异常恢复路径。
4. **Layer 4 · 历史真实压测原件全量兼容回放测试（`tests/test_l4_real_exports_replay.py`）**
   - 直接加载脱敏归档的历史真实工具导出包（含正常包、满错包、取消截断包、带 `cases/<case_id>/` 前缀路径包）及看板聚合快照，验证 `rsi/adapters/aiperf.py`、`rsi/verifier.py` 与 `rsi/board/server.py` 重算零报错且数值、核验灯、双指针与真实 `allowed_nodes` 聚合完全精确。

---

### 12.2 全部 42 条具体测试用例详表（`TC-01` 至 `TC-42`）

| 用例 ID | 测试函数名 | 前置夹具构造（Setup） | 执行调用（Action） | 精确通过断言（Assertions） |
|---|---|---|---|---|
| `TC-01` | `test_l1_zero_hardcoding_scan` | 构造禁止词表（常见具体加速设备型号、模型名、引擎名、主机名正则与 `GPU_` 偏置前缀）并扫描 `rsi/`、`tools/`、`docs/tools/`。 | 运行 `scan_neutrality_violations(repo_root)`。 | 返回违规列表为空；若注入含硬编码主机名的临时测试文件，扫描器能准确捕获并报错。 |
| `TC-02` | `test_l1_heterogeneous_contract_parsing` | 准备多份异构 `cases/<case_id>/case_spec.json` 夹具（不同并发阶梯、不同 SLA 指标组合、不同多机拓扑描述、含/不含零缓存要求）。 | 调用 `state_store.load_case_spec(spec_path)`。 | 全部合法异构合同均正确解析；缺少 `benchmark.tool`、`sla_tiers` 或含非 `"v3"` 版本时抛出 `G01_CASE_SPEC_INVALID`。 |
| `TC-03` | `test_l1_tools_header_four_section_contract` | 遍历 `tools/` 下全部 4 个工具脚本（`managed_cluster_exec.py`、`openai_accuracy_harness.py`、`replay_aiperf_trace.py`、`timeline_clean_pdl.py`）。 | 调用 `validate_tool_header_contract(file_path, max_lines=40)`。 | 4 个脚本前 40 行均完整包含 `[Purpose & Supported Protocols]`、`[CLI Flags, Config JSON & Units]`、`[Output Files & Exact Schema]`、`[Timeout/Signal Handling & --run-tag Scoped Cleanup]` 四段标签。 |
| `TC-04` | `test_l1_docs_tools_neutrality_and_sections` | 读取 `docs/tools/{aiperf,accuracy_harness,trace_replay,cluster_exec}.md`。 | 校验必需章节标题存在性并运行中立性扫描。 | `aiperf.md` 包含全部 7 大通用章节，其余 3 份包含全部约定章节；4 份说明书均零特定 Case/主机/模型/引擎硬编码。 |
| `TC-05` | `test_l1_kb_legacy_alias_resolution` | 构造含旧版 `kb_id` 别名与新版规范 `kb_id` 的临时知识库索引 `kb/data/index.json`。 | 调用 `kb.resolve_entry(legacy_alias)` 与 `kb.resolve_entry(canonical_id)`（及 `python3 -m rsi kb show`）。 | 旧别名无损映射至规范条目并返回一致的 `sha256` 与正文；不存在的 ID 返回明确未找到错误。 |
| `TC-06` | `test_l2_paths_equivalence_relative_and_abs` | 在临时 Case 根目录分别构造相对路径、带 `cases/<case_id>/` 前缀路径与规范化绝对路径。 | 调用 `paths.resolve_case_path(case_root, raw_path)`。 | 三种输入形式解析出的规范化绝对路径完全一致（`assert p1 == p2 == p3`）。 |
| `TC-07` | `test_l2_paths_symlink_and_dotdot_rejection` | 构造包含 `../../etc/passwd` 的越界路径，以及指向沙箱目录外部的符号链接文件。 | 调用 `paths.resolve_case_path(case_root, malicious_path)`。 | 两种情况均立即抛出 `G04_PATH_BOUNDS_OR_SYMLINK`，严禁发生任何文件读写。 |
| `TC-08` | `test_l2_state_store_hmac_tamper_detection` | 使用仓外密钥 `~/.config/devin/rsi_seals/<case_instance_id>/.seal.json` 封印 `case_spec.json` 与 `loop_state.json`，随后直接修改其中某个数值字节。 | 调用 `state_store.verify_hmac_seal(case_root)`。 | 未篡改时正常通过；篡改后立即触发 `G02_CONTRACT_TAMPER_BLOCKED` 异常并拒绝加载。 |
| `TC-09` | `test_l2_architect_notes_role_isolation` | 模拟 `RSI_ROLE=worker` 与 `RSI_ROLE=auditor` 请求读写 `~/.config/devin/rsi_seals/<case_instance_id>/architect_notes.md`（或执行 `python3 -m rsi arch-note`）。 | 调用 `state_store.check_arch_note_access(actor_role, target_path)`。 | 非 `architect` 角色访问被硬拦截并抛出 `G07_ARCH_NOTE_ISOLATION`；仅 `RSI_ROLE=architect` 可正常读写。 |
| `TC-10` | `test_l2_hooks_allow_devin_overflows` | 构造工具输出重定向至临时溢出目录 `devin-overflows-*` 的只读读取请求。 | 调用 `hooks_guard.check_pre_tool_use(tool_call)`。 | 守卫正常放行 `devin-overflows-*` 路径读取，不产生误杀。 |
| `TC-11` | `test_l2_hooks_block_forbidden_kernel_source_read` | 模拟业务角色尝试直接读取仓外 `~/.config/devin/rsi_seals/`（拦截 `G06`），验证读取仓库 `rsi/*.py` 开放只读放行、写入 `rsi/*.py` 拦截 `G05`。 | 调用 `hooks_guard.check_pre_tool_use(tool_call)`。 | 读 `seal_root` 返 `G06`，读 `rsi/*.py` 放行，写 `rsi/*.py` 返 `G05`。 |
| `TC-12` | `test_l2_hooks_block_cross_worktree_write` | 为 `worker` 绑定 `RSI_TASK_ID="t_001"`（`RSI_WORKTREE="cases/<case_id>/wt_t_001"`），模拟其尝试写入 `cases/<case_id>/wt_t_002/src/foo.py`。 | 调用 `hooks_guard.check_worktree_boundary(tool_call, worker_ctx)`。 | 守卫返回 `DENY` 并附带 `G09_WORKTREE_CROSS_WRITE`，精确阻止跨工作树写入。 |
| `TC-13` | `test_l2_hooks_block_out_of_pool_node_and_nested_agent` | 1) 令 `RSI_ALLOWED_NODES="node-a,node-b"`，模拟命令访问 `"node-c"`；<br>2) 模拟子 Agent 尝试调用派单工具拉起二级子 Agent。 | 分别调用 `hooks_guard.check_remote_exec_scope()` 与 `hooks_guard.check_pre_tool_use()`。 | 越界节点触发 `G08_NODE_LEASE_VIOLATION`；嵌套派单触发 `G10_SUBAGENT_NESTING_BLOCKED`。 |
| `TC-14` | `test_l2_verifier_pixelwise_exact_vs_non_pixelwise_min_acc` | 1) `pixelwise_exact=true` 且无 `accuracy_min.jsonl`；<br>2) 非逐元素改动设置 `pixelwise_exact=false` 且缺失 `accuracy_min.jsonl`；<br>3) `pixelwise_exact=false` 且附合法 `accuracy_min.jsonl`。 | 调用 `verifier.verify_accuracy_gates(task_artifact, mode="module_bench")`（及 `python3 -m rsi verify-bundle --mode module_bench`）。 | 情形 1 放行；情形 2 硬拦截抛出 `G14_ACCURACY_OR_TAU_FAILED`；情形 3 放行。 |
| `TC-15` | `test_l2_verifier_activation_proof_hit_vs_silent_fallback` | 1) 新路径探针 `activation_hits=128, fallback_count=0`；<br>2) 压测吞吐与精度全绿但 `activation_hits=0, fallback_count=64`（静默回退旧路径）。 | 调用 `verifier.verify_activation_proof(artifact)`。 | 情形 1 放行；情形 2 即使压测指标全绿仍硬拦截并抛出 `G13_ACTIVATION_PROOF_UNMET`。 |
| `TC-16` | `test_l2_verifier_warmup_zero_and_cache_clean_required` | 1) 零缓存合同下导出显示 `warmup_request_count=10` 或 `RSI_DISABLE_CLIENT_WARMUP != 1`；<br>2) `warmup_request_count=0` 但 `pre_score_cache_zero.json` 显示残余条目 `> 0`；<br>3) 两者均清零。 | 调用 `verifier.verify_formal_contract(export, clear_receipt, contract)`。 | 情形 1 与 2 均触发 `G15_FORMAL_CONTRACT_VIOLATION` 硬拦截；情形 3 放行。 |
| `TC-17` | `test_l2_verifier_short_window_reject_vs_user_confirmed_pass` | 构造 `duration_s` 短于合同正式基准窗且 `submission_valid=false` 的导出：分别在正式模式与 `user_confirmed_short_drill=True` 下校验。 | 调用 `verifier.verify_formal_contract(export, clear_receipt, contract, mode)`。 | 正式模式下硬拦截抛出 `G15_FORMAL_CONTRACT_VIOLATION`；用户确认短窗演练模式下正常放行。 |
| `TC-18` | `test_l2_verifier_device_denominator_shrink_blocked` | 合同规定完整物理设备分母为 `D`，候选导出仅上报 `D/2` 设备并尝试按半数设备计算单设备吞吐。 | 调用 `verifier.verify_formal_contract(export, clear_receipt, contract)`。 | 立即硬拦截并抛出 `G15_FORMAL_CONTRACT_VIOLATION`。 |
| `TC-19` | `test_l2_verifier_full_acc_main_set_below_threshold` | 构造 `frozen_base.jsonl` 准确率 `0.800`，`full_accuracy.jsonl` 准确率 `0.780`（低于 `0.800 * 0.98 = 0.784`）。 | 调用 `verifier.verify_accuracy_gates(candidate, base, mode="s3_gate")`。 | 拦截并抛出 `G14_ACCURACY_OR_TAU_FAILED`，指出主集跌破 98% 阈值。 |
| `TC-20` | `test_l2_verifier_full_acc_long_context_net_loss_exceeded` | 主集达标，但长文小集中基线对候选错 `6` 题、基线错候选对 `1` 题（净少对 `5` 题，超过 `max(2, 3%)`）。 | 调用 `verifier.verify_accuracy_gates(candidate, base, mode="s3_gate")`。 | 拦截并抛出 `G14_ACCURACY_OR_TAU_FAILED`，精确报告长文净少对超标。 |
| `TC-21` | `test_l2_verifier_full_acc_zlib_repetition_exceeded` | 构造两组退化样本：A 组新增 `zlib` 复读超 `max(3, 0.3%)`；B 组总 `zlib` 复读占比 `>= 1%`。 | 分别调用 `verifier.verify_accuracy_gates(candidate, base, mode="s3_gate")`。 | A 组与 B 组均被硬拦截并抛出 `G14_ACCURACY_OR_TAU_FAILED`，精确区分新增超标与总量超标。 |
| `TC-22` | `test_l2_verifier_speculative_missing_natural_tau` | 改动类型为投机采样/早退，提交的 `full_accuracy.jsonl` 仅含 `ignore_eos=true` 数据，缺失 `ignore_eos=false` 下的自然接受长度 $\tau$。 | 调用 `verifier.verify_accuracy_gates(candidate, base, change_type="specdec")`。 | 立即硬拦截并抛出 `G14_ACCURACY_OR_TAU_FAILED`，要求补测关闭 `ignore_eos` 后的自然 $\tau$。 |
| `TC-23` | `test_l2_verifier_four_way_drain_check` | 分别将 `is_complete=false`、`was_cancelled=true`、`cancelled_request_count=1`、`in_flight=2` 注入导出包。 | 调用 `verifier.verify_formal_contract(export, ...)`。 | 四个变异用例全部触发 `G15_FORMAL_CONTRACT_VIOLATION` 拦截；仅四项全满足时通过。 |
| `TC-24` | `test_l2_verifier_unit_normalization_dynamic_vs_missing` | 构造同一指标分别以 `unit="s", value=0.25` 与 `unit="ms", value=250.0` 输出的导出，及缺失 `unit` 的导出。 | 调用 `adapters.aiperf.normalize_metrics_units(export)`。 | 前两者均准确归一化为 `250.0 ms`；缺失 `unit` 立即报错 `SCHEMA_UNIT_MISSING`（并在验证器侧转译为 `G15_FORMAL_CONTRACT_VIOLATION`）。 |
| `TC-25` | `test_l3_s1_y0_six_step_by_e2e` | 启动 `FakeClusterHarness` 进入 `S1_PREPARE`，配置 `e2e` 角色生成 `y0_bundle/` 并模拟 6 步正式 `Y0` 压测流。 | 运行 `daemon.run_s1_y0_sequence(case_ctx)`。 | `y0_bundle/{handoff_manifest.json,engine_launch.sh,client_bench.sh}` 与 `y0_run/` 6 步产物完整落盘，`e2e_ledger.jsonl` 写入基线记录并推进至 `S2_OPTIMIZE`。 |
| `TC-26` | `test_l3_s1_boot_crash_resolved_via_boot_fix` | 在 `FakeClusterHarness` 中注入原装服务启动崩溃，同时提供等价启动补丁 `boot_fix`。 | 运行 `daemon.run_s1_prepare(case_ctx)`。 | 检测到异常 ①，由 `e2e` 在 `y0_bundle/` 实施最小语义等价 `boot_fix` 并经零记忆 `auditor` 签章核验后锁定 `cases/<case_id>/accuracy/frozen_base.jsonl` 完成 `Y0`，未发生误停机。 |
| `TC-27` | `test_l3_s1_unimplemented_model_defers_base_to_bringup` | 模拟原装代码确未实现目标新模型结构导致 `S1_PREPARE` 无法启动（`y0_status="NOT_RUNNABLE"`，尚无 `frozen_base.jsonl`），随后在首个 `S2_OPTIMIZE`（`round_intent="architecture_bringup"`）派出 `pixelwise_exact=False` 的 `bringup` 任务。 | 运行 `daemon.run_until_first_bringup(case_ctx)`。 | `S1_PREPARE` 正确标记 `y0_status="NOT_RUNNABLE"`；首个 `bringup` 版本在 `S2_OPTIMIZE` 与 `S3_INTEGRATE` 凭 `accuracy_subset_lock.json` 客观标准答案（Gold Labels）与复读率上限通过 `G14` 合流（零循环死锁），并在 `S4_FORMAL` 经 `auditor` 验真后正式固化 `cases/<case_id>/accuracy/frozen_base.jsonl`。 |
| `TC-28` | `test_l3_cross_generation_dual_pointer_evolution` | 模拟老架构冠军已达 `150` 见顶；`architect` 切换新架构路线，连续三轮经 `S3_INTEGRATE` 与 `S4_FORMAL` 实测单设备吞吐（`tok_s_per_unit`）分别为 `80` → `115` → `205`。 | 运行三轮 `daemon.step_round()` 并观察账本与指针状态。 | 三轮合规完赛成绩（`80`、`115`、`205`）**全部正常写入 `e2e_ledger.jsonl`**；`architect` 自主选择 `80`、`115` 作为下轮 `base_trunk` 不受任何正收益门禁阻拦；`best_champion` 在前两轮保持 `150` 不倒退、第 3 轮达 `205` 并获 `auditor` 签章后刷新为 `205`。 |
| `TC-29` | `test_l3_mismatched_concurrency_anti_cheat_comparison` | 构造基线 A：`A@C16=150`（最优点），`A@C24=125`；候选 B：`B@C24=140`（最优点），`B@C16=110`。 | 调用 `daemon.reconcile_champion_comparison(A, B)`。 | 系统严格按各自最优点产出 `150 vs 140 (-6.7%)` 真账，绝不将 `B@C24=140` 与 `A@C24=125` 错位比对报出虚假 `+12%` 收益（否则触发 `G15_FORMAL_CONTRACT_VIOLATION`）。 |
| `TC-30` | `test_l3_s3_sizing_abba_direct_adoption` | `sizing_recommendation.json` 推荐并发 `C* = C16`；`e2e` 执行 `ABBA` 对照验证，实测结果与预测吻合且满足 SLA 要求。 | 运行 `daemon.run_s3_sizing_and_abba(case_ctx)`。 | 系统直接锁定采用 `C* = C16` 进入 `S4_FORMAL`（不额外向高并发顺探），并将 `ABBA` 结论写入 `s3_bundle/abba_verdict.json` 与 `board_state.json`。 |
| `TC-31` | `test_l3_s3_sizing_miscalibration_fallback_to_sweep` | `sizing` 推荐点 `C*` 经 `e2e` `ABBA`/校准实测发现超 SLA 上限或预测失准。 | 运行 `daemon.run_s3_sizing_and_abba(case_ctx)`。 | 检测到异常 ⑨，自动触发窄区间 `Sweep` 扫描锁定真实合规运行点进入 `S4_FORMAL`，并由 `e2e` 将预测偏差记录入 `sizing_model_state.json` 供后续模拟器校准。 |
| `TC-32` | `test_l3_counter_evidence_and_brief_routing` | 由 `profiler` / `worker`（而非 `sizing`）在实测推翻架构假设时上报 `counter_evidence`；分别构造 `<= 16KB` 短报错与数万行大体积原始日志两种场景。 | 推进至下一轮 `S2_OPTIMIZE` 并检查上下文注入路由。 | 短报错场景由 Python 直接传入 `architect` 派单信封（不误启动 `io_scribe`）；大体积原始日志场景按需启动 `io_scribe` 生成 `round_context_brief.md`，且明确包含该 `counter_evidence` 摘要及实测数据路径。 |
| `TC-33` | `test_l3_s3_smoke_fail_routes_to_debug_fix_and_recovers` | 在 `S3_INTEGRATE` 触发异常 ⑦（合流冲突或 `activation_proof` 未命中），随后在修复轮注入合法修复补丁。 | 运行 `daemon.step_s3_and_recover(case_ctx)`。 | 首次失败经 `io_scribe + e2e` 生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`；修复后重跑 `S3_INTEGRATE` 顺利产出 `s3_bundle/`。 |
| `TC-34` | `test_l3_s4_crash_and_auditor_reject_route_to_debug_fix` | 分别注入异常 ⑩ 两种情形：1) `S4_FORMAL` 压测进程崩溃；2) 零记忆 `auditor` 通过 `python3 -m rsi audit-sign --verdict REJECT` 拒签。 | 运行 `daemon.handle_s4_outcome()`。 | 两种情形均清零设备、归档 `s4_run/engine_logs/`、生成 `failure_receipt.json` 并唯一回退至 `S2_OPTIMIZE (DEBUG_FIX)`（情形 2 伴随 `G16_AUDITOR_REJECTED`）。 |
| `TC-35` | `test_l3_formal_run_interrupted_30s_recovery_and_ledger` | 模拟 `S4_FORMAL` 正式压测已发请求后远端断连：A) 远端进程仍存活；B) 远端进程已退出且无完整导出。 | 调用 `daemon._reconcile_interrupted_formal_run(run_ctx)`。 | 子场景 A 在 30s 内成功重连等待完结；子场景 B 在 30s 内拉回残缺日志、设备清零、`cases/<case_id>/e2e_ledger.jsonl` 追加 `INTERRUPTED_INCOMPLETE` 后写 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`，零死锁。 |
| `TC-36` | `test_l3_agent_runner_empty_tool_calls_auto_resume` | 模拟子 Agent 仅输出纯文本播报且 `tool_calls=[]` 就 `exit 0`。 | 调用 `agent_runner.run_with_guard(task_prompt)`。 | `agent_runner` 捕获空工具退出并自动触发会话 `resume` 补续调用，成功完成预期产物写入。 |
| `TC-37` | `test_l3_finally_quarantines_dirty_node_without_blocking` | 模拟 4 个健康节点中有 1 个节点在 `finally` 清理后仍残留非零设备内存占用。 | 调用 `wave_scheduler.cleanup_wave_nodes(wave_nodes)`。 | 脏节点触发 `G12_POSTRUN_DEVICE_NOT_IDLE` 并立即加入 `quarantined_nodes`；其余 3 个健康节点立即释放并承接下一 Wave，零全局阻塞。 |
| `TC-38` | `test_l3_never_auto_triggers_rsi_stop_across_all_faults` | 遍历注入上述全部 10 类异常状态与多次连续失败。 | 运行 `daemon` 全状态机巡检并记录全部已执行 CLI 命令历史。 | 命令历史中永远不存在自动触发的 `python3 -m rsi stop` 调用；仅当人工写入 `stop_state.json` 时才触发 `G03_CASE_STOPPED_BY_USER` 停机。 |
| `TC-39` | `test_l4_real_exports_replay_healthy_packages` | 加载脱敏归档的真实历史健康导出包（不同工具版本、不同单位表达）。 | 运行 `verifier.recompute_from_export_dir(export_dir)`（及 `python3 -m rsi verify-bundle`）。 | 零报错完成重算，吞吐、TTFT、TPOT 与历史真账核对完全一致。 |
| `TC-40` | `test_l4_real_exports_replay_error_and_cancelled_packages` | 加载含大量服务端错误及人工中途取消的截断导出包。 | 运行 `verifier.recompute_from_export_dir(export_dir)`。 | 解析器零崩溃；准确识别 `was_cancelled=true` / `is_complete=false` 与错误率，触发 `G15_FORMAL_CONTRACT_VIOLATION` 拒绝其作为正式有效成绩入账。 |
| `TC-41` | `test_l4_real_exports_replay_prefixed_case_paths` | 加载内部引用路径带有 `cases/<case_id>/...` 前缀的历史导出与配置清单。 | 运行 `paths.resolve_case_path()` 与 `verifier.recompute_from_export_dir()`。 | 路径解析自动去重归一化，重算与账本校验零报错通过。 |
| `TC-42` | `test_l4_board_state_dual_pointer_and_real_nodes_aggregation` | 构造包含跨代双指针演进历史、真实 `allowed_nodes`（含 1 个 `QUARANTINED` 节点）与 1 个活跃 `failure_receipt.json` 的多轮状态快照。 | 运行 `board.server.build_board_state(case_root)`。 | 输出的 `cases/<case_id>/board_state.json` 严格通过 schema 校验：`allowed_nodes` 数量与真实池完全一致、`best_champion` 与 `working_trunk` 数值独立准确、置顶回执与任务核验灯状态完全吻合。 |
