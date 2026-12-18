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
- **第 5 章 · 数据契约、交接与脚本协议**
- **第 6 章 · CLI 与微内核入口**
- **第 7 章 · 角色记忆与 Architect 分章节派单**
- **第 8 章 · 通用工具与说明书**
- **第 9 章 · 异常恢复与硬门禁**
- **第 10 章 · 实时看板**
- **第 11 章 · 框架开发分工**
- **第 12 章 · 离线测试与验收**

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
   不以卡时或重试数裁决技术方向。单个 Agent 每次派单默认执行预算 4 小时（`RSI_AGENT_TIMEOUT_S`，单位秒，非正值禁用），同一派单的补交共享预算。S1 E2E 可在等待冲突租约时本地准备，从 Profiler 清场交接后开始计费；无冲突立即计时。静默时长仅供诊断，不作为任务失败的判据。单任务的推进、重测、搁置（写入 `shelved_hypotheses.json`）或跨波次接力，完全由 `architect` 依据 `worker_result.json`（含 `counter_evidence`）与真实门禁反馈自主裁决；仅由用户显式执行 `python3 -m rsi stop --case <case_id> --reason <text>`（触发 `G03_CASE_STOPPED_BY_USER`）或合同变更才能中止循环。
3. **双指针分离：`best_champion` 与 `working_trunk`**
   在 `loop_state.json` 中显式维护两个独立演进指针：
   - **`best_champion`**：全自动保底存档指针。仅当 `S4_FORMAL` 完成零缓存正式窗口压测、通过 `auditor` 签章（`PASS`）、满足全部 SLA 且 `tok_s_per_unit` 严格优于历史最高成绩时，由微内核自动推进，确保历史最高有效成果永不丢失。
   - **`working_trunk`**：探索与跨代爬坡主干指针。只要当前版本通过 `S4_FORMAL` 真实性校验与 `auditor` 签章（`PASS`），无论其得分是 `80`、`115` 还是 `205`，微内核均自动将 `working_trunk` 更新为当前版本；下一轮 `S2_OPTIMIZE` 基于哪个版本（`base_trunk`）开发，**100% 由 `architect` 全权决定**（支持新架构连续演进超越老架构，也可主动回退至 `best_champion`）。
4. **三档模型严格分工与按需调用 `io_scribe`**
   严格贯彻 `heavy` / `medium` / `light` 三档能力与权限隔离，专设 `light` 档位角色 `io_scribe` 按需承担大体积原始日志（数万行崩溃栈/剖析日志）提炼、多目录长文上下文汇总（`round_context_brief.md`）与本地知识库整理（精简上下文与 `<= 16KB` 明确报错由 Python `daemon` 直接拼入派单信封，不机械启动 `io_scribe`），彻底解放 `heavy`（`architect`、`sizing`、`auditor`）与 `medium`（`profiler`、`worker`、`e2e`）的专注力，并通过 `dispatches/<task_id>_prompt.md` 实现所有 Agent 启动即达、零次盲搜。

---

## 第 2 章 · 项目级最高准则、全栈零硬编码与三档模型铁律（`AGENTS.md` 唯一权威条文）

[项目准则](../AGENTS.md) 统一规定角色权限、资源隔离、验收底线和 CLI 使用方式。本章不另设一套规则。阶段时序见第 4 章，故障处理见第 9 章。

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

> 下图列出主要目录及默认脚本名。尝试目录、任务工作树由 [paths.py](../rsi/paths.py) 生成；启动与压测脚本以本次清单和派单中的路径为准，见 5.5。

```text
<repo_root>/
├── AGENTS.md                                  # 项目级最高准则
├── rsi/                                       # Python 微内核模块
│   ├── __init__.py
│   ├── __main__.py                            # 9 条统一 CLI 入口
│   ├── contracts.py                           # 角色、门禁、环境变量与交付字段
│   ├── paths.py                               # 全系统路径唯一解析器
│   ├── state_store.py                         # 仓外 HMAC 密封读写与状态持久化
│   ├── hooks_guard.py                         # PreToolUse 实时守卫与 G04-G11 拦截
│   ├── agent_runner.py                        # 进程拉起、环境变量注入与四段式派单信封生成
│   ├── wave_scheduler.py                      # S2 波次并发调度、节点租约与 wt_<task_id> 管理
│   ├── verifier.py                            # module_bench / s3_gate / formal_e2e 三模式核验、单一批准源与 S3 选点
│   ├── sizing.py                              # S2 并行 RoundSizing 生命周期、S2/S3 共用输入与已核验单压筛选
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
        ├── node_leases.json                   # 集群节点互斥租约真源（含 S1 勘察与 Y0 交接）
        ├── stop_state.json                    # 用户停机状态文件
        ├── cluster_model_recon.json           # S1 集群与模型拓扑勘察结果（s1_profiler）
        ├── s1_architecture.md                 # S1 首次架构建模报告（s1_architect）
        ├── workload_replay.json               # S1 负载分布与轨迹特征（s1_sizing 离线产出）
        ├── accuracy_subset_lock.json          # 锁定题库抽样配置
        ├── accuracy/
        │   └── frozen_base.jsonl              # 原装冻结精度基线答案
        ├── sizing_model_state.json            # sizing 已核验发布的跨轮模拟器状态（S2 发布）
        ├── shelved_hypotheses.json            # architect 搁置假设台账
        ├── board_state.json                   # 看板投影状态
        ├── e2e_ledger.jsonl                   # 全量正式压测只追加真账（先审后记账）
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
                    ├── wave_manifest.planned.json # 控制面密封的已派工单，供重启和评审核对
                    ├── wave_manifest.json         # architect 产出的波次规划清单（逐任务终态为唯一批准源）
                    ├── sizing_model_state.json    # S2 sizing_online 候选模型（经控制面核验后原子发布至案例根）
                    ├── sizing_recommendation.json # S3 sizing 针对实际合流版本冻结的推荐运行点
                    ├── failure_receipt.json       # S3/S4 失败时 e2e 产出的唯一异常回执
                    ├── module_runs/
                    │   └── <task_id>/
                    │       ├── worker_result.json
                    │       ├── launch_delta.json
                    │       ├── client_raw/
                    │       ├── accuracy_min.jsonl
                    │       └── engine_logs/
                    ├── s3_bundle/                 # S3_INTEGRATE 合流与选点产物
                    │   ├── handoff_manifest.json
                    │   ├── engine_launch.sh
                    │   ├── client_bench.sh
                    │   ├── full_accuracy.jsonl
                    │   ├── abba_verdict.json      # E2E 提交有序 trials 原件，Python 核验写派生字段
                    │   └── client_raw/            # 各试次独立可核对原始导出子目录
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

信封结构见 [项目准则第 2 节](../AGENTS.md)，由 [agent_runner.build_dispatch_envelope](../rsi/agent_runner.py) 生成。派单时列出本次已存在的输入、目标输出、相应字段与工具路径。核对交接以 `dispatches/<task_id>_prompt.md` 为准，不从任务名反推章节，也不假定接收人记得上次派单。

S2 的 `kb_domains`、`kb_ids` 是可选导航。派单时按 `kb show` 的同一份条目、领域和别名表解析，一轮只扫描一次。只在派单副本里去重并去掉无效引用，不改冻结工单、不猜替代 ID；知识库读取失败时告警，不阻断执行。Worker 和 Profiler 可按错误特征查[故障库](../kb/data/topics/e2e.incidents.json)，不把历史配置当成本案参数。

RSI 的 Devin 派单默认使用 **Bypass**（`--permission-mode dangerous`，不带 `--sandbox`），新开、续派和补交一致。工具调用自动批准，无操作系统沙箱；仅在受信任的实验环境使用。控制面始终注入 `PreToolUse` 守卫，保留角色、工作树、节点租约、冻结和验收检查。Worker 在自己的工作树执行 Git 提交，原件写入指定的 `RSI_ENGINE_LOG_DIR` 和 `RSI_CLIENT_RAW_DIR`。

可在启动守护进程时显式设置 `RSI_PERMISSION_MODE`（空值取默认），不继承宿主的 `DEVIN_SANDBOX` 或 `DEVIN_PERMISSION_MODE`。仅显式选择 `autonomous` 时才添加 `--sandbox` 和逐文件 `Write(...)` 授权；该模式不保证可写工作树外的 Git 元数据和原件目录。不要复用强制追加 `--sandbox` 的启动脚本。

进程返回成功不等于交付。首轮与补交用同一验收条件、同一执行预算；调用工具次数只作记录。缺交付时只补原任务。Worker 以任务指定目录为准，补齐激活证据和所声称的吞吐或增益对应的客户端原件；纯功能交付不强求吞吐。零记忆角色每次新开，补交耗尽记 `EMPTY_EXIT_EXHAUSTED`。已有正式客户端调用或原件时仅能核验，不可重发；有效负向报告不是漏交。停机只取消未完成分支一次，等租约持有者收日志、清场并核实回执后退出。

---

## 第 4 章 · 五阶段（`S0_CONTRACT → S1_PREPARE → S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL`）内部时序、跨阶段交互协议与唯一异常回退链

### 4.1 端到端状态机与唯一异常回退链（Mermaid）

```mermaid
stateDiagram-v2
    [*] --> S0_CONTRACT: python3 -m rsi init & run-daemon
    S0_CONTRACT --> S1_PREPARE: 合同校验通过 + 仓外 HMAC 密封完成

    S1_PREPARE --> S2_OPTIMIZE: 三路并行(s1_profiler‖s1_sizing‖s1_e2e_y0) + s1_architect + Y0入账/NOT_RUNNABLE

    state S2_OPTIMIZE {
        [*] --> S2_DEV_OPT: sizing_online ‖ (architect排单 + worker/profiler开发)
        [*] --> S2_DEBUG_FIX: 来自 S3/S4 failure_receipt.json
    }

    S2_OPTIMIZE --> S3_INTEGRATE: architect 审定 wave_manifest.json 逐任务 APPROVED_FOR_S3（不等 sizing_online）
    S3_INTEGRATE --> S4_FORMAL: 合流+G13+G14 -> sizing预判 -> E2E独立trials原件 -> Python核验锁点(按需≤1次窄扫)

    S3_INTEGRATE --> S2_OPTIMIZE: 集成或测量失败 -> 按需 io_scribe 提炼大日志(<=16KB直传) -> e2e 写 failure_receipt.json (DEBUG_FIX)
    S4_FORMAL --> S2_OPTIMIZE: 6步压测崩溃或 auditor 拒签 (G15/G16) -> 新开 e2e 写 failure_receipt.json (DEBUG_FIX)

    S4_FORMAL --> S2_OPTIMIZE: 6步正式压测 -> AWAITING_AUDIT -> auditor签章 -> 写入 e2e_ledger.jsonl 并更新双指针 -> 下一轮 (DEV_OPT)

    S2_OPTIMIZE --> [*]: python3 -m rsi stop (G03_CASE_STOPPED_BY_USER)
```

### 4.2 逐阶段详细执行时序、调用链与交付物交接协议

#### 阶段 0：`S0_CONTRACT`（合同校验与仓外 HMAC 冻结 — 纯 Python 执行）
- **执行主体**：`rsi/__main__.py`（`init` 命令）与 `rsi/daemon.py`（纯 Python，不拉起任何 LLM Agent，严禁集群操作）。
- **读取原件**：`--spec <seed_json_path>`，可选 `--hardware-recon <archive>/hardware_recon.json`。原始测量和清单可置于不入库的 `hardware_recon/`，不得覆盖历史文件。
  - 清单为 `schema_version: rsi.hardware_recon.v1`，含原始 `run_tag`、带时区的 `collected_at` / `valid_until`、`hardware_pool`、`devices_per_node` 及 `identity`（授权节点 ID 到静态身份的映射，包含 `device_model`、`device_memory_mib`、`cpu_model`、`driver_version` 和需要比对的其他属性）。身份不包括健康、空闲、模型或工作负载。只匹配当前合同授权且提供完整身份的节点，逐机核对设备数。
  - `measurements` 按独立标定项命名。每项含 `scope`（`node` 或 `network`）、`nodes`、子测 `status`、`source_tag`、带单位的 `values` 对象、`evidence`（相对清单目录的原件路径到 SHA-256，各项各自包含一份 `exec_receipt.json` 与该项所有节点同目录非空 `cmd_<node>_<run_tag>.stdout.log`）。网络项另比对清单顶层 `network` 中的 `rdma_devices` 和 `exclude_rdma_devices`，未指定的字段填 `null`。仅在核实子测完成且数据完整后标 `PASS` 和 `[MEASURED]`；总命令成功不代表所有子测成功。失败项保留原件与真实状态。
  - 同一硬件身份和网络配置下，原批次沿用清单的 `run_tag`、`collected_at`；后续补测项同时填写这两个字段，分别对应本项回执的 `run_tag`、`finished_at`。补测时间不能早于原批次或晚于当前时间，合并不延长原 `valid_until`。历史失败、模型专项剖析和未验收结果保存在 `archive_only`，不参与硬件复用。
  - S0 离线校验时效、适用范围、摘要与执行回执；只把合格项冻结在案内 `hardware_recon.json` 并纳入 HMAC。`init` 回显 `hardware_candidates`，不合格项不作为实测；缺失、过期或无匹配项走完整流程。S1 只向 Profiler 派发有效快照，逐节点复核身份后跳过匹配标定，补测其余。模型、权重、量化、软件环境、实时健康、租约、清场与负载回放不跳过。
- **调用内核**：
  1. `rsi/verifier.py` 校验合同字段完整性与合法性，若缺失核心契约（如压测工具、场景、SLA 等）则触发 `G01_CASE_SPEC_INVALID` 并阻断初始化。
  2. `rsi/paths.py` 解析并创建 `cases/<case_id>/` 目录骨架与仓外 `~/.config/devin/rsi_seals/<case_instance_id>/`（权限 `0700`）。
  3. `rsi/state_store.py` 将 `case_spec.json` 只读冻结，计算 SHA-256 与 HMAC 指纹写入 `.seal.json`，同时创建空的 `architect_notes.md` 与 `.audit_tokens.json`。
- **产出交付物**：`cases/<case_id>/case_spec.json`、`cases/<case_id>/loop_state.json`（初始阶段为 `S1_PREPARE`，`best_champion = null`，`working_trunk = null`）、`cases/<case_id>/e2e_ledger.jsonl`（空账本）、`cases/<case_id>/board_state.json`。

#### 阶段 1：`S1_PREPARE`（三路并行准备、节点租约互斥、架构首建模与原装 `Y0` 闭合）
- **Step 1.1 三路并发起步（`s1_profiler ‖ s1_sizing ‖ s1_e2e_y0`）**：
  - `S0_CONTRACT` 冻结后，`daemon.py` 立即三路并行拉起：
    1. **`s1_profiler`（硬件与模型拓扑勘察）**：按 S0 快照跳过匹配的硬件标定，在独占节点上调用 `tools/managed_cluster_exec.py` 核验身份、健康、软件和模型及补测缺项，**仅产出 `cases/<case_id>/cluster_model_recon.json`**（完成后清场归零，将重叠节点租约交接给 `s1_e2e_y0`）。
    2. **`s1_sizing`（离线测试集与负载分布分析）**：无需等待勘察或 `Y0`，离线读取 `case_spec.json` 与可访问数据集/轨迹（有参考轨迹时调用 `tools/replay_aiperf_trace.py`，无轨迹时按合同生成规则统计），**产出 `cases/<case_id>/workload_replay.json`**（**S1 不拟合性能、不产出也不要求 `sizing_model_state.json`**）。
    3. **`s1_e2e_y0`（原装基线准备与探活）**：所有 E2E 派单（含 S3 与故障诊断）先读跨案例 [故障库](../kb/data/topics/e2e.incidents.json)，按构建、设备和负载复核再应用；新故障由维护者凭原件去敏更新。与前两者同步启动，不等 `s1_architecture.md` 或 `workload_replay.json`；先行不占设备地完成本地脚本模板、`y0_bundle/` 骨架与 `cases/<case_id>/accuracy_subset_lock.json` 锁定；任何远端操作仅受 `node_leases.json` 实际节点 `task_id` 持有约束（与 `s1_profiler` 无节点交集则无需等待，有重叠节点待勘察清场移交后再执行）。
- **Step 1.2 原装基线 `RUNNABLE` / `boot_fix` / `NOT_RUNNABLE` 严格界定**：
  - **可运行与语义等价 `boot_fix` 路径**：若原装引擎仅因启动参数/环境适配无法直接拉起，`e2e` 实施最小语义等价 `boot_fix`（严禁夹带性能优化）并登记于 `y0_bundle/handoff_manifest.json`、交零记忆 `auditor` 签章核验；原装即使慢、未达目标 SLA，只要真实跑通仍是 `RUNNABLE`（微内核如实标注 `sla_satisfied: false`、`best_champion: null`）；探活通过后冻结 `cases/<case_id>/accuracy/frozen_base.jsonl`。
  - **原装不可运行（`NOT_RUNNABLE`）路径**：严禁把原装慢、客户端配置错误、未交卷或临时资源不可用当作 `NOT_RUNNABLE`；仅在原装确实无法运行并有客观证据时标为 `y0_status = "NOT_RUNNABLE"`（**不以 `0` 冒充测得零吞吐**）；此时 `accuracy/frozen_base.jsonl` 暂不生成，系统凭 `accuracy_subset_lock.json` 推进至 `S2_OPTIMIZE`（初始 `round_intent = "architecture_bringup"`），待首个可运行版本通过 `S4_FORMAL` 与 `auditor` 签章后再固化 `frozen_base.jsonl`。
- **Step 1.3 架构首次建模（`s1_architect`）与正式 `Y0` 入账**：
  - 按派单契约检查勘察和负载。勘察须可定位到模型结构、软件环境、计算、存储与通信的测量或缺口，获派标定逐键对账。负载须有发放规则、联合分布、观察与条件供给，证据不足注明原因和适用范围。缺交只补缺项：Sizing 接续，Profiler 零记忆。补交仍不合格则留在 S1。
  - **`s1_architect`** 读 `case_spec.json`、`cluster_model_recon.json` 与 `workload_replay.json`，不等 `Y0`。控制面注入 `rsi/handbook/architect.md` 的 `## Common` + `## Design`，产出 `cases/<case_id>/s1_architecture.md`、`cases/<case_id>/shelved_hypotheses.json`。逐候选由负载和模型结构推导工作量，按硬件映射估算端到端表现，对同一工作点逐项核对全部 SLA，并给出覆盖和排除依据。知识库辅助查漏；S1 不读源码，不按现有实现剪枝，到 S2 Plan 再对照所选提交与实测复算。
  - 交付与恢复共用同一检查。两份数据就绪后，控制面对按文件名组成的三份 JSON 做规范化摘要，随派单给出 `inputs_sha256`。架构报告首个 `json` 代码块携带该摘要和 `comparisons`，引用实际负载与硬件键，列出同点预测或无法估算的原因。输入变化或报告不完整时重派设计，纯排版变化不重派。中断恢复已完成的 Y0 不再发压；只有设计与当前输入一致才可进入 S2。
  - 当 `y0_status == "RUNNABLE"` 时，由控制面按合同执行（或核验并采信同次冷启动的原件）完成 `y0_run/` 并追加写入 `e2e_ledger.jsonl`（初始化 `working_trunk`，满足 SLA 且有完整精度证据时才初始化 `best_champion`）；当 `y0_status == "NOT_RUNNABLE"` 时记入 `y0_run/y0_record.json`（`best_champion = null`，`working_trunk = null`）。全部完备后（不要求 S1 存在 `sizing_model_state.json`）推进至 `S2_OPTIMIZE`（`s2_mode = "DEV_OPT"`）。

#### 阶段 2：`S2_OPTIMIZE`（`sizing_online` 与研发并行、架构师按章节排单评审与单一批准源）
本阶段按轮次目录 `cases/<case_id>/rounds/r{N}/attempt_{M}/` 组织运行，`s2_mode` 仅有两个合法值：`"DEV_OPT"`（常规优化/架构演进）或 `"DEBUG_FIX"`（来自 `S3_INTEGRATE`/`S4_FORMAL` 的异常回退修复）；`round_intent` 表示工单意图，排单时只选 `architecture_bringup` 或 `perf_optimization`。尚未确定时为 `null`，不能因原装可运行或上轮完赛而推定进入调优。

- **Step 2.1 启动每轮并行 `sizing_online`（`rsi/sizing.py` `RoundSizing`）**：
  - 每个 `round_id` 在排单之前最多启动一次逻辑调优运行 `r{r}_a{a}_sizing_online`，由 `rsi.sizing.sizing_inputs` 汇总合同、勘察、分布、账本、有效 `Y0`、适用的已发布模型、全部已核验单压与前轮推荐/ABBA-Sweep 试次及同点带符号残差（每条试次只校准一次）。
  - **`sizing_online` 与 `architect` 排单及 `worker` / `profiler` 开发完全并行，绝不阻塞架构排单、波次评审或 `S2 → S3` 推进！**
  - 候选结果写入 `rounds/r{N}/attempt_{M}/sizing_model_state.json`，由控制面核验 case、递增版本与内容后原子发布至 `cases/<case_id>/sizing_model_state.json`（旧版本、超时或失败不得覆盖有效发布版本）；其中可选的 P/D 单压参考建议不是排单或审批前提。
- **Step 2.2 按需轮次上下文提炼与架构师按章节排单（`architect`）**：
  - 若上轮结果或报错精简（`<= 16KB`），Python `daemon.py` 直接内联拼入 `dispatches/<task_id>_prompt.md`；仅当存在大体积原始日志或多目录长文需要提纯时，才由控制面按需拉起 `io_scribe` 产出 `round_context_brief.md`。
  - 控制面按任务仅向 `architect` 注入 `rsi/handbook/architect.md` 的 `## Common` 与对应章节（`## Plan` 或 `### DEBUG_FIX`）。`architect` 选定 `base_trunk`，按目标路径的实际就绪证据确定 `round_intent`。缺少必要能力或验证时先搭建；目标路径已贯通、正确且有可比基准才调优。同批任务不保证串行，不能独立验收的改动合卡。产出 `rounds/r{N}/attempt_{M}/wave_manifest.json`（排单不等待本轮 `sizing_online` 完成）。
- **Step 2.3 波次调度、隔离执行与单点核验（`wave_scheduler` + `worker` / `profiler`）**：
  - `rsi/wave_scheduler.py` 为每个 `task_id` 分配独占节点租约 `RSI_ALLOWED_NODES`（`worker` 另分隔离工作树 `cases/<case_id>/wt_<task_id>/`）并发执行；`worker` 自调编译/实现/OOM，核验 `activation_proof`（`G13`）与（`pixelwise_exact: false` 时）`accuracy_min.jsonl`（`G14`，支持 `NOT_RUNNABLE` 首轮对照客观标准答案）；提前技术失败允许提交 `status: "FAIL"` 的完整负向报告与 `counter_evidence`（严禁虚构指标），`profiler` 仅做只读标定与剖析、绝不进入 `S3`。
  - 产出 `module_runs/<task_id>/{worker_result.json, launch_delta.json, client_raw/, accuracy_min.jsonl, engine_logs/}`，由微内核核验 `verify-bundle --mode module_bench`（**`worker` 自评 `PASS` 不授予合流资格**）。
- **Step 2.4 架构师按章节评审与逐任务单一批准源**：
  - 控制面注入 `## Common` + `## Review`，`architect` 审阅已核验结果与 `counter_evidence`（不等待在途 `sizing_online`），在 `wave_manifest.json` 逐任务给出终态与依据。任务未合流不等于长期假设失效。
  - `verifier.resolve_approved_task_ids` 以 `wave_manifest.json` 逐任务终态为**唯一批准真源**（仅允许已核验通过的 `worker` 获批，`profiler` 与未核验/失败任务永不可获批；`shelved_hypotheses.json` 仅作跨轮架构备忘，绝不覆盖显式 `APPROVED_FOR_S3`），有获批任务才进入 `S3_INTEGRATE`；否则保留评审结果，回到同轮下一次排单。

#### 阶段 3：`S3_INTEGRATE`（合流验证 → 针对实际合流版本预判 → E2E 独立原件实测 → Python 核验锁点）
- **Step 3.1 合流组装、`activation_proof` 集成复核与完整题库精度（`e2e`）**：
  - `e2e` 依据 `wave_manifest.json` 唯一批准集合合并 `wt_<task_id>` 补丁与互斥 `launch_delta.json` 生成 40 位 `commit_c`、写入 `s3_bundle/handoff_manifest.json`（含实际 `nodes` 与局部占卡时的 `used_gpus`）与 `engine_launch.sh` / `client_bench.sh`。
  - 集成态逐一核验全量 `activation_proof`（`G13`），再调用 `tools/openai_accuracy_harness.py` 产出 `s3_bundle/full_accuracy.jsonl`（双态无环验收：`NOT_RUNNABLE` 首轮直验 Gold Labels 与复读率；已有 `frozen_base.jsonl` 则逐题配对；涉及投机/早退关 `ignore_eos` 测自然 $\tau$；不通过触发 `G14`）。
- **Step 3.2 针对实际合流版本冻结预判（`sizing`）**：
  - 等待当轮在途 `sizing_online` 结束（保证同一 `sizing_session_id` 绝不并发续用）后，控制面以 `sizing_inputs`（含晚于 `sizing_online` 结束的本轮全部已核验单压与适用已发布模型）**另加实际合流后的 `s3_bundle/handoff_manifest.json`** 拉起 `sizing`。
  - `sizing` 在实测前产出 `rounds/r{N}/attempt_{M}/sizing_recommendation.json`（推荐 `pool_config`、正整数 `concurrency_c_star`、正有限 `predicted_tok_s_per_unit` 与合规 `narrow_sweep_grid`），经 `verifier.validate_sizing_recommendation` 校验后冻结。**`S3_INTEGRATE` 绝不写 `sizing_model_state.json`！**
- **Step 3.3 按冻结推荐点实测、仅提交独立 `trials` 原件与 Python 核验选点（`e2e` + Python `verifier` / `daemon`）**：
  - `e2e` 读取冻结的 `sizing_recommendation.json`：存在可运行 `working_trunk.commit` 对照时严格按 **`A → B → B → A`** 顺序测量；确无可运行对照时仅测候选 **`B`**（不宣称相对收益，绝不把对照运行失败改称无对照）；每次试次原件写入 `s3_bundle/client_raw/<sub_dir>/` 独立子目录，`e2e` 在 `s3_bundle/abba_verdict.json` 中**只提交有序 `trials` 与原件摘要，严禁手填派生选点或误差字段**。
  - 运行前按版本切换、引擎冷启、各次测量与清场的总耗时设置 `RSI_AGENT_TIMEOUT_S`。`RSI_FORMAL_TIMEOUT_S` 只控制正式脚本，不会延长 S3 派单；不能因预算不足删减对照试次。
  - Python 控制面（`verifier.verify_s3_selection_bundle` / `verifier.reconcile_sizing_in_s3`）经 `adapters/aiperf.py` 重算全部试次原件、核对路径/摘要/提交/配置/顺序，按合同冻结 `acceptance_policy.sizing_abba_error_tolerance_pct` 与 SLA 裁决并写入派生字段：
    1. **预测有效回代合格且满足 SLA**：Python 直接锁定原推荐点写入 `s3_bundle/handoff_manifest.json.locked_operating_point`，**零 Sweep**；
    2. **仅当有效同点观测超差或未达 SLA**：控制面在 `S3` 内**最多派发一次**窄区间 `Sweep` 回退，限定 `e2e` 仅补测 `remaining_grid`（合同允许的缺失候选点），复用已有同配置有效观测、保留原 ABBA 试次并追加 `arm: "sweep"` 试次（均绑定合流 `commit_c`），随后由 Python 选出合规最高实测点锁点；
    3. **无效证据绝不靠 Sweep 掩盖**：缺原件、路径越界、SHA-256 失配、提交/配置/顺序冲突或对照未完成一律触发 `G15` 失败；**`S3` 与 `e2e` 绝不写 `sizing_model_state.json`**（同点带符号残差与全部已核验试次由下轮 `S2` `sizing_online` 统一吸收）。
  - 通过 `verify-bundle --mode s3_gate` 后由 `daemon.py` 推进至 `S4_FORMAL`。
- **Step 3.4 唯一异常回退处理**：
  - 集成或测量失败时，`e2e` 在同次 S3 会话内根据日志或摘要交付 `failure_receipt.json`，不再占用节点。控制面回到本轮下一次 `S2_OPTIMIZE`（`DEBUG_FIX`）。若只是 Sizing 派单未交付，保留已验证合流，重入 S3 重试预判。

#### 阶段 4：`S4_FORMAL`（纯 Python 复用锁点 6 步零缓存正式压测 → 先审后记账）
- **Step 4.1 纯 Python 复用锁点执行 6 步零缓存正式压测（`daemon.py`）**：
  本步骤完全由 `rsi/daemon.py` 以纯 Python 确定性代码直接复用 `s3_bundle/handoff_manifest.json` 的唯一锁定运行点执行，严禁任何 Agent 干预压测参数或窗口（`S4` 也不借用 `S3` `e2e` 会话）：
  1. **契约与包指纹预检**：校验 `s3_bundle/handoff_manifest.json` 绑定的 40 位 `commit_c`、唯一锁定运行点与脚本 SHA-256 未被篡改。
  2. **拉起受控引擎实例**：执行 `s3_bundle/engine_launch.sh`，记录 `s4_run/meta_and_git.json` 与 `s4_run/engine_logs/`，读取 `RSI_HEALTH_ENDPOINTS_FILE`。
  3. **客户端启动前清零**：按合同逐实例核验服务端缓存，保留 `s4_run/pre_score_cache_zero.json`，失败不发压。
  4. **按合同发压**：先记录 `s4_run/run_invocation.json`，再启动唯一锁点的客户端。仅允许场景自动执行合同指定的 `native_warmup_phase`；保留预热缓存，只计随后 `profiling` 阶段，原件归档至 `s4_run/client_raw/`。
  5. **回收日志与跑后清场**：先完整拉回 `engine_logs/`，再按 `--run-tag` 清理并验设备归零（否则触发 `G12_POSTRUN_DEVICE_NOT_IDLE`）。
  6. **正式包离线重算核验并进入 `AWAITING_AUDIT`**：调用 `adapters/aiperf.py` 与 `verify-bundle --mode formal_e2e` 校验正式契约真实性（仅核验窗口、零缓存、四重排空、单位归一化与完整物理设备分母，违规则触发 `G15`；**绝不因吞吐高低或无正收益拦截**），通过后将运行态置为 `AWAITING_AUDIT`（**尚未写入 `e2e_ledger.jsonl`！**）。
- **Step 4.2 零记忆 `auditor` 独立盲审签章（先审后记账）**：
  - `daemon.py` 生成一次性盲审口令并将其哈希写入仓外 `.audit_tokens.json`，通过 `agent_runner.invoke_agent` **永久零记忆新开** `auditor`（硬禁 `resume`）。
  - `auditor` 独立核查 `commit_c` 完整代码 Diff、`s4_run/` 全量原件与 `s3_bundle/{handoff_manifest.json, full_accuracy.jsonl, abba_verdict.json}`，确认成绩可端到端追溯至所声明版本、配置、锁点、负载与实际物理资源后，调用 `python3 -m rsi audit-sign --case <case_id> --run-dir <s4_run_dir> --verdict <PASS|REJECT> --notes <md_file> --audit-token <tok>` 原子签发 `s4_run/audit_receipt.json`。
- **Step 4.3 签章后写账、基线固化与双指针更新**：
  - **若 `verdict == "PASS"`**：
    1. **先审后记账**：仅在 `audit_receipt.json` 合法签发且口令核销后，微内核将包含最终审计裁决与回执 SHA-256 的正式账行原子追加写入 `cases/<case_id>/e2e_ledger.jsonl`（不论吞吐高低、是否正收益，凡合规通过审计者一律如实入账）。
    2. **首版精度基线固化**：若此前 `y0_status == "NOT_RUNNABLE"` 且尚未建立 `frozen_base.jsonl`，将该版本 `s3_bundle/full_accuracy.jsonl` 正式固化为 `cases/<case_id>/accuracy/frozen_base.jsonl`。
    3. **双指针更新与下轮基座决定权**：`working_trunk` 更新为当前版本；`best_champion` **仅在满足全部 SLA 且 `tok_s_per_unit` 严格超越历史最高时刷新**。随后自动开启下一轮 `r{N+1}/attempt_1/` 进入 `S2_OPTIMIZE`（`s2_mode = "DEV_OPT"`）。
  - **若 `verdict == "REJECT"`（触发 `G16_AUDITOR_REJECTED`）或 6 步压测任一步失败**：绝不刷新 `working_trunk` / `best_champion`；按需由 `io_scribe` 提炼大日志（`<= 16KB` 直传）→ **零记忆新开** `e2e`（不借用 `S3` 会话）签发 `failure_receipt.json` → `daemon.py` 回退 `S2_OPTIMIZE`（`s2_mode = "DEBUG_FIX"`）。

### 4.3 强耦合任务合卡与按需调用 `io_scribe` 策略
1. **强耦合改动合卡**：对于不能独立运行验证的强耦合改动（例如通信发送端与接收端数据格式同步改造），`architect` 不得强拆为无法独立验证的半截分支，而必须将其合并为**同一张任务卡**交给单个 `worker`（分配所需多节点）闭环完成开发与单测。
2. **按需调用 `io_scribe`**：Python `daemon.py` 根据待输入上下文体积决定是否拉起 `io_scribe`——若上轮结果或报错文本精简（如单条明确编译/启动报错 `<= 16KB`），Python 直接将其拼入派单信封交给 `architect`；仅当存在大体积原始日志（数万行崩溃栈/剖析日志）、多目录长文汇总或整理本地知识库时，才调用 `io_scribe` 生成 `round_context_brief.md`。
3. **角色反证边界**：`counter_evidence` 仅由一线接触真机与源码的 `profiler`、`worker`、`e2e` 在实测推翻架构假设时上报；`sizing` 专注于当前实现的性能模拟器迭代与选点推荐，不越界承担物理路线反证。

开发期异常分工和运行期恢复路径集中在第 9 章。

---

## 第 5 章 · 数据契约、交接与脚本协议

`python3 -m rsi init --schema` 显示案例合同；`python3 -m rsi verify-bundle --schema` 显示各模式与 `deliverables` 的字段说明。派单和后者共用 [contracts.DELIVERABLE_SCHEMAS](../rsi/contracts.py)。本章只说明谁写、何时冻结、谁读取，不再手抄 JSON 模板。实际核验不要带 `--schema`。

### 5.1 案例、执行与恢复

- `case_spec.json`：S0 校验并密封。`target.physical_device_count` 是授权总量，非计分分母。可选正整数 `target.max_devices_per_instance` 限制单个模型实例协同执行的物理设备数，独立副本分别核算，无全局默认值。S0 验证字段，设计和执行按设备映射核对；不能用租约节点数或整池占用推断单实例规模。`benchmark.formal_window_spec` 规定正式窗口、负载和合法并发；`acceptance_policy.sizing_abba_error_tolerance_pct` 只控制同点预测误差回退，不降低原件要求。
- `loop_state.json`：控制面维护当前阶段、轮次、尝试、双指针与 `active_agent_sessions`。`formal_run_in_flight` 记录在途正式窗口；已有完整原件而未签章的 S4 保持 `AWAITING_AUDIT`，不重测。会话范围见 7.1。
- `frozen_attempt_contracts` 由控制面按 `paths.attempt_key` 保存。补测、正式前后复核和下轮 Sizing 读取同次冻结的对照提交、精度依据、推荐、试次与清单摘要。不能用后来的 `working_trunk` 或新基线反评旧尝试。

### 5.2 从工单到评审

`paths.attempt_dir` 定位 `rounds/r{N}/attempt_{M}/`。排单后控制面把已派定义密封为 `wave_manifest.planned.json`。重入复用原工单，评审不得改动任务身份、顺序、接口或验收条件。只有 `wave_manifest.json` 中各任务的评审终态决定合流资格，不另设批准列表。

调度器逐任务核验 `module_runs/<task_id>/`，结论立即写入本次 `module_outcomes`，不等整批结束。重入复用已结任务的结论，成功项仍须复核原件；未结任务重派前先归档旧目录。功能通过不等于有可拟合的吞吐观测，负向报告不是通过凭证。

### 5.3 从预测到正式窗口

| 文件 | 交接规则 |
|---|---|
| `sizing_model_state.json` | S2 候选写在尝试目录。仅控制面校验后原子发布到案例根；重启按 `source_task_id` 和完成记录接续，不猜会话。 |
| `sizing_recommendation.json` | S3 只在合流、激活与完整精度验证通过后预判。控制面在首个试次前冻结推荐点及允许的候选点。 |
| `s3_bundle/abba_verdict.json` | E2E 提交有序 `trials` 与独立 `client_raw/` 原件。补测只追加缺点。Python 重算同点残差、SLA 和最终运行点；扫点胜者不替代原推荐点的实测值。 |
| `handoff_manifest.json` | E2E 交付提交、实际部署和脚本摘要。可运行 Y0 提供原装运行点；S3 仅由 Python 在选点后写入 `locked_operating_point`。 |
| `s4_run/audit_receipt.json` | `audit-sign` 绑定本目录原件和 `commit_c`，以 `handoff_manifest_sha256` 绑定同次 `s3_bundle/` 的清单。S1 `boot_fix` 则在 `y0_bundle/` 内直接绑定清单和脚本。 |
| `failure_receipt.json` | 控制面提供失败阶段、门禁码、分类和错误摘要。E2E 补充定位证据；下一次 DEBUG_FIX 排单读取原件。 |

### 5.4 只追加账本 `e2e_ledger.jsonl`

Y0 正常结算和恢复都按锁题逐题计分；无精度证据时不伪造分数。原装未修复时免审，`boot_fix` 必须保留修复签章。S4 先审后记，`S4_FORMAL_PASS` 更新工作版本，满足 SLA 且严格更优时才刷新冠军；`S4_FORMAL_REJECTED` 留痕但不更新指针。重启发现已认证的终局账行时，只补状态、回执及指针，不重跑正式窗口或盲审。

### 5.5 标准化启动与压测脚本协议及 10 个 `RSI_*` 环境变量

#### 5.5.1 启动与压测脚本

下列是默认脚本名。清单可通过 `scripts.engine_launch` 和 `scripts.client_bench` 指定包内实际相对路径。`verifier.verified_bundle_scripts` 统一校验 `sha256_checksums` 并解析两份脚本，供启动、实测派单和盲审使用。

- **`engine_launch.sh`**：必须幂等读取环境变量，负责在 `RSI_ALLOWED_NODES` 指定的节点上启动推理服务、等待健康检查就绪、将全部实例基础 HTTP URL 数组写入 `RSI_HEALTH_ENDPOINTS_FILE`（暴露缓存清零与 `/metrics` 端点），并将全部服务标准输出与标准错误重定向写入 `${RSI_ENGINE_LOG_DIR}/`。脚本退出码 `0` 表示服务健康就绪或受控退出，非 `0` 表示启动/运行异常。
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
| `RSI_DISABLE_CLIENT_WARMUP` | `daemon.py` | `client_bench.sh` / `verifier.py` | 正式运行默认 `1`（禁预热），声明 `native_warmup_phase` 时为 `0`（仅允许场景自身预热）；与客户端启动前清零分开核验 |

---

## 第 6 章 · CLI 与微内核入口

### 6.1 CLI

命令索引和退出码见 [项目准则第 3 节](../AGENTS.md)，参数以 `python3 -m rsi <subcmd> --help` 为准。`init --schema` 和 `verify-bundle --schema` 只打印字段说明。核验已有原件时运行：

```bash
python3 -m rsi verify-bundle --case <case_id> --mode <mode> --dir <run_dir>
```

`module_bench` 指向一张 Worker 卡的 `module_runs/<task_id>/`；`s3_gate` 指向已完成选点的 `s3_bundle/`；`formal_e2e` 指向 `y0_run/` 或 `s4_run/`。只读核验不能代替 `audit-sign`，也不写账。

### 6.2 代码入口与职责

| 交接 | 实现入口 |
|---|---|
| 合同、门禁与交付说明 | [CLI](../rsi/__main__.py)、[contracts](../rsi/contracts.py) |
| 目录与持久状态 | [paths](../rsi/paths.py) 解析目录与边界；[state_store](../rsi/state_store.py) 原子写入、密封并读取冻结尝试 |
| 派单与执行 | [agent_runner](../rsi/agent_runner.py) 生成信封和调用会话；[hooks_guard](../rsi/hooks_guard.py) 校验实际操作权限 |
| 资源 | [wave_scheduler](../rsi/wave_scheduler.py) 分配独占工作树和租约；[受管执行工具](../tools/managed_cluster_exec.py) 拉取日志、按运行标签清理、探测设备 |
| 模型与实测 | [sizing](../rsi/sizing.py) 管理轮级任务与发布；[verifier](../rsi/verifier.py) 从 [AIPerf 适配器](../rsi/adapters/aiperf.py) 解析的原件核验选点、精度及签章 |
| 阶段与恢复 | [daemon](../rsi/daemon.py) 驱动五阶段、故障回退、结算与恢复；[board](../rsi/board/server.py) 只投影状态 |
| 领域资料 | [kb](../rsi/kb.py) 负责索引、路由、检索与校验 |

---

## 第 7 章 · 角色记忆与 Architect 分章节派单

### 7.1 角色、任务书与记忆边界

阶段输入与输出见第 4 章，字段契约见第 5 章。每个角色只维护一份任务书，派单时列出本次实际使用的文件和字段，不在设计文档中复制任务书正文。

| 角色与任务书 | 记忆边界 | 交接依据 |
|---|---|---|
| [architect](../rsi/handbook/architect.md) | 同案跨轮，按任务注入章节 | 公开架构、账本、已派工单、实际交付与反证；私有笔记只经 `arch-note` 访问 |
| [sizing](../rsi/handbook/sizing.md) | 同案跨轮，同一会话不并发续用 | S1 产出 `workload_replay.json`；S2 按轮校准并由控制面发布；S3 针对已核验的合流版本预判 |
| [auditor](../rsi/handbook/auditor.md) | 每次新开 | 按原件与提交签章，不读研发叙事 |
| [profiler](../rsi/handbook/profiler.md) | 每次新开 | S1 仅交付 `cluster_model_recon.json`，清场后移交租约；S2 只读测量 |
| [worker](../rsi/handbook/worker.md) | 限当前任务 | 受派工单、独占工作树与节点；负向报告不是合流凭证 |
| [e2e](../rsi/handbook/e2e.md) | 限 S1 探活或同轮同次 S3 | 原装基线、合流验证、有序试次及独立导出；不决定 S3 锁点，不执行 S4 |
| [io_scribe](../rsi/handbook/io_scribe.md) | 每次新开 | 按需提炼日志，保留原值与证据路径 |

#### 记忆边界设计哲学与会话压缩恢复机制
1. **为什么 `architect` 与 `sizing` 必须保存长程记忆**：架构演化与解析建模具有强时间连续性。`architect` 需跨轮记住各路线的放弃理由、反转阈值及搁置假设的前提变化；`sizing` 需持续累积多轮不同配置与并发下的模型校准残差。
2. **为什么 `auditor`、`profiler` 与 `io_scribe` 必须永久零记忆**：`auditor` 是反作弊与真实性最终防线，零记忆杜绝被研发叙事同化而放水；`profiler` 提供纯客观物理测量，零记忆消除先入为主偏置；`io_scribe` 为低成本无状态文本提炼通道，按需新开可保持最低上下文开销。
3. **为什么 `worker` 与 `e2e` 采用受限局部记忆**：`worker` 在单任务内自修编译/实现/OOM 需要连续排障上下文，换任务清空防止旧模块假设污染；`e2e` 在同轮同 `attempt` 集成排障中保持连贯，进入下一轮新合流 `commit_c` 时强制重置。
4. **会话压缩或断连热恢复机制**：任何允许记忆的角色遭遇上下文压缩或进程中断时，不依赖脆弱的纯聊天历史——`architect` 通过 `python3 -m rsi arch-note --case <case_id> --read` 与 `shelved_hypotheses.json` / `e2e_ledger.jsonl` 无损重建全局脑图；`sizing` 通过 `cases/<case_id>/sizing_model_state.json` 完整恢复拟合系数与残差表。

---

### 7.2 架构师的分章节派单

`daemon` 在调用位置传入 `architect_section`，`agent_runner` 从同一份 [架构师任务书](../rsi/handbook/architect.md) 注入 `Common` 与一个专项章节。知识库导航只给原则与索引，不固定技术专题。章节隔离不切断模型会话、架构知识或实验证据。

| 任务 | 专项章节 | 依据与决定 |
|---|---|---|
| S1 设计 | `design` | 仅合同、勘察、负载分布和知识库；禁止读实现，不等待 Y0 |
| S1 异常裁决 | `y0_escalation` | 按已调用窗口与修复证据裁决，不再压测 |
| S2 排单 | `plan` | 读选定提交，对照目标与已验证能力，先搭建后调优；不等候 Sizing |
| S2 故障修复 | `debug_fix` | 限定在失败回执所指问题，按原件安排修复或区分原因的对照，不自行改线 |
| S2 评审 | `review` | 对照冻结工单和实测，分别判断是否合流、下一步工程动作和架构去留 |

架构师可以设计引擎重构，改码和验证由 `worker` 在隔离工作树完成。排单与评审共享合同、公开架构、账本与历史反证。评审不能事后修改工单判据；只有逐任务 `status` 决定批准集合。

架构师不在 S3 现场改线。S3 失败后按 `failure_receipt.json` 回到 S2 定向修复，正常完赛后按账本定位同次合流与正式原件。评审先判断任务是否可合流，再按[架构师任务书](../rsi/handbook/architect.md)独立判断路线。可修复或不影响决策的问题不换线；证据不足就明确补证与判据；独立证明目标不可行，或已排除实现干扰且结构性代价足以稳定改变决策时，必须当次更新公开目标，由后续排单落实。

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

- **用途**：通用离线流量轨迹（Trace）分析与受控回放生成器。为 `workload_replay.json` 提供时间单位校验、前缀缓存块对齐、输入/输出/未命中长度分位数、历史缓存观测和冷缓存估算。工具只提供轨迹统计，`s1_sizing` 依据合同和原始事件在同一文件内补全其余字段。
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
- **工具输出字段（不是 S1 全部交付字段）**：
  - `schema_version` (`str`)、`source_trace_sha256` (`str`)、`detected_time_unit` (`str`)、`normalized_duration_s` (`float`)、`block_size` (`int`)、`total_requests` (`int`)、`input_len_quantiles` (`{p50, p90, p99, max}`)、`output_len_quantiles` (`{p50, p90, p99, max}`)、`reference_cache`（历史服务端观测与覆盖率）、`cold_cache_estimate`（空缓存条件估算）、`boundary_notes`（口径和假设）。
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
6. **缓存清零与计分边界**
   - `zero_cache_required` 约束客户端启动前。`benchmark.formal_window_spec.native_warmup_phase` 是运行时生成的预热阶段名，不能另传手工预热参数。`Y0`、`S4` 与该场景的每次 `S3` 试次都核对启动回执、阶段顺序、请求数和完整计分配置。普通开发窗仍可短测。
   - 客户端命令、阶段日志和回执位置见 `docs/tools/aiperf.md` 第 6 节。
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
3. **缓存命中率口径**：计分请求的历史服务端缓存计数须完整，缺失时不报命中率。冷缓存离线估算排除预热，缺少块哈希或 token ID 时按会话长度推断。两者都不是本次部署的实测或物理上限。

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
| 6 | 非必要任务失败 | `architect` 评审该任务，其他可独立验收的任务继续推进；跨轮假设另行判断。 |

#### 9.1.2 运行期恢复

控制面不替用户下达 `stop`。按出错时已持久化的证据恢复，不因缺少会话历史而重测。所有清场先取日志，再按 `run_tag` 清理，最后验设备；未确认干净的节点不移交。

| 故障或中断点 | 处理及去向 |
|---|---|
| 原装启动失败 | S1 区分语义等价 `boot_fix`、确实不可运行和暂时错误。修复先审；证据不足不判 `NOT_RUNNABLE`。 |
| 正式进程状态未知 | `reconcile_interrupted_formal_run` 区分存活、探测失败和已退出；未证实结束不重复启动。 |
| 正式原件完整、尚未记账 | Y0 走同一结算入口；S4 恢复到待审，复用有效签章。已有终局账行按 5.4 恢复。 |
| 正式进程退出且原件不完整 | 确认退出后清场并记 `INTERRUPTED_INCOMPLETE`，Y0 留在 S1，S4 进入故障修复。 |
| 空交付或超时 | 空交付按角色记忆范围有界续跑。超时记 `TIMED_OUT` 和等待时长，回收进程组和租约；S1 E2E 仅在新产生有效锁题精度基线且正式客户端未启动时，清场后从该检查点续派一次。已有正式调用的中断不重发。S2 超时单列 `timed_out`，未核验交付不得合流或发布。 |
| 清场中断或不通过 | S1 重入按准备任务原 `task_id` 和 `run_tag` 完成清场，交付完成不代表已经归还租约。隔离异常节点，按原标签复探确认空闲后才重新分配。 |
| 合流、激活或完整精度失败 | S3 不启动选点；同次 E2E 据实交付失败回执。 |
| 推荐点实测未达 SLA 或预测超差 | 仅在原件有效时按 4.2 补测缺点。无合规点或证据不合法，不进入正式窗口。 |
| 正式窗口失败或拒签 | 不更新双指针；S4 的 E2E 故障诊断必须新开会话，不继承节点或工作树。缺少有效裁决的审计中断保留待审状态。 |

S3/S4 确认失败时统一经 `route_failure_to_debug_fix` 回到本轮下一次 S2，只有一份 `failure_receipt.json`。门禁完整性错误不得当成可重试成绩。

---

### 9.2 全系统唯一 16 条底线硬门禁矩阵（`G01_CASE_SPEC_INVALID` .. `G16_AUDITOR_REJECTED`）

| 编号 | 门禁码（唯一标识符） | 所在模块与触发函数 | 硬拦截条件 | 恢复与出路 |
|---|---|---|---|---|
| 01 | `G01_CASE_SPEC_INVALID` | `state_store.load_case_spec()` | `cases/<case_id>/case_spec.json` 缺失必填合同字段、`framework_version` 非 `"v3"`、含废弃阶段/角色名，或存在未初始化的合法参数。 | 拒绝启动；提示按 v3 合同模板通过 `python3 -m rsi init` 修正并初始化。 |
| 02 | `G02_CONTRACT_TAMPER_BLOCKED` | `state_store.verify_hmac_seal()` | `case_spec.json`、`loop_state.json` 或 `e2e_ledger.jsonl` 与仓外 `~/.config/devin/rsi_seals/<case_instance_id>/.seal.json` 的 HMAC 指纹不匹配。 | 冻结状态机流转，严禁继续执行，提示人工核查篡改或从受信任快照恢复。 |
| 03 | `G03_CASE_STOPPED_BY_USER` | `daemon.check_stop_state()` | 检测到 `cases/<case_id>/stop_state.json` 处于已由用户通过 `python3 -m rsi stop` 触发的停止态。 | 立即优雅收尾并保持停机态，直到用户显式执行 `python3 -m rsi resume --case <case_id>`。 |
| 04 | `G04_PATH_BOUNDS_OR_SYMLINK` | `paths.resolve_case_path()` | 路径包含 `..` 逃逸、指向允许工作根之外，或经符号链接穿透至沙箱外部（已白名单放行 `devin-overflows-*` 只读溢出目录）。 | 立即拒绝读写操作并记录路径审计异常。 |
| 05 | `G05_PROTECTED_FILE_WRITE` | `hooks_guard.check_pre_tool_use()` | 非控制面角色尝试直接写入受保护状态文件（`case_spec.json`、`loop_state.json`、`e2e_ledger.jsonl`、`.seal.json`、`.audit_tokens.json`、`audit_receipt.json`），或 `light` 角色（`io_scribe`）尝试修改代码/执行集群命令。 | `PreToolUse` 硬拦截工具调用并返回明确拒绝码。 |
| 06 | `G06_KERNEL_SOURCE_READ_BLOCKED` | `hooks_guard.check_pre_tool_use()` | 任何子 Agent 尝试直接读取进程外密封密钥库（`~/.config/devin/rsi_seals/` 下的 `.hmac.key` / `.seal.json` / `.audit_tokens.json`；S1 架构设计另限制在指定输入和知识库，其他任务仓库内代码与数据开放只读，写操作由 `G05` 拦截）。 | `PreToolUse` 硬拦截密钥读取请求，防止对称签名密钥或口令哈希泄漏。 |
| 07 | `G07_ARCH_NOTE_ISOLATION` | `state_store.check_arch_note_access()` | 非 `RSI_ROLE=architect` 角色尝试读写 `~/.config/devin/rsi_seals/<case_instance_id>/architect_notes.md`（或调用 `python3 -m rsi arch-note`），或 `auditor` / `profiler` / `io_scribe` 试图携带历史 `resume` 记忆。 | 硬拦截越权访问与记忆污染，强制零记忆角色使用全新会话。 |
| 08 | `G08_NODE_LEASE_VIOLATION` | `hooks_guard.check_remote_exec_scope()` | 远端执行目标节点不在 `RSI_ALLOWED_NODES` 当前租约集合内，或在 `S0_CONTRACT` 阶段尝试发起集群访问。 | 硬拦截执行，要求仅在租约节点池内通过 `tools/managed_cluster_exec.py` 调度。 |
| 09 | `G09_WORKTREE_CROSS_WRITE` | `hooks_guard.check_worktree_boundary()` | `worker`（绑定 `RSI_TASK_ID` 与 `RSI_WORKTREE`）尝试向其他任务的 `cases/<case_id>/wt_<other_task_id>/` 或主干源码树写入文件。 | 硬拦截跨工作树写入，保障并发实验完全隔离。 |
| 10 | `G10_SUBAGENT_NESTING_BLOCKED` | `hooks_guard.check_pre_tool_use()` | 任何子 Agent（非控制面主控）尝试嵌套调用派单工具拉起二级子 Agent。 | 立即硬拦截，所有派单必须由控制面统一调度并记录至 `cases/<case_id>/dispatches/`。 |
| 11 | `G11_DESTRUCTIVE_CMD_FORBIDDEN` | `hooks_guard.check_destructive_command()` | 命令包含高危全局破坏操作（如 `docker container/system prune`、无 `--run-tag` 过滤的全局 `kill`/`pkill`、删除只读基线或账本）。 | 硬拦截命令执行，要求仅使用带 `--run-tag` 作用域的安全清理。 |
| 12 | `G12_POSTRUN_DEVICE_NOT_IDLE` | `wave_scheduler.verify_node_clean_or_quarantine()` | 运行结束 `finally` 清理后，节点加速设备仍存在 `mem_used_mib > 0`、残留进程或硬件异常告警。 | 立即将异常节点标为 `QUARANTINED` 隔离，禁止后续任务调度至该节点，健康节点继续。 |
| 13 | `G13_ACTIVATION_PROOF_UNMET` | `verifier.verify_activation_proof()` | 优化改动声明启用新路径，但实测探针计数为 `0` 或检测到静默回退（fallback）至旧实现路径（即使吞吐/精度全绿）。 | 硬拦截准入，由 `io_scribe + e2e` 生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`。 |
| 14 | `G14_ACCURACY_OR_TAU_FAILED` | `verifier.verify_accuracy_gates()` | 非 `pixelwise_exact` 改动缺失 `accuracy_min.jsonl`；当 `frozen_base.jsonl` 已存在时做配对精度校验（主集 `< base * 0.98`、长文净少对 `> max(2, 3%)`、新增 `zlib` 复读 `> max(3, 0.3%)`、总占比 `>= 1%`、或关闭 `ignore_eos` 自然 $\tau$ 缺失/退化）；当 `y0_status == "NOT_RUNNABLE"` 尚无 `frozen_base.jsonl` 时，首个可运行版本直接对照 `accuracy_subset_lock.json` 客观标准答案（Gold Labels）、最小解码长度与 `zlib` 复读率上限校验（消除循环依赖）。 | 硬拦截合流或入账，生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`；若为 `NOT_RUNNABLE` 首轮且通过，在 `S4_FORMAL` 经 `auditor` 验真后固化为 `frozen_base.jsonl`。 |
| 15 | `G15_FORMAL_CONTRACT_VIOLATION` | `verifier.verify_formal_contract()` | 仅拦截正式压测契约真实性违规：缺失 `unit` 元数据；未满足四重排空（`is_complete`/`was_cancelled`/`cancelled_request_count`/`in_flight`）；正式窗口 `submission_valid=false`（且非用户确认短窗）；预热与场景合同不符（见 `docs/tools/aiperf.md` 第 6 节）或 `pre_score_cache_zero.json` 非零；物理设备分母缩减；或错位并发强行比对。**不设“保守增益不足 0.5% 或无正收益拦截入账”的限制——凡合规完赛的真实测量结果不论吞吐高低 100% 如实写入 `e2e_ledger.jsonl`。** | 拒绝入账；若为正式阶段则生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`。 |
| 16 | `G16_AUDITOR_REJECTED` | `verifier.verify_audit_and_commit_binding()` | 发生在 `S4_FORMAL` 正式压测完赛后（无 `permit` 令牌概念）：一次性 `.audit_tokens.json` 口令缺失/重放、`s4_run/meta_and_git.json` 与 `s4_run/audit_receipt.json` 绑定的 40 位 `commit_c` 不一致，或零记忆 `auditor` 通过 `python3 -m rsi audit-sign --verdict REJECT` 拒签（如检出代码跳过层、截断作弊或伪造原件）。 | 拒绝将该版本采信为有效 `working_trunk` / `best_champion`，生成 `failure_receipt.json` 回退 `S2_OPTIMIZE (DEBUG_FIX)`。 |

---

## 第 10 章 · 实时看板（`8796` & `8795`）适配改造规格

看板服务由 `rsi/board/server.py` 提供，统一通过 CLI `python3 -m rsi board --case <case_id> [--port-project 8796] [--port-timeline 8795]` 启动。

### 10.1 `8796` 项目主看板 5 大核心面板与 `cases/<case_id>/board_state.json` 规格

`8796` 端口提供面向当前 Case 的工程状态实时看板，控制面原子写入 `cases/<case_id>/board_state.json`。HTTP 查询按当前状态只读重算，回看时按 `round` 和 `attempt` 同时定位，不借用其他尝试的结果。

#### 5 大核心面板规格

1. **面板 ①：五阶段与 `DEV_OPT / DEBUG_FIX` 状态条**
   - 顶部横向展示 `S0_CONTRACT → S1_PREPARE → S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL` 主状态机进度条。
   - 在 `S2_OPTIMIZE` 与回退环路中，显示当前子模式 `s2_mode`、轮次 `round_id`、尝试序号 `attempt_id` 与当前 `commit_c` 短哈希。仅在已确定时显示 `round_intent` 徽章；值为 `null` 时隐藏，不沿用上次意图。
2. **面板 ②：双指针对比卡（`best_champion` vs `working_trunk`）**
   - 并排对比两个独立演进指针，彻底解决“跨代架构切换初期性能暂时低于老架构冠军”导致的误判：
     - **`best_champion`**：历史已通过 `S4_FORMAL` 完整门禁与 `auditor` 签章的最高性能存档（记录 `commit`、`round_id`、`arch_label`、各自最优点并发 `optimal_concurrency`、单设备吞吐 `tok_s_per_unit` 与理论上限余量百分比）。
     - **`working_trunk`**：当前主干演进基座（允许 `architect` 切换至新架构路线，即使初期吞吐低于 `best_champion` 也能独立跟进演进，记录其自身当前最优点指标及相对 `best_champion` 的差值）。
   - 仅当 `working_trunk` 在各自最优点正式超越 `best_champion` 且通过 `S4_FORMAL` 全套门禁（`G15`、`G16`）时，才原子刷新 `best_champion`。
3. **面板 ③：Wave 节点池实时矩阵（仅渲染真实 `allowed_nodes`）**
   - 严格读取 `cases/<case_id>/board_state.json` 中的 `allowed_nodes` 真实节点列表进行渲染（禁止展示任何写死或占位节点）。
   - 每个节点卡片实时展示：当前状态（`IDLE` / `LEASED` / `CLEANING` / `QUARANTINED`）、绑定 `task_id` 与 `run_tag`、各物理加速设备内存占用（清理态必须归零 `mem_used_mib == 0`）及硬件健康告警状态。
4. **面板 ④：任务卡分列会话、报告、验收和合流**
   - `agent_sessions.json` 的 `COMPLETED` 只表示会话结束。`worker_result.json` 中的状态、激活、精度与性能是自报明细，不是审批依据。
   - `status` 只投影本次冻结的 `module_outcomes`；没有记录就显示未记录。仅验收成功的 Worker 且同次评审清单与冻结摘要一致时可显示 `APPROVED_FOR_S3`。Profiler 不参与合流。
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
  "round_intent": "architecture_bringup | perf_optimization | null",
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
      "session_status": "<str|null>",
      "reported_status": "<str|null>",
      "status": "PENDING | SUCCEEDED | FAILED | TIMED_OUT",
      "review_status": "APPROVED_FOR_S3 | SHELVED | null",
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
2. **上下文与权限**：两个视图都用本次 ATIF 最后一次推理的 `metrics.prompt_tokens`，不是累计量。按实际模型 UID 从 `devin models list --format json` 取 `max_context_tokens`，按占比着色（60% 黄、90% 红，仅作显示，不是压缩阈值）。缺数据展示未知。派单请求和导出的实际 `agent.extra.permission_mode` 分列，未导出时不推断实际权限。
3. **耗时与事件关联**：标注每次会话的起止时间、未交付时的补续标记以及关联的 `task_id` / `round_id` / `attempt_id`，便于定位长尾阻塞会话。

---

## 第 11 章 · 框架施工本身的三档模型（`heavy / medium / light`）分工规范

框架开发分工如下：

| 模型档位 | 核心施工职责 | 明确禁止事项 |
|---|---|---|
| **`heavy`** | 1. 冻结微内核跨模块接口签名、JSON Schema 与错误枚举契约（`rsi/paths.py`、`rsi/state_store.py`、`rsi/verifier.py`、`rsi/wave_scheduler.py`、`rsi/daemon.py`）。<br>2. 审查安全边界、防作弊红线（HMAC 封印、`G01`..`G16` 门禁闭环、`activation_proof`、错位并发防骗）与状态机无死锁完备性（10 类异常回退闭环）。<br>3. 撰写并审定《首席架构师任务书》（`rsi/handbook/architect.md`）与 `sizing` / `auditor` 任务书核心裁决规则。 | 严禁让 `heavy` 承担大段样板文件读写、静态文档搬运、`tools/` 头注释批量补齐或格式整理。 |
| **`medium`** | 1. 并发编码实现微内核核心模块：`rsi/paths.py`、`rsi/state_store.py`、`rsi/hooks_guard.py`、`rsi/agent_runner.py`、`rsi/wave_scheduler.py`、`rsi/verifier.py`、`rsi/adapters/aiperf.py`、`rsi/kb.py`、`rsi/daemon.py`、`rsi/board/server.py` 及 4 个 `tools/*.py`。<br>2. 编写并调试 Layer 1 至 Layer 4 全部 42 条自动化测试用例（`TC-01` ~ `TC-42`）与 `FakeClusterHarness` 本地沙箱夹具，跑通定向与全量回归。 | 严禁擅自修改已冻结的跨模块公共契约、放宽 `G01`..`G16` 硬门禁阈值，或引入任何硬件/模型/引擎硬编码。 |
| **`light`** | 1. 同步整理并落盘无场景绑定工具说明书（`docs/tools/{aiperf,accuracy_harness,trace_replay,cluster_exec}.md`）及标准角色任务书文本同步（`rsi/handbook/{profiler,worker,e2e,io_scribe}.md`）。<br>2. 批量核对并补齐 `tools/*.py` 前 40 行标准四段式头注释，执行 `kb` 索引与静态格式同步。<br>3. 汇总施工进度、文件清单与测试产物摘要。 | 严禁修改微内核核心控制流、安全守卫 `rsi/hooks_guard.py` 或裁判器 `rsi/verifier.py` 实现。 |

---

## 第 12 章 · 离线测试与验收

### 12.1 四层测试架构与本地 `FakeClusterHarness` 沙箱夹具设计

运行 `python3 -m pytest tests/` 执行全量离线回归。以下列出最初的四层基线，另有 L5 生产入口、L6 单元测试和 [Wave 并行](../tests/test_wave_parallel.py)、[交接](../tests/test_wave_handoffs.py)、[Sizing](../tests/test_round_sizing.py)、[S3 选点](../tests/test_s3_selection.py) 专项测试。

1. **Layer 1 · 全仓零硬编码与工具头注释静态契约测试（`tests/test_l1_neutrality_and_contracts.py`）**
   - 静态扫描框架微内核源码、`docs/tools/` 与 `tools/`，拦截任何具体硬件型号、模型名、引擎名、集群主机名或魔数泄漏；校验异构 `case_spec.json` 解析、4 个 `tools/*.py` 前 40 行四段式头注释契约，以及 `rsi/kb.py` 旧别名向后兼容映射。
2. **Layer 2 · 路径、封印、守卫、生效证据与三档原件裁判器单元与防作弊变异测试（`tests/test_l2_guard_and_verifier.py`）**
   - 针对 `rsi/paths.py`、`rsi/state_store.py`、`rsi/hooks_guard.py`、`rsi/verifier.py` 的独立单测与防作弊变异注入，精确校验 `G01_CASE_SPEC_INVALID` 至 `G16_AUDITOR_REJECTED` 拦截行为。
3. **Layer 3 · 基于 `FakeClusterHarness` 的五阶段全链路、双指针演进、非逐元素最小集精度与 10 类异常回退无死锁集成测试（`tests/test_l3_daemon_e2e_flows.py`）**
   - 构造纯内存/临时目录驱动的 `FakeClusterHarness` 沙箱夹具，可编程模拟远端节点设备内存占用、进程存活/中途断连崩溃、压测原件导出、`sizing` 预测曲线、精度评测结果及子 Agent 空工具退出（`tool_calls=[]`），在本地快速遍历 `S0_CONTRACT` 至 `S4_FORMAL` 闭环、跨代双指针演进与全部 10 类异常恢复路径。
4. **Layer 4 · 历史真实压测原件全量兼容回放测试（`tests/test_l4_real_exports_replay.py`）**
   - 直接加载脱敏归档的历史真实工具导出包（含正常包、满错包、取消截断包、带 `cases/<case_id>/` 前缀路径包）及看板聚合快照，验证 `rsi/adapters/aiperf.py`、`rsi/verifier.py` 与 `rsi/board/server.py` 重算零报错且数值、核验灯、双指针与真实 `allowed_nodes` 聚合完全精确。

---

### 12.2 原始基线用例（`TC-01` 至 `TC-42`）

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
| `TC-16` | `test_l2_verifier_warmup_zero_and_cache_clean_required` | 1) 未声明原生预热的零缓存合同下导出显示 `warmup_request_count=10` 或 `RSI_DISABLE_CLIENT_WARMUP != 1`；<br>2) `warmup_request_count=0` 但 `pre_score_cache_zero.json` 显示残余条目 `> 0`；<br>3) 两者均清零。 | 调用 `verifier.verify_formal_contract(export, clear_receipt, contract)`。 | 情形 1 与 2 均触发 `G15_FORMAL_CONTRACT_VIOLATION` 硬拦截；情形 3 放行。 |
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
