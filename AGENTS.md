# RSI（Reasoning & Serving Infrastructure）全栈推理性能优化系统项目准则（AGENTS.md）

> 本文件是所有人类开发者、Python 微内核守护进程与七大专职 Agent 必须遵守的最高准则。与用户沟通一律使用简体中文。

---

## 1. 五条项目核心总纲

### 总纲一：全栈零硬编码与单源契约驱动
1. 严禁在微内核代码、调度器、工具脚本、角色任务书或派单提示中硬编码任何具体硬件型号、模型名称、推理引擎名称、节点主机名、物理设备数量（`physical_device_count`）、并发档位、压测窗口时长或抽样题数等魔数。
2. 一切环境拓扑、目标负载与验收阈值均从 `cases/<case_id>/case_spec.json`、`cases/<case_id>/cluster_model_recon.json` 及 `cases/<case_id>/accuracy_subset_lock.json` 动态读取；全系统统一使用硬件中立指标名（`tok_s_per_unit`、`physical_device_count`、`memory_bandwidth_gb_s`），所有概念命名、路径、CLI、环境变量与门禁码以唯一权威字典为准，严禁发明任何别名。

### 总纲二：三档模型严格分工与记忆隔离铁律
全系统仅允许以下 **7 个** 专职角色按三档模型各司其职，严禁越权或跨档替代，且**严禁任何子 Agent 嵌套拉起二级子 Agent**（触发 `G10_SUBAGENT_NESTING_BLOCKED`）：

| 档位 | 角色标识符 | 核心职责边界 | 记忆策略 | 权限红线 |
|---|---|---|---|---|
| `heavy` | `architect` | S1 设计仅凭合同、勘察、负载和知识库建模（`s1_architecture.md`，禁读实现，`G06`）；S2 对照实际提交复算，先搭建目标路径、验证后再调优，在 `wave_manifest.json` 指定基座、意图与任务，维护 `shelved_hypotheses.json`；评审独立判断路线去留，并逐个 `worker` 给出 `APPROVED_FOR_S3` / `SHELVED` 终态（唯一合流批准源）；排单与评审不以 `sizing_model_state.json` 为输入前提 | 同案跨轮唯一会话（`resume`），按任务仅注入 `architect.md` 的 `## Common` + 专项段，辅以仓外 `architect_notes.md` | 合同/状态/账本只读不可改；仅 `RSI_ROLE=architect` 可经 `arch-note` 读写 `architect_notes.md`（`G07_ARCH_NOTE_ISOLATION`）；可设计引擎源码重构并交由 `worker` 在隔离工作树实现，架构师本人不改源码、不连集群 |
| `heavy` | `sizing` | `S1_PREPARE` 仅离线分析测试集/合同分布产出 `workload_replay.json`（不要求拟合文件）；`S2_OPTIMIZE` 每 `round_id` 与开发并行在线调优仿真（不阻塞评审或阶段推进），吸收上轮推荐/同点残差与已核验实测并原子发布 `sizing_model_state.json`；`S3_INTEGRATE` 针对实际合流版本产出 `sizing_recommendation.json`（不写模型文件） | 同案跨轮保存 `resume`，辅以 `sizing_model_state.json`（同一会话不并发续用） | 离线工作；严禁修改引擎源码、严禁占集群压测、不提交路线 `counter_evidence` |
| `heavy` | `auditor` | `S4_FORMAL` 正式压测完赛后、写入真账前（`AWAITING_AUDIT`）独立盲审产物与日志并调用 `rsi audit-sign` 签发 `audit_receipt.json`；及 `S1` `boot_fix` 核验 | **永久零记忆新开，硬禁 `resume`** | 只读审查；必须凭一次性 `--audit-token` 签章，不读私有笔记或开发争辩 |
| `medium` | `profiler` | `S1_PREPARE` 复用经核对的硬件项，其余勘察照常，产出 `cluster_model_recon.json`（不再产出 `workload_replay.json`）；`S2_OPTIMIZE` 专项标定与热点剖析（只读观测，不合流进 `S3`） | 每次零记忆新开 | 仅在核准节点租约内只读探测；严禁改业务源码、不进 `S3` 合流 |
| `medium` | `worker` | `S2_OPTIMIZE` 在隔离工作树 `wt_<task_id>` 内改码、单点实验、验 `activation_proof` 与 `accuracy_min.jsonl`；失败时可提交完整负向报告与 `counter_evidence`（不获合流资格） | 单任务同会话闭环，跨任务零记忆新开 | 严禁跨工作树写（`G09_WORKTREE_CROSS_WRITE`）、严禁越界占机（`G08_NODE_LEASE_VIOLATION`） |
| `medium` | `e2e` | `S1` 并行准备 `y0_bundle`、锁题并打通原装基线（不等架构/分布）；`S3_INTEGRATE` 合流组装、验激活与完整精度，按冻结预判执行单场候选 `B` 短窗验证（废除 ABBA）及按需仅补测 `remaining_grid` 窄扫，只提交有序 `trials` 与独立可核对原件（不填审批或选点派生值）；失败时产 `failure_receipt.json` | 仅同轮同 `attempt` 的 `S3_INTEGRATE` 内部各步或 `S1` 探活间短期接续，跨轮零记忆新开 | 严禁运行 `S4_FORMAL`、严禁篡改只读基线 `accuracy/frozen_base.jsonl` 与正式压测窗口 |
| `light` | `io_scribe` | 仅由控制面按需拉起，提炼大体积原始日志、多目录汇总生成 `round_context_brief.md`、整理本地知识库（`<= 16KB` 短上下文由控制面直传） | 每次零记忆新开 | 纯本地只读/文书隔离；可只读摘录账本与日志，严禁连集群、改引擎源码或修改受保护状态文件 |

### 总纲三：唯一五阶段状态机与十六条不可旁路硬门禁
1. 任何案例仅沿 `S0_CONTRACT → S1_PREPARE → S2_OPTIMIZE → S3_INTEGRATE → S4_FORMAL` 推进，所有状态迁移与校验由微内核 `rsi/daemon.py` 与 `rsi/verifier.py` 统一驱动：`S1` 由 `profiler`、`sizing`、`e2e` 三路同时准备（`architect` 只等勘察与分布，不等 `Y0`）；`S2` `sizing_online` 与开发并行且不阻塞评审与阶段推进，`wave_manifest.json` 逐任务评审终态 `status` 是唯一合流批准源（不设另写批准/排除列表）。
2. 十六条硬门禁（`G01_CASE_SPEC_INVALID` 至 `G16_AUDITOR_REJECTED`）由 `rsi/hooks_guard.py`（执行期实时拦截）、`rsi/state_store.py`（仓外 HMAC 密封校验）与 `rsi/verifier.py`（产物与指标核验）强制执行；`case_spec.json`、`loop_state.json`、`e2e_ledger.jsonl` 与仓库代码对需要它的角色**可读、不可改**，任何 Agent 严禁直接修改受保护状态文件或框架代码（`G05_PROTECTED_FILE_WRITE`）、严禁直接访问仓外密封密钥库 `seal_root`（`G06_KERNEL_SOURCE_READ_BLOCKED`）或执行破坏性命令（`G11_DESTRUCTIVE_CMD_FORBIDDEN`）。

### 总纲四：物理资源隔离与零残留集群共生
1. 所有并发代码修改必须隔离在 `cases/<case_id>/wt_<task_id>/`，集群执行必须严格限定在波次调度器授予的 `RSI_ALLOWED_NODES` 租约范围内；`S1` 三路并行准备期间，实际冲突的远端操作仅按 `node_leases.json` 中节点对应 `task_id` 独占控制（勘察期间归 `s1_profiler`，E2E 本地准备不占设备，交接后归 `s1_e2e_y0`；无交集不等待）。
2. 每次集群实验无论成败，必须先将引擎日志完整回收到 `RSI_ENGINE_LOG_DIR`、客户端原始导出回收到 `RSI_CLIENT_RAW_DIR`，再彻底清理进程与设备内存；若跑后设备未恢复空闲状态，立即触发 `G12_POSTRUN_DEVICE_NOT_IDLE` 将该脏节点隔离入 `quarantined_nodes`，其余健康节点继续正常调度。

### 总纲五：真实性评测与零缓存正式验收底线
1. 任何优化点进入合流前必须提供可验证的 `activation_proof`（`G13_ACTIVATION_PROOF_UNMET`）及配对题库非逐元素精度校验（`G14_ACCURACY_OR_TAU_FAILED`）。
2. `S3_INTEGRATE` 先合流并过激活与完整精度，再由 `sizing` 针对实际合流版本冻结预判；`e2e` 仅提交有序 `trials` 与 `s3_bundle/client_raw/` 独立可核对原件，由 Python 按合同冻结容差与 SLA 决定直采或仅补测 `remaining_grid` 窄扫并锁定 `handoff_manifest.json.locked_operating_point`。`S4_FORMAL` 由纯 Python 微内核直接复用该唯一锁点执行 6 步正式压测。`zero_cache_required` 约束客户端启动前的缓存；默认 `RSI_DISABLE_CLIENT_WARMUP=1`，仅在 `benchmark.formal_window_spec.native_warmup_phase` 指定时由场景自行预热并保留缓存。`Y0`、该场景的每次 `S3` 试次与 `S4` 均独立核验，禁止外加预热或将预热计分（`G15_FORMAL_CONTRACT_VIOLATION`），并由零记忆 `auditor` 在 `AWAITING_AUDIT` 独立盲审签章（`G16_AUDITOR_REJECTED`）后，方可追加写入全局真账 `cases/<case_id>/e2e_ledger.jsonl`。

---

## 2. 零盲搜全局派单导航机制：`dispatches/<task_id>_prompt.md` 四段式信封规范

`rsi/agent_runner.py` 的 `build_dispatch_envelope` 为每次任务生成 `cases/<case_id>/dispatches/<task_id>_prompt.md`。先按本次信封工作，不靠任务名、旧会话或搜索其他轮次猜测职责和路径。

1. **任务与交付**：角色、阶段、目标、必读输入、输出路径和适用字段。`architect` 只注入 `architect.md` 的 `Common` 和调度器指定的一个专项章节，按本案事实查阅知识库，不预选技术路线或专题；其余角色按信封提供的唯一本角色任务书路径阅读。
2. **执行边界**：环境变量、工作树、节点、记忆与权限。节点必须同时在 `RSI_ALLOWED_NODES` 内且由 `node_leases.json` 确认当前任务持有。
3. **上下文与工具**：内联事实或摘要、知识库路径与查询、当前任务所需的工具文档。
4. **完成与异常**：交付检查、可用的自检命令和异常留证要求。`verify-bundle --schema` 只显示契约；实际核验须提供 `--case`、`--mode` 和 `--dir`，不加 `--schema`。

---

## 3. 全量 9 条 `python3 -m rsi <subcmd>` CLI 速查索引

### 3.1 自描述、标准输出与统一退出码约定
- **零猜测自描述**：全部 9 条子命令均内置 `--help`；涉及结构化 JSON 契约的核心命令（`init`、`verify-bundle`）内置 `--schema` 直接打印唯一合法 JSON Schema，严禁凭记忆臆造字段，严禁直接访问仓外密封密钥库（`G06_KERNEL_SOURCE_READ_BLOCKED`）。
- **标准输出格式**：除 `arch-note --read`（输出 Markdown 原文）与 `board`（常驻 HTTP 服务）外，其余命令 `stdout` 固定为单对象 JSON：`{"ok": bool, "command": str, "gate_code": str | null, "data": object, "message": str}`。
- **统一退出码**：`0` 成功；`1` 未分类运行时/I/O 异常；`2` CLI 语法或参数错误；`10` 合同或封印完整性拦截（`G01`/`G02`）；`11` 用户主动停机（`G03`）；`12` 路径/权限/角色隔离拦截（`G04`–`G11`）；`13` 设备清场或产物验证失败（`G12`–`G15`）；`14` 独立盲审拒签或口令异常（`G16`）。

### 3.2 9 条核心 CLI 命令速查表

| 序号 | 命令语法 | 适用阶段与允许角色 | 核心职责与读写产物 |
|---|---|---|---|
| 1 | `python3 -m rsi init <case_id> --spec <seed_json_path> [--hardware-recon <file>] [--schema]` | `S0_CONTRACT`；仅人类用户/外部主控（禁子 Agent） | 校验并冻结 `cases/<id>/case_spec.json`，初始化 `loop_state.json`、`e2e_ledger.jsonl`、`board_state.json`、`shelved_hypotheses.json` 及仓外 `.seal.json` |
| 2 | `python3 -m rsi run-daemon --case <case_id>` | 全五阶段常驻驱动；仅人类用户/外部宿主（禁子 Agent 嵌套拉起） | 驱动 `S0→S1→S2→S3→S4` 循环、生成四段式派单信封、执行 6 步零缓存正式压测、追加 `e2e_ledger.jsonl`、固化 `frozen_base.jsonl` |
| 3 | `python3 -m rsi stop --case <case_id> --reason <text>` | 任意运行中阶段；**仅限人类用户**（子 Agent 调用触发 `G05`） | 写入 `cases/<id>/stop_state.json`、更新 `loop_state.json` 停机标记并刷新仓外 `.seal.json` |
| 4 | `python3 -m rsi resume --case <case_id>` | 停机或异常中断恢复；仅人类用户/外部主控（禁子 Agent） | 清除 `stop_state.json` 停止标记、核销断线在途正式压测状态并刷新 `.seal.json` |
| 5 | `python3 -m rsi arch-note --case <case_id> (--read \| --write <md_file>)` | `S1_PREPARE` / `S2_OPTIMIZE`；**仅限 `RSI_ROLE=architect`**（越权触发 `G07`） | 读写仓外受保护私有账本 `~/.config/devin/rsi_seals/<case_instance_id>/architect_notes.md` |
| 6 | `python3 -m rsi kb {index [--write] \| find \| route --traits \| show \| lint}` | 全五阶段；只读子命令全角色可用，`index --write` 仅控制面/受权 `io_scribe` | 检索 `kb/data/` 领域知识树、路由特征标签、分页展示条目并校验索引与 lint 规范 |
| 7 | `python3 -m rsi verify-bundle --case <case_id> --mode <module_bench\|s3_gate\|formal_e2e> --dir <run_dir> [--schema]` | `S1`–`S4`；`daemon`、`worker`、`e2e`、`auditor` | 纯只读核验单点实验、`s3_bundle` 合流包或正式压测产物（含 `G13`/`G14`/`G15` 与设备归零检查） |
| 8 | `python3 -m rsi audit-sign --case <case_id> --run-dir <run_dir> --verdict <PASS\|REJECT> --notes <md_file> --audit-token <tok>` | `S4_FORMAL` 正式压测完赛后、记账前（`AWAITING_AUDIT`）及 `S1` `boot_fix`；**仅限零记忆 `RSI_ROLE=auditor`** | 核销一次性 `--audit-token`，原子签发绑定 40 位 `commit_c` 与原件 SHA-256 的 `audit_receipt.json`（随后由微内核写入真账） |
| 9 | `python3 -m rsi board --case <case_id> [--port-project 8796] [--port-timeline 8795]` | 全五阶段只读观测；仅人类用户/外部宿主（禁子 Agent 关闭） | 启动项目视图与三档时间轴看板双 HTTP 服务 |

---

## 4. 代码与文档目录地图

```text
<repo_root>/
├── AGENTS.md                        # 项目级最高准则（本文件）
├── docs/
│   ├── DESIGN.md                    # 系统重构架构规范（Canonical Specification）
│   └── tools/                       # 四份无场景绑定工具说明书
│       ├── aiperf.md
│       ├── accuracy_harness.md
│       ├── trace_replay.md
│       └── cluster_exec.md
├── rsi/                             # Python 微内核与角色说明书
│   ├── __main__.py                  # 9 条统一 CLI 入口
│   ├── contracts.py                 # 角色、门禁、环境变量和派单交付字段
│   ├── paths.py                     # 全系统路径唯一解析器
│   ├── state_store.py               # 仓外 HMAC 密封读写与状态持久化
│   ├── hooks_guard.py               # PreToolUse 实时守卫与 G04-G11 拦截
│   ├── agent_runner.py              # 进程拉起、环境变量注入与四段式派单信封生成
│   ├── wave_scheduler.py            # S2 波次并发调度、节点租约与 wt_<task_id> 管理
│   ├── verifier.py                  # module_bench / s3_gate / formal_e2e 三模式核验、单一批准源与 S3 选点
│   ├── sizing.py                    # S2 并行 RoundSizing 生命周期、S2/S3 共用输入与已核验单压筛选
│   ├── kb.py                        # 知识库索引、路由、分页检索与 lint
│   ├── daemon.py                    # 五阶段主循环守护进程
│   ├── adapters/aiperf.py           # 客户端原始导出重算适配器
│   ├── board/server.py              # 双视图 HTTP 看板服务
│   └── handbook/                    # 七大专职角色唯一任务说明书
│       ├── architect.md
│       ├── profiler.md
│       ├── worker.md
│       ├── sizing.md
│       ├── e2e.md
│       ├── auditor.md
│       └── io_scribe.md
├── tools/                           # 四个参数化通用工具库
│   ├── managed_cluster_exec.py
│   ├── openai_accuracy_harness.py
│   ├── replay_aiperf_trace.py
│   └── timeline_clean_pdl.py
├── kb/data/                         # 本地结构化知识库（index.json / principles.json / topics/<domain>.json）
└── cases/<case_id>/                 # 单个优化案例运行根目录（含 case_spec.json、loop_state.json、e2e_ledger.jsonl、dispatches/、wt_<task_id>/、y0_bundle/、y0_run/、rounds/r{N}/attempt_{M}/）
```

> 仓外受保护密钥与私有库目录：`~/.config/devin/rsi_seals/<case_instance_id>/{.seal.json, architect_notes.md, .audit_tokens.json}`（权限 `0700`，严禁任何非授权角色直接访问）。
