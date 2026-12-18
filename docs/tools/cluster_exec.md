# `cluster_exec` 受控集群执行与设备生命周期规范

> **定位与零硬编码约束**：本文档定义 `tools/managed_cluster_exec.py` 的参数化远端执行、节点租约隔离、作用域命名及异常退出清理验零规范。所有 `medium` 档位集群执行角色（`profiler`、`worker`、`e2e`）均须严格遵守。严禁在脚本、命令模板或本文档中硬编码任何跳板地址、主机名、IP、容器镜像名或加速设备型号。

---

## 1. 跳板与执行模板参数化（Parameterized Jump & Exec Templates）

控制面和 Agent 均使用合同 `cluster.exec_config_path` 指定的配置。开局在各自执行环境核对跳板与日志回收模板：只使用本环境允许的连接方式，不依赖其他进程的控制套接字或上个会话的代理端口。首次远端操作先在已获租约的节点上 `--probe-only`；连接失败不是设备占用，也不能据此宣布空闲。

所有跨节点探测、引擎拉起、压测与清理操作必须通过外部注入的参数化模板完成，禁止内置固定主机拓扑：

1. **模板占位符规范**：
   - 通过 CLI 参数 `--jump-cmd-template <str>` 或 `--config <json>` 中的 `jump_cmd_template` 注入远端执行通道（例如包含 `{node}`、`{cmd}` 等占位符的 SSH 或调度器包装模板）。工具按 SSH 层级对 `{node}` 和 `{cmd}` 转义，确保整条命令（包括变量展开和管道）在目标节点执行。两跳模板直接写 `ssh <jump_alias> ssh -F <remote_ssh_cfg> {node} {cmd}`，**切勿**在 `{cmd}` 外层再额外包裹单引号以免截断转义。
   - 设备探针命令（`device_probe_cmd` / `--idle-probe-cmd`）、远端清理命令（`cleanup_cmd_template`）、远端日志拉取命令（`log_pull_cmd_template`）及附加环境变量（`env`）全部经 CLI 或 `--config <json>` 外部注入；多目标节点任务与探针均并行执行。
   - **探针非空 JSON 输出契约（Fail-Closed）**：`device_probe_cmd` / `--idle-probe-cmd` 在标准输出上必须打印非空设备状态 JSON 数组（如 `[{"device_index": 0, "mem_used_mib": 0, "active_pids": [], "health_ok": true}]`）；未配置探针或输出为空一律按未知不洁判定（`clean_verified = false`）。
2. **命令互斥与只读探测**：
   - `--cmd <str>` / `--script <path>`（二选一）与 `--probe-only`、`--cleanup-only` 互斥。
   - 执行仅探活或健康检查时使用 `--probe-only`，不拉起任何业务容器或推理负载。

---

## 2. `RSI_ALLOWED_NODES` 租约遵守（Node Lease Enforcement）

多任务并发调度期间，各 Worker 与实验任务必须严格运行在波次调度器授予的物理节点租约范围内：

1. **租约来源与回落机制**：
   - 目标节点由 `--nodes <csv>` 指定；未传 `--nodes` 时默认回落读取环境变量 **`RSI_ALLOWED_NODES`**。
2. **越界硬拦截（`G08_NODE_LEASE_VIOLATION`）**：
   - 执行前工具强制校验 `--nodes` 与 `RSI_ALLOWED_NODES` 的合法性：若两者均为空，或目标节点列表中包含任何不在 `RSI_ALLOWED_NODES` 授权集合内的节点，立即拒绝执行并触发 **`G08_NODE_LEASE_VIOLATION`**，严禁擅自跨节点抢占资源。

---

## 3. `--run-tag` 唯一作用域命名与防误伤隔离

集群可能同时承载多个并行实验任务或他人作业，所有远端资源必须绑定唯一运行标签，严禁全局通配清理：

1. **唯一作用域命名**：
   - 派单内保留原始 `RSI_RUN_ID`，默认直接用作 `--run-tag`。并行或多试次启动用 `--run-tag "${RSI_RUN_ID}_<trial>"`，后缀以 `_`、`.` 或 `-` 分隔，只用字母、数字和 `_.-`，不含 `..`。实例的资源标签须与实际传入的 `--run-tag` 一致。
   - `managed_cluster_exec.py` 在启动前按当前任务、租约标签和目标节点登记子任务，清场验零后撤销。守护进程先将本租约从 `LEASED` 切到 `CLEANING`，再按已登记的标签逐个拉日志、清理，最后核验父任务和设备。清场中的节点仍归原任务，但不再接受启动；中断后继续按原标签处理，只有验零的节点才能释放或交接。不要改写 `dispatches/` 的登记文件，或另起未登记标签。
   - 容器命名必须遵循唯一作用域格式：**`rsi_<case_id>_<run_tag>`**（配合 `docker run --rm -i --name rsi_<case_id>_<run_tag>`）。
   - 远端进程组与临时文件同样必须以 `--run-tag` 作为唯一隔离前缀或标签。
2. **禁止破坏性全局命令（`G11_DESTRUCTIVE_CMD_FORBIDDEN`）**：
   - 清理阶段仅允许终止和删除匹配当前 `--run-tag` 的容器、进程组与临时目录。
   - **严禁执行全局 `kill`、`pkill -f` 宽泛匹配或 `docker container prune` / `docker system prune`**，防止误伤同机并发 Worker 或其他用户任务，违者触发 `G11_DESTRUCTIVE_CMD_FORBIDDEN`。

---

## 4. `finally` 先拉日志再清理验零规范（Log-Pull-First & Post-Run Zeroing）

无论远端执行是正常结束、内部报错退出、信号中断（`SIGTERM` / `SIGINT`）还是触发 `--timeout-s` 硬超时，`managed_cluster_exec.py` 的 `try ... finally` 块必须严格按以下四步顺序收尾，缺一不可：

1. **Step 1 · 优雅停进程**：
   - 向匹配 `--run-tag` 的远端进程组与容器发送 `SIGTERM`，在 `--grace-s` 宽限期内等待排空；超时未退出时升级发送 `SIGKILL`。
2. **Step 2 · 先完整拉回日志（不可逆销毁前）**：
   - **必须在销毁容器或删除远端工作目录之前**，将远端 `remote_log_glob` 匹配的引擎与系统日志完整同步拉回本地 `--engine-log-dir`（默认回落 **`RSI_ENGINE_LOG_DIR`**）。
   - 同步结果记录于执行收据 `exec_receipt.json` 的 `logs_pulled` 与 `pulled_files` 字段。 传输失败不能声称原件齐备，也不能跳过清理和验零。日志、清理、设备和进程探针各自有超时；不能只给第一步留时间。
3. **Step 3 · 作用域清理**：
   - 按 `--run-tag` 精确清理对应的容器与远端临时文件（也可通过 `--cleanup-only` 单独触发断点补清）。
4. **Step 4 · 全卡设备归零核验（`G12_POSTRUN_DEVICE_NOT_IDLE`）**：
   - 重新在全部目标节点上执行 `device_probe_cmd`，逐卡检查设备显存占用与活跃进程，写入 `postrun_devices`（含 `node_id, device_index, mem_used_mib, active_pids, health_ok, clean_verified`）。
   - 清场与 `--probe-only` 都在设备探针后检查原运行是否仍活动。默认按完整 `run_tag` 或容器名探测；配置 `active_probe_cmd` / `--active-probe-cmd` 时，命令应返回 `{"run_active": true}` 或 `{"run_active": false}`。命令失败或无输出视为未知。
   - 全部设备 **`mem_used_mib == 0`**、无 `active_pids`、`health_ok == true` 且确认原运行已退出，才置 **`all_devices_clean = true`**。
   - 若任意节点任意设备未恢复空闲或存在硬件告警，立即置 `all_devices_clean = false` 并返回非零退出码（触发 **`G12_POSTRUN_DEVICE_NOT_IDLE`**），由调度器将该脏节点隔离入 `quarantined_nodes`，不阻塞其余健康节点继续运行。
