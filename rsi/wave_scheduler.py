"""Wave concurrency scheduler, exclusive node pool leasing, worktree lifecycle, and node quarantine."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

from rsi import verifier
from rsi.contracts import (
    COUNTER_EVIDENCE_ROLES,
    G12_POSTRUN_DEVICE_NOT_IDLE,
    ROLE_PROFILER,
    ROLE_WORKER,
    CleanupReceipt,
    LeaseState,
    NodePool,
    SessionResult,
    WaveReport,
)

ClusterExecFn = Callable[
    ..., CleanupReceipt | dict[str, Any] | Awaitable[CleanupReceipt | dict[str, Any]]
]

_SAFE_TASK_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_WORKER_PASS_STATUSES: frozenset[str] = frozenset({"PASS", "PASSED", "SUCCEEDED", "COMPLETED"})


def _repo_root_default() -> Path:
    return Path(__file__).resolve().parent.parent


def _validate_task_id(task_id: str) -> str:
    if not task_id or "/" in task_id or "\\" in task_id or ".." in task_id:
        raise ValueError(f"Invalid task_id: {task_id!r}")
    if not _SAFE_TASK_ID_RE.match(task_id):
        raise ValueError(f"task_id contains unsupported characters: {task_id!r}")
    return task_id


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _extract_healthy_nodes(
    cluster_recon: dict[str, Any],
    quarantined_nodes: set[str],
) -> list[dict[str, Any]]:
    """Normalize node entries from cluster_model_recon.json and filter unhealthy/quarantined."""
    default_dpn = int(cluster_recon.get("devices_per_node", 1) or 1)
    raw_nodes = cluster_recon.get("nodes")
    if raw_nodes is None:
        raw_nodes = cluster_recon.get("allowed_nodes", [])

    healthy: list[dict[str, Any]] = []
    seen: set[str] = set()

    for entry in raw_nodes:
        if isinstance(entry, str):
            node_id = entry.strip()
            info = {
                "node_id": node_id,
                "devices_per_node": default_dpn,
                "healthy": True,
                "topology_tags": list(cluster_recon.get("topology_tags", [])),
            }
        elif isinstance(entry, dict):
            node_id = str(
                entry.get("node_id") or entry.get("id") or entry.get("name") or ""
            ).strip()
            status = str(entry.get("status", "")).upper()
            is_healthy = (
                entry.get("healthy", True) is not False
                and entry.get("health_ok", True) is not False
                and status not in {"QUARANTINED", "UNHEALTHY", "DOWN", "OFFLINE"}
            )
            dpn = int(
                entry.get("devices_per_node") or entry.get("device_count") or default_dpn or 1
            )
            tags = [str(t) for t in (entry.get("topology_tags") or entry.get("tags") or [])]
            info = {
                "node_id": node_id,
                "devices_per_node": dpn,
                "healthy": is_healthy,
                "topology_tags": tags,
            }
        else:
            continue

        if not node_id or node_id in seen:
            continue
        seen.add(node_id)

        if node_id in quarantined_nodes or not info["healthy"]:
            continue
        healthy.append(info)

    return healthy


def build_node_pools(
    cluster_recon: dict[str, Any],
    active_tasks: list[dict[str, Any]],
    quarantined_nodes: set[str],
) -> list[NodePool]:
    """Partition healthy physical nodes into disjoint exclusive NodePools without oversubscription.

    Supports multi-node strongly coupled task cards (`node_count_requested > 1`). Tasks that do
    not fit in remaining capacity are deferred to subsequent sub-waves in the same round.
    """
    available = _extract_healthy_nodes(cluster_recon, quarantined_nodes)
    pools: list[NodePool] = []

    for idx, task in enumerate(active_tasks):
        task_id = _validate_task_id(str(task["task_id"]))
        requested = int(task.get("node_count_requested", task.get("nodes_required", 1)))
        if requested < 1:
            raise ValueError(
                f"Task {task_id!r} has invalid node_count_requested={requested}; must be >= 1"
            )

        req_tags = {str(t) for t in (task.get("topology_tags") or task.get("required_tags") or [])}
        if req_tags:
            candidates = [n for n in available if req_tags.issubset(set(n["topology_tags"]))]
        else:
            candidates = list(available)

        if len(candidates) < requested:
            # Insufficient disjoint capacity right now; leave for next sub-wave.
            continue

        chosen = candidates[:requested]
        chosen_ids = {n["node_id"] for n in chosen}
        available = [n for n in available if n["node_id"] not in chosen_ids]

        dpn = min(int(n["devices_per_node"]) for n in chosen)
        merged_tags = sorted({tag for n in chosen for tag in n["topology_tags"]})
        pools.append(
            NodePool(
                pool_id=f"pool_{idx:02d}_{task_id}",
                task_id=task_id,
                nodes=[n["node_id"] for n in chosen],
                devices_per_node=dpn,
                topology_tags=merged_tags,
            )
        )

    return pools


def _run_git(repo_dir: Path, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo_dir), *args],
        check=False,
        capture_output=True,
        text=True,
    )


def prepare_task_worktree(
    case_dir: Path,
    engine_repo: Path,
    *,
    task_id: str,
    base_commit: str,
) -> Path:
    """Create a clean isolated git worktree `cases/<case_id>/wt_<task_id>` at `base_commit`."""
    _validate_task_id(task_id)
    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo = Path(engine_repo).resolve()
    wt_path = resolved_case_dir / f"wt_{task_id}"
    branch_name = f"rsi-wt/{task_id}"

    if not resolved_repo.exists():
        raise FileNotFoundError(f"engine_repo does not exist: {resolved_repo}")

    verify_proc = _run_git(resolved_repo, ["rev-parse", "--verify", f"{base_commit}^{{commit}}"])
    if verify_proc.returncode != 0:
        raise RuntimeError(
            f"Invalid base_commit {base_commit!r} in {resolved_repo}: {verify_proc.stderr.strip()}"
        )

    resolved_case_dir.mkdir(parents=True, exist_ok=True)

    # Clean up any stale worktree registered at wt_path before creating fresh checkout.
    if wt_path.exists():
        rm_proc = _run_git(resolved_repo, ["worktree", "remove", "--force", str(wt_path)])
        if rm_proc.returncode != 0 and wt_path.exists():
            shutil.rmtree(wt_path)
    _run_git(resolved_repo, ["worktree", "prune"])

    add_proc = _run_git(
        resolved_repo,
        ["worktree", "add", "-B", branch_name, str(wt_path), base_commit],
    )
    if add_proc.returncode != 0:
        raise RuntimeError(
            f"git worktree add failed for {task_id} at {base_commit}: {add_proc.stderr.strip()}"
        )

    status_proc = _run_git(wt_path, ["status", "--porcelain"])
    if status_proc.returncode != 0 or status_proc.stdout.strip():
        raise RuntimeError(
            f"Newly created worktree {wt_path} is not clean: {status_proc.stdout.strip()}"
        )

    return wt_path.resolve()


def _invoke_managed_cleanup_sync(
    nodes: Sequence[str],
    *,
    run_tag: str,
    engine_log_dir: Path | None,
    repo_root: Path,
    timeout_s: float = 30.0,
) -> None:
    tool_path = repo_root / "tools" / "managed_cluster_exec.py"
    if not tool_path.exists() or not nodes:
        return
    argv = [
        sys.executable,
        str(tool_path),
        "--cleanup-only",
        "--nodes",
        ",".join(nodes),
        "--run-tag",
        run_tag,
    ]
    if engine_log_dir is not None:
        engine_log_dir.mkdir(parents=True, exist_ok=True)
        argv.extend(["--engine-log-dir", str(engine_log_dir)])
    try:
        subprocess.run(argv, check=False, capture_output=True, text=True, timeout=timeout_s)
    except (OSError, subprocess.SubprocessError):
        return


def reap_stalled_workers(
    lease_table: dict[str, LeaseState],
    now_ts: float,
    *,
    heartbeat_timeout_s: float,
    cleanup_fn: Callable[[LeaseState], Any] | None = None,
    engine_log_dirs: dict[str, Path] | None = None,
    repo_root: Path | None = None,
) -> list[str]:
    """Identify and reap workers whose heartbeat exceeded `heartbeat_timeout_s`."""
    resolved_repo = (repo_root or _repo_root_default()).resolve()
    stalled_ids: list[str] = []

    for task_id, lease in list(lease_table.items()):
        if (now_ts - lease.last_heartbeat_ts) > heartbeat_timeout_s:
            stalled_ids.append(task_id)

    for task_id in stalled_ids:
        lease = lease_table.pop(task_id)
        if cleanup_fn is not None:
            cleanup_fn(lease)
            continue

        if lease.pid is not None and lease.pid > 0:
            try:
                os.kill(lease.pid, signal.SIGTERM)
            except OSError:
                pass

        log_dir = engine_log_dirs.get(task_id) if engine_log_dirs else None
        _invoke_managed_cleanup_sync(
            lease.nodes,
            run_tag=lease.run_tag,
            engine_log_dir=log_dir,
            repo_root=resolved_repo,
        )

    return stalled_ids


def _evaluate_cleanup_payload(
    nodes: Sequence[str],
    payload: CleanupReceipt | dict[str, Any],
    quarantined_nodes: set[str],
) -> CleanupReceipt:
    if isinstance(payload, CleanupReceipt):
        for bad in payload.newly_quarantined:
            quarantined_nodes.add(bad)
        gate_code = G12_POSTRUN_DEVICE_NOT_IDLE if payload.newly_quarantined else payload.gate_code
        return CleanupReceipt(
            logs_pulled=payload.logs_pulled,
            clean_nodes=list(payload.clean_nodes),
            newly_quarantined=list(payload.newly_quarantined),
            gate_code=gate_code,
        )

    logs_pulled = bool(payload.get("logs_pulled", False))
    clean_nodes: list[str] = []
    newly_quarantined: list[str] = []

    # Support canonical `postrun_devices` list from managed_cluster_exec.py exec_receipt.json
    postrun_devices = payload.get("postrun_devices")
    node_status_map = payload.get("node_status")

    if isinstance(postrun_devices, list):
        by_node: dict[str, list[dict[str, Any]]] = {n: [] for n in nodes}
        for dev in postrun_devices:
            if not isinstance(dev, dict):
                continue
            nid = str(dev.get("node_id") or "")
            if nid in by_node:
                by_node[nid].append(dev)

        for nid in nodes:
            devs = by_node.get(nid, [])
            if not devs:
                newly_quarantined.append(nid)
                quarantined_nodes.add(nid)
                continue
            node_clean = True
            for d in devs:
                mem = float(d.get("mem_used_mib", 0) or 0)
                pids = d.get("active_pids") or []
                health_ok = d.get("health_ok", True) is not False
                clean_flag = d.get("clean_verified", True) is not False
                if mem > 0 or len(pids) > 0 or not health_ok or not clean_flag:
                    node_clean = False
                    break
            if node_clean:
                clean_nodes.append(nid)
            else:
                newly_quarantined.append(nid)
                quarantined_nodes.add(nid)

    elif isinstance(node_status_map, dict):
        for nid in nodes:
            st = node_status_map.get(nid)
            if not isinstance(st, dict):
                newly_quarantined.append(nid)
                quarantined_nodes.add(nid)
                continue
            mem = float(st.get("mem_used_mib", 0) or 0)
            pids = st.get("active_pids") or []
            health_ok = st.get("health_ok", True) is not False
            clean_flag = st.get("clean_verified", True) is not False
            if mem > 0 or len(pids) > 0 or not health_ok or not clean_flag:
                newly_quarantined.append(nid)
                quarantined_nodes.add(nid)
            else:
                clean_nodes.append(nid)
    elif payload.get("all_devices_clean") is True:
        clean_nodes.extend(nodes)
    else:
        for nid in nodes:
            newly_quarantined.append(nid)
            quarantined_nodes.add(nid)

    gate_code = G12_POSTRUN_DEVICE_NOT_IDLE if newly_quarantined else None
    return CleanupReceipt(
        logs_pulled=logs_pulled,
        clean_nodes=clean_nodes,
        newly_quarantined=newly_quarantined,
        gate_code=gate_code,
    )


def _load_json_dict(path: Path) -> dict[str, Any] | None:
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def _find_case_spec(
    spec: dict[str, Any] | None,
    case_dir: Path | None,
    engine_log_dir: Path | None,
) -> tuple[dict[str, Any] | None, Path | None]:
    if isinstance(spec, dict):
        return spec, case_dir
    if case_dir is not None:
        loaded = _load_json_dict(Path(case_dir) / "case_spec.json")
        if loaded is not None:
            return loaded, Path(case_dir)
    if engine_log_dir is None:
        return None, case_dir
    cur = Path(engine_log_dir)
    for _ in range(7):
        loaded = _load_json_dict(cur / "case_spec.json")
        if loaded is not None:
            return loaded, cur
        if cur.parent == cur:
            break
        cur = cur.parent
    return None, case_dir


def _resolve_cluster_exec_options(
    *,
    spec: dict[str, Any] | None = None,
    case_dir: Path | None = None,
    engine_log_dir: Path | None = None,
    exec_config_path: Path | None = None,
    jump_cmd_template: str | None = None,
    idle_probe_cmd: str | None = None,
    cleanup_cmd_template: str | None = None,
) -> tuple[Path | None, str | None, str | None, str | None, bool]:
    resolved_spec, resolved_case = _find_case_spec(spec, case_dir, engine_log_dir)
    cluster_cfg = (
        resolved_spec.get("cluster")
        if isinstance(resolved_spec, dict) and isinstance(resolved_spec.get("cluster"), dict)
        else {}
    )
    target_cfg = (
        resolved_spec.get("target")
        if isinstance(resolved_spec, dict) and isinstance(resolved_spec.get("target"), dict)
        else {}
    )

    cfg_path = exec_config_path
    if cfg_path is None:
        raw_cfg = cluster_cfg.get("exec_config_path") or cluster_cfg.get("config_path")
        if isinstance(raw_cfg, str) and raw_cfg.strip():
            cand = Path(raw_cfg.strip()).expanduser()
            if not cand.is_absolute() and resolved_case is not None:
                cand = (resolved_case / cand).resolve()
            cfg_path = cand

    jump_tpl = jump_cmd_template or (
        str(
            cluster_cfg.get("jump_cmd_template") or target_cfg.get("jump_cmd_template") or ""
        ).strip()
        or None
    )
    probe_cmd = idle_probe_cmd or (
        str(
            cluster_cfg.get("device_idle_probe_cmd")
            or cluster_cfg.get("idle_probe_cmd")
            or cluster_cfg.get("device_probe_cmd")
            or ""
        ).strip()
        or None
    )
    cleanup_tpl = cleanup_cmd_template or (
        str(cluster_cfg.get("cleanup_cmd_template") or "").strip() or None
    )

    has_probe = bool(probe_cmd)
    if not has_probe and cfg_path is not None:
        cfg_doc = _load_json_dict(cfg_path)
        if cfg_doc is not None:
            has_probe = bool(
                str(
                    cfg_doc.get("device_idle_probe_cmd")
                    or cfg_doc.get("idle_probe_cmd")
                    or cfg_doc.get("device_probe_cmd")
                    or ""
                ).strip()
            )
    return cfg_path, jump_tpl, probe_cmd, cleanup_tpl, has_probe


async def verify_node_clean_or_quarantine(
    nodes: list[str],
    *,
    case_id: str,
    run_tag: str,
    engine_log_dir: Path,
    quarantined_nodes: set[str],
    cluster_exec_fn: ClusterExecFn | None = None,
    exec_config_path: Path | None = None,
    jump_cmd_template: str | None = None,
    idle_probe_cmd: str | None = None,
    cleanup_cmd_template: str | None = None,
    spec: dict[str, Any] | None = None,
    case_dir: Path | None = None,
    repo_root: Path | None = None,
) -> CleanupReceipt:
    """Pull logs first, run `--run-tag`-scoped cleanup, verify zero device usage, or quarantine.

    Dirty nodes are added to `quarantined_nodes` with `G12_POSTRUN_DEVICE_NOT_IDLE` without
    raising an exception that would block remaining healthy nodes from continuing.
    """
    resolved_log_dir = Path(engine_log_dir).resolve()
    resolved_log_dir.mkdir(parents=True, exist_ok=True)

    if not nodes:
        return CleanupReceipt(
            logs_pulled=True,
            clean_nodes=[],
            newly_quarantined=[],
            gate_code=None,
        )

    if cluster_exec_fn is not None:
        raw_payload = await _maybe_await(
            cluster_exec_fn(
                nodes=list(nodes),
                case_id=case_id,
                run_tag=run_tag,
                engine_log_dir=resolved_log_dir,
                action="cleanup_and_probe",
            )
        )
        return _evaluate_cleanup_payload(nodes, raw_payload, quarantined_nodes)

    resolved_repo = (repo_root or _repo_root_default()).resolve()
    tool_path = resolved_repo / "tools" / "managed_cluster_exec.py"
    receipt_path = resolved_log_dir / "exec_receipt.json"
    cfg_path, jump_tpl, probe_cmd, cleanup_tpl, has_idle_probe = _resolve_cluster_exec_options(
        spec=spec,
        case_dir=case_dir,
        engine_log_dir=resolved_log_dir,
        exec_config_path=exec_config_path,
        jump_cmd_template=jump_cmd_template,
        idle_probe_cmd=idle_probe_cmd,
        cleanup_cmd_template=cleanup_cmd_template,
    )

    argv: list[str] = [
        sys.executable,
        str(tool_path),
        "--cleanup-only",
        "--nodes",
        ",".join(nodes),
        "--run-tag",
        run_tag,
        "--engine-log-dir",
        str(resolved_log_dir),
        "--out-json",
        str(receipt_path),
    ]
    if cfg_path is not None:
        argv.extend(["--config", str(cfg_path)])
    if jump_tpl:
        argv.extend(["--jump-cmd-template", jump_tpl])
    if probe_cmd:
        argv.extend(["--idle-probe-cmd", probe_cmd])
    if cleanup_tpl:
        argv.extend(["--cleanup-cmd-template", cleanup_tpl])

    proc_env = os.environ.copy()
    proc_env["RSI_CASE_ID"] = case_id
    proc_env["RSI_ALLOWED_NODES"] = ",".join(nodes)
    proc_env["RSI_RUN_ID"] = run_tag
    proc_env["RSI_ENGINE_LOG_DIR"] = str(resolved_log_dir)

    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=proc_env,
        )
        await proc.communicate()
    except (OSError, ValueError, RuntimeError):
        return _evaluate_cleanup_payload(
            nodes,
            {"logs_pulled": False, "postrun_devices": []},
            quarantined_nodes,
        )

    payload = _load_json_dict(receipt_path)
    if not has_idle_probe:
        # Without a configured device idle probe, never fabricate clean devices.
        return _evaluate_cleanup_payload(
            nodes,
            {"logs_pulled": bool((payload or {}).get("logs_pulled", False)), "postrun_devices": []},
            quarantined_nodes,
        )

    if payload is not None:
        return _evaluate_cleanup_payload(nodes, payload, quarantined_nodes)

    return _evaluate_cleanup_payload(
        nodes,
        {"logs_pulled": False, "postrun_devices": []},
        quarantined_nodes,
    )


async def cleanup_wave_nodes(
    nodes: list[str],
    *,
    case_id: str,
    run_tag: str,
    engine_log_dir: Path,
    quarantined_nodes: set[str],
    cluster_exec_fn: ClusterExecFn | None = None,
    spec: dict[str, Any] | None = None,
    case_dir: Path | None = None,
    repo_root: Path | None = None,
) -> CleanupReceipt:
    """Convenience wrapper cleaning a batch of wave nodes and isolating any dirty ones."""
    return await verify_node_clean_or_quarantine(
        nodes,
        case_id=case_id,
        run_tag=run_tag,
        engine_log_dir=engine_log_dir,
        quarantined_nodes=quarantined_nodes,
        cluster_exec_fn=cluster_exec_fn,
        spec=spec,
        case_dir=case_dir,
        repo_root=repo_root,
    )


def _call_invoke_fn(
    invoke_fn: Callable[..., Any],
    *,
    task: dict[str, Any],
    pool: NodePool,
    case_dir: Path,
    round_dir: Path,
    worktree: Path | None,
    run_tag: str,
    engine_log_dir: Path,
    client_raw_dir: Path,
    heartbeat_fn: Callable[[], None],
) -> Any:
    all_kwargs: dict[str, Any] = {
        "task": task,
        "pool": pool,
        "case_dir": case_dir,
        "round_dir": round_dir,
        "worktree": worktree,
        "run_tag": run_tag,
        "engine_log_dir": engine_log_dir,
        "client_raw_dir": client_raw_dir,
        "heartbeat_fn": heartbeat_fn,
    }
    sig = inspect.signature(invoke_fn)
    params = sig.parameters
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return invoke_fn(**all_kwargs)

    filtered = {k: v for k, v in all_kwargs.items() if k in params}
    if filtered:
        return invoke_fn(**filtered)
    return invoke_fn(task, pool)


def _read_worker_result(task_run_dir: Path) -> dict[str, Any] | None:
    result_path = task_run_dir / "worker_result.json"
    if not result_path.exists():
        return None
    try:
        data = json.loads(result_path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


async def execute_wave(
    case_dir: Path,
    round_dir: Path,
    tasks: list[dict[str, Any]],
    node_pools: list[NodePool],
    *,
    invoke_fn: Callable[..., Any],
    quarantined_nodes: set[str] | None = None,
    heartbeat_timeout_s: float | None = None,
    poll_interval_s: float = 0.25,
    cluster_exec_fn: ClusterExecFn | None = None,
    worktree_map: dict[str, Path] | None = None,
    engine_repo: Path | None = None,
    base_commit: str | None = None,
    spec: dict[str, Any] | None = None,
    loop_state: dict[str, Any] | None = None,
    repo_root: Path | None = None,
) -> WaveReport:
    """Concurrently execute scheduled tasks with exclusive node leases and guaranteed cleanup.

    In every task's `finally` block (even on failure or timeout cancellation), logs are pulled
    before `--run-tag`-scoped cleanup and zero-device verification; dirty nodes are quarantined
    without blocking remaining healthy nodes.
    """
    resolved_case_dir = Path(case_dir).resolve()
    resolved_round_dir = Path(round_dir).resolve()
    case_id = resolved_case_dir.name
    quarantined_set = quarantined_nodes if quarantined_nodes is not None else set()
    eff_spec = (
        spec
        if isinstance(spec, dict)
        else (_load_json_dict(resolved_case_dir / "case_spec.json") or {})
    )
    eff_loop_state = (
        loop_state
        if isinstance(loop_state, dict)
        else (_load_json_dict(resolved_case_dir / "loop_state.json") or {})
    )

    pool_by_task: dict[str, NodePool] = {pool.task_id: pool for pool in node_pools}
    scheduled: list[tuple[dict[str, Any], NodePool]] = [
        (task, pool_by_task[str(task["task_id"])])
        for task in tasks
        if str(task.get("task_id", "")) in pool_by_task
    ]

    report = WaveReport()
    if not scheduled:
        return report

    lease_table: dict[str, LeaseState] = {}
    engine_log_dirs: dict[str, Path] = {}
    running_tasks: dict[str, asyncio.Task[None]] = {}
    timed_out_ids: set[str] = set()
    quarantined_seen: set[str] = set()

    async def _run_single(task: dict[str, Any], pool: NodePool) -> None:
        task_id = _validate_task_id(str(task["task_id"]))
        role = str(task.get("role") or ROLE_WORKER)
        task_run_dir = resolved_round_dir / "module_runs" / task_id
        engine_log_dir = task_run_dir / "engine_logs"
        client_raw_dir = task_run_dir / "client_raw"
        engine_log_dir.mkdir(parents=True, exist_ok=True)
        client_raw_dir.mkdir(parents=True, exist_ok=True)
        engine_log_dirs[task_id] = engine_log_dir

        round_label = resolved_round_dir.parent.name
        attempt_label = resolved_round_dir.name
        run_tag = f"{case_id}_{round_label}_{attempt_label}_{task_id}"

        worktree: Path | None = None
        if worktree_map and task_id in worktree_map:
            worktree = Path(worktree_map[task_id]).resolve()
        elif engine_repo is not None and base_commit and role != ROLE_PROFILER:
            worktree = prepare_task_worktree(
                resolved_case_dir,
                engine_repo,
                task_id=task_id,
                base_commit=base_commit,
            )
        else:
            candidate_wt = resolved_case_dir / f"wt_{task_id}"
            if candidate_wt.exists():
                worktree = candidate_wt

        now = time.monotonic()
        lease_table[task_id] = LeaseState(
            task_id=task_id,
            nodes=list(pool.nodes),
            run_tag=run_tag,
            started_ts=now,
            last_heartbeat_ts=now,
            worktree=worktree,
        )

        def _touch_heartbeat() -> None:
            lease = lease_table.get(task_id)
            if lease is not None:
                lease.last_heartbeat_ts = time.monotonic()

        session_result: SessionResult | None = None
        raised_error: BaseException | None = None

        try:
            raw_res = await _maybe_await(
                _call_invoke_fn(
                    invoke_fn,
                    task=task,
                    pool=pool,
                    case_dir=resolved_case_dir,
                    round_dir=resolved_round_dir,
                    worktree=worktree,
                    run_tag=run_tag,
                    engine_log_dir=engine_log_dir,
                    client_raw_dir=client_raw_dir,
                    heartbeat_fn=_touch_heartbeat,
                )
            )
            if isinstance(raw_res, SessionResult):
                session_result = raw_res
            elif isinstance(raw_res, dict):
                session_result = SessionResult(
                    session_id=str(raw_res.get("session_id", "")),
                    status=raw_res.get("status", "COMPLETED"),
                    exit_code=int(raw_res.get("exit_code", 0)),
                    tool_calls_count=int(raw_res.get("tool_calls_count", 0)),
                    artifacts_ready=bool(raw_res.get("artifacts_ready", True)),
                    error=raw_res.get("error"),
                    duration_s=float(raw_res.get("duration_s", 0.0)),
                )
        except asyncio.CancelledError:
            if task_id not in timed_out_ids:
                raise
        except Exception as exc:  # noqa: BLE001
            raised_error = exc
        finally:
            lease_table.pop(task_id, None)
            receipt = await asyncio.shield(
                verify_node_clean_or_quarantine(
                    list(pool.nodes),
                    case_id=case_id,
                    run_tag=run_tag,
                    engine_log_dir=engine_log_dir,
                    quarantined_nodes=quarantined_set,
                    cluster_exec_fn=cluster_exec_fn,
                    spec=eff_spec,
                    case_dir=resolved_case_dir,
                    repo_root=repo_root,
                )
            )
            for bad_node in receipt.newly_quarantined:
                if bad_node not in quarantined_seen:
                    quarantined_seen.add(bad_node)
                    report.quarantined.append(bad_node)

        # Classify task result & collect counter_evidence from frontline roles only.
        worker_data = _read_worker_result(task_run_dir)
        if worker_data and role in COUNTER_EVIDENCE_ROLES:
            ce = worker_data.get("counter_evidence")
            if isinstance(ce, dict) and (
                ce.get("has_regression_or_anomaly") or ce.get("observations")
            ):
                report.counter_evidences.append(
                    {
                        "task_id": task_id,
                        "role": role,
                        "result_path": str(task_run_dir / "worker_result.json"),
                        **ce,
                    }
                )

        if task_id in timed_out_ids:
            report.timed_out.append(task_id)
            return

        if raised_error is not None:
            report.failed.append(task_id)
            return

        session_ok = session_result is None or (
            session_result.status == "COMPLETED" and session_result.exit_code == 0
        )
        if role == ROLE_WORKER:
            worker_status = (
                str(worker_data.get("status", "")).strip().upper()
                if worker_data is not None
                else ""
            )
            bundle_ok = False
            if session_ok and worker_data is not None and worker_status in _WORKER_PASS_STATUSES:
                bundle_res = verifier.verify_bundle(
                    task_run_dir,
                    eff_spec,
                    eff_loop_state,
                    mode="module_bench",
                    case_dir=resolved_case_dir,
                )
                bundle_ok = bundle_res.passed
            if bundle_ok:
                report.succeeded.append(task_id)
            else:
                report.failed.append(task_id)
            return

        worker_ok = True
        if worker_data is not None:
            worker_ok = str(worker_data.get("status", "")).strip().upper() in _WORKER_PASS_STATUSES

        if session_ok and worker_ok:
            report.succeeded.append(task_id)
        else:
            report.failed.append(task_id)

    stop_watchdog = asyncio.Event()

    async def _watchdog() -> None:
        assert heartbeat_timeout_s is not None
        while not stop_watchdog.is_set():
            try:
                await asyncio.wait_for(stop_watchdog.wait(), timeout=poll_interval_s)
                break
            except TimeoutError:
                pass
            reaped = reap_stalled_workers(
                lease_table,
                time.monotonic(),
                heartbeat_timeout_s=heartbeat_timeout_s,
                cleanup_fn=lambda _lease: None,  # Task `finally` runs full shielded cleanup.
                engine_log_dirs=engine_log_dirs,
                repo_root=repo_root,
            )
            for tid in reaped:
                timed_out_ids.add(tid)
                t_obj = running_tasks.get(tid)
                if t_obj is not None and not t_obj.done():
                    t_obj.cancel()

    for task, pool in scheduled:
        tid = str(task["task_id"])
        running_tasks[tid] = asyncio.create_task(_run_single(task, pool), name=f"wave-{tid}")

    watchdog_task: asyncio.Task[None] | None = None
    if heartbeat_timeout_s is not None and heartbeat_timeout_s > 0:
        watchdog_task = asyncio.create_task(_watchdog(), name="wave-watchdog")

    try:
        await asyncio.gather(*running_tasks.values())
    finally:
        stop_watchdog.set()
        if watchdog_task is not None:
            await watchdog_task

    return report
