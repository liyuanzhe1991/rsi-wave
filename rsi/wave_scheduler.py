"""Wave concurrency scheduler, exclusive node pool leasing, worktree lifecycle, and node quarantine."""

from __future__ import annotations

import asyncio
import contextlib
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

from rsi import contracts as C
from rsi import verifier
from rsi.agent_runner import _maybe_await, _repo_root_default, _validate_task_id

ClusterExecFn = Callable[
    ..., C.CleanupReceipt | dict[str, Any] | Awaitable[C.CleanupReceipt | dict[str, Any]]
]

_WORKER_PASS = frozenset({"PASS", "PASSED", "SUCCEEDED", "COMPLETED"})
_PROFILER_FAIL = frozenset({"FAIL", "FAILED", "ERROR", "CRASHED", "ABORTED"})
_BAD_STATUS = frozenset({"QUARANTINED", "UNHEALTHY", "DOWN", "OFFLINE"})
_PROBE_KEYS = ("device_idle_probe_cmd", "idle_probe_cmd", "device_probe_cmd")
DEFAULT_CLEANUP_TIMEOUT_S = 60.0


def _rjson_dict(path: Path) -> dict[str, Any] | None:
    try:
        d = json.loads(path.read_text("utf-8")) if path.is_file() else None
        return d if isinstance(d, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def _fstr(doc: dict[str, Any], keys: Sequence[str]) -> str | None:
    return next((v for k in keys if (v := str(doc.get(k) or "").strip())), None)


def _git(repo: Path, *args: str, timeout: float = 120.0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=False,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


_terminate_process_group = C._terminate_process_group


def extract_node_ids(doc: dict[str, Any], *sections: str) -> list[str]:
    """Extract ordered unique node IDs from top-level and optional nested dict sections."""
    out, seen = [], set()
    srcs = [doc, *(s for name in sections if isinstance(s := doc.get(name), dict))]
    for src in srcs:
        for key in ("allowed_nodes", "nodes", "healthy_nodes"):
            for it in src.get(key) if isinstance(src.get(key), list) else ():
                nid = (
                    it.strip()
                    if isinstance(it, str)
                    else (
                        _fstr(it, ("node_id", "id", "name")) or "" if isinstance(it, dict) else ""
                    )
                )
                if nid and nid not in seen:
                    seen.add(nid)
                    out.append(nid)
    return out


def build_node_pools(
    cluster_recon: dict[str, Any],
    active_tasks: list[dict[str, Any]],
    quarantined_nodes: set[str],
) -> list[C.NodePool]:
    """Partition healthy physical nodes into disjoint exclusive NodePools without oversubscription."""
    dpn0 = int(cluster_recon.get("devices_per_node", 1) or 1)
    raw = cluster_recon.get("nodes")
    raw = cluster_recon.get("allowed_nodes", []) if raw is None else raw
    avail, seen = [], set()
    for e in raw:
        if isinstance(e, str):
            nid, dpn, ok, tags = e.strip(), dpn0, True, list(cluster_recon.get("topology_tags", []))
        elif isinstance(e, dict):
            nid = _fstr(e, ("node_id", "id", "name")) or ""
            dpn = int(e.get("devices_per_node") or e.get("device_count") or dpn0 or 1)
            ok = e.get("healthy", True) is not False and e.get("health_ok", True) is not False
            ok &= str(e.get("status", "")).upper() not in _BAD_STATUS
            tags = [str(t) for t in (e.get("topology_tags") or e.get("tags") or [])]
        else:
            continue
        if nid and nid not in seen:
            seen.add(nid)
            if ok and nid not in quarantined_nodes:
                avail.append({"node_id": nid, "devices_per_node": dpn, "topology_tags": tags})
    pools = []
    for idx, task in enumerate(active_tasks):
        tid = _validate_task_id(str(task["task_id"]))
        req = int(task.get("node_count_requested", task.get("nodes_required", 1)))
        if req < 1:
            raise ValueError(f"Task {tid!r} has invalid node_count_requested={req}; must be >= 1")
        rt = {str(t) for t in (task.get("topology_tags") or task.get("required_tags") or [])}
        cands = [n for n in avail if rt.issubset(n["topology_tags"])] if rt else list(avail)
        if len(cands) < req:
            continue
        ch = cands[:req]
        ch_ids = {n["node_id"] for n in ch}
        avail = [n for n in avail if n["node_id"] not in ch_ids]
        dpn = min(int(n["devices_per_node"]) for n in ch)
        tags = sorted({t for n in ch for t in n["topology_tags"]})
        nids = [n["node_id"] for n in ch]
        pools.append(C.NodePool(f"pool_{idx:02d}_{tid}", tid, nids, dpn, tags))
    return pools


def prepare_task_worktree(
    case_dir: Path, engine_repo: Path, *, task_id: str, base_commit: str
) -> Path:
    """Create a clean isolated git worktree `cases/<case_id>/wt_<task_id>` at `base_commit`."""
    safe_task = _validate_task_id(task_id)
    cdir, repo = Path(case_dir).resolve(), Path(engine_repo).resolve()
    safe_case = re.sub(r"[^A-Za-z0-9._-]+|\.\.+", "_", cdir.name).strip(".") or "case"
    if safe_case.endswith(".lock"):
        safe_case = f"{safe_case[:-5]}_lock"
    wt = cdir / f"wt_{safe_task}"
    if not repo.exists():
        raise FileNotFoundError(f"engine_repo does not exist: {repo}")
    v = _git(repo, "rev-parse", "--verify", f"{base_commit}^{{commit}}")
    if v.returncode != 0:
        raise RuntimeError(f"Invalid base_commit {base_commit!r} in {repo}: {v.stderr.strip()}")
    cdir.mkdir(parents=True, exist_ok=True)
    if wt.exists():
        rm = _git(repo, "worktree", "remove", "--force", str(wt))
        if rm.returncode != 0 and wt.exists():
            shutil.rmtree(wt)
    _git(repo, "worktree", "prune")
    branch = f"rsi-wt/{safe_case}/{safe_task}"
    add = _git(repo, "worktree", "add", "-B", branch, str(wt), base_commit)
    if add.returncode != 0:
        raise RuntimeError(f"git worktree add failed for {safe_task}: {add.stderr.strip()}")
    st = _git(wt, "status", "--porcelain")
    if st.returncode != 0 or st.stdout.strip():
        raise RuntimeError(f"Newly created worktree {wt} is not clean: {st.stdout.strip()}")
    return wt.resolve()


def reap_stalled_workers(
    lease_table: dict[str, C.LeaseState],
    now_ts: float,
    *,
    heartbeat_timeout_s: float,
    cleanup_fn: Callable[[C.LeaseState], Any] | None = None,
    engine_log_dirs: dict[str, Path] | None = None,
    repo_root: Path | None = None,
    case_id: str | None = None,
    cleanup_timeout_s: float = DEFAULT_CLEANUP_TIMEOUT_S,
) -> list[str]:
    """Identify and reap workers whose heartbeat exceeded `heartbeat_timeout_s`."""
    tool = (repo_root or _repo_root_default()).resolve() / "tools/managed_cluster_exec.py"
    to = heartbeat_timeout_s
    eff_cleanup_to = max(1.0, float(cleanup_timeout_s))
    stalled = [tid for tid, l in list(lease_table.items()) if (now_ts - l.last_heartbeat_ts) > to]
    for tid in stalled:
        le = lease_table.pop(tid)
        if cleanup_fn is not None:
            cleanup_fn(le)
            continue
        if le.pid is not None and le.pid > 0:
            with contextlib.suppress(OSError):
                os.kill(le.pid, signal.SIGTERM)
        if tool.exists() and le.nodes:
            argv = [sys.executable, str(tool), "--cleanup-only", "--nodes", ",".join(le.nodes)]
            argv.extend(["--run-tag", le.run_tag, "--timeout-s", f"{eff_cleanup_to:.1f}"])
            if case_id:
                argv.extend(["--case-id", case_id])
            if engine_log_dirs and (ld := engine_log_dirs.get(tid)) is not None:
                ld.mkdir(parents=True, exist_ok=True)
                argv.extend(["--engine-log-dir", str(ld)])
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    argv,
                    check=False,
                    capture_output=True,
                    text=True,
                    timeout=eff_cleanup_to + 15.0,
                )
    return stalled


def _eval_cleanup(nodes: Sequence[str], payload: C.CleanupReceipt | dict[str, Any], q: set[str]):
    if isinstance(payload, C.CleanupReceipt):
        q.update(payload.newly_quarantined)
        gc = C.G12_POSTRUN_DEVICE_NOT_IDLE if payload.newly_quarantined else payload.gate_code
        cn, nq = list(payload.clean_nodes), list(payload.newly_quarantined)
        return C.CleanupReceipt(payload.logs_pulled, cn, nq, gc)

    def _ok(d: dict[str, Any]) -> bool:
        m0 = float(d.get("mem_used_mib", 0) or 0) <= 0 and not (d.get("active_pids") or [])
        return (
            m0
            and d.get("health_ok", True) is not False
            and d.get("clean_verified", True) is not False
        )

    clean, dirty = [], []
    if isinstance(devs := payload.get("postrun_devices"), list):
        by_n: dict[str, list[dict[str, Any]]] = {n: [] for n in nodes}
        for d in devs:
            if isinstance(d, dict) and (nid := str(d.get("node_id") or "")) in by_n:
                by_n[nid].append(d)
        for nid in nodes:
            (clean if (by_n[nid] and all(_ok(d) for d in by_n[nid])) else dirty).append(nid)
    elif isinstance(nmap := payload.get("node_status"), dict):
        for nid in nodes:
            (clean if (isinstance(st := nmap.get(nid), dict) and _ok(st)) else dirty).append(nid)
    elif payload.get("all_devices_clean") is True:
        clean.extend(nodes)
    else:
        dirty.extend(nodes)
    q.update(dirty)
    gc = C.G12_POSTRUN_DEVICE_NOT_IDLE if dirty else None
    return C.CleanupReceipt(bool(payload.get("logs_pulled", False)), clean, dirty, gc)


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
    rs, rc = spec if isinstance(spec, dict) else None, case_dir
    if rs is None and case_dir is not None:
        rs, rc = _rjson_dict(Path(case_dir) / "case_spec.json"), Path(case_dir)
    if rs is None and engine_log_dir is not None:
        cur = Path(engine_log_dir)
        for _ in range(7):
            if (loaded := _rjson_dict(cur / "case_spec.json")) is not None:
                rs, rc = loaded, cur
                break
            if cur.parent == cur:
                break
            cur = cur.parent
    cc = c if (isinstance(rs, dict) and isinstance(c := rs.get("cluster"), dict)) else {}
    tc = t if (isinstance(rs, dict) and isinstance(t := rs.get("target"), dict)) else {}
    cfg_p = exec_config_path
    if cfg_p is None and (raw := _fstr(cc, ("exec_config_path", "config_path"))):
        cand = Path(raw).expanduser()
        cfg_p = (rc / cand).resolve() if (not cand.is_absolute() and rc is not None) else cand
    jt = jump_cmd_template or _fstr(cc, ("jump_cmd_template",)) or _fstr(tc, ("jump_cmd_template",))
    pc = idle_probe_cmd or _fstr(cc, _PROBE_KEYS)
    ct = cleanup_cmd_template or _fstr(cc, ("cleanup_cmd_template",))
    cdoc = _rjson_dict(cfg_p) if cfg_p is not None else None
    return cfg_p, jt, pc, ct, bool(pc) or (cdoc is not None and bool(_fstr(cdoc, _PROBE_KEYS)))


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
    action: str = "cleanup_and_probe",
    timeout_s: float = DEFAULT_CLEANUP_TIMEOUT_S,
) -> C.CleanupReceipt:
    """Pull logs first, run `--run-tag`-scoped cleanup, verify zero device usage, or quarantine."""
    ldir = Path(engine_log_dir).resolve()
    ldir.mkdir(parents=True, exist_ok=True)
    if not nodes:
        return C.CleanupReceipt(True, [], [], None)
    if cluster_exec_fn is not None:
        ckw = {"nodes": list(nodes), "case_id": case_id, "run_tag": run_tag}
        ckw |= {"engine_log_dir": ldir, "action": action}
        return _eval_cleanup(nodes, await _maybe_await(cluster_exec_fn(**ckw)), quarantined_nodes)
    tool = (repo_root or _repo_root_default()).resolve() / "tools/managed_cluster_exec.py"
    rcpt_p = ldir / "exec_receipt.json"
    okw = {"spec": spec, "case_dir": case_dir, "engine_log_dir": ldir}
    okw |= {"exec_config_path": exec_config_path, "jump_cmd_template": jump_cmd_template}
    okw |= {"idle_probe_cmd": idle_probe_cmd, "cleanup_cmd_template": cleanup_cmd_template}
    cfg_p, jt, pc, ct, has_p = _resolve_cluster_exec_options(**okw)
    eff_to = max(1.0, float(timeout_s))
    mode_flag = "--probe-only" if action == "probe_only" else "--cleanup-only"
    argv = [sys.executable, str(tool), mode_flag, "--nodes", ",".join(nodes)]
    argv += ["--run-tag", run_tag, "--case-id", case_id, "--timeout-s", f"{eff_to:.1f}"]
    argv += ["--engine-log-dir", str(ldir), "--out-json", str(rcpt_p)]
    opts = (("--config", str(cfg_p) if cfg_p else None), ("--jump-cmd-template", jt))
    for fl, val in (*opts, ("--idle-probe-cmd", pc), ("--cleanup-cmd-template", ct)):
        if val:
            argv.extend([fl, val])
    env = {**os.environ, "RSI_CASE_ID": case_id, "RSI_ALLOWED_NODES": ",".join(nodes)}
    env |= {"RSI_RUN_ID": run_tag, "RSI_ENGINE_LOG_DIR": str(ldir)}
    empty = {"logs_pulled": False, "postrun_devices": []}
    proc: asyncio.subprocess.Process | None = None
    try:
        pipe = asyncio.subprocess.PIPE
        proc = await asyncio.create_subprocess_exec(
            *argv, stdout=pipe, stderr=pipe, env=env, start_new_session=True
        )
        await asyncio.wait_for(proc.communicate(), timeout=eff_to + 15.0)
    except asyncio.CancelledError:
        if proc is not None:
            await _terminate_process_group(proc)
        raise
    except (TimeoutError, OSError, ValueError, RuntimeError):
        if proc is not None:
            await _terminate_process_group(proc)
        return _eval_cleanup(nodes, empty, quarantined_nodes)
    pl = _rjson_dict(rcpt_p)
    if not has_p:
        pl = {"logs_pulled": bool((pl or {}).get("logs_pulled", False)), "postrun_devices": []}
    return _eval_cleanup(nodes, pl or empty, quarantined_nodes)


async def cleanup_wave_nodes(nodes: list[str], **kwargs: Any) -> C.CleanupReceipt:
    """Convenience wrapper cleaning a batch of wave nodes and isolating any dirty ones."""
    return await verify_node_clean_or_quarantine(nodes, **kwargs)


async def execute_wave(
    case_dir: Path,
    round_dir: Path,
    tasks: list[dict[str, Any]],
    node_pools: list[C.NodePool],
    *,
    invoke_fn: Callable[..., Any],
    quarantined_nodes: set[str] | None = None,
    heartbeat_timeout_s: float | None = None,
    poll_interval_s: float = 0.25,
    auto_heartbeat: bool = True,
    cluster_exec_fn: ClusterExecFn | None = None,
    worktree_map: dict[str, Path] | None = None,
    engine_repo: Path | None = None,
    base_commit: str | None = None,
    spec: dict[str, Any] | None = None,
    loop_state: dict[str, Any] | None = None,
    repo_root: Path | None = None,
) -> C.WaveReport:
    """Concurrently execute scheduled tasks with exclusive node leases, keepalive heartbeats, and cleanup."""
    cdir, rdir = Path(case_dir).resolve(), Path(round_dir).resolve()
    cid, q_set = cdir.name, (quarantined_nodes if quarantined_nodes is not None else set())
    espec = spec if isinstance(spec, dict) else (_rjson_dict(cdir / "case_spec.json") or {})
    els = loop_state if isinstance(loop_state, dict) else None
    els = els if els is not None else (_rjson_dict(cdir / "loop_state.json") or {})
    pbt = {p.task_id: p for p in node_pools}
    sched = [(t, pbt[str(t["task_id"])]) for t in tasks if str(t.get("task_id", "")) in pbt]
    rep = C.WaveReport()
    if not sched:
        return rep
    leases: dict[str, C.LeaseState] = {}
    elogs, running, to_ids, q_seen = {}, {}, set(), set()
    inv_ps = inspect.signature(invoke_fn).parameters
    inv_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in inv_ps.values())

    async def _run_one(task: dict[str, Any], pool: C.NodePool) -> None:
        tid = _validate_task_id(str(task["task_id"]))
        role, tdir = str(task.get("role") or C.ROLE_WORKER), rdir / "module_runs" / tid
        ldir, raw_d = tdir / "engine_logs", tdir / "client_raw"
        ldir.mkdir(parents=True, exist_ok=True)
        raw_d.mkdir(parents=True, exist_ok=True)
        elogs[tid] = ldir
        rtag = f"{cid}_{rdir.parent.name}_{rdir.name}_{tid}"
        wt: Path | None = None
        if worktree_map and tid in worktree_map:
            wt = Path(worktree_map[tid]).resolve()
        elif engine_repo is not None and base_commit and role != C.ROLE_PROFILER:
            wt = prepare_task_worktree(cdir, engine_repo, task_id=tid, base_commit=base_commit)
        elif (cwt := cdir / f"wt_{tid}").exists():
            wt = cwt
        now = time.monotonic()
        leases[tid] = C.LeaseState(tid, list(pool.nodes), rtag, now, now, worktree=wt)

        def _touch() -> None:
            if (l := leases.get(tid)) is not None:
                l.last_heartbeat_ts = time.monotonic()

        hb_t: asyncio.Task[None] | None = None
        use_hb = auto_heartbeat and not task.get("heartbeat_paused")
        if use_hb and heartbeat_timeout_s and heartbeat_timeout_s > 0:
            hb_iv = max(0.01, min(heartbeat_timeout_s / 3.0, 5.0))

            async def _pump() -> None:
                while tid in leases:
                    await asyncio.sleep(hb_iv)
                    _touch()

            hb_t = asyncio.create_task(_pump(), name=f"hb-{tid}")
        sess, raised = None, None
        try:
            ckw = {"task": task, "pool": pool, "case_dir": cdir, "round_dir": rdir}
            ckw |= {"worktree": wt, "run_tag": rtag, "engine_log_dir": ldir}
            ckw |= {"client_raw_dir": raw_d, "heartbeat_fn": _touch}
            flt = ckw if inv_varkw else {k: v for k, v in ckw.items() if k in inv_ps}
            rr = await _maybe_await(invoke_fn(**flt) if flt else invoke_fn(task, pool))
            if isinstance(rr, C.SessionResult):
                sess = rr
            elif isinstance(rr, dict):
                sid, st = str(rr.get("session_id", "")), rr.get("status", "COMPLETED")
                ec, tc = int(rr.get("exit_code", 0)), int(rr.get("tool_calls_count", 0))
                ar, dur = bool(rr.get("artifacts_ready", True)), float(rr.get("duration_s", 0.0))
                sess = C.SessionResult(sid, st, ec, tc, ar, rr.get("error"), dur)
        except asyncio.CancelledError:
            if tid not in to_ids:
                raise
        except Exception as exc:  # noqa: BLE001
            raised = exc
        finally:
            if hb_t is not None:
                hb_t.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await hb_t
            leases.pop(tid, None)
            clkw = {"case_id": cid, "run_tag": rtag, "engine_log_dir": ldir}
            clkw |= {"quarantined_nodes": q_set, "cluster_exec_fn": cluster_exec_fn}
            clkw |= {"spec": espec, "case_dir": cdir, "repo_root": repo_root}
            rcpt = await asyncio.shield(verify_node_clean_or_quarantine(list(pool.nodes), **clkw))
            for bad in rcpt.newly_quarantined:
                if bad not in q_seen:
                    q_seen.add(bad)
                    rep.quarantined.append(bad)
        wp = tdir / "worker_result.json"
        wd = _rjson_dict(wp)
        ce = wd.get("counter_evidence") if (wd and role in C.COUNTER_EVIDENCE_ROLES) else None
        if isinstance(ce, dict) and (ce.get("has_regression_or_anomaly") or ce.get("observations")):
            rec = {"task_id": tid, "role": role, "result_path": str(wp), **ce}
            rep.counter_evidences.append(rec)
        if tid in to_ids:
            rep.timed_out.append(tid)
            return
        if raised is not None:
            rep.failed.append(tid)
            return
        sok = sess is None or (sess.status == "COMPLETED" and sess.exit_code == 0)
        wst = str(wd.get("status", "")).strip().upper() if wd is not None else ""
        if role == C.ROLE_WORKER:
            vb = verifier.verify_bundle(tdir, espec, els, mode="module_bench", case_dir=cdir)
            ok = sok and wd is not None and wst in _WORKER_PASS and vb.passed
        elif role == C.ROLE_PROFILER:
            ok = sok and wd is not None and wst not in _PROFILER_FAIL
        else:
            ok = sok and (wd is None or wst in _WORKER_PASS)
        (rep.succeeded if ok else rep.failed).append(tid)

    stop_wd = asyncio.Event()

    async def _watchdog() -> None:
        assert heartbeat_timeout_s is not None
        while not stop_wd.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_wd.wait(), timeout=poll_interval_s)
                break
            rkw = {"heartbeat_timeout_s": heartbeat_timeout_s, "cleanup_fn": lambda _l: None}
            rkw |= {"engine_log_dirs": elogs, "repo_root": repo_root, "case_id": cid}
            for tid in reap_stalled_workers(leases, time.monotonic(), **rkw):
                to_ids.add(tid)
                if (tobj := running.get(tid)) is not None and not tobj.done():
                    tobj.cancel()

    for task, pool in sched:
        tid = str(task["task_id"])
        running[tid] = asyncio.create_task(_run_one(task, pool), name=f"wave-{tid}")
    has_wd = bool(heartbeat_timeout_s and heartbeat_timeout_s > 0)
    wd_t = asyncio.create_task(_watchdog(), name="wave-watchdog") if has_wd else None
    try:
        await asyncio.gather(*running.values())
    finally:
        stop_wd.set()
        if wd_t is not None:
            await wd_t
    return rep
