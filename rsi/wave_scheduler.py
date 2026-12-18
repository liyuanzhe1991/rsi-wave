"""Wave concurrency scheduler, exclusive node pool leasing, worktree lifecycle, and node quarantine."""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import inspect
import json
import math
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Awaitable, Callable, Iterator, Sequence
from pathlib import Path
from typing import Any
from uuid import uuid4

from rsi import contracts as C
from rsi import paths, state_store, verifier
from rsi.adapters.aiperf import is_number
from rsi.agent_runner import _coerce_result, _maybe_await, _repo_root_default
from rsi.state_store import _sha256_file, load_node_leases, locked_node_leases

ClusterExecFn = Callable[
    ..., C.CleanupReceipt | dict[str, Any] | Awaitable[C.CleanupReceipt | dict[str, Any]]
]

_PROFILER_METRIC_KEYS = ("performance_summary", "measurements", "metrics")
_PROFILER_PATH_KEYS = ("evidence_paths", "raw_export_paths", "artifact_paths")
_BAD_STATUS = frozenset({"QUARANTINED", "UNHEALTHY", "DOWN", "OFFLINE"})
_PROBE_KEYS = ("device_idle_probe_cmd", "idle_probe_cmd", "device_probe_cmd")
_CONTROL_PLANE_STRIP_ENV = frozenset({C.ENV_ROLE, C.ENV_TASK_ID, C.ENV_TIER})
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


def _control_plane_env(**extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in _CONTROL_PLANE_STRIP_ENV}
    env.update(extra)
    return env


_terminate_process_group = C._terminate_process_group


def node_inventory(recon: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Index the entire inventory, including nodes that must not be dispatched."""
    rows = {}
    for node in recon.get("nodes", recon.get("allowed_nodes")) or ():
        if isinstance(node, str):
            node = {"node_id": node, "topology_tags": recon.get("topology_tags")}
        if isinstance(node, dict) and (nid := _fstr(node, ("node_id", "id", "name"))):
            rows.setdefault(nid, node)
    return rows


def node_healthy(node: dict[str, Any]) -> bool:
    return (
        node.get("healthy") is not False
        and node.get("health_ok") is not False
        and str(node.get("status", "")).upper() not in _BAD_STATUS
    )


def build_node_pools(
    cluster_recon: dict[str, Any],
    active_tasks: list[dict[str, Any]],
    quarantined_nodes: set[str],
) -> list[C.NodePool]:
    """Partition healthy physical nodes into disjoint exclusive NodePools without oversubscription."""
    dpn0 = int(cluster_recon.get("devices_per_node", 1) or 1)
    avail = []
    for nid, info in node_inventory(cluster_recon).items():
        if nid in quarantined_nodes or not node_healthy(info):
            continue
        dpn = int(info.get("devices_per_node") or info.get("device_count") or dpn0)
        tags = [str(t) for t in (info.get("topology_tags") or info.get("tags") or [])]
        avail.append({"node_id": nid, "devices_per_node": dpn, "topology_tags": tags})
    pools = []
    for idx, task in enumerate(active_tasks):
        tid = C.validate_task_id(task["task_id"])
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


def _clean_checkout(wt: Path) -> bool:
    status = _git(
        wt, "status", "--porcelain", "--untracked-files=normal", "--ignore-submodules=none"
    )
    return status.returncode == 0 and not status.stdout


def worker_checkout_errors(
    wt: Path | None, repo: Path | None, base: str | None, report: dict[str, Any]
) -> list[str]:
    """Bind a live delivery once per dispatch, never to a later reuse of the same task ID."""
    if not wt or not repo or not base or wt.is_symlink() or not (wt / ".git").exists():
        return ["missing assigned engine worktree or base commit"]
    if report.get("base_commit_sha") != base:
        return [f"base_commit_sha must be the assigned {base}"]
    head = _git(wt, "rev-parse", "--verify", "HEAD^{commit}")
    if head.returncode or head.stdout.strip() != report.get("result_commit_sha"):
        return ["result_commit_sha must match the committed HEAD of RSI_WORKTREE"]
    if _git(repo, "merge-base", "--is-ancestor", base, head.stdout.strip()).returncode:
        return [
            "result_commit_sha must be in the engine repository and descend from the assigned base"
        ]
    return [] if _clean_checkout(wt) else ["RSI_WORKTREE must be clean, including untracked files"]


def prepare_task_worktree(
    case_dir: Path,
    engine_repo: Path,
    *,
    task_id: str,
    base_commit: str,
    archive: Path | None = None,
) -> Path:
    """Create a clean isolated git worktree `cases/<case_id>/wt_<task_id>` at `base_commit`."""
    cdir, repo = Path(case_dir).resolve(), Path(engine_repo).resolve()
    safe_case = re.sub(r"[^A-Za-z0-9._-]+|\.\.+", "_", cdir.name).strip(".") or "case"
    if safe_case.endswith(".lock"):
        safe_case = f"{safe_case[:-5]}_lock"
    wt = paths.task_worktree(cdir, task_id)
    if not repo.exists():
        raise FileNotFoundError(f"engine_repo does not exist: {repo}")
    v = _git(repo, "rev-parse", "--verify", f"{base_commit}^{{commit}}")
    if v.returncode != 0:
        raise RuntimeError(f"Invalid base_commit {base_commit!r} in {repo}: {v.stderr.strip()}")
    cdir.mkdir(parents=True, exist_ok=True)
    if wt.is_symlink():
        raise C.GateError(C.G04_PATH_BOUNDS_OR_SYMLINK, f"Invalid worktree: {wt}")
    if wt.exists():
        # Preserve the checkout, index and branch together, including untracked files.
        archive = archive or Path(tempfile.mkdtemp(prefix=f"{wt.name}.prev.", dir=cdir))
        moved = _git(repo, "worktree", "move", str(wt), str(archive / wt.name))
        if moved.returncode:
            raise RuntimeError(f"Cannot preserve worktree {wt}: {moved.stderr.strip()}")
    branch = f"rsi-wt/{safe_case}/{task_id}-{uuid4().hex}"
    add = _git(repo, "worktree", "add", "-b", branch, str(wt), base_commit)
    if add.returncode != 0:
        raise RuntimeError(f"git worktree add failed for {task_id}: {add.stderr.strip()}")
    if not _clean_checkout(wt):
        raise RuntimeError(f"Newly created worktree {wt} is not clean")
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
                if (dpn := _extract_devices_per_node(engine_log_dir=ld)) is not None:
                    argv.extend(["--devices-per-node", str(dpn)])
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    argv,
                    check=False,
                    capture_output=True,
                    text=True,
                    env=_control_plane_env(),
                    timeout=_cleanup_budget(eff_cleanup_to),
                )
    return stalled


def _cleanup_budget(phase_timeout: float, action: str = "cleanup_and_probe") -> float:
    # --timeout-s bounds each parallel node batch, not the whole sequence.
    phases = 2 if action == "probe_only" else 4  # devices + activity, plus pull + cleanup
    return phases * phase_timeout + 15.0


def _eval_cleanup(
    nodes: Sequence[str],
    payload: C.CleanupReceipt | dict[str, Any],
    q: set[str],
    *,
    expected_devices_per_node: int | None = None,
):
    if isinstance(payload, C.CleanupReceipt):
        q.update(payload.newly_quarantined)
        gc = C.G12_POSTRUN_DEVICE_NOT_IDLE if payload.newly_quarantined else payload.gate_code
        cn, nq = list(payload.clean_nodes), list(payload.newly_quarantined)
        return C.CleanupReceipt(payload.logs_pulled, cn, nq, gc)
    has_per_node = isinstance(payload, dict) and any(
        isinstance(payload.get(k), (list, dict)) and payload.get(k)
        for k in ("postrun_devices", "node_probe_succeeded", "node_status")
    )
    if (
        not isinstance(payload, dict)
        or payload.get("cleanup_succeeded") is False
        or (payload.get("ok") is False and not has_per_node)
    ):
        dirty = list(nodes)
        q.update(dirty)
        gc = C.G12_POSTRUN_DEVICE_NOT_IDLE if dirty else None
        lp = bool(payload.get("logs_pulled", False)) if isinstance(payload, dict) else False
        return C.CleanupReceipt(lp, [], dirty, gc)
    req_dpn = expected_devices_per_node if (expected_devices_per_node or 0) > 0 else 1
    top_probe_failed = payload.get("probe_succeeded") is False
    raw_nps = payload.get("node_probe_succeeded")
    nps: dict[str, Any] | None = raw_nps if isinstance(raw_nps, dict) else None
    raw_nra = payload.get("node_run_active")
    nra: dict[str, Any] = raw_nra if isinstance(raw_nra, dict) else {}
    if nps is None and (
        top_probe_failed or (raw_nra is None and payload.get("run_active") is True)
    ):
        dirty = list(nodes)
        q.update(dirty)
        gc = C.G12_POSTRUN_DEVICE_NOT_IDLE if dirty else None
        return C.CleanupReceipt(bool(payload.get("logs_pulled", False)), [], dirty, gc)

    def _ok(d: dict[str, Any]) -> bool:
        raw_mem = d.get("mem_used_mib", 0)
        if isinstance(raw_mem, bool):
            return False
        try:
            mem_val = 0.0 if raw_mem is None else float(raw_mem)
        except (TypeError, ValueError):
            return False
        m0 = math.isfinite(mem_val) and mem_val == 0.0 and not (d.get("active_pids") or [])
        return (
            m0
            and d.get("health_ok", True) is not False
            and d.get("clean_verified", True) is not False
        )

    def _distinct_devs(items: list[dict[str, Any]]) -> int:
        seen_idx: set[str] = set()
        anon = 0
        for item in items:
            did = next(
                (
                    str(item[k]).strip()
                    for k in ("device_index", "device_id", "gpu_id", "index", "uuid")
                    if item.get(k) is not None and str(item[k]).strip()
                ),
                None,
            )
            if did is not None:
                seen_idx.add(did)
            else:
                anon += 1
        return len(seen_idx) + anon

    clean, dirty = [], []
    if isinstance(devs := payload.get("postrun_devices"), list):
        by_n: dict[str, list[dict[str, Any]]] = {n: [] for n in nodes}
        for d in devs:
            if isinstance(d, dict) and (nid := str(d.get("node_id") or "")) in by_n:
                by_n[nid].append(d)
        for nid in nodes:
            if (nps is not None and nps.get(nid) is not True) or nra.get(nid) is True:
                dirty.append(nid)
                continue
            rows = by_n[nid]
            node_ok = bool(rows) and all(_ok(d) for d in rows) and _distinct_devs(rows) >= req_dpn
            (clean if node_ok else dirty).append(nid)
    elif isinstance(nmap := payload.get("node_status"), dict):
        for nid in nodes:
            if (nps is not None and nps.get(nid) is not True) or nra.get(nid) is True:
                dirty.append(nid)
                continue
            st = nmap.get(nid)
            if (
                not isinstance(st, dict)
                or st.get("probe_succeeded") is False
                or st.get("run_active") is True
            ):
                dirty.append(nid)
                continue
            if isinstance(nd := st.get("devices"), list):
                rows = [d for d in nd if isinstance(d, dict)]
                node_ok = (
                    bool(rows) and all(_ok(d) for d in rows) and _distinct_devs(rows) >= req_dpn
                )
            else:
                cnt = next(
                    (
                        v
                        for k in ("idle_device_count", "clean_device_count", "device_count")
                        if isinstance(v := st.get(k), int) and not isinstance(v, bool)
                    ),
                    None,
                )
                node_ok = _ok(st) and (cnt >= req_dpn if cnt is not None else req_dpn <= 1)
            (clean if node_ok else dirty).append(nid)
    elif (
        not top_probe_failed
        and (nps is None or all(nps.get(n) is True for n in nodes))
        and not any(nra.get(n) is True for n in nodes)
        and payload.get("run_active") is not True
        and payload.get("all_devices_clean") is True
        and req_dpn <= 1
    ):
        clean.extend(nodes)
    else:
        dirty.extend(nodes)
    q.update(dirty)
    gc = C.G12_POSTRUN_DEVICE_NOT_IDLE if dirty else None
    return C.CleanupReceipt(bool(payload.get("logs_pulled", False)), clean, dirty, gc)


def _resolve_spec_and_case_dir(
    *,
    spec: dict[str, Any] | None = None,
    case_dir: Path | None = None,
    engine_log_dir: Path | None = None,
) -> tuple[dict[str, Any] | None, Path | None]:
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
    return rs, rc


def _extract_devices_per_node(
    *,
    spec: dict[str, Any] | None = None,
    case_dir: Path | None = None,
    engine_log_dir: Path | None = None,
) -> int | None:
    rs, _ = _resolve_spec_and_case_dir(spec=spec, case_dir=case_dir, engine_log_dir=engine_log_dir)
    return C.devices_per_node(rs or {})


def _resolve_cluster_exec_options(
    *,
    spec: dict[str, Any] | None = None,
    case_dir: Path | None = None,
    engine_log_dir: Path | None = None,
    exec_config_path: Path | None = None,
    jump_cmd_template: str | None = None,
    idle_probe_cmd: str | None = None,
    cleanup_cmd_template: str | None = None,
    action: str = "cleanup_and_probe",
) -> tuple[list[str], bool]:
    rs, rc = _resolve_spec_and_case_dir(spec=spec, case_dir=case_dir, engine_log_dir=engine_log_dir)
    cc = c if (isinstance(rs, dict) and isinstance(c := rs.get("cluster"), dict)) else {}
    tc = t if (isinstance(rs, dict) and isinstance(t := rs.get("target"), dict)) else {}
    cfg_p = Path(exec_config_path) if exec_config_path is not None else None
    if cfg_p is None and (raw := _fstr(cc, ("exec_config_path", "config_path"))):
        cand = Path(raw).expanduser()
        cfg_p = (rc / cand).resolve() if (not cand.is_absolute() and rc is not None) else cand
    jt = (
        (jump_cmd_template or "").strip()
        or _fstr(cc, ("jump_cmd_template",))
        or _fstr(tc, ("jump_cmd_template",))
    )
    pc = (idle_probe_cmd or "").strip() or _fstr(cc, _PROBE_KEYS)
    opts: list[tuple[str, str | None]] = [
        ("--config", str(cfg_p) if cfg_p is not None else None),
        ("--jump-cmd-template", jt),
        ("--idle-probe-cmd", pc),
        ("--active-probe-cmd", _fstr(cc, ("active_probe_cmd", "run_active_probe_cmd"))),
    ]
    if action != "probe_only":
        ct = (cleanup_cmd_template or "").strip() or _fstr(cc, ("cleanup_cmd_template",))
        lp = _fstr(cc, ("log_pull_cmd_template",))
        opts.extend([("--cleanup-cmd-template", ct), ("--log-pull-cmd-template", lp)])
    opt_argv = [tok for fl, val in opts if val for tok in (fl, val)]
    cdoc = _rjson_dict(cfg_p) if cfg_p is not None else None
    has_p = bool(pc) or (cdoc is not None and bool(_fstr(cdoc, _PROBE_KEYS)))
    return opt_argv, has_p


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
    dpn = _extract_devices_per_node(spec=spec, case_dir=case_dir, engine_log_dir=ldir)
    if cluster_exec_fn is not None:
        ckw = {"nodes": list(nodes), "case_id": case_id, "run_tag": run_tag}
        ckw |= {"engine_log_dir": ldir, "action": action}
        return _eval_cleanup(
            nodes,
            await _maybe_await(cluster_exec_fn(**ckw)),
            quarantined_nodes,
            expected_devices_per_node=dpn,
        )
    tool = (repo_root or _repo_root_default()).resolve() / "tools/managed_cluster_exec.py"
    rcpt_p = ldir / "exec_receipt.json"
    okw = {"spec": spec, "case_dir": case_dir, "engine_log_dir": ldir}
    okw |= {"exec_config_path": exec_config_path, "jump_cmd_template": jump_cmd_template}
    okw |= {"idle_probe_cmd": idle_probe_cmd, "cleanup_cmd_template": cleanup_cmd_template}
    opt_argv, has_p = _resolve_cluster_exec_options(**okw, action=action)
    eff_to = max(1.0, float(timeout_s))
    mode_flag = "--probe-only" if action == "probe_only" else "--cleanup-only"
    argv = [sys.executable, str(tool), mode_flag, "--nodes", ",".join(nodes)]
    argv += ["--run-tag", run_tag, "--case-id", case_id, "--timeout-s", f"{eff_to:.1f}"]
    argv += ["--engine-log-dir", str(ldir), "--out-json", str(rcpt_p)]
    if dpn is not None and dpn > 0:
        argv.extend(["--devices-per-node", str(dpn)])
    argv.extend(opt_argv)
    env = _control_plane_env(
        RSI_CASE_ID=case_id,
        RSI_ALLOWED_NODES=",".join(nodes),
        RSI_RUN_ID=run_tag,
        RSI_ENGINE_LOG_DIR=str(ldir),
    )
    empty = {"logs_pulled": False, "postrun_devices": []}
    if rcpt_p.exists() or rcpt_p.is_symlink():
        with contextlib.suppress(OSError):
            os.replace(rcpt_p, ldir / "exec_receipt.json.prev")
    proc: asyncio.subprocess.Process | None = None
    try:
        pipe = asyncio.subprocess.PIPE
        proc = await asyncio.create_subprocess_exec(
            *argv, stdout=pipe, stderr=pipe, env=env, start_new_session=True
        )
        await asyncio.wait_for(proc.communicate(), timeout=_cleanup_budget(eff_to, action))
    except asyncio.CancelledError:
        if proc is not None:
            await _terminate_process_group(proc)
        raise
    except (TimeoutError, OSError, ValueError, RuntimeError):
        if proc is not None:
            await _terminate_process_group(proc)
        return _eval_cleanup(nodes, empty, quarantined_nodes, expected_devices_per_node=dpn)
    pl = _rjson_dict(rcpt_p)
    if not has_p:
        pl = {"logs_pulled": bool((pl or {}).get("logs_pulled", False)), "postrun_devices": []}
    rcpt = _eval_cleanup(nodes, pl or empty, quarantined_nodes, expected_devices_per_node=dpn)
    if proc.returncode != 0:
        nps = pl.get("node_probe_succeeded") if isinstance(pl, dict) else None
        clean_probed_ok = isinstance(pl, dict) and (
            pl.get("probe_succeeded") is True
            or (
                bool(rcpt.clean_nodes)
                and isinstance(nps, dict)
                and all(nps.get(n) is True for n in rcpt.clean_nodes)
                and not all(nps.get(n) is True for n in nodes)
            )
        )
        partial_dirty_verified = (
            isinstance(pl, dict)
            and clean_probed_ok
            and pl.get("ok") is not False
            and pl.get("cleanup_succeeded") is not False
            and pl.get("gate_code") in (None, C.G12_POSTRUN_DEVICE_NOT_IDLE)
            and bool(rcpt.newly_quarantined)
        )
        all_green_verified = (
            isinstance(pl, dict)
            and pl.get("probe_succeeded") is True
            and pl.get("cleanup_succeeded") is not False
            and pl.get("all_devices_clean") is True
            and not pl.get("gate_code")
            and not rcpt.newly_quarantined
            and len(rcpt.clean_nodes) == len(nodes)
        )
        if not partial_dirty_verified and not all_green_verified:
            dirty = list(nodes)
            quarantined_nodes.update(dirty)
            gc = C.G12_POSTRUN_DEVICE_NOT_IDLE if dirty else None
            lp = bool(pl.get("logs_pulled", False)) if isinstance(pl, dict) else False
            return C.CleanupReceipt(lp, [], dirty, gc)
    return rcpt


async def cleanup_wave_nodes(nodes: list[str], **kwargs: Any) -> C.CleanupReceipt:
    """Convenience wrapper cleaning a batch of wave nodes and isolating any dirty ones."""
    return await verify_node_clean_or_quarantine(nodes, **kwargs)


def raw_artifact_size(path: Path, root: Path) -> int:
    """Count evidence bytes, not control-plane receipts, for profiling and log summaries."""
    if path.name == "exec_receipt.json" or path.name.startswith("exec_receipt.json."):
        return 0
    try:
        if path.is_symlink() or not path.is_file() or not path.resolve().is_relative_to(root):
            return 0
        return path.stat().st_size
    except OSError:
        return 0


def _dir_has_nonempty_raw_file(directory: Path, root: Path) -> bool:
    if not directory.is_dir() or directory.is_symlink():
        return False
    return any(raw_artifact_size(p, root) for p in directory.rglob("*"))


def _collect_declared_paths(value: Any) -> list[str] | None:
    if value is None:
        return []
    if isinstance(value, str):
        s = value.strip()
        return [s] if s else None
    if isinstance(value, (list, tuple)):
        out: list[str] = []
        for item in value:
            if not isinstance(item, str) or not item.strip():
                return None
            out.append(item.strip())
        return out
    if isinstance(value, dict):
        out = []
        for v in value.values():
            if v is None:
                continue
            sub = _collect_declared_paths(v)
            if sub is None:
                return None
            out.extend(sub)
        return out
    return None


def _resolve_profiler_ref(
    raw: str,
    *,
    task_dir: Path,
    case_dir: Path,
    round_dir: Path | None = None,
    repo_root: Path | None = None,
) -> Path | None:
    if not raw or "\x00" in raw:
        return None
    t_real = task_dir.resolve(strict=False)
    c_real = case_dir.resolve(strict=False)
    r_real = (repo_root or _repo_root_default()).resolve(strict=False)
    anchors: list[Path] = [t_real]
    if round_dir is not None:
        rd_real = round_dir.resolve(strict=False)
        if rd_real not in anchors:
            anchors.append(rd_real)
    for rt in (c_real, r_real):
        if rt not in anchors:
            anchors.append(rt)
    allowed_roots = tuple(anchors)
    cand_p = Path(os.path.expanduser(raw))
    if cand_p.is_absolute():
        if cand_p.is_symlink():
            return None
        try:
            res = cand_p.resolve(strict=True)
        except OSError:
            return None
        return res if any(res.is_relative_to(rt) for rt in allowed_roots) else None
    for anchor in anchors:
        joined = anchor / cand_p
        if not joined.exists():
            continue
        if joined.is_symlink():
            return None
        try:
            res = joined.resolve(strict=True)
        except OSError:
            continue
        if res.is_relative_to(anchor):
            return res
    return None


def _is_foreign_module_run_path(
    resolved: Path,
    *,
    t_real: Path,
    c_real: Path | None,
    rd_real: Path | None,
    r_real: Path | None,
) -> bool:
    if resolved.is_relative_to(t_real):
        return False
    if t_real.parent.name == "module_runs" and resolved.is_relative_to(t_real.parent):
        return True
    for rt in (rd_real, c_real, r_real):
        if (
            rt is not None
            and resolved.is_relative_to(rt)
            and "module_runs" in resolved.relative_to(rt).parts
        ):
            return True
    return False


def _verify_profiler_deliverable(
    task_dir: Path,
    worker_data: dict[str, Any] | None,
    *,
    case_dir: Path,
    round_dir: Path | None = None,
    repo_root: Path | None = None,
) -> bool:
    if not isinstance(worker_data, dict) or not worker_data:
        return False
    t_real = Path(task_dir).resolve(strict=False)
    c_real = Path(case_dir).resolve(strict=False)
    if not verifier.module_report_matches(worker_data, t_real, c_real, C.ROLE_PROFILER):
        return False
    if not any(
        isinstance(worker_data.get(k), dict) and bool(worker_data[k]) for k in _PROFILER_METRIC_KEYS
    ):
        return False
    has_raw = _dir_has_nonempty_raw_file(task_dir / "client_raw", t_real) or (
        _dir_has_nonempty_raw_file(task_dir / "engine_logs", t_real)
    )
    if not has_raw:
        return False
    rd_real = Path(round_dir).resolve(strict=False) if round_dir is not None else None
    r_real = (repo_root or _repo_root_default()).resolve(strict=False)
    for key in _PROFILER_PATH_KEYS:
        if key not in worker_data or worker_data[key] is None:
            continue
        declared = _collect_declared_paths(worker_data[key])
        if declared is None:
            return False
        for raw in declared:
            resolved = _resolve_profiler_ref(
                raw,
                task_dir=task_dir,
                case_dir=case_dir,
                round_dir=round_dir,
                repo_root=repo_root,
            )
            if resolved is None:
                return False
            if _is_foreign_module_run_path(
                resolved, t_real=t_real, c_real=c_real, rd_real=rd_real, r_real=r_real
            ):
                return False
            if resolved.is_file():
                try:
                    if resolved.stat().st_size <= 0:
                        return False
                except OSError:
                    return False
            elif resolved.is_dir():
                if not _dir_has_nonempty_raw_file(resolved, resolved):
                    return False
            else:
                return False
    return True


def node_leases(case_dir: Path) -> dict[str, dict[str, str]]:
    """Before the first claim there is no lease file."""
    return load_node_leases(case_dir) if (case_dir / "node_leases.json").exists() else {}


def claim_node_leases(case_dir: Path, task_id: str, run_tag: str, nodes: Sequence[str]) -> None:
    if not nodes:
        return
    case_dir.mkdir(parents=True, exist_ok=True)
    with locked_node_leases(case_dir) as leases:
        for node in nodes:
            lease = {"node_id": node, "status": "LEASED", "task_id": task_id, "run_tag": run_tag}
            if node in leases and leases[node] != lease:
                raise C.GateError(C.G08_NODE_LEASE_VIOLATION, f"Node {node} is already leased")
            leases[node] = lease


async def _finish_lease_runs(
    case_dir: Path,
    task_id: str,
    parent: str,
    owned: list[str],
    *,
    engine_log_dir: Path,
    action: str = "cleanup_and_probe",
    **options: Any,
) -> C.CleanupReceipt:
    """Settle only outstanding launches. Never infer ownership from agent output or log names."""
    runs = state_store.lease_run_dir(case_dir, task_id, parent)
    pending: dict[str, set[str]] = {}
    markers = {}
    dirty: set[str] = set()
    deadline = time.monotonic() + options.get("timeout_s", DEFAULT_CLEANUP_TIMEOUT_S)
    for path in sorted(runs.glob("*.json")):
        record = None if path.is_symlink() else _rjson_dict(path)
        if record is None and not path.is_symlink() and not path.exists():
            continue  # The executor finished and retired its own marker.
        tag, nodes = (record or {}).get("run_tag"), (record or {}).get("nodes")
        if (
            not state_store.valid_lease_run_tag(parent, tag)
            or not isinstance(nodes, list)
            or not nodes
            or not all(isinstance(n, str) for n in nodes)
        ):
            dirty.update(owned)
            continue
        targets = set(owned).intersection(nodes)
        if not targets:
            continue
        # An empty remote probe means nothing while a launch can still arrive.
        while state_store.lease_run_active(path):
            if action == "probe_only" or time.monotonic() >= deadline:
                dirty.update(targets)
                break
            await asyncio.sleep(0.05)
        if path.exists():
            markers[path] = targets
            if tag != parent:
                pending.setdefault(tag, set()).update(targets)

    async def check(tag: str, nodes: list[str], mode: str) -> C.CleanupReceipt:
        logs = engine_log_dir
        if tag != parent:
            logs = logs / ("cleanup-" + state_store.canonical_digest(tag))
            if logs.is_symlink():
                raise C.GateError(
                    C.G04_PATH_BOUNDS_OR_SYMLINK, f"Invalid child log directory: {logs}"
                )
        return await verify_node_clean_or_quarantine(
            nodes,
            case_id=case_dir.name,
            case_dir=case_dir,
            run_tag=tag,
            engine_log_dir=logs,
            action=mode,
            quarantined_nodes=set(),
            **options,
        )

    logs_pulled = not dirty
    for tag, targets in pending.items():
        child = await check(tag, sorted(targets - dirty), action)
        logs_pulled &= child.logs_pulled
        targets.difference_update(child.clean_nodes)
    final = await check(parent, [n for n in owned if n not in dirty], action)
    if not markers and not dirty:
        return final
    dirty.update(set(owned) - set(final.clean_nodes))
    # A sibling may still have held the device during an earlier cleanup. Check
    # that exact child again, read-only, only where the final device probe passed.
    for tag, targets in pending.items():
        if retry := sorted(targets - dirty):
            if action != "probe_only":
                probe = await check(tag, retry, "probe_only")
                targets.difference_update(probe.clean_nodes)
            dirty.update(targets)
    for path, targets in markers.items():
        if not targets.intersection(dirty):
            path.unlink(missing_ok=True)
    return C.CleanupReceipt(
        logs_pulled and final.logs_pulled,
        [n for n in owned if n not in dirty],
        sorted(dirty),
        C.G12_POSTRUN_DEVICE_NOT_IDLE if dirty else final.gate_code,
    )


async def finish_node_lease(
    case_dir: Path,
    task_id: str,
    run_tag: str,
    *,
    quarantined_nodes: set[str],
    handoff: Callable[[], tuple[str, str, Sequence[str]] | None] | None = None,
    **options: Any,
) -> C.CleanupReceipt:
    """Keep ownership through log collection and idle checks, including during cancellation."""
    probe = options.get("action") == "probe_only"
    statuses = {"QUARANTINED"} if probe else {"LEASED", "CLEANING"}
    with locked_node_leases(case_dir) as leases:
        owned = [
            n
            for n, rec in leases.items()
            if (rec["task_id"], rec["run_tag"]) == (task_id, run_tag) and rec["status"] in statuses
        ]
        if not owned:
            return C.CleanupReceipt(True, [], [], None)
        # Close admission before enumerating markers. Re-entry can resume a stopped cleanup.
        if not probe:
            for node in owned:
                leases[node]["status"] = "CLEANING"
    cleanup = asyncio.create_task(_finish_lease_runs(case_dir, task_id, run_tag, owned, **options))
    target = None
    receipt = None
    try:
        try:
            receipt = await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            receipt = await cleanup
            raise
        if handoff is not None:
            target = handoff()
        return receipt
    finally:
        # Other disjoint owners may have finished while the probe was running.
        clean = set(receipt.clean_nodes) - quarantined_nodes if receipt else set()
        quarantined_nodes.update(set(owned) - clean)
        with locked_node_leases(case_dir) as current:
            for node in owned:
                if current.get(node) != leases[node]:
                    continue
                if node not in clean:
                    # Keep the probe identity without granting execution rights.
                    current[node]["status"] = "QUARANTINED"
                elif target and node in target[2]:
                    current[node].update(status="LEASED", task_id=target[0], run_tag=target[1])
                else:
                    del current[node]


def has_observation(value: Any) -> bool:
    if isinstance(value, dict):
        return any(map(has_observation, value.values()))
    if isinstance(value, list):
        return any(map(has_observation, value))
    # Zero is a measurement. A false flag alone is not a finding.
    return value is True or is_number(value) or (isinstance(value, str) and bool(value.strip()))


def counter_evidence(path: Path, role: str, report: Any) -> dict[str, Any] | None:
    ce = report.get("counter_evidence") if isinstance(report, dict) else None
    if (
        isinstance(role, str)
        and role in C.COUNTER_EVIDENCE_ROLES
        and isinstance(ce, dict)
        and has_observation(ce)
    ):
        return {**ce, "task_id": path.parent.name, "role": role, "result_path": str(path)}
    return None


def wave_run_tag(case_dir: Path, round_dir: Path, tid: str) -> str:
    return f"{case_dir.name}_{round_dir.parent.name}_{round_dir.name}_{tid}"


@contextlib.contextmanager
def lock_wave_tasks(case_dir: Path, tasks: list[dict[str, Any]]) -> Iterator[dict[str, int]]:
    """Keep each worktree exclusive from before recovery through delivery verification."""
    directory = case_dir / "dispatches"
    if directory.is_symlink():
        raise C.GateError(C.G04_PATH_BOUNDS_OR_SYMLINK, f"Invalid dispatch path: {directory}")
    directory.mkdir(exist_ok=True)
    with contextlib.ExitStack() as stack:
        acquired = {}
        for task in tasks:
            tid = C.validate_task_id(task["task_id"])
            fd = os.open(directory / f"{tid}.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            # Close, never LOCK_UN: the CLI inherits this open file description across daemon exit.
            stack.callback(os.close, fd)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                continue
            acquired[tid] = fd
        yield acquired


async def execute_wave(
    case_dir: Path,
    round_dir: Path,
    tasks: list[dict[str, Any]],
    node_pools: list[C.NodePool],
    *,
    invoke_fn: Callable[..., Any],
    on_outcome: Callable[[str, dict[str, Any]], None] | None = None,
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
    q_set = quarantined_nodes if quarantined_nodes is not None else set()
    espec = spec if isinstance(spec, dict) else (_rjson_dict(cdir / "case_spec.json") or {})
    els = loop_state if isinstance(loop_state, dict) else None
    els = els if els is not None else (_rjson_dict(cdir / "loop_state.json") or {})
    pbt = {p.task_id: p for p in node_pools}
    sched = [(t, pbt[str(t["task_id"])]) for t in tasks if str(t.get("task_id", "")) in pbt]
    rep = C.WaveReport()
    if not sched:
        return rep
    leases: dict[str, C.LeaseState] = {}
    running, to_ids = {}, set()
    inv_ps = inspect.signature(invoke_fn).parameters
    inv_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in inv_ps.values())

    async def _run_one(task: dict[str, Any], pool: C.NodePool) -> None:
        tid = C.validate_task_id(task["task_id"])
        role, tdir = str(task.get("role") or C.ROLE_WORKER), rdir / "module_runs" / tid
        # A redispatch gets a fresh worktree and fresh outputs, even if the old report said PASS.
        if tdir.is_symlink() or tdir.parent.is_symlink():
            raise C.GateError(C.G15_FORMAL_CONTRACT_VIOLATION, f"Invalid module path: {tdir}")
        archive = (
            Path(tempfile.mkdtemp(prefix="module_runs.prev.", dir=rdir)) if tdir.exists() else None
        )
        wt = None
        if worktree_map and tid in worktree_map:
            wt = Path(worktree_map[tid]).resolve()
        elif role == C.ROLE_WORKER:
            if engine_repo is None or not base_commit:
                raise C.GateError(C.G15_FORMAL_CONTRACT_VIOLATION, f"No engine checkout for {tid}")
            wt = prepare_task_worktree(
                cdir, engine_repo, task_id=tid, base_commit=base_commit, archive=archive
            )
        if archive:
            tdir.rename(archive / tid)
        ldir, raw_d = tdir / "engine_logs", tdir / "client_raw"
        ldir.mkdir(parents=True, exist_ok=True)
        raw_d.mkdir(parents=True, exist_ok=True)
        rtag = wave_run_tag(cdir, rdir, tid)
        now = time.monotonic()
        claim_node_leases(cdir, tid, rtag, pool.nodes)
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
        ok = False
        try:
            ckw = {"task": task, "pool": pool, "case_dir": cdir, "round_dir": rdir}
            ckw |= {"worktree": wt, "run_tag": rtag, "engine_log_dir": ldir}
            ckw |= {"client_raw_dir": raw_d, "heartbeat_fn": _touch}
            flt = ckw if inv_varkw else {k: v for k, v in ckw.items() if k in inv_ps}
            rr = await _maybe_await(invoke_fn(**flt) if flt else invoke_fn(task, pool))
            sess = _coerce_result(rr, default_sid="", elapsed_s=0.0) if rr is not None else None
            ok = sess is None or (sess.status == "COMPLETED" and sess.exit_code == 0)
            if sess and sess.status == "TIMED_OUT":
                to_ids.add(tid)
        except C.GateError as exc:
            if exc.gate_code == C.G03_CASE_STOPPED_BY_USER:
                return  # Cleanup, but leave the stopped task pending for resume.
        except asyncio.CancelledError:
            if tid not in to_ids:
                raise
        except Exception:  # noqa: BLE001
            ok = False
        finally:
            leases.pop(tid, None)
            if hb_t is not None:
                hb_t.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await hb_t
            rcpt = await finish_node_lease(
                cdir,
                tid,
                rtag,
                engine_log_dir=ldir,
                quarantined_nodes=q_set,
                cluster_exec_fn=cluster_exec_fn,
                spec=espec,
                repo_root=repo_root,
            )
            rep.quarantined.extend(rcpt.newly_quarantined)
        wp = tdir / "worker_result.json"
        wd = _rjson_dict(wp)
        if ce := counter_evidence(wp, role, wd):
            rep.counter_evidences.append(ce)
        record: dict[str, Any] = {"nodes": pool.nodes}
        if tid in to_ids:
            outcome = "timed_out"
        else:
            ok = (
                ok
                and rcpt.logs_pulled
                and not rcpt.gate_code
                and set(rcpt.clean_nodes) == set(pool.nodes)
            )
            if ok and role == C.ROLE_WORKER:
                result = verifier.verify_bundle(
                    tdir, espec, els, mode="module_bench", case_dir=cdir, leased_nodes=pool.nodes
                )
                ok = result.passed and not worker_checkout_errors(
                    wt, engine_repo, base_commit, wd or {}
                )
                if ok:
                    record.update(
                        base_commit_sha=base_commit,
                        result_commit_sha=result.commit_c,
                        launch_delta_sha256=_sha256_file(tdir / "launch_delta.json"),
                    )
            elif role == C.ROLE_PROFILER:
                ok = ok and _verify_profiler_deliverable(
                    tdir, wd, case_dir=cdir, round_dir=rdir, repo_root=repo_root
                )
            else:
                ok = False
            outcome = "succeeded" if ok else "failed"
        getattr(rep, outcome).append(tid)
        if on_outcome is not None:
            on_outcome(tid, record | {"status": outcome})

    stop_wd = asyncio.Event()

    async def _watchdog() -> None:
        assert heartbeat_timeout_s is not None
        while not stop_wd.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_wd.wait(), timeout=poll_interval_s)
                break
            rkw = {"heartbeat_timeout_s": heartbeat_timeout_s, "cleanup_fn": lambda _l: None}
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
    except BaseException:
        # A sibling can fail before dispatch. Do not release the wave locks over live leases.
        for task in running.values():
            if not task.done() and not task.cancelling():
                task.cancel()
        await asyncio.gather(*running.values(), return_exceptions=True)
        raise
    finally:
        stop_wd.set()
        if wd_t is not None:
            await wd_t
    return rep
