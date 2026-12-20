#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Generic node-leased concurrent executor, fail-closed JSON device prober, log
  collector, and --run-tag scoped cleanup manager. Zero hardcoded constants.
[CLI Flags, Config JSON & Units]
  --config <json> / --nodes <csv> / --run-tag / --case-id / --cmd / --script / --devices-per-node <int>
  --jump-cmd-template / --idle-probe-cmd / --active-probe-cmd / --cleanup-cmd-template
  --log-pull-cmd-template / --log-dir (--engine-log-dir) / --out-json / --timeout-s / --grace-s / --probe-only / --cleanup-only
[Output Files & Exact Schema]
  <out-json>: {schema_version, run_tag, nodes, started_at, finished_at, exit_code, timed_out, interrupted,
    logs_pulled, engine_log_dir, pulled_files, cleanup_succeeded, cleanup_error, postrun_devices[{node_id,
    device_index, mem_used_mib, active_pids, health_ok, clean_verified}], all_devices_clean, node_probe_succeeded, node_run_active, probe_succeeded, run_active, healthy, gate_code}
[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  SIGTERM/SIGINT/timeout -> SIGTERM then SIGKILL after grace_s; finally pulls logs, runs scoped cleanup & fail-closed JSON probe.
"""

from __future__ import annotations

import argparse
import contextlib
import glob
import json
import math
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypeVar

_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from rsi import contracts as _C
from rsi import hooks_guard as _HG
from rsi import state_store as _SS

EXIT_G01, EXIT_G08, EXIT_G11, EXIT_G12 = 10, 12, 12, 13
DEFAULT_AUX_TIMEOUT_S = 180.0
MAX_PARALLEL_SSH = 6
T = TypeVar("T")
DESTRUCTIVE_PATTERNS = tuple(
    re.compile(p, re.IGNORECASE)
    for p in (
        r"\bdocker\s+(?:container|system|image|volume)\s+prune\b",
        r"\bkill\s+-9\s+-1\b",
        r"\bkillall\b",
        r"\bpkill\s+-9\s+(?:-f\s+)?\.\*",
    )
)


_DEV_KEYS = (
    "node_id",
    "device_index",
    "mem_used_mib",
    "active_pids",
    "health_ok",
    "clean_verified",
)


def _dev(*vals: Any) -> dict[str, Any]:
    return dict(zip(_DEV_KEYS, vals, strict=True))


def _write_json(path: Path, payload: dict[str, Any], run_tag: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{run_tag}.tmp")
    tmp.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _render(tpl: str, **kw: str) -> str:
    for k, v in kw.items():
        tpl = tpl.replace("{" + k + "}", shlex.quote(v))
    return tpl


def _map_nodes(items: list[Any], fn: Callable[[Any], T]) -> list[T]:
    with ThreadPoolExecutor(max_workers=min(MAX_PARALLEL_SSH, max(1, len(items)))) as pool:
        return list(pool.map(fn, items))


@dataclass
class _Ctx:
    nodes: list[str]
    jump: str | None
    env: dict[str, str]
    run_tag: str
    case_id: str
    aux_timeout_s: float = DEFAULT_AUX_TIMEOUT_S
    log_dir: Path | None = None
    devices_per_node: int = 0
    pass_fds: tuple[int, ...] = ()
    last_node_probe_succeeded: dict[str, bool] = field(default_factory=dict, init=False, repr=False)
    last_node_active_state: dict[str, tuple[bool, bool]] = field(
        default_factory=dict, init=False, repr=False
    )

    @property
    def cname(self) -> str:
        return f"rsi_{self.case_id}_{self.run_tag}" if self.case_id else f"rsi_{self.run_tag}"

    def _sh(self, node: str, cmd: str, jump: bool = True) -> list[str]:
        if jump and self.jump:
            # SSH joins the arguments after its host with spaces. Preserve both
            # placeholders through each intermediate shell, not just the local one.
            program, args = _HG._unwrap_head(shlex.split(self.jump))
            while program == "ssh":
                _, remote = _HG._ssh_host_cmd(args)
                program, args = _HG._unwrap_head(remote)
                if program == "ssh":
                    node, cmd = shlex.quote(node), shlex.quote(cmd)
            cmd = _render(self.jump, node=node, cmd=cmd)
        return ["bash", "-c", cmd]

    def run(self, node: str, cmd: str, *, jump: bool = True, timeout: float | None = None):
        eff_timeout = self.aux_timeout_s if timeout is None else timeout
        argv = self._sh(node, cmd, jump)
        proc: subprocess.Popen[str] | None = None
        try:
            proc = subprocess.Popen(
                argv,
                env=self.env,
                pass_fds=self.pass_fds,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
            out, err = proc.communicate(timeout=eff_timeout)
            return subprocess.CompletedProcess(argv, proc.returncode, out, err)
        except (OSError, subprocess.TimeoutExpired):
            if proc is not None and proc.poll() is None:
                with contextlib.suppress(OSError):
                    os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                try:
                    proc.communicate(timeout=2.0)
                except subprocess.TimeoutExpired:
                    with contextlib.suppress(OSError):
                        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                    with contextlib.suppress(OSError, subprocess.TimeoutExpired):
                        proc.communicate(timeout=2.0)
            return None

    def run_guarded(
        self,
        node: str,
        cmd: str,
        timeout_s: float | None,
        grace_s: float,
        stop: Any,
        *,
        log_dir: Path | None = None,
    ):
        ldir = log_dir or self.log_dir
        if ldir is None:
            env_ld = self.env.get("RSI_ENGINE_LOG_DIR")
            ldir = Path(env_ld) if env_ld else (Path(tempfile.gettempdir()) / "rsi_mce_logs")
        ldir = Path(ldir)
        ldir.mkdir(parents=True, exist_ok=True)
        safe_node = re.sub(r"[/\\]", "_", str(node))
        out_log = ldir / f"cmd_{safe_node}_{self.run_tag}.stdout.log"
        err_log = ldir / f"cmd_{safe_node}_{self.run_tag}.stderr.log"
        timed_out = False
        deadline = (time.monotonic() + timeout_s) if timeout_s and timeout_s > 0 else None
        with out_log.open("wb") as out_fh, err_log.open("wb") as err_fh:
            proc = subprocess.Popen(
                self._sh(node, cmd),
                env=self.env,
                pass_fds=self.pass_fds,
                stdout=out_fh,
                stderr=err_fh,
                start_new_session=True,
            )
            while not stop.is_set():
                wait_s = (
                    0.05 if deadline is None else min(0.05, max(0.0, deadline - time.monotonic()))
                )
                try:
                    proc.wait(timeout=wait_s)
                    return proc.returncode, False
                except subprocess.TimeoutExpired:
                    if deadline is not None and time.monotonic() >= deadline:
                        timed_out = True
                        break
            for sig, wait in ((signal.SIGTERM, max(0.0, grace_s)), (signal.SIGKILL, None)):
                with contextlib.suppress(OSError):
                    os.killpg(os.getpgid(proc.pid), sig)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=wait)
                    break
            rc = proc.returncode if proc.returncode is not None else (124 if timed_out else 130)
            return rc, timed_out

    def pull_logs(self, log_dir: Path, rglob: str | None, pull_tpl: str | None):
        log_dir.mkdir(parents=True, exist_ok=True)
        if pull_tpl:
            base = {
                "run_tag": self.run_tag,
                "log_dir": str(log_dir),
                "remote_log_glob": rglob or "",
            }

            def _pull(n: str) -> bool:
                res = self.run(n, _render(pull_tpl, node=n, **base), jump=False)
                return res is not None and res.returncode == 0

            ok = all(_map_nodes(self.nodes, _pull))
        elif self.jump:
            # Remote execution without an explicit log-pull command cannot fetch remote files.
            ok = False
        else:
            ok = True
            for matched in sorted(glob.glob(rglob)) if rglob else []:
                src = Path(matched)
                if src.is_file() and src.resolve() != (dst := log_dir / src.name).resolve():
                    try:
                        shutil.copy2(src, dst)
                    except OSError:
                        ok = False
        return ok, [str(p) for p in sorted(log_dir.rglob("*")) if p.is_file()]

    def cleanup(self, tpl: str | None) -> tuple[bool, str | None]:
        if not tpl:
            return True, None
        kw = {"run_tag": self.run_tag, "container_name": self.cname}
        rendered = [
            (
                n,
                re.sub(
                    r"\bdocker\s+stop\s+-t\s+(?:[1-9]|[1-5]\d)\b",
                    "docker stop -t 90",
                    _render(tpl, node=n, **kw),
                ),
            )
            for n in self.nodes
        ]
        for _, cmd in rendered:
            if any(pat.search(cmd) for pat in DESTRUCTIVE_PATTERNS):
                return False, f"Destructive cleanup command blocked: {cmd}"

        def _one(item: tuple[str, str]) -> str | None:
            node, cmd = item
            res = self.run(node, cmd)
            if res is None:
                return f"{node}: execution failed"
            if res.returncode != 0:
                detail = (res.stderr or res.stdout or "").strip()[:200]
                return f"{node}: rc={res.returncode}" + (f" ({detail})" if detail else "")
            return None

        errs = [e for e in _map_nodes(rendered, _one) if e]
        return (False, f"Scoped cleanup failed: {'; '.join(errs)}") if errs else (True, None)

    def probe_devices(
        self,
        probe_cmd: str | None,
        *,
        devices_per_node: int | None = None,
    ):
        """Concurrently probe devices per node; fail-closed on empty, incomplete, or non-JSON stdout."""
        eff = probe_cmd.strip() if isinstance(probe_cmd, str) else ""
        expected_dpn = self.devices_per_node if devices_per_node is None else int(devices_per_node)
        if not eff:
            self.last_node_probe_succeeded = {n: False for n in self.nodes}
            return [_dev(n, 0, -1, [], False, False) for n in self.nodes], False, False, False

        def _one(node: str):
            fail = ([_dev(node, 0, -1, [], False, False)], False, False, False)
            res = self.run(node, _render(eff, node=node))
            out = res.stdout.strip() if res is not None else ""
            if res is None or res.returncode != 0 or not out:
                return fail
            try:
                parsed = json.loads(out)
            except json.JSONDecodeError:
                return fail
            raw = (
                parsed.get("devices", [parsed] if parsed else [])
                if isinstance(parsed, dict)
                else parsed
            )
            if not isinstance(raw, list) or not raw:
                return fail
            devs: list[dict[str, Any]] = []
            seen_indices: set[int] = set()
            valid_count = 0
            clean, ok, healthy = True, True, True
            for idx, item in enumerate(raw):
                if not isinstance(item, dict):
                    clean = ok = healthy = False
                    continue
                raw_nid = str(item.get("node_id") or "").strip()
                if raw_nid and raw_nid != node:
                    clean = ok = False
                    continue
                raw_didx = item.get("device_index", idx)
                if isinstance(raw_didx, bool):
                    clean = ok = healthy = False
                    continue
                try:
                    didx = int(raw_didx)
                except (TypeError, ValueError):
                    clean = ok = healthy = False
                    continue
                if didx < 0 or didx in seen_indices:
                    clean = ok = False
                    continue
                rm, rp = item.get("mem_used_mib"), item.get("active_pids")
                is_num = (
                    isinstance(rm, (int, float))
                    and not isinstance(rm, bool)
                    and math.isfinite(float(rm))
                    and float(rm) >= 0.0
                )
                if is_num:
                    mem, mem_ok = float(rm), float(rm) == 0.0
                    valid_count += 1
                else:
                    mem, mem_ok = -1.0, False
                    clean = ok = False
                pids = [] if rp is None else (list(rp) if isinstance(rp, list) else [rp])
                pids_ok = rp is None or (isinstance(rp, list) and not rp)
                h_ok = item.get("health_ok", True) is True
                c_ok = mem_ok and pids_ok and h_ok and (item.get("clean_verified", True) is True)
                healthy, clean = healthy and h_ok, clean and c_ok
                nid = raw_nid or node
                seen_indices.add(didx)
                devs.append(_dev(nid, didx, mem, pids, h_ok, c_ok))
            if not devs:
                return fail
            if expected_dpn > 0 and valid_count < expected_dpn:
                clean = ok = False
            if not ok:
                for d in devs:
                    d["clean_verified"] = False
            return devs, clean, ok, healthy

        rows = _map_nodes(self.nodes, _one)
        node_probe_ok: dict[str, bool] = {}
        for n, r in zip(self.nodes, rows, strict=True):
            node_probe_ok[n] = node_probe_ok.get(n, True) and bool(r[2])
        self.last_node_probe_succeeded = node_probe_ok
        all_devs = [d for ds, _, _, _ in rows for d in ds]
        return all_devs, all(r[1] for r in rows), all(r[2] for r in rows), all(r[3] for r in rows)

    def probe_active(self, active_cmd: str | None) -> tuple[bool, bool]:
        eff = active_cmd.strip() if isinstance(active_cmd, str) else ""
        if eff:

            def _custom(node: str) -> tuple[bool, bool]:
                cmd = _render(eff, node=node, run_tag=self.run_tag, container_name=self.cname)
                res = self.run(node, cmd, timeout=self.aux_timeout_s)
                if res is None or res.returncode != 0:
                    return False, False
                out = res.stdout.strip()
                if not out:
                    return False, False
                try:
                    parsed = json.loads(out)
                except json.JSONDecodeError:
                    return out.lower() not in {"false", "0", "no", "inactive", "none"}, True
                if isinstance(parsed, dict):
                    if parsed.get("probe_succeeded") is False:
                        return False, False
                    parsed = parsed.get("run_active")
                    return (parsed, True) if isinstance(parsed, bool) else (False, False)
                if isinstance(parsed, (int, list)):
                    return bool(parsed), True
                return False, False

            rows = _map_nodes(self.nodes, _custom)
        elif not self.jump and self.nodes:
            # All local targets share the same process and container namespace.
            rows = [self._probe_tag(self.nodes[0])] * len(self.nodes)
        else:
            rows = _map_nodes(self.nodes, self._probe_tag)
        state: dict[str, tuple[bool, bool]] = {}
        for n, (active, ok) in zip(self.nodes, rows, strict=True):
            prev_active, prev_ok = state.get(n, (False, True))
            state[n] = (prev_active or active, prev_ok and ok)
        self.last_node_active_state = state
        return any(a for a, _ in rows), all(ok for _, ok in rows)

    def _probe_tag(self, node: str) -> tuple[bool, bool]:
        # Match literal run identifiers, not substrings of another run's arguments.
        awk_ps = """
        { pid=$1; parent[pid]=$2; $1=$2=""; args[pid]=$0 }
        END {
            for (i=spid; i && !(i in skip); i=parent[i]) skip[i]=1
            for (i in args) {
                if (i in skip || parent[i]==spid || index(args[i], "RSI_ACTIVE_PROBE_SELF") ||
                    index(args[i], "managed_cluster_exec.py")) continue
                n=split(args[i], fields, " ")
                for (j=1; j<=n; j++) {
                    sub(/^[^=]+=/, "", fields[j])
                    if (fields[j]==ENVIRON["RSI_TAG"] || fields[j]==ENVIRON["RSI_CNAME"]) {
                        print "ACTIVE"; exit
                    }
                }
            }
        }"""
        awk_dk = '$0==ENVIRON["RSI_CNAME"] || $0==ENVIRON["RSI_TAG"] {print "ACTIVE";exit}'
        sh = (
            f"export RSI_ACTIVE_PROBE_SELF=1 RSI_TAG={shlex.quote(self.run_tag)} RSI_CNAME={shlex.quote(self.cname)}; "
            "ps_out=$(ps -eo pid=,ppid=,args=) || exit 1; "
            f'printf "%s\\n" "$ps_out" | awk -v spid="$$" {shlex.quote(awk_ps)} || exit 1; '
            "if command -v docker >/dev/null 2>&1; then "
            'names=$(docker ps --format "{{.Names}}") || exit 1; '
            f'printf "%s\\n" "$names" | awk {shlex.quote(awk_dk)}; fi'
        )
        res = self.run(node, sh, timeout=self.aux_timeout_s)
        if res is None or res.returncode != 0:
            return False, False
        return "ACTIVE" in res.stdout.splitlines(), True


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Generic node-leased cluster exec & cleanup tool.")
    f1 = ("--nodes", "--run-tag", "--case-id", "--jump-cmd-template", "--cmd", "--idle-probe-cmd")
    f2 = ("--active-probe-cmd", "--cleanup-cmd-template", "--log-pull-cmd-template")
    for f in (*f1, *f2):
        p.add_argument(f)
    for f in ("--config", "--script", "--out-json"):
        p.add_argument(f, type=Path)
    p.add_argument("--log-dir", "--engine-log-dir", dest="log_dir", type=Path)
    p.add_argument("--devices-per-node", type=int)
    p.add_argument("--timeout-s", type=float)
    p.add_argument("--grace-s", type=float, default=0.0)
    p.add_argument("--probe-only", action="store_true")
    p.add_argument("--cleanup-only", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_tag = args.run_tag or os.environ.get("RSI_RUN_ID") or ""

    def _fail(code: str, msg: str, rc: int) -> int:
        payload = {
            "schema_version": "v3",
            "ok": False,
            "gate_code": code,
            "error": msg,
            "run_tag": run_tag or "err",
            "timestamp": datetime.now(UTC).isoformat(),
        }
        if args.out_json is not None:
            with contextlib.suppress(OSError):
                _write_json(args.out_json, payload, run_tag or "err")
        print(json.dumps(payload), file=sys.stderr)
        return rc

    if args.config and not args.config.is_file():
        return _fail("G01_CASE_SPEC_INVALID", f"Config file not found: {args.config}", EXIT_G01)
    cfg: dict[str, Any] = json.loads(args.config.read_text(encoding="utf-8")) if args.config else {}
    allowed = [x.strip() for x in os.environ.get("RSI_ALLOWED_NODES", "").split(",") if x.strip()]
    nodes = [x.strip() for x in args.nodes.split(",") if x.strip()] if args.nodes else list(allowed)
    modes = sum(map(bool, (args.probe_only, args.cleanup_only, args.cmd, args.script)))
    if not run_tag:
        return _fail("G01_CASE_SPEC_INVALID", "Missing --run-tag or RSI_RUN_ID.", EXIT_G01)
    if not nodes:
        return _fail("G08_NODE_LEASE_VIOLATION", "No target nodes.", EXIT_G08)

    log_dir_env = os.environ.get("RSI_ENGINE_LOG_DIR")
    log_dir = Path(args.log_dir or log_dir_env or (Path.cwd() / "engine_logs")).resolve()
    out_json = (args.out_json or (log_dir / "exec_receipt.json")).resolve()
    case_id = str(args.case_id or os.environ.get("RSI_CASE_ID", "")).strip()

    role = os.environ.get(_C.ENV_ROLE, "").strip()
    task_id = os.environ.get(_C.ENV_TASK_ID, "").strip() or None
    worktree = os.environ.get(_C.ENV_WORKTREE, "").strip() or None
    log_paths: tuple[Path | str | None, ...] = (
        args.log_dir,
        log_dir_env,
        os.environ.get(_C.ENV_CLIENT_RAW_DIR, "").strip() or None,
        args.out_json.parent if args.out_json is not None else None,
    )
    case_dir = _HG.resolve_case_dir(
        case_id=case_id or None,
        repo_root=_REPO_ROOT,
        worktree=worktree,
        log_paths=log_paths,
    )
    stage = _HG.read_case_stage(case_dir)
    scope_nodes = list(nodes)
    if args.cmd:
        for seg in _HG._split_segments(args.cmd):
            _, seg_nodes = _HG._extract_nodes(seg)
            scope_nodes.extend(n for n in seg_nodes if n not in scope_nodes)
    scope = _HG.check_remote_exec_scope(
        scope_nodes,
        stage=stage,
        role=role,
        allowed_nodes=allowed,
        task_id=task_id,
        case_dir=case_dir,
    )
    if not scope.allowed:
        return _fail(scope.gate_code or "G08_NODE_LEASE_VIOLATION", scope.message, EXIT_G08)
    if modes != 1:
        return _fail("G01_CASE_SPEC_INVALID", "Invalid mode/--cmd/--script combo.", EXIT_G01)
    c_env = cfg.get("env") if isinstance(cfg.get("env"), dict) else {}
    env = {**os.environ, **{str(k): str(v) for k, v in c_env.items()}}
    env.update({"RSI_RUN_ID": run_tag, "RSI_ENGINE_LOG_DIR": str(log_dir)})
    if case_id:
        env["RSI_CASE_ID"] = case_id
    jump = args.jump_cmd_template or cfg.get("jump_cmd_template")
    cfg_dpn = cfg.get("devices_per_node")
    if cfg_dpn is None and isinstance(cfg.get("target"), dict):
        cfg_dpn = cfg["target"].get("devices_per_node")
    raw_dpn = args.devices_per_node if args.devices_per_node is not None else cfg_dpn
    if raw_dpn is None or raw_dpn == "":
        devices_per_node = 0
    elif isinstance(raw_dpn, bool):
        return _fail("G01_CASE_SPEC_INVALID", "Invalid devices_per_node.", EXIT_G01)
    else:
        try:
            devices_per_node = int(raw_dpn)
        except (TypeError, ValueError):
            return _fail(
                "G01_CASE_SPEC_INVALID",
                f"Invalid devices_per_node: {raw_dpn!r}.",
                EXIT_G01,
            )
        if devices_per_node < 0:
            return _fail(
                "G01_CASE_SPEC_INVALID",
                f"devices_per_node must be >= 0, got {devices_per_node}.",
                EXIT_G01,
            )
    aux_timeout_s = (
        float(args.timeout_s)
        if (args.timeout_s is not None and args.timeout_s > 0)
        else DEFAULT_AUX_TIMEOUT_S
    )
    ctx = _Ctx(
        nodes,
        jump,
        env,
        run_tag,
        case_id,
        aux_timeout_s=aux_timeout_s,
        log_dir=log_dir,
        devices_per_node=devices_per_node,
    )
    registration = None
    if task_id and not args.probe_only and (parent := os.environ.get(_C.ENV_RUN_ID)):
        if case_dir is None:
            return _fail(_C.G08_NODE_LEASE_VIOLATION, "Cannot resolve the lease owner", EXIT_G08)
        try:
            registration = _SS.register_lease_run(case_dir, task_id, parent, run_tag, nodes)
        except _C.GateError as exc:
            return _fail(exc.gate_code, exc.detail, EXIT_G08)

    with registration or contextlib.nullcontext():
        if registration:
            ctx.pass_fds = (registration.fileno(),)
        rc, clean = _execute(ctx, args, cfg, out_json)
    if registration and clean:
        path = Path(registration.name)
        if not _SS.lease_run_active(path):
            path.unlink(missing_ok=True)
    return rc


def _execute(
    ctx: _Ctx, args: argparse.Namespace, cfg: dict[str, Any], out_json: Path
) -> tuple[int, bool]:
    nodes, run_tag, log_dir = ctx.nodes, ctx.run_tag, ctx.log_dir
    pkeys = ("device_probe_cmd", "device_idle_probe_cmd", "idle_probe_cmd")
    probe_cmd = args.idle_probe_cmd or next((cfg[k] for k in pkeys if cfg.get(k)), None)
    akeys = ("active_probe_cmd", "run_active_probe_cmd")
    active_cmd = args.active_probe_cmd or next((cfg[k] for k in akeys if cfg.get(k)), None)
    cleanup_tpl = args.cleanup_cmd_template or cfg.get("cleanup_cmd_template")
    pull_tpl = args.log_pull_cmd_template or cfg.get("log_pull_cmd_template")

    stop = threading.Event()
    prev_term = signal.signal(signal.SIGTERM, lambda _s, _f: stop.set())
    prev_int = signal.signal(signal.SIGINT, lambda _s, _f: stop.set())
    started_at = datetime.now(UTC).isoformat()
    exit_code, timed_out, logs_pulled, pulled_files = 0, False, False, []
    cleanup_ok, cleanup_err, gate_code = True, None, None

    try:
        if not args.probe_only and not args.cleanup_only:
            cmd_str = args.cmd or f"bash {shlex.quote(str(args.script))}"
            if any(pat.search(cmd_str) for pat in DESTRUCTIVE_PATTERNS):
                gate_code, exit_code = "G11_DESTRUCTIVE_CMD_FORBIDDEN", EXIT_G11
            else:
                outcomes = _map_nodes(
                    nodes,
                    lambda n: ctx.run_guarded(
                        n, cmd_str, args.timeout_s, args.grace_s, stop, log_dir=log_dir
                    ),
                )
                timed_out = any(to for _, to in outcomes)
                exit_code = next((rc for rc, _ in outcomes if rc != 0), 0)
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)
        if not args.probe_only:
            # A local archive error must not prevent scoped shutdown and a fresh idle probe.
            try:
                logs_pulled, pulled_files = ctx.pull_logs(
                    log_dir, cfg.get("remote_log_glob"), pull_tpl
                )
            except (OSError, ValueError) as exc:
                print(f"Log pull failed: {exc}", file=sys.stderr)
            cleanup_ok, cleanup_err = ctx.cleanup(cleanup_tpl)
            if not cleanup_ok and gate_code is None:
                is_g11 = bool(cleanup_err and cleanup_err.startswith("Destructive cleanup"))
                gate_code = (
                    "G11_DESTRUCTIVE_CMD_FORBIDDEN" if is_g11 else "G12_POSTRUN_DEVICE_NOT_IDLE"
                )
                exit_code = EXIT_G11 if is_g11 else EXIT_G12

        devs, all_clean, dev_ok, all_healthy = ctx.probe_devices(probe_cmd)
        run_active, act_ok = ctx.probe_active(active_cmd)
        node_run_active, node_probe_ok = {}, {}
        for n in nodes:
            active, ok = ctx.last_node_active_state.get(n, (False, False))
            node_run_active[n] = active
            node_probe_ok[n] = ctx.last_node_probe_succeeded.get(n, False) and ok and not active
        for device in devs:
            if not node_probe_ok[device["node_id"]]:
                device["clean_verified"] = False
        all_clean = all_clean and all(node_probe_ok.values())
        # A read-only probe can successfully observe a live run. Cleanup cannot release it.
        probe_ok = dev_ok and act_ok
        if gate_code is None and not (probe_ok if args.probe_only else all_clean):
            gate_code, exit_code = "G12_POSTRUN_DEVICE_NOT_IDLE", EXIT_G12

        receipt = {
            "schema_version": "v3",
            "run_tag": run_tag,
            "nodes": nodes,
            "started_at": started_at,
            "finished_at": datetime.now(UTC).isoformat(),
            "exit_code": exit_code,
            "timed_out": timed_out,
            "interrupted": stop.is_set(),
            "logs_pulled": logs_pulled,
            "engine_log_dir": str(log_dir),
            "pulled_files": pulled_files,
            "cleanup_succeeded": cleanup_ok,
            "cleanup_error": cleanup_err,
            "postrun_devices": devs,
            "all_devices_clean": all_clean,
            "node_probe_succeeded": node_probe_ok,
            "node_run_active": node_run_active,
            "probe_succeeded": probe_ok,
            "run_active": run_active,
            "healthy": bool(dev_ok and all_healthy),
            "gate_code": gate_code,
        }
        if not args.probe_only or args.out_json or args.log_dir or os.getenv("RSI_ENGINE_LOG_DIR"):
            _write_json(out_json, receipt, run_tag)
        if args.probe_only:
            print(json.dumps(receipt, indent=2))
    return exit_code, cleanup_ok and all_clean


if __name__ == "__main__":
    raise SystemExit(main())
