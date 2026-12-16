#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Generic node-leased command executor, health prober, log collector, and
  --run-tag scoped cleanup manager. Zero hardcoded hardware, vendor CLI,
  model, engine, hostname, or case constants.

[CLI Flags, Config JSON & Units]
  --config <path>               JSON config: jump_cmd_template, device_probe_cmd,
                                cleanup_cmd_template, remote_log_glob, env.
  --nodes <csv>                 Target nodes (fallback: RSI_ALLOWED_NODES).
  --run-tag <tag>               Unique run tag (fallback: RSI_RUN_ID).
  --cmd <str> | --script <path> Remote/local command or script to execute.
  --jump-cmd-template <str>     Template with {node} and {cmd} placeholders.
  --idle-probe-cmd <str>        Device idle/health probe command returning JSON.
  --active-probe-cmd <str>      Optional --run-tag active process/container probe.
  --cleanup-cmd-template <str>  Scoped cleanup template with {run_tag}/{node}.
  --log-dir / --engine-log-dir  Local log pull directory (fallback: RSI_ENGINE_LOG_DIR).
  --out-json <path>             Receipt JSON path (<log-dir>/exec_receipt.json).
  --timeout-s <float>           Hard execution timeout in seconds (s).
  --grace-s <float>             Signal drain grace window in seconds (s).
  --probe-only | --cleanup-only Mutually exclusive probe or cleanup-only modes.

[Output Files & Exact Schema]
  <out-json>: {schema_version, run_tag, nodes, started_at, finished_at,
    exit_code, timed_out, interrupted, logs_pulled, engine_log_dir,
    pulled_files, postrun_devices[{node_id, device_index, mem_used_mib,
    active_pids, health_ok, clean_verified}], all_devices_clean,
    probe_succeeded, run_active, healthy, gate_code}

[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  On SIGTERM/SIGINT/timeout: sends SIGTERM then SIGKILL after grace_s to
  the active child process group. In finally: (1) pulls logs matching
  remote_log_glob to --log-dir, (2) runs --run-tag scoped cleanup (rejects
  global kill/prune with G11_DESTRUCTIVE_CMD_FORBIDDEN), (3) probes devices and
  exits 13 (G12_POSTRUN_DEVICE_NOT_IDLE) if any device is not idle/clean.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

EXIT_G01 = 10
EXIT_G08 = 12
EXIT_G11 = 12
EXIT_G12 = 13

DESTRUCTIVE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bdocker\s+(?:container|system|image|volume)\s+prune\b", re.IGNORECASE),
    re.compile(r"\bkill\s+-9\s+-1\b"),
    re.compile(r"\bkillall\b", re.IGNORECASE),
    re.compile(r"\bpkill\s+-9\s+(?:-f\s+)?\.\*", re.IGNORECASE),
)


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _parse_csv(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [item.strip() for item in raw.split(",") if item.strip()]


def _atomic_write_json(path: Path, payload: dict[str, Any], run_tag: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.{run_tag}.tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    os.replace(tmp_path, path)


def _emit_error(
    gate_code: str, message: str, exit_code: int, out_json: Path | None, run_tag: str
) -> int:
    err_payload = {
        "schema_version": "v3",
        "ok": False,
        "gate_code": gate_code,
        "error": message,
        "run_tag": run_tag,
        "timestamp": _utc_now_iso(),
    }
    if out_json is not None:
        try:
            _atomic_write_json(out_json, err_payload, run_tag or "err")
        except OSError:
            pass
    print(json.dumps(err_payload), file=sys.stderr)
    return exit_code


def _check_destructive_cmd(cmd: str) -> bool:
    for pat in DESTRUCTIVE_PATTERNS:
        if pat.search(cmd):
            return True
    return False


def _format_jump_cmd(template: str | None, node: str, cmd: str) -> list[str]:
    if not template:
        return ["bash", "-c", cmd]
    rendered = template.replace("{node}", shlex.quote(node)).replace("{cmd}", shlex.quote(cmd))
    return ["bash", "-c", rendered]


def _run_subprocess_with_guards(
    argv: list[str],
    *,
    env: dict[str, str],
    timeout_s: float | None,
    grace_s: float,
    interrupted_flag: list[bool],
) -> tuple[int, str, str, bool]:
    proc = subprocess.Popen(
        argv,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    timed_out = False
    deadline = (time.monotonic() + timeout_s) if timeout_s is not None and timeout_s > 0 else None
    while True:
        if interrupted_flag[0]:
            break
        ret = proc.poll()
        if ret is not None:
            out, err = proc.communicate()
            return ret, out, err, False
        if deadline is not None and time.monotonic() >= deadline:
            timed_out = True
            break
        time.sleep(0.05)

    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except OSError:
        pass
    try:
        out, err = proc.communicate(timeout=max(0.0, grace_s))
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except OSError:
            pass
        out, err = proc.communicate()
    rc = proc.returncode if proc.returncode is not None else (124 if timed_out else 130)
    return rc, out, err, timed_out


def _pull_logs(
    nodes: list[str],
    *,
    log_dir: Path,
    remote_log_glob: str | None,
    log_pull_cmd_template: str | None,
    jump_cmd_template: str | None,
    run_tag: str,
    env: dict[str, str],
) -> tuple[bool, list[str]]:
    log_dir.mkdir(parents=True, exist_ok=True)
    pulled: list[str] = []
    if log_pull_cmd_template:
        ok = True
        for node in nodes:
            cmd = (
                log_pull_cmd_template.replace("{node}", shlex.quote(node))
                .replace("{run_tag}", shlex.quote(run_tag))
                .replace("{log_dir}", shlex.quote(str(log_dir)))
            )
            res = subprocess.run(
                ["bash", "-c", cmd], env=env, capture_output=True, text=True, check=False
            )
            if res.returncode != 0:
                ok = False
        for p in sorted(log_dir.rglob("*")):
            if p.is_file():
                pulled.append(str(p))
        return ok, pulled

    if remote_log_glob and not jump_cmd_template:
        for matched in sorted(glob.glob(remote_log_glob)):
            src = Path(matched)
            if src.is_file():
                dst = log_dir / src.name
                if src.resolve() != dst.resolve():
                    shutil.copy2(src, dst)
                pulled.append(str(dst))
    for p in sorted(log_dir.rglob("*")):
        if p.is_file() and str(p) not in pulled:
            pulled.append(str(p))
    return True, pulled


def _run_scoped_cleanup(
    nodes: list[str],
    *,
    cleanup_cmd_template: str | None,
    jump_cmd_template: str | None,
    run_tag: str,
    case_id: str,
    env: dict[str, str],
) -> tuple[bool, str | None]:
    if not cleanup_cmd_template:
        return True, None
    container_name = f"rsi_{case_id}_{run_tag}" if case_id else f"rsi_{run_tag}"
    for node in nodes:
        cmd = (
            cleanup_cmd_template.replace("{run_tag}", shlex.quote(run_tag))
            .replace("{container_name}", shlex.quote(container_name))
            .replace("{node}", shlex.quote(node))
        )
        if _check_destructive_cmd(cmd):
            return False, f"Destructive cleanup command blocked: {cmd}"
        argv = _format_jump_cmd(jump_cmd_template, node, cmd)
        subprocess.run(argv, env=env, capture_output=True, text=True, check=False)
    return True, None


def _probe_devices(
    nodes: list[str],
    *,
    probe_cmd: str | None,
    jump_cmd_template: str | None,
    env: dict[str, str],
) -> tuple[list[dict[str, Any]], bool, bool, bool]:
    """Probe device status per node.

    Returns (devices, all_clean, device_probe_succeeded, all_devices_healthy).
    """
    devices: list[dict[str, Any]] = []
    if not nodes:
        return devices, True, True, True

    effective_probe = probe_cmd.strip() if isinstance(probe_cmd, str) else ""
    if not effective_probe:
        for node in nodes:
            devices.append(
                {
                    "node_id": node,
                    "device_index": 0,
                    "mem_used_mib": -1,
                    "active_pids": [],
                    "health_ok": False,
                    "clean_verified": False,
                }
            )
        return devices, False, False, False

    all_clean = True
    device_probe_succeeded = True
    all_devices_healthy = True
    for node in nodes:
        cmd = effective_probe.replace("{node}", shlex.quote(node))
        argv = _format_jump_cmd(jump_cmd_template, node, cmd)
        res = subprocess.run(argv, env=env, capture_output=True, text=True, check=False)
        if res.returncode != 0:
            all_clean = False
            device_probe_succeeded = False
            all_devices_healthy = False
            devices.append(
                {
                    "node_id": node,
                    "device_index": 0,
                    "mem_used_mib": -1,
                    "active_pids": [],
                    "health_ok": False,
                    "clean_verified": False,
                }
            )
            continue

        stdout_stripped = res.stdout.strip()
        if not stdout_stripped:
            # Explicit status-code probe succeeded with rc == 0 and empty stdout.
            devices.append(
                {
                    "node_id": node,
                    "device_index": 0,
                    "mem_used_mib": 0,
                    "active_pids": [],
                    "health_ok": True,
                    "clean_verified": True,
                }
            )
            continue

        try:
            parsed = json.loads(stdout_stripped)
        except json.JSONDecodeError:
            all_clean = False
            device_probe_succeeded = False
            all_devices_healthy = False
            devices.append(
                {
                    "node_id": node,
                    "device_index": 0,
                    "mem_used_mib": -1,
                    "active_pids": [],
                    "health_ok": False,
                    "clean_verified": False,
                }
            )
            continue

        raw_list: Any
        if isinstance(parsed, dict):
            if "devices" in parsed:
                raw_list = parsed.get("devices")
            elif parsed:
                raw_list = [parsed]
            else:
                raw_list = []
        else:
            raw_list = parsed

        if not isinstance(raw_list, list) or not raw_list:
            all_clean = False
            device_probe_succeeded = False
            all_devices_healthy = False
            devices.append(
                {
                    "node_id": node,
                    "device_index": 0,
                    "mem_used_mib": -1,
                    "active_pids": [],
                    "health_ok": False,
                    "clean_verified": False,
                }
            )
            continue

        valid_entries = 0
        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                all_clean = False
                device_probe_succeeded = False
                all_devices_healthy = False
                continue
            valid_entries += 1
            raw_mem = item.get("mem_used_mib")
            if isinstance(raw_mem, (int, float)) and not isinstance(raw_mem, bool):
                mem = float(raw_mem)
                mem_ok = mem == 0.0
            else:
                mem = -1.0
                mem_ok = False
            raw_pids = item.get("active_pids")
            if raw_pids is None:
                pids: list[Any] = []
                pids_ok = True
            elif isinstance(raw_pids, list):
                pids = list(raw_pids)
                pids_ok = len(pids) == 0
            else:
                pids = [raw_pids]
                pids_ok = False
            health_ok = item.get("health_ok", True) is True
            if not health_ok:
                all_devices_healthy = False
            clean_flag = (
                mem_ok and pids_ok and health_ok and (item.get("clean_verified", True) is True)
            )
            if not clean_flag:
                all_clean = False
            devices.append(
                {
                    "node_id": str(item.get("node_id") or node),
                    "device_index": int(item.get("device_index", idx)),
                    "mem_used_mib": mem,
                    "active_pids": pids,
                    "health_ok": health_ok,
                    "clean_verified": clean_flag,
                }
            )
        if valid_entries == 0:
            all_clean = False
            device_probe_succeeded = False
            all_devices_healthy = False
            devices.append(
                {
                    "node_id": node,
                    "device_index": 0,
                    "mem_used_mib": -1,
                    "active_pids": [],
                    "health_ok": False,
                    "clean_verified": False,
                }
            )
    return devices, all_clean, device_probe_succeeded, all_devices_healthy


def _probe_run_active(
    nodes: list[str],
    *,
    run_tag: str,
    case_id: str,
    active_probe_cmd: str | None,
    jump_cmd_template: str | None,
    env: dict[str, str],
) -> tuple[bool, bool]:
    """Probe whether any target node has an active process/container matching --run-tag.

    Returns (run_active, active_probe_succeeded).
    """
    if not nodes:
        return False, True

    container_name = f"rsi_{case_id}_{run_tag}" if case_id else f"rsi_{run_tag}"
    effective_cmd = active_probe_cmd.strip() if isinstance(active_probe_cmd, str) else ""

    if effective_cmd:
        any_active = False
        all_ok = True
        for node in nodes:
            cmd = (
                effective_cmd.replace("{node}", shlex.quote(node))
                .replace("{run_tag}", shlex.quote(run_tag))
                .replace("{container_name}", shlex.quote(container_name))
            )
            argv = _format_jump_cmd(jump_cmd_template, node, cmd)
            try:
                res = subprocess.run(
                    argv, env=env, capture_output=True, text=True, check=False, timeout=15.0
                )
            except (OSError, subprocess.TimeoutExpired):
                all_ok = False
                continue

            stdout_stripped = res.stdout.strip()
            if stdout_stripped:
                try:
                    parsed = json.loads(stdout_stripped)
                except json.JSONDecodeError:
                    parsed = None
                if isinstance(parsed, dict):
                    if parsed.get("probe_succeeded") is False:
                        all_ok = False
                        continue
                    has_active_key = any(k in parsed for k in ("run_active", "active", "alive"))
                    if has_active_key:
                        if bool(
                            parsed.get(
                                "run_active",
                                parsed.get("active", parsed.get("alive", False)),
                            )
                        ):
                            any_active = True
                        continue
                    if res.returncode != 0:
                        all_ok = False
                        continue
                elif isinstance(parsed, bool):
                    if res.returncode != 0:
                        all_ok = False
                    elif parsed:
                        any_active = True
                    continue
                elif isinstance(parsed, int):
                    if res.returncode != 0:
                        all_ok = False
                    elif parsed > 0:
                        any_active = True
                    continue
                elif isinstance(parsed, list):
                    if res.returncode != 0:
                        all_ok = False
                    elif len(parsed) > 0:
                        any_active = True
                    continue

            if res.returncode == 0:
                if stdout_stripped:
                    if stdout_stripped.lower() not in ("false", "0", "no", "inactive", "none"):
                        any_active = True
                elif not re.search(r"\b(?:docker|podman|nerdctl|ctr)\b", cmd):
                    any_active = True
            elif res.returncode == 1:
                continue
            else:
                all_ok = False
        return any_active, all_ok

    if not jump_cmd_template:
        try:
            ps_res = subprocess.run(
                ["ps", "-eo", "pid=,ppid=,args="],
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=10.0,
            )
        except (OSError, subprocess.TimeoutExpired):
            return False, False
        if ps_res.returncode != 0:
            return False, False

        entries: list[tuple[int, int, str]] = []
        parent_map: dict[int, int] = {}
        for line in ps_res.stdout.splitlines():
            parts = line.strip().split(None, 2)
            if len(parts) < 3:
                continue
            try:
                pid = int(parts[0])
                ppid = int(parts[1])
            except ValueError:
                continue
            entries.append((pid, ppid, parts[2]))
            parent_map[pid] = ppid

        my_pid = os.getpid()
        ancestors: set[int] = {my_pid}
        cur = parent_map.get(my_pid)
        while cur is not None and cur > 0 and cur not in ancestors:
            ancestors.add(cur)
            cur = parent_map.get(cur)

        any_active = False
        for pid, ppid, args_str in entries:
            if pid in ancestors or ppid == my_pid:
                continue
            if "managed_cluster_exec.py" in args_str:
                continue
            if run_tag in args_str or (container_name and container_name in args_str):
                any_active = True
                break

        if not any_active and shutil.which("docker"):
            try:
                d_res = subprocess.run(
                    ["docker", "ps", "--format", "{{.Names}}"],
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=5.0,
                )
                if d_res.returncode == 0:
                    for name in d_res.stdout.splitlines():
                        cname = name.strip()
                        if cname and (cname == container_name or run_tag in cname):
                            any_active = True
                            break
            except (OSError, subprocess.TimeoutExpired):
                pass
        return any_active, True

    any_active = False
    all_ok = True
    q_tag = shlex.quote(run_tag)
    q_cname = shlex.quote(container_name)
    remote_cmd = (
        "RSI_ACTIVE_PROBE_SELF=1; "
        "ps_out=$(ps -eo pid=,ppid=,args=) || exit 1; "
        f'printf "%s\\n" "$ps_out" | awk -v spid="$$" -v tag={q_tag} -v cname={q_cname} '
        '\'$1 != spid && $2 != spid && index($0, "RSI_ACTIVE_" "PROBE_SELF") == 0 '
        '&& index($0, "managed_cluster_exec.py") == 0 '
        '&& (index($0, tag) > 0 || (cname != "" && index($0, cname) > 0)) '
        '{ found=1 } END { if (found) print "ACTIVE" }\'; '
        "if command -v docker >/dev/null 2>&1; then "
        f"docker ps --format '{{{{.Names}}}}' 2>/dev/null | awk -v tag={q_tag} -v cname={q_cname} "
        "'$0 == cname || index($0, tag) > 0 { found=1 } END { if (found) print \"ACTIVE\" }'; "
        "fi"
    )
    for node in nodes:
        argv = _format_jump_cmd(jump_cmd_template, node, remote_cmd)
        try:
            res = subprocess.run(
                argv, env=env, capture_output=True, text=True, check=False, timeout=15.0
            )
        except (OSError, subprocess.TimeoutExpired):
            all_ok = False
            continue
        if res.returncode != 0:
            all_ok = False
            continue
        if "ACTIVE" in res.stdout.splitlines():
            any_active = True
    return any_active, all_ok


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Generic node-leased cluster exec & cleanup tool.")
    parser.add_argument("--config", type=Path, default=None, help="Optional JSON config path.")
    parser.add_argument("--nodes", type=str, default=None, help="Comma-separated target nodes.")
    parser.add_argument(
        "--run-tag", type=str, default=None, help="Unique run tag scoping processes/cleanup."
    )
    parser.add_argument(
        "--jump-cmd-template", type=str, default=None, help="Template with {node} and {cmd}."
    )
    parser.add_argument("--cmd", type=str, default=None, help="Command string to execute.")
    parser.add_argument("--script", type=Path, default=None, help="Script path to execute.")
    parser.add_argument(
        "--idle-probe-cmd", type=str, default=None, help="Command returning device JSON."
    )
    parser.add_argument(
        "--active-probe-cmd",
        type=str,
        default=None,
        help="Optional command checking whether --run-tag is active on target nodes.",
    )
    parser.add_argument(
        "--cleanup-cmd-template", type=str, default=None, help="Scoped cleanup template."
    )
    parser.add_argument(
        "--log-dir",
        "--engine-log-dir",
        dest="log_dir",
        type=Path,
        default=None,
        help="Local log pull directory.",
    )
    parser.add_argument("--out-json", type=Path, default=None, help="Output receipt JSON path.")
    parser.add_argument(
        "--timeout-s", type=float, default=None, help="Hard execution timeout in seconds (s)."
    )
    parser.add_argument(
        "--grace-s", type=float, default=0.0, help="Graceful drain window in seconds (s)."
    )
    parser.add_argument(
        "--probe-only", action="store_true", help="Only probe device idle/health status."
    )
    parser.add_argument(
        "--cleanup-only", action="store_true", help="Only pull logs, cleanup --run-tag, and probe."
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    cfg: dict[str, Any] = {}
    if args.config is not None:
        if not args.config.is_file():
            return _emit_error(
                "G01_CASE_SPEC_INVALID",
                f"Config file not found: {args.config}",
                EXIT_G01,
                args.out_json,
                args.run_tag or "init",
            )
        cfg = json.loads(args.config.read_text(encoding="utf-8"))

    run_tag = args.run_tag or os.environ.get("RSI_RUN_ID") or ""
    if not run_tag:
        return _emit_error(
            "G01_CASE_SPEC_INVALID",
            "Missing required --run-tag or RSI_RUN_ID.",
            EXIT_G01,
            args.out_json,
            "missing",
        )

    allowed_nodes = _parse_csv(os.environ.get("RSI_ALLOWED_NODES"))
    target_nodes = _parse_csv(args.nodes) if args.nodes else list(allowed_nodes)
    if not target_nodes:
        return _emit_error(
            "G08_NODE_LEASE_VIOLATION",
            "No target nodes specified and RSI_ALLOWED_NODES is empty.",
            EXIT_G08,
            args.out_json,
            run_tag,
        )
    if allowed_nodes:
        disallowed = [n for n in target_nodes if n not in set(allowed_nodes)]
        if disallowed:
            return _emit_error(
                "G08_NODE_LEASE_VIOLATION",
                f"Target nodes {disallowed} outside RSI_ALLOWED_NODES={allowed_nodes}.",
                EXIT_G08,
                args.out_json,
                run_tag,
            )

    if args.probe_only and args.cleanup_only:
        return _emit_error(
            "G01_CASE_SPEC_INVALID",
            "--probe-only and --cleanup-only are mutually exclusive.",
            EXIT_G01,
            args.out_json,
            run_tag,
        )
    if (args.probe_only or args.cleanup_only) and (args.cmd or args.script):
        return _emit_error(
            "G01_CASE_SPEC_INVALID",
            "--cmd/--script cannot be combined with --probe-only or --cleanup-only.",
            EXIT_G01,
            args.out_json,
            run_tag,
        )
    if not (args.probe_only or args.cleanup_only) and not (args.cmd or args.script):
        return _emit_error(
            "G01_CASE_SPEC_INVALID",
            "Must provide --cmd, --script, --probe-only, or --cleanup-only.",
            EXIT_G01,
            args.out_json,
            run_tag,
        )
    if args.cmd and args.script:
        return _emit_error(
            "G01_CASE_SPEC_INVALID",
            "--cmd and --script are mutually exclusive.",
            EXIT_G01,
            args.out_json,
            run_tag,
        )

    log_dir_env = os.environ.get("RSI_ENGINE_LOG_DIR")
    log_dir = (
        args.log_dir or (Path(log_dir_env) if log_dir_env else Path.cwd() / "engine_logs")
    ).resolve()
    out_json = (args.out_json or (log_dir / "exec_receipt.json")).resolve()

    jump_template = args.jump_cmd_template or cfg.get("jump_cmd_template")
    raw_probe_cmd = (
        args.idle_probe_cmd
        or cfg.get("device_probe_cmd")
        or cfg.get("device_idle_probe_cmd")
        or cfg.get("idle_probe_cmd")
    )
    probe_cmd = (
        raw_probe_cmd.strip() if isinstance(raw_probe_cmd, str) and raw_probe_cmd.strip() else None
    )
    raw_active_probe_cmd = (
        args.active_probe_cmd or cfg.get("active_probe_cmd") or cfg.get("run_active_probe_cmd")
    )
    active_probe_cmd = (
        raw_active_probe_cmd.strip()
        if isinstance(raw_active_probe_cmd, str) and raw_active_probe_cmd.strip()
        else None
    )
    cleanup_template = args.cleanup_cmd_template or cfg.get("cleanup_cmd_template")
    remote_log_glob = cfg.get("remote_log_glob")
    log_pull_template = cfg.get("log_pull_cmd_template")

    exec_env = os.environ.copy()
    if isinstance(cfg.get("env"), dict):
        for k, v in cfg["env"].items():
            exec_env[str(k)] = str(v)
    exec_env["RSI_RUN_ID"] = run_tag
    exec_env["RSI_ENGINE_LOG_DIR"] = str(log_dir)

    case_id = os.environ.get("RSI_CASE_ID", "")
    interrupted_flag = [False]

    def _on_signal(_signum: int, _frame: Any) -> None:
        interrupted_flag[0] = True

    prev_term = signal.signal(signal.SIGTERM, _on_signal)
    prev_int = signal.signal(signal.SIGINT, _on_signal)

    started_at = _utc_now_iso()
    exit_code = 0
    timed_out = False
    logs_pulled = False
    pulled_files: list[str] = []
    postrun_devices: list[dict[str, Any]] = []
    all_devices_clean = False
    gate_code: str | None = None

    try:
        if not args.probe_only and not args.cleanup_only:
            cmd_str = args.cmd if args.cmd else f"bash {shlex.quote(str(args.script))}"
            if _check_destructive_cmd(cmd_str):
                gate_code = "G11_DESTRUCTIVE_CMD_FORBIDDEN"
                exit_code = EXIT_G11
            else:
                for node in target_nodes:
                    argv_cmd = _format_jump_cmd(jump_template, node, cmd_str)
                    rc, _out, _err, to_flag = _run_subprocess_with_guards(
                        argv_cmd,
                        env=exec_env,
                        timeout_s=args.timeout_s,
                        grace_s=args.grace_s,
                        interrupted_flag=interrupted_flag,
                    )
                    if to_flag:
                        timed_out = True
                    if rc != 0 and exit_code == 0:
                        exit_code = rc
                    if interrupted_flag[0] or timed_out:
                        break
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)

        if not args.probe_only:
            logs_pulled, pulled_files = _pull_logs(
                target_nodes,
                log_dir=log_dir,
                remote_log_glob=remote_log_glob,
                log_pull_cmd_template=log_pull_template,
                jump_cmd_template=jump_template,
                run_tag=run_tag,
                env=exec_env,
            )
            cleanup_ok, cleanup_err = _run_scoped_cleanup(
                target_nodes,
                cleanup_cmd_template=cleanup_template,
                jump_cmd_template=jump_template,
                run_tag=run_tag,
                case_id=case_id,
                env=exec_env,
            )
            if not cleanup_ok and gate_code is None:
                gate_code = "G11_DESTRUCTIVE_CMD_FORBIDDEN"
                exit_code = EXIT_G11
                _ = cleanup_err

        postrun_devices, all_devices_clean, device_probe_succeeded, all_devices_healthy = (
            _probe_devices(
                target_nodes,
                probe_cmd=probe_cmd,
                jump_cmd_template=jump_template,
                env=exec_env,
            )
        )
        if args.probe_only:
            run_active, active_probe_succeeded = _probe_run_active(
                target_nodes,
                run_tag=run_tag,
                case_id=case_id,
                active_probe_cmd=active_probe_cmd,
                jump_cmd_template=jump_template,
                env=exec_env,
            )
            probe_succeeded = bool(device_probe_succeeded and active_probe_succeeded)
        else:
            run_active = False
            probe_succeeded = bool(device_probe_succeeded)
        healthy = bool(device_probe_succeeded and all_devices_healthy)

        if not all_devices_clean and gate_code is None:
            gate_code = "G12_POSTRUN_DEVICE_NOT_IDLE"
            exit_code = EXIT_G12

        finished_at = _utc_now_iso()
        receipt = {
            "schema_version": "v3",
            "run_tag": run_tag,
            "nodes": target_nodes,
            "started_at": started_at,
            "finished_at": finished_at,
            "exit_code": exit_code,
            "timed_out": timed_out,
            "interrupted": interrupted_flag[0],
            "logs_pulled": logs_pulled,
            "engine_log_dir": str(log_dir),
            "pulled_files": pulled_files,
            "postrun_devices": postrun_devices,
            "all_devices_clean": all_devices_clean,
            "probe_succeeded": probe_succeeded,
            "run_active": run_active,
            "healthy": healthy,
            "gate_code": gate_code,
        }
        if (
            not args.probe_only
            or args.out_json is not None
            or args.log_dir is not None
            or bool(log_dir_env)
        ):
            _atomic_write_json(out_json, receipt, run_tag)
        if args.probe_only:
            print(json.dumps(receipt, indent=2, sort_keys=False))

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
