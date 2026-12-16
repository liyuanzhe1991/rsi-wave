"""Agent dispatch envelope builder, 10-env injection, memory isolation, and empty-exit recovery."""

from __future__ import annotations

import contextlib
import inspect
import json
import os
import re
import shlex
import shutil
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any, Literal

from rsi import contracts as C
from rsi import state_store

BackendRunner = Callable[
    [dict[str, Any]],
    C.SessionResult | dict[str, Any] | Awaitable[C.SessionResult | dict[str, Any]],
]

_SAFE_TID = re.compile(r"^[A-Za-z0-9._-]+$")
_VALID_ST = ("COMPLETED", "FAILED", "EMPTY_EXIT_EXHAUSTED", "ABORTED")
_DEVIN_BINS = (
    Path("/Applications/Devin.app/Contents/Resources/app/extensions/windsurf/devin/bin/devin"),
    Path.home() / ".local/bin/devin",
)
_H_BOUND = (
    "- Hard Boundaries: No sub-agent nesting (G10); no protected state writes (G05); "
    "no kernel/seal reads (G06); no destructive cleanup (G11); never stop case."
)
_S_HINT = (
    "- Use `python3 -m rsi verify-bundle --schema` or `python3 -m rsi init --schema` "
    "instead of guessing JSON fields."
)
_A_EXIT = (
    "- Preserve logs in `RSI_ENGINE_LOG_DIR` / `RSI_CLIENT_RAW_DIR`, "
    "record honest diagnostics, and release resources cleanly."
)


def _repo_root_default() -> Path:
    return Path(__file__).resolve().parent.parent


def _validate_task_id(task_id: str) -> str:
    if not task_id or any(s in task_id for s in ("/", "\\", "..")) or not _SAFE_TID.match(task_id):
        raise ValueError(f"Invalid task_id: {task_id!r}")
    return task_id


def _validate_rt(role: str, tier: str) -> None:
    if role not in C.ROLE_TIERS:
        raise ValueError(f"Unknown role: {role!r}; expected one of {tuple(C.ROLE_TIERS)}")
    if tier not in C.TIERS:
        raise ValueError(f"Unknown tier: {tier!r}; expected one of {C.TIERS}")


async def _maybe_await(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


def _infer_repo(case_dir: Path, repo_root: Path | None = None) -> Path:
    if repo_root is not None:
        return Path(repo_root).expanduser().resolve()
    res = Path(case_dir).expanduser().resolve()
    return res.parent.parent if res.parent.name == "cases" else _repo_root_default()


def _format_deliverable_schemas(output_paths: Sequence[str]) -> str:
    seen: set[str] = set()
    lines: list[str] = []
    for raw in output_paths:
        name = Path(str(raw)).name
        if name in seen or name not in C.DELIVERABLE_SCHEMAS:
            continue
        seen.add(name)
        schema = C.DELIVERABLE_SCHEMAS[name]
        required = schema.get("required") or ()
        types = schema.get("types") or {}
        req_md = ", ".join(f"`{k}`" for k in required)
        lines.append(f"- **`{name}`** required fields: {req_md}")
        if types:
            type_md = "; ".join(f"`{k}` ({v})" for k, v in types.items())
            lines.append(f"  - Field types: {type_md}")
    return "\n".join(lines)


def build_agent_env(
    *,
    case_id: str,
    role: str,
    tier: Literal["heavy", "medium", "light"],
    task_id: str,
    worktree: Path | None = None,
    allowed_nodes: Sequence[str] = (),
    run_id: str = "",
    engine_log_dir: Path | None = None,
    client_raw_dir: Path | None = None,
    disable_client_warmup: bool = False,
) -> dict[str, str]:
    """Construct the exact 10 canonical RSI_* environment variables."""
    _validate_rt(role, tier)
    _validate_task_id(task_id)
    nc = (
        ""
        if role in C.NO_CLUSTER_ROLES
        else ",".join(s for n in allowed_nodes if n and (s := n.strip()))
    )
    wt_s = "" if (role == C.ROLE_IO_SCRIBE or worktree is None) else str(worktree)
    el_s = str(engine_log_dir) if engine_log_dir is not None else ""
    cr_s = str(client_raw_dir) if client_raw_dir is not None else ""
    env = {
        C.ENV_CASE_ID: case_id,
        C.ENV_ROLE: role,
        C.ENV_TASK_ID: task_id,
        C.ENV_TIER: tier,
        C.ENV_WORKTREE: wt_s,
        C.ENV_ALLOWED_NODES: nc,
        C.ENV_RUN_ID: run_id or "",
        C.ENV_ENGINE_LOG_DIR: el_s,
        C.ENV_CLIENT_RAW_DIR: cr_s,
        C.ENV_DISABLE_CLIENT_WARMUP: "1" if disable_client_warmup else "0",
    }
    assert tuple(env) == C.ALL_ENV_VARS
    return env


def _default_task_objective(
    stage: str,
    role: str,
    task_id: str,
    s2_mode: str | None = None,
    round_intent: str | None = None,
) -> str:
    tid_l = task_id.lower()
    if role == C.ROLE_PROFILER:
        if stage == C.S1_PREPARE:
            return (
                "Probe assigned cluster hardware topology and replay workload traces to deliver "
                "cluster_model_recon.json (with non-empty 'nodes') and workload_replay.json."
            )
        return (
            f"Execute cluster profiling task `{task_id}` in `{stage}` and record structured "
            "measurements and counter-evidence in worker_result.json."
        )
    if role == C.ROLE_ARCHITECT:
        if stage == C.S1_PREPARE and "escalation" in tid_l:
            return (
                "Review S1 Y0 failure evidence and decide in y0_escalation_decision.json whether "
                "to transition to Y0_NOT_RUNNABLE bringup or report an unrecoverable error."
            )
        if stage == C.S1_PREPARE:
            return (
                "Synthesize hardware recon and workload replay into s1_architecture.md and "
                "initialize shelved_hypotheses.json."
            )
        if "review" in tid_l:
            return (
                f"Review verified S2 wave outcomes for `{task_id}`, select APPROVED_FOR_S3 tasks "
                "in wave_manifest.json, and update shelved_hypotheses.json."
            )
        mode_s = s2_mode or C.S2_MODE_DEV_OPT
        intent_s = round_intent or C.INTENT_PERF_OPT
        return (
            f"Plan the `{mode_s}` wave (`{intent_s}`) in wave_manifest.json based on latest "
            "ledger history, sizing state, and prior evidence."
        )
    if role == C.ROLE_SIZING:
        if stage == C.S1_PREPARE:
            return (
                "Initialize the analytical sizing model in sizing_model_state.json "
                "from contract, S1 recon, and workload replay without waiting for Y0."
            )
        if stage == C.S2_OPTIMIZE:
            return (
                "Update sizing_model_state.json online from ledger baseline/history, "
                "verified S2 module benchmark points, and prior calibration residuals."
            )
        if stage == C.S3_INTEGRATE:
            return (
                "Recommend target operating point C* and narrow_sweep_grid in "
                "sizing_recommendation.json for S3 ABBA/Sweep selection."
            )
        return f"Update analytical sizing deliverables for `{task_id}` in `{stage}`."
    if role == C.ROLE_E2E:
        if stage == C.S1_PREPARE and ("boot_fix" in tid_l or "y0_fix" in tid_l):
            return (
                f"Repair S1 baseline issues for `{task_id}` to deliver valid y0_bundle scripts, "
                "handoff_manifest.json, accuracy_subset_lock.json, and accuracy/frozen_base.jsonl "
                "(or confirm NOT_RUNNABLE)."
            )
        if stage == C.S1_PREPARE:
            return (
                "Probe baseline engine startup, lock accuracy_subset_lock.json, and deliver "
                "y0_bundle plus accuracy/frozen_base.jsonl when runnable."
            )
        if stage == C.S3_INTEGRATE:
            if "merge" in tid_l:
                return (
                    "Merge approved S2 tasks into a single commit_c, verify activation and full "
                    "accuracy, and deliver s3_bundle scripts and handoff_manifest.json."
                )
            if "abba" in tid_l:
                return (
                    "Run ABBA verification at recommended C* and write abba_verdict.json plus "
                    "updated handoff_manifest.json."
                )
            if "sweep" in tid_l:
                return (
                    "Run narrow concurrency sweep around C* and record all probed points in "
                    "abba_verdict.json and handoff_manifest.json."
                )
        return f"Execute end-to-end task `{task_id}` in `{stage}` and deliver required outputs."
    if role == C.ROLE_WORKER:
        mode_s = s2_mode or C.S2_MODE_DEV_OPT
        return (
            f"Implement and benchmark `{task_id}` (`{mode_s}`) in your isolated worktree, verify "
            "activation and accuracy gates, and deliver worker_result.json and launch_delta.json."
        )
    if role == C.ROLE_AUDITOR:
        return (
            f"Independently audit all run artifacts for `{task_id}` with zero prior memory and "
            "sign audit_receipt.json via `python3 -m rsi audit-sign` using the one-time token."
        )
    if role == C.ROLE_IO_SCRIBE:
        return (
            f"Distill raw logs and prior artifacts for `{task_id}` in `{stage}` into a concise "
            "markdown brief preserving exact errors, metrics, and file paths."
        )
    return f"Execute `{role}` task `{task_id}` in stage `{stage}` and deliver all required outputs."


def build_dispatch_envelope(
    case_dir: Path,
    *,
    task_id: str,
    role: str,
    tier: Literal["heavy", "medium", "light"],
    stage: str,
    s2_mode: str | None,
    round_intent: str | None,
    input_paths: list[str],
    kb_nav: dict[str, Any],
    tool_docs: list[str],
    output_paths: list[str],
    verify_cmd: str | None = None,
    inline_context: str | None = None,
    task_objective: str | None = None,
    repo_root: Path | None = None,
    worktree: Path | None = None,
    allowed_nodes: Sequence[str] = (),
    run_id: str = "",
    engine_log_dir: Path | None = None,
    client_raw_dir: Path | None = None,
    disable_client_warmup: bool = False,
) -> Path:
    """Generate the standard zero-blind-search dispatch envelope with a 7-element first screen."""
    _validate_rt(role, tier)
    _validate_task_id(task_id)
    if role != C.ROLE_ARCHITECT:
        for cand in (*input_paths, *output_paths, *tool_docs):
            if "architect_notes.md" in str(cand).replace("\\", "/").lower():
                msg = f"Role {role!r} is forbidden from receiving architect_notes.md path: {cand}"
                raise C.GateError(
                    C.G07_ARCH_NOTE_ISOLATION, msg, data={"role": role, "path": str(cand)}
                )
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    rsi_env = build_agent_env(
        case_id=cdir.name,
        role=role,
        tier=tier,
        task_id=task_id,
        worktree=worktree,
        allowed_nodes=allowed_nodes,
        run_id=run_id,
        engine_log_dir=engine_log_dir,
        client_raw_dir=client_raw_dir,
        disable_client_warmup=disable_client_warmup,
    )
    zm = "ZERO_MEMORY (resume forbidden; resume_id=None)"
    mp = zm if role in C.ZERO_MEMORY_ROLES else "SCOPED_MEMORY (single-case / single-task bounded)"
    nc = "NO_CLUSTER_ACCESS (RSI_ALLOWED_NODES empty)"
    cp = (
        nc
        if role in C.NO_CLUSTER_ROLES
        else f"EXCLUSIVE_NODE_LEASE ({rsi_env[C.ENV_ALLOWED_NODES] or '<none>'})"
    )
    ic_blk = ""
    if inline_context:
        enc = inline_context.encode("utf-8")
        if len(enc) > C.INLINE_CONTEXT_MAX_BYTES:
            body = enc[: C.INLINE_CONTEXT_MAX_BYTES].decode("utf-8", errors="ignore")
            body += "\n\n[TRUNCATED: exceeded 16KB inline budget; see referenced files]"
        else:
            body = inline_context
        ic_blk = f"### 3.1 Inline Context Summary\n\n{body}\n\n"
    kbl = [f"- Principles: `{kb_nav['principles_path']}`"] if kb_nav.get("principles_path") else []
    kbl.extend(f"- Topic Tree: `{tf}`" for tf in (kb_nav.get("topic_files") or ()))
    if eids := (kb_nav.get("entry_ids") or ()):
        kbl.append("- Relevant Entry IDs: " + ", ".join(f"`{e}`" for e in eids))
        kbl.extend(f"  - Query: `python3 -m rsi kb show {e}`" for e in eids)
    kbl.extend(f"- Query: `{q}`" for q in (kb_nav.get("queries") or ()))
    def_v = "- Ensure all required output files exist and conform to canonical JSON schema."
    vl = f"- Run verification command: `{verify_cmd}`" if verify_cmd else def_v
    env_md = "\n".join(f"- `{k}`: `{rsi_env[k]}`" for k in C.ALL_ENV_VARS)
    ins_md = "\n".join([f"- `{p}`" for p in input_paths] or ["- _(none)_"])
    kb_md = "\n".join(kbl or ["- _(use `python3 -m rsi kb find` if needed)_"])
    docs_md = "\n".join([f"- `{d}`" for d in tool_docs] or ["- _(none)_"])
    outs_md = "\n".join([f"- `{o}`" for o in output_paths] or ["- _(none specified)_"])
    schemas_md = _format_deliverable_schemas(output_paths) or (
        "- _(no fixed JSON schema for listed outputs; inspect via CLI `--schema` if needed)_"
    )
    hb = rroot / "rsi/handbook" / f"{role}.md"
    obj = (
        task_objective.strip()
        if isinstance(task_objective, str) and task_objective.strip()
        else _default_task_objective(stage, role, task_id, s2_mode, round_intent)
    )
    st_ln = (
        f"- `stage`: `{stage}` | `s2_mode`: `{s2_mode or 'null'}` "
        f"| `round_intent`: `{round_intent or 'null'}`"
    )
    secs = [
        f"# RSI Dispatch Envelope: `{task_id}`",
        (
            "## 1. Mission Brief (First-Screen Summary)\n\n"
            "### Who You Are (Role & Tier)\n"
            f"- Role: `{role}` | Tier: `{tier}` | Task ID: `{task_id}`\n"
            f"- Role Handbook (sole authoritative guide — read before acting): `{hb}`\n\n"
            "### Current Stage & Mode\n"
            f"{st_ln}\n\n"
            "### Concrete Task Objective\n"
            f"- {obj}\n\n"
            "### Required Input Files\n"
            f"{ins_md}\n\n"
            "### What to Deliver & Exact Output Paths\n"
            f"{outs_md}\n\n"
            "### Required Deliverable JSON Schemas\n"
            f"{schemas_md}"
        ),
        (
            f"## 2. Runtime Environment, Isolation & Hard Boundaries\n\n{env_md}\n"
            f"- Memory Policy: {mp}\n- Cluster Policy: {cp}\n{_H_BOUND}"
        ),
        (
            "## 3. Inline Context, Knowledge Base & Tool Documentation\n\n"
            f"{ic_blk}"
            f"### 3.2 Knowledge Base Navigation\n{kb_md}\n\n"
            f"### 3.3 Tool Documentation\n{docs_md}"
        ),
        (
            "## 4. Completion Criteria, Self-Check & Abnormal Exit Protocol\n\n"
            f"### 4.1 Completion Criteria & Self-Check\n{vl}\n{_S_HINT}\n\n"
            f"### 4.2 Abnormal Exit Guidance\n{_A_EXIT}\n"
        ),
    ]
    p = cdir / "dispatches" / f"{task_id}_prompt.md"
    return state_store._atomic_write_bytes(p, "\n\n".join(secs).encode("utf-8"))


def _coerce_result(
    raw: C.SessionResult | dict[str, Any], *, default_sid: str, elapsed_s: float
) -> C.SessionResult:
    if isinstance(raw, C.SessionResult):
        if raw.duration_s == 0.0 and elapsed_s > 0.0:
            raw.duration_s = elapsed_s
        raw.session_id = raw.session_id or default_sid
        return raw
    if not isinstance(raw, dict):
        raise TypeError(f"Unsupported backend_runner return type: {type(raw).__name__}")
    ec = int(raw.get("exit_code", 0))
    if "tool_calls_count" in raw:
        tc = int(raw["tool_calls_count"])
    else:
        tc = len(raw["tool_calls"]) if isinstance(raw.get("tool_calls"), list) else 0
    sr, err = raw.get("status"), raw.get("error")
    st: Any = sr if sr in _VALID_ST else ("COMPLETED" if ec == 0 else "FAILED")
    sid = str(raw.get("session_id") or default_sid)
    ar, dur = bool(raw.get("artifacts_ready", False)), float(raw.get("duration_s", elapsed_s))
    return C.SessionResult(sid, st, ec, tc, ar, str(err) if err is not None else None, dur)


def _resolve_cli(cli: str | None = None) -> str:
    raw = (cli if cli is not None else os.environ.get("RSI_AGENT_CLI", "devin")).strip() or "devin"
    if found := shutil.which(raw):
        return found
    if (p := Path(raw).expanduser()).is_file() and os.access(p, os.X_OK):
        return str(p)
    if raw == "devin":
        for cand in _DEVIN_BINS:
            if cand.is_file() and os.access(cand, os.X_OK):
                return str(cand)
    return raw


def _resolve_model(tier: str) -> str | None:
    cl = tier.strip()
    if not cl or any(ch in cl for ch in ("/", "\\", "..")):
        return None
    if ev := (os.environ.get(f"RSI_MODEL_{cl.upper()}") or "").strip():
        return ev
    cfg = Path.home() / ".config/devin/agents" / f"{cl.lower()}.md"
    try:
        lns = cfg.read_text("utf-8").lstrip("\ufeff").splitlines() if cfg.is_file() else []
    except OSError:
        return None
    if not lns or lns[0].strip() != "---":
        return None
    for ln in lns[1:]:
        if ln.strip() in ("---", "..."):
            break
        if m := re.match(r"^\s*model\s*:\s*(.*)$", ln):
            v = m.group(1).strip()
            quoted = len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"')
            v = v[1:-1].strip() if quoted else re.split(r"\s+#", v, maxsplit=1)[0].strip()
            return v if v and v.lower() not in ("null", "~") else None
    return None


def _write_hook_cfg(case_dir: Path, task_id: str, repo_root: Path) -> Path:
    """Write PreToolUse guard config into out-of-worktree `case_dir/dispatches/` (never wt_*)."""
    cfg = case_dir / "dispatches" / f"{_validate_task_id(task_id)}_devin_config.json"
    if cfg.parent.is_symlink() or cfg.is_symlink():
        msg = f"Refusing to write PreToolUse hook config through symlink: {cfg}"
        raise C.GateError(C.G04_PATH_BOUNDS_OR_SYMLINK, msg)
    pkg = _repo_root_default().resolve()
    pp = [str(repo_root)] if (repo_root / "rsi").is_dir() else []
    if str(pkg) not in pp:
        pp.append(str(pkg))
    pyp, exe = shlex.quote(os.pathsep.join(pp)), shlex.quote(sys.executable)
    cmd = f"PYTHONPATH={pyp} {exe} -m rsi.hooks_guard --repo-root {shlex.quote(str(repo_root))}"
    hk = [{"matcher": ".*", "hooks": [{"type": "command", "command": cmd}]}]
    return state_store.atomic_write_json(cfg, {"version": 1, "hooks": {"PreToolUse": hk}}, indent=2)


def _merge_followup_prompt(
    case_dir: Path, task_id: str, attempt: int, envelope_path: Path | None, followup_prompt: str
) -> Path:
    """Merge original envelope with follow-up prompt when starting a fresh session (no resume_id)."""
    orig = envelope_path.read_text("utf-8") if (envelope_path and envelope_path.is_file()) else ""
    if orig.strip():
        merged = f"{orig.rstrip()}\n\n---\n\n## Follow-Up Retry (Attempt {attempt})\n\n{followup_prompt}\n"
    else:
        merged = f"{followup_prompt}\n"
    target = case_dir / "dispatches" / f"{_validate_task_id(task_id)}_followup_{attempt}.md"
    return state_store._atomic_write_bytes(target, merged.encode("utf-8"))


def _count_current_turn_atif_tools(steps: list[Any]) -> int:
    """Count ATIF-v1.7 tool calls executed after the last user turn (or all steps if none)."""
    last_user_idx: int | None = None
    for idx in range(len(steps) - 1, -1, -1):
        step = steps[idx]
        if isinstance(step, dict) and step.get("source") == "user":
            last_user_idx = idx
            break
    turn_steps = steps[last_user_idx + 1 :] if last_user_idx is not None else steps
    return sum(
        len(tool_calls)
        for step in turn_steps
        if isinstance(step, dict) and isinstance(tool_calls := step.get("tool_calls"), list)
    )


async def _default_devin_backend(request: dict[str, Any]) -> C.SessionResult:
    """Production backend invoking `devin` CLI via `run_managed_proc` with out-of-worktree guard."""
    cli = _resolve_cli()
    cdir = Path(request["case_dir"]).expanduser().resolve()
    rroot, role = _infer_repo(cdir, request.get("repo_root")), str(request["role"])
    is_zero_memory = role in C.ZERO_MEMORY_ROLES
    raw_resume_id = request.get("resume_id")
    res_id = (
        None
        if is_zero_memory
        else (
            raw_resume_id.strip()
            if isinstance(raw_resume_id, str) and raw_resume_id.strip()
            else None
        )
    )
    tid = _validate_task_id(str(request.get("task_id") or "task"))
    rwt = request.get("worktree") or (request.get("env") or {}).get(C.ENV_WORKTREE) or ""
    cwd = Path(rwt).expanduser().resolve() if (rwt and role != C.ROLE_IO_SCRIBE) else cdir
    cwd.mkdir(parents=True, exist_ok=True)
    cfg = _write_hook_cfg(cdir, tid, rroot)
    cl_spec: dict[str, Any] = {}
    spec_p = cdir / "case_spec.json"
    if spec_p.is_file():
        with contextlib.suppress(OSError, json.JSONDecodeError):
            raw_sp = json.loads(spec_p.read_text("utf-8"))
            if isinstance(raw_sp, dict) and isinstance(raw_sp.get("cluster"), dict):
                cl_spec = raw_sp["cluster"]
    spec_pm = str(cl_spec.get("agent_permission_mode") or "").strip()
    permission_mode = os.environ.get("RSI_PERMISSION_MODE", "").strip() or spec_pm or "autonomous"
    trace_path = cdir / "dispatches" / f"{tid}_trace.json"
    trace_path.unlink(missing_ok=True)
    argv = [
        cli,
        "--config",
        str(cfg),
        "--permission-mode",
        permission_mode,
        "--export",
        str(trace_path),
    ]
    if (
        os.environ.get("RSI_SANDBOX", "").strip().lower() in {"1", "true"}
        or cl_spec.get("agent_sandbox") is True
    ):
        argv.append("--sandbox")
    is_internal_wt = bool(
        rwt and cwd != cdir and cwd.is_relative_to(cdir) and cwd.name.startswith("wt_")
    )
    trust_mode = os.environ.get("RSI_RESPECT_WORKSPACE_TRUST", "").strip() or (
        "false" if (cl_spec.get("respect_workspace_trust") is False or is_internal_wt) else ""
    )
    if trust_mode:
        argv.extend(["--respect-workspace-trust", trust_mode])
    if res_id:
        argv.extend(["-r", res_id])
    elif mod := _resolve_model(str(request["tier"])):
        argv.extend(["--model", mod])

    env_path = Path(request["envelope_path"]) if request.get("envelope_path") else None
    if fu := request.get("followup_prompt"):
        if res_id:
            argv.extend(["-p", str(fu)])
        else:
            attempt = int(request.get("followup_attempt") or 1)
            merged_path = _merge_followup_prompt(cdir, tid, attempt, env_path, str(fu))
            argv.extend(["--prompt-file", str(merged_path), "-p"])
    else:
        argv.extend(["--prompt-file", str(Path(request["envelope_path"])), "-p"])

    penv = {**os.environ, **request["env"]}
    pye = [p for p in penv.get("PYTHONPATH", "").split(os.pathsep) if p]
    for rt in (_repo_root_default().resolve(), rroot):
        if (rt / "rsi").is_dir() and str(rt) not in pye:
            pye.insert(0, str(rt))
    if pye:
        penv["PYTHONPATH"] = os.pathsep.join(pye)

    stdout_log = cdir / "dispatches" / f"{tid}_agent.stdout.log"
    stderr_log = cdir / "dispatches" / f"{tid}_agent.stderr.log"
    timeout_val = float(os.environ.get("RSI_AGENT_TIMEOUT_S", "7200"))
    timeout_s = timeout_val if timeout_val > 0 else None

    t0 = time.monotonic()
    try:
        ec, timed_out = await C.run_managed_proc(
            argv,
            cwd=cwd,
            env=penv,
            stdout_path=stdout_log,
            stderr_path=stderr_log,
            timeout_s=timeout_s,
        )
    except FileNotFoundError as exc:
        dt = time.monotonic() - t0
        return C.SessionResult(
            res_id or "", "FAILED", 127, 0, False, f"Agent CLI not found: {exc}", dt
        )
    except (OSError, ValueError, RuntimeError) as exc:
        dt = time.monotonic() - t0
        return C.SessionResult(res_id or "", "FAILED", 1, 0, False, str(exc), dt)

    dt = time.monotonic() - t0
    ot = stdout_log.read_text("utf-8", errors="replace").strip() if stdout_log.is_file() else ""
    et = stderr_log.read_text("utf-8", errors="replace").strip() if stderr_log.is_file() else ""
    parsed: dict[str, Any] = {}
    for cand in (ot, ot.splitlines()[-1]) if ot else ():
        with contextlib.suppress(json.JSONDecodeError):
            if isinstance(obj := json.loads(cand), dict):
                parsed = obj
                break
    atif: dict[str, Any] = {}
    if trace_path.is_file():
        with contextlib.suppress(OSError, json.JSONDecodeError):
            if isinstance(td := json.loads(trace_path.read_text("utf-8")), dict):
                atif = td

    rsid = parsed.get("session_id") or atif.get("session_id")
    sid = (
        ""
        if is_zero_memory
        else ((rsid.strip() if isinstance(rsid, str) and rsid.strip() else "") or (res_id or ""))
    )

    if timed_out:
        err = parsed.get("error") or et or f"Agent process timed out after {timeout_s}s"
        return C.SessionResult(sid, "FAILED", ec if ec != 0 else 124, 0, False, str(err), dt)

    outs = request.get("output_paths") or ()
    bases = (cdir, cwd, rroot)
    if "artifacts_ready" in parsed:
        ready = bool(parsed["artifacts_ready"])
    elif outs:
        ready = all(
            p.exists() if (p := Path(r)).is_absolute() else any((b / p).exists() for b in bases)
            for r in outs
        )
    else:
        ready = ec == 0 and bool(ot)
    if "tool_calls_count" in parsed:
        tc = int(parsed["tool_calls_count"])
    elif isinstance(parsed.get("tool_calls"), list):
        tc = len(parsed["tool_calls"])
    elif isinstance(steps := atif.get("steps"), list):
        tc = _count_current_turn_atif_tools(steps)
    else:
        tc = 1 if ec == 0 and ready else 0
    err = parsed.get("error") or (et if ec != 0 else None)
    st: Literal["COMPLETED", "FAILED"] = "COMPLETED" if ec == 0 else "FAILED"
    return C.SessionResult(sid, st, ec, tc, ready, str(err) if err else None, dt)


def _is_incomplete_turn_exit(res: C.SessionResult) -> bool:
    return (not res.artifacts_ready) and (
        (res.exit_code == 0 and res.tool_calls_count == 0)
        or "ended its turn without a response" in (res.error or "").lower()
    )


async def handle_empty_tool_exit(
    session_ctx: dict[str, Any],
    response: dict[str, Any] | C.SessionResult,
    *,
    max_followups: int = 2,
    backend_runner: BackendRunner | None = None,
    is_done_fn: Callable[[], Awaitable[bool] | bool] | None = None,
) -> C.SessionResult:
    """Auto-resume (`-r`) or re-dispatch with merged envelope on incomplete/empty-tool exits."""
    runner = backend_runner or session_ctx.get("backend_runner") or _default_devin_backend
    done_ck = is_done_fn or session_ctx.get("is_done_fn")
    is_zero_memory = session_ctx.get("role") in C.ZERO_MEMORY_ROLES
    def_sid = "" if runner is _default_devin_backend else f"sess-{uuid.uuid4().hex[:8]}"
    init = _coerce_result(
        response,
        default_sid="" if is_zero_memory else str(session_ctx.get("session_id") or def_sid),
        elapsed_s=0.0,
    )
    sid = "" if is_zero_memory else init.session_id
    dur = init.duration_s
    outs: Sequence[str] = session_ctx.get("output_paths") or ()
    vcmd: str | None = session_ctx.get("verify_cmd")
    base_ks = ("case_dir", "repo_root", "worktree", "envelope_path")
    env_p = Path(session_ctx["envelope_path"]) if session_ctx.get("envelope_path") else None
    orig_env = env_p.read_text("utf-8") if (env_p and env_p.is_file()) else ""
    for att in range(1, max_followups + 1):
        miss = ", ".join(outs) if outs else "<required deliverables>"
        hint = f" Then run: `{vcmd}`." if vcmd else ""
        pr = (
            f"Your previous turn ended before producing required outputs ({miss}). "
            f"Continue now and use tools to create and verify the required artifacts.{hint}"
        )
        next_resume_id = None if is_zero_memory else (sid or None)
        prompt_text = (
            pr
            if next_resume_id or not orig_env.strip()
            else f"{orig_env.rstrip()}\n\n---\n\n## Follow-Up Retry (Attempt {att})\n\n{pr}\n"
        )
        req: dict[str, Any] = {k: session_ctx.get(k) for k in base_ks}
        req |= {k: session_ctx.get(k, "") for k in ("case_id", "role", "tier", "task_id")}
        req |= {
            "prompt_text": prompt_text,
            "resume_id": next_resume_id,
            "output_paths": list(outs),
            "env": dict(session_ctx.get("env") or {}),
            "followup_prompt": pr,
            "followup_attempt": att,
        }
        t0 = time.monotonic()
        res = _coerce_result(
            await _maybe_await(runner(req)), default_sid=sid, elapsed_s=time.monotonic() - t0
        )
        sid = "" if is_zero_memory else res.session_id
        dur += res.duration_s
        res.artifacts_ready = (
            bool(await _maybe_await(done_ck()))
            if done_ck is not None
            else bool(res.artifacts_ready)
        )
        if _is_incomplete_turn_exit(res):
            continue
        if res.exit_code != 0:
            msg = res.error or f"Follow-up attempt {att} exited with {res.exit_code}"
            return C.SessionResult(
                sid, "FAILED", res.exit_code, res.tool_calls_count, res.artifacts_ready, msg, dur
            )
        if res.artifacts_ready:
            return C.SessionResult(sid, "COMPLETED", 0, res.tool_calls_count, True, None, dur)
        if res.tool_calls_count > 0:
            msg = "Agent invoked tools on follow-up but required artifacts remain missing"
            return C.SessionResult(sid, "FAILED", 0, res.tool_calls_count, False, msg, dur)
    msg = f"Agent exited without completing required outputs across {max_followups} follow-up attempts"
    return C.SessionResult(sid, "EMPTY_EXIT_EXHAUSTED", 0, 0, False, msg, dur)


async def invoke_agent(
    *,
    case_dir: Path,
    role: str,
    tier: Literal["heavy", "medium", "light"],
    task_id: str,
    envelope_path: Path,
    resume_id: str | None = None,
    worktree: Path | None = None,
    allowed_nodes: Sequence[str] = (),
    run_id: str = "",
    engine_log_dir: Path | None = None,
    client_raw_dir: Path | None = None,
    disable_client_warmup: bool = False,
    is_done_fn: Callable[[], Awaitable[bool] | bool] | None = None,
    backend_runner: BackendRunner | None = None,
    max_followups: int = 2,
    output_paths: Sequence[str] = (),
    verify_cmd: str | None = None,
    resume_scope_matches: bool = True,
    allow_same_task_followup: bool = False,
    repo_root: Path | None = None,
) -> C.SessionResult:
    """Invoke a specialized RSI agent with strict memory isolation and 10 RSI_* env vars."""
    _validate_rt(role, tier)
    _validate_task_id(task_id)
    if (
        role in C.ZERO_MEMORY_ROLES
        and resume_id
        and not (allow_same_task_followup and role != C.ROLE_AUDITOR)
    ):
        msg = f"Zero-memory role '{role}' forbids resume_id (got {resume_id!r})"
        raise C.GateError(C.G07_ARCH_NOTE_ISOLATION, msg, data={"role": role, "task_id": task_id})
    no_res = role in (C.ROLE_WORKER, C.ROLE_E2E) and not resume_scope_matches
    eres = None if no_res else (resume_id or None)
    cdir, rroot = Path(case_dir).resolve(), _infer_repo(Path(case_dir), repo_root)
    wt = (
        Path(worktree).expanduser().resolve()
        if (worktree is not None and role != C.ROLE_IO_SCRIBE)
        else None
    )
    rsi_env = build_agent_env(
        case_id=cdir.name,
        role=role,
        tier=tier,
        task_id=task_id,
        worktree=wt,
        allowed_nodes=allowed_nodes,
        run_id=run_id,
        engine_log_dir=engine_log_dir,
        client_raw_dir=client_raw_dir,
        disable_client_warmup=disable_client_warmup,
    )
    env_p, runner = Path(envelope_path).resolve(), backend_runner or _default_devin_backend
    f_sid = f"{role}-{task_id}-{uuid.uuid4().hex[:8]}"
    dsid = (eres or "") if runner is _default_devin_backend else (eres or f_sid)
    ptxt = env_p.read_text("utf-8") if env_p.exists() else ""
    req: dict[str, Any] = {
        "case_id": cdir.name,
        "case_dir": cdir,
        "repo_root": rroot,
        "worktree": wt,
        "role": role,
        "tier": tier,
        "task_id": task_id,
        "envelope_path": env_p,
        "prompt_text": ptxt,
        "resume_id": eres,
        "env": rsi_env,
        "output_paths": list(output_paths),
        "followup_prompt": None,
        "followup_attempt": 0,
    }
    t0 = time.monotonic()
    res = _coerce_result(
        await _maybe_await(runner(req)), default_sid=dsid, elapsed_s=time.monotonic() - t0
    )
    res.artifacts_ready = (
        bool(await _maybe_await(is_done_fn()))
        if is_done_fn is not None
        else bool(res.artifacts_ready)
    )
    if _is_incomplete_turn_exit(res):
        ctx = req | {
            "session_id": res.session_id,
            "verify_cmd": verify_cmd,
            "backend_runner": runner,
            "is_done_fn": is_done_fn,
        }
        return await handle_empty_tool_exit(
            ctx,
            res,
            max_followups=max_followups,
            backend_runner=runner,
            is_done_fn=is_done_fn,
        )
    if res.exit_code != 0 and res.status == "COMPLETED":
        res.status = "FAILED"
    return res
