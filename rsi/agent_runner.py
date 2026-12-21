"""Agent dispatch envelope builder, 10-env injection, memory isolation, and incomplete-delivery recovery."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import math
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
from rsi import hooks_guard, state_store

BackendRunner = Callable[
    [dict[str, Any]],
    C.SessionResult | dict[str, Any] | Awaitable[C.SessionResult | dict[str, Any]],
]
# Checks can return the outstanding fields instead of a bare readiness flag.
DeliveryCheck = Callable[[], bool | list[str] | Awaitable[bool | list[str]]]

_VALID_ST = ("COMPLETED", "FAILED", "EMPTY_EXIT_EXHAUSTED", "ABORTED", "TIMED_OUT")
_DEFAULT_AGENT_TIMEOUT_S = 4 * 60 * 60
_DEVIN_BINS = (
    Path("/Applications/Devin.app/Contents/Resources/app/extensions/windsurf/devin/bin/devin"),
    Path.home() / ".local/bin/devin",
)
_H_BOUND = (
    "- Hard Boundaries: No sub-agent nesting (G10); no protected state writes (G05); "
    "no private seal access (G06); no destructive cleanup (G11); never stop case."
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


def _format_deliverable_schemas(output_paths: Sequence[str], role: str) -> str:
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
        derived = schema.get("derived_fields", ())
        req_md = ", ".join(f"`{k}`" for k in required)
        lines.append(f"- **`{name}`** required fields: {req_md}")
        by_role = schema.get("required_by_role", {})
        if role in by_role:
            extra = [f"`{k}`" for k in by_role[role] if k not in required]
            lines.append(
                f"  - Additional PASS fields: {', '.join(extra)}. {schema['role_notes'][role]}"
            )
        if types:
            fields = [*by_role[role], *schema["optional_by_role"][role]] if by_role else types
            type_md = "; ".join(f"`{k}` ({types[k]})" for k in fields if k not in derived)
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
    C.validate_task_id(task_id)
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


_ARCHITECT_REQUIRED_H2 = ("Common", "Design", "Plan", "Review")
_ARCHITECT_H3_SPLIT: dict[tuple[str, str], str] = {
    ("Design", "Y0_ESCALATION"): "y0_escalation",
    ("Plan", "DEBUG_FIX"): "debug_fix",
}
_MD_HEADING_RE = re.compile(r"^(#{1,6})\s+(\S.*)$")


def parse_architect_handbook(text: str) -> dict[str, tuple[str, str]]:
    """Parse `rsi/handbook/architect.md` into task-scoped `(title, body)` sections in one pass."""
    titles: dict[str, str] = {}
    buckets: dict[str, list[str]] = {}
    seen_h2: set[str] = set()
    cur_h2: str | None = None
    cur_sec: str | None = None
    in_fence = False

    for ln in text.splitlines():
        if ln.lstrip().startswith("```"):
            in_fence = not in_fence
            if cur_sec is not None:
                buckets[cur_sec].append(ln)
            continue
        if not in_fence and (m := _MD_HEADING_RE.match(ln)):
            lvl, rest = len(m.group(1)), m.group(2).strip()
            key = rest.split(None, 1)[0]
            if lvl == 2:
                if key not in _ARCHITECT_REQUIRED_H2:
                    raise ValueError(f"architect handbook has unexpected H2 section: ## {key}")
                if key in seen_h2:
                    raise ValueError(f"Duplicate architect handbook H2 section: ## {key}")
                seen_h2.add(key)
                cur_h2, cur_sec = key, key.lower()
                titles[cur_sec] = rest
                buckets[cur_sec] = []
                continue
            if lvl == 3 and cur_h2 is not None:
                if sub := _ARCHITECT_H3_SPLIT.get((cur_h2, key)):
                    if sub in titles:
                        raise ValueError(f"Duplicate architect handbook subsection: ### {key}")
                    cur_sec = sub
                    titles[sub] = rest
                    buckets[sub] = []
                    continue
                cur_sec = cur_h2.lower()
            if cur_sec is not None:
                buckets[cur_sec].append(f"{'#' * min(6, lvl + 2)} {rest}")
                continue
        if cur_sec is not None:
            buckets[cur_sec].append(ln)

    if missing_h2 := [k for k in _ARCHITECT_REQUIRED_H2 if k not in seen_h2]:
        raise ValueError(f"architect handbook missing required H2 section(s): {missing_h2}")
    for (parent, h3_key), sub in _ARCHITECT_H3_SPLIT.items():
        if sub not in titles:
            raise ValueError(
                f"architect handbook missing required subsection: ### {h3_key} (in ## {parent})"
            )
    sections = {k: (titles[k], "\n".join(buckets[k]).strip()) for k in titles}
    for sec_key, (_, body) in sections.items():
        if not body:
            raise ValueError(f"architect handbook section {sec_key!r} must not be empty")
    return sections


def _default_task_objective(
    stage: str,
    role: str,
    task_id: str,
    s2_mode: str | None = None,
) -> str:
    if role == C.ROLE_PROFILER:
        if stage == C.S1_PREPARE:
            return (
                "Check live node health, model weights, quantization and software stack. "
                "Derive calibration needs from the model and topology. Reuse only matching "
                "measurements assigned in hardware_recon.json, probe uncovered conditions and "
                "explain remaining gaps in cluster_model_recon.json; no workload replay."
            )
        return (
            f"Execute read-only cluster profiling task `{task_id}` in `{stage}` and record "
            "structured measurements, native units, and counter-evidence in worker_result.json "
            "(never merged into S3)."
        )
    if role == C.ROLE_SIZING:
        if stage == C.S1_PREPARE:
            return (
                "Deliver workload_replay.json from the contract and accessible dataset/trace "
                "offline. Include joint workload, observed and conditional supply or their "
                "evidence gaps; do not fit performance models in S1."
            )
        if stage == C.S2_OPTIMIZE:
            return (
                "Tune sizing_model_state.json online in parallel with S2 development from "
                "verified inputs (contract, recon, workload distribution, ledger, verified module "
                "benchmarks, and prior S3 residuals) and provide optional pending_calibrations "
                "hints without blocking development or review."
            )
        if stage == C.S3_INTEGRATE:
            return (
                "Predict recommended_operating_point (concurrency_c_star, positive finite "
                "predicted_tok_s_per_unit, pool_config) and legal narrow_sweep_grid (empty list "
                "allowed) for the merged candidate in sizing_recommendation.json prior to S3 "
                "ABBA/Sweep; do not write sizing_model_state.json in S3."
            )
        return f"Update analytical sizing deliverables for `{task_id}` in `{stage}`."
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
    architect_section: Literal["design", "y0_escalation", "plan", "debug_fix", "review"]
    | None = None,
    repo_root: Path | None = None,
    worktree: Path | None = None,
    allowed_nodes: Sequence[str] = (),
    run_id: str = "",
    engine_log_dir: Path | None = None,
    client_raw_dir: Path | None = None,
    disable_client_warmup: bool = False,
) -> Path:
    """Generate the standard zero-blind-search dispatch envelope with a 7-element first screen."""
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
        else "Only operate on allowed nodes currently leased to RSI_TASK_ID in node_leases.json."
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
        kbl.extend(f"  - Query: `python3 -m rsi kb show {shlex.quote(e)}`" for e in eids)
    kbl.extend(f"- Query: `{q}`" for q in (kb_nav.get("queries") or ()))
    schema_hint = "" if architect_section == "design" else _S_HINT
    def_v = "- Ensure all required output files exist and conform to canonical JSON schema."
    vl = f"- Run verification command: `{verify_cmd}`" if verify_cmd else def_v
    env_md = "\n".join(f"- `{k}`: `{rsi_env[k]}`" for k in C.ALL_ENV_VARS)
    incidents = "kb/data/topics/e2e.incidents.json"
    if role == C.ROLE_E2E:
        source = rroot if (rroot / incidents).is_file() else _repo_root_default()
        input_paths = [str(source / incidents), *input_paths]
    elif role in (C.ROLE_WORKER, C.ROLE_PROFILER) and (rroot / incidents).is_file():
        kbl.append(f"- Delivery, startup and cleanup issues (by symptom): `{rroot / incidents}`")
    ins_md = "\n".join([f"- `{p}`" for p in input_paths] or ["- _(none)_"])
    kb_md = "\n".join(kbl or ["- _(use `python3 -m rsi kb find` if needed)_"])
    docs_md = "\n".join([f"- `{d}`" for d in tool_docs] or ["- _(none)_"])
    outs_md = "\n".join([f"- `{o}`" for o in output_paths] or ["- _(none specified)_"])
    schemas_md = _format_deliverable_schemas(output_paths, role) or (
        "- _(no fixed JSON schema for listed outputs; inspect via CLI `--schema` if needed)_"
    )
    hb = rroot / "rsi/handbook" / f"{role}.md"
    if not hb.is_file():
        hb = _repo_root_default() / "rsi/handbook" / hb.name
    if role == C.ROLE_ARCHITECT:
        sections = parse_architect_handbook(hb.read_text(encoding="utf-8"))
        common_t, common_b = sections.pop("common")
        if architect_section not in sections:
            raise ValueError(
                f"Architect dispatch requires a task section, got {architect_section!r}"
            )
        hb_line = f"- Role Handbook Source (use only the injected sections for this task): `{hb}`"
        task_t, task_b = sections[architect_section]
        task_objective = task_t
        guidance_blk = (
            "### Active Role Guidance (Injected from Handbook)\n\n"
            f"#### {common_t}\n\n{common_b}\n\n"
            f"#### {task_t}\n\n{task_b}\n\n"
        )
    else:
        hb_line = f"- Role Handbook (sole authoritative guide — read before acting): `{hb}`"
        guidance_blk = ""
    obj = (task_objective or "").strip() or _default_task_objective(stage, role, task_id, s2_mode)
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
            f"{hb_line}\n\n"
            "### Current Stage & Mode\n"
            f"{st_ln}\n\n"
            "### Concrete Task Objective\n"
            f"- {obj}\n\n"
            f"{guidance_blk}"
            "### Required Input Files\n"
            f"{ins_md}\n\n"
            "### What to Deliver & Exact Output Paths\n"
            f"{outs_md}\n\n"
            "### Required Deliverable JSON Schemas\n"
            f"{schemas_md}"
        ),
        (
            f"## 2. Runtime Environment, Isolation & Hard Boundaries\n\n{env_md}\n"
            "- Non-interactive CLI: use exact assigned paths for file tools. No approval prompts. "
            "Use `exec` only within your role and assigned paths; do not change permissions.\n"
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
            f"### 4.1 Completion Criteria & Self-Check\n{vl}\n{schema_hint}\n\n"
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


def devin_permission_mode() -> str:
    """Select Bypass for trusted RSI runs unless the operator specifies another mode."""
    return os.environ.get("RSI_PERMISSION_MODE", "").strip() or "dangerous"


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


def _write_hook_cfg(
    case_dir: Path, repo_root: Path, request: dict[str, Any], *, autonomous: bool
) -> Path:
    """Write PreToolUse guard config into out-of-worktree `case_dir/dispatches/` (never wt_*)."""
    task_id = C.validate_task_id(request["task_id"])
    cfg = case_dir / "dispatches" / f"{task_id}_devin_config.json"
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
    # File tools run outside the exec sandbox. Grant literal task outputs only;
    # the hook rechecks ownership and freezes at the time of every write.
    event = request | {"case_dir": case_dir, "repo_root": repo_root, "tool_name": "write"}
    allow = []
    for raw in request.get("output_paths", ()) if autonomous else ():
        path = case_dir / raw
        if case_dir not in path.parents or path.resolve() != path or path.is_dir():
            continue
        if not re.fullmatch(r"[\w ./-]+", str(path)):
            continue
        if hooks_guard.check_pre_tool_use(event | {"tool_args": {"file_path": str(path)}}).allowed:
            allow.append(f"Write({path})")
    doc = {"version": 1, "hooks": {"PreToolUse": hk}, "permissions": {"allow": allow}}
    return state_store.atomic_write_json(cfg, doc)


def _merge_followup_prompt(
    case_dir: Path, task_id: str, attempt: int, envelope_path: Path | None, followup_prompt: str
) -> Path:
    """Merge original envelope with follow-up prompt when starting a fresh session (no resume_id)."""
    orig = envelope_path.read_text("utf-8") if (envelope_path and envelope_path.is_file()) else ""
    if orig.strip():
        merged = f"{orig.rstrip()}\n\n---\n\n## Follow-Up Retry (Attempt {attempt})\n\n{followup_prompt}\n"
    else:
        merged = f"{followup_prompt}\n"
    target = case_dir / "dispatches" / f"{C.validate_task_id(task_id)}_followup_{attempt}.md"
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


def _read_trace(path: Path) -> dict[str, Any]:
    with contextlib.suppress(OSError, ValueError):
        if isinstance(data := json.loads(path.read_text("utf-8")), dict):
            return data
    return {}


def trace_session_metrics(case_dir: Path, task_id: str, session_id: str) -> dict[str, Any]:
    """ATIF totals sum repeated prompts. Only the last inference describes current input."""
    result = {"permission_mode": None, "model_uid": None, "context_tokens": None}
    try:
        path = case_dir / "dispatches" / f"{C.validate_task_id(task_id)}_trace.json"
    except ValueError:
        return result
    if path.is_symlink() or path.parent.is_symlink():
        return result
    trace = _read_trace(path)
    if session_id and trace.get("session_id") and trace["session_id"] != session_id:
        return result
    agent = trace.get("agent")
    if (
        isinstance(agent, dict)
        and isinstance(extra := agent.get("extra"), dict)
        and isinstance(mode := extra.get("permission_mode"), str)
    ):
        result["permission_mode"] = mode
    steps = trace.get("steps")
    for step in reversed(steps if isinstance(steps, list) else []):
        if not isinstance(step, dict):
            continue
        if step.get("source") == "user":
            break  # A resumed turn can still contain all the preceding turn's steps.
        if step.get("source") != "agent" or not isinstance(metrics := step.get("metrics"), dict):
            continue
        count = metrics.get("prompt_tokens")
        if type(count) is int and count > 0:
            extra = step.get("extra")
            uid = (extra.get("generation_model") if isinstance(extra, dict) else None) or step.get(
                "model_name"
            )
            result.update(context_tokens=count, model_uid=uid if isinstance(uid, str) else None)
            break
    return result


def has_output(path: Path) -> bool:
    return not path.is_symlink() and path.is_file() and path.stat().st_size > 0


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
    tid = C.validate_task_id(str(request.get("task_id") or "task"))
    rwt = request.get("worktree") or (request.get("env") or {}).get(C.ENV_WORKTREE) or ""
    cwd = Path(rwt).expanduser().resolve() if (rwt and role != C.ROLE_IO_SCRIBE) else cdir
    cwd.mkdir(parents=True, exist_ok=True)
    permission_mode = devin_permission_mode()
    autonomous = permission_mode == "autonomous"
    cfg = _write_hook_cfg(cdir, rroot, request, autonomous=autonomous)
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
    if autonomous:
        argv.append("--sandbox")
    if trust_mode := os.environ.get("RSI_RESPECT_WORKSPACE_TRUST", "").strip():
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
    # Ambient CLI flags must not change the mode selected by the dispatcher.
    penv.pop("DEVIN_SANDBOX", None)
    penv.pop("DEVIN_PERMISSION_MODE", None)
    pye = [p for p in penv.get("PYTHONPATH", "").split(os.pathsep) if p]
    for rt in (_repo_root_default().resolve(), rroot):
        if (rt / "rsi").is_dir() and str(rt) not in pye:
            pye.insert(0, str(rt))
    if pye:
        penv["PYTHONPATH"] = os.pathsep.join(pye)

    stdout_log = cdir / "dispatches" / f"{tid}_agent.stdout.log"
    stderr_log = cdir / "dispatches" / f"{tid}_agent.stderr.log"

    t0 = time.monotonic()
    try:
        ec, _ = await C.run_managed_proc(
            argv,
            cwd=cwd,
            env=penv,
            stdout_path=stdout_log,
            stderr_path=stderr_log,
            pass_fds=request.get("pass_fds", ()),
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
    if res_id and ec != 0 and "No session found matching" in et:
        return await _default_devin_backend({**request, "resume_id": None})
    parsed: dict[str, Any] = {}
    for cand in (ot, ot.splitlines()[-1]) if ot else ():
        with contextlib.suppress(json.JSONDecodeError):
            if isinstance(obj := json.loads(cand), dict):
                parsed = obj
                break
    atif = _read_trace(trace_path)
    rsid = parsed.get("session_id") or atif.get("session_id")
    sid = (
        ""
        if is_zero_memory
        else ((rsid.strip() if isinstance(rsid, str) and rsid.strip() else "") or (res_id or ""))
    )

    outs = request.get("output_paths") or ()
    bases = (cdir, cwd, rroot)
    if outs:
        ready = all(any(has_output(base / r) for base in bases) for r in outs)
    else:
        ready = bool(parsed.get("artifacts_ready", ec == 0 and bool(ot)))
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


async def _run_turns(
    req: dict[str, Any],
    runner: BackendRunner,
    default_sid: str,
    is_done_fn: DeliveryCheck | None,
    verify_cmd: str | None,
    max_followups: int,
    lease_after: asyncio.Future[Any] | None,
) -> C.SessionResult:
    """Judge every turn by its delivery. Tool usage is telemetry, not completion."""
    original = req["prompt_text"]
    zero_memory = req["role"] in C.ZERO_MEMORY_ROLES
    duration, calls = 0.0, 0
    while True:
        if reason := state_store.stop_reason(req["case_dir"]):
            raise C.GateError(C.G03_CASE_STOPPED_BY_USER, reason)
        t0 = time.monotonic()
        res = _coerce_result(
            await _maybe_await(runner(req)),
            default_sid=default_sid,
            elapsed_s=time.monotonic() - t0,
        )
        duration += res.duration_s
        calls += res.tool_calls_count
        res.duration_s, res.tool_calls_count = duration, calls
        if res.exit_code and res.status == "COMPLETED":
            res.status = "FAILED"
        if res.status != "COMPLETED" and not (
            res.status == "FAILED"
            and "ended its turn without a response" in (res.error or "").lower()
        ):
            return res
        missing = []
        if is_done_fn is not None:
            check = await _maybe_await(is_done_fn())
            if isinstance(check, list):
                missing = check
                check = not missing
            res.artifacts_ready = check
        if res.artifacts_ready:
            return res

        attempt = req["followup_attempt"] + 1
        outputs = ", ".join(req["output_paths"]) or "required deliverables"
        if missing:
            outputs += ": " + "; ".join(missing)
        if attempt > max_followups:
            res.status = "EMPTY_EXIT_EXHAUSTED"
            res.error = f"Incomplete delivery after {attempt - 1} follow-ups: {outputs}"
            return res
        if lease_after is not None:
            # Don't spend follow-ups waiting for another owner or cancel its cleanup.
            await asyncio.wait((lease_after,))
            lease_after = None
        prompt = (
            f"Continue the same task. Check existing evidence and complete only missing or invalid "
            f"outputs ({outputs}). Preserve verified results and do not repeat completed measurements."
        )
        if req["role"] == C.ROLE_WORKER:
            prompt += (
                " Restore existing originals to RSI_ENGINE_LOG_DIR and RSI_CLIENT_RAW_DIR, not a"
                " temporary copy. If the experiment failed, report FAIL with counter_evidence."
            )
        if verify_cmd:
            prompt += f" Then run: `{verify_cmd}`."
        default_sid = "" if zero_memory else res.session_id
        req = req | {
            "resume_id": default_sid or None,
            "prompt_text": prompt if default_sid else f"{original}\n\n{prompt}",
            "followup_prompt": prompt,
            "followup_attempt": attempt,
        }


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
    is_done_fn: DeliveryCheck | None = None,
    backend_runner: BackendRunner | None = None,
    max_followups: int = 2,
    output_paths: Sequence[str] = (),
    verify_cmd: str | None = None,
    resume_scope_matches: bool = True,
    pass_fds: tuple[int, ...] = (),
    repo_root: Path | None = None,
    lease_after: asyncio.Future[Any] | None = None,
) -> C.SessionResult:
    """Invoke a specialized RSI agent with strict memory isolation and 10 RSI_* env vars."""
    _validate_rt(role, tier)
    C.validate_task_id(task_id)
    if role in C.ZERO_MEMORY_ROLES and resume_id:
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
        "pass_fds": pass_fds,
        "prompt_text": ptxt,
        "resume_id": eres,
        "env": rsi_env,
        "output_paths": list(output_paths),
        "followup_prompt": None,
        "followup_attempt": 0,
    }
    # Share one deadline across follow-ups. Local preparation can finish before
    # handoff; the dispatch never owns or cancels the preceding lease holder.
    budget = float(os.environ.get("RSI_AGENT_TIMEOUT_S") or _DEFAULT_AGENT_TIMEOUT_S)
    if not math.isfinite(budget):
        raise ValueError("RSI_AGENT_TIMEOUT_S must be finite")
    t0 = start = time.monotonic()
    agent = asyncio.create_task(
        _run_turns(req, runner, dsid, is_done_fn, verify_cmd, max_followups, lease_after)
    )
    try:
        while not agent.done():
            if reason := state_store.stop_reason(cdir):
                raise C.GateError(C.G03_CASE_STOPPED_BY_USER, reason)
            if lease_after is not None:
                await asyncio.wait(
                    (agent, lease_after), timeout=0.5, return_when=asyncio.FIRST_COMPLETED
                )
                start = time.monotonic()
                if lease_after.done():
                    lease_after = None
                continue
            remaining = start + budget - time.monotonic() if budget > 0 else math.inf
            if remaining <= 0:
                break
            await asyncio.wait((agent,), timeout=min(0.5, remaining))
        if agent.done():
            res = agent.result()
            res.lease_wait_s = start - t0
            return res
    finally:
        if not agent.done():
            agent.cancel()
            await asyncio.gather(agent, return_exceptions=True)

    # Cancellation has reaped the CLI process group; its final export may now exist.
    dispatches = cdir / "dispatches"
    trace_path = dispatches / f"{task_id}_trace.json"
    trace = _read_trace(trace_path)
    sid = "" if role in C.ZERO_MEMORY_ROLES else str(trace.get("session_id") or eres or "")
    tc = _count_current_turn_atif_tools(trace.get("steps") or [])
    waited = start - t0
    err = f"Agent execution timed out after {budget:g}s (lease wait {waited:.1f}s excluded)"
    # Silence is diagnostic only: device operations need not stream logs.
    log = dispatches / f"{task_id}_agent.stdout.log"
    with contextlib.suppress(OSError):
        signals = [log, *(Path(p) for p in output_paths)]
        latest = max((p.stat().st_mtime for p in signals if p.is_file()), default=0)
        err += (
            f"; no observed stdout or delivery for {min(budget, max(0, time.time() - latest)):.1f}s"
        )
        if log.is_file():
            archive = dispatches / f"{task_id}_timeout_{uuid.uuid4().hex[:8]}"
            archive.mkdir(mode=0o700)
            for path in (log, dispatches / f"{task_id}_agent.stderr.log", trace_path):
                if path.is_file() and not path.is_symlink():
                    shutil.copy(path, archive)
    return C.SessionResult(sid, "TIMED_OUT", 124, tc, False, err, time.monotonic() - t0, waited)
