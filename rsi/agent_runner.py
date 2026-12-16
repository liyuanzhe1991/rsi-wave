"""Agent dispatch envelope builder, 10-env injection, memory isolation, and empty-exit recovery."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import re
import shutil
import sqlite3
import tempfile
import time
import urllib.parse
import uuid
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any, Literal

from rsi import hooks_guard
from rsi.contracts import (
    ALL_ENV_VARS,
    ENV_ALLOWED_NODES,
    ENV_CASE_ID,
    ENV_CLIENT_RAW_DIR,
    ENV_DISABLE_CLIENT_WARMUP,
    ENV_ENGINE_LOG_DIR,
    ENV_ROLE,
    ENV_RUN_ID,
    ENV_TASK_ID,
    ENV_TIER,
    ENV_WORKTREE,
    G07_ARCH_NOTE_ISOLATION,
    INLINE_CONTEXT_MAX_BYTES,
    NO_CLUSTER_ROLES,
    ROLE_ARCHITECT,
    ROLE_E2E,
    ROLE_IO_SCRIBE,
    ROLE_TIERS,
    ROLE_WORKER,
    TIERS,
    ZERO_MEMORY_ROLES,
    GateError,
    SessionResult,
)

BackendRunner = Callable[
    [dict[str, Any]],
    SessionResult | dict[str, Any] | Awaitable[SessionResult | dict[str, Any]],
]

_SAFE_TASK_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def _repo_root_default() -> Path:
    return Path(__file__).resolve().parent.parent


def _validate_task_id(task_id: str) -> str:
    if not task_id or "/" in task_id or "\\" in task_id or ".." in task_id:
        raise ValueError(f"Invalid task_id: {task_id!r}")
    if not _SAFE_TASK_ID_RE.match(task_id):
        raise ValueError(f"task_id contains unsupported characters: {task_id!r}")
    return task_id


def _validate_role_and_tier(role: str, tier: str) -> None:
    if role not in ROLE_TIERS:
        raise ValueError(f"Unknown role: {role!r}; expected one of {tuple(ROLE_TIERS.keys())}")
    if tier not in TIERS:
        raise ValueError(f"Unknown tier: {tier!r}; expected one of {TIERS}")


def _atomic_write_text(target: Path, content: str) -> Path:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return target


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
    _validate_role_and_tier(role, tier)
    _validate_task_id(task_id)

    if role in NO_CLUSTER_ROLES:
        nodes_csv = ""
    else:
        nodes_csv = ",".join(n.strip() for n in allowed_nodes if n and n.strip())

    if role == ROLE_IO_SCRIBE:
        worktree_str = ""
    else:
        worktree_str = str(worktree) if worktree is not None else ""

    env: dict[str, str] = {
        ENV_CASE_ID: case_id,
        ENV_ROLE: role,
        ENV_TASK_ID: task_id,
        ENV_TIER: tier,
        ENV_WORKTREE: worktree_str,
        ENV_ALLOWED_NODES: nodes_csv,
        ENV_RUN_ID: run_id or "",
        ENV_ENGINE_LOG_DIR: str(engine_log_dir) if engine_log_dir is not None else "",
        ENV_CLIENT_RAW_DIR: str(client_raw_dir) if client_raw_dir is not None else "",
        ENV_DISABLE_CLIENT_WARMUP: "1" if disable_client_warmup else "0",
    }
    assert tuple(env.keys()) == ALL_ENV_VARS
    return env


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
    repo_root: Path | None = None,
    worktree: Path | None = None,
    allowed_nodes: Sequence[str] = (),
    run_id: str = "",
    engine_log_dir: Path | None = None,
    client_raw_dir: Path | None = None,
    disable_client_warmup: bool = False,
) -> Path:
    """Generate the standard 4-section zero-blind-search dispatch envelope."""
    _validate_role_and_tier(role, tier)
    _validate_task_id(task_id)

    if role != ROLE_ARCHITECT:
        for candidate in (*input_paths, *output_paths, *tool_docs):
            if "architect_notes.md" in str(candidate).replace("\\", "/").lower():
                raise GateError(
                    G07_ARCH_NOTE_ISOLATION,
                    f"Role {role!r} is forbidden from receiving architect_notes.md path: {candidate}",
                    data={"role": role, "path": str(candidate)},
                )

    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo_root = (repo_root or _repo_root_default()).resolve()
    case_id = resolved_case_dir.name

    rsi_env = build_agent_env(
        case_id=case_id,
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

    handbook_path = resolved_repo_root / "rsi" / "handbook" / f"{role}.md"
    memory_policy = (
        "ZERO_MEMORY (resume strictly forbidden; resume_id always forced None)"
        if role in ZERO_MEMORY_ROLES
        else "SCOPED_MEMORY (single-case / single-task bounded)"
    )
    cluster_policy = (
        "NO_CLUSTER_ACCESS (RSI_ALLOWED_NODES forced empty)"
        if role in NO_CLUSTER_ROLES
        else f"EXCLUSIVE_NODE_LEASE ({rsi_env[ENV_ALLOWED_NODES] or '<none>'})"
    )

    lines: list[str] = [
        f"# RSI Dispatch Envelope: `{task_id}`",
        "",
        "## 1. Identity, Context & Hard Boundaries",
        "",
        f"- `{ENV_CASE_ID}`: `{rsi_env[ENV_CASE_ID]}`",
        f"- `{ENV_ROLE}`: `{rsi_env[ENV_ROLE]}`",
        f"- `{ENV_TIER}`: `{rsi_env[ENV_TIER]}`",
        f"- `{ENV_TASK_ID}`: `{rsi_env[ENV_TASK_ID]}`",
        f"- `stage`: `{stage}`",
        f"- `s2_mode`: `{s2_mode or 'null'}`",
        f"- `round_intent`: `{round_intent or 'null'}`",
        f"- `{ENV_WORKTREE}`: `{rsi_env[ENV_WORKTREE]}`",
        f"- `{ENV_ALLOWED_NODES}`: `{rsi_env[ENV_ALLOWED_NODES]}`",
        f"- `{ENV_RUN_ID}`: `{rsi_env[ENV_RUN_ID]}`",
        f"- `{ENV_ENGINE_LOG_DIR}`: `{rsi_env[ENV_ENGINE_LOG_DIR]}`",
        f"- `{ENV_CLIENT_RAW_DIR}`: `{rsi_env[ENV_CLIENT_RAW_DIR]}`",
        f"- `{ENV_DISABLE_CLIENT_WARMUP}`: `{rsi_env[ENV_DISABLE_CLIENT_WARMUP]}`",
        f"- Memory Policy: {memory_policy}",
        f"- Cluster Policy: {cluster_policy}",
        (
            "- Hard Boundaries: No sub-agent nesting (G10); no writes to protected kernel state "
            "(G05); no reading kernel anti-cheat source or out-of-repo seals (G06); no destructive "
            "global cleanup commands (G11); never initiate case shutdown."
        ),
        "",
        "## 2. Role Handbook",
        "",
        f"Read your sole authoritative role handbook before acting: `{handbook_path}`",
        "",
        "## 3. Input Artifacts, Knowledge Base & Tool Documentation",
        "",
        "### 3.1 Required Input Files",
    ]

    if input_paths:
        for path_str in input_paths:
            lines.append(f"- `{path_str}`")
    else:
        lines.append("- _(none)_")

    if inline_context:
        encoded = inline_context.encode("utf-8")
        if len(encoded) > INLINE_CONTEXT_MAX_BYTES:
            truncated = encoded[:INLINE_CONTEXT_MAX_BYTES].decode("utf-8", errors="ignore")
            context_body = (
                truncated + "\n\n[TRUNCATED: exceeded 16KB inline budget; see referenced files]"
            )
        else:
            context_body = inline_context
        lines.extend(
            [
                "",
                "### 3.2 Inline Context Summary",
                "",
                context_body,
            ]
        )

    lines.extend(["", "### 3.3 Knowledge Base Navigation"])
    topic_files = kb_nav.get("topic_files") or []
    entry_ids = kb_nav.get("entry_ids") or []
    queries = kb_nav.get("queries") or []
    principles_path = kb_nav.get("principles_path")
    if principles_path:
        lines.append(f"- Principles: `{principles_path}`")
    for tf in topic_files:
        lines.append(f"- Topic Tree: `{tf}`")
    if entry_ids:
        lines.append("- Relevant Entry IDs: " + ", ".join(f"`{eid}`" for eid in entry_ids))
        for eid in entry_ids:
            lines.append(f"  - Query: `python3 -m rsi kb show {eid}`")
    for q in queries:
        lines.append(f"- Query: `{q}`")
    if not (principles_path or topic_files or entry_ids or queries):
        lines.append(
            "- _(no specific KB entries attached; use `python3 -m rsi kb find` if needed)_"
        )

    lines.extend(["", "### 3.4 Tool Documentation"])
    if tool_docs:
        for doc in tool_docs:
            lines.append(f"- `{doc}`")
    else:
        lines.append("- _(none)_")

    lines.extend(
        [
            "",
            "## 4. Output Deliverables, Completion Criteria & Error Protocol",
            "",
            "### 4.1 Exact Output Paths",
        ]
    )
    if output_paths:
        for out_p in output_paths:
            lines.append(f"- `{out_p}`")
    else:
        lines.append("- _(none specified)_")

    lines.extend(["", "### 4.2 Completion Criteria & Self-Check"])
    if verify_cmd:
        lines.append(f"- Run verification command: `{verify_cmd}`")
    else:
        lines.append(
            "- Ensure all required output files exist and conform to canonical JSON schema."
        )
    lines.append(
        "- Use `python3 -m rsi verify-bundle --schema` or `python3 -m rsi init --schema` "
        "instead of guessing JSON field names."
    )

    lines.extend(
        [
            "",
            "### 4.3 Abnormal Exit Guidance",
            (
                "- If an unrecoverable error occurs, preserve all logs in `RSI_ENGINE_LOG_DIR` / "
                "`RSI_CLIENT_RAW_DIR`, record honest `counter_evidence` or failure diagnostics, "
                "and release allocated resources cleanly before exiting."
            ),
            "",
        ]
    )

    envelope_path = resolved_case_dir / "dispatches" / f"{task_id}_prompt.md"
    return _atomic_write_text(envelope_path, "\n".join(lines))


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _coerce_session_result(
    raw: SessionResult | dict[str, Any],
    *,
    default_session_id: str,
    elapsed_s: float,
) -> SessionResult:
    if isinstance(raw, SessionResult):
        if raw.duration_s == 0.0 and elapsed_s > 0.0:
            raw.duration_s = elapsed_s
        if not raw.session_id and default_session_id:
            raw.session_id = default_session_id
        return raw

    if isinstance(raw, dict):
        session_id = str(raw.get("session_id") or default_session_id)
        exit_code = int(raw.get("exit_code", 0))
        if "tool_calls_count" in raw:
            tool_calls_count = int(raw["tool_calls_count"])
        elif isinstance(raw.get("tool_calls"), list):
            tool_calls_count = len(raw["tool_calls"])
        else:
            tool_calls_count = 0
        artifacts_ready = bool(raw.get("artifacts_ready", False))
        status_raw = raw.get("status")
        if status_raw in ("COMPLETED", "FAILED", "EMPTY_EXIT_EXHAUSTED", "ABORTED"):
            status: Literal["COMPLETED", "FAILED", "EMPTY_EXIT_EXHAUSTED", "ABORTED"] = status_raw
        else:
            status = "COMPLETED" if exit_code == 0 else "FAILED"
        error = raw.get("error")
        duration_s = float(raw.get("duration_s", elapsed_s))
        return SessionResult(
            session_id=session_id,
            status=status,
            exit_code=exit_code,
            tool_calls_count=tool_calls_count,
            artifacts_ready=artifacts_ready,
            error=str(error) if error is not None else None,
            duration_s=duration_s,
        )

    raise TypeError(f"Unsupported backend_runner return type: {type(raw).__name__}")


def _infer_repo_root(case_dir: Path, repo_root: Path | None = None) -> Path:
    if repo_root is not None:
        return Path(repo_root).expanduser().resolve()
    resolved_case = Path(case_dir).expanduser().resolve()
    if resolved_case.parent.name == "cases":
        return resolved_case.parent.parent
    return _repo_root_default().resolve()


def _resolve_agent_cli(cli: str | None = None) -> str:
    """Resolve the agent CLI from RSI_AGENT_CLI / PATH / known Devin install paths."""
    raw = (cli if cli is not None else os.environ.get("RSI_AGENT_CLI", "devin")).strip() or "devin"
    found = shutil.which(raw)
    if found:
        return found
    raw_path = Path(raw).expanduser()
    if raw_path.is_file() and os.access(raw_path, os.X_OK):
        return str(raw_path)
    if raw == "devin":
        candidates = (
            Path(
                "/Applications/Devin.app/Contents/Resources/app/extensions/windsurf/devin/bin/devin"
            ),
            Path.home() / ".local" / "bin" / "devin",
        )
        for candidate in candidates:
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return str(candidate)
    return raw


def _resolve_tier_model(tier: str) -> str | None:
    """Resolve tier model UID from RSI_MODEL_<TIER> or ~/.config/devin/agents/<tier>.md."""
    tier_clean = tier.strip()
    if not tier_clean or "/" in tier_clean or "\\" in tier_clean or ".." in tier_clean:
        return None

    env_val = (os.environ.get(f"RSI_MODEL_{tier_clean.upper()}") or "").strip()
    if env_val:
        return env_val

    agent_cfg = Path.home() / ".config" / "devin" / "agents" / f"{tier_clean.lower()}.md"
    if not agent_cfg.is_file():
        return None
    try:
        text = agent_cfg.read_text(encoding="utf-8")
    except OSError:
        return None

    lines = text.lstrip("\ufeff").splitlines()
    if not lines or lines[0].strip() != "---":
        return None
    for line in lines[1:]:
        stripped = line.strip()
        if stripped in ("---", "..."):
            break
        match = re.match(r"^\s*model\s*:\s*(.*)$", line)
        if not match:
            continue
        raw_val = match.group(1).strip()
        if not raw_val:
            return None
        if len(raw_val) >= 2 and raw_val[0] == raw_val[-1] and raw_val[0] in ("'", '"'):
            val = raw_val[1:-1].strip()
        else:
            val = re.split(r"\s+#", raw_val, maxsplit=1)[0].strip()
        if val and val.lower() not in ("null", "~"):
            return val
        return None
    return None


def _devin_sessions_db_path() -> Path:
    return Path.home() / ".local" / "share" / "devin" / "cli" / "sessions.db"


def _normalize_epoch_seconds(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    if num > 1e12:
        return num / 1000.0
    return num


def _snapshot_devin_session_ids(db_path: Path, working_dir: Path) -> tuple[bool, set[str]]:
    """Record existing host session IDs for `working_dir` prior to subprocess start."""
    if not db_path.is_file():
        return False, set()
    uri = f"file:{urllib.parse.quote(str(db_path))}?mode=ro"
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=1.0)
        rows = conn.execute(
            "SELECT id FROM sessions WHERE working_directory = ?",
            (str(working_dir),),
        ).fetchall()
        return True, {str(row[0]).strip() for row in rows if row and row[0]}
    except (sqlite3.Error, OSError):
        return False, set()
    finally:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass


def _find_new_devin_session_id_in_db(
    db_path: Path,
    working_dir: Path,
    pre_sids: set[str],
    *,
    started_wall_s: float,
    had_pre_snapshot: bool,
) -> str | None:
    """Query Devin's SQLite sessions.db for the newest session ID not in `pre_sids`."""
    if not db_path.is_file():
        return None
    uri = f"file:{urllib.parse.quote(str(db_path))}?mode=ro"
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=1.0)
        rows = conn.execute(
            "SELECT id, created_at, last_activity_at FROM sessions "
            "WHERE working_directory = ? "
            "ORDER BY created_at DESC, last_activity_at DESC LIMIT 5",
            (str(working_dir),),
        ).fetchall()
    except (sqlite3.Error, OSError):
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass

    for row in rows:
        if not row or not row[0]:
            continue
        sid = str(row[0]).strip()
        if not sid or sid in pre_sids:
            continue
        if not had_pre_snapshot:
            ts = _normalize_epoch_seconds(row[1]) or _normalize_epoch_seconds(row[2])
            if ts is not None and ts >= 1_000_000_000.0 and ts < started_wall_s - 5.0:
                continue
        return sid
    return None


async def _query_new_session_id_from_cli(
    resolved_cli: str,
    working_dir: Path,
    pre_sids: set[str],
    *,
    started_wall_s: float,
    env: dict[str, str],
    timeout_s: float = 3.0,
) -> str | None:
    """Fallback: run `[resolved_cli, 'list', '--format', 'json']` to find a new session ID."""
    proc: asyncio.subprocess.Process | None = None
    try:
        proc = await asyncio.create_subprocess_exec(
            resolved_cli,
            "list",
            "--format",
            "json",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(working_dir),
            env=env,
        )
        stdout_bytes, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except TimeoutError:
        if proc is not None:
            try:
                proc.kill()
                await proc.communicate()
            except (OSError, ProcessLookupError):
                pass
        return None
    except (OSError, ValueError, RuntimeError):
        return None

    if proc.returncode != 0:
        return None
    raw_text = stdout_bytes.decode("utf-8", errors="replace").strip()
    if not raw_text:
        return None
    try:
        payload = json.loads(raw_text)
    except json.JSONDecodeError:
        return None

    items: Any
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict) and isinstance(payload.get("sessions"), list):
        items = payload["sessions"]
    else:
        return None

    target_cwd = str(working_dir)
    for item in items:
        if not isinstance(item, dict):
            continue
        raw_id = item.get("id") or item.get("session_id")
        if not isinstance(raw_id, str) or not raw_id.strip():
            continue
        sid = raw_id.strip()
        if sid in pre_sids:
            continue
        raw_wd = item.get("working_directory")
        if isinstance(raw_wd, str) and raw_wd.strip():
            try:
                norm_wd = str(Path(raw_wd).expanduser().resolve())
            except OSError:
                norm_wd = raw_wd.strip()
            if norm_wd != target_cwd and raw_wd.strip() != target_cwd:
                continue
        ts = _normalize_epoch_seconds(item.get("created_at")) or _normalize_epoch_seconds(
            item.get("last_activity_at")
        )
        if ts is not None and ts >= 1_000_000_000.0 and ts < started_wall_s - 5.0:
            continue
        return sid
    return None


def _outputs_exist_on_disk(
    output_paths: Sequence[str],
    case_dir: Path,
    exec_cwd: Path | None = None,
    repo_root: Path | None = None,
) -> bool:
    if not output_paths:
        return False
    for raw in output_paths:
        p = Path(raw)
        if p.is_absolute():
            if not p.exists():
                return False
        else:
            candidates = [case_dir / p]
            if exec_cwd is not None:
                candidates.append(exec_cwd / p)
            if repo_root is not None:
                candidates.append(repo_root / p)
            if not any(c.exists() for c in candidates):
                return False
    return True


async def _default_devin_backend(request: dict[str, Any]) -> SessionResult:
    """Production backend invoking the `devin` CLI subprocess."""
    resolved_cli = _resolve_agent_cli()
    raw_resume = request.get("resume_id")
    resume_id: str | None = (
        raw_resume.strip() if isinstance(raw_resume, str) and raw_resume.strip() else None
    )
    followup_prompt: str | None = request.get("followup_prompt")
    envelope_path = Path(request["envelope_path"])
    tier = str(request["tier"])
    role = str(request["role"])
    case_dir = Path(request["case_dir"]).expanduser().resolve()
    repo_root = _infer_repo_root(case_dir, request.get("repo_root"))
    output_paths: Sequence[str] = request.get("output_paths") or ()

    raw_wt = request.get("worktree") or (request.get("env") or {}).get(ENV_WORKTREE) or ""
    if raw_wt and role != ROLE_IO_SCRIBE:
        exec_cwd = Path(raw_wt).expanduser().resolve()
    else:
        exec_cwd = case_dir
    exec_cwd.mkdir(parents=True, exist_ok=True)

    # Wire PreToolUse guard directly into the managed subagent working directory.
    hooks_guard.install_pretooluse_hook_config(exec_cwd, repo_root)

    perm_mode = os.environ.get("RSI_PERMISSION_MODE", "autonomous").strip() or "autonomous"
    argv: list[str] = [resolved_cli, "--permission-mode", perm_mode]
    if resume_id:
        argv.extend(["-r", resume_id])
    else:
        model_uid = _resolve_tier_model(tier)
        if model_uid:
            argv.extend(["--model", model_uid])

    if followup_prompt:
        argv.extend(["-p", followup_prompt])
    else:
        argv.extend(["--prompt-file", str(envelope_path), "-p"])

    proc_env = os.environ.copy()
    proc_env.update(request["env"])
    pkg_root = _repo_root_default().resolve()
    py_entries = [p for p in proc_env.get("PYTHONPATH", "").split(os.pathsep) if p]
    for candidate_root in (pkg_root, repo_root):
        if (candidate_root / "rsi").is_dir():
            s = str(candidate_root)
            if s not in py_entries:
                py_entries.insert(0, s)
    if py_entries:
        proc_env["PYTHONPATH"] = os.pathsep.join(py_entries)

    sessions_db_path = _devin_sessions_db_path()
    db_readable_before, pre_sids = _snapshot_devin_session_ids(sessions_db_path, exec_cwd)
    started_wall_s = time.time()
    started = time.monotonic()
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=proc_env,
            cwd=str(exec_cwd),
        )
        stdout_bytes, stderr_bytes = await proc.communicate()
    except FileNotFoundError as exc:
        return SessionResult(
            session_id=resume_id or "",
            status="FAILED",
            exit_code=127,
            tool_calls_count=0,
            artifacts_ready=False,
            error=f"Agent CLI not found: {exc}",
            duration_s=time.monotonic() - started,
        )
    except (OSError, ValueError, RuntimeError) as exc:
        return SessionResult(
            session_id=resume_id or "",
            status="FAILED",
            exit_code=1,
            tool_calls_count=0,
            artifacts_ready=False,
            error=str(exc),
            duration_s=time.monotonic() - started,
        )

    elapsed = time.monotonic() - started
    exit_code = int(proc.returncode or 0)
    stdout_text = stdout_bytes.decode("utf-8", errors="replace").strip()
    stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()

    parsed: dict[str, Any] = {}
    if stdout_text:
        for candidate in (stdout_text, stdout_text.splitlines()[-1]):
            try:
                obj = json.loads(candidate)
                if isinstance(obj, dict):
                    parsed = obj
                    break
            except json.JSONDecodeError:
                continue

    raw_stdout_sid = parsed.get("session_id")
    session_id = (
        raw_stdout_sid.strip() if isinstance(raw_stdout_sid, str) and raw_stdout_sid.strip() else ""
    )
    if not session_id:
        db_sid = _find_new_devin_session_id_in_db(
            sessions_db_path,
            exec_cwd,
            pre_sids,
            started_wall_s=started_wall_s,
            had_pre_snapshot=db_readable_before,
        )
        if db_sid:
            session_id = db_sid
    if not session_id and not resume_id:
        cli_sid = await _query_new_session_id_from_cli(
            resolved_cli,
            exec_cwd,
            pre_sids,
            started_wall_s=started_wall_s,
            env=proc_env,
        )
        if cli_sid:
            session_id = cli_sid
    if not session_id and resume_id:
        session_id = resume_id
    disk_ready = _outputs_exist_on_disk(
        output_paths,
        case_dir,
        exec_cwd=exec_cwd,
        repo_root=repo_root,
    )
    if "artifacts_ready" in parsed:
        artifacts_ready = bool(parsed["artifacts_ready"])
    elif output_paths:
        artifacts_ready = disk_ready
    else:
        artifacts_ready = exit_code == 0 and bool(stdout_text)

    if "tool_calls_count" in parsed:
        tool_calls_count = int(parsed["tool_calls_count"])
    elif isinstance(parsed.get("tool_calls"), list):
        tool_calls_count = len(parsed["tool_calls"])
    elif exit_code == 0 and artifacts_ready:
        tool_calls_count = 1
    else:
        tool_calls_count = 0

    status: Literal["COMPLETED", "FAILED"] = "COMPLETED" if exit_code == 0 else "FAILED"
    error = parsed.get("error") or (stderr_text if exit_code != 0 else None)

    return SessionResult(
        session_id=session_id,
        status=status,
        exit_code=exit_code,
        tool_calls_count=tool_calls_count,
        artifacts_ready=artifacts_ready,
        error=str(error) if error else None,
        duration_s=elapsed,
    )


async def handle_empty_tool_exit(
    session_ctx: dict[str, Any],
    response: dict[str, Any] | SessionResult,
    *,
    max_followups: int = 2,
    backend_runner: BackendRunner | None = None,
    is_done_fn: Callable[[], Awaitable[bool] | bool] | None = None,
) -> SessionResult:
    """Auto-resume (`-r`) a session that exited 0 with zero tool calls and missing outputs."""
    runner = backend_runner or session_ctx.get("backend_runner") or _default_devin_backend
    done_check = is_done_fn or session_ctx.get("is_done_fn")

    default_initial_sid = (
        str(session_ctx.get("session_id") or "")
        if runner is _default_devin_backend
        else str(session_ctx.get("session_id") or f"sess-{uuid.uuid4().hex[:8]}")
    )
    initial = _coerce_session_result(
        response,
        default_session_id=default_initial_sid,
        elapsed_s=0.0,
    )
    current_sid = initial.session_id
    total_duration = initial.duration_s
    output_paths: Sequence[str] = session_ctx.get("output_paths") or ()
    verify_cmd: str | None = session_ctx.get("verify_cmd")

    for attempt in range(1, max_followups + 1):
        missing_desc = ", ".join(output_paths) if output_paths else "<required deliverables>"
        verify_hint = f" Then run: `{verify_cmd}`." if verify_cmd else ""
        followup_prompt = (
            f"Your previous turn exited with zero tool calls before producing required outputs "
            f"({missing_desc}). Do not reply with plain text only: use tools now to create and "
            f"verify the required artifacts.{verify_hint}"
        )

        req = {
            "case_id": session_ctx.get("case_id", ""),
            "case_dir": session_ctx.get("case_dir"),
            "repo_root": session_ctx.get("repo_root"),
            "worktree": session_ctx.get("worktree"),
            "role": session_ctx.get("role", ""),
            "tier": session_ctx.get("tier", ""),
            "task_id": session_ctx.get("task_id", ""),
            "envelope_path": session_ctx.get("envelope_path"),
            "prompt_text": followup_prompt,
            "resume_id": current_sid or None,
            "env": dict(session_ctx.get("env") or {}),
            "output_paths": list(output_paths),
            "followup_prompt": followup_prompt,
            "followup_attempt": attempt,
        }

        t0 = time.monotonic()
        raw_res = await _maybe_await(runner(req))
        res = _coerce_session_result(
            raw_res,
            default_session_id=current_sid,
            elapsed_s=time.monotonic() - t0,
        )
        current_sid = res.session_id
        total_duration += res.duration_s

        if done_check is not None:
            ready = bool(await _maybe_await(done_check()))
        else:
            ready = bool(res.artifacts_ready)

        if res.exit_code != 0:
            return SessionResult(
                session_id=current_sid,
                status="FAILED",
                exit_code=res.exit_code,
                tool_calls_count=res.tool_calls_count,
                artifacts_ready=ready,
                error=res.error or f"Follow-up attempt {attempt} exited with {res.exit_code}",
                duration_s=total_duration,
            )

        if ready:
            return SessionResult(
                session_id=current_sid,
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=res.tool_calls_count,
                artifacts_ready=True,
                error=None,
                duration_s=total_duration,
            )

        if res.tool_calls_count > 0:
            return SessionResult(
                session_id=current_sid,
                status="FAILED",
                exit_code=0,
                tool_calls_count=res.tool_calls_count,
                artifacts_ready=False,
                error="Agent invoked tools on follow-up but required artifacts remain missing",
                duration_s=total_duration,
            )

    return SessionResult(
        session_id=current_sid,
        status="EMPTY_EXIT_EXHAUSTED",
        exit_code=0,
        tool_calls_count=0,
        artifacts_ready=False,
        error=f"Agent exited with zero tool calls across {max_followups} follow-up attempts",
        duration_s=total_duration,
    )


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
    repo_root: Path | None = None,
) -> SessionResult:
    """Invoke a specialized RSI agent with strict memory isolation and 10 RSI_* env vars."""
    _validate_role_and_tier(role, tier)
    _validate_task_id(task_id)

    # 1. Hard memory isolation check
    if role in ZERO_MEMORY_ROLES and resume_id:
        raise GateError(
            G07_ARCH_NOTE_ISOLATION,
            f"Zero-memory role '{role}' forbids resume_id (got {resume_id!r})",
            data={"role": role, "task_id": task_id},
        )

    effective_resume_id: str | None = resume_id or None
    if role in (ROLE_WORKER, ROLE_E2E) and not resume_scope_matches:
        effective_resume_id = None

    # 2. Exact 10 RSI_* environment variables
    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo_root = _infer_repo_root(resolved_case_dir, repo_root)
    resolved_worktree = (
        Path(worktree).expanduser().resolve()
        if worktree is not None and role != ROLE_IO_SCRIBE
        else None
    )
    case_id = resolved_case_dir.name
    rsi_env = build_agent_env(
        case_id=case_id,
        role=role,
        tier=tier,
        task_id=task_id,
        worktree=resolved_worktree,
        allowed_nodes=allowed_nodes,
        run_id=run_id,
        engine_log_dir=engine_log_dir,
        client_raw_dir=client_raw_dir,
        disable_client_warmup=disable_client_warmup,
    )

    resolved_envelope = Path(envelope_path).resolve()
    prompt_text = (
        resolved_envelope.read_text(encoding="utf-8") if resolved_envelope.exists() else ""
    )

    runner = backend_runner or _default_devin_backend
    default_sid = (
        (effective_resume_id or "")
        if runner is _default_devin_backend
        else (effective_resume_id or f"{role}-{task_id}-{uuid.uuid4().hex[:8]}")
    )
    request: dict[str, Any] = {
        "case_id": case_id,
        "case_dir": resolved_case_dir,
        "repo_root": resolved_repo_root,
        "worktree": resolved_worktree,
        "role": role,
        "tier": tier,
        "task_id": task_id,
        "envelope_path": resolved_envelope,
        "prompt_text": prompt_text,
        "resume_id": effective_resume_id,
        "env": rsi_env,
        "output_paths": list(output_paths),
        "followup_prompt": None,
        "followup_attempt": 0,
    }

    t0 = time.monotonic()
    raw_res = await _maybe_await(runner(request))
    result = _coerce_session_result(
        raw_res,
        default_session_id=default_sid,
        elapsed_s=time.monotonic() - t0,
    )

    if is_done_fn is not None:
        ready = bool(await _maybe_await(is_done_fn()))
    else:
        ready = bool(result.artifacts_ready)
    result.artifacts_ready = ready

    # 3. Auto-recover plain-text empty-tool-call exit 0
    if result.exit_code == 0 and result.tool_calls_count == 0 and not ready:
        session_ctx = {
            "session_id": result.session_id,
            "case_id": case_id,
            "case_dir": resolved_case_dir,
            "repo_root": resolved_repo_root,
            "worktree": resolved_worktree,
            "role": role,
            "tier": tier,
            "task_id": task_id,
            "envelope_path": resolved_envelope,
            "env": rsi_env,
            "output_paths": list(output_paths),
            "verify_cmd": verify_cmd,
            "backend_runner": runner,
            "is_done_fn": is_done_fn,
        }
        return await handle_empty_tool_exit(
            session_ctx,
            result,
            max_followups=max_followups,
            backend_runner=runner,
            is_done_fn=is_done_fn,
        )

    if result.exit_code != 0 and result.status == "COMPLETED":
        result.status = "FAILED"
    return result
