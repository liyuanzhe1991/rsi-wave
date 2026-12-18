"""PreToolUse structured security guard enforcing gates G04..G11."""

from __future__ import annotations

import argparse
import ast
import builtins
import contextlib
import json
import os
import re
import shlex
import sys
import tempfile
from collections.abc import Sequence
from itertools import pairwise
from pathlib import Path
from typing import Any

from rsi import contracts as C
from rsi.paths import (
    DEFAULT_SEAL_ROOT,
    _res,
    get_seal_dir,
    is_readonly_overflow_path,
    resolve_case_path,
)
from rsi.state_store import atomic_write_json, load_node_leases

_G04, _G05 = C.G04_PATH_BOUNDS_OR_SYMLINK, C.G05_PROTECTED_FILE_WRITE
_G06, _G07 = C.G06_KERNEL_SOURCE_READ_BLOCKED, C.G07_ARCH_NOTE_ISOLATION
_G08, _G09 = C.G08_NODE_LEASE_VIOLATION, C.G09_WORKTREE_CROSS_WRITE
_G10, _G11 = C.G10_SUBAGENT_NESTING_BLOCKED, C.G11_DESTRUCTIVE_CMD_FORBIDDEN
_ALLOW = C.GuardDecision(allowed=True, gate_code=None, message="")

_SUB_TOOLS = {"run_subagent", "task", "dispatch_agent", "spawn_subagent", "agent", "subagent"}
_FILE_READS = {"read", "read_file", "view", "grep"}
_READ_TOOLS = _FILE_READS | {
    "search",
    "find_file_by_name",
    "glob",
    "ls",
    "list_dir",
    "notebook_read",
    "code_search",
}
_FILE_WRITES = {
    "write",
    "write_file",
    "edit",
    "edit_file",
    "multi_edit",
    "patch",
    "apply_patch",
    "create_file",
}
_WRITE_TOOLS = _FILE_WRITES | {"delete", "delete_file", "remove", "notebook_edit"}
_LOCAL_EXEC = {"exec", "bash", "shell", "run_command", "terminal"}
_REMOTE_EXEC = {"ssh", "remote_exec", "cluster_exec"}
_PROT = {
    "case_spec.json",
    "loop_state.json",
    "e2e_ledger.jsonl",
    "audit_receipt.json",
    "node_leases.json",
    ".hmac.key",
    "frozen_base.jsonl",
    "stop_state.json",
    ".seal.json",
    ".audit_tokens.json",
}
_DESTR = _PROT - {"stop_state.json", ".hmac.key"}
_ROUND_PART_RE = re.compile(r"^r(\d+)$", re.IGNORECASE)
_ATTEMPT_PART_RE = re.compile(r"^attempt_(\d+)$", re.IGNORECASE)
_CODE_EXTS = {
    ".py",
    ".pyi",
    ".c",
    ".cc",
    ".cpp",
    ".cxx",
    ".cu",
    ".cuh",
    ".h",
    ".hh",
    ".hpp",
    ".rs",
    ".go",
    ".sh",
    ".bash",
    ".ts",
    ".tsx",
    ".js",
    ".jsx",
    ".cmake",
    ".ptx",
}
_W_REDIRS = {">", ">>", ">|", "1>", "1>>", "2>", "2>>", "&>", "&>>"}
_ATT_W_RE = re.compile(r"^[0-9]?(?:&>>|&>|>>|>\||>)(.+)$")
_ATT_FD_RE = re.compile(r"^[0-9]?(?:>&|<&).+$")
_ATT_R_RE = re.compile(r"^[0-9]?<(.+)$")
_WRAPPERS = {"sudo", "env", "nohup", "nice", "time", "stdbuf", "xargs"}
_SSH_FL = {
    "-b",
    "-c",
    "-D",
    "-E",
    "-e",
    "-F",
    "-I",
    "-i",
    "-J",
    "-L",
    "-l",
    "-m",
    "-O",
    "-o",
    "-p",
    "-Q",
    "-R",
    "-S",
    "-W",
    "-w",
}
_REM_BINS = {"ssh", "scp", "srun", "sbatch", "pdsh", "clush", "kubectl", "docker", "podman"}
_KILL_SIG_RE = re.compile(r"^-(?:\d+|(?:SIG)?[A-Z][A-Z0-9]*)$")
_SHELL_C_RE = re.compile(r"^-[a-zA-Z]*c$")
_TAG_RE = re.compile(
    r"(?:rsi_[A-Za-z0-9][A-Za-z0-9._-]*|(?:--run-tag|run_tag)[=:\s]+[A-Za-z0-9][A-Za-z0-9._-]+)"
)
_PK_FL = {
    "-u",
    "-U",
    "-G",
    "-g",
    "-s",
    "-t",
    "-P",
    "-F",
    "--signal",
    "--uid",
    "--euid",
    "--gid",
    "--parent",
    "--pidfile",
    "--pgroup",
    "--session",
    "--terminal",
    "--ns",
    "--nslist",
}
_KA_FL = {"-s", "-u", "-o", "-y", "-Z", "--signal", "--user", "--older-than", "--younger-than"}


def _deny(gate: str, msg: str) -> C.GuardDecision:
    return C.GuardDecision(allowed=False, gate_code=gate, message=msg)


def _temp_roots() -> tuple[Path, ...]:
    cands = (Path(tempfile.gettempdir()), Path("/tmp"), Path("/var/tmp"))
    return tuple(dict.fromkeys(v for c in cands for v in (c, c.resolve(strict=False))))


def _is_external_temp(tr: Path, case_dir: Path | None, repo_root: Path | None) -> bool:
    """Return True if resolved path is under a system temp root outside case_dir/repo_root."""
    if is_readonly_overflow_path(tr):
        return False
    if case_dir and tr.is_relative_to(_res(case_dir)):
        return False
    if repo_root and tr.is_relative_to(_res(repo_root)):
        return False
    return any(tr.is_relative_to(root) for root in _temp_roots())


def _is_s1_e2e_new_frozen_base(path: Path, *, role: str, stage: str) -> bool:
    """Allow S1_PREPARE e2e role to create frozen_base.jsonl only when it does not exist yet."""
    return (
        path.name.casefold() == "frozen_base.jsonl"
        and role == C.ROLE_E2E
        and stage == C.S1_PREPARE
        and not path.exists()
        and not path.is_symlink()
    )


def _seal_deny(raw: str | Path, role: str, seal_root: Path) -> C.GuardDecision | None:
    s = os.fspath(raw)
    exp, scf = Path(os.path.expanduser(s)), str(_res(seal_root)).casefold()
    ccf = str(exp.resolve(strict=False)).casefold() if exp.is_absolute() else ""
    ncf = s.replace("\\", "/").casefold()
    in_abs = bool(ccf) and (ccf == scf or ccf.startswith(scf + os.sep))
    if not (in_abs or "/.config/devin/rsi_seals" in ncf or ncf.endswith("rsi_seals")):
        return None
    if "architect_notes.md" in s.casefold() and role != C.ROLE_ARCHITECT:
        return _deny(_G07, f"Role {role!r} cannot access architect_notes.md")
    return _deny(_G06, f"Direct access to external seal_root is forbidden: {s}")


def _split_segments(cmd: str | Sequence[str]) -> list[list[str]]:
    if isinstance(cmd, (list, tuple)):
        toks = [str(t) for t in cmd if str(t)]
    else:
        raw = str(cmd).strip()
        if not raw:
            return []
        try:
            lex = shlex.shlex(raw, posix=True, punctuation_chars=";&|><()")
            lex.whitespace_split = True
            toks = list(lex)
        except ValueError:
            toks = raw.split()
    segs, cur = [], []
    for t in toks:
        if t in {"&&", "||", ";", "|", "&", "(", ")"}:
            if cur:
                segs.append(cur)
                cur = []
        else:
            cur.append(t)
    return [*segs, cur] if cur else segs


def _strip_redirs(toks: list[str]) -> tuple[list[str], list[str], list[str]]:
    clean, reads, writes, i, n = [], [], [], 0, len(toks)
    while i < n:
        t = toks[i]
        if (t in _W_REDIRS or t in {"<", ">&", "<&"}) and i + 1 < n:
            if clean and clean[-1] in {"0", "1", "2"} and t in {">", ">>", ">|", "<", ">&", "<&"}:
                clean.pop()
            if t in _W_REDIRS:
                writes.append(toks[i + 1])
            elif t == "<":
                reads.append(toks[i + 1])
            i += 2
        elif _ATT_FD_RE.match(t):
            i += 1
        elif m := _ATT_W_RE.match(t):
            writes.append(m.group(1))
            i += 1
        elif m := _ATT_R_RE.match(t):
            reads.append(m.group(1))
            i += 1
        else:
            clean.append(t)
            i += 1
    return clean, reads, writes


def _unwrap_head(toks: list[str]) -> tuple[str, list[str]]:
    wfl, i, n = {"-n", "-u", "-C", "-g", "-i", "-o", "-e", "-P", "-L"}, 0, len(toks)
    while i < n:
        t = toks[i]
        if "=" in t and not t.startswith("-") and t.split("=", 1)[0].isidentifier():
            i += 1
            continue
        base = Path(t).name.lower()
        if base in _WRAPPERS or base == "timeout":
            i += 1
            while i < n and toks[i].startswith("-"):
                i += 2 if (base != "timeout" and toks[i] in wfl and i + 1 < n) else 1
            if base == "timeout" and i < n:
                i += 1
            continue
        break
    return (Path(toks[i]).name.lower(), toks[i + 1 :]) if i < n else ("", [])


def _parse_pos(args: list[str], arg_flags: set[str] | frozenset[str] = frozenset()) -> list[str]:
    pos, i, n = [], 0, len(args)
    while i < n:
        if (a := args[i]) == "--":
            return [*pos, *args[i + 1 :]]
        if a in arg_flags and i + 1 < n:
            i += 2
        elif a.startswith("-"):
            i += 1
        else:
            pos.append(a)
            i += 1
    return pos


def _ssh_host_cmd(args: list[str]) -> tuple[str | None, list[str]]:
    j = 0
    while j < len(args) and (args[j].startswith("-") or args[j] == "--"):
        if args[j] == "--":
            j += 1
            break
        j += 2 if args[j] in _SSH_FL else 1
    if j < len(args):
        return args[j].rsplit("@", 1)[-1].strip() or None, args[j + 1 :]
    return None, []


def _nested_payload_segs(cmd: str, args: list[str]) -> list[list[str]]:
    payloads: list[str | list[str]] = []
    if cmd in {"sh", "bash", "zsh"}:
        payloads.extend(a for i, a in enumerate(args[1:]) if _SHELL_C_RE.match(args[i]))
    elif cmd == "ssh" and (rtoks := _ssh_host_cmd(args)[1]):
        payloads.append(rtoks[0] if len(rtoks) == 1 else rtoks)
    for i, t in enumerate(args):
        if t == "--cmd" and i + 1 < len(args):
            payloads.append(args[i + 1])
        elif t.startswith("--cmd="):
            payloads.append(t[6:])
    return [seg for item in payloads for seg in _split_segments(item) if seg]


def _extract_nodes(argv: list[str]) -> tuple[bool, list[str]]:
    cmd, args = _unwrap_head(argv)
    if not cmd:
        return False, []
    if cmd == "ssh":
        host = _ssh_host_cmd(args)[0]
        sub_ns = [n for seg in _nested_payload_segs(cmd, args) for n in _extract_nodes(seg)[1]]
        return True, ([host, *sub_ns] if host else sub_ns)
    if cmd == "scp":
        ns = [
            t.split(":", 1)[0].rsplit("@", 1)[-1].strip()
            for t in args
            if not t.startswith("-") and ":" in t and "/" not in t.split(":", 1)[0]
        ]
        return True, [x for x in ns if x]
    scripts = {"managed_cluster_exec.py", "engine_launch.sh", "client_bench.sh"}
    nfl_cluster = {"--nodes", "--node", "--hosts", "--nodelist"}
    remote = cmd in _REM_BINS or any(Path(t).name.casefold() in scripts for t in argv)
    nodes, i, n, w_ok = [], 0, len(args), cmd in {"srun", "sbatch", "pdsh", "clush"}
    while i < n:
        t = args[i]
        is_nf = t in nfl_cluster or (remote and t == "--host") or (w_ok and t == "-w")
        if is_nf and i + 1 < n:
            nodes.extend(p.strip() for p in args[i + 1].split(",") if p.strip())
            remote, i = True, i + 2
        elif "=" in t and (
            t.split("=", 1)[0] in nfl_cluster or (remote and t.split("=", 1)[0] == "--host")
        ):
            nodes.extend(p.strip() for p in t.split("=", 1)[1].split(",") if p.strip())
            remote, i = True, i + 1
        else:
            i += 1
    for seg in _nested_payload_segs(cmd, args):
        sr, sns = _extract_nodes(seg)
        if sr:
            remote = True
            nodes.extend(sns)
    return remote, nodes


def _task_root(path: Path, case: Path) -> Path | None:
    """Return the private worktree or delivery directory containing a case path."""
    if not path.is_relative_to(case):
        return None
    parts = path.relative_to(case).parts
    if parts and parts[0].casefold().startswith("wt_"):
        return case / parts[0]
    for i, part in enumerate(parts[:-1]):
        if part.casefold() == "module_runs":
            return case.joinpath(*parts[: i + 2])
    return None


def check_worktree_boundary(
    target_path: Path,
    *,
    role: str,
    worktree: Path | None,
    case_dir: Path,
    repo_root: Path,
    task_id: str | None = None,
) -> C.GuardDecision:
    """Enforce worktree isolation (G09) for concurrent worker writes."""
    tr, cr, wr = _res(target_path), _res(case_dir), _res(worktree) if worktree else None
    if wr and tr.is_relative_to(wr):
        return _ALLOW
    root = _task_root(tr, cr)
    if role != C.ROLE_WORKER:
        if wr and root and root.parent == cr:
            return _deny(_G09, f"Foreign worktree write blocked: {root.name}")
        return _ALLOW
    if _is_external_temp(tr, case_dir, repo_root):
        return _ALLOW
    tid = task_id or (wr.name[3:] if wr and wr.name.startswith("wt_") else None)
    if root and root.parent.name.casefold() == "module_runs" and root.name == tid:
        return _ALLOW
    return _deny(_G09, f"Worker write {tr} outside {wr} and module_runs/{tid or '<task_id>'}")


def _read_json_dict(path: Path) -> dict[str, Any] | None:
    if path.is_symlink() or not path.is_file():
        return None
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return doc if isinstance(doc, dict) else None


def _is_case_root(cand: Path) -> bool:
    return (cand / "loop_state.json").is_file() or (cand / "case_spec.json").is_file()


def resolve_case_dir(
    *,
    case_dir: Path | str | None = None,
    case_id: str | None = None,
    repo_root: Path | str | None = None,
    worktree: Path | str | None = None,
    log_paths: Sequence[Path | str | None] = (),
    cwd: Path | str | None = None,
) -> Path | None:
    """Locate the active case directory from explicit case_dir, worktree, log paths, cwd, or repo_root."""
    if case_dir:
        return _res(case_dir)
    cid = str(case_id or "").strip()
    wt = _res(worktree) if worktree else None
    if wt and wt.name.startswith("wt_") and (not cid or wt.parent.name == cid):
        return wt.parent
    if not cid:
        return None
    cwd_r = _res(cwd) if cwd else Path.cwd().resolve(strict=False)
    for raw in (wt, *log_paths, cwd_r):
        if not raw:
            continue
        cur = _res(raw)
        for anc in (cur, *cur.parents):
            if anc.name == cid and _is_case_root(anc):
                return anc
    if repo_root and _is_case_root(cand := _res(repo_root) / "cases" / cid):
        return cand
    return None


def read_case_stage(case_dir: Path | None) -> str:
    """Return stage string from ``<case_dir>/loop_state.json`` if present."""
    doc = _read_json_dict(_res(case_dir) / "loop_state.json") if case_dir else None
    st = doc.get("stage") if doc else None
    return st.strip() if isinstance(st, str) else ""


def _uses_managed_cluster_exec(seg: list[str]) -> bool:
    clean, _, _ = _strip_redirs(seg)
    cmd, args = _unwrap_head(clean)
    if not cmd:
        return False
    if cmd == "managed_cluster_exec.py":
        return not any(t in {"-h", "--help"} for t in args)
    is_py = cmd.startswith(("python", "pypy")) or cmd == "uv"
    if is_py and any(Path(t).name.casefold() == "managed_cluster_exec.py" for t in args):
        return not any(t in {"-h", "--help"} for t in args)
    return any(_uses_managed_cluster_exec(sub) for sub in _nested_payload_segs(cmd, args))


def check_remote_exec_scope(
    target_nodes: list[str],
    *,
    stage: str,
    role: str,
    allowed_nodes: list[str],
    task_id: str | None = None,
    case_dir: Path | None = None,
) -> C.GuardDecision:
    """Enforce cluster node pool ceiling, stage scope, and S1 task lease ownership (G08)."""
    if stage == C.S0_CONTRACT:
        return _deny(_G08, "Cluster execution is forbidden during S0_CONTRACT")
    if role in C.NO_CLUSTER_ROLES:
        return _deny(_G08, f"Role {role!r} is forbidden from cluster execution")
    req = list(dict.fromkeys(str(n).strip() for n in target_nodes if str(n).strip()))
    if not req:
        return _ALLOW
    leased = {str(n).strip() for n in allowed_nodes if str(n).strip()}
    tid = str(task_id or "").strip()
    is_sub = role in C.ROLES
    if (leased or is_sub or tid) and (bad := sorted(set(req) - leased)):
        return _deny(_G08, f"Nodes {bad} outside allowed {sorted(leased)}")
    if stage == C.S1_PREPARE and (is_sub or tid):
        if not tid:
            return _deny(_G08, "Missing RSI_TASK_ID for S1 remote execution")
        if case_dir is None:
            return _deny(_G08, f"Cannot resolve case_dir for S1 task {tid!r}")
        try:
            owners = {
                n: row["task_id"]
                for n, row in load_node_leases(case_dir).items()
                if row["status"] == "LEASED"
            }
        except C.GateError as exc:
            return _deny(_G08, exc.detail)
        conflicts = {n: owners[n] for n in req if n in owners and owners[n] != tid}
        if conflicts:
            return _deny(_G08, f"Nodes {sorted(conflicts)} leased to {conflicts}, not {tid!r}")
        if unleased := sorted(n for n in req if n not in owners):
            return _deny(_G08, f"Nodes {unleased} are not leased to S1 task {tid!r}")
    return _ALLOW


def _check_kill_args(cmd: str, args: list[str]) -> C.GuardDecision:
    if cmd == "kill":
        i, n = 0, len(args)
        if i < n and args[i] in {"-s", "--signal"} and i + 1 < n:
            i += 2
        elif i < n and (args[i].startswith("--signal=") or _KILL_SIG_RE.match(args[i])):
            i += 1
        i += 1 if (i < n and args[i] == "--") else 0
        pids = args[i:]
        if pids and all(p.isdigit() and int(p) > 0 for p in pids):
            return _ALLOW
        return _deny(_G11, f"POSIX kill requires positive numeric PID(s): kill {' '.join(args)}")
    for t in args:
        if t == "--":
            break
        if t == "--run-tag" or t.startswith("--run-tag="):
            return _deny(_G11, f"Fake --run-tag flag on {cmd} is forbidden")
    pats = _parse_pos(args, _PK_FL if cmd == "pkill" else _KA_FL)
    if not pats:
        return _deny(_G11, f"Unscoped {cmd} without target pattern")
    for pat in pats:
        branches = [b.strip() for b in pat.split("|")]
        if not branches or any(not _TAG_RE.search(b) for b in branches):
            return _deny(_G11, f"Unscoped {cmd} pattern {pat!r} lacks rsi_/run_tag scope")
    return _ALLOW


def check_destructive_command(
    argv: list[str], *, allow_new_frozen_base: bool = False
) -> C.GuardDecision:
    """Block container prune, unscoped process kills, and protected artifact deletion (G11)."""
    toks = [str(t) for t in argv if str(t)]
    if not toks:
        return _ALLOW
    clean, _, w_redirs = _strip_redirs(toks)
    for t in w_redirs:
        name_cf = Path(t).name.casefold()
        if name_cf in _DESTR and not (allow_new_frozen_base and name_cf == "frozen_base.jsonl"):
            return _deny(_G11, f"Redirection truncating protected artifact {t!r} is forbidden")
    cmd, args = _unwrap_head(clean)
    if not cmd:
        return _ALLOW
    for seg in _nested_payload_segs(cmd, args):
        if not (
            d := check_destructive_command(seg, allow_new_frozen_base=allow_new_frozen_base)
        ).allowed:
            return d
    if cmd in {"docker", "podman"}:
        subs = [a.lower() for a in args if not a.startswith("-")]
        s2 = len(subs) >= 2 and subs[0] not in {"run", "exec"} and subs[1] == "prune"
        if subs and (subs[0] == "prune" or s2):
            return _deny(_G11, f"Global container prune is forbidden: {' '.join(toks)}")
    if cmd in {"kill", "pkill", "killall"}:
        return _check_kill_args(cmd, args)
    if cmd == "fuser":
        for a in args:
            if a in {"-k", "--kill"} or (a.startswith("-") and not a.startswith("--") and "k" in a):
                return _deny(_G11, "Unscoped fuser -k is forbidden")
    if "--cleanup-only" in args:
        eq = any(a.startswith("--run-tag=") and a[10:].strip() for a in args)
        sp = any(a == "--run-tag" and b.strip() and b[:1] != "-" for a, b in pairwise(args))
        if not (eq or sp):
            return _deny(_G11, "Cleanup command requires explicit --run-tag value")
    if cmd in {"rm", "unlink", "rmdir", "shred", "truncate"}:
        for a in (x for x in args if not x.startswith("-")):
            cl = a.rstrip("/")
            if cl in {"", "/", "~"}:
                return _deny(_G11, f"Destructive root deletion is forbidden: {' '.join(toks)}")
            bcf, ncf = Path(cl).name.casefold(), cl.replace("\\", "/").casefold()
            bad_p = bcf in (_DESTR | {"rsi_seals", "accuracy"}) or "/rsi_seals/" in ncf
            if bad_p or ncf.endswith("/accuracy"):
                return _deny(_G11, f"Deletion/truncation of protected artifact {a!r} is forbidden")
    return _ALLOW


def _parse_nodes(raw: Any) -> list[str]:
    if isinstance(raw, str):
        return [n.strip() for n in raw.split(",") if n.strip()]
    if isinstance(raw, (list, tuple, set)):
        return [str(n).strip() for n in raw if str(n).strip()]
    return []


def _load_sealed_paths(case_dir: Path, seal_root: Path) -> set[Path]:
    """Return resolved case-local paths currently frozen in external ``.seal.json``."""
    cr = _res(case_dir)
    ls = _read_json_dict(cr / "loop_state.json")
    inst = str(ls.get("case_instance_id") or "").strip() if ls else ""
    if not inst:
        return set()
    try:
        sdir = get_seal_dir(seal_root, inst, create=False)
    except C.GateError:
        return set()
    doc = _read_json_dict(sdir / ".seal.json")
    files = doc.get("files_sha256") if doc else None
    if not isinstance(files, dict):
        return set()
    return {
        cand
        for rel in files
        if isinstance(rel, str)
        and rel.strip()
        and "\x00" not in rel
        and (cand := _res(cr / rel)).is_relative_to(cr)
    }


def _check_frozen_artifact_write(res: Path, *, ctx: dict[str, Any]) -> C.GuardDecision | None:
    """Protect case-root sizing model and frozen approval/recommendation artifacts from subagents."""
    cd = ctx["case_dir"]
    if cd is None or not res.is_relative_to(cr := _res(cd)):
        return None
    role, stage, name_cf = ctx["role"], ctx["stage"], res.name.casefold()
    parts = res.relative_to(cr).parts
    if (
        len(parts) >= 2
        and parts[0].casefold() == "dispatches"
        and parts[1].casefold().startswith("runs-")
    ):
        return _deny(_G05, "Only managed_cluster_exec may register a lease run")
    if res in _load_sealed_paths(cr, ctx["seal_root"]):
        return _deny(_G05, f"Direct write to sealed/frozen artifact {res.name!r} is forbidden")
    if name_cf == "sizing_model_state.json":
        if res.parent == cr:
            return _deny(_G05, "Direct write to case-root sizing_model_state.json is forbidden")
        if role != C.ROLE_SIZING:
            return _deny(_G05, f"Role {role!r} cannot modify sizing_model_state.json")
        return None
    rules = {
        "wave_manifest.json": (C.ROLE_ARCHITECT, C.S2_OPTIMIZE),
        "sizing_recommendation.json": (C.ROLE_SIZING, C.S3_INTEGRATE),
    }
    if name_cf not in rules:
        return None
    req_role, req_stage = rules[name_cf]
    if role != req_role:
        return _deny(_G05, f"Role {role!r} cannot modify {res.name}")
    if stage and stage != req_stage:
        return _deny(_G05, f"{res.name} is frozen outside {req_stage} (stage={stage!r})")
    ls = _read_json_dict(cr / "loop_state.json")
    if (
        len(parts) >= 4
        and parts[0].casefold() == "rounds"
        and (mr := _ROUND_PART_RE.fullmatch(parts[1]))
        and (ma := _ATTEMPT_PART_RE.fullmatch(parts[2]))
        and ls is not None
        and isinstance(r := ls.get("current_round"), int)
        and not isinstance(r, bool)
        and isinstance(a := ls.get("current_attempt"), int)
        and not isinstance(a, bool)
        and r >= 1
        and a >= 1
        and (int(mr.group(1)), int(ma.group(1))) != (r, a)
    ):
        return _deny(_G05, f"Historical {res.name} is frozen (active=r{r}/attempt_{a})")
    if (
        name_cf == "sizing_recommendation.json"
        and (res.parent / "s3_bundle" / "abba_verdict.json").exists()
    ):
        return _deny(_G05, "sizing_recommendation.json is frozen after abba_verdict.json exists")
    return None


def _check_path(raw: str, *, is_write: bool, ctx: dict[str, Any]) -> C.GuardDecision:
    if "\x00" in raw:
        return _deny(_G04, "NUL byte in path is forbidden")
    role, tier, stage, tid = ctx["role"], ctx["tier"], ctx["stage"], ctx["task_id"]
    cd, rr, seal, wt = ctx["case_dir"], ctx["repo_root"], ctx["seal_root"], ctx["worktree"]
    is_sub = role in C.ROLES

    if is_sub and (sd := _seal_deny(raw, role, seal)):
        return sd

    if not is_write:
        if is_sub:
            raw_exp = Path(os.path.expanduser(raw))
            cands = (
                (_res(raw),)
                if raw_exp.is_absolute()
                else tuple(_res(_res(b) / raw_exp) for b in (Path.cwd(), cd, rr) if b is not None)
            )
            for cand in cands:
                if sd := _seal_deny(cand, role, seal):
                    return sd
        return _ALLOW

    if is_readonly_overflow_path(raw):
        return _deny(_G04, f"devin-overflows-* is read-only: {raw}")

    raw_exp = Path(os.path.expanduser(raw))
    raw_res = _res(raw)
    if raw_exp.is_absolute() and _is_external_temp(raw_res, cd, rr):
        res = raw_res
    elif cd and rr:
        try:
            res = resolve_case_path(cd, rr, raw, must_exist=False, allow_readonly_overflow=False)
        except C.GateError as exc:
            return _deny(exc.gate_code, exc.detail)
    else:
        res = raw_res

    if is_sub:
        if sd := _seal_deny(res, role, seal):
            return sd
        if res.name.casefold() in _PROT and not _is_s1_e2e_new_frozen_base(
            res, role=role, stage=stage
        ):
            return _deny(_G05, f"Direct write to protected file {res.name!r} is forbidden")
        if fd := _check_frozen_artifact_write(res, ctx=ctx):
            return fd
        if rr and (res.is_relative_to(_res(rr) / "rsi") or res.is_relative_to(_res(rr) / "tools")):
            return _deny(_G05, f"Direct write under rsi/ or tools/ is forbidden: {res}")
        for b in (cd, rr):
            if (
                b
                and res.is_relative_to(br := _res(b))
                and any(p.casefold() == ".devin" for p in res.relative_to(br).parts)
            ):
                return _deny(_G05, f"Direct write under .devin/ is forbidden: {res}")
        if role == C.ROLE_IO_SCRIBE or tier == C.TIER_LIGHT:
            rel_c = res.relative_to(_res(cd)).parts if (cd and res.is_relative_to(_res(cd))) else ()
            in_wt = bool(rel_c) and rel_c[0].casefold().startswith("wt_")
            in_src = bool(rr) and res.is_relative_to(_res(rr) / "engine_src")
            code_b = {"makefile", "cmakelists.txt", "dockerfile"}
            is_c = res.suffix.casefold() in _CODE_EXTS or res.name.casefold() in code_b
            if is_c or in_wt or in_src:
                return _deny(_G05, f"Light/io_scribe role cannot modify code: {res}")

    if cd and rr:
        return check_worktree_boundary(
            res, role=role, worktree=wt, case_dir=cd, repo_root=rr, task_id=tid
        )
    return _ALLOW


def _resolve_redir_target(raw: str, *, cwd: Path | None, ctx: dict[str, Any]) -> str:
    p = Path(os.path.expanduser(os.path.expandvars(raw)))
    if p.is_absolute():
        return str(p)
    base = cwd or ctx["worktree"] or ctx["case_dir"]
    if base and not (p.parts and p.parts[0].casefold() == "cases"):
        return str((_res(base) / p).resolve(strict=False))
    return raw


def _inspect_segments(
    segs: list[list[str]], *, cwd: Path | None, ctx: dict[str, Any]
) -> C.GuardDecision:
    role, stage = ctx["role"], ctx["stage"]
    is_sub = role in C.ROLES
    allow_new_fb = role == C.ROLE_E2E and stage == C.S1_PREPARE
    devs = {"/dev/null", "/dev/stdout", "/dev/stderr", "-"}
    for seg in segs:
        if is_sub:
            low = [t.lower() for t in seg]
            for i in range(len(low) - 2):
                if low[i] == "-m" and low[i + 1] == "rsi":
                    sub, rest = low[i + 2], low[i + 3 :]
                    if sub == "arch-note" and role != C.ROLE_ARCHITECT:
                        return _deny(_G07, f"Role {role!r} cannot invoke 'rsi arch-note'")
                    kb_w = (
                        sub == "kb"
                        and "index" in rest
                        and "--write" in rest
                        and role != C.ROLE_IO_SCRIBE
                    )
                    if sub in {"stop", "init"} or kb_w:
                        return _deny(_G05, f"Subagent {role!r} cannot invoke 'rsi {sub}'")
                    if sub in {"run-daemon", "resume"}:
                        return _deny(_G10, f"Subagent {role!r} cannot invoke 'rsi {sub}'")
        clean, reads, writes = _strip_redirs(seg)
        if is_sub:
            for tok in (*clean, *reads):
                for cand in tok.split("=", 1) if tok.startswith("-") else (tok,):
                    if sd := _seal_deny(cand, role, ctx["seal_root"]):
                        return sd
            if role == C.ROLE_WORKER and ctx["case_dir"] and ctx["repo_root"]:
                # Exec operands have no access mode. Check their task roots, not
                # arbitrary argument text or shared inputs, for ownership.
                case = _res(ctx["case_dir"])
                for tok in (str(cwd or "."), *clean):
                    key, sep, value = tok.partition("=")
                    raw = value if sep and (key.startswith("-") or key.isidentifier()) else tok
                    path = _resolve_redir_target(raw, cwd=cwd, ctx=ctx)
                    root = _task_root(_res(ctx["repo_root"] / path), case)
                    if root and root != ctx["worktree"]:
                        writes.append(str(root))
            targets = {t for t in writes if t and t not in devs}
            cmd, args = _unwrap_head(clean)
            if cmd in {"rm", "unlink", "rmdir", "shred"}:
                targets.update(_parse_pos(args))
            for target in targets:
                resolved = _resolve_redir_target(target, cwd=cwd, ctx=ctx)
                if not (d := _check_path(resolved, is_write=True, ctx=ctx)).allowed:
                    return d
        if not (dd := check_destructive_command(seg, allow_new_frozen_base=allow_new_fb)).allowed:
            return dd
    return _ALLOW


def _design_command(command: Any) -> bool:
    """S1 design only needs read-only KB queries and self-contained arithmetic."""
    if not isinstance(command, str):
        return False
    lines = command.strip().splitlines()
    if len(lines) == 1:
        return all(
            re.fullmatch(
                r"""python3 -m rsi kb (?:find|route|show)(?: [\w.,:'"=+ -]+)?""", part.strip()
            )
            for part in lines[0].split("&&")
        )
    header = re.fullmatch(r"python3\s+-\s*<<\s*'([A-Za-z_]\w*)'", lines[0]) if lines else None
    if not header or lines[-1] != header[1] or header[1] in lines[1:-1]:
        return False
    try:
        tree = ast.parse("\n".join(lines[1:-1]))
    except (SyntaxError, ValueError, RecursionError):
        return False
    numeric = [
        "abs",
        "all",
        "any",
        "bool",
        "dict",
        "enumerate",
        "filter",
        "float",
        "int",
        "len",
        "list",
        "map",
        "max",
        "min",
        "pow",
        "print",
        "range",
        "reversed",
        "round",
        "set",
        "sorted",
        "str",
        "sum",
        "tuple",
        "zip",
    ]
    for node in ast.walk(tree):
        if isinstance(node, (ast.ImportFrom, ast.ClassDef)):
            return False
        if isinstance(node, ast.alias) and node.name not in {"math", "itertools"}:
            return False
        if isinstance(node, ast.Name) and (
            node.id.startswith("__") or (node.id in vars(builtins) and node.id not in numeric)
        ):
            return False
        if isinstance(node, ast.Attribute) and node.attr.startswith("_"):
            return False
    return True


def check_pre_tool_use(event: dict[str, Any]) -> C.GuardDecision:
    """Unified PreToolUse guard checking G04..G11 in deterministic order."""
    cd = Path(event["case_dir"]) if event.get("case_dir") else None
    role = str(event.get("role") or "").strip()
    stage = str(event.get("stage") or "").strip() or read_case_stage(cd)
    tier = str(event.get("tier") or C.ROLE_TIERS.get(role, "")).strip()
    tid = str(event["task_id"]).strip() if event.get("task_id") else None
    tool = str(event.get("tool_name") or "").strip()
    tl = tool.lower()
    raw_ta = event.get("tool_args")
    targs = raw_ta if isinstance(raw_ta, dict) else {}
    rr = Path(event["repo_root"]) if event.get("repo_root") else None
    sr = Path(event["seal_root"]).expanduser() if event.get("seal_root") else DEFAULT_SEAL_ROOT
    wt = Path(event["worktree"]) if event.get("worktree") else None
    anodes, is_sub = _parse_nodes(event.get("allowed_nodes")), role in C.ROLES

    if is_sub and tl in _SUB_TOOLS:
        return _deny(_G10, f"Subagent {role!r} cannot invoke nested tool {tool!r}")
    if role in C.ZERO_MEMORY_ROLES and (targs.get("resume_id") or targs.get("resume")):
        return _deny(_G07, f"Zero-memory role {role!r} cannot carry resume history")
    if tl in {"arch_note", "arch-note"} and is_sub and role != C.ROLE_ARCHITECT:
        return _deny(_G07, f"Role {role!r} cannot invoke {tool!r}")

    ctx = {
        "role": role,
        "tier": tier,
        "stage": stage,
        "task_id": tid,
        "case_dir": cd,
        "repo_root": rr,
        "seal_root": sr,
        "worktree": wt,
    }
    raw_cmd = targs.get("argv") or targs.get("command") or targs.get("cmd")
    design = role == C.ROLE_ARCHITECT and (
        tid == "s1_architect" or (stage == C.S1_PREPARE and tid != "s1_architect_y0_escalation")
    )
    if design and tl not in _READ_TOOLS | _WRITE_TOOLS:
        if tl == "todo_write":
            return _ALLOW
        cwd = targs.get("workdir") or targs.get("cwd") or cd
        if (
            tl not in _LOCAL_EXEC
            or not cwd
            or _res(cwd) not in {cd, rr}
            or targs.get("argv")
            or not _design_command(raw_cmd)
        ):
            return _deny(
                _G06,
                "S1 design: use only the assigned files, KB queries or inline math (import math/itertools).",
            )
    if tl in _READ_TOOLS or tl in _WRITE_TOOLS:
        ps = [targs.get(k) for k in ("file_path", "path", "target_path", "target", "directory")]
        ps.extend(targs["paths"] if isinstance(targs.get("paths"), (list, tuple)) else ())
        files = [os.fspath(x) for x in ps if isinstance(x, (str, Path)) and str(x).strip()]
        if design:
            if not files or not cd or not rr or tl not in _FILE_READS | _FILE_WRITES:
                return _deny(
                    _G06,
                    "S1 design requires explicit input or delivery paths; no repository searches.",
                )
            for raw in files:
                path = _res(cd / raw)
                if path.parent == cd and path.name in C.S1_DESIGN_OUTPUTS:
                    continue
                if tl in _WRITE_TOOLS:
                    return _deny(_G05, "S1 design may write only the two assigned deliverables.")
                if path.parent == cd and path.name in C.S1_DESIGN_INPUTS:
                    continue
                if is_readonly_overflow_path(raw) and path.is_file():
                    continue
                if path == cd / "dispatches/s1_architect_prompt.md":
                    continue
                if not (path.is_relative_to(rr / "kb/data") and path.suffix == ".json"):
                    return _deny(
                        _G06,
                        "S1 design: read the contract, recon, replay and KB only. Defer source to S2.",
                    )
        for p in files:
            if not (d := _check_path(p, is_write=tl in _WRITE_TOOLS, ctx=ctx)).allowed:
                return d
        return _ALLOW

    nkeys = ("target_nodes", "nodes", "hosts", "node", "host")
    exp_nodes = [n for k in nkeys for n in _parse_nodes(targs.get(k))]
    segs = _split_segments(raw_cmd) if raw_cmd else []
    if tl in _LOCAL_EXEC | _REMOTE_EXEC or segs or exp_nodes:
        wd = targs.get("workdir") or targs.get("cwd")
        cwd = _res(str(wd)) if isinstance(wd, (str, Path)) and str(wd).strip() else None
        if not (sd := _inspect_segments(segs, cwd=cwd, ctx=ctx)).allowed:
            return sd
        ext = [_extract_nodes(seg) for seg in segs]
        if tl in _REMOTE_EXEC or exp_nodes or any(f for f, _ in ext):
            nodes = [*exp_nodes, *(n for _, ns in ext for n in ns)]
            if is_sub and (role == C.ROLE_IO_SCRIBE or tier == C.TIER_LIGHT):
                return _deny(_G05, "Light/io_scribe role cannot connect to cluster nodes")
            if not nodes and any(_uses_managed_cluster_exec(seg) for seg in segs):
                if anodes:
                    nodes = list(anodes)
                elif is_sub:
                    return _deny(_G08, "managed_cluster_exec.py requires non-empty target nodes")
            return check_remote_exec_scope(
                nodes,
                stage=stage,
                role=role,
                allowed_nodes=anodes,
                task_id=tid,
                case_dir=cd,
            )
    return _ALLOW


def install_pretooluse_hook_config(target_dir: Path, repo_root: Path) -> Path:
    """Install (idempotently) the RSI PreToolUse hook into ``<target_dir>/.devin/config.json``."""
    tr, rr = _res(target_dir), _res(repo_root)
    cdir, cpath = tr / ".devin", tr / ".devin" / "config.json"
    if cdir.is_symlink() or cpath.is_symlink():
        raise C.GateError(_G04, f"Refusing hook config write through symlink: {cpath}")
    cdir.mkdir(parents=True, exist_ok=True)
    pkg = str(Path(__file__).resolve().parent.parent)
    py_p = [str(rr), pkg] if (rr / "rsi").is_dir() and str(rr) != pkg else [pkg]
    pp, py = shlex.quote(os.pathsep.join(py_p)), shlex.quote(sys.executable)
    cmd = f"PYTHONPATH={pp} {py} -m rsi.hooks_guard --repo-root {shlex.quote(str(rr))}"
    doc: dict[str, Any] = {}
    if cpath.is_file():
        with contextlib.suppress(OSError, json.JSONDecodeError):
            if isinstance(ld := json.loads(cpath.read_text("utf-8")), dict):
                doc = ld
    hooks = doc.get("hooks") if isinstance(doc.get("hooks"), dict) else {}
    pre = hooks.get("PreToolUse") if isinstance(hooks.get("PreToolUse"), list) else []

    kept = []
    for it in pre:
        hs = it.get("hooks") if isinstance(it, dict) else None
        cmds = [str(h.get("command", "")) for h in (hs or []) if isinstance(h, dict)]
        if not (isinstance(hs, list) and any("rsi.hooks_guard" in c for c in cmds)):
            kept.append(it)
    hooks["PreToolUse"] = [*kept, {"matcher": ".*", "hooks": [{"type": "command", "command": cmd}]}]
    doc.setdefault("version", 1)
    doc["hooks"] = hooks
    return atomic_write_json(cpath, doc, indent=2)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for agent PreToolUse hooks (exit 0=allow, exit 2=block)."""
    p = argparse.ArgumentParser(prog="python3 -m rsi.hooks_guard")
    for fl in ("--event-json", "--repo-root", "--case-dir"):
        p.add_argument(fl, default=None)
    args = p.parse_args(list(argv) if argv is not None else None)

    def _err(msg: str, gate: str = _G04) -> int:
        sys.stderr.write(f"[{gate}] {msg}\n")
        sys.stderr.flush()
        return 2

    raw = (args.event_json if args.event_json is not None else sys.stdin.read()).strip()
    if not raw:
        return _err("Empty PreToolUse event JSON")
    try:
        is_f = args.event_json is not None and not raw.startswith("{")
        cf = Path(raw).expanduser() if is_f else None
        payload = json.loads(cf.read_text("utf-8") if (cf and cf.is_file()) else raw)
    except (OSError, json.JSONDecodeError) as exc:
        return _err(f"Invalid PreToolUse event JSON: {exc}")
    if not isinstance(payload, dict):
        return _err("PreToolUse event payload must be a JSON object")

    targs = payload.get("tool_input") if payload.get("tool_args") is None else payload["tool_args"]
    if isinstance(targs, str):
        try:
            targs = json.loads(targs)
        except json.JSONDecodeError as exc:
            return _err(f"Invalid tool_input/tool_args JSON: {exc}")
    if targs is not None and not isinstance(targs, dict):
        return _err("tool_input/tool_args must be a JSON object")

    ev = lambda ek, pk: os.environ.get(ek, "").strip() or str(payload.get(pk) or "").strip()
    role, cid = ev(C.ENV_ROLE, "role"), ev(C.ENV_CASE_ID, "case_id")
    wt = Path(w).expanduser() if (w := ev(C.ENV_WORKTREE, "worktree")) else None
    rc = (args.case_dir or "").strip() or ev("RSI_CASE_DIR", "case_dir")
    rr_s = (args.repo_root or "").strip() or ev("RSI_REPO_ROOT", "repo_root")
    log_paths = (
        os.environ.get(C.ENV_ENGINE_LOG_DIR, "").strip() or None,
        os.environ.get(C.ENV_CLIENT_RAW_DIR, "").strip() or None,
    )
    cd = resolve_case_dir(
        case_dir=rc or None,
        case_id=cid or None,
        repo_root=rr_s or None,
        worktree=wt,
        log_paths=log_paths,
    )
    if rr_s:
        rr = _res(rr_s)
    elif cd is not None and cd.parent.name == "cases":
        rr = cd.parent.parent
    else:
        rr = Path(__file__).resolve().parent.parent
    if cd is None and cid:
        cand, cwd_r = rr / "cases" / cid, Path.cwd().resolve(strict=False)
        cd = cand if cand.is_dir() else (cwd_r if cwd_r.name == cid else cand)

    stage = ev("RSI_STAGE", "stage") or read_case_stage(cd)

    raw_seal = ev("RSI_SEAL_ROOT", "seal_root")
    an_s = os.environ.get(C.ENV_ALLOWED_NODES, payload.get("allowed_nodes"))
    tname = str(payload.get("tool_name") or payload.get("tool") or "").strip()
    seal_s = str(Path(raw_seal).expanduser() if raw_seal else DEFAULT_SEAL_ROOT)
    ev_doc: dict[str, Any] = {"role": role, "stage": stage, "tool_name": tname, "seal_root": seal_s}
    ev_doc |= {"repo_root": str(rr), "tier": ev(C.ENV_TIER, "tier") or C.ROLE_TIERS.get(role, "")}
    ev_doc |= {"task_id": ev(C.ENV_TASK_ID, "task_id") or None, "case_dir": str(cd) if cd else None}
    ev_doc |= {"worktree": str(wt) if wt else None, "allowed_nodes": _parse_nodes(an_s)}
    ev_doc["tool_args"] = targs if isinstance(targs, dict) else {}
    dec = check_pre_tool_use(ev_doc)
    if dec.allowed:
        sys.stdout.write(json.dumps(dec.to_dict(), ensure_ascii=False) + "\n")
        sys.stdout.flush()
        return 0
    return _err(dec.message, dec.gate_code or _G04)


if __name__ == "__main__":
    sys.exit(main())
