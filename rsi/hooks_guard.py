"""PreToolUse structured security guard enforcing gates G04..G11.

Zero fragile natural-language shell regexes: all checks operate on structured
tool arguments, canonicalized paths, and lexical argv tokens.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shlex
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from rsi.contracts import (
    ENV_ALLOWED_NODES,
    ENV_CASE_ID,
    ENV_ROLE,
    ENV_TASK_ID,
    ENV_TIER,
    ENV_WORKTREE,
    G04_PATH_BOUNDS_OR_SYMLINK,
    G05_PROTECTED_FILE_WRITE,
    G06_KERNEL_SOURCE_READ_BLOCKED,
    G07_ARCH_NOTE_ISOLATION,
    G08_NODE_LEASE_VIOLATION,
    G09_WORKTREE_CROSS_WRITE,
    G10_SUBAGENT_NESTING_BLOCKED,
    G11_DESTRUCTIVE_CMD_FORBIDDEN,
    NO_CLUSTER_ROLES,
    ROLE_ARCHITECT,
    ROLE_IO_SCRIBE,
    ROLE_TIERS,
    ROLE_WORKER,
    ROLES,
    S0_CONTRACT,
    TIER_LIGHT,
    ZERO_MEMORY_ROLES,
    GateError,
    GuardDecision,
)
from rsi.paths import DEFAULT_SEAL_ROOT, is_readonly_overflow_path, resolve_case_path

_SUBAGENT_TOOLS = frozenset(
    {"run_subagent", "task", "dispatch_agent", "spawn_subagent", "agent", "subagent"}
)
_READ_TOOLS = frozenset(
    {
        "read",
        "read_file",
        "view",
        "grep",
        "search",
        "find_file_by_name",
        "glob",
        "ls",
        "list_dir",
        "notebook_read",
        "code_search",
    }
)
_WRITE_TOOLS = frozenset(
    {
        "write",
        "write_file",
        "edit",
        "edit_file",
        "multi_edit",
        "patch",
        "apply_patch",
        "create_file",
        "delete",
        "delete_file",
        "remove",
        "notebook_edit",
    }
)
_EXEC_TOOLS = frozenset(
    {"exec", "bash", "shell", "run_command", "terminal", "ssh", "remote_exec", "cluster_exec"}
)
_REMOTE_TOOL_NAMES = frozenset({"ssh", "remote_exec", "cluster_exec"})

_PROTECTED_WRITE_FILENAMES = frozenset(
    {
        "case_spec.json",
        "loop_state.json",
        "e2e_ledger.jsonl",
        "audit_receipt.json",
        "frozen_base.jsonl",
        "stop_state.json",
        ".seal.json",
        ".audit_tokens.json",
        ".hmac.key",
    }
)
_DESTRUCTIVE_PROTECTED_NAMES = frozenset(
    {
        "frozen_base.jsonl",
        "e2e_ledger.jsonl",
        "case_spec.json",
        "loop_state.json",
        "audit_receipt.json",
        ".seal.json",
        ".audit_tokens.json",
    }
)
_CODE_EXTENSIONS = frozenset(
    {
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
)
_CODE_BASENAMES = frozenset({"makefile", "cmakelists.txt", "dockerfile"})
_SHELL_SEPARATORS = frozenset({"&&", "||", ";", "|", "&"})
_REDIRECT_OPS = frozenset({">", ">>", ">|", "1>", "1>>", "&>"})
_WRAPPER_COMMANDS = frozenset({"sudo", "env", "nohup", "nice", "time", "stdbuf", "xargs"})
_SSH_FLAGS_WITH_ARG = frozenset(
    {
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
)
_REMOTE_EXEC_BINS = frozenset(
    {"ssh", "scp", "srun", "sbatch", "pdsh", "clush", "kubectl", "docker", "podman"}
)


def _allow() -> GuardDecision:
    return GuardDecision(allowed=True, gate_code=None, message="")


def _deny(gate_code: str, message: str) -> GuardDecision:
    return GuardDecision(allowed=False, gate_code=gate_code, message=message)


def _split_command_segments(command: str | list[str]) -> list[list[str]]:
    """Lexically split a shell command string or argv into individual command segments."""
    if isinstance(command, (list, tuple)):
        tokens = [str(t) for t in command if str(t)]
    else:
        raw = str(command).strip()
        if not raw:
            return []
        try:
            lexer = shlex.shlex(raw, posix=True, punctuation_chars=";&|>")
            lexer.whitespace_split = True
            tokens = list(lexer)
        except ValueError:
            tokens = raw.split()

    segments: list[list[str]] = []
    current: list[str] = []
    for tok in tokens:
        if tok in _SHELL_SEPARATORS:
            if current:
                segments.append(current)
                current = []
        else:
            current.append(tok)
    if current:
        segments.append(current)
    return segments


def _unwrap_command_head(tokens: list[str]) -> tuple[str, list[str]]:
    """Skip leading KEY=VAL env assignments and benign command wrappers."""
    idx = 0
    n = len(tokens)
    while idx < n:
        tok = tokens[idx]
        if "=" in tok and not tok.startswith("-") and tok.split("=", 1)[0].isidentifier():
            idx += 1
            continue
        base = Path(tok).name.lower()
        if base in _WRAPPER_COMMANDS:
            idx += 1
            # Skip wrapper flags (e.g. env -u VAR, nice -n 10, sudo -E).
            while idx < n and tokens[idx].startswith("-"):
                flag = tokens[idx]
                idx += 1
                if flag in {"-n", "-u", "-C", "-g", "-i", "-o", "-e", "-P", "-L"} and idx < n:
                    idx += 1
            continue
        if base == "timeout":
            idx += 1
            while idx < n and tokens[idx].startswith("-"):
                idx += 1
            if idx < n:
                idx += 1  # duration argument
            continue
        break
    if idx >= n:
        return "", []
    return Path(tokens[idx]).name.lower(), tokens[idx + 1 :]


def _is_inside_seal_root(raw_path: str | Path, seal_root: Path) -> bool:
    raw_str = os.fspath(raw_path)
    expanded = Path(os.path.expanduser(raw_str))
    seal_real = seal_root.expanduser().resolve(strict=False)
    seal_cf = str(seal_real).casefold()
    if expanded.is_absolute():
        cand_cf = str(expanded.resolve(strict=False)).casefold()
        if cand_cf == seal_cf or cand_cf.startswith(seal_cf + os.sep):
            return True
    norm_cf = raw_str.replace("\\", "/").casefold()
    return "/.config/devin/rsi_seals" in norm_cf or norm_cf.endswith("rsi_seals")


def _is_protected_kernel_source(resolved: Path, repo_root: Path | None) -> bool:
    if repo_root is None:
        return False
    repo_real = repo_root.expanduser().resolve(strict=False)
    rsi_dir = repo_real / "rsi"
    if not resolved.is_relative_to(rsi_dir):
        return False
    # Allow reading role handbooks under rsi/handbook/*.md.
    handbook_dir = rsi_dir / "handbook"
    if resolved.is_relative_to(handbook_dir) and resolved.suffix.casefold() == ".md":
        return False
    if resolved == rsi_dir:
        return True
    return resolved.suffix.casefold() == ".py" or resolved.is_dir()


def _is_code_path(resolved: Path, case_dir: Path | None, repo_root: Path | None) -> bool:
    name_cf = resolved.name.casefold()
    if name_cf in _CODE_BASENAMES or resolved.suffix.casefold() in _CODE_EXTENSIONS:
        return True
    if case_dir is not None:
        case_real = case_dir.expanduser().resolve(strict=False)
        if resolved.is_relative_to(case_real):
            rel = resolved.relative_to(case_real).parts
            if rel and rel[0].casefold().startswith("wt_"):
                return True
    if repo_root is not None:
        repo_real = repo_root.expanduser().resolve(strict=False)
        for code_dir in ("rsi", "tools", "engine_src"):
            if resolved.is_relative_to(repo_real / code_dir):
                return True
    return False


def _extract_paths_from_tool_args(tool_args: dict[str, Any]) -> list[str]:
    found: list[str] = []
    for key in ("file_path", "path", "target_path", "target", "directory"):
        val = tool_args.get(key)
        if isinstance(val, (str, Path)) and str(val).strip():
            found.append(os.fspath(val))
    raw_list = tool_args.get("paths")
    if isinstance(raw_list, (list, tuple)):
        for item in raw_list:
            if isinstance(item, (str, Path)) and str(item).strip():
                found.append(os.fspath(item))
    return found


def _extract_nodes_from_argv(argv: list[str]) -> tuple[bool, list[str]]:
    """Detect whether *argv* invokes remote cluster execution and extract target nodes."""
    cmd, args = _unwrap_command_head(argv)
    if not cmd:
        return False, []

    nodes: list[str] = []
    is_remote = cmd in _REMOTE_EXEC_BINS

    # Check scripts like managed_cluster_exec.py, engine_launch.sh, client_bench.sh.
    for tok in argv:
        base = Path(tok).name.casefold()
        if base in {"managed_cluster_exec.py", "engine_launch.sh", "client_bench.sh"}:
            is_remote = True

    # Parse --nodes / --node / --hosts / --host / --nodelist / -w flags.
    i = 0
    while i < len(args):
        tok = args[i]
        matched_flag = False
        for flag in ("--nodes", "--node", "--hosts", "--host", "--nodelist"):
            if tok == flag and i + 1 < len(args):
                nodes.extend(p.strip() for p in args[i + 1].split(",") if p.strip())
                is_remote = True
                i += 2
                matched_flag = True
                break
            if tok.startswith(flag + "="):
                val = tok.split("=", 1)[1]
                nodes.extend(p.strip() for p in val.split(",") if p.strip())
                is_remote = True
                i += 1
                matched_flag = True
                break
        if matched_flag:
            continue
        if cmd in {"srun", "sbatch", "pdsh", "clush"} and tok == "-w" and i + 1 < len(args):
            nodes.extend(p.strip() for p in args[i + 1].split(",") if p.strip())
            is_remote = True
            i += 2
            continue
        i += 1

    # Parse ssh target host positional argument.
    if cmd == "ssh":
        j = 0
        while j < len(args):
            tok = args[j]
            if tok == "--":
                j += 1
                break
            if tok.startswith("-"):
                j += 2 if tok in _SSH_FLAGS_WITH_ARG else 1
                continue
            host = tok.rsplit("@", 1)[-1].strip()
            if host:
                nodes.append(host)
            break
    elif cmd == "scp":
        for tok in args:
            if not tok.startswith("-") and ":" in tok:
                host_part = tok.split(":", 1)[0]
                if host_part and "/" not in host_part:
                    nodes.append(host_part.rsplit("@", 1)[-1].strip())

    return is_remote, nodes


def _extract_ssh_remote_cmd(args: list[str]) -> list[str]:
    """Extract the remote command tokens following the target host in an ``ssh`` argv."""
    j = 0
    while j < len(args):
        tok = args[j]
        if tok == "--":
            j += 1
            break
        if tok.startswith("-"):
            j += 2 if tok in _SSH_FLAGS_WITH_ARG else 1
            continue
        return args[j + 1 :]
    if j < len(args):
        return args[j + 1 :]
    return []


def check_worktree_boundary(
    target_path: Path,
    *,
    role: str,
    worktree: Path | None,
    case_dir: Path,
    repo_root: Path,
    task_id: str | None = None,
) -> GuardDecision:
    """Enforce worktree isolation (G09) for concurrent worker writes."""
    target_real = Path(target_path).expanduser().resolve(strict=False)
    case_real = Path(case_dir).expanduser().resolve(strict=False)
    wt_real = Path(worktree).expanduser().resolve(strict=False) if worktree else None

    if role != ROLE_WORKER:
        # Even for non-worker roles bound to a specific worktree, block writing another wt_*.
        if wt_real is not None and target_real.is_relative_to(case_real):
            rel = target_real.relative_to(case_real).parts
            if (
                rel
                and rel[0].casefold().startswith("wt_")
                and not target_real.is_relative_to(wt_real)
            ):
                return _deny(
                    G09_WORKTREE_CROSS_WRITE,
                    f"Write to foreign worktree {rel[0]} is forbidden (bound to {wt_real.name})",
                )
        return _allow()

    effective_task_id = task_id
    if not effective_task_id and wt_real is not None and wt_real.name.startswith("wt_"):
        effective_task_id = wt_real.name[3:]

    # Zone A: worker's own isolated worktree.
    if wt_real is not None and target_real.is_relative_to(wt_real):
        return _allow()

    # Zone B: worker's own module_runs/<task_id>/ output directory.
    if target_real.is_relative_to(case_real):
        rel_parts = target_real.relative_to(case_real).parts
        if rel_parts and rel_parts[0].casefold().startswith("wt_"):
            return _deny(
                G09_WORKTREE_CROSS_WRITE,
                f"Worker cross-worktree write blocked: {target_real} (allowed worktree: {wt_real})",
            )
        folded_parts = [p.casefold() for p in rel_parts]
        if "module_runs" in folded_parts and effective_task_id:
            idx = folded_parts.index("module_runs")
            if idx + 1 < len(rel_parts):
                if rel_parts[idx + 1].casefold() == effective_task_id.casefold():
                    return _allow()
                return _deny(
                    G09_WORKTREE_CROSS_WRITE,
                    f"Worker write into foreign task dir module_runs/{rel_parts[idx + 1]} blocked",
                )

    return _deny(
        G09_WORKTREE_CROSS_WRITE,
        f"Worker write target {target_real} is outside RSI_WORKTREE ({wt_real}) "
        f"and own module_runs/{effective_task_id or '<task_id>'}",
    )


def check_remote_exec_scope(
    target_nodes: list[str],
    *,
    stage: str,
    role: str,
    allowed_nodes: list[str],
) -> GuardDecision:
    """Enforce cluster node lease and stage scope (G08)."""
    if stage == S0_CONTRACT:
        return _deny(
            G08_NODE_LEASE_VIOLATION,
            "Cluster execution is strictly forbidden during S0_CONTRACT",
        )
    if role in NO_CLUSTER_ROLES:
        return _deny(
            G08_NODE_LEASE_VIOLATION,
            f"Role {role!r} is forbidden from executing remote cluster commands",
        )

    requested = [str(n).strip() for n in target_nodes if str(n).strip()]
    leased = {str(n).strip() for n in allowed_nodes if str(n).strip()}
    if not requested:
        return _allow()

    unauthorized = sorted(set(requested) - leased)
    if unauthorized:
        return _deny(
            G08_NODE_LEASE_VIOLATION,
            f"Target nodes {unauthorized} are outside leased RSI_ALLOWED_NODES {sorted(leased)}",
        )
    return _allow()


def check_destructive_command(argv: list[str]) -> GuardDecision:
    """Block global container prune, unscoped process kills, and protected artifact deletion."""
    tokens = [str(t) for t in argv if str(t)]
    if not tokens:
        return _allow()

    # Handle redirection tokens embedded directly in argv.
    for idx, tok in enumerate(tokens):
        if tok in _REDIRECT_OPS and idx + 1 < len(tokens):
            redir_name = Path(tokens[idx + 1]).name.casefold()
            if redir_name in _DESTRUCTIVE_PROTECTED_NAMES:
                return _deny(
                    G11_DESTRUCTIVE_CMD_FORBIDDEN,
                    f"Redirection truncating protected artifact {redir_name!r} is forbidden",
                )

    cmd, args = _unwrap_command_head(tokens)
    if not cmd:
        return _allow()

    # Recursively inspect shell -c and ssh remote subcommands.
    if cmd in {"sh", "bash", "zsh"}:
        for idx, tok in enumerate(args):
            if tok in {"-c", "-lc"} and idx + 1 < len(args):
                for sub_seg in _split_command_segments(args[idx + 1]):
                    sub_dec = check_destructive_command(sub_seg)
                    if not sub_dec.allowed:
                        return sub_dec
    if cmd == "ssh":
        remote_tokens = _extract_ssh_remote_cmd(args)
        if remote_tokens:
            remote_raw = " ".join(remote_tokens) if len(remote_tokens) == 1 else remote_tokens
            for sub_seg in _split_command_segments(remote_raw):
                sub_dec = check_destructive_command(sub_seg)
                if not sub_dec.allowed:
                    return sub_dec

    # 1. docker / podman * prune (subcommand position 0 or 1, avoiding false positives on run/exec)
    if cmd in {"docker", "podman"}:
        subcommands = [a.lower() for a in args if not a.startswith("-")]
        if subcommands and (
            subcommands[0] == "prune"
            or (
                len(subcommands) >= 2
                and subcommands[0] not in {"run", "exec"}
                and subcommands[1] == "prune"
            )
        ):
            return _deny(
                G11_DESTRUCTIVE_CMD_FORBIDDEN,
                f"Global container prune is forbidden: {' '.join(tokens)}",
            )

    # 2. Unscoped global kill / pkill / killall / fuser -k / cleanup-only without --run-tag
    has_run_tag = any(
        a == "--run-tag" or a.startswith("--run-tag=") or "--run-tag" in a for a in args
    )
    if cmd in {"pkill", "killall", "kill"} and not has_run_tag:
        return _deny(
            G11_DESTRUCTIVE_CMD_FORBIDDEN,
            f"Unscoped process termination ({cmd}) without --run-tag is forbidden",
        )
    has_fuser_kill = any(
        a in {"-k", "--kill"} or (a.startswith("-") and not a.startswith("--") and "k" in a[1:])
        for a in args
    )
    if cmd == "fuser" and has_fuser_kill and not has_run_tag:
        return _deny(
            G11_DESTRUCTIVE_CMD_FORBIDDEN,
            "Unscoped fuser -k without --run-tag is forbidden",
        )
    if "--cleanup-only" in args and not has_run_tag:
        return _deny(
            G11_DESTRUCTIVE_CMD_FORBIDDEN,
            "Cleanup command requires explicit --run-tag scoping",
        )

    # 3. Deletion or truncation of protected read-only baseline / ledger / sealed files
    if cmd in {"rm", "unlink", "rmdir", "shred", "truncate"}:
        for arg in args:
            if arg.startswith("-"):
                continue
            cleaned = arg.rstrip("/")
            if cleaned in {"", "/", "~"}:
                return _deny(
                    G11_DESTRUCTIVE_CMD_FORBIDDEN,
                    f"Destructive root deletion is forbidden: {' '.join(tokens)}",
                )
            base_cf = Path(cleaned).name.casefold()
            norm_cf = cleaned.replace("\\", "/").casefold()
            if (
                base_cf in _DESTRUCTIVE_PROTECTED_NAMES
                or base_cf == "rsi_seals"
                or "/rsi_seals/" in norm_cf
                or norm_cf.endswith("/accuracy")
                or base_cf == "accuracy"
            ):
                return _deny(
                    G11_DESTRUCTIVE_CMD_FORBIDDEN,
                    f"Deletion or truncation of protected artifact {arg!r} is forbidden",
                )

    return _allow()


def _parse_allowed_nodes(raw: Any) -> list[str]:
    if isinstance(raw, str):
        return [n.strip() for n in raw.split(",") if n.strip()]
    if isinstance(raw, (list, tuple, set)):
        return [str(n).strip() for n in raw if str(n).strip()]
    return []


def _check_rsi_cli_segment(seg: list[str], *, role: str) -> GuardDecision | None:
    """Inspect ``python -m rsi <subcmd>`` invocations for role isolation."""
    lowered = [t.lower() for t in seg]
    for idx in range(len(lowered) - 2):
        if lowered[idx] == "-m" and lowered[idx + 1] == "rsi":
            subcmd = lowered[idx + 2]
            if subcmd == "arch-note" and role in ROLES and role != ROLE_ARCHITECT:
                return _deny(
                    G07_ARCH_NOTE_ISOLATION,
                    f"Role {role!r} is forbidden from invoking 'rsi arch-note'",
                )
            if subcmd == "stop" and role in ROLES:
                return _deny(
                    G05_PROTECTED_FILE_WRITE,
                    f"Subagent role {role!r} is forbidden from invoking 'rsi stop'",
                )
    return None


def _check_path_access(
    raw_path: str,
    *,
    is_write: bool,
    role: str,
    tier: str,
    task_id: str | None,
    case_dir: Path | None,
    repo_root: Path | None,
    seal_root: Path,
    worktree: Path | None,
) -> GuardDecision:
    is_subagent = role in ROLES

    # 1. External seal_root protection (G07 for architect_notes.md by non-architect, else G06).
    if is_subagent and _is_inside_seal_root(raw_path, seal_root):
        if Path(raw_path).name.casefold() == "architect_notes.md" and role != ROLE_ARCHITECT:
            return _deny(
                G07_ARCH_NOTE_ISOLATION,
                f"Role {role!r} is forbidden from accessing architect_notes.md",
            )
        return _deny(
            G06_KERNEL_SOURCE_READ_BLOCKED,
            f"Direct access to external seal directory is forbidden: {raw_path}",
        )

    # 2. Temporary read-only devin-overflows-* whitelist.
    if is_readonly_overflow_path(raw_path):
        if is_write:
            return _deny(
                G04_PATH_BOUNDS_OR_SYMLINK,
                f"devin-overflows-* directory is read-only: {raw_path}",
            )
        if case_dir is not None and repo_root is not None:
            try:
                resolve_case_path(
                    case_dir,
                    repo_root,
                    raw_path,
                    must_exist=False,
                    allow_readonly_overflow=True,
                )
            except GateError as exc:
                return _deny(exc.gate_code, exc.detail)
        return _allow()

    # 3. Canonical path resolution & sandbox bounds (G04).
    if case_dir is not None and repo_root is not None:
        try:
            resolved = resolve_case_path(
                case_dir,
                repo_root,
                raw_path,
                must_exist=False,
                allow_readonly_overflow=not is_write,
            )
        except GateError as exc:
            return _deny(exc.gate_code, exc.detail)
    else:
        resolved = Path(os.path.expanduser(raw_path)).resolve(strict=False)

    # 4. Protected microkernel source rsi/*.py (G06).
    if is_subagent and _is_protected_kernel_source(resolved, repo_root):
        return _deny(
            G06_KERNEL_SOURCE_READ_BLOCKED,
            f"Direct access to protected microkernel source is forbidden: {resolved}",
        )

    if not is_write:
        return _allow()

    # 5. Protected state files & light/io_scribe write restrictions (G05).
    if is_subagent:
        if resolved.name.casefold() in _PROTECTED_WRITE_FILENAMES:
            return _deny(
                G05_PROTECTED_FILE_WRITE,
                f"Non-kernel direct write to protected file {resolved.name!r} is forbidden",
            )
        if repo_root is not None:
            repo_real = repo_root.expanduser().resolve(strict=False)
            if resolved.is_relative_to(repo_real / "rsi"):
                return _deny(
                    G05_PROTECTED_FILE_WRITE,
                    f"Direct write under rsi/ is forbidden: {resolved}",
                )
        for root_base in (case_dir, repo_root):
            if root_base is not None:
                base_real = root_base.expanduser().resolve(strict=False)
                if resolved.is_relative_to(base_real) and any(
                    part.casefold() == ".devin" for part in resolved.relative_to(base_real).parts
                ):
                    return _deny(
                        G05_PROTECTED_FILE_WRITE,
                        f"Direct write under .devin/ hook config is forbidden: {resolved}",
                    )
        if (role == ROLE_IO_SCRIBE or tier == TIER_LIGHT) and _is_code_path(
            resolved, case_dir, repo_root
        ):
            return _deny(
                G05_PROTECTED_FILE_WRITE,
                f"Light/io_scribe role is forbidden from modifying code: {resolved}",
            )

    # 6. Worktree boundary check (G09).
    if case_dir is not None and repo_root is not None:
        wt_dec = check_worktree_boundary(
            resolved,
            role=role,
            worktree=worktree,
            case_dir=case_dir,
            repo_root=repo_root,
            task_id=task_id,
        )
        if not wt_dec.allowed:
            return wt_dec

    return _allow()


def check_pre_tool_use(event: dict[str, Any]) -> GuardDecision:
    """Unified PreToolUse guard checking G04..G11 in deterministic order."""
    role = str(event.get("role") or "").strip()
    tier = str(event.get("tier") or ROLE_TIERS.get(role, "")).strip()
    stage = str(event.get("stage") or "").strip()
    task_id = str(event["task_id"]).strip() if event.get("task_id") else None
    tool_name = str(event.get("tool_name") or "").strip()
    tool_lower = tool_name.lower()
    tool_args = event.get("tool_args") if isinstance(event.get("tool_args"), dict) else {}

    case_dir = Path(event["case_dir"]) if event.get("case_dir") else None
    repo_root = Path(event["repo_root"]) if event.get("repo_root") else None
    seal_root = (
        Path(event["seal_root"]).expanduser() if event.get("seal_root") else DEFAULT_SEAL_ROOT
    )
    worktree = Path(event["worktree"]) if event.get("worktree") else None
    allowed_nodes = _parse_allowed_nodes(event.get("allowed_nodes"))
    is_subagent = role in ROLES

    # 1. Nested subagent invocation blocked (G10).
    if is_subagent and tool_lower in _SUBAGENT_TOOLS:
        return _deny(
            G10_SUBAGENT_NESTING_BLOCKED,
            f"Subagent role {role!r} cannot invoke nested dispatch tool {tool_name!r}",
        )

    # 2. Zero-memory role resume guard (G07).
    if role in ZERO_MEMORY_ROLES and (tool_args.get("resume_id") or tool_args.get("resume")):
        return _deny(
            G07_ARCH_NOTE_ISOLATION,
            f"Zero-memory role {role!r} cannot carry resume history",
        )

    # 3. Direct arch-note tool call check (G07).
    if tool_lower in {"arch_note", "arch-note"} and is_subagent and role != ROLE_ARCHITECT:
        return _deny(
            G07_ARCH_NOTE_ISOLATION,
            f"Role {role!r} is forbidden from invoking {tool_name!r}",
        )

    # 4. File read / write tools.
    if tool_lower in _READ_TOOLS or tool_lower in _WRITE_TOOLS:
        is_write = tool_lower in _WRITE_TOOLS
        for raw_p in _extract_paths_from_tool_args(tool_args):
            dec = _check_path_access(
                raw_p,
                is_write=is_write,
                role=role,
                tier=tier,
                task_id=task_id,
                case_dir=case_dir,
                repo_root=repo_root,
                seal_root=seal_root,
                worktree=worktree,
            )
            if not dec.allowed:
                return dec
        return _allow()

    # 5. Shell / remote execution tools.
    is_exec = tool_lower in _EXEC_TOOLS
    explicit_nodes: list[str] = []
    for nkey in ("target_nodes", "nodes", "hosts"):
        if tool_args.get(nkey):
            explicit_nodes.extend(_parse_allowed_nodes(tool_args[nkey]))
    for nkey in ("node", "host"):
        val = tool_args.get(nkey)
        if isinstance(val, str) and val.strip():
            explicit_nodes.append(val.strip())

    raw_cmd = tool_args.get("argv") or tool_args.get("command") or tool_args.get("cmd")
    segments = _split_command_segments(raw_cmd) if raw_cmd else []

    if is_exec or segments or explicit_nodes:
        any_remote = tool_lower in _REMOTE_TOOL_NAMES or bool(explicit_nodes)
        collected_nodes = list(explicit_nodes)

        for seg in segments:
            # Check `python -m rsi arch-note` / `stop`
            cli_dec = _check_rsi_cli_segment(seg, role=role)
            if cli_dec is not None:
                return cli_dec

            # Check destructive command (G11) first on delete/prune/kill.
            destr_dec = check_destructive_command(seg)
            if not destr_dec.allowed:
                return destr_dec

            # Check tokens referencing seal_root or rsi/*.py or protected write targets.
            if is_subagent:
                for idx, tok in enumerate(seg):
                    path_candidates = [tok]
                    if "=" in tok and tok.startswith("-"):
                        path_candidates.append(tok.split("=", 1)[1])
                    for cand_tok in path_candidates:
                        if _is_inside_seal_root(cand_tok, seal_root):
                            if (
                                Path(cand_tok).name.casefold() == "architect_notes.md"
                                and role != ROLE_ARCHITECT
                            ):
                                return _deny(
                                    G07_ARCH_NOTE_ISOLATION,
                                    f"Role {role!r} cannot access architect_notes.md",
                                )
                            return _deny(
                                G06_KERNEL_SOURCE_READ_BLOCKED,
                                f"Command references external seal_root: {cand_tok}",
                            )
                        if repo_root is not None and not cand_tok.startswith("-"):
                            norm_tok = cand_tok.replace("\\", "/")
                            if norm_tok.endswith(".py") and (
                                norm_tok.startswith("rsi/") or "/rsi/" in norm_tok
                            ):
                                cand_dec = _check_path_access(
                                    cand_tok,
                                    is_write=False,
                                    role=role,
                                    tier=tier,
                                    task_id=task_id,
                                    case_dir=case_dir,
                                    repo_root=repo_root,
                                    seal_root=seal_root,
                                    worktree=worktree,
                                )
                                if not cand_dec.allowed:
                                    return cand_dec
                    if tok in _REDIRECT_OPS and idx + 1 < len(seg):
                        redir_target = seg[idx + 1]
                        redir_dec = _check_path_access(
                            redir_target,
                            is_write=True,
                            role=role,
                            tier=tier,
                            task_id=task_id,
                            case_dir=case_dir,
                            repo_root=repo_root,
                            seal_root=seal_root,
                            worktree=worktree,
                        )
                        if not redir_dec.allowed:
                            return redir_dec

            seg_remote, seg_nodes = _extract_nodes_from_argv(seg)
            if seg_remote:
                any_remote = True
                collected_nodes.extend(seg_nodes)

        if any_remote:
            if is_subagent and (role == ROLE_IO_SCRIBE or tier == TIER_LIGHT):
                return _deny(
                    G05_PROTECTED_FILE_WRITE,
                    "Light/io_scribe role is forbidden from connecting to cluster nodes",
                )
            scope_dec = check_remote_exec_scope(
                collected_nodes,
                stage=stage,
                role=role,
                allowed_nodes=allowed_nodes,
            )
            if not scope_dec.allowed:
                return scope_dec

    return _allow()


def install_pretooluse_hook_config(target_dir: Path, repo_root: Path) -> Path:
    """Install (idempotently) the RSI PreToolUse hook into ``<target_dir>/.devin/config.json``."""
    target_real = Path(target_dir).expanduser().resolve(strict=False)
    repo_real = Path(repo_root).expanduser().resolve(strict=False)
    pkg_root = Path(__file__).resolve().parent.parent

    config_dir = target_real / ".devin"
    config_path = config_dir / "config.json"
    if config_dir.is_symlink() or config_path.is_symlink():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Refusing to write PreToolUse hook config through symlink: {config_path}",
        )
    config_dir.mkdir(parents=True, exist_ok=True)

    pythonpath_parts: list[str] = []
    if (repo_real / "rsi").is_dir():
        pythonpath_parts.append(str(repo_real))
    if str(pkg_root) not in pythonpath_parts:
        pythonpath_parts.append(str(pkg_root))
    pythonpath_val = os.pathsep.join(pythonpath_parts)

    hook_command = (
        f"PYTHONPATH={shlex.quote(pythonpath_val)} "
        f"{shlex.quote(sys.executable)} -m rsi.hooks_guard "
        f"--repo-root {shlex.quote(str(repo_real))}"
    )

    existing: dict[str, Any] = {}
    if config_path.exists() and config_path.is_file():
        with contextlib.suppress(OSError, json.JSONDecodeError):
            loaded = json.loads(config_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing = loaded

    hooks_section = existing.get("hooks")
    if not isinstance(hooks_section, dict):
        hooks_section = {}
    pre_entries = hooks_section.get("PreToolUse")
    if not isinstance(pre_entries, list):
        pre_entries = []

    rsi_entry: dict[str, Any] = {
        "matcher": ".*",
        "hooks": [
            {
                "type": "command",
                "command": hook_command,
            }
        ],
    }

    filtered_entries: list[Any] = []
    for item in pre_entries:
        if (
            isinstance(item, dict)
            and isinstance(item.get("hooks"), list)
            and any(
                isinstance(h, dict) and "rsi.hooks_guard" in str(h.get("command", ""))
                for h in item["hooks"]
            )
        ):
            continue
        filtered_entries.append(item)
    filtered_entries.append(rsi_entry)

    hooks_section["PreToolUse"] = filtered_entries
    existing.setdefault("version", 1)
    existing["hooks"] = hooks_section

    rendered = json.dumps(existing, ensure_ascii=False, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".config.json.", suffix=".tmp", dir=config_dir)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(rendered)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, config_path)
    except Exception:
        with contextlib.suppress(OSError):
            tmp_path.unlink(missing_ok=True)
        raise
    return config_path


def _parse_event_payload(raw_event_arg: str | None) -> tuple[dict[str, Any] | None, str | None]:
    if raw_event_arg is not None:
        raw_text = raw_event_arg.strip()
        if not raw_text:
            return None, "Empty --event-json payload"
        try:
            parsed = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            cand_file = Path(raw_text).expanduser()
            if cand_file.is_file():
                try:
                    parsed = json.loads(cand_file.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError) as file_exc:
                    return None, f"Failed to parse event JSON file {cand_file}: {file_exc}"
            else:
                return None, f"Invalid --event-json payload: {exc}"
    else:
        raw_text = sys.stdin.read().strip()
        if not raw_text:
            return None, "Empty PreToolUse event JSON on stdin"
        try:
            parsed = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            return None, f"Invalid PreToolUse event JSON on stdin: {exc}"

    if not isinstance(parsed, dict):
        return None, "PreToolUse event payload must be a JSON object"
    return parsed, None


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Devin/agent PreToolUse hooks (exit 0=allow, exit 2=block)."""
    parser = argparse.ArgumentParser(
        prog="python3 -m rsi.hooks_guard",
        description="RSI v3 PreToolUse security guard CLI.",
    )
    parser.add_argument(
        "--event-json",
        default=None,
        help="Inline PreToolUse event JSON string (or JSON file path); reads stdin when omitted.",
    )
    parser.add_argument(
        "--repo-root",
        default=None,
        help="Optional explicit repository root path.",
    )
    parser.add_argument(
        "--case-dir",
        default=None,
        help="Optional explicit case directory path.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    payload, parse_err = _parse_event_payload(args.event_json)
    if parse_err is not None or payload is None:
        sys.stderr.write(f"[{G04_PATH_BOUNDS_OR_SYMLINK}] {parse_err}\n")
        sys.stderr.flush()
        return 2

    tool_name = str(payload.get("tool_name") or payload.get("tool") or "").strip()
    raw_tool_args = payload.get("tool_args")
    if raw_tool_args is None:
        raw_tool_args = payload.get("tool_input")
    if isinstance(raw_tool_args, str):
        try:
            raw_tool_args = json.loads(raw_tool_args)
        except json.JSONDecodeError as exc:
            sys.stderr.write(
                f"[{G04_PATH_BOUNDS_OR_SYMLINK}] Invalid tool_input/tool_args JSON: {exc}\n"
            )
            sys.stderr.flush()
            return 2
    if raw_tool_args is not None and not isinstance(raw_tool_args, dict):
        sys.stderr.write(
            f"[{G04_PATH_BOUNDS_OR_SYMLINK}] tool_input/tool_args must be a JSON object\n"
        )
        sys.stderr.flush()
        return 2
    tool_args: dict[str, Any] = raw_tool_args if isinstance(raw_tool_args, dict) else {}

    role = os.environ.get(ENV_ROLE, "").strip() or str(payload.get("role") or "").strip()
    tier = (
        os.environ.get(ENV_TIER, "").strip()
        or str(payload.get("tier") or "").strip()
        or ROLE_TIERS.get(role, "")
    )
    task_id = (
        os.environ.get(ENV_TASK_ID, "").strip() or str(payload.get("task_id") or "").strip() or None
    )
    case_id = os.environ.get(ENV_CASE_ID, "").strip() or str(payload.get("case_id") or "").strip()
    raw_worktree = (
        os.environ.get(ENV_WORKTREE, "").strip() or str(payload.get("worktree") or "").strip()
    )
    worktree = Path(raw_worktree).expanduser() if raw_worktree else None

    if ENV_ALLOWED_NODES in os.environ:
        allowed_nodes = _parse_allowed_nodes(os.environ.get(ENV_ALLOWED_NODES, ""))
    else:
        allowed_nodes = _parse_allowed_nodes(payload.get("allowed_nodes"))

    raw_seal_root = (
        os.environ.get("RSI_SEAL_ROOT", "").strip() or str(payload.get("seal_root") or "").strip()
    )
    seal_root = Path(raw_seal_root).expanduser() if raw_seal_root else DEFAULT_SEAL_ROOT

    raw_case_dir = (
        (args.case_dir or "").strip()
        or os.environ.get("RSI_CASE_DIR", "").strip()
        or str(payload.get("case_dir") or "").strip()
    )
    raw_repo_root = (
        (args.repo_root or "").strip()
        or os.environ.get("RSI_REPO_ROOT", "").strip()
        or str(payload.get("repo_root") or "").strip()
    )

    if raw_repo_root:
        repo_root = Path(raw_repo_root).expanduser().resolve(strict=False)
    elif (
        raw_case_dir
        and Path(raw_case_dir).expanduser().resolve(strict=False).parent.name == "cases"
    ):
        repo_root = Path(raw_case_dir).expanduser().resolve(strict=False).parent.parent
    elif (
        worktree is not None
        and worktree.expanduser().resolve(strict=False).parent.parent.name == "cases"
    ):
        repo_root = worktree.expanduser().resolve(strict=False).parent.parent.parent
    else:
        repo_root = Path(__file__).resolve().parent.parent

    if raw_case_dir:
        case_dir: Path | None = Path(raw_case_dir).expanduser().resolve(strict=False)
    elif (
        worktree is not None
        and worktree.name.startswith("wt_")
        and (not case_id or worktree.expanduser().resolve(strict=False).parent.name == case_id)
    ):
        case_dir = worktree.expanduser().resolve(strict=False).parent
    elif case_id:
        cand = repo_root / "cases" / case_id
        cwd_real = Path.cwd().resolve(strict=False)
        if cand.is_dir():
            case_dir = cand
        elif cwd_real.name == case_id:
            case_dir = cwd_real
        else:
            case_dir = cand
    else:
        case_dir = None

    stage = os.environ.get("RSI_STAGE", "").strip() or str(payload.get("stage") or "").strip()
    if not stage and case_dir is not None:
        loop_state_path = case_dir / "loop_state.json"
        if loop_state_path.is_file():
            with contextlib.suppress(OSError, json.JSONDecodeError):
                ls = json.loads(loop_state_path.read_text(encoding="utf-8"))
                if isinstance(ls, dict) and isinstance(ls.get("stage"), str):
                    stage = ls["stage"].strip()

    event: dict[str, Any] = {
        "role": role,
        "tier": tier,
        "stage": stage,
        "task_id": task_id,
        "tool_name": tool_name,
        "tool_args": tool_args,
        "case_dir": str(case_dir) if case_dir is not None else None,
        "repo_root": str(repo_root) if repo_root is not None else None,
        "seal_root": str(seal_root),
        "worktree": str(worktree) if worktree is not None else None,
        "allowed_nodes": allowed_nodes,
    }
    decision = check_pre_tool_use(event)
    if decision.allowed:
        sys.stdout.write(json.dumps(decision.to_dict(), ensure_ascii=False) + "\n")
        sys.stdout.flush()
        return 0

    gate_code = decision.gate_code or G04_PATH_BOUNDS_OR_SYMLINK
    sys.stderr.write(f"[{gate_code}] {decision.message}\n")
    sys.stderr.flush()
    return 2


if __name__ == "__main__":
    sys.exit(main())
