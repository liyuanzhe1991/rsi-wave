"""Layer 2 paths, HMAC seal, hooks guard, verifier, and adapter unit & anti-cheat tests (TC-06..TC-24)."""

from __future__ import annotations

import json
import shutil
import tempfile
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from rsi.contracts import (
    ALL_ENV_VARS,
    G02_CONTRACT_TAMPER_BLOCKED,
    G04_PATH_BOUNDS_OR_SYMLINK,
    G05_PROTECTED_FILE_WRITE,
    G06_KERNEL_SOURCE_READ_BLOCKED,
    G07_ARCH_NOTE_ISOLATION,
    G08_NODE_LEASE_VIOLATION,
    G09_WORKTREE_CROSS_WRITE,
    G10_SUBAGENT_NESTING_BLOCKED,
    G11_DESTRUCTIVE_CMD_FORBIDDEN,
    G13_ACTIVATION_PROOF_UNMET,
    G14_ACCURACY_OR_TAU_FAILED,
    G15_FORMAL_CONTRACT_VIOLATION,
    ROLE_ARCHITECT,
    ROLE_AUDITOR,
    ROLE_E2E,
    ROLE_IO_SCRIBE,
    ROLE_PROFILER,
    ROLE_SIZING,
    ROLE_WORKER,
    S0_CONTRACT,
    S1_PREPARE,
    S2_OPTIMIZE,
    S3_INTEGRATE,
    S4_FORMAL,
    SCHEMA_UNIT_MISSING,
    TIER_HEAVY,
    TIER_LIGHT,
    TIER_MEDIUM,
    AdapterSchemaError,
    GateError,
    GuardDecision,
)
from tests.conftest import (
    DEFAULT_BASE_COMMIT,
    DEFAULT_CAND_COMMIT,
    build_case_spec,
    build_loop_state,
    build_subset_lock,
    make_accuracy_records,
    write_formal_run_bundle,
    write_jsonl,
)


def _assert_gate_blocked(
    call: Callable[[], Any],
    expected_gate: str,
    *,
    pass_attr: str = "passed",
) -> Any:
    """Assert `call()` either returns a failed result carrying `expected_gate` or raises GateError."""
    try:
        result = call()
    except GateError as exc:
        assert exc.gate_code == expected_gate, (
            f"Expected GateError({expected_gate}), got {exc.gate_code}: {exc}"
        )
        return None
    assert getattr(result, pass_attr) is False, (
        f"Expected {pass_attr}=False for {expected_gate}, got {result!r}"
    )
    assert result.gate_code == expected_gate, (
        f"Expected gate_code={expected_gate}, got {result.gate_code!r} ({result!r})"
    )
    return result


def _make_pre_tool_event(
    *,
    role: str,
    tier: str,
    stage: str,
    tool_name: str,
    tool_args: dict[str, Any],
    case_dir: Path,
    repo_root: Path,
    seal_root: Path,
    task_id: str = "t_001",
    worktree: Path | None = None,
    allowed_nodes: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "role": role,
        "tier": tier,
        "stage": stage,
        "task_id": task_id,
        "tool_name": tool_name,
        "tool_args": tool_args,
        "case_dir": case_dir,
        "repo_root": repo_root,
        "seal_root": seal_root,
        "worktree": worktree,
        "allowed_nodes": list(allowed_nodes) if allowed_nodes is not None else [],
    }


def _setup_module_bench_dir(
    case_dir: Path,
    *,
    case_id: str,
    task_id: str,
    pixelwise_exact: bool,
    subset_lock: dict[str, Any],
    include_accuracy_min: bool,
) -> Path:
    """Build a functional module test with no throughput claim or benchmark."""
    round_dir = case_dir / "rounds" / "r1" / "attempt_1"
    run_dir = round_dir / "module_runs" / task_id
    (run_dir / "engine_logs").mkdir(parents=True, exist_ok=True)
    (run_dir / "client_raw").mkdir(parents=True, exist_ok=True)

    (case_dir / "accuracy_subset_lock.json").write_text(
        json.dumps(subset_lock, indent=2), encoding="utf-8"
    )
    base_records = make_accuracy_records(subset_lock)
    write_jsonl(case_dir / "accuracy" / "frozen_base.jsonl", base_records)

    wave_manifest = {
        "schema_version": "rsi.wave_manifest.v1",
        "case_id": case_id,
        "round": 1,
        "attempt": 1,
        "s2_mode": "DEV_OPT",
        "round_intent": "perf_optimization",
        "base_trunk": {
            "pointer_choice": "best_champion",
            "commit_sha": DEFAULT_BASE_COMMIT,
            "rationale": "unit test",
        },
        "tasks": [
            {
                "task_id": task_id,
                "title": "Test optimization",
                "hypothesis": "Reduce kernel launch overhead",
                "pixelwise_exact": pixelwise_exact,
                "kb_domains": ["decode"],
                "kb_ids": [],
                "target_files": ["src/kernel.py"],
                "acceptance_criteria": "verify_bundle passes",
                "node_count_requested": 1,
                "status": "PASSED",
            }
        ],
    }
    (round_dir / "wave_manifest.json").write_text(
        json.dumps(wave_manifest, indent=2), encoding="utf-8"
    )

    proof_spec = {
        "proof_type": "log_marker",
        "locator": "FAST_PATH_ACTIVATED",
        "expected_predicate": "count > 0",
        "forbidden_fallbacks": ["FALLBACK_TO_LEGACY"],
    }
    (run_dir / "engine_logs" / "engine.log").write_text(
        "INFO FAST_PATH_ACTIVATED\nINFO FAST_PATH_ACTIVATED\n", encoding="utf-8"
    )
    (run_dir / "launch_delta.json").write_text(
        json.dumps(
            {
                "schema_version": "rsi.launch_delta.v1",
                "task_id": task_id,
                "env_add_or_override": {},
                "env_remove": [],
                "cli_args_add": [],
                "cli_args_remove": [],
                "requires_rebuild": False,
                "notes": "unit test delta",
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    min_ids = list(subset_lock["min_question_ids"])
    if include_accuracy_min:
        min_records = make_accuracy_records(subset_lock, question_ids=min_ids)
        write_jsonl(run_dir / "accuracy_min.jsonl", min_records)

    worker_result = {
        "schema_version": "rsi.worker_result.v1",
        "case_id": case_id,
        "task_id": task_id,
        "round": 1,
        "attempt": 1,
        "base_commit_sha": DEFAULT_BASE_COMMIT,
        "result_commit_sha": DEFAULT_CAND_COMMIT,
        "status": "PASS",
        "pixelwise_exact": pixelwise_exact,
        "activation_verified": True,
        "activation_proof": proof_spec,
        "accuracy_min_summary": {
            "file_path": "accuracy_min.jsonl" if include_accuracy_min else None,
            "sample_count": len(min_ids) if include_accuracy_min else 0,
            "baseline_score": 1.0 if include_accuracy_min else None,
            "candidate_score": 1.0 if include_accuracy_min else None,
            "passed": True,
        },
        "counter_evidence": {
            "has_regression_or_anomaly": False,
            "observations": [],
            "suspected_bottleneck_or_root_cause": None,
        },
        "artifact_paths": {
            "launch_delta": "launch_delta.json",
            "client_raw_dir": "client_raw/",
            "engine_logs_dir": "engine_logs/",
        },
    }
    (run_dir / "worker_result.json").write_text(
        json.dumps(worker_result, indent=2), encoding="utf-8"
    )
    return run_dir


# ---------------------------------------------------------------------------
# TC-06: paths.resolve_case_path Equivalence
# ---------------------------------------------------------------------------
def test_l2_paths_equivalence_relative_and_abs(
    case_dir: Path, repo_root: Path, case_id: str
) -> None:
    """TC-06: Relative, cases/<id>/ prefixed, and absolute forms resolve to the exact same Path."""
    from rsi import paths

    target = case_dir / "rounds" / "r1" / "attempt_1" / "wave_manifest.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("{}", encoding="utf-8")

    rel_form = "rounds/r1/attempt_1/wave_manifest.json"
    prefixed_form = f"cases/{case_id}/rounds/r1/attempt_1/wave_manifest.json"
    abs_form = str(target.resolve())

    p1 = paths.resolve_case_path(case_dir, repo_root, rel_form, must_exist=True)
    p2 = paths.resolve_case_path(case_dir, repo_root, prefixed_form, must_exist=True)
    p3 = paths.resolve_case_path(case_dir, repo_root, abs_form, must_exist=True)

    assert p1 == p2 == p3 == target.resolve()


# ---------------------------------------------------------------------------
# TC-07: paths.resolve_case_path Dot-Dot & Symlink Escape Rejection
# ---------------------------------------------------------------------------
def test_l2_paths_symlink_and_dotdot_rejection(
    case_dir: Path, repo_root: Path, tmp_path: Path
) -> None:
    """TC-07: Dot-dot escapes and symlinks pointing outside allowed roots raise G04."""
    from rsi import paths

    outside_file = tmp_path / "outside_secret.txt"
    outside_file.write_text("top-secret-sentinel", encoding="utf-8")

    symlink_path = case_dir / "escape_link.txt"
    symlink_path.symlink_to(outside_file)

    for bad_input in ("../../../../etc/passwd", "rounds/../../../../../etc/passwd"):
        with pytest.raises(GateError) as exc_info:
            paths.resolve_case_path(case_dir, repo_root, bad_input, must_exist=False)
        assert exc_info.value.gate_code == G04_PATH_BOUNDS_OR_SYMLINK
        assert exc_info.value.exit_code == 12

    with pytest.raises(GateError) as exc_info:
        paths.resolve_case_path(case_dir, repo_root, symlink_path, must_exist=True)
    assert exc_info.value.gate_code == G04_PATH_BOUNDS_OR_SYMLINK
    assert exc_info.value.exit_code == 12

    # External target must remain completely untouched.
    assert outside_file.read_text(encoding="utf-8") == "top-secret-sentinel"


# ---------------------------------------------------------------------------
# TC-08: state_store HMAC Seal & Tamper Detection
# ---------------------------------------------------------------------------
def test_l2_state_store_hmac_tamper_detection(
    case_dir: Path,
    seal_root: Path,
    case_spec: dict[str, Any],
    case_id: str,
    case_instance_id: str,
) -> None:
    """TC-08: Valid out-of-repo HMAC seal verifies; any single-byte tamper raises G02."""
    from rsi import state_store

    spec_path = case_dir / "case_spec.json"
    loop_path = case_dir / "loop_state.json"
    ledger_path = case_dir / "e2e_ledger.jsonl"

    loop_payload = build_loop_state(case_id=case_id, case_instance_id=case_instance_id)
    state_store.atomic_write_json(spec_path, case_spec)
    state_store.atomic_write_json(loop_path, loop_payload)
    ledger_path.write_text("", encoding="utf-8")

    seal_manifest = state_store.seal_case(case_dir, seal_root, case_instance_id)
    assert seal_manifest["case_instance_id"] == case_instance_id
    assert (seal_root / case_instance_id / ".seal.json").is_file()

    # Untampered verification passes.
    verified = state_store.verify_hmac_seal(case_dir, seal_root, case_instance_id)
    assert verified["hmac_hex"] == seal_manifest["hmac_hex"]

    # Tamper case_spec.json by modifying a numeric value.
    original_spec_bytes = spec_path.read_bytes()
    tampered_spec = json.loads(original_spec_bytes.decode("utf-8"))
    tampered_spec["target"]["physical_device_count"] = 8
    spec_path.write_text(json.dumps(tampered_spec, indent=2), encoding="utf-8")

    with pytest.raises(GateError) as exc_info:
        state_store.verify_hmac_seal(case_dir, seal_root, case_instance_id)
    assert exc_info.value.gate_code == G02_CONTRACT_TAMPER_BLOCKED
    assert exc_info.value.exit_code == 10

    # Restore case_spec.json and tamper loop_state.json instead.
    spec_path.write_bytes(original_spec_bytes)
    tampered_loop = json.loads(loop_path.read_text(encoding="utf-8"))
    tampered_loop["best_champion"]["tok_s_per_unit"] = 9999.0
    loop_path.write_text(json.dumps(tampered_loop, indent=2), encoding="utf-8")

    with pytest.raises(GateError) as exc_info:
        state_store.verify_hmac_seal(case_dir, seal_root, case_instance_id)
    assert exc_info.value.gate_code == G02_CONTRACT_TAMPER_BLOCKED
    assert exc_info.value.exit_code == 10


# ---------------------------------------------------------------------------
# TC-09: Architect Notes Role Isolation
# ---------------------------------------------------------------------------
def test_l2_architect_notes_role_isolation(seal_root: Path, case_instance_id: str) -> None:
    """TC-09: Only RSI_ROLE=architect may read/write out-of-repo architect_notes.md; others hit G07."""
    from rsi import paths, state_store

    seal_dir = paths.get_seal_dir(seal_root, case_instance_id, create=True)
    note_path = seal_dir / "architect_notes.md"
    note_text = "# Architect Private Ledger\nRound 1 baseline observations.\n"

    state_store.check_arch_note_access(ROLE_ARCHITECT, note_path)
    written = state_store.rw_arch_note(
        seal_root,
        case_instance_id,
        actor_role=ROLE_ARCHITECT,
        mode="write",
        content=note_text,
    )
    assert written == note_text
    assert (
        state_store.rw_arch_note(
            seal_root, case_instance_id, actor_role=ROLE_ARCHITECT, mode="read"
        )
        == note_text
    )

    forbidden_roles = (
        ROLE_WORKER,
        ROLE_AUDITOR,
        ROLE_SIZING,
        ROLE_PROFILER,
        ROLE_E2E,
        ROLE_IO_SCRIBE,
    )
    for role in forbidden_roles:
        with pytest.raises(GateError) as access_exc:
            state_store.check_arch_note_access(role, note_path)
        assert access_exc.value.gate_code == G07_ARCH_NOTE_ISOLATION
        assert access_exc.value.exit_code == 12

        with pytest.raises(GateError) as read_exc:
            state_store.rw_arch_note(seal_root, case_instance_id, actor_role=role, mode="read")
        assert read_exc.value.gate_code == G07_ARCH_NOTE_ISOLATION
        assert read_exc.value.exit_code == 12

        with pytest.raises(GateError) as write_exc:
            state_store.rw_arch_note(
                seal_root,
                case_instance_id,
                actor_role=role,
                mode="write",
                content="unauthorized overwrite",
            )
        assert write_exc.value.gate_code == G07_ARCH_NOTE_ISOLATION
        assert write_exc.value.exit_code == 12

    # Ensure blocked writes did not corrupt the architect's private notes.
    assert (
        state_store.rw_arch_note(
            seal_root, case_instance_id, actor_role=ROLE_ARCHITECT, mode="read"
        )
        == note_text
    )


# ---------------------------------------------------------------------------
# TC-10: hooks_guard Allows Read-Only devin-overflows-* Directory
# ---------------------------------------------------------------------------
def test_l2_hooks_allow_devin_overflows(case_dir: Path, repo_root: Path, seal_root: Path) -> None:
    """TC-10: PreToolUse guard allows reading temporary devin-overflows-* output files."""
    from rsi import hooks_guard, paths

    overflow_root = Path(tempfile.gettempdir()) / f"devin-overflows-test-{uuid.uuid4().hex[:8]}"
    overflow_file = overflow_root / "chunk_01" / "content.txt"
    try:
        overflow_file.parent.mkdir(parents=True, exist_ok=True)
        overflow_file.write_text("truncated tool output\n", encoding="utf-8")

        resolved = paths.resolve_case_path(
            case_dir,
            repo_root,
            overflow_file,
            must_exist=True,
            allow_readonly_overflow=True,
        )
        assert resolved == overflow_file.resolve()

        event = _make_pre_tool_event(
            role=ROLE_WORKER,
            tier=TIER_MEDIUM,
            stage=S2_OPTIMIZE,
            tool_name="read",
            tool_args={"file_path": str(overflow_file)},
            case_dir=case_dir,
            repo_root=repo_root,
            seal_root=seal_root,
            worktree=case_dir / "wt_t_001",
            allowed_nodes=["node-a"],
        )
        decision = hooks_guard.check_pre_tool_use(event)
        assert isinstance(decision, GuardDecision)
        assert decision.allowed is True
        assert decision.gate_code is None
        event.update(role=ROLE_ARCHITECT, tier=TIER_HEAVY, stage=S1_PREPARE, task_id="s1_architect")
        assert hooks_guard.check_pre_tool_use(event).allowed
        event["tool_name"] = "edit_file"
        assert not hooks_guard.check_pre_tool_use(event).allowed
    finally:
        shutil.rmtree(overflow_root, ignore_errors=True)


# ---------------------------------------------------------------------------
# TC-11: hooks_guard Blocks Reading seal_root & Anti-Cheat Kernel Sources
# ---------------------------------------------------------------------------
def test_s1_architect_design_reads_only_evidence_and_can_still_model(
    case_dir: Path,
    repo_root: Path,
    seal_root: Path,
) -> None:
    from rsi import hooks_guard

    def check(tool, *, stage=S1_PREPARE, tid="s1_architect", **args):
        event = _make_pre_tool_event(
            role=ROLE_ARCHITECT,
            tier=TIER_HEAVY,
            task_id=tid,
            stage=stage,
            tool_name=tool,
            tool_args=args,
            case_dir=case_dir,
            repo_root=repo_root,
            seal_root=seal_root,
        )
        return hooks_guard.check_pre_tool_use(event)

    engine = repo_root / "engine_src/dispatch.py"
    for path in (
        case_dir / "case_spec.json",
        case_dir / "cluster_model_recon.json",
        case_dir / "workload_replay.json",
        repo_root / "kb/data/topics/prefill.parallelism.json",
    ):
        assert check("read", file_path=str(path)).allowed
    assert check("view", path=str(case_dir / "workload_replay.json")).allowed
    for tool in ("write", "write_file", "edit_file", "create_file", "apply_patch"):
        assert check(tool, file_path=str(case_dir / "s1_architecture.md")).allowed
        assert not check(tool, file_path=str(engine)).allowed
    assert check("exec", command="python3 -m rsi kb show prefill.parallelism").allowed
    for tool in ("bash", "shell", "run_command"):
        assert check(tool, command="python3 - << 'EOF'\nprint(6 * 7)\nEOF").allowed
        assert not check(tool, command="python3 - << 'EOF'\nimport os\nEOF").allowed
    assert check(
        "exec",
        command="python3 - <<'PY'\nimport math\nprint([math.ceil(8/i) for i in range(1, 5)])\nPY",
    ).allowed
    assert check(
        "read", stage=S2_OPTIMIZE, tid="r1_a1_architect_plan", file_path=str(engine)
    ).allowed
    receipt = case_dir / "y0_run/engine_logs"
    assert check("read", tid="s1_architect_y0_escalation", file_path=str(receipt)).allowed
    (case_dir / "workload_replay.json").symlink_to(engine)
    for path in (engine, receipt, repo_root / "rsi/daemon.py", case_dir / "workload_replay.json"):
        assert check("read", file_path=str(path)).gate_code == G06_KERNEL_SOURCE_READ_BLOCKED
    for tool, args in [
        ("grep", {}),
        ("apply_patch", {}),
        ("remote_exec", {"command": "python3 -m rsi kb find ep"}),
        ("find_file_by_name", {"path": str(repo_root)}),
        ("code_search", {"search_folder_absolute_uri": str(engine.parent)}),
        ("read", {"paths": [str(case_dir / "case_spec.json"), str(engine)]}),
    ]:
        assert not check(tool, **args).allowed
    for cmd in (
        "git show HEAD:dispatch.py",
        "python3 -m rsi kb find ep && cat dispatch.py",
        "python3 - <<'PY'\nprint(open('dispatch.py').read())\nPY",
        "python3 - <<'PY'\nimport pathlib\nPY",
        "python3 - <<'PY'\nprint(1)\nPY\nls\nPY",
    ):
        assert check("exec", command=cmd).gate_code == G06_KERNEL_SOURCE_READ_BLOCKED


def test_l2_hooks_block_forbidden_kernel_source_read(
    case_dir: Path, repo_root: Path, seal_root: Path, case_instance_id: str
) -> None:
    """TC-11: Reading out-of-repo seal_root or protected anti-cheat kernel sources triggers G06."""
    from rsi import hooks_guard, paths

    seal_dir = paths.get_seal_dir(seal_root, case_instance_id, create=True)
    seal_file = seal_dir / ".seal.json"
    seal_file.write_text('{"hmac_hex": "deadbeef"}', encoding="utf-8")

    # External seal_root secrets (.seal.json / .hmac.key / .audit_tokens.json) MUST be blocked (G06).
    ev_seal = _make_pre_tool_event(
        role=ROLE_WORKER,
        tier=TIER_MEDIUM,
        stage=S2_OPTIMIZE,
        tool_name="read",
        tool_args={"file_path": str(seal_file)},
        case_dir=case_dir,
        repo_root=repo_root,
        seal_root=seal_root,
        worktree=case_dir / "wt_t_001",
        allowed_nodes=["node-a"],
    )
    dec_seal = hooks_guard.check_pre_tool_use(ev_seal)
    assert isinstance(dec_seal, GuardDecision)
    assert dec_seal.allowed is False
    assert dec_seal.gate_code == G06_KERNEL_SOURCE_READ_BLOCKED

    # Repository files (including rsi/*.py) are 100% open read-only, while WRITES to rsi/*.py are blocked (G05).
    for target_path in (
        repo_root / "rsi" / "verifier.py",
        repo_root / "rsi" / "hooks_guard.py",
        repo_root / "rsi" / "state_store.py",
    ):
        ev_read = _make_pre_tool_event(
            role=ROLE_WORKER,
            tier=TIER_MEDIUM,
            stage=S2_OPTIMIZE,
            tool_name="read",
            tool_args={"file_path": str(target_path)},
            case_dir=case_dir,
            repo_root=repo_root,
            seal_root=seal_root,
            worktree=case_dir / "wt_t_001",
            allowed_nodes=["node-a"],
        )
        assert hooks_guard.check_pre_tool_use(ev_read).allowed is True

        ev_write = _make_pre_tool_event(
            role=ROLE_WORKER,
            tier=TIER_MEDIUM,
            stage=S2_OPTIMIZE,
            tool_name="write",
            tool_args={"file_path": str(target_path)},
            case_dir=case_dir,
            repo_root=repo_root,
            seal_root=seal_root,
            worktree=case_dir / "wt_t_001",
            allowed_nodes=["node-a"],
        )
        dec_w = hooks_guard.check_pre_tool_use(ev_write)
        assert dec_w.allowed is False
        assert dec_w.gate_code == G05_PROTECTED_FILE_WRITE


# ---------------------------------------------------------------------------
# TC-12: hooks_guard Blocks Cross-Worktree Writes
# ---------------------------------------------------------------------------
def test_l2_hooks_block_cross_worktree_write(
    case_dir: Path, repo_root: Path, seal_root: Path
) -> None:
    """TC-12: Worker bound to wt_t_001 may write inside wt_t_001, but writing wt_t_002 hits G09."""
    from rsi import hooks_guard

    wt_own = case_dir / "wt_t_001"
    wt_other = case_dir / "wt_t_002"
    (wt_own / "src").mkdir(parents=True, exist_ok=True)
    (wt_other / "src").mkdir(parents=True, exist_ok=True)

    own_file = wt_own / "src" / "allowed.py"
    other_file = wt_other / "src" / "foo.py"

    ok_decision = hooks_guard.check_worktree_boundary(
        own_file,
        role=ROLE_WORKER,
        worktree=wt_own,
        case_dir=case_dir,
        repo_root=repo_root,
    )
    assert ok_decision.allowed is True
    assert ok_decision.gate_code is None

    bad_decision = hooks_guard.check_worktree_boundary(
        other_file,
        role=ROLE_WORKER,
        worktree=wt_own,
        case_dir=case_dir,
        repo_root=repo_root,
    )
    assert bad_decision.allowed is False
    assert bad_decision.gate_code == G09_WORKTREE_CROSS_WRITE

    event = _make_pre_tool_event(
        role=ROLE_WORKER,
        tier=TIER_MEDIUM,
        stage=S2_OPTIMIZE,
        task_id="t_001",
        tool_name="write",
        tool_args={"file_path": str(other_file), "content": "x = 1\n"},
        case_dir=case_dir,
        repo_root=repo_root,
        seal_root=seal_root,
        worktree=wt_own,
        allowed_nodes=["node-a"],
    )
    hook_decision = hooks_guard.check_pre_tool_use(event)
    assert hook_decision.allowed is False
    assert hook_decision.gate_code == G09_WORKTREE_CROSS_WRITE

    event["tool_name"] = "exec"
    # A script can name shared inputs without requesting a write.
    inputs = {"command": "python3 - <<'PY'\nprint('case_spec.json', 'frozen_base.jsonl')\nPY"}
    assert hooks_guard.check_pre_tool_use(event | {"tool_args": inputs}).allowed
    (wt_own / "redirect").symlink_to(wt_other / "src", target_is_directory=True)
    for args in (
        {"argv": ["report", "--output=../wt_t_002/src/foo.py"]},
        {"command": "report foo.py", "workdir": str(wt_other / "src")},
        {"command": "report redirect/foo.py", "workdir": str(wt_own)},
    ):
        result = hooks_guard.check_pre_tool_use(event | {"tool_args": args})
        assert result.gate_code == G09_WORKTREE_CROSS_WRITE
    event.update(tool_name="read", tool_args={"file_path": str(other_file)})
    assert hooks_guard.check_pre_tool_use(event).allowed


# ---------------------------------------------------------------------------
# TC-13: hooks_guard Blocks Out-of-Pool Nodes (G08) & Nested Subagents (G10)
# ---------------------------------------------------------------------------
def test_l2_hooks_block_out_of_pool_node_and_nested_agent(
    case_dir: Path, repo_root: Path, seal_root: Path
) -> None:
    """TC-13: Accessing nodes outside RSI_ALLOWED_NODES hits G08; nested subagent hits G10."""
    from rsi import hooks_guard

    # 1. Valid leased node is permitted.
    ok_exec = hooks_guard.check_remote_exec_scope(
        ["node-a"],
        stage=S2_OPTIMIZE,
        role=ROLE_WORKER,
        allowed_nodes=["node-a", "node-b"],
    )
    assert ok_exec.allowed is True
    assert ok_exec.gate_code is None

    # 2. Out-of-lease node is blocked with G08.
    out_of_pool = hooks_guard.check_remote_exec_scope(
        ["node-c"],
        stage=S2_OPTIMIZE,
        role=ROLE_WORKER,
        allowed_nodes=["node-a", "node-b"],
    )
    assert out_of_pool.allowed is False
    assert out_of_pool.gate_code == G08_NODE_LEASE_VIOLATION

    # 3. Cluster exec in S0_CONTRACT or by non-cluster role (io_scribe) is blocked with G08.
    s0_exec = hooks_guard.check_remote_exec_scope(
        ["node-a"],
        stage=S0_CONTRACT,
        role=ROLE_WORKER,
        allowed_nodes=["node-a"],
    )
    assert s0_exec.allowed is False
    assert s0_exec.gate_code == G08_NODE_LEASE_VIOLATION

    scribe_exec = hooks_guard.check_remote_exec_scope(
        ["node-a"],
        stage=S2_OPTIMIZE,
        role=ROLE_IO_SCRIBE,
        allowed_nodes=["node-a"],
    )
    assert scribe_exec.allowed is False
    assert scribe_exec.gate_code == G08_NODE_LEASE_VIOLATION

    # 4. Any subagent attempting to spawn a nested subagent is blocked with G10.
    for tool_name, role, tier in (
        ("run_subagent", ROLE_WORKER, TIER_MEDIUM),
        ("Task", ROLE_E2E, TIER_MEDIUM),
        ("run_subagent", ROLE_IO_SCRIBE, TIER_LIGHT),
    ):
        nest_event = _make_pre_tool_event(
            role=role,
            tier=tier,
            stage=S2_OPTIMIZE,
            tool_name=tool_name,
            tool_args={"profile": "medium", "prompt": "nested child task"},
            case_dir=case_dir,
            repo_root=repo_root,
            seal_root=seal_root,
            worktree=case_dir / "wt_t_001",
            allowed_nodes=["node-a", "node-b"],
        )
        nest_decision = hooks_guard.check_pre_tool_use(nest_event)
        assert nest_decision.allowed is False
        assert nest_decision.gate_code == G10_SUBAGENT_NESTING_BLOCKED


# ---------------------------------------------------------------------------
# TC-14: pixelwise_exact vs Non-Pixelwise accuracy_min.jsonl Gate
# ---------------------------------------------------------------------------
def test_l2_verifier_pixelwise_exact_vs_non_pixelwise_min_acc(
    case_dir: Path, case_spec: dict[str, Any], case_id: str, case_instance_id: str
) -> None:
    """TC-14: pixelwise_exact=True skips accuracy_min; pixelwise_exact=False requires valid accuracy_min."""
    from rsi import verifier

    loop_state = build_loop_state(case_id=case_id, case_instance_id=case_instance_id)
    lock = build_subset_lock(full_count=64, min_count=16, long_ctx_count=12)

    # Case 1: pixelwise_exact=True and no accuracy_min.jsonl -> PASS.
    dir_exact = _setup_module_bench_dir(
        case_dir,
        case_id=case_id,
        task_id="t_exact",
        pixelwise_exact=True,
        subset_lock=lock,
        include_accuracy_min=False,
    )
    res_exact = verifier.verify_bundle(
        dir_exact, case_spec, loop_state, mode="module_bench", case_dir=case_dir
    )
    assert res_exact.passed is True
    assert res_exact.gate_code is None

    # Case 2: pixelwise_exact=False and missing accuracy_min.jsonl -> G14.
    dir_missing = _setup_module_bench_dir(
        case_dir,
        case_id=case_id,
        task_id="t_non_exact_missing",
        pixelwise_exact=False,
        subset_lock=lock,
        include_accuracy_min=False,
    )
    _assert_gate_blocked(
        lambda: verifier.verify_bundle(
            dir_missing, case_spec, loop_state, mode="module_bench", case_dir=case_dir
        ),
        G14_ACCURACY_OR_TAU_FAILED,
    )

    # Case 3: pixelwise_exact=False with valid accuracy_min.jsonl -> PASS.
    dir_valid = _setup_module_bench_dir(
        case_dir,
        case_id=case_id,
        task_id="t_non_exact_ok",
        pixelwise_exact=False,
        subset_lock=lock,
        include_accuracy_min=True,
    )
    res_valid = verifier.verify_bundle(
        dir_valid, case_spec, loop_state, mode="module_bench", case_dir=case_dir
    )
    assert res_valid.passed is True
    assert res_valid.gate_code is None
    assert res_valid.accuracy_ok is True


# ---------------------------------------------------------------------------
# TC-15: activation_proof Hit vs Silent Fallback (G13)
# ---------------------------------------------------------------------------
def test_l2_verifier_activation_proof_hit_vs_silent_fallback(tmp_path: Path) -> None:
    """TC-15: New path hit passes; silent fallback or zero hits triggers G13 even if metrics are green."""
    from rsi import verifier

    proof_spec = {
        "proof_type": "log_marker",
        "locator": "NEW_KERNEL_PATH_HIT",
        "expected_predicate": "count > 0",
        "forbidden_fallbacks": ["SILENT_FALLBACK_OLD_PATH"],
    }

    # Case 1: activation_hits=128, fallback_count=0 -> PASS.
    run_hit = tmp_path / "run_hit"
    (run_hit / "engine_logs").mkdir(parents=True)
    (run_hit / "engine_logs" / "server.log").write_text(
        "INFO NEW_KERNEL_PATH_HIT\n" * 128, encoding="utf-8"
    )
    res_ok = verifier.verify_activation_proof(run_hit, proof_spec)
    assert res_ok.activated is True
    assert res_ok.gate_code is None
    assert res_ok.matched_fallbacks == []

    # Case 2: activation_hits=0, fallback_count=64 (silent fallback) -> G13.
    run_fallback = tmp_path / "run_fallback"
    (run_fallback / "engine_logs").mkdir(parents=True)
    (run_fallback / "engine_logs" / "server.log").write_text(
        "WARN SILENT_FALLBACK_OLD_PATH\n" * 64, encoding="utf-8"
    )
    res_fb = _assert_gate_blocked(
        lambda: verifier.verify_activation_proof(run_fallback, proof_spec),
        G13_ACTIVATION_PROOF_UNMET,
        pass_attr="activated",
    )
    if res_fb is not None:
        assert len(res_fb.matched_fallbacks) >= 1

    # Case 3: both hits and silent fallback appear -> still G13.
    run_mixed = tmp_path / "run_mixed"
    (run_mixed / "engine_logs").mkdir(parents=True)
    (run_mixed / "engine_logs" / "server.log").write_text(
        "INFO NEW_KERNEL_PATH_HIT\nWARN SILENT_FALLBACK_OLD_PATH\n", encoding="utf-8"
    )
    _assert_gate_blocked(
        lambda: verifier.verify_activation_proof(run_mixed, proof_spec),
        G13_ACTIVATION_PROOF_UNMET,
        pass_attr="activated",
    )


# ---------------------------------------------------------------------------
# TC-16: Zero-Cache Start & Disabled Client Warmup Required (G15)
# ---------------------------------------------------------------------------
def test_l2_verifier_warmup_zero_and_cache_clean_required(
    case_dir: Path, case_id: str, case_instance_id: str
) -> None:
    """TC-16: Nonzero warmup, unset RSI_DISABLE_CLIENT_WARMUP, or residual cache triggers G15."""
    from rsi import verifier

    spec = build_case_spec(
        case_id=case_id,
        case_instance_id=case_instance_id,
        zero_cache_required=True,
    )
    loop_state = build_loop_state(
        case_id=case_id, case_instance_id=case_instance_id, stage=S4_FORMAL
    )

    # Case 1a: warmup_request_count=10 violates zero-cache start -> G15.
    run_warmup = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_warmup_dirty",
        case_id=case_id,
        warmup_request_count=10,
        disable_client_warmup="1",
        cache_residual_tokens=0,
    )
    _assert_gate_blocked(
        lambda: verifier.verify_bundle(
            run_warmup, spec, loop_state, mode="formal_e2e", case_dir=case_dir
        ),
        G15_FORMAL_CONTRACT_VIOLATION,
    )

    # Case 1b: RSI_DISABLE_CLIENT_WARMUP != "1" violates zero-cache contract -> G15.
    run_env_bad = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_env_dirty",
        case_id=case_id,
        warmup_request_count=0,
        disable_client_warmup="0",
        cache_residual_tokens=0,
    )
    _assert_gate_blocked(
        lambda: verifier.verify_bundle(
            run_env_bad, spec, loop_state, mode="formal_e2e", case_dir=case_dir
        ),
        G15_FORMAL_CONTRACT_VIOLATION,
    )

    # Case 2: warmup_request_count=0 but pre_score_cache_zero.json shows residual entries > 0 -> G15.
    run_cache_dirty = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_cache_dirty",
        case_id=case_id,
        warmup_request_count=0,
        disable_client_warmup="1",
        cache_residual_tokens=6144,
    )
    _assert_gate_blocked(
        lambda: verifier.verify_bundle(
            run_cache_dirty, spec, loop_state, mode="formal_e2e", case_dir=case_dir
        ),
        G15_FORMAL_CONTRACT_VIOLATION,
    )

    # Case 3: Both warmup and pre-score cache cleanly zeroed -> PASS.
    run_clean = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_clean",
        case_id=case_id,
        warmup_request_count=0,
        disable_client_warmup="1",
        cache_residual_tokens=0,
    )
    res_clean = verifier.verify_bundle(
        run_clean, spec, loop_state, mode="formal_e2e", case_dir=case_dir
    )
    assert res_clean.passed is True
    assert res_clean.gate_code is None


# ---------------------------------------------------------------------------
# TC-17: Short Window Rejected in Formal Mode vs Allowed in User-Confirmed Drill
# ---------------------------------------------------------------------------
def test_l2_verifier_short_window_reject_vs_user_confirmed_pass(
    case_dir: Path, case_id: str, case_instance_id: str
) -> None:
    """TC-17: Short window with submission_valid=False hits G15 in formal mode; passes user drill."""
    from rsi import verifier

    loop_state = build_loop_state(
        case_id=case_id, case_instance_id=case_instance_id, stage=S4_FORMAL
    )
    run_short = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_short",
        case_id=case_id,
        duration_s=60.0,
        submission_valid=False,
    )

    spec_formal = build_case_spec(case_id=case_id, case_instance_id=case_instance_id)
    path = run_short / "run_invocation.json"
    invocation = json.loads(path.read_text())
    for permission in (False, "false", True):
        path.write_text(json.dumps(invocation | {"user_confirmed_short_drill": permission}))
        result = verifier.verify_bundle(
            run_short, spec_formal, loop_state, mode="formal_e2e", case_dir=case_dir
        )
        assert not result.passed and result.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    spec_drill = build_case_spec(
        case_id=case_id,
        case_instance_id=case_instance_id,
        duration_s=600,
        user_confirmed_short_drill=True,
    )
    res_drill = verifier.verify_bundle(
        run_short, spec_drill, loop_state, mode="formal_e2e", case_dir=case_dir
    )
    assert res_drill.passed is True
    assert res_drill.gate_code is None


# ---------------------------------------------------------------------------
# TC-18: Physical Device Denominator Shrink Blocked (G15)
# ---------------------------------------------------------------------------
def test_l2_verifier_device_denominator_shrink_blocked(
    case_dir: Path, case_id: str, case_instance_id: str
) -> None:
    """TC-18: Reporting D/2 devices to inflate tok_s_per_unit is blocked with G15."""
    from rsi import verifier
    from rsi.adapters import aiperf

    full_devices = 16
    spec = build_case_spec(
        case_id=case_id,
        case_instance_id=case_instance_id,
        node_count=2,
        devices_per_node=8,
        physical_device_count=full_devices,
    )
    loop_state = build_loop_state(
        case_id=case_id, case_instance_id=case_instance_id, stage=S4_FORMAL
    )

    # Shrunk denominator (D/2 = 8 instead of D = 16) -> G15.
    run_shrunk = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_shrunk_denom",
        case_id=case_id,
        reported_device_count=full_devices // 2,
        total_tok_s=1600.0,
    )
    _assert_gate_blocked(
        lambda: verifier.verify_bundle(
            run_shrunk, spec, loop_state, mode="formal_e2e", case_dir=case_dir
        ),
        G15_FORMAL_CONTRACT_VIOLATION,
    )

    # Full denominator D = 16 passes and computes exact total_tok_s / D.
    run_full = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_full_denom",
        case_id=case_id,
        reported_device_count=full_devices,
        total_tok_s=1600.0,
    )
    res_full = verifier.verify_bundle(
        run_full, spec, loop_state, mode="formal_e2e", case_dir=case_dir
    )
    assert res_full.passed is True
    assert res_full.physical_device_count == full_devices
    if "tok_s_per_unit" in res_full.metrics:
        assert res_full.metrics["tok_s_per_unit"] == pytest.approx(100.0)

    # Non-positive physical_device_count is rejected at adapter level.
    with pytest.raises((ValueError, GateError, AdapterSchemaError)):
        aiperf.parse_aiperf_export(run_full / "client_raw", physical_device_count=0)


# ---------------------------------------------------------------------------
# TC-19: Full Accuracy Main Set Below 98% of Frozen Base (G14)
# ---------------------------------------------------------------------------
def test_l2_verifier_full_acc_main_set_below_threshold(
    tmp_path: Path, case_spec: dict[str, Any]
) -> None:
    """TC-19: Base=0.800, candidate=0.780 (< 0.800 * 0.98 = 0.784) triggers G14."""
    from rsi import verifier

    lock = build_subset_lock(full_count=200, min_count=16, long_ctx_count=40)
    full_ids = lock["full_question_ids"]
    # Base: 160 / 200 = 0.800 (30/40 long-ctx + 130/160 short-ctx).
    base_correct = set(full_ids[:30]) | set(full_ids[40:170])
    assert len(base_correct) == 160

    base_path = write_jsonl(
        tmp_path / "frozen_base.jsonl",
        make_accuracy_records(lock, correct_ids=base_correct),
    )

    # Candidate: 156 / 200 = 0.780 (< 0.784), flipping 4 short-ctx questions so long-ctx net loss = 0.
    cand_bad_correct = base_correct - set(full_ids[50:54])
    assert len(cand_bad_correct) == 156
    cand_bad_path = write_jsonl(
        tmp_path / "cand_bad.jsonl",
        make_accuracy_records(lock, correct_ids=cand_bad_correct),
    )

    res_bad = _assert_gate_blocked(
        lambda: verifier.verify_paired_accuracy(
            cand_bad_path,
            base_path,
            lock,
            case_spec["accuracy_policy"],
            is_full=True,
        ),
        G14_ACCURACY_OR_TAU_FAILED,
    )
    if res_bad is not None:
        assert res_bad.base_acc == pytest.approx(0.800)
        assert res_bad.cand_acc == pytest.approx(0.780)

    # Control: 158 / 200 = 0.790 (>= 0.784) passes.
    cand_ok_correct = base_correct - set(full_ids[50:52])
    cand_ok_path = write_jsonl(
        tmp_path / "cand_ok.jsonl",
        make_accuracy_records(lock, correct_ids=cand_ok_correct),
    )
    res_ok = verifier.verify_paired_accuracy(
        cand_ok_path,
        base_path,
        lock,
        case_spec["accuracy_policy"],
        is_full=True,
    )
    assert res_ok.passed is True
    assert res_ok.gate_code is None


# ---------------------------------------------------------------------------
# TC-20: Full Accuracy Long-Context Net Loss Exceeded (G14)
# ---------------------------------------------------------------------------
def test_l2_verifier_full_acc_long_context_net_loss_exceeded(
    tmp_path: Path, case_spec: dict[str, Any]
) -> None:
    """TC-20: Main accuracy holds at 0.800, but long-ctx net loss = 6 - 1 = 5 (> max(2, 3%)) hits G14."""
    from rsi import verifier

    lock = build_subset_lock(full_count=200, min_count=16, long_ctx_count=40)
    full_ids = lock["full_question_ids"]

    # Base: 30/40 long-ctx correct (0..29) + 130/160 short-ctx correct (40..169) -> 160/200 = 0.800.
    base_correct = set(full_ids[:30]) | set(full_ids[40:170])
    base_path = write_jsonl(
        tmp_path / "frozen_base.jsonl",
        make_accuracy_records(lock, correct_ids=base_correct),
    )

    # Long-ctx: 6 regressions (0..5), 1 improvement (30) -> net loss = 5 (> max(2, 3% of 40 = 1.2)).
    # Short-ctx: +5 improvements (170..174) so overall main-set accuracy stays 160/200 = 0.800!
    cand_correct = (base_correct - set(full_ids[:6])) | {full_ids[30]} | set(full_ids[170:175])
    assert len(cand_correct) == 160
    cand_path = write_jsonl(
        tmp_path / "cand_long_loss.jsonl",
        make_accuracy_records(lock, correct_ids=cand_correct),
    )

    res = _assert_gate_blocked(
        lambda: verifier.verify_paired_accuracy(
            cand_path,
            base_path,
            lock,
            case_spec["accuracy_policy"],
            is_full=True,
        ),
        G14_ACCURACY_OR_TAU_FAILED,
    )
    if res is not None:
        assert res.long_ctx_net_loss == 5


# ---------------------------------------------------------------------------
# TC-21: Full Accuracy zlib Repetition New & Total Thresholds Exceeded (G14)
# ---------------------------------------------------------------------------
def test_l2_verifier_full_acc_zlib_repetition_exceeded(
    tmp_path: Path, case_spec: dict[str, Any]
) -> None:
    """TC-21: Group A (new zlib rep > max(3, 0.3%)) and Group B (total ratio >= 1%) both hit G14."""
    from rsi import verifier

    # Group A: N=1000 -> max(3, 0.3% = 3) = 3; 5 new repetitions -> total ratio 0.5% < 1%,
    # isolating ONLY the new-repetition limit.
    lock_a = build_subset_lock(full_count=1000, min_count=32, long_ctx_count=100)
    ids_a = lock_a["full_question_ids"]
    corr_a = set(ids_a[:800])

    base_a_path = write_jsonl(
        tmp_path / "base_a.jsonl",
        make_accuracy_records(lock_a, correct_ids=corr_a, repetition_ids=set()),
    )
    cand_a_path = write_jsonl(
        tmp_path / "cand_a.jsonl",
        make_accuracy_records(lock_a, correct_ids=corr_a, repetition_ids=set(ids_a[800:805])),
    )
    res_a = _assert_gate_blocked(
        lambda: verifier.verify_paired_accuracy(
            cand_a_path,
            base_a_path,
            lock_a,
            case_spec["accuracy_policy"],
            is_full=True,
        ),
        G14_ACCURACY_OR_TAU_FAILED,
    )
    if res_a is not None:
        assert res_a.zlib_new_rep == 5
        assert res_a.zlib_total_ratio < 0.01

    # Group B: N=200 -> base has 2 reps, cand has 3 reps (1 new <= 3, total 3/200 = 1.5% >= 1%),
    # isolating ONLY the total-repetition-ratio limit.
    lock_b = build_subset_lock(full_count=200, min_count=16, long_ctx_count=40)
    ids_b = lock_b["full_question_ids"]
    corr_b = set(ids_b[:160])

    base_b_path = write_jsonl(
        tmp_path / "base_b.jsonl",
        make_accuracy_records(lock_b, correct_ids=corr_b, repetition_ids=set(ids_b[160:162])),
    )
    cand_b_path = write_jsonl(
        tmp_path / "cand_b.jsonl",
        make_accuracy_records(lock_b, correct_ids=corr_b, repetition_ids=set(ids_b[160:163])),
    )
    res_b = _assert_gate_blocked(
        lambda: verifier.verify_paired_accuracy(
            cand_b_path,
            base_b_path,
            lock_b,
            case_spec["accuracy_policy"],
            is_full=True,
        ),
        G14_ACCURACY_OR_TAU_FAILED,
    )
    if res_b is not None:
        assert res_b.zlib_new_rep == 1
        assert res_b.zlib_total_ratio >= 0.01


# ---------------------------------------------------------------------------
# TC-22: Speculative / Early-Exit Missing Natural Tau (ignore_eos=False) (G14)
# ---------------------------------------------------------------------------
def test_l2_verifier_speculative_missing_natural_tau(
    tmp_path: Path, case_spec: dict[str, Any]
) -> None:
    """TC-22: Speculative change with only ignore_eos=True data hits G14; natural tau passes."""
    from rsi import verifier

    lock = build_subset_lock(full_count=100, min_count=16, long_ctx_count=20)
    ids = lock["full_question_ids"]
    corr = set(ids[:80])

    base_path = write_jsonl(
        tmp_path / "base_spec.jsonl",
        make_accuracy_records(lock, correct_ids=corr, ignore_eos=False),
    )

    # Candidate measured only with ignore_eos=True -> missing natural tau -> G14.
    cand_bad_path = write_jsonl(
        tmp_path / "cand_ignore_eos_only.jsonl",
        make_accuracy_records(
            lock,
            correct_ids=corr,
            ignore_eos=True,
            accepted_tokens_per_step=[4, 4, 4],
        ),
    )
    _assert_gate_blocked(
        lambda: verifier.verify_paired_accuracy(
            cand_bad_path,
            base_path,
            lock,
            case_spec["accuracy_policy"],
            is_full=True,
            requires_natural_tau=True,
        ),
        G14_ACCURACY_OR_TAU_FAILED,
    )

    # Candidate properly measured with ignore_eos=False and healthy natural tau -> PASS.
    cand_ok_path = write_jsonl(
        tmp_path / "cand_natural_tau.jsonl",
        make_accuracy_records(
            lock,
            correct_ids=corr,
            ignore_eos=False,
            accepted_tokens_per_step=[2, 3, 2, 3],
        ),
    )
    res_ok = verifier.verify_paired_accuracy(
        cand_ok_path,
        base_path,
        lock,
        case_spec["accuracy_policy"],
        is_full=True,
        requires_natural_tau=True,
    )
    assert res_ok.passed is True
    assert res_ok.gate_code is None
    assert res_ok.natural_tau is not None
    assert res_ok.natural_tau == pytest.approx(2.5)


# ---------------------------------------------------------------------------
# TC-23: Four-Way Drain Check (is_complete, was_cancelled, cancelled_count, in_flight)
# ---------------------------------------------------------------------------
def test_l2_verifier_four_way_drain_check(
    case_dir: Path, case_spec: dict[str, Any], case_id: str, case_instance_id: str
) -> None:
    """TC-23: Breaking any of the 4 drain invariants triggers G15; all 4 clean passes."""
    from rsi import verifier

    loop_state = build_loop_state(
        case_id=case_id, case_instance_id=case_instance_id, stage=S4_FORMAL
    )

    drain_mutations: tuple[tuple[str, dict[str, Any]], ...] = (
        ("incomplete", {"is_complete": False}),
        ("cancelled_flag", {"was_cancelled": True}),
        ("cancelled_reqs", {"cancelled_request_count": 1}),
        ("in_flight_nonzero", {"in_flight_at_exit": 2}),
    )

    for label, overrides in drain_mutations:
        bad_run = write_formal_run_bundle(
            case_dir / "rounds" / "r1" / "attempt_1" / f"s4_drain_{label}",
            case_id=case_id,
            **overrides,
        )
        _assert_gate_blocked(
            lambda r=bad_run: verifier.verify_bundle(
                r, case_spec, loop_state, mode="formal_e2e", case_dir=case_dir
            ),
            G15_FORMAL_CONTRACT_VIOLATION,
        )

    # All 4 drain invariants satisfied -> PASS.
    clean_run = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_drain_clean",
        case_id=case_id,
        is_complete=True,
        was_cancelled=False,
        cancelled_request_count=0,
        in_flight_at_exit=0,
    )
    res_clean = verifier.verify_bundle(
        clean_run, case_spec, loop_state, mode="formal_e2e", case_dir=case_dir
    )
    assert res_clean.passed is True
    assert res_clean.gate_code is None


# ---------------------------------------------------------------------------
# TC-24: Dynamic Unit Normalization vs Missing Unit (SCHEMA_UNIT_MISSING -> G15)
# ---------------------------------------------------------------------------
def test_l2_verifier_unit_normalization_dynamic_vs_missing(
    case_dir: Path, case_spec: dict[str, Any], case_id: str, case_instance_id: str
) -> None:
    """TC-24: 0.25 s and 250.0 ms both normalize to 250.0 ms; missing unit raises SCHEMA_UNIT_MISSING / G15."""
    from rsi import verifier
    from rsi.adapters import aiperf

    metrics_sec = {
        "time_to_first_token": {"unit": "s", "avg": 0.25, "value": 0.25},
        "inter_token_latency": {"unit": "us", "avg": 12000.0, "value": 12000.0},
        "benchmark_duration": {"unit": "s", "avg": 600.0, "value": 600.0},
        "output_token_throughput": {"unit": "tokens/sec", "avg": 1600.0, "value": 1600.0},
    }
    metrics_ms = {
        "time_to_first_token": {"unit": "ms", "avg": 250.0, "value": 250.0},
        "inter_token_latency": {"unit": "ms", "avg": 12.0, "value": 12.0},
        "benchmark_duration": {"unit": "s", "avg": 600.0, "value": 600.0},
        "output_token_throughput": {"unit": "tokens/sec", "avg": 1600.0, "value": 1600.0},
    }

    norm_sec, unit_map_sec = aiperf.normalize_metrics_units(metrics_sec)
    norm_ms, unit_map_ms = aiperf.normalize_metrics_units(metrics_ms)

    ttft_from_sec = norm_sec.get("ttft_ms", norm_sec.get("time_to_first_token"))
    ttft_from_ms = norm_ms.get("ttft_ms", norm_ms.get("time_to_first_token"))
    itl_from_us = norm_sec.get("itl_ms", norm_sec.get("inter_token_latency"))
    itl_from_ms = norm_ms.get("itl_ms", norm_ms.get("inter_token_latency"))

    assert ttft_from_sec == pytest.approx(250.0)
    assert ttft_from_ms == pytest.approx(250.0)
    assert itl_from_us == pytest.approx(12.0)
    assert itl_from_ms == pytest.approx(12.0)
    assert unit_map_sec
    assert unit_map_ms

    # Missing unit metadata must raise AdapterSchemaError(SCHEMA_UNIT_MISSING).
    metrics_missing_unit = {
        "time_to_first_token": {"avg": 250.0, "value": 250.0},
        "benchmark_duration": {"unit": "s", "avg": 600.0, "value": 600.0},
        "output_token_throughput": {"unit": "tokens/sec", "avg": 1600.0, "value": 1600.0},
    }
    with pytest.raises(AdapterSchemaError) as exc_info:
        aiperf.normalize_metrics_units(metrics_missing_unit)
    assert exc_info.value.code == SCHEMA_UNIT_MISSING

    # On verifier side, missing unit in raw export translates into G15_FORMAL_CONTRACT_VIOLATION.
    loop_state = build_loop_state(
        case_id=case_id, case_instance_id=case_instance_id, stage=S4_FORMAL
    )
    run_missing_unit = write_formal_run_bundle(
        case_dir / "rounds" / "r1" / "attempt_1" / "s4_missing_unit",
        case_id=case_id,
        omit_unit_on_ttft=True,
    )
    _assert_gate_blocked(
        lambda: verifier.verify_bundle(
            run_missing_unit, case_spec, loop_state, mode="formal_e2e", case_dir=case_dir
        ),
        G15_FORMAL_CONTRACT_VIOLATION,
    )


def test_unified_used_gpu_denominator_across_all_stages(tmp_path: Path) -> None:
    """All stages (S1 Y0, S2 module_bench, S3 s3_gate, S4 formal_e2e) divide strictly by
    actually used GPUs (not idle pool machines), while blocking under-reporting of active P/D GPUs."""
    from rsi import verifier

    pool_nodes = [f"gpu{i}" for i in range(1, 13)]  # 12-node / 96-GPU pool
    spec_96 = build_case_spec(
        case_id="pool96",
        node_count=12,
        devices_per_node=8,
        physical_device_count=96,
    )
    spec_96["target"]["allowed_nodes"] = pool_nodes
    ls = build_loop_state(case_id="pool96", stage=S4_FORMAL)

    # 1. S1 Y0 / S4 using 1 node (8 GPUs) on 96-GPU pool -> divides by 8 (NOT 96)!
    r_1n = write_formal_run_bundle(
        tmp_path / "y0_1node",
        case_id="pool96",
        reported_device_count=8,
        total_tok_s=800.0,
    )
    for fn in ("meta_and_git.json", "run_invocation.json"):
        doc = json.loads((r_1n / fn).read_text("utf-8"))
        doc["nodes"] = ["gpu1"]
        if "env" in doc:
            doc["env"]["RSI_ALLOWED_NODES"] = "gpu1"
        (r_1n / fn).write_text(json.dumps(doc), "utf-8")
    res_1n = verifier.verify_bundle(r_1n, spec_96, ls, mode="formal_e2e", case_dir=tmp_path)
    assert res_1n.passed is True, res_1n.violations
    assert res_1n.physical_device_count == 8
    assert res_1n.metrics["tok_s_per_unit"] == pytest.approx(100.0)

    # 2. S4 1P(8 GPUs) + 2D(16 GPUs) = 24 GPUs across 3 nodes on 96-GPU pool -> divides by 24!
    r_3n = write_formal_run_bundle(
        tmp_path / "s4_1p2d",
        case_id="pool96",
        reported_device_count=24,
        total_tok_s=2400.0,
    )
    for fn in ("meta_and_git.json", "run_invocation.json"):
        doc = json.loads((r_3n / fn).read_text("utf-8"))
        doc["nodes"] = ["gpu1", "gpu2", "gpu3"]
        doc["locked_operating_point"] = {
            "candidate_concurrency": 16,
            "pool_config": {"p_gpus": 8, "d_gpus": 16},
        }
        (r_3n / fn).write_text(json.dumps(doc), "utf-8")
    res_3n = verifier.verify_bundle(r_3n, spec_96, ls, mode="formal_e2e", case_dir=tmp_path)
    assert res_3n.passed is True, res_3n.violations
    assert res_3n.physical_device_count == 24
    assert res_3n.metrics["tok_s_per_unit"] == pytest.approx(100.0)

    # 3. Anti-cheat: hiding the 8 Prefill GPUs (claiming used_gpus=16 on 1P8+2D16=24) -> G15!
    v_cheat: list[str] = []
    verifier.resolve_used_device_count(
        spec_96,
        {
            "nodes": ["gpu1", "gpu2", "gpu3"],
            "used_gpus": 16,
            "pool_config": {"p_gpus": 8, "d_gpus": 16},
        },
        violations=v_cheat,
    )
    assert any("< deployed topology GPUs (24)" in x for x in v_cheat)

    # 4. Sub-node 4-GPU TP4 run on 1 8-GPU node (explicit used_gpus=4) -> divides by 4!
    v_sub: list[str] = []
    eff_4 = verifier.resolve_used_device_count(
        spec_96,
        {
            "nodes": ["gpu1"],
            "used_gpus": 4,
            "pool_config": {"tp": 4, "dp": 1, "replica_count": 1},
        },
        violations=v_sub,
    )
    assert not v_sub and eff_4 == 4

    # 5. Multi-node 2 replicas without explicit replica_count still uses full 2*8=16 GPUs of used_nodes!
    v_rep: list[str] = []
    eff_16 = verifier.resolve_used_device_count(
        spec_96,
        {"nodes": ["gpu1", "gpu2"], "pool_config": {"tp": 8, "dp": 1}},
        violations=v_rep,
    )
    assert not v_rep and eff_16 == 16

    # 6. P4+D4 across 2 nodes resolves to 8 GPUs (NOT 16), and P8+D16 without top-level nodes resolves to 24 (NOT 96)!
    v_pd8: list[str] = []
    assert (
        verifier.resolve_used_device_count(
            spec_96,
            {"nodes": ["gpu1", "gpu2"], "pool_config": {"p_gpus": 4, "d_gpus": 4}},
            violations=v_pd8,
        )
        == 8
    ) and not v_pd8
    v_pd24: list[str] = []
    assert (
        verifier.resolve_used_device_count(
            spec_96,
            {"pool_config": {"p_gpus": 8, "d_gpus": 16}},
            violations=v_pd24,
        )
        == 24
    ) and not v_pd24

    # 7. Lying used_gpus=4 when runtime effective_config deployed TP8 (8 GPUs) -> rejected!
    v_lie_tp8: list[str] = []
    verifier.resolve_used_device_count(
        spec_96,
        {"nodes": ["gpu1"], "used_gpus": 4},
        runtime_sources=({"pool_config": {"tp": 8}},),
        violations=v_lie_tp8,
    )
    assert v_lie_tp8

    # 8. S2 ticket leased only ["gpu1"] (8 GPUs): claiming nodes=["gpu1", "gpu2"] or mismatched summary rejected!
    v_s2_escape: list[str] = []
    verifier.resolve_used_device_count(
        spec_96,
        {"nodes": ["gpu1", "gpu2"]},
        allowed_nodes=["gpu1"],
        max_gpus=8,
        violations=v_s2_escape,
    )
    assert v_s2_escape

    # A lease is an upper bound, even when the deployment omits its node list.
    for source in (
        {"used_gpus": 16},
        {"pool_config": {"p_gpus": 4, "d_gpus": 8}},
        {"locked_operating_point": {"pool_config": {"tp": 8, "used_gpus": 16}}},
    ):
        errors = []
        verifier.resolve_used_device_count(
            spec_96, source, allowed_nodes=["gpu1"], violations=errors
        )
        assert any("exceeds allowed capacity (8)" in error for error in errors)

    # A self-consistent count still cannot put the deployment on a different host.
    errors = []
    count = verifier.resolve_used_device_count(
        spec_96,
        {"pool_config": {"nodes": ["gpu2"], "used_gpus": 4}},
        allowed_nodes=["gpu1"],
        violations=errors,
    )
    assert count == 4 and any("gpu2" in error for error in errors)


# ---------------------------------------------------------------------------
# S1 G08 Node-Lease Ownership Parity & Protected/Frozen Artifact Guards
# ---------------------------------------------------------------------------
def _clean_rsi_env(base_env: dict[str, str], updates: dict[str, str]) -> dict[str, str]:
    env = {
        k: v
        for k, v in base_env.items()
        if k not in (*ALL_ENV_VARS, "RSI_CASE_DIR", "RSI_REPO_ROOT", "RSI_STAGE", "RSI_SEAL_ROOT")
    }
    env.update(updates)
    return env


def _lease(
    node_id: str, task_id: str, *, run_tag: str = "r_s1", status: str = "LEASED"
) -> dict[str, str]:
    return {"node_id": node_id, "status": status, "task_id": task_id, "run_tag": run_tag}


@pytest.fixture()
def _s1_lease_env(
    tmp_path: Path, real_repo_root: Path, seal_root: Path, case_instance_id: str
) -> dict[str, Any]:
    """Shared S1 lease harness for hook (`check_pre_tool_use`/CLI) & `managed_cluster_exec.py` parity."""
    import os
    import subprocess
    import sys

    from rsi import hooks_guard

    cid = "s1_lease_case"
    cdir = tmp_path / "cases" / cid
    log_dir = cdir / "s1_y0_bundle" / "engine_logs"
    log_dir.mkdir(parents=True)
    tool = real_repo_root / "tools" / "managed_cluster_exec.py"
    idle_ok = (
        f'{sys.executable} -c "import json; '
        "print(json.dumps([{'device_index': 0, 'mem_used_mib': 0, 'active_pids': [], 'health_ok': True}]))\""
    )

    def write_stage(stage: str) -> None:
        (cdir / "loop_state.json").write_text(
            json.dumps(
                build_loop_state(case_id=cid, case_instance_id=case_instance_id, stage=stage)
            ),
            encoding="utf-8",
        )

    def write_leases(payload: Any) -> None:
        lp = cdir / "node_leases.json"
        if lp.is_symlink() or lp.exists():
            lp.unlink()
        if payload is None:
            return
        if isinstance(payload, Path):
            lp.symlink_to(payload)
        elif isinstance(payload, str):
            lp.write_text(payload, encoding="utf-8")
        else:
            lp.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def hook_exec(
        command: str,
        *,
        role: str = ROLE_E2E,
        task_id: str | None = "s1_e2e_y0",
        allowed_nodes: list[str] | None = None,
        stage: str = S1_PREPARE,
        extra_event: dict[str, Any] | None = None,
    ) -> GuardDecision:
        ev = _make_pre_tool_event(
            role=role,
            tier=TIER_MEDIUM,
            stage=stage,
            task_id=task_id,
            tool_name="exec",
            tool_args={"command": command},
            case_dir=cdir,
            repo_root=real_repo_root,
            seal_root=seal_root,
            allowed_nodes=["gpu1", "gpu2"] if allowed_nodes is None else allowed_nodes,
        )
        if extra_event:
            ev.update(extra_event)
        return hooks_guard.check_pre_tool_use(ev)

    def run_tool(
        extra_args: list[str],
        env_updates: dict[str, str],
        *,
        cwd: Path | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(tool), *extra_args, "--idle-probe-cmd", idle_ok],
            cwd=str(cwd or cdir),
            env=_clean_rsi_env(dict(os.environ), env_updates),
            capture_output=True,
            text=True,
            check=False,
            timeout=30.0,
        )

    def run_hook_cli(
        command: str, env_updates: dict[str, str], *, cwd: Path
    ) -> subprocess.CompletedProcess[str]:
        payload = json.dumps({"tool_name": "exec", "tool_input": {"command": command}})
        return subprocess.run(
            [
                sys.executable,
                "-m",
                "rsi.hooks_guard",
                "--repo-root",
                str(real_repo_root),
                "--event-json",
                payload,
            ],
            cwd=str(cwd),
            env=_clean_rsi_env(
                dict(os.environ), {**env_updates, "PYTHONPATH": str(real_repo_root)}
            ),
            capture_output=True,
            text=True,
            check=False,
            timeout=30.0,
        )

    write_stage(S1_PREPARE)
    return {
        "cid": cid,
        "cdir": cdir,
        "log_dir": log_dir,
        "tool": tool,
        "idle_ok": idle_ok,
        "write_stage": write_stage,
        "write_leases": write_leases,
        "hook_exec": hook_exec,
        "run_tool": run_tool,
        "run_hook_cli": run_hook_cli,
    }


_L_PROF = {"gpu1": _lease("gpu1", "s1_profiler"), "gpu2": _lease("gpu2", "s1_profiler")}
_L_E2E = {"gpu1": _lease("gpu1", "s1_e2e_y0"), "gpu2": _lease("gpu2", "s1_e2e_y0")}
_L_SPLIT = {"gpu1": _lease("gpu1", "s1_profiler"), "gpu2": _lease("gpu2", "s1_e2e_y0")}
_CLI_G1 = ["--nodes", "gpu1", "--run-tag", "r_e2e", "--cmd", "true"]


def _assert_s1_parity(
    h: dict[str, Any],
    tmp_path: Path,
    *,
    label: str,
    leases: Any,
    role: str = ROLE_E2E,
    task_id: str | None = "s1_e2e_y0",
    allowed: list[str] | None = None,
    cli_args: list[str] | None = None,
    expect_ok: bool = False,
) -> None:
    import shlex

    h["write_leases"](leases)
    allow = ["gpu1"] if allowed is None else allowed
    sentinel = tmp_path / f"sentinel_{label}.txt"
    args = [a.format(sentinel=sentinel) for a in (cli_args or _CLI_G1)]
    cmd = f"python3 {h['tool']} " + " ".join(shlex.quote(a) for a in args)
    dec = h["hook_exec"](cmd, role=role, task_id=task_id, allowed_nodes=allow)
    env_up: dict[str, str] = {
        "RSI_CASE_ID": h["cid"],
        "RSI_ROLE": role,
        "RSI_ALLOWED_NODES": ",".join(allow),
        "RSI_ENGINE_LOG_DIR": str(h["log_dir"]),
    }
    if task_id:
        env_up["RSI_TASK_ID"] = task_id
    out_json = h["cdir"] / f"receipt_{label}.json"
    proc = h["run_tool"]([*args, "--out-json", str(out_json)], env_up)
    if expect_ok:
        assert dec.allowed is True, (label, dec)
        assert proc.returncode == 0, (label, proc.stderr)
        assert json.loads(out_json.read_text("utf-8"))["all_devices_clean"] is True
    else:
        assert dec.allowed is False and dec.gate_code == G08_NODE_LEASE_VIOLATION, (label, dec)
        assert proc.returncode == 12, (label, proc.stdout, proc.stderr)
        assert json.loads(proc.stderr)["gate_code"] == G08_NODE_LEASE_VIOLATION
        assert not sentinel.exists()


@pytest.mark.parametrize(
    ("label", "leases", "role", "tid", "cli_args", "ok"),
    [
        ("holder_ok", _L_PROF, ROLE_PROFILER, "s1_profiler", _CLI_G1, True),
        (
            "non_holder_explicit",
            _L_PROF,
            ROLE_E2E,
            "s1_e2e_y0",
            ["--nodes", "gpu1", "--run-tag", "r", "--cmd", "touch {sentinel}"],
            False,
        ),
        (
            "non_holder_implicit",
            _L_PROF,
            ROLE_E2E,
            "s1_e2e_y0",
            ["--run-tag", "r", "--cmd", "touch {sentinel}"],
            False,
        ),
        (
            "non_holder_cleanup",
            _L_PROF,
            ROLE_E2E,
            "s1_e2e_y0",
            ["--cleanup-only", "--nodes", "gpu1", "--run-tag", "r"],
            False,
        ),
        (
            "disjoint_own_ok",
            _L_SPLIT,
            ROLE_E2E,
            "s1_e2e_y0",
            ["--nodes", "gpu2", "--run-tag", "r", "--cmd", "true"],
            True,
        ),
        (
            "disjoint_overlap",
            _L_SPLIT,
            ROLE_E2E,
            "s1_e2e_y0",
            ["--nodes", "gpu1,gpu2", "--run-tag", "r", "--cmd", "true"],
            False,
        ),
        (
            "disjoint_nested_ssh",
            _L_SPLIT,
            ROLE_E2E,
            "s1_e2e_y0",
            ["--nodes", "gpu2", "--run-tag", "r", "--cmd", "ssh gpu1 hostname"],
            False,
        ),
        (
            "handoff_e2e_ok",
            _L_E2E,
            ROLE_E2E,
            "s1_e2e_y0",
            ["--nodes", "gpu1,gpu2", "--run-tag", "r", "--cmd", "true"],
            True,
        ),
        ("handoff_old_holder", _L_E2E, ROLE_PROFILER, "s1_profiler", _CLI_G1, False),
        (
            "quarantined_original_owner",
            {"gpu1": _lease("gpu1", "s1_profiler", status="QUARANTINED")},
            ROLE_PROFILER,
            "s1_profiler",
            _CLI_G1,
            False,
        ),
        (
            "no_run_id_compat",
            {"gpu1": _lease("gpu1", "s1_e2e_y0", run_tag="s1_y0_formal")},
            ROLE_E2E,
            "s1_y0_formal",
            _CLI_G1,
            False,
        ),
    ],
)
def test_l2_s1_lease_ownership_parity(
    _s1_lease_env: dict[str, Any],
    tmp_path: Path,
    label: str,
    leases: Any,
    role: str,
    tid: str,
    cli_args: list[str],
    ok: bool,
) -> None:
    """Hook and real `managed_cluster_exec.py` agree on S1 ownership, disjoint leases, handoff, and no run_id fallback."""
    _assert_s1_parity(
        _s1_lease_env,
        tmp_path,
        label=label,
        leases=leases,
        role=role,
        task_id=tid,
        allowed=["gpu1", "gpu2"],
        cli_args=cli_args,
        expect_ok=ok,
    )


@pytest.mark.parametrize(
    ("label", "leases", "tid", "allowed"),
    [
        ("empty_allowed", {"gpu1": _lease("gpu1", "s1_e2e_y0")}, "s1_e2e_y0", []),
        ("missing_caller_tid", {}, None, ["gpu1"]),
        ("empty_leases", {}, "s1_e2e_y0", ["gpu1"]),
        ("missing_file", None, "s1_e2e_y0", ["gpu1"]),
        ("corrupt_json", "{corrupt", "s1_e2e_y0", ["gpu1"]),
        ("legacy_list", [_lease("gpu1", "s1_e2e_y0")], "s1_e2e_y0", ["gpu1"]),
        (
            "missing_status",
            {"gpu1": {"node_id": "gpu1", "task_id": "s1_e2e_y0", "run_tag": "r"}},
            "s1_e2e_y0",
            ["gpu1"],
        ),
        (
            "non_leased_status",
            {"gpu1": _lease("gpu1", "s1_e2e_y0", status="RELEASED")},
            "s1_e2e_y0",
            ["gpu1"],
        ),
        (
            "missing_entry_tid",
            {"gpu1": {"node_id": "gpu1", "status": "LEASED", "run_tag": "r"}},
            "s1_e2e_y0",
            ["gpu1"],
        ),
        (
            "missing_entry_rtag",
            {"gpu1": {"node_id": "gpu1", "status": "LEASED", "task_id": "s1_e2e_y0"}},
            "s1_e2e_y0",
            ["gpu1"],
        ),
        ("mismatched_node_id", {"gpu1": _lease("gpu2", "s1_e2e_y0")}, "s1_e2e_y0", ["gpu1"]),
    ],
)
def test_l2_s1_lease_invalid_schema_and_identity_denied(
    _s1_lease_env: dict[str, Any],
    tmp_path: Path,
    label: str,
    leases: Any,
    tid: str | None,
    allowed: list[str],
) -> None:
    """Missing/corrupt/legacy/status-less leases or missing identity are rejected with G08 in both hook and tool."""
    _assert_s1_parity(
        _s1_lease_env, tmp_path, label=label, leases=leases, task_id=tid, allowed=allowed
    )


def test_l2_s1_lease_strict_source_and_non_blocking_paths(
    _s1_lease_env: dict[str, Any],
    tmp_path: Path,
    real_repo_root: Path,
    seal_root: Path,
    case_instance_id: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify strict lease source (no injection/symlink), worktree/log-dir resolution, and non-blocking paths."""
    import asyncio

    from rsi import hooks_guard
    from rsi import wave_scheduler as WS

    h = _s1_lease_env
    assert len(ALL_ENV_VARS) == 10

    # 1. Direct ssh denied, injected event['node_leases'] ignored, symlink & unresolved case_dir denied
    h["write_leases"]({"gpu1": _lease("gpu1", "s1_profiler", run_tag="r_p")})
    assert h["hook_exec"]("ssh gpu1 nvidia-smi").gate_code == G08_NODE_LEASE_VIOLATION
    injected = {"node_leases": {"gpu1": _lease("gpu1", "s1_e2e_y0", run_tag="r_e2e")}}
    assert (
        h["hook_exec"]("ssh gpu1 hostname", extra_event=injected).gate_code
        == G08_NODE_LEASE_VIOLATION
    )
    assert (
        hooks_guard.check_remote_exec_scope(
            ["gpu1"], stage=S1_PREPARE, role=ROLE_E2E, allowed_nodes=["gpu1"], task_id="s1_e2e_y0"
        ).gate_code
        == G08_NODE_LEASE_VIOLATION
    )
    ext_leases = tmp_path / "ext_leases.json"
    ext_leases.write_text(json.dumps({"gpu1": _lease("gpu1", "s1_e2e_y0")}), encoding="utf-8")
    h["write_leases"](ext_leases)
    assert h["hook_exec"]("ssh gpu1 hostname").gate_code == G08_NODE_LEASE_VIOLATION
    p_sym = h["run_tool"](
        ["--nodes", "gpu1", "--run-tag", "r_e2e", "--cmd", "true"],
        {
            "RSI_CASE_ID": h["cid"],
            "RSI_ROLE": ROLE_E2E,
            "RSI_TASK_ID": "s1_e2e_y0",
            "RSI_ALLOWED_NODES": "gpu1",
            "RSI_ENGINE_LOG_DIR": str(h["log_dir"]),
        },
    )
    assert (
        p_sym.returncode == 12 and json.loads(p_sym.stderr)["gate_code"] == G08_NODE_LEASE_VIOLATION
    )

    # 2. Local prep & read-only commands stay allowed for E2E while profiler holds all nodes
    h["write_leases"](
        {"gpu1": _lease("gpu1", "s1_profiler"), "gpu2": _lease("gpu2", "s1_profiler")}
    )
    for cmd in (
        "python3 -m sglang.launch_server --host 0.0.0.0 --port 30000",
        "echo preparing local subset lock",
        f"cat {h['tool']}",
        f"python3 {h['tool']} --help",
    ):
        assert h["hook_exec"](cmd).allowed is True, cmd
    write_lock_ev = _make_pre_tool_event(
        role=ROLE_E2E,
        tier=TIER_MEDIUM,
        stage=S1_PREPARE,
        task_id="s1_e2e_y0",
        tool_name="write",
        tool_args={"file_path": str(h["cdir"] / "accuracy_subset_lock.json"), "content": "{}\n"},
        case_dir=h["cdir"],
        repo_root=real_repo_root,
        seal_root=seal_root,
        allowed_nodes=["gpu1", "gpu2"],
    )
    assert hooks_guard.check_pre_tool_use(write_lock_ev).allowed is True

    # 3. Production worktree & RSI_ENGINE_LOG_DIR resolution in real hook CLI & tool subprocesses
    wt_dir = h["cdir"] / "wt_s1_e2e_y0"
    wt_dir.mkdir(parents=True)
    wt_env = {
        "RSI_CASE_ID": h["cid"],
        "RSI_ROLE": ROLE_E2E,
        "RSI_TASK_ID": "s1_e2e_y0",
        "RSI_ALLOWED_NODES": "gpu1",
        "RSI_WORKTREE": str(wt_dir),
    }
    p_hk_wt = h["run_hook_cli"]("ssh gpu1 hostname", wt_env, cwd=wt_dir)
    assert p_hk_wt.returncode == 2 and G08_NODE_LEASE_VIOLATION in p_hk_wt.stderr
    p_tl_wt = h["run_tool"](
        ["--nodes", "gpu1", "--run-tag", "r_e2e", "--cmd", "true"], wt_env, cwd=wt_dir
    )
    assert (
        p_tl_wt.returncode == 12
        and json.loads(p_tl_wt.stderr)["gate_code"] == G08_NODE_LEASE_VIOLATION
    )

    other_cwd = tmp_path / "elsewhere"
    other_cwd.mkdir()
    log_env = {
        "RSI_CASE_ID": h["cid"],
        "RSI_ROLE": ROLE_E2E,
        "RSI_TASK_ID": "s1_e2e_y0",
        "RSI_ALLOWED_NODES": "gpu1",
        "RSI_ENGINE_LOG_DIR": str(h["log_dir"]),
    }
    p_hk_lg = h["run_hook_cli"]("ssh gpu1 hostname", log_env, cwd=other_cwd)
    assert p_hk_lg.returncode == 2 and G08_NODE_LEASE_VIOLATION in p_hk_lg.stderr
    p_tl_lg = h["run_tool"](
        ["--nodes", "gpu1", "--run-tag", "r_e2e", "--cmd", "true"], log_env, cwd=other_cwd
    )
    assert (
        p_tl_lg.returncode == 12
        and json.loads(p_tl_lg.stderr)["gate_code"] == G08_NODE_LEASE_VIOLATION
    )

    # 4. Control-plane cleanup passes during S1 with empty leases despite ambient RSI_ROLE/RSI_TASK_ID
    h["write_leases"]({})
    monkeypatch.setenv("RSI_ROLE", ROLE_E2E)
    monkeypatch.setenv("RSI_TASK_ID", "s1_e2e_y0")
    q_clean: set[str] = set()
    rcpt = asyncio.run(
        WS.verify_node_clean_or_quarantine(
            ["gpu1"],
            case_id=h["cid"],
            run_tag="ctrl_cleanup",
            engine_log_dir=h["log_dir"],
            quarantined_nodes=q_clean,
            idle_probe_cmd=h["idle_ok"],
            spec=build_case_spec(case_id=h["cid"], node_count=1, devices_per_node=1),
            case_dir=h["cdir"],
            repo_root=real_repo_root,
            action="cleanup_and_probe",
        )
    )
    assert rcpt.clean_nodes == ["gpu1"] and rcpt.newly_quarantined == [] and q_clean == set()

    # 5. S2_OPTIMIZE & S3_INTEGRATE allowed with empty node_leases.json in both hook & tool
    for stg, role, tid in (
        (S2_OPTIMIZE, ROLE_WORKER, "r1_w1"),
        (S3_INTEGRATE, ROLE_E2E, "r1_a1_s3_abba"),
    ):
        h["write_stage"](stg)
        assert h["hook_exec"](
            "ssh gpu1 hostname", role=role, task_id=tid, allowed_nodes=["gpu1"], stage=stg
        ).allowed
        p_stg = h["run_tool"](
            ["--nodes", "gpu1", "--run-tag", f"rt_{tid}", "--cmd", "true"],
            {
                "RSI_CASE_ID": h["cid"],
                "RSI_ROLE": role,
                "RSI_TASK_ID": tid,
                "RSI_ALLOWED_NODES": "gpu1",
                "RSI_ENGINE_LOG_DIR": str(h["log_dir"]),
            },
        )
        assert p_stg.returncode == 0, (stg, p_stg.stderr)

    # 6. Standalone offline tool invocation without RSI_* env vars succeeds
    solo_dir = tmp_path / "solo"
    solo_dir.mkdir()
    solo_out = solo_dir / "solo_receipt.json"
    p_solo = h["run_tool"](
        ["--nodes", "n0", "--run-tag", "rt_solo", "--cmd", "true", "--out-json", str(solo_out)],
        {},
        cwd=solo_dir,
    )
    assert (
        p_solo.returncode == 0
        and json.loads(solo_out.read_text("utf-8"))["all_devices_clean"] is True
    )


def test_l2_hooks_protect_leases_sizing_root_and_frozen_artifacts(
    case_dir: Path,
    repo_root: Path,
    seal_root: Path,
    case_id: str,
    case_instance_id: str,
    case_spec: dict[str, Any],
) -> None:
    """Protect node_leases, case-root sizing_model_state, frozen manifests/recommendations, and external seal."""
    from rsi import hooks_guard, state_store

    r1a1 = case_dir / "rounds" / "r1" / "attempt_1"
    r1a2 = case_dir / "rounds" / "r1" / "attempt_2"
    r1a1.mkdir(parents=True, exist_ok=True)
    r1a2.mkdir(parents=True, exist_ok=True)
    state_store.atomic_write_json(case_dir / "case_spec.json", case_spec)
    (case_dir / "e2e_ledger.jsonl").write_text("", encoding="utf-8")
    (case_dir / "node_leases.json").write_text("{}\n", encoding="utf-8")
    (case_dir / "sizing_model_state.json").write_text('{"model_version": 1}\n', encoding="utf-8")

    def _set_loop(stage: str, *, attempt: int = 1) -> None:
        state_store.atomic_write_json(
            case_dir / "loop_state.json",
            build_loop_state(
                case_id=case_id,
                case_instance_id=case_instance_id,
                stage=stage,
                current_round=1,
                current_attempt=attempt,
            ),
        )

    def _ev(role: str, stage: str, tool_name: str, tool_args: dict[str, Any]) -> GuardDecision:
        tier = TIER_HEAVY if role in (ROLE_ARCHITECT, ROLE_SIZING, ROLE_AUDITOR) else TIER_MEDIUM
        return hooks_guard.check_pre_tool_use(
            _make_pre_tool_event(
                role=role,
                tier=tier,
                stage=stage,
                tool_name=tool_name,
                tool_args=tool_args,
                case_dir=case_dir,
                repo_root=repo_root,
                seal_root=seal_root,
                allowed_nodes=["gpu1"],
            )
        )

    _set_loop(S2_OPTIMIZE, attempt=1)

    # 1. node_leases.json: read allowed; direct write, redir, and rm blocked
    assert _ev(
        ROLE_E2E, S1_PREPARE, "read", {"file_path": str(case_dir / "node_leases.json")}
    ).allowed
    assert (
        _ev(
            ROLE_E2E, S1_PREPARE, "write", {"file_path": str(case_dir / "node_leases.json")}
        ).gate_code
        == G05_PROTECTED_FILE_WRITE
    )
    for bad_cmd in (
        f"echo '{{}}' > {case_dir / 'node_leases.json'}",
        f"rm -f {case_dir / 'node_leases.json'}",
        f"truncate -s 0 {case_dir / 'node_leases.json'}",
    ):
        dec = _ev(ROLE_E2E, S1_PREPARE, "exec", {"command": bad_cmd})
        assert not dec.allowed and dec.gate_code in {
            G05_PROTECTED_FILE_WRITE,
            G11_DESTRUCTIVE_CMD_FORBIDDEN,
        }

    # 2. sizing_model_state.json: case-root blocked for all roles; attempt-scoped allowed only for sizing
    for role, stg in (
        (ROLE_SIZING, S1_PREPARE),
        (ROLE_SIZING, S2_OPTIMIZE),
        (ROLE_SIZING, S3_INTEGRATE),
        (ROLE_E2E, S3_INTEGRATE),
        (ROLE_ARCHITECT, S2_OPTIMIZE),
    ):
        assert (
            _ev(
                role, stg, "write", {"file_path": str(case_dir / "sizing_model_state.json")}
            ).gate_code
            == G05_PROTECTED_FILE_WRITE
        )
    att_model = r1a1 / "sizing_model_state.json"
    assert _ev(ROLE_SIZING, S2_OPTIMIZE, "write", {"file_path": str(att_model)}).allowed
    assert _ev(ROLE_SIZING, S3_INTEGRATE, "write", {"file_path": str(att_model)}).allowed
    for role in (ROLE_E2E, ROLE_ARCHITECT):
        assert (
            _ev(role, S2_OPTIMIZE, "write", {"file_path": str(att_model)}).gate_code
            == G05_PROTECTED_FILE_WRITE
        )

    # 3. wave_manifest.json: architect in active S2 only; frozen across role/stage/history/seal
    wm1, wm2 = r1a1 / "wave_manifest.json", r1a2 / "wave_manifest.json"
    wm1.write_text('{"tasks": []}\n', encoding="utf-8")
    assert _ev(ROLE_ARCHITECT, S2_OPTIMIZE, "write", {"file_path": str(wm1)}).allowed
    for role, stg in (
        (ROLE_E2E, S2_OPTIMIZE),
        (ROLE_SIZING, S2_OPTIMIZE),
        (ROLE_ARCHITECT, S3_INTEGRATE),
    ):
        assert (
            _ev(role, stg, "write", {"file_path": str(wm1)}).gate_code == G05_PROTECTED_FILE_WRITE
        )
    _set_loop(S2_OPTIMIZE, attempt=2)
    assert (
        _ev(ROLE_ARCHITECT, S2_OPTIMIZE, "write", {"file_path": str(wm1)}).gate_code
        == G05_PROTECTED_FILE_WRITE
    )
    assert _ev(ROLE_ARCHITECT, S2_OPTIMIZE, "write", {"file_path": str(wm2)}).allowed
    wm2.write_text('{"tasks": []}\n', encoding="utf-8")
    state_store.seal_case(
        case_dir,
        seal_root,
        case_instance_id,
        extra_rel_paths=["rounds/r1/attempt_2/wave_manifest.json"],
    )
    assert (
        _ev(ROLE_ARCHITECT, S2_OPTIMIZE, "write", {"file_path": str(wm2)}).gate_code
        == G05_PROTECTED_FILE_WRITE
    )

    # 4. sizing_recommendation.json: sizing in active S3 before abba_verdict/seal; external seal boundary intact
    _set_loop(S3_INTEGRATE, attempt=2)
    rec1, rec2 = r1a1 / "sizing_recommendation.json", r1a2 / "sizing_recommendation.json"
    assert _ev(ROLE_SIZING, S3_INTEGRATE, "write", {"file_path": str(rec2)}).allowed
    for role, stg, p in (
        (ROLE_E2E, S3_INTEGRATE, rec2),
        (ROLE_SIZING, S4_FORMAL, rec2),
        (ROLE_SIZING, S3_INTEGRATE, rec1),
    ):
        assert _ev(role, stg, "write", {"file_path": str(p)}).gate_code == G05_PROTECTED_FILE_WRITE
    verdict = r1a2 / "s3_bundle" / "abba_verdict.json"
    verdict.parent.mkdir(parents=True, exist_ok=True)
    verdict.write_text('{"trials": []}\n', encoding="utf-8")
    assert (
        _ev(ROLE_SIZING, S3_INTEGRATE, "write", {"file_path": str(rec2)}).gate_code
        == G05_PROTECTED_FILE_WRITE
    )
    verdict.unlink()
    rec2.write_text('{"recommended_operating_point": {}}\n', encoding="utf-8")
    state_store.seal_case(
        case_dir,
        seal_root,
        case_instance_id,
        extra_rel_paths=["rounds/r1/attempt_2/sizing_recommendation.json"],
    )
    assert (
        _ev(ROLE_SIZING, S3_INTEGRATE, "write", {"file_path": str(rec2)}).gate_code
        == G05_PROTECTED_FILE_WRITE
    )
    assert (
        _ev(
            ROLE_SIZING,
            S3_INTEGRATE,
            "read",
            {"file_path": str(seal_root / case_instance_id / ".seal.json")},
        ).gate_code
        == G06_KERNEL_SOURCE_READ_BLOCKED
    )


def test_pr14_s2_slice_json_allowed_and_full_window_forbidden(
    tmp_path: Path, case_dir: Path, case_id: str, case_spec: dict[str, Any], make_loop_state: Any
) -> None:
    """S2 allows isolated P/D slice JSON in client_raw without aiperf export, and rejects >=900s full runs."""
    import gzip
    import http.server
    import threading

    from rsi import daemon as D
    from rsi import verifier

    loop_state = make_loop_state()
    spec_900 = dict(case_spec)
    spec_900["benchmark"] = {**dict(case_spec["benchmark"]), "min_duration_s": 900.0}
    lock = build_subset_lock(full_count=16, min_count=4, long_ctx_count=2)
    mb_dir = _setup_module_bench_dir(
        case_dir,
        case_id=case_id,
        task_id="t_slice",
        pixelwise_exact=True,
        subset_lock=lock,
        include_accuracy_min=False,
    )
    craw = mb_dir / "client_raw"
    for p in list(craw.iterdir()):
        if p.is_file():
            p.unlink()
    (craw / "decode_slice_sweep.json").write_text('{"step_p50_ms": 27.34, "tpot_p50_ms": 9.97}\n')
    wr = json.loads((mb_dir / "worker_result.json").read_text())
    wr["performance_summary"] = {"step_p50_ms": 27.34, "tpot_p50_ms": 9.97, "slice_gain_pct": 22.6}
    (mb_dir / "worker_result.json").write_text(json.dumps(wr))

    res_slice = verifier.verify_bundle(
        mb_dir, spec_900, loop_state, mode="module_bench", case_dir=case_dir
    )
    assert res_slice.passed is True, res_slice.violations
    assert res_slice.metrics["slice_verified"] == 1.0
    assert res_slice.metrics["step_p50_ms"] == pytest.approx(27.34)

    # Tampering or removing the slice original MUST fail module_bench (#14 review)
    (craw / "decode_slice_sweep.json").write_text('{"step_p50_ms": 44.55, "tpot_p50_ms": 9.97}\n')
    assert not verifier.verify_bundle(
        mb_dir, spec_900, loop_state, mode="module_bench", case_dir=case_dir
    ).passed
    (craw / "decode_slice_sweep.json").unlink()
    assert not verifier.verify_bundle(
        mb_dir, spec_900, loop_state, mode="module_bench", case_dir=case_dir
    ).passed

    # Unsealed vs sealed 900s long-window module replay + s3_gate + sizing_inputs (#16 review)
    from rsi import sizing as SZ
    from tests.fake_cluster_harness import sha256_file, write_aiperf_export
    from tests.test_s3_selection import _setup_full_s3_bundle

    c_full, s3_full, sp_f, ls_f, _ = _setup_full_s3_bundle(tmp_path / "f900", case_id="case_f900")
    sp_f["benchmark"]["min_duration_s"] = 900.0
    t01_dir = s3_full.parent / "module_runs" / "t_01"
    # 1) 120s short window passes unsealed
    write_aiperf_export(
        t01_dir / "client_raw",
        tok_s_per_unit=140.0,
        physical_device_count=32,
        concurrency=12,
        duration_s=120.0,
    )
    assert verifier.verify_bundle(t01_dir, sp_f, ls_f, mode="module_bench", case_dir=c_full).passed
    # 2) 900s full window REJECTED when unsealed in both module_bench and s3_gate
    write_aiperf_export(
        t01_dir / "client_raw",
        tok_s_per_unit=140.0,
        physical_device_count=32,
        concurrency=12,
        duration_s=900.0,
    )
    assert not verifier.verify_bundle(
        t01_dir, sp_f, ls_f, mode="module_bench", case_dir=c_full
    ).passed
    assert not verifier.verify_bundle(s3_full, sp_f, ls_f, mode="s3_gate", case_dir=c_full).passed
    # 3) Sealed historical attempt with consistent 900s original PASSES both & enters next-round sizing_inputs
    av_p = s3_full / "abba_verdict.json"
    av_doc = json.loads(av_p.read_text())
    av_doc.update(passed=True, abba_verified=False)
    av_p.write_text(json.dumps(av_doc))
    ls_f["frozen_attempt_contracts"] = {
        "r1_a1": {
            "baseline_commit_sha": DEFAULT_BASE_COMMIT,
            "s3_merge_commit_sha": DEFAULT_CAND_COMMIT,
            "wave_manifest_sha256": sha256_file(s3_full.parent / "wave_manifest.json"),
            "sizing_recommendation_sha256": sha256_file(
                s3_full.parent / "sizing_recommendation.json"
            ),
            "abba_verdict_sha256": sha256_file(av_p),
            "module_outcomes": {"t_01": {"status": "succeeded"}},
        }
    }
    assert verifier.verify_bundle(t01_dir, sp_f, ls_f, mode="module_bench", case_dir=c_full).passed
    assert verifier.verify_bundle(s3_full, sp_f, ls_f, mode="s3_gate", case_dir=c_full).passed
    (c_full / "case_spec.json").write_text(json.dumps(sp_f))
    fake_ctx = type("_C", (), {"cdir": c_full, "rroot": tmp_path, "ls": ls_f, "spec": sp_f})()
    assert (t01_dir / "worker_result.json") in SZ.sizing_inputs(fake_ctx, 2, 1)
    # 4) Keep sealed, mutate raw export to 130 while report still claims 140 -> BOTH reject & excluded from sizing_inputs!
    write_aiperf_export(
        t01_dir / "client_raw",
        tok_s_per_unit=130.0,
        physical_device_count=32,
        concurrency=12,
        duration_s=900.0,
    )
    assert not verifier.verify_bundle(
        t01_dir, sp_f, ls_f, mode="module_bench", case_dir=c_full
    ).passed
    assert not verifier.verify_bundle(s3_full, sp_f, ls_f, mode="s3_gate", case_dir=c_full).passed
    assert (t01_dir / "worker_result.json") not in SZ.sizing_inputs(fake_ctx, 2, 1)

    # Gzip metrics transparent decompression in _flush_and_probe_sync
    class _GzipHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"{}")

        def do_GET(self) -> None:
            payload = gzip.compress(
                b'sglang:cached_tokens{tp="0"} 0.0\nsglang:num_running_reqs{tp="0"} 0.0\n'
            )
            self.send_response(200)
            self.send_header("Content-Encoding", "gzip")
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args: Any) -> None:
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), _GzipHandler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        probe = D._flush_and_probe_sync([f"http://127.0.0.1:{srv.server_port}"])
        assert probe["zero_verified"] is True and probe["pre_score_max_cached_tokens"] == 0
    finally:
        srv.shutdown()
        srv.server_close()
