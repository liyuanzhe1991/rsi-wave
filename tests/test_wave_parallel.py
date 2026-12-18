"""Wave parallel lifecycle, RoundSizing overlap, and S3 selection barrier tests.

Drives real `rsi.daemon.run_case_daemon` inside a single event loop with explicit
`asyncio.Event` barriers (zero sleep-based concurrency guesses) over local
`FakeClusterHarness`, temporary git repos, and isolated temporary `seal_root`.

Covers Acceptance Plan §4.4 (T16, T21, T27) and Implementation Brief contracts:
- S1 three-way parallelism, lease handoff, remote-exec exclusion before release,
  both completion orders, and healthy-branch reuse on re-entry
- S2 slow/fast/failing `sizing_online` overlap with development, review, and S3 merge
- Same-round reattempt reuse, S3 pre-prediction finish & session handoff,
  stop cancellation/cleanup, and stale-version no-overwrite protection
- S3 real independent trial exports: accurate 0-Sweep vs error/SLA-miss missing-point Sweep,
  S4 actual locked config, and rejection of forged `passed=True` / corrupted raw exports
- Next-round S2 feedback via production `RoundSizing`: verified dispatch inputs, recommended-point
  residual (never Sweep winner), distinct B1/B2/sweep `trial_run_ids`, cross-round + daemon-restart
  deduplication & session handoff, and timing invariance across fast/slow completion
- Per-task `wave_manifest.json` approval contract (no legacy top-level lists; profiler never merges)
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import re
from pathlib import Path
from typing import Any

import pytest

from rsi import daemon, hooks_guard, verifier
from rsi.contracts import (
    ENV_WORKTREE,
    G03_CASE_STOPPED_BY_USER,
    G08_NODE_LEASE_VIOLATION,
    G15_FORMAL_CONTRACT_VIOLATION,
    ROLE_E2E,
    ROLE_PROFILER,
    ROLE_WORKER,
    S1_PREPARE,
    S2_OPTIMIZE,
    S4_FORMAL,
    GateError,
)
from tests.fake_cluster_harness import (
    AgentInvocationRecord,
    FakeClusterHarness,
    read_json,
    read_jsonl,
    write_json,
)

_BARRIER_TIMEOUT_S = 10.0


def _bootstrap_case(
    tmp_path: Path,
    case_id: str,
    **harness_kwargs: Any,
) -> tuple[FakeClusterHarness, dict[str, Any], dict[str, Any], Any]:
    """Create an isolated harness sandbox, freeze S0, and return `(harness, spec, loop_state, hooks)`."""
    harness = FakeClusterHarness(tmp_path / case_id, case_id=case_id, **harness_kwargs)
    seed_spec = harness.build_seed_spec_file()
    init_res = daemon.run_s0_freeze(harness.case_dir, seed_spec, harness.seal_root)
    hooks = harness.make_daemon_hooks()
    return harness, init_res["case_spec"], init_res["loop_state"], hooks


async def _run_steps(harness: FakeClusterHarness, hooks: Any, max_steps: int) -> Any:
    return await daemon.run_case_daemon(
        harness.case_dir,
        harness.repo_root,
        harness.seal_root,
        hooks=hooks,
        max_steps=max_steps,
    )


async def _cleanup_daemon_task(
    harness: FakeClusterHarness,
    daemon_task: asyncio.Task[Any],
    *extra_releases: asyncio.Event,
) -> None:
    harness.release_all_barriers()
    for ev in extra_releases:
        ev.set()
    if not daemon_task.done():
        daemon_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await daemon_task


def _event_seq(harness: FakeClusterHarness, task_id: str, event: str) -> int | None:
    for item in harness.task_events:
        if item["task_id"] == task_id and item["event"] == event:
            return int(item["seq"])
    return None


def _run_default_handler(
    harness: FakeClusterHarness,
    req: dict[str, Any],
    *,
    default_stage: str = "",
) -> dict[str, Any]:
    """Delegate a test-installed task wrapper to the harness's default daemon dispatcher."""
    env = dict(req.get("env") or {})
    wt_raw = env.get(ENV_WORKTREE, "")
    worktree = Path(wt_raw) if wt_raw else None
    env_path_raw = req.get("envelope_path")
    return harness._dispatch_default_daemon_task(
        case_dir=Path(req["case_dir"]),
        role=str(req["role"]),
        task_id=str(req["task_id"]),
        stage=str(req.get("stage") or default_stage),
        env=env,
        worktree=worktree,
        output_paths=[Path(p) for p in (req.get("output_paths") or [])],
        prompt_text=str(req.get("prompt_text") or ""),
        envelope_path=Path(env_path_raw) if env_path_raw else None,
    )


def _read_leased_owners(case_dir: Path) -> dict[str, str]:
    lp = case_dir / "node_leases.json"
    if not lp.exists():
        return {}
    raw = read_json(lp)
    if not isinstance(raw, dict):
        return {}
    return {
        str(node): str(entry.get("task_id") or "")
        for node, entry in raw.items()
        if isinstance(entry, dict) and entry.get("status") in {"LEASED", "CLEANING"}
    }


def _required_input_paths(rec: AgentInvocationRecord) -> list[str]:
    text = rec.prompt_text or ""
    if not text and rec.envelope_path and rec.envelope_path.is_file():
        text = rec.envelope_path.read_text(encoding="utf-8")
    if "### Required Input Files" not in text:
        return []
    section = text.split("### Required Input Files", 1)[1].split("\n### ", 1)[0]
    out: list[str] = []
    for line in section.splitlines():
        m = re.match(r"^\s*-\s+`([^`]+)`\s*$", line)
        if m:
            out.append(m.group(1))
    return out


def _s4_round_runs(harness: FakeClusterHarness, round_id: int) -> list[dict[str, Any]]:
    return [r for r in harness.s4_formal_runs if not r["is_y0"] and r["round"] == round_id]


def _strip_volatile_ledger_fields(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    volatile = {
        "case_id",
        "base_trunk_sha",
        "source_commit_sha",
        "bundle_path",
        "recorded_at",
        "timestamp",
        "signed_at",
        "updated_at",
        "created_at",
        "commit_sha",
        "commit_c",
        "run_id",
        "raw_sha256",
        "audit_receipt_sha256",
        "audit_token_sha256",
    }
    return [{k: v for k, v in row.items() if k not in volatile} for row in rows]


def _wrap_remote_spy(
    base_hooks: Any,
    *,
    formal_wrapper: Any | None = None,
) -> tuple[Any, list[str]]:
    """Wrap `formal_exec_fn`, `cluster_exec_fn`, and `remote_probe_fn` to record every remote touch."""
    remote_calls: list[str] = []
    orig_formal = base_hooks.formal_exec_fn
    orig_cluster = base_hooks.cluster_exec_fn
    orig_probe = base_hooks.remote_probe_fn

    async def _formal(**kwargs: Any) -> Any:
        remote_calls.append(f"formal:{kwargs.get('run_id', '')}")
        if formal_wrapper is not None:
            return await formal_wrapper(orig_formal, **kwargs)
        return orig_formal(**kwargs)

    def _cluster(*args: Any, **kwargs: Any) -> Any:
        remote_calls.append(f"cluster:{kwargs.get('action', 'cleanup')}")
        return orig_cluster(*args, **kwargs)

    def _probe(*args: Any, **kwargs: Any) -> Any:
        remote_calls.append("probe")
        return orig_probe(*args, **kwargs)

    return (
        dataclasses.replace(
            base_hooks,
            formal_exec_fn=_formal,
            cluster_exec_fn=_cluster,
            remote_probe_fn=_probe,
        ),
        remote_calls,
    )


def _assert_s1_outputs(harness: FakeClusterHarness) -> None:
    assert (harness.case_dir / "cluster_model_recon.json").is_file()
    assert (harness.case_dir / "workload_replay.json").is_file()
    assert (harness.case_dir / "s1_architecture.md").is_file()
    assert not (harness.case_dir / "sizing_model_state.json").exists()
    assert read_json(harness.case_dir / "loop_state.json")["stage"] == S2_OPTIMIZE
    assert _read_leased_owners(harness.case_dir) == {}
    ledger = read_jsonl(harness.case_dir / "e2e_ledger.jsonl")
    assert len(ledger) == 1 and ledger[0]["entry_type"] == "Y0_BASELINE"


# ---------------------------------------------------------------------------
# 1. S1 Parallelism: Three-Way Start, Lease Handoff, Remote Exclusion, Re-entry
# ---------------------------------------------------------------------------
def test_wave_s1_parallel_three_way_lease_handoff_and_both_orders(tmp_path: Path) -> None:
    """S1 starts 3 branches together, gates remote Y0 until profiler hands off leases, and never blocks Architect on Y0."""

    async def _run_order_a() -> None:
        """Order A: all 3 start concurrently; profiler owns leases and blocks e2e remote exec until atomic handoff."""
        harness, _, _, base_hooks = _bootstrap_case(tmp_path, "case_s1_order_a")
        hooks, remote_calls = _wrap_remote_spy(base_hooks)
        prof_started, prof_release = harness.set_task_barrier("s1_profiler")
        sizing_started, sizing_release = harness.set_task_barrier("s1_sizing")
        e2e_started, e2e_release = harness.set_task_barrier("s1_e2e_y0")
        prof_done = asyncio.Event()

        def _prof_wrapper(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(harness, req, default_stage=S1_PREPARE)
            prof_done.set()
            return res

        harness.set_task_handler("s1_profiler", _prof_wrapper)
        daemon_task = asyncio.create_task(_run_steps(harness, hooks, max_steps=1))
        try:
            # Phase 1: all 3 branches start concurrently before any finishes
            await asyncio.wait_for(
                asyncio.gather(prof_started.wait(), sizing_started.wait(), e2e_started.wait()),
                timeout=_BARRIER_TIMEOUT_S,
            )
            assert _event_seq(harness, "s1_architect", "started") is None
            assert remote_calls == [] and harness.s4_formal_runs == []

            # Before profiler finishes: conflicting nodes belong strictly to s1_profiler; e2e remote exec is denied
            expected_prof = {n: "s1_profiler" for n in harness.node_ids}
            assert _read_leased_owners(harness.case_dir) == expected_prof
            prof_guard = hooks_guard.check_remote_exec_scope(
                harness.node_ids,
                stage=S1_PREPARE,
                role=ROLE_PROFILER,
                allowed_nodes=harness.node_ids,
                task_id="s1_profiler",
                case_dir=harness.case_dir,
            )
            e2e_guard = hooks_guard.check_remote_exec_scope(
                harness.node_ids,
                stage=S1_PREPARE,
                role=ROLE_E2E,
                allowed_nodes=harness.node_ids,
                task_id="s1_e2e_y0",
                case_dir=harness.case_dir,
            )
            assert prof_guard.allowed is True
            assert e2e_guard.allowed is False and e2e_guard.gate_code == G08_NODE_LEASE_VIOLATION

            # Phase 2: release profiler while sizing & e2e stay held -> leases hand off atomically to s1_e2e_y0
            prof_release.set()
            async with asyncio.timeout(_BARRIER_TIMEOUT_S):
                await prof_done.wait()
                while _read_leased_owners(harness.case_dir) == expected_prof:
                    await asyncio.sleep(0)
            expected_e2e = {n: "s1_e2e_y0" for n in harness.node_ids}
            assert _read_leased_owners(harness.case_dir) == expected_e2e
            assert (
                hooks_guard.check_remote_exec_scope(
                    harness.node_ids,
                    stage=S1_PREPARE,
                    role=ROLE_E2E,
                    allowed_nodes=harness.node_ids,
                    task_id="s1_e2e_y0",
                    case_dir=harness.case_dir,
                ).allowed
                is True
            )
            assert (
                hooks_guard.check_remote_exec_scope(
                    harness.node_ids,
                    stage=S1_PREPARE,
                    role=ROLE_PROFILER,
                    allowed_nodes=harness.node_ids,
                    task_id="s1_profiler",
                    case_dir=harness.case_dir,
                ).allowed
                is False
            )
            # s1_architect still waits because s1_sizing has not yet delivered workload_replay.json
            assert _event_seq(harness, "s1_architect", "started") is None
            assert remote_calls == ["cluster:cleanup_and_probe"]
            assert harness.s4_formal_runs == []

            # Phase 3: release sizing & e2e to finish S1
            sizing_release.set()
            e2e_release.set()
            exit_st = await asyncio.wait_for(daemon_task, timeout=_BARRIER_TIMEOUT_S)
            assert exit_st.reason == "MAX_STEPS_REACHED"
        finally:
            await _cleanup_daemon_task(harness, daemon_task)

        _assert_s1_outputs(harness)

    async def _run_order_b() -> None:
        """Order B: e2e finishes local prep while profiler is held (zero remote touch before release); Architect finishes before Y0 formal."""
        harness, _, _, base_hooks = _bootstrap_case(tmp_path, "case_s1_order_b")
        prof_started, prof_release = harness.set_task_barrier("s1_profiler")
        e2e_prep_done = asyncio.Event()
        arch_done = asyncio.Event()
        y0_formal_started = asyncio.Event()
        y0_formal_release = asyncio.Event()
        y0_formal_leases: dict[str, str] = {}

        def _e2e_wrapper(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(harness, req, default_stage=S1_PREPARE)
            e2e_prep_done.set()
            return res

        def _arch_wrapper(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(harness, req, default_stage=S1_PREPARE)
            arch_done.set()
            return res

        async def _gated_formal(orig_formal: Any, **kwargs: Any) -> Any:
            y0_formal_leases.update(_read_leased_owners(harness.case_dir))
            y0_formal_started.set()
            await y0_formal_release.wait()
            return orig_formal(**kwargs)

        hooks, remote_calls = _wrap_remote_spy(base_hooks, formal_wrapper=_gated_formal)
        harness.set_task_handler("s1_e2e_y0", _e2e_wrapper)
        harness.set_task_handler("s1_architect", _arch_wrapper)

        daemon_task = asyncio.create_task(_run_steps(harness, hooks, max_steps=1))
        try:
            # Phase 1: e2e completes local prep while profiler still holds conflicting leases
            await asyncio.wait_for(
                asyncio.gather(prof_started.wait(), e2e_prep_done.wait()),
                timeout=_BARRIER_TIMEOUT_S,
            )
            assert (harness.case_dir / "accuracy_subset_lock.json").is_file()
            # Critical remote-exclusion check: Y0 formal MUST NOT touch remote nodes before prof_release!
            assert not y0_formal_started.is_set()
            assert remote_calls == [] and harness.s4_formal_runs == []
            assert _read_leased_owners(harness.case_dir) == {
                n: "s1_profiler" for n in harness.node_ids
            }
            assert not arch_done.is_set()

            # Phase 2: release profiler -> Y0 formal acquires s1_e2e_y0 leases AND Architect finishes without waiting for Y0
            prof_release.set()
            await asyncio.wait_for(
                asyncio.gather(y0_formal_started.wait(), arch_done.wait()),
                timeout=_BARRIER_TIMEOUT_S,
            )
            assert y0_formal_leases == {n: "s1_e2e_y0" for n in harness.node_ids}
            assert (harness.case_dir / "s1_architecture.md").is_file()
            assert read_jsonl(harness.case_dir / "e2e_ledger.jsonl") == []

            # Phase 3: release Y0 formal to finish S1
            y0_formal_release.set()
            exit_st = await asyncio.wait_for(daemon_task, timeout=_BARRIER_TIMEOUT_S)
            assert exit_st.reason == "MAX_STEPS_REACHED"
        finally:
            await _cleanup_daemon_task(harness, daemon_task, y0_formal_release)

        _assert_s1_outputs(harness)

    async def _run_reentry_after_branch_failure() -> None:
        """Order C: ordinary s1_architect failure re-enters without redoing healthy branches or Y0."""
        harness, _, _, hooks = _bootstrap_case(tmp_path, "case_s1_reentry")
        arch_calls = 0

        def _flaky_arch(req: dict[str, Any]) -> dict[str, Any]:
            nonlocal arch_calls
            arch_calls += 1
            if arch_calls == 1:
                return {
                    "status": "FAILED",
                    "exit_code": 1,
                    "error": "transient architect error",
                    "artifacts_ready": False,
                }
            return _run_default_handler(harness, req, default_stage=S1_PREPARE)

        harness.set_task_handler("s1_architect", _flaky_arch)

        with pytest.raises(RuntimeError):
            await _run_steps(harness, hooks, max_steps=1)

        exit_st = await _run_steps(harness, hooks, max_steps=1)
        assert exit_st.reason == "MAX_STEPS_REACHED"
        _assert_s1_outputs(harness)

        counts = {
            tid: sum(1 for r in harness.invocations if r.task_id == tid)
            for tid in ("s1_profiler", "s1_sizing", "s1_e2e_y0", "s1_architect")
        }
        assert counts == {"s1_profiler": 1, "s1_sizing": 1, "s1_e2e_y0": 1, "s1_architect": 2}
        assert len([r for r in harness.s4_formal_runs if r["is_y0"]]) == 1

    asyncio.run(_run_order_a())
    asyncio.run(_run_order_b())
    asyncio.run(_run_reentry_after_branch_failure())


# ---------------------------------------------------------------------------
# 2. S2 Slow Sizing Overlaps Dev/Review/S3 Merge; Finishes & Hands Off Before S3 Prediction
# ---------------------------------------------------------------------------
def test_wave_s2_slow_sizing_overlaps_dev_and_finishes_before_s3_prediction(
    tmp_path: Path,
) -> None:
    """Holding `r1_a1_sizing_online` does not block S2 or S3 merge; S3 waits and receives its handed-off session."""

    async def _run() -> None:
        harness, _, _, hooks = _bootstrap_case(tmp_path, "case_s2_slow_sizing")
        await _run_steps(harness, hooks, max_steps=1)
        assert read_json(harness.case_dir / "loop_state.json")["stage"] == S2_OPTIMIZE

        sizing_started, sizing_release = harness.set_task_barrier("r1_a1_sizing_online")
        s3_merge_done = asyncio.Event()
        sizing_s3_started = asyncio.Event()

        def _online_wrapper(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(harness, req, default_stage=S2_OPTIMIZE)
            res["session_id"] = "sess_r1_online_handoff"
            return res

        def _s3_merge_wrapper(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(harness, req, default_stage="S3_INTEGRATE")
            s3_merge_done.set()
            return res

        def _sizing_s3_wrapper(req: dict[str, Any]) -> dict[str, Any]:
            sizing_s3_started.set()
            return _run_default_handler(harness, req, default_stage="S3_INTEGRATE")

        harness.set_task_handler("r1_a1_sizing_online", _online_wrapper)
        harness.set_task_handler("r1_a1_s3_merge", _s3_merge_wrapper)
        harness.set_task_handler("r1_a1_sizing_s3", _sizing_s3_wrapper)

        daemon_task = asyncio.create_task(_run_steps(harness, hooks, max_steps=3))  # S2 -> S3 -> S4
        try:
            await asyncio.wait_for(
                asyncio.gather(sizing_started.wait(), s3_merge_done.wait()),
                timeout=_BARRIER_TIMEOUT_S,
            )
            # Worker, review, and S3 merge all completed while sizing_online is still held
            assert _event_seq(harness, "r1_a1_t01", "finished") is not None
            assert _event_seq(harness, "r1_a1_architect_review", "finished") is not None
            assert _event_seq(harness, "r1_a1_s3_merge", "finished") is not None
            assert not sizing_s3_started.is_set()
            assert _event_seq(harness, "r1_a1_sizing_online", "finished") is None
            assert not (harness.case_dir / "sizing_model_state.json").exists()

            wm = read_json(harness.case_dir / "rounds" / "r1" / "attempt_1" / "wave_manifest.json")
            assert "approved_task_ids" not in wm
            assert wm["tasks"][0]["status"] == "APPROVED_FOR_S3"

            sizing_release.set()
            await asyncio.wait_for(sizing_s3_started.wait(), timeout=_BARRIER_TIMEOUT_S)
            exit_st = await asyncio.wait_for(daemon_task, timeout=_BARRIER_TIMEOUT_S)
            assert exit_st.reason == "MAX_STEPS_REACHED"
        finally:
            await _cleanup_daemon_task(harness, daemon_task)

        online_fin = _event_seq(harness, "r1_a1_sizing_online", "finished")
        s3_pred_start = _event_seq(harness, "r1_a1_sizing_s3", "started")
        assert online_fin is not None and s3_pred_start is not None and online_fin < s3_pred_start

        online_recs = [r for r in harness.invocations if r.task_id == "r1_a1_sizing_online"]
        assert len(online_recs) == 1 and online_recs[0].allowed_nodes == []

        attempt_model = harness.case_dir / "rounds" / "r1" / "attempt_1" / "sizing_model_state.json"
        root_model = harness.case_dir / "sizing_model_state.json"
        assert read_json(attempt_model)["calibration_residuals"] == []
        assert read_json(root_model)["model_version"] == read_json(attempt_model)["model_version"]

        # Discriminative session handoff + verified dispatch inputs into sizing_s3
        s3_sizing_rec = next(r for r in harness.invocations if r.task_id == "r1_a1_sizing_s3")
        assert s3_sizing_rec.resume_id == "sess_r1_online_handoff"
        s3_inputs = _required_input_paths(s3_sizing_rec)
        assert any(p.endswith("r1_a1_t01/worker_result.json") for p in s3_inputs)
        assert any(p.endswith("s3_bundle/handoff_manifest.json") for p in s3_inputs)
        assert any(p.endswith("/sizing_model_state.json") for p in s3_inputs)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. Sizing Failure Doesn't Change Approval; Early Finish Doesn't Skip Dev/Review
# ---------------------------------------------------------------------------
def test_wave_s2_sizing_error_and_early_finish_invariants(tmp_path: Path) -> None:
    """Sizing crash preserves approved set & S3 prediction; early sizing finish still waits for workers."""

    async def _run_sizing_failure() -> None:
        harness, _, _, hooks = _bootstrap_case(tmp_path, "case_s2_sizing_err")
        await _run_steps(harness, hooks, max_steps=1)

        def _failing_sizing(_req: dict[str, Any]) -> dict[str, Any]:
            raise RuntimeError("synthetic sizing_online crash")

        harness.set_task_handler("r1_a1_sizing_online", _failing_sizing)
        exit_st = await _run_steps(harness, hooks, max_steps=3)  # S2 -> S3 -> S4
        assert exit_st.reason == "MAX_STEPS_REACHED"

        wm = read_json(harness.case_dir / "rounds" / "r1" / "attempt_1" / "wave_manifest.json")
        assert [t["task_id"] for t in wm["tasks"] if t["status"] == "APPROVED_FOR_S3"] == [
            "r1_a1_t01"
        ]
        assert not (harness.case_dir / "sizing_model_state.json").exists()
        assert read_json(harness.case_dir / "loop_state.json")["current_round"] == 2
        s3_rec = next(r for r in harness.invocations if r.task_id == "r1_a1_sizing_s3")
        s3_inputs = _required_input_paths(s3_rec)
        assert any(p.endswith("r1_a1_t01/worker_result.json") for p in s3_inputs)
        assert any(p.endswith("s3_bundle/handoff_manifest.json") for p in s3_inputs)

    async def _run_sizing_early_finish() -> None:
        harness, _, _, hooks = _bootstrap_case(tmp_path, "case_s2_sizing_early")
        await _run_steps(harness, hooks, max_steps=1)

        worker_started, worker_release = harness.set_task_barrier("r1_a1_t01")
        sizing_done = asyncio.Event()

        def _fast_sizing(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(harness, req, default_stage=S2_OPTIMIZE)
            sizing_done.set()
            return res

        harness.set_task_handler("r1_a1_sizing_online", _fast_sizing)
        daemon_task = asyncio.create_task(_run_steps(harness, hooks, max_steps=1))  # S2 only
        try:
            await asyncio.wait_for(
                asyncio.gather(sizing_done.wait(), worker_started.wait()),
                timeout=_BARRIER_TIMEOUT_S,
            )
            assert _event_seq(harness, "r1_a1_architect_review", "started") is None
            assert _event_seq(harness, "r1_a1_s3_merge", "started") is None
            assert _event_seq(harness, "r1_a1_t01", "finished") is None

            worker_release.set()
            exit_st = await asyncio.wait_for(daemon_task, timeout=_BARRIER_TIMEOUT_S)
            assert exit_st.reason == "MAX_STEPS_REACHED"
        finally:
            await _cleanup_daemon_task(harness, daemon_task)

        w_fin = _event_seq(harness, "r1_a1_t01", "finished")
        rev_start = _event_seq(harness, "r1_a1_architect_review", "started")
        assert w_fin is not None and rev_start is not None and w_fin < rev_start
        assert sum(1 for r in harness.invocations if r.task_id == "r1_a1_sizing_online") == 1

    asyncio.run(_run_sizing_failure())
    asyncio.run(_run_sizing_early_finish())


# ---------------------------------------------------------------------------
# 4. Same-Round Reattempt Reuse, Stop Cancellation Cleanup, & Stale-Version Guard
# ---------------------------------------------------------------------------
def test_wave_s2_same_round_reuse_stop_cleanup_and_no_stale_overwrite(tmp_path: Path) -> None:
    """One `sizing_online` per round_id across reattempts; stop cancels in-flight; stale model never overwrites."""

    async def _run_same_round_reuse() -> None:
        harness, _, _, hooks = _bootstrap_case(tmp_path, "case_s2_reuse")
        harness.s3_activation_fail_once = True

        def _r1_online(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(harness, req, default_stage=S2_OPTIMIZE)
            res["session_id"] = "sess_r1_reuse_handoff"
            return res

        harness.set_task_handler("r1_a1_sizing_online", _r1_online)
        # S1, r1/a1 S2, r1/a1 S3(fail), r1/a2 S2, r1/a2 S3, r1/a2 S4, r2/a1 S2
        exit_st = await _run_steps(harness, hooks, max_steps=7)
        assert exit_st.reason == "MAX_STEPS_REACHED"

        online_ids = [
            r.task_id for r in harness.invocations if r.task_id.endswith("_sizing_online")
        ]
        assert online_ids == ["r1_a1_sizing_online", "r2_a1_sizing_online"]
        r1_a2_s3 = next(r for r in harness.invocations if r.task_id == "r1_a2_sizing_s3")
        assert r1_a2_s3.resume_id == "sess_r1_reuse_handoff"

    async def _run_stop_cancels_in_flight() -> None:
        harness, _, _, hooks = _bootstrap_case(tmp_path, "case_s2_stop_cancel")
        await _run_steps(harness, hooks, max_steps=1)

        sizing_started, _sizing_release = harness.set_task_barrier("r1_a1_sizing_online")
        worker_started, worker_release = harness.set_task_barrier("r1_a1_t01")

        daemon_task = asyncio.create_task(_run_steps(harness, hooks, max_steps=4))
        try:
            await asyncio.wait_for(
                asyncio.gather(sizing_started.wait(), worker_started.wait()),
                timeout=_BARRIER_TIMEOUT_S,
            )
            write_json(
                harness.case_dir / "stop_state.json",
                {
                    "schema_version": "rsi.stop_state.v1",
                    "stopped": True,
                    "reason": "operator stop during in-flight sizing",
                },
            )
            worker_release.set()
            exit_st = await asyncio.wait_for(daemon_task, timeout=_BARRIER_TIMEOUT_S)
            assert exit_st.reason == G03_CASE_STOPPED_BY_USER
        finally:
            await _cleanup_daemon_task(harness, daemon_task)

        assert _event_seq(harness, "r1_a1_sizing_online", "cancelled") is not None
        assert not (harness.case_dir / "sizing_model_state.json").exists()

    async def _run_stale_version_no_overwrite() -> None:
        harness, _, _, hooks = _bootstrap_case(tmp_path, "case_s2_stale_ver")
        await _run_steps(harness, hooks, max_steps=1)
        write_json(
            harness.case_dir / "sizing_model_state.json",
            {
                "schema_version": "rsi.sizing_model_state.v1",
                "case_id": harness.case_id,
                "model_version": 5,
                "calibration_residuals": [{"round": 0, "attempt": 1, "note": "authoritative_v5"}],
                "updated_at": "2026-01-20T00:00:00Z",
            },
        )

        def _stale_v1_sizing(req: dict[str, Any]) -> dict[str, Any]:
            out_paths = [Path(p) for p in (req.get("output_paths") or [])]
            target = (
                out_paths[0]
                if out_paths
                else (harness.case_dir / "rounds" / "r1" / "attempt_1" / "sizing_model_state.json")
            )
            write_json(
                target,
                {
                    "schema_version": "rsi.sizing_model_state.v1",
                    "case_id": harness.case_id,
                    "model_version": 1,
                    "calibration_residuals": [],
                    "updated_at": "2026-01-01T00:00:00Z",
                },
            )
            return {"tool_calls_count": 2, "artifacts_ready": True}

        harness.set_task_handler("r1_a1_sizing_online", _stale_v1_sizing)
        await _run_steps(harness, hooks, max_steps=2)  # S2 -> S3

        root_after = read_json(harness.case_dir / "sizing_model_state.json")
        assert root_after["model_version"] == 5
        assert root_after["calibration_residuals"][0]["note"] == "authoritative_v5"

    asyncio.run(_run_same_round_reuse())
    asyncio.run(_run_stop_cancels_in_flight())
    asyncio.run(_run_stale_version_no_overwrite())


# ---------------------------------------------------------------------------
# 5. S3 Selection: Accurate 0-Sweep vs Error/SLA-Miss Missing-Point Sweep & S4 Config
# ---------------------------------------------------------------------------
def test_wave_s3_selection_accurate_vs_error_vs_sla_miss_and_forged_verdict(
    tmp_path: Path,
) -> None:
    """Same S3 prediction tested under accurate, out-of-tolerance, SLA-miss, forged-pass, & corrupt raw."""
    base_grid = [8, 12, 16, 20]
    pool_cfg = {"tp": 8, "dp": 4}
    ok_sla = {"ttft_ms": 310.0, "itl_ms": 11.0, "tpot_ms": 11.0}
    bad_sla = {"ttft_ms": 3500.0, "itl_ms": 80.0, "tpot_ms": 80.0}

    async def _run_case(
        case_id: str, plan: dict[str, Any], *, steps: int = 4
    ) -> FakeClusterHarness:
        harness, _, _, hooks = _bootstrap_case(tmp_path, case_id)
        harness.sizing_plans = [plan]
        await _run_steps(harness, hooks, max_steps=steps)
        return harness

    # Case A: Accurate (+2% <= 10%) & SLA met -> direct adoption, ZERO sweep trials, S4 runs C=16
    h_acc = asyncio.run(
        _run_case(
            "case_s3_accurate",
            {
                "c_star": 16,
                "pool_config": pool_cfg,
                "predicted_tok_s_per_unit": 150.0,
                "abba_observed_tps": 153.0,
                "abba_export_kwargs": ok_sla,
                "narrow_sweep_grid": base_grid,
            },
        )
    )
    abba_acc = read_json(
        h_acc.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle" / "abba_verdict.json"
    )
    assert abba_acc["passed"] is True and abba_acc["abba_verified"] is True
    assert abba_acc["sweep_triggered"] is False
    assert abba_acc["selection_method"] == "abba_direct"
    assert abba_acc["selected_concurrency"] == 16
    assert [tr["arm"] for tr in abba_acc["trials"]] == ["A", "B", "B", "A"]
    assert not any(tr["arm"] == "sweep" for tr in h_acc.s3_trial_records)
    assert not any(r.task_id.endswith("_s3_narrow_sweep") for r in h_acc.invocations)
    s4_acc = _s4_round_runs(h_acc, 1)
    assert (
        len(s4_acc) == 1 and s4_acc[0]["concurrency"] == 16 and s4_acc[0]["pool_config"] == pool_cfg
    )

    # Case B: Out-of-tolerance (+20% > 10%) but C*=16 meets SLA -> Sweep ONLY missing [8, 12, 20], C=16 wins!
    h_err = asyncio.run(
        _run_case(
            "case_s3_over_tol",
            {
                "c_star": 16,
                "pool_config": pool_cfg,
                "predicted_tok_s_per_unit": 150.0,
                "abba_observed_tps": 180.0,
                "abba_export_kwargs": {"ttft_ms": 340.0, "itl_ms": 13.0, "tpot_ms": 13.0},
                "narrow_sweep_grid": base_grid,
                "sweep_points": [
                    {"concurrency": 8, "tok_s_per_unit": 120.0, "export_kwargs": ok_sla},
                    {"concurrency": 12, "tok_s_per_unit": 145.0, "export_kwargs": ok_sla},
                    {"concurrency": 20, "tok_s_per_unit": 170.0, "export_kwargs": ok_sla},
                ],
            },
        )
    )
    abba_err = read_json(
        h_err.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle" / "abba_verdict.json"
    )
    assert abba_err["passed"] is True and abba_err["sweep_triggered"] is True
    assert abba_err["selection_method"] == "narrow_sweep"
    assert abba_err["selected_concurrency"] == 16
    assert [tr["concurrency"] for tr in h_err.s3_trial_records if tr["arm"] == "sweep"] == [
        8,
        12,
        20,
    ]
    assert [tr["arm"] for tr in abba_err["trials"][:4]] == ["A", "B", "B", "A"]
    s4_err = _s4_round_runs(h_err, 1)
    assert len(s4_err) == 1 and s4_err[0]["concurrency"] == 16

    # Case C: SLA miss at C*=16 + forged `passed=True, selected_concurrency=16` MUST BE IGNORED!
    h_sla = asyncio.run(
        _run_case(
            "case_s3_sla_miss_and_forged_pass",
            {
                "c_star": 16,
                "pool_config": pool_cfg,
                "predicted_tok_s_per_unit": 150.0,
                "abba_observed_tps": 152.0,
                "abba_export_kwargs": bad_sla,
                "forged_verdict_fields": {
                    "passed": True,
                    "abba_verified": True,
                    "sla_met": True,
                    "sweep_triggered": False,
                    "selected_concurrency": 16,
                    "selection_method": "abba_direct",
                },
                "narrow_sweep_grid": base_grid,
                "sweep_points": [
                    {"concurrency": 8, "tok_s_per_unit": 115.0, "export_kwargs": ok_sla},
                    {"concurrency": 12, "tok_s_per_unit": 142.0, "export_kwargs": ok_sla},
                    {"concurrency": 20, "tok_s_per_unit": 165.0, "export_kwargs": bad_sla},
                ],
            },
        )
    )
    abba_sla = read_json(
        h_sla.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle" / "abba_verdict.json"
    )
    assert abba_sla["passed"] is True and abba_sla["sweep_triggered"] is True
    assert abba_sla["selection_method"] == "narrow_sweep"
    assert abba_sla["selected_concurrency"] == 12
    assert [tr["concurrency"] for tr in h_sla.s3_trial_records if tr["arm"] == "sweep"] == [
        8,
        12,
        20,
    ]
    s4_sla = _s4_round_runs(h_sla, 1)
    assert len(s4_sla) == 1 and s4_sla[0]["concurrency"] == 12

    # Case D (Negative): Corrupted raw export / digest mismatch MUST NOT trigger miscalibration Sweep or enter S4
    async def _run_corrupt_trial_negative() -> None:
        h_bad, _, _, hooks = _bootstrap_case(tmp_path, "case_s3_corrupt_raw")
        h_bad.sizing_plans = [
            {
                "c_star": 16,
                "pool_config": pool_cfg,
                "predicted_tok_s_per_unit": 150.0,
                "abba_observed_tps": 151.0,
                "abba_export_kwargs": ok_sla,
                "narrow_sweep_grid": base_grid,
            }
        ]

        def _corrupt_abba_handler(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(h_bad, req, default_stage="S3_INTEGRATE")
            s3_dir = h_bad.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle"
            verdict = read_json(s3_dir / "abba_verdict.json")
            b_trial = next(t for t in verdict["trials"] if t["arm"] == "B")
            raw_json_path = s3_dir / b_trial["client_raw_dir"] / "profile_export_aiperf.json"
            raw_doc = read_json(raw_json_path)
            raw_doc["output_token_throughput"]["avg"] = 999999.0
            write_json(raw_json_path, raw_doc)
            verdict["passed"] = True
            write_json(s3_dir / "abba_verdict.json", verdict)
            return res

        h_bad.set_task_handler("r1_a1_s3_abba", _corrupt_abba_handler)
        await _run_steps(h_bad, hooks, max_steps=3)  # S1 -> S2 -> S3
        assert not any(r.task_id.endswith("_s3_narrow_sweep") for r in h_bad.invocations)
        assert read_json(h_bad.case_dir / "loop_state.json")["stage"] != S4_FORMAL

    asyncio.run(_run_corrupt_trial_negative())


# ---------------------------------------------------------------------------
# 6. Next-Round S2 Feedback: Production Residual, Cross-Round/Restart Dedup, Timing Invariance
# ---------------------------------------------------------------------------
def test_wave_next_round_s2_feedback_dedup_and_timing_invariance(tmp_path: Path) -> None:
    """Real daemon S2/S3 path calibrates on C* (not Sweep winner), preserves distinct trials, deduplicates on restart, and is timing-invariant."""
    ok_sla = {"ttft_ms": 320.0, "itl_ms": 12.0, "tpot_ms": 12.0}
    bad_sla = {"ttft_ms": 3500.0, "itl_ms": 80.0, "tpot_ms": 80.0}

    def _plan_triplet() -> list[dict[str, Any]]:
        return [
            {
                "c_star": 24,
                "predicted_tok_s_per_unit": 185.0,
                "abba_observed_tps": 132.0,
                "abba_export_kwargs": bad_sla,
                "narrow_sweep_grid": [12, 16, 20],
                "sweep_points": [
                    {"concurrency": 12, "tok_s_per_unit": 128.0, "export_kwargs": ok_sla},
                    {"concurrency": 16, "tok_s_per_unit": 149.0, "export_kwargs": ok_sla},
                    {"concurrency": 20, "tok_s_per_unit": 160.0, "export_kwargs": bad_sla},
                ],
            },
            {
                "c_star": 16,
                "predicted_tok_s_per_unit": 155.0,
                "abba_observed_tps": 155.0,
                "abba_export_kwargs": ok_sla,
                "narrow_sweep_grid": [12, 16, 20],
            },
            {
                "c_star": 16,
                "predicted_tok_s_per_unit": 158.0,
                "abba_observed_tps": 158.0,
                "abba_export_kwargs": ok_sla,
                "narrow_sweep_grid": [12, 16, 20],
            },
        ]

    async def _run_r1_r2(case_id: str, *, slow_r2_sizing: bool) -> tuple[FakeClusterHarness, Any]:
        harness, _, _, hooks = _bootstrap_case(tmp_path, case_id)
        harness.round_throughputs = [149.0, 155.0, 158.0]
        harness.sizing_plans = _plan_triplet()

        # Run S1 -> R1 S2 -> R1 S3; verify S3 never writes calibration residuals directly
        await _run_steps(harness, hooks, max_steps=3)
        root_model_p = harness.case_dir / "sizing_model_state.json"
        if root_model_p.exists():
            assert not (read_json(root_model_p).get("calibration_residuals") or [])

        def _r2_online(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(harness, req, default_stage=S2_OPTIMIZE)
            res["session_id"] = "sess_r2_online_handoff"
            return res

        harness.set_task_handler("r2_a1_sizing_online", _r2_online)

        if slow_r2_sizing:
            r2_started, r2_release = harness.set_task_barrier("r2_a1_sizing_online")
            r2_merge_done = asyncio.Event()
            r2_s3_started = asyncio.Event()

            def _r2_merge(req: dict[str, Any]) -> dict[str, Any]:
                res = _run_default_handler(harness, req, default_stage="S3_INTEGRATE")
                r2_merge_done.set()
                return res

            def _r2_s3_sizing(req: dict[str, Any]) -> dict[str, Any]:
                r2_s3_started.set()
                return _run_default_handler(harness, req, default_stage="S3_INTEGRATE")

            harness.set_task_handler("r2_a1_s3_merge", _r2_merge)
            harness.set_task_handler("r2_a1_sizing_s3", _r2_s3_sizing)
            daemon_task = asyncio.create_task(_run_steps(harness, hooks, max_steps=4))
            try:
                await asyncio.wait_for(
                    asyncio.gather(r2_started.wait(), r2_merge_done.wait()),
                    timeout=_BARRIER_TIMEOUT_S,
                )
                assert not r2_s3_started.is_set()
                assert read_json(root_model_p)["model_version"] == 1
                assert read_json(root_model_p)["calibration_residuals"] == []
                r2_release.set()
                await asyncio.wait_for(daemon_task, timeout=_BARRIER_TIMEOUT_S)
            finally:
                await _cleanup_daemon_task(harness, daemon_task)

            r2_fin = _event_seq(harness, "r2_a1_sizing_online", "finished")
            r2_s3_start = _event_seq(harness, "r2_a1_sizing_s3", "started")
            assert r2_fin is not None and r2_s3_start is not None and r2_fin < r2_s3_start
        else:
            await _run_steps(harness, hooks, max_steps=4)  # R1 S4 -> R2 S2 -> R2 S3 -> R2 S4
        return harness, hooks

    def _assert_r1_residual(row: dict[str, Any]) -> list[str]:
        assert row["round"] == 1 and row["attempt"] == 1
        assert row["recommended_concurrency"] == 24
        # Calibrated strictly against recommended C*=24 (132.0), NEVER Sweep winner C=16 (149.0)
        assert row["observed_at_c_star_tok_s_per_unit"] == pytest.approx(132.0, rel=1e-3)
        assert row["signed_error_pct"] == pytest.approx((132.0 - 185.0) / 185.0 * 100.0, abs=0.1)
        assert row["selected_concurrency"] == 16 and row["selection_method"] == "narrow_sweep"
        tids = list(row["trial_run_ids"])
        assert len(tids) == len(set(tids)) == 7
        assert len(row["raw_sha256s"]) == 7
        assert "r1_a1_abba_b1" in tids and "r1_a1_abba_b2" in tids
        assert len([tid for tid in tids if "_sweep_" in tid]) == 3
        return tids

    h_fast, hooks_fast = asyncio.run(_run_r1_r2("case_fb_fast", slow_r2_sizing=False))
    h_slow, _ = asyncio.run(_run_r1_r2("case_fb_slow", slow_r2_sizing=True))

    # 1. Verify real daemon dispatch inputs, session handoff, and production-populated R1 residual on BOTH runs
    for h in (h_fast, h_slow):
        r2_online_recs = [r for r in h.invocations if r.task_id == "r2_a1_sizing_online"]
        assert len(r2_online_recs) == 1
        r2_in = _required_input_paths(r2_online_recs[0])
        assert any(p.endswith("/sizing_model_state.json") for p in r2_in)
        assert any(p.endswith("rounds/r1/attempt_1/sizing_recommendation.json") for p in r2_in)
        assert any(p.endswith("rounds/r1/attempt_1/s3_bundle/abba_verdict.json") for p in r2_in)
        assert any(p.endswith("r1_a1_t01/worker_result.json") for p in r2_in)

        r2_s3_rec = next(r for r in h.invocations if r.task_id == "r2_a1_sizing_s3")
        assert r2_s3_rec.resume_id == "sess_r2_online_handoff"

        # Fake candidate left calibration_residuals empty; production RoundSizing populated verified R1 residual
        cand_r2 = read_json(h.case_dir / "rounds" / "r2" / "attempt_1" / "sizing_model_state.json")
        assert cand_r2["calibration_residuals"] == []
        assert "adopted_trial_ids" not in cand_r2

    model_fast = read_json(h_fast.case_dir / "sizing_model_state.json")
    model_slow = read_json(h_slow.case_dir / "sizing_model_state.json")
    assert "adopted_trial_ids" not in model_fast and "adopted_trial_ids" not in model_slow
    assert model_fast["model_version"] == 2 and model_slow["model_version"] == 2
    assert len(model_fast["calibration_residuals"]) == 1
    assert len(model_slow["calibration_residuals"]) == 1
    r1_tids_fast = _assert_r1_residual(model_fast["calibration_residuals"][0])
    r1_tids_slow = _assert_r1_residual(model_slow["calibration_residuals"][0])
    assert r1_tids_fast == r1_tids_slow

    # 2. Timing invariance: changing only sizing_online completion timing preserves locked configs & ledger
    for rnd in (1, 2):
        hm_fast = read_json(
            h_fast.case_dir
            / "rounds"
            / f"r{rnd}"
            / "attempt_1"
            / "s3_bundle"
            / "handoff_manifest.json"
        )
        hm_slow = read_json(
            h_slow.case_dir
            / "rounds"
            / f"r{rnd}"
            / "attempt_1"
            / "s3_bundle"
            / "handoff_manifest.json"
        )
        assert hm_fast["locked_operating_point"] == hm_slow["locked_operating_point"]

    ledger_fast = _strip_volatile_ledger_fields(read_jsonl(h_fast.case_dir / "e2e_ledger.jsonl"))
    ledger_slow = _strip_volatile_ledger_fields(read_jsonl(h_slow.case_dir / "e2e_ledger.jsonl"))
    assert ledger_fast == ledger_slow

    # 3. Real cross-round + daemon-restart re-entry on h_fast (R3 a1 fails S3 activation -> fresh daemon restarts R3 a2)
    async def _run_r3_restart_reentry() -> None:
        h_fast.s3_activation_fail_once = True
        r3_sz_done = asyncio.Event()

        def _r3_online(req: dict[str, Any]) -> dict[str, Any]:
            res = _run_default_handler(h_fast, req, default_stage=S2_OPTIMIZE)
            res["session_id"] = "sess_r3_online_handoff"
            r3_sz_done.set()
            return res

        async def _r3_review_wait_sizing(req: dict[str, Any]) -> dict[str, Any]:
            await asyncio.wait_for(r3_sz_done.wait(), timeout=_BARRIER_TIMEOUT_S)
            return _run_default_handler(h_fast, req, default_stage=S2_OPTIMIZE)

        h_fast.set_task_handler("r3_a1_sizing_online", _r3_online)
        h_fast.set_task_handler("r3_a1_architect_review", _r3_review_wait_sizing)

        # Daemon run A: R3 a1 S2 (publishes v3) -> R3 a1 S3 (activation fails -> routes to R3 a2 S2)
        await _run_steps(h_fast, hooks_fast, max_steps=2)
        ls_mid = read_json(h_fast.case_dir / "loop_state.json")
        assert ls_mid["stage"] == S2_OPTIMIZE
        assert ls_mid["current_round"] == 3 and ls_mid["current_attempt"] == 2

        # Daemon run B (fresh RoundSizing instance = true process restart): R3 a2 S2 -> R3 a2 S3
        await _run_steps(h_fast, hooks_fast, max_steps=2)

    asyncio.run(_run_r3_restart_reentry())

    # Dispatch inputs for R3 sizing_online included verified R2 S3 artifacts & v2 model
    r3_online_rec = next(r for r in h_fast.invocations if r.task_id == "r3_a1_sizing_online")
    r3_in = _required_input_paths(r3_online_rec)
    assert any(p.endswith("/sizing_model_state.json") for p in r3_in)
    assert any(p.endswith("rounds/r2/attempt_1/sizing_recommendation.json") for p in r3_in)
    assert any(p.endswith("rounds/r2/attempt_1/s3_bundle/abba_verdict.json") for p in r3_in)

    # Call counts & disk-restart session handoff: R3 ran sizing_online ONCE; r3_a2_sizing_s3 resumed its session
    online_ids = [r.task_id for r in h_fast.invocations if r.task_id.endswith("_sizing_online")]
    assert online_ids == ["r1_a1_sizing_online", "r2_a1_sizing_online", "r3_a1_sizing_online"]
    r3_a2_s3 = next(r for r in h_fast.invocations if r.task_id == "r3_a2_sizing_s3")
    assert r3_a2_s3.resume_id == "sess_r3_online_handoff"

    # Cross-round & restart dedup: R1 appears ONCE (exact 7 trials) + R2 appears ONCE (4 ABBA trials)
    model_v3 = read_json(h_fast.case_dir / "sizing_model_state.json")
    assert model_v3["model_version"] == 3 and model_v3["last_online_round"] == 3
    assert "adopted_trial_ids" not in model_v3
    res_v3 = model_v3["calibration_residuals"]
    assert [(r["round"], r["attempt"]) for r in res_v3] == [(1, 1), (2, 1)]
    assert _assert_r1_residual(res_v3[0]) == r1_tids_fast
    assert res_v3[1]["recommended_concurrency"] == 16
    assert res_v3[1]["observed_at_c_star_tok_s_per_unit"] == pytest.approx(155.0, rel=1e-3)
    r2_tids = list(res_v3[1]["trial_run_ids"])
    assert len(r2_tids) == len(set(r2_tids)) == 4


# ---------------------------------------------------------------------------
# 7. Wave Manifest Approval Contract: Per-Task Status Only, Profiler Never Merges
# ---------------------------------------------------------------------------
def test_wave_manifest_per_task_status_contract_and_profiler_no_merge() -> None:
    """`verifier.resolve_approved_task_ids` accepts only reviewed per-task status and rejects legacy/invalid lists."""
    valid_manifest = {
        "schema_version": "rsi.wave_manifest.v1",
        "round": 1,
        "attempt": 1,
        "tasks": [
            {"task_id": "t_w1", "role": ROLE_WORKER, "status": "APPROVED_FOR_S3"},
            {"task_id": "t_w2", "role": ROLE_WORKER, "status": "SHELVED"},
            {"task_id": "t_p1", "role": ROLE_PROFILER, "status": "COMPLETED"},
        ],
    }
    assert verifier.resolve_approved_task_ids(valid_manifest) == ["t_w1"]

    empty_valid = {
        "schema_version": "rsi.wave_manifest.v1",
        "round": 1,
        "attempt": 1,
        "tasks": [
            {"task_id": "t_w1", "role": ROLE_WORKER, "status": "SHELVED"},
            {"task_id": "t_p1", "role": ROLE_PROFILER, "status": "COMPLETED"},
        ],
    }
    assert verifier.resolve_approved_task_ids(empty_valid) == []

    invalid_cases: list[tuple[str, dict[str, Any]]] = [
        (
            "legacy_top_level_non_empty",
            {
                "approved_task_ids": ["t_w1"],
                "tasks": [{"task_id": "t_w1", "role": ROLE_WORKER, "status": "APPROVED_FOR_S3"}],
            },
        ),
        (
            "legacy_top_level_explicit_empty",
            {
                "approved_task_ids": [],
                "tasks": [{"task_id": "t_w1", "role": ROLE_WORKER, "status": "SHELVED"}],
            },
        ),
        (
            "pending_unreviewed_worker",
            {"tasks": [{"task_id": "t_w1", "role": ROLE_WORKER, "status": "PENDING"}]},
        ),
        (
            "duplicate_task_id",
            {
                "tasks": [
                    {"task_id": "t_dup", "role": ROLE_WORKER, "status": "APPROVED_FOR_S3"},
                    {"task_id": "t_dup", "role": ROLE_WORKER, "status": "SHELVED"},
                ],
            },
        ),
        (
            "profiler_approved_for_s3",
            {"tasks": [{"task_id": "t_p1", "role": ROLE_PROFILER, "status": "APPROVED_FOR_S3"}]},
        ),
    ]
    for label, bad_manifest in invalid_cases:
        with pytest.raises(GateError) as exc_info:
            verifier.resolve_approved_task_ids(bad_manifest)
        assert exc_info.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION, (
            f"Expected G15 for invalid manifest case {label!r}, got {exc_info.value.gate_code!r}"
        )
