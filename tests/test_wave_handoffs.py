"""Behavioral regressions for S1 post-cleanup lease handoff and S3 fallback resume.

Runs offline over isolated `tmp_path` sandboxes, independent `seal_root`,
`FakeClusterHarness`, and local process or `asyncio.Event` barriers.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import dataclasses
import json
import multiprocessing
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from rsi import __main__ as cli
from rsi import agent_runner, daemon, hooks_guard, state_store
from rsi import contracts as C
from rsi import wave_scheduler as WS
from tests.fake_cluster_harness import (
    FakeClusterHarness,
    make_accuracy_subset_lock,
    read_json,
    read_jsonl,
    sha256_file,
    write_aiperf_export,
    write_handoff_bundle,
    write_json,
    write_pre_score_cache_zero,
    write_s3_trial,
)
from tools import managed_cluster_exec as mce
from tools import openai_accuracy_harness

_T = 10.0
_NODES = ("node-01", "node-02")
_PROF = {"node-01": "s1_profiler", "node-02": "s1_profiler"}
_E2E = {"node-01": "s1_e2e_y0", "node-02": "s1_e2e_y0"}
_G03, _G08, _G15 = (
    C.G03_CASE_STOPPED_BY_USER,
    C.G08_NODE_LEASE_VIOLATION,
    C.G15_FORMAL_CONTRACT_VIOLATION,
)
_SWEEP_PLAN = [
    {
        "c_star": 16,
        "predicted_tok_s_per_unit": 140.0,
        "abba_b_trials": [88.0, 92.0],
        "abba_sla_met": True,
        "narrow_sweep_grid": [12, 16, 20],
        "sweep_points": [
            {"concurrency": 12, "tok_s_per_unit": 125.0, "sla_met": True},
            {"concurrency": 20, "tok_s_per_unit": 150.0, "sla_met": True},
        ],
    }
]


@dataclasses.dataclass
class _Spy:
    clean: list[tuple[str, list[str], dict[str, str]]] = dataclasses.field(default_factory=list)
    formal: list[tuple[str, list[str], list[str]]] = dataclasses.field(default_factory=list)
    dispatched: list[str] = dataclasses.field(default_factory=list)
    clean_s: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    clean_r: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)


def _leases(case_dir: Path) -> dict[str, str]:
    lp = case_dir / "node_leases.json"
    raw = read_json(lp) if lp.is_file() else {}
    return {
        str(n): str(e.get("task_id") or "")
        for n, e in (raw.items() if isinstance(raw, dict) else ())
        if isinstance(e, dict) and e.get("status") in {"LEASED", "CLEANING"}
    }


def _guard(h: FakeClusterHarness, node: str, role: str, tid: str) -> Any:
    return hooks_guard.check_remote_exec_scope(
        [node],
        stage=C.S1_PREPARE,
        role=role,
        task_id=tid,
        allowed_nodes=h.node_ids,
        case_dir=h.case_dir,
    )


def _setup(
    tmp_path: Path,
    case_id: str,
    *,
    plan: list[dict[str, Any]] | None = None,
    pause_clean: bool = False,
    wrap: Callable[[dict[str, Any], Callable[[dict[str, Any]], Any]], Any] | None = None,
) -> tuple[FakeClusterHarness, dict[str, Any], dict[str, Any], Any, _Spy]:
    h = FakeClusterHarness(tmp_path / case_id, case_id=case_id, node_ids=_NODES)
    if plan is not None:
        h.sizing_plans = copy.deepcopy(plan)
    init = daemon.run_s0_freeze(h.case_dir, h.build_seed_spec_file(), h.seal_root)
    base, spy = h.make_daemon_hooks(), _Spy()
    oc, of, orun = base.cluster_exec_fn, base.formal_exec_fn, base.backend_runner

    async def _clean(**kw: Any) -> Any:
        tag = str(kw.get("run_tag") or "")
        if str(kw.get("action") or "cleanup_and_probe") != "probe_only":
            spy.clean.append((tag, list(kw.get("nodes") or []), _leases(h.case_dir)))
            if pause_clean and tag.endswith("_s1_profiler"):
                spy.clean_s.set()
                await spy.clean_r.wait()
        return oc(**kw)

    def _formal(**kw: Any) -> Any:
        spy.formal.append(
            (
                str(kw.get("run_tag") or ""),
                list(kw.get("nodes") or []),
                [t for t, _, _ in spy.clean],
            )
        )
        return of(**kw)

    async def _runner(req: dict[str, Any]) -> Any:
        spy.dispatched.append(str(req["task_id"]))
        return await (wrap(req, orun) if wrap else orun(req))

    hooks = dataclasses.replace(
        base, cluster_exec_fn=_clean, formal_exec_fn=_formal, backend_runner=_runner
    )
    return h, init["case_spec"], init["loop_state"], hooks, spy


async def _start_s1(
    h: FakeClusterHarness,
    spec: dict[str, Any],
    ls: dict[str, Any],
    hooks: Any,
    *,
    arch: bool = True,
) -> tuple[asyncio.Task[Any], dict[str, tuple[asyncio.Event, asyncio.Event]]]:
    tids = ["s1_profiler", "s1_sizing", "s1_e2e_y0"] + (["s1_architect"] if arch else [])
    bars = {t: h.set_task_barrier(t) for t in tids}
    task = asyncio.create_task(
        daemon.run_s1_prepare(
            h.case_dir, spec, ls, repo_root=h.repo_root, seal_root=h.seal_root, hooks=hooks
        )
    )
    await asyncio.wait_for(asyncio.gather(*(bars[t][0].wait() for t in tids[:3])), timeout=_T)
    return task, bars


async def _race_clean(spy: _Spy, other: asyncio.Event | asyncio.Task[Any]) -> None:
    w1 = asyncio.create_task(spy.clean_s.wait())
    w2 = other if isinstance(other, asyncio.Task) else asyncio.create_task(other.wait())
    _, pend = await asyncio.wait({w1, w2}, timeout=_T, return_when=asyncio.FIRST_COMPLETED)
    for p in pend:
        if p is w1 or not isinstance(other, asyncio.Task):
            p.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await p


async def _wait_settled(case_dir: Path, task_id: str) -> None:
    sp = case_dir / "agent_sessions.json"
    for _ in range(300):
        rows = read_json(sp) if sp.is_file() else []
        if any(r.get("task_id") == task_id and r.get("status") != "RUNNING" for r in rows):
            await asyncio.sleep(0)
            return
        await asyncio.sleep(0)
    raise AssertionError(f"{task_id} did not settle")


async def _teardown(h: FakeClusterHarness, task: asyncio.Task[Any], spy: _Spy) -> None:
    h.release_all_barriers()
    spy.clean_r.set()
    if not task.done():
        task.cancel()
        with contextlib.suppress(BaseException):
            await task


def _s3_trial(s3_d: Path, ref: dict[str, Any], **kw: Any) -> dict[str, Any]:
    base = {
        "arm": ref["arm"],
        "run_id": str(ref["run_id"]),
        "commit_sha": str(ref["commit_sha"]),
        "concurrency": int(ref["concurrency"]),
        "pool_config": dict(ref["pool_config"]),
        "physical_device_count": int(ref["physical_device_count"]),
        "ttft_ms": 300.0,
        "itl_ms": 11.0,
        "tpot_ms": 11.0,
    }
    return write_s3_trial(s3_d, **(base | kw))


def _assert_g15(out: Any, h: FakeClusterHarness, spy: _Spy) -> None:
    assert out.ok is False and out.failure_receipt_path and out.failure_receipt_path.is_file()
    assert read_json(out.failure_receipt_path)["triggered_gate_id"] == _G15
    assert read_json(h.case_dir / "loop_state.json")["stage"] != C.S4_FORMAL
    assert [r for r in h.s4_formal_runs if not r["is_y0"]] == []
    assert [f for f in spy.formal if "y0" not in f[0]] == []


def test_interrupted_child_cleanup_uses_leased_subset_and_exact_templates(tmp_path, monkeypatch):
    """A missing final receipt must not hide a child launched with a custom log directory."""
    case = tmp_path / "case"
    logs = case / "engine_logs"
    write_json(case / "loop_state.json", {"stage": C.S2_OPTIMIZE})
    WS.claim_node_leases(case, "p", "run", _NODES)
    WS.claim_node_leases(case, "other", "unrelated", ["spare"])
    env = agent_runner.build_agent_env(
        case_id=case.name,
        task_id="p",
        role=C.ROLE_PROFILER,
        tier=C.TIER_MEDIUM,
        allowed_nodes=[*_NODES, "spare"],
        run_id="run",
        engine_log_dir=logs,
    )
    trace = tmp_path / "actions"
    monkeypatch.setenv("ORDER_LOG", str(trace))
    spec = {
        "cluster": {
            "devices_per_node": 1,
            "log_pull_cmd_template": 'echo pull {run_tag} {node} >> "$ORDER_LOG"; test {run_tag} != run_child',
            "cleanup_cmd_template": 'echo clean {run_tag} {node} >> "$ORDER_LOG"',
            "idle_probe_cmd": """echo '[{"device_index":0, "mem_used_mib":0, "active_pids":[]}]'""",
            "active_probe_cmd": "test {run_tag} = run_child && echo true || echo false",
        }
    }
    cfg = tmp_path / "config.json"
    write_json(cfg, spec["cluster"])
    args = [
        "--cmd",
        'echo launch >> "$ORDER_LOG"',
        "--config",
        str(cfg),
        "--log-dir",
        str(logs / "sub"),
    ]
    with monkeypatch.context() as m:
        for key, value in env.items():
            m.setenv(key, value)
        for tag, node in [("run_child", "spare"), ("runaway", _NODES[0])]:
            assert mce.main([*args, "--nodes", node, "--run-tag", tag]) == mce.EXIT_G08
        assert not trace.exists()
        assert mce.main([*args, "--nodes", _NODES[0], "--run-tag", "run_done"]) == 0

        def interrupt(*_args):
            raise InterruptedError("executor lost before writing receipt")

        m.setattr(mce, "_write_json", interrupt)
        with pytest.raises(InterruptedError):
            mce.main([*args, "--nodes", _NODES[0], "--run-tag", "run_child"])
    actions = trace.read_text().splitlines()
    assert actions.count("launch") == 2
    options = {"spec": spec, "engine_log_dir": logs, "quarantined_nodes": set()}
    receipt = asyncio.run(WS.finish_node_lease(case, "p", "run", **options))
    recovery = trace.read_text().splitlines()[len(actions) :]
    assert recovery[:2] == ["pull run_child node-01", "clean run_child node-01"]
    assert sorted(recovery[2:]) == [
        "clean run node-01",
        "clean run node-02",
        "pull run node-01",
        "pull run node-02",
    ]
    assert not receipt.logs_pulled and receipt.clean_nodes == ["node-02"]
    assert options["quarantined_nodes"] == {"node-01"}
    assert WS.node_leases(case)["node-01"]["status"] == "QUARANTINED"
    assert _leases(case) == {"spare": "other"}
    # A parent-only probe would incorrectly release the still-active child.
    options.update(action="probe_only", quarantined_nodes=set())
    assert not asyncio.run(WS.finish_node_lease(case, "p", "run", **options)).clean_nodes
    spec["cluster"]["active_probe_cmd"] = "echo false"
    options["quarantined_nodes"].clear()
    assert asyncio.run(WS.finish_node_lease(case, "p", "run", **options)).clean_nodes == ["node-01"]
    assert list(WS.node_leases(case)) == ["spare"]
    assert trace.read_text().splitlines() == actions + recovery


@pytest.mark.parametrize("suffix, interrupt", [("", False), ("_child", False), ("_child", True)])
def test_s1_handoff_waits_for_admitted_transport(tmp_path, suffix, interrupt):
    """The node looks idle until the transport is allowed to forward its command."""
    h, spec, ls, hooks, spy = _setup(tmp_path, "inflight")
    tag = f"{h.case_id}_s1_profiler"
    logs = h.case_dir / "s1_profiler/engine_logs"
    env = agent_runner.build_agent_env(
        case_id=h.case_id,
        task_id="s1_profiler",
        role=C.ROLE_PROFILER,
        tier=C.TIER_MEDIUM,
        allowed_nodes=_NODES,
        run_id=tag,
        engine_log_dir=logs,
    )

    async def run():
        task, bars = await _start_s1(h, spec, ls, hooks)
        reader, writer = os.pipe()
        try:
            with os.fdopen(reader) as pipe, os.fdopen(writer, "w") as release:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    mce.__file__,
                    "--nodes",
                    "node-02",
                    "--run-tag",
                    tag + suffix,
                    "--jump-cmd-template",
                    'touch "$RSI_ENGINE_LOG_DIR/ready"; read -r line; exec bash -c {cmd}',
                    "--cmd",
                    'touch "$RSI_ENGINE_LOG_DIR/launched"',
                    "--idle-probe-cmd",
                    """echo '[{"device_index":0,"mem_used_mib":0}]'""",
                    "--active-probe-cmd",
                    "echo false",
                    stdin=pipe,
                    env=os.environ | env,
                )
                try:
                    while not (logs / "ready").exists():
                        assert proc.returncode is None
                        await asyncio.sleep(0.01)
                    if interrupt:
                        proc.kill()  # The transport is in a separate session, still holding the pipe.
                        await proc.wait()
                    bars["s1_profiler"][1].set()
                    bars["s1_sizing"][1].set()
                    while (
                        not spy.clean
                        and WS.node_leases(h.case_dir)["node-02"]["status"] == "LEASED"
                    ):
                        await asyncio.sleep(0)
                    # An unrelated owner can finish while the old transmission is still pending.
                    WS.claim_node_leases(h.case_dir, "other", "spare", ["other-node"])
                    await WS.finish_node_lease(
                        h.case_dir,
                        "other",
                        "spare",
                        engine_log_dir=tmp_path / "other",
                        cluster_exec_fn=lambda **kw: C.CleanupReceipt(True, kw["nodes"], [], None),
                        quarantined_nodes=set(),
                    )
                    assert "other-node" not in WS.node_leases(h.case_dir)
                    assert not spy.clean and _leases(h.case_dir) == _PROF
                    assert not (logs / "launched").exists()
                finally:
                    release.close()
                    await proc.wait()
            await bars["s1_architect"][0].wait()
            assert (logs / "launched").exists() and _leases(h.case_dir) == _E2E
            if interrupt:
                assert [t for t, _, _ in spy.clean] == [tag + suffix, tag]
            assert not list(
                state_store.lease_run_dir(h.case_dir, "s1_profiler", tag).glob("*.json")
            )
            h.release_all_barriers()
            assert (await task).y0_status == C.Y0_READY
        finally:
            await _teardown(h, task, spy)

    asyncio.run(asyncio.wait_for(run(), timeout=_T))


def test_launch_drain_timeout_isolates_only_pending_nodes_until_exit(tmp_path):
    case = tmp_path / "case"
    WS.claim_node_leases(case, "p", "run", _NODES)
    calls = []

    def clean(**kw):
        calls.append((kw["run_tag"], kw["nodes"]))
        return {"all_devices_clean": True, "logs_pulled": True}

    opts = {"engine_log_dir": case / "logs", "cluster_exec_fn": clean, "timeout_s": 0}

    def finish(action):
        return asyncio.run(
            WS.finish_node_lease(
                case,
                "p",
                "run",
                action=action,
                quarantined_nodes=set(),
                **opts,
            )
        )

    with state_store.register_lease_run(case, "p", "run", "run_trial", ["node-02"]):
        receipt = finish("cleanup_and_probe")
        assert receipt.clean_nodes == ["node-01"] and not receipt.logs_pulled
        assert receipt.newly_quarantined == ["node-02"]
        assert not finish("probe_only").clean_nodes
        assert calls == [("run", ["node-01"])]
    assert finish("probe_only").clean_nodes == ["node-02"]
    assert calls[1:] == [("run_trial", ["node-02"]), ("run", ["node-02"])]
    assert not WS.node_leases(case)


def test_cancel_during_child_cleanup_drains_siblings_before_release(tmp_path):
    case, nodes = tmp_path / "case", ["n"]
    WS.claim_node_leases(case, "worker", "run", nodes)
    for tag in ("run_a", "run_b"):
        state_store.register_lease_run(case, "worker", "run", tag, nodes).close()
    entered, resume = asyncio.Event(), asyncio.Event()
    seen = []

    async def clean(**kw):
        assert _leases(case) == {"n": "worker"}
        seen.append((kw["run_tag"], kw["action"]))
        if len(seen) == 1:
            entered.set()
            await resume.wait()
        # A sibling still occupies the device on the first check. A failed log pull
        # on its own is not evidence of a dirty device.
        return {"logs_pulled": False, "all_devices_clean": len(seen) > 1}

    async def run():
        q = set()
        task = asyncio.create_task(
            WS.finish_node_lease(
                case,
                "worker",
                "run",
                engine_log_dir=case / "logs",
                quarantined_nodes=q,
                cluster_exec_fn=clean,
                handoff=lambda: ("other", "run_other", _NODES),
            )
        )
        await entered.wait()
        try:
            for tag in ("run", "run_late"):
                with pytest.raises(C.GateError) as denied:
                    state_store.register_lease_run(case, "worker", "run", tag, nodes)
                assert denied.value.gate_code == _G08
        finally:
            task.cancel()
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not q and not WS.node_leases(case)

    asyncio.run(asyncio.wait_for(run(), timeout=_T))
    assert {tag for tag, mode in seen if mode == "cleanup_and_probe"} == {"run_a", "run_b", "run"}
    assert seen[-1] == (seen[0][0], "probe_only")


@pytest.mark.parametrize("dirty", [True, False])
def test_s1_parallel_cleanup_before_handoff_and_quarantine(tmp_path, monkeypatch, dirty):
    """S1 holds conflict leases through profiler cleanup, then hands off only clean nodes."""

    async def _run() -> None:
        async def run(req, orig):
            res = await orig(req)
            if not dirty and req["task_id"] == "s1_profiler":
                # Cleanup returns idle even though the live inventory rejects the node.
                path = h.case_dir / "cluster_model_recon.json"
                report = read_json(path)
                report["nodes"][1]["healthy"] = False
                write_json(path, report)
            return res

        h, spec, ls, hooks, spy = _setup(tmp_path, "case_s1_handoff", pause_clean=True, wrap=run)
        if dirty:
            h.set_node_dirty("node-02", persist_after_cleanup=True)
        task, bars = await _start_s1(h, spec, ls, hooks)
        try:
            assert not bars["s1_architect"][0].is_set() and _leases(h.case_dir) == _PROF
            assert _guard(h, "node-01", C.ROLE_PROFILER, "s1_profiler").allowed
            assert _guard(h, "node-01", C.ROLE_E2E, "s1_e2e_y0").gate_code == _G08

            bars["s1_profiler"][1].set()
            bars["s1_sizing"][1].set()
            await _race_clean(spy, bars["s1_architect"][0])
            assert spy.clean_s.is_set() and not bars["s1_architect"][0].is_set()
            assert _leases(h.case_dir) == _PROF
            assert _guard(h, "node-01", C.ROLE_E2E, "s1_e2e_y0").gate_code == _G08

            tag = f"{h.case_id}_s1_profiler"
            env = agent_runner.build_agent_env(
                case_id=h.case_id,
                task_id="s1_profiler",
                role=C.ROLE_PROFILER,
                tier=C.TIER_MEDIUM,
                allowed_nodes=_NODES,
                run_id=tag,
                engine_log_dir=h.case_dir / "s1_profiler/engine_logs",
            )
            launched = tmp_path / "late-launch"
            with monkeypatch.context() as patch:
                for key, val in env.items():
                    patch.setenv(key, val)
                patch.setenv("LAUNCHED", str(launched))
                rc = mce.main(
                    [
                        "--nodes",
                        "node-01",
                        "--run-tag",
                        tag + "_late",
                        "--cmd",
                        'touch "$LAUNCHED"',
                        "--active-probe-cmd",
                        "echo false",
                    ]
                )
            assert rc == mce.EXIT_G08 and not launched.exists()
            assert _guard(h, "node-01", C.ROLE_PROFILER, "s1_profiler").gate_code == _G08
            assert WS.node_leases(h.case_dir)["node-01"]["status"] == "CLEANING"

            spy.clean_r.set()
            await asyncio.wait_for(bars["s1_architect"][0].wait(), timeout=_T)
            assert _leases(h.case_dir) == {"node-01": "s1_e2e_y0"}
            assert _guard(h, "node-01", C.ROLE_E2E, "s1_e2e_y0").allowed
            assert _guard(h, "node-02", C.ROLE_E2E, "s1_e2e_y0").gate_code == _G08
            assert _guard(h, "node-01", C.ROLE_PROFILER, "s1_profiler").gate_code == _G08

            bars["s1_architect"][1].set()
            bars["s1_e2e_y0"][1].set()
            assert (await asyncio.wait_for(task, timeout=_T)).y0_status == C.Y0_READY
            assert [(t, n) for t, n, _ in spy.clean] == [
                (f"{h.case_id}_s1_profiler", list(_NODES)),
                (f"{h.case_id}_s1_e2e_y0", ["node-01"]),
                (f"{h.case_id}_y0_formal", ["node-01"]),
            ]
            assert spy.clean[0][2] == _PROF and spy.clean[1][2] == {"node-01": "s1_e2e_y0"}
            assert [n for _, n, _ in spy.formal] == [["node-01"]]
            (entry,) = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
            assert entry["physical_device_count"] == h.devices_per_node
            quarantined = read_json(h.case_dir / "loop_state.json")["quarantined_nodes"]
            assert ("node-02" in quarantined) == dirty
            board = read_json(h.case_dir / "board_state.json")["allowed_nodes"]
            assert [n["node_id"] for n in board if n["health_ok"]] == ["node-01"]
            assert [n["node_id"] for n in board if n["status"] == "IDLE"] == ["node-01"]
            assert _leases(h.case_dir) == {}
        finally:
            await _teardown(h, task, spy)

    asyncio.run(_run())


@pytest.mark.parametrize("deployed", [None, 4, 16], ids=["lease", "partial", "over_capacity"])
def test_y0_default_launcher_and_replay_use_the_same_lease(tmp_path, deployed):
    """A two-node contract, one healthy node, and no node list in the handoff."""
    repaired = []

    async def run(req, orig):
        tid = req["task_id"]
        if tid == "s1_e2e_y0_fix":
            assert "allowed capacity" in req["prompt_text"]
            assert not (window / "run_invocation.json").exists()
            repaired.append(tid)
            res = C.SessionResult("fixed", "COMPLETED", 0, 1, True)
        else:
            res = await orig(req)
        if tid == "s1_profiler":
            path = h.case_dir / "cluster_model_recon.json"
            doc = read_json(path)
            doc["nodes"][1]["healthy"] = False
            write_json(path, doc)
        if tid in ("s1_e2e_y0", "s1_e2e_y0_fix"):
            launch = f'cp "{zero}" "$RSI_ENGINE_LOG_DIR/../pre_score_cache_zero.json"\n'
            if deployed and not repaired:
                effective = json.dumps({"used_gpus": deployed})
                launch += f"echo '{effective}' > \"$RSI_EFFECTIVE_CONFIG_FILE\"\n"
            write_handoff_bundle(
                h.case_dir / "y0_bundle",
                bundle_type="y0_bundle",
                case_id=h.case_id,
                round_id=0,
                attempt_id=1,
                commit_sha=h.base_commit,
                y0_status=C.Y0_RUNNABLE,
                pool_config={"tp": expected},
                engine_script_body="#!/bin/sh\nset -e\n" + launch,
                bench_script_body=f'#!/bin/sh\ncp -R "{raw}/." "$RSI_CLIENT_RAW_DIR/"\n',
            )
        return res

    h, spec, ls, hooks, _ = _setup(tmp_path, "lease_limit", wrap=run)
    hooks.formal_exec_fn = None
    window, raw = h.case_dir / "y0_run", tmp_path / "export"
    expected = 4 if deployed == 4 else 8
    zero = write_pre_score_cache_zero(tmp_path / "zero.json")
    write_aiperf_export(raw, total_tok_s=800, physical_device_count=expected)
    result = asyncio.run(
        daemon.run_s1_prepare(
            h.case_dir, spec, ls, repo_root=h.repo_root, seal_root=h.seal_root, hooks=hooks
        )
    )
    assert result.y0_status == C.Y0_READY and not WS.node_leases(h.case_dir)
    assert len(repaired) == int(deployed == 16)
    meta = read_json(window / "meta_and_git.json")
    assert meta["leased_nodes"] == ["node-01"] and meta["used_gpus"] == expected
    (entry,) = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    assert entry["physical_device_count"] == expected and entry["tok_s_per_unit"] == 800 / expected
    if deployed is None:
        for file in ("meta_and_git.json", "run_invocation.json"):
            path = window / file
            write_json(path, read_json(path) | {"used_gpus": 16, "physical_device_count": 16})
        replay = daemon.V.verify_formal_measurement_only(window, spec)
        assert not replay.passed and any("allowed capacity" in msg for msg in replay.violations)


def test_agent_deadline_waits_for_lease_and_reaps_cli(tmp_path: Path, monkeypatch) -> None:
    async def run():
        ready = asyncio.get_running_loop().create_future()
        started = asyncio.Event()
        finish = asyncio.Event()

        async def work(req):
            started.set()
            await finish.wait()
            return C.SessionResult("local", "COMPLETED", 0, 1, True)

        args = {
            "case_dir": tmp_path,
            "role": C.ROLE_E2E,
            "tier": C.TIER_MEDIUM,
            "task_id": "s1_e2e_y0",
            "envelope_path": prompt,
        }
        task = asyncio.create_task(
            agent_runner.invoke_agent(**args, lease_after=ready, backend_runner=work)
        )
        await started.wait()
        await asyncio.sleep(0.3)
        assert not task.done()
        ready.set_result(None)
        await asyncio.sleep(0.02)
        finish.set()
        res = await task
        assert res.status == "COMPLETED" and res.lease_wait_s >= 0.25
        # Start the real process clock only after the executable has reached its wait.
        handoff = asyncio.get_running_loop().create_future()
        child = asyncio.create_task(agent_runner.invoke_agent(**args, lease_after=handoff))
        while not (tmp_path / "pid").exists() and not child.done():
            await asyncio.sleep(0.01)
        handoff.set_result(None)
        res = await child
        assert res.status == "TIMED_OUT" and res.exit_code == 124
        assert "execution timed out" in res.error and not res.artifacts_ready
        with pytest.raises(ProcessLookupError):
            os.kill(int((tmp_path / "pid").read_text()), 0)

    cli = tmp_path / "fake-cli"
    cli.write_text("#!/bin/sh\necho $$ > pid\nexec sleep 30\n")
    cli.chmod(0o700)
    prompt = tmp_path / "prompt.md"
    prompt.write_text("prepare")
    monkeypatch.setenv("RSI_AGENT_TIMEOUT_S", "0.25")
    monkeypatch.setenv("RSI_AGENT_CLI", str(cli))
    asyncio.run(asyncio.wait_for(run(), timeout=_T))


def test_s1_repairs_incomplete_design_inputs_and_report_before_s2(tmp_path: Path) -> None:
    async def run(req, orig):
        tid = req["task_id"]
        result = await orig(req)
        if tid == "s1_profiler":
            path = h.case_dir / "cluster_model_recon.json"
            if not req["followup_attempt"]:
                write_json(path, {"nodes": read_json(path)["nodes"]})
            else:
                assert not req["resume_id"] and "model_recon" in req["prompt_text"]
        elif tid == "s1_sizing":
            path = h.case_dir / "workload_replay.json"
            if not req["followup_attempt"]:
                doc = read_json(path)
                keys = (
                    "schema_version",
                    "total_requests",
                    "input_len_quantiles",
                    "output_len_quantiles",
                )
                write_json(path, {key: doc[key] for key in keys})
            else:
                assert req["resume_id"] and "joint_distributions" in req["prompt_text"]
        elif tid == "s1_architect":
            assert "model_recon" in read_json(h.case_dir / "cluster_model_recon.json")
            assert "joint_distributions" in read_json(h.case_dir / "workload_replay.json")
            if not req["followup_attempt"]:
                inputs = {name: read_json(h.case_dir / name) for name in C.S1_DESIGN_INPUTS}
                assert state_store.canonical_digest(inputs) in req["prompt_text"]
                (h.case_dir / "s1_architecture.md").write_text("x")
            else:
                assert req["resume_id"] and "comparisons" in req["prompt_text"]
        return result

    h, _, _, hooks, spy = _setup(tmp_path, "partial_inputs", wrap=run)
    step = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    assert asyncio.run(asyncio.wait_for(step, _T)).final_stage == C.S2_OPTIMIZE
    assert spy.dispatched.count("s1_profiler") == spy.dispatched.count("s1_sizing") == 2
    assert spy.dispatched.count("s1_architect") == 2
    assert len(spy.formal) == 1 and not WS.node_leases(h.case_dir)


def test_s1_requires_resolvable_evidence_not_a_winning_prediction(tmp_path: Path) -> None:
    async def run(req, orig):
        result = await orig(req)
        if req["task_id"] != "s1_architect":
            return result
        path = h.case_dir / "s1_architecture.md"
        heading, block = path.read_text().split("```json\n")
        summary = json.loads(block.split("```")[0])
        point = summary["comparisons"][0]
        point.pop("reason")
        point["operating_point"] = {"concurrency": 8}
        point["metrics"] = {"tok_s_per_unit": 5, "ttft_ms": 9999, "itl_ms": 20, "error_rate": 0}
        if req["followup_attempt"] == 0:
            point["workload_key"] = "joint_distributions.groups.missing.input_tokens"
            point["hardware_key"] = "new_measurements.local_probe.status"
        elif req["followup_attempt"] == 1:
            assert all(k in req["prompt_text"] for k in ("workload_key", "hardware_key"))
            del point["metrics"]["itl_ms"]
        else:
            assert "itl_ms" in req["prompt_text"]
        path.write_text(f"{heading}```json\n{json.dumps(summary)}\n```\n")
        return result

    h, _, _, hooks, spy = _setup(tmp_path, "evidence_keys", wrap=run)
    step = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    assert asyncio.run(asyncio.wait_for(step, _T)).final_stage == C.S2_OPTIMIZE
    assert spy.dispatched.count("s1_architect") == 3 and len(spy.formal) == 1


@pytest.mark.parametrize("changed", ["workload_replay.json", "cluster_model_recon.json", None])
def test_s1_reentry_reuses_only_design_for_current_inputs(tmp_path, monkeypatch, changed):
    h, _, _, hooks, spy = _setup(tmp_path, "design_recovery")

    def advance():
        step = daemon.run_case_daemon(
            h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1
        )
        return asyncio.run(asyncio.wait_for(step, _T)).final_stage

    # Stop at the last S1 checkpoint, with a completed design and Y0 already settled.
    with monkeypatch.context() as patch:
        patch.setattr(daemon, "_s1_required_deliverables_ready", lambda *a, **kw: False)
        with pytest.raises(RuntimeError, match="incomplete required deliverables"):
            advance()
    report = h.case_dir / "s1_architecture.md"
    previous = report.read_bytes()
    path = h.case_dir / (changed or "workload_replay.json")
    data = read_json(path)
    if changed:
        data["boundary_notes"] = "Updated evidence after verification"
    # Same JSON, different serialization is not a new measurement.
    path.write_text(json.dumps(data, sort_keys=True))
    spy.dispatched.clear()
    assert advance() == C.S2_OPTIMIZE
    assert spy.dispatched == (["s1_architect"] if changed else [])
    assert (previous != report.read_bytes()) == bool(changed)
    assert len(spy.formal) == len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == 1
    assert not WS.node_leases(h.case_dir)


@pytest.mark.parametrize(
    "changed",
    [
        "workload_replay.json",
        "cluster_model_recon.json",
        "s1_architecture.md",
        "s1_profiler/probe.log",
        None,
    ],
)
def test_first_wave_revalidates_design_after_stop_and_resume(tmp_path, monkeypatch, changed):
    h, _, _, hooks, spy = _setup(tmp_path, "before_plan")
    monkeypatch.setenv("RSI_REPO_ROOT", str(h.repo_root))
    monkeypatch.setenv("RSI_SEAL_ROOT", str(h.seal_root))
    monkeypatch.delenv(C.ENV_ROLE, raising=False)

    def advance():
        step = daemon.run_case_daemon(
            h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1
        )
        return asyncio.run(step).final_stage

    assert advance() == C.S2_OPTIMIZE
    assert cli.main(["stop", "--case", h.case_id, "--reason", "before plan"]) == 0
    ledger = sha256_file(h.case_dir / "e2e_ledger.jsonl")
    path = h.case_dir / (changed or "workload_replay.json")
    if path.suffix == ".json":
        doc = read_json(path)
        if changed:
            doc["boundary_notes"] = "updated between stages"
        path.write_text(json.dumps(doc, sort_keys=True))
    else:
        path.write_text("incomplete")
    assert cli.main(["resume", "--case", h.case_id]) == 0
    spy.dispatched.clear()
    assert advance() == C.S3_INTEGRATE
    expected = []
    if path.suffix == ".log":
        expected = ["s1_profiler"]  # Restoring identical evidence does not invalidate the design.
    elif changed:
        expected = ["s1_architect"]
    assert [t for t in spy.dispatched if t.startswith("s1_")] == expected
    assert spy.dispatched[: len(expected)] == expected
    assert spy.dispatched.index("r1_a1_architect_plan") < spy.dispatched.index("r1_a1_t01")
    assert len(spy.formal) == 1 and ledger == sha256_file(h.case_dir / "e2e_ledger.jsonl")
    assert not WS.node_leases(h.case_dir)


def test_changed_input_during_planning_cannot_freeze_tasks(tmp_path):
    async def change(req, orig):
        result = await orig(req)
        if req["task_id"].endswith("_architect_plan"):
            (h.case_dir / "s1_architecture.md").write_text("incomplete")
        return result

    h, _, _, hooks, spy = _setup(tmp_path, "during_plan", wrap=change)
    step = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
    with pytest.raises(RuntimeError, match="S1 design"):
        asyncio.run(step)
    assert not (h.case_dir / "rounds/r1/attempt_1/wave_manifest.planned.json").exists()
    assert "r1_a1_t01" not in spy.dispatched and not WS.node_leases(h.case_dir)


@pytest.mark.parametrize("defect", [None, "missing", "changed", "omitted_node", "wrong_capacity"])
def test_s1_profiler_repairs_the_dispatched_inventory_before_two_node_wave(tmp_path, defect):
    async def run(req, orig):
        result = await orig(req)
        tid = req["task_id"]
        if tid == "s1_profiler":
            assert req["env"][C.ENV_ALLOWED_NODES].split(",") == list(_NODES)
            doc = read_json(report)
            if req["followup_attempt"]:
                assert not req["resume_id"]
                expected = {
                    "missing": "local_probe",
                    "changed": "local_probe",
                    "omitted_node": _NODES[1],
                    "wrong_capacity": "devices_per_node",
                }
                assert expected[defect] in req["followup_prompt"]
            elif defect == "missing":
                doc["new_measurements"]["local_probe"]["evidence"] = {
                    "missing.log": sha256_file(log)
                }
            elif defect == "changed":
                log.write_text("memory_gb_s=200\n")
            elif defect == "omitted_node":
                doc["nodes"].pop()
                doc.update(node_count=1, physical_device_count=doc["devices_per_node"])
            elif defect == "wrong_capacity":
                for node in doc["nodes"]:
                    node["devices_per_node"] = 1
                doc.update(devices_per_node=1, physical_device_count=len(_NODES))
            write_json(report, doc)
        if tid == "s1_architect" or tid.endswith("_architect_plan"):
            doc = read_json(report)
            assert [n["node_id"] for n in doc["nodes"]] == list(_NODES)
            assert doc["devices_per_node"] == h.devices_per_node
            evidence = doc["new_measurements"]["local_probe"]["evidence"]
            assert evidence == {log.relative_to(h.case_dir).as_posix(): sha256_file(log)}
        if tid.endswith("_architect_plan"):
            path = h.case_dir / "rounds/r1/attempt_1/wave_manifest.json"
            plan = read_json(path)
            plan["tasks"][0]["node_count_requested"] = len(_NODES)
            write_json(path, plan)
        return result

    h, _, _, hooks, spy = _setup(tmp_path, "dispatched_inventory", wrap=run)
    report = h.case_dir / "cluster_model_recon.json"
    log = h.case_dir / "s1_profiler/probe.log"
    step = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
    assert asyncio.run(step).final_stage == C.S3_INTEGRATE
    assert spy.dispatched.count("s1_profiler") == (2 if defect else 1)
    assert [i.allowed_nodes for i in h.invocations if i.role == C.ROLE_WORKER] == [list(_NODES)]
    assert len(spy.formal) == 1 and not WS.node_leases(h.case_dir)


def test_s1_managed_measurement_survives_real_lease_cleanup(tmp_path):
    h = FakeClusterHarness(tmp_path, node_ids=_NODES)
    seed = h.build_seed_spec_file()
    devices = [{"device_index": i, "mem_used_mib": 0} for i in range(h.devices_per_node)]
    probe = f"echo '{json.dumps(devices)}'"
    cluster = {"device_probe_cmd": probe, "active_probe_cmd": "echo false"}
    write_json(seed, read_json(seed) | {"cluster": cluster})
    daemon.run_s0_freeze(h.case_dir, seed, h.seal_root)
    hooks = h.make_daemon_hooks()
    hooks.cluster_exec_fn = None
    original = hooks.backend_runner
    evidence = {}

    async def run(req):
        result = await original(req)
        if req["task_id"] == "s1_profiler":
            logs = Path(req["env"][C.ENV_ENGINE_LOG_DIR])
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                mce.__file__,
                "--cmd",
                "echo memory_gb_s=800",
                "--idle-probe-cmd",
                probe,
                "--active-probe-cmd",
                "echo false",
                env=os.environ | req["env"],
            )
            assert await proc.wait() == 0
            files = [logs / "exec_receipt.json", *logs.glob("*.stdout.log")]
            assert len(files) == 1 + len(_NODES)
            evidence.update({p.relative_to(h.case_dir).as_posix(): sha256_file(p) for p in files})
            path = h.case_dir / "cluster_model_recon.json"
            report = read_json(path)
            report["new_measurements"]["local_probe"]["evidence"] = evidence
            write_json(path, report)
        return result

    hooks.backend_runner = run
    root = Path(mce.__file__).resolve().parents[1]
    step = daemon.run_case_daemon(h.case_dir, root, h.seal_root, hooks=hooks, max_steps=2)
    assert asyncio.run(step).final_stage == C.S3_INTEGRATE
    assert all(sha256_file(h.case_dir / name) == sha for name, sha in evidence.items())
    assert read_json(h.case_dir / "loop_state.json")["y0_status"] == C.Y0_READY
    assert [i.task_id for i in h.invocations].count("s1_profiler") == 1
    assert len(h.s4_formal_runs) == 1 and not WS.node_leases(h.case_dir)


@pytest.mark.parametrize(
    "mid_fault", ["still_unhealthy", "crash_before_write", "missing_model_recon"]
)
def test_s1_rechecks_unusable_inventory_after_repair(tmp_path, monkeypatch, mid_fault):
    phase = "initial"

    async def run(req, orig):
        if req["task_id"] == "s1_profiler" and phase == "mid" and mid_fault == "crash_before_write":
            return C.SessionResult("prof-crash", "FAILED", 1, 1, False, error="profiler exited 1")
        result = await orig(req)
        if req["task_id"] == "s1_profiler":
            path = h.case_dir / "cluster_model_recon.json"
            report = read_json(path)
            for n in report["nodes"]:
                n["healthy"] = phase == "repaired" and n["node_id"] == _NODES[0]
            if phase == "mid" and mid_fault == "missing_model_recon":
                report.pop("model_recon", None)
            write_json(path, report)
        return result

    def advance():
        step = daemon.run_case_daemon(
            h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1
        )
        return asyncio.run(step).final_stage

    h, _, _, hooks, spy = _setup(tmp_path, f"repair_{mid_fault}", wrap=run)
    hooks.max_followups = 0
    monkeypatch.setenv("RSI_REPO_ROOT", str(h.repo_root))
    monkeypatch.setenv("RSI_SEAL_ROOT", str(h.seal_root))
    monkeypatch.delenv(C.ENV_ROLE, raising=False)
    for n in _NODES:
        h.set_node_dirty(n, health_ok=False)
    with pytest.raises(C.GateError) as err:
        advance()
    assert err.value.gate_code == C.G12_POSTRUN_DEVICE_NOT_IDLE
    assert not spy.formal and not read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    assert cli.main(["stop", "--case", h.case_id, "--reason", "repair"]) == 0
    for n in _NODES:
        h.set_node_clean(n)  # Idle does not mean that Profiler approves the node.
    assert cli.main(["resume", "--case", h.case_id]) == 0

    phase = "mid"
    with pytest.raises(C.GateError if mid_fault == "still_unhealthy" else RuntimeError):
        advance()
    assert not spy.formal and not read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    assert spy.dispatched.count("s1_profiler") == 2

    phase = "repaired"
    assert advance() == C.S2_OPTIMIZE
    assert [nodes for _, nodes, _ in spy.formal] == [[_NODES[0]]]
    assert len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == 1
    assert not WS.node_leases(h.case_dir)


def test_s1_profiler_retries_invalid_delivery_in_one_dispatch(tmp_path: Path) -> None:
    attempts = []

    async def run(req, orig):
        if req["task_id"] == "s1_profiler":
            attempts.append((req["followup_attempt"], req["resume_id"]))
            if len(attempts) == 1:
                write_json(h.case_dir / "cluster_model_recon.json", {"nodes": []})
                return C.SessionResult("discard", "COMPLETED", 0, 7, True)
        return await orig(req)

    h, _, _, hooks, _ = _setup(tmp_path, "recon_retry", wrap=run)
    step = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    assert asyncio.run(asyncio.wait_for(step, _T)).final_stage == C.S2_OPTIMIZE
    assert attempts == [(0, None), (1, None)]
    rows = read_json(h.case_dir / "agent_sessions.json")
    (recon,) = [r for r in rows if r["role"] == C.ROLE_PROFILER]
    assert recon["status"] == "COMPLETED" and recon["tool_calls_count"] >= 7
    assert not WS.node_leases(h.case_dir)


@pytest.mark.parametrize("recover", [True, False])
def test_s1_progress_without_delivery(tmp_path: Path, recover: bool) -> None:
    local_prep = asyncio.Event()
    calls = {"s1_e2e_y0": 50, "s1_sizing": 38}

    async def run(req, orig):
        tid = req["task_id"]
        if tid == "s1_profiler":
            await local_prep.wait()
        if tid not in calls:
            return await orig(req)
        if req["followup_attempt"]:
            assert req["resume_id"] == tid
            if tid == "s1_e2e_y0":
                assert _leases(h.case_dir) == _E2E
                assert read_json(lock) == questions
            if recover:
                return await orig(req)
        elif tid == "s1_e2e_y0":
            assert _leases(h.case_dir) == _PROF
            write_json(lock, questions)
            local_prep.set()
        else:
            # An existing file and a backend success claim are not a workload replay.
            write_json(h.case_dir / "workload_replay.json", {"total_requests": 53})
        return C.SessionResult(tid, "COMPLETED", 0, calls[tid], True)

    h, _, _, hooks, spy = _setup(tmp_path, "partial", wrap=run)
    lock, questions = h.case_dir / "accuracy_subset_lock.json", make_accuracy_subset_lock()
    step = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    if recover:
        assert asyncio.run(asyncio.wait_for(step, _T)).final_stage == C.S2_OPTIMIZE
        assert spy.dispatched.count("s1_architect") == 1
    else:
        with pytest.raises(RuntimeError, match="EMPTY_EXIT_EXHAUSTED"):
            asyncio.run(asyncio.wait_for(step, _T))
        assert "s1_architect" not in spy.dispatched
    rows = read_json(h.case_dir / "agent_sessions.json")
    for tid, count in calls.items():
        assert spy.dispatched.count(tid) == (2 if recover else 1 + hooks.max_followups)
        (row,) = [r for r in rows if r["task_id"] == tid]
        assert row["status"] == ("COMPLETED" if recover else "EMPTY_EXIT_EXHAUSTED")
        assert row["tool_calls_count"] >= count
    assert len(spy.formal) == len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == int(recover)
    assert not WS.node_leases(h.case_dir)


@pytest.mark.parametrize("marker, tools", [("run_invocation.json", 0), ("client_raw/part", 50)])
def test_s1_interrupted_client_never_gets_a_followup(
    tmp_path: Path, marker: str, tools: int
) -> None:
    async def run(req, orig):
        if req["task_id"] != "s1_e2e_y0":
            return await orig(req)
        write_json(h.case_dir / "y0_run" / marker, {"started": True})
        return C.SessionResult("partial", "COMPLETED", 0, tools)

    h, _, _, hooks, spy = _setup(tmp_path, "started", wrap=run)
    for _ in range(2):
        with pytest.raises(RuntimeError, match="client invocation"):
            asyncio.run(
                daemon.run_case_daemon(
                    h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1
                )
            )
    rows = read_json(h.case_dir / "agent_sessions.json")
    assert [r["status"] for r in rows if r["role"] == C.ROLE_E2E] == ["FAILED"]
    assert spy.dispatched.count("s1_e2e_y0") == 1 and not spy.formal
    assert not read_jsonl(h.case_dir / "e2e_ledger.jsonl") and not WS.node_leases(h.case_dir)


@pytest.mark.parametrize("state", ["checkpoint", "client_started", "incomplete"])
def test_e2e_timeout_after_accuracy_checkpoint(tmp_path: Path, state: str) -> None:
    async def run(req, orig):
        if req["task_id"] == "s1_architect":
            transferred.set()
        if req["task_id"] != "s1_e2e_y0":
            return await orig(req)
        await transferred.wait()
        assert _leases(h.case_dir) == _E2E
        if spy.dispatched.count("s1_e2e_y0") == 1:
            if state == "incomplete":
                write_json(h.case_dir / "accuracy_subset_lock.json", {"pending": True})
                write_json(h.case_dir / "y0_bundle/boot_probe_result.json", {"not_runnable": True})
            else:
                await orig(req)
            if state == "client_started":
                write_json(h.case_dir / "y0_run/run_invocation.json", {"started": True})
            return C.SessionResult("interrupted", "TIMED_OUT", 124, error="budget expired")
        assert spy.clean[-1][0].endswith("_s1_e2e_y0")
        assert str(h.case_dir / "accuracy/frozen_base.jsonl") in req["prompt_text"]
        return C.SessionResult("recovered", "COMPLETED", 0, 1, True)

    transferred = asyncio.Event()
    h, _, _, hooks, spy = _setup(tmp_path, "deadline", wrap=run)

    def advance():
        coro = daemon.run_case_daemon(
            h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1
        )
        return asyncio.run(asyncio.wait_for(coro, timeout=_T))

    if state != "checkpoint":
        with pytest.raises(TimeoutError, match="budget expired"):
            advance()
        if state == "client_started":
            with pytest.raises(RuntimeError, match="client invocation"):
                advance()
        assert spy.dispatched.count("s1_e2e_y0") == 1 and not spy.formal
        assert not read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    else:
        assert advance().final_stage == C.S2_OPTIMIZE
        assert spy.dispatched.count("s1_e2e_y0") == 2 and len(spy.formal) == 1
        assert all(
            spy.dispatched.count(k) == 1 for k in ("s1_architect", "s1_profiler", "s1_sizing")
        )
    assert not _leases(h.case_dir)
    rows = read_json(h.case_dir / "agent_sessions.json")
    assert any(r["status"] == "TIMED_OUT" and r["exit_code"] == 124 for r in rows)


@pytest.mark.parametrize(
    "status, conflict",
    [(status, None) for status in ("COMPLETED", "TIMED_OUT", "FAILED", "ABORTED")]
    + [
        ("TIMED_OUT", key)
        for key in ("case_id", "commit_c", "run_id", "script", "probe", "audit", "accuracy")
    ],
)
def test_single_cold_start_settles_only_verified_delivery(
    tmp_path: Path, status: str, conflict: str | None
) -> None:
    transferred = asyncio.Event()

    async def deliver(req, orig):
        if req["task_id"] == "s1_architect":
            transferred.set()
        if req["task_id"] != "s1_e2e_y0":
            return await orig(req)
        await transferred.wait()
        assert _leases(h.case_dir) == _E2E
        result = await orig(req)
        h.run_formal_six_step_sim(
            h.case_dir / "y0_bundle",
            h.case_dir / "y0_run",
            spec=spec,
            commit_c=h.base_commit,
            run_id=req["env"]["RSI_RUN_ID"],
            tok_s_per_unit=h.y0_throughput,
            concurrency=16,
            skip_cleanup=True,
        )
        if conflict in {"case_id", "commit_c", "run_id"}:
            path = h.case_dir / "y0_run/run_invocation.json"
            write_json(path, read_json(path) | {conflict: "e" * 40})
        elif conflict == "script":
            (h.case_dir / "y0_bundle/client_bench.sh").write_text("changed")
        elif conflict == "probe":
            write_json(h.case_dir / "y0_bundle/boot_probe_result.json", {"not_runnable": True})
        elif conflict == "audit":
            path = h.case_dir / "y0_bundle/handoff_manifest.json"
            write_json(path, read_json(path) | {"boot_fix_applied": True})
        elif conflict == "accuracy":
            path = h.case_dir / "accuracy/frozen_base.jsonl"
            path.write_text(path.read_text().splitlines()[0] + "\n")
        if status == "ABORTED":
            raise asyncio.CancelledError
        code = {"COMPLETED": 0, "TIMED_OUT": 124, "FAILED": 1}[status]
        return dataclasses.replace(result, status=status, exit_code=code)

    h, spec, _, hooks, spy = _setup(tmp_path, "one_boot", wrap=deliver)

    def advance():
        run = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
        return asyncio.run(asyncio.wait_for(run, timeout=_T)).final_stage

    if status == "ABORTED":
        with pytest.raises(asyncio.CancelledError):
            advance()
        assert not read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    if conflict:
        for _ in range(2):  # Same evidence on re-entry must not trigger another dispatch.
            with pytest.raises(C.GateError):
                advance()
            assert read_json(h.case_dir / "loop_state.json")["stage"] == C.S1_PREPARE
            assert not read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    else:
        assert advance() == C.S2_OPTIMIZE
        (entry,) = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
        assert entry["entry_type"] == "Y0_BASELINE" and entry["accuracy_score"] == 1.0
        assert entry["commit_sha"] == h.base_commit and entry["tok_s_per_unit"] == h.y0_throughput
    assert spy.dispatched.count("s1_e2e_y0") == 1 and not spy.formal
    assert not WS.node_leases(h.case_dir) and all(node.is_clean() for node in h.nodes.values())
    rows = read_json(h.case_dir / "agent_sessions.json")
    assert [r["status"] for r in rows if r["task_id"] == "s1_e2e_y0"] == [status]


def test_s1_unaudited_boot_fix_cannot_replay_client(tmp_path: Path) -> None:
    async def deliver(req, orig):
        result = await orig(req)
        if req["task_id"] == "s1_e2e_boot_fix":
            write_json(
                h.case_dir / "y0_run/run_invocation.json", {"run_id": req["env"]["RSI_RUN_ID"]}
            )
        return result

    h, _, _, hooks, spy = _setup(tmp_path, "early_client", wrap=deliver)
    h.boot_crash_mode = "boot_fix"
    with pytest.raises(RuntimeError, match="client invocation"):
        asyncio.run(
            daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
        )
    assert not spy.formal and "s1_auditor_boot_fix" not in spy.dispatched
    assert not read_jsonl(h.case_dir / "e2e_ledger.jsonl") and not WS.node_leases(h.case_dir)


@pytest.mark.parametrize("owner", ["s1_profiler", "s1_e2e_y0"])
def test_s1_resume_during_preparation_cleanup(tmp_path: Path, monkeypatch, owner: str) -> None:
    transferred = asyncio.Event()

    async def agent(req, orig):
        if req["task_id"] == "s1_architect":
            transferred.set()
        if req["task_id"] == owner == "s1_e2e_y0":
            await transferred.wait()
        return await orig(req)

    h, _, _, hooks, spy = _setup(tmp_path, "resume", wrap=agent)
    finish = WS.finish_node_lease

    async def interrupt(case_dir, tid, tag, **kw):
        if tid == owner and tid in _leases(case_dir).values():
            # Crash after admission closes, before even the first remote probe.
            with state_store.locked_node_leases(case_dir) as leases:
                for entry in leases.values():
                    if entry["task_id"] == owner:
                        entry["status"] = "CLEANING"
            raise asyncio.CancelledError
        return await finish(case_dir, tid, tag, **kw)

    def advance():
        run = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
        return asyncio.run(asyncio.wait_for(run, timeout=_T)).final_stage

    with monkeypatch.context() as patch:
        patch.setattr(WS, "finish_node_lease", interrupt)
        with pytest.raises(asyncio.CancelledError):
            advance()
    assert set(_leases(h.case_dir).values()) == {owner} and not spy.formal
    assert advance() == C.S2_OPTIMIZE
    assert spy.dispatched.count(owner) == 1 and not WS.node_leases(h.case_dir)
    assert len(spy.formal) == len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == 1
    assert spy.formal[0][2].count(f"{h.case_id}_{owner}") == 1


def test_s1_conflicting_formal_lease_stops_dependent_branches(tmp_path: Path) -> None:
    h, _, _, hooks, spy = _setup(tmp_path, "conflict")
    WS.claim_node_leases(h.case_dir, "s1_e2e_y0", f"{h.case_id}_y0_formal", _NODES)
    before = WS.node_leases(h.case_dir)
    run = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    with pytest.raises(C.GateError) as err:
        asyncio.run(asyncio.wait_for(run, timeout=_T))
    assert err.value.gate_code == _G08
    assert WS.node_leases(h.case_dir) == before
    assert not spy.clean and not spy.formal


@pytest.mark.parametrize("still_active", [False, True])
def test_s1_reprobe_checks_original_owner_before_y0(tmp_path: Path, still_active: bool) -> None:
    h, _, _, hooks, spy = _setup(tmp_path, "reprobe")
    clean = hooks.cluster_exec_fn
    tag = f"{h.case_id}_s1_profiler"
    probes = []

    async def probe(**kw: Any) -> Any:
        if kw["action"] == "probe_only":
            probes.append((kw["run_tag"], kw["nodes"]))
            return {
                "postrun_devices": h.probe_nodes(kw["nodes"]),
                "node_run_active": {"node-02": still_active and kw["run_tag"] == tag},
            }
        receipt = await clean(**kw)
        if kw["run_tag"] == tag:
            return C.CleanupReceipt(False, ["node-01"], ["node-02"])
        return receipt

    hooks.cluster_exec_fn = probe
    asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    )
    expected = ["node-01"] if still_active else list(_NODES)
    assert [nodes for _, nodes, _ in spy.formal] == [expected]
    assert probes == [(tag, ["node-02"])]
    assert spy.clean[-1][2] == {node: "s1_e2e_y0" for node in expected}
    assert _leases(h.case_dir) == {}
    assert read_json(h.case_dir / "loop_state.json")["quarantined_nodes"] == (
        ["node-02"] if still_active else []
    )


@pytest.mark.parametrize("fault", ["recommendation", "grid", "abba", "sweep", None])
def test_s3_each_measurement_uses_its_own_grant(tmp_path, fault):
    """Cleanup can shrink the next lease, never the one that produced the ABBA prefix."""
    plan = copy.deepcopy(_SWEEP_PLAN)
    oversized = {"p_gpus": 8, "d_gpus": 8}
    plan[0]["pool_config"] = oversized if fault == "recommendation" else {"tp": 8}
    if fault == "grid":
        plan[0]["narrow_sweep_grid"][0] = {
            "concurrency": 12,
            "pool_config": {"tp": 8, "used_gpus": 16},
        }

    async def run(req, orig):
        result = await orig(req)
        tid = req["task_id"]
        if tid == "s1_profiler" and fault in ("recommendation", "grid", "abba"):
            path = h.case_dir / "cluster_model_recon.json"
            report = read_json(path)
            report["nodes"][1]["healthy"] = False
            write_json(path, report)
        if tid.endswith("_s3_abba") and fault in ("sweep", None):
            h.set_node_dirty("node-02", persist_after_cleanup=True)
        if (fault, tid) in (("abba", "r1_a1_s3_abba"), ("sweep", "r1_a1_s3_narrow_sweep")):
            assert req["env"][C.ENV_ALLOWED_NODES] == "node-01"
            doc = read_json(verdict)
            for i, trial in enumerate(doc["trials"]):
                if trial["arm"] == "sweep" or fault == "abba":
                    doc["trials"][i] = _s3_trial(
                        verdict.parent, trial, physical_device_count=16, tok_s_per_unit=120.0
                    )
            write_json(verdict, doc)
        return result

    h, spec, _, hooks, spy = _setup(tmp_path, "s3_capacity", plan=plan, wrap=run)
    attempt = h.case_dir / "rounds/r1/attempt_1"
    verdict = attempt / "s3_bundle/abba_verdict.json"
    step = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=3)
    result = asyncio.run(step)
    assert not _leases(h.case_dir) and len(spy.formal) == 1
    sizing = next(i for i in h.invocations if i.task_id == "r1_a1_sizing_s3")
    expected_nodes = ["node-01"] if fault in ("recommendation", "grid", "abba") else list(_NODES)
    assert _review_summary({"prompt_text": sizing.prompt_text})["available_nodes"] == expected_nodes
    if fault:
        failure = read_json(attempt / "failure_receipt.json")
        assert failure["triggered_gate_id"] == _G15
        assert "exceeds allowed capacity (8)" in failure["error_summary"]
        assert ("r1_a1_s3_abba" in spy.dispatched) == (fault in ("abba", "sweep"))
    else:
        assert result.final_stage == C.S4_FORMAL
        state = read_json(h.case_dir / "loop_state.json")
        replay = daemon.V.verify_s3_selection_bundle(verdict.parent, spec, state)
        assert [t["physical_device_count"] for t in replay["trials"]] == [16, 16, 8, 8]
        assert replay["selected_physical_device_count"] == 8

        def no_cluster(**kw):
            pytest.fail("Replaying a locked attempt does not need a live node probe")

        assert state["quarantined_nodes"] == ["node-02"]
        hooks.cluster_exec_fn = no_cluster
        assert asyncio.run(
            daemon.run_s3_integrate_and_select(
                h.case_dir, 1, 1, repo_root=h.repo_root, seal_root=h.seal_root, hooks=hooks
            )
        ).ok


@pytest.mark.parametrize(
    "scenario",
    [
        "sweep_eff_quarantined",
        "sweep_eff_recovered",
        "sweep_implicit_quarantined",
        "sweep_implicit_recovered",
        "sweep_tp4_full8",
        "sweep_tp4_partial4",
        "abba_wins_recovered",
        "conflict_trial_vs_eff_nodes",
    ],
)
def test_s3_selected_deployment_carries_into_formal_s4(tmp_path: Path, scenario: str) -> None:
    plan = copy.deepcopy(_SWEEP_PLAN)
    is_tp4 = scenario in {"sweep_tp4_full8", "sweep_tp4_partial4"}
    plan[0]["pool_config"] = {"tp": 4} if is_tp4 else {"tp": 8}
    if scenario == "abba_wins_recovered":
        plan[0]["abba_b_trials"] = [120.0, 120.0]
        plan[0]["sweep_points"] = [
            {"concurrency": 12, "tok_s_per_unit": 95.0, "sla_met": True},
            {"concurrency": 20, "tok_s_per_unit": 100.0, "sla_met": True},
        ]

    async def run(req, orig):
        result = await orig(req)
        tid = req["task_id"]
        if tid.endswith("_s3_merge"):
            path = bundle / "handoff_manifest.json"
            extra: dict[str, Any] = {"nodes": list(_NODES)}
            if is_tp4:
                extra["used_gpus"] = 12
            write_json(path, read_json(path) | extra)
        elif tid.endswith("_s3_abba"):
            if is_tp4:
                doc = read_json(verdict)
                for i, tr in enumerate(doc["trials"]):
                    tps = 100.0 if tr["arm"] == "A" else 90.0
                    doc["trials"][i] = _s3_trial(
                        bundle, tr, physical_device_count=12, tok_s_per_unit=tps
                    )
                write_json(verdict, doc)
            h.set_node_dirty("node-02", persist_after_cleanup=True)
        elif tid.endswith("_s3_narrow_sweep"):
            assert req["env"][C.ENV_ALLOWED_NODES] == "node-01"
            doc = read_json(verdict)
            for i, trial in enumerate(doc["trials"]):
                if trial["arm"] != "sweep":
                    continue
                if scenario == "sweep_tp4_partial4":
                    tps = 125.0 if trial["concurrency"] == 12 else 150.0
                    trial = _s3_trial(bundle, trial, physical_device_count=4, tok_s_per_unit=tps)
                    doc["trials"][i] = trial
                raw = bundle / trial["client_raw_dir"]
                if scenario == "conflict_trial_vs_eff_nodes" and trial["concurrency"] == 20:
                    trial["nodes"] = ["node-02"]
                    write_json(
                        raw / "effective_config.json",
                        {"nodes": ["node-01"], "used_gpus": 8, "pool_config": trial["pool_config"]},
                    )
                elif scenario in {
                    "sweep_eff_quarantined",
                    "sweep_eff_recovered",
                    "sweep_tp4_full8",
                    "sweep_tp4_partial4",
                    "abba_wins_recovered",
                }:
                    gpus = 4 if scenario == "sweep_tp4_partial4" else 8
                    write_json(
                        raw / "effective_config.json",
                        {
                            "nodes": ["node-01"],
                            "used_gpus": gpus,
                            "pool_config": trial["pool_config"],
                        },
                    )
            write_json(verdict, doc)
        return result

    h, _, _, hooks, spy = _setup(tmp_path, f"s3_s4_{scenario}", plan=plan, wrap=run)
    attempt = h.case_dir / "rounds/r1/attempt_1"
    bundle = attempt / "s3_bundle"
    verdict = bundle / "abba_verdict.json"
    kw = {"hooks": hooks, "seal_root": h.seal_root, "repo_root": h.repo_root}
    res_s3 = asyncio.run(daemon.run_case_daemon(h.case_dir, max_steps=3, **kw))
    if scenario == "conflict_trial_vs_eff_nodes":
        assert res_s3.final_stage == C.S2_OPTIMIZE
        assert len(spy.formal) == len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == 1
        assert read_json(attempt / "failure_receipt.json")["triggered_gate_id"] == _G15
        return
    assert res_s3.final_stage == C.S4_FORMAL
    if scenario.endswith("recovered") or is_tp4:
        h.set_node_clean("node-02")
    res_s4 = asyncio.run(daemon.run_case_daemon(h.case_dir, max_steps=1, **kw))
    assert res_s4.final_stage == C.S2_OPTIMIZE and not _leases(h.case_dir)
    abba_won = scenario == "abba_wins_recovered"
    exp_nodes = list(_NODES) if abba_won else ["node-01"]
    exp_gpus = 16 if abba_won else (4 if scenario == "sweep_tp4_partial4" else 8)
    assert spy.formal[-1][1] == exp_nodes
    ledger = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    assert len(ledger) == 2 and ledger[-1]["entry_type"] == "S4_FORMAL_PASS"
    assert ledger[-1]["physical_device_count"] == exp_gpus
    assert h.s4_formal_runs[-1]["concurrency"] == (16 if abba_won else 20)


@pytest.mark.parametrize("with_manifest_nodes", [True, False])
@pytest.mark.parametrize(
    "evidence",
    [
        "top_level",
        "single_instance",
        "single_instance_repeat_node1",
        "single_instance_conflict_node2",
    ],
)
def test_s3_single_pass_deployment_handles_instances_and_same_pool_conflict(
    tmp_path: Path, with_manifest_nodes: bool, evidence: str
) -> None:
    """Both nodes stay healthy and authorized; single-instance effective_config and conflicts share one resolver."""
    plan = copy.deepcopy(_SWEEP_PLAN)
    plan[0]["pool_config"] = {"tp": 8}

    async def run(req, orig):
        result = await orig(req)
        tid = req["task_id"]
        if tid.endswith("_s3_merge") and with_manifest_nodes:
            path = bundle / "handoff_manifest.json"
            write_json(path, read_json(path) | {"nodes": list(_NODES)})
        elif tid.endswith("_s3_narrow_sweep"):
            assert req["env"][C.ENV_ALLOWED_NODES] == ",".join(_NODES)
            doc = read_json(verdict)
            for i, trial in enumerate(doc["trials"]):
                if trial["arm"] != "sweep" or trial["concurrency"] != 20:
                    continue
                trial = _s3_trial(bundle, trial, physical_device_count=8, tok_s_per_unit=150.0)
                if evidence == "single_instance_repeat_node1":
                    trial["nodes"] = ["node-01"]
                elif evidence == "single_instance_conflict_node2":
                    trial["nodes"] = ["node-02"]
                doc["trials"][i] = trial
                cfg_item = {
                    "nodes": ["node-01"],
                    "used_gpus": 8,
                    "pool_config": trial["pool_config"],
                }
                eff_doc = cfg_item if evidence == "top_level" else {"instances": [cfg_item]}
                write_json(bundle / trial["client_raw_dir"] / "effective_config.json", eff_doc)
            write_json(verdict, doc)
        return result

    cid = f"inst_{evidence}_{int(with_manifest_nodes)}"
    h, _, _, hooks, spy = _setup(tmp_path, cid, plan=plan, wrap=run)
    attempt = h.case_dir / "rounds/r1/attempt_1"
    bundle = attempt / "s3_bundle"
    verdict = bundle / "abba_verdict.json"
    kw = {"hooks": hooks, "seal_root": h.seal_root, "repo_root": h.repo_root}
    res_s3 = asyncio.run(daemon.run_case_daemon(h.case_dir, max_steps=3, **kw))
    if evidence == "single_instance_conflict_node2":
        assert res_s3.final_stage == C.S2_OPTIMIZE
        assert len(spy.formal) == len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == 1
        receipt = read_json(attempt / "failure_receipt.json")
        assert receipt["triggered_gate_id"] == _G15
        assert "conflicting deployed nodes" in receipt["error_summary"]
        return
    assert res_s3.final_stage == C.S4_FORMAL
    res_s4 = asyncio.run(daemon.run_case_daemon(h.case_dir, max_steps=1, **kw))
    assert res_s4.final_stage == C.S2_OPTIMIZE and not _leases(h.case_dir)
    assert spy.formal[-1][1] == ["node-01"]
    ledger = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    assert len(ledger) == 2 and ledger[-1]["entry_type"] == "S4_FORMAL_PASS"
    assert ledger[-1]["physical_device_count"] == 8
    assert h.s4_formal_runs[-1]["concurrency"] == 20


def test_s4_retry_only_before_client_invocation(tmp_path: Path) -> None:
    h, _, _, hooks, spy = _setup(tmp_path, "retry")
    clean = hooks.cluster_exec_fn
    probes = []

    async def probe(**kw: Any) -> Any:
        if kw["action"] == "probe_only":
            probes.append(kw["run_tag"])
            if len(probes) == 1:
                return {"probe_succeeded": False}
            return {"postrun_devices": h.probe_nodes(kw["nodes"])}
        receipt = await clean(**kw)
        if kw["run_tag"].endswith("_s3_abba"):
            return C.CleanupReceipt(False, [], kw["nodes"])
        return receipt

    def advance(steps: int) -> str:
        return asyncio.run(
            daemon.run_case_daemon(
                h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=steps
            )
        ).final_stage

    hooks.cluster_exec_fn = probe
    assert advance(3) == C.S4_FORMAL
    with pytest.raises(C.GateError) as err:
        advance(1)
    assert err.value.gate_code == C.G12_POSTRUN_DEVICE_NOT_IDLE
    run = h.case_dir / "rounds/r1/attempt_1/s4_run"
    assert not (run / "run_invocation.json").exists()
    assert read_json(h.case_dir / "loop_state.json")["formal_run_in_flight"] is None
    assert len(spy.formal) == 1  # Y0 only
    (run / "client_raw").mkdir(parents=True, exist_ok=True)
    assert advance(1) == C.S2_OPTIMIZE
    assert probes == [f"{h.case_id}_r1_a1_s3_abba"] * 2
    assert len(spy.formal) == 2 and _leases(h.case_dir) == {}
    assert [row["entry_type"] for row in read_jsonl(h.case_dir / "e2e_ledger.jsonl")] == [
        "Y0_BASELINE",
        "S4_FORMAL_PASS",
    ]


def _review_summary(req: dict[str, Any]) -> dict[str, Any]:
    text = req["prompt_text"].split("Inline Context Summary", 1)[1]
    return json.JSONDecoder().raw_decode(text.lstrip())[0]


def _assert_worker_handoff(h, attempt, review, good, bad):
    merged = read_json(attempt / "s3_bundle/handoff_manifest.json")["merged_task_ids"]
    assert review["succeeded"] == merged == [good]
    sizing = next(i for i in h.invocations if i.task_id == "r1_a1_sizing_s3")
    assert f"{good}/worker_result.json" in sizing.prompt_text
    assert f"{bad}/worker_result.json" not in sizing.prompt_text


@pytest.mark.parametrize("task", ["architect_review", "s3_narrow_sweep"])
def test_existing_input_is_not_a_completed_delivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, task: str
) -> None:
    monkeypatch.setenv("RSI_AGENT_CLI", "true")
    tid = f"r1_a1_{task}"

    async def run(req, orig):
        if req["task_id"] == tid and not req["followup_attempt"]:
            return await agent_runner._default_devin_backend(req)
        return await orig(req)

    h, _, _, hooks, spy = _setup(tmp_path, task, plan=_SWEEP_PLAN, wrap=run)
    result = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=3)
    )
    assert result.final_stage == C.S4_FORMAL
    assert spy.dispatched.count(tid) == 2
    assert spy.dispatched.count("r1_a1_t01") == spy.dispatched.count("r1_a1_s3_merge") == 1
    assert [t["concurrency"] for t in h.s3_trial_records] == [16, 16, 12, 20]
    assert not WS.node_leases(h.case_dir)


def test_s2_dispatch_resolves_kb_references_without_changing_the_plan(tmp_path: Path) -> None:
    refs = ["decode.old", "decode.real", "decode.unknown"]

    async def run(req, orig):
        result = await orig(req)
        if req["task_id"] == "r1_a1_architect_plan":
            plan = read_json(manifest)
            plan["tasks"][0].update(kb_domains=["decode", "missing"], kb_ids=refs)
            write_json(manifest, plan)
        return result

    h, _, _, hooks, _ = _setup(tmp_path, "kb_refs", wrap=run)
    manifest = h.case_dir / "rounds/r1/attempt_1/wave_manifest.json"
    write_json(
        h.repo_root / "kb/data/topics/decode.real.json",
        {"id": "decode.real", "domain": "decode", "aliases": ["decode.old"]},
    )
    result = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
    )
    assert result.final_stage == C.S3_INTEGRATE
    prompt = (h.case_dir / "dispatches/r1_a1_t01_prompt.md").read_text()
    assert prompt.count("kb show decode.real`") == 1 and "kb show decode`" in prompt
    assert "decode.old" not in prompt and "decode.unknown" not in prompt
    assert "kb show missing" not in prompt
    assert read_json(manifest.with_name("wave_manifest.planned.json"))["tasks"][0]["kb_ids"] == refs


def test_s2_unreadable_kb_does_not_block_delivery(tmp_path: Path, capsys) -> None:
    h, _, _, hooks, _ = _setup(tmp_path, "bad_kb")
    index = h.repo_root / "kb/data/index.json"
    index.parent.mkdir(parents=True, exist_ok=True)
    index.write_text("{")
    result = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
    )
    assert result.final_stage == C.S3_INTEGRATE
    assert "S2 KB" in capsys.readouterr().err
    assert "kb show decode" not in (h.case_dir / "dispatches/r1_a1_t01_prompt.md").read_text()


@pytest.mark.parametrize("missing", ["client_raw", "engine_logs", "result_commit_sha"])
def test_s2_worker_repairs_only_missing_official_evidence(tmp_path: Path, missing: str) -> None:
    tid = "r1_a1_t01"
    staged = tmp_path / missing
    measured = None

    async def run(req, orig):
        nonlocal measured
        if req["task_id"] != tid:
            return await orig(req)
        if not req["followup_attempt"]:
            measured = await orig(req)
            if missing == "result_commit_sha":
                report.rename(staged)
                write_json(report, read_json(staged) | {missing: "0" * 40})
            else:
                (directory / missing).rename(staged)
        else:
            assert req["resume_id"] == measured.session_id
            assert str(directory) in req["followup_prompt"]
            if missing == "result_commit_sha":
                assert missing in req["followup_prompt"]
                staged.rename(report)
            else:
                staged.rename(directory / missing)
        return measured

    h, _, _, hooks, spy = _setup(tmp_path, "staged", wrap=run)
    directory = h.case_dir / "rounds/r1/attempt_1/module_runs" / tid
    report = directory / "worker_result.json"
    result = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
    )
    assert spy.dispatched.count(tid) == 2
    assert result.final_stage == C.S3_INTEGRATE
    assert len(spy.formal) == 1 and not _leases(h.case_dir)


@pytest.mark.parametrize("mode", ["fix_report", "stale_export", "no_export_commit"])
def test_s2_worker_cannot_claim_old_measurement_from_new_head(tmp_path: Path, mode: str) -> None:
    tid = "r1_a1_t01"
    measured = None
    commits = []

    async def run(req, orig):
        nonlocal measured
        if req["task_id"].endswith("_architect_plan"):
            result = await orig(req)
            plan = read_json(manifest)
            plan["tasks"].append(dict(plan["tasks"][0], task_id="r1_a1_t02"))
            write_json(manifest, plan)
            return result
        if req["task_id"] != tid:
            return await orig(req)
        wt = Path(req["env"][C.ENV_WORKTREE])
        if not req["followup_attempt"]:
            measured = await orig(req)
            first = read_json(report)["result_commit_sha"]
            commits.append(first)
            export = directory / "client_raw/profile_export_aiperf.json"
            data = read_json(export)
            if mode != "no_export_commit":
                data.setdefault("metadata", {})["commit_sha"] = first
            write_json(export, data)
            write_json(report, read_json(report) | {"result_commit_sha": "0" * 40})
        else:
            if mode == "fix_report":
                write_json(report, read_json(report) | {"result_commit_sha": commits[0]})
            else:
                (wt / "opt.py").write_text("NEW_CODE = 1\n")
                assert WS._git(wt, "add", "opt.py").returncode == 0
                assert (
                    WS._git(
                        wt, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-m", "new"
                    ).returncode
                    == 0
                )
                second = WS._git(wt, "rev-parse", "HEAD").stdout.strip()
                commits.append(second)
                write_json(report, read_json(report) | {"result_commit_sha": second})
        return measured

    h, _, _, hooks, _ = _setup(tmp_path, mode, wrap=run)
    h.shelve_task_ids.add(tid if mode == "stale_export" else "")
    attempt = h.case_dir / "rounds/r1/attempt_1"
    manifest = attempt / "wave_manifest.json"
    directory = attempt / "module_runs" / tid
    report = directory / "worker_result.json"
    result = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=3)
    )
    assert result.final_stage == C.S4_FORMAL and not _leases(h.case_dir)
    outcome = read_json(h.case_dir / "loop_state.json")["frozen_attempt_contracts"]["r1_a1"][
        "module_outcomes"
    ][tid]
    merged = read_json(attempt / "s3_bundle/handoff_manifest.json")["merged_task_ids"]
    if mode == "stale_export":
        assert outcome["status"] == "failed" and tid not in merged and merged == ["r1_a1_t02"]
    else:
        assert outcome["status"] == "succeeded" and outcome["result_commit_sha"] == commits[-1]
        assert set(merged) == {tid, "r1_a1_t02"}


def test_s2_redispatch_preserves_submodules_and_uses_fresh_worktree(tmp_path: Path) -> None:
    tid = "r1_a1_t01"
    sub = tmp_path / "submodule"
    sub.mkdir()
    assert WS._git(sub, "init", "-q").returncode == 0
    (sub / "sub.py").write_text("SUB = 1\n")
    assert WS._git(sub, "add", "sub.py").returncode == 0
    assert (
        WS._git(sub, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-m", "sub").returncode
        == 0
    )
    h = FakeClusterHarness(tmp_path / "submod", case_id="submod", node_ids=_NODES)
    assert (
        WS._git(
            h.engine_repo,
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            str(sub),
            "third_party/sub",
        ).returncode
        == 0
    )
    assert (
        WS._git(
            h.engine_repo, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-m", "add sub"
        ).returncode
        == 0
    )
    h.base_commit = WS._git(h.engine_repo, "rev-parse", "HEAD").stdout.strip()
    daemon.run_s0_freeze(h.case_dir, h.build_seed_spec_file(), h.seal_root)
    hooks = h.make_daemon_hooks()
    directory = h.case_dir / "rounds/r1/attempt_1/module_runs" / tid
    ready = asyncio.Event()
    worktrees = []

    async def agent(req, orig):
        if req["task_id"] == tid:
            wt = Path(req["env"][C.ENV_WORKTREE])
            worktrees.append(wt)
            assert len(worktrees) <= 2
            if len(worktrees) == 1:
                assert (
                    WS._git(
                        wt,
                        "-c",
                        "protocol.file.allow=always",
                        "submodule",
                        "update",
                        "--init",
                        "-q",
                    ).returncode
                    == 0
                )
                (wt / "engine_core.py").write_text("unsaved\n")
                (directory / "engine_logs/old.log").write_text("first\n")
                ready.set()
                await asyncio.Event().wait()
            assert not (wt / "third_party/sub/sub.py").exists()
        if req["task_id"].endswith("_s3_merge"):
            text = req["prompt_text"]
            assert f"`{worktrees[-1]}`" in text and f"`{worktrees[0]}`" not in text
        return await orig(req)

    h = dataclasses.replace(h) if False else h
    orig = hooks.backend_runner
    hooks.backend_runner = lambda req: agent(req, orig)

    async def run():
        args = (h.case_dir, h.repo_root, h.seal_root)
        first = asyncio.create_task(daemon.run_case_daemon(*args, hooks=hooks, max_steps=2))
        await ready.wait()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert not read_json(h.case_dir / "loop_state.json")["frozen_attempt_contracts"]["r1_a1"][
            "module_outcomes"
        ]
        result = await daemon.run_case_daemon(*args, hooks=hooks, max_steps=2)
        assert result.final_stage == C.S4_FORMAL

    asyncio.run(asyncio.wait_for(run(), timeout=_T))
    assert len(worktrees) == 2 and worktrees[0] != worktrees[1]
    assert (worktrees[0] / "third_party/sub/sub.py").read_text() == "SUB = 1\n"
    assert (worktrees[0] / "engine_core.py").read_text() == "unsaved\n"
    assert not WS._git(worktrees[1], "status", "--porcelain").stdout
    assert not WS.node_leases(h.case_dir)


@pytest.mark.parametrize("fault", ["failed_worker", "review_exit", "review_change"])
def test_s2_review_reentry_uses_issued_tasks_and_execution(tmp_path: Path, fault: str) -> None:
    tid = "r1_a1_t01"
    reviews = []

    async def run(req: dict[str, Any], orig: Callable[..., Any]) -> Any:
        review = req["task_id"] == "r1_a1_architect_review"
        if review:
            reviews.append((read_json(manifest), _review_summary(req)))
        res = await orig(req)
        if req["task_id"] == tid and fault == "failed_worker":
            return dataclasses.replace(res, exit_code=1)
        if review and len(reviews) == 1:
            if fault == "review_change":
                doc = read_json(manifest)
                doc["tasks"][0]["activation_proof"]["locator"] = "regex:other_marker"
                write_json(manifest, doc)
            else:
                return dataclasses.replace(res, exit_code=1)
        return res

    h, _, _, hooks, spy = _setup(tmp_path, fault, wrap=run)
    attempt = h.case_dir / "rounds/r1/attempt_1"
    manifest = attempt / "wave_manifest.json"

    def advance(steps: int) -> str:
        return asyncio.run(
            daemon.run_case_daemon(
                h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=steps
            )
        ).final_stage

    with pytest.raises(C.GateError if fault == "review_change" else RuntimeError):
        advance(2)
    report = attempt / "module_runs" / tid / "worker_result.json"
    before = sha256_file(report)
    assert read_json(report)["status"] in C.MODULE_PASS_STATUSES
    if fault == "failed_worker":
        with pytest.raises(C.GateError) as err:
            advance(2)
        assert err.value.gate_code == _G15
    if fault == "review_exit":
        assert advance(2) == C.S4_FORMAL
        assert read_json(attempt / "s3_bundle/handoff_manifest.json")["merged_task_ids"] == [tid]
    else:
        h.shelve_task_ids.add(tid)
        assert advance(1) == C.S2_OPTIMIZE
        assert read_json(h.case_dir / "loop_state.json")["current_attempt"] == 2
        assert "r1_a1_s3_merge" not in spy.dispatched
    assert spy.dispatched.count(tid) == spy.dispatched.count("r1_a1_architect_plan") == 1
    assert len(reviews) == (3 if fault == "failed_worker" else 2)
    for draft, summary in reviews:
        assert draft == read_json(attempt / "wave_manifest.planned.json")
        assert summary["succeeded"] == ([] if fault == "failed_worker" else [tid])
        assert summary["failed"] == ([tid] if fault == "failed_worker" else [])
    assert sha256_file(report) == before and _leases(h.case_dir) == {}
    assert len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == len(spy.formal) == 1


@pytest.mark.parametrize("flag", [None, "false"])
def test_s2_invalid_accuracy_exemption_is_not_dispatched(tmp_path: Path, flag: str | None) -> None:
    async def agent(req, orig):
        res = await orig(req)
        if req["task_id"].endswith("_architect_plan"):
            path = Path(req["output_paths"][0])
            plan = read_json(path)
            task = plan["tasks"][0]
            task.pop("pixelwise_exact")
            if flag is not None:
                task["pixelwise_exact"] = flag
            write_json(path, plan)
        return res

    h, _, _, hooks, spy = _setup(tmp_path, "exemption", wrap=agent)
    with pytest.raises(C.GateError, match="pixelwise_exact"):
        asyncio.run(
            daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
        )
    assert "r1_a1_t01" not in spy.dispatched
    assert not (h.case_dir / "rounds/r1/attempt_1/wave_manifest.planned.json").exists()


def _setup_reused_task(
    tmp_path: Path, first_round_nodes: int
) -> tuple[FakeClusterHarness, _Spy, Callable[[int], str]]:
    async def agent(req, orig):
        res = await orig(req)
        if req["task_id"].endswith("_architect_plan"):
            path = Path(req["output_paths"][0])
            plan = read_json(path)
            plan["tasks"][0].update(
                task_id="decode",
                node_count_requested=first_round_nodes if plan["round"] == 1 else 1,
            )
            write_json(path, plan)
        return res

    h, _, _, hooks, spy = _setup(tmp_path, "same_name", wrap=agent)

    def advance(n):
        return asyncio.run(
            daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=n)
        ).final_stage

    return h, spy, advance


def test_s2_reused_task_id_does_not_inherit_previous_attempt_quarantine(tmp_path: Path) -> None:
    h, _, advance = _setup_reused_task(tmp_path, first_round_nodes=1)
    assert advance(1) == C.S2_OPTIMIZE
    h.shelve_task_ids.add("decode")
    h.nodes["node-01"].health_ok = False
    assert advance(1) == C.S2_OPTIMIZE
    feedback = read_json(h.case_dir / "rounds/r1/attempt_1/s2_wave_feedback.json")
    assert feedback["failed"] == ["decode"] and not feedback["succeeded"]
    isolated = WS.node_leases(h.case_dir)
    assert isolated["node-01"]["status"] == "QUARANTINED"

    h.shelve_task_ids.clear()
    assert advance(1) == C.S3_INTEGRATE
    assert [i.allowed_nodes for i in h.invocations if i.task_id == "decode"] == [
        ["node-01"],
        ["node-02"],
    ]
    assert WS.node_leases(h.case_dir) == isolated


def test_s2_reused_task_id_keeps_historical_capacity_and_reviewed_delivery(tmp_path: Path) -> None:
    h, spy, advance = _setup_reused_task(tmp_path, first_round_nodes=2)
    assert advance(5) == C.S3_INTEGRATE
    reports = [
        h.case_dir / f"rounds/r{r}/attempt_1/module_runs/decode/worker_result.json" for r in (1, 2)
    ]
    assert [read_json(p)["performance_summary"]["physical_device_count"] for p in reports] == [
        2 * h.devices_per_node,
        h.devices_per_node,
    ]
    for path, change in (
        (reports[1], {"result_commit_sha": "0" * 40}),
        (reports[1].with_name("launch_delta.json"), {"cli_args": ["--late"]}),
    ):
        original = read_json(path)
        write_json(path, original | change)
        with pytest.raises(C.GateError) as err:
            advance(1)
        assert err.value.gate_code == _G15 and "r2_a1_s3_merge" not in spy.dispatched
        write_json(path, original)
    assert advance(1) == C.S4_FORMAL
    sizing = next(i for i in h.invocations if i.task_id == "r2_a1_sizing_s3")
    assert all(str(p) in sizing.prompt_text for p in reports)


def _start_interrupted_wave(h: FakeClusterHarness) -> None:
    hooks = h.make_daemon_hooks()
    backend = hooks.backend_runner

    async def run(req):
        tid = req["task_id"]
        if tid == "r1_a1_t01":
            return await agent_runner._default_devin_backend(req)
        if tid == "r1_a1_t02":
            await asyncio.Event().wait()
        result = await backend(req)
        if tid.endswith("_architect_plan"):
            path = Path(req["output_paths"][0])
            plan = read_json(path)
            plan["tasks"].append(dict(plan["tasks"][0], task_id="r1_a1_t02"))
            write_json(path, plan)
        return result

    hooks.backend_runner = run
    asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
    )


def test_s2_resume_does_not_replace_a_live_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h, _, _, hooks, spy = _setup(tmp_path, "interrupted")
    old, other = "r1_a1_t01", "r1_a1_t02"
    cli = tmp_path / "worker"
    cli.write_text(
        f"#!{sys.executable}\n"
        + """import signal, time
from pathlib import Path
signal.alarm(20)
Path('writing').touch()
while not Path(__file__).with_name('release').exists():
    time.sleep(0.02)
"""
    )
    cli.chmod(0o700)
    monkeypatch.setenv("RSI_AGENT_CLI", str(cli))
    parent = multiprocessing.get_context("spawn").Process(target=_start_interrupted_wave, args=(h,))
    marker = h.case_dir / f"wt_{old}/writing"

    def resume():
        return asyncio.run(
            daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
        )

    parent.start()
    try:
        deadline = time.monotonic() + _T
        while not marker.exists():
            assert parent.is_alive() and time.monotonic() < deadline
            time.sleep(0.02)
        parent.terminate()
        parent.join(_T)
        assert not parent.is_alive()
        lease = WS.node_leases(h.case_dir)[_NODES[0]]
        with pytest.raises(C.GateError) as error:
            resume()
        assert error.value.gate_code == _G08
        assert marker.exists() and WS.node_leases(h.case_dir) == {_NODES[0]: lease}
        assert not any(tag == lease["run_tag"] for tag, _, _ in spy.clean)
        assert other in spy.dispatched and old not in spy.dispatched
        assert "r1_a1_architect_review" not in spy.dispatched
    finally:
        (tmp_path / "release").touch()
        if parent.is_alive():
            parent.terminate()
            parent.join(_T)

    deadline = time.monotonic() + _T
    while True:
        with WS.lock_wave_tasks(h.case_dir, [{"task_id": old}]) as locks:
            if old in locks:
                break
        assert time.monotonic() < deadline
        time.sleep(0.02)
    # The lock is free, but this same execution still needs a successful cleanup.
    h.nodes[_NODES[0]].health_ok = False
    with pytest.raises(C.GateError) as error:
        resume()
    assert error.value.gate_code == _G08 and marker.exists() and old not in spy.dispatched
    h.set_node_clean(_NODES[0])
    assert resume().final_stage == C.S3_INTEGRATE
    assert spy.dispatched.count(old) == spy.dispatched.count(other) == 1
    assert [tag for tag, _, _ in spy.clean].count(lease["run_tag"]) == 2
    assert not WS.node_leases(h.case_dir)


@pytest.mark.parametrize("failed", ["r1_a1_t01", "r1_a1_t02"])
def test_s2_cancel_mid_batch_keeps_finished_task_and_isolates_retry(
    tmp_path: Path, failed: str
) -> None:
    fast, slow = "r1_a1_t01", "r1_a1_t02"
    delivered = asyncio.Event()
    review = {}
    slow_sessions = []

    async def agent(req, orig):
        tid = req["task_id"]
        if tid == slow:
            slow_sessions.append(req["resume_id"])
        if tid == slow == failed and delivered.is_set():
            if req["followup_attempt"]:
                # An explicit negative report ends this task without PASS-only files.
                write_json(
                    reports[tid],
                    {
                        "case_id": h.case_id,
                        "task_id": tid,
                        "round": 1,
                        "attempt": 1,
                        "role": C.ROLE_WORKER,
                        "status": "FAIL",
                        "counter_evidence": {"observations": ["build failed before launch"]},
                    },
                )
            return C.SessionResult("read-only", "COMPLETED", 0, 1, False)
        result = await orig(req)
        if tid.endswith("_architect_plan"):
            plan = read_json(manifest)
            plan["tasks"].append(dict(plan["tasks"][0], task_id=slow))
            write_json(manifest, plan)
        elif tid == fast == failed:
            return dataclasses.replace(result, exit_code=1)
        elif tid == slow and not delivered.is_set():
            (wt / "engine_core.py").write_bytes(b"staged\n")
            assert WS._git(wt, "add", "engine_core.py").returncode == 0
            (wt / "engine_core.py").write_bytes(b"unstaged\n")
            (wt / "local.bin").write_bytes(b"\x00\xff")
            delivered.set()
            await asyncio.Event().wait()
        elif tid.endswith("_architect_review"):
            review.update(_review_summary(req))
        return result

    h, _, _, hooks, spy = _setup(tmp_path, "mid_batch", wrap=agent)
    h.shelve_task_ids.add(failed)
    wt = h.case_dir / f"wt_{slow}"
    attempt = h.case_dir / "rounds/r1/attempt_1"
    manifest = attempt / "wave_manifest.json"
    reports = {t: attempt / "module_runs" / t / "worker_result.json" for t in (fast, slow)}

    async def run():
        args = (h.case_dir, h.repo_root, h.seal_root)
        batch = asyncio.create_task(daemon.run_case_daemon(*args, hooks=hooks, max_steps=2))
        await delivered.wait()
        while fast in _leases(h.case_dir).values():
            await asyncio.sleep(0)
        batch.cancel()
        with pytest.raises(asyncio.CancelledError):
            await batch
        assert not WS.node_leases(h.case_dir)
        before = {t: sha256_file(p) for t, p in reports.items()}
        result = await daemon.run_case_daemon(*args, hooks=hooks, max_steps=2)
        assert result.final_stage == C.S4_FORMAL
        assert sha256_file(reports[fast]) == before[fast]
        (archive,) = attempt.glob("module_runs.prev.*")
        old_report = archive / slow / "worker_result.json"
        assert sha256_file(old_report) == before[slow]
        assert (
            WS._git(wt, "rev-parse", "HEAD").stdout.strip()
            == read_json(old_report)["result_commit_sha"]
        )
        assert WS._git(wt, "show", ":engine_core.py").stdout == "staged\n"
        assert (wt / "engine_core.py").read_bytes() == b"unstaged\n"
        assert (wt / "local.bin").read_bytes() == b"\x00\xff"
        (new_wt,) = (p for p in h.case_dir.glob(f"{wt.name}.*") if p != wt)
        assert (
            not (new_wt / "local.bin").exists()
            and not WS._git(new_wt, "status", "--porcelain").stdout
        )

    asyncio.run(asyncio.wait_for(run(), timeout=_T))
    assert spy.dispatched.count(fast) == spy.dispatched.count("r1_a1_architect_plan") == 1
    # The cancelled execution and its replacement are distinct. Only the latter may resume.
    assert slow_sessions == ([None, None, "read-only"] if failed == slow else [None, None])
    assert review["failed"] == [failed]
    _assert_worker_handoff(h, attempt, review, slow if failed == fast else fast, failed)


@pytest.mark.parametrize(
    "fault",
    ["timed_out", "agent_timeout", "false_gain", "dirty", "wrong_head", "wrong_base", "cleanup"],
)
def test_s2_partial_success_after_review_exit(tmp_path: Path, fault: str) -> None:
    good, bad = "r1_a1_t01", "r1_a1_t02"
    reviews = []

    async def run(req, orig):
        tid = req["task_id"]
        result = await orig(req)
        if tid.endswith("_architect_plan"):
            plan = read_json(manifest)
            plan["tasks"].append(dict(plan["tasks"][0], task_id=bad, heartbeat_paused=True))
            write_json(manifest, plan)
        elif tid == bad:
            if fault == "agent_timeout":
                return dataclasses.replace(result, status="TIMED_OUT", exit_code=124)
            if fault == "timed_out":
                await asyncio.sleep(_T)
            doc = read_json(report)
            if fault == "dirty":
                (Path(req["env"][C.ENV_WORKTREE]) / "engine_core.py").write_text("unsaved")
            elif fault == "wrong_head":
                doc["result_commit_sha"] = h.base_commit
            elif fault == "wrong_base":
                doc["base_commit_sha"] = doc["result_commit_sha"]
            elif fault == "cleanup":
                h.set_node_dirty("node-02")
            else:
                doc["performance_summary"]["gain_pct"] = -91.5
            write_json(report, doc)
        elif tid.endswith("_architect_review"):
            reviews.append(_review_summary(req))
            if len(reviews) == 1:
                return dataclasses.replace(result, exit_code=1)
        return result

    h, _, _, hooks, spy = _setup(tmp_path, fault, wrap=run)
    h.shelve_task_ids.add(bad)
    hooks.max_followups = 0
    if fault == "timed_out":
        hooks.heartbeat_timeout_s = 0.25
    attempt = h.case_dir / "rounds/r1/attempt_1"
    manifest = attempt / "wave_manifest.json"
    report = attempt / "module_runs" / bad / "worker_result.json"
    with pytest.raises(RuntimeError, match="review"):
        asyncio.run(
            daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
        )
    digest = sha256_file(report)
    result = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
    )
    assert result.final_stage == C.S4_FORMAL and _leases(h.case_dir) == {}
    assert spy.dispatched.count(good) == spy.dispatched.count(bad) == 1
    assert len(reviews) == 2 and reviews[0] == reviews[1]
    outcome = "timed_out" if fault in ("timed_out", "agent_timeout") else "failed"
    assert reviews[0][outcome] == [bad]
    assert reviews[0]["quarantined_nodes"] == (["node-02"] if fault == "cleanup" else [])
    assert sha256_file(report) == digest
    _assert_worker_handoff(h, attempt, reviews[0], good, bad)


@pytest.mark.parametrize("early_fail", [False, True])
def test_s1_unleased_local_prep_early_exit_no_clean_or_late_handoff(
    tmp_path: Path, early_fail: bool
) -> None:
    """Unleased `s1_e2e_y0` exiting early never cleans profiler nodes or receives late leases."""

    async def _run() -> None:
        leases_at_arch: list[dict[str, str]] = []

        async def _wrap(req: dict[str, Any], orig: Any) -> Any:
            if req["task_id"] == "s1_architect":
                leases_at_arch.append(_leases(Path(req["case_dir"])))
            return await orig(req)

        h, spec, ls, hooks, spy = _setup(
            tmp_path, f"case_s1_early_{int(early_fail)}", pause_clean=early_fail, wrap=_wrap
        )
        if early_fail:

            def _crash(_req: dict[str, Any]) -> Any:
                raise RuntimeError("early local prep crash")

            h.set_task_handler("s1_e2e_y0", _crash)

        task, bars = await _start_s1(h, spec, ls, hooks, arch=False)
        try:
            if early_fail:
                bars["s1_profiler"][1].set()
                bars["s1_sizing"][1].set()
                await asyncio.wait_for(spy.clean_s.wait(), timeout=_T)
                bars["s1_e2e_y0"][1].set()
                await _wait_settled(h.case_dir, "s1_e2e_y0")
                assert [t for t, _, _ in spy.clean] == [f"{h.case_id}_s1_profiler"]
                assert _leases(h.case_dir) == _PROF
                spy.clean_r.set()
                with pytest.raises(RuntimeError, match="early local prep crash"):
                    await asyncio.wait_for(task, timeout=_T)
                assert leases_at_arch == [{}] and spy.formal == []
            else:
                bars["s1_e2e_y0"][1].set()
                await _wait_settled(h.case_dir, "s1_e2e_y0")
                assert spy.clean == [] and spy.formal == [] and _leases(h.case_dir) == _PROF
                bars["s1_profiler"][1].set()
                bars["s1_sizing"][1].set()
                assert (await asyncio.wait_for(task, timeout=_T)).y0_status == C.Y0_READY
                assert [(t, n) for t, n, _ in spy.clean] == [
                    (f"{h.case_id}_s1_profiler", list(_NODES)),
                    (f"{h.case_id}_y0_formal", list(_NODES)),
                ]
                assert f"{h.case_id}_s1_profiler" in spy.formal[0][2]
            assert _leases(h.case_dir) == {}
        finally:
            await _teardown(h, task, spy)

    asyncio.run(_run())


@pytest.mark.parametrize("mode", ["before_handoff", "after_handoff", "stop_g03", "stop_in_cleanup"])
def test_s1_cancel_and_stop_leave_no_leases(tmp_path: Path, mode: str) -> None:
    """Cancellation and G03 stop clean leased nodes by owner without handoff or lease leaks."""

    async def _run() -> None:
        h, spec, ls, hooks, spy = _setup(
            tmp_path,
            f"case_s1_cancel_{mode}",
            pause_clean=mode in {"before_handoff", "stop_in_cleanup"},
        )
        task, bars = await _start_s1(h, spec, ls, hooks)
        try:
            if mode == "before_handoff":
                task.cancel()
                await _race_clean(spy, task)
                if spy.clean_s.is_set():
                    assert _leases(h.case_dir) == _PROF
                    spy.clean_r.set()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, timeout=_T)
                expected = [(f"{h.case_id}_s1_profiler", list(_NODES))]
            elif mode == "after_handoff":
                bars["s1_profiler"][1].set()
                bars["s1_sizing"][1].set()
                await asyncio.wait_for(bars["s1_architect"][0].wait(), timeout=_T)
                assert _leases(h.case_dir) == _E2E
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, timeout=_T)
                expected = [
                    (f"{h.case_id}_s1_profiler", list(_NODES)),
                    (f"{h.case_id}_s1_e2e_y0", list(_NODES)),
                ]
                assert spy.clean[1][2] == _E2E
            else:
                if mode == "stop_in_cleanup":
                    bars["s1_profiler"][1].set()
                    await asyncio.wait_for(spy.clean_s.wait(), timeout=_T)
                write_json(h.case_dir / "stop_state.json", {"stopped": True, "reason": "stop S1"})
                bars["s1_sizing"][1].set()
                if mode == "stop_in_cleanup":
                    await _wait_settled(h.case_dir, "s1_e2e_y0")
                    assert _leases(h.case_dir) == _PROF
                    spy.clean_r.set()
                with pytest.raises(C.GateError) as exc:
                    await asyncio.wait_for(task, timeout=_T)
                assert exc.value.gate_code == _G03
                expected = [(f"{h.case_id}_s1_profiler", list(_NODES))]
            assert [(t, n) for t, n, _ in spy.clean] == expected
            assert spy.formal == [] and not WS.node_leases(h.case_dir)
            assert not ls.get("quarantined_nodes")
        finally:
            await _teardown(h, task, spy)

    asyncio.run(_run())


@pytest.mark.parametrize(
    "source",
    [
        "effective",
        "endpoints",
        "instance",
        "export",
        "conflict",
        "manifest",
        "changed_before_launch",
        "match",
    ],
)
def test_s3_sweep_deployment_and_formal_denominator(tmp_path: Path, source: str) -> None:
    plan = copy.deepcopy(_SWEEP_PLAN)
    plan[0]["sweep_points"][1]["tok_s_per_unit"] = 90.0
    originals = {}

    async def run(req: dict[str, Any], orig: Any) -> Any:
        result = await orig(req)
        if req["task_id"].endswith("_s3_merge"):
            path = bundle / "handoff_manifest.json"
            write_json(path, read_json(path) | {"nodes": list(_NODES)})
        if req["task_id"].endswith("_s3_narrow_sweep"):
            doc = read_json(verdict)
            trial = next(t for t in doc["trials"] if t["concurrency"] == 20)
            raw = bundle / trial["client_raw_dir"]
            export = raw / "profile_export_aiperf.json"
            data = read_json(export)
            assert data["metadata"].pop("physical_device_count") == 16
            if source == "export":
                data["physical_device_count"] = 16
            if source == "conflict":
                data["metadata"]["physical_device_count"] = 8
            if source in {"effective", "conflict", "match"}:
                write_json(
                    raw / "effective_config.json",
                    {"used_gpus": 16, "pool_config": trial["pool_config"]},
                )
            if source == "changed_before_launch":
                write_json(raw / "effective_config.json", {"used_gpus": 8})
            if source == "endpoints":
                write_json(raw / "health_endpoints.json", {"used_gpus": 16})
            if source == "instance":
                write_json(raw / "health_endpoints.json", [{"used_gpus": 16}])
            write_json(export, data)
            trial["raw_sha256"] = sha256_file(export)
            if source != "match":
                trial["physical_device_count"] = 8
            originals.update({p: sha256_file(p) for p in raw.glob("*.json")})
            write_json(verdict, doc)
        return result

    h, _, _, hooks, spy = _setup(tmp_path, source, plan=plan, wrap=run)
    attempt = h.case_dir / "rounds/r1/attempt_1"
    bundle = attempt / "s3_bundle"
    verdict = bundle / "abba_verdict.json"
    kw = {"hooks": hooks, "seal_root": h.seal_root, "repo_root": h.repo_root}
    asyncio.run(daemon.run_case_daemon(h.case_dir, max_steps=3, **kw))
    state = read_json(h.case_dir / "loop_state.json")
    if state["stage"] == C.S4_FORMAL:
        if source == "changed_before_launch":
            recon_p = h.case_dir / "cluster_model_recon.json"
            recon = read_json(recon_p)
            recon["nodes"][1]["healthy"] = False
            write_json(recon_p, recon)
        asyncio.run(daemon.run_case_daemon(h.case_dir, max_steps=1, **kw))
    assert spy.dispatched.count("r1_a1_s3_narrow_sweep") == 1 and _leases(h.case_dir) == {}
    assert originals and all(sha256_file(p) == digest for p, digest in originals.items())
    ledger = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    if source == "match":
        assert read_json(verdict)["selected_tok_s_per_unit"] == 125.0
        assert len(spy.formal) == len(ledger) == 2
        assert h.s4_formal_runs[-1]["concurrency"] == 12
        assert ledger[-1]["entry_type"] == "S4_FORMAL_PASS"
        assert ledger[-1]["physical_device_count"] == 16
    else:
        assert len(spy.formal) == len(ledger) == 1
        assert "r1_a1_auditor" not in spy.dispatched
        receipt = read_json(attempt / "failure_receipt.json")
        assert receipt["triggered_gate_id"] == _G15
        assert receipt["failed_stage"] == (
            C.S4_FORMAL if source == "changed_before_launch" else C.S3_INTEGRATE
        )
        assert read_json(h.case_dir / "loop_state.json")["s2_mode"] == C.S2_MODE_DEBUG_FIX


@pytest.mark.parametrize("source", ["forced", "unknown", "mixed", "length", "natural", "ordinary"])
def test_offline_tau_evidence_controls_s3_dispatch(tmp_path: Path, source: str) -> None:
    async def merge(req, orig):
        result = await orig(req)
        if not req["task_id"].endswith("_s3_merge"):
            return result
        bundle = attempt / "s3_bundle"
        manifest = bundle / "handoff_manifest.json"
        if source != "ordinary":
            write_json(manifest, read_json(manifest) | {"change_type": "speculative"})
        out = bundle / "full_accuracy.jsonl"
        rows = read_jsonl(out)
        for i, row in enumerate(rows):
            row["accepted_tokens_per_step"] = [2, 3]
            if source in {"forced", "ordinary"} or (source == "mixed" and i == 0):
                row.update(ignore_eos=True, finish_reason="length")
            elif source == "unknown":
                del row["ignore_eos"]
            elif source == "length":
                row["finish_reason"] = "length"
        raw = tmp_path / "raw.jsonl"
        raw.write_text("".join(json.dumps(row) + "\n" for row in rows))
        args = ["--ignore-eos", "false"] if source == "forced" else []
        openai_accuracy_harness.main(
            [
                "--mode",
                "full",
                "--measure-tau",
                *args,
                "--subset-lock",
                str(h.case_dir / "accuracy_subset_lock.json"),
                "--baseline-jsonl",
                str(h.case_dir / "accuracy/frozen_base.jsonl"),
                "--candidates-jsonl",
                str(raw),
                "--out-jsonl",
                str(out),
                "--out-summary",
                str(summary),
            ]
        )
        return result

    h, _, _, hooks, spy = _setup(tmp_path, source, wrap=merge)
    attempt = h.case_dir / "rounds/r1/attempt_1"
    summary = tmp_path / "summary.json"
    asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=3)
    )
    accepted = source in {"natural", "ordinary"}
    assert ("r1_a1_s3_abba" in spy.dispatched) is accepted
    assert read_json(summary)["natural_tau_mean"] == (2.5 if source == "natural" else None)
    if not accepted:
        failure = read_json(attempt / "failure_receipt.json")
        assert failure["triggered_gate_id"] == C.G14_ACCURACY_OR_TAU_FAILED
        assert len(spy.formal) == len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == 1


@pytest.mark.parametrize("source", ["metrics", "log", "sweep", "timed", "commit", "concurrency"])
def test_s3_uses_observed_trial_conditions(tmp_path: Path, source: str) -> None:
    sample = Path(__file__).parent / "fixtures/real_exports/sample_run_01/client_raw"
    export = "profile_export_aiperf.json"

    async def measure(req, orig):
        result = await orig(req)
        if not req["task_id"].endswith("_s3_abba"):
            return result
        doc = read_json(verdict)
        for i, trial in enumerate(doc["trials"]):
            if i > 0 and source not in {"sweep", "timed", "commit", "concurrency"}:
                continue
            raw = verdict.parent / trial["client_raw_dir"]
            data = read_json(raw / export)
            if source == "log":
                lines = (sample / "logs/aiperf.log").read_text().splitlines()
                (raw / "logs/warmup.log").write_text("\n".join(s for s in lines if "warmup" in s))
            elif source == "timed":
                data["input_config"]["phases"].insert(0, {"kind": "warmup", "duration": 5})
                data["warmup_metrics"] = {"completed_request_count": i + 1}
            elif source == "commit":
                data["metadata"].update(commit_sha=trial["commit_sha"], commit_c="0" * 40)
            elif source == "concurrency":
                c = trial["concurrency"]
                data["concurrency"] = c
                data["input_config"]["phases"][0]["concurrency"] = c // 2
                cmd = data["run_info"]["cli_command"]
                data["run_info"]["cli_command"] = cmd.replace(
                    f"--concurrency {c}", f"--concurrency={c // 2}"
                )
            else:
                data["warmup_metrics"] = read_json(sample / export)["warmup_metrics"]
            write_json(raw / export, data)
            trial["raw_sha256"] = sha256_file(raw / export)
        write_json(verdict, doc)
        return result

    plan = copy.deepcopy(_SWEEP_PLAN) if source == "sweep" else [{"abba_b_trials": [132.0, 132.0]}]
    h, _, _, hooks, spy = _setup(tmp_path, source, plan=plan, wrap=measure)
    attempt = h.case_dir / "rounds/r1/attempt_1"
    verdict = attempt / "s3_bundle/abba_verdict.json"
    asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=3)
    )
    assert spy.dispatched.count("r1_a1_s3_narrow_sweep") == int(source == "sweep")
    if source == "timed":
        assert read_json(h.case_dir / "loop_state.json")["stage"] == C.S4_FORMAL
    else:
        failure = read_json(attempt / "failure_receipt.json")
        assert failure["triggered_gate_id"] == _G15
        field = source if source in {"commit", "concurrency"} else "warmup_request_count"
        assert field in failure["error_summary"]
        assert len(spy.formal) == len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == 1


@pytest.mark.parametrize("mutation", ["swap_b1_b2", "rewrite_raw_and_sha"])
def test_s3_fallback_rejects_reordered_or_rewritten_abba_trials(
    tmp_path: Path, mutation: str
) -> None:
    """Swapping B1/B2 or rewriting B1 raw export + raw_sha256 during sweep triggers G15."""

    async def _run() -> None:
        async def _tamper(req: dict[str, Any], orig: Any) -> Any:
            res = await orig(req)
            if str(req["task_id"]).endswith("_s3_narrow_sweep"):
                s3_d = Path(req["case_dir"]) / "rounds" / "r1" / "attempt_1" / "s3_bundle"
                doc = read_json(s3_d / "abba_verdict.json")
                if mutation == "swap_b1_b2":
                    doc["trials"][1], doc["trials"][2] = doc["trials"][2], doc["trials"][1]
                else:
                    b1 = doc["trials"][1]
                    rewritten = _s3_trial(
                        s3_d, b1, tok_s_per_unit=138.0, benchmark_id="rewritten_b1"
                    )
                    assert rewritten["raw_sha256"] != b1["raw_sha256"]
                    doc["trials"][1] = rewritten
                write_json(s3_d / "abba_verdict.json", doc)
            return res

        h, _, _, hooks, spy = _setup(
            tmp_path, f"case_s3_{mutation}", plan=_SWEEP_PLAN, wrap=_tamper
        )
        await daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
        out = await daemon.run_s3_integrate_and_select(
            h.case_dir, 1, 1, repo_root=h.repo_root, seal_root=h.seal_root, hooks=hooks
        )
        _assert_g15(out, h, spy)

    asyncio.run(_run())


def test_s3_partial_sweep_resume_and_completed_reentry_noop(tmp_path: Path) -> None:
    """Interrupted partial sweep resumes only remaining_grid, keeps hashes, and completed re-entry is a no-op."""

    async def _run() -> None:
        prompts: list[str] = []
        once = {"fail": True}

        async def _partial(req: dict[str, Any], orig: Any) -> Any:
            if str(req["task_id"]).endswith("_s3_narrow_sweep"):
                prompts.append(str(req.get("prompt_text") or ""))
                if once["fail"]:
                    once["fail"] = False
                    s3_d = Path(req["case_dir"]) / "rounds" / "r1" / "attempt_1" / "s3_bundle"
                    av = read_json(s3_d / "abba_verdict.json")
                    hm = read_json(s3_d / "handoff_manifest.json")
                    av["trials"].append(
                        _s3_trial(
                            s3_d,
                            av["trials"][0],
                            arm="sweep",
                            run_id="r1_a1_sweep_partial_c12",
                            commit_sha=str(hm["commit_sha"]),
                            concurrency=12,
                            tok_s_per_unit=125.0,
                        )
                    )
                    write_json(s3_d / "abba_verdict.json", av)
                    return C.SessionResult(
                        "e2e_partial", "FAILED", 1, 2, False, "interrupted", 0.01
                    )
            return await orig(req)

        h, _, _, hooks, spy = _setup(tmp_path, "case_s3_resume", plan=_SWEEP_PLAN, wrap=_partial)
        s3_d = h.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle"
        abba_p, man_p = s3_d / "abba_verdict.json", s3_d / "handoff_manifest.json"
        s3_kw = {"repo_root": h.repo_root, "seal_root": h.seal_root, "hooks": hooks}
        await daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)

        _assert_g15(await daemon.run_s3_integrate_and_select(h.case_dir, 1, 1, **s3_kw), h, spy)
        av1 = read_json(abba_p)
        assert [t["concurrency"] for t in av1["trials"]] == [16, 16, 12]
        meta1 = [(t["arm"], t["run_id"], t["concurrency"], t["raw_sha256"]) for t in av1["trials"]]
        shas1 = {
            t["run_id"]: sha256_file(s3_d / t["client_raw_dir"] / "profile_export_aiperf.json")
            for t in av1["trials"]
        }

        out2 = await daemon.run_s3_integrate_and_select(h.case_dir, 1, 1, **s3_kw)
        assert out2.ok is True and out2.locked_operating_point is not None
        assert out2.locked_operating_point["candidate_concurrency"] == 20
        assert read_json(h.case_dir / "loop_state.json")["stage"] == C.S4_FORMAL
        sw_ctx, _ = json.JSONDecoder().raw_decode(prompts[1], prompts[1].index('{"instruction"'))
        assert [int(pt["concurrency"]) for pt in sw_ctx["remaining_grid"]] == [20]
        av2 = read_json(abba_p)
        assert [
            (t["arm"], t["run_id"], t["concurrency"], t["raw_sha256"]) for t in av2["trials"][:3]
        ] == meta1
        assert av2["trials"][3]["arm"] == "sweep" and av2["trials"][3]["concurrency"] == 20
        for tr in av2["trials"][:3]:
            assert (
                sha256_file(s3_d / tr["client_raw_dir"] / "profile_export_aiperf.json")
                == shas1[tr["run_id"]]
            )
        counts = {
            k: sum(t.endswith(k) for t in spy.dispatched)
            for k in ("_s3_merge", "_sizing_s3", "_s3_abba", "_s3_narrow_sweep")
        }
        assert counts == {"_s3_merge": 1, "_sizing_s3": 1, "_s3_abba": 1, "_s3_narrow_sweep": 2}

        snap = (len(spy.dispatched), len(spy.clean), len(h.s4_formal_runs))
        abba_sha, man_sha = sha256_file(abba_p), sha256_file(man_p)
        out3 = await daemon.run_s3_integrate_and_select(h.case_dir, 1, 1, **s3_kw)
        assert out3.ok is True and out3.commit_c == out2.commit_c
        assert out3.locked_operating_point == out2.locked_operating_point
        assert (len(spy.dispatched), len(spy.clean), len(h.s4_formal_runs)) == snap
        assert sha256_file(abba_p) == abba_sha and sha256_file(man_p) == man_sha

    asyncio.run(_run())


def test_resilient_daemon_y0_postrun_gate_archives_and_recovers_without_exit(
    tmp_path: Path,
) -> None:
    """Controlled Y0 gate failure must hold stage at S1_PREPARE, archive raw evidence, and self-heal."""
    h, _, _, hooks, spy = _setup(tmp_path, "resilient_y0")
    hooks.resilient_gates = True
    hooks.gate_backoff_s = 0.0
    orig_formal = hooks.formal_exec_fn
    assert orig_formal is not None
    y0_attempts = 0

    async def inject_first_y0_short_window(**kw: Any) -> Any:
        nonlocal y0_attempts
        res = await daemon._maybe_await(orig_formal(**kw))
        if Path(kw["run_dir"]).name == "y0_run":
            y0_attempts += 1
            if y0_attempts == 1:
                ep = Path(kw["run_dir"]) / "client_raw/profile_export_aiperf.json"
                doc = read_json(ep)
                doc["benchmark_duration"]["avg"] = 10.0
                write_json(ep, doc)
        return res

    hooks.formal_exec_fn = inject_first_y0_short_window
    # Step 1: Y0 fails G15 -> daemon does NOT crash; case stays in S1_PREPARE with archived y0_run.prev.*
    s1_blocked = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    )
    assert s1_blocked.final_stage == C.S1_PREPARE
    ls1 = read_json(h.case_dir / "loop_state.json")
    assert ls1["active_gate_block"]["present"] is True
    assert ls1["active_gate_block"]["gate_code"] == _G15
    assert not read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    (archived,) = h.case_dir.glob("y0_run.prev.*")
    assert (archived / "client_raw/profile_export_aiperf.json").is_file()
    board = read_json(h.case_dir / "board_state.json")
    assert board["active_failure_receipt"]["present"] is True

    # Step 2: Re-entry reuses accepted S1 profiler/sizing/architect, runs s1_e2e_y0_fix, settles Y0 -> S2
    s1_recovered = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    )
    assert s1_recovered.final_stage == C.S2_OPTIMIZE
    ls2 = read_json(h.case_dir / "loop_state.json")
    assert "active_gate_block" not in ls2
    assert spy.dispatched.count("s1_profiler") == 1
    assert spy.dispatched.count("s1_sizing") == 1
    assert spy.dispatched.count("s1_architect") == 1
    assert "s1_e2e_y0_fix" in spy.dispatched
    ledger = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    assert len(ledger) == 1 and ledger[0]["entry_type"] == "Y0_BASELINE"


def test_resilient_daemon_g12_quarantine_blocks_stage_then_recovers_on_clean(
    tmp_path: Path,
) -> None:
    h, _, _, hooks, spy = _setup(tmp_path, "resilient_g12")
    hooks.resilient_gates = True
    hooks.gate_backoff_s = 0.0
    for n in _NODES:
        h.set_node_dirty(n, health_ok=False)

    out1 = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    )
    assert out1.final_stage == C.S1_PREPARE
    blk = read_json(h.case_dir / "loop_state.json")["active_gate_block"]
    assert blk["gate_code"] == C.G12_POSTRUN_DEVICE_NOT_IDLE and blk["consecutive_blocks"] == 1
    assert not spy.formal

    for n in _NODES:
        h.set_node_clean(n)
    out2 = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    )
    assert out2.final_stage == C.S2_OPTIMIZE
    assert "active_gate_block" not in read_json(h.case_dir / "loop_state.json")
    assert len(spy.formal) == 1


def test_s2_unsealed_draft_and_followup_pixelwise_exact_self_heal(tmp_path: Path) -> None:
    plan_turns = 0

    async def agent(req, orig):
        nonlocal plan_turns
        res = await orig(req)
        if req["task_id"].endswith("_architect_plan"):
            plan_turns += 1
            if plan_turns == 1:
                path = Path(req["output_paths"][0])
                plan = read_json(path)
                plan["tasks"][0].pop("pixelwise_exact", None)
                write_json(path, plan)
        return res

    h, _, _, hooks, _ = _setup(tmp_path, "s2_self_heal", wrap=agent)
    assert (
        asyncio.run(
            daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
        ).final_stage
        == C.S2_OPTIMIZE
    )
    # Append a failed session row for s1_sizing: loop_state.accepted_s1 remains authoritative!
    sessions_p = h.case_dir / "agent_sessions.json"
    rows = read_json(sessions_p)
    rows.append({"task_id": "s1_sizing", "role": "sizing", "status": "ABORTED"})
    write_json(sessions_p, rows)

    # Plant unsealed interrupted draft artifacts in r1/attempt_1 before freezing
    rdir = h.case_dir / "rounds/r1/attempt_1"
    write_json(rdir / "wave_manifest.planned.json", {"stale": True})
    (rdir / "module_runs/stale_task").mkdir(parents=True, exist_ok=True)
    (rdir / "module_runs/stale_task/note.txt").write_text("interrupted\n")

    out = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    )
    assert out.final_stage == C.S3_INTEGRATE
    assert plan_turns == 2
    (draft_arch,) = rdir.glob("unsealed_s2.prev.*")
    assert (draft_arch / "wave_manifest.planned.json").is_file()
    assert (draft_arch / "module_runs/stale_task/note.txt").is_file()


def test_verify_effective_pool_config_ignores_freeform_engine_log_braces(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    elog = run_dir / "engine_logs"
    elog.mkdir(parents=True)
    (elog / "sglang.log").write_text(
        '2026-12-19 08:00:01 INFO DraftMTP sub-config: {"tp": 1, "ep": 8}\n'
        '2026-12-19 08:00:02 INFO Health ready {"status": "ok"}\n',
        encoding="utf-8",
    )
    write_json(elog / "cleanup_receipt.xyz.json", {"tp": 1})
    assert daemon.V.verify_effective_pool_config(run_dir, locked_pool={"tp": 8, "dp": 2}) == []

    (elog / "startup.jsonl").write_text(
        json.dumps({"event": "engine_boot", "pool_config": {"tp": 4, "dp": 2}}) + "\n",
        encoding="utf-8",
    )
    errs = daemon.V.verify_effective_pool_config(run_dir, locked_pool={"tp": 8, "dp": 2})
    assert errs and any("pool_config" in e for e in errs)


def test_prose_manifest_activation_proof_enforces_fallbacks_and_relocated_s3_logs(
    tmp_path: Path,
) -> None:
    """Legacy prose manifest proof merges forbidden_fallbacks with worker machine proof; new plans self-heal."""
    plan_turns = 0

    async def agent(req, orig):
        nonlocal plan_turns
        res = await orig(req)
        if req["task_id"].endswith("_architect_plan"):
            plan_turns += 1
            if plan_turns == 1:
                path = Path(req["output_paths"][0])
                plan = read_json(path)
                plan["tasks"][0]["activation_proof"] = {
                    "proof_type": "log_marker",
                    "locator": "engine_logs/sglang_*.log",
                    "expected_predicate": "Startup log contains replication=per_node on 16 GPUs",
                    "forbidden_fallbacks": ["EngramConfig(placement='gpu'"],
                }
                write_json(path, plan)
        return res

    h, _, _, hooks, _ = _setup(tmp_path, "prose_proof", wrap=agent)
    out = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=2)
    )
    assert out.final_stage == C.S3_INTEGRATE and plan_turns == 2

    # Direct verifier check on an already-frozen legacy prose manifest + worker machine proof + S3 relocation
    att = tmp_path / "legacy_att"
    mr = att / "module_runs/w2"
    (mr / "engine_logs").mkdir(parents=True)
    (mr / "engine_logs/node0_gpu108.log").write_text(
        "replication=per_node\n" * 16, encoding="utf-8"
    )
    write_json(
        att / "wave_manifest.json",
        {
            "tasks": [
                {
                    "task_id": "w2",
                    "role": "worker",
                    "activation_proof": {
                        "proof_type": "log_marker",
                        "locator": "engine_logs/sglang_*.log",
                        "expected_predicate": "Startup log contains replication=per_node",
                        "forbidden_fallbacks": ["EngramConfig(placement='gpu'"],
                    },
                }
            ]
        },
    )
    write_json(
        mr / "worker_result.json",
        {
            "task_id": "w2",
            "activation_proof": {
                "proof_type": "log_marker",
                "locator": "engine_logs/node0_gpu108.log::replication=per_node",
                "expected_predicate": ">= 16",
                "forbidden_fallbacks": [],
            },
        },
    )
    assert daemon.V.verify_activation_proof(mr).activated is True

    # S3 integrated bundle uses a different log filename, still finds the marker and blocks manifest fallbacks
    s3_b = att / "s3_bundle"
    (s3_b / "engine_logs").mkdir(parents=True)
    (s3_b / "engine_logs/merged_d16.log").write_text(
        "replication=per_node\n" * 16, encoding="utf-8"
    )
    viols: list[str] = []
    assert daemon.V._verify_s3_activation_proofs(
        s3_b, {}, {}, read_json(att / "wave_manifest.json"), ["w2"], viols
    )
    assert not viols
    (s3_b / "engine_logs/merged_d16.log").write_text(
        "replication=per_node\n" * 16 + "EngramConfig(placement='gpu'\n", encoding="utf-8"
    )
    assert not daemon.V._verify_s3_activation_proofs(
        s3_b, {}, {}, read_json(att / "wave_manifest.json"), ["w2"], viols
    )
    assert any("EngramConfig" in x for x in viols)

    # Worker copying prose predicate verbatim: verify positive quoted markers & exclude negated ones
    w1_mr = att / "module_runs/w1"
    (w1_mr / "engine_logs").mkdir(parents=True)
    prose_ps = {
        "proof_type": "log_marker",
        "locator": "engine_logs/sglang_*.log",
        "expected_predicate": (
            "Startup log contains BOTH 'Initialized DSpark draft runner' AND "
            "'Preparing DSv4 MXFP4', AND contains 0 occurrences of 'Using default W8A8'"
        ),
        "forbidden_fallbacks": ["Using default W8A8"],
    }
    (w1_mr / "engine_logs/sglang_gpu105.log").write_text(
        "Initialized DSpark draft runner\nPreparing DSv4 MXFP4\n", encoding="utf-8"
    )
    assert daemon.V.verify_activation_proof(w1_mr, prose_ps).activated is True
    (w1_mr / "engine_logs/sglang_gpu105.log").write_text("Initialized DSpark draft runner\n")
    assert daemon.V.verify_activation_proof(w1_mr, prose_ps).activated is False


@pytest.mark.parametrize("pred_tps", [48.6, 70.0], ids=["direct_adopt", "fallback_sweep"])
def test_s3_short_window_normalized_selection_reaches_s4_and_next_round_sizing(
    tmp_path: Path, pred_tps: float
) -> None:
    """Full daemon S1->S2->S3->S4->R2S2 with 180+30 short window & 900+180 formal window (#15 P0 #1/#3/#4)."""

    async def _wrap(req: dict[str, Any], orig: Any) -> Any:
        tid = str(req["task_id"])
        # Convert S2 worker to pure slice JSON so we also verify slice handoff into sizing prompts (#14 review)!
        if tid == "r1_a1_t01":
            res = await orig(req)
            mdir = Path(req["case_dir"]) / "rounds/r1/attempt_1/module_runs" / tid
            for p in list((mdir / "client_raw").iterdir()):
                if p.is_file():
                    p.unlink()
            write_json(
                mdir / "client_raw/decode_slice_sweep.json",
                {"step_p50_ms": 27.34, "tpot_p50_ms": 9.97},
            )
            wr = read_json(mdir / "worker_result.json")
            wr["performance_summary"] = {
                "slice_raw_file": "client_raw/decode_slice_sweep.json",
                "step_p50_ms": 27.34,
                "tpot_p50_ms": 9.97,
                "slice_gain_pct": 22.6,
            }
            write_json(mdir / "worker_result.json", wr)
            return res
        res = await orig(req)
        if tid.endswith(("_s3_abba", "_s3_narrow_sweep")):
            s3_d = Path(req["case_dir"]) / "rounds/r1/attempt_1/s3_bundle"
            av = read_json(s3_d / "abba_verdict.json")
            for tr in av["trials"]:
                rdir = s3_d / tr["client_raw_dir"]
                ep = rdir / "profile_export_aiperf.json"
                d = read_json(ep)
                c = int(tr["concurrency"])
                tot = 172374.0 if c == 16 else (150000.0 if c == 12 else 190000.0)
                diluted_tot_tps = tot / (180.0 + 30.0)
                d["output_token_throughput"] = {
                    "unit": "tokens/sec",
                    "avg": diluted_tot_tps,
                    "p50": diluted_tot_tps,
                }
                d["total_output_tokens"] = {"unit": "tokens", "avg": tot}
                d["benchmark_duration"] = {"unit": "sec", "avg": 180.0}
                d["was_cancelled"] = True
                d["cancelled_request_count"] = 2
                d["input_config"]["phases"][0].update(
                    {
                        "duration": 180.0,
                        "grace_period": 30.0,
                        "burst_phase_starts": True,
                        "prefill_concurrency": min(8, c),
                    }
                )
                d["run_info"]["cli_command"] = d["run_info"]["cli_command"].replace(
                    "--benchmark-duration 120",
                    "--benchmark-duration 180 --benchmark-grace-period 30 --burst-phase-starts",
                )
                write_json(ep, d)
                lp = rdir / "logs/aiperf.log"
                lp.write_text(
                    lp.read_text("utf-8")
                    .replace("target: 120.0s", "target: 180.0s")
                    .replace("18:26:27.877", "18:27:27.877")
                    .replace("18:26:28.877", "18:27:57.877")
                    .replace(
                        "(profiling) complete |",
                        "(profiling) complete | grace_period_timeout=True |",
                    ),
                    encoding="utf-8",
                )
                tr["raw_sha256"] = sha256_file(ep)
            write_json(s3_d / "abba_verdict.json", av)
        return res

    h = FakeClusterHarness(tmp_path / f"norm_{pred_tps}", case_id="case_norm", node_ids=_NODES)
    seed_p = h.build_seed_spec_file(duration_s=900)
    seed_doc = read_json(seed_p)
    seed_doc["benchmark"]["formal_window_spec"]["workload"] = {
        "scenario": seed_doc["benchmark"]["scenario"],
        "phases": [
            {
                "name": "profiling",
                "kind": "profiling",
                "type": "concurrency",
                "duration": 900.0,
                "grace_period": 180.0,
            }
        ],
    }
    seed_doc["acceptance_policy"]["sizing_abba_error_tolerance_pct"] = 12.0
    write_json(seed_p, seed_doc)
    h.sizing_plans = [
        {
            "c_star": 16,
            "predicted_tok_s_per_unit": pred_tps,
            "abba_b_trials": [49.8767],
            "narrow_sweep_grid": [12, 16, 20],
            "sweep_points": [
                {"concurrency": 12, "tok_s_per_unit": 40.0},
                {"concurrency": 20, "tok_s_per_unit": 55.0},
            ],
        },
        {"c_star": 16, "predicted_tok_s_per_unit": 50.0, "abba_b_trials": [50.0]},
    ]
    daemon.run_s0_freeze(h.case_dir, seed_p, h.seal_root)
    base_hooks = h.make_daemon_hooks()
    orig_formal = base_hooks.formal_exec_fn
    orig_runner = base_hooks.backend_runner

    def _formal_900(**kw: Any) -> Any:
        out = orig_formal(**kw)
        ep = kw["run_dir"] / "client_raw/profile_export_aiperf.json"
        if ep.is_file():
            d = read_json(ep)
            d["input_config"]["phases"][0].update({"duration": 900.0, "grace_period": 180.0})
            write_json(ep, d)
            if isinstance(out, tuple) and len(out) == 3:
                lop = (read_json(kw["bundle_dir"] / "handoff_manifest.json") or {}).get(
                    "locked_operating_point"
                )
                refreshed = daemon.V.verify_formal_measurement_only(
                    kw["run_dir"],
                    kw["spec"],
                    expected_run_id=kw.get("run_id"),
                    selection=kw.get("selection"),
                    locked_point=lop,
                )
                return out[0], out[1], refreshed
        return out

    async def _runner(req: dict[str, Any]) -> Any:
        return await _wrap(req, orig_runner)

    base_hooks.formal_exec_fn = _formal_900
    base_hooks.backend_runner = _runner

    # Run S1 -> R1 S2 -> R1 S3 -> R1 S4 -> R2 S2!
    out = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=base_hooks, max_steps=5)
    )
    ledger = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    assert [r["entry_type"] for r in ledger] == ["Y0_BASELINE", "S4_FORMAL_PASS"], out
    av_final = read_json(h.case_dir / "rounds/r1/attempt_1/s3_bundle/abba_verdict.json")
    assert av_final["observed_at_c_star_tok_s_per_unit"] == pytest.approx(49.8767, rel=1e-3)
    assert av_final["sweep_triggered"] is (pred_tps == 70.0)
    # Both sizing_s3 and next-round sizing_online prompts include the verified S2 slice report (#14 review)!
    s3_sz_prompt = (h.case_dir / "dispatches/r1_a1_sizing_s3_prompt.md").read_text("utf-8")
    r2_sz_prompt = (h.case_dir / "dispatches/r2_a1_sizing_online_prompt.md").read_text("utf-8")
    assert "r1_a1_t01/worker_result.json" in s3_sz_prompt
    assert "r1_a1_t01/worker_result.json" in r2_sz_prompt
    model_r2 = read_json(h.case_dir / "sizing_model_state.json")
    assert model_r2["calibration_residuals"][0][
        "observed_at_c_star_tok_s_per_unit"
    ] == pytest.approx(49.8767, rel=1e-3)

    # Y0<->S4 strict workload parity (#15 item 3): Y0=4, S3=8 -> S4=8 MUST fail, S4=4 MUST pass!
    ls_chk = read_json(h.case_dir / "loop_state.json")
    ls_chk["baseline_workload"]["phases"][0]["prefill_concurrency"] = 4
    sp_chk = read_json(h.case_dir / "case_spec.json")
    sp_chk["benchmark"]["formal_window_spec"]["workload"]["phases"][0]["prefill_concurrency"] = 4
    s4_ep = h.case_dir / "rounds/r1/attempt_1/s4_run/client_raw/profile_export_aiperf.json"
    (s4_ep.parent.parent / "audit_receipt.json").unlink(missing_ok=True)
    s4_doc = read_json(s4_ep)
    s4_doc["input_config"]["phases"][0]["prefill_concurrency"] = 8
    write_json(s4_ep, s4_doc)
    assert not daemon.V.verify_bundle(
        s4_ep.parent.parent, sp_chk, ls_chk, mode="formal_e2e", case_dir=h.case_dir
    ).passed
    s4_doc["input_config"]["phases"][0]["prefill_concurrency"] = 4
    write_json(s4_ep, s4_doc)
    assert daemon.V.verify_bundle(
        s4_ep.parent.parent, sp_chk, ls_chk, mode="formal_e2e", case_dir=h.case_dir
    ).passed
