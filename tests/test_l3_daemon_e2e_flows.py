"""Layer 3 End-to-End Daemon Flow Tests (TC-25 through TC-38).

All tests drive real `rsi.daemon`, `rsi.verifier`, `rsi.wave_scheduler`,
`rsi.agent_runner`, `rsi.state_store`, `rsi.board.server`, and `rsi.__main__`
purely locally inside `FakeClusterHarness` (zero cluster / SSH / network access).
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from rsi import __main__ as rsi_cli
from rsi import agent_runner, daemon, hardware, hooks_guard, state_store, verifier, wave_scheduler
from rsi.board.server import compute_board_state
from rsi.contracts import (
    COUNTER_EVIDENCE_ROLES,
    G03_CASE_STOPPED_BY_USER,
    G12_POSTRUN_DEVICE_NOT_IDLE,
    G13_ACTIVATION_PROOF_UNMET,
    G15_FORMAL_CONTRACT_VIOLATION,
    G16_AUDITOR_REJECTED,
    GATE_EXIT_CODES,
    INTENT_BRINGUP,
    ROLE_ARCHITECT,
    ROLE_AUDITOR,
    ROLE_E2E,
    ROLE_IO_SCRIBE,
    ROLE_PROFILER,
    ROLE_SIZING,
    ROLE_WORKER,
    S2_MODE_DEBUG_FIX,
    S2_MODE_DEV_OPT,
    S2_OPTIMIZE,
    S3_INTEGRATE,
    S4_FORMAL,
    TIER_MEDIUM,
    Y0_NOT_RUNNABLE,
    Y0_READY,
    GateError,
)
from tests.fake_cluster_harness import (
    FakeClusterHarness,
    read_json,
    read_jsonl,
    sha256_file,
    write_accuracy_jsonl,
    write_aiperf_export,
    write_json,
)


class _SimulatedInterrupt(BaseException):
    """In-process interruption sentinel bypassing `except Exception` without touching OS processes."""


def _expected_gold_accuracy(case_dir: Path, jsonl_path: Path) -> float:
    """Recompute exact accuracy from `accuracy_subset_lock.json` gold labels vs a JSONL file."""
    lock = read_json(case_dir / "accuracy_subset_lock.json")
    gold = {str(k): str(v) for k, v in lock["gold_labels"].items()}
    rows = read_jsonl(jsonl_path)
    assert rows, f"Expected non-empty accuracy JSONL at {jsonl_path}"
    hits = sum(1 for row in rows if str(row["predicted_answer"]) == gold[str(row["question_id"])])
    return hits / len(rows)


def _required_input_paths(envelope_path: Path | None) -> set[Path]:
    """Parse exact backticked paths from the `### Required Input Files` section of a dispatch."""
    assert envelope_path is not None and envelope_path.is_file()
    txt = envelope_path.read_text(encoding="utf-8")
    block = txt.split("### Required Input Files\n", 1)[1].split(
        "\n### What to Deliver & Exact Output Paths", 1
    )[0]
    return {Path(p).resolve() for p in re.findall(r"`(/[^`\n]+)`", block)}


def _tree_sha256(root: Path) -> dict[str, str]:
    """Snapshot relative path -> SHA-256 for every file under `root`."""
    hashes = {
        str(p.relative_to(root)): sha256_file(p) for p in sorted(root.rglob("*")) if p.is_file()
    }
    assert hashes, f"Expected non-empty file tree under {root}"
    return hashes


def _restart_s4_daemon(harness: FakeClusterHarness, hooks: Any) -> None:
    """Restart daemon after an S4 interruption: reconcile first, then settle S4 if still in S4."""
    asyncio.run(
        daemon.run_case_daemon(
            harness.case_dir,
            harness.repo_root,
            harness.seal_root,
            hooks=hooks,
            max_steps=0,
        )
    )
    if read_json(harness.case_dir / "loop_state.json")["stage"] == S4_FORMAL:
        asyncio.run(
            daemon.run_case_daemon(
                harness.case_dir,
                harness.repo_root,
                harness.seal_root,
                hooks=hooks,
                max_steps=1,
            )
        )


def _wrap_y0_non_unit_accuracy(
    harness: FakeClusterHarness, hooks: Any, *, correct_ratio: float
) -> None:
    """Rewrite `accuracy/frozen_base.jsonl` via `write_accuracy_jsonl` with non-1.0 accuracy."""
    orig_runner = hooks.backend_runner

    async def _runner(request: dict[str, Any]) -> Any:
        res = await orig_runner(request)
        if request.get("task_id") in {"s1_e2e_y0", "s1_e2e_boot_fix"} and res.status == "COMPLETED":
            lock_p = harness.case_dir / "accuracy_subset_lock.json"
            fb_p = harness.case_dir / "accuracy" / "frozen_base.jsonl"
            if lock_p.is_file() and fb_p.is_file():
                subset_lock = read_json(lock_p)
                write_accuracy_jsonl(
                    fb_p,
                    subset_lock,
                    subset_ids=subset_lock["full_subset_ids"],
                    correct_ratio=correct_ratio,
                )
        return res

    hooks.backend_runner = _runner


def _init_harness_case(
    tmp_path: Path,
    case_id: str,
    **harness_kwargs: Any,
) -> tuple[FakeClusterHarness, dict[str, Any], dict[str, Any], Any]:
    """Create a sandboxed FakeClusterHarness, run S0_CONTRACT freeze, and return hooks."""
    harness = FakeClusterHarness(tmp_path, case_id=case_id, **harness_kwargs)
    seed_spec_path = harness.build_seed_spec_file()
    init_res = daemon.run_s0_freeze(harness.case_dir, seed_spec_path, harness.seal_root)
    hooks = harness.make_daemon_hooks()
    return harness, init_res["case_spec"], init_res["loop_state"], hooks


def _hardware_case(tmp_path: Path):
    h = FakeClusterHarness(tmp_path, node_ids=("n1", "n2"))
    seed = h.build_seed_spec_file()
    spec = read_json(seed)
    tag = "previous_probe"
    outputs = [tmp_path / f"cmd_{n}_{tag}.stdout.log" for n in h.node_ids]
    for path in outputs:
        path.write_text("bandwidth_gb_s=42")
    receipt = write_json(
        tmp_path / "exec_receipt.json",
        {
            "run_tag": tag,
            "nodes": h.node_ids,
            "exit_code": 0,
            "timed_out": False,
            "interrupted": False,
            "logs_pulled": True,
            "all_devices_clean": True,
            "cleanup_succeeded": True,
            "probe_succeeded": True,
            "run_active": False,
            "healthy": True,
            "pulled_files": [str(p) for p in outputs],
        },
    )
    evidence = {p.name: sha256_file(p) for p in [receipt, *outputs]}
    link = {
        "nodes": h.node_ids,
        "scope": "network",
        "status": "PASS",
        "source_tag": "[MEASURED]",
        "values": {"bandwidth_gb_s": 42},
        "evidence": evidence,
    }
    local = link | {
        "nodes": ["n1"],
        "scope": "node",
        "evidence": {k: v for k, v in evidence.items() if k != outputs[1].name},
    }
    identity = {
        "device_model": "unit",
        "device_memory_mib": 100,
        "cpu_model": "host",
        "driver_version": "1",
        "topology": {"devices": [1, 2]},
    }
    now = datetime.now(UTC)
    archive = {
        "schema_version": "rsi.hardware_recon.v1",
        "run_tag": tag,
        "hardware_pool": spec["target"]["hardware_pool"],
        "devices_per_node": h.devices_per_node,
        "collected_at": (now - timedelta(days=1)).isoformat(),
        "valid_until": (now + timedelta(days=1)).isoformat(),
        "identity": dict.fromkeys(h.node_ids, identity),
        "network": {"rdma_devices": None, "exclude_rdma_devices": None},
        "measurements": {
            "memory": local,
            "link": link,
            "subtest": link | {"status": "TIMED_OUT"},
            "missing_peer": link | {"evidence": local["evidence"]},
        },
    }
    return h, seed, write_json(tmp_path / hardware.FILE, archive)


def test_s0_hardware_reuse_is_per_measurement_and_profiler_still_runs(tmp_path: Path) -> None:
    h, seed, source = _hardware_case(tmp_path)
    spec, archive = read_json(seed), read_json(source)
    init = daemon.run_s0_freeze(h.case_dir, seed, h.seal_root, hardware_recon=source)
    assert init["hardware_candidates"] == ["link", "memory"]
    assert hardware.FILE in init["seal"]["files_sha256"]
    frozen = h.case_dir / hardware.FILE
    snapshot = read_json(frozen)
    assert snapshot["reprobe"] == ["missing_peer", "subtest"]
    alias = tmp_path / "archive"
    alias.symlink_to(source.parent, target_is_directory=True)
    assert hardware.snapshot(alias / source.name, spec) == snapshot
    # A later archive change affects new imports only. Bad links do not discard local evidence.
    changed = spec | {"cluster": {"exclude_rdma_devices": {"n1": ["port"]}}}
    assert list(hardware.snapshot(source, changed)["measurements"]) == ["memory"]
    (tmp_path / f"cmd_n2_{archive['run_tag']}.stdout.log").write_text("corrupt")
    assert list(hardware.snapshot(source, spec)["measurements"]) == ["memory"]
    write_json(source, archive | {"valid_until": datetime.now(UTC).isoformat()})
    assert hardware.snapshot(source, spec) is None

    hooks = h.make_daemon_hooks()
    run = hooks.backend_runner

    async def dispatch(req):
        res = await run(req)
        if req["task_id"] == "s1_profiler":
            assert frozen in _required_input_paths(req["envelope_path"])
            recon = h.cluster_recon()
            for node in recon["nodes"]:
                node.update(snapshot["identity"][node["node_id"]])
            recon["reused_hardware"] = snapshot["measurements"]
            recon["missing_or_unmeasured_items"] = [
                {"item": name, "reason": "No matching peer"} for name in snapshot["reprobe"]
            ]
            write_json(h.case_dir / "cluster_model_recon.json", recon)
        else:
            assert frozen not in _required_input_paths(req["envelope_path"])
        return res

    hooks.backend_runner = dispatch
    status = asyncio.run(
        daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    )
    assert status.final_stage == S2_OPTIMIZE
    assert sum(i.task_id == "s1_profiler" for i in h.invocations) == 1
    assert not state_store.load_node_leases(h.case_dir)
    recon = read_json(h.case_dir / "cluster_model_recon.json")
    recon["nodes"][1]["topology"]["devices"][0] = True
    assert [m.split(":")[0] for m in hardware.invalid_reuse(recon, snapshot)] == ["link"]
    recon["reused_hardware"]["memory"]["values"]["bandwidth_gb_s"] += 1
    assert len(hardware.invalid_reuse(recon, snapshot)) == 2


def test_hardware_reprobe_keeps_its_own_receipt_and_time(tmp_path: Path) -> None:
    _, seed, source = _hardware_case(tmp_path)
    doc = read_json(source)
    finished = datetime.now(UTC).isoformat()
    tag = "second_probe"
    log = tmp_path / "second" / f"cmd_n1_{tag}.stdout.log"
    log.parent.mkdir()
    log.write_text("bandwidth_gb_s=48")
    receipt = write_json(
        log.parent / "exec_receipt.json",
        read_json(tmp_path / "exec_receipt.json")
        | {"run_tag": tag, "finished_at": finished, "nodes": ["n1"], "pulled_files": [str(log)]},
    )
    measured = doc["measurements"]["memory"] | {
        "run_tag": tag,
        "collected_at": finished,
        "values": {"bandwidth_gb_s": 48},
        "evidence": {p.relative_to(tmp_path).as_posix(): sha256_file(p) for p in (log, receipt)},
    }
    doc["measurements"].update(
        memory=measured,
        wrong_time=measured | {"collected_at": doc["collected_at"]},
        wrong_run=measured | {"run_tag": doc["run_tag"]},
    )
    snap = hardware.snapshot(write_json(source, doc), read_json(seed))
    assert set(snap["measurements"]) == {"link", "memory"}
    assert snap["measurements"]["memory"] == measured
    assert snap["measurements"]["link"]["run_tag"] == doc["run_tag"]
    assert snap["valid_until"] == doc["valid_until"]


def test_hardware_excludes_conflicting_identity_and_missing_values(tmp_path: Path) -> None:
    h, seed, source = _hardware_case(tmp_path)
    doc = read_json(source)
    doc["identity"]["n2"]["devices_per_node"] = h.devices_per_node // 2
    rows = doc["measurements"]
    rows["absent"] = rows["memory"] | {"values": {"latency_us": None}}
    rows["zero"] = rows["memory"] | {"values": {"errors": 0}}
    snap = hardware.snapshot(write_json(source, doc), read_json(seed))
    assert set(snap["measurements"]) == {"memory", "zero"}


def test_s0_no_reinitialization_over_frozen_case(tmp_path: Path) -> None:
    h, seed, source = _hardware_case(tmp_path)
    init = daemon.run_s0_freeze(h.case_dir, seed, h.seal_root, hardware_recon=source)
    write_json(seed, read_json(seed) | {"cluster": {"exclude_rdma_devices": {"n1": ["port"]}}})
    with pytest.raises(GateError, match="already initialized"):
        daemon.run_s0_freeze(h.case_dir, seed, h.seal_root)
    inst = init["case_spec"]["case_instance_id"]
    assert state_store.verify_hmac_seal(h.case_dir, h.seal_root, inst) == init["seal"]


def test_s1_dropped_calibration_needs_an_explicit_disposition(tmp_path: Path) -> None:
    h, seed, source = _hardware_case(tmp_path)
    daemon.run_s0_freeze(h.case_dir, seed, h.seal_root, hardware_recon=source)
    snap = read_json(h.case_dir / hardware.FILE)
    hooks = h.make_daemon_hooks()
    orig = hooks.backend_runner
    path = h.case_dir / "cluster_model_recon.json"
    attempts = []

    async def dispatch(req):
        if req["task_id"] == "s1_architect":
            assert attempts == [0, 1]
            assert "link" in {row["item"] for row in read_json(path)["missing_or_unmeasured_items"]}
        res = await orig(req)
        if req["task_id"] == "s1_profiler":
            attempts.append(req["followup_attempt"])
            report = read_json(path)
            for node in report["nodes"]:
                node.update(snap["identity"][node["node_id"]])
            report["reused_hardware"] = {"memory": snap["measurements"]["memory"]}
            missing = list(snap["reprobe"])
            if req["followup_attempt"]:
                assert req["resume_id"] is None and "link" in req["followup_prompt"]
                missing.append("link")
            report["missing_or_unmeasured_items"] = [
                {"item": k, "reason": "Placement cannot be reproduced"} for k in missing
            ]
            write_json(path, report)
        return res

    hooks.backend_runner = dispatch
    step = daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1)
    assert asyncio.run(step).final_stage == S2_OPTIMIZE
    assert len(h.s4_formal_runs) == 1 and not state_store.load_node_leases(h.case_dir)


@pytest.mark.parametrize("first", ["expired", "omitted", "accepted", "legacy"])
def test_s1_reentry_uses_only_accepted_recon(tmp_path: Path, monkeypatch, first: str) -> None:
    h, seed, source = _hardware_case(tmp_path)
    daemon.run_s0_freeze(h.case_dir, seed, h.seal_root, hardware_recon=source)
    frozen = h.case_dir / hardware.FILE
    snap = read_json(frozen)
    hooks = h.make_daemon_hooks()
    run = hooks.backend_runner
    reports = []
    second = False

    async def dispatch(req):
        tid = req["task_id"]
        path = h.case_dir / "cluster_model_recon.json"
        if tid == "s1_architect":
            reports.append(read_json(path))
            if not second:
                raise RuntimeError("interrupt architecture")
        if tid == "s1_profiler":
            assert can_write(path)
        res = await run(req)
        if tid == "s1_profiler":
            assert (frozen in _required_input_paths(req["envelope_path"])) == (first != "expired")
            doc = read_json(path)
            for node in doc["nodes"]:
                node.update(snap["identity"][node["node_id"]])
            reuse = not second or first == "legacy"
            if first != "omitted" or second:
                doc["reused_hardware"] = snap["measurements"] if reuse else {}
            if first != "expired":
                unmeasured = [*snap["reprobe"], *([] if reuse else snap["measurements"])]
                doc["missing_or_unmeasured_items"] = [
                    {"item": name, "reason": "Placement differs"} for name in unmeasured
                ]
            write_json(path, doc)
        return res

    def can_write(path):
        event = {
            "case_dir": h.case_dir,
            "repo_root": h.repo_root,
            "seal_root": h.seal_root,
            "role": ROLE_PROFILER,
            "task_id": "s1_profiler",
            "tool_name": "write",
            "tool_args": {"file_path": str(path)},
        }
        return hooks_guard.check_pre_tool_use(event).allowed

    def advance():
        run_case = daemon.run_case_daemon(
            h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=1
        )
        return asyncio.run(run_case).final_stage

    hooks.backend_runner = dispatch
    if first == "expired":
        monkeypatch.setattr(hardware, "current", lambda _: False)
    accepted = first in ("accepted", "legacy")
    with pytest.raises(RuntimeError, match="interrupt architecture" if accepted else "hardware"):
        advance()
    assert len(reports) == int(accepted)
    path = h.case_dir / "cluster_model_recon.json"
    if first == "legacy":
        # Pre-handoff versions accepted and sealed reports without the model fields.
        old = read_json(path)
        del old["model_recon"]
        write_json(path, old)
        instance = read_json(h.case_dir / "loop_state.json")["case_instance_id"]
        state_store.seal_case(h.case_dir, h.seal_root, instance)
        original = sha256_file(path)
        assert not can_write(path)
    if first == "accepted":
        monkeypatch.setattr(hardware, "current", lambda _: False)
    second = True
    assert advance() == S2_OPTIMIZE
    if first == "legacy":
        seal = state_store.verify_hmac_seal(h.case_dir, h.seal_root, instance)
        (archived,) = [h.case_dir / k for k, sha in seal["files_sha256"].items() if sha == original]
        assert read_json(archived) == old and archived != path
        assert not can_write(archived) and not can_write(path)
        assert "model_recon" in reports[-1]
    assert reports[-1]["reused_hardware"] == (snap["measurements"] if accepted else {})
    calls = [inv.task_id for inv in h.invocations]
    # A rejected report exhausts one bounded dispatch; reentry starts fresh.
    assert calls.count("s1_profiler") == (
        {"accepted": 1, "legacy": 2}.get(first, 2 + hooks.max_followups)
    )
    assert calls.count("s1_e2e_y0") == calls.count("s1_sizing") == 1
    assert len(h.s4_formal_runs) == len(read_jsonl(h.case_dir / "e2e_ledger.jsonl")) == 1
    assert not state_store.load_node_leases(h.case_dir)


# ---------------------------------------------------------------------------
# TC-25: S1 Y0 6-Step Formal Baseline via e2e
# ---------------------------------------------------------------------------
def test_l3_s1_y0_six_step_by_e2e(tmp_path: Path) -> None:
    """TC-25: S1_PREPARE produces y0_bundle + 6-step y0_run, appends ledger, advances to S2."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc25")
    harness.y0_throughput = 112.5
    _wrap_y0_non_unit_accuracy(harness, hooks, correct_ratio=0.85)

    y0_entry_snapshots: list[dict[str, Any]] = []
    orig_formal_exec = hooks.formal_exec_fn
    assert orig_formal_exec is not None

    def _inspect_y0_entry(**kw: Any) -> Any:
        if Path(kw["run_dir"]).name == "y0_run":
            leases_p = harness.case_dir / "node_leases.json"
            y0_entry_snapshots.append(
                {
                    "nodes": list(kw["nodes"]),
                    "run_id": str(kw["run_id"]),
                    "run_tag": str(kw["run_tag"]),
                    "env": dict(kw["env"]),
                    "leases": read_json(leases_p) if leases_p.is_file() else {},
                }
            )
        return orig_formal_exec(**kw)

    hooks.formal_exec_fn = _inspect_y0_entry

    outcome = asyncio.run(
        daemon.run_s1_prepare(
            harness.case_dir,
            spec,
            loop_state,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    assert outcome.y0_status == Y0_READY
    assert outcome.y0_record_path.exists()
    assert outcome.frozen_base_path is not None and outcome.frozen_base_path.exists()

    # Normal Y0 formal_exec_fn entry: RSI_TASK_ID matches each leased node's task_id;
    # RSI_RUN_ID is the formal run_id, separated from task_id and equal to lease run_tag.
    assert len(y0_entry_snapshots) == 1
    snap = y0_entry_snapshots[0]
    assert snap["nodes"], "Expected non-empty node list for normal Y0 formal execution"
    entry_env = snap["env"]
    entry_leases = snap["leases"]
    assert entry_env["RSI_RUN_ID"] == snap["run_id"]
    for node_id in snap["nodes"]:
        lease = entry_leases.get(node_id)
        assert isinstance(lease, dict) and lease.get("status") == "LEASED", (
            f"Missing active node lease for {node_id}: {entry_leases}"
        )
        assert entry_env["RSI_TASK_ID"] == lease["task_id"]
        assert entry_env["RSI_RUN_ID"] == lease["run_tag"]
    assert entry_env["RSI_TASK_ID"] != entry_env["RSI_RUN_ID"]

    # y0_bundle artifacts + SHA-256 verification
    y0_bundle = harness.case_dir / "y0_bundle"
    for fname in ("handoff_manifest.json", "engine_launch.sh", "client_bench.sh"):
        assert (y0_bundle / fname).is_file(), f"Missing y0_bundle/{fname}"
    hm = read_json(y0_bundle / "handoff_manifest.json")
    assert hm["sha256_checksums"]["engine_launch.sh"] == sha256_file(y0_bundle / "engine_launch.sh")
    assert hm["sha256_checksums"]["client_bench.sh"] == sha256_file(y0_bundle / "client_bench.sh")

    # 6-step y0_run artifacts
    y0_run = harness.case_dir / "y0_run"
    for rel in (
        "pre_score_cache_zero.json",
        "meta_and_git.json",
        "run_invocation.json",
        "y0_record.json",
        "client_raw/profile_export_aiperf.json",
        "engine_logs/engine.log",
    ):
        assert (y0_run / rel).is_file(), f"Missing 6-step y0_run/{rel}"

    inv = read_json(y0_run / "run_invocation.json")
    assert inv["env"]["RSI_DISABLE_CLIENT_WARMUP"] == "1"

    # Honest baseline ledger entry with actual gold-label accuracy (not hardcoded 1.0)
    expected_acc = _expected_gold_accuracy(harness.case_dir, outcome.frozen_base_path)
    assert expected_acc == pytest.approx(0.85, abs=1e-6)
    ledger = read_jsonl(harness.case_dir / "e2e_ledger.jsonl")
    assert len(ledger) == 1
    assert ledger[0]["entry_type"] == "Y0_BASELINE"
    assert ledger[0]["round"] == 0
    assert ledger[0]["attempt"] == 1
    assert ledger[0]["accuracy_score"] == pytest.approx(expected_acc, abs=1e-6)
    assert ledger[0]["audit_verdict"] == "Y0_EXEMPT"
    assert ledger[0]["tok_s_per_unit"] == pytest.approx(112.5, rel=1e-4)
    assert ledger[0]["sla_satisfied"] is True

    # State machine advanced cleanly to S2_OPTIMIZE with valid external HMAC seal
    ls = read_json(harness.case_dir / "loop_state.json")
    assert ls["stage"] == S2_OPTIMIZE
    assert ls["s2_mode"] == S2_MODE_DEV_OPT
    assert ls["current_round"] == 1
    assert ls["y0_status"] == Y0_READY
    assert ls["best_champion"]["tok_s_per_unit"] == pytest.approx(112.5, rel=1e-4)
    assert ls["working_trunk"]["tok_s_per_unit"] == pytest.approx(112.5, rel=1e-4)

    state_store.verify_hmac_seal(harness.case_dir, harness.seal_root, ls["case_instance_id"])
    assert all(node.is_clean() for node in harness.nodes.values())
    assert len(harness.pulled_logs_before_cleanup) >= 1

    # S1 three-way deliveries exist with strict ownership and NO fitted sizing model in S1
    assert (harness.case_dir / "cluster_model_recon.json").is_file()
    assert (harness.case_dir / "workload_replay.json").is_file()
    assert (harness.case_dir / "s1_architecture.md").is_file()
    assert not (harness.case_dir / "sizing_model_state.json").exists()


# ---------------------------------------------------------------------------
# TC-26: S1 Boot Crash Resolved via Equivalent boot_fix + Zero-Memory Auditor
# ---------------------------------------------------------------------------
def test_l3_s1_boot_crash_resolved_via_boot_fix(tmp_path: Path) -> None:
    """TC-26: Exception 1 boot crash triggers e2e boot_fix + zero-memory auditor -> Y0_READY."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc26")
    harness.boot_crash_mode = "boot_fix"
    harness.y0_throughput = 96.0

    outcome = asyncio.run(
        daemon.run_s1_prepare(
            harness.case_dir,
            spec,
            loop_state,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    assert outcome.y0_status == Y0_READY
    assert outcome.frozen_base_path is not None and outcome.frozen_base_path.exists()

    # Verify invocation chain: s1_e2e_y0 crashed -> s1_e2e_boot_fix resumed -> s1_auditor_boot_fix zero-memory
    task_ids = [rec.task_id for rec in harness.invocations]
    assert "s1_e2e_y0" in task_ids
    assert "s1_e2e_boot_fix" in task_ids
    assert "s1_auditor_boot_fix" in task_ids

    auditor_rec = next(r for r in harness.invocations if r.task_id == "s1_auditor_boot_fix")
    assert auditor_rec.role == ROLE_AUDITOR
    assert auditor_rec.resume_id is None  # Permanent zero memory

    # Audit receipt exists, PASS, bound to boot_fix commit
    hm = read_json(harness.case_dir / "y0_bundle" / "handoff_manifest.json")
    assert hm["boot_fix_applied"]["applied"] is True
    receipt = read_json(harness.case_dir / "y0_bundle" / "audit_receipt.json")
    assert receipt["verdict"] == "PASS"
    assert receipt["commit_c"].lower() == hm["commit_sha"].lower()

    # Frozen base locked, ledger recorded, advanced to S2_OPTIMIZE, no false stop
    assert (harness.case_dir / "accuracy" / "frozen_base.jsonl").is_file()
    ledger = read_jsonl(harness.case_dir / "e2e_ledger.jsonl")
    assert len(ledger) == 1
    assert ledger[0]["entry_type"] == "Y0_BASELINE"
    assert ledger[0]["audit_verdict"] == "PASS"

    ls = read_json(harness.case_dir / "loop_state.json")
    assert ls["stage"] == S2_OPTIMIZE
    assert ls["y0_status"] == Y0_READY
    assert not (harness.case_dir / "stop_state.json").exists()


# ---------------------------------------------------------------------------
# TC-27: Unimplemented Model (NOT_RUNNABLE) Defers frozen_base.jsonl to Bringup
# ---------------------------------------------------------------------------
def test_l3_s1_unimplemented_model_defers_base_to_bringup(tmp_path: Path) -> None:
    """TC-27: NOT_RUNNABLE skips frozen_base in S1; bringup passes G14 via gold labels and locks base on S4 PASS."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc27")
    harness.boot_crash_mode = "not_runnable"
    harness.round_intents = [INTENT_BRINGUP]
    harness.round_throughputs = [85.0]

    # Step 1: S1_PREPARE marks NOT_RUNNABLE without frozen_base.jsonl
    s1_out = asyncio.run(
        daemon.run_s1_prepare(
            harness.case_dir,
            spec,
            loop_state,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert s1_out.y0_status == Y0_NOT_RUNNABLE
    assert s1_out.frozen_base_path is None
    frozen_base = harness.case_dir / "accuracy" / "frozen_base.jsonl"
    assert not frozen_base.exists()
    assert (harness.case_dir / "accuracy_subset_lock.json").is_file()

    ls_after_s1 = read_json(harness.case_dir / "loop_state.json")
    assert ls_after_s1["y0_status"] == Y0_NOT_RUNNABLE
    assert "baseline_workload" not in ls_after_s1
    assert ls_after_s1["best_champion"] is None
    assert ls_after_s1["working_trunk"] is None

    # Step 2: S2_OPTIMIZE (architecture_bringup, pixelwise_exact=False) -> S3_INTEGRATE -> S4_FORMAL
    s2_out = asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            1,
            1,
            s2_mode=S2_MODE_DEV_OPT,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    wm = read_json(s2_out.wave_manifest_path)
    assert wm["round_intent"] == INTENT_BRINGUP
    assert wm["tasks"][0]["pixelwise_exact"] is False

    # Verify module_bench passes G14 via gold labels without frozen_base.jsonl
    task_dir = (
        harness.case_dir / "rounds" / "r1" / "attempt_1" / "module_runs" / wm["tasks"][0]["task_id"]
    )
    assert (task_dir / "accuracy_min.jsonl").is_file()
    mod_res = verifier.verify_bundle(
        task_dir,
        spec,
        read_json(harness.case_dir / "loop_state.json"),
        mode="module_bench",
        case_dir=harness.case_dir,
    )
    assert mod_res.passed is True
    assert mod_res.accuracy_ok is True

    # S3_INTEGRATE passes G14 via gold labels + zlib cap (zero circular deadlock!)
    # Without a runnable working_trunk baseline, S3 submits B-only real trials (abba_verified=False, passed=True)
    s3_out = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert s3_out.ok is True
    assert s3_out.s3_bundle_dir is not None
    assert not frozen_base.exists()  # Not locked until S4 auditor PASS
    abba_bringup = read_json(s3_out.s3_bundle_dir / "abba_verdict.json")
    assert abba_bringup["passed"] is True
    assert abba_bringup["abba_verified"] is False
    assert abba_bringup["trials"]
    assert all(tr["arm"] == "B" for tr in abba_bringup["trials"])

    # S4_FORMAL passes auditor -> formally locks cases/<case_id>/accuracy/frozen_base.jsonl
    s4_out = asyncio.run(
        daemon.run_formal_bench(
            harness.case_dir,
            1,
            1,
            s3_out.s3_bundle_dir,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert s4_out.audit_verdict == "PASS"
    assert s4_out.frozen_base_newly_locked is True
    assert s4_out.best_champion_updated is True
    assert frozen_base.is_file()
    assert frozen_base.read_bytes() == (s3_out.s3_bundle_dir / "full_accuracy.jsonl").read_bytes()

    ls_final = read_json(harness.case_dir / "loop_state.json")
    assert ls_final["y0_status"] == Y0_READY
    assert ls_final["best_champion"]["tok_s_per_unit"] == pytest.approx(85.0, rel=1e-4)
    assert ls_final["baseline_workload"]["streaming"] is True
    # Historical bringup still uses gold, not its own subsequently promoted reference.
    replay = verifier.verify_bundle(
        s3_out.s3_bundle_dir, spec, ls_final, mode="s3_gate", case_dir=harness.case_dir
    )
    assert replay.passed, replay.violations
    assert (
        verifier.verify_accuracy_gates(
            task_dir, spec, ls_final, mode="module_bench", case_dir=harness.case_dir
        ).eval_mode
        == "gold_labels_not_runnable"
    )
    assert ls_final["working_trunk"]["tok_s_per_unit"] == pytest.approx(85.0, rel=1e-4)


# ---------------------------------------------------------------------------
# TC-28: Cross-Generation Dual-Pointer Evolution (150 -> 80 -> 115 -> 205)
# ---------------------------------------------------------------------------
def test_l3_cross_generation_dual_pointer_evolution(tmp_path: Path) -> None:
    """TC-28: All compliant rounds (80, 115, 205) enter ledger; architect picks working_trunk freely; best_champion stays 150 until 205."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc28")
    harness.y0_throughput = 150.0
    harness.round_throughputs = [80.0, 115.0, 205.0]
    harness.sizing_plans = [
        {
            "c_star": 16,
            "predicted_tok_s_per_unit": 80.0,
            "abba_observed_tps": 80.0,
            "abba_sla_met": True,
        },
        {
            "c_star": 16,
            "predicted_tok_s_per_unit": 115.0,
            "abba_observed_tps": 115.0,
            "abba_sla_met": True,
        },
        {
            "c_star": 24,
            "predicted_tok_s_per_unit": 205.0,
            "abba_observed_tps": 205.0,
            "abba_sla_met": True,
        },
    ]

    asyncio.run(
        daemon.run_s1_prepare(
            harness.case_dir,
            spec,
            loop_state,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert read_json(harness.case_dir / "loop_state.json")["best_champion"][
        "tok_s_per_unit"
    ] == pytest.approx(150.0)

    round_commits: list[str] = []
    expected_champions = [150.0, 150.0, 205.0]
    expected_trunks = [80.0, 115.0, 205.0]

    for r_idx, (exp_champ, exp_trunk) in enumerate(
        zip(expected_champions, expected_trunks), start=1
    ):
        # A completed run does not establish that the target architecture is ready.
        assert read_json(harness.case_dir / "loop_state.json")["round_intent"] is None
        s2_out = asyncio.run(
            daemon.run_s2_wave(
                harness.case_dir,
                r_idx,
                1,
                s2_mode=S2_MODE_DEV_OPT,
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        wm = read_json(s2_out.wave_manifest_path)
        assert read_json(harness.case_dir / "loop_state.json")["round_intent"] == wm["round_intent"]
        if r_idx >= 2:
            # Architect autonomously selected previous round's working_trunk (80 -> 115), NOT blocked by positive-gain gate!
            assert wm["base_trunk"]["pointer_type"] == "working_trunk"
            assert wm["base_trunk"]["commit_sha"] == round_commits[-1]

        s3_out = asyncio.run(
            daemon.run_s3_integrate_and_select(
                harness.case_dir,
                r_idx,
                1,
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        assert s3_out.ok is True
        assert s3_out.s3_bundle_dir is not None

        s4_out = asyncio.run(
            daemon.run_formal_bench(
                harness.case_dir,
                r_idx,
                1,
                s3_out.s3_bundle_dir,
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        assert s4_out.audit_verdict == "PASS"
        assert s4_out.best_champion_updated is (r_idx == 3)

        ls = read_json(harness.case_dir / "loop_state.json")
        assert ls["working_trunk"]["tok_s_per_unit"] == pytest.approx(exp_trunk, rel=1e-4)
        assert ls["best_champion"]["tok_s_per_unit"] == pytest.approx(exp_champ, rel=1e-4)
        round_commits.append(ls["working_trunk"]["commit"])

    # Verify ALL 4 runs (Y0=150, R1=80, R2=115, R3=205) are honestly recorded in e2e_ledger.jsonl
    ledger = read_jsonl(harness.case_dir / "e2e_ledger.jsonl")
    assert len(ledger) == 4
    assert [round(e["tok_s_per_unit"], 1) for e in ledger] == [150.0, 80.0, 115.0, 205.0]
    assert [e["is_new_champion"] for e in ledger] == [True, False, False, True]


# ---------------------------------------------------------------------------
# TC-29: Mismatched Concurrency Anti-Cheat Comparison
# ---------------------------------------------------------------------------
def test_l3_mismatched_concurrency_anti_cheat_comparison(tmp_path: Path) -> None:
    """TC-29: Compares A@C16=150 vs B@C24=140 (-6.7%); blocks fake B@C24 vs A@C24=125 (+12%) with G15."""
    baseline_a = {"points": {"C16": 150.0, "C24": 125.0}}
    candidate_b = {"points": {"C24": 140.0, "C16": 110.0}}

    # Honest comparison at EACH version's own SLA-compliant optimal point
    cmp_res = daemon.reconcile_champion_comparison(baseline_a, candidate_b)
    assert cmp_res["baseline_optimal_concurrency"] == 16
    assert cmp_res["baseline_tok_s_per_unit"] == pytest.approx(150.0)
    assert cmp_res["candidate_optimal_concurrency"] == 24
    assert cmp_res["candidate_tok_s_per_unit"] == pytest.approx(140.0)
    assert cmp_res["delta_pct"] == pytest.approx(-6.6667, abs=0.01)
    assert cmp_res["candidate_beats_baseline"] is False
    assert cmp_res["comparison_mode"] == "each_at_own_optimal_point"

    # Attempted anti-cheat: comparing B@C24=140 against suboptimal A@C24=125 (+12%) -> G15!
    with pytest.raises(GateError) as exc_c:
        daemon.reconcile_champion_comparison(
            baseline_a,
            candidate_b,
            claimed_baseline_concurrency=24,
        )
    assert exc_c.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    with pytest.raises(GateError) as exc_score:
        daemon.reconcile_champion_comparison(
            baseline_a,
            candidate_b,
            claimed_baseline_tok_s_per_unit=125.0,
        )
    assert exc_score.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # Also verify verifier.verify_formal_contract blocks mismatched baseline comparison with G15
    _harness, spec, _, _ = _init_harness_case(tmp_path, "case_tc29")
    raw_dir = tmp_path / "tc29_raw"
    write_aiperf_export(raw_dir, tok_s_per_unit=140.0, physical_device_count=32, concurrency=24)
    exp = verifier.recompute_from_export_dir(raw_dir, physical_device_count=32)
    formal_res = verifier.verify_formal_contract(
        exp,
        {
            "ok": True,
            "zero_verified": True,
            "pre_score_max_cached_tokens": 0,
            "all_instances_idle": True,
        },
        spec,
        baseline_comparison={
            "baseline_optimal_concurrency": 16,
            "baseline_optimal_tok_s_per_unit": 150.0,
            "baseline_compared_concurrency": 24,
            "baseline_compared_tok_s_per_unit": 125.0,
            "candidate_concurrency": 24,
            "candidate_tok_s_per_unit": 140.0,
        },
    )
    assert formal_res.passed is False
    assert formal_res.gate_code == G15_FORMAL_CONTRACT_VIOLATION


# ---------------------------------------------------------------------------
# TC-30: S3 Sizing C* Direct Adoption via ABBA (Zero Extra Higher-C Probing)
# ---------------------------------------------------------------------------
def test_l3_s3_sizing_abba_direct_adoption(tmp_path: Path) -> None:
    """TC-30: When sizing C*=16 passes real ABBA exports and meets SLA, adopt C16 directly with zero Sweep."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc30")
    harness.sizing_plans = [
        {
            "c_star": 16,
            "predicted_tok_s_per_unit": 150.0,
            "abba_observed_tps": 151.5,
            "abba_export_kwargs": {"ttft_ms": 320.0, "itl_ms": 12.0, "tpot_ms": 12.0},
            "narrow_sweep_grid": [8, 12, 16, 20, 24],
        }
    ]

    asyncio.run(
        daemon.run_s1_prepare(
            harness.case_dir,
            spec,
            loop_state,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            1,
            1,
            s2_mode=S2_MODE_DEV_OPT,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    # Verify real S1, Plan, and Review Architect dispatches share one session and list exact raw inputs
    # without depending on sizing_model_state.json (structural path/session assertions only).
    arch_s1 = next(r for r in harness.invocations if r.task_id == "s1_architect")
    arch_plan = next(r for r in harness.invocations if r.task_id == "r1_a1_architect_plan")
    arch_rev = next(r for r in harness.invocations if r.task_id == "r1_a1_architect_review")
    assert arch_s1.role == ROLE_ARCHITECT
    assert arch_plan.role == ROLE_ARCHITECT
    assert arch_rev.role == ROLE_ARCHITECT
    assert arch_s1.session_id
    assert arch_s1.resume_id is None
    assert arch_plan.resume_id == arch_s1.session_id
    assert arch_plan.session_id == arch_s1.session_id
    assert arch_rev.resume_id == arch_s1.session_id
    assert arch_rev.session_id == arch_s1.session_id
    assert (
        read_json(harness.case_dir / "loop_state.json")["active_agent_sessions"][
            "architect_session_id"
        ]
        == arch_s1.session_id
    )

    s1_req = _required_input_paths(arch_s1.envelope_path)
    plan_req = _required_input_paths(arch_plan.envelope_path)
    rev_req = _required_input_paths(arch_rev.envelope_path)
    r1_dir = harness.case_dir / "rounds" / "r1" / "attempt_1"
    worker_results = sorted(
        p.resolve() for p in (r1_dir / "module_runs").glob("*/worker_result.json") if p.is_file()
    )
    assert worker_results
    assert {
        (harness.case_dir / "case_spec.json").resolve(),
        (harness.case_dir / "cluster_model_recon.json").resolve(),
        (harness.case_dir / "workload_replay.json").resolve(),
    } == s1_req
    for req_set in (plan_req, rev_req):
        assert (
            s1_req
            | {
                harness.engine_repo.resolve(),
                (harness.case_dir / "y0_run/y0_record.json").resolve(),
            }
            <= req_set
        )
    assert {
        (harness.case_dir / "case_spec.json").resolve(),
        (harness.case_dir / "s1_architecture.md").resolve(),
        (harness.case_dir / "e2e_ledger.jsonl").resolve(),
    } <= plan_req
    assert {
        (harness.case_dir / "case_spec.json").resolve(),
        (harness.case_dir / "s1_architecture.md").resolve(),
        (harness.case_dir / "e2e_ledger.jsonl").resolve(),
        (r1_dir / "wave_manifest.json").resolve(),
        *worker_results,
    } <= rev_req
    for req_set in (s1_req, plan_req, rev_req):
        assert not any(p.name == "sizing_model_state.json" for p in req_set)

    s3_out = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    assert s3_out.ok is True
    assert s3_out.locked_operating_point is not None
    assert s3_out.locked_operating_point["candidate_concurrency"] == 16
    assert s3_out.locked_operating_point["selection_method"] == "abba_direct"

    # Strictly probed ONLY C*=16, zero upward probing, zero narrow_sweep, zero auditor in S3!
    assert harness.s3_probed_concurrencies == [16]
    assert not any(r.task_id.endswith("_s3_narrow_sweep") for r in harness.invocations)
    assert not any(r.role == ROLE_AUDITOR and r.stage == S3_INTEGRATE for r in harness.invocations)

    s3_dir = harness.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle"
    abba = read_json(s3_dir / "abba_verdict.json")
    assert abba["selection_method"] == "abba_direct"
    assert abba["sweep_triggered"] is False
    assert abba["selected_concurrency"] == 16
    assert abba["passed"] is True
    assert abba["abba_verified"] is True
    assert abba["signed_error_pct"] == pytest.approx(1.0, abs=0.05)

    # Verify ordered independent A B B A trial exports with distinct benchmark_ids
    trials = abba["trials"]
    assert [tr["arm"] for tr in trials] == ["A", "B", "B", "A"]
    assert len({tr["run_id"] for tr in trials}) == 4
    assert len({tr["client_raw_dir"] for tr in trials}) == 4
    bench_ids = {
        read_json(s3_dir / tr["client_raw_dir"] / "profile_export_aiperf.json")["benchmark_id"]
        for tr in trials
    }
    assert len(bench_ids) == 4

    # S3 never writes calibration residuals into sizing_model_state.json
    root_model_path = harness.case_dir / "sizing_model_state.json"
    if root_model_path.exists():
        assert not (read_json(root_model_path).get("calibration_residuals") or [])

    board = read_json(harness.case_dir / "board_state.json")
    s3_rec = board["s3_sizing_reconciliation"]
    assert s3_rec["recommended_concurrency"] == 16
    assert s3_rec["selected_concurrency"] == 16
    assert s3_rec["abba_verified"] is True
    assert s3_rec["sweep_triggered"] is False
    assert read_json(harness.case_dir / "loop_state.json")["stage"] == S4_FORMAL


# ---------------------------------------------------------------------------
# TC-31: S3 Sizing Miscalibration / SLA Miss Fallback to Narrow Sweep + Next-Round S2 Calibration
# ---------------------------------------------------------------------------
def test_l3_s3_sizing_miscalibration_fallback_to_sweep(tmp_path: Path) -> None:
    """TC-31: Split S3 residual verification (no model write in S3) from next-round S2 calibration."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc31")
    harness.round_throughputs = [149.0, 155.0]
    harness.sizing_plans = [
        {
            "c_star": 24,
            "predicted_tok_s_per_unit": 185.0,
            "abba_observed_tps": 132.0,
            "abba_export_kwargs": {"ttft_ms": 3500.0, "itl_ms": 80.0, "tpot_ms": 80.0},
            "narrow_sweep_grid": [12, 16, 20],
            "sweep_points": [
                {
                    "concurrency": 12,
                    "tok_s_per_unit": 128.0,
                    "export_kwargs": {"ttft_ms": 280.0, "itl_ms": 10.0, "tpot_ms": 10.0},
                },
                {
                    "concurrency": 16,
                    "tok_s_per_unit": 149.0,
                    "export_kwargs": {"ttft_ms": 320.0, "itl_ms": 12.0, "tpot_ms": 12.0},
                },
                {
                    "concurrency": 20,
                    "tok_s_per_unit": 160.0,
                    "export_kwargs": {"ttft_ms": 3100.0, "itl_ms": 72.0, "tpot_ms": 72.0},
                },
            ],
        },
        {
            "c_star": 16,
            "predicted_tok_s_per_unit": 155.0,
            "abba_observed_tps": 155.0,
            "abba_export_kwargs": {"ttft_ms": 320.0, "itl_ms": 12.0, "tpot_ms": 12.0},
            "narrow_sweep_grid": [12, 16, 20],
        },
    ]

    asyncio.run(
        daemon.run_s1_prepare(
            harness.case_dir,
            spec,
            loop_state,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            1,
            1,
            s2_mode=S2_MODE_DEV_OPT,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    s3_out = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    # Observation 1: S3 verifies real ABBA + missing-point Sweep trials and records residual in abba_verdict.json
    assert s3_out.ok is True
    assert s3_out.locked_operating_point is not None
    assert s3_out.locked_operating_point["selection_method"] == "narrow_sweep"
    assert (
        s3_out.locked_operating_point["candidate_concurrency"] == 16
    )  # C20 missed SLA -> C16 wins

    assert any(r.task_id == "r1_a1_s3_narrow_sweep" for r in harness.invocations)
    assert harness.s3_probed_concurrencies == [24, 12, 16, 20]

    s3_dir = harness.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle"
    abba = read_json(s3_dir / "abba_verdict.json")
    assert [tr["arm"] for tr in abba["trials"]] == ["A", "B", "B", "A", "sweep", "sweep", "sweep"]
    assert abba["recommended_concurrency"] == 24
    assert abba["selected_concurrency"] == 16
    assert abba["selection_method"] == "narrow_sweep"
    assert abba["sweep_triggered"] is True
    assert abba["passed"] is True
    assert abba["abba_verified"] is True
    assert abba["observed_at_c_star_tok_s_per_unit"] == pytest.approx(132.0, rel=1e-3)
    assert abba["signed_error_pct"] == pytest.approx((132.0 - 185.0) / 185.0 * 100.0, abs=0.1)
    assert abba["sizing_error_pct"] > 10.0

    # S3 MUST NOT write calibration residuals to sizing_model_state.json; calibration happens in next-round S2
    root_model_path = harness.case_dir / "sizing_model_state.json"
    if root_model_path.exists():
        assert not (read_json(root_model_path).get("calibration_residuals") or [])

    board = read_json(harness.case_dir / "board_state.json")
    recon = board["s3_sizing_reconciliation"]
    assert recon["sweep_triggered"] is True
    assert (recon["recommended_concurrency"], recon["measured_tok_s_per_unit"]) == (24, 132)
    assert (recon["selected_concurrency"], recon["selected_tok_s_per_unit"]) == (16, 149)

    # Observation 2: Complete Round 1 S4 (verifying actual S4 config uses C=16) and advance into Round 2 S2/S3
    s4_r1 = asyncio.run(
        daemon.run_formal_bench(
            harness.case_dir,
            1,
            1,
            s3_out.s3_bundle_dir,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert s4_r1.audit_verdict == "PASS"
    r1_s4_exec = [r for r in harness.s4_formal_runs if not r["is_y0"] and r["round"] == 1]
    assert len(r1_s4_exec) == 1
    assert r1_s4_exec[0]["concurrency"] == 16

    asyncio.run(
        daemon.run_case_daemon(
            harness.case_dir,
            harness.repo_root,
            harness.seal_root,
            hooks=hooks,
            max_steps=2,  # Round 2 S2 -> Round 2 S3 (publishes Round 2 sizing_model_state.json)
        )
    )
    sizing_state = read_json(root_model_path)
    residuals = sizing_state.get("calibration_residuals") or []
    assert len(residuals) == 1
    assert residuals[0]["round"] == 1
    assert residuals[0]["recommended_concurrency"] == 24
    # Same-point back-substitution ALWAYS uses recommended point C*=24 (132.0), never Sweep winner C=16 (149.0)
    assert residuals[0]["observed_at_c_star_tok_s_per_unit"] == pytest.approx(132.0, rel=1e-3)
    assert residuals[0]["selected_concurrency"] == 16
    assert residuals[0]["selection_method"] == "narrow_sweep"
    assert residuals[0]["sizing_error_pct"] > 10.0
    trial_ids = [trial["run_id"] for trial in abba["trials"]]
    assert len(set(trial_ids)) == 7
    assert residuals[0]["trial_run_ids"] == trial_ids


# ---------------------------------------------------------------------------
# TC-32: Counter-Evidence Reporting & On-Demand io_scribe (<=16KB vs >16KB)
# ---------------------------------------------------------------------------
def test_l3_counter_evidence_and_brief_routing(tmp_path: Path) -> None:
    """TC-32: <=16KB short context inlines counter_evidence directly (no io_scribe); >16KB invokes io_scribe."""
    assert ROLE_SIZING not in COUNTER_EVIDENCE_ROLES
    assert {ROLE_PROFILER, ROLE_WORKER, ROLE_E2E} == set(COUNTER_EVIDENCE_ROLES)

    harness, _, _, hooks = _init_harness_case(tmp_path, "case_tc32")
    ce_r1 = {"kv_cache_fits_single_pool": {"observed_excess_pct": 18}}
    ce_r2 = {"allreduce_overlaps_gemm": {"stall_pct": 34}}
    harness.counter_evidences = [
        ce_r1,
        ce_r2,
        {"has_regression_or_anomaly": False, "observations": []},
    ]
    args = (harness.case_dir, harness.repo_root, harness.seal_root)

    def advance(steps: int) -> None:
        asyncio.run(daemon.run_case_daemon(*args, hooks=hooks, max_steps=steps))

    def check_review(prefix: str, role: str, findings: dict[str, Any]) -> Path:
        review = next(i for i in harness.invocations if i.task_id == f"{prefix}_architect_review")
        text = review.prompt_text.split("Inline Context Summary", 1)[1]
        summary = json.JSONDecoder().raw_decode(text.lstrip())[0]
        tid = f"{prefix}_t01"
        report = next(
            p for p in _required_input_paths(review.envelope_path) if p.parent.name == tid
        )
        assert summary["counter_evidences"] == [
            findings | {"result_path": str(report), "task_id": tid, "role": role}
        ]
        return report

    advance(4)
    worker = check_review("r1_a1", ROLE_WORKER, ce_r1)

    # Verify sizing role counter_evidence is ignored by _collect_round_context_payload
    fake_sizing_dir = (
        harness.case_dir / "rounds" / "r1" / "attempt_1" / "module_runs" / "r1_a1_fake_sizing"
    )
    write_json(
        fake_sizing_dir / "worker_result.json",
        {
            "task_id": "r1_a1_fake_sizing",
            "role": ROLE_SIZING,
            "counter_evidence": {
                "has_regression_or_anomaly": True,
                "observations": ["SIZING_MUST_BE_IGNORED"],
            },
        },
    )

    # Round 2 S2 (Scenario A: <=16KB -> inline directly to architect, NO io_scribe!)
    harness.worker_task_role = ROLE_PROFILER
    advance(1)
    profiler = check_review("r2_a1", ROLE_PROFILER, ce_r2)
    assert not any(r.task_id == "r2_a1_io_scribe" for r in harness.invocations)
    assert not (
        harness.case_dir / "rounds" / "r2" / "attempt_1" / "round_context_brief.md"
    ).exists()

    arch_r2 = next(r for r in harness.invocations if r.task_id == "r2_a1_architect_plan")
    assert arch_r2.prompt_text is not None
    assert "kv_cache_fits_single_pool" in arch_r2.prompt_text
    assert "SIZING_MUST_BE_IGNORED" not in arch_r2.prompt_text
    previous_review = harness.case_dir / "rounds/r1/attempt_1/wave_manifest.json"
    assert {worker, previous_review} <= _required_input_paths(arch_r2.envelope_path)
    assert fake_sizing_dir / "worker_result.json" not in _required_input_paths(
        arch_r2.envelope_path
    )

    # Pure profiler wave produces zero code commits, so S2 stays in S2_OPTIMIZE (attempt 2).
    assert read_json(harness.case_dir / "loop_state.json")["current_attempt"] == 2
    huge_log = (
        harness.case_dir
        / "rounds"
        / "r2"
        / "attempt_1"
        / "module_runs"
        / "r2_a1_t01"
        / "engine_logs"
        / "huge_trace.log"
    )
    huge_log.parent.mkdir(parents=True, exist_ok=True)
    huge_log.write_text("TRACE line stall_us=420 rank=0\n" * 1500, encoding="utf-8")
    assert huge_log.stat().st_size > 16384

    # Round 2 Attempt 2 S2 (Scenario B: >16KB -> triggers zero-memory io_scribe -> round_context_brief.md)
    harness.worker_task_role = ROLE_WORKER
    advance(1)
    scribe_r2 = next((r for r in harness.invocations if r.task_id == "r2_a2_io_scribe"), None)
    assert scribe_r2 is not None
    assert scribe_r2.role == ROLE_IO_SCRIBE
    assert scribe_r2.resume_id is None  # Permanent zero memory
    # Verify io_scribe envelope ITSELF received the counter_evidence & worker_result.json path (#7763549380)!
    assert scribe_r2.prompt_text is not None
    assert "allreduce_overlaps_gemm" in scribe_r2.prompt_text
    assert profiler in _required_input_paths(scribe_r2.envelope_path)

    brief_path = harness.case_dir / "rounds" / "r2" / "attempt_2" / "round_context_brief.md"
    assert brief_path.is_file()
    brief_text = brief_path.read_text(encoding="utf-8")
    assert "allreduce_overlaps_gemm" in brief_text
    assert "worker_result.json" in brief_text

    arch_r2_a2 = next(r for r in harness.invocations if r.task_id == "r2_a2_architect_plan")
    last_review = harness.case_dir / "rounds/r2/attempt_1/wave_manifest.json"
    assert {profiler, brief_path, last_review} <= _required_input_paths(arch_r2_a2.envelope_path)
    review = next(i for i in harness.invocations if i.task_id == "r2_a2_architect_review")
    assert '"counter_evidences": []' in review.prompt_text


# ---------------------------------------------------------------------------
# TC-33: S3 Smoke / Activation Failure Routes to DEBUG_FIX and Recovers
# ---------------------------------------------------------------------------
def test_l3_s3_smoke_fail_routes_to_debug_fix_and_recovers(tmp_path: Path) -> None:
    """TC-33: Exception 7 (activation_proof unmet) generates failure_receipt via io_scribe+e2e, routes to DEBUG_FIX, then recovers."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc33")
    harness.s3_activation_fail_once = True
    harness.s3_failure_log_bytes = 20_000  # Exceed 16KB so io_scribe + e2e both participate

    asyncio.run(
        daemon.run_s1_prepare(
            harness.case_dir,
            spec,
            loop_state,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            1,
            1,
            s2_mode=S2_MODE_DEV_OPT,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    s3_a1 = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    assert s3_a1.ok is False
    assert s3_a1.failure_receipt_path is not None and s3_a1.failure_receipt_path.is_file()
    assert any(
        r.task_id == "r1_a1_failure_scribe" and r.role == ROLE_IO_SCRIBE
        for r in harness.invocations
    )
    sessions = {r.task_id: r for r in harness.invocations if r.role == ROLE_E2E}
    assert sessions["r1_a1_failure_receipt"].resume_id == sessions["r1_a1_s3_merge"].session_id

    receipt = read_json(s3_a1.failure_receipt_path)
    assert receipt["failed_stage"] == S3_INTEGRATE
    assert receipt["triggered_gate_id"] == G13_ACTIVATION_PROOF_UNMET

    ls_mid = read_json(harness.case_dir / "loop_state.json")
    assert ls_mid["stage"] == S2_OPTIMIZE
    assert ls_mid["s2_mode"] == S2_MODE_DEBUG_FIX
    assert ls_mid["round_intent"] is None
    assert ls_mid["current_round"] == 1
    assert ls_mid["current_attempt"] == 2
    assert ls_mid["active_failure_receipt"]["present"] is True
    assert ls_mid["active_failure_receipt"]["gate_code"] == G13_ACTIVATION_PROOF_UNMET
    board = compute_board_state(harness.case_dir)
    assert board["active_failure_receipt"] == ls_mid["active_failure_receipt"]
    assert board["attempt_id"] == 2 and not board["tasks"]

    # Repair attempt 2 in DEBUG_FIX -> S3 succeeds and produces clean s3_bundle/
    asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            1,
            2,
            s2_mode=S2_MODE_DEBUG_FIX,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    s3_a2 = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            2,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert s3_a2.ok is True
    assert s3_a2.s3_bundle_dir is not None
    for fname in (
        "handoff_manifest.json",
        "engine_launch.sh",
        "client_bench.sh",
        "full_accuracy.jsonl",
        "abba_verdict.json",
    ):
        assert (s3_a2.s3_bundle_dir / fname).is_file()
    assert read_json(harness.case_dir / "loop_state.json")["stage"] == S4_FORMAL


# ---------------------------------------------------------------------------
# TC-34: S4 Process Crash & Auditor REJECT Both Route to DEBUG_FIX
# ---------------------------------------------------------------------------
def test_l3_s4_crash_and_auditor_reject_route_to_debug_fix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """TC-34: Exception 10 (S4 crash + real CLI `audit-sign --verdict REJECT`) clean nodes, archive logs, route to DEBUG_FIX."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc34")
    harness.y0_throughput = 100.0
    harness.s4_crash_once = True

    asyncio.run(
        daemon.run_s1_prepare(
            harness.case_dir,
            spec,
            loop_state,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    # Case 1: S4 formal benchmark process crashes
    asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            1,
            1,
            s2_mode=S2_MODE_DEV_OPT,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    s3_a1 = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    s4_crash = asyncio.run(
        daemon.run_formal_bench(
            harness.case_dir,
            1,
            1,
            s3_a1.s3_bundle_dir,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert s4_crash.audit_verdict == "CRASHED"
    assert all(n.is_clean() for n in harness.nodes.values())
    assert (
        harness.case_dir / "rounds" / "r1" / "attempt_1" / "s4_run" / "engine_logs" / "engine.log"
    ).is_file()
    fr_crash = read_json(harness.case_dir / "rounds" / "r1" / "attempt_1" / "failure_receipt.json")
    assert fr_crash["failed_stage"] == S4_FORMAL
    ls_after_crash = read_json(harness.case_dir / "loop_state.json")
    assert ls_after_crash["stage"] == S2_OPTIMIZE
    assert ls_after_crash["s2_mode"] == S2_MODE_DEBUG_FIX
    assert ls_after_crash["current_attempt"] == 2
    board = compute_board_state(harness.case_dir)
    assert board["active_failure_receipt"] == ls_after_crash["active_failure_receipt"]
    assert board["attempt_id"] == 2 and not board["tasks"]

    # Case 2: Zero-memory auditor rejects via REAL `rsi.__main__.main(["audit-sign", ..., "--verdict", "REJECT"])`
    monkeypatch.setattr(rsi_cli, "_repo_root", lambda: harness.repo_root)
    monkeypatch.setenv("RSI_SEAL_ROOT", str(harness.seal_root))
    cli_exit_codes: list[int] = []

    def _real_cli_auditor_reject(
        *,
        case_dir: Path,
        run_dir: Path,
        commit_c: str,
        verdict: str,
        audit_token: str,
    ) -> None:
        _ = commit_c
        notes_path = run_dir / "auditor_notes.md"
        notes_path.write_text(
            "# Audit Reject\nDetected non-compliant artifact.\n", encoding="utf-8"
        )
        monkeypatch.setenv("RSI_ROLE", ROLE_AUDITOR)
        rc = rsi_cli.main(
            [
                "audit-sign",
                "--case",
                case_dir.name,
                "--run-dir",
                str(run_dir.relative_to(case_dir)),
                "--verdict",
                verdict,
                "--notes",
                str(notes_path.relative_to(case_dir)),
                "--audit-token",
                audit_token,
            ]
        )
        cli_exit_codes.append(rc)

    harness.auditor_verdicts = ["REJECT"]
    harness.custom_auditor_sign_fn = _real_cli_auditor_reject

    asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            1,
            2,
            s2_mode=S2_MODE_DEBUG_FIX,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    s3_a2 = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            2,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    s4_reject = asyncio.run(
        daemon.run_formal_bench(
            harness.case_dir,
            1,
            2,
            s3_a2.s3_bundle_dir,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    assert cli_exit_codes == [GATE_EXIT_CODES[G16_AUDITOR_REJECTED]]
    assert s4_reject.audit_verdict == "REJECT"
    assert s4_reject.best_champion_updated is False
    assert all(n.is_clean() for n in harness.nodes.values())
    assert (
        harness.case_dir / "rounds" / "r1" / "attempt_2" / "s4_run" / "engine_logs" / "engine.log"
    ).is_file()

    audit_receipt = read_json(
        harness.case_dir / "rounds" / "r1" / "attempt_2" / "s4_run" / "audit_receipt.json"
    )
    assert audit_receipt["verdict"] == "REJECT"
    assert audit_receipt["token_sha256"]
    assert audit_receipt["handoff_manifest_sha256"] == sha256_file(
        s3_a2.s3_bundle_dir / "handoff_manifest.json"
    )
    failures = [r for r in harness.invocations if r.task_id.endswith("_failure_receipt")]
    assert len(failures) == 2
    assert all(not r.resume_id and not r.allowed_nodes for r in failures)

    fr_reject = read_json(harness.case_dir / "rounds" / "r1" / "attempt_2" / "failure_receipt.json")
    assert fr_reject["failed_stage"] == S4_FORMAL
    assert fr_reject["triggered_gate_id"] == G16_AUDITOR_REJECTED

    ls_after_reject = read_json(harness.case_dir / "loop_state.json")
    assert ls_after_reject["stage"] == S2_OPTIMIZE
    assert ls_after_reject["s2_mode"] == S2_MODE_DEBUG_FIX
    assert ls_after_reject["current_attempt"] == 3
    assert ls_after_reject["active_failure_receipt"]["gate_code"] == G16_AUDITOR_REJECTED
    assert ls_after_reject["best_champion"]["tok_s_per_unit"] == pytest.approx(100.0)  # Unchanged!

    ledger = read_jsonl(harness.case_dir / "e2e_ledger.jsonl")
    assert ledger[-1]["entry_type"] == "S4_FORMAL_REJECTED"
    assert ledger[-1]["audit_verdict"] == "REJECT"

    # Cases 3 & 4: S4 REJECT & PASS interrupted right after _aledger write, before state advance.
    harness.custom_auditor_sign_fn = None
    monkeypatch.delenv("RSI_ROLE", raising=False)
    harness.round_throughputs = [160.0]

    s4_exec_counts: dict[Path, int] = {}
    orig_formal_exec = hooks.formal_exec_fn
    assert orig_formal_exec is not None

    def _counting_formal_exec(**kw: Any) -> Any:
        rdir = Path(kw["run_dir"]).resolve()
        s4_exec_counts[rdir] = s4_exec_counts.get(rdir, 0) + 1
        return orig_formal_exec(**kw)

    hooks.formal_exec_fn = _counting_formal_exec

    for attempt_id, verdict, expected_et in (
        (3, "REJECT", "S4_FORMAL_REJECTED"),
        (4, "PASS", "S4_FORMAL_PASS"),
    ):
        ls_pre = read_json(harness.case_dir / "loop_state.json")
        wt_before = ls_pre["working_trunk"]
        champ_before = ls_pre["best_champion"]
        harness.auditor_verdicts = [verdict]

        asyncio.run(
            daemon.run_s2_wave(
                harness.case_dir,
                1,
                attempt_id,
                s2_mode=S2_MODE_DEBUG_FIX,
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        s3_att = asyncio.run(
            daemon.run_s3_integrate_and_select(
                harness.case_dir,
                1,
                attempt_id,
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        assert s3_att.ok is True and s3_att.s3_bundle_dir is not None
        s3_commit = read_json(s3_att.s3_bundle_dir / "handoff_manifest.json")["commit_sha"]

        orig_aledger = daemon._aledger
        interrupted = False

        def _fail_after_ledger(
            cdir: Path,
            sroot: Path,
            inst: str,
            entry: dict[str, Any],
            *,
            _orig: Any = orig_aledger,
            _et: str = expected_et,
        ) -> str:
            nonlocal interrupted
            digest = _orig(cdir, sroot, inst, entry)
            if not interrupted and entry.get("entry_type") == _et:
                interrupted = True
                raise _SimulatedInterrupt(f"interrupted after {_et} _aledger write")
            return digest

        with monkeypatch.context() as mp:
            mp.setattr(daemon, "_aledger", _fail_after_ledger)
            with pytest.raises(_SimulatedInterrupt):
                asyncio.run(
                    daemon.run_formal_bench(
                        harness.case_dir,
                        1,
                        attempt_id,
                        s3_att.s3_bundle_dir,
                        repo_root=harness.repo_root,
                        seal_root=harness.seal_root,
                        hooks=hooks,
                    )
                )
        assert interrupted is True

        s4_run_dir = (
            harness.case_dir / "rounds" / "r1" / f"attempt_{attempt_id}" / "s4_run"
        ).resolve()
        auditor_tid = f"r1_a{attempt_id}_auditor"
        assert s4_exec_counts[s4_run_dir] == 1
        assert (
            sum(
                1
                for r in harness.invocations
                if r.task_id == auditor_tid and r.role == ROLE_AUDITOR
            )
            == 1
        )
        ls_mid = read_json(harness.case_dir / "loop_state.json")
        assert ls_mid["stage"] == S4_FORMAL
        assert ls_mid["formal_run_in_flight"] is not None
        raw_hashes_before = _tree_sha256(s4_run_dir / "client_raw")
        ledger_bytes_before = (harness.case_dir / "e2e_ledger.jsonl").read_bytes()
        assert read_jsonl(harness.case_dir / "e2e_ledger.jsonl")[-1]["entry_type"] == expected_et

        _restart_s4_daemon(harness, hooks)

        assert s4_exec_counts[s4_run_dir] == 1
        assert (
            sum(
                1
                for r in harness.invocations
                if r.task_id == auditor_tid and r.role == ROLE_AUDITOR
            )
            == 1
        )
        assert _tree_sha256(s4_run_dir / "client_raw") == raw_hashes_before
        assert (harness.case_dir / "e2e_ledger.jsonl").read_bytes() == ledger_bytes_before

        ls_after = read_json(harness.case_dir / "loop_state.json")
        assert ls_after["formal_run_in_flight"] is None
        assert ls_after["stage"] == S2_OPTIMIZE
        state_store.verify_hmac_seal(
            harness.case_dir, harness.seal_root, ls_after["case_instance_id"]
        )
        if verdict == "REJECT":
            assert ls_after["s2_mode"] == S2_MODE_DEBUG_FIX
            assert ls_after["current_round"] == 1
            assert ls_after["current_attempt"] == attempt_id + 1
            assert ls_after["working_trunk"] == wt_before
            assert ls_after["best_champion"] == champ_before
            assert ls_after["active_failure_receipt"]["present"] is True
            assert ls_after["active_failure_receipt"]["gate_code"] == G16_AUDITOR_REJECTED
            assert (
                harness.case_dir
                / "rounds"
                / "r1"
                / f"attempt_{attempt_id}"
                / "failure_receipt.json"
            ).is_file()
        else:
            assert ls_after["s2_mode"] == S2_MODE_DEV_OPT
            assert ls_after["current_round"] == 2
            assert ls_after["current_attempt"] == 1
            assert ls_after["working_trunk"]["commit"] == s3_commit
            assert ls_after["working_trunk"]["tok_s_per_unit"] == pytest.approx(160.0, rel=1e-4)
            assert ls_after["best_champion"]["commit"] == s3_commit
            assert ls_after["best_champion"]["tok_s_per_unit"] == pytest.approx(160.0, rel=1e-4)
            assert ls_after["active_failure_receipt"]["present"] is False


def test_native_warmup_s4_recovery_keeps_original_measurement(tmp_path: Path) -> None:
    h = FakeClusterHarness(tmp_path, case_id="native_recovery")
    seed = h.build_seed_spec_file(duration_s=900)
    spec = read_json(seed)
    spec["benchmark"]["formal_window_spec"]["native_warmup_phase"] = "replay.warmup"
    write_json(seed, spec)
    daemon.run_s0_freeze(h.case_dir, seed, h.seal_root)
    trial = {"warmup_request_count": 3, "native_warmup_phase": "replay.warmup", "duration_s": 900}
    h.sizing_plans = [{"abba_export_kwargs": trial, "abba_a_export_kwargs": trial}]
    hooks = h.make_daemon_hooks()
    formal = hooks.formal_exec_fn

    def interrupt_after_export(**kw: Any) -> Any:
        assert kw["env"]["RSI_DISABLE_CLIENT_WARMUP"] == "0"
        result = formal(**kw)
        if kw["run_dir"].name == "s4_run":
            raise _SimulatedInterrupt()
        return result

    hooks.formal_exec_fn = interrupt_after_export
    with pytest.raises(_SimulatedInterrupt):
        asyncio.run(
            daemon.run_case_daemon(h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=4)
        )
    _restart_s4_daemon(h, hooks)
    assert [r["is_y0"] for r in h.s4_formal_runs] == [True, False]
    assert [t["arm"] for t in h.s3_trial_records] == list("ABBA")
    assert [r["entry_type"] for r in read_jsonl(h.case_dir / "e2e_ledger.jsonl")] == [
        "Y0_BASELINE",
        "S4_FORMAL_PASS",
    ]
    assert read_json(h.case_dir / "node_leases.json") == {}


@pytest.mark.parametrize(
    "change",
    [
        "none",
        "both",
        "length",
        "dataset",
        "generation",
        "missing",
        "device_count",
        "recovered",
        "streaming",
        "phase",
        "warmup_duration",
        "warmup_cli",
    ],
)
def test_s4_measures_selected_deployment_and_workload(
    tmp_path: Path, change: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    h, spec, _, hooks = _init_harness_case(tmp_path, change)
    attempt = h.case_dir / "rounds/r1/attempt_1"
    bundle, run = attempt / "s3_bundle", attempt / "s4_run"
    fws = spec["benchmark"]["formal_window_spec"]
    assert "workload" not in fws
    ds = {
        "type": "synthetic",
        "prompt_tokens_mean": fws["input_distribution"]["mean_isl"],
        "output_tokens_mean": fws["input_distribution"]["mean_osl"],
    }
    dev = {"duration_s": 30, "warmup_request_count": 4}
    h.sizing_plans = [{"abba_export_kwargs": dev, "abba_a_export_kwargs": dev}]
    backend, formal = hooks.backend_runner, hooks.formal_exec_fn

    async def agent(req: dict[str, Any]) -> Any:
        result = await backend(req)
        if req["task_id"].endswith("_s3_abba"):
            path = bundle / "abba_verdict.json"
            doc = read_json(path)
            for trial in doc["trials"]:
                raw = bundle / trial["client_raw_dir"] / "profile_export_aiperf.json"
                data = read_json(raw)
                ic = data["input_config"]
                ic["datasets"] = [ds]
                ic["phases"][0]["grace_period"] = 30
                ic["phases"].insert(
                    0, {"kind": "warmup", "request_count": dev["warmup_request_count"]}
                )
                write_json(raw, data)
                trial["raw_sha256"] = sha256_file(raw)
            write_json(path, doc)
        return result

    raw = run / "client_raw/profile_export_aiperf.json"
    digests = []

    def measure(**kw: Any) -> Any:
        result = formal(**kw)
        export = kw["run_dir"] / "client_raw/profile_export_aiperf.json"
        data = read_json(export)
        ic = data["input_config"]
        ic["datasets"] = [ds]
        if export == raw:
            ic["phases"][0]["grace_period"] = 180
            if change in {"length", "recovered"}:
                ic["datasets"] = [ds | {"prompt_tokens_mean": 1024}]
            elif change == "dataset":
                ic["datasets"] = [{"type": "public", "dataset": "public_chat_v1"}]
            elif change == "streaming":
                cmd = data["run_info"]["cli_command"]
                data["run_info"]["cli_command"] = cmd.replace(
                    "--streaming", "--no-streaming"
                ).replace("--use-server-token-count", "--no-use-server-token-count")
            elif change == "phase":
                ic["phases"][0]["type"] = "request_rate"
            elif change == "warmup_duration":
                ic["phases"].insert(0, {"kind": "warmup", "duration": 1})
            elif change == "warmup_cli":
                data["run_info"]["cli_command"] += " --warmup-duration 1"
            elif change == "generation":
                ic["endpoint"] = {"extra": {"temperature": 0.9}}
            elif change == "missing":
                del ic["datasets"]
            elif change == "device_count":
                write_json(run / "effective_config.json", {"used_gpus": h.devices_per_node})
                for name in ("run_invocation.json", "meta_and_git.json"):
                    write_json(
                        run / name,
                        read_json(run / name) | {"physical_device_count": h.devices_per_node},
                    )
        write_json(export, data)
        if export == raw:
            digests.append(sha256_file(raw))
            if change == "recovered":
                raise _SimulatedInterrupt()
        return result

    hooks.backend_runner, hooks.formal_exec_fn = agent, measure

    def advance(steps: int) -> str:
        return asyncio.run(
            daemon.run_case_daemon(
                h.case_dir, h.repo_root, h.seal_root, hooks=hooks, max_steps=steps
            )
        ).final_stage

    assert advance(1) == S2_OPTIMIZE
    before = read_json(h.case_dir / "loop_state.json")
    if change == "both":
        # S3 and S4 still agree with each other, but not with the measured Y0.
        ds["prompt_tokens_mean"] //= 2
        assert advance(2) == S2_OPTIMIZE
        assert not digests
    else:
        assert advance(2) == S4_FORMAL
        if change == "recovered":
            with pytest.raises(_SimulatedInterrupt):
                advance(1)
        assert advance(1) == S2_OPTIMIZE
        assert digests == [sha256_file(raw)]
        monkeypatch.setattr(rsi_cli, "_repo_root", lambda: h.repo_root)
        capsys.readouterr()
        rc = rsi_cli.main(
            ["verify-bundle", "--case", h.case_id, "--mode", "formal_e2e", "--dir", str(run)]
        )
        replay = json.loads(capsys.readouterr().out)
        assert rc == (0 if change == "none" else 13), replay
        assert replay["gate_code"] == (None if change == "none" else G15_FORMAL_CONTRACT_VIOLATION)
    assert sum(i.task_id == "r1_a1_failure_receipt" for i in h.invocations) == int(change != "none")
    assert sum(not r["is_y0"] for r in h.s4_formal_runs) == int(change != "both")
    assert read_json(h.case_dir / "node_leases.json") == {}
    after = read_json(h.case_dir / "loop_state.json")
    assert after["formal_run_in_flight"] is None
    rows = read_jsonl(h.case_dir / "e2e_ledger.jsonl")
    assert sum(i.role == ROLE_AUDITOR for i in h.invocations) == int(change == "none")
    if change == "none":
        assert len(rows) == 2 and rows[-1]["entry_type"] == "S4_FORMAL_PASS"
        assert after["current_round"] == 2 and after["best_champion"] != before["best_champion"]
    else:
        assert len(rows) == 1 and after["best_champion"] == before["best_champion"]
        assert after["current_attempt"] == 2 and after["s2_mode"] == S2_MODE_DEBUG_FIX
        receipt = read_json(attempt / "failure_receipt.json")
        assert receipt["triggered_gate_id"] == G15_FORMAL_CONTRACT_VIOLATION
        reason = "zero-cache" if change.startswith("warmup") else "workload"
        assert ("device count" if change == "device_count" else reason) in receipt["error_summary"]


@pytest.mark.parametrize(
    ("artifact", "after_audit"),
    [
        ("sizing_recommendation.json", False),
        ("abba_verdict.json", False),
        ("client_raw", False),
        ("full_accuracy.jsonl", False),
        ("engine_launch.sh", False),
        ("client_raw", True),
        ("full_accuracy.jsonl", True),
        ("engine_launch.sh", True),
    ],
)
def test_s4_requires_original_selection(tmp_path: Path, artifact: str, after_audit: bool) -> None:
    """A still-parseable substitution cannot launch S4 or reach the ledger after audit."""
    h, _, _, hooks = _init_harness_case(tmp_path, "frozen_s4")
    case = h.case_dir
    attempt = case / "rounds/r1/attempt_1"
    bundle = attempt / "s3_bundle"

    def advance(steps: int) -> str:
        return asyncio.run(
            daemon.run_case_daemon(case, h.repo_root, h.seal_root, hooks=hooks, max_steps=steps)
        ).final_stage

    assert advance(3) == S4_FORMAL
    before = read_json(case / "loop_state.json")
    ledger = (case / "e2e_ledger.jsonl").read_bytes()
    original = hooks.backend_runner

    def replace_evidence() -> None:
        path = bundle / artifact
        if artifact == "sizing_recommendation.json":
            (attempt / artifact).rename(attempt / "missing.json")
        elif artifact == "abba_verdict.json":
            verdict = read_json(path)
            trials = verdict["trials"]
            trials[1], trials[2] = trials[2], trials[1]
            write_json(path, verdict)
        elif artifact == "engine_launch.sh":
            path.write_text(path.read_text() + "\n# replaced\n")
            manifest = read_json(bundle / "handoff_manifest.json")
            manifest["sha256_checksums"][artifact] = sha256_file(path)
            write_json(bundle / "handoff_manifest.json", manifest)
        else:
            if artifact == "client_raw":
                path = next(path.rglob("profile_export_aiperf.json"))
            path.write_bytes(path.read_bytes() + b"\n")

    async def sign_then_replace(req: dict[str, Any]) -> Any:
        result = await original(req)
        if req["role"] == ROLE_AUDITOR:
            assert (attempt / "s4_run/audit_receipt.json").is_file()
            replace_evidence()
        return result

    if after_audit:
        hooks.backend_runner = sign_then_replace
    else:
        replace_evidence()
    with pytest.raises(GateError) as err:
        advance(1)
    assert err.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION
    assert sum(not run["is_y0"] for run in h.s4_formal_runs) == int(after_audit)
    assert sum(inv.role == ROLE_AUDITOR for inv in h.invocations) == int(after_audit)
    assert (case / "e2e_ledger.jsonl").read_bytes() == ledger
    after = read_json(case / "loop_state.json")
    for key in ("stage", "working_trunk", "best_champion"):
        assert after[key] == before[key]


# ---------------------------------------------------------------------------
# TC-35: Interrupted Formal Run <=30s Reconciliation & Honest Ledger
# ---------------------------------------------------------------------------
def test_l3_formal_run_interrupted_30s_recovery_and_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """TC-35: Subcase A reattaches alive remote within 30s; Subcase B cleans nodes, appends INTERRUPTED_INCOMPLETE, routes to DEBUG_FIX."""
    # Subcase A: Remote process is still alive -> reattach & wait within <=30s
    harness_a, spec_a, loop_a, hooks_a = _init_harness_case(tmp_path / "case_a", "case_tc35a")
    run_tag_a = "case_tc35a_r1_a1_s4"
    run_dir_a = harness_a.case_dir / "rounds" / "r1" / "attempt_1" / "s4_run"
    run_dir_a.mkdir(parents=True, exist_ok=True)
    loop_a["stage"] = S4_FORMAL
    loop_a["current_round"] = 1
    loop_a["current_attempt"] = 1
    loop_a["formal_run_in_flight"] = {
        "run_id": run_tag_a,
        "run_tag": run_tag_a,
        "round": 1,
        "attempt": 1,
        "run_dir": "rounds/r1/attempt_1/s4_run",
        "bundle_dir": "rounds/r1/attempt_1/s3_bundle",
        "commit_c": harness_a.base_commit,
        "nodes": harness_a.node_ids,
    }
    write_json(harness_a.case_dir / "loop_state.json", loop_a)
    harness_a.register_remote_process(run_tag_a, harness_a.node_ids, alive=True, crashed=False)

    t0 = time.monotonic()
    res_a = asyncio.run(
        daemon._reconcile_interrupted_formal_run(
            harness_a.case_dir,
            spec_a,
            loop_a,
            repo_root=harness_a.repo_root,
            seal_root=harness_a.seal_root,
            hooks=hooks_a,
            probe_timeout_s=5.0,
        )
    )
    assert time.monotonic() - t0 < 30.0
    assert res_a == "REATTACHED"
    assert run_tag_a in harness_a.wait_reattached_calls

    # Subcase B: Remote process exited without complete export -> pull logs, zero nodes, ledger INTERRUPTED_INCOMPLETE, DEBUG_FIX
    harness_b, spec_b, loop_b, hooks_b = _init_harness_case(tmp_path / "case_b", "case_tc35b")
    run_tag_b = "case_tc35b_r1_a1_s4"
    run_dir_b = harness_b.case_dir / "rounds" / "r1" / "attempt_1" / "s4_run"
    (run_dir_b / "client_raw").mkdir(parents=True, exist_ok=True)
    write_aiperf_export(
        run_dir_b / "client_raw",
        tok_s_per_unit=50.0,
        physical_device_count=32,
        is_complete=False,
        was_cancelled=True,
        cancelled_request_count=4,
        in_flight_at_exit=2,
    )
    loop_b["stage"] = S4_FORMAL
    loop_b["current_round"] = 1
    loop_b["current_attempt"] = 1
    loop_b["formal_run_in_flight"] = {
        "run_id": run_tag_b,
        "run_tag": run_tag_b,
        "round": 1,
        "attempt": 1,
        "run_dir": "rounds/r1/attempt_1/s4_run",
        "bundle_dir": "rounds/r1/attempt_1/s3_bundle",
        "commit_c": harness_b.base_commit,
        "nodes": harness_b.node_ids,
    }
    write_json(harness_b.case_dir / "loop_state.json", loop_b)
    harness_b.occupy_nodes(harness_b.node_ids)
    harness_b.register_remote_process(
        run_tag_b,
        harness_b.node_ids,
        alive=False,
        exit_code=137,
        crashed=True,
        export_complete=False,
        engine_log_text="PARTIAL_LOG: engine killed during disconnect\n",
    )

    t1 = time.monotonic()
    res_b = asyncio.run(
        daemon._reconcile_interrupted_formal_run(
            harness_b.case_dir,
            spec_b,
            loop_b,
            repo_root=harness_b.repo_root,
            seal_root=harness_b.seal_root,
            hooks=hooks_b,
            probe_timeout_s=5.0,
        )
    )
    assert time.monotonic() - t1 < 30.0
    assert res_b == "ROLLED_BACK_TO_DEBUG_FIX"
    assert all(n.is_clean() for n in harness_b.nodes.values())
    assert (run_dir_b / "engine_logs" / "engine.log").is_file()
    assert "PARTIAL_LOG" in (run_dir_b / "engine_logs" / "engine.log").read_text(encoding="utf-8")

    ledger_b = read_jsonl(harness_b.case_dir / "e2e_ledger.jsonl")
    assert len(ledger_b) == 1
    assert ledger_b[0]["entry_type"] == "INTERRUPTED_INCOMPLETE"
    assert ledger_b[0]["status"] == "INTERRUPTED_INCOMPLETE"

    assert (harness_b.case_dir / "rounds" / "r1" / "attempt_1" / "failure_receipt.json").is_file()
    ls_b = read_json(harness_b.case_dir / "loop_state.json")
    assert ls_b["formal_run_in_flight"] is None
    assert ls_b["stage"] == S2_OPTIMIZE
    assert ls_b["s2_mode"] == S2_MODE_DEBUG_FIX
    assert ls_b["current_attempt"] == 2

    # Subcase C: Interrupted Y0 with complete raw export (normal & boot_fix) recovers actual gold
    # accuracy (non-1.0), round=0, attempt=1, and never downgrades boot_fix to Y0_EXEMPT.
    for tag, boot_fix, ratio in (("plain", False, 0.85), ("boot_fix", True, 0.80)):
        harness_c, spec_c, loop_c, hooks_c = _init_harness_case(
            tmp_path / f"case_c_{tag}", f"case_tc35c_{tag}"
        )
        if boot_fix:
            harness_c.boot_crash_mode = "boot_fix"
        _wrap_y0_non_unit_accuracy(harness_c, hooks_c, correct_ratio=ratio)

        y0_formal_calls = 0
        orig_y0_exec = hooks_c.formal_exec_fn
        assert orig_y0_exec is not None

        def _interrupt_after_y0_raw(
            *,
            _orig: Any = orig_y0_exec,
            **kw: Any,
        ) -> Any:
            nonlocal y0_formal_calls
            y0_formal_calls += 1
            _orig(**kw)
            raise _SimulatedInterrupt("interrupted after complete Y0 raw export")

        hooks_c.formal_exec_fn = _interrupt_after_y0_raw

        async def interrupt_cleanup(
            case: Path,
            tid: str,
            tag: str,
            *,
            original_finish=wave_scheduler.finish_node_lease,
            **kw: Any,
        ) -> Any:
            if tag.endswith("_y0_formal"):
                raise _SimulatedInterrupt("daemon exited before cleanup")
            return await original_finish(case, tid, tag, **kw)

        with monkeypatch.context() as patch, pytest.raises(_SimulatedInterrupt):
            if not boot_fix:
                patch.setattr(wave_scheduler, "finish_node_lease", interrupt_cleanup)
            asyncio.run(
                daemon.run_s1_prepare(
                    harness_c.case_dir,
                    spec_c,
                    loop_c,
                    repo_root=harness_c.repo_root,
                    seal_root=harness_c.seal_root,
                    hooks=hooks_c,
                )
            )

        assert y0_formal_calls == 1
        assert read_jsonl(harness_c.case_dir / "e2e_ledger.jsonl") == []
        ls_mid = read_json(harness_c.case_dir / "loop_state.json")
        assert isinstance(ls_mid.get("formal_run_in_flight"), dict)
        assert ls_mid["formal_run_in_flight"]["kind"] == "y0"
        leases = state_store.load_node_leases(harness_c.case_dir)
        if not boot_fix:
            assert set(leases) == set(harness_c.node_ids)
            assert {lease["task_id"] for lease in leases.values()} == {"s1_e2e_y0"}
        raw_before = _tree_sha256(harness_c.case_dir / "y0_run/client_raw")

        def _forbid_rerun(**_kw: Any) -> Any:
            raise AssertionError("Y0 recovery must reuse complete raw export without re-running")

        hooks_c.formal_exec_fn = _forbid_rerun
        res_c = asyncio.run(
            daemon._reconcile_interrupted_formal_run(
                harness_c.case_dir,
                spec_c,
                ls_mid,
                repo_root=harness_c.repo_root,
                seal_root=harness_c.seal_root,
                hooks=hooks_c,
                probe_timeout_s=5.0,
            )
        )
        assert res_c == "RECOVERED_FROM_RAW"
        assert y0_formal_calls == 1

        fb_p = harness_c.case_dir / "accuracy" / "frozen_base.jsonl"
        expected_acc = _expected_gold_accuracy(harness_c.case_dir, fb_p)
        assert expected_acc == pytest.approx(ratio, abs=1e-6)

        ledger_c = read_jsonl(harness_c.case_dir / "e2e_ledger.jsonl")
        assert len(ledger_c) == 1
        assert ledger_c[0]["entry_type"] == "Y0_BASELINE"
        assert ledger_c[0]["round"] == 0
        assert ledger_c[0]["attempt"] == 1
        assert ledger_c[0]["accuracy_score"] == pytest.approx(expected_acc, abs=1e-6)
        if boot_fix:
            assert ledger_c[0]["audit_verdict"] == "PASS"
            assert ledger_c[0]["audit_verdict"] != "Y0_EXEMPT"
            assert ledger_c[0]["audit_receipt_sha256"] == sha256_file(
                harness_c.case_dir / "y0_bundle" / "audit_receipt.json"
            )
        else:
            assert ledger_c[0]["audit_verdict"] == "Y0_EXEMPT"

        ls_c = read_json(harness_c.case_dir / "loop_state.json")
        assert ls_c["formal_run_in_flight"] is None
        assert ls_c["y0_status"] == Y0_READY
        assert ls_c["baseline_workload"]["streaming"] is True
        assert state_store.load_node_leases(harness_c.case_dir) == {}
        assert _tree_sha256(harness_c.case_dir / "y0_run/client_raw") == raw_before
        if not boot_fix:
            assert all(node.is_clean() for node in harness_c.nodes.values())
            status = asyncio.run(
                daemon.run_case_daemon(
                    harness_c.case_dir,
                    harness_c.repo_root,
                    harness_c.seal_root,
                    hooks=hooks_c,
                    max_steps=1,
                )
            )
            assert status.final_stage == S3_INTEGRATE
            assert any(rec.role == ROLE_WORKER for rec in harness_c.invocations)
            assert read_jsonl(harness_c.case_dir / "e2e_ledger.jsonl") == ledger_c


# ---------------------------------------------------------------------------
# TC-36: agent_runner Auto-Resumes Empty-Tool-Call Exit 0
# ---------------------------------------------------------------------------
def test_l3_agent_runner_empty_tool_calls_auto_resume(tmp_path: Path) -> None:
    """TC-36: When a subagent exits 0 with tool_calls=0 and no artifacts, agent_runner auto-resumes (`-r`) and completes."""
    harness, _, _, hooks = _init_harness_case(tmp_path, "case_tc36")
    out_file = (
        harness.case_dir
        / "rounds"
        / "r1"
        / "attempt_1"
        / "module_runs"
        / "r1_a1_empty"
        / "worker_result.json"
    )

    def _custom_empty_then_write(req: dict[str, Any]) -> dict[str, Any]:
        write_json(out_file, {"task_id": "r1_a1_empty", "status": "PASSED"})
        return {"tool_calls_count": 3, "artifacts_ready": True}

    harness.empty_tool_exits_by_key["r1_a1_empty"] = 1
    harness.set_task_handler("r1_a1_empty", _custom_empty_then_write)

    envelope_path = agent_runner.build_dispatch_envelope(
        harness.case_dir,
        task_id="r1_a1_empty",
        role=ROLE_WORKER,
        tier=TIER_MEDIUM,
        stage=S2_OPTIMIZE,
        s2_mode=S2_MODE_DEV_OPT,
        round_intent="perf_optimization",
        input_paths=[str(harness.case_dir / "case_spec.json")],
        kb_nav={},
        tool_docs=[],
        output_paths=[str(out_file)],
        repo_root=harness.repo_root,
        allowed_nodes=["node-01"],
    )

    result = asyncio.run(
        agent_runner.invoke_agent(
            case_dir=harness.case_dir,
            role=ROLE_WORKER,
            tier=TIER_MEDIUM,
            task_id="r1_a1_empty",
            envelope_path=envelope_path,
            allowed_nodes=["node-01"],
            backend_runner=hooks.backend_runner,
            output_paths=[str(out_file)],
            is_done_fn=lambda: out_file.exists(),
            max_followups=2,
        )
    )

    assert result.status == "COMPLETED"
    assert result.exit_code == 0
    assert result.artifacts_ready is True
    assert result.tool_calls_count == 3
    assert out_file.is_file()

    assert len(harness.invocations) == 2
    first, followup = harness.invocations[0], harness.invocations[1]
    assert first.tool_calls_count == 0
    assert first.is_resume_followup is False
    assert first.resume_id is None
    assert followup.is_resume_followup is True
    assert followup.followup_attempt == 1
    assert followup.resume_id == first.session_id
    assert followup.tool_calls_count == 3


# ---------------------------------------------------------------------------
# TC-37: finally Quarantines Dirty Node (G12) Without Blocking Healthy Nodes
# ---------------------------------------------------------------------------
def test_l3_finally_quarantines_dirty_node_without_blocking(tmp_path: Path) -> None:
    """TC-37: 1 dirty node out of 4 gets quarantined (G12); remaining 3 healthy nodes serve the next Wave."""
    harness = FakeClusterHarness(tmp_path, case_id="case_tc37")
    harness.occupy_nodes(harness.node_ids)
    harness.set_node_dirty("node-02", mem_used_mib=12288, active_pids=[99123])

    quarantined: set[str] = set()
    log_dir = harness.case_dir / "rounds" / "r1" / "attempt_1" / "cleanup_logs"
    receipt = asyncio.run(
        wave_scheduler.cleanup_wave_nodes(
            list(harness.node_ids),
            case_id=harness.case_id,
            run_tag="tc37_wave_01",
            engine_log_dir=log_dir,
            quarantined_nodes=quarantined,
            cluster_exec_fn=harness._daemon_cluster_exec,
        )
    )

    assert receipt.logs_pulled is True
    assert receipt.gate_code == G12_POSTRUN_DEVICE_NOT_IDLE
    assert receipt.newly_quarantined == ["node-02"]
    assert quarantined == {"node-02"}
    assert sorted(receipt.clean_nodes) == ["node-01", "node-03", "node-04"]

    # Remaining 3 healthy nodes immediately accept next Wave tasks; node-02 is never allocated
    recon = {"nodes": list(harness.node_ids), "devices_per_node": harness.devices_per_node}
    next_wave_tasks = [
        {"task_id": "t_next_1", "role": ROLE_WORKER, "node_count_requested": 1},
        {"task_id": "t_next_2", "role": ROLE_WORKER, "node_count_requested": 1},
        {"task_id": "t_next_3", "role": ROLE_WORKER, "node_count_requested": 1},
    ]
    pools = wave_scheduler.build_node_pools(recon, next_wave_tasks, quarantined)
    assert len(pools) == 3
    allocated = [n for p in pools for n in p.nodes]
    assert sorted(allocated) == ["node-01", "node-03", "node-04"]
    assert "node-02" not in allocated


# ---------------------------------------------------------------------------
# TC-38: Never Auto-Triggers `rsi stop` Across All Faults; Only User stop_state.json Stops
# ---------------------------------------------------------------------------
def test_l3_never_auto_triggers_rsi_stop_across_all_faults(tmp_path: Path) -> None:
    """TC-38: Across consecutive multi-category faults, daemon NEVER invokes `rsi stop`; only user stop_state.json triggers G03."""
    harness, spec, _, hooks = _init_harness_case(tmp_path, "case_tc38")
    harness.boot_crash_mode = "boot_fix"  # Exception 1 (S1 boot crash)
    harness.s3_activation_fail_once = True  # Exception 7 (S3 G13 -> DEBUG_FIX)
    harness.sizing_plans = [
        {
            "c_star": 24,
            "predicted_tok_s_per_unit": 190.0,
            "abba_observed_tps": 120.0,
            "abba_export_kwargs": {"ttft_ms": 3500.0, "itl_ms": 80.0, "tpot_ms": 80.0},
            "narrow_sweep_grid": [12, 16],
            "sweep_points": [
                {
                    "concurrency": 12,
                    "tok_s_per_unit": 125.0,
                    "export_kwargs": {"ttft_ms": 280.0, "itl_ms": 11.0, "tpot_ms": 11.0},
                },
                {
                    "concurrency": 16,
                    "tok_s_per_unit": 135.0,
                    "export_kwargs": {"ttft_ms": 320.0, "itl_ms": 12.0, "tpot_ms": 12.0},
                },
            ],
        }
    ]
    harness.s4_crash_once = True  # Exception 10a (S4 crash -> DEBUG_FIX)
    harness.auditor_verdicts = [
        "PASS",
        "REJECT",
        "PASS",
    ]  # S1 boot_fix PASS, S4 a2 REJECT (10b), S4 a3 PASS
    harness.empty_tool_exits_by_key["r1_a1_t01"] = 1  # Empty tool exit auto-resume
    harness.set_node_dirty(
        "node-04", mem_used_mib=8192, active_pids=[77777]
    )  # G12 dirty node quarantine

    # Drive continuous state machine across ALL injected faults until R1 finishes + enters R2
    exit_status = asyncio.run(
        daemon.run_case_daemon(
            harness.case_dir,
            harness.repo_root,
            harness.seal_root,
            hooks=hooks,
            max_steps=12,
        )
    )

    assert exit_status.reason == "MAX_STEPS_REACHED"
    assert not (harness.case_dir / "stop_state.json").exists()
    assert not any("stop" in cmd for cmd in harness.cli_history)

    ls = read_json(harness.case_dir / "loop_state.json")
    assert ls["stopped_by_user"] is False
    assert "node-04" in ls["quarantined_nodes"]
    assert ls["current_round"] >= 2  # Survived ALL faults and advanced continuously!

    # Also exercise Exception 2 (interrupted formal run) and verify still zero auto-stop
    ls["formal_run_in_flight"] = {
        "run_id": "case_tc38_interrupted",
        "run_tag": "case_tc38_interrupted",
        "round": ls["current_round"],
        "attempt": 1,
        "run_dir": f"rounds/r{ls['current_round']}/attempt_1/s4_run",
        "bundle_dir": f"rounds/r{ls['current_round']}/attempt_1/s3_bundle",
        "commit_c": harness.base_commit,
        "nodes": ["node-01", "node-02", "node-03"],
    }
    write_json(harness.case_dir / "loop_state.json", ls)
    harness.register_remote_process("case_tc38_interrupted", ["node-01"], alive=False, crashed=True)
    reconcile_res = asyncio.run(
        daemon._reconcile_interrupted_formal_run(
            harness.case_dir,
            spec,
            ls,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
            probe_timeout_s=5.0,
        )
    )
    assert reconcile_res == "ROLLED_BACK_TO_DEBUG_FIX"
    assert not (harness.case_dir / "stop_state.json").exists()
    assert not any("stop" in cmd for cmd in harness.cli_history)

    # ONLY when the human explicitly writes stop_state.json does G03_CASE_STOPPED_BY_USER fire!
    write_json(
        harness.case_dir / "stop_state.json",
        {"schema_version": "rsi.stop_state.v1", "stopped": True, "reason": "human operator stop"},
    )
    with pytest.raises(GateError) as exc_stop:
        daemon.check_stop_state(harness.case_dir)
    assert exc_stop.value.gate_code == G03_CASE_STOPPED_BY_USER

    with pytest.raises(GateError) as exc_daemon:
        asyncio.run(
            daemon.run_case_daemon(
                harness.case_dir,
                harness.repo_root,
                harness.seal_root,
                hooks=hooks,
                max_steps=5,
            )
        )
    assert exc_daemon.value.gate_code == G03_CASE_STOPPED_BY_USER
