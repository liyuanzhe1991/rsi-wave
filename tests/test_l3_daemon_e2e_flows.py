"""Layer 3 End-to-End Daemon Flow Tests (TC-25 through TC-38).

All tests drive real `rsi.daemon`, `rsi.verifier`, `rsi.wave_scheduler`,
`rsi.agent_runner`, `rsi.state_store`, `rsi.board.server`, and `rsi.__main__`
purely locally inside `FakeClusterHarness` (zero cluster / SSH / network access).
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest

from rsi import __main__ as rsi_cli
from rsi import agent_runner, daemon, state_store, verifier, wave_scheduler
from rsi.contracts import (
    COUNTER_EVIDENCE_ROLES,
    G03_CASE_STOPPED_BY_USER,
    G12_POSTRUN_DEVICE_NOT_IDLE,
    G13_ACTIVATION_PROOF_UNMET,
    G15_FORMAL_CONTRACT_VIOLATION,
    G16_AUDITOR_REJECTED,
    GATE_EXIT_CODES,
    INTENT_BRINGUP,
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
    write_aiperf_export,
    write_json,
)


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


# ---------------------------------------------------------------------------
# TC-25: S1 Y0 6-Step Formal Baseline via e2e
# ---------------------------------------------------------------------------
def test_l3_s1_y0_six_step_by_e2e(tmp_path: Path) -> None:
    """TC-25: S1_PREPARE produces y0_bundle + 6-step y0_run, appends ledger, advances to S2."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc25")
    harness.y0_throughput = 112.5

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

    # Honest baseline ledger entry
    ledger = read_jsonl(harness.case_dir / "e2e_ledger.jsonl")
    assert len(ledger) == 1
    assert ledger[0]["entry_type"] == "Y0_BASELINE"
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
    s3_out = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            s2_out,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert s3_out.ok is True
    assert s3_out.s3_bundle_dir is not None
    assert not frozen_base.exists()  # Not locked until S4 auditor PASS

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
        if r_idx >= 2:
            # Architect autonomously selected previous round's working_trunk (80 -> 115), NOT blocked by positive-gain gate!
            assert wm["base_trunk"]["pointer_type"] == "working_trunk"
            assert wm["base_trunk"]["commit_sha"] == round_commits[-1]

        s3_out = asyncio.run(
            daemon.run_s3_integrate_and_select(
                harness.case_dir,
                r_idx,
                1,
                s2_out,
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
    """TC-30: When sizing C*=16 passes ABBA and meets SLA, adopt C16 directly without sweeping higher C."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc30")
    harness.sizing_plans = [
        {
            "c_star": 16,
            "predicted_tok_s_per_unit": 150.0,
            "abba_observed_tps": 151.5,
            "abba_sla_met": True,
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
    s3_out = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            s2_out,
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

    abba = read_json(
        harness.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle" / "abba_verdict.json"
    )
    assert abba["selection_method"] == "abba_direct"
    assert abba["sweep_triggered"] is False
    assert abba["selected_concurrency"] == 16
    assert abba["passed"] is True

    board = read_json(harness.case_dir / "board_state.json")
    s3_rec = board["s3_sizing_reconciliation"]
    assert s3_rec["recommended_concurrency"] == 16
    assert s3_rec["selected_concurrency"] == 16
    assert s3_rec["abba_verified"] is True
    assert s3_rec["sweep_triggered"] is False
    assert read_json(harness.case_dir / "loop_state.json")["stage"] == S4_FORMAL


# ---------------------------------------------------------------------------
# TC-31: S3 Sizing Miscalibration / SLA Miss Fallback to Narrow Sweep
# ---------------------------------------------------------------------------
def test_l3_s3_sizing_miscalibration_fallback_to_sweep(tmp_path: Path) -> None:
    """TC-31: Exception 9 triggers narrow Sweep when C* misses SLA/prediction, locks valid point, logs residual."""
    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc31")
    harness.sizing_plans = [
        {
            "c_star": 24,
            "predicted_tok_s_per_unit": 185.0,
            "abba_observed_tps": 132.0,
            "abba_sla_met": False,
            "narrow_sweep_grid": [12, 16, 20],
            "sweep_points": [
                {"concurrency": 12, "tok_s_per_unit": 128.0, "sla_met": True},
                {"concurrency": 16, "tok_s_per_unit": 149.0, "sla_met": True},
                {"concurrency": 20, "tok_s_per_unit": 160.0, "sla_met": False},
            ],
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
    s3_out = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            s2_out,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

    assert s3_out.ok is True
    assert s3_out.locked_operating_point is not None
    assert s3_out.locked_operating_point["selection_method"] == "narrow_sweep"
    assert (
        s3_out.locked_operating_point["candidate_concurrency"] == 16
    )  # C20 missed SLA -> C16 wins

    assert any(r.task_id == "r1_a1_s3_narrow_sweep" for r in harness.invocations)
    assert harness.s3_probed_concurrencies == [24, 12, 16, 20]

    # Calibration residual persisted to sizing_model_state.json for simulator recalibration
    sizing_state = read_json(harness.case_dir / "sizing_model_state.json")
    residuals = sizing_state.get("calibration_residuals") or []
    assert len(residuals) == 1
    assert residuals[0]["recommended_concurrency"] == 24
    assert residuals[0]["selected_concurrency"] == 16
    assert residuals[0]["selection_method"] == "narrow_sweep"
    assert residuals[0]["sizing_error_pct"] > 10.0

    board = read_json(harness.case_dir / "board_state.json")
    assert board["s3_sizing_reconciliation"]["sweep_triggered"] is True
    assert board["s3_sizing_reconciliation"]["selected_concurrency"] == 16


# ---------------------------------------------------------------------------
# TC-32: Counter-Evidence Reporting & On-Demand io_scribe (<=16KB vs >16KB)
# ---------------------------------------------------------------------------
def test_l3_counter_evidence_and_brief_routing(tmp_path: Path) -> None:
    """TC-32: <=16KB short context inlines counter_evidence directly (no io_scribe); >16KB invokes io_scribe."""
    assert ROLE_SIZING not in COUNTER_EVIDENCE_ROLES
    assert {ROLE_PROFILER, ROLE_WORKER, ROLE_E2E} == set(COUNTER_EVIDENCE_ROLES)

    harness, spec, loop_state, hooks = _init_harness_case(tmp_path, "case_tc32")
    ce_r1 = {
        "has_regression_or_anomaly": True,
        "hypothesis_challenged": "kv_cache_fits_single_pool",
        "observations": ["Observed memory pressure 18% above architectural estimate"],
        "evidence_paths": ["rounds/r1/attempt_1/module_runs/r1_a1_t01/engine_logs/engine.log"],
    }
    ce_r2 = {
        "has_regression_or_anomaly": True,
        "hypothesis_challenged": "allreduce_overlaps_gemm",
        "observations": ["Profiler trace shows 34% communication stall on inter-node boundary"],
        "evidence_paths": ["rounds/r2/attempt_1/module_runs/r2_a1_t01/engine_logs/huge_trace.log"],
    }
    harness.counter_evidences = [ce_r1, ce_r2]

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

    # Round 1: worker emits ce_r1 with tiny logs (< 16KB)
    s2_r1 = asyncio.run(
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
    s3_r1 = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            1,
            1,
            s2_r1,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    asyncio.run(
        daemon.run_formal_bench(
            harness.case_dir,
            1,
            1,
            s3_r1.s3_bundle_dir,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )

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
    s2_r2 = asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            2,
            1,
            s2_mode=S2_MODE_DEV_OPT,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    assert not any(r.task_id == "r2_a1_io_scribe" for r in harness.invocations)
    assert not (
        harness.case_dir / "rounds" / "r2" / "attempt_1" / "round_context_brief.md"
    ).exists()

    arch_r2 = next(r for r in harness.invocations if r.task_id == "r2_a1_architect_plan")
    assert arch_r2.prompt_text is not None
    assert "kv_cache_fits_single_pool" in arch_r2.prompt_text
    assert "SIZING_MUST_BE_IGNORED" not in arch_r2.prompt_text

    # Complete Round 2 S3/S4, then plant a >32KB raw trace log (tens of thousands of lines)
    s3_r2 = asyncio.run(
        daemon.run_s3_integrate_and_select(
            harness.case_dir,
            2,
            1,
            s2_r2,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    asyncio.run(
        daemon.run_formal_bench(
            harness.case_dir,
            2,
            1,
            s3_r2.s3_bundle_dir,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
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

    # Round 3 S2 (Scenario B: >16KB -> triggers zero-memory io_scribe -> round_context_brief.md)
    asyncio.run(
        daemon.run_s2_wave(
            harness.case_dir,
            3,
            1,
            s2_mode=S2_MODE_DEV_OPT,
            repo_root=harness.repo_root,
            seal_root=harness.seal_root,
            hooks=hooks,
        )
    )
    scribe_r3 = next((r for r in harness.invocations if r.task_id == "r3_a1_io_scribe"), None)
    assert scribe_r3 is not None
    assert scribe_r3.role == ROLE_IO_SCRIBE
    assert scribe_r3.resume_id is None  # Permanent zero memory

    brief_path = harness.case_dir / "rounds" / "r3" / "attempt_1" / "round_context_brief.md"
    assert brief_path.is_file()
    brief_text = brief_path.read_text(encoding="utf-8")
    assert "allreduce_overlaps_gemm" in brief_text
    assert "worker_result.json" in brief_text

    arch_r3 = next(r for r in harness.invocations if r.task_id == "r3_a1_architect_plan")
    assert arch_r3.prompt_text is not None and "round_context_brief.md" in arch_r3.prompt_text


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
    s2_a1 = asyncio.run(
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
            s2_a1,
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
    assert any(
        r.task_id == "r1_a1_failure_receipt" and r.role == ROLE_E2E for r in harness.invocations
    )

    receipt = read_json(s3_a1.failure_receipt_path)
    assert receipt["failed_stage"] == S3_INTEGRATE
    assert receipt["triggered_gate_id"] == G13_ACTIVATION_PROOF_UNMET

    ls_mid = read_json(harness.case_dir / "loop_state.json")
    assert ls_mid["stage"] == S2_OPTIMIZE
    assert ls_mid["s2_mode"] == S2_MODE_DEBUG_FIX
    assert ls_mid["current_round"] == 1
    assert ls_mid["current_attempt"] == 2
    assert ls_mid["active_failure_receipt"]["present"] is True
    assert ls_mid["active_failure_receipt"]["gate_code"] == G13_ACTIVATION_PROOF_UNMET

    # Repair attempt 2 in DEBUG_FIX -> S3 succeeds and produces clean s3_bundle/
    s2_a2 = asyncio.run(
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
            s2_a2,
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
    s2_a1 = asyncio.run(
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
            s2_a1,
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

    s2_a2 = asyncio.run(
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
            s2_a2,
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


# ---------------------------------------------------------------------------
# TC-35: Interrupted Formal Run <=30s Reconciliation & Honest Ledger
# ---------------------------------------------------------------------------
def test_l3_formal_run_interrupted_30s_recovery_and_ledger(tmp_path: Path) -> None:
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
            "abba_sla_met": False,  # Exception 9 (S3 narrow sweep fallback)
            "narrow_sweep_grid": [12, 16],
            "sweep_points": [{"concurrency": 16, "tok_s_per_unit": 135.0, "sla_met": True}],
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
