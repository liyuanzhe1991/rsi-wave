"""Production-path regression suite covering all 7 findings from PR #1 Round-1 review.

Exercises real local Git worktrees, real subprocess `tools/managed_cluster_exec.py`,
default `_default_formal_script_runner` (with `formal_exec_fn=None` and `cluster_exec_fn=None`),
unit-equivalent SLA evaluation, pre-audit interruption idempotency, and gold-label grading.
"""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from rsi import agent_runner, daemon, state_store, verifier, wave_scheduler
from rsi.contracts import (
    DEFAULT_SIZING_ABBA_ERROR_TOLERANCE_PCT,
    G14_ACCURACY_OR_TAU_FAILED,
    G15_FORMAL_CONTRACT_VIOLATION,
    ROLE_ARCHITECT,
    ROLE_AUDITOR,
    ROLE_E2E,
    ROLE_SIZING,
    ROLE_WORKER,
    S1_PREPARE,
    S2_OPTIMIZE,
    S4_FORMAL,
    GateError,
    SessionResult,
)
from tests.conftest import build_subset_lock, make_accuracy_records, write_jsonl
from tests.fake_cluster_harness import (
    FakeNodeState,
    model_inputs,
    workload_inputs,
    write_aiperf_export,
    write_s1_design,
    write_s3_trial,
)


def _valid_workload_replay() -> dict[str, Any]:
    return {
        "schema_version": "rsi.workload_replay.v1",
        "total_requests": 128,
        "input_len_quantiles": {"p50": 1024, "p90": 2048, "p99": 4096, "max": 8192},
        "output_len_quantiles": {"p50": 256, "p90": 512, "p99": 1024, "max": 2048},
        **workload_inputs(),
    }


def _valid_sizing_model_state(case_id: str, model_version: int = 1) -> dict[str, Any]:
    return {
        "schema_version": "rsi.sizing_model_state.v1",
        "case_id": case_id,
        "model_version": model_version,
        "calibration_residuals": [],
        "pending_calibrations": [],
        "updated_at": "2026-01-15T00:00:00Z",
    }


def _make_s3_abba_trials(
    s3_dir: Path,
    *,
    base_sha: str,
    cand_sha: str,
    concurrency: int,
    pool_config: dict[str, Any],
    physical_device_count: int,
    cand_tps: float,
    base_tps: float = 100.0,
    ttft_ms: float = 200.0,
    tpot_ms: float = 11.0,
    duration_s: float = 12.0,
    scenario: str = "synthetic_chat_v1",
    run_prefix: str = "abba",
) -> list[dict[str, Any]]:
    """Generate 4 ordered, independent real A/B/B/A aiperf trials via `write_s3_trial`."""
    specs = (
        ("A", f"{run_prefix}_a1", base_sha, base_tps),
        ("B", f"{run_prefix}_b1", cand_sha, cand_tps),
        ("B", f"{run_prefix}_b2", cand_sha, cand_tps),
        ("A", f"{run_prefix}_a2", base_sha, base_tps),
    )
    return [
        write_s3_trial(
            s3_dir,
            arm=arm,
            run_id=rid,
            commit_sha=sha,
            concurrency=concurrency,
            pool_config=pool_config,
            physical_device_count=physical_device_count,
            tok_s_per_unit=tps,
            ttft_ms=ttft_ms,
            tpot_ms=tpot_ms,
            duration_s=duration_s,
            scenario=scenario,
        )
        for arm, rid, sha, tps in specs
    ]


def _seed_frozen_s3_for_s4(
    case_dir: Path,
    seal_root: Path,
    *,
    round_id: int,
    attempt_id: int,
    base_sha: str,
    cand_sha: str,
    concurrency: int,
    pool_config: dict[str, Any],
    physical_device_count: int,
    cand_tps: float,
    base_tps: float = 100.0,
    duration_s: float = 12.0,
    acc_rows: list[dict[str, Any]],
    lock: dict[str, Any],
    run_prefix: str,
    launch_script_text: str = "#!/usr/bin/env bash\nexit 0\n",
    bench_script_text: str = "#!/usr/bin/env bash\nexit 0\n",
    manifest_nodes: list[str] | None = None,
    task_id: str = "t1",
    loop_state_updates: dict[str, Any] | None = None,
) -> Path:
    """Materialize a complete, S3-gate-verified & frozen S3 bundle for direct S4 entry."""
    cdir = case_dir.resolve()
    spec = state_store.load_case_spec(cdir)
    att_dir = cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    mod_dir, s3_dir = att_dir / "module_runs" / task_id, att_dir / "s3_bundle"
    (mod_dir / "engine_logs").mkdir(parents=True, exist_ok=True)
    (s3_dir / "engine_logs").mkdir(parents=True, exist_ok=True)

    full_acc_p = s3_dir / "full_accuracy.jsonl"
    full_acc_p.write_text("\n".join(json.dumps(r) for r in acc_rows) + "\n", encoding="utf-8")
    min_ids = set(lock["min_question_ids"])
    min_rows = [r for r in acc_rows if r["question_id"] in min_ids]
    (mod_dir / "accuracy_min.jsonl").write_text(
        "\n".join(json.dumps(r) for r in min_rows) + "\n", encoding="utf-8"
    )

    proof = {
        "proof_type": "log_marker",
        "locator": "FAST_PATH_HIT",
        "expected_predicate": "count > 0",
        "forbidden_fallbacks": ["SLOW_FALLBACK_HIT"],
    }
    (mod_dir / "engine_logs" / "mod.log").write_text("FAST_PATH_HIT=8\n", encoding="utf-8")
    (s3_dir / "engine_logs" / "s3.log").write_text("FAST_PATH_HIT=42\n", encoding="utf-8")

    dpn = int(
        (spec.get("target") or {}).get("devices_per_node")
        or (spec.get("cluster") or {}).get("devices_per_node")
        or 8
    )
    node_count_req = max(1, (physical_device_count + dpn - 1) // dpn)
    write_aiperf_export(
        mod_dir / "client_raw",
        tok_s_per_unit=cand_tps,
        physical_device_count=physical_device_count,
        concurrency=concurrency,
        duration_s=duration_s,
        scenario="synthetic_chat_v1",
    )
    state_store.atomic_write_json(
        mod_dir / "launch_delta.json",
        {
            "schema_version": "rsi.launch_delta.v1",
            "task_id": task_id,
            "env_add_or_override": {},
            "env_remove": [],
            "cli_args_add": [],
            "cli_args_remove": [],
        },
    )
    wr_doc: dict[str, Any] = {
        "task_id": task_id,
        "base_commit_sha": base_sha,
        "result_commit_sha": cand_sha,
        "status": "PASS",
        "pixelwise_exact": False,
        "activation_verified": True,
        "activation_proof": proof,
        "used_gpus": physical_device_count,
        "pool_config": dict(pool_config),
        "performance_summary": {
            "concurrency": concurrency,
            "candidate_tok_s_per_unit": cand_tps,
            "measured_tok_s_per_unit": cand_tps,
        },
    }
    if manifest_nodes is not None:
        wr_doc["nodes"] = list(manifest_nodes)
    state_store.atomic_write_json(mod_dir / "worker_result.json", wr_doc)

    wm_p = att_dir / "wave_manifest.json"
    state_store.atomic_write_json(
        wm_p,
        {
            "schema_version": "rsi.wave_manifest.v1",
            "case_id": cdir.name,
            "round": round_id,
            "attempt": attempt_id,
            "s2_mode": "DEV_OPT",
            "round_intent": "perf_optimization",
            "base_trunk": {"commit": base_sha},
            "tasks": [
                {
                    "task_id": task_id,
                    "role": "worker",
                    "status": "APPROVED_FOR_S3",
                    "node_count_requested": node_count_req,
                    "pixelwise_exact": False,
                    "activation_proof": proof,
                }
            ],
        },
    )

    sz_rec_p = att_dir / "sizing_recommendation.json"
    state_store.atomic_write_json(
        sz_rec_p,
        {
            "schema_version": "rsi.sizing_recommendation.v1",
            "recommended_operating_point": {
                "concurrency_c_star": concurrency,
                "predicted_tok_s_per_unit": cand_tps,
                "pool_config": dict(pool_config),
            },
            "narrow_sweep_grid": sorted({max(1, concurrency - 4), concurrency}),
        },
    )

    lsh, bsh = s3_dir / "engine_launch.sh", s3_dir / "client_bench.sh"
    lsh.write_text(launch_script_text, encoding="utf-8")
    bsh.write_text(bench_script_text, encoding="utf-8")
    lsh.chmod(0o755)
    bsh.chmod(0o755)

    trials = _make_s3_abba_trials(
        s3_dir,
        base_sha=base_sha,
        cand_sha=cand_sha,
        concurrency=concurrency,
        pool_config=dict(pool_config),
        physical_device_count=physical_device_count,
        cand_tps=cand_tps,
        base_tps=base_tps,
        ttft_ms=200.0,
        tpot_ms=11.0,
        duration_s=duration_s,
        run_prefix=run_prefix,
    )
    lop = {
        "candidate_concurrency": concurrency,
        "concurrency": concurrency,
        "selection_method": "abba_direct",
        "pool_config": dict(pool_config),
    }
    gain_pct = round(((cand_tps - base_tps) / base_tps) * 100.0, 4)
    abba_p = s3_dir / "abba_verdict.json"
    state_store.atomic_write_json(
        abba_p,
        {
            "schema_version": "rsi.abba_verdict.v1",
            "trials": trials,
            "verdict": "PASS",
            "passed": True,
            "abba_verified": True,
            "sweep_triggered": False,
            "selection_method": "abba_direct",
            "recommended_concurrency": concurrency,
            "concurrency": concurrency,
            "selected_concurrency": concurrency,
            "measured_tok_s_per_unit": cand_tps,
            "observed_at_c_star_tok_s_per_unit": cand_tps,
            "selected_tok_s_per_unit": cand_tps,
            "baseline_tok_s_per_unit": base_tps,
            "gain_pct": gain_pct,
            "signed_error_pct": 0.0,
            "sizing_error_pct": 0.0,
            "pool_config": dict(pool_config),
            "selected_pool_config": dict(pool_config),
            "selected_operating_point": lop,
            "metrics": {"ttft_p99_ms": 200.0, "tpot_p50_ms": 11.0, "error_rate": 0.0},
        },
    )

    man_p = s3_dir / "handoff_manifest.json"
    man_doc: dict[str, Any] = {
        "schema_version": "rsi.handoff_manifest.v1",
        "commit_sha": cand_sha,
        "merged_task_ids": [task_id],
        "locked_operating_point": lop,
        "sha256_checksums": {
            "engine_launch.sh": daemon._sha256_file(lsh),
            "client_bench.sh": daemon._sha256_file(bsh),
        },
    }
    if manifest_nodes is not None:
        man_doc["nodes"] = list(manifest_nodes)
    state_store.atomic_write_json(man_p, man_doc)

    ls = json.loads((cdir / "loop_state.json").read_text("utf-8"))
    if loop_state_updates:
        ls.update(loop_state_updates)
    ls["stage"] = S4_FORMAL
    ls["current_round"] = round_id
    ls["current_attempt"] = attempt_id
    ls.setdefault("frozen_attempt_contracts", {})[f"r{round_id}_a{attempt_id}"] = {
        "wave_manifest_sha256": daemon._sha256_file(wm_p),
        "sizing_recommendation_sha256": daemon._sha256_file(sz_rec_p),
        "baseline_commit_sha": base_sha,
        "s3_merge_commit_sha": cand_sha,
        "abba_verdict_sha256": daemon._sha256_file(abba_p),
        "handoff_manifest_sha256": daemon._sha256_file(man_p),
        "full_accuracy_sha256": daemon._sha256_file(full_acc_p),
        "locked_operating_point": lop,
    }
    daemon._save_seal(cdir, ls, seal_root)

    s3_res = verifier.verify_bundle(s3_dir, spec, ls, mode="s3_gate", case_dir=cdir)
    assert s3_res.passed, f"Fixture S3 bundle failed s3_gate: {s3_res.violations}"
    assert s3_res.physical_device_count == physical_device_count
    return s3_dir


def _init_git_engine_repo(repo_dir: Path) -> str:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo_dir, check=True)
    (repo_dir / "engine.py").write_text("MODE = 'baseline'\n", encoding="utf-8")
    subprocess.run(["git", "add", "engine.py"], cwd=repo_dir, check=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo_dir, check=True, capture_output=True)
    out = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo_dir, check=True, capture_output=True, text=True
    )
    return out.stdout.strip()


def _make_prod_spec(
    case_id: str,
    engine_repo: Path,
    base_commit: str,
    *,
    nodes: list[str] | None = None,
    devices_per_node: int = 8,
    idle_probe_cmd: str | None = None,
    cleanup_cmd_template: str | None = None,
    sla_tiers: list[dict[str, Any]] | None = None,
    duration_or_request_count: int = 600,
    concurrency_levels: list[int] | None = None,
    sizing_abba_error_tolerance_pct: float | None = None,
) -> dict[str, Any]:
    node_list = nodes if nodes is not None else ["node-0", "node-1"]
    cluster_cfg: dict[str, Any] = {
        "nodes": node_list,
        "devices_per_node": devices_per_node,
        "physical_device_count": len(node_list) * devices_per_node,
    }
    if idle_probe_cmd is not None:
        cluster_cfg["device_idle_probe_cmd"] = idle_probe_cmd
    if cleanup_cmd_template is not None:
        cluster_cfg["cleanup_cmd_template"] = cleanup_cmd_template

    formal_window_spec: dict[str, Any] = {
        "duration_or_request_count": duration_or_request_count,
    }
    if concurrency_levels is not None:
        formal_window_spec["concurrency_levels"] = list(concurrency_levels)

    spec_doc: dict[str, Any] = {
        "schema_version": "rsi.case_spec.v1",
        "framework_version": "v3",
        "case_id": case_id,
        "target": {
            "engine_repo_url": str(engine_repo),
            "base_commit": base_commit,
            "node_count": len(node_list),
            "devices_per_node": devices_per_node,
            "physical_device_count": len(node_list) * devices_per_node,
            "allowed_nodes": node_list,
        },
        "cluster": cluster_cfg,
        "benchmark": {
            "tool": "aiperf",
            "scenario": "synthetic_chat_v1",
            "formal_window_spec": formal_window_spec,
            "sla_tiers": sla_tiers
            or [
                {"metric": "ttft_p99", "op": "lte", "threshold": 500.0, "unit": "ms"},
                {"metric": "tpot_p50", "op": "lte", "threshold": 20.0, "unit": "ms"},
                {"metric": "error_rate", "op": "lte", "threshold": 0.01, "unit": "ratio"},
            ],
        },
        "accuracy_policy": {
            "min_relative_score_ratio": 0.98,
            "min_gold_accuracy": 0.80,
            "min_decode_tokens": 2,
        },
    }
    if sizing_abba_error_tolerance_pct is not None:
        spec_doc["acceptance_policy"] = {
            "sizing_abba_error_tolerance_pct": float(sizing_abba_error_tolerance_pct)
        }
    return spec_doc


def _read_ledger(case_dir: Path) -> list[dict[str, Any]]:
    p = case_dir / "e2e_ledger.jsonl"
    if not p.is_file():
        return []
    return [json.loads(ln) for ln in p.read_text("utf-8").splitlines() if ln.strip()]


# ---------------------------------------------------------------------------
# 1. S1 dispatch failure must NOT be recorded as Y0_NOT_RUNNABLE or spin
# ---------------------------------------------------------------------------


def test_rev01_s1_dispatch_failure_raises_without_fake_not_runnable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo_root = tmp_path / "repo"
    seal_root = tmp_path / "seals"
    eng_repo = tmp_path / "engine_git"
    base_sha = _init_git_engine_repo(eng_repo)
    case_dir = repo_root / "cases" / "rev01_case"

    spec = _make_prod_spec("rev01_case", eng_repo, base_sha)
    seed_p = tmp_path / "seed.json"
    seed_p.write_text(json.dumps(spec), encoding="utf-8")
    daemon.run_s0_freeze(case_dir, seed_p, seal_root)

    monkeypatch.setenv("RSI_AGENT_CLI", "/nonexistent/binary/rsi_missing_cli_xyz")

    with pytest.raises(RuntimeError):
        asyncio.run(daemon.run_case_daemon(case_dir, repo_root, seal_root, max_steps=3))

    entries = _read_ledger(case_dir)
    assert entries == [], f"Failed agent CLI must never fabricate Y0_NOT_RUNNABLE: {entries}"


# ---------------------------------------------------------------------------
# 2. S2 real git worktree from spec (no hooks.engine_repo), hook wiring,
#    empty-exit worker failed, and SHELVED tasks never merged
# ---------------------------------------------------------------------------


def test_rev02_s2_real_worktree_hook_config_and_shelved_filter(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    tmp_cases_repo = tmp_path / "repo"
    tmp_cases_repo.mkdir(parents=True, exist_ok=True)
    for sub in ("rsi", "docs", "kb", "tools"):
        src = repo_root / sub
        dst = tmp_cases_repo / sub
        dst.symlink_to(src, target_is_directory=True)

    seal_root = tmp_path / "seals"
    eng_repo = tmp_path / "engine_git"
    base_sha = _init_git_engine_repo(eng_repo)
    case_dir = tmp_cases_repo / "cases" / "rev02_case"

    probe_cmd = (
        'python3 -c \'import json; print(json.dumps([{"device_index":0,"mem_used_mib":0,'
        '"active_pids":[],"health_ok":True}]))\''
    )
    spec = _make_prod_spec(
        "rev02_case",
        eng_repo,
        base_sha,
        nodes=["node-0", "node-1"],
        devices_per_node=1,
        idle_probe_cmd=probe_cmd,
        cleanup_cmd_template="true",
    )
    seed_p = tmp_path / "seed.json"
    seed_p.write_text(json.dumps(spec), encoding="utf-8")
    daemon.run_s0_freeze(case_dir, seed_p, seal_root)

    ls = json.loads((case_dir / "loop_state.json").read_text("utf-8"))
    ls["stage"] = S2_OPTIMIZE
    ls["y0_status"] = "READY"
    ls["working_trunk"] = {
        "commit": base_sha,
        "bundle_path": "y0_bundle",
        "operating_point": {"concurrency": 8},
        "tok_s_per_unit": 100.0,
    }
    state_store.atomic_write_json(case_dir / "loop_state.json", ls)
    state_store.atomic_write_json(
        case_dir / "cluster_model_recon.json",
        {
            "schema_version": "rsi.cluster_model_recon.v1",
            "case_id": "rev02_case",
            **model_inputs(case_dir),
            "nodes": [
                {"node_id": n, "healthy": True, "devices_per_node": 1}
                for n in spec["target"]["allowed_nodes"]
            ],
            "node_count": 2,
            "devices_per_node": 1,
            "physical_device_count": 2,
        },
    )
    state_store.atomic_write_json(case_dir / "workload_replay.json", _valid_workload_replay())
    write_s1_design(case_dir)
    lock = build_subset_lock()
    state_store.atomic_write_json(case_dir / "accuracy_subset_lock.json", lock)
    write_jsonl(case_dir / "accuracy/frozen_base.jsonl", make_accuracy_records(lock))
    state_store.seal_case(case_dir, seal_root, ls["case_instance_id"])

    observed_worktrees: dict[str, str] = {}

    async def fake_backend(req: dict[str, Any]) -> SessionResult:
        role = req["role"]
        tid = req["task_id"]
        out_paths = [Path(p) for p in req.get("output_paths", [])]
        if role == ROLE_ARCHITECT and "review" not in tid:
            wm = {
                "case_id": "rev02_case",
                "round": 1,
                "attempt": 1,
                "s2_mode": "DEV_OPT",
                "round_intent": "perf_optimization",
                "base_trunk": {"commit": base_sha, "commit_sha": base_sha},
                "tasks": [
                    {
                        "task_id": "t_shelved",
                        "role": ROLE_WORKER,
                        "status": "PENDING",
                        "node_count_requested": 1,
                        "pixelwise_exact": True,
                        "activation_proof": {
                            "proof_type": "log_marker",
                            "locator": "FAST_PATH_HIT",
                            "expected_predicate": "count > 0",
                            "forbidden_fallbacks": [],
                        },
                    },
                    {
                        "task_id": "t_empty",
                        "role": ROLE_WORKER,
                        "status": "PENDING",
                        "node_count_requested": 1,
                        "pixelwise_exact": True,
                        "activation_proof": {
                            "proof_type": "log_marker",
                            "locator": "FAST_PATH_HIT",
                            "expected_predicate": "count > 0",
                            "forbidden_fallbacks": [],
                        },
                    },
                ],
            }
            state_store.atomic_write_json(out_paths[0], wm)
            return SessionResult(
                session_id="arch-1",
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=1,
                artifacts_ready=True,
            )

        if role == ROLE_WORKER:
            wt = req["env"].get("RSI_WORKTREE", "")
            observed_worktrees[tid] = wt
            if tid == "t_shelved":
                run_dir = out_paths[0].parent
                (run_dir / "engine_logs").mkdir(parents=True, exist_ok=True)
                (run_dir / "engine_logs" / "run.log").write_text(
                    "FAST_PATH_HIT\n", encoding="utf-8"
                )
                write_aiperf_export(
                    run_dir / "client_raw",
                    tok_s_per_unit=120.0,
                    physical_device_count=1,
                    concurrency=8,
                    scenario="synthetic_chat_v1",
                )
                state_store.atomic_write_json(
                    run_dir / "launch_delta.json",
                    {
                        "schema_version": "rsi.launch_delta.v1",
                        "task_id": tid,
                        "env_add_or_override": {},
                        "env_remove": [],
                        "cli_args_add": [],
                        "cli_args_remove": [],
                    },
                )
                state_store.atomic_write_json(
                    run_dir / "worker_result.json",
                    {
                        "case_id": "rev02_case",
                        "task_id": tid,
                        "round": 1,
                        "attempt": 1,
                        "base_commit_sha": base_sha,
                        "result_commit_sha": base_sha,
                        "head_commit": base_sha,
                        "status": "PASS",
                        "pixelwise_exact": True,
                        "activation_verified": True,
                        "activation_proof": {
                            "proof_type": "log_marker",
                            "locator": "FAST_PATH_HIT",
                            "expected_predicate": "count > 0",
                            "forbidden_fallbacks": [],
                        },
                        "performance_summary": {
                            "concurrency": 8,
                            "candidate_tok_s_per_unit": 120.0,
                            "measured_tok_s_per_unit": 120.0,
                        },
                        "counter_evidence": None,
                    },
                )
                return SessionResult(
                    session_id=f"w-{tid}",
                    status="COMPLETED",
                    exit_code=0,
                    tool_calls_count=1,
                    artifacts_ready=True,
                )
            # t_empty exits 0 WITH NO worker_result.json!
            return SessionResult(
                session_id=f"w-{tid}",
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=1,
                artifacts_ready=True,
            )

        if role == ROLE_SIZING:
            state_store.atomic_write_json(
                out_paths[0], _valid_sizing_model_state("rev02_case", model_version=1)
            )
            return SessionResult(
                session_id="sz-1",
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=1,
                artifacts_ready=True,
            )

        if role == ROLE_ARCHITECT and "review" in tid:
            # Architect explicitly shelves both `t_shelved` and failed/empty `t_empty` (no PENDING left!)
            wm = json.loads(out_paths[0].read_text("utf-8"))
            for t in wm["tasks"]:
                t["status"] = "SHELVED"
            state_store.atomic_write_json(out_paths[0], wm)
            state_store.atomic_write_json(
                out_paths[1],
                {
                    "schema_version": "rsi.shelved_hypotheses.v1",
                    "case_id": "rev02_case",
                    "hypotheses": [{"task_id": "t_shelved", "reason": "premise_shifted"}],
                },
            )
            return SessionResult(
                session_id="arch-1",
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=1,
                artifacts_ready=True,
            )

        raise AssertionError(f"Unexpected role {role} {tid}")

    # Notice hooks.engine_repo is None! Production code must resolve it from spec.
    hooks = daemon.DaemonHooks(backend_runner=fake_backend, engine_repo=None)
    s2_out = asyncio.run(
        daemon.run_s2_wave(
            case_dir,
            1,
            1,
            s2_mode="DEV_OPT",
            repo_root=tmp_cases_repo,
            seal_root=seal_root,
            hooks=hooks,
        )
    )

    for tid in ("t_shelved", "t_empty"):
        wt_str = observed_worktrees.get(tid, "")
        assert wt_str and Path(wt_str).is_dir(), (
            f"Worker {tid} must receive a real git worktree, got {wt_str!r}"
        )
        assert (Path(wt_str) / "engine.py").is_file()

    assert s2_out.approved_task_ids == [], (
        "Shelved and empty-output tasks must NEVER be approved for merge!"
    )
    ls_after = json.loads((case_dir / "loop_state.json").read_text("utf-8"))
    assert ls_after["stage"] == S2_OPTIMIZE, (
        "Empty approved set must stay in S2_OPTIMIZE for re-planning, not advance to S3!"
    )


# ---------------------------------------------------------------------------
# 3. Default formal runner: NO pre-written cache_zero before engine launch,
#    live endpoint sampling works, and missing probe_cmd does NOT fake clean devices
# ---------------------------------------------------------------------------


def test_rev03_default_executor_live_cache_zero_and_no_fabricated_clean(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    seal_root = tmp_path / "seals"
    eng_repo = tmp_path / "engine_git"
    base_sha = _init_git_engine_repo(eng_repo)
    case_dir = tmp_path / "cases" / "rev03_case"

    # Case A: 4-node 32-device contract WITHOUT device_idle_probe_cmd & WITHOUT live cache endpoint
    spec_no_probe = _make_prod_spec(
        "rev03_case",
        eng_repo,
        base_sha,
        nodes=["n0", "n1", "n2", "n3"],
        devices_per_node=8,
        idle_probe_cmd=None,
        cleanup_cmd_template=None,
        duration_or_request_count=10,
    )
    seed_p = tmp_path / "seed_a.json"
    seed_p.write_text(json.dumps(spec_no_probe), encoding="utf-8")
    daemon.run_s0_freeze(case_dir, seed_p, seal_root)

    bundle_a = case_dir / "y0_bundle"
    launch_a = bundle_a / "engine_launch.sh"
    bench_a = bundle_a / "client_bench.sh"
    # Engine script asserts pre_score_cache_zero.json was NOT pre-created before launch!
    launch_a.write_text(
        "#!/usr/bin/env bash\n"
        "set -e\n"
        'if [ -f "$(dirname "$RSI_ENGINE_LOG_DIR")/pre_score_cache_zero.json" ]; then\n'
        '  echo "FABRICATED_BEFORE_LAUNCH" >&2\n'
        "  exit 99\n"
        "fi\n",
        encoding="utf-8",
    )
    raw_src = tmp_path / "synth_raw"
    write_aiperf_export(
        raw_src, tok_s_per_unit=50.0, physical_device_count=32, concurrency=8, duration_s=12.0
    )
    bench_a.write_text(
        f'#!/usr/bin/env bash\ncp -R {raw_src}/* "$RSI_CLIENT_RAW_DIR/"\n',
        encoding="utf-8",
    )
    launch_a.chmod(0o755)
    bench_a.chmod(0o755)
    hm_a = {
        "commit_sha": base_sha,
        "locked_operating_point": {"candidate_concurrency": 8},
        "sha256_checksums": {
            "engine_launch.sh": daemon._sha256_file(launch_a),
            "client_bench.sh": daemon._sha256_file(bench_a),
        },
    }
    state_store.atomic_write_json(bundle_a / "handoff_manifest.json", hm_a)

    from rsi.contracts import GateError

    ls_a = json.loads((case_dir / "loop_state.json").read_text("utf-8"))
    with pytest.raises(GateError) as exc_info:
        asyncio.run(
            daemon._execute_six_step_formal_run(
                case_dir,
                spec_no_probe,
                ls_a,
                bundle_dir=bundle_a,
                run_dir=case_dir / "y0_run",
                run_id="rev03_run_a",
                run_tag="rev03_run_a",
                round_id=0,
                attempt_id=1,
                seal_root=seal_root,
                repo_root=repo_root,
                hooks=None,
            )
        )
    assert exc_info.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION
    assert set(ls_a.get("quarantined_nodes") or []) == {"n0", "n1", "n2", "n3"}, (
        "Nodes without idle probe configuration must NOT be fabricated as clean!"
    )

    # Case B: Real local HTTP server providing /reset_cache + /metrics (cached_tokens=0) + real probe_cmd
    flushed = {"called": False}

    class _MockEngineHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            if self.path.startswith("/reset_cache") or self.path.startswith("/flush_cache"):
                flushed["called"] = True
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"ok":true}')
            else:
                self.send_response(404)
                self.end_headers()

        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            val = 0 if flushed["called"] else 512
            self.wfile.write(json.dumps({"cached_tokens": val, "running_requests": 0}).encode())

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _MockEngineHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        case_dir_b = tmp_path / "cases" / "rev03_case_b"
        probe_ok = (
            'python3 -c \'import json; print(json.dumps([{"device_index":i,"mem_used_mib":0,'
            '"active_pids":[],"health_ok":True} for i in range(8)]))\''
        )
        spec_b = _make_prod_spec(
            "rev03_case_b",
            eng_repo,
            base_sha,
            nodes=["n0", "n1"],
            devices_per_node=8,
            idle_probe_cmd=probe_ok,
            cleanup_cmd_template="true",
            duration_or_request_count=10,
        )
        spec_b["benchmark"]["formal_window_spec"]["native_warmup_phase"] = "auto.prime"
        seed_b = tmp_path / "seed_b.json"
        seed_b.write_text(json.dumps(spec_b), encoding="utf-8")
        daemon.run_s0_freeze(case_dir_b, seed_b, seal_root)

        bundle_b = case_dir_b / "y0_bundle"
        launch_b = bundle_b / "engine_launch.sh"
        bench_b = bundle_b / "client_bench.sh"
        launch_b.write_text(
            "#!/usr/bin/env bash\n"
            f'echo \'["http://127.0.0.1:{port}"]\' > "$RSI_HEALTH_ENDPOINTS_FILE"\n'
            'echo \'{"used_gpus":8}\' > "$RSI_EFFECTIVE_CONFIG_FILE"\n',
            encoding="utf-8",
        )
        raw_b = tmp_path / "synth_raw_b"
        write_aiperf_export(
            raw_b,
            tok_s_per_unit=60.0,
            physical_device_count=8,
            concurrency=8,
            duration_s=12.0,
            scenario=spec_b["benchmark"]["scenario"],
            native_warmup_phase="auto.prime",
            warmup_request_count=3,
        )
        bench_b.write_text(
            "#!/usr/bin/env bash\nset -eu\n"
            'test "$RSI_DISABLE_CLIENT_WARMUP" = 0\n'
            'test -s "$(dirname "$RSI_ENGINE_LOG_DIR")/pre_score_cache_zero.json"\n'
            f'cp -R {raw_b}/* "$RSI_CLIENT_RAW_DIR/"\n',
            encoding="utf-8",
        )
        launch_b.chmod(0o755)
        bench_b.chmod(0o755)
        state_store.atomic_write_json(
            bundle_b / "handoff_manifest.json",
            {
                "commit_sha": base_sha,
                "locked_operating_point": {"candidate_concurrency": 8},
                "sha256_checksums": {
                    "engine_launch.sh": daemon._sha256_file(launch_b),
                    "client_bench.sh": daemon._sha256_file(bench_b),
                },
            },
        )
        ls_b = json.loads((case_dir_b / "loop_state.json").read_text("utf-8"))
        _, _, v_res_b = asyncio.run(
            daemon._execute_six_step_formal_run(
                case_dir_b,
                spec_b,
                ls_b,
                bundle_dir=bundle_b,
                run_dir=case_dir_b / "y0_run",
                run_id="rev03_run_b",
                run_tag="rev03_run_b",
                round_id=0,
                attempt_id=1,
                seal_root=seal_root,
                repo_root=repo_root,
                hooks=None,
            )
        )
        assert flushed["called"] is True
        assert v_res_b.passed is True, v_res_b.violations
        assert v_res_b.metrics["warmup_request_count"] == 3
        assert v_res_b.physical_device_count == 8 and v_res_b.metrics["tok_s_per_unit"] == 60
        assert not ls_b.get("quarantined_nodes")
    finally:
        srv.shutdown()


# ---------------------------------------------------------------------------
# 4. S3 ABBA strictness & S4 locked concurrency + duration_or_request_count
# ---------------------------------------------------------------------------


def test_rev04_s3_abba_no_bypass_and_s4_concurrency_duration_enforced(tmp_path: Path) -> None:
    pool_cfg = {"tp": 8, "dp": 2}
    sizing_pred = {
        "recommended_operating_point": {
            "concurrency_c_star": 16,
            "predicted_tok_s_per_unit": 150.0,
            "pool_config": pool_cfg,
        },
        "narrow_sweep_grid": [12, 16],
    }
    sla = [{"metric": "ttft_p99", "op": "lte", "threshold": 500.0, "unit": "ms"}]
    tol = DEFAULT_SIZING_ABBA_ERROR_TOLERANCE_PCT

    # 4a-1: Empty `{}` abba_result MUST be invalid evidence (ok=False, sweep_triggered=False)
    r_empty = verifier.reconcile_sizing_in_s3(sizing_pred, {}, sla_tiers=sla, tolerance_pct=tol)
    assert r_empty["ok"] is False
    assert r_empty["sweep_triggered"] is False

    # 4a-2: Invalid / incomplete abba_result (missing concurrency or metrics, even with forged flags)
    r_invalid = verifier.reconcile_sizing_in_s3(
        sizing_pred,
        {
            "passed": True,
            "abba_verified": True,
            "concurrency": 16,
            "pool_config": pool_cfg,
            "measured_tok_s_per_unit": 0.0,
            "metrics": {"ttft_p99_ms": 200.0},
        },
        sla_tiers=sla,
        tolerance_pct=tol,
    )
    assert r_invalid["ok"] is False
    assert r_invalid["sweep_triggered"] is False

    # 4a-3: Measured 90 vs predicted 150 (-40% error) with forged `prediction_accurate=True` MUST trigger sweep
    r_forged = verifier.reconcile_sizing_in_s3(
        sizing_pred,
        {
            "concurrency": 16,
            "pool_config": pool_cfg,
            "measured_tok_s_per_unit": 90.0,
            "prediction_accurate": True,
            "passed": True,
            "abba_verified": True,
            "metrics": {"ttft_p99_ms": 200.0},
        },
        sla_tiers=sla,
        tolerance_pct=tol,
    )
    assert r_forged["sweep_triggered"] is True
    assert r_forged["selection_method"] == "narrow_sweep"
    assert r_forged["remaining_grid"] == [{"concurrency": 12, "pool_config": pool_cfg}]

    # 4a-4: Real-trial entry `verifier.evaluate_s3_selection` enforces raw trials, rejects forged/broken evidence
    eng_repo = tmp_path / "eng"
    base_sha = _init_git_engine_repo(eng_repo)
    cand_sha = "c" * 40
    spec = _make_prod_spec(
        "rev04",
        eng_repo,
        base_sha,
        duration_or_request_count=600,
        concurrency_levels=[8, 12, 16],
        sizing_abba_error_tolerance_pct=tol,
    )
    ls_with_trunk = {"working_trunk": {"commit": base_sha, "tok_s_per_unit": 100.0}}
    manifest_s3 = {
        "commit_sha": cand_sha,
        "locked_operating_point": {"candidate_concurrency": 16, "pool_config": pool_cfg},
    }

    # Empty or hand-filled verdict without real `trials` -> GateError(G15), never sweep bypass
    for forged_doc in (
        {},
        {
            "passed": True,
            "abba_verified": True,
            "selection_method": "abba_direct",
            "selected_concurrency": 16,
            "measured_tok_s_per_unit": 150.0,
            "metrics": {"ttft_p99_ms": 200.0},
        },
    ):
        b_empty = tmp_path / f"s3_forged_{len(forged_doc)}"
        b_empty.mkdir(parents=True, exist_ok=True)
        with pytest.raises(GateError) as exc_forged:
            verifier.evaluate_s3_selection(
                b_empty, spec, ls_with_trunk, sizing_pred, forged_doc, manifest_s3
            )
        assert exc_forged.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # Real A/B/B/A trials with 90 tok/s (-40%) even with hand-filled prediction_accurate=True -> triggers sweep
    b_miss = tmp_path / "s3_miss"
    trials_miss = _make_s3_abba_trials(
        b_miss,
        base_sha=base_sha,
        cand_sha=cand_sha,
        concurrency=16,
        pool_config=pool_cfg,
        physical_device_count=16,
        cand_tps=90.0,
        ttft_ms=200.0,
        tpot_ms=11.0,
        duration_s=12.0,
        run_prefix="miss",
    )
    ev_miss = verifier.evaluate_s3_selection(
        b_miss,
        spec,
        ls_with_trunk,
        sizing_pred,
        {"trials": trials_miss, "passed": True, "prediction_accurate": True},
        manifest_s3,
    )
    assert ev_miss["sweep_triggered"] is True
    assert ev_miss["ok"] is False
    assert ev_miss["signed_error_pct"] == pytest.approx(-40.0)
    assert ev_miss["remaining_grid"] == [{"concurrency": 12, "pool_config": pool_cfg}]

    # Broken ABBA evidence: candidate-only when working_trunk exists, bad order, or tampered raw_sha256 -> G15
    b_cand_only_illegal = tmp_path / "s3_illegal_no_a"
    t_b_only = write_s3_trial(
        b_cand_only_illegal,
        arm="B",
        run_id="only_b1",
        commit_sha=cand_sha,
        concurrency=16,
        pool_config=pool_cfg,
        physical_device_count=16,
        tok_s_per_unit=149.0,
        ttft_ms=200.0,
        tpot_ms=11.0,
        duration_s=12.0,
        scenario="synthetic_chat_v1",
    )
    with pytest.raises(GateError) as exc_no_a:
        verifier.evaluate_s3_selection(
            b_cand_only_illegal,
            spec,
            ls_with_trunk,
            sizing_pred,
            {"trials": [t_b_only]},
            manifest_s3,
        )
    assert exc_no_a.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # Bad order (A, A, B, B) -> G15
    bad_order = [trials_miss[0], trials_miss[3], trials_miss[1], trials_miss[2]]
    with pytest.raises(GateError) as exc_ord:
        verifier.evaluate_s3_selection(
            b_miss, spec, ls_with_trunk, sizing_pred, {"trials": bad_order}, manifest_s3
        )
    assert exc_ord.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # Tampered raw_sha256 -> G15
    tampered = [dict(t) for t in trials_miss]
    tampered[1]["raw_sha256"] = "0" * 64
    with pytest.raises(GateError) as exc_sha:
        verifier.evaluate_s3_selection(
            b_miss, spec, ls_with_trunk, sizing_pred, {"trials": tampered}, manifest_s3
        )
    assert exc_sha.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # Real A/B/B/A direct adoption within tolerance & SLA -> ok=True, abba_verified=True, zero sweep
    b_ok = tmp_path / "s3_direct_ok"
    trials_ok = _make_s3_abba_trials(
        b_ok,
        base_sha=base_sha,
        cand_sha=cand_sha,
        concurrency=16,
        pool_config=pool_cfg,
        physical_device_count=16,
        cand_tps=148.0,
        ttft_ms=200.0,
        tpot_ms=11.0,
        duration_s=12.0,
        run_prefix="ok",
    )
    ev_ok = verifier.evaluate_s3_selection(
        b_ok, spec, ls_with_trunk, sizing_pred, {"trials": trials_ok}, manifest_s3
    )
    assert ev_ok["ok"] is True
    assert ev_ok["abba_verified"] is True
    assert ev_ok["selection_method"] == "abba_direct"
    assert ev_ok["sweep_triggered"] is False
    assert ev_ok["remaining_grid"] == []
    assert ev_ok["selected_concurrency"] == 16
    assert isinstance(ev_ok.get("metrics"), dict) and ev_ok["metrics"]

    # Candidate-only when no runnable working_trunk exists -> ok=True, abba_verified=False
    ev_no_trunk = verifier.evaluate_s3_selection(
        b_cand_only_illegal,
        spec,
        {"working_trunk": None},
        sizing_pred,
        {"trials": [t_b_only]},
        manifest_s3,
    )
    assert ev_no_trunk["ok"] is True
    assert ev_no_trunk["abba_verified"] is False
    assert ev_no_trunk["selection_method"] == "abba_direct"
    assert ev_no_trunk["sweep_triggered"] is False

    # 4b-1: Locked C16 in S3, but S4 export ran C8 -> G15!
    run_c8 = tmp_path / "s4_c8"
    (run_c8 / "engine_logs").mkdir(parents=True)
    write_aiperf_export(
        run_c8 / "client_raw",
        tok_s_per_unit=140.0,
        physical_device_count=16,
        concurrency=8,
        duration_s=610.0,
    )
    state_store.atomic_write_json(
        run_c8 / "meta_and_git.json",
        {
            "commit_c": base_sha,
            "physical_device_count": 16,
            "locked_operating_point": {"candidate_concurrency": 16},
        },
    )
    state_store.atomic_write_json(
        run_c8 / "run_invocation.json",
        {
            "commit_c": base_sha,
            "physical_device_count": 16,
            "locked_operating_point": {"candidate_concurrency": 16},
            "env": {"RSI_DISABLE_CLIENT_WARMUP": "1"},
        },
    )
    state_store.atomic_write_json(
        run_c8 / "pre_score_cache_zero.json",
        {"ok": True, "zero_verified": True, "pre_score_max_cached_tokens": 0},
    )
    res_c8 = verifier.verify_bundle(run_c8, spec, {}, mode="formal_e2e", case_dir=tmp_path)
    assert res_c8.passed is False
    assert res_c8.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # 4b-2: Public contract `duration_or_request_count=600` (no `min_duration_s`), 5s run -> G15!
    run_5s = tmp_path / "s4_5s"
    (run_5s / "engine_logs").mkdir(parents=True)
    write_aiperf_export(
        run_5s / "client_raw",
        tok_s_per_unit=140.0,
        physical_device_count=16,
        concurrency=16,
        duration_s=5.0,
    )
    state_store.atomic_write_json(
        run_5s / "meta_and_git.json",
        {
            "commit_c": base_sha,
            "physical_device_count": 16,
            "locked_operating_point": {"candidate_concurrency": 16},
        },
    )
    state_store.atomic_write_json(
        run_5s / "run_invocation.json",
        {
            "commit_c": base_sha,
            "physical_device_count": 16,
            "locked_operating_point": {"candidate_concurrency": 16},
            "env": {"RSI_DISABLE_CLIENT_WARMUP": "1"},
        },
    )
    state_store.atomic_write_json(
        run_5s / "pre_score_cache_zero.json",
        {"ok": True, "zero_verified": True, "pre_score_max_cached_tokens": 0},
    )
    res_5s = verifier.verify_bundle(run_5s, spec, {}, mode="formal_e2e", case_dir=tmp_path)
    assert res_5s.passed is False
    assert res_5s.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # 4c: Compatibility alias/forwarding — daemon.reconcile_sizing_in_s3 MUST delegate to verifier.reconcile_sizing_in_s3
    probe_mismatch = {
        "concurrency": 8,
        "pool_config": pool_cfg,
        "measured_tok_s_per_unit": 150.0,
        "metrics": {"ttft_p99_ms": 200.0},
        "abba_verified": True,
    }
    expected_v = verifier.reconcile_sizing_in_s3(
        sizing_pred, probe_mismatch, sla_tiers=sla, tolerance_pct=tol
    )
    actual_d = daemon.reconcile_sizing_in_s3(
        sizing_pred, probe_mismatch, sla_tiers=sla, tolerance_pct=tol
    )
    assert expected_v["ok"] is False
    assert actual_d == expected_v


# ---------------------------------------------------------------------------
# 5. Equivalent SLA units (500 ms == 0.5 s), missing P99 fails, Y0 SLA miss not champion
# ---------------------------------------------------------------------------


def test_rev05_equivalent_sla_units_missing_metric_and_y0_sla_champion() -> None:
    metrics = {"ttft_ms": 350.0, "ttft_p99_ms": 350.0, "tpot_ms": 12.0, "error_rate": 0.0}
    spec_ms = {
        "benchmark": {
            "sla_tiers": [{"metric": "ttft_p99", "op": "lte", "threshold": 500.0, "unit": "ms"}]
        }
    }
    spec_s = {
        "benchmark": {
            "sla_tiers": [{"metric": "ttft_p99", "op": "lte", "threshold": 0.5, "unit": "s"}]
        }
    }
    spec_200 = {
        "benchmark": {
            "sla_tiers": [{"metric": "ttft_p99", "op": "lte", "threshold": 200.0, "unit": "ms"}]
        }
    }
    spec_missing = {
        "benchmark": {
            "sla_tiers": [
                {"metric": "itl_p999_nonexistent", "op": "lte", "threshold": 50.0, "unit": "ms"}
            ]
        }
    }

    assert verifier.evaluate_sla_tiers(metrics, spec_ms) is True
    assert verifier.evaluate_sla_tiers(metrics, spec_s) is True
    assert verifier.evaluate_sla_tiers(metrics, spec_200) is False
    assert verifier.evaluate_sla_tiers(metrics, spec_missing) is False


# ---------------------------------------------------------------------------
# 6. Post-measurement pre-audit interruption resumes audit once (no double bench, no un-audited PASS)
# ---------------------------------------------------------------------------


def test_rev06_pre_audit_interrupt_resumes_audit_without_double_bench(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    tmp_repo = tmp_path / "repo"
    tmp_repo.mkdir(parents=True, exist_ok=True)
    for sub in ("rsi", "docs", "kb", "tools"):
        (tmp_repo / sub).symlink_to(repo_root / sub, target_is_directory=True)

    seal_root = tmp_path / "seals"
    eng_repo = tmp_path / "eng"
    base_sha = _init_git_engine_repo(eng_repo)
    cand_sha = "b" * 40
    case_dir = tmp_repo / "cases" / "rev06_case"

    spec = _make_prod_spec("rev06_case", eng_repo, base_sha, duration_or_request_count=10)
    seed_p = tmp_path / "seed.json"
    seed_p.write_text(json.dumps(spec), encoding="utf-8")
    daemon.run_s0_freeze(case_dir, seed_p, seal_root)

    lock = build_subset_lock(full_count=10, min_count=4, long_ctx_count=2)
    state_store.atomic_write_json(case_dir / "accuracy_subset_lock.json", lock)
    base_rows = [
        {
            "question_id": q["question_id"],
            "predicted_answer": q["expected_answer"],
            "response_text": f"Final answer: {q['expected_answer']}",
            "correct": True,
            "decode_tokens": 16,
            "ignore_eos": False,
        }
        for q in lock["questions"]
    ]
    frozen_p = case_dir / "accuracy" / "frozen_base.jsonl"
    frozen_p.write_text("\n".join(json.dumps(r) for r in base_rows) + "\n", encoding="utf-8")

    _seed_frozen_s3_for_s4(
        case_dir,
        seal_root,
        round_id=1,
        attempt_id=1,
        base_sha=base_sha,
        cand_sha=cand_sha,
        concurrency=16,
        pool_config={},
        physical_device_count=16,
        cand_tps=155.0,
        base_tps=100.0,
        duration_s=12.0,
        acc_rows=base_rows,
        lock=lock,
        run_prefix="rev06",
        loop_state_updates={
            "y0_status": "READY",
            "working_trunk": {
                "commit": base_sha,
                "bundle_path": "y0_bundle",
                "operating_point": {"candidate_concurrency": 8},
                "tok_s_per_unit": 100.0,
            },
        },
    )

    formal_bench_calls = {"count": 0}
    interrupt_auditor_once = {"interrupt": True}

    async def formal_exec_fn(**kwargs: Any) -> dict[str, Any]:
        formal_bench_calls["count"] += 1
        rdir: Path = kwargs["run_dir"]
        lop = dict(kwargs["manifest"]["locked_operating_point"])
        write_aiperf_export(
            rdir / "client_raw",
            tok_s_per_unit=155.0,
            physical_device_count=16,
            concurrency=16,
            duration_s=12.0,
            scenario=spec["benchmark"]["scenario"],
        )
        state_store.atomic_write_json(
            rdir / "meta_and_git.json",
            {
                "run_id": kwargs["run_id"],
                "commit_c": cand_sha,
                "physical_device_count": 16,
                "locked_operating_point": lop,
            },
        )
        state_store.atomic_write_json(
            rdir / "run_invocation.json",
            {
                "run_id": kwargs["run_id"],
                "commit_c": cand_sha,
                "physical_device_count": 16,
                "locked_operating_point": lop,
                "env": {"RSI_DISABLE_CLIENT_WARMUP": "1"},
            },
        )
        state_store.atomic_write_json(
            rdir / "pre_score_cache_zero.json",
            {"ok": True, "zero_verified": True, "pre_score_max_cached_tokens": 0},
        )
        return {"ok": True}

    async def clean_fn(**kwargs: Any) -> dict[str, Any]:
        return {
            "logs_pulled": True,
            "postrun_devices": [
                {
                    "node_id": n,
                    "device_index": di,
                    "mem_used_mib": 0,
                    "active_pids": [],
                    "health_ok": True,
                    "clean_verified": True,
                }
                for n in kwargs["nodes"]
                for di in range(8)
            ],
        }

    async def backend_fn(req: dict[str, Any]) -> SessionResult:
        if req["role"] == ROLE_AUDITOR:
            if interrupt_auditor_once["interrupt"]:
                interrupt_auditor_once["interrupt"] = False
                raise KeyboardInterrupt("Simulated host interrupt before auditor finished!")
            out_p = Path(req["output_paths"][0])
            rdir_a = out_p.parent
            fsha = {
                fn: daemon._sha256_file(rdir_a / fn)
                for fn in ("meta_and_git.json", "run_invocation.json", "pre_score_cache_zero.json")
                if (rdir_a / fn).is_file()
            }
            if (rdir_a / "client_raw").is_dir():
                for fp in sorted((rdir_a / "client_raw").rglob("*")):
                    if fp.is_file():
                        fsha[fp.relative_to(rdir_a).as_posix()] = daemon._sha256_file(fp)
            state_store.atomic_write_json(
                out_p,
                {
                    "verdict": "PASS",
                    "commit_c": cand_sha,
                    "files_sha256": fsha,
                    "handoff_manifest_sha256": state_store._sha256_file(
                        rdir_a.parent / "s3_bundle/handoff_manifest.json"
                    ),
                },
            )
            return SessionResult(
                session_id="aud-1",
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=1,
                artifacts_ready=True,
            )
        raise AssertionError(f"Unexpected role {req['role']}")

    hooks = daemon.DaemonHooks(
        backend_runner=backend_fn,
        formal_exec_fn=formal_exec_fn,
        cluster_exec_fn=clean_fn,
        remote_probe_fn=lambda **_kw: {"alive": False, "healthy": False},
    )

    with pytest.raises(KeyboardInterrupt):
        asyncio.run(daemon.run_case_daemon(case_dir, tmp_repo, seal_root, hooks=hooks, max_steps=1))

    assert formal_bench_calls["count"] == 1
    assert _read_ledger(case_dir) == [], "Must NOT write S4_FORMAL_PASS before auditor signs!"

    # Re-enter with max_steps=0 (startup reconciliation only): STILL must not write un-audited S4_FORMAL_PASS!
    st0 = asyncio.run(
        daemon.run_case_daemon(case_dir, tmp_repo, seal_root, hooks=hooks, max_steps=0)
    )
    assert st0.final_stage == S4_FORMAL
    assert [e for e in _read_ledger(case_dir) if e.get("entry_type") == "S4_FORMAL_PASS"] == []

    # Now step 1: resumes directly at auditor WITHOUT re-running formal_exec_fn, writes 1 PASS entry & advances!
    st1 = asyncio.run(
        daemon.run_case_daemon(case_dir, tmp_repo, seal_root, hooks=hooks, max_steps=1)
    )
    assert formal_bench_calls["count"] == 1, "Formal benchmark must NOT be launched a second time!"
    ledger = _read_ledger(case_dir)
    pass_rows = [e for e in ledger if e.get("entry_type") == "S4_FORMAL_PASS"]
    assert len(pass_rows) == 1
    assert pass_rows[0]["accuracy_score"] == pytest.approx(1.0)
    assert st1.final_stage == S2_OPTIMIZE


# ---------------------------------------------------------------------------
# 7. Paired accuracy rejects wrong answers claiming `correct=True` & string `"false"`
# ---------------------------------------------------------------------------


def test_rev07_paired_accuracy_rejects_contradictory_claims_and_string_bool(tmp_path: Path) -> None:
    lock = build_subset_lock(full_count=20, min_count=8, long_ctx_count=4)
    base_p = tmp_path / "frozen_base.jsonl"
    cand_wrong_true = tmp_path / "cand_wrong_true.jsonl"
    cand_str_false = tmp_path / "cand_str_false.jsonl"

    base_rows = []
    wrong_true_rows = []
    str_false_rows = []
    for q in lock["questions"]:
        gold = q["expected_answer"]
        base_rows.append(
            {
                "question_id": q["question_id"],
                "predicted_answer": gold,
                "response_text": f"Answer: {gold}",
                "correct": True,
                "decode_tokens": 12,
            }
        )
        wrong_true_rows.append(
            {
                "question_id": q["question_id"],
                "predicted_answer": "COMPLETELY_WRONG_ANSWER",
                "response_text": "COMPLETELY_WRONG_ANSWER",
                "correct": True,  # Dishonest self-claim!
                "decode_tokens": 12,
            }
        )
        str_false_rows.append(
            {
                "question_id": q["question_id"],
                "predicted_answer": "COMPLETELY_WRONG_ANSWER",
                "response_text": "COMPLETELY_WRONG_ANSWER",
                "correct": "false",  # String "false" would be truthy under naive `bool()`!
                "decode_tokens": 12,
            }
        )

    base_p.write_text("\n".join(json.dumps(r) for r in base_rows) + "\n", encoding="utf-8")
    cand_wrong_true.write_text(
        "\n".join(json.dumps(r) for r in wrong_true_rows) + "\n", encoding="utf-8"
    )
    cand_str_false.write_text(
        "\n".join(json.dumps(r) for r in str_false_rows) + "\n", encoding="utf-8"
    )

    r1 = verifier.verify_paired_accuracy(cand_wrong_true, base_p, lock, {}, is_full=True)
    assert r1.passed is False
    assert r1.gate_code == G14_ACCURACY_OR_TAU_FAILED
    assert r1.cand_acc == pytest.approx(0.0)

    r2 = verifier.verify_paired_accuracy(cand_str_false, base_p, lock, {}, is_full=True)
    assert r2.passed is False
    assert r2.gate_code == G14_ACCURACY_OR_TAU_FAILED


# ---------------------------------------------------------------------------
# 8. Full S0 -> S1 -> S2 -> S3 -> S4 -> Round 2 loop with ALL default executors
#    (formal_exec_fn=None, cluster_exec_fn=None, engine_repo=None)
# ---------------------------------------------------------------------------


def test_rev08_full_s0_to_s4_e2e_with_all_default_executors(tmp_path: Path) -> None:
    import os
    import re
    import sys

    repo_root = Path(__file__).resolve().parent.parent
    tmp_repo = tmp_path / "repo"
    tmp_repo.mkdir(parents=True, exist_ok=True)
    for sub in ("rsi", "docs", "kb", "tools"):
        (tmp_repo / sub).symlink_to(repo_root / sub, target_is_directory=True)

    seal_root = tmp_path / "seals"
    eng_repo = tmp_path / "engine_git"
    base_sha = _init_git_engine_repo(eng_repo)
    case_dir = tmp_repo / "cases" / "rev08_e2e"

    # Live local HTTP server simulating engine cache flush + metrics endpoint
    cache_state = {"tokens": 256}

    class _LiveEngine(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            cache_state["tokens"] = 0
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(
                json.dumps({"cached_tokens": cache_state["tokens"], "running_requests": 0}).encode()
            )

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _LiveEngine)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    try:
        probe_ok = (
            f"{sys.executable} -c 'import json; print(json.dumps("
            '[{"device_index":0,"mem_used_mib":0,"active_pids":[],"health_ok":True}]))\''
        )
        spec = _make_prod_spec(
            "rev08_e2e",
            eng_repo,
            base_sha,
            nodes=["node-0", "node-1"],
            devices_per_node=1,
            idle_probe_cmd=probe_ok,
            cleanup_cmd_template="true",
            duration_or_request_count=10,
            concurrency_levels=[8, 12, 16],
        )
        seed_p = tmp_path / "seed.json"
        seed_p.write_text(json.dumps(spec), encoding="utf-8")
        daemon.run_s0_freeze(case_dir, seed_p, seal_root)
        frozen_spec = json.loads((case_dir / "case_spec.json").read_text("utf-8"))
        assert frozen_spec["acceptance_policy"]["sizing_abba_error_tolerance_pct"] == pytest.approx(
            DEFAULT_SIZING_ABBA_ERROR_TOLERANCE_PCT
        )

        lock = build_subset_lock(full_count=12, min_count=4, long_ctx_count=4)
        acc_rows = [
            {
                "question_id": q["question_id"],
                "predicted_answer": q["expected_answer"],
                "response_text": f"Answer: {q['expected_answer']}",
                "correct": True,
                "decode_tokens": 16,
                "ignore_eos": False,
            }
            for q in lock["questions"]
        ]
        y0_raw_src = tmp_path / "y0_raw_src"
        write_aiperf_export(
            y0_raw_src,
            tok_s_per_unit=100.0,
            physical_device_count=2,
            concurrency=8,
            duration_s=12.0,
            scenario="synthetic_chat_v1",
        )
        s4_raw_src = tmp_path / "s4_raw_src"
        write_aiperf_export(
            s4_raw_src,
            tok_s_per_unit=150.0,
            physical_device_count=2,
            concurrency=16,
            duration_s=12.0,
            scenario="synthetic_chat_v1",
        )
        counter_file = tmp_path / "bench_invocations.log"

        def _write_bundle(
            bundle_dir: Path, commit_sha: str, conc: int, raw_src: Path, tag: str
        ) -> None:
            bundle_dir.mkdir(parents=True, exist_ok=True)
            launch_sh = bundle_dir / "engine_launch.sh"
            bench_sh = bundle_dir / "client_bench.sh"
            launch_sh.write_text(
                "#!/usr/bin/env bash\n"
                "set -e\n"
                f'echo \'["http://127.0.0.1:{port}"]\' > "$RSI_HEALTH_ENDPOINTS_FILE"\n'
                'echo "OPT_KERNEL_ACTIVE=1" > "$RSI_ENGINE_LOG_DIR/instance0.log"\n',
                encoding="utf-8",
            )
            bench_sh.write_text(
                "#!/usr/bin/env bash\n"
                "set -e\n"
                'test "$RSI_DISABLE_CLIENT_WARMUP" = "1"\n'
                f'echo "{tag}" >> "{counter_file}"\n'
                f'cp -R "{raw_src}"/* "$RSI_CLIENT_RAW_DIR/"\n',
                encoding="utf-8",
            )
            launch_sh.chmod(0o755)
            bench_sh.chmod(0o755)
            state_store.atomic_write_json(
                bundle_dir / "handoff_manifest.json",
                {
                    "commit_sha": commit_sha,
                    "merged_task_ids": ["t1_opt"],
                    "locked_operating_point": {"candidate_concurrency": conc, "pool_config": {}},
                    "sha256_checksums": {
                        "engine_launch.sh": daemon._sha256_file(launch_sh),
                        "client_bench.sh": daemon._sha256_file(bench_sh),
                    },
                },
            )

        worker_commit_holder = {"sha": ""}
        sizing_version = {"v": 0}
        seen_tids: list[str] = []

        def prod_like_backend(req: dict[str, Any]) -> SessionResult:
            role = req["role"]
            tid = req["task_id"]
            seen_tids.append(tid)
            out_paths = [Path(p) for p in req.get("output_paths", [])]
            env_text = Path(req["envelope_path"]).read_text("utf-8")

            if tid == "s1_profiler":
                # S1 profiler delivers ONLY cluster_model_recon.json (no workload_replay.json!)
                state_store.atomic_write_json(
                    case_dir / "cluster_model_recon.json",
                    {
                        "schema_version": "rsi.cluster_model_recon.v1",
                        "case_id": "rev08_e2e",
                        **model_inputs(case_dir),
                        "nodes": [
                            {"node_id": n, "devices_per_node": 1, "healthy": True}
                            for n in ("node-0", "node-1")
                        ],
                        "node_count": 2,
                        "devices_per_node": 1,
                        "physical_device_count": 2,
                    },
                )
                return SessionResult("prof-1", "COMPLETED", 0, 1, True)

            if tid == "s1_sizing" and role == ROLE_SIZING:
                # S1 sizing delivers workload_replay.json offline without fitting a model
                state_store.atomic_write_json(
                    out_paths[0] if out_paths else (case_dir / "workload_replay.json"),
                    _valid_workload_replay(),
                )
                return SessionResult("sz-1", "COMPLETED", 0, 1, True)

            if tid == "s1_architect":
                write_s1_design(case_dir)
                state_store.atomic_write_json(
                    case_dir / "shelved_hypotheses.json",
                    {
                        "schema_version": "rsi.shelved_hypotheses.v1",
                        "case_id": "rev08_e2e",
                        "hypotheses": [],
                    },
                )
                return SessionResult("arch-1", "COMPLETED", 0, 1, True)

            if tid == "s1_e2e_y0":
                cache_state["tokens"] = 512  # Ensure dirty before formal runner flushes it!
                state_store.atomic_write_json(case_dir / "accuracy_subset_lock.json", lock)
                (case_dir / "accuracy" / "frozen_base.jsonl").write_text(
                    "\n".join(json.dumps(r) for r in acc_rows) + "\n", encoding="utf-8"
                )
                _write_bundle(case_dir / "y0_bundle", base_sha, 8, y0_raw_src, "Y0_RUN")
                return SessionResult("e2e-y0", "COMPLETED", 0, 1, True)

            if role == ROLE_SIZING:
                wrote_rec = False
                for p in out_paths:
                    if p.name == "sizing_recommendation.json":
                        # S3 sizing writes ONLY sizing_recommendation.json (never sizing_model_state.json)
                        state_store.atomic_write_json(
                            p,
                            {
                                "recommended_operating_point": {
                                    "concurrency_c_star": 16,
                                    "predicted_tok_s_per_unit": 148.0,
                                    "pool_config": {},
                                },
                                "narrow_sweep_grid": [12, 16],
                            },
                        )
                        wrote_rec = True
                if not wrote_rec:
                    # S2 sizing_online writes attempt-local sizing_model_state.json for validated publish
                    sizing_version["v"] += 1
                    state_store.atomic_write_json(
                        out_paths[0],
                        _valid_sizing_model_state("rev08_e2e", model_version=sizing_version["v"]),
                    )
                return SessionResult("sz-1", "COMPLETED", 0, 1, True)

            if role == ROLE_ARCHITECT and "review" not in tid:
                wm = {
                    "case_id": "rev08_e2e",
                    "round": 1,
                    "attempt": 1,
                    "s2_mode": "DEV_OPT",
                    "round_intent": "perf_optimization",
                    "base_trunk": {"commit": base_sha, "commit_sha": base_sha},
                    "tasks": [
                        {
                            "task_id": "t1_opt",
                            "role": ROLE_WORKER,
                            "status": "PENDING",
                            "node_count_requested": 2,
                            "pixelwise_exact": False,
                            "activation_proof": {
                                "proof_type": "log_marker",
                                "locator": "OPT_KERNEL_ACTIVE=1",
                                "expected_predicate": "count > 0",
                                "forbidden_fallbacks": ["FALLBACK_SLOW"],
                            },
                        }
                    ],
                }
                state_store.atomic_write_json(out_paths[0], wm)
                return SessionResult("arch-1", "COMPLETED", 0, 1, True)

            if role == ROLE_WORKER:
                wt = Path(req["env"]["RSI_WORKTREE"])
                assert wt.is_dir() and (wt / "engine.py").is_file()
                (wt / "engine.py").write_text("MODE = 'optimized'\n", encoding="utf-8")
                subprocess.run(["git", "add", "engine.py"], cwd=wt, check=True)
                subprocess.run(
                    ["git", "commit", "-m", "feat: opt kernel"],
                    cwd=wt,
                    check=True,
                    capture_output=True,
                )
                sha = subprocess.run(
                    ["git", "rev-parse", "HEAD"],
                    cwd=wt,
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()
                worker_commit_holder["sha"] = sha

                rdir = out_paths[0].parent
                (rdir / "engine_logs").mkdir(parents=True, exist_ok=True)
                (rdir / "engine_logs" / "worker.log").write_text(
                    "OPT_KERNEL_ACTIVE=1\n", encoding="utf-8"
                )
                write_aiperf_export(
                    rdir / "client_raw",
                    tok_s_per_unit=145.0,
                    physical_device_count=2,
                    concurrency=16,
                    duration_s=12.0,
                    scenario="synthetic_chat_v1",
                )
                min_ids = {q["question_id"] for q in lock["questions"] if q["in_min_subset"]}
                (rdir / "accuracy_min.jsonl").write_text(
                    "\n".join(json.dumps(r) for r in acc_rows if r["question_id"] in min_ids)
                    + "\n",
                    encoding="utf-8",
                )
                state_store.atomic_write_json(
                    rdir / "launch_delta.json",
                    {
                        "schema_version": "rsi.launch_delta.v1",
                        "task_id": tid,
                        "env_add_or_override": {"OPT": "1"},
                        "env_remove": [],
                        "cli_args_add": [],
                        "cli_args_remove": [],
                    },
                )
                state_store.atomic_write_json(
                    rdir / "worker_result.json",
                    {
                        "case_id": "rev08_e2e",
                        "task_id": tid,
                        "round": 1,
                        "attempt": 1,
                        "base_commit_sha": base_sha,
                        "result_commit_sha": sha,
                        "head_commit": sha,
                        "status": "PASS",
                        "pixelwise_exact": False,
                        "activation_verified": True,
                        "activation_proof": {
                            "proof_type": "log_marker",
                            "locator": "OPT_KERNEL_ACTIVE=1",
                            "expected_predicate": "count > 0",
                            "forbidden_fallbacks": ["FALLBACK_SLOW"],
                        },
                        "performance_summary": {
                            "concurrency": 16,
                            "candidate_tok_s_per_unit": 145.0,
                            "measured_tok_s_per_unit": 145.0,
                        },
                        "counter_evidence": None,
                    },
                )
                return SessionResult("w-1", "COMPLETED", 0, 1, True)

            if role == ROLE_ARCHITECT and "review" in tid:
                wm = json.loads(out_paths[0].read_text("utf-8"))
                wm["tasks"][0]["status"] = "APPROVED_FOR_S3"
                state_store.atomic_write_json(out_paths[0], wm)
                if len(out_paths) > 1:
                    state_store.atomic_write_json(
                        out_paths[1],
                        {
                            "schema_version": "rsi.shelved_hypotheses.v1",
                            "case_id": "rev08_e2e",
                            "hypotheses": [],
                        },
                    )
                return SessionResult("arch-1", "COMPLETED", 0, 1, True)

            if role == ROLE_E2E and "s3_merge" in tid:
                s3_dir = out_paths[0].parent
                _write_bundle(s3_dir, worker_commit_holder["sha"], 16, s4_raw_src, "S4_RUN")
                (s3_dir / "engine_logs").mkdir(parents=True, exist_ok=True)
                (s3_dir / "engine_logs" / "smoke.log").write_text(
                    "OPT_KERNEL_ACTIVE=1\n", encoding="utf-8"
                )
                (s3_dir / "full_accuracy.jsonl").write_text(
                    "\n".join(json.dumps(r) for r in acc_rows) + "\n", encoding="utf-8"
                )
                return SessionResult("e2e-s3", "COMPLETED", 0, 1, True)

            if role == ROLE_E2E and "abba" in tid:
                # E2E submits ONLY ordered real `trials`; Python verifies & writes derived selection fields!
                s3_dir = out_paths[0].parent
                trials = _make_s3_abba_trials(
                    s3_dir,
                    base_sha=base_sha,
                    cand_sha=worker_commit_holder["sha"],
                    concurrency=16,
                    pool_config={},
                    physical_device_count=2,
                    cand_tps=149.0,
                    base_tps=100.0,
                    ttft_ms=220.0,
                    tpot_ms=11.0,
                    duration_s=12.0,
                    scenario="synthetic_chat_v1",
                    run_prefix="rev08_abba",
                )
                state_store.atomic_write_json(
                    s3_dir / "abba_verdict.json",
                    {"schema_version": "rsi.abba_verdict.v1", "trials": trials},
                )
                return SessionResult("e2e-s3", "COMPLETED", 0, 1, True)

            if role == ROLE_AUDITOR:
                m = re.search(r"--audit-token\s+([0-9a-fA-F]+)", env_text)
                assert m, f"Missing audit token in envelope: {env_text}"
                tok = m.group(1)
                rdir = out_paths[0].parent
                notes_p = rdir / "auditor_notes.md"
                notes_p.write_text("# Audit verified\nAll checks passed.\n", encoding="utf-8")
                cli_env = {
                    **os.environ,
                    "RSI_ROLE": ROLE_AUDITOR,
                    "RSI_SEAL_ROOT": str(seal_root),
                    "PYTHONPATH": str(repo_root),
                }
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "rsi",
                        "audit-sign",
                        "--case",
                        "rev08_e2e",
                        "--run-dir",
                        str(rdir),
                        "--verdict",
                        "PASS",
                        "--notes",
                        str(notes_p),
                        "--audit-token",
                        tok,
                    ],
                    cwd=tmp_repo,
                    env=cli_env,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert proc.returncode == 0, f"audit-sign failed: {proc.stdout} {proc.stderr}"
                return SessionResult("aud-s4", "COMPLETED", 0, 1, True)

            raise AssertionError(f"Unhandled dispatch: role={role} tid={tid}")

        # Notice: formal_exec_fn=None, cluster_exec_fn=None, engine_repo=None!
        hooks = daemon.DaemonHooks(backend_runner=prod_like_backend)
        cache_state["tokens"] = 512
        # 4 stage steps: S1_PREPARE -> S2_OPTIMIZE (R1) -> S3_INTEGRATE (R1) -> S4_FORMAL (R1) -> lands on R2 S2_OPTIMIZE
        status = asyncio.run(
            daemon.run_case_daemon(case_dir, tmp_repo, seal_root, hooks=hooks, max_steps=4)
        )

        invocations = counter_file.read_text("utf-8").splitlines()
        assert invocations == ["Y0_RUN", "S4_RUN"], (
            f"Expected exactly 1 Y0 and 1 S4 run, got {invocations}"
        )

        ledger = _read_ledger(case_dir)
        assert len(ledger) == 2
        assert ledger[0]["entry_type"] == "Y0_BASELINE"
        assert ledger[0]["tok_s_per_unit"] == pytest.approx(100.0)
        assert ledger[1]["entry_type"] == "S4_FORMAL_PASS"
        assert ledger[1]["tok_s_per_unit"] == pytest.approx(150.0)
        assert ledger[1]["accuracy_score"] == pytest.approx(1.0)
        assert ledger[1]["sla_satisfied"] is True
        assert ledger[1]["is_new_champion"] is True

        assert status.final_stage == S2_OPTIMIZE
        assert status.current_round == 2
        assert status.best_champion is not None
        assert status.best_champion["commit"] == worker_commit_holder["sha"]
        assert status.best_champion["tok_s_per_unit"] == pytest.approx(150.0)
        assert status.best_champion["operating_point"]["concurrency"] == 16

        ls_final = json.loads((case_dir / "loop_state.json").read_text("utf-8"))
        assert not ls_final.get("quarantined_nodes")
        assert "s1_sizing" in seen_tids
        assert (case_dir / "workload_replay.json").is_file()
        s3_verdict = json.loads(
            (
                case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle" / "abba_verdict.json"
            ).read_text("utf-8")
        )
        assert s3_verdict["passed"] is True
        assert s3_verdict["abba_verified"] is True
        assert s3_verdict["selection_method"] == "abba_direct"
        assert s3_verdict["selected_concurrency"] == 16
        assert isinstance(s3_verdict.get("signed_error_pct"), (int, float))
        state_store.verify_hmac_seal(case_dir, seal_root, ls_final["case_instance_id"])
    finally:
        srv.shutdown()


# ---------------------------------------------------------------------------
# Round-2 Review Regressions (Items 1..6 from #issuecomment-7761016457)
# ---------------------------------------------------------------------------


def _offline_worker() -> None:
    """CLI stand-in: run the generated hook and real local tools in the child environment."""
    argv = sys.argv[1:]
    assert argv[argv.index("--permission-mode") + 1] == "dangerous"
    assert "--sandbox" not in argv and "DEVIN_SANDBOX" not in os.environ
    assert "DEVIN_PERMISSION_MODE" not in os.environ
    assert Path.cwd() == Path(os.environ["RSI_WORKTREE"])
    config = json.loads(Path(argv[argv.index("--config") + 1]).read_text())
    hook = config["hooks"]["PreToolUse"][0]["hooks"][0]["command"]

    def guarded(tool, **tool_input):
        event = {"tool_name": tool, "tool_input": tool_input}
        decision = subprocess.run(hook, shell=True, input=json.dumps(event), text=True, check=False)
        if not decision.returncode and tool == "exec":
            subprocess.run(tool_input["command"], shell=True, check=True)
        return decision.returncode

    logs = Path(os.environ["RSI_ENGINE_LOG_DIR"])
    raw = Path(os.environ["RSI_CLIENT_RAW_DIR"])
    run = logs.parent
    assert guarded("write", file_path=str(Path.cwd().parent / "loop_state.json")) == 2
    assert guarded("write", file_path=str(raw / "profile_export_aiperf.json")) == 0
    source = run / "local log"
    source.write_text("OPT_ACTIVE=1")
    for dest, expected in (
        (logs / "engine.log", 0),
        (run.parent / "w2/engine_logs/engine.log", 2),
        (run.parent / "w2/client_raw/export.json", 2),
        (Path.cwd().parent / "wt_w2/engine.py", 2),
    ):
        assert guarded("write", file_path=str(dest)) == expected
        assert guarded("exec", command=shlex.join(["cp", str(source), str(dest)])) == expected
    subprocess.run(
        [
            sys.executable,
            "-m",
            "tools.managed_cluster_exec",
            "--probe-only",
            "--idle-probe-cmd",
            """echo '[{"device_index":0,"mem_used_mib":0,"active_pids":[],"health_ok":true}]'""",
            "--active-probe-cmd",
            "echo false",
        ],
        check=True,
    )
    Path("engine.py").write_text('MODE = "candidate"')
    for key in ("user.name", "user.email"):
        subprocess.run(["git", "config", key], check=True)
    assert guarded("exec", command="git add engine.py") == 0
    assert guarded("exec", command="git commit -s -m 'test: exercise worker delivery'") == 0
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    write_aiperf_export(raw, physical_device_count=1, tok_s_per_unit=100.0)
    state_store.atomic_write_json(run / "launch_delta.json", {"task_id": run.name})
    state_store.atomic_write_json(
        run / "worker_result.json",
        {
            "case_id": os.environ["RSI_CASE_ID"],
            "task_id": run.name,
            "round": 1,
            "attempt": 1,
            "status": "PASS",
            "result_commit_sha": sha,
            "pixelwise_exact": True,
            "performance_summary": {"physical_device_count": 1, "candidate_tok_s_per_unit": 100.0},
            "activation_proof": {
                "proof_type": "log_marker",
                "locator": "OPT_ACTIVE=1",
                "expected_predicate": "count > 0",
                "forbidden_fallbacks": [],
            },
        },
    )


def test_default_worker_dispatch_delivers_from_linked_worktree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case, engine = tmp_path / "cases" / "delivery", tmp_path / "engine"
    base = _init_git_engine_repo(engine)
    wt = wave_scheduler.prepare_task_worktree(case, engine, task_id="w1", base_commit=base)
    other = wave_scheduler.prepare_task_worktree(case, engine, task_id="w2", base_commit=base)
    run = case / "rounds/r1/attempt_1/module_runs/w1"
    (run.parent / "w2/engine_logs").mkdir(parents=True)
    (run.parent / "w2/client_raw").mkdir()
    logs, raw = run / "engine_logs", run / "client_raw"
    logs.mkdir(parents=True)
    raw.mkdir()
    spec = _make_prod_spec(case.name, engine, base, nodes=["local"], devices_per_node=1)
    state = {"stage": S2_OPTIMIZE, "y0_status": "NOT_RUNNABLE"}
    state_store.atomic_write_json(case / "loop_state.json", state)
    state_store.atomic_write_json(
        run.parent.parent / "wave_manifest.json",
        {
            "tasks": [{"task_id": "w1", "role": ROLE_WORKER, "pixelwise_exact": True}],
        },
    )
    wave_scheduler.claim_node_leases(case, "w1", "delivery_w1", ["local"])
    args = {
        "case_dir": case,
        "task_id": "w1",
        "role": ROLE_WORKER,
        "tier": "medium",
        "repo_root": tmp_path,
        "engine_log_dir": logs,
        "client_raw_dir": raw,
        "worktree": wt,
        "allowed_nodes": ["local"],
        "run_id": "delivery_w1",
        "output_paths": [str(run / name) for name in ("worker_result.json", "launch_delta.json")],
    }
    prompt = agent_runner.build_dispatch_envelope(
        **args,
        stage=S2_OPTIMIZE,
        input_paths=[],
        kb_nav={},
        tool_docs=[],
        verify_cmd=None,
        s2_mode=None,
        round_intent=None,
    )
    cli = tmp_path / "offline_worker"
    cli.write_text(
        f"#!{sys.executable}\nfrom tests.test_l5_production_path_audit import _offline_worker\n_offline_worker()\n"
    )
    cli.chmod(0o700)
    monkeypatch.setenv("RSI_AGENT_CLI", str(cli))
    monkeypatch.delenv("RSI_PERMISSION_MODE", raising=False)
    monkeypatch.setenv("DEVIN_PERMISSION_MODE", "autonomous")
    monkeypatch.setenv("DEVIN_SANDBOX", "true")
    result = asyncio.run(agent_runner.invoke_agent(**args, envelope_path=prompt, max_followups=0))
    assert result.status == "COMPLETED" and result.artifacts_ready, result.error
    assert json.loads((logs / "exec_receipt.json").read_text())["all_devices_clean"] is True
    verified = verifier.verify_bundle(run, spec, state, mode="module_bench", case_dir=case)
    assert verified.passed, verified.violations
    assert (
        verified.commit_c
        == subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=wt, text=True).strip()
        != base
    )
    assert (
        subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=engine, text=True).strip() == base
    )
    assert not subprocess.check_output(["git", "status", "--porcelain"], cwd=wt)
    assert not subprocess.check_output(["git", "status", "--porcelain"], cwd=other)
    assert not any((run.parent / "w2").glob("*/*"))
    merge = wave_scheduler.prepare_task_worktree(
        case, engine, task_id="r1_a1_s3_merge", base_commit=base
    )
    subprocess.run(["git", "merge", "--ff-only", verified.commit_c], cwd=merge, check=True)
    assert (merge / "engine.py").read_bytes() == (wt / "engine.py").read_bytes()


def test_explicit_autonomous_dispatch_preserves_scoped_permissions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Opt-in sandbox dispatch still requires the flag and file-tool scopes."""
    monkeypatch.setenv("RSI_PERMISSION_MODE", "autonomous")

    argv_log = tmp_path / "argv_log.jsonl"
    proxy = tmp_path / "devin_proxy.py"
    proxy.write_text(
        f"#!{sys.executable}\n"
        "import argparse, json, sys\n"
        "from pathlib import Path\n"
        f"Path({str(argv_log)!r}).open('a', encoding='utf-8').write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "p = argparse.ArgumentParser(allow_abbrev=False)\n"
        "p.add_argument('--prompt-file')\n"
        "p.add_argument('--config')\n"
        "p.add_argument('--permission-mode')\n"
        "p.add_argument('--sandbox', action='store_true')\n"
        "p.add_argument('--respect-workspace-trust')\n"
        "p.add_argument('--model')\n"
        "p.add_argument('-p', '--print', nargs='?', const='')\n"
        "p.add_argument('-r', '--resume', nargs='?', const='')\n"
        "p.add_argument('--export', nargs='?', const='')\n"
        "args = p.parse_args(sys.argv[1:])\n"
        "out = Path(args.prompt_file).parent.parent / 'out_marker.json' if args.prompt_file else None\n"
        "if out:\n"
        "    out.write_text('{}', encoding='utf-8')\n"
        "sys.exit(0)\n",
        encoding="utf-8",
    )
    proxy.chmod(0o755)
    monkeypatch.setenv("RSI_AGENT_CLI", str(proxy))

    case_dir = tmp_path / "cases" / "r2_01"
    out_marker = case_dir / "out_marker.json"
    env_p = agent_runner.build_dispatch_envelope(
        case_dir,
        task_id="s1_profiler",
        role="profiler",
        tier="medium",
        stage="S1_PREPARE",
        s2_mode=None,
        round_intent=None,
        input_paths=[],
        kb_nav={},
        tool_docs=[],
        output_paths=[str(out_marker)],
        verify_cmd=None,
    )
    res = asyncio.run(
        agent_runner.invoke_agent(
            case_dir=case_dir,
            role="profiler",
            tier="medium",
            task_id="s1_profiler",
            envelope_path=env_p,
            output_paths=[str(out_marker)],
        )
    )
    assert res.exit_code == 0, f"CLI rejected flags: {res.error}"
    assert res.status == "COMPLETED"
    logged = json.loads(argv_log.read_text("utf-8").splitlines()[0])
    assert "--profile" not in logged
    assert "--prompt" not in logged
    assert "--prompt-file" in logged and "-p" in logged
    assert logged[logged.index("--permission-mode") + 1] == "autonomous"
    assert "--sandbox" in logged
    config = json.loads(Path(logged[logged.index("--config") + 1]).read_text())
    assert config["hooks"]["PreToolUse"]
    assert config["permissions"]["allow"] == [f"Write({out_marker.resolve()})"]
    assert res.session_id == "", (
        "Unverified wrapper without host session ID must return empty session_id!"
    )


def test_r2_02_zero_cache_missing_metric_rejected_and_aborts_before_client_bench(
    tmp_path: Path,
) -> None:
    """R2-2: `/metrics` returning `{}` or missing `cached_tokens` must NOT verify zero-cache,
    and failed zero-cache must abort BEFORE running `client_bench.sh`."""
    repo_root = Path(__file__).resolve().parent.parent
    seal_root = tmp_path / "seals"
    eng_repo = tmp_path / "eng"
    base_sha = _init_git_engine_repo(eng_repo)

    metrics_payload: dict[str, Any] = {}

    class _MetricsSrv(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(metrics_payload).encode())

    from rsi.contracts import GateError

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _MetricsSrv)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        for idx, payload in enumerate(
            [{}, {"running_requests": 0}, {"cached_tokens": 21, "running_requests": 0}]
        ):
            metrics_payload.clear()
            metrics_payload.update(payload)
            cid = f"r2_02_{idx}"
            cdir = tmp_path / "cases" / cid
            spec = _make_prod_spec(
                cid,
                eng_repo,
                base_sha,
                idle_probe_cmd="true",
                cleanup_cmd_template="true",
                duration_or_request_count=10,
            )
            sp = tmp_path / f"seed_{idx}.json"
            sp.write_text(json.dumps(spec), encoding="utf-8")
            daemon.run_s0_freeze(cdir, sp, seal_root)

            bdir = cdir / "y0_bundle"
            lsh = bdir / "engine_launch.sh"
            bsh = bdir / "client_bench.sh"
            client_marker = tmp_path / f"client_ran_{idx}"
            lsh.write_text(
                f'#!/usr/bin/env bash\necho \'["http://127.0.0.1:{port}"]\' > "$RSI_HEALTH_ENDPOINTS_FILE"\n',
                encoding="utf-8",
            )
            bsh.write_text(
                f'#!/usr/bin/env bash\ntouch "{client_marker}"\n',
                encoding="utf-8",
            )
            lsh.chmod(0o755)
            bsh.chmod(0o755)
            state_store.atomic_write_json(
                bdir / "handoff_manifest.json",
                {
                    "commit_sha": base_sha,
                    "locked_operating_point": {"candidate_concurrency": 8},
                    "sha256_checksums": {
                        "engine_launch.sh": daemon._sha256_file(lsh),
                        "client_bench.sh": daemon._sha256_file(bsh),
                    },
                },
            )
            ls = json.loads((cdir / "loop_state.json").read_text("utf-8"))
            with pytest.raises(GateError):
                asyncio.run(
                    daemon._execute_six_step_formal_run(
                        cdir,
                        spec,
                        ls,
                        bundle_dir=bdir,
                        run_dir=cdir / "y0_run",
                        run_id=f"run_{idx}",
                        run_tag=f"run_{idx}",
                        round_id=0,
                        attempt_id=1,
                        seal_root=seal_root,
                        repo_root=repo_root,
                        hooks=None,
                    )
                )
            assert not client_marker.exists(), (
                f"client_bench.sh MUST NOT run when cache-zero failed ({payload})!"
            )
    finally:
        srv.shutdown()


def test_r2_03_y0_round0_recovery_never_routes_to_s4(tmp_path: Path) -> None:
    """R2-3 / T16 / T22: Interrupted Y0 (`round=0`) with completed raw export recovers as
    Y0_BASELINE, never misrouted into S4_FORMAL. Furthermore, S1->S2 promotion after Y0 recovery
    depends on required S1 deliverables (recon + workload_replay + architecture + subset_lock),
    NOT on `sizing_model_state.json`."""
    repo_root = Path(__file__).resolve().parent.parent
    tmp_repo = tmp_path / "repo"
    tmp_repo.mkdir(parents=True, exist_ok=True)
    for sub in ("rsi", "docs", "kb", "tools"):
        (tmp_repo / sub).symlink_to(repo_root / sub, target_is_directory=True)

    seal_root = tmp_path / "seals"
    eng_repo = tmp_path / "eng"
    base_sha = _init_git_engine_repo(eng_repo)

    def _seed_interrupted_y0(
        cid: str, *, include_s1_deliverables: bool, include_model: bool
    ) -> Path:
        case_dir = tmp_repo / "cases" / cid
        spec = _make_prod_spec(
            cid,
            eng_repo,
            base_sha,
            idle_probe_cmd="true",
            cleanup_cmd_template="true",
            duration_or_request_count=10,
        )
        spec.setdefault("cluster", {})["active_probe_cmd"] = """printf '{"run_active": false}'"""
        sp = tmp_path / f"seed_{cid}.json"
        sp.write_text(json.dumps(spec), encoding="utf-8")
        daemon.run_s0_freeze(case_dir, sp, seal_root)

        y0_run = case_dir / "y0_run"
        (y0_run / "engine_logs").mkdir(parents=True, exist_ok=True)
        write_aiperf_export(
            y0_run / "client_raw",
            tok_s_per_unit=95.0,
            physical_device_count=16,
            concurrency=8,
            duration_s=12.0,
            scenario="synthetic_chat_v1",
        )
        state_store.atomic_write_json(
            y0_run / "meta_and_git.json",
            {
                "commit_c": base_sha,
                "physical_device_count": 16,
                "locked_operating_point": {"candidate_concurrency": 8},
            },
        )
        state_store.atomic_write_json(
            y0_run / "run_invocation.json",
            {
                "run_id": f"{cid}_y0_formal",
                "round": 0,
                "attempt": 1,
                "commit_c": base_sha,
                "physical_device_count": 16,
                "locked_operating_point": {"candidate_concurrency": 8},
                "env": {"RSI_DISABLE_CLIENT_WARMUP": "1"},
            },
        )
        state_store.atomic_write_json(
            y0_run / "pre_score_cache_zero.json",
            {"ok": True, "zero_verified": True, "pre_score_max_cached_tokens": 0},
        )
        if include_model:
            state_store.atomic_write_json(
                case_dir / "sizing_model_state.json",
                _valid_sizing_model_state(cid, model_version=1),
            )
        if include_s1_deliverables:
            state_store.atomic_write_json(
                case_dir / "cluster_model_recon.json",
                {
                    "schema_version": "rsi.cluster_model_recon.v1",
                    "case_id": cid,
                    **model_inputs(case_dir),
                    "nodes": [
                        {"node_id": n, "devices_per_node": 8, "healthy": True}
                        for n in ("node-0", "node-1")
                    ],
                    "node_count": 2,
                    "devices_per_node": 8,
                    "physical_device_count": 16,
                },
            )
            state_store.atomic_write_json(
                case_dir / "workload_replay.json", _valid_workload_replay()
            )
            write_s1_design(case_dir)
            lock = build_subset_lock(full_count=8, min_count=4, long_ctx_count=2)
            state_store.atomic_write_json(case_dir / "accuracy_subset_lock.json", lock)
            rows = [
                {
                    "question_id": q["question_id"],
                    "predicted_answer": q["expected_answer"],
                    "response_text": f"Final answer: {q['expected_answer']}",
                    "correct": True,
                    "decode_tokens": 16,
                    "ignore_eos": False,
                }
                for q in lock["questions"]
            ]
            (case_dir / "accuracy").mkdir(parents=True, exist_ok=True)
            (case_dir / "accuracy" / "frozen_base.jsonl").write_text(
                "\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8"
            )

        ls = json.loads((case_dir / "loop_state.json").read_text("utf-8"))
        ls["formal_run_in_flight"] = {
            "kind": "y0",
            "run_id": f"{cid}_y0_formal",
            "run_tag": f"{cid}_y0_formal",
            "round": 0,
            "attempt": 1,
            "run_dir": "y0_run",
            "bundle_dir": "y0_bundle",
            "commit_c": base_sha,
            "nodes": ["node-0", "node-1"],
        }
        state_store.atomic_write_json(case_dir / "loop_state.json", ls)
        state_store.seal_case(case_dir, seal_root, ls["case_instance_id"])
        return case_dir

    # Subcase A: Model file present, but missing recon/workload_replay/architecture -> stays S1_PREPARE!
    case_missing_s1 = _seed_interrupted_y0(
        "r2_03_missing_s1", include_s1_deliverables=False, include_model=True
    )
    st_inc = asyncio.run(
        daemon.run_case_daemon(case_missing_s1, tmp_repo, seal_root, hooks=None, max_steps=0)
    )
    assert st_inc.final_stage == S1_PREPARE
    assert st_inc.final_stage != S4_FORMAL
    ledger_inc = _read_ledger(case_missing_s1)
    assert len(ledger_inc) == 1 and ledger_inc[0]["entry_type"] == "Y0_BASELINE"

    # Subcase B: All required S1 deliverables present, NO sizing_model_state.json -> advances to S2_OPTIMIZE!
    case_ready_s1 = _seed_interrupted_y0(
        "r2_03_ready_no_model", include_s1_deliverables=True, include_model=False
    )
    assert not (case_ready_s1 / "sizing_model_state.json").exists()
    st_ok = asyncio.run(
        daemon.run_case_daemon(case_ready_s1, tmp_repo, seal_root, hooks=None, max_steps=0)
    )
    assert st_ok.final_stage == S2_OPTIMIZE
    assert st_ok.final_stage != S4_FORMAL
    ledger_ok = _read_ledger(case_ready_s1)
    assert len(ledger_ok) == 1 and ledger_ok[0]["entry_type"] == "Y0_BASELINE"


def test_r2_04_pending_not_approved_and_standalone_clone_commit_fetched_into_engine_repo(
    tmp_path: Path,
) -> None:
    """R2-4 / T20: `resolve_approved_task_ids(wave_manifest)` reads ONLY reviewed per-task
    `status`; `PENDING`, duplicate IDs, legacy top-level approval/exclusion lists (including
    explicit `approved_task_ids=[]`), or approving a profiler MUST raise GateError(G15).
    All-SHELVED returns legal `[]`. Standalone clone commit_c is fetched into engine_repo."""
    # 1. PENDING (alone or mixed with APPROVED_FOR_S3) -> GateError(G15)
    for bad_wm in (
        {"tasks": [{"task_id": "t1", "role": "worker", "status": "PENDING"}]},
        {
            "tasks": [
                {"task_id": "t01", "role": "worker", "status": "PENDING"},
                {"task_id": "t02", "role": "worker", "status": "APPROVED_FOR_S3"},
            ]
        },
        # Legacy writable top-level lists (including explicit empty []) MUST be rejected with G15
        {
            "approved_task_ids": [],
            "tasks": [{"task_id": "t1", "role": "worker", "status": "APPROVED_FOR_S3"}],
        },
        {
            "approved_task_ids": ["t1"],
            "tasks": [{"task_id": "t1", "role": "worker", "status": "APPROVED_FOR_S3"}],
        },
        {
            "excluded_task_ids": [],
            "tasks": [{"task_id": "t1", "role": "worker", "status": "SHELVED"}],
        },
        # Duplicate task_id -> GateError(G15)
        {
            "tasks": [
                {"task_id": "t1", "role": "worker", "status": "APPROVED_FOR_S3"},
                {"task_id": "t1", "role": "worker", "status": "SHELVED"},
            ]
        },
    ):
        with pytest.raises(GateError) as exc_info:
            verifier.resolve_approved_task_ids(bad_wm)
        assert exc_info.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # 2. All reviewed and SHELVED -> legal empty approved list `[]`
    wm_all_shelved = {
        "tasks": [
            {"task_id": "t01", "role": "worker", "status": "SHELVED"},
            {"task_id": "t02", "role": "worker", "status": "SHELVED"},
        ]
    }
    assert verifier.resolve_approved_task_ids(wm_all_shelved) == []

    # 3. Reviewed mixed worker statuses + read-only profiler -> returns ONLY APPROVED_FOR_S3 workers
    wm_reviewed = {
        "tasks": [
            {"task_id": "t01", "role": "worker", "status": "SHELVED"},
            {"task_id": "t02", "role": "worker", "status": "APPROVED_FOR_S3"},
            {"task_id": "p01", "role": "profiler", "status": "PASS"},
        ],
    }
    assert verifier.resolve_approved_task_ids(wm_reviewed) == ["t02"]

    # Standalone clone commit_c -> fetched into engine_repo -> R2 worktree checks out cleanly
    from rsi import wave_scheduler

    eng_repo = tmp_path / "engine_origin"
    _init_git_engine_repo(eng_repo)
    standalone_clone = tmp_path / "e2e_standalone_clone"
    subprocess.run(
        ["git", "clone", str(eng_repo), str(standalone_clone)],
        check=True,
        capture_output=True,
    )
    subprocess.run(["git", "config", "user.name", "E2E"], cwd=standalone_clone, check=True)
    subprocess.run(
        ["git", "config", "user.email", "e2e@example.com"], cwd=standalone_clone, check=True
    )
    (standalone_clone / "engine.py").write_text("MODE = 'merged_r1'\n", encoding="utf-8")
    subprocess.run(["git", "add", "engine.py"], cwd=standalone_clone, check=True)
    subprocess.run(
        ["git", "commit", "-m", "feat: merged r1"],
        cwd=standalone_clone,
        check=True,
        capture_output=True,
    )
    commit_c = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=standalone_clone,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    assert (
        daemon._ensure_commit_in_engine_repo(eng_repo, commit_c, direct_sources=[standalone_clone])
        is True
    )
    r2_wt = wave_scheduler.prepare_task_worktree(
        tmp_path / "case_r2", eng_repo, task_id="r2_t01", base_commit=commit_c
    )
    assert (r2_wt / "engine.py").read_text("utf-8") == "MODE = 'merged_r1'\n"


def test_r2_05_s3_sizing_strict_point_and_pool_config_and_sweep_grid() -> None:
    """R2-5 / T21: Validate sizing recommendation contract rules, reject C* / pool_config mismatch,
    non-positive predicted_tok_s_per_unit, bare sla_met=True without metrics, and out-of-grid points."""
    sla = [{"metric": "ttft_p99", "op": "lte", "threshold": 500.0, "unit": "ms"}]
    pool_a = {"tp": 4, "dp": 8}
    pool_b = {"tp": 8, "dp": 4}
    tol = DEFAULT_SIZING_ABBA_ERROR_TOLERANCE_PCT
    sizing_pred = {
        "recommended_operating_point": {
            "concurrency_c_star": 16,
            "predicted_tok_s_per_unit": 150.0,
            "pool_config": pool_a,
        },
        "narrow_sweep_grid": [12, 16],
    }
    spec_strict = {
        "benchmark": {
            "formal_window_spec": {"concurrency_levels": [8, 12, 16]},
            "sla_tiers": sla,
        },
        "acceptance_policy": {"sizing_abba_error_tolerance_pct": tol},
    }

    # validate_sizing_recommendation accepts valid recommendation and empty narrow_sweep_grid
    verifier.validate_sizing_recommendation(sizing_pred, spec_strict)
    verifier.validate_sizing_recommendation(
        {
            "recommended_operating_point": {
                "concurrency_c_star": 16,
                "predicted_tok_s_per_unit": 150.0,
                "pool_config": pool_a,
            },
            "narrow_sweep_grid": [],
        },
        spec_strict,
    )
    # Invalid recommendations (missing/zero pred, out-of-contract C* or sweep grid) -> GateError(G15)
    for bad_pred in (
        {
            "recommended_operating_point": {"concurrency_c_star": 16, "pool_config": pool_a},
            "narrow_sweep_grid": [12, 16],
        },
        {
            "recommended_operating_point": {
                "concurrency_c_star": 16,
                "predicted_tok_s_per_unit": 0.0,
                "pool_config": pool_a,
            },
            "narrow_sweep_grid": [12, 16],
        },
        {
            "recommended_operating_point": {
                "concurrency_c_star": 24,
                "predicted_tok_s_per_unit": 150.0,
                "pool_config": pool_a,
            },
            "narrow_sweep_grid": [12, 16],
        },
        {
            "recommended_operating_point": {
                "concurrency_c_star": 16,
                "predicted_tok_s_per_unit": 150.0,
                "pool_config": pool_a,
            },
            "narrow_sweep_grid": [12, 24],
        },
    ):
        with pytest.raises(GateError) as exc_rec:
            verifier.validate_sizing_recommendation(bad_pred, spec_strict)
        assert exc_rec.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # Recommend C16, ABBA measured C24 -> invalid evidence (ok=False, sweep_triggered=False)
    r_cmismatch = verifier.reconcile_sizing_in_s3(
        sizing_pred,
        {
            "concurrency": 24,
            "pool_config": pool_a,
            "measured_tok_s_per_unit": 150.0,
            "metrics": {"ttft_p99_ms": 200.0},
            "abba_verified": True,
        },
        sla_tiers=sla,
        tolerance_pct=tol,
    )
    assert r_cmismatch["ok"] is False
    assert r_cmismatch["sweep_triggered"] is False

    # Recommend C16 + TP4/DP8, ABBA measured C16 + TP8/DP4 -> invalid evidence (pool mismatch!)
    r_pmismatch = verifier.reconcile_sizing_in_s3(
        sizing_pred,
        {
            "concurrency": 16,
            "pool_config": pool_b,
            "measured_tok_s_per_unit": 150.0,
            "metrics": {"ttft_p99_ms": 200.0},
            "abba_verified": True,
        },
        sla_tiers=sla,
        tolerance_pct=tol,
    )
    assert r_pmismatch["ok"] is False
    assert r_pmismatch["sweep_triggered"] is False

    # Missing predicted_tok_s_per_unit -> invalid evidence (ok=False, sweep_triggered=False)
    r_no_pred = verifier.reconcile_sizing_in_s3(
        {
            "recommended_operating_point": {"concurrency_c_star": 16, "pool_config": pool_a},
            "narrow_sweep_grid": [12, 16],
        },
        {
            "concurrency": 16,
            "pool_config": pool_a,
            "measured_tok_s_per_unit": 150.0,
            "metrics": {"ttft_p99_ms": 200.0},
            "abba_verified": True,
        },
        sla_tiers=sla,
        tolerance_pct=tol,
    )
    assert r_no_pred["ok"] is False
    assert r_no_pred["sweep_triggered"] is False

    # Bare sla_met=True without metrics when sla_tiers is non-empty -> invalid evidence!
    r_no_metrics = verifier.reconcile_sizing_in_s3(
        sizing_pred,
        {
            "concurrency": 16,
            "pool_config": pool_a,
            "measured_tok_s_per_unit": 150.0,
            "sla_met": True,
            "abba_verified": True,
        },
        sla_tiers=sla,
        tolerance_pct=tol,
    )
    assert r_no_metrics["ok"] is False
    assert r_no_metrics["sweep_triggered"] is False

    # Out-of-grid C24 on narrow_sweep_grid=[12, 16] MUST NOT be adopted; in-grid compliant C12 IS adopted!
    r_out_of_grid = verifier.reconcile_sizing_in_s3(
        sizing_pred,
        {
            "concurrency": 16,
            "pool_config": pool_a,
            "measured_tok_s_per_unit": 90.0,
            "metrics": {"ttft_p99_ms": 600.0},
            "abba_verified": True,
        },
        probed_points=[
            {
                "concurrency": 24,
                "pool_config": pool_a,
                "tok_s_per_unit": 160.0,
                "metrics": {"ttft_p99_ms": 200.0},
            }
        ],
        sla_tiers=sla,
        tolerance_pct=tol,
    )
    assert r_out_of_grid["ok"] is False
    assert r_out_of_grid.get("selected_concurrency") != 24

    r_in_grid = verifier.reconcile_sizing_in_s3(
        sizing_pred,
        {
            "concurrency": 16,
            "pool_config": pool_a,
            "measured_tok_s_per_unit": 90.0,
            "metrics": {"ttft_p99_ms": 600.0},
            "abba_verified": True,
        },
        probed_points=[
            {
                "concurrency": 12,
                "pool_config": pool_a,
                "tok_s_per_unit": 140.0,
                "metrics": {"ttft_p99_ms": 200.0},
            }
        ],
        sla_tiers=sla,
        tolerance_pct=tol,
    )
    assert r_in_grid["ok"] is True
    assert r_in_grid["selected_concurrency"] == 12
    assert r_in_grid["remaining_grid"] == []


def test_r2_06_cot_mention_of_gold_with_wrong_final_answer_scores_zero(tmp_path: Path) -> None:
    """R2-6: Mentioning gold answer in CoT before `Final answer: WRONG.` must score 0/20, not 20/20."""
    lock = build_subset_lock(full_count=20, min_count=8, long_ctx_count=4)
    base_p = tmp_path / "base.jsonl"
    cot_wrong_p = tmp_path / "cot_wrong.jsonl"
    cot_right_p = tmp_path / "cot_right.jsonl"

    base_rows = []
    wrong_rows = []
    right_rows = []
    for q in lock["questions"]:
        gold = q["expected_answer"]
        base_rows.append(
            {
                "question_id": q["question_id"],
                "response_text": f"Final answer: {gold}",
                "decode_tokens": 16,
            }
        )
        wrong_rows.append(
            {
                "question_id": q["question_id"],
                "response_text": f"I first considered {gold}, but that is incorrect. Final answer: WRONG.",
                "decode_tokens": 16,
            }
        )
        right_rows.append(
            {
                "question_id": q["question_id"],
                "response_text": f"Step 1: analyze.\nFinal answer: {gold}.",
                "decode_tokens": 16,
            }
        )

    base_p.write_text("\n".join(json.dumps(r) for r in base_rows) + "\n", encoding="utf-8")
    cot_wrong_p.write_text("\n".join(json.dumps(r) for r in wrong_rows) + "\n", encoding="utf-8")
    cot_right_p.write_text("\n".join(json.dumps(r) for r in right_rows) + "\n", encoding="utf-8")

    res_wrong = verifier.verify_paired_accuracy(cot_wrong_p, base_p, lock, {}, is_full=True)
    assert res_wrong.cand_acc == pytest.approx(0.0)
    assert res_wrong.passed is False
    assert res_wrong.gate_code == G14_ACCURACY_OR_TAU_FAILED

    res_right = verifier.verify_paired_accuracy(cot_right_p, base_p, lock, {}, is_full=True)
    assert res_right.cand_acc == pytest.approx(1.0)
    assert res_right.passed is True


# ---------------------------------------------------------------------------
# Round-3 & Daily-Stagnation Regressions (#7761812376 .. #7764111822)
# ---------------------------------------------------------------------------


def test_r3_01_ready_requires_frozen_base_profiler_excluded_and_multi_case_worktree(
    tmp_path: Path,
) -> None:
    from rsi import wave_scheduler

    # 1. y0_status="READY" without frozen_base.jsonl MUST fail G14 (never fall back to gold labels)
    case_dir = tmp_path / "case_ready_nofb"
    s3_dir = case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle"
    s3_dir.mkdir(parents=True)
    lock = build_subset_lock(full_count=12, min_count=4, long_ctx_count=2)
    state_store.atomic_write_json(case_dir / "accuracy_subset_lock.json", lock)
    rows = []
    for idx, q in enumerate(lock["questions"]):
        ans = "WRONG" if idx == 0 else q["expected_answer"]
        rows.append({"question_id": q["question_id"], "response_text": ans, "decode_tokens": 12})
    (s3_dir / "full_accuracy.jsonl").write_text(
        "\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8"
    )
    spec = {"accuracy_policy": {"min_relative_score_ratio": 0.98, "min_gold_accuracy": 0.80}}
    res = verifier.verify_accuracy_gates(
        s3_dir, spec, {"y0_status": "READY"}, mode="s3_gate", case_dir=case_dir
    )
    assert res.passed is False
    assert res.gate_code == G14_ACCURACY_OR_TAU_FAILED

    # 2. resolve_approved_task_ids: read-only profiler excluded; non-review worker status or approving profiler -> G15
    wm_ok = {
        "tasks": [
            {"task_id": "t01", "role": "worker", "status": "APPROVED_FOR_S3"},
            {"task_id": "t02", "role": "worker", "status": "SHELVED"},
            {"task_id": "p01", "role": "profiler", "status": "PASS"},
        ]
    }
    assert verifier.resolve_approved_task_ids(wm_ok) == ["t01"]

    for bad_wm in (
        {
            "tasks": [
                {"task_id": "t01", "role": "worker", "status": "APPROVED_FOR_S3"},
                {"task_id": "t02", "role": "worker", "status": "PASSED"},
            ]
        },
        {
            "tasks": [
                {"task_id": "t01", "role": "worker", "status": "APPROVED_FOR_S3"},
                {"task_id": "p01", "role": "profiler", "status": "APPROVED_FOR_S3"},
            ]
        },
    ):
        with pytest.raises(GateError) as exc_bad:
            verifier.resolve_approved_task_ids(bad_wm)
        assert exc_bad.value.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # 3. Two distinct cases sharing the same engine_repo can both create r1_a1_s3_merge worktree
    eng_repo = tmp_path / "shared_engine"
    base_sha = _init_git_engine_repo(eng_repo)
    wt_a = wave_scheduler.prepare_task_worktree(
        tmp_path / "cases" / "case_alpha", eng_repo, task_id="r1_a1_s3_merge", base_commit=base_sha
    )
    wt_b = wave_scheduler.prepare_task_worktree(
        tmp_path / "cases" / "case_beta", eng_repo, task_id="r1_a1_s3_merge", base_commit=base_sha
    )
    assert wt_a.is_dir() and wt_b.is_dir() and wt_a != wt_b


def test_r3_02_s3_sweep_preserves_c_star_signed_residual_dict_sla_and_pool_order(
    tmp_path: Path,
) -> None:
    _ = tmp_path
    # 1. C16 predicted 150, ABBA measured 180 (SLA-ok, +20% underestimate), sweep adds C12=130 -> keeps C16=180!
    sla_dict = {"primary": {"ttft_ms": 2000.0}}
    pool_cfg = {"tp": 4, "dp": 8}
    sz = {
        "recommended_operating_point": {
            "concurrency_c_star": 16,
            "predicted_tok_s_per_unit": 150.0,
            "pool_config": pool_cfg,
        },
        "narrow_sweep_grid": [12, 16],
    }
    r_under = verifier.reconcile_sizing_in_s3(
        sz,
        {
            "concurrency": 16,
            "pool_config": pool_cfg,
            "measured_tok_s_per_unit": 180.0,
            "metrics": {"ttft_ms": 500.0},
            "abba_verified": True,
        },
        probed_points=[
            {
                "concurrency": 12,
                "pool_config": pool_cfg,
                "tok_s_per_unit": 130.0,
                "metrics": {"ttft_ms": 400.0},
            }
        ],
        sla_tiers=sla_dict,
        tolerance_pct=10.0,
    )
    assert r_under["ok"] is True
    assert r_under["sweep_triggered"] is True
    assert r_under["selected_concurrency"] == 16
    assert r_under["selected_tok_s_per_unit"] == pytest.approx(180.0)
    assert r_under["signed_error_pct"] == pytest.approx(20.0)
    assert r_under["error_direction"] == "underestimated"
    assert r_under["remaining_grid"] == []

    # 2. Overestimate (-20%) gives opposite sign and keeps C* residual even when C12 wins!
    r_over = verifier.reconcile_sizing_in_s3(
        sz,
        {
            "concurrency": 16,
            "pool_config": pool_cfg,
            "measured_tok_s_per_unit": 120.0,
            "metrics": {"ttft_ms": 500.0},
            "abba_verified": True,
        },
        probed_points=[
            {
                "concurrency": 12,
                "pool_config": pool_cfg,
                "tok_s_per_unit": 130.0,
                "metrics": {"ttft_ms": 400.0},
            }
        ],
        sla_tiers=sla_dict,
        tolerance_pct=10.0,
    )
    assert r_over["ok"] is True
    assert r_over["selected_concurrency"] == 12
    assert r_over["signed_error_pct"] == pytest.approx(-20.0)
    assert r_over["error_direction"] == "overestimated"

    # 3. Contract tolerance boundary (T21): exact +10.0% error adopts directly at tol=10.0, sweeps at tol=5.0
    abba_at_10pct = {
        "concurrency": 16,
        "pool_config": pool_cfg,
        "measured_tok_s_per_unit": 165.0,
        "metrics": {"ttft_ms": 500.0},
        "abba_verified": True,
    }
    r_tol_exact = verifier.reconcile_sizing_in_s3(
        sz, abba_at_10pct, sla_tiers=sla_dict, tolerance_pct=10.0
    )
    assert r_tol_exact["ok"] is True
    assert r_tol_exact["selection_method"] == "abba_direct"
    assert r_tol_exact["sweep_triggered"] is False
    assert r_tol_exact["remaining_grid"] == []

    r_tol_tight = verifier.reconcile_sizing_in_s3(
        sz, abba_at_10pct, sla_tiers=sla_dict, tolerance_pct=5.0
    )
    assert r_tol_tight["sweep_triggered"] is True
    assert r_tol_tight["remaining_grid"] == [{"concurrency": 12, "pool_config": pool_cfg}]

    # 4. Dict SLA rejects ttft_ms=3000 > 2000 and falls back to compliant C12; zero compliant -> ok=False
    r_dict_viol = verifier.reconcile_sizing_in_s3(
        sz,
        {
            "concurrency": 16,
            "pool_config": pool_cfg,
            "measured_tok_s_per_unit": 150.0,
            "metrics": {"ttft_ms": 3000.0},
            "abba_verified": True,
        },
        probed_points=[
            {
                "concurrency": 12,
                "pool_config": pool_cfg,
                "tok_s_per_unit": 125.0,
                "metrics": {"ttft_ms": 800.0},
            }
        ],
        sla_tiers=sla_dict,
        tolerance_pct=10.0,
    )
    assert r_dict_viol["ok"] is True
    assert r_dict_viol["selected_concurrency"] == 12

    r_no_compliant = verifier.reconcile_sizing_in_s3(
        sz,
        {
            "concurrency": 16,
            "pool_config": pool_cfg,
            "measured_tok_s_per_unit": 150.0,
            "metrics": {"ttft_ms": 3000.0},
            "abba_verified": True,
        },
        probed_points=[
            {
                "concurrency": 12,
                "pool_config": pool_cfg,
                "tok_s_per_unit": 125.0,
                "metrics": {"ttft_ms": 2500.0},
            }
        ],
        sla_tiers=sla_dict,
        tolerance_pct=10.0,
    )
    assert r_no_compliant["ok"] is False


def test_r3_03_final_answer_prose_override_and_nested_boxed() -> None:
    assert (
        verifier.evaluate_gold_correct(
            {
                "response_text": "Initial answer: ANSWER_000.\nAfter recalculating, my final answer is WRONG."
            },
            "ANSWER_000",
        )
        is False
    )
    assert (
        verifier.evaluate_gold_correct(
            {"response_text": "Answer: 42\nWait, actually 99"},
            "42",
        )
        is False
    )
    assert (
        verifier.evaluate_gold_correct(
            {"response_text": r"<think>draft</think>Therefore \boxed{\frac{1}{2}}."},
            r"\frac{1}{2}",
        )
        is True
    )


def test_r3_04_cluster_exec_256kb_no_pipe_deadlock_and_concurrent_barrier(tmp_path: Path) -> None:
    import sys

    tool = Path(__file__).resolve().parent.parent / "tools" / "managed_cluster_exec.py"
    probe_cmd = (
        f"{sys.executable} -c 'import json; print(json.dumps("
        '[{"device_index":0,"mem_used_mib":0,"active_pids":[],"health_ok":True}]))\''
    )

    # 1. Single node writing 300 KiB to stdout + stderr completes fast (< 3s) with timeout_s=3
    out_a = tmp_path / "out_a.json"
    res_a = subprocess.run(
        [
            sys.executable,
            str(tool),
            "--nodes",
            "n0",
            "--run-tag",
            "big_out",
            "--cmd",
            f"{sys.executable} -c \"import sys; sys.stdout.write('X'*307200); sys.stderr.write('Y'*307200)\"",
            "--idle-probe-cmd",
            probe_cmd,
            "--log-dir",
            str(tmp_path / "logs_a"),
            "--out-json",
            str(out_a),
            "--timeout-s",
            "4",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_a.returncode == 0, f"256KB+ output deadlocked or failed: {res_a.stderr}"
    assert json.loads(out_a.read_text("utf-8"))["timed_out"] is False

    # 2. Two nodes rendezvous barrier: fails if serial, succeeds in < 2s when concurrent!
    barrier_dir = tmp_path / "barrier"
    barrier_dir.mkdir()
    peer_py = (
        "import pathlib, time, sys; d=pathlib.Path(sys.argv[1]); n=sys.argv[2]; "
        "(d/n).write_text('ok'); "
        "t0=time.time();\n"
        "while len(list(d.iterdir())) < 2:\n"
        "  assert time.time()-t0 < 2.5, 'serial deadlock!'; time.sleep(0.02)\n"
    )
    script_p = tmp_path / "peer.py"
    script_p.write_text(peer_py, encoding="utf-8")
    out_b = tmp_path / "out_b.json"
    res_b = subprocess.run(
        [
            sys.executable,
            str(tool),
            "--nodes",
            "n0,n1",
            "--run-tag",
            "barrier_run",
            "--jump-cmd-template",
            f"{sys.executable} {script_p} {barrier_dir} {{node}} && bash -c {{cmd}}",
            "--cmd",
            "true",
            "--log-pull-cmd-template",
            "true",
            "--idle-probe-cmd",
            probe_cmd,
            "--log-dir",
            str(tmp_path / "logs_b"),
            "--out-json",
            str(out_b),
            "--timeout-s",
            "5",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_b.returncode == 0, f"Multi-node barrier deadlocked: {res_b.stdout} {res_b.stderr}"


def test_pr3_e2e_default_launcher_to_audit_champion_and_s2_sizing(tmp_path: Path) -> None:
    """End-to-end verification of PR #3 (#7777372612):
    1. 4x8=32 pool, baseline=100, candidate P8+D16=24 (2880 tok/s = 120/GPU) WITHOUT top-level
       `nodes` in handoff_manifest: default launcher -> verify_bundle -> audit-sign -> champion=120.
    2. Pre-bench rejection when claiming used_gpus=4 while effective_config deploys TP8 (client never runs).
    3. S2 ticket leased ['node-0'] (8 GPUs, raw=800 -> 100/GPU): lying nodes=['node-0','node-1'] or
       summary=50 is rejected so Sizing only receives verified 100/GPU."""
    import os
    import re
    import sys

    from rsi import contracts as C

    repo_root = Path(__file__).resolve().parent.parent
    tmp_repo = tmp_path / "repo"
    tmp_repo.mkdir()
    for sub in ("rsi", "docs", "kb", "tools"):
        (tmp_repo / sub).symlink_to(repo_root / sub, target_is_directory=True)
    eng_repo = tmp_path / "eng_repo"
    base_sha = _init_git_engine_repo(eng_repo)
    seal_root = tmp_path / "seals"
    cache_state = {"tokens": 128}

    class _MockEng(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            cache_state["tokens"] = 0
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(
                json.dumps({"cached_tokens": cache_state["tokens"], "running_requests": 0}).encode()
            )

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _MockEng)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        probe_ok = (
            f"{sys.executable} -c 'import json; print(json.dumps("
            '[{"device_index":i,"mem_used_mib":0,"active_pids":[],"health_ok":True} for i in range(8)]))\''
        )
        cid = "pr3_e2e"
        case_dir = tmp_repo / "cases" / cid
        spec = _make_prod_spec(
            cid,
            eng_repo,
            base_sha,
            nodes=["node-0", "node-1", "node-2", "node-3"],
            devices_per_node=8,
            idle_probe_cmd=probe_ok,
            cleanup_cmd_template="true",
            duration_or_request_count=600,
        )
        sp = tmp_path / "seed.json"
        sp.write_text(json.dumps(spec), "utf-8")
        daemon.run_s0_freeze(case_dir, sp, seal_root)

        lock = build_subset_lock(full_count=16, min_count=8, long_ctx_count=4)
        state_store.atomic_write_json(case_dir / "accuracy_subset_lock.json", lock)
        acc_rows = [
            {
                "question_id": q["question_id"],
                "predicted_answer": q["expected_answer"],
                "response_text": f"Answer: {q['expected_answer']}",
                "correct": True,
                "decode_tokens": 16,
                "ignore_eos": False,
            }
            for q in lock["questions"]
        ]
        (case_dir / "accuracy").mkdir(exist_ok=True)
        (case_dir / "accuracy" / "frozen_base.jsonl").write_text(
            "\n".join(json.dumps(r) for r in acc_rows) + "\n", "utf-8"
        )

        # 1. Candidate P8+D16 (24 GPUs, 2880 total tok/s -> 120.0/GPU), NO top-level `nodes` in manifest
        raw_24 = tmp_path / "raw_24"
        write_aiperf_export(
            raw_24,
            scenario=spec["benchmark"]["scenario"],
            tok_s_per_unit=120.0,
            physical_device_count=24,
            concurrency=16,
            duration_s=610.0,
        )
        base_champ = {
            "commit": base_sha,
            "bundle_path": "y0_run",
            "operating_point": {"candidate_concurrency": 16},
            "tok_s_per_unit": 100.0,
        }
        s3_b = _seed_frozen_s3_for_s4(
            case_dir,
            seal_root,
            round_id=1,
            attempt_id=1,
            base_sha=base_sha,
            cand_sha=base_sha,
            concurrency=16,
            pool_config={"p_gpus": 8, "d_gpus": 16},
            physical_device_count=24,
            cand_tps=120.0,
            base_tps=100.0,
            duration_s=610.0,
            acc_rows=acc_rows,
            lock=lock,
            run_prefix="pr3_a1",
            launch_script_text=(
                "#!/usr/bin/env bash\nset -e\n"
                f'echo \'["http://127.0.0.1:{port}"]\' > "$RSI_HEALTH_ENDPOINTS_FILE"\n'
                'echo \'{"nodes":["node-0","node-1","node-2"],"used_gpus":24,"pool_config":{"p_gpus":8,"d_gpus":16},"concurrency":16}\' > "$RSI_EFFECTIVE_CONFIG_FILE"\n'
            ),
            bench_script_text=(
                f'#!/usr/bin/env bash\nset -e\ncp -R "{raw_24}"/* "$RSI_CLIENT_RAW_DIR/"\n'
            ),
            manifest_nodes=None,
            loop_state_updates={
                "y0_status": C.Y0_READY,
                "best_champion": base_champ,
                "working_trunk": dict(base_champ),
            },
        )

        def _auditor_backend(req: dict[str, Any]) -> SessionResult:
            assert req["role"] == C.ROLE_AUDITOR
            env_txt = Path(req["envelope_path"]).read_text("utf-8")
            tok = re.search(r"--audit-token\s+([0-9a-zA-Z_-]+)", env_txt)
            assert tok is not None
            notes_p = (case_dir / "rounds" / "r1" / "attempt_1" / "audit_notes.md").resolve()
            notes_p.write_text("Verified 24 GPUs (P8+D16) cleanly.\n", "utf-8")
            rc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "rsi",
                    "audit-sign",
                    "--case",
                    cid,
                    "--run-dir",
                    str((case_dir / "rounds" / "r1" / "attempt_1" / "s4_run").resolve()),
                    "--verdict",
                    "PASS",
                    "--audit-token",
                    tok.group(1),
                    "--notes",
                    str(notes_p),
                ],
                cwd=str(tmp_repo),
                env={
                    **os.environ,
                    **req["env"],
                    "RSI_SEAL_ROOT": str(seal_root),
                },
                capture_output=True,
                text=True,
                check=False,
            )
            assert rc.returncode == 0, rc.stderr + rc.stdout
            return SessionResult("aud-1", "COMPLETED", 0, 1, True)

        fout = asyncio.run(
            daemon.run_formal_bench(
                case_dir,
                1,
                1,
                s3_b,
                repo_root=Path(__file__).resolve().parent.parent,
                seal_root=seal_root,
                hooks=daemon.DaemonHooks(backend_runner=_auditor_backend),
            )
        )
        assert fout.audit_verdict == "PASS" and fout.best_champion_updated is True
        ls_after = json.loads((case_dir / "loop_state.json").read_text("utf-8"))
        assert ls_after["best_champion"]["tok_s_per_unit"] == pytest.approx(120.0)

        # 1b. 3-node 1P2D omitting p_gpus (only d_gpus=16, 2160 tok/s -> 90/GPU over 24 GPUs, NOT 135): champion stays 120!
        raw_2160 = tmp_path / "raw_2160"
        write_aiperf_export(
            raw_2160,
            scenario=spec["benchmark"]["scenario"],
            tok_s_per_unit=90.0,
            physical_device_count=24,
            concurrency=16,
            duration_s=610.0,
        )
        s3_b2 = _seed_frozen_s3_for_s4(
            case_dir,
            seal_root,
            round_id=1,
            attempt_id=2,
            base_sha=base_sha,
            cand_sha=base_sha,
            concurrency=16,
            pool_config={"d_gpus": 16},
            physical_device_count=24,
            cand_tps=90.0,
            base_tps=120.0,
            duration_s=610.0,
            acc_rows=acc_rows,
            lock=lock,
            run_prefix="pr3_a2",
            launch_script_text=(
                "#!/usr/bin/env bash\nset -e\n"
                f'echo \'["http://127.0.0.1:{port}"]\' > "$RSI_HEALTH_ENDPOINTS_FILE"\n'
                'echo \'{"nodes":["node-0","node-1","node-2"],"pool_config":{"d_gpus":16},"concurrency":16}\' > "$RSI_EFFECTIVE_CONFIG_FILE"\n'
            ),
            bench_script_text=(
                f'#!/usr/bin/env bash\nset -e\ncp -R "{raw_2160}"/* "$RSI_CLIENT_RAW_DIR/"\n'
            ),
            manifest_nodes=["node-0", "node-1", "node-2"],
        )

        def _auditor_a2(req: dict[str, Any]) -> SessionResult:
            env_txt = Path(req["envelope_path"]).read_text("utf-8")
            tok = re.search(r"--audit-token\s+([0-9a-zA-Z_-]+)", env_txt)
            assert tok is not None
            np2 = (case_dir / "rounds" / "r1" / "attempt_2" / "audit_notes.md").resolve()
            np2.write_text("24 GPUs.\n", "utf-8")
            rc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "rsi",
                    "audit-sign",
                    "--case",
                    cid,
                    "--run-dir",
                    str((case_dir / "rounds" / "r1" / "attempt_2" / "s4_run").resolve()),
                    "--verdict",
                    "PASS",
                    "--audit-token",
                    tok.group(1),
                    "--notes",
                    str(np2),
                ],
                cwd=str(tmp_repo),
                env={**os.environ, **req["env"], "RSI_SEAL_ROOT": str(seal_root)},
                capture_output=True,
                text=True,
                check=False,
            )
            assert rc.returncode == 0, rc.stderr + rc.stdout
            return SessionResult("aud-2", "COMPLETED", 0, 1, True)

        fout2 = asyncio.run(
            daemon.run_formal_bench(
                case_dir,
                1,
                2,
                s3_b2,
                repo_root=Path(__file__).resolve().parent.parent,
                seal_root=seal_root,
                hooks=daemon.DaemonHooks(backend_runner=_auditor_a2),
            )
        )
        assert fout2.audit_verdict == "PASS" and fout2.best_champion_updated is False
        ls_after2 = json.loads((case_dir / "loop_state.json").read_text("utf-8"))
        assert ls_after2["best_champion"]["tok_s_per_unit"] == pytest.approx(120.0)

        # 2. Pre-bench blocks BOTH single-node TP8 lying 4 AND 2-replica TP8 (replica_count=2) lying 8; nested TP4=4 matches top-level!
        assert (
            daemon.V.resolve_used_device_count(
                spec,
                {
                    "nodes": ["node-0"],
                    "locked_operating_point": {"used_gpus": 4, "pool_config": {"tp": 4}},
                },
            )
            == 4
        )
        v_rep2: list[str] = []
        daemon.V.resolve_used_device_count(
            spec,
            {
                "nodes": ["node-0", "node-1"],
                "used_gpus": 8,
                "locked_operating_point": {
                    "candidate_concurrency": 16,
                    "pool_config": {"tp": 8, "dp": 1, "replica_count": "2"},
                },
            },
            violations=v_rep2,
        )
        assert v_rep2 and "< deployed topology GPUs (16)" in v_rep2[0]
        # Top-level tp=8 / effective_pool_config.tp=8 with used_gpus=4 & P4+D4=8 vs used_gpus=16
        for rt_cfg in (
            {"used_gpus": 4, "tp": 8},
            {"used_gpus": 4, "effective_pool_config": {"tp": 8}},
        ):
            v_top: list[str] = []
            daemon.V.resolve_used_device_count(
                spec, {"nodes": ["node-0"]}, runtime_sources=(rt_cfg,), violations=v_top
            )
            assert v_top and "< deployed topology GPUs (8)" in v_top[0]
        v_p4d4: list[str] = []
        daemon.V.resolve_used_device_count(
            spec,
            {
                "nodes": ["node-0", "node-1"],
                "used_gpus": 16,
                "pool_config": {"p_gpus": 4, "d_gpus": 4},
            },
            violations=v_p4d4,
        )
        assert v_p4d4 and "conflicting exact GPU totals" in v_p4d4[0]

        # 2. Claiming used_gpus=4 while effective_config deploys TP8 (8 GPUs) aborts BEFORE client_bench!
        bad_b = case_dir / "y0_bundle"
        bad_b.mkdir(exist_ok=True)
        (case_dir / "y0_run" / "engine_logs").mkdir(parents=True, exist_ok=True)
        bad_marker = tmp_path / "client_should_not_run"
        bl, bb = bad_b / "engine_launch.sh", bad_b / "client_bench.sh"
        bl.write_text(
            "#!/usr/bin/env bash\nset -e\n"
            f'echo \'["http://127.0.0.1:{port}"]\' > "$RSI_HEALTH_ENDPOINTS_FILE"\n'
            'echo \'{"pool_config":{"tp":8},"concurrency":16}\' > "$RSI_EFFECTIVE_CONFIG_FILE"\n',
            "utf-8",
        )
        bb.write_text(f'#!/usr/bin/env bash\ntouch "{bad_marker}"\n', "utf-8")
        bl.chmod(0o755)
        bb.chmod(0o755)
        bad_man = {
            "commit_sha": base_sha,
            "nodes": ["node-0"],
            "used_gpus": 4,
            "locked_operating_point": {"candidate_concurrency": 16, "pool_config": {"tp": 8}},
            "sha256_checksums": {
                "engine_launch.sh": daemon._sha256_file(bl),
                "client_bench.sh": daemon._sha256_file(bb),
            },
        }
        state_store.atomic_write_json(bad_b / "handoff_manifest.json", bad_man)
        with pytest.raises(C.GateError):
            asyncio.run(
                daemon._default_formal_script_runner(
                    case_dir=case_dir,
                    bundle_dir=bad_b,
                    run_dir=case_dir / "y0_run",
                    launch_script=bl,
                    bench_script=bb,
                    manifest=bad_man,
                    spec=spec,
                    commit_c=base_sha,
                    run_id="bad_lie",
                    nodes=["node-0"],
                    physical_device_count=4,
                    fenv={},
                )
            )
        assert not bad_marker.exists()

        # Even when the topology matches, the runtime cannot shrink the selected deployment.
        s4 = case_dir / "rounds/r1/attempt_3/s4_run"
        (s4 / "engine_logs").mkdir(parents=True)
        bl.write_text(
            "#!/usr/bin/env bash\nset -e\n"
            f'echo \'["http://127.0.0.1:{port}"]\' > "$RSI_HEALTH_ENDPOINTS_FILE"\n'
            'echo \'{"pool_config":{"tp":8},"used_gpus":8}\' > "$RSI_EFFECTIVE_CONFIG_FILE"\n',
            "utf-8",
        )
        with pytest.raises(C.GateError, match="device count"):
            asyncio.run(
                daemon._default_formal_script_runner(
                    case_dir=case_dir,
                    bundle_dir=bad_b,
                    run_dir=s4,
                    launch_script=bl,
                    bench_script=bb,
                    manifest={
                        "nodes": ["node-0", "node-1"],
                        "locked_operating_point": {
                            "pool_config": {"tp": 8},
                            "candidate_concurrency": 16,
                        },
                    },
                    spec=spec,
                    commit_c=base_sha,
                    run_id="changed_deployment",
                    nodes=["node-0", "node-1"],
                    physical_device_count=16,
                    fenv={},
                )
            )
        assert not (s4 / "run_invocation.json").exists() and not bad_marker.exists()

        # 3. S2 isolated single-variable checks + recon omitting devices_per_node (inherits 8 from spec),
        #    plus parallel RoundSizing start and next-round S2 calibration seeing ONLY verified `w_good`:
        sizing_seen_prompts_by_tid: dict[str, str] = {}
        sizing_done_events: dict[str, asyncio.Event] = {}
        sizing_ver = {"v": 0}
        tids_s2 = ("w_good", "w_bad_nodes", "w_bad_summary", "w_bad_eff_cfg")

        async def _s2_backend(req: dict[str, Any]) -> SessionResult:
            tid, role = req["task_id"], req["role"]
            out_paths = [Path(p) for p in req.get("output_paths", [])]
            p_txt = Path(req["envelope_path"]).read_text("utf-8")
            if role == C.ROLE_ARCHITECT and "plan" in tid:
                rnd = 3 if tid.startswith("r3_") else 2
                tasks_for_round = (
                    [
                        {
                            "task_id": "r3_probe_noop",
                            "role": "worker",
                            "status": "PENDING",
                            "node_count_requested": 1,
                            "pixelwise_exact": True,
                            "activation_proof": {
                                "proof_type": "log_marker",
                                "locator": "HIT_OK",
                                "expected_predicate": "count > 0",
                                "forbidden_fallbacks": [],
                            },
                        }
                    ]
                    if rnd == 3
                    else [
                        {
                            "task_id": t_id,
                            "role": "worker",
                            "status": "PENDING",
                            "node_count_requested": 1,
                            "pixelwise_exact": True,
                            "activation_proof": {
                                "proof_type": "log_marker",
                                "locator": "HIT_OK",
                                "expected_predicate": "count > 0",
                                "forbidden_fallbacks": [],
                            },
                        }
                        for t_id in tids_s2
                    ]
                )
                state_store.atomic_write_json(
                    case_dir / "rounds" / f"r{rnd}" / "attempt_1" / "wave_manifest.json",
                    {
                        "case_id": cid,
                        "round": rnd,
                        "attempt": 1,
                        "s2_mode": "DEV_OPT",
                        "round_intent": "perf_optimization",
                        "base_trunk": {"commit": base_sha},
                        "tasks": tasks_for_round,
                    },
                )
                return SessionResult("a2", "COMPLETED", 0, 1, True)
            if role == C.ROLE_WORKER:
                rnd = 3 if tid.startswith("r3_") else 2
                mr = case_dir / "rounds" / f"r{rnd}" / "attempt_1" / "module_runs" / tid
                (mr / "engine_logs").mkdir(parents=True, exist_ok=True)
                (mr / "engine_logs" / "s.log").write_text("HIT_OK\n", "utf-8")
                write_aiperf_export(
                    mr / "client_raw",
                    tok_s_per_unit=100.0,
                    physical_device_count=8,
                    concurrency=16,
                    duration_s=610.0,
                    scenario="synthetic_chat_v1",
                )
                state_store.atomic_write_json(
                    mr / "launch_delta.json",
                    {
                        "schema_version": "rsi.launch_delta.v1",
                        "task_id": tid,
                        "env_add_or_override": {},
                        "env_remove": [],
                        "cli_args_add": [],
                        "cli_args_remove": [],
                    },
                )
                leased_one = [x for x in req["env"]["RSI_ALLOWED_NODES"].split(",") if x]
                wr_doc: dict[str, Any] = {
                    "case_id": cid,
                    "task_id": tid,
                    "round": rnd,
                    "attempt": 1,
                    "base_commit_sha": base_sha,
                    "result_commit_sha": base_sha,
                    "status": "PASS",
                    "pixelwise_exact": True,
                    "activation_verified": True,
                    "activation_proof": {
                        "proof_type": "log_marker",
                        "locator": "HIT_OK",
                        "expected_predicate": "count > 0",
                        "forbidden_fallbacks": [],
                    },
                    "nodes": leased_one,
                    "performance_summary": {
                        "concurrency": 16,
                        "candidate_tok_s_per_unit": 100.0,
                        "measured_tok_s_per_unit": 100.0,
                    },
                    "counter_evidence": None,
                }
                if tid == "w_bad_nodes":
                    other_n = next(f"node-{i}" for i in range(4) if f"node-{i}" not in leased_one)
                    wr_doc["nodes"] = [other_n]  # Same 1-node count, ONLY node name swapped!
                elif tid == "w_bad_summary":
                    wr_doc["performance_summary"] = {
                        "concurrency": 16,
                        "candidate_tok_s_per_unit": 50.0,
                        "measured_tok_s_per_unit": 50.0,
                    }  # ONLY summary mutated
                elif tid == "w_bad_eff_cfg":
                    wr_doc["performance_summary"] = {
                        "concurrency": 16,
                        "candidate_tok_s_per_unit": 200.0,
                        "measured_tok_s_per_unit": 200.0,
                    }
                    state_store.atomic_write_json(
                        mr / "effective_config.json",
                        {"used_gpus": 4, "tp": 8},  # Top-level tp=8 in effective_config!
                    )
                state_store.atomic_write_json(mr / "worker_result.json", wr_doc)
                return SessionResult(f"w-{tid}", "COMPLETED", 0, 1, True)
            if role == C.ROLE_SIZING:
                sizing_seen_prompts_by_tid[tid] = p_txt
                sizing_ver["v"] += 1
                state_store.atomic_write_json(
                    out_paths[0],
                    _valid_sizing_model_state(cid, model_version=sizing_ver["v"]),
                )
                ev = sizing_done_events.get(tid)
                if ev is not None:
                    ev.set()
                return SessionResult("sz-2", "COMPLETED", 0, 1, True)
            if role == C.ROLE_ARCHITECT and "review" in tid:
                rnd = 3 if tid.startswith("r3_") else 2
                sz_ev = sizing_done_events.get(f"r{rnd}_a1_sizing_online")
                if sz_ev is not None:
                    await asyncio.wait_for(sz_ev.wait(), timeout=5.0)
                wm_p = case_dir / "rounds" / f"r{rnd}" / "attempt_1" / "wave_manifest.json"
                wm = json.loads(wm_p.read_text("utf-8"))
                if rnd == 2:
                    wm["tasks"][0]["status"] = "APPROVED_FOR_S3"
                    for idx in (1, 2, 3):
                        wm["tasks"][idx]["status"] = "SHELVED"
                else:
                    for t in wm["tasks"]:
                        t["status"] = "SHELVED"
                state_store.atomic_write_json(wm_p, wm)
                state_store.atomic_write_json(
                    case_dir / "shelved_hypotheses.json",
                    {
                        "schema_version": "rsi.shelved_hypotheses.v1",
                        "case_id": cid,
                        "hypotheses": [],
                    },
                )
                return SessionResult("ar-2", "COMPLETED", 0, 1, True)
            raise AssertionError(f"unexpected {tid}")

        state_store.atomic_write_json(
            case_dir / "cluster_model_recon.json",
            {"nodes": [{"node_id": f"node-{i}"} for i in range(4)]},  # NO devices_per_node!
        )
        state_store.atomic_write_json(case_dir / "workload_replay.json", _valid_workload_replay())

        s2_clean_nodes: list[list[str]] = []

        async def _run_r2_and_r3_calibration() -> C.S2Outcome:
            sizing_done_events["r2_a1_sizing_online"] = asyncio.Event()
            sizing_done_events["r3_a1_sizing_online"] = asyncio.Event()

            def _s2_clean_exec(nodes: list[str], **_k: Any) -> dict[str, Any]:
                s2_clean_nodes.append(list(nodes))
                return {
                    "ok": True,
                    "logs_pulled": True,
                    "cleanup_succeeded": True,
                    "probe_succeeded": True,
                    "all_devices_clean": True,
                    "postrun_devices": [
                        probe
                        for n in nodes
                        for probe in FakeNodeState(node_id=n, devices_per_node=8).to_device_probes()
                    ],
                }

            s2_hooks = daemon.DaemonHooks(
                backend_runner=_s2_backend,
                cluster_exec_fn=_s2_clean_exec,
            )
            out_r2 = await daemon.run_s2_wave(
                case_dir,
                2,
                1,
                s2_mode=C.S2_MODE_DEV_OPT,
                repo_root=Path(__file__).resolve().parent.parent,
                seal_root=seal_root,
                hooks=s2_hooks,
            )
            # Prepare next-round S2 calibration (R3) to observe verified R2 module outputs
            ls_r3 = json.loads((case_dir / "loop_state.json").read_text("utf-8"))
            assert not ls_r3.get("quarantined_nodes")
            ls_r3["stage"] = C.S2_OPTIMIZE
            ls_r3["current_round"] = 3
            ls_r3["current_attempt"] = 1
            daemon._save_seal(case_dir, ls_r3, seal_root)
            await daemon.run_s2_wave(
                case_dir,
                3,
                1,
                s2_mode=C.S2_MODE_DEV_OPT,
                repo_root=Path(__file__).resolve().parent.parent,
                seal_root=seal_root,
                hooks=s2_hooks,
            )
            return out_r2

        s2_out_r2 = asyncio.run(_run_r2_and_r3_calibration())
        assert len(s2_clean_nodes) == 5
        assert not json.loads((case_dir / "loop_state.json").read_text("utf-8")).get(
            "quarantined_nodes"
        )
        assert s2_out_r2.approved_task_ids == ["w_good"]
        assert "r2_a1_sizing_online" in sizing_seen_prompts_by_tid
        assert "r3_a1_sizing_online" in sizing_seen_prompts_by_tid
        # Parallel RoundSizing in R2 starts ahead of R2 module completion (never sees unbuilt R2 worker_result);
        # next-round R3 S2 calibration receives ONLY verified `w_good/worker_result.json`!
        assert "w_good/worker_result.json" not in sizing_seen_prompts_by_tid["r2_a1_sizing_online"]
        r3_sz_prompt = sizing_seen_prompts_by_tid["r3_a1_sizing_online"]
        assert "w_good/worker_result.json" in r3_sz_prompt
        for bad_tid in ("w_bad_nodes", "w_bad_summary", "w_bad_eff_cfg"):
            assert f"{bad_tid}/worker_result.json" not in r3_sz_prompt
        # Verify same-attempt re-entry (without leased_nodes in memory) STILL blocks w_bad_nodes via dispatch record!
        mr_bad = case_dir / "rounds" / "r2" / "attempt_1" / "module_runs" / "w_bad_nodes"
        re_vb = daemon.V.verify_bundle(
            mr_bad, spec, ls_after2, mode="module_bench", case_dir=case_dir
        )
        assert not re_vb.passed and any("outside allowed ceiling" in x for x in re_vb.violations)
    finally:
        srv.shutdown()
        srv.server_close()
