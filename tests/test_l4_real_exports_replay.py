"""Layer 4 Real Export Replay & Board State Aggregation Tests (TC-39 through TC-42).

Exercises real `tests/fixtures/real_exports/sample_run_01/` (strictly read-only!),
`rsi.verifier`, `rsi.adapters.aiperf`, `rsi.paths`, `rsi.board.server`, and
`rsi.__main__` (`verify-bundle`) purely locally with zero network/cluster access.
"""

from __future__ import annotations

import copy
import json
import shutil
from pathlib import Path
from typing import Any

import pytest

from rsi import __main__ as rsi_cli
from rsi import daemon, paths, verifier
from rsi.board import server as board_server
from rsi.contracts import (
    G04_PATH_BOUNDS_OR_SYMLINK,
    G13_ACTIVATION_PROOF_UNMET,
    G15_FORMAL_CONTRACT_VIOLATION,
    INTENT_PERF_OPT,
    S2_MODE_DEBUG_FIX,
    S2_OPTIMIZE,
    S3_INTEGRATE,
    GateError,
)
from tests.fake_cluster_harness import (
    make_case_spec,
    read_json,
    sha1_tag,
    utc_now_iso,
    write_json,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_RUN_01 = REPO_ROOT / "tests" / "fixtures" / "real_exports" / "sample_run_01"


def _clone_sample_run_01_as_formal_compliant(
    dest_run_dir: Path,
    *,
    case_id: str,
    commit_c: str,
    physical_device_count: int = 8,
    override_export: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Copy real `sample_run_01` into an isolated temp dir, optionally patching fields for formal verification."""
    client_raw_dir = dest_run_dir / "client_raw"
    logs_dir = client_raw_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    (dest_run_dir / "engine_logs").mkdir(parents=True, exist_ok=True)

    # Copy real pre_score_cache_zero.json untouched
    shutil.copyfile(
        SAMPLE_RUN_01 / "pre_score_cache_zero.json",
        dest_run_dir / "pre_score_cache_zero.json",
    )

    raw_export = read_json(SAMPLE_RUN_01 / "client_raw" / "profile_export_aiperf.json")
    export_data = copy.deepcopy(raw_export)

    # Clear warmup & mark formal submission valid by default for compliant clone
    export_data.pop("warmup_metrics", None)
    if isinstance(export_data.get("input_config"), dict):
        export_data["input_config"]["unsafe_override"] = False
    if isinstance(export_data.get("metadata"), dict):
        export_data["metadata"]["submission_valid"] = True
        export_data["metadata"]["submission_invalid_reasons"] = []
    # Also handle nested submission_valid location in real sample_run_01
    for section in export_data.values():
        if isinstance(section, dict) and "submission_valid" in section:
            section["submission_valid"] = True
            if "submission_invalid_reasons" in section:
                section["submission_invalid_reasons"] = []
    export_data["submission_valid"] = True

    if override_export:
        for k, v in override_export.items():
            export_data[k] = v

    write_json(client_raw_dir / "profile_export_aiperf.json", export_data)

    # Copy only Profiling phase lines from real aiperf.log so warmup_request_count == 0
    raw_log_lines = (
        (SAMPLE_RUN_01 / "client_raw" / "logs" / "aiperf.log")
        .read_text(encoding="utf-8")
        .splitlines()
    )
    profiling_lines = [ln for ln in raw_log_lines if "warmup" not in ln.lower()]
    (logs_dir / "aiperf.log").write_text("\n".join(profiling_lines) + "\n", encoding="utf-8")

    write_json(
        dest_run_dir / "meta_and_git.json",
        {
            "schema_version": "rsi.meta_and_git.v1",
            "case_id": case_id,
            "run_id": f"{case_id}_formal",
            "commit_c": commit_c,
            "commit_sha": commit_c,
            "physical_device_count": physical_device_count,
            "recorded_at": utc_now_iso(),
        },
    )
    write_json(
        dest_run_dir / "run_invocation.json",
        {
            "schema_version": "rsi.run_invocation.v1",
            "case_id": case_id,
            "run_id": f"{case_id}_formal",
            "commit_c": commit_c,
            "physical_device_count": physical_device_count,
            "disable_client_warmup": True,
            "env": {"RSI_DISABLE_CLIENT_WARMUP": "1"},
            "invoked_at": utc_now_iso(),
        },
    )
    return export_data


# ---------------------------------------------------------------------------
# TC-39: Real Exports Replay — Healthy Packages (Multi-Version & Multi-Unit)
# ---------------------------------------------------------------------------
def test_l4_real_exports_replay_healthy_packages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """TC-39: Replays real sample_run_01 + multi-version/unit healthy packages with zero error & exact metrics."""
    assert (SAMPLE_RUN_01 / "client_raw" / "profile_export_aiperf.json").is_file()
    assert (SAMPLE_RUN_01 / "pre_score_cache_zero.json").is_file()

    # 1. Verbatim read-only replay of real archived sample_run_01
    raw_truth = read_json(SAMPLE_RUN_01 / "client_raw" / "profile_export_aiperf.json")
    exp_real = verifier.recompute_from_export_dir(
        SAMPLE_RUN_01 / "client_raw",
        physical_device_count=8,
    )
    expected_total_tok_s = float(raw_truth["output_token_throughput"]["avg"])
    expected_ttft_ms = float(raw_truth["time_to_first_token"]["avg"])
    expected_tpot_ms = float(raw_truth["inter_token_latency"]["avg"])
    expected_dur_s = float(raw_truth["benchmark_duration"]["avg"])

    assert exp_real.tool_version == "0.13.0+schema1.4"
    assert exp_real.is_complete is True
    assert exp_real.was_cancelled is False
    assert exp_real.cancelled_request_count == 0
    assert exp_real.in_flight_at_exit == 0
    assert exp_real.error_rate == 0.0
    assert exp_real.concurrency == 8
    assert exp_real.total_tok_s == pytest.approx(expected_total_tok_s, rel=1e-6)
    assert exp_real.tok_s_per_unit == pytest.approx(expected_total_tok_s / 8.0, rel=1e-6)
    assert exp_real.ttft_ms == pytest.approx(expected_ttft_ms, rel=1e-6)
    assert exp_real.tpot_ms == pytest.approx(expected_tpot_ms, rel=1e-6)
    assert exp_real.itl_ms == pytest.approx(expected_tpot_ms, rel=1e-6)
    assert exp_real.duration_s == pytest.approx(expected_dur_s, rel=1e-6)
    # Distinguish successful parsing vs formal submission validity on sample_run_01 (unsafe_override + 9 warmup reqs)
    assert exp_real.submission_valid is False
    assert exp_real.warmup_request_count == 9

    # 2. Multi-version & alternate-unit healthy replay (schema 2.0, s / us / ms unit conversion)
    alt_dir = tmp_path / "alt_units_raw"
    alt_dir.mkdir(parents=True, exist_ok=True)
    write_json(
        alt_dir / "profile_export_aiperf.json",
        {
            "schema_version": "2.0",
            "aiperf_version": "0.14.2",
            "is_complete": True,
            "was_cancelled": False,
            "cancelled_request_count": 0,
            "in_flight_at_exit": 0,
            "submission_valid": True,
            "concurrency": 8,
            "metrics": {
                "output_token_throughput": {"unit": "tokens/sec", "avg": expected_total_tok_s},
                "time_to_first_token": {"unit": "s", "avg": expected_ttft_ms / 1000.0},
                "inter_token_latency": {"unit": "us", "avg": expected_tpot_ms * 1000.0},
                "benchmark_duration": {"unit": "ms", "avg": expected_dur_s * 1000.0},
                "request_error_rate": {"unit": "%", "avg": 0.0},
            },
        },
    )
    exp_alt = verifier.recompute_from_export_dir(alt_dir, physical_device_count=8)
    assert exp_alt.tool_version == "0.14.2+schema2.0"
    assert exp_alt.tok_s_per_unit == pytest.approx(exp_real.tok_s_per_unit, rel=1e-5)
    assert exp_alt.ttft_ms == pytest.approx(exp_real.ttft_ms, rel=1e-5)
    assert exp_alt.tpot_ms == pytest.approx(exp_real.tpot_ms, rel=1e-5)
    assert exp_alt.duration_s == pytest.approx(exp_real.duration_s, rel=1e-5)

    # 3. Full formal bundle verification via `python3 -m rsi verify-bundle` CLI on compliant sample_run_01 clone
    fake_repo = tmp_path / "repo"
    case_id = "case_tc39"
    case_dir = fake_repo / "cases" / case_id
    seal_root = tmp_path / "seals"
    commit_c = sha1_tag("tc39_commit")
    seed_spec = make_case_spec(
        case_id,
        base_commit=commit_c,
        node_count=1,
        devices_per_node=8,
        allowed_nodes=["node-01"],
        duration_s=600,
    )
    seed_path = write_json(tmp_path / "seed_tc39.json", seed_spec)
    daemon.run_s0_freeze(case_dir, seed_path, seal_root)

    run_dir = case_dir / "rounds" / "r1" / "attempt_1" / "s4_run"
    _clone_sample_run_01_as_formal_compliant(
        run_dir,
        case_id=case_id,
        commit_c=commit_c,
        physical_device_count=8,
    )

    monkeypatch.setattr(rsi_cli, "_repo_root", lambda: fake_repo)
    capsys.readouterr()
    rc = rsi_cli.main(
        [
            "verify-bundle",
            "--case",
            case_id,
            "--mode",
            "formal_e2e",
            "--dir",
            "rounds/r1/attempt_1/s4_run",
        ]
    )
    out_json = json.loads(capsys.readouterr().out.strip())
    assert rc == 0
    assert out_json["ok"] is True
    assert out_json["gate_code"] is None
    assert out_json["data"]["commit_c"] == commit_c
    assert out_json["data"]["metrics"]["tok_s_per_unit"] == pytest.approx(
        expected_total_tok_s / 8.0, rel=1e-5
    )
    assert out_json["data"]["metrics"]["ttft_ms"] == pytest.approx(expected_ttft_ms, rel=1e-5)
    assert out_json["data"]["metrics"]["tpot_ms"] == pytest.approx(expected_tpot_ms, rel=1e-5)


# ---------------------------------------------------------------------------
# TC-40: Real Exports Replay — Server Errors & Mid-Run Cancellation (G15)
# ---------------------------------------------------------------------------
def test_l4_real_exports_replay_error_and_cancelled_packages(tmp_path: Path) -> None:
    """TC-40: Parser never crashes on errored/cancelled/invalid exports and G15 rejects formal acceptance."""
    spec = make_case_spec(
        "case_tc40",
        node_count=1,
        devices_per_node=8,
        allowed_nodes=["node-01"],
        duration_s=600,
    )
    cache_zero = read_json(SAMPLE_RUN_01 / "pre_score_cache_zero.json")
    commit_c = sha1_tag("tc40_commit")

    # Package A: Mid-run manual cancellation + incomplete drain
    run_cancelled = tmp_path / "run_cancelled"
    _clone_sample_run_01_as_formal_compliant(
        run_cancelled,
        case_id="case_tc40",
        commit_c=commit_c,
        physical_device_count=8,
        override_export={
            "was_cancelled": True,
            "is_complete": False,
            "cancelled_request_count": 17,
            "in_flight_at_exit": 3,
        },
    )
    # Overwrite aiperf.log with cancelled PhaseRunner stats so log and JSON agree
    (run_cancelled / "client_raw" / "logs" / "aiperf.log").write_text(
        "2026-12-15 18:30:00.000 - PhaseRunner - WARNING - User cancelled profiling | completed=21, cancelled=17, in_flight=3, errors=0\n"
        "2026-12-15 18:30:00.100 - records_manager - INFO - PhaseRecordsStats(final_requests_completed=21, final_requests_cancelled=17, final_request_errors=0, was_cancelled=True, success_records=21, error_records=0)\n",
        encoding="utf-8",
    )

    exp_cancelled = verifier.recompute_from_export_dir(
        run_cancelled / "client_raw",
        physical_device_count=8,
    )
    assert exp_cancelled.was_cancelled is True
    assert exp_cancelled.is_complete is False
    assert exp_cancelled.cancelled_request_count == 17
    assert exp_cancelled.in_flight_at_exit == 3

    res_cancelled = verifier.verify_formal_contract(exp_cancelled, cache_zero, spec)
    assert res_cancelled.passed is False
    assert res_cancelled.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # Package B: Heavy server-side errors + truncated export
    run_errored = tmp_path / "run_errored"
    _clone_sample_run_01_as_formal_compliant(
        run_errored,
        case_id="case_tc40",
        commit_c=commit_c,
        physical_device_count=8,
        override_export={
            "is_complete": False,
            "was_cancelled": False,
            "in_flight_at_exit": 5,
            "request_error_rate": {"unit": "%", "avg": 45.0},
            "error_summary": [
                {"code": 500, "message": "Internal Server Error", "count": 42},
                {"code": 503, "message": "Service Unavailable", "count": 12},
            ],
        },
    )
    (run_errored / "client_raw" / "logs" / "aiperf.log").write_text(
        "2026-12-15 18:31:00.000 - PhaseRunner - ERROR - Profiling aborted | completed=66, cancelled=0, in_flight=5, errors=54\n",
        encoding="utf-8",
    )

    exp_errored = verifier.recompute_from_export_dir(
        run_errored / "client_raw",
        physical_device_count=8,
    )
    assert exp_errored.is_complete is False
    assert exp_errored.in_flight_at_exit == 5
    assert exp_errored.error_rate == pytest.approx(0.45, rel=1e-4)

    res_errored = verifier.verify_formal_contract(exp_errored, cache_zero, spec)
    assert res_errored.passed is False
    assert res_errored.gate_code == G15_FORMAL_CONTRACT_VIOLATION

    # Package C: Real untouched sample_run_01 has submission_valid=False (unsafe_override) & warmup=9 -> G15 rejects formal acceptance
    exp_real_raw = verifier.recompute_from_export_dir(
        SAMPLE_RUN_01 / "client_raw",
        physical_device_count=8,
    )
    res_real_formal = verifier.verify_formal_contract(exp_real_raw, cache_zero, spec)
    assert res_real_formal.passed is False
    assert res_real_formal.gate_code == G15_FORMAL_CONTRACT_VIOLATION


# ---------------------------------------------------------------------------
# TC-41: Prefixed Case Paths (`cases/<case_id>/...`) Deduplication & Replay
# ---------------------------------------------------------------------------
def test_l4_real_exports_replay_prefixed_case_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """TC-41: paths.resolve_case_path() deduplicates `cases/<id>/...` prefixes and recomputation passes cleanly."""
    fake_repo = tmp_path / "repo"
    case_id = "case_tc41"
    case_dir = fake_repo / "cases" / case_id
    seal_root = tmp_path / "seals"
    commit_c = sha1_tag("tc41_commit")

    seed_spec = make_case_spec(
        case_id,
        base_commit=commit_c,
        node_count=1,
        devices_per_node=8,
        allowed_nodes=["node-01"],
        duration_s=600,
    )
    seed_path = write_json(tmp_path / "seed_tc41.json", seed_spec)
    daemon.run_s0_freeze(case_dir, seed_path, seal_root)

    run_dir = case_dir / "rounds" / "r1" / "attempt_1" / "s4_run"
    _clone_sample_run_01_as_formal_compliant(
        run_dir,
        case_id=case_id,
        commit_c=commit_c,
        physical_device_count=8,
    )

    canonical_raw = (run_dir / "client_raw").resolve()
    prefixed_variants = [
        "rounds/r1/attempt_1/s4_run/client_raw",
        f"cases/{case_id}/rounds/r1/attempt_1/s4_run/client_raw",
        f"cases/{case_id}/cases/{case_id}/rounds/r1/attempt_1/s4_run/client_raw",
        str(canonical_raw),
    ]
    for raw_ref in prefixed_variants:
        resolved = paths.resolve_case_path(
            case_dir,
            fake_repo,
            raw_ref,
            must_exist=True,
            expect_dir=True,
        )
        assert resolved == canonical_raw
        exp = verifier.recompute_from_export_dir(resolved, physical_device_count=8)
        assert exp.is_complete is True
        assert exp.tok_s_per_unit > 0.0

    # CLI `verify-bundle` also accepts prefixed `cases/<case_id>/...` path cleanly
    monkeypatch.setattr(rsi_cli, "_repo_root", lambda: fake_repo)
    capsys.readouterr()
    rc = rsi_cli.main(
        [
            "verify-bundle",
            "--case",
            case_id,
            "--mode",
            "formal_e2e",
            "--dir",
            f"cases/{case_id}/rounds/r1/attempt_1/s4_run",
        ]
    )
    payload = json.loads(capsys.readouterr().out.strip())
    assert rc == 0
    assert payload["ok"] is True

    # Ensure path traversal escape remains hard-blocked with G04
    with pytest.raises(GateError) as exc_escape:
        paths.resolve_case_path(
            case_dir,
            fake_repo,
            f"cases/{case_id}/../../outside_secret.txt",
            must_exist=False,
        )
    assert exc_escape.value.gate_code == G04_PATH_BOUNDS_OR_SYMLINK


# ---------------------------------------------------------------------------
# TC-42: Board State Aggregation — Dual Pointers, Real Nodes, Quarantine, Lights
# ---------------------------------------------------------------------------
def test_l4_board_state_dual_pointer_and_real_nodes_aggregation(tmp_path: Path) -> None:
    """TC-42: board.server.build_board_state aggregates real allowed_nodes (1 QUARANTINED), dual pointers, active receipt, and task lights."""
    case_id = "case_tc42"
    case_dir = tmp_path / "repo" / "cases" / case_id
    case_dir.mkdir(parents=True, exist_ok=True)

    real_nodes = ["node-alpha", "node-beta", "node-gamma", "node-delta"]
    champ_commit = sha1_tag("tc42_champ_r1")
    trunk_commit = sha1_tag("tc42_trunk_r3")

    spec = make_case_spec(
        case_id,
        base_commit=champ_commit,
        node_count=4,
        devices_per_node=8,
        allowed_nodes=real_nodes,
    )
    write_json(case_dir / "case_spec.json", spec)
    write_json(
        case_dir / "cluster_model_recon.json",
        {
            "schema_version": "rsi.cluster_model_recon.v1",
            "nodes": real_nodes,
            "node_count": len(real_nodes),
            "devices_per_node": 8,
            "physical_device_count": 32,
        },
    )

    # Multi-round ledger with cross-generation dual-pointer trajectory (150 -> 80 -> 115)
    ledger_rows = [
        {
            "round": 1,
            "attempt": 1,
            "commit_sha": champ_commit,
            "tok_s_per_unit": 150.0,
            "is_new_champion": True,
            "audit_verdict": "PASS",
        },
        {
            "round": 2,
            "attempt": 1,
            "commit_sha": sha1_tag("tc42_r2"),
            "tok_s_per_unit": 80.0,
            "is_new_champion": False,
            "audit_verdict": "PASS",
        },
        {
            "round": 3,
            "attempt": 1,
            "commit_sha": trunk_commit,
            "tok_s_per_unit": 115.0,
            "is_new_champion": False,
            "audit_verdict": "PASS",
        },
    ]
    (case_dir / "e2e_ledger.jsonl").write_text(
        "\n".join(json.dumps(r) for r in ledger_rows) + "\n",
        encoding="utf-8",
    )

    loop_state = {
        "schema_version": "rsi.loop_state.v1",
        "case_id": case_id,
        "case_instance_id": "inst-tc42",
        "stage": S2_OPTIMIZE,
        "s2_mode": S2_MODE_DEBUG_FIX,
        "round_intent": INTENT_PERF_OPT,
        "current_round": 3,
        "current_attempt": 1,
        "best_champion": {
            "commit": champ_commit,
            "bundle_path": "rounds/r1/attempt_1/s3_bundle",
            "operating_point": {
                "candidate_concurrency": 16,
                "arch_label": "gen1-champ",
                "roofline_headroom_pct": 18.5,
            },
            "tok_s_per_unit": 150.0,
            "source_round": 1,
        },
        "working_trunk": {
            "commit": trunk_commit,
            "bundle_path": "rounds/r3/attempt_1/s3_bundle",
            "operating_point": {
                "candidate_concurrency": 24,
                "arch_label": "gen2-trunk",
                "roofline_headroom_pct": 44.0,
            },
            "tok_s_per_unit": 115.0,
            "source_round": 3,
        },
        "quarantined_nodes": [{"node_id": "node-gamma", "reason": "G12_POSTRUN_DEVICE_NOT_IDLE"}],
        "node_leases": {
            "node-alpha": {
                "status": "LEASED",
                "task_id": "r3_a1_t01",
                "run_tag": "run_r3_t01",
                "mem_used_mib": 16384,
                "health_ok": True,
            },
            "node-beta": {
                "status": "IDLE",
                "task_id": None,
                "run_tag": None,
                "mem_used_mib": 0,
                "health_ok": True,
            },
            "node-delta": {
                "status": "IDLE",
                "task_id": None,
                "run_tag": None,
                "mem_used_mib": 0,
                "health_ok": True,
            },
        },
    }
    write_json(case_dir / "loop_state.json", loop_state)

    attempt_dir = case_dir / "rounds" / "r3" / "attempt_1"
    write_json(
        attempt_dir / "failure_receipt.json",
        {
            "schema_version": "rsi.failure_receipt.v1",
            "case_id": case_id,
            "round": 3,
            "attempt": 1,
            "failed_stage": S3_INTEGRATE,
            "triggered_gate_id": G13_ACTIVATION_PROOF_UNMET,
            "io_scribe_summary": "r3_a1_t02 silently fell back to legacy path (FALLBACK_TRIGGERED=5).",
        },
    )
    write_json(
        attempt_dir / "wave_manifest.json",
        {
            "schema_version": "rsi.wave_manifest.v1",
            "round": 3,
            "attempt": 1,
            "base_trunk": {"commit_sha": trunk_commit},
            "tasks": [
                {
                    "task_id": "r3_a1_t01",
                    "role": "worker",
                    "status": "PASSED",
                    "pixelwise_exact": True,
                },
                {
                    "task_id": "r3_a1_t02",
                    "role": "worker",
                    "status": "FAILED",
                    "pixelwise_exact": False,
                },
                {
                    "task_id": "r3_a1_t03",
                    "role": "profiler",
                    "status": "PENDING",
                    "pixelwise_exact": False,
                },
            ],
        },
    )
    write_json(
        attempt_dir / "module_runs" / "r3_a1_t01" / "worker_result.json",
        {
            "task_id": "r3_a1_t01",
            "role": "worker",
            "status": "PASSED",
            "pixelwise_exact": True,
            "activation_verified": True,
            "activation_hits": 256,
            "fallback_count": 0,
            "activation_proof": {"proof_type": "metric_counter", "locator": "ACTIVATION_HIT"},
        },
    )
    write_json(
        attempt_dir / "module_runs" / "r3_a1_t02" / "worker_result.json",
        {
            "task_id": "r3_a1_t02",
            "role": "worker",
            "status": "FAILED",
            "pixelwise_exact": False,
            "activation_verified": False,
            "activation_hits": 0,
            "fallback_count": 5,
            "activation_proof": {"proof_type": "metric_counter", "locator": "ACTIVATION_HIT"},
            "accuracy_min_summary": {
                "passed": True,
                "baseline_score": 0.90,
                "candidate_score": 0.92,
            },
        },
    )
    write_json(
        attempt_dir / "sizing_recommendation.json",
        {
            "recommended_operating_point": {
                "concurrency_c_star": 16,
                "predicted_tok_s_per_unit": 118.0,
            },
        },
    )
    write_json(
        attempt_dir / "s3_bundle" / "handoff_manifest.json",
        {
            "commit_sha": trunk_commit,
            "locked_operating_point": {
                "candidate_concurrency": 16,
                "selection_method": "abba_direct",
            },
        },
    )
    write_json(
        attempt_dir / "s3_bundle" / "abba_verdict.json",
        {
            "abba_verified": True,
            "sweep_triggered": False,
            "selected_concurrency": 16,
            "sizing_error_pct": 2.54,
            "probed_points": [
                {"concurrency": 16, "tok_s_per_unit": 115.0, "sla_met": True, "point_role": "abba"}
            ],
        },
    )

    board = board_server.build_board_state(case_dir)
    on_disk = read_json(case_dir / "board_state.json")
    assert board == on_disk

    # Strict §10.1 board_state.json schema verification
    required_top_keys = {
        "schema_version",
        "case_id",
        "updated_at",
        "stage",
        "s2_mode",
        "round_intent",
        "round_id",
        "attempt_id",
        "commit_c",
        "active_failure_receipt",
        "pointers",
        "allowed_nodes",
        "tasks",
        "s3_sizing_reconciliation",
    }
    assert required_top_keys.issubset(board.keys())
    assert board["schema_version"] == "v3.1"
    assert board["case_id"] == case_id
    assert board["stage"] == S2_OPTIMIZE
    assert board["s2_mode"] == S2_MODE_DEBUG_FIX
    assert board["commit_c"] == trunk_commit

    # Real allowed_nodes count & statuses (exact match to 4 real nodes, 1 QUARANTINED)
    nodes_by_id = {n["node_id"]: n for n in board["allowed_nodes"]}
    assert len(board["allowed_nodes"]) == len(real_nodes) == 4
    assert list(nodes_by_id.keys()) == real_nodes
    assert nodes_by_id["node-alpha"]["status"] == "LEASED"
    assert nodes_by_id["node-alpha"]["task_id"] == "r3_a1_t01"
    assert nodes_by_id["node-beta"]["status"] == "IDLE"
    assert nodes_by_id["node-gamma"]["status"] == "QUARANTINED"
    assert nodes_by_id["node-gamma"]["health_ok"] is False
    assert nodes_by_id["node-gamma"]["quarantine_reason"] == "G12_POSTRUN_DEVICE_NOT_IDLE"
    assert nodes_by_id["node-delta"]["status"] == "IDLE"

    # Independent dual pointers
    champ = board["pointers"]["best_champion"]
    trunk = board["pointers"]["working_trunk"]
    assert champ["commit"] == champ_commit
    assert champ["tok_s_per_unit"] == pytest.approx(150.0)
    assert champ["optimal_concurrency"] == 16
    assert champ["round_id"] == 1
    assert trunk["commit"] == trunk_commit
    assert trunk["tok_s_per_unit"] == pytest.approx(115.0)
    assert trunk["optimal_concurrency"] == 24
    assert trunk["round_id"] == 3
    assert trunk["delta_vs_champion_pct"] == pytest.approx(-23.333, abs=0.01)

    # Active pinned failure_receipt banner
    fr = board["active_failure_receipt"]
    assert fr["present"] is True
    assert fr["gate_code"] == G13_ACTIVATION_PROOF_UNMET
    assert fr["source_stage"] == S3_INTEGRATE
    assert "FALLBACK_TRIGGERED=5" in fr["summary"]
    assert fr["receipt_path"] == "rounds/r3/attempt_1/failure_receipt.json"

    # Task verification lights (GREEN+EXACT_SKIP, RED+PASS, GRAY+PENDING)
    tasks_by_id = {t["task_id"]: t for t in board["tasks"]}
    assert set(tasks_by_id.keys()) == {"r3_a1_t01", "r3_a1_t02", "r3_a1_t03"}
    assert tasks_by_id["r3_a1_t01"]["activation_proof_status"] == "GREEN"
    assert tasks_by_id["r3_a1_t01"]["activation_hits"] == 256
    assert tasks_by_id["r3_a1_t01"]["min_accuracy_status"] == "EXACT_SKIP"

    assert tasks_by_id["r3_a1_t02"]["activation_proof_status"] == "RED"
    assert tasks_by_id["r3_a1_t02"]["fallback_count"] == 5
    assert tasks_by_id["r3_a1_t02"]["min_accuracy_status"] == "PASS"
    assert tasks_by_id["r3_a1_t02"]["min_accuracy_delta_pct"] == pytest.approx(2.222, abs=0.01)

    assert tasks_by_id["r3_a1_t03"]["activation_proof_status"] == "GRAY"
    assert tasks_by_id["r3_a1_t03"]["min_accuracy_status"] == "PENDING"

    # S3 sizing reconciliation
    s3_rec = board["s3_sizing_reconciliation"]
    assert s3_rec["recommended_concurrency"] == 16
    assert s3_rec["selected_concurrency"] == 16
    assert s3_rec["abba_verified"] is True
    assert s3_rec["sweep_triggered"] is False
    assert len(s3_rec["probed_points"]) == 1


def test_l4_real_aiperf_013_dual_token_counters_and_delayed_cold_metrics(tmp_path: Path) -> None:
    """Real aiperf 0.13.0 export with total_output_tokens != total_usage_completion_tokens
    plus cold-boot delayed Prometheus gauge publication in `_flush_and_probe_sync`."""
    import http.server
    import threading

    from rsi import daemon
    from rsi.adapters import aiperf as aiperf_adapter

    # 1. Real aiperf 0.13.0 dual token counters (client=12566 vs server=12577 + direct throughput)
    dual_dir = tmp_path / "aiperf_013_dual"
    dual_dir.mkdir(parents=True)
    write_json(
        dual_dir / "profile_export_aiperf.json",
        {
            "schema_version": "1.0",
            "aiperf_version": "0.13.0",
            "is_complete": True,
            "was_cancelled": False,
            "request_count": {"unit": "requests", "avg": 35.0, "count": 35},
            "benchmark_duration": {"unit": "sec", "avg": 107.14808},
            "output_token_throughput": {"unit": "tokens/sec", "avg": 117.235537},
            "time_to_first_token": {"unit": "ms", "p50": 3341.66, "p99": 29870.53},
            "inter_token_latency": {"unit": "ms", "p50": 22.85},
            "output_token_count": {"unit": "tokens", "avg": 359.03, "sum": 12566.0, "count": 35},
            "total_output_tokens": {"unit": "tokens", "avg": 12566.0},
            "usage_completion_tokens": {
                "unit": "tokens",
                "avg": 359.34,
                "sum": 12577.0,
                "count": 35,
            },
            "total_usage_completion_tokens": {"unit": "tokens", "avg": 12577.0},
        },
    )
    exp = aiperf_adapter.parse_aiperf_export(dual_dir, physical_device_count=16)
    assert exp.tok_s_per_unit == pytest.approx(117.235537 / 16.0, rel=1e-5)
    assert exp.in_flight_at_exit == 0

    # 2. Cold-boot delayed `/metrics` gauge publication (appears on 3rd scrape)
    scrapes = 0

    class _DelayedMetricsH(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: object) -> None:
            return

        def do_POST(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"{}")

        def do_GET(self) -> None:
            nonlocal scrapes
            scrapes += 1
            body = (
                b"# HELP python_info Python platform\n"
                if scrapes < 3
                else b'sglang:num_used_tokens{model="m"} 0.0\nsglang:num_running_reqs 0\n'
            )
            self.send_response(200)
            self.end_headers()
            self.wfile.write(body)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _DelayedMetricsH)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        res = daemon._flush_and_probe_sync(
            [f"http://127.0.0.1:{srv.server_port}"], metric_wait_s=1.0
        )
        assert res["zero_verified"] is True
        assert scrapes >= 3
    finally:
        srv.shutdown()
        srv.server_close()
