"""Layer 4 Real Export Replay & Board State Aggregation Tests (TC-39 through TC-42).

Exercises real `tests/fixtures/real_exports/sample_run_01/` (strictly read-only!),
`rsi.verifier`, `rsi.adapters.aiperf`, `rsi.paths`, `rsi.board.server`, and
`rsi.__main__` (`verify-bundle`) purely locally with zero network/cluster access.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest

from rsi import __main__ as rsi_cli
from rsi import daemon, paths, verifier
from rsi.adapters import aiperf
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
    write_aiperf_export,
    write_json,
    write_pre_score_cache_zero,
    write_s3_trial,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_RUN_01 = REPO_ROOT / "tests" / "fixtures" / "real_exports" / "sample_run_01"


def _native_spec(case_id: str, commit_c: str) -> dict[str, Any]:
    spec = make_case_spec(case_id, base_commit=commit_c, node_count=1, duration_s=900)
    spec["benchmark"]["formal_window_spec"]["native_warmup_phase"] = "replay.warmup"
    return spec


def _write_synthetic_run(
    dest_run_dir: Path,
    *,
    case_id: str,
    commit_c: str,
    physical_device_count: int = 8,
    override_export: dict[str, Any] | None = None,
) -> None:
    """Exercise acceptance separately from the historical invalid submission."""
    (dest_run_dir / "engine_logs").mkdir(parents=True)
    write_pre_score_cache_zero(dest_run_dir / "pre_score_cache_zero.json")
    export = write_aiperf_export(
        dest_run_dir / "client_raw",
        physical_device_count=physical_device_count,
        duration_s=900,
        tok_s_per_unit=111.0,
        ttft_ms=320,
        tpot_ms=12,
        native_warmup_phase="replay.warmup",
        warmup_request_count=7,
    )
    if override_export:
        write_json(export, read_json(export) | override_export)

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
            "disable_client_warmup": False,
            "env": {"RSI_DISABLE_CLIENT_WARMUP": "0"},
            "invoked_at": utc_now_iso(),
        },
    )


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
    assert exp_real.profiling_send_s == pytest.approx(600.002, abs=0.001)
    # A completed native warmup is not a waiver for the unsafe scoring window.
    assert exp_real.submission_valid is False
    assert exp_real.warmup_request_count == 9
    assert exp_real.request_count == 53
    assert exp_real.native_warmup_phase == "agentic.warmup"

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

    # 3. CLI acceptance uses a separate, synthetic scenario with verified native warmup.
    fake_repo = tmp_path / "repo"
    case_id = "case_tc39"
    case_dir = fake_repo / "cases" / case_id
    seal_root = tmp_path / "seals"
    commit_c = sha1_tag("tc39_commit")
    seed_spec = _native_spec(case_id, commit_c)
    seed_path = write_json(tmp_path / "seed_tc39.json", seed_spec)
    daemon.run_s0_freeze(case_dir, seed_path, seal_root)

    run_dir = case_dir / "rounds" / "r1" / "attempt_1" / "s4_run"
    _write_synthetic_run(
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
    metrics = out_json["data"]["metrics"]
    assert metrics["tok_s_per_unit"] == 111 and metrics["warmup_request_count"] == 7
    assert metrics["ttft_ms"] == 320 and metrics["tpot_ms"] == 12


def test_native_warmup_contract_checks_evidence(tmp_path: Path) -> None:
    spec = _native_spec("native", sha1_tag("native"))
    _write_synthetic_run(tmp_path / "run", case_id="native", commit_c=sha1_tag("native"))
    run = tmp_path / "run"
    cache = read_json(run / "pre_score_cache_zero.json")
    invocation = read_json(run / "run_invocation.json")
    log = run / "client_raw/logs/aiperf.log"
    original = log.read_text()
    ep = run / "client_raw/profile_export_aiperf.json"
    raw = read_json(ep)

    def errors():
        parsed = aiperf.parse_aiperf_export(ep.parent, physical_device_count=8)
        return verifier.verify_formal_contract(
            parsed, cache, spec, run_invocation=invocation
        ).violations

    assert not errors()
    mirror = run / "client_raw/aiperf_container.stdout.log"
    mirror.write_text(original, encoding="utf-8")
    assert not errors()
    mirror.unlink()
    # AIPerf's elapsed duration can include drain after the profiling send window.
    short = read_json(ep)
    short["input_config"]["phases"][0]["duration"] = 30
    short["run_info"]["cli_command"] = "aiperf profile --benchmark-duration 30"
    short["benchmark_duration"]["avg"] = 930
    write_json(ep, short)
    assert any("duration too short" in err for err in errors())
    # A full configured window and a long drain do not prove that sending continued.
    write_json(ep, raw | {"benchmark_duration": short["benchmark_duration"]})
    sent = next(line for line in original.splitlines() if "(profiling) sending complete" in line)
    for replacement in ("", "2026-12-15 18:24:57.877 - " + sent.split(" - ", 1)[1]):
        log.write_text(original.replace(sent, replacement))
        assert any("duration too short" in err for err in errors())
    log.write_text(original)
    assert not errors()
    write_json(ep, raw)
    for key, value in [("pre_score_max_cached_tokens", 1), ("observed_at", "2099-01-01T00:00:00Z")]:
        old, cache[key] = cache[key], value
        assert errors()
        cache[key] = old
    invocation["disable_client_warmup"] = True
    assert errors()
    invocation["disable_client_warmup"] = False
    invocation["env"]["RSI_DISABLE_CLIENT_WARMUP"] = "1"
    assert errors()
    invocation["env"]["RSI_DISABLE_CLIENT_WARMUP"] = "0"
    start, done, profiling = original.split("\n", 2)
    for bad in (
        profiling,
        f"{profiling}\n{start}\n{done}",
        original.replace("replay.warmup", "manual"),
        original.replace("target: 7 requests", "target: 10 requests"),
        original.replace("completed=7", "completed=5"),
        original.replace("cancelled=0", "cancelled=1", 1),
    ):
        log.write_text(bad)
        assert errors()
    log.write_text(original)
    for option in ("--unsafe-override", "--warmup-duration 1", "--warmup-request-count 7"):
        write_json(
            ep, raw | {"run_info": {"cli_command": raw["run_info"]["cli_command"] + " " + option}}
        )
        assert errors()
    write_json(ep, {k: v for k, v in raw.items() if k != "warmup_metrics"})
    assert errors()
    write_json(ep, raw | {"metadata": {"submission_valid": False}})
    assert errors()


def test_warmup_records_do_not_contribute_to_scoring(tmp_path: Path) -> None:
    records = []
    for start, phase, tokens, latency in (
        (1, "warmup", 200, 3000),
        (3, "profiling", 4, 100),
        (5, "profiling", 6, 200),
    ):
        records.append(
            {
                "metadata": {"benchmark_phase": phase},
                "status": "completed",
                "start_timestamp_s": start,
                "end_timestamp_s": start + 1,
                "metrics": {
                    "output_sequence_length": {"unit": "tokens", "value": tokens},
                    "time_to_first_token": {"unit": "ms", "avg": latency},
                },
            }
        )
    write_json(
        tmp_path / "profile_export_aiperf.json",
        {"aiperf_version": "test", "metrics": {"records": records}},
    )
    export = aiperf.parse_aiperf_export(tmp_path, physical_device_count=1)
    assert (export.warmup_request_count, export.request_count) == (1, 2)
    assert export.duration_s == 3
    assert export.total_tok_s == pytest.approx(10 / 3)
    assert export.ttft_ms == 150


# ---------------------------------------------------------------------------
# TC-40: Real Exports Replay — Server Errors & Mid-Run Cancellation (G15)
# ---------------------------------------------------------------------------
def test_l4_real_exports_replay_error_and_cancelled_packages(tmp_path: Path) -> None:
    """TC-40: Parser never crashes on errored/cancelled/invalid exports and G15 rejects formal acceptance."""
    spec = _native_spec("case_tc40", sha1_tag("tc40_commit"))
    cache_zero = read_json(SAMPLE_RUN_01 / "pre_score_cache_zero.json")
    commit_c = sha1_tag("tc40_commit")

    # Package A: Mid-run manual cancellation + incomplete drain
    run_cancelled = tmp_path / "run_cancelled"
    _write_synthetic_run(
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
    _write_synthetic_run(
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

    # Package C: replay the original **without** removing its warmup or flipping validity.
    exp_real_raw = verifier.recompute_from_export_dir(
        SAMPLE_RUN_01 / "client_raw",
        physical_device_count=8,
    )
    spec["benchmark"]["scenario"] = exp_real_raw.workload["scenario"]
    spec["benchmark"]["formal_window_spec"]["native_warmup_phase"] = "agentic.warmup"
    res_real_formal = verifier.verify_formal_contract(
        exp_real_raw,
        cache_zero,
        spec,
        run_invocation={"invoked_at": utc_now_iso(), "env": {"RSI_DISABLE_CLIENT_WARMUP": "0"}},
    )
    assert any("submission_valid" in msg for msg in res_real_formal.violations)
    assert any("too short" in msg for msg in res_real_formal.violations)
    assert not any("warmup" in msg for msg in res_real_formal.violations)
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

    seed_spec = _native_spec(case_id, commit_c)
    seed_path = write_json(tmp_path / "seed_tc41.json", seed_spec)
    daemon.run_s0_freeze(case_dir, seed_path, seal_root)

    run_dir = case_dir / "rounds" / "r1" / "attempt_1" / "s4_run"
    _write_synthetic_run(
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


def test_l4_real_aiperf_013_dual_token_counters(tmp_path: Path) -> None:
    """Real aiperf 0.13.0 export with total_output_tokens != total_usage_completion_tokens."""
    from rsi.adapters import aiperf as aiperf_adapter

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


def test_l4_write_s3_trial_independent_exports_and_digest_integrity(tmp_path: Path) -> None:
    """Shared `write_s3_trial` emits distinct real parsed exports with unique benchmark_id & verifiable raw_sha256."""
    bundle_dir = tmp_path / "s3_bundle"
    commit_a = sha1_tag("l4_trial_commit_a")
    commit_b = sha1_tag("l4_trial_commit_b")
    pool = {"tp": 8, "dp": 2}

    t_b1 = write_s3_trial(
        bundle_dir,
        arm="B",
        run_id="r1_a1_b1",
        commit_sha=commit_b,
        concurrency=16,
        pool_config=pool,
        physical_device_count=16,
        tok_s_per_unit=150.0,
        ttft_ms=320.0,
        itl_ms=12.0,
        tpot_ms=12.0,
    )
    t_b2 = write_s3_trial(
        bundle_dir,
        arm="B",
        run_id="r1_a1_b2",
        commit_sha=commit_b,
        concurrency=16,
        pool_config=pool,
        physical_device_count=16,
        tok_s_per_unit=150.0,
        ttft_ms=320.0,
        itl_ms=12.0,
        tpot_ms=12.0,
    )
    t_other_wl = write_s3_trial(
        bundle_dir,
        arm="A",
        run_id="r1_a1_a_alt_wl",
        commit_sha=commit_a,
        concurrency=16,
        pool_config=pool,
        physical_device_count=16,
        tok_s_per_unit=140.0,
        scenario="alternate-workload-v2",
    )

    # Required summary fields present, distinct directories under client_raw/, distinct benchmark_ids & raw_sha256
    required_keys = {
        "arm",
        "run_id",
        "commit_sha",
        "concurrency",
        "pool_config",
        "physical_device_count",
        "client_raw_dir",
        "raw_sha256",
    }
    for tr in (t_b1, t_b2, t_other_wl):
        assert required_keys.issubset(tr.keys())
        assert tr["client_raw_dir"].startswith("client_raw/")
        assert "passed" not in tr and "sla_met" not in tr

    assert t_b1["client_raw_dir"] != t_b2["client_raw_dir"]
    assert t_b1["raw_sha256"] != t_b2["raw_sha256"]
    workloads = [
        aiperf.parse_aiperf_export(
            bundle_dir / tr["client_raw_dir"], physical_device_count=16
        ).workload
        for tr in (t_b1, t_b2, t_other_wl)
    ]
    assert workloads[0] == workloads[1] != workloads[2]

    raw_b1 = read_json(bundle_dir / t_b1["client_raw_dir"] / "profile_export_aiperf.json")
    raw_b2 = read_json(bundle_dir / t_b2["client_raw_dir"] / "profile_export_aiperf.json")
    assert raw_b1["benchmark_id"] != raw_b2["benchmark_id"]
    assert raw_b1["run_info"]["benchmark_id"] == raw_b1["benchmark_id"]
    assert raw_b2["run_info"]["benchmark_id"] == raw_b2["benchmark_id"]

    # Re-parse via real verifier adapter matches reported raw_sha256 & metrics exactly
    exp_b1 = verifier.recompute_from_export_dir(
        bundle_dir / t_b1["client_raw_dir"], physical_device_count=16
    )
    assert exp_b1.raw_sha256 == t_b1["raw_sha256"]
    assert exp_b1.tok_s_per_unit == pytest.approx(150.0, rel=1e-5)
    assert exp_b1.ttft_ms == pytest.approx(320.0, rel=1e-5)

    # Negative check: post-hoc export tampering invalidates raw_sha256
    tampered_path = bundle_dir / t_b1["client_raw_dir"] / "profile_export_aiperf.json"
    raw_b1["output_token_throughput"]["avg"] = 99999.0
    write_json(tampered_path, raw_b1)
    exp_tampered = verifier.recompute_from_export_dir(
        bundle_dir / t_b1["client_raw_dir"], physical_device_count=16
    )
    assert exp_tampered.raw_sha256 != t_b1["raw_sha256"]


def _compact_real_export_copy() -> dict[str, Any]:
    """Return a small isolated dict copy preserving `sample_run_01`'s real workload schema."""
    raw = read_json(SAMPLE_RUN_01 / "client_raw" / "profile_export_aiperf.json")
    keep = (
        "schema_version",
        "aiperf_version",
        "is_complete",
        "was_cancelled",
        "request_count",
        "benchmark_duration",
        "output_token_throughput",
        "time_to_first_token",
        "inter_token_latency",
        "input_config",
        "run_info",
    )
    return copy.deepcopy({k: raw[k] for k in keep if k in raw})


def test_l4_aiperf_workload_real_replay_and_mutation_sensitivity(tmp_path: Path) -> None:
    """Real export extracts canonical workload evidence, excludes run-unique fields, and detects drift."""
    from rsi.adapters import aiperf as aiperf_adapter

    exp_real = aiperf_adapter.parse_aiperf_export(
        SAMPLE_RUN_01 / "client_raw", physical_device_count=8
    )
    expected_wl = {
        "datasets": [
            {
                "dataset": "semianalysis_cc_traces_weka_062126",
                "name": "main",
                "random_seed": 20260707,
                "type": "public",
            }
        ],
        "endpoint_type": "chat",
        "extra_inputs": {"ignore_eos": True},
        "phases": [
            {
                "duration": 600,
                "grace_period": 180,
                "kind": "profiling",
                "name": "profiling",
                "system_idle_gap_cap_seconds": 10,
                "timing_mode": "agentic_replay",
                "trajectory_start_max_ratio": 1,
                "trajectory_start_min_ratio": 0,
                "type": "concurrency",
            }
        ],
        "random_seed": 20260707,
        "scenario": "inferencex-agentx-mvp",
        "streaming": True,
        "token_count_source": "server",
    }
    assert exp_real.workload == expected_wl
    assert exp_real.to_dict()["workload"] == expected_wl
    assert "fixed_schedule" not in exp_real.workload
    assert "concurrency" not in exp_real.workload["phases"][0]

    serialized = json.dumps(exp_real.workload, allow_nan=False, sort_keys=True)
    for forbidden in (
        "10.0.0.1",
        "30105",
        "/out/client_raw",
        "/model",
        "hlj-gpu-105",
        "400493065d89",
    ):
        assert forbidden not in serialized

    def _parse_variant(name: str, payload: dict[str, Any]) -> dict[str, Any]:
        d = tmp_path / name
        d.mkdir(parents=True)
        write_json(d / "profile_export_aiperf.json", payload)
        return aiperf_adapter.parse_aiperf_export(d, physical_device_count=8).workload

    # Invariance: changing concurrency, URL, workdir, benchmark_id, measured metrics, key order, float int
    same = _compact_real_export_copy()
    same["input_config"]["phases"][0]["concurrency"] = 32
    same["input_config"]["phases"][0]["duration"] = 600
    same["input_config"]["endpoint"]["urls"] = ["http://127.0.0.1:9999"]
    same["input_config"]["artifacts"]["dir"] = "/tmp/other_workdir"
    same["run_info"]["benchmark_id"] = "deadbeefcafe"
    same["run_info"]["hostname"] = "other-host"
    same["run_info"]["cli_command"] = (
        same["run_info"]["cli_command"]
        .replace("--concurrency 8", "--concurrency 32")
        .replace("http://10.0.0.1:30105", "http://127.0.0.1:9999")
        .replace("/out/client_raw", "/tmp/other_workdir")
    )
    same["benchmark_duration"]["avg"] = 742.5
    same["output_token_throughput"]["avg"] = 180.0
    same["request_count"]["avg"] = 99.0
    wl_same = _parse_variant("same_workload", same)
    assert wl_same == expected_wl
    assert json.dumps(wl_same, allow_nan=False) == serialized

    # Drift sensitivity on datasets, streaming, token_count_source, declared phase duration
    diff_ds = _compact_real_export_copy()
    diff_ds["input_config"]["datasets"][0]["dataset"] = "alt_public_trace_v2"
    diff_ds["run_info"]["cli_command"] = diff_ds["run_info"]["cli_command"].replace(
        "semianalysis_cc_traces_weka_062126", "alt_public_trace_v2"
    )
    wl_ds = _parse_variant("diff_ds", diff_ds)
    assert wl_ds != expected_wl
    assert wl_ds["datasets"][0]["dataset"] == "alt_public_trace_v2"

    diff_stream = _compact_real_export_copy()
    diff_stream["input_config"]["endpoint"]["streaming"] = False
    diff_stream["run_info"]["cli_command"] = diff_stream["run_info"]["cli_command"].replace(
        "--streaming", "--no-streaming"
    )
    wl_stream = _parse_variant("diff_stream", diff_stream)
    assert wl_stream["streaming"] is False
    assert wl_stream != expected_wl

    diff_tok = _compact_real_export_copy()
    diff_tok["input_config"]["endpoint"]["use_server_token_count"] = False
    diff_tok["run_info"]["cli_command"] = diff_tok["run_info"]["cli_command"].replace(
        "--use-server-token-count", "--no-use-server-token-count"
    )
    wl_tok = _parse_variant("diff_tok", diff_tok)
    assert wl_tok["token_count_source"] == "client"
    assert wl_tok != expected_wl

    diff_dur = _compact_real_export_copy()
    diff_dur["input_config"]["phases"][0]["duration"] = 300.0
    diff_dur["run_info"]["cli_command"] = diff_dur["run_info"]["cli_command"].replace(
        "--benchmark-duration 600", "--benchmark-duration 300"
    )
    wl_dur = _parse_variant("diff_dur", diff_dur)
    assert wl_dur["phases"][0]["duration"] == 300
    assert wl_dur != expected_wl


@pytest.mark.parametrize(
    "grace,flag,expected", [(None, "inf", "inf"), (None, "", None), (25.0, "25", 25)]
)
def test_l4_workload_public_dataset_spelling_and_grace(tmp_path, grace, flag, expected):
    raw = _compact_real_export_copy()
    ds = raw["input_config"]["datasets"][0]["dataset"]
    raw["input_config"]["phases"][0]["grace_period"] = grace
    cmd = raw["run_info"]["cli_command"].replace(ds, ds.replace("_", "-"))
    raw["run_info"]["cli_command"] = cmd.replace(
        "--benchmark-grace-period 180", f"--benchmark-grace-period {flag}" if flag else ""
    )
    write_json(tmp_path / "profile_export_aiperf.json", raw)
    wl = aiperf.parse_aiperf_export(tmp_path, physical_device_count=8).workload
    assert wl["datasets"] == raw["input_config"]["datasets"]
    assert wl["phases"][0].get("grace_period") == expected


@pytest.mark.parametrize("field", ["extra", "grace_period"])
def test_workload_cli_fills_missing_settings(tmp_path: Path, field: str) -> None:
    raw = _compact_real_export_copy()
    config = raw["input_config"]
    if field == "extra":
        config["endpoint"]["extra"] = {}
    else:
        del config["phases"][0]["grace_period"]
    write_json(tmp_path / "profile_export_aiperf.json", raw)
    workload = aiperf.parse_aiperf_export(tmp_path, physical_device_count=8).workload
    assert workload["extra_inputs"] == {"ignore_eos": True}
    assert workload["phases"][0]["grace_period"] == 180


def test_latency_sla_uses_the_requested_statistic_and_metric(tmp_path: Path) -> None:
    raw = _compact_real_export_copy()
    raw["input_config"]["phases"].insert(0, {"kind": "warmup", "concurrency": 2})
    token, chunk = "inter_token_latency", "inter_chunk_latency"
    raw[token] = {"unit": "us", "sum": 60000, "count": 10, "p50": 4000}
    raw[chunk] = {"unit": "ms", "p50": 10}

    def meets(metric: str, limit: float) -> bool:
        spec = {"sla_tiers": [{"metric": metric, "threshold": limit, "op": "<="}]}
        return verifier.evaluate_sla_tiers(export.metrics, spec)

    for drop in (None, token, chunk):
        write_json(
            tmp_path / "profile_export_aiperf.json", {k: v for k, v in raw.items() if k != drop}
        )
        export = aiperf.parse_aiperf_export(tmp_path, physical_device_count=8)
        assert export.concurrency == 8
        assert not meets("inter_chunk_latency_avg_ms", 100)
        assert not meets("inter_chunk_latency_p50_ms", 5)
        assert meets("inter_chunk_latency_p50_ms", 10) == (drop != chunk)
        assert meets("inter_token_latency_p50_ms", 10) == (drop != token)
        assert not meets("inter_token_latency_avg_ms", 5)
        assert meets("tpot_ms", 6) == (drop != token)


def test_l4_aiperf_workload_missing_evidence_and_cli_shlex(tmp_path: Path) -> None:
    """Missing declarations stay omitted (no defaults/measured leaks); CLI evidence uses strict shlex."""
    from rsi.adapters import aiperf as aiperf_adapter

    def _minimal_base() -> dict[str, Any]:
        return {
            "schema_version": "1.0",
            "aiperf_version": "0.13.0",
            "is_complete": True,
            "was_cancelled": False,
            "request_count": {"unit": "requests", "avg": 40.0, "count": 40},
            "benchmark_duration": {"unit": "sec", "avg": 612.3},
            "output_token_throughput": {"unit": "tokens/sec", "avg": 120.0},
            "time_to_first_token": {"unit": "ms", "p50": 200.0},
            "inter_token_latency": {"unit": "ms", "p50": 15.0},
        }

    def _parse(name: str, payload: dict[str, Any]) -> dict[str, Any]:
        d = tmp_path / name
        d.mkdir(parents=True)
        write_json(d / "profile_export_aiperf.json", payload)
        return aiperf_adapter.parse_aiperf_export(d, physical_device_count=8).workload

    # 1. Historical/simplified export with only measured metrics -> empty workload, no defaults
    assert _parse("measured_only", _minimal_base()) == {}

    # 2. Non-boolean endpoint flags are not coerced into defaults
    non_bool = _minimal_base()
    non_bool["input_config"] = {
        "endpoint": {"streaming": "yes", "use_server_token_count": None, "urls": ["http://x:1"]},
    }
    assert _parse("non_bool_ep", non_bool) == {}

    # 3. Exact fixed_schedule: explicit bool, exact CLI flag, and non-matching prefixes/values/synonyms
    fs_true = _minimal_base()
    fs_true["input_config"] = {"fixed_schedule": True}
    assert _parse("fs_bool_true", fs_true) == {"fixed_schedule": True}

    fs_cli_no = _minimal_base()
    fs_cli_no["run_info"] = {
        "benchmark_id": "id1",
        "cli_command": (
            "aiperf profile --no-fixed-schedule --streaming --no-use-server-token-count "
            "--endpoint-type chat --random-seed 0 --extra-inputs 'ignore_eos:false'"
        ),
    }
    assert _parse("fs_cli_no", fs_cli_no) == {
        "endpoint_type": "chat",
        "extra_inputs": {"ignore_eos": False},
        "fixed_schedule": False,
        "random_seed": 0,
        "streaming": True,
        "token_count_source": "client",
    }

    fs_cli_yes = _minimal_base()
    fs_cli_yes["run_info"] = {"cli_command": "aiperf profile --fixed-schedule"}
    assert _parse("fs_cli_yes", fs_cli_yes) == {"fixed_schedule": True}

    # Prefix option, quoted flag-like scenario value, and synonym flags must NOT be guessed
    no_false_match = _minimal_base()
    no_false_match["run_info"] = {
        "cli_command": (
            "aiperf profile --fixed-schedule-auto-offset --scenario '--fixed-schedule' "
            "--stream --fixed --seed 9 --url 'http://10.0.0.9:8000/--no-fixed-schedule'"
        )
    }
    assert _parse("no_false_match", no_false_match) == {"scenario": "--fixed-schedule"}

    # 4. Legacy input_config.loadgen preserves declared duration/request_count without concurrency
    legacy = _minimal_base()
    legacy["input_config"] = {
        "loadgen": {
            "concurrency": 16,
            "benchmark_duration": 300.0,
            "request_count": 200,
        }
    }
    assert _parse("legacy_loadgen", legacy) == {"phases": [{"duration": 300, "request_count": 200}]}


@pytest.mark.parametrize(
    ("case_name", "mutator"),
    [
        (
            "cli_vs_phase_concurrency",
            lambda d: d["input_config"]["phases"][0].update(concurrency=4),
        ),
        (
            "cli_repeated_concurrency",
            lambda d: d["run_info"].update(
                cli_command="aiperf profile --concurrency 8 --concurrency=4"
            ),
        ),
        (
            "cli_both_fixed_schedule",
            lambda d: d["run_info"].__setitem__(
                "cli_command",
                f"{d['run_info']['cli_command']} --fixed-schedule --no-fixed-schedule",
            ),
        ),
        (
            "cli_both_streaming",
            lambda d: d["run_info"].__setitem__(
                "cli_command", f"{d['run_info']['cli_command']} --no-streaming"
            ),
        ),
        (
            "cli_both_tok_source",
            lambda d: d["run_info"].__setitem__(
                "cli_command", f"{d['run_info']['cli_command']} --no-use-server-token-count"
            ),
        ),
        (
            "ic_vs_meta_scenario",
            lambda d: d.__setitem__("metadata", {"scenario": "other-scenario"}),
        ),
        (
            "ic_vs_cli_fixed_schedule",
            lambda d: (
                d["input_config"].__setitem__("fixed_schedule", True),
                d["run_info"].__setitem__(
                    "cli_command", f"{d['run_info']['cli_command']} --no-fixed-schedule"
                ),
            ),
        ),
        (
            "ic_vs_cli_streaming",
            lambda d: d["input_config"]["endpoint"].__setitem__("streaming", False),
        ),
        (
            "ic_vs_cli_tok_source",
            lambda d: d["input_config"]["endpoint"].__setitem__("use_server_token_count", False),
        ),
        (
            "ic_vs_cli_grace_period",
            lambda d: d["input_config"]["phases"][0].__setitem__("grace_period", 10.0),
        ),
        (
            "ic_vs_cli_phase_duration",
            lambda d: d["input_config"]["phases"][0].__setitem__("duration", 300.0),
        ),
        (
            "ic_vs_cli_dataset",
            lambda d: d["input_config"]["datasets"][0].__setitem__("dataset", "other_ds"),
        ),
        (
            "run_info_vs_cli_seed",
            lambda d: d["run_info"].__setitem__(
                "random_seed", d["input_config"]["datasets"][0]["random_seed"] + 1
            ),
        ),
        (
            "ep_extra_vs_cli_extra",
            lambda d: d["input_config"]["endpoint"]["extra"].__setitem__("ignore_eos", False),
        ),
    ],
)
def test_l4_aiperf_workload_conflicts_rejected(
    tmp_path: Path, case_name: str, mutator: Any
) -> None:
    """Conflicting workload declarations across structured JSON and CLI options fail closed."""
    from rsi import contracts as C
    from rsi.adapters import aiperf as aiperf_adapter

    payload = _compact_real_export_copy()
    mutator(payload)
    d = tmp_path / case_name
    d.mkdir(parents=True)
    write_json(d / "profile_export_aiperf.json", payload)
    with pytest.raises(C.AdapterSchemaError) as exc:
        aiperf_adapter.parse_aiperf_export(d, physical_device_count=8)
    assert exc.value.code == aiperf_adapter.SCHEMA_CONFLICTING_WORKLOAD


def test_l4_aiperf_workload_malformed_cli_rejected(tmp_path: Path) -> None:
    """Unparseable shlex cli_command fails closed with SCHEMA_INVALID_WORKLOAD."""
    from rsi import contracts as C
    from rsi.adapters import aiperf as aiperf_adapter

    payload = _compact_real_export_copy()
    payload["run_info"]["cli_command"] = "aiperf profile --scenario 'unterminated"
    d = tmp_path / "bad_cli"
    d.mkdir(parents=True)
    write_json(d / "profile_export_aiperf.json", payload)
    with pytest.raises(C.AdapterSchemaError) as exc:
        aiperf_adapter.parse_aiperf_export(d, physical_device_count=8)
    assert exc.value.code == aiperf_adapter.SCHEMA_INVALID_WORKLOAD
