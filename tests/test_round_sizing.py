"""Focused offline tests for `rsi.sizing` (`load_published_model`, `verified_module_result`, `sizing_inputs`, `RoundSizing`)."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import hashlib
import json
import shutil
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from rsi import contracts as C
from rsi import sizing as S
from rsi import verifier as V
from tests.fake_cluster_harness import (
    make_accuracy_subset_lock,
    make_case_spec,
    write_accuracy_jsonl,
    write_aiperf_export,
    write_handoff_bundle,
    write_json,
    write_s3_trial,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
Y0_COMMIT = "1" * 40
R1_COMMIT = "2" * 40
R2_COMMIT = "3" * 40


def _ok_result(session_id: str) -> C.SessionResult:
    return C.SessionResult(
        session_id=session_id, status="COMPLETED", exit_code=0, artifacts_ready=True
    )


def _block_s(seconds: float) -> None:
    time.sleep(seconds)


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _model_doc(
    case_id: str,
    *,
    model_version: int = 1,
    last_online_round: int | None = 1,
    source_task_id: str | None = None,
    residuals: list[dict[str, Any]] | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "schema_version": "rsi.sizing_model_state.v1",
        "case_id": case_id,
        "model_version": model_version,
        "calibration_residuals": list(residuals or []),
        "updated_at": "2026-06-01T00:00:00Z",
    }
    if last_online_round is not None:
        doc["last_online_round"] = last_online_round
    if source_task_id is not None:
        doc["source_task_id"] = source_task_id
    if extra:
        doc.update(extra)
    return doc


@dataclass(slots=True)
class _FakeHooks:
    sizing_timeout_s: float | None = None


@dataclass(slots=True)
class _FakeCtx:
    cdir: Path
    rroot: Path
    stage: str
    ls: dict[str, Any]
    spec: dict[str, Any] | None = None
    hooks: _FakeHooks | None = None
    handler: Callable[[dict[str, Any]], Awaitable[C.SessionResult]] | None = None
    calls: list[dict[str, Any]] = field(default_factory=list)

    async def run(
        self,
        role: str,
        tid: str,
        inp: list[Path],
        out: list[Path],
        *,
        sess: str | None = None,
        resume_id: str | None = None,
        s2_mode: str | None = None,
        round_intent: str | None = None,
        is_done_fn: Callable[[], bool] | None = None,
        **kwargs: Any,
    ) -> C.SessionResult:
        req: dict[str, Any] = {
            "role": role,
            "task_id": tid,
            "inputs": list(inp),
            "outputs": list(out),
            "sess": sess,
            "resume_id": resume_id,
            "s2_mode": s2_mode,
            "round_intent": round_intent,
            "is_done_fn": is_done_fn,
            "ctx": self,
            **kwargs,
        }
        self.calls.append(req)
        assert self.handler is not None
        return await self.handler(req)


def _init_case(
    tmp_path: Path,
    case_id: str = "case_sizing",
    *,
    instance_id: str = "inst-001",
    current_round: int = 1,
    current_attempt: int = 1,
    stage: str = C.S2_OPTIMIZE,
    working_commit: str | None = Y0_COMMIT,
    sizing_session_id: str = "sess_s1",
    allowed_concurrencies: list[int] | None = None,
    y0_status: str = C.Y0_READY,
) -> tuple[Path, dict[str, Any], dict[str, Any]]:
    cdir = tmp_path / case_id
    cdir.mkdir(parents=True, exist_ok=True)
    spec = make_case_spec(case_id)
    if allowed_concurrencies is not None:
        spec["benchmark"]["concurrency_levels"] = list(allowed_concurrencies)
    write_json(cdir / "case_spec.json", spec)
    write_json(
        cdir / "cluster_model_recon.json", {"schema_version": "rsi.recon.v1", "case_id": case_id}
    )
    write_json(
        cdir / "workload_replay.json", {"schema_version": "rsi.replay.v1", "case_id": case_id}
    )
    (cdir / "e2e_ledger.jsonl").write_text("", encoding="utf-8")
    write_json(
        cdir / "y0_run" / "y0_record.json",
        {
            "case_id": case_id,
            "y0_status": y0_status,
            "tok_s_per_unit": 100.0 if y0_status == C.Y0_READY else 0.0,
            "commit_sha": working_commit or Y0_COMMIT,
            "physical_device_count": 32,
        },
    )
    ls: dict[str, Any] = {
        "case_id": case_id,
        "case_instance_id": instance_id,
        "stage": stage,
        "current_round": current_round,
        "current_attempt": current_attempt,
        "working_trunk": {"commit": working_commit} if working_commit is not None else None,
        "active_agent_sessions": {"sizing_session_id": sizing_session_id},
        "frozen_attempt_contracts": {},
        "s2_mode": C.S2_MODE_DEV_OPT,
        "round_intent": "optimize throughput",
    }
    write_json(cdir / "loop_state.json", ls)
    return cdir, spec, ls


def _write_worker_bundle(
    cdir: Path,
    round_id: int,
    attempt_id: int,
    task_id: str,
    *,
    status: str = "PASSED",
    raw_tok_s: float = 140.0,
    result_task_id: str | None = None,
) -> Path:
    rdir = cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    tdir = rdir / "module_runs" / task_id
    tdir.mkdir(parents=True, exist_ok=True)
    write_aiperf_export(
        tdir / "client_raw", tok_s_per_unit=raw_tok_s, physical_device_count=32, concurrency=16
    )
    write_json(
        tdir / "launch_delta.json",
        {
            "schema_version": "rsi.launch_delta.v1",
            "task_id": task_id,
            "env_add_or_override": {"RSI_OPT_FLAG": task_id},
            "env_remove": [],
            "cli_args_add": [],
            "cli_args_remove": [],
            "requires_rebuild": False,
        },
    )
    log_p = tdir / "engine_logs" / "engine.log"
    log_p.parent.mkdir(parents=True, exist_ok=True)
    log_p.write_text(f"[{task_id}] ACTIVATION_HIT=128\n", encoding="utf-8")
    lock_doc = make_accuracy_subset_lock()
    write_json(cdir / "accuracy_subset_lock.json", lock_doc)
    write_accuracy_jsonl(cdir / "accuracy" / "frozen_base.jsonl", lock_doc)
    write_accuracy_jsonl(
        tdir / "accuracy_min.jsonl",
        lock_doc,
        correct_ratio=1.0,
        subset_ids=lock_doc["min_subset_ids"],
    )
    wp = tdir / "worker_result.json"
    write_json(
        wp,
        {
            "schema_version": "rsi.worker_result.v1",
            "case_id": cdir.name,
            "round": round_id,
            "attempt": attempt_id,
            "task_id": result_task_id or task_id,
            "role": C.ROLE_WORKER,
            "base_commit_sha": Y0_COMMIT,
            "result_commit_sha": R1_COMMIT,
            "pixelwise_exact": False,
            "status": status,
            "activation_verified": True,
            "activation_proof": {
                "proof_type": "metric_counter",
                "locator": "ACTIVATION_HIT",
                "expected_predicate": "> 0",
                "forbidden_fallbacks": ["FALLBACK_TRIGGERED"],
            },
            "performance_summary": {
                "baseline_tok_s_per_unit": 100.0,
                "candidate_tok_s_per_unit": 140.0,
                "physical_device_count": 32,
                "gain_pct": 40.0,
                "sla_satisfied": True,
                "metrics": {"ttft_ms": 340.0, "itl_ms": 11.0},
            },
            "accuracy_min_summary": {
                "file_path": "accuracy_min.jsonl",
                "sample_count": len(lock_doc["min_subset_ids"]),
                "baseline_score": 0.90,
                "candidate_score": 0.90,
                "passed": True,
            },
            "artifact_paths": {
                "launch_delta": "launch_delta.json",
                "client_raw_dir": "client_raw/",
                "engine_logs_dir": "engine_logs/",
            },
        },
    )
    return wp


def _write_profiler_bundle(
    cdir: Path,
    round_id: int,
    attempt_id: int,
    task_id: str,
    *,
    status: str = "COMPLETED",
    valid_metrics: bool = True,
) -> Path:
    rdir = cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    tdir = rdir / "module_runs" / task_id
    log_p = tdir / "engine_logs" / "engine.log"
    log_p.parent.mkdir(parents=True, exist_ok=True)
    log_p.write_text(f"[{task_id}] PROFILER_OBSERVATION_COMPLETE\n", encoding="utf-8")
    write_json(tdir / "profiler" / "profile_summary.json", {"task_id": task_id, "read_only": True})
    wp = tdir / "worker_result.json"
    write_json(
        wp,
        {
            "schema_version": "rsi.worker_result.v1",
            "case_id": cdir.name,
            "round": round_id,
            "attempt": attempt_id,
            "task_id": task_id,
            "role": C.ROLE_PROFILER,
            "status": status,
            "metrics": {"prefill_ms": 12.4, "decode_ms": 3.1} if valid_metrics else {},
            "artifact_paths": {
                "profiler_summary": "profiler/profile_summary.json",
                "engine_logs_dir": "engine_logs/",
            },
        },
    )
    return wp


def _write_s3_attempt(
    cdir: Path,
    ls: dict[str, Any],
    *,
    round_id: int,
    attempt_id: int,
    c_star: int = 24,
    predicted_tps: float = 185.0,
    observed_b1_tps: float = 130.0,
    observed_b2_tps: float = 134.0,
    baseline_commit: str | None = Y0_COMMIT,
    candidate_commit: str = R1_COMMIT,
    abba_sla_ok: bool = False,
    narrow_sweep_grid: list[int] | None = None,
    sweep_points: list[tuple[int, float, bool]] | None = None,
    extra_verdict_fields: dict[str, Any] | None = None,
    freeze: bool = True,
    freeze_baseline_commit: Any = ...,
    physical_device_count: int = 8,
    sweep_physical_device_count: int | None = None,
    duplicate_b1_as_b2: bool = False,
) -> tuple[Path, Path, Path, list[dict[str, Any]]]:
    """Create real S3 recommendation, manifest, ABBA/sweep trials, and optional frozen contract."""
    adir = cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    s3_dir = adir / "s3_bundle"
    pool = {"tp": 8, "dp": 4}
    grid = list(narrow_sweep_grid if narrow_sweep_grid is not None else [12, 16, 20])
    rec_p = adir / "sizing_recommendation.json"
    write_json(
        rec_p,
        {
            "schema_version": "rsi.sizing_recommendation.v1",
            "case_id": cdir.name,
            "round": round_id,
            "attempt": attempt_id,
            "recommended_operating_point": {
                "concurrency_c_star": c_star,
                "predicted_tok_s_per_unit": predicted_tps,
                "pool_config": pool,
            },
            "narrow_sweep_grid": grid,
        },
    )

    write_handoff_bundle(
        s3_dir,
        bundle_type="s3_bundle",
        case_id=cdir.name,
        round_id=round_id,
        attempt_id=attempt_id,
        commit_sha=candidate_commit,
        candidate_concurrency=c_star,
        baseline_concurrency=c_star,
        selection_method="narrow_sweep" if sweep_points else "abba_direct",
        pool_config=pool,
    )
    man_p = s3_dir / "handoff_manifest.json"

    sla_ok_kw = {"ttft_ms": 300.0, "itl_ms": 12.0, "tpot_ms": 12.0}
    sla_bad_kw = {"ttft_ms": 3500.0, "itl_ms": 80.0, "tpot_ms": 80.0}
    b_kw = sla_ok_kw if abba_sla_ok else sla_bad_kw

    trials: list[dict[str, Any]] = []
    if baseline_commit is not None:
        a1 = write_s3_trial(
            s3_dir,
            arm="A",
            run_id=f"r{round_id}_a{attempt_id}_abba_a1",
            commit_sha=baseline_commit,
            concurrency=c_star,
            pool_config=pool,
            physical_device_count=physical_device_count,
            tok_s_per_unit=118.0,
            **sla_ok_kw,
        )
        a1["created_at"] = "2026-06-01T00:01:00Z"
        trials.append(a1)
    b1 = write_s3_trial(
        s3_dir,
        arm="B",
        run_id=f"r{round_id}_a{attempt_id}_abba_b1",
        commit_sha=candidate_commit,
        concurrency=c_star,
        pool_config=pool,
        physical_device_count=physical_device_count,
        tok_s_per_unit=observed_b1_tps,
        **b_kw,
    )
    b1["created_at"] = "2026-06-01T00:02:00Z"
    trials.append(b1)
    if duplicate_b1_as_b2:
        b2_dir = s3_dir / "client_raw" / f"r{round_id}_a{attempt_id}_abba_b2"
        shutil.copytree(s3_dir / b1["client_raw_dir"], b2_dir)
        trials.append(
            {
                **copy.deepcopy(b1),
                "run_id": f"r{round_id}_a{attempt_id}_abba_b2",
                "client_raw_dir": f"client_raw/r{round_id}_a{attempt_id}_abba_b2",
                "created_at": "2026-06-01T00:03:00Z",
            }
        )
    else:
        b2 = write_s3_trial(
            s3_dir,
            arm="B",
            run_id=f"r{round_id}_a{attempt_id}_abba_b2",
            commit_sha=candidate_commit,
            concurrency=c_star,
            pool_config=pool,
            physical_device_count=physical_device_count,
            tok_s_per_unit=observed_b2_tps,
            **b_kw,
        )
        b2["created_at"] = "2026-06-01T00:03:00Z"
        trials.append(b2)
    if baseline_commit is not None:
        a2 = write_s3_trial(
            s3_dir,
            arm="A",
            run_id=f"r{round_id}_a{attempt_id}_abba_a2",
            commit_sha=baseline_commit,
            concurrency=c_star,
            pool_config=pool,
            physical_device_count=physical_device_count,
            tok_s_per_unit=120.0,
            **sla_ok_kw,
        )
        a2["created_at"] = "2026-06-01T00:04:00Z"
        trials.append(a2)

    sw_pdc = (
        physical_device_count
        if sweep_physical_device_count is None
        else sweep_physical_device_count
    )
    for idx, (conc, tps, ok_sla) in enumerate(sweep_points or [], start=1):
        sw = write_s3_trial(
            s3_dir,
            arm="sweep",
            run_id=f"r{round_id}_a{attempt_id}_sweep_{idx}_c{conc}",
            commit_sha=candidate_commit,
            concurrency=conc,
            pool_config=pool,
            physical_device_count=sw_pdc,
            tok_s_per_unit=tps,
            **(sla_ok_kw if ok_sla else sla_bad_kw),
        )
        sw["created_at"] = f"2026-06-01T00:1{idx}:00Z"
        trials.append(sw)

    av_doc: dict[str, Any] = {
        "schema_version": "rsi.abba_verdict.v1",
        "case_id": cdir.name,
        "round": round_id,
        "attempt": attempt_id,
        "trials": trials,
    }
    if extra_verdict_fields:
        av_doc.update(extra_verdict_fields)
    av_p = s3_dir / "abba_verdict.json"
    write_json(av_p, av_doc)

    if freeze:
        fc = ls.setdefault("frozen_attempt_contracts", {})
        fc[f"r{round_id}_a{attempt_id}"] = {
            "sizing_recommendation_sha256": _sha256_file(rec_p),
            "abba_verdict_sha256": _sha256_file(av_p),
            "s3_merge_commit_sha": candidate_commit,
            "baseline_commit_sha": (
                baseline_commit if freeze_baseline_commit is ... else freeze_baseline_commit
            ),
        }
        write_json(cdir / "loop_state.json", ls)
    return rec_p, av_p, man_p, trials


# ---------------------------------------------------------------------------
# 1. Public load_published_model(case_dir) -> dict | None
# ---------------------------------------------------------------------------
def test_load_published_model_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cdir = tmp_path / "case_pub"
    cdir.mkdir()
    assert S.load_published_model(cdir) is None

    valid = _model_doc(
        cdir.name,
        model_version=2,
        last_online_round=1,
        source_task_id="r1_a1_sizing_online",
        extra={"pending_calibrations": [{"target": "decode_c16"}], "coefficients": {"alpha": 0.9}},
    )
    root_p = cdir / "sizing_model_state.json"
    write_json(root_p, valid)
    loaded = S.load_published_model(cdir)
    assert loaded == valid

    # Relative path resolution works (Path(".") resolves case_id).
    monkeypatch.chdir(cdir)
    assert S.load_published_model(Path(".")) == valid

    bad_variants: list[dict[str, Any]] = [
        {**valid, "schema_version": "wrong.v0"},
        {**valid, "case_id": "other_case"},
        {**valid, "model_version": 0},
        {**valid, "model_version": True},
        {**valid, "calibration_residuals": ["not-a-dict"]},
        {**valid, "pending_calibrations": ["not-a-dict"]},
        {**valid, "updated_at": ""},
        {**valid, "last_online_round": -1},
        {**valid, "source_task_id": ""},
    ]
    for bad in bad_variants:
        write_json(root_p, bad)
        assert S.load_published_model(cdir) is None

    root_p.write_text('{"schema_version": "rsi.sizing_model_state.v1", "x": NaN}', encoding="utf-8")
    assert S.load_published_model(cdir) is None

    target = tmp_path / "outside.json"
    write_json(target, valid)
    root_p.unlink()
    root_p.symlink_to(target)
    assert S.load_published_model(cdir) is None


# ---------------------------------------------------------------------------
# 2. verified_module_result & shared sizing_inputs (S2/S3)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "export",
    [
        {"was_cancelled": True, "is_complete": False},
        {"in_flight_at_exit": 1},
        {"submission_valid": False},
        {"concurrency": 4},
    ],
)
def test_inconsistent_worker_measurement_is_not_a_sizing_input(
    tmp_path: Path, export: dict[str, Any]
) -> None:
    cdir, spec, ls = _init_case(tmp_path, "bad_measurement", current_round=2)
    ctx = _FakeCtx(cdir=cdir, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls, spec=spec)
    report = _write_worker_bundle(cdir, 1, 1, "w")
    task = {"task_id": "w", "role": C.ROLE_WORKER, "status": "APPROVED_FOR_S3"}
    attempt = report.parent.parent.parent
    write_json(attempt / "wave_manifest.json", {"tasks": [task]})
    data = json.loads(report.read_text())
    data["performance_summary"]["concurrency"] = 16
    write_json(report, data)
    assert report in S.sizing_inputs(ctx, 2, 1)
    write_aiperf_export(
        report.parent / "client_raw", tok_s_per_unit=140, physical_device_count=32, **export
    )
    assert S.verified_module_result(ctx, task, attempt) is None
    assert report not in S.sizing_inputs(ctx, 2, 1)


def test_worker_gain_is_not_a_verified_measurement(tmp_path: Path) -> None:
    cdir, spec, ls = _init_case(tmp_path, "gain", current_round=2)
    ctx = _FakeCtx(cdir=cdir, rroot=REPO_ROOT, stage=C.S3_INTEGRATE, ls=ls, spec=spec)
    report = _write_worker_bundle(cdir, 2, 1, "w", raw_tok_s=120)
    task = {"task_id": "w", "role": C.ROLE_WORKER, "status": "APPROVED_FOR_S3"}
    write_json(report.parents[2] / "wave_manifest.json", {"tasks": [task]})
    doc = _read_json(report)
    perf = doc["performance_summary"]
    perf.update(candidate_tok_s_per_unit=120, baseline_tok_s_per_unit=100, gain_pct=-91.5)
    write_json(report, doc)
    assert report not in S.sizing_inputs(ctx, 2, 1)
    perf["gain_pct"] = 20
    for baseline in (True, False):
        if not baseline:
            del perf["baseline_tok_s_per_unit"], perf["gain_pct"]
        write_json(report, doc)
        verified = V.verify_bundle(report.parent, spec, ls, mode="module_bench", case_dir=cdir)
        assert verified.passed and verified.metrics["candidate_tok_s_per_unit"] == 120
        assert verified.metrics.keys().isdisjoint({"gain_pct", "baseline_tok_s_per_unit"})
        assert report in S.sizing_inputs(ctx, 2, 1)


def test_verified_module_result_and_sizing_inputs(tmp_path: Path) -> None:
    cdir, spec, ls = _init_case(tmp_path, "case_inputs", current_round=2, current_attempt=1)
    ctx = _FakeCtx(cdir=cdir, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls, spec=spec)

    # Prior attempt r1/attempt_1: verified worker (even SHELVED), verified profiler, invalid worker & profiler
    r1_dir = cdir / "rounds" / "r1" / "attempt_1"
    w_ok = _write_worker_bundle(cdir, 1, 1, "_t_w_ok")
    p_ok = _write_profiler_bundle(cdir, 1, 1, "t_p_ok")
    _write_worker_bundle(cdir, 1, 1, "t_w_badraw", raw_tok_s=50.0)
    _write_worker_bundle(cdir, 1, 1, "t_w_spoof", result_task_id="_t_w_ok")
    _write_worker_bundle(cdir, 1, 1, "t_w_fail", status="FAILED")
    _write_profiler_bundle(cdir, 1, 1, "t_p_empty", valid_metrics=False)
    _write_worker_bundle(cdir, 1, 1, "t_w_unlisted")
    write_json(
        r1_dir / "wave_manifest.json",
        {
            "schema_version": "rsi.wave_manifest.v1",
            "case_id": cdir.name,
            "round": 1,
            "attempt": 1,
            "tasks": [
                {"task_id": "_t_w_ok", "role": C.ROLE_WORKER, "status": "SHELVED"},
                {"task_id": "t_p_ok", "role": C.ROLE_PROFILER, "status": "COMPLETED"},
                {"task_id": "t_w_badraw", "role": C.ROLE_WORKER, "status": "APPROVED_FOR_S3"},
                {"task_id": "t_w_spoof", "role": C.ROLE_WORKER, "status": "APPROVED_FOR_S3"},
                {"task_id": "t_w_fail", "role": C.ROLE_WORKER, "status": "FAILED"},
                {"task_id": "t_p_empty", "role": C.ROLE_PROFILER, "status": "COMPLETED"},
            ],
        },
    )

    # Current attempt r2/attempt_1: verified current-round worker enters shared sizing_inputs (for S3)
    r2_dir = cdir / "rounds" / "r2" / "attempt_1"
    w_cur = _write_worker_bundle(cdir, 2, 1, "t_cur_ok")
    write_json(
        r2_dir / "wave_manifest.json",
        {
            "schema_version": "rsi.wave_manifest.v1",
            "case_id": cdir.name,
            "round": 2,
            "attempt": 1,
            "tasks": [{"task_id": "t_cur_ok", "role": C.ROLE_WORKER, "status": "APPROVED_FOR_S3"}],
        },
    )

    # Future-round published model is NOT applicable to round 2
    write_json(
        cdir / "sizing_model_state.json",
        _model_doc(cdir.name, model_version=5, last_online_round=5),
    )

    assert (
        S.verified_module_result(ctx, {"task_id": "_t_w_ok", "role": C.ROLE_WORKER}, r1_dir) == w_ok
    )
    assert (
        S.verified_module_result(ctx, {"task_id": "t_p_ok", "role": C.ROLE_PROFILER}, r1_dir)
        == p_ok
    )
    for bad_tid, role in (
        ("t_w_badraw", C.ROLE_WORKER),
        ("t_w_spoof", C.ROLE_WORKER),
        ("t_w_fail", C.ROLE_WORKER),
        ("t_w_unlisted", C.ROLE_WORKER),
        ("t_p_empty", C.ROLE_PROFILER),
    ):
        assert S.verified_module_result(ctx, {"task_id": bad_tid, "role": role}, r1_dir) is None

    inp = S.sizing_inputs(ctx, 2, 1)
    assert cdir / "case_spec.json" in inp
    assert cdir / "y0_run" / "y0_record.json" in inp
    assert cdir / "sizing_model_state.json" not in inp
    assert w_ok in inp and p_ok in inp and w_cur in inp

    assert all("t_w_badraw" not in str(p) and "t_w_spoof" not in str(p) for p in inp)

    # Losing an export invalidates a throughput claim, not an otherwise complete functional change.
    task = {"task_id": "t_cur_ok", "role": C.ROLE_WORKER}
    raw = w_cur.parent / "client_raw"
    moved = raw.rename(raw.with_name("saved_export"))
    assert S.verified_module_result(ctx, task, r2_dir) is None
    assert w_cur not in S.sizing_inputs(ctx, 2, 1)
    report = json.loads(w_cur.read_text())
    report.pop("performance_summary")
    write_json(w_cur, report)
    assert S.verified_module_result(ctx, task, r2_dir) == w_cur
    assert w_cur not in S.sizing_inputs(ctx, 2, 1)
    moved.rename(raw)
    assert w_cur not in S.sizing_inputs(ctx, 2, 1)

    # Applicable published model (last_online_round <= 2) enters inputs; invalid Y0 does not.
    write_json(
        cdir / "sizing_model_state.json",
        _model_doc(cdir.name, model_version=1, last_online_round=1),
    )
    write_json(
        cdir / "y0_run" / "y0_record.json",
        {"case_id": cdir.name, "y0_status": C.Y0_NOT_RUNNABLE, "tok_s_per_unit": 0.0},
    )
    inp2 = S.sizing_inputs(ctx, 2, 1)
    assert cdir / "sizing_model_state.json" in inp2
    assert cdir / "y0_run" / "y0_record.json" not in inp2


# ---------------------------------------------------------------------------
# 3. S3 calibration strictly via verifier.evaluate_s3_selection + historical baseline
# ---------------------------------------------------------------------------
def test_s3_calibration_reuses_verifier_historical_baseline_and_sla_miss(tmp_path: Path) -> None:
    async def _run() -> None:
        # Working trunk has ALREADY advanced to R1_COMMIT by Round 2; Round 1 ABBA ran vs Y0_COMMIT!
        cdir, spec, ls = _init_case(
            tmp_path,
            "case_cal_ok",
            current_round=2,
            current_attempt=1,
            working_commit=R1_COMMIT,
        )
        rec_p, av_p, _, r1_trials = _write_s3_attempt(
            cdir,
            ls,
            round_id=1,
            attempt_id=1,
            c_star=24,
            predicted_tps=185.0,
            observed_b1_tps=130.0,
            observed_b2_tps=134.0,
            baseline_commit=Y0_COMMIT,
            candidate_commit=R1_COMMIT,
            abba_sla_ok=False,
            narrow_sweep_grid=[12, 16, 20],
            sweep_points=[(12, 128.0, True), (16, 149.0, True), (20, 160.0, False)],
            # Misleading E2E self-reported fields must be completely ignored!
            extra_verdict_fields={
                "observed_at_c_star_tok_s_per_unit": 999.0,
                "signed_error_pct": 99.0,
                "baseline_commit_sha": R2_COMMIT,
            },
        )
        # Round 1 attempt 2: candidate-only (baseline=None) & NO SLA-compliant point -> STILL valid for calibration!
        rec_p2, av_p2, _, r1a2_trials = _write_s3_attempt(
            cdir,
            ls,
            round_id=1,
            attempt_id=2,
            c_star=20,
            predicted_tps=150.0,
            observed_b1_tps=120.0,
            observed_b2_tps=124.0,
            baseline_commit=None,
            candidate_commit=R2_COMMIT,
            abba_sla_ok=False,
            narrow_sweep_grid=[12, 16],
            sweep_points=[(12, 110.0, False), (16, 115.0, False)],
        )

        async def _handler(req: dict[str, Any]) -> C.SessionResult:
            out_p = req["outputs"][0]
            round_num = 2 if req["task_id"].startswith("r2_") else 3
            ver = 1 if round_num == 2 else 2
            write_json(
                out_p,
                _model_doc(
                    cdir.name,
                    model_version=ver,
                    last_online_round=round_num,
                    source_task_id=req["task_id"],
                    residuals=[
                        {
                            "round": 1,
                            "attempt": 1,
                            "observed_at_c_star_tok_s_per_unit": 132.0,
                            "note": "diagnostic only",
                        }
                    ],
                    extra={
                        "coefficients": {"kv_bw_scale": 0.91},
                        "notes": "calibrated from verified r1",
                        "pending_calibrations": [{"target": "prefill_c24"}],
                    },
                ),
            )
            return _ok_result(f"sess_r{round_num}")

        ctx = _FakeCtx(
            cdir=cdir, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls, spec=spec, handler=_handler
        )
        # Earlier attempt in the same round (r1_a1 -> r1_a2) is included while r1_a2 itself is excluded
        inp_r1a2 = S.sizing_inputs(ctx, 1, 2)
        assert rec_p in inp_r1a2 and av_p in inp_r1a2
        assert rec_p2 not in inp_r1a2 and av_p2 not in inp_r1a2

        inp = S.sizing_inputs(ctx, 2, 1)
        assert rec_p in inp and av_p in inp and rec_p2 in inp and av_p2 in inp

        rs = S.RoundSizing()
        assert rs.start(ctx, 2, 1) is not None
        assert await rs.finish(ctx) is True

        pub = S.load_published_model(cdir)
        assert pub is not None
        # Agent coefficients, notes, and pending_calibrations are preserved!
        assert pub["coefficients"] == {"kv_bw_scale": 0.91}
        assert pub["notes"] == "calibrated from verified r1"
        assert pub["pending_calibrations"] == [{"target": "prefill_c24"}]

        residuals = pub["calibration_residuals"]
        assert len(residuals) == 2

        r1a1 = residuals[0]
        assert "note" not in r1a1
        assert (r1a1["round"], r1a1["attempt"]) == (1, 1)
        assert r1a1["recommended_concurrency"] == 24
        # Strictly C* observation (mean of 130 & 134 = 132.0), NEVER sweep winner 149.0 or self-reported 999.0!
        assert r1a1["observed_at_c_star_tok_s_per_unit"] == pytest.approx(132.0, abs=1e-4)
        assert r1a1["signed_error_pct"] == pytest.approx((132.0 - 185.0) / 185.0 * 100.0, abs=1e-3)
        assert r1a1["selected_concurrency"] == 16
        assert r1a1["selection_method"] == "narrow_sweep"
        assert r1a1["sla_met_at_c_star"] is False
        # Ordered unique trial_run_ids and raw_sha256s matching exact B1/B2/A/sweep originals
        assert r1a1["trial_run_ids"] == [tr["run_id"] for tr in r1_trials]
        assert r1a1["raw_sha256s"] == [tr["raw_sha256"] for tr in r1_trials]
        assert len(set(r1a1["raw_sha256s"])) == len(r1_trials)

        r1a2 = residuals[1]
        assert (r1a2["round"], r1a2["attempt"]) == (1, 2)
        assert r1a2["observed_at_c_star_tok_s_per_unit"] == pytest.approx(122.0, abs=1e-4)
        assert r1a2["selected_concurrency"] is None
        assert r1a2["sla_met_at_c_star"] is False
        assert r1a2["abba_verified"] is False
        assert r1a2["trial_run_ids"] == [tr["run_id"] for tr in r1a2_trials]
        assert r1a2["raw_sha256s"] == [tr["raw_sha256"] for tr in r1a2_trials]

        # Round 3 (no Round 2 S3) retains verified Round 1 residuals exactly once (no double counting).
        ls["current_round"] = 3
        write_json(cdir / "loop_state.json", ls)
        assert rs.start(ctx, 3, 1) is not None
        assert await rs.finish(ctx) is True
        pub_r3 = S.load_published_model(cdir)
        assert pub_r3 is not None and pub_r3["model_version"] == 2
        assert pub_r3["calibration_residuals"] == residuals

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 4. Exact review reproductions: duplicated B1->B2 raw export & sweep denom 8->1
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "tamper_mode", ["duplicate_b1_as_b2", "sweep_denom_8_to_1", "mutated_raw_after_freeze"]
)
def test_s3_calibration_rejects_duplicated_b_raw_and_tampered_sweep_denom(
    tmp_path: Path, tamper_mode: str
) -> None:
    async def _run() -> None:
        cdir, spec, ls = _init_case(
            tmp_path, f"case_{tamper_mode}", current_round=2, working_commit=R1_COMMIT
        )
        rec_p, av_p, _, trials = _write_s3_attempt(
            cdir,
            ls,
            round_id=1,
            attempt_id=1,
            c_star=24,
            predicted_tps=185.0,
            observed_b1_tps=132.0,
            observed_b2_tps=132.0,
            baseline_commit=Y0_COMMIT,
            candidate_commit=R1_COMMIT,
            abba_sla_ok=False,
            narrow_sweep_grid=[16],
            sweep_points=[(16, 149.0, True)],
            duplicate_b1_as_b2=(tamper_mode == "duplicate_b1_as_b2"),
            sweep_physical_device_count=(1 if tamper_mode == "sweep_denom_8_to_1" else 8),
        )
        if tamper_mode == "mutated_raw_after_freeze":
            b1_json = (
                cdir
                / "rounds"
                / "r1"
                / "attempt_1"
                / "s3_bundle"
                / trials[1]["client_raw_dir"]
                / "profile_export_aiperf.json"
            )
            b1_json.write_text(b1_json.read_text(encoding="utf-8") + " ", encoding="utf-8")

        async def _handler(req: dict[str, Any]) -> C.SessionResult:
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir.name, model_version=1, last_online_round=2, source_task_id=req["task_id"]
                ),
            )
            return _ok_result("sess_r2")

        ctx = _FakeCtx(
            cdir=cdir, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls, spec=spec, handler=_handler
        )
        inp = S.sizing_inputs(ctx, 2, 1)
        assert rec_p not in inp and av_p not in inp

        rs = S.RoundSizing()
        assert rs.start(ctx, 2, 1) is not None
        assert await rs.finish(ctx) is True
        pub = S.load_published_model(cdir)
        assert pub is not None and pub["calibration_residuals"] == []

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 5. Unfrozen or drifted contracts / baseline mismatch rejected
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "drift_mode",
    [
        "no_freeze",
        "missing_baseline_key",
        "rec_drifted",
        "verdict_drifted",
        "manifest_commit_drifted",
        "baseline_mismatch",
    ],
)
def test_s3_calibration_rejects_unfrozen_or_drifted_contracts(
    tmp_path: Path, drift_mode: str
) -> None:
    cdir, spec, ls = _init_case(
        tmp_path, f"case_{drift_mode}", current_round=2, working_commit=R1_COMMIT
    )
    rec_p, av_p, man_p, _ = _write_s3_attempt(
        cdir,
        ls,
        round_id=1,
        attempt_id=1,
        baseline_commit=Y0_COMMIT,
        candidate_commit=R1_COMMIT,
        abba_sla_ok=True,
        freeze=(drift_mode != "no_freeze"),
        freeze_baseline_commit=(R2_COMMIT if drift_mode == "baseline_mismatch" else ...),
    )
    if drift_mode == "missing_baseline_key":
        del ls["frozen_attempt_contracts"]["r1_a1"]["baseline_commit_sha"]
    elif drift_mode == "rec_drifted":
        rec = _read_json(rec_p)
        rec["recommended_operating_point"]["predicted_tok_s_per_unit"] = 199.0
        write_json(rec_p, rec)
    elif drift_mode == "verdict_drifted":
        av = _read_json(av_p)
        av["note"] = "drifted"
        write_json(av_p, av)
    elif drift_mode == "manifest_commit_drifted":
        man = _read_json(man_p)
        man["commit_sha"] = R2_COMMIT
        write_json(man_p, man)

    ctx = _FakeCtx(cdir=cdir, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls, spec=spec)
    inp = S.sizing_inputs(ctx, 2, 1)
    assert rec_p not in inp and av_p not in inp


# ---------------------------------------------------------------------------
# 6. Publish rejects forged or unverified agent residuals
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "bad_residual",
    [
        {"round": 1, "attempt": 1, "observed_at_c_star_tok_s_per_unit": 149.0},
        {"round": 1, "attempt": 1, "observed_at_c_star_tok_s_per_unit": 132.05},
        {"round": 1, "attempt": 1, "recommended_concurrency": 16},
        {"round": 1, "attempt": 1, "signed_error_pct": 0.0},
        {"round": 1, "attempt": 1, "trial_run_ids": ["r1_a1_abba_b1", "forged_trial"]},
        {"round": 1, "attempt": 1, "raw_sha256s": ["0" * 64]},
        {"round": 1, "attempt": 2, "observed_at_c_star_tok_s_per_unit": 132.0},
        {"round": 1, "attempt": 1, "run_id": "r1_a1_abba_b1"},
        {"run_id": "unknown_trial", "observed_at_c_star_tok_s_per_unit": 132.0},
    ],
)
def test_publish_rejects_forged_or_unverified_agent_residuals(
    tmp_path: Path, bad_residual: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    async def _run() -> None:
        cdir, spec, ls = _init_case(
            tmp_path, "case_forged", current_round=2, working_commit=R1_COMMIT
        )
        _write_s3_attempt(
            cdir,
            ls,
            round_id=1,
            attempt_id=1,
            c_star=24,
            predicted_tps=185.0,
            observed_b1_tps=132.0,
            observed_b2_tps=132.0,
            baseline_commit=Y0_COMMIT,
            candidate_commit=R1_COMMIT,
            abba_sla_ok=False,
            narrow_sweep_grid=[16],
            sweep_points=[(16, 149.0, True)],
        )
        # Unfrozen attempt 2 exists on disk but is unverified
        _write_s3_attempt(cdir, ls, round_id=1, attempt_id=2, freeze=False)

        async def _handler(req: dict[str, Any]) -> C.SessionResult:
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir.name,
                    model_version=1,
                    last_online_round=2,
                    source_task_id=req["task_id"],
                    residuals=[bad_residual],
                ),
            )
            return _ok_result("sess_forged")

        ctx = _FakeCtx(
            cdir=cdir, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls, spec=spec, handler=_handler
        )
        rs = S.RoundSizing()
        assert rs.start(ctx, 2, 1) is not None
        assert await rs.finish(ctx) is False
        assert S.load_published_model(cdir) is None
        assert "r2_a1_sizing_online" in caplog.text and "calibration_residuals[0]" in caplog.text
        assert ls["active_agent_sessions"]["sizing_session_id"] == "sess_s1"

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 7. Once-per-round concurrency, session handoff, and cross-round superseding
# ---------------------------------------------------------------------------
def test_round_sizing_once_per_round_handoff_and_supersede(tmp_path: Path) -> None:
    async def _run() -> None:
        cdir, spec, ls = _init_case(
            tmp_path, "case_life", current_round=1, sizing_session_id="sess_s1"
        )
        started = asyncio.Event()
        release = asyncio.Event()

        async def _handler(req: dict[str, Any]) -> C.SessionResult:
            started.set()
            await release.wait()
            r = 1 if req["task_id"].startswith("r1_") else 2
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir.name, model_version=r, last_online_round=r, source_task_id=req["task_id"]
                ),
            )
            return _ok_result(f"sess_r{r}")

        ctx = _FakeCtx(
            cdir=cdir, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls, spec=spec, handler=_handler
        )
        rs = S.RoundSizing()
        t1 = rs.start(ctx, 1, 1)
        assert isinstance(t1, asyncio.Task)
        await started.wait()

        # Same round attempt 2 reuses in-flight task; ctx.ls not mutated in background
        assert rs.start(ctx, 1, 2) is t1
        assert ls["active_agent_sessions"]["sizing_session_id"] == "sess_s1"

        release.set()
        assert await rs.finish(ctx) is True
        assert ls["active_agent_sessions"]["sizing_session_id"] == "sess_r1"
        assert rs.start(ctx, 1, 3) is None

        # Simulate S3 advancing session; Round 2 resumes from S3 session
        ls["active_agent_sessions"]["sizing_session_id"] = "sess_r1_s3"
        ls["current_round"] = 2
        write_json(cdir / "loop_state.json", ls)
        assert rs.start(ctx, 2, 1) is not None
        assert await rs.finish(ctx) is True
        assert ctx.calls[-1]["resume_id"] == "sess_r1_s3"
        assert ls["active_agent_sessions"]["sizing_session_id"] == "sess_r2"

        # Next round start supersedes still-running old task and actually cancels/reclaims it
        r3_started = asyncio.Event()
        r3_cancelled = asyncio.Event()
        r4_done = asyncio.Event()

        async def _sup_handler(req: dict[str, Any]) -> C.SessionResult:
            if req["task_id"].startswith("r3_"):
                r3_started.set()
                try:
                    await asyncio.sleep(60.0)
                except asyncio.CancelledError:
                    r3_cancelled.set()
                    raise
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir.name, model_version=4, last_online_round=4, source_task_id=req["task_id"]
                ),
            )
            r4_done.set()
            return _ok_result("sess_r4")

        ctx.handler = _sup_handler
        ls["current_round"] = 3
        write_json(cdir / "loop_state.json", ls)
        t3 = rs.start(ctx, 3, 1)
        assert t3 is not None
        await r3_started.wait()
        ls["current_round"] = 4
        write_json(cdir / "loop_state.json", ls)
        t4 = rs.start(ctx, 4, 1)
        assert t4 is not None and t4 is not t3
        await asyncio.wait_for(r3_cancelled.wait(), timeout=2.0)
        assert await rs.finish(ctx) is True
        assert t3.done() and r4_done.is_set()
        pub = S.load_published_model(cdir)
        assert pub is not None and pub["model_version"] == 4

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 8. Strict deadline enforcement BEFORE finish(), stop, close, and cancellation reclamation
# ---------------------------------------------------------------------------
def test_round_sizing_deadline_before_finish_and_reclamation(tmp_path: Path) -> None:
    async def _run() -> None:
        # Subcase A: Async overshoot past deadline BEFORE finish() is called -> cancelled & reclaimed early!
        cdir_a, spec_a, ls_a = _init_case(tmp_path, "case_dl_async")
        cancelled_a = asyncio.Event()

        async def _slow_async(req: dict[str, Any]) -> C.SessionResult:
            try:
                await asyncio.sleep(10.0)
            except asyncio.CancelledError:
                cancelled_a.set()
                raise
            return _ok_result("sess_late")

        ctx_a = _FakeCtx(
            cdir=cdir_a,
            rroot=REPO_ROOT,
            stage=C.S2_OPTIMIZE,
            ls=ls_a,
            spec=spec_a,
            handler=_slow_async,
        )
        rs_a = S.RoundSizing(timeout_s=0.05)
        t_a = rs_a.start(ctx_a, 1, 1)
        assert t_a is not None
        await asyncio.wait_for(cancelled_a.wait(), timeout=2.0)
        await asyncio.sleep(0.02)
        assert t_a.done()
        assert S.load_published_model(cdir_a) is None
        assert await rs_a.finish(ctx_a) is False
        assert ls_a["active_agent_sessions"]["sizing_session_id"] == "sess_s1"

        # Subcase B: Synchronous overshoot past deadline BEFORE finish() -> refused before publishing!
        cdir_b, spec_b, ls_b = _init_case(tmp_path, "case_dl_sync")

        async def _slow_sync(req: dict[str, Any]) -> C.SessionResult:
            _block_s(0.06)
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir_b.name, model_version=1, last_online_round=1, source_task_id=req["task_id"]
                ),
            )
            return _ok_result("sess_overdue")

        ctx_b = _FakeCtx(
            cdir=cdir_b,
            rroot=REPO_ROOT,
            stage=C.S2_OPTIMIZE,
            ls=ls_b,
            spec=spec_b,
            hooks=_FakeHooks(sizing_timeout_s=0.03),
            handler=_slow_sync,
        )
        rs_b = S.RoundSizing()
        t_b = rs_b.start(ctx_b, 1, 1)
        assert t_b is not None
        await t_b
        assert S.load_published_model(cdir_b) is None
        assert await rs_b.finish(ctx_b) is False
        assert ls_b["active_agent_sessions"]["sizing_session_id"] == "sess_s1"

        # Subcase C: finish(timeout_s=...) cancels & reclaims running task before returning
        cdir_c, spec_c, ls_c = _init_case(tmp_path, "case_fin_to")
        started_c = asyncio.Event()
        cancelled_c = asyncio.Event()

        async def _hang_c(req: dict[str, Any]) -> C.SessionResult:
            started_c.set()
            try:
                await asyncio.sleep(10.0)
            except asyncio.CancelledError:
                cancelled_c.set()
                raise
            return _ok_result("sess_c")

        ctx_c = _FakeCtx(
            cdir=cdir_c, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls_c, spec=spec_c, handler=_hang_c
        )
        rs_c = S.RoundSizing()
        t_c = rs_c.start(ctx_c, 1, 1)
        assert t_c is not None
        await started_c.wait()
        assert await rs_c.finish(ctx_c, timeout_s=0.03) is False
        assert t_c.done() and cancelled_c.is_set()
        assert S.load_published_model(cdir_c) is None

        # Subcase D: stop_state.json, close(), and cancelling finish() all reclaim active task
        for mode in ("stop", "close", "cancel_finish"):
            cdir_d, spec_d, ls_d = _init_case(tmp_path, f"case_reclaim_{mode}")
            started_d = asyncio.Event()
            cancelled_d = asyncio.Event()

            async def _hang_d(
                req: dict[str, Any],
                _s: asyncio.Event = started_d,
                _c: asyncio.Event = cancelled_d,
            ) -> C.SessionResult:
                _s.set()
                try:
                    await asyncio.sleep(10.0)
                except asyncio.CancelledError:
                    _c.set()
                    raise
                return _ok_result("sess_d")

            ctx_d = _FakeCtx(
                cdir=cdir_d,
                rroot=REPO_ROOT,
                stage=C.S2_OPTIMIZE,
                ls=ls_d,
                spec=spec_d,
                handler=_hang_d,
            )
            rs_d = S.RoundSizing()
            t_d = rs_d.start(ctx_d, 1, 1)
            assert t_d is not None
            await started_d.wait()
            if mode == "stop":
                write_json(cdir_d / "stop_state.json", {"stopped": True})
                assert await rs_d.finish(ctx_d) is False
                assert rs_d.start(ctx_d, 1, 2) is None
            elif mode == "close":
                await rs_d.close()
            else:
                fin_task = asyncio.create_task(rs_d.finish(ctx_d))
                await asyncio.sleep(0.02)
                fin_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await fin_task
            assert t_d.done() and cancelled_d.is_set()
            assert S.load_published_model(cdir_d) is None

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 9. Publish guards: monotonic version, valid no-op, late S3/S4 refusal, failure safety
# ---------------------------------------------------------------------------
def test_round_sizing_publish_guards_and_failure_safety(tmp_path: Path) -> None:
    async def _run() -> None:
        # Stale version rejected; same version is valid no-op; root v3 preserved
        cdir, spec, ls = _init_case(tmp_path, "case_ver")
        v3 = _model_doc(cdir.name, model_version=3, last_online_round=0, extra={"notes": "keep_v3"})
        write_json(cdir / "sizing_model_state.json", v3)

        async def _stale(req: dict[str, Any]) -> C.SessionResult:
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir.name, model_version=2, last_online_round=1, source_task_id=req["task_id"]
                ),
            )
            return _ok_result("sess_stale")

        ctx = _FakeCtx(
            cdir=cdir, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls, spec=spec, handler=_stale
        )
        rs = S.RoundSizing()
        assert rs.start(ctx, 1, 1) is not None
        assert await rs.finish(ctx) is False
        assert S.load_published_model(cdir) == v3

        # Same version on Round 2 -> valid no-op (root untouched, session handed off)
        async def _noop(req: dict[str, Any]) -> C.SessionResult:
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir.name,
                    model_version=3,
                    last_online_round=2,
                    source_task_id=req["task_id"],
                    extra={"notes": "noop_cand"},
                ),
            )
            return _ok_result("sess_noop")

        ctx.handler = _noop
        ls["current_round"] = 2
        write_json(cdir / "loop_state.json", ls)
        assert rs.start(ctx, 2, 1) is not None
        assert await rs.finish(ctx) is True
        assert S.load_published_model(cdir) == v3
        assert ls["active_agent_sessions"]["sizing_session_id"] == "sess_noop"

        # Late completion after S3 already wrote valid sizing_recommendation.json is refused!
        cdir_late, spec_late, ls_late = _init_case(tmp_path, "case_late")
        ready = asyncio.Event()
        release = asyncio.Event()

        async def _late(req: dict[str, Any]) -> C.SessionResult:
            ready.set()
            await release.wait()
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir_late.name,
                    model_version=1,
                    last_online_round=1,
                    source_task_id=req["task_id"],
                ),
            )
            return _ok_result("sess_late")

        ctx_l = _FakeCtx(
            cdir=cdir_late,
            rroot=REPO_ROOT,
            stage=C.S2_OPTIMIZE,
            ls=ls_late,
            spec=spec_late,
            handler=_late,
        )
        rs_l = S.RoundSizing()
        assert rs_l.start(ctx_l, 1, 1) is not None
        await ready.wait()
        ls_late["stage"] = C.S3_INTEGRATE
        write_json(cdir_late / "loop_state.json", ls_late)
        write_json(
            cdir_late / "rounds" / "r1" / "attempt_1" / "sizing_recommendation.json",
            {
                "schema_version": "rsi.sizing_recommendation.v1",
                "case_id": cdir_late.name,
                "round": 1,
                "attempt": 1,
                "recommended_operating_point": {
                    "concurrency_c_star": 16,
                    "predicted_tok_s_per_unit": 120.0,
                    "pool_config": {"tp": 8, "dp": 4},
                },
                "narrow_sweep_grid": [12, 16, 20],
            },
        )
        release.set()
        assert await rs_l.finish(ctx_l) is False
        assert S.load_published_model(cdir_late) is None

        # Crash / failed session is non-blocking and preserves prior published model
        cdir_f, spec_f, ls_f = _init_case(tmp_path, "case_fail")
        prior = _model_doc(cdir_f.name, model_version=1, last_online_round=0)
        write_json(cdir_f / "sizing_model_state.json", prior)

        async def _boom(req: dict[str, Any]) -> C.SessionResult:
            raise RuntimeError("agent crashed")

        ctx_f = _FakeCtx(
            cdir=cdir_f, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls_f, spec=spec_f, handler=_boom
        )
        rs_f = S.RoundSizing()
        assert rs_f.start(ctx_f, 1, 1) is not None
        assert await rs_f.finish(ctx_f) is False
        assert S.load_published_model(cdir_f) == prior

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 10. Restart ignores old unpublished attempt files and failed/unpublished sessions
# ---------------------------------------------------------------------------
def test_round_sizing_restart_ignores_unpublished_and_failed_sessions(tmp_path: Path) -> None:
    async def _run() -> None:
        # Subcase A: Published v1 (round 1); Round 2 crashed leaving unpublished v2 file & FAILED session
        cdir, spec, ls = _init_case(
            tmp_path, "case_restart_a", current_round=2, sizing_session_id="sess_r1_s3"
        )
        v1 = _model_doc(
            cdir.name, model_version=1, last_online_round=1, source_task_id="r1_a1_sizing_online"
        )
        write_json(cdir / "sizing_model_state.json", v1)
        stale_attempt_p = cdir / "rounds" / "r2" / "attempt_1" / "sizing_model_state.json"
        write_json(
            stale_attempt_p,
            _model_doc(
                cdir.name,
                model_version=2,
                last_online_round=2,
                source_task_id="r2_a1_sizing_online",
            ),
        )
        write_json(
            cdir / "agent_sessions.json",
            [
                {
                    "role": C.ROLE_SIZING,
                    "task_id": "r1_a1_sizing_s3",
                    "status": "COMPLETED",
                    "session_id": "sess_r1_s3",
                },
                {
                    "role": C.ROLE_SIZING,
                    "task_id": "r2_a1_sizing_online",
                    "status": "FAILED",
                    "session_id": "sess_r2_bad",
                },
            ],
        )

        saw_stale_file: list[bool] = []

        async def _fail_no_write(req: dict[str, Any]) -> C.SessionResult:
            saw_stale_file.append(req["outputs"][0].exists())
            # Exit 0 without writing fresh output -> MUST NOT adopt old unpublished file!
            return _ok_result("sess_r2_empty")

        ctx = _FakeCtx(
            cdir=cdir,
            rroot=REPO_ROOT,
            stage=C.S2_OPTIMIZE,
            ls=ls,
            spec=spec,
            handler=_fail_no_write,
        )
        rs_restart = S.RoundSizing()
        t = rs_restart.start(ctx, 2, 1)
        assert t is not None  # Did NOT skip Round 2 due to FAILED session!
        assert await rs_restart.finish(ctx) is False
        assert saw_stale_file == [False]  # Stale unpublished file unlinked before handler!
        assert ctx.calls[-1]["resume_id"] == "sess_r1_s3"  # Did NOT resume failed sess_r2_bad!
        assert S.load_published_model(cdir) == v1  # Previous v1 preserved!
        assert ls["active_agent_sessions"]["sizing_session_id"] == "sess_r1_s3"

        # Subcase B: Session marked COMPLETED in agent_sessions.json but never published to root -> not adopted!
        cdir_b, spec_b, ls_b = _init_case(
            tmp_path, "case_restart_b", current_round=1, sizing_session_id="sess_s1"
        )
        write_json(
            cdir_b / "agent_sessions.json",
            [
                {
                    "role": C.ROLE_SIZING,
                    "task_id": "r1_a1_sizing_online",
                    "status": "COMPLETED",
                    "session_id": "sess_unpub",
                }
            ],
        )

        async def _ok_b(req: dict[str, Any]) -> C.SessionResult:
            write_json(
                req["outputs"][0],
                _model_doc(
                    cdir_b.name, model_version=1, last_online_round=1, source_task_id=req["task_id"]
                ),
            )
            return _ok_result("sess_fresh")

        ctx_b = _FakeCtx(
            cdir=cdir_b, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls_b, spec=spec_b, handler=_ok_b
        )
        rs_b = S.RoundSizing()
        assert rs_b.start(ctx_b, 1, 1) is not None
        assert await rs_b.finish(ctx_b) is True
        assert ctx_b.calls[-1]["resume_id"] == "sess_s1"
        assert ls_b["active_agent_sessions"]["sizing_session_id"] == "sess_fresh"

        # Subcase C: Legitimately published Round 1 restart skips relaunch and safely hands off sess_r1
        cdir_c, spec_c, ls_c = _init_case(
            tmp_path, "case_restart_c", current_round=1, sizing_session_id="sess_s1"
        )
        write_json(
            cdir_c / "sizing_model_state.json",
            _model_doc(
                cdir_c.name,
                model_version=1,
                last_online_round=1,
                source_task_id="r1_a1_sizing_online",
            ),
        )
        write_json(
            cdir_c / "agent_sessions.json",
            [
                {
                    "role": C.ROLE_SIZING,
                    "task_id": "s1_sizing",
                    "status": "COMPLETED",
                    "session_id": "sess_s1",
                },
                {
                    "role": C.ROLE_SIZING,
                    "task_id": "r1_a1_sizing_online",
                    "status": "COMPLETED",
                    "session_id": "sess_r1",
                },
            ],
        )
        ctx_c = _FakeCtx(cdir=cdir_c, rroot=REPO_ROOT, stage=C.S2_OPTIMIZE, ls=ls_c, spec=spec_c)
        rs_c = S.RoundSizing()
        assert rs_c.start(ctx_c, 1, 2) is None
        assert await rs_c.finish(ctx_c) is False
        sessions = ls_c["active_agent_sessions"]
        assert sessions["sizing_session_id"] == "sess_r1"

        # Direct S3 restart skips start(); the published source still identifies the session.
        ctx_c.stage = ls_c["stage"] = C.S3_INTEGRATE
        sessions["sizing_session_id"] = "sess_s1"
        await S.RoundSizing().finish(ctx_c)
        assert sessions["sizing_session_id"] == "sess_r1"
        sessions["sizing_session_id"] = "newer_s3"
        await S.RoundSizing().finish(ctx_c)
        assert sessions["sizing_session_id"] == "newer_s3"

        # A matching task name alone cannot link an old model to a completed session.
        ctx_c.stage = ls_c["stage"] = C.S2_OPTIMIZE
        sessions["sizing_session_id"] = "sess_s1"
        write_json(
            cdir_c / "sizing_model_state.json",
            _model_doc(cdir_c.name, model_version=1, last_online_round=1),
        )
        restart = S.RoundSizing()
        assert restart.start(ctx_c, 1, 2) is None
        await restart.finish(ctx_c)
        assert sessions["sizing_session_id"] == "sess_s1"

    asyncio.run(_run())
