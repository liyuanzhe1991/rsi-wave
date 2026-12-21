"""Targeted regressions for single-source approval, real workload & frozen-attempt S3 selection."""

from __future__ import annotations

import copy
import hashlib
import json
import math
from pathlib import Path
from typing import Any

import pytest

from rsi import __main__ as cli
from rsi import contracts as C
from rsi import state_store as SS
from rsi import verifier as V
from tests.conftest import (
    DEFAULT_BASE_COMMIT,
    DEFAULT_CAND_COMMIT,
    build_case_spec,
    build_loop_state,
    build_subset_lock,
    make_accuracy_records,
    write_jsonl,
)
from tests.fake_cluster_harness import (
    write_aiperf_export,
    write_pre_score_cache_zero,
    write_s3_trial,
)

G13 = C.G13_ACTIVATION_PROOF_UNMET
G14 = C.G14_ACCURACY_OR_TAU_FAILED
G15 = C.G15_FORMAL_CONTRACT_VIOLATION
ALT_COMMIT = "c" * 40
DEFAULT_POOL = {"tp": 8, "dp": 4}
_UNSET = object()
SAMPLE_WORKLOAD: dict[str, Any] = {
    "datasets": [{"name": "main", "type": "public", "dataset": "cc_traces_v1", "random_seed": 42}],
    "scenario": "long_context_chat",
    "endpoint_type": "chat",
    "streaming": True,
    "token_count_source": "server",
    "extra_inputs": {"ignore_eos": True},
    "fixed_schedule": False,
    "random_seed": 42,
    "phases": [{"name": "profiling", "kind": "profiling", "type": "concurrency", "duration": 30}],
}


def _wjson(path: Path, payload: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return path


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _base_sla() -> list[dict[str, Any]]:
    return [
        {"metric": "ttft_ms", "op": "lte", "threshold": 500.0, "unit": "ms"},
        {"metric": "tpot_ms", "op": "lte", "threshold": 25.0, "unit": "ms"},
    ]


def _base_spec(
    *,
    case_id: str = "case_s3_sel",
    concurrency_levels: list[int] | None = None,
    sla_tiers: list[dict[str, Any]] | dict[str, Any] | None = None,
    tolerance_pct: float | None = 10.0,
    node_count: int = 4,
    devices_per_node: int = 8,
    fws_extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    spec = build_case_spec(
        case_id=case_id,
        node_count=node_count,
        devices_per_node=devices_per_node,
        concurrency_levels=[8, 12, 16, 20] if concurrency_levels is None else concurrency_levels,
        sla_tiers=_base_sla() if sla_tiers is None else sla_tiers,
        sizing_abba_error_tolerance_pct=10.0 if tolerance_pct is None else tolerance_pct,
    )
    if tolerance_pct is None:
        spec["acceptance_policy"].pop("sizing_abba_error_tolerance_pct", None)
    if fws_extra:
        spec["benchmark"]["formal_window_spec"].update(fws_extra)
    return spec


def _rec_doc(
    c_star: Any = 16,
    pred: Any = 150.0,
    pool: Any = _UNSET,
    grid: Any = _UNSET,
    *,
    include_grid: bool = True,
    created_at: str | None = None,
) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "recommended_operating_point": {
            "concurrency_c_star": c_star,
            "predicted_tok_s_per_unit": pred,
            "pool_config": dict(DEFAULT_POOL) if pool is _UNSET else pool,
        }
    }
    if include_grid:
        doc["narrow_sweep_grid"] = [12, 16, 20] if grid is _UNSET else grid
    if created_at is not None:
        doc["created_at"] = created_at
    return doc


def _pt(
    c: int,
    tps: float,
    pool: dict[str, Any] | None = None,
    *,
    ttft: float = 300.0,
    tpot: float = 12.0,
) -> dict[str, Any]:
    return {
        "concurrency": c,
        "pool_config": dict(DEFAULT_POOL if pool is None else pool),
        "tok_s_per_unit": tps,
        "metrics": {"ttft_ms": ttft, "tpot_ms": tpot},
    }


def _abba_sum(
    c: int,
    tps: float,
    pool: dict[str, Any] | None = None,
    *,
    ttft: float = 300.0,
    tpot: float = 12.0,
    abba_verified: Any = True,
) -> dict[str, Any]:
    return {
        "concurrency": c,
        "pool_config": dict(DEFAULT_POOL if pool is None else pool),
        "measured_tok_s_per_unit": tps,
        "metrics": {"ttft_ms": ttft, "tpot_ms": tpot},
        "abba_verified": abba_verified,
    }


def _wm(*tasks: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"tasks": list(tasks), **extra}


def _t(tid: str, status: str, role: str = "worker", **extra: Any) -> dict[str, Any]:
    return {"task_id": tid, "role": role, "status": status, **extra}


def _trial(
    bdir: Path,
    arm: str,
    rid: str,
    *,
    sha: str = DEFAULT_CAND_COMMIT,
    c: int = 16,
    pool: dict[str, Any] | None = None,
    pdc: int = 32,
    tps: float = 150.0,
    ttft: float = 300.0,
    tpot: float = 12.0,
    **extra: Any,
) -> dict[str, Any]:
    kw = {"duration_s": 30.0, **extra}
    return write_s3_trial(
        bdir,
        arm=arm,  # type: ignore[arg-type]
        run_id=rid,
        commit_sha=sha,
        concurrency=c,
        pool_config=dict(DEFAULT_POOL if pool is None else pool),
        physical_device_count=pdc,
        tok_s_per_unit=tps,
        ttft_ms=ttft,
        tpot_ms=tpot,
        itl_ms=tpot,
        **kw,
    )


def _make_abba_trials(
    bdir: Path,
    *,
    base_sha: str = DEFAULT_BASE_COMMIT,
    cand_sha: str = DEFAULT_CAND_COMMIT,
    concurrency: int = 16,
    pool_config: dict[str, Any] | None = None,
    physical_device_count: int = 32,
    base_tps: float = 100.0,
    cand_tps: float | tuple[float, float] = 150.0,
    ttft_ms: float = 300.0,
    tpot_ms: float = 12.0,
    run_prefix: str = "ab",
    workload_sha256: str | None = None,
    extra_export_kwargs: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    b1, b2 = cand_tps if isinstance(cand_tps, tuple) else (cand_tps, cand_tps)
    extra = dict(extra_export_kwargs or {})
    if workload_sha256 is not None:
        extra["workload_sha256"] = workload_sha256
    seq = (
        ("B", f"{run_prefix}_b1", cand_sha, b1),
        ("B", f"{run_prefix}_b2", cand_sha, b2),
    )
    return [
        _trial(
            bdir,
            arm,
            rid,
            sha=sha,
            c=concurrency,
            pool=pool_config,
            pdc=physical_device_count,
            tps=tps,
            ttft=ttft_ms,
            tpot=tpot_ms,
            **extra,
        )
        for arm, rid, sha, tps in seq
    ]


def _setup_full_s3_bundle(
    tmp_path: Path,
    *,
    case_id: str = "case_s3_gate",
    round_id: int = 1,
    attempt_id: int = 1,
    with_working_trunk: bool = True,
    c_star: int = 16,
    pred_tps: float = 150.0,
    cand_tps: float = 152.0,
    ttft_ms: float = 300.0,
    pool_config: dict[str, Any] | None = None,
    narrow_sweep_grid: list[Any] | None = None,
    sweep_specs: list[dict[str, Any]] | None = None,
    selection_method: str = "abba_direct",
    extra_verdict_fields: dict[str, Any] | None = None,
    log_text: str = "FAST_PATH_HIT=42\n",
    freeze_attempt: bool = False,
) -> tuple[Path, Path, dict[str, Any], dict[str, Any], dict[str, Any]]:
    pool = dict(DEFAULT_POOL if pool_config is None else pool_config)
    grid = [12, 16, 20] if narrow_sweep_grid is None else list(narrow_sweep_grid)
    case_dir = tmp_path / "cases" / case_id
    att_dir = case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    mod_dir, s3_dir = att_dir / "module_runs" / "t_01", att_dir / "s3_bundle"
    (mod_dir / "engine_logs").mkdir(parents=True, exist_ok=True)
    (s3_dir / "engine_logs").mkdir(parents=True, exist_ok=True)

    spec = _base_spec(case_id=case_id)
    ls = build_loop_state(case_id=case_id)
    ls["working_trunk"] = (
        {
            "commit": DEFAULT_BASE_COMMIT,
            "bundle_path": "y0_bundle",
            "operating_point": {"candidate_concurrency": c_star, "pool_config": dict(pool)},
            "tok_s_per_unit": 100.0,
        }
        if with_working_trunk
        else None
    )

    lock = build_subset_lock(full_count=8, min_count=4, long_ctx_count=2)
    base_rows = make_accuracy_records(lock)
    _wjson(case_dir / "accuracy_subset_lock.json", lock)
    write_jsonl(case_dir / "accuracy" / "frozen_base.jsonl", base_rows)
    write_jsonl(
        mod_dir / "accuracy_min.jsonl",
        make_accuracy_records(lock, question_ids=lock["min_question_ids"]),
    )
    write_jsonl(s3_dir / "full_accuracy.jsonl", base_rows)

    proof = {
        "proof_type": "log_marker",
        "locator": "FAST_PATH_HIT",
        "expected_predicate": "count > 0",
        "forbidden_fallbacks": ["SLOW_FALLBACK_HIT"],
    }
    (mod_dir / "engine_logs" / "mod.log").write_text("FAST_PATH_HIT=8\n", encoding="utf-8")
    (s3_dir / "engine_logs" / "s3.log").write_text(log_text, encoding="utf-8")
    write_aiperf_export(
        mod_dir / "client_raw",
        tok_s_per_unit=140.0,
        physical_device_count=32,
        concurrency=12,
        duration_s=30.0,
    )
    _wjson(
        mod_dir / "launch_delta.json",
        {
            "schema_version": "rsi.launch_delta.v1",
            "task_id": "t_01",
            "env_add_or_override": {},
            "env_remove": [],
            "cli_args_add": [],
            "cli_args_remove": [],
        },
    )
    _wjson(
        mod_dir / "worker_result.json",
        {
            "task_id": "t_01",
            "base_commit_sha": DEFAULT_BASE_COMMIT,
            "result_commit_sha": DEFAULT_CAND_COMMIT,
            "status": "PASS",
            "pixelwise_exact": False,
            "activation_verified": True,
            "activation_proof": proof,
            "performance_summary": {
                "concurrency": 12,
                "candidate_tok_s_per_unit": 140.0,
                "measured_tok_s_per_unit": 140.0,
            },
        },
    )
    wm_p = _wjson(
        att_dir / "wave_manifest.json",
        {
            "schema_version": "rsi.wave_manifest.v1",
            "case_id": case_id,
            "round": round_id,
            "attempt": attempt_id,
            "s2_mode": C.S2_MODE_DEV_OPT,
            "round_intent": C.INTENT_PERF_OPT,
            "base_trunk": {"commit": DEFAULT_BASE_COMMIT},
            "tasks": [
                _t(
                    "t_01",
                    "APPROVED_FOR_S3",
                    node_count_requested=4,
                    pixelwise_exact=False,
                    activation_proof=proof,
                ),
                _t("t_02", "SHELVED"),
                _t("p_01", "COMPLETED", role=C.ROLE_PROFILER),
            ],
        },
    )
    rec_p = _wjson(
        att_dir / "sizing_recommendation.json",
        {
            "schema_version": "rsi.sizing_recommendation.v1",
            **_rec_doc(c_star, pred_tps, pool, grid),
        },
    )

    eng_sh, cli_sh = s3_dir / "engine_launch.sh", s3_dir / "client_bench.sh"
    eng_sh.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    cli_sh.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    manifest = {
        "schema_version": "rsi.handoff_manifest.v1",
        "commit_sha": DEFAULT_CAND_COMMIT,
        "merged_task_ids": ["t_01"],
        "sha256_checksums": {
            "engine_launch.sh": _sha256(eng_sh),
            "client_bench.sh": _sha256(cli_sh),
        },
        "locked_operating_point": {
            "candidate_concurrency": c_star,
            "pool_config": dict(pool),
            "selection_method": selection_method,
        },
    }
    _wjson(s3_dir / "handoff_manifest.json", manifest)

    trials = (
        _make_abba_trials(
            s3_dir,
            concurrency=c_star,
            pool_config=pool,
            cand_tps=cand_tps,
            ttft_ms=ttft_ms,
            run_prefix="gate",
        )
        if with_working_trunk
        else [_trial(s3_dir, "B", "gate_b1", c=c_star, pool=pool, tps=cand_tps, ttft=ttft_ms)]
    )
    for idx, sw in enumerate(sweep_specs or ()):
        trials.append(
            _trial(
                s3_dir,
                "sweep",
                sw.get("run_id", f"gate_sw_{idx + 1}"),
                c=int(sw["concurrency"]),
                pool=dict(sw.get("pool_config", pool)),
                pdc=int(sw.get("physical_device_count", 32)),
                tps=float(sw["tok_s_per_unit"]),
                ttft=float(sw.get("ttft_ms", 300.0)),
                tpot=float(sw.get("tpot_ms", 12.0)),
            )
        )
    av_p = _wjson(
        s3_dir / "abba_verdict.json",
        {"schema_version": "rsi.abba_verdict.v1", "trials": trials, **(extra_verdict_fields or {})},
    )
    if freeze_attempt:
        ls["frozen_attempt_contracts"] = {
            f"r{round_id}_a{attempt_id}": {
                "baseline_commit_sha": DEFAULT_BASE_COMMIT if with_working_trunk else None,
                "s3_merge_commit_sha": DEFAULT_CAND_COMMIT,
                "wave_manifest_sha256": _sha256(wm_p),
                "sizing_recommendation_sha256": _sha256(rec_p),
                "abba_verdict_sha256": _sha256(av_p),
            }
        }
    return case_dir, s3_dir, spec, ls, manifest


def _patch_trial_workloads(
    monkeypatch: pytest.MonkeyPatch, workloads_by_run_id: dict[str, Any]
) -> None:
    real_parse = V.parse_aiperf_export

    def _wrapped(raw_dir: Path, *, physical_device_count: int, **kwargs: Any) -> Any:
        parsed = real_parse(raw_dir, physical_device_count=physical_device_count, **kwargs)
        if raw_dir.name in workloads_by_run_id:
            parsed.workload = copy.deepcopy(workloads_by_run_id[raw_dir.name])
        return parsed

    monkeypatch.setattr(V, "parse_aiperf_export", _wrapped)


def _make_formal_export(
    *, duration_s: float = 610.0, workload: dict[str, Any] | None = None
) -> C.NormalizedBenchExport:
    return C.NormalizedBenchExport(
        tool_version="aiperf-0.2",
        raw_sha256="a" * 64,
        duration_s=duration_s,
        concurrency=16,
        warmup_request_count=0,
        submission_valid=True,
        is_complete=True,
        was_cancelled=False,
        cancelled_request_count=0,
        in_flight_at_exit=0,
        total_tok_s=4800.0,
        tok_s_per_unit=150.0,
        ttft_ms=300.0,
        tpot_ms=12.0,
        itl_ms=12.0,
        error_rate=0.0,
        client_bottleneck_suspected=False,
        workload={} if workload is None else copy.deepcopy(workload),
    )


# ---------------------------------------------------------------------------
# 1. Single-source approval resolution (T20)
# ---------------------------------------------------------------------------


def test_resolve_approved_task_ids_valid_and_empty_sets() -> None:
    wm = _wm(
        _t("t_w1", "APPROVED_FOR_S3"),
        _t("t_w2", "SHELVED"),
        _t("t_w3", "APPROVED_FOR_S3"),
        _t("p_1", "COMPLETED", "profiler"),
        _t("p_2", "PASS", "profiler"),
        _t("p_3", "FAIL", "profiler"),
        round=1,
    )
    assert V.resolve_approved_task_ids(wm) == ["t_w1", "t_w3"]
    assert (
        V.resolve_approved_task_ids(_wm(_t("t_w1", "SHELVED"), _t("p_1", "OBSERVED", "profiler")))
        == []
    )


@pytest.mark.parametrize(
    ("label", "bad_manifest"),
    [
        ("non_mapping", ["not", "a", "dict"]),
        ("missing_tasks", {"round": 1}),
        ("legacy_top_approved", _wm(_t("t1", "APPROVED_FOR_S3"), approved_task_ids=["t1"])),
        ("legacy_top_approved_empty", _wm(_t("t1", "SHELVED"), approved_task_ids=[])),
        ("legacy_review_drop", _wm(_t("t1", "SHELVED"), review={"drop_and_shelve_task_ids": []})),
        (
            "legacy_arch_excluded",
            _wm(_t("t1", "SHELVED"), architect_review={"excluded_task_ids": []}),
        ),
        ("worker_pending", _wm(_t("t1", "PENDING"))),
        ("worker_passed", _wm(_t("t1", "PASSED"))),
        ("worker_shelved_conflict", _wm(_t("t1", "APPROVED_FOR_S3", shelved=True))),
        ("worker_approved_conflict", _wm(_t("t1", "SHELVED", approved=True))),
        ("duplicate_task_id", _wm(_t("t1", "APPROVED_FOR_S3"), _t("t1", "SHELVED"))),
        ("invalid_task_id", _wm(_t("case..opt", "APPROVED_FOR_S3"))),
        ("profiler_approved", _wm(_t("p1", "APPROVED_FOR_S3", "profiler"))),
        ("profiler_approved_flag", _wm(_t("p1", "PASS", "profiler", approved=True))),
        ("profiler_pending", _wm(_t("p1", "PENDING", "profiler"))),
        ("invalid_role", _wm(_t("x1", "APPROVED_FOR_S3", "e2e"))),
    ],
)
def test_resolve_approved_task_ids_rejects_invalid_manifests(label: str, bad_manifest: Any) -> None:
    with pytest.raises(C.GateError) as exc_info:
        V.resolve_approved_task_ids(bad_manifest)
    assert exc_info.value.gate_code == G15, label


def test_verify_accuracy_gates_s3_rejects_invalid_wave_manifest(tmp_path: Path) -> None:
    case_dir, s3_dir, spec, ls, _ = _setup_full_s3_bundle(tmp_path, case_id="case_acc_wm")
    _wjson(
        s3_dir.parent / "wave_manifest.json",
        _wm(_t("t_01", "APPROVED_FOR_S3"), approved_task_ids=[]),
    )
    res = V.verify_accuracy_gates(s3_dir, spec, ls, mode="s3_gate", case_dir=case_dir)
    assert res.passed is False and res.gate_code == G15


# ---------------------------------------------------------------------------
# 2. Sizing recommendation validation
# ---------------------------------------------------------------------------


def test_validate_sizing_recommendation_valid_cases() -> None:
    spec = _base_spec(node_count=2, devices_per_node=8)
    parsed = V.validate_sizing_recommendation(
        _rec_doc(
            16,
            150.0,
            {"tp": 8, "dp": 2},
            [12, {"concurrency": 20, "pool_config": {"tp": 4, "dp": 4}}],
        ),
        spec,
    )
    assert parsed["concurrency_c_star"] == 16 and parsed["pool_config"] == {"tp": 8, "dp": 2}
    assert (
        parsed["predicted_tok_s_per_unit"] == pytest.approx(150.0)
        and len(parsed["narrow_sweep_grid"]) == 2
    )
    empty_ok = V.validate_sizing_recommendation(_rec_doc(16, 120.0, {}, []), spec)
    assert empty_ok["pool_config"] == {} and empty_ok["narrow_sweep_grid"] == []


@pytest.mark.parametrize(
    ("label", "bad_rec"),
    [
        ("bool_concurrency", _rec_doc(True, 100.0, {"tp": 8}, [])),
        ("zero_prediction", _rec_doc(16, 0.0, {"tp": 8}, [])),
        ("nan_prediction", _rec_doc(16, math.nan, {"tp": 8}, [])),
        ("non_dict_pool", _rec_doc(16, 100.0, None, [])),
        ("pool_synonym_conflict", _rec_doc(16, 100.0, {"tp": 4, "tensor_parallel_size": 8}, [])),
        ("c_star_outside_contract", _rec_doc(32, 100.0, {"tp": 8}, [12, 16])),
        ("grid_outside_contract", _rec_doc(16, 100.0, {"tp": 8}, [12, 64])),
        ("pool_exceeds_device_cap", _rec_doc(16, 100.0, {"p_gpus": 16, "d_gpus": 16}, [])),
        ("missing_narrow_sweep_grid", _rec_doc(16, 100.0, {"tp": 8}, include_grid=False)),
    ],
)
def test_validate_sizing_recommendation_rejects_invalid(
    label: str, bad_rec: dict[str, Any]
) -> None:
    with pytest.raises(C.GateError) as exc_info:
        V.validate_sizing_recommendation(bad_rec, _base_spec(node_count=2, devices_per_node=8))
    assert exc_info.value.gate_code == G15, label


# ---------------------------------------------------------------------------
# 3. Pure selection function reconcile_sizing_in_s3 (T21)
# ---------------------------------------------------------------------------


def test_reconcile_sizing_boundaries_sweep_multi_pool_and_sla_miss() -> None:
    sla = _base_sla()
    rec = _rec_doc(10, 28.15, DEFAULT_POOL, [10, 12])
    abba = _abba_sum(10, 24.825364, ttft=250.0, tpot=14.0)  # -11.8104%

    r_dir = V.reconcile_sizing_in_s3(rec, abba, sla_tiers=sla, tolerance_pct=12.0)
    assert r_dir["ok"] is True and r_dir["selection_method"] == "abba_direct"
    assert r_dir["sweep_triggered"] is False and r_dir["selected_concurrency"] == 10
    assert r_dir["signed_error_pct"] == pytest.approx(-11.8104, abs=1e-3)
    assert r_dir["error_direction"] == "overestimated"

    r_rem = V.reconcile_sizing_in_s3(rec, abba, sla_tiers=sla, tolerance_pct=10.0)
    assert r_rem["ok"] is False and r_rem["sweep_triggered"] is True
    assert r_rem["remaining_grid"] == [{"concurrency": 12, "pool_config": DEFAULT_POOL}]

    r_sw = V.reconcile_sizing_in_s3(
        rec, abba, [_pt(12, 31.148055, ttft=300.0, tpot=15.0)], sla_tiers=sla, tolerance_pct=10.0
    )
    assert (
        r_sw["ok"] is True and r_sw["selected_concurrency"] == 12 and r_sw["remaining_grid"] == []
    )
    assert r_sw["selected_tok_s_per_unit"] == pytest.approx(31.148055)
    assert r_sw["observed_at_c_star_tok_s_per_unit"] == pytest.approx(24.825364)
    assert r_sw["signed_error_pct"] == pytest.approx(-11.8104, abs=1e-3)
    assert r_sw["metrics"]["ttft_ms"] == pytest.approx(300.0)

    pool_a, pool_b = {"tp": 4, "dp": 8}, {"tp": 8, "dp": 4}
    rec_mp = _rec_doc(
        16,
        100.0,
        pool_a,
        [{"concurrency": 16, "pool_config": pool_b}, {"concurrency": 12, "pool_config": pool_a}],
    )
    r_eq = V.reconcile_sizing_in_s3(
        rec_mp,
        _abba_sum(16, 90.0, pool_a, tpot=15.0, abba_verified=False),
        sla_tiers=sla,
        tolerance_pct=10.0,
    )
    assert (
        r_eq["ok"] is True
        and r_eq["abba_verified"] is False
        and r_eq["selection_method"] == "abba_direct"
    )

    r_mp = V.reconcile_sizing_in_s3(
        rec_mp,
        _abba_sum(16, 125.0, pool_a, tpot=15.0),
        [_pt(16, 140.0, pool_b, ttft=900.0, tpot=15.0), _pt(12, 110.0, pool_a, ttft=250.0)],
        sla_tiers=sla,
        tolerance_pct=10.0,
    )
    assert r_mp["ok"] is True and r_mp["selected_concurrency"] == 16
    assert r_mp["selected_pool_config"] == pool_a and r_mp["error_direction"] == "underestimated"

    r_no_sla = V.reconcile_sizing_in_s3(
        _rec_doc(16, 150.0, DEFAULT_POOL, [12, 16]),
        _abba_sum(16, 150.0, ttft=900.0),
        [_pt(12, 120.0, ttft=800.0)],
        sla_tiers=sla,
        tolerance_pct=10.0,
    )
    assert r_no_sla["ok"] is False and r_no_sla["sweep_triggered"] is True
    assert r_no_sla["reason"] == "no_sla_compliant_operating_point"


@pytest.mark.parametrize(
    ("label", "abba_ov", "probed", "tol"),
    [
        ("neg_tolerance", {}, None, -1.0),
        ("wrong_concurrency", {"concurrency": 12}, None, 10.0),
        ("wrong_pool", {"pool_config": {"tp": 4, "dp": 8}}, None, 10.0),
        ("non_bool_abba_verified", {"abba_verified": "yes"}, None, 10.0),
        (
            "missing_sla_metric_forged_pass",
            {"metrics": {"ttft_ms": 300.0}, "sla_met": True, "passed": True, "verdict": "PASS"},
            None,
            10.0,
        ),
        ("probed_dup_c_star", {"measured_tok_s_per_unit": 100.0}, [_pt(16, 155.0)], 10.0),
        ("probed_outside_grid", {"measured_tok_s_per_unit": 100.0}, [_pt(20, 155.0)], 10.0),
        (
            "probed_dup_point",
            {"measured_tok_s_per_unit": 100.0},
            [_pt(12, 130.0), _pt(12, 135.0)],
            10.0,
        ),
    ],
)
def test_reconcile_sizing_invalid_evidence_never_triggers_sweep(
    label: str, abba_ov: dict[str, Any], probed: list[dict[str, Any]] | None, tol: float
) -> None:
    res = V.reconcile_sizing_in_s3(
        _rec_doc(16, 150.0, DEFAULT_POOL, [12, 16]),
        {**_abba_sum(16, 150.0), **abba_ov},
        probed,
        sla_tiers=_base_sla(),
        tolerance_pct=tol,
    )
    assert res["ok"] is False and res["passed"] is False, label
    assert res["sweep_triggered"] is False and res["selection_method"] == "invalid_evidence", label


# ---------------------------------------------------------------------------
# 4. Real workload verification (shared across S3 and Y0/S4 formal_e2e)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("label", "mutated_wl", "err_hint"),
    [
        (
            "datasets_diff",
            {**SAMPLE_WORKLOAD, "datasets": [{"name": "main", "dataset": "other_ds"}]},
            "datasets",
        ),
        ("streaming_diff", {**SAMPLE_WORKLOAD, "streaming": False}, "streaming"),
        (
            "token_count_source_diff",
            {**SAMPLE_WORKLOAD, "token_count_source": "client"},
            "token_count_source",
        ),
        (
            "phase_duration_diff",
            {**SAMPLE_WORKLOAD, "phases": [{**SAMPLE_WORKLOAD["phases"][0], "duration": 10}]},
            "phases",
        ),
        (
            "phase_grace_diff",
            {**SAMPLE_WORKLOAD, "phases": [{**SAMPLE_WORKLOAD["phases"][0], "grace_period": 30}]},
            "phases",
        ),
        (
            "endpoint_type_diff",
            {**SAMPLE_WORKLOAD, "endpoint_type": "completions"},
            "endpoint_type",
        ),
        (
            "extra_inputs_diff",
            {**SAMPLE_WORKLOAD, "extra_inputs": {"ignore_eos": False}},
            "extra_inputs",
        ),
        ("fixed_schedule_diff", {**SAMPLE_WORKLOAD, "fixed_schedule": True}, "fixed_schedule"),
        ("random_seed_diff", {**SAMPLE_WORKLOAD, "random_seed": 999}, "random_seed"),
        ("scenario_diff", {**SAMPLE_WORKLOAD, "scenario": "short_qa"}, "scenario"),
        (
            "missing_key_on_arm",
            {k: v for k, v in SAMPLE_WORKLOAD.items() if k != "datasets"},
            "datasets",
        ),
        ("empty_workload_on_arm", {}, "datasets"),
    ],
)
def test_s3_rejects_real_workload_mismatch_despite_identical_workload_sha256(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    label: str,
    mutated_wl: dict[str, Any],
    err_hint: str,
) -> None:
    bdir = tmp_path / f"wl_{label}"
    trials = _make_abba_trials(bdir, workload_sha256="1" * 64, run_prefix="wl")
    wl_map = {tr["run_id"]: copy.deepcopy(SAMPLE_WORKLOAD) for tr in trials}
    wl_map[trials[0]["run_id"]] = mutated_wl
    _patch_trial_workloads(monkeypatch, wl_map)

    ls = {"working_trunk": {"commit": DEFAULT_BASE_COMMIT, "tok_s_per_unit": 100.0}}
    with pytest.raises(C.GateError) as exc_info:
        V.evaluate_s3_selection(
            bdir,
            _base_spec(),
            ls,
            _rec_doc(),
            {"trials": trials},
            {"commit_sha": DEFAULT_CAND_COMMIT},
        )
    assert exc_info.value.gate_code == G15 and err_hint in exc_info.value.detail, label


def test_s3_real_aiperf_export_workload_mismatch_without_monkeypatch(tmp_path: Path) -> None:
    """End-to-end check with real `parse_aiperf_export`: tampered input_config fails despite same workload_sha256."""
    bdir = tmp_path / "real_wl_e2e"
    trials = _make_abba_trials(bdir, workload_sha256="2" * 64, run_prefix="rwl")
    for idx, tr in enumerate(trials):
        ep = bdir / tr["client_raw_dir"] / "profile_export_aiperf.json"
        doc = json.loads(ep.read_text(encoding="utf-8"))
        doc["input_config"]["endpoint"] = {
            "type": "chat",
            "streaming": idx != 0,
            "use_server_token_count": True,
        }
        ep.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
        tr["raw_sha256"] = _sha256(ep)

    ls = {"working_trunk": {"commit": DEFAULT_BASE_COMMIT, "tok_s_per_unit": 100.0}}
    with pytest.raises(C.GateError) as exc_info:
        V.evaluate_s3_selection(
            bdir,
            _base_spec(),
            ls,
            _rec_doc(),
            {"trials": trials},
            {"commit_sha": DEFAULT_CAND_COMMIT},
        )
    assert exc_info.value.gate_code == G15 and "streaming" in exc_info.value.detail


def test_s3_derives_workload_digest_and_checks_explicit_constraints(tmp_path: Path) -> None:
    bdir = tmp_path / "s3_digest"
    trials = _make_abba_trials(bdir)
    assert not any("workload_sha256" in tr for tr in trials)
    spec = _base_spec()
    args = (
        bdir,
        spec,
        {"working_trunk": {"commit": DEFAULT_BASE_COMMIT}},
        _rec_doc(),
        {"trials": trials},
        {"commit_sha": DEFAULT_CAND_COMMIT},
    )
    result = V.evaluate_s3_selection(*args)
    raw = json.dumps(result["workload"], ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    expected = hashlib.sha256(raw.encode()).hexdigest()
    assert result["workload_sha256"] == expected
    window = spec["benchmark"]["formal_window_spec"]
    window["workload_sha256"] = expected
    assert V.evaluate_s3_selection(*args)["ok"]
    window["workload_sha256"] = "f" * 64
    with pytest.raises(C.GateError, match="workload_sha256"):
        V.evaluate_s3_selection(*args)


def test_s3_requires_independent_native_warmup_before_each_arm(tmp_path: Path) -> None:
    spec = _base_spec()
    window = spec["benchmark"]["formal_window_spec"] = {
        "native_warmup_phase": "replay.warmup",
        "zero_cache_required": True,
        "duration_s": 30,
    }
    args = {
        "native_warmup_phase": "replay.warmup",
        "warmup_request_count": 4,
        "scenario": spec["benchmark"]["scenario"],
    }
    trials = _make_abba_trials(tmp_path, extra_export_kwargs=args)
    d = tmp_path / trials[-1]["client_raw_dir"]
    inputs = (
        tmp_path,
        spec,
        {"working_trunk": {"commit": DEFAULT_BASE_COMMIT}},
        _rec_doc(),
        {"trials": trials},
        {"commit_sha": DEFAULT_CAND_COMMIT},
    )
    assert V.evaluate_s3_selection(*inputs)["ok"]
    window["duration_s"] = 900
    assert V.evaluate_s3_selection(*inputs)["ok"]
    long_bdir = tmp_path / "full_forbidden"
    long_trials = _make_abba_trials(long_bdir, extra_export_kwargs={**args, "duration_s": 900.0})
    with pytest.raises(C.GateError, match="S3 forbids full formal-window runs"):
        V.evaluate_s3_selection(
            long_bdir,
            spec,
            {"working_trunk": {"commit": DEFAULT_BASE_COMMIT}},
            _rec_doc(),
            {"trials": long_trials},
            {"commit_sha": DEFAULT_CAND_COMMIT},
        )
    window["duration_s"] = 30
    clean = json.loads((d / "pre_score_cache_zero.json").read_text())
    first = tmp_path / trials[0]["client_raw_dir"] / "pre_score_cache_zero.json"
    _wjson(d / "pre_score_cache_zero.json", json.loads(first.read_text()))
    with pytest.raises(C.GateError, match="cache_zero"):
        V.evaluate_s3_selection(*inputs)
    write_pre_score_cache_zero(d / "pre_score_cache_zero.json", cached_tokens=9)
    with pytest.raises(C.GateError, match="cache_zero"):
        V.evaluate_s3_selection(*inputs)
    _wjson(d / "pre_score_cache_zero.json", clean)


def test_s3_allows_short_dev_window_while_enforcing_contract_workload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bdir = tmp_path / "s3_contract_wl"
    trials = _make_abba_trials(bdir, run_prefix="cwl")
    dev = copy.deepcopy(SAMPLE_WORKLOAD)
    dev["phases"].insert(0, {"kind": "warmup", "request_count": 4})
    _patch_trial_workloads(monkeypatch, {tr["run_id"]: dev for tr in trials})
    spec = _base_spec(
        fws_extra={
            "min_duration_s": 600.0,  # formal=600s; S3 dev window=30s stays legal
            "workload": {
                "datasets": SAMPLE_WORKLOAD["datasets"],
                "scenario": "long_context_chat",
                "phases": [{**SAMPLE_WORKLOAD["phases"][0], "duration": 600, "grace_period": 180}],
                "endpoint_type": "chat",
                "extra_inputs": {"ignore_eos": True},
            },
            "streaming": True,
            "token_count_source": "server",
        }
    )
    ls = {"working_trunk": {"commit": DEFAULT_BASE_COMMIT, "tok_s_per_unit": 100.0}}
    man = {"commit_sha": DEFAULT_CAND_COMMIT}
    res = V.evaluate_s3_selection(bdir, spec, ls, _rec_doc(), {"trials": trials}, man)
    assert res["ok"] is True and res["workload"]["streaming"] is True
    assert res["workload"] == dev

    _patch_trial_workloads(
        monkeypatch,
        {tr["run_id"]: {**dev, "token_count_source": "client"} for tr in trials},
    )
    with pytest.raises(C.GateError) as exc_info:
        V.evaluate_s3_selection(bdir, spec, ls, _rec_doc(), {"trials": trials}, man)
    assert exc_info.value.gate_code == G15 and "token_count_source" in exc_info.value.detail


@pytest.mark.parametrize(
    ("label", "fws_extra", "exp_wl", "duration_s", "err_hint"),
    [
        ("legacy_undeclared_empty_wl", {}, {}, 610.0, None),
        (
            "explicit_contract_pass",
            {
                "min_duration_s": 600.0,
                "workload": {
                    "datasets": SAMPLE_WORKLOAD["datasets"],
                    "scenario": "long_context_chat",
                },
                "streaming": True,
                "token_count_source": "server",
            },
            SAMPLE_WORKLOAD,
            610.0,
            None,
        ),
        (
            "formal_grace_mismatch",
            {"workload": {"phases": [{**SAMPLE_WORKLOAD["phases"][0], "grace_period": 180}]}},
            SAMPLE_WORKLOAD,
            610.0,
            "phases",
        ),
        (
            "formal_short_duration_rejected",
            {
                "min_duration_s": 600.0,
                "workload": {"scenario": "long_context_chat"},
                "streaming": True,
            },
            SAMPLE_WORKLOAD,
            30.0,
            "duration too short",
        ),
        (
            "missing_export_workload",
            {"workload": {"scenario": "long_context_chat"}},
            {},
            610.0,
            "missing contracted key",
        ),
        (
            "datasets_mismatch",
            {"workload": {"datasets": [{"dataset": "other"}]}},
            SAMPLE_WORKLOAD,
            610.0,
            "datasets",
        ),
        (
            "adjacent_integer_seeds",
            {"workload": {"random_seed": 2**53}},
            {"random_seed": 2**53 + 1},
            610.0,
            "random_seed",
        ),
        ("streaming_mismatch", {"streaming": False}, SAMPLE_WORKLOAD, 610.0, "streaming"),
        (
            "token_count_source_mismatch",
            {"token_count_source": "client"},
            SAMPLE_WORKLOAD,
            610.0,
            "token_count_source",
        ),
        ("empty_contract_workload", {"workload": {}}, SAMPLE_WORKLOAD, 610.0, "non-empty object"),
        (
            "non_bool_contract_streaming",
            {"streaming": "true"},
            SAMPLE_WORKLOAD,
            610.0,
            "streaming must be bool",
        ),
        (
            "invalid_contract_tcs",
            {"token_count_source": "hybrid"},
            SAMPLE_WORKLOAD,
            610.0,
            "token_count_source",
        ),
        (
            "conflicting_streaming",
            {"workload": {"streaming": False}, "streaming": True},
            SAMPLE_WORKLOAD,
            610.0,
            "conflicting",
        ),
    ],
)
def test_verify_formal_contract_workload_and_duration_table(
    label: str,
    fws_extra: dict[str, Any],
    exp_wl: dict[str, Any],
    duration_s: float,
    err_hint: str | None,
) -> None:
    res = V.verify_formal_contract(
        _make_formal_export(duration_s=duration_s, workload=exp_wl),
        {"cached_tokens": 0, "running_requests": 0},
        _base_spec(fws_extra=fws_extra),
    )
    if err_hint is None:
        assert res.passed is True, (label, res.violations)
    else:
        assert res.passed is False and res.gate_code == G15, (label, res.violations)
        assert any(err_hint in msg for msg in res.violations), (label, res.violations)


# ---------------------------------------------------------------------------
# 5. Frozen attempt contracts & shared verify_s3_selection_bundle entry point
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "with_trunk", [True, False], ids=["frozen_with_baseline", "frozen_no_baseline"]
)
def test_frozen_attempt_historical_replay_ignores_newer_working_trunk(
    tmp_path: Path, with_trunk: bool
) -> None:
    case_dir, s3_dir, spec, ls, _ = _setup_full_s3_bundle(
        tmp_path,
        case_id=f"case_hist_{with_trunk}",
        with_working_trunk=with_trunk,
        extra_verdict_fields={"passed": True, "abba_verified": False},
        freeze_attempt=True,
    )
    ls["current_round"] = 3
    ls["working_trunk"] = {"commit": ALT_COMMIT, "tok_s_per_unit": 220.0}

    sel = V.verify_s3_selection_bundle(s3_dir, spec, ls)
    assert sel["ok"] is True and sel["abba_verified"] is False
    assert sel["metrics"]["ttft_ms"] == pytest.approx(300.0)
    assert sel["c_star_metrics"]["ttft_ms"] == pytest.approx(300.0)
    assert len(sel["trials"]) == (2 if with_trunk else 1)
    assert sel["baseline_comparison_mode"] == "candidate_only" and "baseline_commit_sha" not in sel

    gate_res = V.verify_bundle(s3_dir, spec, ls, mode="s3_gate", case_dir=case_dir)
    assert gate_res.passed is True, gate_res.violations


def test_verify_s3_selection_bundle_returns_verified_sla_miss_for_sizing_calibration(
    tmp_path: Path,
) -> None:
    _, s3_dir, spec, ls, _ = _setup_full_s3_bundle(
        tmp_path,
        case_id="case_sizing_cal",
        with_working_trunk=False,
        cand_tps=120.0,
        ttft_ms=900.0,
        narrow_sweep_grid=[12, 16],
        sweep_specs=[{"concurrency": 12, "tok_s_per_unit": 110.0, "ttft_ms": 800.0}],
        freeze_attempt=True,
    )
    ls["working_trunk"] = {"commit": ALT_COMMIT, "tok_s_per_unit": 200.0}

    sel = V.verify_s3_selection_bundle(s3_dir, spec, ls, round_id=1, attempt_id=1)
    assert sel["ok"] is False and sel["reason"] == "no_sla_compliant_operating_point"
    assert sel["observed_at_c_star_tok_s_per_unit"] == pytest.approx(120.0)
    assert sel["signed_error_pct"] == pytest.approx(-20.0) and len(sel["trials"]) == 2


@pytest.mark.parametrize(
    ("case_kind", "err_hint"),
    [
        ("plan_drift", "planned_wave_manifest_sha256"),
        ("wave_manifest_drift", "wave_manifest_sha256"),
        ("sizing_rec_drift", "sizing_recommendation_sha256"),
        ("abba_verdict_drift", "abba_verdict_sha256"),
        ("merge_commit_drift", "s3_merge_commit_sha"),
        ("frozen_baseline_mismatch", "commit_sha"),
        ("frozen_none_baseline_with_abba", "candidate-only"),
        ("frozen_file_symlink", "symlink"),
        ("bad_frozen_sha_format", "invalid 64-hex"),
        ("in_memory_sizing_drift", "differs from frozen"),
        ("round_attempt_conflict", "conflicts with"),
        ("non_finite_json_in_verdict", "non-finite"),
    ],
)
def test_frozen_attempt_contract_rejects_drift_and_tampering(
    tmp_path: Path, case_kind: str, err_hint: str
) -> None:
    _, s3_dir, spec, ls, man = _setup_full_s3_bundle(
        tmp_path, case_id=f"case_fz_{case_kind}", freeze_attempt=True
    )
    att_dir, fz = s3_dir.parent, ls["frozen_attempt_contracts"]["r1_a1"]

    if case_kind == "plan_drift":
        plan = att_dir / "wave_manifest.planned.json"
        plan.write_bytes((att_dir / "wave_manifest.json").read_bytes())
        fz["planned_wave_manifest_sha256"] = _sha256(plan)
        plan.write_bytes(plan.read_bytes() + b"\n")
    elif case_kind == "wave_manifest_drift":
        p = att_dir / "wave_manifest.json"
        p.write_text(p.read_text(encoding="utf-8") + " ", encoding="utf-8")
    elif case_kind == "sizing_rec_drift":
        rec = json.loads((att_dir / "sizing_recommendation.json").read_text(encoding="utf-8"))
        rec["recommended_operating_point"]["predicted_tok_s_per_unit"] = 151.0
        _wjson(att_dir / "sizing_recommendation.json", rec)
    elif case_kind == "abba_verdict_drift":
        av = json.loads((s3_dir / "abba_verdict.json").read_text(encoding="utf-8"))
        _wjson(s3_dir / "abba_verdict.json", {**av, "note": "tampered"})
    elif case_kind == "merge_commit_drift":
        fz["s3_merge_commit_sha"] = ALT_COMMIT
    elif case_kind == "frozen_baseline_mismatch":
        av = json.loads((s3_dir / "abba_verdict.json").read_text(encoding="utf-8"))
        av["trials"][0]["commit_sha"] = ALT_COMMIT
        _wjson(s3_dir / "abba_verdict.json", av)
        fz["abba_verdict_sha256"] = _sha256(s3_dir / "abba_verdict.json")
    elif case_kind == "frozen_none_baseline_with_abba":
        av = json.loads((s3_dir / "abba_verdict.json").read_text(encoding="utf-8"))
        av["trials"][0]["arm"] = "A"
        _wjson(s3_dir / "abba_verdict.json", av)
        fz["abba_verdict_sha256"] = _sha256(s3_dir / "abba_verdict.json")
        err_hint = "ABBA is abolished"
    elif case_kind == "frozen_file_symlink":
        ext = tmp_path / "ext_wm.json"
        ext.write_bytes((att_dir / "wave_manifest.json").read_bytes())
        (att_dir / "wave_manifest.json").unlink()
        (att_dir / "wave_manifest.json").symlink_to(ext)
    elif case_kind == "bad_frozen_sha_format":
        fz["abba_verdict_sha256"] = "not-a-sha"
    elif case_kind == "in_memory_sizing_drift":
        rec = json.loads((att_dir / "sizing_recommendation.json").read_text(encoding="utf-8"))
        rec["recommended_operating_point"]["predicted_tok_s_per_unit"] = 151.0
        av = json.loads((s3_dir / "abba_verdict.json").read_text(encoding="utf-8"))
        with pytest.raises(C.GateError) as exc_info:
            V.evaluate_s3_selection(s3_dir, spec, ls, rec, av, man)
        assert exc_info.value.gate_code == G15 and err_hint in exc_info.value.detail
        return
    elif case_kind == "round_attempt_conflict":
        with pytest.raises(C.GateError) as exc_info:
            V.verify_s3_selection_bundle(s3_dir, spec, ls, round_id=2, attempt_id=1)
        assert exc_info.value.gate_code == G15 and err_hint in exc_info.value.detail
        return
    elif case_kind == "non_finite_json_in_verdict":
        (s3_dir / "abba_verdict.json").write_text('{"trials": [], "bad": NaN}\n', encoding="utf-8")

    with pytest.raises(C.GateError) as exc_info:
        V.verify_s3_selection_bundle(s3_dir, spec, ls)
    assert exc_info.value.gate_code == G15 and err_hint in exc_info.value.detail, case_kind


# ---------------------------------------------------------------------------
# 6. Unified raw-trial evaluator evaluate_s3_selection (T03)
# ---------------------------------------------------------------------------


def test_evaluate_s3_selection_mean_sweep_and_candidate_only(tmp_path: Path) -> None:
    spec = _base_spec()
    ls = {"working_trunk": {"commit": DEFAULT_BASE_COMMIT, "tok_s_per_unit": 100.0}}
    rec = _rec_doc(16, 150.0, DEFAULT_POOL, [12, 16, 20], created_at="2026-01-01T00:00:00+00:00")
    man = {"commit_sha": DEFAULT_CAND_COMMIT}

    bdir = tmp_path / "s3_direct"
    trials = _make_abba_trials(
        bdir, cand_tps=(146.0, 154.0), ttft_ms=320.0, tpot_ms=14.0, run_prefix="m"
    )
    for idx, tr in enumerate(trials):
        tr["started_at"] = f"2026-01-01T00:0{idx + 1}:00+00:00"
        tr["completed_at"] = f"2026-01-01T00:0{idx + 1}:30+00:00"
    res = V.evaluate_s3_selection(bdir, spec, ls, rec, {"trials": trials}, man)
    assert (
        res["ok"] is True
        and res["abba_verified"] is False
        and res["selection_method"] == "abba_direct"
    )
    assert res["observed_at_c_star_tok_s_per_unit"] == pytest.approx(150.0)
    assert res["selected_tok_s_per_unit"] == pytest.approx(150.0)
    assert res["baseline_comparison_mode"] == "candidate_only" and "gain_pct" not in res
    assert res["metrics"]["ttft_ms"] == pytest.approx(320.0)
    assert res["c_star_metrics"]["ttft_ms"] == pytest.approx(320.0)

    pool_16 = {"tp": 8, "dp": 2}
    rec_sw, b_sw = _rec_doc(16, 150.0, pool_16, [12, 16, 20]), tmp_path / "s3_sweep"
    t_sw = _make_abba_trials(
        b_sw,
        pool_config=pool_16,
        physical_device_count=16,
        ttft_ms=800.0,
        tpot_ms=14.0,
        run_prefix="sw",
    )
    t_sw.extend(
        _trial(b_sw, "sweep", rid, c=c, pool=pool_16, pdc=16, tps=tps, ttft=ttft)
        for rid, c, tps, ttft in (
            ("sw_c12_r1", 12, 130.0, 280.0),
            ("sw_c12_r2", 12, 140.0, 300.0),
            ("sw_c20_r1", 20, 170.0, 900.0),
        )
    )
    r_sw = V.evaluate_s3_selection(b_sw, spec, ls, rec_sw, {"trials": t_sw}, man)
    assert r_sw["ok"] is True and r_sw["selection_method"] == "narrow_sweep"
    assert r_sw["selected_concurrency"] == 12 and r_sw["selected_tok_s_per_unit"] == pytest.approx(
        135.0
    )
    assert r_sw["metrics"]["ttft_ms"] == pytest.approx(290.0)
    assert r_sw["c_star_metrics"]["ttft_ms"] == pytest.approx(800.0)
    assert r_sw["selected_physical_device_count"] == 16

    b_co = tmp_path / "s3_co"
    t_co = [_trial(b_co, "B", "co_b1", c=16, pool=pool_16, pdc=16, tps=149.0)]
    for state_doc in ({"working_trunk": None}, ls):
        r_co = V.evaluate_s3_selection(b_co, spec, state_doc, rec_sw, {"trials": t_co}, man)
        assert r_co["ok"] is True and r_co["abba_verified"] is False
        assert r_co["baseline_comparison_mode"] == "candidate_only" and "gain_pct" not in r_co
    b_bad = tmp_path / "s3_bad_seq"
    t_bad = [
        _trial(
            b_bad,
            "A",
            "bad_a1",
            sha=ls["working_trunk"]["commit"],
            c=16,
            pool=pool_16,
            pdc=16,
            tps=100.0,
        ),
        _trial(b_bad, "B", "bad_b1", c=16, pool=pool_16, pdc=16, tps=149.0),
    ]
    with pytest.raises(C.GateError, match="ABBA is abolished"):
        V.evaluate_s3_selection(b_bad, spec, ls, rec_sw, {"trials": t_bad}, man)


@pytest.mark.parametrize(
    "case_kind",
    [
        "missing_tolerance",
        "wrong_arm_sequence",
        "a_arm_without_trunk",
        "wrong_b_commit_sha",
        "path_escape",
        "symlink_raw_dir",
        "duplicate_raw_dir_and_sha",
        "duplicate_benchmark_id",
        "workload_sha_mismatch",
        "four_way_drain_cancelled",
        "post_hoc_created_at",
        "missing_sla_metric",
        "pdc_exceeds_pool_cap",
    ],
)
def test_evaluate_s3_selection_rejects_broken_or_forged_evidence_with_g15(
    tmp_path: Path, case_kind: str
) -> None:
    spec = _base_spec()
    ls: dict[str, Any] = {"working_trunk": {"commit": DEFAULT_BASE_COMMIT, "tok_s_per_unit": 100.0}}
    rec = _rec_doc(16, 150.0, DEFAULT_POOL, [12, 16, 20], created_at="2026-01-01T00:05:00+00:00")
    man, bdir = {"commit_sha": DEFAULT_CAND_COMMIT}, tmp_path / case_kind

    extra: dict[str, Any] = {}
    pdc = 64 if case_kind == "pdc_exceeds_pool_cap" else 32
    if case_kind == "duplicate_benchmark_id":
        extra["benchmark_id"] = "SAME_BENCH_ID"
    elif case_kind == "four_way_drain_cancelled":
        extra.update({"was_cancelled": True, "cancelled_request_count": 1})

    trials = _make_abba_trials(
        bdir, physical_device_count=pdc, run_prefix=case_kind, extra_export_kwargs=extra
    )
    if case_kind == "missing_tolerance":
        spec = _base_spec(tolerance_pct=None)
    elif case_kind == "wrong_arm_sequence":
        sw_tr = _trial(bdir, "sweep", f"{case_kind}_sw", c=12, tps=130.0)
        trials = [sw_tr, trials[0]]
    elif case_kind == "a_arm_without_trunk":
        ls = {"working_trunk": None}
        trials[0]["arm"] = "A"
    elif case_kind == "wrong_b_commit_sha":
        trials[1]["commit_sha"] = DEFAULT_BASE_COMMIT
    elif case_kind == "path_escape":
        trials[0]["client_raw_dir"] = "../outside_raw"
    elif case_kind == "symlink_raw_dir":
        ext = tmp_path / "ext_export"
        write_aiperf_export(ext, tok_s_per_unit=150.0, physical_device_count=32, concurrency=16)
        (bdir / "client_raw" / "sym_trial").symlink_to(ext, target_is_directory=True)
        trials[1]["client_raw_dir"] = "client_raw/sym_trial"
    elif case_kind == "duplicate_raw_dir_and_sha":
        trials[1]["client_raw_dir"], trials[1]["raw_sha256"] = (
            trials[0]["client_raw_dir"],
            trials[0]["raw_sha256"],
        )
    elif case_kind == "workload_sha_mismatch":
        trials[1]["workload_sha256"] = "f" * 64
    elif case_kind == "post_hoc_created_at":
        trials[0]["started_at"] = "2026-01-01T00:01:00+00:00"
    elif case_kind == "missing_sla_metric":
        spec = _base_spec(
            sla_tiers=[
                {"metric": "request_latency_p99", "op": "lte", "threshold": 5000.0, "unit": "ms"}
            ]
        )

    with pytest.raises(C.GateError) as exc_info:
        V.evaluate_s3_selection(bdir, spec, ls, rec, {"trials": trials}, man)
    assert exc_info.value.gate_code == G15, case_kind


# ---------------------------------------------------------------------------
# 7. Unified s3_gate & CLI verify-bundle end-to-end regressions (G13/G14/G15)
# ---------------------------------------------------------------------------


def test_verify_bundle_s3_gate_and_cli_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    case_dir, s3_dir, spec, ls, _ = _setup_full_s3_bundle(
        tmp_path,
        case_id="case_cli_s3",
        extra_verdict_fields={
            "passed": True,
            "abba_verified": False,
            "selection_method": "abba_direct",
            "sweep_triggered": False,
            "selected_concurrency": 16,
            "observed_at_c_star_tok_s_per_unit": 152.0,
            "selected_tok_s_per_unit": 152.0,
            "signed_error_pct": round((152.0 - 150.0) / 150.0 * 100.0, 4),
        },
    )
    res_ok = V.verify_bundle(s3_dir, spec, ls, mode="s3_gate", case_dir=case_dir)
    assert res_ok.passed is True, res_ok.violations
    assert res_ok.commit_c == DEFAULT_CAND_COMMIT and res_ok.metrics[
        "tok_s_per_unit"
    ] == pytest.approx(152.0)

    seal_root = tmp_path / "seal_root"
    SS.atomic_write_json(case_dir / "case_spec.json", spec)
    SS.atomic_write_json(case_dir / "loop_state.json", ls)
    (case_dir / "e2e_ledger.jsonl").write_text("", encoding="utf-8")
    SS.atomic_write_json(case_dir / "shelved_hypotheses.json", {"schema_version": "1", "items": []})
    SS.seal_case(case_dir, seal_root, spec["case_instance_id"])
    monkeypatch.setenv("RSI_REPO_ROOT", str(tmp_path))
    monkeypatch.setenv("RSI_SEAL_ROOT", str(seal_root))

    cmd = ["verify-bundle", "--case", "case_cli_s3", "--mode", "s3_gate", "--dir", str(s3_dir)]
    assert cli.main(cmd) == 0 and json.loads(capsys.readouterr().out)["ok"] is True

    verdict_p = s3_dir / "abba_verdict.json"
    _wjson(
        verdict_p, {**json.loads(verdict_p.read_text(encoding="utf-8")), "signed_error_pct": 0.0}
    )
    rc_bad = cli.main(cmd)
    out_bad = json.loads(capsys.readouterr().out)
    assert rc_bad == 13 and out_bad["ok"] is False and out_bad["gate_code"] == G15


@pytest.mark.parametrize(
    ("case_kind", "expected_gate"),
    [
        ("unmeasured_sweep", G15),
        ("candidate_only_false_gain", G15),
        ("forged_abba_gain_pct", G15),
        ("forbidden_fallback_g13", G13),
        ("accuracy_regression_g14", G14),
    ],
)
def test_verify_bundle_s3_gate_negative_gates(
    tmp_path: Path, case_kind: str, expected_gate: str
) -> None:
    kwargs: dict[str, Any] = {"case_id": f"case_{case_kind}"}
    if case_kind == "unmeasured_sweep":
        kwargs.update({"cand_tps": 105.0, "sweep_specs": []})
    elif case_kind == "candidate_only_false_gain":
        kwargs.update(
            {
                "with_working_trunk": False,
                "cand_tps": 151.0,
                "extra_verdict_fields": {"abba_verified": False, "passed": True},
            }
        )
    elif case_kind == "forged_abba_gain_pct":
        kwargs["extra_verdict_fields"] = {"abba_verified": True, "passed": True, "gain_pct": 99.9}
    elif case_kind == "forbidden_fallback_g13":
        kwargs["log_text"] = "FAST_PATH_HIT=42\nSLOW_FALLBACK_HIT=1\n"

    case_dir, s3_dir, spec, ls, _ = _setup_full_s3_bundle(tmp_path, **kwargs)
    if case_kind == "candidate_only_false_gain":
        assert V.verify_bundle(s3_dir, spec, ls, mode="s3_gate", case_dir=case_dir).passed is True
        av = json.loads((s3_dir / "abba_verdict.json").read_text(encoding="utf-8"))
        _wjson(s3_dir / "abba_verdict.json", {**av, "gain_pct": 12.5})
    elif case_kind == "accuracy_regression_g14":
        lock = json.loads((case_dir / "accuracy_subset_lock.json").read_text(encoding="utf-8"))
        write_jsonl(
            s3_dir / "full_accuracy.jsonl",
            [
                {
                    "question_id": q["question_id"],
                    "response_text": "Final answer: WRONG",
                    "decode_tokens": 8,
                }
                for q in lock["questions"]
            ],
        )

    res = V.verify_bundle(s3_dir, spec, ls, mode="s3_gate", case_dir=case_dir)
    assert res.passed is False and res.gate_code == expected_gate, (case_kind, res.violations)
    if expected_gate == G13:
        assert res.activation_ok is False
    elif expected_gate == G14:
        assert res.accuracy_ok is False


def test_s3_short_window_grace_truncation_and_formal_ratio_normalization(tmp_path: Path) -> None:
    """S3 180s short trial allows grace_period_timeout tail truncation & aligns denominator to formal ratio."""
    bdir = tmp_path / "s3_norm"
    tr = _trial(
        bdir,
        "B",
        "b1_c16_short",
        c=16,
        pool=DEFAULT_POOL,
        pdc=32,
        tps=344748.0 / (180.0 + 30.0) / 32.0,
        duration_s=180.0,
        was_cancelled=True,
        cancelled_request_count=4,
    )
    raw_dir = bdir / tr["client_raw_dir"]
    exp_p = raw_dir / "profile_export_aiperf.json"
    doc = json.loads(exp_p.read_text(encoding="utf-8"))
    doc["total_output_tokens"] = {"unit": "tokens", "avg": 344748.0}
    doc["input_config"]["phases"][0].update(
        {
            "duration": 180.0,
            "grace_period": 30.0,
        }
    )
    _wjson(exp_p, doc)
    log_p = raw_dir / "logs" / "aiperf.log"
    log_p.write_text(
        log_p.read_text(encoding="utf-8")
        + "\nPhaseRunner - INFO - elapsed=210.0s | grace_period_timeout=True\n",
        encoding="utf-8",
    )
    tr["raw_sha256"] = _sha256(exp_p)

    spec = _base_spec(
        tolerance_pct=12.0,
        fws_extra={
            "duration_s": 900.0,
            "workload": {
                "scenario": "synthetic-replay-v1",
                "phases": [
                    {
                        "name": "profiling",
                        "kind": "profiling",
                        "type": "concurrency",
                        "duration": 900.0,
                        "grace_period": 180.0,
                    }
                ],
            },
        },
    )
    ls = {"working_trunk": {"commit": DEFAULT_BASE_COMMIT, "tok_s_per_unit": 39.66}}
    man = {"commit_sha": DEFAULT_CAND_COMMIT}

    # 1) Accurate Sizing (pred=48.6 vs normalized 49.8767 -> +2.63% <= 12%) -> direct adoption, ZERO sweep!
    rec_ok = _rec_doc(16, 48.6, DEFAULT_POOL, [12, 16, 20])
    ev_ok = V.evaluate_s3_selection(bdir, spec, ls, rec_ok, {"trials": [tr]}, man)
    assert ev_ok["ok"] is True
    assert ev_ok["sweep_triggered"] is False
    assert ev_ok["selection_method"] == "abba_direct"
    assert ev_ok["observed_at_c_star_tok_s_per_unit"] == pytest.approx(49.8767, rel=1e-3)

    # 2) Miscalibrated Sizing (pred=70.0 vs normalized 49.8767 -> -28.7% > 12%) -> fallback narrow_sweep preserved!
    rec_miss = _rec_doc(16, 70.0, DEFAULT_POOL, [12, 16, 20])
    ev_miss = V.evaluate_s3_selection(bdir, spec, ls, rec_miss, {"trials": [tr]}, man)
    assert ev_miss["sweep_triggered"] is True
    assert [p["concurrency"] for p in ev_miss["remaining_grid"]] == [12, 20]

    # 3) Consistent cross-point normalization & total_tok_s == tok_s_per_unit * pdc SLA equivalence (#15 item 2)
    bdir_eq = tmp_path / "s3_eq"
    spec_600 = _base_spec(
        tolerance_pct=10.0,
        fws_extra={
            "duration_s": 600.0,
            "workload": {
                "scenario": "synthetic-replay-v1",
                "phases": [
                    {
                        "name": "profiling",
                        "kind": "profiling",
                        "type": "concurrency",
                        "duration": 600.0,
                        "grace_period": 180.0,
                    }
                ],
            },
        },
    )
    t_c16 = _trial(
        bdir_eq,
        "B",
        "b_c16",
        c=16,
        pool=DEFAULT_POOL,
        pdc=32,
        tps=288000.0 / 210.0 / 32.0,
        duration_s=180.0,
    )
    t_c12 = _trial(
        bdir_eq,
        "sweep",
        "sw_c12",
        c=12,
        pool=DEFAULT_POOL,
        pdc=32,
        tps=264000.0 / 203.0 / 32.0,
        duration_s=180.0,
    )
    for item, tot in ((t_c16, 288000.0), (t_c12, 264000.0)):
        ep = bdir_eq / item["client_raw_dir"] / "profile_export_aiperf.json"
        d = json.loads(ep.read_text(encoding="utf-8"))
        d["total_output_tokens"] = {"unit": "tokens", "avg": tot}
        d["input_config"]["phases"][0].update({"duration": 180.0, "grace_period": 30.0})
        _wjson(ep, d)
        item["raw_sha256"] = _sha256(ep)
    rec_eq = _rec_doc(16, 60.0, DEFAULT_POOL, [12, 16])
    ev_eq = V.evaluate_s3_selection(bdir_eq, spec_600, ls, rec_eq, {"trials": [t_c16, t_c12]}, man)
    assert ev_eq["ok"] is True and ev_eq["selected_concurrency"] == 16
    assert ev_eq["selected_tok_s_per_unit"] == pytest.approx(38.4615, rel=1e-3)
    for sla_metric, thr in (("tok_s_per_unit", 41.0), ("total_tok_s", 1312.0)):
        spec_sla = copy.deepcopy(spec_600)
        spec_sla["benchmark"]["sla_tiers"] = [
            {"metric": sla_metric, "op": "gte", "threshold": thr, "unit": "tok/s"}
        ]
        ev_sla = V.evaluate_s3_selection(
            bdir_eq,
            spec_sla,
            ls,
            _rec_doc(16, 38.5, DEFAULT_POOL, [12, 16]),
            {"trials": [t_c16]},
            man,
        )
        assert ev_sla["ok"] is False and ev_sla["sweep_triggered"] is True

    # 4) Reject ANY traffic-semantics mutation (`burst_phase_starts` / `prefill_concurrency`) & warmup-only grace timeout
    ep16 = bdir_eq / t_c16["client_raw_dir"] / "profile_export_aiperf.json"
    for bad_field, bad_val in (("burst_phase_starts", True), ("prefill_concurrency", 8)):
        d_bad = json.loads(ep16.read_text(encoding="utf-8"))
        d_bad["input_config"]["phases"][0][bad_field] = bad_val
        _wjson(ep16, d_bad)
        t_bad = {**t_c16, "raw_sha256": _sha256(ep16)}
        with pytest.raises(C.GateError, match="workload"):
            V.evaluate_s3_selection(bdir_eq, spec_600, ls, rec_eq, {"trials": [t_bad]}, man)

    bdir_wm = tmp_path / "s3_warm_only"
    t_wm = _trial(
        bdir_wm,
        "B",
        "b_wm",
        c=16,
        pool=DEFAULT_POOL,
        pdc=32,
        tps=120.0,
        duration_s=180.0,
        was_cancelled=True,
        cancelled_request_count=4,
    )
    lp_wm = bdir_wm / t_wm["client_raw_dir"] / "logs" / "aiperf.log"
    lp_wm.write_text(
        "2026-12-15 18:20:00.000 - PhaseRunner - NOTICE - Phase agentic.warmup (warmup) started | target: 16 requests\n"
        "2026-12-15 18:21:00.000 - PhaseRunner - INFO - Phase agentic.warmup (warmup) complete | completed=16, cancelled=0, errors=0 | grace_period_timeout=True\n"
        + lp_wm.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    with pytest.raises(C.GateError, match="four-way drain failed"):
        V.evaluate_s3_selection(bdir_wm, spec_600, ls, rec_eq, {"trials": [t_wm]}, man)


def test_resolve_deployment_role_instances_exact_gpu_total() -> None:
    """Role-prefixed `<role>_instances` * `<role>_tp` resolves exact GPU total (e.g., 3xP8+3xD16 = 72 GPUs < 120 ceiling)."""
    nodes = [f"gpu{105 + i}" for i in range(16)]
    spec = {
        "cluster": {"nodes": nodes, "devices_per_node": 8, "max_devices": 128},
        "target": {"max_devices_per_instance": 32},
    }
    pool = {
        "mode": "pd",
        "prefill_instances": 3,
        "prefill_tp": 8,
        "prefill_ep": 8,
        "decode_instances": 3,
        "decode_tp": 16,
        "decode_ep": 16,
    }
    v: list[str] = []
    used, det_nodes = V.resolve_deployment(
        spec, {"pool_config": pool}, allowed_nodes=[n for n in nodes if n != "gpu106"], violations=v
    )
    assert v == []
    assert used == 72
    assert det_nodes == []
