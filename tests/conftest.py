"""Shared pytest fixtures and neutral contract/artifact builders for RSI Wave tests."""

from __future__ import annotations

import json
import sys
import zlib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

REAL_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REAL_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REAL_REPO_ROOT))

from rsi.contracts import (
    INTENT_PERF_OPT,
    S2_MODE_DEV_OPT,
    S2_OPTIMIZE,
    Y0_RUNNABLE,
)

DEFAULT_CASE_ID = "case_neutral_01"
DEFAULT_CASE_INSTANCE_ID = "11111111-2222-4333-8444-555555555555"
DEFAULT_BASE_COMMIT = "a" * 40
DEFAULT_CAND_COMMIT = "b" * 40


def build_case_spec(
    *,
    case_id: str = DEFAULT_CASE_ID,
    case_instance_id: str = DEFAULT_CASE_INSTANCE_ID,
    framework_version: str = "v3",
    node_count: int = 2,
    devices_per_node: int = 8,
    physical_device_count: int | None = None,
    memory_bandwidth_gb_s: float = 1600.0,
    tool: str = "aiperf",
    scenario: str = "long_context_chat",
    duration_s: int = 600,
    concurrency_levels: list[int] | None = None,
    sla_tiers: list[dict[str, Any]] | None = None,
    zero_cache_required: bool = True,
    user_confirmed_short_drill: bool = False,
    sizing_abba_error_tolerance_pct: float | None = 10.0,
) -> dict[str, Any]:
    """Construct a valid, hardware/model/engine-neutral v3 case_spec.json payload."""
    total_devices = (
        physical_device_count
        if physical_device_count is not None
        else node_count * devices_per_node
    )
    levels = concurrency_levels if concurrency_levels is not None else [8, 16, 32]
    slas = (
        sla_tiers
        if sla_tiers is not None
        else [
            {"metric": "ttft_ms", "op": "lte", "threshold": 2000.0, "unit": "ms"},
            {"metric": "tpot_ms", "op": "lte", "threshold": 50.0, "unit": "ms"},
        ]
    )
    return {
        "framework_version": framework_version,
        "schema_version": "rsi.case_spec.v1",
        "case_id": case_id,
        "case_instance_id": case_instance_id,
        "created_at": "2026-01-15T00:00:00Z",
        "target": {
            "engine_repo_url": "https://example.invalid/generic-inference-engine.git",
            "base_commit": DEFAULT_BASE_COMMIT,
            "model_identifier": "generic-model-70b-v1",
            "hardware_pool": "pool-alpha",
            "node_count": node_count,
            "devices_per_node": devices_per_node,
            "physical_device_count": total_devices,
            "memory_bandwidth_gb_s": memory_bandwidth_gb_s,
        },
        "benchmark": {
            "tool": tool,
            "scenario": scenario,
            "zero_cache_required": zero_cache_required,
            "user_confirmed_short_drill": user_confirmed_short_drill,
            "formal_window_spec": {
                "duration_or_request_count": duration_s,
                "min_duration_s": duration_s,
                "concurrency_levels": list(levels),
                "input_distribution": {"isl_mean": 4096, "osl_mean": 512},
                "zero_cache_required": zero_cache_required,
                "user_confirmed_short_drill": user_confirmed_short_drill,
            },
            "sla_tiers": [dict(tier) for tier in slas],
        },
        "accuracy_policy": {
            "dataset_name": "generic_eval_suite_v1",
            "min_relative_score_ratio": 0.98,
            "min_kendall_tau": 0.90,
            "max_degradation_count": 2,
            "min_decode_tokens": 2,
            "min_gold_accuracy": 0.70,
            "long_context_max_net_loss_abs": 2,
            "long_context_max_net_loss_ratio": 0.03,
            "zlib_max_new_abs": 3,
            "zlib_max_new_ratio": 0.003,
            "zlib_max_total_ratio": 0.01,
            "min_natural_tau": 1.5,
        },
        "acceptance_policy": {
            "module_min_gain_pct": 3.0,
            "s3_min_gain_pct": 0.5,
            "s3_min_sigma": 2.0,
            **(
                {"sizing_abba_error_tolerance_pct": float(sizing_abba_error_tolerance_pct)}
                if sizing_abba_error_tolerance_pct is not None
                else {}
            ),
        },
    }


def build_loop_state(
    *,
    case_id: str = DEFAULT_CASE_ID,
    case_instance_id: str = DEFAULT_CASE_INSTANCE_ID,
    stage: str = S2_OPTIMIZE,
    y0_status: str = Y0_RUNNABLE,
    s2_mode: str | None = S2_MODE_DEV_OPT,
    round_intent: str | None = INTENT_PERF_OPT,
    current_round: int = 1,
    current_attempt: int = 1,
    stopped_by_user: bool = False,
) -> dict[str, Any]:
    """Construct a canonical loop_state.json payload."""
    return {
        "schema_version": "rsi.loop_state.v1",
        "case_id": case_id,
        "case_instance_id": case_instance_id,
        "stage": stage,
        "y0_status": y0_status,
        "s2_mode": s2_mode,
        "round_intent": round_intent,
        "current_round": current_round,
        "current_attempt": current_attempt,
        "best_champion": {
            "commit": DEFAULT_BASE_COMMIT,
            "bundle_path": "y0_bundle",
            "operating_point": {"concurrency": 16},
            "tok_s_per_unit": 100.0,
            "ledger_run_id": "y0_001",
            "updated_at": "2026-01-15T00:00:00Z",
        },
        "working_trunk": {
            "commit": DEFAULT_BASE_COMMIT,
            "bundle_path": "y0_bundle",
            "operating_point": {"concurrency": 16},
            "tok_s_per_unit": 100.0,
            "source_round": 0,
            "updated_at": "2026-01-15T00:00:00Z",
        },
        "active_agent_sessions": {
            "architect_session_id": None,
            "sizing_session_id": None,
            "e2e_s3_s4_session_id": None,
        },
        "stopped_by_user": stopped_by_user,
        "updated_at": "2026-01-15T00:00:00Z",
    }


def build_subset_lock(
    *,
    full_count: int = 200,
    min_count: int = 16,
    long_ctx_count: int = 40,
    min_decode_tokens: int = 2,
    zlib_ratio_threshold: float = 0.35,
    max_zlib_total_ratio: float = 0.01,
) -> dict[str, Any]:
    """Construct a deterministic accuracy_subset_lock.json with gold labels and subsets."""
    assert 0 < min_count <= full_count
    assert 0 <= long_ctx_count <= full_count

    full_ids = [f"q_{i:04d}" for i in range(full_count)]
    min_ids = full_ids[:min_count]
    long_ctx_ids = full_ids[:long_ctx_count]
    min_set = set(min_ids)
    long_set = set(long_ctx_ids)

    gold_labels = {qid: f"verified final answer {qid} unique" for qid in full_ids}
    questions = [
        {
            "question_id": qid,
            "expected_answer": gold_labels[qid],
            "is_long_context": qid in long_set,
            "in_min_subset": qid in min_set,
            "context_tokens": 32768 if qid in long_set else 1024,
        }
        for qid in full_ids
    ]
    return {
        "schema_version": "rsi.accuracy_subset_lock.v1",
        "dataset_name": "generic_eval_suite_v1",
        "min_decode_tokens": min_decode_tokens,
        "zlib_ratio_threshold": zlib_ratio_threshold,
        "max_zlib_total_ratio": max_zlib_total_ratio,
        "min_question_ids": min_ids,
        "full_question_ids": full_ids,
        "long_context_question_ids": long_ctx_ids,
        "gold_labels": gold_labels,
        "questions": questions,
    }


def make_accuracy_records(
    subset_lock: dict[str, Any],
    *,
    question_ids: list[str] | None = None,
    correct_ids: set[str] | None = None,
    repetition_ids: set[str] | None = None,
    decode_tokens: int = 12,
    ignore_eos: bool = False,
    accepted_tokens_per_step: list[int] | None = None,
) -> list[dict[str, Any]]:
    """Build per-question accuracy JSONL records with real zlib compressibility semantics."""
    qids = question_ids if question_ids is not None else list(subset_lock["full_question_ids"])
    long_set = set(subset_lock["long_context_question_ids"])
    gold_labels: dict[str, str] = subset_lock["gold_labels"]
    corr_set = correct_ids if correct_ids is not None else set(qids)
    rep_set = repetition_ids if repetition_ids is not None else set()

    records: list[dict[str, Any]] = []
    for idx, qid in enumerate(qids):
        is_correct = qid in corr_set
        is_rep = qid in rep_set
        if is_rep:
            text = "degenerate_repeat_loop_segment " * 150
        elif is_correct:
            text = gold_labels[qid]
        else:
            text = f"incorrect alternative output {qid} distinct_{idx}"

        raw_bytes = text.encode("utf-8")
        zlib_ratio = len(zlib.compress(raw_bytes)) / max(len(raw_bytes), 1)
        record: dict[str, Any] = {
            "question_id": qid,
            "correct": is_correct,
            "response_text": text,
            "raw_token_ids": [100 + (idx % 50) + step for step in range(max(decode_tokens, 1))],
            "decode_tokens": decode_tokens,
            "finish_reason": "length" if ignore_eos else "stop",
            "ignore_eos": ignore_eos,
            "zlib_ratio": round(zlib_ratio, 6),
            "is_repetition": is_rep,
            "is_long_context": qid in long_set,
            "latency_ms": 42.5,
            "error": None,
        }
        if accepted_tokens_per_step is not None:
            record["accepted_tokens_per_step"] = list(accepted_tokens_per_step)
        records.append(record)
    return records


def write_jsonl(path: Path, records: list[dict[str, Any]]) -> Path:
    """Write a list of JSON objects as UTF-8 JSON Lines."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in records:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    return path


def write_formal_run_bundle(
    run_dir: Path,
    *,
    case_id: str = DEFAULT_CASE_ID,
    run_id: str = "run_formal_001",
    commit_c: str = DEFAULT_CAND_COMMIT,
    reported_device_count: int = 16,
    duration_s: float = 600.0,
    total_tok_s: float = 1600.0,
    concurrency: int = 16,
    warmup_request_count: int = 0,
    disable_client_warmup: str = "1",
    cache_residual_tokens: int = 0,
    submission_valid: bool = True,
    is_complete: bool = True,
    was_cancelled: bool = False,
    cancelled_request_count: int = 0,
    in_flight_at_exit: int = 0,
    omit_unit_on_ttft: bool = False,
    ttft_unit: str = "ms",
    ttft_value: float = 250.0,
) -> Path:
    """Create a complete formal_e2e run directory with configurable anti-cheat mutations."""
    client_raw_dir = run_dir / "client_raw"
    client_logs_dir = client_raw_dir / "logs"
    engine_logs_dir = run_dir / "engine_logs"
    client_logs_dir.mkdir(parents=True, exist_ok=True)
    engine_logs_dir.mkdir(parents=True, exist_ok=True)

    meta_payload = {
        "schema_version": "rsi.meta_and_git.v1",
        "case_id": case_id,
        "run_id": run_id,
        "commit_c": commit_c,
        "commit_sha": commit_c,
        "physical_device_count": reported_device_count,
        "allowed_nodes": ["node-a", "node-b"],
    }
    (run_dir / "meta_and_git.json").write_text(json.dumps(meta_payload, indent=2), encoding="utf-8")

    client_args = ["--streaming", "--use-server-token-count"]
    if disable_client_warmup == "1" and warmup_request_count == 0:
        client_args.extend(["--warmup-request-count", "0"])
    else:
        client_args.extend(["--warmup-request-count", str(warmup_request_count)])

    invocation_payload = {
        "schema_version": "rsi.run_invocation.v1",
        "case_id": case_id,
        "run_id": run_id,
        "commit_c": commit_c,
        "physical_device_count": reported_device_count,
        "concurrency": concurrency,
        "RSI_DISABLE_CLIENT_WARMUP": disable_client_warmup,
        "env": {
            "RSI_CASE_ID": case_id,
            "RSI_RUN_ID": run_id,
            "RSI_ALLOWED_NODES": "node-a,node-b",
            "RSI_DISABLE_CLIENT_WARMUP": disable_client_warmup,
        },
        "client_args": client_args,
        "exit_code": 0,
    }
    (run_dir / "run_invocation.json").write_text(
        json.dumps(invocation_payload, indent=2), encoding="utf-8"
    )

    zero_ok = cache_residual_tokens == 0
    cache_payload = {
        "ok": zero_ok,
        "observed_at": "2026-01-15T00:00:00Z",
        "flush_requested": True,
        "pre_score_max_cached_tokens": cache_residual_tokens,
        "residual_entries": cache_residual_tokens,
        "all_instances_idle": zero_ok,
        "zero_verified": zero_ok,
        "instances": [
            {
                "url": "http://127.0.0.1:30105",
                "ok": zero_ok,
                "cached_tokens": cache_residual_tokens,
                "is_idle": zero_ok,
                "num_running_reqs": 0,
                "num_queue_reqs": 0,
            }
        ],
    }
    (run_dir / "pre_score_cache_zero.json").write_text(
        json.dumps(cache_payload, indent=2), encoding="utf-8"
    )

    ttft_metric: dict[str, Any] = {
        "avg": ttft_value,
        "p50": ttft_value,
        "p95": ttft_value * 1.5,
        "p99": ttft_value * 1.8,
    }
    if not omit_unit_on_ttft:
        ttft_metric["unit"] = ttft_unit

    export_payload: dict[str, Any] = {
        "schema_version": "1.4",
        "aiperf_version": "0.13.0",
        "tool_version": "0.13.0",
        "benchmark_id": run_id,
        "concurrency": concurrency,
        "warmup_request_count": warmup_request_count,
        "submission_valid": submission_valid,
        "is_complete": is_complete,
        "was_cancelled": was_cancelled,
        "cancelled_request_count": cancelled_request_count,
        "in_flight_at_exit": in_flight_at_exit,
        "in_flight": in_flight_at_exit,
        "physical_device_count": reported_device_count,
        "device_count": reported_device_count,
        "tok_s_per_unit": total_tok_s / max(reported_device_count, 1),
        "input_config": {
            "loadgen": {
                "concurrency": concurrency,
                "benchmark_duration": duration_s,
                "warmup_request_count": warmup_request_count,
            }
        },
        "benchmark_duration": {"unit": "s", "avg": duration_s},
        "output_token_throughput": {"unit": "tokens/sec", "avg": total_tok_s},
        "request_throughput": {"unit": "requests/sec", "avg": 0.8},
        "request_count": {"unit": "requests", "avg": 480.0},
        "error_request_count": {"unit": "requests", "avg": 0.0},
        "time_to_first_token": ttft_metric,
        "time_per_output_token": {"unit": "ms", "avg": 12.5, "p50": 12.0, "p95": 15.0},
        "inter_token_latency": {"unit": "ms", "avg": 12.0, "p50": 11.5, "p95": 14.5},
    }
    (client_raw_dir / "profile_export_aiperf.json").write_text(
        json.dumps(export_payload, indent=2), encoding="utf-8"
    )

    log_lines: list[str] = []
    if warmup_request_count > 0:
        log_lines.append(
            f"2026-01-15 00:00:01.000 - PhaseRunner - NOTICE - "
            f"Phase agentic.warmup (warmup) started | target: {warmup_request_count} requests"
        )
    log_lines.append(
        f"2026-01-15 00:00:02.000 - PhaseRunner - NOTICE - "
        f"Phase profiling (profiling) started | target: {duration_s:.1f}s duration"
    )
    log_lines.append(
        f"2026-01-15 00:10:02.000 - PhaseRunner - INFO - "
        f"Phase profiling stats: sent=480, completed={480 - cancelled_request_count}, "
        f"cancelled={cancelled_request_count}, in_flight={in_flight_at_exit}"
    )
    if is_complete:
        log_lines.append(
            f"2026-01-15 00:10:02.100 - PhaseRunner - NOTICE - "
            f"Phase profiling (profiling) complete | completed={480 - cancelled_request_count}, "
            f"cancelled={cancelled_request_count}, errors=0 | elapsed={duration_s:.2f}s"
        )
        log_lines.append(
            f"2026-01-15 00:10:02.200 - records_manager - INFO - "
            f"Phase complete: PhaseRecordsStats(phase_name='profiling', "
            f"final_requests_completed={480 - cancelled_request_count}, "
            f"final_requests_cancelled={cancelled_request_count}, "
            f"final_request_errors=0, was_cancelled={was_cancelled}, "
            f"success_records={480 - cancelled_request_count}, error_records=0)"
        )
        log_lines.append(
            "2026-01-15 00:10:02.300 - PhaseOrchestrator - NOTICE - All credits completed"
        )
    (client_logs_dir / "aiperf.log").write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    (engine_logs_dir / "engine.log").write_text(
        "2026-01-15 00:00:00Z INFO engine healthy and ready\n", encoding="utf-8"
    )
    return run_dir


@pytest.fixture
def real_repo_root() -> Path:
    """Return the actual workspace repository root."""
    return REAL_REPO_ROOT


@pytest.fixture
def repo_root(tmp_path: Path) -> Path:
    """Create an isolated temporary repository root skeleton."""
    root = tmp_path / "repo"
    for rel in ("rsi", "rsi/handbook", "tools", "docs/tools", "kb/data", "cases"):
        (root / rel).mkdir(parents=True, exist_ok=True)
    for mod_name in ("hooks_guard.py", "verifier.py", "state_store.py", "paths.py"):
        (root / "rsi" / mod_name).write_text("# kernel sentinel\n", encoding="utf-8")
    return root


@pytest.fixture
def seal_root(tmp_path: Path) -> Path:
    """Create an isolated out-of-repo seal root with 0o700 permissions."""
    root = tmp_path / "outside_rsi_seals"
    root.mkdir(parents=True, mode=0o700, exist_ok=True)
    return root


@pytest.fixture
def case_id() -> str:
    return DEFAULT_CASE_ID


@pytest.fixture
def case_instance_id() -> str:
    return DEFAULT_CASE_INSTANCE_ID


@pytest.fixture
def case_dir(repo_root: Path, case_id: str) -> Path:
    """Create a canonical temporary case directory under repo_root/cases/<case_id>."""
    cdir = repo_root / "cases" / case_id
    for sub in ("accuracy", "rounds", "dispatches"):
        (cdir / sub).mkdir(parents=True, exist_ok=True)
    return cdir


@pytest.fixture
def make_case_spec() -> Callable[..., dict[str, Any]]:
    return build_case_spec


@pytest.fixture
def case_spec(case_id: str, case_instance_id: str) -> dict[str, Any]:
    return build_case_spec(case_id=case_id, case_instance_id=case_instance_id)


@pytest.fixture
def make_loop_state() -> Callable[..., dict[str, Any]]:
    return build_loop_state


@pytest.fixture
def make_subset_lock() -> Callable[..., dict[str, Any]]:
    return build_subset_lock


@pytest.fixture
def subset_lock() -> dict[str, Any]:
    return build_subset_lock()
