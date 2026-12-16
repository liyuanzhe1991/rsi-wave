"""Programmable in-memory / tmp_path cluster & 7-role agent harness for RSI L3/L4 tests.

Strictly local, zero-network, zero-SSH, zero-hardcoded real hardware/model/engine/hostname,
running full multi-round S0->S1->S2->S3->S4 simulations in milliseconds.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from rsi import state_store
from rsi.contracts import (
    ALL_ENV_VARS,
    COUNTER_EVIDENCE_ROLES,
    ENV_ALLOWED_NODES,
    ENV_CASE_ID,
    ENV_CLIENT_RAW_DIR,
    ENV_DISABLE_CLIENT_WARMUP,
    ENV_ENGINE_LOG_DIR,
    ENV_ROLE,
    ENV_RUN_ID,
    ENV_TASK_ID,
    ENV_TIER,
    ENV_WORKTREE,
    G07_ARCH_NOTE_ISOLATION,
    G12_POSTRUN_DEVICE_NOT_IDLE,
    G13_ACTIVATION_PROOF_UNMET,
    G16_AUDITOR_REJECTED,
    INTENT_BRINGUP,
    INTENT_PERF_OPT,
    NO_CLUSTER_ROLES,
    ROLE_ARCHITECT,
    ROLE_AUDITOR,
    ROLE_E2E,
    ROLE_IO_SCRIBE,
    ROLE_PROFILER,
    ROLE_SIZING,
    ROLE_WORKER,
    S1_PREPARE,
    S2_MODE_DEV_OPT,
    S2_OPTIMIZE,
    S3_INTEGRATE,
    TIER_MEDIUM,
    Y0_NOT_RUNNABLE,
    Y0_RUNNABLE,
    ZERO_MEMORY_ROLES,
    CleanupReceipt,
    GateError,
    SessionResult,
)


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def sha1_tag(seed: str) -> str:
    """Return a deterministic 40-hex commit-like SHA for synthetic runs."""
    return hashlib.sha1(seed.encode("utf-8")).hexdigest()


def write_json(path: Path, payload: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()
    ]


def init_local_git_repo(repo_dir: Path, *, initial_file: str = "engine_core.py") -> str:
    """Create a tiny local git repository and return its 40-hex HEAD commit SHA."""
    repo_dir.mkdir(parents=True, exist_ok=True)
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "rsi-test",
        "GIT_AUTHOR_EMAIL": "rsi-test@example.invalid",
        "GIT_COMMITTER_NAME": "rsi-test",
        "GIT_COMMITTER_EMAIL": "rsi-test@example.invalid",
    }
    subprocess.run(["git", "init", "-q"], cwd=repo_dir, env=env, check=True)
    (repo_dir / initial_file).write_text(
        '"""Synthetic neutral engine core."""\nVERSION = "0.1.0"\n',
        encoding="utf-8",
    )
    subprocess.run(["git", "add", initial_file], cwd=repo_dir, env=env, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init base"], cwd=repo_dir, env=env, check=True)
    out = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_dir, env=env, text=True)
    return out.strip()


def commit_local_git_patch(
    repo_dir: Path,
    rel_file: str,
    content: str,
    message: str,
) -> str:
    """Commit a deterministic file edit in a local git repo/worktree and return 40-hex SHA."""
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "rsi-test",
        "GIT_AUTHOR_EMAIL": "rsi-test@example.invalid",
        "GIT_COMMITTER_NAME": "rsi-test",
        "GIT_COMMITTER_EMAIL": "rsi-test@example.invalid",
    }
    target = repo_dir / rel_file
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    subprocess.run(["git", "add", rel_file], cwd=repo_dir, env=env, check=True)
    subprocess.run(["git", "commit", "-q", "-m", message], cwd=repo_dir, env=env, check=True)
    out = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_dir, env=env, text=True)
    return out.strip()


def make_case_spec(
    case_id: str,
    *,
    case_instance_id: str | None = None,
    engine_repo_url: str = "file:///local/generic-engine",
    base_commit: str | None = None,
    model_identifier: str = "generic-model-v1",
    hardware_pool: str = "pool-synthetic",
    node_count: int = 4,
    devices_per_node: int = 8,
    allowed_nodes: Sequence[str] | None = None,
    memory_bandwidth_gb_s: float = 1000.0,
    duration_s: int = 600,
    concurrency_levels: list[int] | None = None,
    sla_tiers: list[dict[str, Any]] | None = None,
    zero_cache_required: bool = True,
    user_confirmed_short_drill: bool = False,
    min_objective_score: float = 0.70,
) -> dict[str, Any]:
    """Construct a complete, zero-hardcoding v3 `case_spec.json`."""
    phys_devices = node_count * devices_per_node
    resolved_nodes = (
        [str(n) for n in allowed_nodes]
        if allowed_nodes is not None
        else [f"node-{i + 1:02d}" for i in range(node_count)]
    )
    return {
        "schema_version": "rsi.case_spec.v1",
        "framework_version": "v3",
        "case_id": case_id,
        "case_instance_id": case_instance_id or str(uuid.uuid4()),
        "created_at": utc_now_iso(),
        "target": {
            "engine_repo_url": engine_repo_url,
            "base_commit": base_commit or sha1_tag(f"base:{case_id}"),
            "model_identifier": model_identifier,
            "hardware_pool": hardware_pool,
            "node_count": node_count,
            "devices_per_node": devices_per_node,
            "physical_device_count": phys_devices,
            "memory_bandwidth_gb_s": memory_bandwidth_gb_s,
            "allowed_nodes": resolved_nodes,
        },
        "benchmark": {
            "tool": "aiperf",
            "scenario": "synthetic-replay-v1",
            "zero_cache_required": zero_cache_required,
            "user_confirmed_short_drill": user_confirmed_short_drill,
            "formal_window_spec": {
                "duration_or_request_count": duration_s,
                "min_duration_s": duration_s,
                "concurrency_levels": list(concurrency_levels or [8, 16, 24]),
                "input_distribution": {"mean_isl": 2048, "mean_osl": 512},
            },
            "sla_tiers": list(
                sla_tiers
                or [
                    {"metric": "ttft_ms", "op": "lte", "threshold": 2000.0, "unit": "ms"},
                    {"metric": "itl_ms", "op": "lte", "threshold": 50.0, "unit": "ms"},
                    {"metric": "error_rate", "op": "lte", "threshold": 0.01, "unit": "ratio"},
                ]
            ),
        },
        "accuracy_policy": {
            "dataset_name": "synthetic_eval_v1",
            "min_relative_score_ratio": 0.98,
            "min_objective_score": min_objective_score,
            "min_gold_accuracy": min_objective_score,
            "min_kendall_tau": 0.85,
            "max_degradation_count": 2,
            "min_decode_tokens": 2,
            "max_zlib_total_ratio": 0.01,
        },
        "acceptance_policy": {
            "module_min_gain_pct": 0.0,
            "s3_min_gain_pct": 0.0,
            "s3_min_sigma": 2.0,
        },
    }


def make_accuracy_subset_lock(
    *,
    num_questions: int = 20,
    min_subset_size: int = 10,
    num_long_context: int = 6,
    min_decode_tokens: int = 2,
    min_objective_score: float = 0.70,
    max_zlib_total_ratio: float = 0.01,
) -> dict[str, Any]:
    """Build a canonical `accuracy_subset_lock.json` containing gold labels & verifier subsets."""
    questions: list[dict[str, Any]] = []
    gold_labels: dict[str, str] = {}
    full_subset_ids: list[str] = []
    long_context_ids: list[str] = []
    for idx in range(num_questions):
        qid = f"q_{idx:03d}"
        ans = f"ANSWER_{idx:03d}"
        is_long = idx < num_long_context
        full_subset_ids.append(qid)
        gold_labels[qid] = ans
        if is_long:
            long_context_ids.append(qid)
        questions.append(
            {
                "question_id": qid,
                "expected_answer": ans,
                "gold_label": ans,
                "is_long_context": is_long,
                "context_tokens": 32768 if is_long else 1024,
            }
        )
    min_subset_ids = full_subset_ids[: min(min_subset_size, num_questions)]
    return {
        "schema_version": "rsi.accuracy_subset_lock.v1",
        "dataset_name": "synthetic_eval_v1",
        "total_questions": num_questions,
        "long_context_count": num_long_context,
        "min_decode_tokens": min_decode_tokens,
        "min_objective_score": min_objective_score,
        "min_gold_accuracy": min_objective_score,
        "max_zlib_total_ratio": max_zlib_total_ratio,
        "full_subset_ids": full_subset_ids,
        "min_subset_ids": min_subset_ids,
        "long_context_ids": long_context_ids,
        "gold_labels": gold_labels,
        "questions": questions,
    }


def write_accuracy_jsonl(
    target: Path,
    subset_lock: dict[str, Any],
    *,
    correct_ratio: float = 0.90,
    long_ctx_wrong: int = 0,
    repetition_count: int = 0,
    decode_tokens: int = 16,
    ignore_eos: bool = False,
    natural_tau: float | None = 2.6,
    sample_limit: int | None = None,
    subset_ids: Sequence[str] | None = None,
) -> Path:
    """Write a canonical `accuracy_min.jsonl` / `full_accuracy.jsonl` / `frozen_base.jsonl`."""
    target.parent.mkdir(parents=True, exist_ok=True)
    questions = list(subset_lock["questions"])
    if subset_ids is not None:
        id_order = {str(qid): idx for idx, qid in enumerate(subset_ids)}
        questions = [q for q in questions if str(q["question_id"]) in id_order]
        questions.sort(key=lambda q: id_order[str(q["question_id"])])
    elif sample_limit is not None:
        questions = questions[:sample_limit]
    total = len(questions)
    target_correct = round(total * correct_ratio)

    # Decide correctness deterministically: first mark long_ctx_wrong on long questions
    wrong_indices: set[int] = set()
    long_indices = [i for i, q in enumerate(questions) if q.get("is_long_context")]
    for i in long_indices[:long_ctx_wrong]:
        wrong_indices.add(i)
    needed_wrong = max(0, total - target_correct)
    for i in range(total - 1, -1, -1):
        if len(wrong_indices) >= needed_wrong:
            break
        wrong_indices.add(i)

    lines: list[str] = []
    for i, q in enumerate(questions):
        is_correct = i not in wrong_indices
        is_rep = i < repetition_count
        expected = q["expected_answer"]
        response = (
            ("repeat " * 64)
            if is_rep
            else (f"Reasoning step completed. Final answer: {expected}" if is_correct else "WRONG")
        )
        row: dict[str, Any] = {
            "question_id": q["question_id"],
            "correct": is_correct,
            "expected_answer": expected,
            "predicted_answer": expected if is_correct else "WRONG",
            "response_text": response,
            "raw_token_ids": list(range(100, 100 + max(1, decode_tokens))),
            "decode_tokens": decode_tokens,
            "finish_reason": "stop" if not ignore_eos else "length",
            "ignore_eos": ignore_eos,
            "is_long_context": bool(q.get("is_long_context", False)),
            "zlib_ratio": 0.12 if is_rep else 0.78,
            "is_repetition": is_rep,
            "accepted_tokens_per_step": natural_tau
            if (natural_tau is not None and not ignore_eos)
            else None,
            "latency_ms": 120.0,
            "error": None,
        }
        lines.append(json.dumps(row))
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return target


def write_pre_score_cache_zero(
    target: Path,
    *,
    cached_tokens: int = 0,
    all_idle: bool = True,
    ok: bool = True,
) -> Path:
    """Synthesize a real-schema `pre_score_cache_zero.json` matching sample_run_01."""
    zero_verified = ok and all_idle and cached_tokens == 0
    payload = {
        "ok": ok,
        "observed_at": utc_now_iso(),
        "elapsed_wait_s": 0.05,
        "flush_requested": True,
        "flush_results": [
            {
                "url": "http://127.0.0.1:30105",
                "flushed_at": utc_now_iso(),
                "http_status": 200,
                "body": "Cache flushed.",
                "ok": ok,
            }
        ],
        "pre_score_max_cached_tokens": cached_tokens,
        "all_instances_idle": all_idle,
        "zero_verified": zero_verified,
        "instances": [
            {
                "url": "http://127.0.0.1:30105",
                "observed_at": utc_now_iso(),
                "ok": ok,
                "cached_tokens": cached_tokens,
                "cached_tokens_sum": cached_tokens,
                "cached_tokens_max_series": cached_tokens,
                "num_running_reqs": 0 if all_idle else 2,
                "num_queue_reqs": 0,
                "is_idle": all_idle,
                "errors": [] if ok else ["flush_failed"],
            }
        ],
        "poll_count": 1,
    }
    return write_json(target, payload)


def write_aiperf_export(
    client_raw_dir: Path,
    *,
    total_tok_s: float | None = None,
    tok_s_per_unit: float | None = None,
    physical_device_count: int = 32,
    concurrency: int = 16,
    duration_s: float = 600.0,
    ttft_ms: float = 350.0,
    tpot_ms: float = 11.5,
    itl_ms: float = 11.5,
    error_rate: float = 0.0,
    warmup_request_count: int = 0,
    submission_valid: bool = True,
    is_complete: bool = True,
    was_cancelled: bool = False,
    cancelled_request_count: int = 0,
    in_flight_at_exit: int = 0,
    completed_requests: int = 64,
    latency_unit: Literal["ms", "s", "us"] = "ms",
    duration_unit: Literal["sec", "s", "ms"] = "sec",
    envelope: Literal["flat_summary", "nested_metrics"] = "flat_summary",
    omit_unit_for: str | None = None,
    client_bottleneck_suspected: bool = False,
) -> Path:
    """Synthesize a canonical `aiperf` 0.13.0 export + `logs/aiperf.log` under `client_raw_dir`."""
    client_raw_dir.mkdir(parents=True, exist_ok=True)
    if total_tok_s is None:
        if tok_s_per_unit is not None:
            total_tok_s = float(tok_s_per_unit) * float(physical_device_count)
        else:
            total_tok_s = 100.0 * float(physical_device_count)

    lat_scale = {"ms": 1.0, "s": 1e-3, "us": 1e3}[latency_unit]
    dur_scale = {"sec": 1.0, "s": 1.0, "ms": 1e3}[duration_unit]

    def _metric(val: float, unit: str, name: str) -> dict[str, Any]:
        d: dict[str, Any] = {"avg": val, "p50": val, "p95": val * 1.15, "p99": val * 1.25}
        if omit_unit_for != name:
            d["unit"] = unit
        return d

    error_count = round(completed_requests * error_rate) if error_rate > 0 else 0
    error_summary = (
        [{"error": "HTTP 500 synthetic fault", "count": max(1, error_count)}]
        if error_rate > 0
        else []
    )
    cli_warmup_flag = f"--warmup-request-count {warmup_request_count}"
    cli_override_flag = "" if submission_valid else "--unsafe-override"
    cli_cmd = (
        f"aiperf profile --scenario 'synthetic-replay-v1' --benchmark-duration {int(duration_s)} "
        f"--concurrency {concurrency} {cli_warmup_flag} {cli_override_flag} "
        "--streaming --use-server-token-count --artifact-dir '/out/client_raw'"
    ).strip()

    gpus = {
        f"gpu_{i}": {
            "gpu_index": i,
            "gpu_name": "generic-accel",
            "hostname": f"node-{(i // 8) + 1:02d}",
            "metrics": {},
        }
        for i in range(physical_device_count)
    }

    metrics_block: dict[str, Any] = {
        "request_throughput": _metric(
            completed_requests / max(duration_s, 1.0), "requests/sec", "request_throughput"
        ),
        "request_count": {"unit": "requests", "avg": float(completed_requests)},
        "completed_request_count": {"unit": "requests", "avg": float(completed_requests)},
        "time_to_first_token": _metric(ttft_ms * lat_scale, latency_unit, "time_to_first_token"),
        "inter_token_latency": _metric(itl_ms * lat_scale, latency_unit, "inter_token_latency"),
        "time_per_output_token": _metric(
            tpot_ms * lat_scale, latency_unit, "time_per_output_token"
        ),
        "output_token_throughput": _metric(total_tok_s, "tokens/sec", "output_token_throughput"),
        "benchmark_duration": {
            **({} if omit_unit_for == "benchmark_duration" else {"unit": duration_unit}),
            "avg": duration_s * dur_scale,
        },
        "request_error_rate": {"unit": "%", "avg": error_rate * 100.0},
    }

    base_envelope: dict[str, Any] = {
        "schema_version": "1.4",
        "aiperf_version": "0.13.0",
        "benchmark_id": sha1_tag(f"bench:{total_tok_s}:{concurrency}:{duration_s}")[:12],
        "was_cancelled": was_cancelled,
        "is_complete": is_complete,
        "cancelled_request_count": cancelled_request_count,
        "in_flight_at_exit": in_flight_at_exit,
        "warmup_request_count": warmup_request_count,
        "client_bottleneck_suspected": client_bottleneck_suspected,
        "error_summary": error_summary,
        "telemetry_data": {
            "summary": {"endpoints_configured": ["http://localhost:9400/metrics"]},
            "endpoints": {"localhost:9400": {"gpus": gpus}},
        },
        "input_config": {
            "phases": [
                {
                    "name": "profiling",
                    "kind": "profiling",
                    "type": "concurrency",
                    "duration": duration_s,
                    "concurrency": concurrency,
                }
            ],
            "unsafe_override": not submission_valid,
            "scenario": "synthetic-replay-v1",
            "warmup_request_count": warmup_request_count,
        },
        "run_info": {
            "benchmark_id": sha1_tag(f"run:{concurrency}:{duration_s}")[:12],
            "cli_command": cli_cmd,
        },
        "metadata": {
            "scenario": "synthetic-replay-v1",
            "submission_valid": submission_valid,
            "submission_invalid_reasons": [] if submission_valid else ["unsafe_override"],
            "physical_device_count": physical_device_count,
        },
    }

    if warmup_request_count > 0:
        base_envelope["warmup_metrics"] = {
            "request_count": {"unit": "requests", "avg": float(warmup_request_count)},
            "completed_request_count": {"unit": "requests", "avg": float(warmup_request_count)},
        }

    if envelope == "flat_summary":
        payload = {**base_envelope, **metrics_block}
    else:
        payload = {**base_envelope, "metrics": metrics_block}

    export_path = write_json(client_raw_dir / "profile_export_aiperf.json", payload)

    # Matching PhaseRunner log lines (same structure as sample_run_01/client_raw/logs/aiperf.log)
    logs_dir = client_raw_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    sent_total = completed_requests + cancelled_request_count + in_flight_at_exit + error_count
    log_lines = [
        f"2026-12-15 18:24:27.877 - PhaseRunner - NOTICE - Phase profiling (profiling) started | target: {duration_s:.1f}s duration",
        f"2026-12-15 18:34:27.879 - PhaseRunner - NOTICE - Phase profiling (profiling) sending complete | sent={sent_total}, completed={completed_requests}, in_flight={in_flight_at_exit}",
        f"2026-12-15 18:37:27.877 - PhaseRunner - INFO - Stats: sent={sent_total}, completed={completed_requests}, cancelled={cancelled_request_count}, in_flight={in_flight_at_exit}",
        f"2026-12-15 18:37:27.878 - PhaseRunner - NOTICE - Phase profiling (profiling) complete | completed={completed_requests}, cancelled={cancelled_request_count}, errors={error_count} | elapsed={duration_s:.2f}s",
        (
            "2026-12-15 18:37:27.878 - records_manager - INFO - Received CREDIT_PHASE_COMPLETE message, "
            f"PhaseRecordsStats(final_requests_completed={completed_requests}, "
            f"final_requests_cancelled={cancelled_request_count}, "
            f"final_request_errors={error_count}, was_cancelled={was_cancelled}, "
            f"success_records={completed_requests}, error_records={error_count})"
        ),
    ]
    (logs_dir / "aiperf.log").write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    return export_path


def write_handoff_bundle(
    bundle_dir: Path,
    *,
    bundle_type: Literal["y0_bundle", "s3_bundle"],
    case_id: str,
    round_id: int,
    attempt_id: int,
    commit_sha: str,
    merged_task_ids: list[str] | None = None,
    candidate_concurrency: int = 16,
    baseline_concurrency: int = 16,
    selection_method: Literal["abba_direct", "narrow_sweep", "y0_initial"] = "abba_direct",
    pool_config: dict[str, Any] | None = None,
    boot_fix_applied: bool | dict[str, Any] = False,
    boot_fix_justification: str | None = None,
    boot_fix_diff_summary: str | None = None,
    y0_status: str | None = None,
    activation_proofs: list[dict[str, Any]] | None = None,
    engine_script_body: str | None = None,
    bench_script_body: str | None = None,
) -> Path:
    """Write `engine_launch.sh`, `client_bench.sh`, and `handoff_manifest.json` with SHA-256."""
    bundle_dir.mkdir(parents=True, exist_ok=True)
    engine_sh = bundle_dir / "engine_launch.sh"
    bench_sh = bundle_dir / "client_bench.sh"

    engine_sh.write_text(
        engine_script_body
        or (
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            'mkdir -p "${RSI_ENGINE_LOG_DIR:?}"\n'
            'echo "ACTIVATION_HIT=128 FALLBACK=0" > "${RSI_ENGINE_LOG_DIR}/engine.log"\n'
        ),
        encoding="utf-8",
    )
    bench_sh.write_text(
        bench_script_body
        or (
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            'mkdir -p "${RSI_CLIENT_RAW_DIR:?}"\n'
            'if [ "${RSI_DISABLE_CLIENT_WARMUP:-0}" = "1" ]; then\n'
            '  WARMUP_ARG="--warmup-request-count 0"\n'
            "else\n"
            '  WARMUP_ARG="--warmup-request-count 4"\n'
            "fi\n"
            'echo "bench_ok ${WARMUP_ARG}" > "${RSI_CLIENT_RAW_DIR}/bench_cmd.txt"\n'
        ),
        encoding="utf-8",
    )
    engine_sh.chmod(0o755)
    bench_sh.chmod(0o755)

    if isinstance(boot_fix_applied, dict):
        boot_fix_block = {
            "applied": bool(boot_fix_applied.get("applied", False)),
            "justification": boot_fix_applied.get("justification")
            or boot_fix_applied.get("summary")
            or boot_fix_justification,
            "diff_summary": boot_fix_applied.get("diff_summary")
            or boot_fix_applied.get("summary")
            or boot_fix_diff_summary,
        }
    else:
        boot_fix_block = {
            "applied": bool(boot_fix_applied),
            "justification": boot_fix_justification,
            "diff_summary": boot_fix_diff_summary,
        }

    manifest: dict[str, Any] = {
        "schema_version": "rsi.handoff_manifest.v1",
        "case_id": case_id,
        "bundle_type": bundle_type,
        "round": round_id,
        "attempt": attempt_id,
        "commit_sha": commit_sha,
        "commit_c": commit_sha,
        "merged_task_ids": list(merged_task_ids or []),
        "boot_fix_applied": boot_fix_block,
        "locked_operating_point": {
            "pool_config": pool_config or {"tp": 8, "dp": 4},
            "candidate_concurrency": candidate_concurrency,
            "baseline_concurrency": baseline_concurrency,
            "selection_method": selection_method,
        },
        "activation_proofs": list(activation_proofs or []),
        "scripts": {
            "engine_launch": "engine_launch.sh",
            "client_bench": "client_bench.sh",
        },
        "sha256_checksums": {
            "engine_launch.sh": sha256_file(engine_sh),
            "client_bench.sh": sha256_file(bench_sh),
        },
    }
    if y0_status is not None:
        manifest["y0_status"] = y0_status
    write_json(bundle_dir / "handoff_manifest.json", manifest)
    return bundle_dir


@dataclass
class FakeNodeState:
    node_id: str
    devices_per_node: int = 8
    mem_used_mib: list[int] = field(default_factory=list)
    active_pids: list[int] = field(default_factory=list)
    health_ok: bool = True
    dirty_after_cleanup: bool = False
    dirty_mem_mib: int = 4096
    dirty_pids: list[int] = field(default_factory=list)
    quarantined: bool = False
    topology_tags: list[str] = field(default_factory=lambda: ["intra_node_fast", "inter_node_rdma"])

    def __post_init__(self) -> None:
        if not self.mem_used_mib:
            self.mem_used_mib = [0] * self.devices_per_node

    def is_clean(self) -> bool:
        return (
            self.health_ok and all(m == 0 for m in self.mem_used_mib) and len(self.active_pids) == 0
        )

    def to_device_probes(self) -> list[dict[str, Any]]:
        probes: list[dict[str, Any]] = []
        for idx in range(self.devices_per_node):
            used = self.mem_used_mib[idx] if idx < len(self.mem_used_mib) else 0
            pids = list(self.active_pids) if idx == 0 else []
            clean = self.health_ok and used == 0 and len(pids) == 0
            probes.append(
                {
                    "node_id": self.node_id,
                    "device_index": idx,
                    "mem_used_mib": used,
                    "active_pids": pids,
                    "health_ok": self.health_ok,
                    "clean_verified": clean,
                }
            )
        return probes


@dataclass
class FakeRemoteProcess:
    run_tag: str
    nodes: list[str]
    pid: int = 42001
    alive: bool = True
    exit_code: int | None = None
    export_complete: bool = False
    engine_log_text: str = "engine running\n"
    crashed: bool = False
    export_kwargs: dict[str, Any] = field(default_factory=dict)


@dataclass
class AgentInvocationRecord:
    role: str
    tier: str
    task_id: str
    stage: str
    resume_id: str | None
    session_id: str
    allowed_nodes: list[str]
    worktree: Path | None
    envelope_path: Path | None
    inline_context: str | None
    env: dict[str, str]
    tool_calls_count: int
    status: str
    artifacts_ready: bool
    is_resume_followup: bool = False
    prompt_text: str | None = None
    followup_attempt: int = 0


_ROUND_ATTEMPT_RE = re.compile(r"^r(\d+)_a(\d+)_")
_AUDIT_TOKEN_RE = re.compile(r"--audit-token\s+([A-Za-z0-9_-]+)")
_STAGE_LINE_RE = re.compile(r"^- `stage`: `([^`]+)`", re.MULTILINE)
_S2_MODE_LINE_RE = re.compile(r"^- `s2_mode`: `([^`]+)`", re.MULTILINE)
_INTENT_LINE_RE = re.compile(r"^- `round_intent`: `([^`]+)`", re.MULTILINE)
_DEFAULT_ACTIVATION_PROOF: dict[str, Any] = {
    "proof_type": "metric_counter",
    "locator": "ACTIVATION_HIT",
    "expected_predicate": "> 0",
    "forbidden_fallbacks": ["FALLBACK_TRIGGERED"],
}


class FakeClusterHarness:
    """Programmable local sandbox simulating cluster nodes, remote runs, and all 7 roles."""

    def __init__(
        self,
        tmp_root: Path,
        *,
        case_id: str = "case_sim_01",
        node_ids: Sequence[str] = ("node-01", "node-02", "node-03", "node-04"),
        devices_per_node: int = 8,
        memory_bandwidth_gb_s: float = 1000.0,
    ) -> None:
        self.tmp_root = Path(tmp_root).resolve()
        self.repo_root = self.tmp_root / "repo"
        self.cases_root = self.repo_root / "cases"
        self.case_id = case_id
        self.case_dir = self.cases_root / case_id
        self.seal_root = self.tmp_root / "rsi_seals"
        self.engine_repo = self.tmp_root / "engine_repo"
        self.devices_per_node = devices_per_node
        self.memory_bandwidth_gb_s = memory_bandwidth_gb_s

        self.repo_root.mkdir(parents=True, exist_ok=True)
        self.cases_root.mkdir(parents=True, exist_ok=True)
        self.seal_root.mkdir(parents=True, exist_ok=True)

        self.base_commit = init_local_git_repo(self.engine_repo)
        self.nodes: dict[str, FakeNodeState] = {
            nid: FakeNodeState(node_id=nid, devices_per_node=devices_per_node) for nid in node_ids
        }
        self.quarantined_nodes: set[str] = set()
        self.remote_processes: dict[str, FakeRemoteProcess] = {}

        # Telemetry & programmable fault injection knobs
        self.invocations: list[AgentInvocationRecord] = []
        self.cli_history: list[list[str]] = []
        self.s3_probed_concurrencies: list[int] = []
        self.pulled_logs_before_cleanup: list[str] = []

        self.boot_crash_mode: Literal["none", "boot_fix", "not_runnable"] = "none"
        self.auditor_verdicts: list[Literal["PASS", "REJECT"]] = []
        self.s4_crash_once: bool = False
        self.s3_activation_fail_once: bool = False
        self.s3_failure_log_bytes: int = 0
        self.y0_throughput: float = 100.0
        self.round_throughputs: list[float] = []
        self.round_intents: list[str] = []
        self.sizing_plans: list[dict[str, Any]] = []
        self._active_sizing_plan: dict[str, Any] | None = None
        self.counter_evidences: list[dict[str, Any]] = []
        self.worker_task_role: str = ROLE_WORKER
        self.custom_auditor_sign_fn: Callable[..., Any] | None = None
        self.wait_reattached_calls: list[str] = []
        self.empty_tool_exits_by_key: dict[str, int] = {}
        self._empty_exit_seen: dict[str, int] = {}
        self._role_handlers: dict[str, Callable[..., Any]] = {}
        self._task_handlers: dict[str, Callable[..., Any]] = {}
        self._session_counter: int = 0
        self._round_eval_counter: int = 0

    @property
    def physical_device_count(self) -> int:
        return len(self.nodes) * self.devices_per_node

    @property
    def node_ids(self) -> list[str]:
        return list(self.nodes.keys())

    # ------------------------------------------------------------------
    # Node & Remote Process Simulation
    # ------------------------------------------------------------------

    def set_node_dirty(
        self,
        node_id: str,
        mem_used_mib: int = 4096,
        *,
        persist_after_cleanup: bool = True,
        active_pids: list[int] | None = None,
        health_ok: bool = True,
    ) -> None:
        node = self.nodes[node_id]
        node.mem_used_mib = [mem_used_mib] + [0] * (node.devices_per_node - 1)
        node.active_pids = list(active_pids if active_pids is not None else [99001])
        node.health_ok = health_ok
        node.dirty_after_cleanup = persist_after_cleanup
        node.dirty_mem_mib = mem_used_mib
        node.dirty_pids = list(node.active_pids)

    def set_node_clean(self, node_id: str) -> None:
        node = self.nodes[node_id]
        node.mem_used_mib = [0] * node.devices_per_node
        node.active_pids = []
        node.health_ok = True
        node.dirty_after_cleanup = False
        node.dirty_pids = []
        node.quarantined = False
        self.quarantined_nodes.discard(node_id)

    def occupy_nodes(
        self, node_ids: Sequence[str], *, mem_used_mib: int = 24576, pid: int = 51000
    ) -> None:
        for idx, nid in enumerate(node_ids):
            node = self.nodes[nid]
            node.mem_used_mib = [mem_used_mib] * node.devices_per_node
            node.active_pids = [pid + idx]

    def probe_nodes(self, node_ids: Sequence[str]) -> list[dict[str, Any]]:
        probes: list[dict[str, Any]] = []
        for nid in node_ids:
            probes.extend(self.nodes[nid].to_device_probes())
        return probes

    def cleanup_nodes(
        self,
        node_ids: Sequence[str],
        *,
        run_tag: str,
        engine_log_dir: Path,
        quarantined_nodes: set[str] | None = None,
    ) -> CleanupReceipt:
        """Simulate `finally` cleanup: ALWAYS pull engine logs first, then clear & probe."""
        engine_log_dir.mkdir(parents=True, exist_ok=True)
        proc = self.remote_processes.get(run_tag)
        log_text = proc.engine_log_text if proc else f"[{run_tag}] simulated engine shutdown log\n"
        (engine_log_dir / f"{run_tag}_engine.log").write_text(log_text, encoding="utf-8")
        if not (engine_log_dir / "engine.log").exists():
            (engine_log_dir / "engine.log").write_text(log_text, encoding="utf-8")
        self.pulled_logs_before_cleanup.append(run_tag)

        if proc is not None:
            proc.alive = False
            if proc.exit_code is None:
                proc.exit_code = 0

        qset = quarantined_nodes if quarantined_nodes is not None else self.quarantined_nodes
        clean_nodes: list[str] = []
        newly_quarantined: list[str] = []

        for nid in node_ids:
            node = self.nodes[nid]
            if node.dirty_after_cleanup:
                node.mem_used_mib = [node.dirty_mem_mib] + [0] * (node.devices_per_node - 1)
                node.active_pids = list(node.dirty_pids or [99001])
                node.quarantined = True
                qset.add(nid)
                self.quarantined_nodes.add(nid)
                newly_quarantined.append(nid)
            else:
                node.mem_used_mib = [0] * node.devices_per_node
                node.active_pids = []
                if node.health_ok:
                    clean_nodes.append(nid)
                else:
                    node.quarantined = True
                    qset.add(nid)
                    self.quarantined_nodes.add(nid)
                    newly_quarantined.append(nid)

        receipt = CleanupReceipt(
            logs_pulled=True,
            clean_nodes=clean_nodes,
            newly_quarantined=newly_quarantined,
            gate_code=G12_POSTRUN_DEVICE_NOT_IDLE if newly_quarantined else None,
        )
        write_json(
            engine_log_dir / "exec_receipt.json",
            {
                "schema_version": "v3",
                "run_tag": run_tag,
                "nodes": list(node_ids),
                "logs_pulled": True,
                "engine_log_dir": str(engine_log_dir),
                "postrun_devices": self.probe_nodes(node_ids),
                "all_devices_clean": len(newly_quarantined) == 0,
            },
        )
        return receipt

    def register_remote_process(
        self,
        run_tag: str,
        nodes: Sequence[str],
        *,
        alive: bool = True,
        export_complete: bool = False,
        exit_code: int | None = None,
        engine_log_text: str = "formal run output\n",
        crashed: bool = False,
        export_kwargs: dict[str, Any] | None = None,
    ) -> FakeRemoteProcess:
        proc = FakeRemoteProcess(
            run_tag=run_tag,
            nodes=list(nodes),
            alive=alive,
            exit_code=exit_code,
            export_complete=export_complete,
            engine_log_text=engine_log_text,
            crashed=crashed,
            export_kwargs=dict(export_kwargs or {}),
        )
        self.remote_processes[run_tag] = proc
        if alive:
            self.occupy_nodes(nodes)
        return proc

    def probe_remote_process(self, run_tag: str, *, timeout_s: float = 30.0) -> dict[str, Any]:
        """Instantaneous (<1ms) remote process probe honoring the 30s contract budget."""
        t0 = time.monotonic()
        proc = self.remote_processes.get(run_tag)
        elapsed_s = time.monotonic() - t0
        if proc is None:
            return {
                "run_tag": run_tag,
                "alive": False,
                "exited": True,
                "exit_code": 1,
                "export_complete": False,
                "elapsed_s": elapsed_s,
                "within_budget": elapsed_s <= timeout_s,
            }
        return {
            "run_tag": run_tag,
            "alive": proc.alive,
            "exited": not proc.alive,
            "exit_code": proc.exit_code,
            "export_complete": proc.export_complete,
            "nodes": list(proc.nodes),
            "elapsed_s": elapsed_s,
            "within_budget": elapsed_s <= timeout_s,
        }

    def cluster_recon(self) -> dict[str, Any]:
        return {
            "schema_version": "rsi.cluster_model_recon.v1",
            "case_id": self.case_id,
            "hardware_pool": "pool-synthetic",
            "nodes": [
                {
                    "node_id": n.node_id,
                    "devices_per_node": n.devices_per_node,
                    "healthy": n.health_ok and not n.quarantined,
                    "topology_tags": list(n.topology_tags),
                }
                for n in self.nodes.values()
            ],
            "node_ids": self.node_ids,
            "node_count": len(self.nodes),
            "devices_per_node": self.devices_per_node,
            "physical_device_count": self.physical_device_count,
            "memory_bandwidth_gb_s": self.memory_bandwidth_gb_s,
        }

    # ------------------------------------------------------------------
    # Programmable Role & Fault Registration
    # ------------------------------------------------------------------

    def set_role_handler(self, role: str, handler: Callable[..., Any]) -> None:
        self._role_handlers[role] = handler

    def set_task_handler(self, task_id: str, handler: Callable[..., Any]) -> None:
        self._task_handlers[task_id] = handler

    def inject_empty_tool_exits(self, key: str, count: int) -> None:
        """Cause `count` initial calls for `key` (task_id or role) to exit 0 with tool_calls=[]."""
        self.empty_tool_exits_by_key[key] = count
        self._empty_exit_seen[key] = 0

    def record_cli(self, argv: Sequence[str]) -> None:
        self.cli_history.append(list(argv))

    def build_seed_spec_file(self, **spec_kwargs: Any) -> Path:
        spec = make_case_spec(
            self.case_id,
            engine_repo_url=str(self.engine_repo),
            base_commit=self.base_commit,
            node_count=len(self.nodes),
            devices_per_node=self.devices_per_node,
            allowed_nodes=self.node_ids,
            memory_bandwidth_gb_s=self.memory_bandwidth_gb_s,
            **spec_kwargs,
        )
        return write_json(self.tmp_root / f"{self.case_id}_seed_spec.json", spec)

    # ------------------------------------------------------------------
    # Formal 6-Step Zero-Cache Execution Simulator
    # ------------------------------------------------------------------

    def run_formal_six_step_sim(
        self,
        bundle_dir: Path,
        out_run_dir: Path,
        *,
        spec: dict[str, Any],
        commit_c: str,
        tok_s_per_unit: float,
        concurrency: int,
        run_id: str | None = None,
        ttft_ms: float = 350.0,
        tpot_ms: float = 11.5,
        itl_ms: float = 11.5,
        error_rate: float = 0.0,
        warmup_request_count: int = 0,
        cached_tokens: int = 0,
        submission_valid: bool = True,
        crash: bool = False,
        disable_client_warmup: bool = True,
        skip_cleanup: bool = False,
        env_override: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Execute a purely local, deterministic 6-step zero-cache formal run."""
        out_run_dir.mkdir(parents=True, exist_ok=True)
        engine_logs_dir = out_run_dir / "engine_logs"
        client_raw_dir = out_run_dir / "client_raw"
        engine_logs_dir.mkdir(parents=True, exist_ok=True)
        client_raw_dir.mkdir(parents=True, exist_ok=True)

        run_tag = run_id or f"formal_{self.case_id}_{int(time.time() * 1000)}"
        phys_devices = int(spec["target"]["physical_device_count"])
        duration_s = float(spec["benchmark"]["formal_window_spec"]["duration_or_request_count"])

        # Step 2: Zero-cache cleanup & pre_score_cache_zero.json
        write_pre_score_cache_zero(
            out_run_dir / "pre_score_cache_zero.json",
            cached_tokens=cached_tokens,
            all_idle=True,
            ok=cached_tokens == 0,
        )

        # Step 3: Launch metadata & git binding
        write_json(
            out_run_dir / "meta_and_git.json",
            {
                "schema_version": "rsi.meta_and_git.v1",
                "case_id": self.case_id,
                "run_id": run_tag,
                "commit_sha": commit_c,
                "commit_c": commit_c,
                "bundle_dir": str(bundle_dir),
                "physical_device_count": phys_devices,
                "nodes": self.node_ids,
                "recorded_at": utc_now_iso(),
            },
        )

        # Step 4: Invocation metadata with canonical 10 env vars
        env_snapshot = (
            dict(env_override)
            if env_override is not None
            else {
                ENV_CASE_ID: self.case_id,
                ENV_ROLE: "daemon",
                ENV_TASK_ID: run_tag,
                ENV_TIER: "kernel",
                ENV_WORKTREE: str(bundle_dir),
                ENV_ALLOWED_NODES: ",".join(self.node_ids),
                ENV_RUN_ID: run_tag,
                ENV_ENGINE_LOG_DIR: str(engine_logs_dir),
                ENV_CLIENT_RAW_DIR: str(client_raw_dir),
                ENV_DISABLE_CLIENT_WARMUP: "1" if disable_client_warmup else "0",
            }
        )
        assert set(env_snapshot.keys()) == set(ALL_ENV_VARS)

        write_json(
            out_run_dir / "run_invocation.json",
            {
                "schema_version": "rsi.run_invocation.v1",
                "run_id": run_tag,
                "case_id": self.case_id,
                "commit_c": commit_c,
                "bundle_dir": str(bundle_dir),
                "concurrency": concurrency,
                "physical_device_count": phys_devices,
                "disable_client_warmup": disable_client_warmup,
                "env": env_snapshot,
                "started_at": utc_now_iso(),
            },
        )

        self.occupy_nodes(self.node_ids)
        try:
            if crash:
                self.register_remote_process(
                    run_tag,
                    self.node_ids,
                    alive=False,
                    exit_code=137,
                    crashed=True,
                    export_complete=False,
                    engine_log_text="FATAL: synthetic engine segfault during formal window\n",
                )
                return {
                    "ok": False,
                    "crashed": True,
                    "run_id": run_tag,
                    "error": "synthetic engine crash during S4_FORMAL",
                }

            write_aiperf_export(
                client_raw_dir,
                tok_s_per_unit=tok_s_per_unit,
                physical_device_count=phys_devices,
                concurrency=concurrency,
                duration_s=duration_s,
                ttft_ms=ttft_ms,
                tpot_ms=tpot_ms,
                itl_ms=itl_ms,
                error_rate=error_rate,
                warmup_request_count=warmup_request_count,
                submission_valid=submission_valid,
                is_complete=True,
                was_cancelled=False,
                cancelled_request_count=0,
                in_flight_at_exit=0,
            )
            return {
                "ok": True,
                "crashed": False,
                "run_id": run_tag,
                "tok_s_per_unit": tok_s_per_unit,
                "concurrency": concurrency,
            }
        finally:
            if not skip_cleanup:
                # Step 5: ALWAYS pull engine logs first, then clean & verify 0 MiB
                self.cleanup_nodes(self.node_ids, run_tag=run_tag, engine_log_dir=engine_logs_dir)

    # ------------------------------------------------------------------
    # Programmable 7-Role Async Agent Runner
    # ------------------------------------------------------------------

    async def invoke_agent(
        self,
        *,
        case_dir: Path,
        role: str,
        tier: str,
        task_id: str,
        envelope_path: Path | None = None,
        resume_id: str | None = None,
        worktree: Path | None = None,
        allowed_nodes: Sequence[str] = (),
        run_id: str = "",
        engine_log_dir: Path | None = None,
        client_raw_dir: Path | None = None,
        disable_client_warmup: bool = False,
        is_done_fn: Callable[[], Awaitable[bool]] | None = None,
        stage: str = S2_OPTIMIZE,
        inline_context: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> SessionResult:
        """Programmable async simulator implementing the 7-role `agent_runner.invoke_agent` contract."""
        # Hard zero-memory isolation check (G07)
        if role in ZERO_MEMORY_ROLES and resume_id:
            raise GateError(
                G07_ARCH_NOTE_ISOLATION,
                f"Zero-memory role {role!r} must not receive resume_id={resume_id!r}",
            )

        # Strip cluster nodes for non-cluster roles
        effective_nodes = [] if role in NO_CLUSTER_ROLES else list(allowed_nodes)

        if resume_id:
            session_id = resume_id
            is_resume = True
        else:
            self._session_counter += 1
            session_id = f"sess_{role}_{task_id}_{self._session_counter:03d}"
            is_resume = False

        env = {
            ENV_CASE_ID: case_dir.name,
            ENV_ROLE: role,
            ENV_TASK_ID: task_id,
            ENV_TIER: tier,
            ENV_WORKTREE: str(worktree) if worktree else "",
            ENV_ALLOWED_NODES: ",".join(effective_nodes),
            ENV_RUN_ID: run_id or f"run_{task_id}",
            ENV_ENGINE_LOG_DIR: str(engine_log_dir) if engine_log_dir else "",
            ENV_CLIENT_RAW_DIR: str(client_raw_dir) if client_raw_dir else "",
            ENV_DISABLE_CLIENT_WARMUP: "1" if disable_client_warmup else "0",
        }

        # Check programmable empty-tool-calls fault injection (TC-36)
        for key in (task_id, role):
            target_empty = self.empty_tool_exits_by_key.get(key, 0)
            seen = self._empty_exit_seen.get(key, 0)
            if target_empty > 0 and seen < target_empty:
                self._empty_exit_seen[key] = seen + 1
                rec = AgentInvocationRecord(
                    role=role,
                    tier=tier,
                    task_id=task_id,
                    stage=stage,
                    resume_id=resume_id,
                    session_id=session_id,
                    allowed_nodes=effective_nodes,
                    worktree=worktree,
                    envelope_path=envelope_path,
                    inline_context=inline_context,
                    env=env,
                    tool_calls_count=0,
                    status="COMPLETED",
                    artifacts_ready=False,
                    is_resume_followup=is_resume,
                )
                self.invocations.append(rec)
                return SessionResult(
                    session_id=session_id,
                    status="COMPLETED",
                    exit_code=0,
                    tool_calls_count=0,
                    artifacts_ready=False,
                    error=None,
                    duration_s=0.001,
                )

        ctx = {
            "harness": self,
            "case_dir": case_dir,
            "role": role,
            "tier": tier,
            "task_id": task_id,
            "stage": stage,
            "session_id": session_id,
            "resume_id": resume_id,
            "worktree": worktree,
            "allowed_nodes": effective_nodes,
            "run_id": run_id,
            "engine_log_dir": engine_log_dir,
            "client_raw_dir": client_raw_dir,
            "envelope_path": envelope_path,
            "inline_context": inline_context,
            "env": env,
            "extra": dict(extra or {}),
        }

        handler = self._task_handlers.get(task_id) or self._role_handlers.get(role)
        if handler is not None:
            result = handler(ctx)
        else:
            result = self._default_role_behavior(ctx)

        if isinstance(result, SessionResult):
            res = result
        else:
            artifacts_ready = True
            if is_done_fn is not None:
                artifacts_ready = bool(await is_done_fn())
            res = SessionResult(
                session_id=session_id,
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=int((result or {}).get("tool_calls_count", 3)),
                artifacts_ready=artifacts_ready,
                error=None,
                duration_s=0.002,
            )

        self.invocations.append(
            AgentInvocationRecord(
                role=role,
                tier=tier,
                task_id=task_id,
                stage=stage,
                resume_id=resume_id,
                session_id=res.session_id,
                allowed_nodes=effective_nodes,
                worktree=worktree,
                envelope_path=envelope_path,
                inline_context=inline_context,
                env=env,
                tool_calls_count=res.tool_calls_count,
                status=res.status,
                artifacts_ready=res.artifacts_ready,
                is_resume_followup=is_resume,
            )
        )
        return res

    def _default_role_behavior(self, ctx: dict[str, Any]) -> dict[str, Any]:
        """Default schema-compliant behavior for all 7 roles across S1..S4."""
        role = ctx["role"]
        stage = ctx["stage"]
        case_dir: Path = ctx["case_dir"]
        extra: dict[str, Any] = ctx["extra"]

        if role == ROLE_PROFILER:
            return self._default_profiler(case_dir, stage, ctx)
        if role == ROLE_ARCHITECT:
            return self._default_architect(case_dir, stage, ctx)
        if role == ROLE_E2E:
            return self._default_e2e(case_dir, stage, ctx)
        if role == ROLE_WORKER:
            return self._default_worker(case_dir, ctx)
        if role == ROLE_SIZING:
            return self._default_sizing(case_dir, stage, ctx)
        if role == ROLE_AUDITOR:
            return self._default_auditor(case_dir, extra)
        if role == ROLE_IO_SCRIBE:
            return self._default_io_scribe(case_dir, extra)
        return {"tool_calls_count": 1}

    def _default_profiler(self, case_dir: Path, stage: str, ctx: dict[str, Any]) -> dict[str, Any]:
        if stage == S1_PREPARE:
            write_json(case_dir / "cluster_model_recon.json", self.cluster_recon())
            write_json(
                case_dir / "workload_replay.json",
                {
                    "schema_version": "rsi.workload_replay.v1",
                    "source_trace_sha256": sha256_bytes(b"synthetic-trace"),
                    "detected_time_unit": "ms",
                    "normalized_duration_s": 600.0,
                    "block_size": 16,
                    "total_requests": 128,
                    "input_len_quantiles": {"p50": 1024, "p90": 4096, "p99": 16384, "max": 32768},
                    "output_len_quantiles": {"p50": 256, "p90": 1024, "p99": 2048, "max": 4096},
                    "uncached_miss_len_quantiles": {
                        "p50": 512,
                        "p90": 2048,
                        "p99": 8192,
                        "max": 16384,
                    },
                    "block_aligned_prefix_hit_upper_bound": 0.72,
                    "infinite_cache_reuse_upper_bound": 0.75,
                    "boundary_notes": "Offline infinite-cache upper bound; live hit rate is strictly lower.",
                },
            )
            return {"tool_calls_count": 2}

        # S2 specialized profiler run (can emit counter_evidence)
        task_dir: Path | None = ctx["extra"].get("task_run_dir")
        if task_dir is not None:
            task_dir.mkdir(parents=True, exist_ok=True)
            ce = (
                self.counter_evidences.pop(0)
                if self.counter_evidences
                else {
                    "has_regression_or_anomaly": False,
                    "observations": ["[MEASURED] hardware microbench within roofline"],
                    "suspected_bottleneck_or_root_cause": None,
                }
            )
            write_json(
                task_dir / "worker_result.json",
                {
                    "schema_version": "rsi.worker_result.v1",
                    "case_id": case_dir.name,
                    "task_id": ctx["task_id"],
                    "round": int(ctx["extra"].get("round_id", 1)),
                    "attempt": int(ctx["extra"].get("attempt_id", 1)),
                    "base_commit_sha": self.base_commit,
                    "result_commit_sha": self.base_commit,
                    "status": "PASS",
                    "activation_verified": True,
                    "activation_proof": dict(_DEFAULT_ACTIVATION_PROOF),
                    "performance_summary": {
                        "baseline_tok_s_per_unit": 100.0,
                        "candidate_tok_s_per_unit": 100.0,
                        "physical_device_count": self.physical_device_count,
                        "gain_pct": 0.0,
                        "sla_satisfied": True,
                        "metrics": {},
                    },
                    "accuracy_min_summary": None,
                    "counter_evidence": ce,
                    "artifact_paths": {
                        "launch_delta": "launch_delta.json",
                        "client_raw_dir": "client_raw/",
                        "engine_logs_dir": "engine_logs/",
                    },
                },
            )
        return {"tool_calls_count": 2}

    def _default_architect(self, case_dir: Path, stage: str, ctx: dict[str, Any]) -> dict[str, Any]:
        extra = ctx["extra"]
        if stage == S1_PREPARE:
            (case_dir / "s1_architecture.md").write_text(
                "# S1 Architecture Model\n\n- [PHY_BOUND] synthetic roofline established.\n",
                encoding="utf-8",
            )
            write_json(case_dir / "shelved_hypotheses.json", {"schema_version": "v1", "items": []})
            return {"tool_calls_count": 3}

        round_id = int(extra.get("round_id", 1))
        attempt_id = int(extra.get("attempt_id", 1))
        s2_mode = str(extra.get("s2_mode", S2_MODE_DEV_OPT))
        round_dir = case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
        round_dir.mkdir(parents=True, exist_ok=True)

        loop_state = (
            read_json(case_dir / "loop_state.json")
            if (case_dir / "loop_state.json").exists()
            else {}
        )
        working = loop_state.get("working_trunk") or {}
        base_sha = working.get("commit") or self.base_commit
        pointer_choice = "working_trunk" if working.get("commit") else "custom_commit"

        if self.round_intents:
            intent = self.round_intents.pop(0)
        elif loop_state.get("y0_status") == Y0_NOT_RUNNABLE:
            intent = INTENT_BRINGUP
        else:
            intent = INTENT_PERF_OPT

        pixelwise_exact = bool(extra.get("pixelwise_exact", intent != INTENT_BRINGUP))
        task_id = f"r{round_id}_a{attempt_id}_t01"
        manifest = {
            "schema_version": "rsi.wave_manifest.v1",
            "case_id": case_dir.name,
            "round": round_id,
            "attempt": attempt_id,
            "s2_mode": s2_mode,
            "round_intent": intent,
            "base_trunk": {
                "pointer_choice": pointer_choice,
                "commit_sha": base_sha,
                "rationale": f"Round {round_id} ({intent}) built on {pointer_choice}.",
            },
            "tasks": [
                {
                    "task_id": task_id,
                    "title": f"Round {round_id} optimization task",
                    "hypothesis": "Improve scheduling and kernel utilization under SLA.",
                    "kb_domains": ["decode"],
                    "kb_ids": [],
                    "target_files": ["engine_core.py"],
                    "acceptance_criteria": "activation_proof hit & accuracy gate pass",
                    "pixelwise_exact": pixelwise_exact,
                    "node_count_requested": 1,
                    "status": "APPROVED_FOR_S3",
                }
            ],
        }
        write_json(round_dir / "wave_manifest.json", manifest)
        return {"tool_calls_count": 3, "manifest": manifest}

    def _default_worker(self, case_dir: Path, ctx: dict[str, Any]) -> dict[str, Any]:
        extra = ctx["extra"]
        task_id = ctx["task_id"]
        round_id = int(extra.get("round_id", 1))
        attempt_id = int(extra.get("attempt_id", 1))
        pixelwise_exact = bool(extra.get("pixelwise_exact", True))
        task_dir = (
            case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}" / "module_runs" / task_id
        )
        engine_logs_dir = task_dir / "engine_logs"
        client_raw_dir = task_dir / "client_raw"
        engine_logs_dir.mkdir(parents=True, exist_ok=True)
        client_raw_dir.mkdir(parents=True, exist_ok=True)

        worktree: Path | None = ctx["worktree"]
        if worktree is not None and (worktree / ".git").exists():
            result_sha = commit_local_git_patch(
                worktree,
                "engine_core.py",
                f'"""Patched by {task_id}."""\nPATCH_TAG = "{task_id}"\n',
                f"feat({task_id}): apply optimization patch",
            )
        else:
            result_sha = sha1_tag(f"worker:{task_id}:r{round_id}:a{attempt_id}")

        (engine_logs_dir / "engine.log").write_text(
            f"[{task_id}] ACTIVATION_HIT=128 FALLBACK_TRIGGERED=0\n", encoding="utf-8"
        )
        write_aiperf_export(
            client_raw_dir,
            tok_s_per_unit=120.0,
            physical_device_count=self.devices_per_node,
            concurrency=16,
            duration_s=60.0,
        )
        write_json(
            task_dir / "launch_delta.json",
            {
                "schema_version": "rsi.launch_delta.v1",
                "task_id": task_id,
                "env_add_or_override": {"RSI_OPT_FLAG": task_id},
                "env_remove": [],
                "cli_args_add": [],
                "cli_args_remove": [],
                "requires_rebuild": False,
                "notes": f"Launch delta for {task_id}",
            },
        )

        acc_summary: dict[str, Any] | None = None
        if not pixelwise_exact:
            lock_path = case_dir / "accuracy_subset_lock.json"
            subset_lock = (
                read_json(lock_path) if lock_path.exists() else make_accuracy_subset_lock()
            )
            write_accuracy_jsonl(
                task_dir / "accuracy_min.jsonl",
                subset_lock,
                correct_ratio=0.90,
                sample_limit=min(10, len(subset_lock["questions"])),
            )
            acc_summary = {
                "file_path": "accuracy_min.jsonl",
                "sample_count": min(10, len(subset_lock["questions"])),
                "baseline_score": 0.90,
                "candidate_score": 0.90,
                "passed": True,
            }

        ce = (
            self.counter_evidences.pop(0)
            if self.counter_evidences
            else {
                "has_regression_or_anomaly": False,
                "observations": [],
                "suspected_bottleneck_or_root_cause": None,
            }
        )

        write_json(
            task_dir / "worker_result.json",
            {
                "schema_version": "rsi.worker_result.v1",
                "case_id": case_dir.name,
                "task_id": task_id,
                "round": round_id,
                "attempt": attempt_id,
                "base_commit_sha": self.base_commit,
                "result_commit_sha": result_sha,
                "pixelwise_exact": pixelwise_exact,
                "status": "PASS",
                "activation_verified": True,
                "activation_proof": dict(_DEFAULT_ACTIVATION_PROOF),
                "performance_summary": {
                    "baseline_tok_s_per_unit": 100.0,
                    "candidate_tok_s_per_unit": 120.0,
                    "physical_device_count": self.devices_per_node,
                    "gain_pct": 20.0,
                    "sla_satisfied": True,
                    "metrics": {"ttft_ms": 340.0, "itl_ms": 11.0},
                },
                "accuracy_min_summary": acc_summary,
                "counter_evidence": ce,
                "artifact_paths": {
                    "launch_delta": "launch_delta.json",
                    "client_raw_dir": "client_raw/",
                    "engine_logs_dir": "engine_logs/",
                },
            },
        )
        return {"tool_calls_count": 4, "result_commit_sha": result_sha}

    def _default_sizing(self, case_dir: Path, stage: str, ctx: dict[str, Any]) -> dict[str, Any]:
        extra = ctx["extra"]
        state_path = case_dir / "sizing_model_state.json"
        existing = read_json(state_path) if state_path.exists() else {}
        history = list(existing.get("calibration_residuals", []))
        write_json(
            state_path,
            {
                "schema_version": "rsi.sizing_model_state.v1",
                "case_id": case_dir.name,
                "model_version": int(existing.get("model_version", 0)) + 1,
                "calibration_residuals": history,
                "updated_at": utc_now_iso(),
            },
        )
        if stage == S3_INTEGRATE:
            round_id = int(extra.get("round_id", 1))
            attempt_id = int(extra.get("attempt_id", 1))
            round_dir = case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
            plan = self.sizing_plans[0] if self.sizing_plans else {}
            c_star = int(plan.get("c_star", 16))
            pred_tps = float(plan.get("predicted_tok_s_per_unit", 140.0))
            grid = list(
                plan.get(
                    "narrow_sweep_grid",
                    [{"concurrency": max(4, c_star // 2)}, {"concurrency": c_star}],
                )
            )
            write_json(
                round_dir / "sizing_recommendation.json",
                {
                    "schema_version": "rsi.sizing_recommendation.v1",
                    "case_id": case_dir.name,
                    "round": round_id,
                    "attempt": attempt_id,
                    "model_confidence": 0.9,
                    "recommended_operating_point": {
                        "pool_config": {"tp": 8, "dp": len(self.nodes)},
                        "concurrency_c_star": c_star,
                        "engine_tuning_params": {},
                        "predicted_tok_s_per_unit": pred_tps,
                        "predicted_metrics": {"ttft_ms": 400.0, "itl_ms": 12.0},
                    },
                    "narrow_sweep_grid": grid,
                },
            )
        return {"tool_calls_count": 2}

    def _default_e2e(self, case_dir: Path, stage: str, ctx: dict[str, Any]) -> dict[str, Any]:
        extra = ctx["extra"]
        if stage == S1_PREPARE:
            subset_lock = make_accuracy_subset_lock()
            write_json(case_dir / "accuracy_subset_lock.json", subset_lock)

            if self.boot_crash_mode == "not_runnable":
                write_handoff_bundle(
                    case_dir / "y0_bundle",
                    bundle_type="y0_bundle",
                    case_id=case_dir.name,
                    round_id=0,
                    attempt_id=1,
                    commit_sha=self.base_commit,
                    candidate_concurrency=16,
                    baseline_concurrency=16,
                    selection_method="y0_initial",
                )
                write_json(
                    case_dir / "y0_bundle" / "boot_probe_result.json",
                    {
                        "y0_status": Y0_NOT_RUNNABLE,
                        "boot_crashed": True,
                        "boot_fix_possible": False,
                        "reason": "Target architecture not yet implemented in stock engine.",
                    },
                )
                return {"tool_calls_count": 3, "y0_status": Y0_NOT_RUNNABLE}

            boot_fix = self.boot_crash_mode == "boot_fix"
            write_handoff_bundle(
                case_dir / "y0_bundle",
                bundle_type="y0_bundle",
                case_id=case_dir.name,
                round_id=0,
                attempt_id=1,
                commit_sha=self.base_commit,
                candidate_concurrency=16,
                baseline_concurrency=16,
                selection_method="y0_initial",
                boot_fix_applied=boot_fix,
                boot_fix_justification=(
                    "Minimal semantic-equivalent env binding fix for stock launch."
                    if boot_fix
                    else None
                ),
                boot_fix_diff_summary="Set bind host flag without altering inference semantics."
                if boot_fix
                else None,
            )
            write_accuracy_jsonl(
                case_dir / "accuracy" / "frozen_base.jsonl",
                subset_lock,
                correct_ratio=0.90,
            )
            write_json(
                case_dir / "y0_bundle" / "boot_probe_result.json",
                {
                    "y0_status": Y0_RUNNABLE,
                    "boot_crashed": boot_fix,
                    "boot_fix_applied": boot_fix,
                },
            )
            return {"tool_calls_count": 4, "y0_status": Y0_RUNNABLE}

        if stage == S3_INTEGRATE:
            round_id = int(extra.get("round_id", 1))
            attempt_id = int(extra.get("attempt_id", 1))
            round_dir = case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
            s3_dir = round_dir / "s3_bundle"
            s3_dir.mkdir(parents=True, exist_ok=True)
            commit_c = sha1_tag(f"merge:{case_dir.name}:r{round_id}:a{attempt_id}")

            # Programmable activation failure on first S3 attempt (TC-33)
            if self.s3_activation_fail_once:
                self.s3_activation_fail_once = False
                (s3_dir / "engine_logs").mkdir(parents=True, exist_ok=True)
                (s3_dir / "engine_logs" / "engine.log").write_text(
                    "ACTIVATION_HIT=0 FALLBACK_TRIGGERED=64\n", encoding="utf-8"
                )
                return {"tool_calls_count": 2, "activation_failed": True, "commit_c": commit_c}

            subset_lock = read_json(case_dir / "accuracy_subset_lock.json")
            write_accuracy_jsonl(s3_dir / "full_accuracy.jsonl", subset_lock, correct_ratio=0.90)

            rec_path = round_dir / "sizing_recommendation.json"
            rec = read_json(rec_path) if rec_path.exists() else {}
            rec_pt = rec.get("recommended_operating_point", {})
            c_star = int(rec_pt.get("concurrency_c_star", 16))
            pred_tps = float(rec_pt.get("predicted_tok_s_per_unit", 140.0))

            plan = self.sizing_plans.pop(0) if self.sizing_plans else {}
            abba_sla_ok = bool(plan.get("abba_sla_ok", True))
            abba_accurate = bool(plan.get("abba_accurate", True))
            observed_c_star_tps = float(plan.get("observed_c_star_tps", pred_tps))
            self.s3_probed_concurrencies.append(c_star)

            probed_points: list[dict[str, Any]] = [
                {
                    "concurrency": c_star,
                    "tok_s_per_unit": observed_c_star_tps,
                    "sla_met": abba_sla_ok,
                    "point_role": "abba",
                }
            ]

            if abba_sla_ok and abba_accurate:
                selected_c = c_star
                selection_method: Literal["abba_direct", "narrow_sweep"] = "abba_direct"
                sweep_triggered = False
                selected_tps = observed_c_star_tps
            else:
                sweep_triggered = True
                selection_method = "narrow_sweep"
                selected_c = int(plan.get("sweep_selected_concurrency", max(4, c_star // 2)))
                selected_tps = float(plan.get("sweep_selected_tps", observed_c_star_tps * 0.95))
                self.s3_probed_concurrencies.append(selected_c)
                probed_points.append(
                    {
                        "concurrency": selected_c,
                        "tok_s_per_unit": selected_tps,
                        "sla_met": True,
                        "point_role": "narrow_sweep",
                    }
                )
                # Record model deviation back into sizing_model_state.json
                state_path = case_dir / "sizing_model_state.json"
                st = read_json(state_path) if state_path.exists() else {"calibration_residuals": []}
                err_pct = ((observed_c_star_tps - pred_tps) / pred_tps) * 100.0 if pred_tps else 0.0
                st.setdefault("calibration_residuals", []).append(
                    {
                        "round": round_id,
                        "attempt": attempt_id,
                        "recommended_concurrency": c_star,
                        "predicted_tok_s_per_unit": pred_tps,
                        "observed_tok_s_per_unit": observed_c_star_tps,
                        "error_pct": round(err_pct, 2),
                        "sla_violated_at_c_star": not abba_sla_ok,
                        "fallback_selected_concurrency": selected_c,
                    }
                )
                write_json(state_path, st)

            (s3_dir / "engine_logs").mkdir(parents=True, exist_ok=True)
            (s3_dir / "engine_logs" / "engine.log").write_text(
                "ACTIVATION_HIT=128 FALLBACK_TRIGGERED=0\n", encoding="utf-8"
            )
            write_json(
                s3_dir / "abba_verdict.json",
                {
                    "schema_version": "rsi.abba_verdict.v1",
                    "recommended_concurrency": c_star,
                    "selected_concurrency": selected_c,
                    "selection_method": selection_method,
                    "abba_verified": True,
                    "sweep_triggered": sweep_triggered,
                    "sla_met": True,
                    "candidate_tok_s_per_unit": selected_tps,
                    "probed_points": probed_points,
                    "sizing_error_pct": round(
                        ((observed_c_star_tps - pred_tps) / pred_tps) * 100.0 if pred_tps else 0.0,
                        2,
                    ),
                },
            )
            write_handoff_bundle(
                s3_dir,
                bundle_type="s3_bundle",
                case_id=case_dir.name,
                round_id=round_id,
                attempt_id=attempt_id,
                commit_sha=commit_c,
                merged_task_ids=[f"r{round_id}_a{attempt_id}_t01"],
                candidate_concurrency=selected_c,
                baseline_concurrency=16,
                selection_method=selection_method,
                activation_proofs=[dict(_DEFAULT_ACTIVATION_PROOF)],
            )
            return {
                "tool_calls_count": 5,
                "commit_c": commit_c,
                "selected_concurrency": selected_c,
                "selection_method": selection_method,
            }

        # Failure receipt writing
        receipt_path: Path | None = extra.get("failure_receipt_path")
        if receipt_path is not None:
            write_json(
                receipt_path,
                {
                    "schema_version": "rsi.failure_receipt.v1",
                    "case_id": case_dir.name,
                    "round": int(extra.get("round_id", 1)),
                    "attempt": int(extra.get("attempt_id", 1)),
                    "failed_stage": str(extra.get("failed_stage", S3_INTEGRATE)),
                    "triggered_gate_id": str(extra.get("gate_code") or "NONE"),
                    "failure_category": str(extra.get("failure_category", "RUNTIME_CRASH")),
                    "io_scribe_summary": str(extra.get("error_summary", "failure recorded")),
                    "evidence_paths": list(extra.get("evidence_paths", [])),
                    "suspected_task_ids": list(extra.get("suspected_task_ids", [])),
                    "recommended_debug_focus": str(
                        extra.get("recommended_debug_focus", "Inspect logs and fix root cause.")
                    ),
                    "created_at": utc_now_iso(),
                },
            )
        return {"tool_calls_count": 2}

    def _default_auditor(self, case_dir: Path, extra: dict[str, Any]) -> dict[str, Any]:
        run_dir: Path = extra["run_dir"]
        commit_c: str = extra["commit_c"]
        verdict = self.auditor_verdicts.pop(0) if self.auditor_verdicts else "PASS"
        receipt = {
            "schema_version": "rsi.audit_receipt.v1",
            "case_id": case_dir.name,
            "run_dir": str(run_dir),
            "commit_c": commit_c,
            "verdict": verdict,
            "notes": f"Zero-memory independent audit verdict: {verdict}",
            "signed_at": utc_now_iso(),
        }
        write_json(run_dir / "audit_receipt.json", receipt)
        return {"tool_calls_count": 2, "verdict": verdict}

    def _default_io_scribe(self, case_dir: Path, extra: dict[str, Any]) -> dict[str, Any]:
        brief_path: Path = extra["brief_path"]
        raw_sources: list[Path] = list(extra.get("raw_sources", []))
        counter_evidences: list[dict[str, Any]] = list(extra.get("counter_evidences", []))
        lines = ["# Round Context Brief (io_scribe)", ""]
        for src in raw_sources:
            size = src.stat().st_size if src.exists() else 0
            lines.append(f"- Source `{src}` ({size} bytes)")
        if counter_evidences:
            lines.append("")
            lines.append("## Counter Evidence")
            for ce in counter_evidences:
                lines.append(f"- {json.dumps(ce, ensure_ascii=False)}")
        brief_path.parent.mkdir(parents=True, exist_ok=True)
        brief_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return {"tool_calls_count": 2}

    # ------------------------------------------------------------------
    # Real `rsi.daemon.DaemonHooks` Integration Bridge
    # ------------------------------------------------------------------

    @staticmethod
    def _read_json_if_exists(path: Path, default: Any = None) -> Any:
        if not path.exists():
            return default
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return default

    @staticmethod
    def _parse_round_attempt(task_id: str) -> tuple[int, int]:
        m = _ROUND_ATTEMPT_RE.match(task_id)
        if m:
            return int(m.group(1)), int(m.group(2))
        return 1, 1

    def _next_session_id(self, role: str, task_id: str, resume_id: str | None) -> str:
        if resume_id:
            return resume_id
        self._session_counter += 1
        return f"sess_{role}_{task_id}_{self._session_counter:03d}"

    def _throughput_for_round(self, round_id: int) -> float:
        if self.round_throughputs:
            idx = max(0, min(round_id - 1, len(self.round_throughputs) - 1))
            return float(self.round_throughputs[idx])
        return round(self.y0_throughput + 20.0 * max(round_id, 1), 3)

    def _collect_prior_counter_evidences(
        self, case_dir: Path, round_id: int, attempt_id: int
    ) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        candidate_dirs: list[Path] = []
        if attempt_id > 1:
            candidate_dirs.append(
                case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id - 1}"
            )
        if round_id > 1:
            prev_root = case_dir / "rounds" / f"r{round_id - 1}"
            if prev_root.exists():
                attempts = sorted(prev_root.glob("attempt_*"))
                if attempts:
                    candidate_dirs.append(attempts[-1])
        for prev_dir in candidate_dirs:
            mod_root = prev_dir / "module_runs"
            if not mod_root.exists():
                continue
            for task_dir in sorted(mod_root.iterdir()):
                wr = self._read_json_if_exists(task_dir / "worker_result.json")
                if not isinstance(wr, dict):
                    continue
                role = str(wr.get("role") or ROLE_WORKER)
                ce = wr.get("counter_evidence")
                if (
                    role in COUNTER_EVIDENCE_ROLES
                    and isinstance(ce, dict)
                    and (ce.get("has_regression_or_anomaly") or ce.get("observations"))
                ):
                    found.append(
                        {
                            "source_path": str(task_dir / "worker_result.json"),
                            "role": role,
                            "counter_evidence": ce,
                        }
                    )
        return found

    def _daemon_cluster_exec(
        self,
        *,
        nodes: list[str],
        case_id: str,
        run_tag: str,
        engine_log_dir: Path,
        action: str = "cleanup_and_probe",
    ) -> dict[str, Any]:
        """Injected `wave_scheduler.ClusterExecFn` backed by synthetic `FakeNodeState`."""
        _ = (case_id, action)
        return self.cleanup_nodes(nodes, run_tag=run_tag, engine_log_dir=engine_log_dir)

    def _daemon_formal_exec(
        self,
        *,
        case_dir: Path,
        bundle_dir: Path,
        run_dir: Path,
        launch_script: Path,
        bench_script: Path,
        manifest: dict[str, Any],
        commit_c: str,
        run_id: str,
        run_tag: str,
        nodes: list[str],
        physical_device_count: int,
        env: dict[str, str],
    ) -> dict[str, Any]:
        """Injected `daemon.FormalExecFn` running purely local 6-step formal artifacts."""
        _ = (launch_script, bench_script, nodes, physical_device_count)
        spec = self._read_json_if_exists(case_dir / "case_spec.json", {}) or {}
        locked_op = manifest.get("locked_operating_point") or {}
        concurrency = int(locked_op.get("candidate_concurrency") or 16)

        is_y0 = run_dir.name == "y0_run"
        if is_y0:
            tps = float(self.y0_throughput)
            should_crash = False
        else:
            round_id = int(manifest.get("round") or 1)
            tps = self._throughput_for_round(round_id)
            should_crash = False
            if self.s4_crash_once:
                self.s4_crash_once = False
                should_crash = True

        res = self.run_formal_six_step_sim(
            bundle_dir,
            run_dir,
            spec=spec,
            commit_c=commit_c,
            tok_s_per_unit=tps,
            concurrency=concurrency,
            run_id=run_id,
            crash=should_crash,
            disable_client_warmup=True,
            skip_cleanup=True,  # daemon's finally runs wave_scheduler cleanup & quarantine
            env_override=env,
        )
        if should_crash:
            raise RuntimeError(res.get("error") or "synthetic engine crash during S4_FORMAL")
        return res

    def _daemon_remote_probe(
        self,
        *,
        case_dir: Path,
        run_dir: Path,
        run_tag: str,
        nodes: list[str],
        in_flight: dict[str, Any],
    ) -> dict[str, Any]:
        """Injected `daemon.RemoteProbeFn` querying `self.remote_processes`."""
        _ = (case_dir, run_dir, nodes, in_flight)
        proc = self.remote_processes.get(run_tag)
        if proc is None:
            return {"alive": False, "healthy": False}
        if proc.alive:

            def _wait_fn() -> None:
                self.wait_reattached_calls.append(run_tag)
                proc.alive = False
                proc.exit_code = 0

            return {"alive": True, "healthy": not proc.crashed, "wait_fn": _wait_fn}
        return {"alive": False, "healthy": False}

    def _daemon_backend_runner(self, request: dict[str, Any]) -> SessionResult:
        """Injected `agent_runner.BackendRunner` servicing all 7 roles for real `rsi.daemon`."""
        case_dir = Path(request["case_dir"])
        role = str(request["role"])
        tier = str(request["tier"])
        task_id = str(request["task_id"])
        resume_id = request.get("resume_id")
        env = dict(request.get("env") or {})
        output_paths = [Path(p) for p in (request.get("output_paths") or [])]
        prompt_text = str(request.get("prompt_text") or "")
        envelope_path_raw = request.get("envelope_path")
        envelope_path = Path(envelope_path_raw) if envelope_path_raw else None
        followup_attempt = int(request.get("followup_attempt") or 0)

        stage_match = _STAGE_LINE_RE.search(prompt_text)
        stage = stage_match.group(1) if stage_match else ""
        if not stage and envelope_path and envelope_path.exists():
            env_text = envelope_path.read_text(encoding="utf-8")
            sm = _STAGE_LINE_RE.search(env_text)
            if sm:
                stage = sm.group(1)

        allowed_nodes = [n for n in env.get(ENV_ALLOWED_NODES, "").split(",") if n]
        worktree_raw = env.get(ENV_WORKTREE, "")
        worktree = Path(worktree_raw) if worktree_raw else None
        session_id = self._next_session_id(role, task_id, resume_id)

        # Support synthetic empty-tool-call exit 0 testing (TC-36)
        empty_key = task_id if task_id in self.empty_tool_exits_by_key else role
        remaining_empty = self.empty_tool_exits_by_key.get(empty_key, 0)
        seen_empty = self._empty_exit_seen.get(empty_key, 0)
        if seen_empty < remaining_empty:
            self._empty_exit_seen[empty_key] = seen_empty + 1
            self.invocations.append(
                AgentInvocationRecord(
                    role=role,
                    tier=tier,
                    task_id=task_id,
                    stage=stage,
                    resume_id=resume_id,
                    session_id=session_id,
                    allowed_nodes=allowed_nodes,
                    worktree=worktree,
                    envelope_path=envelope_path,
                    inline_context=prompt_text,
                    env=env,
                    tool_calls_count=0,
                    status="COMPLETED",
                    artifacts_ready=False,
                    is_resume_followup=followup_attempt > 0,
                    prompt_text=prompt_text,
                    followup_attempt=followup_attempt,
                )
            )
            return SessionResult(
                session_id=session_id,
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=0,
                artifacts_ready=False,
                error=None,
                duration_s=0.01,
            )

        # Custom override hooks take precedence when registered by a test
        if task_id in self._task_handlers:
            custom_res = self._task_handlers[task_id](request)
            return self._record_daemon_invocation(
                request=request,
                stage=stage,
                session_id=session_id,
                allowed_nodes=allowed_nodes,
                worktree=worktree,
                envelope_path=envelope_path,
                prompt_text=prompt_text,
                followup_attempt=followup_attempt,
                raw_outcome=custom_res,
                output_paths=output_paths,
            )
        if role in self._role_handlers:
            custom_res = self._role_handlers[role](request)
            return self._record_daemon_invocation(
                request=request,
                stage=stage,
                session_id=session_id,
                allowed_nodes=allowed_nodes,
                worktree=worktree,
                envelope_path=envelope_path,
                prompt_text=prompt_text,
                followup_attempt=followup_attempt,
                raw_outcome=custom_res,
                output_paths=output_paths,
            )

        outcome = self._dispatch_default_daemon_task(
            case_dir=case_dir,
            role=role,
            task_id=task_id,
            stage=stage,
            env=env,
            worktree=worktree,
            output_paths=output_paths,
            prompt_text=prompt_text,
            envelope_path=envelope_path,
        )
        return self._record_daemon_invocation(
            request=request,
            stage=stage,
            session_id=session_id,
            allowed_nodes=allowed_nodes,
            worktree=worktree,
            envelope_path=envelope_path,
            prompt_text=prompt_text,
            followup_attempt=followup_attempt,
            raw_outcome=outcome,
            output_paths=output_paths,
        )

    def _record_daemon_invocation(
        self,
        *,
        request: dict[str, Any],
        stage: str,
        session_id: str,
        allowed_nodes: list[str],
        worktree: Path | None,
        envelope_path: Path | None,
        prompt_text: str,
        followup_attempt: int,
        raw_outcome: Any,
        output_paths: list[Path],
    ) -> SessionResult:
        if isinstance(raw_outcome, SessionResult):
            res = raw_outcome
        else:
            d = raw_outcome if isinstance(raw_outcome, dict) else {}
            status = str(d.get("status", "COMPLETED"))
            exit_code = int(d.get("exit_code", 0 if status == "COMPLETED" else 1))
            tool_calls = int(d.get("tool_calls_count", 2))
            ready = d.get("artifacts_ready")
            if ready is None:
                ready = all(p.exists() for p in output_paths) if output_paths else True
            res = SessionResult(
                session_id=str(d.get("session_id") or session_id),
                status="COMPLETED" if status == "COMPLETED" else "FAILED",
                exit_code=exit_code,
                tool_calls_count=tool_calls,
                artifacts_ready=bool(ready),
                error=d.get("error"),
                duration_s=float(d.get("duration_s", 0.01)),
            )

        self.invocations.append(
            AgentInvocationRecord(
                role=str(request["role"]),
                tier=str(request["tier"]),
                task_id=str(request["task_id"]),
                stage=stage,
                resume_id=request.get("resume_id"),
                session_id=res.session_id,
                allowed_nodes=allowed_nodes,
                worktree=worktree,
                envelope_path=envelope_path,
                inline_context=prompt_text,
                env=dict(request.get("env") or {}),
                tool_calls_count=res.tool_calls_count,
                status=res.status,
                artifacts_ready=res.artifacts_ready,
                is_resume_followup=followup_attempt > 0,
                prompt_text=prompt_text,
                followup_attempt=followup_attempt,
            )
        )
        return res

    def _dispatch_default_daemon_task(
        self,
        *,
        case_dir: Path,
        role: str,
        task_id: str,
        stage: str,
        env: dict[str, str],
        worktree: Path | None,
        output_paths: list[Path],
        prompt_text: str,
        envelope_path: Path | None,
    ) -> dict[str, Any]:
        spec = self._read_json_if_exists(case_dir / "case_spec.json", {}) or {}
        loop_state = self._read_json_if_exists(case_dir / "loop_state.json", {}) or {}
        round_id, attempt_id = self._parse_round_attempt(task_id)
        round_dir = case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"

        # --- S1_PREPARE tasks ---
        if task_id == "s1_profiler":
            return self._default_profiler(case_dir, S1_PREPARE, {"extra": {}, "task_id": task_id})

        if task_id == "s1_architect":
            return self._default_architect(case_dir, S1_PREPARE, {"extra": {}, "task_id": task_id})

        if task_id == "s1_e2e_y0":
            y0_dir = case_dir / "y0_bundle"
            y0_dir.mkdir(parents=True, exist_ok=True)
            subset_lock = make_accuracy_subset_lock()
            write_json(case_dir / "accuracy_subset_lock.json", subset_lock)

            if self.boot_crash_mode == "not_runnable":
                write_json(
                    y0_dir / "boot_probe_result.json",
                    {
                        "y0_status": Y0_NOT_RUNNABLE,
                        "not_runnable": True,
                        "crashed": False,
                        "reason": "Target model architecture not implemented in base engine",
                    },
                )
                write_handoff_bundle(
                    y0_dir,
                    bundle_type="y0_bundle",
                    case_id=case_dir.name,
                    round_id=0,
                    attempt_id=1,
                    commit_sha=self.base_commit,
                    y0_status=Y0_NOT_RUNNABLE,
                    candidate_concurrency=16,
                    baseline_concurrency=16,
                )
                return {"tool_calls_count": 3, "artifacts_ready": True}

            if self.boot_crash_mode == "boot_fix":
                write_json(
                    y0_dir / "boot_probe_result.json",
                    {
                        "y0_status": "BOOT_CRASH",
                        "crashed": True,
                        "boot_failed": True,
                        "error": "Synthetic original engine boot crash in S1",
                    },
                )
                return {
                    "status": "FAILED",
                    "exit_code": 1,
                    "tool_calls_count": 2,
                    "artifacts_ready": False,
                    "error": "Original engine boot crashed",
                }

            write_accuracy_jsonl(
                case_dir / "accuracy" / "frozen_base.jsonl",
                subset_lock,
                subset_ids=subset_lock["full_subset_ids"],
                correct_ratio=1.0,
            )
            write_json(
                y0_dir / "boot_probe_result.json",
                {"y0_status": Y0_RUNNABLE, "crashed": False, "boot_failed": False},
            )
            write_handoff_bundle(
                y0_dir,
                bundle_type="y0_bundle",
                case_id=case_dir.name,
                round_id=0,
                attempt_id=1,
                commit_sha=self.base_commit,
                y0_status=Y0_RUNNABLE,
                candidate_concurrency=16,
                baseline_concurrency=16,
            )
            return {"tool_calls_count": 4, "artifacts_ready": True}

        if task_id == "s1_e2e_boot_fix":
            y0_dir = case_dir / "y0_bundle"
            y0_dir.mkdir(parents=True, exist_ok=True)
            subset_lock = self._read_json_if_exists(case_dir / "accuracy_subset_lock.json")
            if not isinstance(subset_lock, dict):
                subset_lock = make_accuracy_subset_lock()
                write_json(case_dir / "accuracy_subset_lock.json", subset_lock)
            commit_fix = commit_local_git_patch(
                self.engine_repo,
                "s1_boot_fix.py",
                "# Minimal semantically equivalent S1 boot_fix\nBOOT_FIX_APPLIED = True\n",
                "Apply minimal semantically equivalent S1 boot_fix",
            )
            write_accuracy_jsonl(
                case_dir / "accuracy" / "frozen_base.jsonl",
                subset_lock,
                subset_ids=subset_lock["full_subset_ids"],
                correct_ratio=1.0,
            )
            write_json(
                y0_dir / "boot_probe_result.json",
                {"y0_status": Y0_RUNNABLE, "crashed": False, "boot_failed": False},
            )
            write_json(
                y0_dir / "meta_and_git.json",
                {
                    "schema_version": "rsi.meta_and_git.v1",
                    "case_id": case_dir.name,
                    "commit_c": commit_fix,
                    "commit_sha": commit_fix,
                    "recorded_at": utc_now_iso(),
                },
            )
            write_handoff_bundle(
                y0_dir,
                bundle_type="y0_bundle",
                case_id=case_dir.name,
                round_id=0,
                attempt_id=1,
                commit_sha=commit_fix,
                y0_status=Y0_RUNNABLE,
                boot_fix_applied={
                    "applied": True,
                    "summary": "Minimal semantically equivalent boot fix (zero perf tuning)",
                },
                candidate_concurrency=16,
                baseline_concurrency=16,
            )
            return {"tool_calls_count": 4, "artifacts_ready": True}

        if task_id == "s1_sizing":
            return self._default_sizing(case_dir, S1_PREPARE, {"extra": {}, "task_id": task_id})

        # --- AUDITOR (S1 boot_fix audit & S4 post-run audit) ---
        if role == ROLE_AUDITOR:
            run_dir = output_paths[0].parent if output_paths else (case_dir / "y0_bundle")
            meta = self._read_json_if_exists(run_dir / "meta_and_git.json", {}) or {}
            manifest = self._read_json_if_exists(run_dir / "handoff_manifest.json", {}) or {}
            commit_c = str(
                meta.get("commit_c")
                or meta.get("commit_sha")
                or manifest.get("commit_sha")
                or self.base_commit
            )
            verdict = self.auditor_verdicts.pop(0) if self.auditor_verdicts else "PASS"

            source_text = prompt_text
            if envelope_path and envelope_path.exists():
                source_text = envelope_path.read_text(encoding="utf-8")
            tok_m = _AUDIT_TOKEN_RE.search(source_text)
            if not tok_m:
                tok_m = re.search(r"One-time audit token:\s*(\S+)", source_text)
            audit_token = tok_m.group(1) if tok_m else ""

            self.cli_history.append(
                [
                    "python3",
                    "-m",
                    "rsi",
                    "audit-sign",
                    "--case",
                    case_dir.name,
                    "--run-dir",
                    str(run_dir),
                    "--verdict",
                    verdict,
                    "--audit-token",
                    audit_token,
                ]
            )

            if self.custom_auditor_sign_fn is not None:
                self.custom_auditor_sign_fn(
                    case_dir=case_dir,
                    run_dir=run_dir,
                    commit_c=commit_c,
                    verdict=verdict,
                    audit_token=audit_token,
                )
                return {
                    "tool_calls_count": 2,
                    "artifacts_ready": (run_dir / "audit_receipt.json").exists(),
                }

            case_instance_id = str(loop_state.get("case_instance_id") or "")
            token_hash = ""
            if audit_token and case_instance_id:
                token_hash = state_store.issue_or_consume_audit_token(
                    self.seal_root,
                    case_instance_id,
                    action="consume",
                    run_dir=str(run_dir),
                    commit_c=commit_c,
                    token=audit_token,
                )
            files_sha256: dict[str, str] = {}
            for fn in (
                "meta_and_git.json",
                "run_invocation.json",
                "pre_score_cache_zero.json",
                "handoff_manifest.json",
                "engine_launch.sh",
                "client_bench.sh",
            ):
                fp = run_dir / fn
                if fp.is_file():
                    files_sha256[fn] = sha256_file(fp)
            if (run_dir / "client_raw").is_dir():
                for fp in sorted((run_dir / "client_raw").rglob("*")):
                    if fp.is_file():
                        files_sha256[fp.relative_to(run_dir).as_posix()] = sha256_file(fp)

            write_json(
                run_dir / "audit_receipt.json",
                {
                    "schema_version": "rsi.audit_receipt.v1",
                    "case_id": case_dir.name,
                    "case_instance_id": case_instance_id,
                    "run_dir": str(run_dir.relative_to(case_dir)),
                    "commit_c": commit_c.lower(),
                    "verdict": verdict,
                    "files_sha256": files_sha256,
                    "token_sha256": token_hash,
                    "notes_excerpt": f"Zero-memory independent audit verdict: {verdict}",
                    "notes": f"Zero-memory independent audit verdict: {verdict}",
                    "signed_at": utc_now_iso(),
                },
            )
            return {"tool_calls_count": 2, "artifacts_ready": True}

        # --- IO_SCRIBE (S2 round context brief & S3/S4 failure scribe) ---
        if role == ROLE_IO_SCRIBE:
            brief_path = output_paths[0] if output_paths else (round_dir / "round_context_brief.md")
            counter_evs = self._collect_prior_counter_evidences(case_dir, round_id, attempt_id)
            lines = [
                f"# Round Context Brief (io_scribe) r{round_id}/attempt_{attempt_id}",
                "",
                f"- task_id: `{task_id}`",
                f"- stage: `{stage}`",
            ]
            if counter_evs:
                lines.append("")
                lines.append("## Counter Evidence")
                for item in counter_evs:
                    lines.append(
                        f"- `{item['source_path']}` (role={item['role']}): "
                        f"{json.dumps(item['counter_evidence'], ensure_ascii=False)}"
                    )
            if prompt_text:
                lines.append("")
                lines.append("## Distilled Excerpt")
                marker = "## Inline Context"
                excerpt = (
                    prompt_text[prompt_text.find(marker) :]
                    if marker in prompt_text
                    else prompt_text
                )
                lines.append(excerpt[:2048])
            brief_path.parent.mkdir(parents=True, exist_ok=True)
            brief_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            return {"tool_calls_count": 2, "artifacts_ready": True}

        # --- S2_OPTIMIZE: architect_plan ---
        if task_id.endswith("_architect_plan"):
            s2_mode = str(loop_state.get("s2_mode") or S2_MODE_DEV_OPT)
            if self.round_intents:
                idx = max(0, min(round_id - 1, len(self.round_intents) - 1))
                round_intent = self.round_intents[idx]
            elif loop_state.get("y0_status") == Y0_NOT_RUNNABLE:
                round_intent = INTENT_BRINGUP
            else:
                round_intent = INTENT_PERF_OPT

            working_trunk = loop_state.get("working_trunk")
            best_champ = loop_state.get("best_champion")
            if isinstance(working_trunk, dict) and working_trunk.get("commit"):
                base_trunk = {
                    "pointer_type": "working_trunk",
                    "commit_sha": str(working_trunk["commit"]),
                    "tok_s_per_unit": float(working_trunk.get("tok_s_per_unit", 0.0) or 0.0),
                    "rationale": "Architect autonomously continues from working_trunk trajectory.",
                }
            elif isinstance(best_champ, dict) and best_champ.get("commit"):
                base_trunk = {
                    "pointer_type": "best_champion",
                    "commit_sha": str(best_champ["commit"]),
                    "tok_s_per_unit": float(best_champ.get("tok_s_per_unit", 0.0) or 0.0),
                    "rationale": "Initialize from best_champion.",
                }
            else:
                base_trunk = {
                    "pointer_type": "initial_base",
                    "commit_sha": str(
                        (spec.get("target") or {}).get("base_commit") or self.base_commit
                    ),
                    "tok_s_per_unit": 0.0,
                    "rationale": "Initial architecture_bringup from base_commit.",
                }

            pixelwise_exact = round_intent != INTENT_BRINGUP
            wave_task_id = f"r{round_id}_a{attempt_id}_t01"
            manifest = {
                "schema_version": "rsi.wave_manifest.v1",
                "case_id": case_dir.name,
                "round": round_id,
                "attempt": attempt_id,
                "s2_mode": s2_mode,
                "round_intent": round_intent,
                "base_trunk": base_trunk,
                "tasks": [
                    {
                        "task_id": wave_task_id,
                        "role": self.worker_task_role,
                        "tier": TIER_MEDIUM,
                        "status": "PENDING",
                        "node_count_requested": 1,
                        "pixelwise_exact": pixelwise_exact,
                        "activation_proof": dict(_DEFAULT_ACTIVATION_PROOF),
                        "kb_domains": ["decode"],
                        "kb_ids": [],
                    }
                ],
                "created_at": utc_now_iso(),
            }
            manifest_path = output_paths[0] if output_paths else (round_dir / "wave_manifest.json")
            write_json(manifest_path, manifest)
            return {"tool_calls_count": 3, "artifacts_ready": True}

        # --- S2_OPTIMIZE: worker / profiler wave task ---
        if role in (ROLE_WORKER, ROLE_PROFILER) and stage == S2_OPTIMIZE:
            task_run_dir = round_dir / "module_runs" / task_id
            engine_logs_dir = task_run_dir / "engine_logs"
            engine_logs_dir.mkdir(parents=True, exist_ok=True)

            wave_manifest = self._read_json_if_exists(round_dir / "wave_manifest.json", {}) or {}
            task_entry = next(
                (t for t in (wave_manifest.get("tasks") or []) if str(t.get("task_id")) == task_id),
                {},
            )
            pixelwise_exact = bool(task_entry.get("pixelwise_exact", True))
            proof_spec = task_entry.get("activation_proof") or dict(_DEFAULT_ACTIVATION_PROOF)

            commit_repo = (
                worktree
                if (worktree is not None and (worktree / ".git").exists())
                else self.engine_repo
            )
            commit_sha = commit_local_git_patch(
                commit_repo,
                f"opt_{task_id}.py",
                f"# Synthetic optimization for {task_id}\nOPTIMIZED = True\n",
                f"Implement {task_id}",
            )

            (engine_logs_dir / "engine.log").write_text(
                f"[{task_id}] ACTIVATION_HIT=128 FALLBACK_TRIGGERED=0\n",
                encoding="utf-8",
            )
            write_json(
                task_run_dir / "launch_delta.json",
                {"task_id": task_id, "env_delta": {f"OPT_{task_id.upper()}": "1"}, "cli_args": []},
            )

            acc_min_summary: dict[str, Any] | None = None
            if not pixelwise_exact:
                subset_lock = (
                    self._read_json_if_exists(case_dir / "accuracy_subset_lock.json")
                    or make_accuracy_subset_lock()
                )
                min_ids = subset_lock.get("min_subset_ids") or [
                    q["question_id"] for q in subset_lock["questions"][:10]
                ]
                write_accuracy_jsonl(
                    task_run_dir / "accuracy_min.jsonl",
                    subset_lock,
                    subset_ids=min_ids,
                    correct_ratio=0.90,
                )
                acc_min_summary = {
                    "passed": True,
                    "baseline_score": 0.90,
                    "candidate_score": 0.90,
                    "subset_size": len(min_ids),
                }

            ce_payload: dict[str, Any] | None = None
            if self.counter_evidences and role in COUNTER_EVIDENCE_ROLES:
                ce_payload = self.counter_evidences.pop(0)

            write_json(
                task_run_dir / "worker_result.json",
                {
                    "schema_version": "rsi.worker_result.v1",
                    "task_id": task_id,
                    "role": role,
                    "status": "PASSED",
                    "result_commit_sha": commit_sha,
                    "pixelwise_exact": pixelwise_exact,
                    "activation_verified": True,
                    "activation_hits": 128,
                    "fallback_count": 0,
                    "activation_proof": proof_spec,
                    "accuracy_min_summary": acc_min_summary,
                    "performance_summary": {
                        "baseline_tok_s_per_unit": self.y0_throughput,
                        "candidate_tok_s_per_unit": self._throughput_for_round(round_id),
                        "gain_pct": 10.0,
                    },
                    "counter_evidence": ce_payload,
                },
            )
            return {"tool_calls_count": 4, "artifacts_ready": True}

        # --- S2_OPTIMIZE: sizing_online ---
        if task_id.endswith("_sizing_online"):
            state_path = case_dir / "sizing_model_state.json"
            state = self._read_json_if_exists(state_path) or {
                "schema_version": "rsi.sizing_model_state.v1",
                "case_id": case_dir.name,
                "calibration_residuals": [],
            }
            state["last_online_round"] = round_id
            state["updated_at"] = utc_now_iso()
            write_json(state_path, state)
            return {"tool_calls_count": 2, "artifacts_ready": True}

        # --- S2_OPTIMIZE: architect_review ---
        if task_id.endswith("_architect_review"):
            wm_path = round_dir / "wave_manifest.json"
            wm = self._read_json_if_exists(wm_path, {}) or {}
            for task in wm.get("tasks") or []:
                tid = str(task.get("task_id", ""))
                wr = self._read_json_if_exists(
                    round_dir / "module_runs" / tid / "worker_result.json"
                )
                if isinstance(wr, dict) and str(wr.get("status", "")).upper() in {"PASS", "PASSED"}:
                    task["status"] = "APPROVED_FOR_S3"
            write_json(wm_path, wm)
            return {"tool_calls_count": 2, "artifacts_ready": True}

        # --- S3_INTEGRATE: s3_merge ---
        if task_id.endswith("_s3_merge"):
            s3_dir = round_dir / "s3_bundle"
            (s3_dir / "engine_logs").mkdir(parents=True, exist_ok=True)
            (s3_dir / "client_raw").mkdir(parents=True, exist_ok=True)
            wm = self._read_json_if_exists(round_dir / "wave_manifest.json", {}) or {}
            approved_ids = [
                str(t["task_id"])
                for t in (wm.get("tasks") or [])
                if str(t.get("status", "")).upper() in {"APPROVED_FOR_S3", "PASSED"}
            ]
            commit_c = commit_local_git_patch(
                self.engine_repo,
                f"s3_merge_r{round_id}_a{attempt_id}.py",
                f"# Merged S3 bundle r{round_id} a{attempt_id}\nTASKS = {approved_ids!r}\n",
                f"Merge S3 bundle r{round_id} a{attempt_id}",
            )

            subset_lock = (
                self._read_json_if_exists(case_dir / "accuracy_subset_lock.json")
                or make_accuracy_subset_lock()
            )
            full_ids = subset_lock.get("full_subset_ids") or [
                q["question_id"] for q in subset_lock["questions"]
            ]
            corr_ratio = 0.90 if loop_state.get("y0_status") == Y0_NOT_RUNNABLE else 1.0
            write_accuracy_jsonl(
                s3_dir / "full_accuracy.jsonl",
                subset_lock,
                subset_ids=full_ids,
                correct_ratio=corr_ratio,
            )

            if self.s3_activation_fail_once:
                self.s3_activation_fail_once = False
                padding = ""
                if self.s3_failure_log_bytes > 0:
                    line = "INFO [engine] synthetic verbose trace line for s3 diagnostics\n"
                    repeats = (self.s3_failure_log_bytes // len(line)) + 1
                    padding = line * repeats
                (s3_dir / "engine_logs" / "engine.log").write_text(
                    padding + "ACTIVATION_HIT=0 FALLBACK_TRIGGERED=64\n",
                    encoding="utf-8",
                )
            else:
                (s3_dir / "engine_logs" / "engine.log").write_text(
                    "ACTIVATION_HIT=128 FALLBACK_TRIGGERED=0\n",
                    encoding="utf-8",
                )

            write_handoff_bundle(
                s3_dir,
                bundle_type="s3_bundle",
                case_id=case_dir.name,
                round_id=round_id,
                attempt_id=attempt_id,
                commit_sha=commit_c,
                merged_task_ids=approved_ids or [f"r{round_id}_a{attempt_id}_t01"],
                candidate_concurrency=16,
                baseline_concurrency=16,
                selection_method="abba_direct",
                activation_proofs=[dict(_DEFAULT_ACTIVATION_PROOF)],
            )
            return {"tool_calls_count": 4, "artifacts_ready": True}

        # --- S3_INTEGRATE: sizing_s3 ---
        if task_id.endswith("_sizing_s3"):
            plan = (
                self.sizing_plans.pop(0)
                if self.sizing_plans
                else {
                    "c_star": 16,
                    "predicted_tok_s_per_unit": self._throughput_for_round(round_id),
                    "abba_sla_met": True,
                    "narrow_sweep_grid": [8, 12, 16, 20, 24],
                }
            )
            self._active_sizing_plan = dict(plan)
            c_star = int(plan.get("c_star", 16))
            pred_tps = float(
                plan.get("predicted_tok_s_per_unit", self._throughput_for_round(round_id))
            )
            rec_path = (
                output_paths[0] if output_paths else (round_dir / "sizing_recommendation.json")
            )
            write_json(
                rec_path,
                {
                    "schema_version": "rsi.sizing_recommendation.v1",
                    "round": round_id,
                    "attempt": attempt_id,
                    "recommended_operating_point": {
                        "concurrency_c_star": c_star,
                        "predicted_tok_s_per_unit": pred_tps,
                        "pool_config": {"tp": 8, "dp": 4},
                    },
                    "narrow_sweep_grid": list(plan.get("narrow_sweep_grid", [8, 12, 16, 20, 24])),
                    "created_at": utc_now_iso(),
                },
            )
            return {"tool_calls_count": 2, "artifacts_ready": True}

        # --- S3_INTEGRATE: s3_abba ---
        if task_id.endswith("_s3_abba"):
            s3_dir = round_dir / "s3_bundle"
            sizing_rec = (
                self._read_json_if_exists(round_dir / "sizing_recommendation.json", {}) or {}
            )
            rop = sizing_rec.get("recommended_operating_point") or {}
            plan = self._active_sizing_plan or {}
            c_star = int(rop.get("concurrency_c_star", plan.get("c_star", 16)))
            pred_tps = float(
                rop.get("predicted_tok_s_per_unit", self._throughput_for_round(round_id))
            )
            observed_tps = float(plan.get("abba_observed_tps", pred_tps))
            sla_met = bool(plan.get("abba_sla_met", True))
            pred_accurate = plan.get("abba_prediction_accurate")

            self.s3_probed_concurrencies.append(c_star)

            err_pct = (
                round(abs(observed_tps - pred_tps) / pred_tps * 100.0, 4) if pred_tps > 0 else 0.0
            )
            point_metrics = (
                {"ttft_ms": 320.0, "itl_ms": 12.0, "tpot_ms": 12.0, "error_rate": 0.0}
                if sla_met
                else {"ttft_ms": 3500.0, "itl_ms": 80.0, "tpot_ms": 80.0, "error_rate": 0.0}
            )
            verdict_doc: dict[str, Any] = {
                "schema_version": "rsi.abba_verdict.v1",
                "recommended_concurrency": c_star,
                "concurrency": c_star,
                "selected_concurrency": c_star,
                "selection_method": "abba_direct",
                "abba_verified": sla_met and (pred_accurate is not False),
                "passed": sla_met and (pred_accurate is not False),
                "sweep_triggered": False,
                "sla_met": sla_met,
                "sla_satisfied": sla_met,
                "measured_tok_s_per_unit": observed_tps,
                "candidate_tok_s_per_unit": observed_tps,
                "metrics": point_metrics,
                "sizing_error_pct": err_pct,
                "probed_points": [
                    {
                        "concurrency": c_star,
                        "tok_s_per_unit": observed_tps,
                        "sla_met": sla_met,
                        "metrics": point_metrics,
                        "point_role": "abba",
                    }
                ],
            }
            if pred_accurate is not None:
                verdict_doc["prediction_accurate"] = bool(pred_accurate)

            write_json(s3_dir / "abba_verdict.json", verdict_doc)
            return {"tool_calls_count": 3, "artifacts_ready": True}

        # --- S3_INTEGRATE: s3_narrow_sweep (Exception 9 fallback) ---
        if task_id.endswith("_s3_narrow_sweep"):
            s3_dir = round_dir / "s3_bundle"
            abba = self._read_json_if_exists(s3_dir / "abba_verdict.json", {}) or {}
            plan = self._active_sizing_plan or {}
            c_star = int(abba.get("recommended_concurrency", plan.get("c_star", 16)))
            sweep_points = list(
                plan.get(
                    "sweep_points",
                    [
                        {
                            "concurrency": max(4, c_star - 4),
                            "tok_s_per_unit": self._throughput_for_round(round_id),
                            "sla_met": True,
                        },
                        {
                            "concurrency": max(2, c_star - 8),
                            "tok_s_per_unit": self._throughput_for_round(round_id) * 0.85,
                            "sla_met": True,
                        },
                    ],
                )
            )
            normalized_sweep_pts: list[dict[str, Any]] = []
            for pt in sweep_points:
                pt_copy = dict(pt)
                if "metrics" not in pt_copy:
                    pt_sla = bool(pt_copy.get("sla_met", True))
                    pt_copy["metrics"] = (
                        {"ttft_ms": 320.0, "itl_ms": 12.0, "tpot_ms": 12.0, "error_rate": 0.0}
                        if pt_sla
                        else {"ttft_ms": 3500.0, "itl_ms": 80.0, "tpot_ms": 80.0, "error_rate": 0.0}
                    )
                normalized_sweep_pts.append(pt_copy)
                self.s3_probed_concurrencies.append(int(pt_copy["concurrency"]))
            sweep_points = normalized_sweep_pts

            abba["narrow_sweep_results"] = sweep_points
            abba["probed_points"] = [
                {
                    "concurrency": c_star,
                    "tok_s_per_unit": float(abba.get("measured_tok_s_per_unit", 0.0)),
                    "sla_met": bool(abba.get("sla_met", False)),
                    "point_role": "c_star",
                },
                *[
                    {
                        "concurrency": int(pt["concurrency"]),
                        "tok_s_per_unit": float(pt["tok_s_per_unit"]),
                        "sla_met": bool(pt.get("sla_met", False)),
                        "point_role": "narrow_sweep",
                    }
                    for pt in sweep_points
                ],
            ]
            abba["sweep_triggered"] = True
            abba["abba_verified"] = True
            abba["passed"] = True
            write_json(s3_dir / "abba_verdict.json", abba)
            return {"tool_calls_count": 3, "artifacts_ready": True}

        # --- S3/S4 failure_receipt ---
        if task_id.endswith("_failure_receipt"):
            receipt_path = output_paths[0] if output_paths else (round_dir / "failure_receipt.json")
            brief_path = round_dir / "round_context_brief.md"
            summary = (
                brief_path.read_text(encoding="utf-8") if brief_path.exists() else prompt_text[:500]
            )
            combined_diag = f"{prompt_text}\n{summary}"
            gate_match = re.search(r"(G\d{2}_[A-Z0-9_]+)", combined_diag)
            if gate_match:
                gate_code = gate_match.group(1)
            else:
                low = combined_diag.lower()
                s4_audit = self._read_json_if_exists(round_dir / "s4_run" / "audit_receipt.json")
                if "auditor rejected" in low or (
                    isinstance(s4_audit, dict)
                    and str(s4_audit.get("verdict", "")).upper() == "REJECT"
                ):
                    gate_code = G16_AUDITOR_REJECTED
                elif "activation" in low or "fallback" in low:
                    gate_code = G13_ACTIVATION_PROOF_UNMET
                else:
                    gate_code = "G15_FORMAL_CONTRACT_VIOLATION"
            evidence_paths = [
                str(p.relative_to(case_dir))
                for p in (
                    round_dir / "s3_bundle" / "engine_logs",
                    round_dir / "s4_run" / "engine_logs",
                    brief_path,
                )
                if p.exists()
            ]
            write_json(
                receipt_path,
                {
                    "schema_version": "rsi.failure_receipt.v1",
                    "case_id": case_dir.name,
                    "round": round_id,
                    "attempt": attempt_id,
                    "failed_stage": stage or S3_INTEGRATE,
                    "triggered_gate_id": gate_code,
                    "failure_category": (
                        "ACTIVATION_MISSING"
                        if gate_code == G13_ACTIVATION_PROOF_UNMET
                        else "AUDITOR_REJECT"
                        if gate_code == G16_AUDITOR_REJECTED
                        else "RUNTIME_CRASH"
                    ),
                    "io_scribe_summary": summary,
                    "evidence_paths": evidence_paths,
                    "suspected_task_ids": [f"r{round_id}_a{attempt_id}_t01"],
                    "recommended_debug_focus": summary[:300],
                    "created_at": utc_now_iso(),
                },
            )
            return {"tool_calls_count": 2, "artifacts_ready": True}

        return {"tool_calls_count": 1, "artifacts_ready": True}

    def make_daemon_hooks(
        self,
        *,
        heartbeat_timeout_s: float | None = None,
        max_followups: int = 2,
    ) -> Any:
        """Build a real `rsi.daemon.DaemonHooks` wired to this local sandbox."""
        from rsi.daemon import DaemonHooks

        return DaemonHooks(
            backend_runner=self._daemon_backend_runner,
            cluster_exec_fn=self._daemon_cluster_exec,
            formal_exec_fn=self._daemon_formal_exec,
            remote_probe_fn=self._daemon_remote_probe,
            engine_repo=self.engine_repo,
            heartbeat_timeout_s=heartbeat_timeout_s,
            max_followups=max_followups,
        )
