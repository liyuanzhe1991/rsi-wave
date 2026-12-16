"""Five-stage pure-Python RSI microkernel orchestration daemon."""

from __future__ import annotations

import asyncio
import hashlib
import importlib
import importlib.util
import inspect
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from rsi import agent_runner, paths, state_store, verifier, wave_scheduler
from rsi.contracts import (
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
    G03_CASE_STOPPED_BY_USER,
    G12_POSTRUN_DEVICE_NOT_IDLE,
    G13_ACTIVATION_PROOF_UNMET,
    G14_ACCURACY_OR_TAU_FAILED,
    G15_FORMAL_CONTRACT_VIOLATION,
    G16_AUDITOR_REJECTED,
    INLINE_CONTEXT_MAX_BYTES,
    INTENT_BRINGUP,
    INTENT_PERF_OPT,
    ROLE_ARCHITECT,
    ROLE_AUDITOR,
    ROLE_E2E,
    ROLE_IO_SCRIBE,
    ROLE_PROFILER,
    ROLE_SIZING,
    ROLE_TIERS,
    ROLE_WORKER,
    S0_CONTRACT,
    S1_PREPARE,
    S2_MODE_DEBUG_FIX,
    S2_MODE_DEV_OPT,
    S2_OPTIMIZE,
    S3_INTEGRATE,
    S4_FORMAL,
    Y0_NOT_RUNNABLE,
    Y0_READY,
    Y0_RUNNABLE,
    AccuracyGateResult,
    ActivationProofResult,
    BundleVerificationResult,
    DaemonExitStatus,
    FormalOutcome,
    GateError,
    S1Outcome,
    S2Outcome,
    S3Outcome,
    SessionResult,
)

FormalExecFn = Callable[..., dict[str, Any] | Awaitable[dict[str, Any]]]
RemoteProbeFn = Callable[..., dict[str, Any] | Awaitable[dict[str, Any]]]

_COMMIT_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")


@dataclass(slots=True)
class DaemonHooks:
    """Optional injectable callbacks for deterministic local simulation and testing."""

    backend_runner: agent_runner.BackendRunner | None = None
    cluster_exec_fn: wave_scheduler.ClusterExecFn | None = None
    formal_exec_fn: FormalExecFn | None = None
    remote_probe_fn: RemoteProbeFn | None = None
    engine_repo: Path | None = None
    heartbeat_timeout_s: float | None = None
    max_followups: int = 2


def _utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _repo_root_default() -> Path:
    return Path(__file__).resolve().parent.parent


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65536):
            digest.update(chunk)
    return digest.hexdigest()


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _read_json(path: Path, default: Any = None) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def _load_optional_module(module_name: str) -> Any | None:
    if importlib.util.find_spec(module_name) is None:
        return None
    return importlib.import_module(module_name)


def _extract_spec_nodes(
    spec: dict[str, Any], cluster_recon: dict[str, Any] | None = None
) -> list[str]:
    if isinstance(cluster_recon, dict):
        recon_nodes = cluster_recon.get("nodes") or cluster_recon.get("allowed_nodes")
        if isinstance(recon_nodes, list) and recon_nodes:
            out: list[str] = []
            for item in recon_nodes:
                if isinstance(item, str) and item.strip():
                    out.append(item.strip())
                elif isinstance(item, dict):
                    nid = str(
                        item.get("node_id") or item.get("id") or item.get("name") or ""
                    ).strip()
                    if nid:
                        out.append(nid)
            if out:
                return out

    for key in ("nodes", "allowed_nodes"):
        val = spec.get(key)
        if isinstance(val, list) and val:
            return [str(v).strip() for v in val if str(v).strip()]
    for sec_name in ("target", "cluster", "hardware"):
        sec = spec.get(sec_name)
        if isinstance(sec, dict):
            for key in ("nodes", "allowed_nodes"):
                val = sec.get(key)
                if isinstance(val, list) and val:
                    return [str(v).strip() for v in val if str(v).strip()]
    return []


def _extract_physical_device_count(spec: dict[str, Any]) -> int:
    for sec_name in ("target", "cluster", "hardware"):
        sec = spec.get(sec_name)
        if not isinstance(sec, dict):
            continue
        pdc = sec.get("physical_device_count")
        if isinstance(pdc, int) and pdc > 0:
            return pdc
        nc = sec.get("node_count")
        dpn = sec.get("devices_per_node")
        if isinstance(nc, int) and isinstance(dpn, int) and nc > 0 and dpn > 0:
            return nc * dpn
    return 1


def _load_loop_state(case_dir: Path) -> dict[str, Any]:
    data = _read_json(case_dir / "loop_state.json")
    if not isinstance(data, dict):
        raise FileNotFoundError(f"loop_state.json not found or invalid in {case_dir}")
    return data


def _save_loop_state_and_seal(
    case_dir: Path,
    loop_state: dict[str, Any],
    *,
    seal_root: Path | None,
    extra_rel_paths: list[str] | None = None,
) -> None:
    loop_state["updated_at"] = _utc_now_iso()
    state_store.atomic_write_json(case_dir / "loop_state.json", loop_state)
    _update_board_state(case_dir, loop_state)
    resolved_seal_root = seal_root or paths.DEFAULT_SEAL_ROOT
    instance_id = str(loop_state.get("case_instance_id") or "")
    if instance_id:
        state_store.seal_case(
            case_dir,
            resolved_seal_root,
            instance_id,
            extra_rel_paths=extra_rel_paths,
        )


def _update_board_state(
    case_dir: Path,
    loop_state: dict[str, Any],
    *,
    s3_reconciliation: dict[str, Any] | None = None,
) -> Path:
    """Project current loop_state, real allowed_nodes, pointers, and failure banner to board_state.json."""
    board_mod = _load_optional_module("rsi.board.server")
    if (
        board_mod is not None
        and hasattr(board_mod, "build_board_state")
        and s3_reconciliation is None
    ):
        try:
            board_payload = board_mod.build_board_state(case_dir)
            if isinstance(board_payload, dict):
                return state_store.atomic_write_json(case_dir / "board_state.json", board_payload)
        except (OSError, ValueError, KeyError, TypeError):
            board_payload = None

    spec = _read_json(case_dir / "case_spec.json", {}) or {}
    recon = _read_json(case_dir / "cluster_model_recon.json", {}) or {}
    quarantined = set(loop_state.get("quarantined_nodes") or [])
    node_ids = _extract_spec_nodes(spec, recon)

    allowed_nodes_view = [
        {
            "node_id": nid,
            "status": "QUARANTINED" if nid in quarantined else "IDLE",
            "task_id": None,
            "run_tag": None,
            "mem_used_mib": 0,
            "health_ok": nid not in quarantined,
            "quarantine_reason": G12_POSTRUN_DEVICE_NOT_IDLE if nid in quarantined else None,
        }
        for nid in node_ids
    ]

    existing = _read_json(case_dir / "board_state.json", {}) or {}
    reconciliation_block = (
        s3_reconciliation
        if s3_reconciliation is not None
        else existing.get(
            "s3_sizing_reconciliation",
            {
                "recommended_concurrency": 0,
                "abba_verified": False,
                "sweep_triggered": False,
                "probed_points": [],
                "selected_concurrency": 0,
                "sizing_error_pct": 0.0,
            },
        )
    )

    best_champ = loop_state.get("best_champion")
    work_trunk = loop_state.get("working_trunk")
    active_failure = loop_state.get("active_failure_receipt") or {
        "present": False,
        "gate_code": None,
        "source_stage": None,
        "summary": None,
        "receipt_path": None,
    }

    board_payload = {
        "schema_version": "v3.1",
        "case_id": str(loop_state.get("case_id") or case_dir.name),
        "updated_at": _utc_now_iso(),
        "stage": loop_state.get("stage", S0_CONTRACT),
        "s2_mode": loop_state.get("s2_mode") or S2_MODE_DEV_OPT,
        "round_intent": loop_state.get("round_intent") or INTENT_PERF_OPT,
        "round_id": int(loop_state.get("current_round", 0) or 0),
        "attempt_id": int(loop_state.get("current_attempt", 1) or 1),
        "commit_c": (work_trunk or {}).get("commit") if isinstance(work_trunk, dict) else "",
        "active_failure_receipt": active_failure,
        "pointers": {
            "best_champion": best_champ,
            "working_trunk": work_trunk,
        },
        "allowed_nodes": allowed_nodes_view,
        "tasks": existing.get("tasks", []),
        "s3_sizing_reconciliation": reconciliation_block,
    }
    return state_store.atomic_write_json(case_dir / "board_state.json", board_payload)


# ---------------------------------------------------------------------------
# Stop State Check (STRICTLY READ-ONLY — ZERO AUTO-STOP ANYWHERE IN MODULE)
# ---------------------------------------------------------------------------


def check_stop_state(case_dir: Path) -> None:
    """Raise `GateError(G03_CASE_STOPPED_BY_USER)` iff user-written `stop_state.json` has `stopped=True`."""
    stop_path = Path(case_dir) / "stop_state.json"
    if not stop_path.exists():
        return
    data = _read_json(stop_path)
    if isinstance(data, dict) and data.get("stopped") is True:
        reason = str(data.get("reason") or "stopped by user")
        raise GateError(
            G03_CASE_STOPPED_BY_USER,
            f"Case {Path(case_dir).name} is stopped by user: {reason}",
            data={"stop_state_path": str(stop_path), "reason": reason},
        )


# ---------------------------------------------------------------------------
# On-Demand `io_scribe` Routing Helpers (<= 16KB Inline vs > 16KB Offload)
# ---------------------------------------------------------------------------


def _dir_text_bytes(directory: Path) -> int:
    if not directory.exists() or not directory.is_dir():
        return 0
    total = 0
    for item in directory.rglob("*"):
        if item.is_file() and not item.is_symlink():
            try:
                total += item.stat().st_size
            except OSError:
                pass
    return total


def should_invoke_io_scribe(
    inline_text: str,
    raw_log_dirs: Sequence[Path] = (),
    *,
    threshold_bytes: int = INLINE_CONTEXT_MAX_BYTES,
) -> bool:
    """Return True iff raw context/log volume exceeds the 16KB inline threshold."""
    total_bytes = len(inline_text.encode("utf-8"))
    for log_dir in raw_log_dirs:
        total_bytes += _dir_text_bytes(Path(log_dir))
    return total_bytes > threshold_bytes


def _collect_round_context_payload(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    loop_state: dict[str, Any],
) -> tuple[str, list[Path]]:
    """Gather concise state, ledger tail, failure receipt, and frontline counter_evidence."""
    parts: list[str] = [
        (
            f"Stage={loop_state.get('stage')} Round={round_id} Attempt={attempt_id} "
            f"S2Mode={loop_state.get('s2_mode')} Y0Status={loop_state.get('y0_status')}"
        ),
        f"best_champion={json.dumps(loop_state.get('best_champion'), ensure_ascii=False)}",
        f"working_trunk={json.dumps(loop_state.get('working_trunk'), ensure_ascii=False)}",
    ]
    raw_log_dirs: list[Path] = []

    ledger_path = case_dir / "e2e_ledger.jsonl"
    if ledger_path.exists():
        lines = [ln for ln in ledger_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if lines:
            parts.append("Recent e2e_ledger entries:\n" + "\n".join(lines[-5:]))

    # Check prior attempt failure receipt & module_runs (same round attempt-1 or previous round)
    candidate_dirs: list[Path] = []
    if attempt_id > 1:
        candidate_dirs.append(case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id - 1}")
    if round_id > 1:
        prev_r_root = case_dir / "rounds" / f"r{round_id - 1}"
        if prev_r_root.exists():
            attempts = sorted(prev_r_root.glob("attempt_*"))
            if attempts:
                candidate_dirs.append(attempts[-1])

    for prev_dir in candidate_dirs:
        fr_path = prev_dir / "failure_receipt.json"
        if fr_path.exists():
            parts.append(
                f"Previous failure_receipt ({fr_path}):\n{fr_path.read_text(encoding='utf-8')}"
            )
        for log_sub in (
            prev_dir / "s4_run" / "engine_logs",
            prev_dir / "s3_bundle" / "engine_logs",
        ):
            if log_sub.exists():
                raw_log_dirs.append(log_sub)

        mod_root = prev_dir / "module_runs"
        if mod_root.exists():
            for task_dir in sorted(mod_root.iterdir()):
                if not task_dir.is_dir():
                    continue
                wr = _read_json(task_dir / "worker_result.json")
                if isinstance(wr, dict):
                    role = str(wr.get("role") or ROLE_WORKER)
                    ce = wr.get("counter_evidence")
                    if (
                        role in COUNTER_EVIDENCE_ROLES
                        and isinstance(ce, dict)
                        and (ce.get("has_regression_or_anomaly") or ce.get("observations"))
                    ):
                        parts.append(
                            f"counter_evidence ({task_dir / 'worker_result.json'}): "
                            f"{json.dumps(ce, ensure_ascii=False)}"
                        )
                elog = task_dir / "engine_logs"
                if elog.exists():
                    raw_log_dirs.append(elog)

    return "\n\n".join(parts), raw_log_dirs


# ---------------------------------------------------------------------------
# Verifier Delegation (Always Calls Real `rsi.verifier` When Present)
# ---------------------------------------------------------------------------


def _call_verify_bundle(
    run_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    mode: Literal["module_bench", "s3_gate", "formal_e2e"],
    case_dir: Path,
) -> BundleVerificationResult:
    verifier_mod = _load_optional_module("rsi.verifier")
    if verifier_mod is not None and hasattr(verifier_mod, "verify_bundle"):
        return verifier_mod.verify_bundle(run_dir, spec, loop_state, mode=mode, case_dir=case_dir)

    # Lightweight fallback used only if sibling verifier.py is not yet present on disk.
    pdc = _extract_physical_device_count(spec)
    if mode == "s3_gate":
        manifest = _read_json(run_dir / "handoff_manifest.json")
        abba = _read_json(run_dir / "abba_verdict.json")
        if not isinstance(manifest, dict) or not (run_dir / "full_accuracy.jsonl").exists():
            return BundleVerificationResult(
                passed=False,
                gate_code=G14_ACCURACY_OR_TAU_FAILED,
                physical_device_count=pdc,
                accuracy_ok=False,
                violations=["Missing s3_bundle required artifacts"],
            )
        if not isinstance(abba, dict) or abba.get("passed", True) is False:
            return BundleVerificationResult(
                passed=False,
                gate_code=G15_FORMAL_CONTRACT_VIOLATION,
                commit_c=str(manifest.get("commit_sha", "")),
                physical_device_count=pdc,
                violations=["ABBA/Sweep verdict not passed"],
            )
        return BundleVerificationResult(
            passed=True,
            gate_code=None,
            commit_c=str(manifest.get("commit_sha", "")),
            physical_device_count=pdc,
            activation_ok=True,
            accuracy_ok=True,
        )

    if mode == "formal_e2e":
        meta = _read_json(run_dir / "meta_and_git.json", {}) or {}
        inv = _read_json(run_dir / "run_invocation.json", {}) or {}
        cache_zero = _read_json(run_dir / "pre_score_cache_zero.json", {}) or {}
        summary = _read_json(run_dir / "client_raw" / "formal_summary.json", {}) or {}
        violations: list[str] = []

        if (
            inv.get("disable_client_warmup") is not True
            and str((inv.get("env") or {}).get(ENV_DISABLE_CLIENT_WARMUP, "")) != "1"
        ):
            violations.append("RSI_DISABLE_CLIENT_WARMUP must be '1'")
        if int(summary.get("warmup_request_count", 0) or 0) != 0:
            violations.append("warmup_request_count must be 0")
        if (
            cache_zero.get("zero_verified") is False
            or int(cache_zero.get("pre_score_max_cached_tokens", 0) or 0) > 0
        ):
            violations.append("pre_score_cache_zero residual tokens > 0")
        if (
            summary.get("is_complete") is False
            or summary.get("was_cancelled") is True
            or int(summary.get("cancelled_request_count", 0) or 0) > 0
            or int(summary.get("in_flight_at_exit", 0) or 0) > 0
        ):
            violations.append("Four-way drain check failed")
        reported_pdc = int(summary.get("physical_device_count", pdc) or pdc)
        if reported_pdc < pdc:
            violations.append(f"Device denominator shrunk: {reported_pdc} < {pdc}")

        metrics = {
            "tok_s_per_unit": float(summary.get("tok_s_per_unit", 0.0) or 0.0),
            "total_tok_s": float(summary.get("total_tok_s", 0.0) or 0.0),
            "ttft_ms": float(summary.get("ttft_ms", 0.0) or 0.0),
            "tpot_ms": float(summary.get("tpot_ms", 0.0) or 0.0),
            "itl_ms": float(summary.get("itl_ms", 0.0) or 0.0),
            "error_rate": float(summary.get("error_rate", 0.0) or 0.0),
        }
        return BundleVerificationResult(
            passed=not violations,
            gate_code=G15_FORMAL_CONTRACT_VIOLATION if violations else None,
            commit_c=str(meta.get("commit_c") or meta.get("commit_sha") or ""),
            physical_device_count=pdc,
            metrics=metrics,
            violations=violations,
        )

    return BundleVerificationResult(passed=True, gate_code=None, physical_device_count=pdc)


def _call_verify_activation_proof(
    run_dir: Path,
    proof_spec: dict[str, Any],
) -> ActivationProofResult:
    verifier_mod = _load_optional_module("rsi.verifier")
    if verifier_mod is not None and hasattr(verifier_mod, "verify_activation_proof"):
        return verifier_mod.verify_activation_proof(run_dir, proof_spec)

    proof_report = _read_json(run_dir / "activation_proof_report.json")
    if isinstance(proof_report, dict):
        hits = int(proof_report.get("activation_hits", 0) or 0)
        fallbacks = list(proof_report.get("matched_fallbacks") or [])
        fb_count = int(proof_report.get("fallback_count", len(fallbacks)) or 0)
        if hits > 0 and fb_count == 0 and not fallbacks:
            return ActivationProofResult(activated=True, observed_value=hits)
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            observed_value=hits,
            matched_fallbacks=fallbacks,
            reason="Activation proof unmet or silent fallback observed",
        )
    return ActivationProofResult(activated=True, observed_value=None)


def _call_verify_paired_accuracy(
    cand_jsonl: Path,
    frozen_base_jsonl: Path | None,
    subset_lock: dict[str, Any],
    accuracy_policy: dict[str, Any],
    *,
    is_full: bool,
    requires_natural_tau: bool = False,
) -> AccuracyGateResult:
    verifier_mod = _load_optional_module("rsi.verifier")
    if verifier_mod is not None and hasattr(verifier_mod, "verify_paired_accuracy"):
        return verifier_mod.verify_paired_accuracy(
            cand_jsonl,
            frozen_base_jsonl,
            subset_lock,
            accuracy_policy,
            is_full=is_full,
            requires_natural_tau=requires_natural_tau,
        )

    if not cand_jsonl.exists():
        return AccuracyGateResult(
            passed=False,
            gate_code=G14_ACCURACY_OR_TAU_FAILED,
            eval_mode="gold_labels_not_runnable"
            if frozen_base_jsonl is None
            else "paired_vs_frozen_base",
            violations=[f"Missing candidate accuracy file: {cand_jsonl}"],
        )

    rows = [
        json.loads(line)
        for line in cand_jsonl.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    if not rows:
        return AccuracyGateResult(
            passed=False,
            gate_code=G14_ACCURACY_OR_TAU_FAILED,
            eval_mode="gold_labels_not_runnable"
            if frozen_base_jsonl is None
            else "paired_vs_frozen_base",
            violations=["Empty accuracy jsonl"],
        )

    total = len(rows)
    correct = sum(1 for r in rows if r.get("correct") is True)
    cand_acc = correct / total
    reps = sum(1 for r in rows if r.get("is_repetition") is True)
    rep_ratio = reps / total
    min_decode = int(subset_lock.get("min_decode_tokens", 2) or 2)
    min_decode_ok = all(int(r.get("decode_tokens", min_decode)) >= min_decode for r in rows)
    violations: list[str] = []
    if not min_decode_ok:
        violations.append("min_decode_tokens violated")
    if rep_ratio >= 0.01:
        violations.append(f"zlib total repetition ratio {rep_ratio:.4f} >= 0.01")

    if frozen_base_jsonl is None:
        min_gold = float(accuracy_policy.get("min_gold_score", 0.0) or 0.0)
        if cand_acc < min_gold:
            violations.append(f"Gold label accuracy {cand_acc:.4f} < {min_gold:.4f}")
        return AccuracyGateResult(
            passed=not violations,
            gate_code=G14_ACCURACY_OR_TAU_FAILED if violations else None,
            eval_mode="gold_labels_not_runnable",
            base_acc=None,
            cand_acc=cand_acc,
            zlib_total_ratio=rep_ratio,
            min_decode_ok=min_decode_ok,
            violations=violations,
        )

    base_rows = [
        json.loads(line)
        for line in frozen_base_jsonl.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    base_acc = (
        (sum(1 for r in base_rows if r.get("correct") is True) / len(base_rows))
        if base_rows
        else 0.0
    )
    rel_ratio = float(accuracy_policy.get("min_relative_score_ratio", 0.98) or 0.98)
    if base_acc > 0 and cand_acc < base_acc * rel_ratio:
        violations.append(f"Candidate acc {cand_acc:.4f} < base {base_acc:.4f} * {rel_ratio}")
    return AccuracyGateResult(
        passed=not violations,
        gate_code=G14_ACCURACY_OR_TAU_FAILED if violations else None,
        eval_mode="paired_vs_frozen_base",
        base_acc=base_acc,
        cand_acc=cand_acc,
        zlib_total_ratio=rep_ratio,
        min_decode_ok=min_decode_ok,
        violations=violations,
    )


def _call_recover_uncommitted_export(
    run_dir: Path,
    case_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
) -> dict[str, Any] | None:
    verifier_mod = _load_optional_module("rsi.verifier")
    if verifier_mod is not None and hasattr(verifier_mod, "recover_uncommitted_export"):
        return verifier_mod.recover_uncommitted_export(run_dir, case_dir, spec, loop_state)

    if not (run_dir / "client_raw").exists():
        return None
    v_res = _call_verify_bundle(run_dir, spec, loop_state, mode="formal_e2e", case_dir=case_dir)
    if not v_res.passed:
        return None
    meta = _read_json(run_dir / "meta_and_git.json", {}) or {}
    return {
        "schema_version": "rsi.e2e_ledger_entry.v1",
        "run_id": str(meta.get("run_id") or f"recovered_{run_dir.name}"),
        "case_id": case_dir.name,
        "entry_type": "S4_FORMAL_PASS",
        "round": int(loop_state.get("current_round", 0) or 0),
        "attempt": int(loop_state.get("current_attempt", 1) or 1),
        "commit_sha": v_res.commit_c or str(meta.get("commit_c") or ""),
        "base_trunk_sha": None,
        "is_new_champion": False,
        "tok_s_per_unit": float(v_res.metrics.get("tok_s_per_unit", 0.0)),
        "physical_device_count": v_res.physical_device_count,
        "sla_satisfied": _call_evaluate_sla_tiers(v_res.metrics, spec),
        "formal_metrics": v_res.metrics,
        "accuracy_score": 0.0,
        "audit_verdict": "PENDING_AUDIT",
        "audit_receipt_sha256": None,
        "run_dir": str(run_dir.relative_to(case_dir)),
        "recovered_from_raw": True,
        "recorded_at": _utc_now_iso(),
    }


def _call_evaluate_sla_tiers(metrics: dict[str, Any], spec: dict[str, Any]) -> bool:
    """Single-source SLA evaluation delegated strictly to `rsi.verifier`."""
    return bool(verifier.evaluate_sla_tiers(metrics, spec))


def _call_verify_accuracy_gates(
    run_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    mode: Literal["module_bench", "s3_gate"],
    case_dir: Path,
    requires_natural_tau: bool | None = None,
) -> AccuracyGateResult:
    return verifier.verify_accuracy_gates(
        run_dir,
        spec,
        loop_state,
        mode=mode,
        case_dir=case_dir,
        requires_natural_tau=requires_natural_tau,
    )


def _extract_verified_concurrency(metrics: dict[str, Any]) -> int | None:
    raw = metrics.get("concurrency")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        val = round(float(raw))
        if val > 0:
            return val
    return None


def _ledger_has_final_run_id(case_dir: Path, run_id: str) -> bool:
    ledger_path = case_dir / "e2e_ledger.jsonl"
    if not ledger_path.is_file():
        return False
    try:
        for line in ledger_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            if (
                isinstance(row, dict)
                and str(row.get("run_id") or "") == run_id
                and str(row.get("entry_type") or "")
                in {"S4_FORMAL_PASS", "S4_FORMAL_REJECTED", "Y0_BASELINE"}
            ):
                return True
    except (OSError, json.JSONDecodeError):
        return False
    return False


def _is_local_git_repo(candidate: Path) -> bool:
    if not candidate.is_dir():
        return False
    if (candidate / ".git").exists():
        return True
    proc = subprocess.run(
        ["git", "-C", str(candidate), "rev-parse", "--git-dir"],
        check=False,
        capture_output=True,
        text=True,
    )
    return proc.returncode == 0


def _coerce_local_repo_path(raw: Any, case_dir: Path) -> Path | None:
    if isinstance(raw, Path):
        cand = raw.expanduser()
    elif isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        if text.startswith("file://"):
            text = urllib.parse.unquote(urllib.parse.urlparse(text).path)
        elif "://" in text or (":" in text and "@" in text.split(":", 1)[0]):
            return None
        cand = Path(text).expanduser()
    else:
        return None

    if not cand.is_absolute():
        rel = (case_dir / cand).resolve()
        if _is_local_git_repo(rel):
            return rel
    resolved = cand.resolve()
    if _is_local_git_repo(resolved):
        return resolved
    return None


def _resolve_engine_repo(
    spec: dict[str, Any],
    case_dir: Path,
    hooks: DaemonHooks | None = None,
) -> Path | None:
    """Resolve the real local Git engine repository from hooks, case_spec, or case_dir/engine_src."""
    if hooks is not None and hooks.engine_repo is not None:
        return Path(hooks.engine_repo).expanduser().resolve()

    engine_sec = spec.get("engine") if isinstance(spec.get("engine"), dict) else {}
    target_sec = spec.get("target") if isinstance(spec.get("target"), dict) else {}
    for raw in (
        engine_sec.get("src_dir"),
        engine_sec.get("engine_src_dir"),
        target_sec.get("engine_repo_url"),
        target_sec.get("engine_src_dir"),
        case_dir / "engine_src",
    ):
        resolved = _coerce_local_repo_path(raw, case_dir)
        if resolved is not None:
            return resolved
    return None


def _resolve_base_commit(
    wave_manifest: dict[str, Any],
    loop_state: dict[str, Any],
    spec: dict[str, Any],
) -> str | None:
    """Resolve a 40-char base commit SHA from wave_manifest -> working_trunk -> champion -> spec."""
    base_trunk = (
        wave_manifest.get("base_trunk") if isinstance(wave_manifest.get("base_trunk"), dict) else {}
    )
    working_trunk = (
        loop_state.get("working_trunk") if isinstance(loop_state.get("working_trunk"), dict) else {}
    )
    best_champ = (
        loop_state.get("best_champion") if isinstance(loop_state.get("best_champion"), dict) else {}
    )
    target_sec = spec.get("target") if isinstance(spec.get("target"), dict) else {}
    engine_sec = spec.get("engine") if isinstance(spec.get("engine"), dict) else {}
    for raw in (
        base_trunk.get("commit"),
        base_trunk.get("commit_sha"),
        working_trunk.get("commit"),
        working_trunk.get("commit_sha"),
        best_champ.get("commit"),
        best_champ.get("commit_sha"),
        target_sec.get("base_commit"),
        engine_sec.get("base_commit"),
    ):
        cand = str(raw or "").strip()
        if _COMMIT_SHA_RE.fullmatch(cand):
            return cand
    return None


# ---------------------------------------------------------------------------
# SLA & Anti-Cheat Comparison Math
# ---------------------------------------------------------------------------


def _parse_concurrency_key(raw: Any) -> int | None:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        cleaned = raw.strip().lstrip("Cc")
        if cleaned.isdigit():
            return int(cleaned)
    return None


def _extract_optimal_point(
    record: dict[str, Any],
) -> tuple[int | None, float, bool, dict[int, float]]:
    """Extract a version's true SLA-compliant optimal `(concurrency, tok_s_per_unit, sla_met, curve)`."""
    curve: dict[int, float] = {}

    points = record.get("points") or record.get("curve") or record.get("probed_points")
    if isinstance(points, dict):
        for k, v in points.items():
            ck = _parse_concurrency_key(k)
            if ck is None:
                continue
            if isinstance(v, (int, float)):
                curve[ck] = float(v)
            elif isinstance(v, dict):
                if v.get("sla_met", True) is False or v.get("sla_satisfied", True) is False:
                    continue
                curve[ck] = float(v.get("tok_s_per_unit", 0.0))
    elif isinstance(points, list):
        for item in points:
            if not isinstance(item, dict):
                continue
            if item.get("sla_met", True) is False or item.get("sla_satisfied", True) is False:
                continue
            ck = _parse_concurrency_key(item.get("concurrency"))
            if ck is not None and "tok_s_per_unit" in item:
                curve[ck] = float(item["tok_s_per_unit"])
    else:
        # Also support compact dict like {"C16": 150, "C24": 125} or {16: 150, 24: 125}
        for k, v in record.items():
            ck = _parse_concurrency_key(k)
            if ck is not None and isinstance(v, (int, float)):
                curve[ck] = float(v)

    if curve:
        best_c = max(curve, key=lambda c: curve[c])
        return best_c, curve[best_c], True, curve

    op = record.get("operating_point") if isinstance(record.get("operating_point"), dict) else {}
    opt_c = _parse_concurrency_key(
        record.get("optimal_concurrency")
        or record.get("concurrency")
        or op.get("candidate_concurrency")
        or op.get("concurrency")
    )
    score = float(record.get("tok_s_per_unit", 0.0) or 0.0)
    sla_met = record.get("sla_satisfied", record.get("sla_met", True)) is not False
    if opt_c is not None:
        curve[opt_c] = score
    return opt_c, score, sla_met, curve


def reconcile_champion_comparison(
    baseline: dict[str, Any],
    candidate: dict[str, Any],
    *,
    claimed_baseline_concurrency: int | None = None,
    claimed_baseline_tok_s_per_unit: float | None = None,
) -> dict[str, Any]:
    """Compare baseline and candidate strictly at EACH version's own SLA-compliant optimal point.

    Blocks mismatched-concurrency reporting (e.g. comparing candidate@C24 against suboptimal
    baseline@C24 instead of baseline's true optimal baseline@C16) with
    `GateError(G15_FORMAL_CONTRACT_VIOLATION)`.
    """
    base_c, base_opt, base_sla, base_curve = _extract_optimal_point(baseline)
    cand_c, cand_opt, cand_sla, _ = _extract_optimal_point(candidate)

    # Detect explicit mismatched-concurrency comparison attempts.
    claim_c = claimed_baseline_concurrency
    if claim_c is None:
        claim_c = _parse_concurrency_key(
            candidate.get("claimed_baseline_concurrency")
            or candidate.get("compared_baseline_concurrency")
            or candidate.get("baseline_compared_concurrency")
        )
    claim_score = claimed_baseline_tok_s_per_unit
    if claim_score is None:
        raw_claim_score = candidate.get(
            "claimed_baseline_tok_s_per_unit",
            candidate.get("baseline_compared_tok_s_per_unit"),
        )
        if raw_claim_score is not None:
            claim_score = float(raw_claim_score)

    if claim_c is not None and base_c is not None and claim_c != base_c:
        sub_score = base_curve.get(claim_c)
        if sub_score is None or sub_score < base_opt:
            raise GateError(
                G15_FORMAL_CONTRACT_VIOLATION,
                f"Mismatched concurrency comparison blocked: baseline optimal is C{base_c}="
                f"{base_opt}, refusing comparison against suboptimal C{claim_c}={sub_score}",
                data={
                    "baseline_optimal_concurrency": base_c,
                    "baseline_optimal_tok_s_per_unit": base_opt,
                    "claimed_baseline_concurrency": claim_c,
                },
            )

    if claim_score is not None and claim_score < base_opt - 1e-9:
        raise GateError(
            G15_FORMAL_CONTRACT_VIOLATION,
            f"Understated baseline comparison blocked: claimed {claim_score} < true optimal {base_opt}",
            data={"claimed_baseline_tok_s_per_unit": claim_score, "true_optimal": base_opt},
        )

    delta = cand_opt - base_opt
    delta_pct = (delta / base_opt * 100.0) if base_opt > 0 else 0.0
    beats = bool(cand_sla and (not base_sla or cand_opt > base_opt))

    return {
        "baseline_optimal_concurrency": base_c,
        "baseline_tok_s_per_unit": base_opt,
        "candidate_optimal_concurrency": cand_c,
        "candidate_tok_s_per_unit": cand_opt,
        "delta_tok_s_per_unit": delta,
        "delta_pct": round(delta_pct, 4),
        "candidate_beats_baseline": beats,
        "comparison_mode": "each_at_own_optimal_point",
    }


def _point_sla_satisfied(point: dict[str, Any], spec_stub: dict[str, Any]) -> bool:
    metrics = point.get("measured_metrics") or point.get("metrics")
    if isinstance(metrics, dict) and metrics:
        if point.get("sla_satisfied") is False or point.get("sla_met") is False:
            return False
        return _call_evaluate_sla_tiers(metrics, spec_stub)
    return point.get("sla_satisfied") is True or point.get("sla_met") is True


def reconcile_sizing_in_s3(
    sizing_pred: dict[str, Any],
    abba_result: dict[str, Any],
    probed_points: list[dict[str, Any]] | None = None,
    *,
    sla_tiers: list[dict[str, Any]] | None = None,
    tolerance_pct: float = 10.0,
    y0_status: str | None = None,
) -> dict[str, Any]:
    """Decide direct adoption of sizing `C*` vs narrow `Sweep` fallback in `S3_INTEGRATE`.

    Rule: when `C*` matches prediction and satisfies SLA, lock directly (NEVER default-probe
    higher concurrency). Only when SLA is violated or prediction is miscalibrated, select from
    narrow sweep points and return error residual for `sizing_model_state.json`.
    """
    abba_dict = abba_result if isinstance(abba_result, dict) else {}
    rec_op = sizing_pred.get("recommended_operating_point") or {}
    c_star = int(rec_op.get("concurrency_c_star") or abba_dict.get("concurrency") or 0)
    pred_tps = float(rec_op.get("predicted_tok_s_per_unit", 0.0) or 0.0)
    measured_tps = float(
        abba_dict.get("measured_tok_s_per_unit")
        or abba_dict.get("candidate_tok_s_per_unit")
        or abba_dict.get("tok_s_per_unit")
        or 0.0
    )

    spec_stub = {"benchmark": {"sla_tiers": sla_tiers or []}}
    verdict_str = str(abba_dict.get("verdict") or "").strip().upper()
    explicit_fail = (
        not abba_dict
        or abba_dict.get("passed") is False
        or abba_dict.get("abba_verified") is False
        or verdict_str in {"FAIL", "REJECT"}
    )
    sla_met = (not explicit_fail) and _point_sla_satisfied(abba_dict, spec_stub)

    if pred_tps > 0 and measured_tps > 0:
        error_pct = abs(measured_tps - pred_tps) / pred_tps * 100.0
        pred_accurate = error_pct <= tolerance_pct
    elif measured_tps > 0:
        error_pct = float(abba_dict.get("sizing_error_pct", 0.0) or 0.0)
        pred_accurate = error_pct <= tolerance_pct
    else:
        error_pct = 100.0 if pred_tps > 0 else 0.0
        pred_accurate = False

    c_star_valid = (
        not explicit_fail and c_star > 0 and measured_tps > 0 and sla_met and pred_accurate
    )

    # Direct adoption: valid measurement + accurate prediction + SLA satisfied -> lock C*.
    if c_star_valid:
        out: dict[str, Any] = {
            "ok": True,
            "selection_method": "abba_direct",
            "sweep_triggered": False,
            "recommended_concurrency": c_star,
            "selected_concurrency": c_star,
            "selected_tok_s_per_unit": measured_tps,
            "predicted_tok_s_per_unit": pred_tps,
            "sizing_error_pct": round(error_pct, 4),
            "abba_verified": True,
            "probed_points": [
                {
                    "concurrency": c_star,
                    "tok_s_per_unit": measured_tps,
                    "sla_met": True,
                    "point_role": "abba",
                }
            ],
        }
        if y0_status == Y0_NOT_RUNNABLE:
            out["baseline_comparison_mode"] = "candidate_only_not_runnable"
        return out

    # Fallback: narrow Sweep across provided probed points.
    points = list(probed_points or abba_dict.get("narrow_sweep_results") or [])
    compliant: list[dict[str, Any]] = []
    normalized_probed: list[dict[str, Any]] = [
        {
            "concurrency": c_star,
            "tok_s_per_unit": measured_tps,
            "sla_met": sla_met,
            "point_role": "c_star",
        }
    ]
    for pt in points:
        if not isinstance(pt, dict):
            continue
        pt_c = int(pt.get("concurrency", 0) or 0)
        pt_tps = float(pt.get("tok_s_per_unit", 0.0) or 0.0)
        pt_sla = _point_sla_satisfied(pt, spec_stub)
        normalized_probed.append(
            {
                "concurrency": pt_c,
                "tok_s_per_unit": pt_tps,
                "sla_met": pt_sla,
                "point_role": "narrow_sweep",
            }
        )
        if pt_sla and pt_c > 0 and pt_tps > 0:
            compliant.append({"concurrency": pt_c, "tok_s_per_unit": pt_tps, **pt})

    if not compliant:
        return {
            "ok": False,
            "selection_method": "narrow_sweep",
            "sweep_triggered": True,
            "recommended_concurrency": c_star,
            "selected_concurrency": None,
            "selected_tok_s_per_unit": 0.0,
            "predicted_tok_s_per_unit": pred_tps,
            "sizing_error_pct": round(error_pct, 4),
            "abba_verified": False,
            "probed_points": normalized_probed,
        }

    best = max(compliant, key=lambda item: float(item["tok_s_per_unit"]))
    out = {
        "ok": True,
        "selection_method": "narrow_sweep",
        "sweep_triggered": True,
        "recommended_concurrency": c_star,
        "selected_concurrency": int(best["concurrency"]),
        "selected_tok_s_per_unit": float(best["tok_s_per_unit"]),
        "predicted_tok_s_per_unit": pred_tps,
        "sizing_error_pct": round(error_pct, 4),
        "abba_verified": True,
        "probed_points": normalized_probed,
    }
    if y0_status == Y0_NOT_RUNNABLE:
        out["baseline_comparison_mode"] = "candidate_only_not_runnable"
    return out


def _record_sizing_calibration_feedback(
    case_dir: Path,
    *,
    round_id: int,
    attempt_id: int,
    reconciliation: dict[str, Any],
) -> None:
    state_path = case_dir / "sizing_model_state.json"
    state = _read_json(state_path)
    if not isinstance(state, dict):
        state = {"schema_version": "rsi.sizing_model_state.v1", "case_id": case_dir.name}
    residuals = state.setdefault("calibration_residuals", [])
    if isinstance(residuals, list):
        residuals.append(
            {
                "round": round_id,
                "attempt": attempt_id,
                "recommended_concurrency": reconciliation.get("recommended_concurrency"),
                "selected_concurrency": reconciliation.get("selected_concurrency"),
                "predicted_tok_s_per_unit": reconciliation.get("predicted_tok_s_per_unit"),
                "selected_tok_s_per_unit": reconciliation.get("selected_tok_s_per_unit"),
                "sizing_error_pct": reconciliation.get("sizing_error_pct"),
                "selection_method": reconciliation.get("selection_method"),
                "recorded_at": _utc_now_iso(),
            }
        )
    state["updated_at"] = _utc_now_iso()
    state_store.atomic_write_json(state_path, state)


# ---------------------------------------------------------------------------
# Internal Agent Dispatch & 6-Step Pure-Python Formal Execution
# ---------------------------------------------------------------------------


async def _dispatch_role(
    case_dir: Path,
    *,
    role: str,
    task_id: str,
    stage: str,
    s2_mode: str | None,
    round_intent: str | None,
    input_paths: list[str],
    output_paths: list[str],
    tool_docs: list[str] = (),
    kb_nav: dict[str, Any] | None = None,
    verify_cmd: str | None = None,
    inline_context: str | None = None,
    resume_id: str | None = None,
    resume_scope_matches: bool = True,
    worktree: Path | None = None,
    allowed_nodes: Sequence[str] = (),
    run_id: str = "",
    engine_log_dir: Path | None = None,
    client_raw_dir: Path | None = None,
    disable_client_warmup: bool = False,
    repo_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> SessionResult:
    tier = ROLE_TIERS[role]
    resolved_repo = (repo_root or _repo_root_default()).resolve()
    envelope_path = agent_runner.build_dispatch_envelope(
        case_dir,
        task_id=task_id,
        role=role,
        tier=tier,
        stage=stage,
        s2_mode=s2_mode,
        round_intent=round_intent,
        input_paths=list(input_paths),
        kb_nav=dict(kb_nav or {}),
        tool_docs=list(tool_docs),
        output_paths=list(output_paths),
        verify_cmd=verify_cmd,
        inline_context=inline_context,
        repo_root=resolved_repo,
        worktree=worktree,
        allowed_nodes=allowed_nodes,
        run_id=run_id,
        engine_log_dir=engine_log_dir,
        client_raw_dir=client_raw_dir,
        disable_client_warmup=disable_client_warmup,
    )
    return await agent_runner.invoke_agent(
        case_dir=case_dir,
        role=role,
        tier=tier,
        task_id=task_id,
        envelope_path=envelope_path,
        resume_id=resume_id,
        worktree=worktree,
        allowed_nodes=allowed_nodes,
        run_id=run_id,
        engine_log_dir=engine_log_dir,
        client_raw_dir=client_raw_dir,
        disable_client_warmup=disable_client_warmup,
        backend_runner=hooks.backend_runner if hooks else None,
        max_followups=hooks.max_followups if hooks else 2,
        output_paths=output_paths,
        verify_cmd=verify_cmd,
        resume_scope_matches=resume_scope_matches,
    )


def _verify_bundle_script_checksums(
    bundle_dir: Path, manifest: dict[str, Any]
) -> tuple[str, Path, Path]:
    commit_c = str(manifest.get("commit_sha") or "")
    if not _COMMIT_SHA_RE.fullmatch(commit_c):
        raise GateError(
            G15_FORMAL_CONTRACT_VIOLATION,
            f"handoff_manifest.json has invalid 40-char commit_sha: {commit_c!r}",
        )
    scripts = manifest.get("scripts") or {}
    launch_rel = str(scripts.get("engine_launch") or "engine_launch.sh")
    bench_rel = str(scripts.get("client_bench") or "client_bench.sh")
    launch_path = bundle_dir / launch_rel
    bench_path = bundle_dir / bench_rel
    for script_path in (launch_path, bench_path):
        if not script_path.exists() or not script_path.is_file():
            raise GateError(
                G15_FORMAL_CONTRACT_VIOLATION,
                f"Missing required bundle script: {script_path}",
            )

    checksums = manifest.get("sha256_checksums")
    if isinstance(checksums, dict):
        for rel_name, script_path in ((launch_rel, launch_path), (bench_rel, bench_path)):
            expected = checksums.get(rel_name)
            if isinstance(expected, str) and expected:
                actual = _sha256_file(script_path)
                if actual != expected:
                    raise GateError(
                        G15_FORMAL_CONTRACT_VIOLATION,
                        f"Bundle script SHA-256 mismatch for {rel_name}: expected {expected}, got {actual}",
                    )
    return commit_c, launch_path, bench_path


def _load_health_endpoints(
    endpoints_file: Path,
    manifest: dict[str, Any],
    spec: dict[str, Any] | None = None,
) -> list[str]:
    urls: list[str] = []
    if endpoints_file.is_file():
        raw_text = endpoints_file.read_text(encoding="utf-8", errors="replace").strip()
        if raw_text:
            parsed: Any = None
            try:
                parsed = json.loads(raw_text)
            except json.JSONDecodeError:
                parsed = None
            if isinstance(parsed, list):
                urls.extend(str(u).strip() for u in parsed if str(u).strip())
            elif isinstance(parsed, dict):
                raw_list = parsed.get("endpoints") or parsed.get("urls") or []
                if isinstance(raw_list, list):
                    urls.extend(str(u).strip() for u in raw_list if str(u).strip())
            else:
                urls.extend(ln.strip() for ln in raw_text.splitlines() if ln.strip())

    if not urls:
        for src in (
            manifest.get("health_endpoints"),
            manifest.get("engine_endpoints"),
            ((spec or {}).get("cluster") or {}).get("health_endpoints")
            if isinstance((spec or {}).get("cluster"), dict)
            else None,
        ):
            if isinstance(src, list):
                urls.extend(str(u).strip() for u in src if str(u).strip())
                if urls:
                    break
    return [u.rstrip("/") for u in urls if u.startswith(("http://", "https://"))]


def _parse_live_metrics_body(body: str) -> tuple[float, float, float]:
    """Parse `(cached_tokens, running_reqs, queue_reqs)` from JSON or Prometheus text."""
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        parsed = None

    if isinstance(parsed, dict):
        cached = max(
            float(parsed.get(k, 0.0) or 0.0)
            for k in (
                "cached_tokens",
                "cached_tokens_sum",
                "cached_tokens_max_series",
                "residual_cached_tokens",
                "evictable_tokens",
            )
        )
        running = max(
            float(parsed.get(k, 0.0) or 0.0)
            for k in ("running_requests", "num_running_reqs", "num_requests_running")
        )
        queued = max(
            float(parsed.get(k, 0.0) or 0.0)
            for k in ("waiting_requests", "num_queue_reqs", "num_requests_waiting")
        )
        return cached, running, queued

    cached = 0.0
    running = 0.0
    queued = 0.0
    for line in body.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        parts = stripped.split()
        if len(parts) < 2:
            continue
        metric_name = parts[0].split("{", 1)[0].lower()
        try:
            val = float(parts[-1])
        except ValueError:
            continue
        if metric_name.endswith(("cached_tokens", "evictable_tokens", "used_tokens")):
            cached = max(cached, val)
        elif "running_req" in metric_name or "requests_running" in metric_name:
            running = max(running, val)
        elif (
            "queue_req" in metric_name
            or "waiting_req" in metric_name
            or "requests_waiting" in metric_name
        ):
            queued = max(queued, val)
    return cached, running, queued


def _flush_and_probe_endpoints_sync(
    endpoints: list[str],
    *,
    timeout_s: float = 5.0,
) -> dict[str, Any]:
    """Perform live HTTP cache flush and pre-score zero-cache observation across engine endpoints."""
    instances: list[dict[str, Any]] = []
    max_cached = 0.0
    all_flushed = True
    all_idle = True
    all_ok = True

    for base_url in endpoints:
        flush_ok = False
        flush_error: str | None = None
        for path in ("/reset_cache", "/flush_cache"):
            req = urllib.request.Request(
                f"{base_url}{path}",
                data=b"{}",
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                    if 200 <= resp.status < 300:
                        flush_ok = True
                        flush_error = None
                        break
            except urllib.error.HTTPError as exc:
                flush_error = f"HTTP {exc.code} on {path}"
                if exc.code in (404, 405):
                    continue
                break
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                flush_error = str(exc)
                break

        probe_ok = False
        cached_val = -1.0
        running_val = -1.0
        queued_val = -1.0
        probe_error: str | None = None
        for attempt in range(3):
            try:
                with urllib.request.urlopen(f"{base_url}/metrics", timeout=timeout_s) as resp:
                    if 200 <= resp.status < 300:
                        body = resp.read().decode("utf-8", errors="replace")
                        cached_val, running_val, queued_val = _parse_live_metrics_body(body)
                        probe_ok = True
                        probe_error = None
                        if cached_val <= 0.0 and running_val <= 0.0 and queued_val <= 0.0:
                            break
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                probe_error = str(exc)
            if attempt < 2:
                time.sleep(0.1)

        inst_idle = probe_ok and running_val <= 0.0 and queued_val <= 0.0
        inst_ok = flush_ok and probe_ok and cached_val <= 0.0 and inst_idle
        if not flush_ok:
            all_flushed = False
        if not inst_idle:
            all_idle = False
        if not inst_ok:
            all_ok = False
        if probe_ok:
            max_cached = max(max_cached, cached_val)

        instances.append(
            {
                "url": base_url,
                "ok": inst_ok,
                "flush_ok": flush_ok,
                "flush_error": flush_error,
                "probe_error": probe_error,
                "is_idle": inst_idle,
                "cached_tokens": cached_val if probe_ok else None,
                "num_running_reqs": running_val if probe_ok else None,
                "num_queue_reqs": queued_val if probe_ok else None,
            }
        )

    zero_verified = bool(endpoints) and all_ok and all_flushed and all_idle and max_cached <= 0.0
    return {
        "ok": zero_verified,
        "observed_at": _utc_now_iso(),
        "flush_requested": True,
        "flush_ok": all_flushed,
        "pre_score_max_cached_tokens": int(max_cached) if max_cached.is_integer() else max_cached,
        "all_instances_idle": all_idle,
        "zero_verified": zero_verified,
        "disable_client_warmup": True,
        "instances": instances,
    }


async def _default_formal_script_runner(
    *,
    case_dir: Path,
    bundle_dir: Path,
    run_dir: Path,
    launch_script: Path,
    bench_script: Path,
    manifest: dict[str, Any],
    commit_c: str,
    run_id: str,
    nodes: list[str],
    physical_device_count: int,
    env: dict[str, str],
    spec: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Pure-Python production 6-step execution of engine_launch.sh + live cache-zero + client_bench.sh."""
    endpoints_file = run_dir / "health_endpoints.json"
    proc_env = os.environ.copy()
    proc_env.update(env)
    proc_env["RSI_HEALTH_ENDPOINTS_FILE"] = str(endpoints_file)

    # Step 2: Persist meta_and_git.json and execute engine_launch.sh (NEVER pre-fabricate cache_zero!).
    meta_path = run_dir / "meta_and_git.json"
    state_store.atomic_write_json(
        meta_path,
        {
            "run_id": run_id,
            "case_id": case_dir.name,
            "commit_c": commit_c,
            "commit_sha": commit_c,
            "nodes": nodes,
            "physical_device_count": physical_device_count,
            "bundle_dir": str(bundle_dir.relative_to(case_dir)),
            "locked_operating_point": manifest.get("locked_operating_point"),
            "started_at": _utc_now_iso(),
        },
    )

    launch_proc = await asyncio.create_subprocess_exec(
        "bash",
        str(launch_script),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=proc_env,
    )
    launch_out, launch_err = await launch_proc.communicate()
    (run_dir / "engine_logs" / "engine_launch.stdout.log").write_bytes(launch_out)
    (run_dir / "engine_logs" / "engine_launch.stderr.log").write_bytes(launch_err)
    if launch_proc.returncode != 0:
        raise RuntimeError(
            f"engine_launch.sh exited with {launch_proc.returncode}: "
            f"{launch_err.decode('utf-8', errors='replace')[:500]}"
        )

    # Step 3: Live post-launch cache flush & pre-score cache-zero observation.
    # If no live endpoints are provided and launch script did not emit a receipt, DO NOT fabricate one.
    cache_zero_path = run_dir / "pre_score_cache_zero.json"
    if not cache_zero_path.exists():
        endpoints = _load_health_endpoints(endpoints_file, manifest, spec)
        if endpoints:
            receipt = await asyncio.to_thread(_flush_and_probe_endpoints_sync, endpoints)
            state_store.atomic_write_json(cache_zero_path, receipt)

    # Step 4: Execute client_bench.sh on the SINGLE locked operating point
    invocation_path = run_dir / "run_invocation.json"
    state_store.atomic_write_json(
        invocation_path,
        {
            "run_id": run_id,
            "case_id": case_dir.name,
            "commit_c": commit_c,
            "physical_device_count": physical_device_count,
            "script": str(bench_script.relative_to(case_dir)),
            "locked_operating_point": manifest.get("locked_operating_point"),
            "disable_client_warmup": True,
            "env": {k: env[k] for k in sorted(env)},
            "invoked_at": _utc_now_iso(),
        },
    )

    bench_proc = await asyncio.create_subprocess_exec(
        "bash",
        str(bench_script),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=proc_env,
    )
    bench_out, bench_err = await bench_proc.communicate()
    (run_dir / "engine_logs" / "client_bench.stdout.log").write_bytes(bench_out)
    (run_dir / "engine_logs" / "client_bench.stderr.log").write_bytes(bench_err)
    if bench_proc.returncode != 0:
        raise RuntimeError(
            f"client_bench.sh exited with {bench_proc.returncode}: "
            f"{bench_err.decode('utf-8', errors='replace')[:500]}"
        )
    return {"ok": True, "run_id": run_id}


async def _execute_six_step_formal_run(
    case_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    bundle_dir: Path,
    run_dir: Path,
    run_id: str,
    run_tag: str,
    round_id: int,
    attempt_id: int,
    seal_root: Path | None,
    repo_root: Path | None,
    hooks: DaemonHooks | None,
) -> tuple[str, dict[str, Any], BundleVerificationResult]:
    """Run Steps 1-6 pure-Python zero-cache formal execution with guaranteed finally cleanup."""
    manifest = _read_json(bundle_dir / "handoff_manifest.json")
    if not isinstance(manifest, dict):
        raise GateError(
            G15_FORMAL_CONTRACT_VIOLATION,
            f"Missing or invalid handoff_manifest.json in {bundle_dir}",
        )

    commit_c, launch_script, bench_script = _verify_bundle_script_checksums(bundle_dir, manifest)

    engine_log_dir = run_dir / "engine_logs"
    client_raw_dir = run_dir / "client_raw"
    engine_log_dir.mkdir(parents=True, exist_ok=True)
    client_raw_dir.mkdir(parents=True, exist_ok=True)

    recon = _read_json(case_dir / "cluster_model_recon.json", {}) or {}
    quarantined = set(loop_state.get("quarantined_nodes") or [])
    all_nodes = _extract_spec_nodes(spec, recon)
    active_nodes = [n for n in all_nodes if n not in quarantined]
    pdc = _extract_physical_device_count(spec)

    # Step 1: Mark in-flight run before touching cluster and refresh external seal.
    loop_state["formal_run_in_flight"] = {
        "run_id": run_id,
        "run_tag": run_tag,
        "round": round_id,
        "attempt": attempt_id,
        "run_dir": str(run_dir.relative_to(case_dir)),
        "bundle_dir": str(bundle_dir.relative_to(case_dir)),
        "commit_c": commit_c,
        "nodes": active_nodes,
        "started_at": _utc_now_iso(),
    }
    _save_loop_state_and_seal(case_dir, loop_state, seal_root=seal_root)

    # Exact 10 RSI_* env vars with RSI_DISABLE_CLIENT_WARMUP="1"
    formal_env = {
        ENV_CASE_ID: case_dir.name,
        ENV_ROLE: ROLE_E2E,
        ENV_TASK_ID: run_id,
        ENV_TIER: ROLE_TIERS[ROLE_E2E],
        ENV_WORKTREE: "",
        ENV_ALLOWED_NODES: ",".join(active_nodes),
        ENV_RUN_ID: run_id,
        ENV_ENGINE_LOG_DIR: str(engine_log_dir),
        ENV_CLIENT_RAW_DIR: str(client_raw_dir),
        ENV_DISABLE_CLIENT_WARMUP: "1",
    }

    try:
        if hooks is not None and hooks.formal_exec_fn is not None:
            await _maybe_await(
                hooks.formal_exec_fn(
                    case_dir=case_dir,
                    bundle_dir=bundle_dir,
                    run_dir=run_dir,
                    launch_script=launch_script,
                    bench_script=bench_script,
                    manifest=manifest,
                    commit_c=commit_c,
                    run_id=run_id,
                    run_tag=run_tag,
                    nodes=active_nodes,
                    physical_device_count=pdc,
                    env=formal_env,
                )
            )
        else:
            await _default_formal_script_runner(
                case_dir=case_dir,
                bundle_dir=bundle_dir,
                run_dir=run_dir,
                launch_script=launch_script,
                bench_script=bench_script,
                manifest=manifest,
                commit_c=commit_c,
                run_id=run_id,
                nodes=active_nodes,
                physical_device_count=pdc,
                env=formal_env,
                spec=spec,
            )
    finally:
        # Step 5: Always pull logs first, run scoped cleanup, verify zero device usage / quarantine.
        cleanup_receipt = await wave_scheduler.verify_node_clean_or_quarantine(
            active_nodes,
            case_id=case_dir.name,
            run_tag=run_tag,
            engine_log_dir=engine_log_dir,
            quarantined_nodes=quarantined,
            cluster_exec_fn=hooks.cluster_exec_fn if hooks else None,
            spec=spec,
            case_dir=case_dir,
            repo_root=repo_root,
        )
        if cleanup_receipt.newly_quarantined:
            loop_state["quarantined_nodes"] = sorted(quarantined)

    # Step 6: Offline recomputation & formal contract verification (G15).
    v_res = _call_verify_bundle(
        run_dir,
        spec,
        loop_state,
        mode="formal_e2e",
        case_dir=case_dir,
    )
    return commit_c, manifest, v_res


# ---------------------------------------------------------------------------
# Stage 0: S0_CONTRACT (Pure Python Freeze & External Seal)
# ---------------------------------------------------------------------------


def run_s0_freeze(
    case_dir: Path,
    seed_spec_path: Path,
    seal_root: Path,
) -> dict[str, Any]:
    """Validate seed contract (G01), create skeleton, freeze spec, and write external HMAC seal."""
    resolved_case_dir = Path(case_dir).expanduser().resolve(strict=False)
    resolved_seed = Path(seed_spec_path).expanduser().resolve(strict=False)
    resolved_seal_root = Path(seal_root).expanduser().resolve(strict=False)

    # Pure-Python validation via canonical state_store (raises G01_CASE_SPEC_INVALID on bad spec).
    spec = state_store.load_case_spec(resolved_seed)
    spec = dict(spec)
    spec.setdefault("schema_version", "rsi.case_spec.v1")
    spec.setdefault("created_at", _utc_now_iso())
    if not spec.get("case_instance_id"):
        spec["case_instance_id"] = str(uuid.uuid4())
    case_id = str(spec.get("case_id") or resolved_case_dir.name)
    case_instance_id = str(spec["case_instance_id"])

    # Create canonical case directory layout & out-of-repo 0700 seal directory.
    for sub in ("accuracy", "dispatches", "rounds", "y0_bundle", "y0_run"):
        (resolved_case_dir / sub).mkdir(parents=True, exist_ok=True)

    seal_dir = paths.get_seal_dir(resolved_seal_root, case_instance_id, create=True)
    arch_note_path = seal_dir / "architect_notes.md"
    if not arch_note_path.exists():
        arch_note_path.write_text("", encoding="utf-8")
        os.chmod(arch_note_path, 0o600)
    tokens_path = seal_dir / ".audit_tokens.json"
    if not tokens_path.exists():
        state_store.atomic_write_json(
            tokens_path,
            {"schema_version": "rsi.audit_tokens.v1", "tokens": []},
            mode=0o600,
        )

    # Atomically write frozen case_spec.json, initial loop_state.json, empty ledger & shelved log.
    state_store.atomic_write_json(resolved_case_dir / "case_spec.json", spec)
    ledger_path = resolved_case_dir / "e2e_ledger.jsonl"
    if not ledger_path.exists():
        ledger_path.write_text("", encoding="utf-8")

    shelved_path = resolved_case_dir / "shelved_hypotheses.json"
    if not shelved_path.exists():
        state_store.atomic_write_json(
            shelved_path,
            {
                "schema_version": "rsi.shelved_hypotheses.v1",
                "case_id": case_id,
                "hypotheses": [],
            },
        )

    loop_state: dict[str, Any] = {
        "schema_version": "rsi.loop_state.v1",
        "case_id": case_id,
        "case_instance_id": case_instance_id,
        "stage": S1_PREPARE,
        "y0_status": None,
        "s2_mode": None,
        "round_intent": None,
        "current_round": 0,
        "current_attempt": 1,
        "best_champion": None,
        "working_trunk": None,
        "active_agent_sessions": {
            "architect_session_id": None,
            "sizing_session_id": None,
            "e2e_s3_s4_session_id": None,
        },
        "quarantined_nodes": [],
        "formal_run_in_flight": None,
        "active_failure_receipt": {
            "present": False,
            "gate_code": None,
            "source_stage": None,
            "summary": None,
            "receipt_path": None,
        },
        "stopped_by_user": False,
        "updated_at": _utc_now_iso(),
    }
    state_store.atomic_write_json(resolved_case_dir / "loop_state.json", loop_state)
    _update_board_state(resolved_case_dir, loop_state)
    seal_doc = state_store.seal_case(resolved_case_dir, resolved_seal_root, case_instance_id)

    return {
        "case_spec": spec,
        "loop_state": loop_state,
        "seal": seal_doc,
    }


# ---------------------------------------------------------------------------
# Stage 1: S1_PREPARE (Profiler -> Architect -> E2E Y0 / boot_fix / NOT_RUNNABLE -> Sizing)
# ---------------------------------------------------------------------------


def _detect_s1_boot_failure(
    y0_bundle_dir: Path,
    e2e_result: SessionResult,
    *,
    case_dir: Path | None = None,
) -> dict[str, Any]:
    """Detect S1 original boot crash, `boot_fix`, or explicit `NOT_RUNNABLE` status (Exception 1)."""
    resolved_case_dir = (case_dir or y0_bundle_dir.parent).resolve()
    subset_lock_path = resolved_case_dir / "accuracy_subset_lock.json"
    probe_path = y0_bundle_dir / "boot_probe_result.json"
    manifest_path = y0_bundle_dir / "handoff_manifest.json"

    probe = _read_json(probe_path) if probe_path.is_file() else None
    manifest = _read_json(manifest_path) if manifest_path.is_file() else None
    has_probe = isinstance(probe, dict) and bool(probe)
    has_manifest = isinstance(manifest, dict) and bool(manifest)
    has_subset_lock = subset_lock_path.is_file() and subset_lock_path.stat().st_size > 0

    if e2e_result.exit_code == 127 or not has_subset_lock or (not has_probe and not has_manifest):
        raise RuntimeError(
            "S1 e2e failed to produce required accuracy_subset_lock.json and Y0 probe/manifest "
            f"artifacts (status={e2e_result.status}, exit_code={e2e_result.exit_code}, "
            f"error={e2e_result.error})"
        )

    probe_dict = probe if isinstance(probe, dict) else {}
    manifest_dict = manifest if isinstance(manifest, dict) else {}

    status_hint = str(manifest_dict.get("y0_status") or probe_dict.get("y0_status") or "").upper()
    if (
        status_hint == Y0_NOT_RUNNABLE
        or probe_dict.get("not_runnable") is True
        or manifest_dict.get("not_runnable") is True
    ):
        return {"status": Y0_NOT_RUNNABLE, "boot_fix_applied": False, "needs_boot_fix": False}

    boot_fix_info = manifest_dict.get("boot_fix_applied") or {}
    boot_fix_applied = isinstance(boot_fix_info, dict) and boot_fix_info.get("applied") is True
    if boot_fix_applied:
        if e2e_result.status != "COMPLETED" or e2e_result.exit_code != 0:
            raise RuntimeError(
                f"S1 e2e boot_fix session failed (status={e2e_result.status}, "
                f"exit_code={e2e_result.exit_code}, error={e2e_result.error})"
            )
        return {"status": Y0_RUNNABLE, "boot_fix_applied": True, "needs_boot_fix": False}

    boot_crashed = bool(
        probe_dict.get("crashed") is True
        or probe_dict.get("boot_failed") is True
        or str(probe_dict.get("y0_status") or "").upper() == "BOOT_CRASH"
    )
    if boot_crashed:
        return {"status": "BOOT_CRASH", "boot_fix_applied": False, "needs_boot_fix": True}

    if e2e_result.status != "COMPLETED" or e2e_result.exit_code != 0:
        raise RuntimeError(
            f"S1 e2e dispatch failed without boot crash probe or NOT_RUNNABLE declaration "
            f"(status={e2e_result.status}, exit_code={e2e_result.exit_code}, "
            f"error={e2e_result.error})"
        )

    if not has_manifest:
        raise RuntimeError("S1 e2e completed without y0_bundle/handoff_manifest.json")

    return {"status": Y0_RUNNABLE, "boot_fix_applied": False, "needs_boot_fix": False}


async def _run_s1_boot_fix_audit(
    case_dir: Path,
    loop_state: dict[str, Any],
    *,
    y0_bundle_dir: Path,
    commit_c: str,
    seal_root: Path,
    repo_root: Path | None,
    hooks: DaemonHooks | None,
) -> dict[str, Any]:
    """Verify minimal semantically equivalent S1 `boot_fix` via zero-memory `auditor`."""
    case_instance_id = str(loop_state["case_instance_id"])
    token = state_store.issue_or_consume_audit_token(
        seal_root,
        case_instance_id,
        action="issue",
        run_dir=str(y0_bundle_dir),
        commit_c=commit_c,
    )
    audit_receipt_path = y0_bundle_dir / "audit_receipt.json"
    await _dispatch_role(
        case_dir,
        role=ROLE_AUDITOR,
        task_id="s1_auditor_boot_fix",
        stage=S1_PREPARE,
        s2_mode=None,
        round_intent=None,
        input_paths=[
            str(case_dir / "case_spec.json"),
            str(y0_bundle_dir / "handoff_manifest.json"),
            str(y0_bundle_dir / "engine_launch.sh"),
            str(y0_bundle_dir / "client_bench.sh"),
        ],
        output_paths=[str(audit_receipt_path)],
        inline_context=(
            f"Verify S1 boot_fix is strictly minimal and semantically equivalent with zero "
            f"optimization smuggling. One-time audit token: {token}"
        ),
        verify_cmd=(
            f"python3 -m rsi audit-sign --case {case_dir.name} --run-dir {y0_bundle_dir} "
            f"--verdict <PASS|REJECT> --notes <md> --audit-token {token}"
        ),
        resume_id=None,  # Permanent zero memory enforced!
        allowed_nodes=(),
        repo_root=repo_root,
        hooks=hooks,
    )

    receipt = _read_json(audit_receipt_path)
    if not isinstance(receipt, dict) or str(receipt.get("verdict", "")).upper() != "PASS":
        raise GateError(
            G16_AUDITOR_REJECTED,
            f"Zero-memory auditor rejected S1 boot_fix: {receipt}",
            data={"receipt_path": str(audit_receipt_path)},
        )
    return receipt


async def run_s1_prepare(
    case_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> S1Outcome:
    """Execute S1_PREPARE: profiler recon, architect initial modeling, e2e Y0/boot_fix/NOT_RUNNABLE, sizing init."""
    check_stop_state(case_dir)
    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo = (repo_root or _repo_root_default()).resolve()
    resolved_seal_root = seal_root or paths.DEFAULT_SEAL_ROOT

    initial_nodes = _extract_spec_nodes(spec)
    y0_bundle_dir = resolved_case_dir / "y0_bundle"
    y0_run_dir = resolved_case_dir / "y0_run"
    y0_bundle_dir.mkdir(parents=True, exist_ok=True)
    y0_run_dir.mkdir(parents=True, exist_ok=True)

    # Step 1.1: Zero-memory profiler hardware recon & workload trace replay.
    prof_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_PROFILER,
        task_id="s1_profiler",
        stage=S1_PREPARE,
        s2_mode=None,
        round_intent=None,
        input_paths=[str(resolved_case_dir / "case_spec.json")],
        tool_docs=[
            str(resolved_repo / "docs" / "tools" / "cluster_exec.md"),
            str(resolved_repo / "docs" / "tools" / "trace_replay.md"),
        ],
        output_paths=[
            str(resolved_case_dir / "cluster_model_recon.json"),
            str(resolved_case_dir / "workload_replay.json"),
        ],
        resume_id=None,  # Permanent zero memory!
        allowed_nodes=initial_nodes,
        run_id=f"{resolved_case_dir.name}_s1_profiler",
        engine_log_dir=y0_run_dir / "engine_logs",
        repo_root=resolved_repo,
        hooks=hooks,
    )

    recon_path = resolved_case_dir / "cluster_model_recon.json"
    replay_path = resolved_case_dir / "workload_replay.json"
    recon = _read_json(recon_path)
    replay = _read_json(replay_path)
    if (
        prof_res.status != "COMPLETED"
        or prof_res.exit_code != 0
        or not recon_path.is_file()
        or recon_path.stat().st_size == 0
        or not isinstance(recon, dict)
        or not recon
        or not replay_path.is_file()
        or replay_path.stat().st_size == 0
        or not isinstance(replay, dict)
        or not replay
    ):
        raise RuntimeError(
            "S1 profiler failed to produce recon/replay artifacts "
            f"(status={prof_res.status}, exit_code={prof_res.exit_code}, error={prof_res.error})"
        )
    active_nodes = _extract_spec_nodes(spec, recon)

    # Step 1.2: Architect initial first-principles modeling (cross-round session created).
    arch_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_ARCHITECT,
        task_id="s1_architect",
        stage=S1_PREPARE,
        s2_mode=None,
        round_intent=None,
        input_paths=[
            str(resolved_case_dir / "case_spec.json"),
            str(resolved_case_dir / "cluster_model_recon.json"),
            str(resolved_case_dir / "workload_replay.json"),
        ],
        kb_nav={
            "principles_path": str(resolved_repo / "kb" / "data" / "principles.json"),
            "queries": ["python3 -m rsi kb find"],
        },
        output_paths=[
            str(resolved_case_dir / "s1_architecture.md"),
            str(resolved_case_dir / "shelved_hypotheses.json"),
        ],
        resume_id=loop_state.get("active_agent_sessions", {}).get("architect_session_id"),
        allowed_nodes=(),
        repo_root=resolved_repo,
        hooks=hooks,
    )
    arch_md_path = resolved_case_dir / "s1_architecture.md"
    if (
        arch_res.status != "COMPLETED"
        or arch_res.exit_code != 0
        or not arch_md_path.is_file()
        or arch_md_path.stat().st_size == 0
    ):
        raise RuntimeError(
            "S1 architect failed to produce s1_architecture.md "
            f"(status={arch_res.status}, exit_code={arch_res.exit_code}, error={arch_res.error})"
        )
    loop_state.setdefault("active_agent_sessions", {})["architect_session_id"] = arch_res.session_id

    # Step 1.3: E2E generates y0_bundle, locks accuracy_subset_lock.json, probes boot.
    e2e_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_E2E,
        task_id="s1_e2e_y0",
        stage=S1_PREPARE,
        s2_mode=None,
        round_intent=None,
        input_paths=[
            str(resolved_case_dir / "case_spec.json"),
            str(resolved_case_dir / "cluster_model_recon.json"),
            str(resolved_case_dir / "s1_architecture.md"),
        ],
        tool_docs=[
            str(resolved_repo / "docs" / "tools" / "cluster_exec.md"),
            str(resolved_repo / "docs" / "tools" / "accuracy_harness.md"),
            str(resolved_repo / "docs" / "tools" / "aiperf.md"),
        ],
        output_paths=[
            str(y0_bundle_dir / "handoff_manifest.json"),
            str(y0_bundle_dir / "engine_launch.sh"),
            str(y0_bundle_dir / "client_bench.sh"),
            str(resolved_case_dir / "accuracy_subset_lock.json"),
        ],
        resume_id=None,
        allowed_nodes=active_nodes,
        run_id=f"{resolved_case_dir.name}_s1_e2e_y0",
        engine_log_dir=y0_run_dir / "engine_logs",
        client_raw_dir=y0_run_dir / "client_raw",
        repo_root=resolved_repo,
        hooks=hooks,
    )

    boot_state = _detect_s1_boot_failure(y0_bundle_dir, e2e_res, case_dir=resolved_case_dir)
    if boot_state["needs_boot_fix"]:
        # Exception 1: Ask e2e to apply minimal semantically equivalent boot_fix or confirm NOT_RUNNABLE.
        fix_res = await _dispatch_role(
            resolved_case_dir,
            role=ROLE_E2E,
            task_id="s1_e2e_boot_fix",
            stage=S1_PREPARE,
            s2_mode=None,
            round_intent=None,
            input_paths=[
                str(resolved_case_dir / "case_spec.json"),
                str(y0_bundle_dir / "boot_probe_result.json"),
            ],
            output_paths=[
                str(y0_bundle_dir / "handoff_manifest.json"),
                str(resolved_case_dir / "accuracy_subset_lock.json"),
            ],
            inline_context=(
                "Original engine boot crashed in S1. Apply minimal semantically equivalent "
                "`boot_fix` (no performance tuning!) and set `boot_fix_applied.applied=true`, "
                "or confirm `y0_status='NOT_RUNNABLE'` if target model/ops are unimplemented."
            ),
            resume_id=e2e_res.session_id,
            resume_scope_matches=True,
            allowed_nodes=active_nodes,
            run_id=f"{resolved_case_dir.name}_s1_boot_fix",
            engine_log_dir=y0_run_dir / "engine_logs",
            repo_root=resolved_repo,
            hooks=hooks,
        )
        boot_state = _detect_s1_boot_failure(y0_bundle_dir, fix_res, case_dir=resolved_case_dir)
        if boot_state["status"] == "BOOT_CRASH":
            raise RuntimeError(
                "S1 e2e boot_fix failed to recover from BOOT_CRASH and did not declare Y0_NOT_RUNNABLE"
            )

    y0_record_path = y0_run_dir / "y0_record.json"
    frozen_base_path = resolved_case_dir / "accuracy" / "frozen_base.jsonl"
    case_instance_id = str(loop_state["case_instance_id"])

    if boot_state["status"] == Y0_NOT_RUNNABLE:
        # Unimplemented target: defer frozen_base.jsonl until first architecture_bringup S4 PASS.
        y0_record = {
            "schema_version": "rsi.y0_record.v1",
            "case_id": resolved_case_dir.name,
            "y0_status": Y0_NOT_RUNNABLE,
            "tok_s_per_unit": 0.0,
            "recorded_at": _utc_now_iso(),
        }
        state_store.atomic_write_json(y0_record_path, y0_record)
        state_store.append_ledger_entry(
            resolved_case_dir,
            resolved_seal_root,
            case_instance_id,
            {
                "schema_version": "rsi.e2e_ledger_entry.v1",
                "run_id": f"{resolved_case_dir.name}_y0_not_runnable",
                "case_id": resolved_case_dir.name,
                "entry_type": "Y0_NOT_RUNNABLE",
                "round": 0,
                "attempt": 1,
                "commit_sha": None,
                "base_trunk_sha": None,
                "is_new_champion": False,
                "tok_s_per_unit": 0.0,
                "physical_device_count": _extract_physical_device_count(spec),
                "sla_satisfied": False,
                "formal_metrics": {},
                "accuracy_score": 0.0,
                "audit_verdict": "Y0_EXEMPT",
                "audit_receipt_sha256": None,
                "run_dir": "y0_run",
                "recorded_at": _utc_now_iso(),
            },
        )
        loop_state["y0_status"] = Y0_NOT_RUNNABLE
        loop_state["best_champion"] = None
        loop_state["working_trunk"] = None
        loop_state["round_intent"] = INTENT_BRINGUP
        outcome = S1Outcome(
            y0_status=Y0_NOT_RUNNABLE,
            y0_record_path=y0_record_path,
            frozen_base_path=None,
        )
    else:
        # Runnable (native or boot_fix): audit boot_fix if applied, then run 6-step zero-cache Y0.
        manifest = _read_json(y0_bundle_dir / "handoff_manifest.json", {}) or {}
        commit_c = str(
            manifest.get("commit_sha") or (spec.get("target") or {}).get("base_commit") or ""
        )
        audit_receipt_sha: str | None = None
        if boot_state["boot_fix_applied"]:
            await _run_s1_boot_fix_audit(
                resolved_case_dir,
                loop_state,
                y0_bundle_dir=y0_bundle_dir,
                commit_c=commit_c,
                seal_root=resolved_seal_root,
                repo_root=resolved_repo,
                hooks=hooks,
            )
            audit_receipt_sha = _sha256_file(y0_bundle_dir / "audit_receipt.json")

        y0_run_id = f"{resolved_case_dir.name}_y0_formal"
        commit_c, manifest, v_res = await _execute_six_step_formal_run(
            resolved_case_dir,
            spec,
            loop_state,
            bundle_dir=y0_bundle_dir,
            run_dir=y0_run_dir,
            run_id=y0_run_id,
            run_tag=y0_run_id,
            round_id=0,
            attempt_id=1,
            seal_root=resolved_seal_root,
            repo_root=resolved_repo,
            hooks=hooks,
        )
        loop_state["formal_run_in_flight"] = None

        if not v_res.passed:
            raise GateError(
                v_res.gate_code or G15_FORMAL_CONTRACT_VIOLATION,
                f"Y0 formal baseline verification failed: {v_res.violations}",
                data={"violations": v_res.violations},
            )

        y0_tps = float(v_res.metrics.get("tok_s_per_unit", 0.0))
        y0_sla = _call_evaluate_sla_tiers(v_res.metrics, spec)
        y0_op = dict(manifest.get("locked_operating_point") or {})
        verified_y0_c = _extract_verified_concurrency(v_res.metrics)
        if verified_y0_c is not None:
            y0_op["concurrency"] = verified_y0_c
            y0_op["candidate_concurrency"] = verified_y0_c
        y0_record = {
            "schema_version": "rsi.y0_record.v1",
            "case_id": resolved_case_dir.name,
            "y0_status": Y0_READY,
            "commit_sha": commit_c,
            "tok_s_per_unit": y0_tps,
            "physical_device_count": v_res.physical_device_count,
            "sla_satisfied": y0_sla,
            "operating_point": y0_op,
            "metrics": v_res.metrics,
            "boot_fix_applied": boot_state["boot_fix_applied"],
            "recorded_at": _utc_now_iso(),
        }
        state_store.atomic_write_json(y0_record_path, y0_record)

        state_store.append_ledger_entry(
            resolved_case_dir,
            resolved_seal_root,
            case_instance_id,
            {
                "schema_version": "rsi.e2e_ledger_entry.v1",
                "run_id": y0_run_id,
                "case_id": resolved_case_dir.name,
                "entry_type": "Y0_BASELINE",
                "round": 0,
                "attempt": 1,
                "commit_sha": commit_c,
                "base_trunk_sha": commit_c,
                "is_new_champion": bool(y0_sla),
                "tok_s_per_unit": y0_tps,
                "physical_device_count": v_res.physical_device_count,
                "sla_satisfied": y0_sla,
                "formal_metrics": v_res.metrics,
                "accuracy_score": 1.0,
                "audit_verdict": "PASS" if boot_state["boot_fix_applied"] else "Y0_EXEMPT",
                "audit_receipt_sha256": audit_receipt_sha,
                "run_dir": "y0_run",
                "recorded_at": _utc_now_iso(),
            },
        )

        now_iso = _utc_now_iso()
        loop_state["y0_status"] = Y0_READY
        if y0_sla:
            loop_state["best_champion"] = {
                "commit": commit_c,
                "bundle_path": "y0_bundle",
                "operating_point": y0_op,
                "tok_s_per_unit": y0_tps,
                "ledger_run_id": y0_run_id,
                "updated_at": now_iso,
            }
        else:
            loop_state["best_champion"] = None
        loop_state["working_trunk"] = {
            "commit": commit_c,
            "bundle_path": "y0_bundle",
            "operating_point": y0_op,
            "tok_s_per_unit": y0_tps,
            "source_round": 0,
            "updated_at": now_iso,
        }
        loop_state["round_intent"] = INTENT_PERF_OPT
        outcome = S1Outcome(
            y0_status=Y0_READY,
            y0_record_path=y0_record_path,
            frozen_base_path=frozen_base_path if frozen_base_path.exists() else None,
        )

    # Step 1.4: Sizing initializes sizing_model_state.json (cross-round session created).
    sizing_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_SIZING,
        task_id="s1_sizing",
        stage=S1_PREPARE,
        s2_mode=None,
        round_intent=loop_state.get("round_intent"),
        input_paths=[
            str(resolved_case_dir / "case_spec.json"),
            str(resolved_case_dir / "cluster_model_recon.json"),
            str(resolved_case_dir / "workload_replay.json"),
            str(y0_record_path),
        ],
        output_paths=[str(resolved_case_dir / "sizing_model_state.json")],
        resume_id=loop_state.get("active_agent_sessions", {}).get("sizing_session_id"),
        allowed_nodes=(),
        repo_root=resolved_repo,
        hooks=hooks,
    )
    loop_state.setdefault("active_agent_sessions", {})["sizing_session_id"] = sizing_res.session_id

    # Advance to S2_OPTIMIZE (round 1, attempt 1, DEV_OPT).
    loop_state["stage"] = S2_OPTIMIZE
    loop_state["s2_mode"] = S2_MODE_DEV_OPT
    loop_state["current_round"] = 1
    loop_state["current_attempt"] = 1
    _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
    return outcome


# ---------------------------------------------------------------------------
# Stage 2: S2_OPTIMIZE (On-Demand io_scribe -> Architect -> Wave -> Sizing -> Review)
# ---------------------------------------------------------------------------


async def run_s2_wave(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    *,
    s2_mode: Literal["DEV_OPT", "DEBUG_FIX"],
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> S2Outcome:
    """Execute S2_OPTIMIZE with on-demand io_scribe (<=16KB inline), architect base_trunk choice, and wave execution."""
    check_stop_state(case_dir)
    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo = (repo_root or _repo_root_default()).resolve()
    resolved_seal_root = seal_root or paths.DEFAULT_SEAL_ROOT

    spec = state_store.load_case_spec(resolved_case_dir)
    loop_state = _load_loop_state(resolved_case_dir)
    loop_state["stage"] = S2_OPTIMIZE
    loop_state["s2_mode"] = s2_mode
    loop_state["current_round"] = round_id
    loop_state["current_attempt"] = attempt_id

    round_dir = resolved_case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    round_dir.mkdir(parents=True, exist_ok=True)
    wave_manifest_path = round_dir / "wave_manifest.json"
    brief_path = round_dir / "round_context_brief.md"

    # Step 2.1: On-demand io_scribe check (<= 16KB inline directly; > 16KB offload to io_scribe).
    raw_context_text, raw_log_dirs = _collect_round_context_payload(
        resolved_case_dir,
        round_id,
        attempt_id,
        loop_state,
    )
    arch_inputs: list[str] = [
        str(resolved_case_dir / "case_spec.json"),
        str(resolved_case_dir / "loop_state.json"),
        str(resolved_case_dir / "e2e_ledger.jsonl"),
        str(resolved_case_dir / "sizing_model_state.json"),
        str(resolved_case_dir / "shelved_hypotheses.json"),
    ]
    if (resolved_case_dir / "s1_architecture.md").exists():
        arch_inputs.append(str(resolved_case_dir / "s1_architecture.md"))

    inline_for_arch: str | None = None
    if should_invoke_io_scribe(raw_context_text, raw_log_dirs):
        scribe_inputs = list(arch_inputs) + [str(d) for d in raw_log_dirs]
        await _dispatch_role(
            resolved_case_dir,
            role=ROLE_IO_SCRIBE,
            task_id=f"r{round_id}_a{attempt_id}_io_scribe",
            stage=S2_OPTIMIZE,
            s2_mode=s2_mode,
            round_intent=loop_state.get("round_intent"),
            input_paths=scribe_inputs,
            output_paths=[str(brief_path)],
            inline_context=(
                "Distill large raw logs and multi-directory results into round_context_brief.md. "
                "Preserve exact first error locations, counter_evidence entries, and raw file paths."
            ),
            resume_id=None,  # Permanent zero memory!
            allowed_nodes=(),
            repo_root=resolved_repo,
            hooks=hooks,
        )
        arch_inputs.insert(0, str(brief_path))
    else:
        inline_for_arch = raw_context_text

    # Step 2.2: Resume architect to pick base_trunk (100% authority) and write wave_manifest.json.
    had_prev_manifest = wave_manifest_path.is_file()
    prev_manifest_mtime = wave_manifest_path.stat().st_mtime_ns if had_prev_manifest else None
    arch_sid = loop_state.get("active_agent_sessions", {}).get("architect_session_id")
    arch_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_ARCHITECT,
        task_id=f"r{round_id}_a{attempt_id}_architect_plan",
        stage=S2_OPTIMIZE,
        s2_mode=s2_mode,
        round_intent=loop_state.get("round_intent"),
        input_paths=arch_inputs,
        output_paths=[str(wave_manifest_path)],
        inline_context=inline_for_arch,
        resume_id=arch_sid,
        allowed_nodes=(),
        repo_root=resolved_repo,
        hooks=hooks,
    )
    wave_manifest = _read_json(wave_manifest_path)
    manifest_valid = isinstance(wave_manifest, dict) and isinstance(
        wave_manifest.get("tasks"), list
    )
    manifest_fresh = manifest_valid and (
        not had_prev_manifest or wave_manifest_path.stat().st_mtime_ns != prev_manifest_mtime
    )
    if (
        (arch_res.status != "COMPLETED" or arch_res.exit_code != 0) and not manifest_fresh
    ) or not manifest_valid:
        raise RuntimeError(
            f"S2 architect failed to produce valid wave_manifest.json at {wave_manifest_path} "
            f"(status={arch_res.status}, exit_code={arch_res.exit_code}, error={arch_res.error})"
        )
    loop_state.setdefault("active_agent_sessions", {})["architect_session_id"] = arch_res.session_id

    if wave_manifest.get("round_intent"):
        loop_state["round_intent"] = str(wave_manifest["round_intent"])

    resolved_engine_repo = _resolve_engine_repo(spec, resolved_case_dir, hooks)
    base_commit = _resolve_base_commit(wave_manifest, loop_state, spec)

    # Step 2.3: Drive wave_scheduler across sub-waves until all runnable pending tasks finish.
    recon = _read_json(resolved_case_dir / "cluster_model_recon.json")
    if not isinstance(recon, dict):
        recon = {"nodes": _extract_spec_nodes(spec), "devices_per_node": 1}

    quarantined_set = set(loop_state.get("quarantined_nodes") or [])
    all_tasks: list[dict[str, Any]] = list(wave_manifest.get("tasks") or [])
    remaining: list[dict[str, Any]] = [
        t
        for t in all_tasks
        if str(t.get("status", "PENDING")).upper() not in {"PASSED", "SHELVED", "APPROVED_FOR_S3"}
    ]

    all_succeeded: list[str] = []
    all_failed: list[str] = []
    all_timed_out: list[str] = []
    all_counter_evidences: list[dict[str, Any]] = []

    async def _invoke_wave_task(
        *,
        task: dict[str, Any],
        pool: Any,
        case_dir: Path,
        round_dir: Path,
        worktree: Path | None,
        run_tag: str,
        engine_log_dir: Path,
        client_raw_dir: Path,
        heartbeat_fn: Callable[[], None],
    ) -> SessionResult:
        task_id = str(task["task_id"])
        role = str(task.get("role") or ROLE_WORKER)
        task_run_dir = round_dir / "module_runs" / task_id
        kb_domains = list(task.get("kb_domains") or [])
        kb_nav = {
            "topic_files": [
                str(resolved_repo / "kb" / "data" / "topics" / f"{d}.json") for d in kb_domains
            ],
            "entry_ids": list(task.get("kb_ids") or []),
            "queries": [f"python3 -m rsi kb show {d}" for d in kb_domains],
        }
        task_outputs = [
            str(task_run_dir / "worker_result.json"),
            str(task_run_dir / "launch_delta.json"),
        ]
        if task.get("pixelwise_exact") is False:
            task_outputs.append(str(task_run_dir / "accuracy_min.jsonl"))

        heartbeat_fn()
        res = await _dispatch_role(
            case_dir,
            role=role,
            task_id=task_id,
            stage=S2_OPTIMIZE,
            s2_mode=s2_mode,
            round_intent=loop_state.get("round_intent"),
            input_paths=[
                str(case_dir / "case_spec.json"),
                str(wave_manifest_path),
                str(case_dir / "accuracy_subset_lock.json"),
            ],
            kb_nav=kb_nav,
            tool_docs=[
                str(resolved_repo / "docs" / "tools" / "cluster_exec.md"),
                str(resolved_repo / "docs" / "tools" / "accuracy_harness.md"),
                str(resolved_repo / "docs" / "tools" / "aiperf.md"),
            ],
            output_paths=task_outputs,
            verify_cmd=(
                f"python3 -m rsi verify-bundle --case {case_dir.name} "
                f"--mode module_bench --dir {task_run_dir}"
            ),
            inline_context=json.dumps(task, ensure_ascii=False, indent=2),
            resume_id=None,  # Cross-task zero memory for worker & permanent zero memory for profiler
            resume_scope_matches=False,
            worktree=worktree,
            allowed_nodes=pool.nodes,
            run_id=run_tag,
            engine_log_dir=engine_log_dir,
            client_raw_dir=client_raw_dir,
            repo_root=resolved_repo,
            hooks=hooks,
        )
        heartbeat_fn()
        return res

    while remaining:
        check_stop_state(resolved_case_dir)
        pools = wave_scheduler.build_node_pools(recon, remaining, quarantined_set)
        if not pools:
            break
        dispatched_ids = {p.task_id for p in pools}
        batch = [t for t in remaining if str(t["task_id"]) in dispatched_ids]

        report = await wave_scheduler.execute_wave(
            resolved_case_dir,
            round_dir,
            batch,
            pools,
            invoke_fn=_invoke_wave_task,
            quarantined_nodes=quarantined_set,
            heartbeat_timeout_s=hooks.heartbeat_timeout_s if hooks else None,
            cluster_exec_fn=hooks.cluster_exec_fn if hooks else None,
            engine_repo=resolved_engine_repo,
            base_commit=base_commit,
            spec=spec,
            loop_state=loop_state,
            repo_root=resolved_repo,
        )
        all_succeeded.extend(report.succeeded)
        all_failed.extend(report.failed)
        all_timed_out.extend(report.timed_out)
        all_counter_evidences.extend(report.counter_evidences)
        loop_state["quarantined_nodes"] = sorted(quarantined_set)
        remaining = [t for t in remaining if str(t["task_id"]) not in dispatched_ids]

    # Step 2.4: Online sizing update + architect wave review & S3 candidate lock.
    module_result_paths = [
        str(round_dir / "module_runs" / str(t["task_id"]) / "worker_result.json")
        for t in all_tasks
        if (round_dir / "module_runs" / str(t["task_id"]) / "worker_result.json").exists()
    ]
    sizing_sid = loop_state.get("active_agent_sessions", {}).get("sizing_session_id")
    sizing_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_SIZING,
        task_id=f"r{round_id}_a{attempt_id}_sizing_online",
        stage=S2_OPTIMIZE,
        s2_mode=s2_mode,
        round_intent=loop_state.get("round_intent"),
        input_paths=[
            str(resolved_case_dir / "case_spec.json"),
            str(resolved_case_dir / "sizing_model_state.json"),
            *module_result_paths,
        ],
        output_paths=[str(resolved_case_dir / "sizing_model_state.json")],
        resume_id=sizing_sid,
        allowed_nodes=(),
        repo_root=resolved_repo,
        hooks=hooks,
    )
    loop_state.setdefault("active_agent_sessions", {})["sizing_session_id"] = sizing_res.session_id

    wave_summary_inline = json.dumps(
        {
            "succeeded": all_succeeded,
            "failed": all_failed,
            "timed_out": all_timed_out,
            "quarantined_nodes": sorted(quarantined_set),
            "counter_evidences": all_counter_evidences,
        },
        ensure_ascii=False,
        indent=2,
    )
    arch_rev_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_ARCHITECT,
        task_id=f"r{round_id}_a{attempt_id}_architect_review",
        stage=S2_OPTIMIZE,
        s2_mode=s2_mode,
        round_intent=loop_state.get("round_intent"),
        input_paths=[
            str(wave_manifest_path),
            str(resolved_case_dir / "shelved_hypotheses.json"),
            str(resolved_case_dir / "sizing_model_state.json"),
            *module_result_paths,
        ],
        output_paths=[
            str(wave_manifest_path),
            str(resolved_case_dir / "shelved_hypotheses.json"),
        ],
        inline_context=wave_summary_inline,
        resume_id=loop_state["active_agent_sessions"]["architect_session_id"],
        allowed_nodes=(),
        repo_root=resolved_repo,
        hooks=hooks,
    )
    if arch_rev_res.status != "COMPLETED" or arch_rev_res.exit_code != 0:
        raise RuntimeError(
            f"S2 architect_review failed (status={arch_rev_res.status}, "
            f"exit_code={arch_rev_res.exit_code}, error={arch_rev_res.error})"
        )
    loop_state["active_agent_sessions"]["architect_session_id"] = arch_rev_res.session_id

    final_manifest = _read_json(wave_manifest_path, {}) or {}
    final_tasks = list(final_manifest.get("tasks") or [])
    shelved_doc = _read_json(resolved_case_dir / "shelved_hypotheses.json", {}) or {}
    shelved_list = shelved_doc.get("hypotheses") if isinstance(shelved_doc, dict) else []
    shelved_count = len(shelved_list) if isinstance(shelved_list, list) else 0

    shelved_ids: set[str] = {
        str(t["task_id"])
        for t in final_tasks
        if isinstance(t, dict)
        and str(t.get("status", "")).strip().upper() in {"SHELVED", "DROPPED", "REJECTED", "FAILED"}
    }
    for key in ("drop_and_shelve_task_ids", "dropped_branches"):
        raw_dropped = final_manifest.get(key)
        if isinstance(raw_dropped, list):
            for item in raw_dropped:
                if isinstance(item, str) and item.strip():
                    shelved_ids.add(item.strip())
                elif isinstance(item, dict):
                    tid = str(item.get("task_id") or item.get("branch_id") or "").strip()
                    if tid:
                        shelved_ids.add(tid)
    if isinstance(shelved_list, list):
        for hyp in shelved_list:
            if not isinstance(hyp, dict):
                continue
            hyp_round = hyp.get("round")
            if hyp_round is not None:
                try:
                    if int(hyp_round) != round_id:
                        continue
                except (TypeError, ValueError):
                    pass
            tid = str(hyp.get("task_id") or "").strip()
            if tid:
                shelved_ids.add(tid)

    eligible_ids = [tid for tid in all_succeeded if tid not in shelved_ids]
    eligible_set = set(eligible_ids)

    explicit_approved = [
        str(t["task_id"])
        for t in final_tasks
        if isinstance(t, dict)
        and str(t.get("status", "")).strip().upper() == "APPROVED_FOR_S3"
        and str(t.get("task_id", "")) in eligible_set
    ]
    if not explicit_approved:
        explicit_approved = [
            str(t["task_id"])
            for t in final_tasks
            if isinstance(t, dict)
            and str(t.get("status", "")).strip().upper() in {"PASSED", "PASS"}
            and str(t.get("task_id", "")) in eligible_set
        ]
    approved_ids = explicit_approved if explicit_approved else list(eligible_ids)

    if not approved_ids:
        loop_state["stage"] = S2_OPTIMIZE
        loop_state["current_round"] = round_id
        loop_state["current_attempt"] = attempt_id + 1
        _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
        return S2Outcome(
            wave_manifest_path=wave_manifest_path,
            approved_task_ids=[],
            shelved_count=shelved_count,
        )

    loop_state["stage"] = S3_INTEGRATE
    _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
    return S2Outcome(
        wave_manifest_path=wave_manifest_path,
        approved_task_ids=approved_ids,
        shelved_count=shelved_count,
    )


# ---------------------------------------------------------------------------
# Stage 3: S3_INTEGRATE (Merge + Activation + Full Accuracy + Sizing C* + ABBA / Narrow Sweep)
# NOTE: NEVER issues any token and NEVER invokes `auditor` in S3_INTEGRATE!
# ---------------------------------------------------------------------------


async def run_s3_integrate_and_select(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    s2_outcome: S2Outcome,
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> S3Outcome:
    """Execute S3_INTEGRATE: merge, activation_proof, full accuracy, sizing C* -> ABBA / narrow Sweep."""
    check_stop_state(case_dir)
    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo = (repo_root or _repo_root_default()).resolve()
    resolved_seal_root = seal_root or paths.DEFAULT_SEAL_ROOT

    spec = state_store.load_case_spec(resolved_case_dir)
    loop_state = _load_loop_state(resolved_case_dir)
    recon = _read_json(resolved_case_dir / "cluster_model_recon.json", {}) or {}
    quarantined = set(loop_state.get("quarantined_nodes") or [])
    active_nodes = [n for n in _extract_spec_nodes(spec, recon) if n not in quarantined]

    round_dir = resolved_case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    s3_bundle_dir = round_dir / "s3_bundle"
    s3_log_dir = s3_bundle_dir / "engine_logs"
    s3_raw_dir = s3_bundle_dir / "client_raw"
    s3_bundle_dir.mkdir(parents=True, exist_ok=True)
    s3_log_dir.mkdir(parents=True, exist_ok=True)
    s3_raw_dir.mkdir(parents=True, exist_ok=True)

    # Step 3.1: Fresh per-(round, attempt) e2e merges approved tasks, verifies activation & full accuracy.
    e2e_merge_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_E2E,
        task_id=f"r{round_id}_a{attempt_id}_s3_merge",
        stage=S3_INTEGRATE,
        s2_mode=loop_state.get("s2_mode"),
        round_intent=loop_state.get("round_intent"),
        input_paths=[
            str(resolved_case_dir / "case_spec.json"),
            str(s2_outcome.wave_manifest_path),
            str(resolved_case_dir / "accuracy_subset_lock.json"),
        ],
        tool_docs=[
            str(resolved_repo / "docs" / "tools" / "cluster_exec.md"),
            str(resolved_repo / "docs" / "tools" / "accuracy_harness.md"),
            str(resolved_repo / "docs" / "tools" / "aiperf.md"),
        ],
        output_paths=[
            str(s3_bundle_dir / "handoff_manifest.json"),
            str(s3_bundle_dir / "engine_launch.sh"),
            str(s3_bundle_dir / "client_bench.sh"),
            str(s3_bundle_dir / "full_accuracy.jsonl"),
        ],
        inline_context=json.dumps(
            {"approved_task_ids": s2_outcome.approved_task_ids},
            ensure_ascii=False,
        ),
        resume_id=None,  # New attempt -> strictly zero memory across rounds/attempts
        resume_scope_matches=False,
        allowed_nodes=active_nodes,
        run_id=f"{resolved_case_dir.name}_r{round_id}_a{attempt_id}_s3_merge",
        engine_log_dir=s3_log_dir,
        client_raw_dir=s3_raw_dir,
        repo_root=resolved_repo,
        hooks=hooks,
    )
    loop_state.setdefault("active_agent_sessions", {})["e2e_s3_s4_session_id"] = (
        e2e_merge_res.session_id
    )

    if e2e_merge_res.status != "COMPLETED" or e2e_merge_res.exit_code != 0:
        receipt_path = await route_failure_to_debug_fix(
            resolved_case_dir,
            round_id,
            attempt_id,
            failed_stage=S3_INTEGRATE,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            raw_log_dir=s3_log_dir,
            error_summary=e2e_merge_res.error or "S3 integration merge failed",
            suspected_task_ids=s2_outcome.approved_task_ids,
            failure_category="INTEGRATION_CONFLICT",
            repo_root=resolved_repo,
            seal_root=resolved_seal_root,
            hooks=hooks,
        )
        return S3Outcome(ok=False, failure_receipt_path=receipt_path)

    # Verify activation_proof for merged tasks (G13).
    wave_manifest = _read_json(s2_outcome.wave_manifest_path, {}) or {}
    for task in wave_manifest.get("tasks") or []:
        tid = str(task.get("task_id", ""))
        if tid not in s2_outcome.approved_task_ids:
            continue
        proof_spec = task.get("activation_proof")
        if isinstance(proof_spec, dict):
            act_res = _call_verify_activation_proof(s3_bundle_dir, proof_spec)
            if not act_res.activated:
                receipt_path = await route_failure_to_debug_fix(
                    resolved_case_dir,
                    round_id,
                    attempt_id,
                    failed_stage=S3_INTEGRATE,
                    gate_code=act_res.gate_code or G13_ACTIVATION_PROOF_UNMET,
                    raw_log_dir=s3_log_dir,
                    error_summary=act_res.reason or f"activation_proof unmet for {tid}",
                    suspected_task_ids=[tid],
                    failure_category="ACTIVATION_MISSING",
                    repo_root=resolved_repo,
                    seal_root=resolved_seal_root,
                    hooks=hooks,
                )
                return S3Outcome(ok=False, failure_receipt_path=receipt_path)

    # Step 3.2: Full accuracy gate (supports NOT_RUNNABLE first bringup via frozen_base=None).
    subset_lock = _read_json(resolved_case_dir / "accuracy_subset_lock.json", {}) or {}
    accuracy_policy = spec.get("accuracy_policy") or {}
    frozen_base_path = resolved_case_dir / "accuracy" / "frozen_base.jsonl"
    use_frozen_base = (
        frozen_base_path
        if (loop_state.get("y0_status") != Y0_NOT_RUNNABLE and frozen_base_path.exists())
        else None
    )
    requires_tau = any(
        bool(t.get("requires_natural_tau"))
        for t in (wave_manifest.get("tasks") or [])
        if str(t.get("task_id", "")) in s2_outcome.approved_task_ids
    )
    acc_res = _call_verify_paired_accuracy(
        s3_bundle_dir / "full_accuracy.jsonl",
        use_frozen_base,
        subset_lock,
        accuracy_policy,
        is_full=True,
        requires_natural_tau=requires_tau,
    )
    if not acc_res.passed:
        receipt_path = await route_failure_to_debug_fix(
            resolved_case_dir,
            round_id,
            attempt_id,
            failed_stage=S3_INTEGRATE,
            gate_code=acc_res.gate_code or G14_ACCURACY_OR_TAU_FAILED,
            raw_log_dir=s3_log_dir,
            error_summary="; ".join(acc_res.violations) or "S3 full accuracy gate failed",
            suspected_task_ids=s2_outcome.approved_task_ids,
            failure_category="ACCURACY_FAIL",
            repo_root=resolved_repo,
            seal_root=resolved_seal_root,
            hooks=hooks,
        )
        return S3Outcome(ok=False, failure_receipt_path=receipt_path)

    # Step 3.3: Sizing recommends C* and narrow_sweep_grid.
    sizing_rec_path = round_dir / "sizing_recommendation.json"
    sizing_res = await _dispatch_role(
        resolved_case_dir,
        role=ROLE_SIZING,
        task_id=f"r{round_id}_a{attempt_id}_sizing_s3",
        stage=S3_INTEGRATE,
        s2_mode=loop_state.get("s2_mode"),
        round_intent=loop_state.get("round_intent"),
        input_paths=[
            str(resolved_case_dir / "case_spec.json"),
            str(resolved_case_dir / "sizing_model_state.json"),
            str(resolved_case_dir / "e2e_ledger.jsonl"),
            str(s3_bundle_dir / "handoff_manifest.json"),
        ],
        output_paths=[str(sizing_rec_path)],
        resume_id=loop_state.get("active_agent_sessions", {}).get("sizing_session_id"),
        allowed_nodes=(),
        repo_root=resolved_repo,
        hooks=hooks,
    )
    loop_state["active_agent_sessions"]["sizing_session_id"] = sizing_res.session_id
    sizing_rec = _read_json(sizing_rec_path, {}) or {}

    # Step 3.4: E2E executes ABBA on recommended C*.
    abba_verdict_path = s3_bundle_dir / "abba_verdict.json"
    await _dispatch_role(
        resolved_case_dir,
        role=ROLE_E2E,
        task_id=f"r{round_id}_a{attempt_id}_s3_abba",
        stage=S3_INTEGRATE,
        s2_mode=loop_state.get("s2_mode"),
        round_intent=loop_state.get("round_intent"),
        input_paths=[
            str(resolved_case_dir / "case_spec.json"),
            str(sizing_rec_path),
            str(s3_bundle_dir / "handoff_manifest.json"),
        ],
        output_paths=[str(abba_verdict_path), str(s3_bundle_dir / "handoff_manifest.json")],
        inline_context=(
            "Run ABBA verification strictly on sizing_recommendation.json concurrency_c_star. "
            "If prediction holds and SLA is met, lock C* directly without probing higher concurrency."
        ),
        resume_id=e2e_merge_res.session_id,
        resume_scope_matches=True,
        allowed_nodes=active_nodes,
        run_id=f"{resolved_case_dir.name}_r{round_id}_a{attempt_id}_s3_abba",
        engine_log_dir=s3_log_dir,
        client_raw_dir=s3_raw_dir,
        repo_root=resolved_repo,
        hooks=hooks,
    )

    abba_verdict = _read_json(abba_verdict_path, {}) or {}
    sla_tiers = (spec.get("benchmark") or {}).get("sla_tiers") or spec.get("sla_tiers") or []
    y0_status_cur = str(loop_state.get("y0_status") or "")
    reconciliation = reconcile_sizing_in_s3(
        sizing_rec,
        abba_verdict,
        abba_verdict.get("narrow_sweep_results"),
        sla_tiers=sla_tiers if isinstance(sla_tiers, list) else [],
        y0_status=y0_status_cur,
    )

    # Exception 9: If C* missed SLA or prediction was miscalibrated and sweep points not yet probed,
    # dispatch e2e for narrow Sweep over sizing_recommendation.narrow_sweep_grid.
    if reconciliation["sweep_triggered"] and not reconciliation["ok"]:
        await _dispatch_role(
            resolved_case_dir,
            role=ROLE_E2E,
            task_id=f"r{round_id}_a{attempt_id}_s3_narrow_sweep",
            stage=S3_INTEGRATE,
            s2_mode=loop_state.get("s2_mode"),
            round_intent=loop_state.get("round_intent"),
            input_paths=[
                str(resolved_case_dir / "case_spec.json"),
                str(sizing_rec_path),
                str(abba_verdict_path),
            ],
            output_paths=[str(abba_verdict_path), str(s3_bundle_dir / "handoff_manifest.json")],
            inline_context=(
                "Recommended C* missed SLA or sizing prediction drifted. Execute narrow Sweep "
                "strictly across sizing_recommendation.narrow_sweep_grid and record results."
            ),
            resume_id=e2e_merge_res.session_id,
            resume_scope_matches=True,
            allowed_nodes=active_nodes,
            run_id=f"{resolved_case_dir.name}_r{round_id}_a{attempt_id}_s3_sweep",
            engine_log_dir=s3_log_dir,
            client_raw_dir=s3_raw_dir,
            repo_root=resolved_repo,
            hooks=hooks,
        )
        abba_verdict = _read_json(abba_verdict_path, {}) or {}
        reconciliation = reconcile_sizing_in_s3(
            sizing_rec,
            abba_verdict,
            abba_verdict.get("narrow_sweep_results"),
            sla_tiers=sla_tiers if isinstance(sla_tiers, list) else [],
            y0_status=y0_status_cur,
        )

    if reconciliation["sweep_triggered"]:
        _record_sizing_calibration_feedback(
            resolved_case_dir,
            round_id=round_id,
            attempt_id=attempt_id,
            reconciliation=reconciliation,
        )

    if not reconciliation["ok"]:
        receipt_path = await route_failure_to_debug_fix(
            resolved_case_dir,
            round_id,
            attempt_id,
            failed_stage=S3_INTEGRATE,
            gate_code=G15_FORMAL_CONTRACT_VIOLATION,
            raw_log_dir=s3_log_dir,
            error_summary="ABBA and narrow Sweep found no SLA-compliant operating point",
            suspected_task_ids=s2_outcome.approved_task_ids,
            failure_category="ABBA_FAIL",
            repo_root=resolved_repo,
            seal_root=resolved_seal_root,
            hooks=hooks,
        )
        return S3Outcome(ok=False, failure_receipt_path=receipt_path)

    # Persist locked operating point into handoff_manifest.json & abba_verdict.json.
    manifest = _read_json(s3_bundle_dir / "handoff_manifest.json", {}) or {}
    locked_op = dict(manifest.get("locked_operating_point") or {})
    locked_op["candidate_concurrency"] = reconciliation["selected_concurrency"]
    locked_op["concurrency"] = reconciliation["selected_concurrency"]
    locked_op["selection_method"] = reconciliation["selection_method"]
    if "pool_config" not in locked_op:
        locked_op["pool_config"] = (sizing_rec.get("recommended_operating_point") or {}).get(
            "pool_config", {}
        )
    manifest["locked_operating_point"] = locked_op
    state_store.atomic_write_json(s3_bundle_dir / "handoff_manifest.json", manifest)

    abba_verdict["selection_method"] = reconciliation["selection_method"]
    abba_verdict["sweep_triggered"] = reconciliation["sweep_triggered"]
    abba_verdict["selected_concurrency"] = reconciliation["selected_concurrency"]
    abba_verdict["sizing_error_pct"] = reconciliation["sizing_error_pct"]
    abba_verdict["accuracy_score"] = float(acc_res.cand_acc)
    if y0_status_cur == Y0_NOT_RUNNABLE:
        for rel_key in ("gain_pct", "relative_gain_pct", "baseline_tok_s_per_unit"):
            abba_verdict.pop(rel_key, None)
    abba_verdict["passed"] = True
    state_store.atomic_write_json(abba_verdict_path, abba_verdict)

    # Step 3.5: Run s3_gate bundle verification (still NO auditor in S3!).
    gate_res = _call_verify_bundle(
        s3_bundle_dir,
        spec,
        loop_state,
        mode="s3_gate",
        case_dir=resolved_case_dir,
    )
    if not gate_res.passed:
        receipt_path = await route_failure_to_debug_fix(
            resolved_case_dir,
            round_id,
            attempt_id,
            failed_stage=S3_INTEGRATE,
            gate_code=gate_res.gate_code or G15_FORMAL_CONTRACT_VIOLATION,
            raw_log_dir=s3_log_dir,
            error_summary="; ".join(gate_res.violations) or "s3_gate bundle verification failed",
            suspected_task_ids=s2_outcome.approved_task_ids,
            repo_root=resolved_repo,
            seal_root=resolved_seal_root,
            hooks=hooks,
        )
        return S3Outcome(ok=False, failure_receipt_path=receipt_path)

    commit_c = gate_res.commit_c or str(manifest.get("commit_sha") or "")
    loop_state["stage"] = S4_FORMAL
    _update_board_state(
        resolved_case_dir,
        loop_state,
        s3_reconciliation={
            "recommended_concurrency": reconciliation["recommended_concurrency"],
            "abba_verified": reconciliation["abba_verified"],
            "sweep_triggered": reconciliation["sweep_triggered"],
            "probed_points": reconciliation["probed_points"],
            "selected_concurrency": reconciliation["selected_concurrency"],
            "sizing_error_pct": reconciliation["sizing_error_pct"],
        },
    )
    _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)

    return S3Outcome(
        ok=True,
        s3_bundle_dir=s3_bundle_dir,
        commit_c=commit_c,
        locked_operating_point=locked_op,
    )


# ---------------------------------------------------------------------------
# Stage 4: S4_FORMAL (Pure Python 6-Step Zero-Cache + Honest Ledger + Post-Run Zero-Memory Auditor)
# ---------------------------------------------------------------------------


async def run_formal_bench(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    s3_bundle_dir: Path,
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> FormalOutcome:
    """Execute S4_FORMAL: 6-step pure-Python zero-cache run, honest ledger append, post-run zero-memory auditor."""
    check_stop_state(case_dir)
    resolved_case_dir = Path(case_dir).resolve()
    resolved_bundle_dir = Path(s3_bundle_dir).resolve()
    resolved_repo = (repo_root or _repo_root_default()).resolve()
    resolved_seal_root = seal_root or paths.DEFAULT_SEAL_ROOT

    spec = state_store.load_case_spec(resolved_case_dir)
    loop_state = _load_loop_state(resolved_case_dir)
    case_instance_id = str(loop_state["case_instance_id"])

    round_dir = resolved_case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    s4_run_dir = round_dir / "s4_run"
    s4_log_dir = s4_run_dir / "engine_logs"
    s4_run_dir.mkdir(parents=True, exist_ok=True)
    s4_log_dir.mkdir(parents=True, exist_ok=True)

    run_id = f"{resolved_case_dir.name}_r{round_id}_a{attempt_id}_s4"
    run_tag = run_id

    # Idempotent two-phase recovery: if Step 1-6 already finished with a compliant s4_run
    # awaiting post-run audit (not yet committed to e2e_ledger.jsonl), reuse it directly and
    # skip re-running the formal benchmark!
    in_flight = loop_state.get("formal_run_in_flight")
    is_awaiting_audit = (
        isinstance(in_flight, dict)
        and str(in_flight.get("phase") or "").upper() == "AWAITING_AUDIT"
        and int(in_flight.get("round", -1) or -1) == round_id
        and int(in_flight.get("attempt", -1) or -1) == attempt_id
    )
    reused_existing = False
    commit_c = ""
    manifest: dict[str, Any] = {}
    v_res: BundleVerificationResult | None = None

    if not _ledger_has_final_run_id(resolved_case_dir, run_id) and (
        is_awaiting_audit or (s4_run_dir / "client_raw").is_dir()
    ):
        cand_v_res = _call_verify_bundle(
            s4_run_dir,
            spec,
            loop_state,
            mode="formal_e2e",
            case_dir=resolved_case_dir,
        )
        if cand_v_res.passed:
            manifest = _read_json(resolved_bundle_dir / "handoff_manifest.json", {}) or {}
            commit_c = cand_v_res.commit_c or str(
                manifest.get("commit_sha")
                or (in_flight.get("commit_c") if isinstance(in_flight, dict) else "")
                or ""
            )
            v_res = cand_v_res
            reused_existing = True

    if not reused_existing:
        try:
            commit_c, manifest, v_res = await _execute_six_step_formal_run(
                resolved_case_dir,
                spec,
                loop_state,
                bundle_dir=resolved_bundle_dir,
                run_dir=s4_run_dir,
                run_id=run_id,
                run_tag=run_tag,
                round_id=round_id,
                attempt_id=attempt_id,
                seal_root=resolved_seal_root,
                repo_root=resolved_repo,
                hooks=hooks,
            )
        except GateError as exc:
            loop_state["formal_run_in_flight"] = None
            _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
            await route_failure_to_debug_fix(
                resolved_case_dir,
                round_id,
                attempt_id,
                failed_stage=S4_FORMAL,
                gate_code=exc.gate_code,
                raw_log_dir=s4_log_dir,
                error_summary=exc.detail,
                failure_category="FORMAL_CONTRACT_FAIL",
                repo_root=resolved_repo,
                seal_root=resolved_seal_root,
                hooks=hooks,
            )
            return FormalOutcome(audit_verdict="CRASHED")
        except Exception as exc:  # noqa: BLE001
            loop_state["formal_run_in_flight"] = None
            _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
            await route_failure_to_debug_fix(
                resolved_case_dir,
                round_id,
                attempt_id,
                failed_stage=S4_FORMAL,
                gate_code=G15_FORMAL_CONTRACT_VIOLATION,
                raw_log_dir=s4_log_dir,
                error_summary=f"S4 formal benchmark crashed: {exc}",
                failure_category="RUNTIME_CRASH",
                repo_root=resolved_repo,
                seal_root=resolved_seal_root,
                hooks=hooks,
            )
            return FormalOutcome(audit_verdict="CRASHED")

        if not v_res.passed:
            loop_state["formal_run_in_flight"] = None
            _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
            await route_failure_to_debug_fix(
                resolved_case_dir,
                round_id,
                attempt_id,
                failed_stage=S4_FORMAL,
                gate_code=v_res.gate_code or G15_FORMAL_CONTRACT_VIOLATION,
                raw_log_dir=s4_log_dir,
                error_summary="; ".join(v_res.violations) or "formal_e2e contract check failed",
                failure_category="FORMAL_CONTRACT_FAIL",
                repo_root=resolved_repo,
                seal_root=resolved_seal_root,
                hooks=hooks,
            )
            return FormalOutcome(audit_verdict="CRASHED")

    assert v_res is not None

    # Persist AWAITING_AUDIT before invoking zero-memory auditor (NEVER append S4_FORMAL_PASS before audit!).
    in_flight_doc = dict(loop_state.get("formal_run_in_flight") or {})
    in_flight_doc.update(
        {
            "run_id": run_id,
            "run_tag": run_tag,
            "round": round_id,
            "attempt": attempt_id,
            "run_dir": str(s4_run_dir.relative_to(resolved_case_dir)),
            "bundle_dir": str(resolved_bundle_dir.relative_to(resolved_case_dir)),
            "commit_c": commit_c,
            "phase": "AWAITING_AUDIT",
            "measurement_completed_at": in_flight_doc.get("measurement_completed_at")
            or _utc_now_iso(),
        }
    )
    loop_state["formal_run_in_flight"] = in_flight_doc
    _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)

    # Post-run Step 7: Issue one-time audit token and invoke PERMANENT ZERO-MEMORY auditor.
    audit_token = state_store.issue_or_consume_audit_token(
        resolved_seal_root,
        case_instance_id,
        action="issue",
        run_dir=str(s4_run_dir),
        commit_c=commit_c,
    )
    audit_receipt_path = s4_run_dir / "audit_receipt.json"
    await _dispatch_role(
        resolved_case_dir,
        role=ROLE_AUDITOR,
        task_id=f"r{round_id}_a{attempt_id}_auditor",
        stage=S4_FORMAL,
        s2_mode=loop_state.get("s2_mode"),
        round_intent=loop_state.get("round_intent"),
        input_paths=[
            str(resolved_case_dir / "case_spec.json"),
            str(resolved_bundle_dir / "handoff_manifest.json"),
            str(resolved_bundle_dir / "full_accuracy.jsonl"),
            str(resolved_bundle_dir / "abba_verdict.json"),
            str(s4_run_dir / "meta_and_git.json"),
            str(s4_run_dir / "run_invocation.json"),
            str(s4_run_dir / "pre_score_cache_zero.json"),
            str(s4_run_dir / "client_raw"),
            str(s4_log_dir),
        ],
        output_paths=[str(audit_receipt_path)],
        inline_context=(
            f"Independent zero-memory post-run audit for commit_c={commit_c}. "
            f"One-time audit token: {audit_token}"
        ),
        verify_cmd=(
            f"python3 -m rsi audit-sign --case {resolved_case_dir.name} --run-dir {s4_run_dir} "
            f"--verdict <PASS|REJECT> --notes <md> --audit-token {audit_token}"
        ),
        resume_id=None,  # Permanent zero memory strictly enforced!
        allowed_nodes=(),
        repo_root=resolved_repo,
        hooks=hooks,
    )

    audit_receipt = _read_json(audit_receipt_path)
    receipt_commit = str(
        (audit_receipt or {}).get("commit_c") or (audit_receipt or {}).get("commit_sha") or ""
    )
    raw_verdict = str((audit_receipt or {}).get("verdict") or "REJECT").upper()
    commit_bound_ok = bool(receipt_commit) and receipt_commit.lower() == commit_c.lower()
    audit_passed = isinstance(audit_receipt, dict) and raw_verdict == "PASS" and commit_bound_ok
    final_verdict: Literal["PASS", "REJECT"] = "PASS" if audit_passed else "REJECT"
    receipt_sha256 = _sha256_file(audit_receipt_path) if audit_receipt_path.exists() else None

    # Compute metrics, single-source SLA, verified actual concurrency, and verified accuracy score.
    tok_s_per_unit = float(v_res.metrics.get("tok_s_per_unit", 0.0))
    sla_satisfied = _call_evaluate_sla_tiers(v_res.metrics, spec)
    locked_op = dict(manifest.get("locked_operating_point") or {})
    verified_concurrency = _extract_verified_concurrency(v_res.metrics)
    if verified_concurrency is not None:
        locked_op["concurrency"] = verified_concurrency
        locked_op["candidate_concurrency"] = verified_concurrency

    acc_gate = _call_verify_accuracy_gates(
        resolved_bundle_dir,
        spec,
        loop_state,
        mode="s3_gate",
        case_dir=resolved_case_dir,
    )
    verified_accuracy_score = float(acc_gate.cand_acc) if acc_gate.passed else 0.0

    prev_champ = loop_state.get("best_champion")
    is_new_champion = False
    if audit_passed and sla_satisfied:
        if not isinstance(prev_champ, dict) or prev_champ.get("tok_s_per_unit") is None:
            is_new_champion = True
        else:
            cmp_res = reconcile_champion_comparison(
                prev_champ,
                {
                    "operating_point": locked_op,
                    "tok_s_per_unit": tok_s_per_unit,
                    "sla_satisfied": sla_satisfied,
                },
            )
            is_new_champion = bool(cmp_res["candidate_beats_baseline"])

    # Unconditional 100% honest ledger append ONCE after post-run audit verdict is known.
    wave_manifest = _read_json(round_dir / "wave_manifest.json", {}) or {}
    base_trunk_sha = (wave_manifest.get("base_trunk") or {}).get("commit_sha") or (
        wave_manifest.get("base_trunk") or {}
    ).get("commit")
    ledger_entry: dict[str, Any] = {
        "schema_version": "rsi.e2e_ledger_entry.v1",
        "run_id": run_id,
        "case_id": resolved_case_dir.name,
        "entry_type": "S4_FORMAL_PASS" if audit_passed else "S4_FORMAL_REJECTED",
        "round": round_id,
        "attempt": attempt_id,
        "commit_sha": commit_c,
        "base_trunk_sha": base_trunk_sha,
        "is_new_champion": is_new_champion,
        "tok_s_per_unit": tok_s_per_unit,
        "physical_device_count": v_res.physical_device_count,
        "sla_satisfied": sla_satisfied,
        "formal_metrics": v_res.metrics,
        "accuracy_score": verified_accuracy_score,
        "audit_verdict": final_verdict,
        "audit_receipt_sha256": receipt_sha256,
        "run_dir": str(s4_run_dir.relative_to(resolved_case_dir)),
        "recorded_at": _utc_now_iso(),
    }
    if _ledger_has_final_run_id(resolved_case_dir, run_id):
        ledger_sha = ""
    else:
        ledger_sha = state_store.append_ledger_entry(
            resolved_case_dir,
            resolved_seal_root,
            case_instance_id,
            ledger_entry,
        )
    loop_state["formal_run_in_flight"] = None

    if not audit_passed:
        _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
        reason = f"Auditor rejected S4 formal run (verdict={raw_verdict}, commit_bound_ok={commit_bound_ok})"
        await route_failure_to_debug_fix(
            resolved_case_dir,
            round_id,
            attempt_id,
            failed_stage=S4_FORMAL,
            gate_code=G16_AUDITOR_REJECTED,
            raw_log_dir=s4_log_dir,
            error_summary=reason,
            failure_category="AUDITOR_REJECT",
            repo_root=resolved_repo,
            seal_root=resolved_seal_root,
            hooks=hooks,
        )
        return FormalOutcome(
            ledger_entry_sha256=ledger_sha,
            audit_verdict="REJECT",
            best_champion_updated=False,
            frozen_base_newly_locked=False,
        )

    # Deferred frozen_base.jsonl lock for first architecture_bringup after NOT_RUNNABLE.
    frozen_base_newly_locked = False
    frozen_base_path = resolved_case_dir / "accuracy" / "frozen_base.jsonl"
    full_acc_path = resolved_bundle_dir / "full_accuracy.jsonl"
    if (
        loop_state.get("y0_status") == Y0_NOT_RUNNABLE
        and not frozen_base_path.exists()
        and full_acc_path.exists()
    ):
        frozen_base_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(full_acc_path, frozen_base_path)
        loop_state["y0_status"] = Y0_READY
        frozen_base_newly_locked = True

    # Dual-pointer update:
    # - working_trunk ALWAYS updates on auditor PASS (regardless of score: 80, 115, or 205).
    # - best_champion ONLY updates when SLA satisfied AND strictly higher than historical max.
    now_iso = _utc_now_iso()
    rel_bundle = str(resolved_bundle_dir.relative_to(resolved_case_dir))
    loop_state["working_trunk"] = {
        "commit": commit_c,
        "bundle_path": rel_bundle,
        "operating_point": locked_op,
        "tok_s_per_unit": tok_s_per_unit,
        "source_round": round_id,
        "updated_at": now_iso,
    }
    if is_new_champion:
        loop_state["best_champion"] = {
            "commit": commit_c,
            "bundle_path": rel_bundle,
            "operating_point": locked_op,
            "tok_s_per_unit": tok_s_per_unit,
            "ledger_run_id": run_id,
            "updated_at": now_iso,
        }

    # Clear active failure banner and advance directly to next round S2_OPTIMIZE (DEV_OPT).
    loop_state["active_failure_receipt"] = {
        "present": False,
        "gate_code": None,
        "source_stage": None,
        "summary": None,
        "receipt_path": None,
    }
    loop_state["active_agent_sessions"]["e2e_s3_s4_session_id"] = None
    loop_state["stage"] = S2_OPTIMIZE
    loop_state["s2_mode"] = S2_MODE_DEV_OPT
    loop_state["current_round"] = round_id + 1
    loop_state["current_attempt"] = 1

    extra_seal = (
        [str(audit_receipt_path.relative_to(resolved_case_dir))]
        if audit_receipt_path.exists()
        else None
    )
    _save_loop_state_and_seal(
        resolved_case_dir,
        loop_state,
        seal_root=resolved_seal_root,
        extra_rel_paths=extra_seal,
    )

    return FormalOutcome(
        ledger_entry_sha256=ledger_sha,
        audit_verdict="PASS",
        best_champion_updated=is_new_champion,
        frozen_base_newly_locked=frozen_base_newly_locked,
    )


# ---------------------------------------------------------------------------
# Exceptions 2 & 3: Interrupted Formal Run Reconciliation (<= 30s Probe)
# ---------------------------------------------------------------------------


async def _default_remote_probe(
    *,
    nodes: list[str],
    run_tag: str,
    repo_root: Path,
    spec: dict[str, Any] | None = None,
    case_dir: Path | None = None,
    engine_log_dir: Path | None = None,
) -> dict[str, Any]:
    tool_path = repo_root / "tools" / "managed_cluster_exec.py"
    if not tool_path.exists() or not nodes:
        return {"alive": False, "healthy": False}

    argv: list[str] = [
        sys.executable,
        str(tool_path),
        "--probe-only",
        "--nodes",
        ",".join(nodes),
        "--run-tag",
        run_tag,
    ]
    if hasattr(wave_scheduler, "_resolve_cluster_exec_options"):
        cfg_path, jump_tpl, probe_cmd, cleanup_tpl, _ = (
            wave_scheduler._resolve_cluster_exec_options(
                spec=spec,
                case_dir=case_dir,
                engine_log_dir=engine_log_dir,
            )
        )
        if cfg_path is not None:
            argv.extend(["--config", str(cfg_path)])
        if jump_tpl:
            argv.extend(["--jump-cmd-template", jump_tpl])
        if probe_cmd:
            argv.extend(["--idle-probe-cmd", probe_cmd])
        if cleanup_tpl:
            argv.extend(["--cleanup-cmd-template", cleanup_tpl])

    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, _ = await proc.communicate()
    try:
        parsed = json.loads(out.decode("utf-8", errors="replace").strip() or "{}")
        if isinstance(parsed, dict):
            return {
                "alive": bool(parsed.get("run_active", False)),
                "healthy": bool(parsed.get("healthy", True)),
            }
    except json.JSONDecodeError:
        pass
    return {"alive": False, "healthy": False}


async def _reconcile_interrupted_formal_run_async(
    case_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
    probe_timeout_s: float = 30.0,
) -> Literal["NOOP", "REATTACHED", "RECOVERED_FROM_RAW", "ROLLED_BACK_TO_DEBUG_FIX"]:
    """Reconcile an in-flight formal run after disconnect/restart within bounded <=30s probe."""
    in_flight = loop_state.get("formal_run_in_flight")
    if not isinstance(in_flight, dict):
        return "NOOP"

    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo = (repo_root or _repo_root_default()).resolve()
    resolved_seal_root = seal_root or paths.DEFAULT_SEAL_ROOT
    case_instance_id = str(loop_state["case_instance_id"])

    run_dir_rel = str(in_flight.get("run_dir") or "")
    run_dir = (resolved_case_dir / run_dir_rel).resolve()
    run_tag = str(in_flight.get("run_tag") or in_flight.get("run_id") or "")
    run_id = str(in_flight.get("run_id") or run_tag)
    nodes = list(in_flight.get("nodes") or _extract_spec_nodes(spec))
    round_id = int(in_flight.get("round", loop_state.get("current_round", 1)) or 1)
    attempt_id = int(in_flight.get("attempt", loop_state.get("current_attempt", 1)) or 1)
    commit_c = in_flight.get("commit_c")
    phase = str(in_flight.get("phase") or "").upper()
    is_s4_run = (
        round_id >= 1 or str(loop_state.get("stage") or "") == S4_FORMAL or run_dir.name == "s4_run"
    )

    # Idempotency guard: if a final ledger entry for this run_id already exists, just clear flag.
    if run_id and _ledger_has_final_run_id(resolved_case_dir, run_id):
        loop_state["formal_run_in_flight"] = None
        _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
        return "NOOP"

    # Two-phase post-measurement / pre-audit recovery:
    # NEVER fabricate an un-audited S4_FORMAL_PASS ledger entry and NEVER re-run the formal bench!
    if phase == "AWAITING_AUDIT":
        v_check = _call_verify_bundle(
            run_dir,
            spec,
            loop_state,
            mode="formal_e2e",
            case_dir=resolved_case_dir,
        )
        if v_check.passed:
            if is_s4_run:
                loop_state["stage"] = S4_FORMAL
            in_flight_keep = dict(in_flight)
            in_flight_keep["phase"] = "AWAITING_AUDIT"
            if v_check.commit_c:
                in_flight_keep["commit_c"] = v_check.commit_c
            loop_state["formal_run_in_flight"] = in_flight_keep
            _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
            return "RECOVERED_FROM_RAW"

    bounded_timeout = min(max(float(probe_timeout_s), 0.1), 30.0)
    try:
        if hooks is not None and hooks.remote_probe_fn is not None:
            probe_res = await asyncio.wait_for(
                _maybe_await(
                    hooks.remote_probe_fn(
                        case_dir=resolved_case_dir,
                        run_dir=run_dir,
                        run_tag=run_tag,
                        nodes=nodes,
                        in_flight=in_flight,
                    )
                ),
                timeout=bounded_timeout,
            )
        else:
            probe_res = await asyncio.wait_for(
                _default_remote_probe(
                    nodes=nodes,
                    run_tag=run_tag,
                    repo_root=resolved_repo,
                    spec=spec,
                    case_dir=resolved_case_dir,
                    engine_log_dir=run_dir / "engine_logs",
                ),
                timeout=bounded_timeout,
            )
    except TimeoutError:
        probe_res = {"alive": False, "healthy": False, "timed_out": True}

    # Case A: Remote process still alive & healthy -> re-attach and wait for completion.
    if (
        isinstance(probe_res, dict)
        and probe_res.get("alive") is True
        and probe_res.get("healthy", True) is not False
    ):
        wait_fn = probe_res.get("wait_fn")
        if callable(wait_fn):
            await _maybe_await(wait_fn())
        return "REATTACHED"

    # Case B1 (Exception 3): Remote exited, check if complete raw export can be recovered.
    recovered_entry = _call_recover_uncommitted_export(run_dir, resolved_case_dir, spec, loop_state)
    if recovered_entry is not None:
        if is_s4_run:
            # S4 formal runs MUST still pass independent zero-memory auditor before S4_FORMAL_PASS!
            # Transition in-flight marker to AWAITING_AUDIT so run_formal_bench resumes directly
            # at auditor without launching the formal benchmark a second time.
            upgraded = dict(in_flight)
            upgraded.update(
                {
                    "run_id": run_id,
                    "run_tag": run_tag,
                    "round": round_id,
                    "attempt": attempt_id,
                    "run_dir": run_dir_rel,
                    "commit_c": recovered_entry.get("commit_sha") or commit_c,
                    "phase": "AWAITING_AUDIT",
                    "measurement_completed_at": upgraded.get("measurement_completed_at")
                    or _utc_now_iso(),
                }
            )
            loop_state["stage"] = S4_FORMAL
            loop_state["formal_run_in_flight"] = upgraded
            _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
            return "RECOVERED_FROM_RAW"

        # Exempt Y0 baseline recovery (no S4 auditor required unless boot_fix applied).
        recovered_entry["recovered_from_raw"] = True
        state_store.append_ledger_entry(
            resolved_case_dir,
            resolved_seal_root,
            case_instance_id,
            recovered_entry,
        )
        loop_state["formal_run_in_flight"] = None
        _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
        return "RECOVERED_FROM_RAW"

    # Case B2 (Exception 2): Remote dead & raw export incomplete -> pull logs, zero devices,
    # append INTERRUPTED_INCOMPLETE to ledger, and route to DEBUG_FIX (zero deadlock).
    engine_log_dir = run_dir / "engine_logs"
    engine_log_dir.mkdir(parents=True, exist_ok=True)
    quarantined = set(loop_state.get("quarantined_nodes") or [])
    cleanup_receipt = await wave_scheduler.verify_node_clean_or_quarantine(
        nodes,
        case_id=resolved_case_dir.name,
        run_tag=run_tag,
        engine_log_dir=engine_log_dir,
        quarantined_nodes=quarantined,
        cluster_exec_fn=hooks.cluster_exec_fn if hooks else None,
        spec=spec,
        case_dir=resolved_case_dir,
        repo_root=resolved_repo,
    )
    if cleanup_receipt.newly_quarantined:
        loop_state["quarantined_nodes"] = sorted(quarantined)

    state_store.append_ledger_entry(
        resolved_case_dir,
        resolved_seal_root,
        case_instance_id,
        {
            "schema_version": "rsi.e2e_ledger_entry.v1",
            "run_id": run_id,
            "case_id": resolved_case_dir.name,
            "entry_type": "INTERRUPTED_INCOMPLETE",
            "status": "INTERRUPTED_INCOMPLETE",
            "round": round_id,
            "attempt": attempt_id,
            "commit_sha": commit_c,
            "base_trunk_sha": None,
            "is_new_champion": False,
            "tok_s_per_unit": 0.0,
            "physical_device_count": _extract_physical_device_count(spec),
            "sla_satisfied": False,
            "formal_metrics": {},
            "accuracy_score": 0.0,
            "audit_verdict": "INTERRUPTED_INCOMPLETE",
            "audit_receipt_sha256": None,
            "run_dir": run_dir_rel,
            "recorded_at": _utc_now_iso(),
        },
    )
    loop_state["formal_run_in_flight"] = None
    _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)

    await route_failure_to_debug_fix(
        resolved_case_dir,
        round_id,
        attempt_id,
        failed_stage=S4_FORMAL,
        gate_code=G15_FORMAL_CONTRACT_VIOLATION,
        raw_log_dir=engine_log_dir,
        error_summary="Interrupted formal benchmark exited with incomplete raw export",
        failure_category="RUNTIME_CRASH",
        repo_root=resolved_repo,
        seal_root=resolved_seal_root,
        hooks=hooks,
    )
    return "ROLLED_BACK_TO_DEBUG_FIX"


def reconcile_interrupted_formal_run(
    case_dir: Path,
    spec_or_repo_root: dict[str, Any] | Path,
    loop_state_or_seal_root: dict[str, Any] | Path,
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
    probe_timeout_s: float = 30.0,
) -> Any:
    """Reconcile interrupted formal runs; supports both async `(case_dir, spec, loop_state)`
    and sync CLI `(case_dir, repo_root, seal_root)` call conventions.
    """
    if isinstance(spec_or_repo_root, (Path, str)) and isinstance(
        loop_state_or_seal_root, (Path, str)
    ):
        resolved_case = Path(case_dir).resolve()
        resolved_repo = Path(spec_or_repo_root).resolve()
        resolved_seal = Path(loop_state_or_seal_root).resolve()
        spec = state_store.load_case_spec(resolved_case)
        loop_state = _load_loop_state(resolved_case)
        return asyncio.run(
            _reconcile_interrupted_formal_run_async(
                resolved_case,
                spec,
                loop_state,
                repo_root=resolved_repo,
                seal_root=resolved_seal,
                hooks=hooks,
                probe_timeout_s=probe_timeout_s,
            )
        )
    return _reconcile_interrupted_formal_run_async(
        case_dir,
        spec_or_repo_root,  # type: ignore[arg-type]
        loop_state_or_seal_root,  # type: ignore[arg-type]
        repo_root=repo_root,
        seal_root=seal_root,
        hooks=hooks,
        probe_timeout_s=probe_timeout_s,
    )


_reconcile_interrupted_formal_run = reconcile_interrupted_formal_run


# ---------------------------------------------------------------------------
# Sole Exception Rollback Funnel: route_failure_to_debug_fix
# ---------------------------------------------------------------------------


def _infer_failure_category(
    failed_stage: Literal["S3_INTEGRATE", "S4_FORMAL"],
    gate_code: str | None,
) -> str:
    if gate_code == G13_ACTIVATION_PROOF_UNMET:
        return "ACTIVATION_MISSING"
    if gate_code == G14_ACCURACY_OR_TAU_FAILED:
        return "ACCURACY_FAIL"
    if gate_code == G16_AUDITOR_REJECTED:
        return "AUDITOR_REJECT"
    if gate_code == G15_FORMAL_CONTRACT_VIOLATION:
        return "FORMAL_CONTRACT_FAIL" if failed_stage == S4_FORMAL else "ABBA_FAIL"
    return "INTEGRATION_CONFLICT" if failed_stage == S3_INTEGRATE else "RUNTIME_CRASH"


async def route_failure_to_debug_fix(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    *,
    failed_stage: Literal["S3_INTEGRATE", "S4_FORMAL"],
    gate_code: str | None,
    raw_log_dir: Path,
    error_summary: str,
    suspected_task_ids: list[str] | None = None,
    failure_category: str | None = None,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> Path:
    """Sole rollback funnel: write `failure_receipt.json` and transition to S2_OPTIMIZE (DEBUG_FIX)."""
    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo = (repo_root or _repo_root_default()).resolve()
    resolved_seal_root = seal_root or paths.DEFAULT_SEAL_ROOT
    resolved_log_dir = Path(raw_log_dir).resolve()

    round_dir = resolved_case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    round_dir.mkdir(parents=True, exist_ok=True)
    receipt_path = round_dir / "failure_receipt.json"
    brief_path = round_dir / "round_context_brief.md"

    loop_state = _load_loop_state(resolved_case_dir)
    distilled_summary = error_summary

    # On-demand io_scribe only when raw failure logs exceed 16KB threshold.
    if should_invoke_io_scribe(error_summary, [resolved_log_dir]):
        await _dispatch_role(
            resolved_case_dir,
            role=ROLE_IO_SCRIBE,
            task_id=f"r{round_id}_a{attempt_id}_failure_scribe",
            stage=failed_stage,
            s2_mode=S2_MODE_DEBUG_FIX,
            round_intent=loop_state.get("round_intent"),
            input_paths=[str(resolved_log_dir)],
            output_paths=[str(brief_path)],
            inline_context=f"Summarize failure logs for {failed_stage} ({gate_code}): {error_summary}",
            resume_id=None,  # Permanent zero memory!
            allowed_nodes=(),
            repo_root=resolved_repo,
            hooks=hooks,
        )
        if brief_path.exists():
            distilled_summary = brief_path.read_text(encoding="utf-8")

    # Optionally let e2e enrich failure_receipt.json when backend is active; always ensure receipt exists.
    if hooks is not None and hooks.backend_runner is not None:
        await _dispatch_role(
            resolved_case_dir,
            role=ROLE_E2E,
            task_id=f"r{round_id}_a{attempt_id}_failure_receipt",
            stage=failed_stage,
            s2_mode=S2_MODE_DEBUG_FIX,
            round_intent=loop_state.get("round_intent"),
            input_paths=[str(resolved_log_dir)]
            + ([str(brief_path)] if brief_path.exists() else []),
            output_paths=[str(receipt_path)],
            inline_context=distilled_summary[:INLINE_CONTEXT_MAX_BYTES],
            resume_id=loop_state.get("active_agent_sessions", {}).get("e2e_s3_s4_session_id"),
            resume_scope_matches=True,
            allowed_nodes=(),
            repo_root=resolved_repo,
            hooks=hooks,
        )

    if not receipt_path.exists():
        evidence_paths: list[str] = []
        if resolved_log_dir.exists() and resolved_log_dir.is_relative_to(resolved_case_dir):
            evidence_paths.append(str(resolved_log_dir.relative_to(resolved_case_dir)))
        if brief_path.exists():
            evidence_paths.append(str(brief_path.relative_to(resolved_case_dir)))
        receipt_doc = {
            "schema_version": "rsi.failure_receipt.v1",
            "case_id": resolved_case_dir.name,
            "round": round_id,
            "attempt": attempt_id,
            "failed_stage": failed_stage,
            "triggered_gate_id": gate_code or "NONE",
            "failure_category": failure_category
            or _infer_failure_category(failed_stage, gate_code),
            "io_scribe_summary": distilled_summary,
            "evidence_paths": evidence_paths,
            "suspected_task_ids": list(suspected_task_ids or []),
            "recommended_debug_focus": error_summary,
            "created_at": _utc_now_iso(),
        }
        state_store.atomic_write_json(receipt_path, receipt_doc)

    # Atomically roll back to S2_OPTIMIZE (DEBUG_FIX) and increment attempt.
    loop_state["stage"] = S2_OPTIMIZE
    loop_state["s2_mode"] = S2_MODE_DEBUG_FIX
    loop_state["current_round"] = round_id
    loop_state["current_attempt"] = attempt_id + 1
    loop_state.setdefault("active_agent_sessions", {})["e2e_s3_s4_session_id"] = None
    loop_state["active_failure_receipt"] = {
        "present": True,
        "gate_code": gate_code,
        "source_stage": failed_stage,
        "summary": error_summary[:500],
        "receipt_path": str(receipt_path.relative_to(resolved_case_dir)),
    }
    _save_loop_state_and_seal(resolved_case_dir, loop_state, seal_root=resolved_seal_root)
    return receipt_path


# ---------------------------------------------------------------------------
# Main Five-Stage Continuous Loop Engine (Zero Auto-Stop!)
# ---------------------------------------------------------------------------


async def run_case_daemon(
    case_dir: Path,
    repo_root: Path,
    seal_root: Path,
    *,
    hooks: DaemonHooks | None = None,
    max_steps: int | None = None,
) -> DaemonExitStatus:
    """Continuously drive S0 -> S1 -> (S2 -> S3 -> S4)* until user writes `stop_state.json`."""
    resolved_case_dir = Path(case_dir).resolve()
    resolved_repo = Path(repo_root).resolve()
    resolved_seal_root = Path(seal_root).resolve()

    # 1. Fail fast if already stopped by user at startup (exit code 11 -> G03).
    check_stop_state(resolved_case_dir)

    # 2. Load contract & state, verify external HMAC seal (G01 / G02).
    spec = state_store.load_case_spec(resolved_case_dir)
    loop_state = _load_loop_state(resolved_case_dir)
    case_instance_id = str(loop_state["case_instance_id"])
    state_store.verify_hmac_seal(resolved_case_dir, resolved_seal_root, case_instance_id)

    # 3. Reconcile any interrupted formal run before entering the loop.
    if loop_state.get("formal_run_in_flight"):
        await reconcile_interrupted_formal_run(
            resolved_case_dir,
            spec,
            loop_state,
            repo_root=resolved_repo,
            seal_root=resolved_seal_root,
            hooks=hooks,
        )
        loop_state = _load_loop_state(resolved_case_dir)

    steps = 0
    last_s2_outcome: S2Outcome | None = None

    while True:
        # Graceful exit ONLY when user explicitly created stop_state.json (stopped=True).
        try:
            check_stop_state(resolved_case_dir)
        except GateError as exc:
            if exc.gate_code == G03_CASE_STOPPED_BY_USER:
                return DaemonExitStatus(
                    reason=G03_CASE_STOPPED_BY_USER,
                    final_stage=str(loop_state.get("stage", "")),
                    current_round=int(loop_state.get("current_round", 0) or 0),
                    best_champion=loop_state.get("best_champion"),
                    working_trunk=loop_state.get("working_trunk"),
                )
            raise

        if max_steps is not None and steps >= max_steps:
            return DaemonExitStatus(
                reason="MAX_STEPS_REACHED",
                final_stage=str(loop_state.get("stage", "")),
                current_round=int(loop_state.get("current_round", 0) or 0),
                best_champion=loop_state.get("best_champion"),
                working_trunk=loop_state.get("working_trunk"),
            )

        stage = str(loop_state.get("stage", S1_PREPARE))
        round_id = int(loop_state.get("current_round", 1) or 1)
        attempt_id = int(loop_state.get("current_attempt", 1) or 1)

        if stage == S0_CONTRACT:
            loop_state["stage"] = S1_PREPARE
            _save_loop_state_and_seal(
                resolved_case_dir,
                loop_state,
                seal_root=resolved_seal_root,
            )
        elif stage == S1_PREPARE:
            await run_s1_prepare(
                resolved_case_dir,
                spec,
                loop_state,
                repo_root=resolved_repo,
                seal_root=resolved_seal_root,
                hooks=hooks,
            )
        elif stage == S2_OPTIMIZE:
            mode: Literal["DEV_OPT", "DEBUG_FIX"] = (
                S2_MODE_DEBUG_FIX
                if loop_state.get("s2_mode") == S2_MODE_DEBUG_FIX
                else S2_MODE_DEV_OPT
            )
            last_s2_outcome = await run_s2_wave(
                resolved_case_dir,
                round_id,
                attempt_id,
                s2_mode=mode,
                repo_root=resolved_repo,
                seal_root=resolved_seal_root,
                hooks=hooks,
            )
        elif stage == S3_INTEGRATE:
            if last_s2_outcome is None:
                wm_path = (
                    resolved_case_dir
                    / "rounds"
                    / f"r{round_id}"
                    / f"attempt_{attempt_id}"
                    / "wave_manifest.json"
                )
                wm = _read_json(wm_path, {}) or {}
                approved = [
                    str(t["task_id"])
                    for t in (wm.get("tasks") or [])
                    if str(t.get("status", "")).upper() in {"APPROVED_FOR_S3", "PASSED"}
                ]
                last_s2_outcome = S2Outcome(
                    wave_manifest_path=wm_path,
                    approved_task_ids=approved,
                )
            await run_s3_integrate_and_select(
                resolved_case_dir,
                round_id,
                attempt_id,
                last_s2_outcome,
                repo_root=resolved_repo,
                seal_root=resolved_seal_root,
                hooks=hooks,
            )
            last_s2_outcome = None
        elif stage == S4_FORMAL:
            s3_bundle_dir = (
                resolved_case_dir
                / "rounds"
                / f"r{round_id}"
                / f"attempt_{attempt_id}"
                / "s3_bundle"
            )
            await run_formal_bench(
                resolved_case_dir,
                round_id,
                attempt_id,
                s3_bundle_dir,
                repo_root=resolved_repo,
                seal_root=resolved_seal_root,
                hooks=hooks,
            )
        else:
            raise ValueError(f"Unknown RSI stage in loop_state.json: {stage!r}")

        steps += 1
        loop_state = _load_loop_state(resolved_case_dir)
