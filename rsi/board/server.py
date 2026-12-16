"""Dual-view real-time HTTP boards (8796 project board & 8795 timeline board).

Strictly hardware-, model-, engine-, and hostname-agnostic. Reads case state
artifacts and projects ``cases/<case_id>/board_state.json`` matching §10.1.
"""

from __future__ import annotations

import json
import re
import signal
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from rsi.contracts import (
    INTENT_PERF_OPT,
    ROLE_TIERS,
    ROLES,
    S0_CONTRACT,
    S2_MODE_DEV_OPT,
    TIER_HEAVY,
    TIER_LIGHT,
    TIER_MEDIUM,
)
from rsi.state_store import atomic_write_json

_ROUND_DIR_RE = re.compile(r"^r(\d+)$")
_ATTEMPT_DIR_RE = re.compile(r"^attempt_(\d+)$")


def _utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_json_safe(path: Path) -> dict[str, Any] | list[Any] | None:
    if not path.exists() or not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, (dict, list)) else None


def _read_jsonl_safe(path: Path) -> list[dict[str, Any]]:
    if not path.exists() or not path.is_file():
        return []
    entries: list[dict[str, Any]] = []
    try:
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                item = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(item, dict):
                entries.append(item)
    except OSError:
        return []
    return entries


def _find_latest_attempt_dir(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
) -> tuple[Path | None, int, int]:
    rounds_root = case_dir / "rounds"
    if rounds_root.is_dir():
        round_candidates: list[tuple[int, Path]] = []
        for child in rounds_root.iterdir():
            if not child.is_dir():
                continue
            m = _ROUND_DIR_RE.fullmatch(child.name)
            if m:
                round_candidates.append((int(m.group(1)), child))
        round_candidates.sort(key=lambda item: item[0], reverse=True)
        for r_num, r_dir in round_candidates:
            attempt_candidates: list[tuple[int, Path]] = []
            for a_child in r_dir.iterdir():
                if not a_child.is_dir():
                    continue
                am = _ATTEMPT_DIR_RE.fullmatch(a_child.name)
                if am:
                    attempt_candidates.append((int(am.group(1)), a_child))
            attempt_candidates.sort(key=lambda item: item[0], reverse=True)
            if attempt_candidates:
                a_num, a_dir = attempt_candidates[0]
                return a_dir, r_num, a_num

    explicit = rounds_root / f"r{round_id}" / f"attempt_{attempt_id}"
    if explicit.is_dir():
        return explicit, round_id, attempt_id
    return None, round_id, attempt_id


def _extract_allowed_node_ids(
    spec: dict[str, Any],
    cluster_recon: dict[str, Any] | None,
) -> list[str]:
    ordered: list[str] = []
    seen: set[str] = set()

    def _add_many(raw: Any) -> None:
        if isinstance(raw, list):
            for item in raw:
                if isinstance(item, str):
                    nid = item.strip()
                    if nid and nid not in seen:
                        seen.add(nid)
                        ordered.append(nid)
                elif isinstance(item, dict):
                    nid = str(item.get("node_id") or item.get("id") or "").strip()
                    if nid and nid not in seen:
                        seen.add(nid)
                        ordered.append(nid)

    for key in ("allowed_nodes", "nodes"):
        _add_many(spec.get(key))

    for sec_name in ("target", "cluster", "hardware"):
        sec = spec.get(sec_name)
        if isinstance(sec, dict):
            for key in ("allowed_nodes", "nodes"):
                _add_many(sec.get(key))

    if not ordered and isinstance(cluster_recon, dict):
        for key in ("allowed_nodes", "nodes", "healthy_nodes"):
            _add_many(cluster_recon.get(key))

    return ordered


def _extract_quarantined_map(
    case_dir: Path,
    loop_state: dict[str, Any],
    attempt_dir: Path | None,
) -> dict[str, str]:
    quarantined: dict[str, str] = {}

    def _ingest(raw: Any) -> None:
        if isinstance(raw, list):
            for item in raw:
                if isinstance(item, str) and item.strip():
                    quarantined.setdefault(item.strip(), "quarantined")
                elif isinstance(item, dict):
                    nid = str(item.get("node_id") or item.get("id") or "").strip()
                    if nid:
                        quarantined[nid] = str(item.get("reason") or "quarantined")
        elif isinstance(raw, dict):
            for k, v in raw.items():
                nid = str(k).strip()
                if nid:
                    quarantined[nid] = str(v) if v else "quarantined"

    _ingest(loop_state.get("quarantined_nodes"))
    q_file = _read_json_safe(case_dir / "quarantined_nodes.json")
    _ingest(q_file)
    if attempt_dir is not None:
        _ingest(_read_json_safe(attempt_dir / "quarantined_nodes.json"))
    return quarantined


def _extract_node_leases(
    case_dir: Path,
    loop_state: dict[str, Any],
    attempt_dir: Path | None,
) -> dict[str, dict[str, Any]]:
    leases: dict[str, dict[str, Any]] = {}

    def _ingest(raw: Any) -> None:
        if isinstance(raw, dict):
            for nid, info in raw.items():
                if isinstance(info, dict):
                    leases[str(nid)] = info
        elif isinstance(raw, list):
            for info in raw:
                if isinstance(info, dict):
                    nid = str(info.get("node_id") or "").strip()
                    if nid:
                        leases[nid] = info

    _ingest(loop_state.get("node_leases"))
    _ingest(_read_json_safe(case_dir / "node_leases.json"))
    if attempt_dir is not None:
        _ingest(_read_json_safe(attempt_dir / "node_leases.json"))
    return leases


def _to_float(val: Any, default: float = 0.0) -> float:
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return float(val)
    return default


def _to_int(val: Any, default: int = 0) -> int:
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    if isinstance(val, float):
        return int(val)
    return default


def _build_pointer_entry(
    raw_ptr: dict[str, Any] | None,
    ledger_entries: list[dict[str, Any]],
    *,
    is_champion: bool,
) -> dict[str, Any]:
    ptr = raw_ptr if isinstance(raw_ptr, dict) else {}
    op = ptr.get("operating_point") if isinstance(ptr.get("operating_point"), dict) else {}
    commit = str(ptr.get("commit") or "")
    tok_s = _to_float(ptr.get("tok_s_per_unit"), 0.0)
    conc = _to_int(
        op.get("concurrency")
        or op.get("candidate_concurrency")
        or op.get("optimal_concurrency")
        or ptr.get("optimal_concurrency"),
        0,
    )
    round_id = _to_int(ptr.get("source_round") or ptr.get("round_id"), 0)
    if round_id == 0 and commit:
        for entry in reversed(ledger_entries):
            if entry.get("commit_sha") == commit:
                round_id = _to_int(entry.get("round"), 0)
                break
    arch_label = str(
        op.get("arch_label") or ptr.get("arch_label") or ("champion" if is_champion else "trunk")
    )
    headroom = _to_float(op.get("roofline_headroom_pct") or ptr.get("roofline_headroom_pct"), 0.0)
    return {
        "commit": commit,
        "round_id": round_id,
        "arch_label": arch_label,
        "optimal_concurrency": conc,
        "tok_s_per_unit": round(tok_s, 4),
        "roofline_headroom_pct": round(headroom, 2),
    }


def _build_tasks_list(
    attempt_dir: Path | None, wave_manifest: dict[str, Any] | None
) -> list[dict[str, Any]]:
    tasks_out: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    def _enrich_task(
        task_id: str,
        role: str,
        manifest_status: str,
        pixelwise_exact: bool,
        worker_res: dict[str, Any] | None,
    ) -> dict[str, Any]:
        status = manifest_status
        act_status = "GRAY"
        act_hits = 0
        fallback_count = 0
        min_acc_status = "EXACT_SKIP" if pixelwise_exact else "PENDING"
        min_acc_delta_pct = 0.0

        if isinstance(worker_res, dict):
            res_status = str(worker_res.get("status") or "").strip()
            if res_status:
                status = res_status
            act_verified = worker_res.get("activation_verified")
            act_proof = worker_res.get("activation_proof")
            act_hits = _to_int(worker_res.get("activation_hits"), 1 if act_verified else 0)
            fallback_count = _to_int(worker_res.get("fallback_count"), 0)
            if isinstance(act_proof, dict) and act_proof.get("locator"):
                if act_verified is True and fallback_count == 0:
                    act_status = "GREEN"
                else:
                    act_status = "RED"
            elif act_verified is True and fallback_count == 0:
                act_status = "GREEN"
            elif act_verified is False or fallback_count > 0:
                act_status = "RED"

            acc_summary = worker_res.get("accuracy_min_summary")
            if pixelwise_exact:
                min_acc_status = "EXACT_SKIP"
            elif isinstance(acc_summary, dict):
                passed = acc_summary.get("passed")
                if passed is True:
                    min_acc_status = "PASS"
                elif passed is False:
                    min_acc_status = "FAIL"
                base_s = _to_float(acc_summary.get("baseline_score"), 0.0)
                cand_s = _to_float(acc_summary.get("candidate_score"), 0.0)
                if base_s > 0.0:
                    min_acc_delta_pct = round((cand_s - base_s) / base_s * 100.0, 3)

        return {
            "task_id": task_id,
            "role": role,
            "status": status,
            "pixelwise_exact": pixelwise_exact,
            "activation_proof_status": act_status,
            "activation_hits": act_hits,
            "fallback_count": fallback_count,
            "min_accuracy_status": min_acc_status,
            "min_accuracy_delta_pct": min_acc_delta_pct,
        }

    module_runs_dir = (attempt_dir / "module_runs") if attempt_dir is not None else None
    if isinstance(wave_manifest, dict) and isinstance(wave_manifest.get("tasks"), list):
        for item in wave_manifest["tasks"]:
            if not isinstance(item, dict):
                continue
            tid = str(item.get("task_id") or "").strip()
            if not tid or tid in seen_ids:
                continue
            seen_ids.add(tid)
            role = str(item.get("role") or "worker")
            m_status = str(item.get("status") or "PENDING")
            px_exact = bool(item.get("pixelwise_exact", False))
            w_res = None
            if module_runs_dir is not None:
                raw_wr = _read_json_safe(module_runs_dir / tid / "worker_result.json")
                if isinstance(raw_wr, dict):
                    w_res = raw_wr
            tasks_out.append(_enrich_task(tid, role, m_status, px_exact, w_res))

    if module_runs_dir is not None and module_runs_dir.is_dir():
        for child in sorted(module_runs_dir.iterdir(), key=lambda p: p.name):
            if not child.is_dir() or child.name in seen_ids:
                continue
            raw_wr = _read_json_safe(child / "worker_result.json")
            if isinstance(raw_wr, dict):
                seen_ids.add(child.name)
                px_exact = bool(raw_wr.get("pixelwise_exact", False))
                tasks_out.append(
                    _enrich_task(
                        child.name,
                        str(raw_wr.get("role") or "worker"),
                        str(raw_wr.get("status") or "PASS"),
                        px_exact,
                        raw_wr,
                    )
                )

    return tasks_out


def _build_s3_sizing_reconciliation(attempt_dir: Path | None) -> dict[str, Any]:
    default: dict[str, Any] = {
        "recommended_concurrency": 0,
        "abba_verified": False,
        "sweep_triggered": False,
        "probed_points": [],
        "selected_concurrency": 0,
        "sizing_error_pct": 0.0,
    }
    if attempt_dir is None:
        return default

    sizing_rec = _read_json_safe(attempt_dir / "sizing_recommendation.json")
    abba = _read_json_safe(attempt_dir / "s3_bundle" / "abba_verdict.json")
    handoff = _read_json_safe(attempt_dir / "s3_bundle" / "handoff_manifest.json")

    rec_conc = 0
    if isinstance(sizing_rec, dict):
        rop = sizing_rec.get("recommended_operating_point")
        if isinstance(rop, dict):
            rec_conc = _to_int(rop.get("concurrency_c_star"), 0)

    abba_verified = False
    sweep_triggered = False
    probed_points: list[dict[str, Any]] = []
    selected_conc = rec_conc
    sizing_error_pct = 0.0

    if isinstance(abba, dict):
        abba_verified = bool(abba.get("abba_verified", abba.get("passed", False)))
        sweep_triggered = bool(abba.get("sweep_triggered", False))
        selected_conc = _to_int(abba.get("selected_concurrency"), selected_conc)
        sizing_error_pct = round(_to_float(abba.get("sizing_error_pct"), 0.0), 3)
        raw_pts = abba.get("probed_points")
        if isinstance(raw_pts, list):
            for pt in raw_pts:
                if isinstance(pt, dict):
                    probed_points.append(
                        {
                            "concurrency": _to_int(pt.get("concurrency"), 0),
                            "tok_s_per_unit": round(_to_float(pt.get("tok_s_per_unit"), 0.0), 4),
                            "sla_met": bool(pt.get("sla_met", True)),
                            "point_role": str(pt.get("point_role") or "abba"),
                        }
                    )

    if isinstance(handoff, dict):
        lop = handoff.get("locked_operating_point")
        if isinstance(lop, dict) and selected_conc == 0:
            selected_conc = _to_int(lop.get("candidate_concurrency"), 0)
            if lop.get("selection_method") == "narrow_sweep":
                sweep_triggered = True

    return {
        "recommended_concurrency": rec_conc,
        "abba_verified": abba_verified,
        "sweep_triggered": sweep_triggered,
        "probed_points": probed_points,
        "selected_concurrency": selected_conc,
        "sizing_error_pct": sizing_error_pct,
    }


def build_board_state(case_dir: Path) -> dict[str, Any]:
    """Read case artifacts, construct §10.1 ``board_state.json``, and write it atomically."""
    case_real = Path(case_dir).expanduser().resolve(strict=False)
    raw_spec = _read_json_safe(case_real / "case_spec.json")
    spec = raw_spec if isinstance(raw_spec, dict) else {}
    raw_loop = _read_json_safe(case_real / "loop_state.json")
    loop_state = raw_loop if isinstance(raw_loop, dict) else {}
    ledger_entries = _read_jsonl_safe(case_real / "e2e_ledger.jsonl")
    raw_recon = _read_json_safe(case_real / "cluster_model_recon.json")
    cluster_recon = raw_recon if isinstance(raw_recon, dict) else None

    case_id = str(loop_state.get("case_id") or spec.get("case_id") or case_real.name)
    stage = str(loop_state.get("stage") or S0_CONTRACT)
    s2_mode = str(loop_state.get("s2_mode") or S2_MODE_DEV_OPT)
    round_intent = str(loop_state.get("round_intent") or INTENT_PERF_OPT)
    round_id = _to_int(loop_state.get("current_round"), 0)
    attempt_id = _to_int(loop_state.get("current_attempt"), 1)

    attempt_dir, resolved_round, resolved_attempt = _find_latest_attempt_dir(
        case_real, round_id, attempt_id
    )
    if round_id == 0 and resolved_round > 0:
        round_id = resolved_round
    if resolved_attempt > 0 and attempt_dir is not None:
        attempt_id = resolved_attempt

    wave_manifest_raw = (
        _read_json_safe(attempt_dir / "wave_manifest.json") if attempt_dir is not None else None
    )
    wave_manifest = wave_manifest_raw if isinstance(wave_manifest_raw, dict) else None

    handoff_raw = (
        _read_json_safe(attempt_dir / "s3_bundle" / "handoff_manifest.json")
        if attempt_dir is not None
        else None
    )
    handoff = handoff_raw if isinstance(handoff_raw, dict) else None

    # Resolve commit_c
    commit_c = ""
    if isinstance(handoff, dict) and handoff.get("commit_sha"):
        commit_c = str(handoff["commit_sha"])
    elif isinstance(wave_manifest, dict) and isinstance(wave_manifest.get("base_trunk"), dict):
        commit_c = str(wave_manifest["base_trunk"].get("commit_sha") or "")
    if not commit_c and isinstance(loop_state.get("working_trunk"), dict):
        commit_c = str(loop_state["working_trunk"].get("commit") or "")
    if not commit_c and isinstance(spec.get("target"), dict):
        commit_c = str(spec["target"].get("base_commit") or "")

    # Active failure receipt
    active_failure_receipt: dict[str, Any] = {
        "present": False,
        "gate_code": None,
        "source_stage": None,
        "summary": None,
        "receipt_path": None,
    }
    if attempt_dir is not None:
        fr_path = attempt_dir / "failure_receipt.json"
        fr_raw = _read_json_safe(fr_path)
        if isinstance(fr_raw, dict):
            active_failure_receipt = {
                "present": True,
                "gate_code": fr_raw.get("triggered_gate_id"),
                "source_stage": fr_raw.get("failed_stage"),
                "summary": fr_raw.get("io_scribe_summary") or fr_raw.get("recommended_debug_focus"),
                "receipt_path": fr_path.relative_to(case_real).as_posix(),
            }

    # Pointers
    champ = _build_pointer_entry(loop_state.get("best_champion"), ledger_entries, is_champion=True)
    trunk = _build_pointer_entry(loop_state.get("working_trunk"), ledger_entries, is_champion=False)
    champ_tok = champ["tok_s_per_unit"]
    trunk_tok = trunk["tok_s_per_unit"]
    delta_pct = ((trunk_tok - champ_tok) / champ_tok * 100.0) if champ_tok > 0.0 else 0.0
    trunk["delta_vs_champion_pct"] = round(delta_pct, 3)

    # Strictly real allowed_nodes + quarantine status
    allowed_ids = _extract_allowed_node_ids(spec, cluster_recon)
    quarantined_map = _extract_quarantined_map(case_real, loop_state, attempt_dir)
    leases_map = _extract_node_leases(case_real, loop_state, attempt_dir)

    allowed_nodes: list[dict[str, Any]] = []
    for nid in allowed_ids:
        if nid in quarantined_map:
            allowed_nodes.append(
                {
                    "node_id": nid,
                    "status": "QUARANTINED",
                    "task_id": None,
                    "run_tag": None,
                    "mem_used_mib": 0,
                    "health_ok": False,
                    "quarantine_reason": quarantined_map[nid],
                }
            )
            continue
        lease = leases_map.get(nid, {})
        raw_status = str(lease.get("status") or "").upper()
        if raw_status not in {"IDLE", "LEASED", "CLEANING", "QUARANTINED"}:
            raw_status = "LEASED" if lease.get("task_id") else "IDLE"
        allowed_nodes.append(
            {
                "node_id": nid,
                "status": raw_status,
                "task_id": lease.get("task_id"),
                "run_tag": lease.get("run_tag"),
                "mem_used_mib": _to_int(lease.get("mem_used_mib"), 0),
                "health_ok": bool(lease.get("health_ok", True)),
                "quarantine_reason": None,
            }
        )

    tasks = _build_tasks_list(attempt_dir, wave_manifest)
    s3_recon = _build_s3_sizing_reconciliation(attempt_dir)

    board_state: dict[str, Any] = {
        "schema_version": "v3.1",
        "case_id": case_id,
        "updated_at": _utc_now_iso(),
        "stage": stage,
        "s2_mode": s2_mode,
        "round_intent": round_intent,
        "round_id": round_id,
        "attempt_id": attempt_id,
        "commit_c": commit_c,
        "active_failure_receipt": active_failure_receipt,
        "pointers": {
            "best_champion": champ,
            "working_trunk": trunk,
        },
        "allowed_nodes": allowed_nodes,
        "tasks": tasks,
        "s3_sizing_reconciliation": s3_recon,
    }

    atomic_write_json(case_real / "board_state.json", board_state, indent=2)
    return board_state


def _build_timeline_state(case_dir: Path) -> dict[str, Any]:
    case_real = Path(case_dir).expanduser().resolve(strict=False)
    board = build_board_state(case_real)
    raw_loop = _read_json_safe(case_real / "loop_state.json")
    loop_state = raw_loop if isinstance(raw_loop, dict) else {}

    sessions: list[dict[str, Any]] = []
    raw_sessions = _read_json_safe(case_real / "agent_sessions.json")
    if isinstance(raw_sessions, list):
        for item in raw_sessions:
            if isinstance(item, dict):
                role = str(item.get("role") or "worker")
                tier = str(item.get("tier") or ROLE_TIERS.get(role, TIER_MEDIUM))
                tokens = _to_int(item.get("context_tokens"), 0)
                zone = "red" if tokens >= 450000 else ("yellow" if tokens >= 300000 else "green")
                sessions.append(
                    {
                        "session_id": str(item.get("session_id") or ""),
                        "role": role,
                        "tier": tier,
                        "task_id": item.get("task_id"),
                        "round_id": _to_int(item.get("round_id"), board["round_id"]),
                        "attempt_id": _to_int(item.get("attempt_id"), board["attempt_id"]),
                        "started_at": item.get("started_at"),
                        "ended_at": item.get("ended_at"),
                        "duration_s": _to_float(item.get("duration_s"), 0.0),
                        "context_tokens": tokens,
                        "context_zone": zone,
                        "resumed": bool(item.get("resumed", False)),
                        "status": str(item.get("status") or "COMPLETED"),
                    }
                )
    else:
        active = loop_state.get("active_agent_sessions")
        if isinstance(active, dict):
            for key, sid in active.items():
                if not sid:
                    continue
                role = (
                    "architect" if "architect" in key else ("sizing" if "sizing" in key else "e2e")
                )
                sessions.append(
                    {
                        "session_id": str(sid),
                        "role": role,
                        "tier": ROLE_TIERS.get(role, TIER_HEAVY),
                        "task_id": None,
                        "round_id": board["round_id"],
                        "attempt_id": board["attempt_id"],
                        "started_at": loop_state.get("updated_at"),
                        "ended_at": None,
                        "duration_s": 0.0,
                        "context_tokens": 0,
                        "context_zone": "green",
                        "resumed": True,
                        "status": "ACTIVE",
                    }
                )
        for task in board.get("tasks", []):
            sessions.append(
                {
                    "session_id": f"task-{task['task_id']}",
                    "role": task["role"] if task["role"] in ROLES else "worker",
                    "tier": ROLE_TIERS.get(task["role"], TIER_MEDIUM),
                    "task_id": task["task_id"],
                    "round_id": board["round_id"],
                    "attempt_id": board["attempt_id"],
                    "started_at": board["updated_at"],
                    "ended_at": None,
                    "duration_s": 0.0,
                    "context_tokens": 0,
                    "context_zone": "green",
                    "resumed": False,
                    "status": task["status"],
                }
            )

    lanes: dict[str, list[dict[str, Any]]] = {
        TIER_HEAVY: [],
        TIER_MEDIUM: [],
        TIER_LIGHT: [],
    }
    for sess in sessions:
        t = sess.get("tier")
        lanes.setdefault(t if t in lanes else TIER_MEDIUM, []).append(sess)

    return {
        "schema_version": "v3.1",
        "case_id": board["case_id"],
        "updated_at": board["updated_at"],
        "stage": board["stage"],
        "round_id": board["round_id"],
        "attempt_id": board["attempt_id"],
        "lanes": lanes,
    }


_PROJECT_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>RSI Project Board (8796)</title>
<style>
  :root { --bg:#0f172a; --card:#1e293b; --muted:#94a3b8; --text:#f8fafc; --border:#334155; --green:#22c55e; --red:#ef4444; --amber:#f59e0b; --blue:#38bdf8; }
  * { box-sizing:border-box; }
  body { margin:0; padding:16px; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  h1,h2,h3 { margin:0 0 8px 0; font-weight:600; }
  .banner { display:none; padding:12px 16px; border-radius:8px; background:#7f1d1d; border:1px solid var(--red); margin-bottom:16px; }
  .banner.active { display:block; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(320px,1fr)); gap:16px; margin-bottom:16px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:16px; }
  .stages { display:flex; flex-wrap:wrap; gap:8px; align-items:center; margin-top:8px; }
  .stage-pill { padding:6px 12px; border-radius:999px; border:1px solid var(--border); font-size:12px; color:var(--muted); }
  .stage-pill.active { background:var(--blue); color:#0f172a; border-color:var(--blue); font-weight:700; }
  .badge { display:inline-block; padding:2px 8px; border-radius:6px; font-size:12px; font-weight:600; background:#334155; margin-right:6px; }
  .badge.DEV_OPT { background:#0369a1; }
  .badge.DEBUG_FIX { background:#b91c1c; }
  .dot { display:inline-block; width:10px; height:10px; border-radius:50%; margin-right:6px; vertical-align:middle; }
  .GREEN,.PASS,.IDLE { background:var(--green); }
  .RED,.FAIL,.QUARANTINED { background:var(--red); }
  .GRAY,.PENDING,.CLEANING { background:var(--muted); }
  .EXACT_SKIP,.LEASED { background:var(--amber); }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th,td { text-align:left; padding:8px 6px; border-bottom:1px solid var(--border); }
  th { color:var(--muted); font-weight:500; }
  .mono { font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:12px; }
</style>
</head>
<body>
  <div id="failure-banner" class="banner"></div>
  <div class="card" style="margin-bottom:16px;">
    <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;">
      <h2 id="title">RSI Project Board</h2>
      <div id="meta" class="mono"></div>
    </div>
    <div id="stages" class="stages"></div>
  </div>
  <div class="grid">
    <div class="card"><h3>Best Champion</h3><div id="champion"></div></div>
    <div class="card"><h3>Working Trunk</h3><div id="trunk"></div></div>
    <div class="card"><h3>S3 Sizing Reconciliation</h3><div id="sizing"></div></div>
  </div>
  <div class="grid">
    <div class="card"><h3>Wave Node Pool (allowed_nodes)</h3><div id="nodes"></div></div>
    <div class="card"><h3>Tasks: activation_proof &amp; min_accuracy</h3><div id="tasks"></div></div>
  </div>
<script>
const STAGES = ["S0_CONTRACT","S1_PREPARE","S2_OPTIMIZE","S3_INTEGRATE","S4_FORMAL"];
function esc(v){ return String(v ?? "").replace(/[&<>"']/g, s => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[s])); }
async function refresh(){
  const res = await fetch("/api/state");
  const d = await res.json();
  const fb = document.getElementById("failure-banner");
  const afr = d.active_failure_receipt || {};
  if(afr.present){
    fb.className = "banner active";
    fb.innerHTML = "<strong>FAILURE RECEIPT ("+esc(afr.source_stage)+" / "+esc(afr.gate_code)+")</strong>: "+esc(afr.summary)+" <span class='mono'>["+esc(afr.receipt_path)+"]</span>";
  } else { fb.className = "banner"; fb.innerHTML = ""; }
  document.getElementById("title").textContent = "Case: " + d.case_id;
  document.getElementById("meta").innerHTML = "<span class='badge "+esc(d.s2_mode)+"'>"+esc(d.s2_mode)+"</span><span class='badge'>"+esc(d.round_intent)+"</span> R"+esc(d.round_id)+" A"+esc(d.attempt_id)+" commit="+esc((d.commit_c||"").slice(0,12));
  document.getElementById("stages").innerHTML = STAGES.map(s => "<span class='stage-pill "+(s===d.stage?"active":"")+"'>"+s+"</span>").join("");
  const c = (d.pointers||{}).best_champion || {};
  const w = (d.pointers||{}).working_trunk || {};
  document.getElementById("champion").innerHTML = "<div class='mono'>commit: "+esc(c.commit||"-")+"</div><div>tok_s_per_unit: <b>"+esc(c.tok_s_per_unit)+"</b></div><div>optimal_concurrency: "+esc(c.optimal_concurrency)+" | round: "+esc(c.round_id)+"</div>";
  document.getElementById("trunk").innerHTML = "<div class='mono'>commit: "+esc(w.commit||"-")+"</div><div>tok_s_per_unit: <b>"+esc(w.tok_s_per_unit)+"</b> ("+esc(w.delta_vs_champion_pct)+"% vs champion)</div><div>optimal_concurrency: "+esc(w.optimal_concurrency)+" | round: "+esc(w.round_id)+"</div>";
  const sr = d.s3_sizing_reconciliation || {};
  document.getElementById("sizing").innerHTML = "<div>C*: <b>"+esc(sr.recommended_concurrency)+"</b> | Selected: <b>"+esc(sr.selected_concurrency)+"</b> | ABBA: "+esc(sr.abba_verified)+" | Sweep: "+esc(sr.sweep_triggered)+" | Err: "+esc(sr.sizing_error_pct)+"%</div>" +
    "<table><tr><th>C</th><th>tok_s_per_unit</th><th>SLA</th><th>Role</th></tr>" +
    (sr.probed_points||[]).map(p => "<tr><td>"+esc(p.concurrency)+"</td><td>"+esc(p.tok_s_per_unit)+"</td><td>"+esc(p.sla_met)+"</td><td>"+esc(p.point_role)+"</td></tr>").join("") + "</table>";
  document.getElementById("nodes").innerHTML = "<table><tr><th>Node</th><th>Status</th><th>Task</th><th>Mem (MiB)</th></tr>" +
    (d.allowed_nodes||[]).map(n => "<tr><td class='mono'>"+esc(n.node_id)+"</td><td><span class='dot "+esc(n.status)+"'></span>"+esc(n.status)+"</td><td class='mono'>"+esc(n.task_id||"-")+"</td><td>"+esc(n.mem_used_mib)+"</td></tr>").join("") + "</table>";
  document.getElementById("tasks").innerHTML = "<table><tr><th>Task</th><th>Role</th><th>Status</th><th>Activation</th><th>MinAcc</th></tr>" +
    (d.tasks||[]).map(t => "<tr><td class='mono'>"+esc(t.task_id)+"</td><td>"+esc(t.role)+"</td><td>"+esc(t.status)+"</td><td><span class='dot "+esc(t.activation_proof_status)+"'></span>"+esc(t.activation_proof_status)+"</td><td><span class='dot "+esc(t.min_accuracy_status)+"'></span>"+esc(t.min_accuracy_status)+"</td></tr>").join("") + "</table>";
}
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>
"""

_TIMELINE_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>RSI Session Timeline Board (8795)</title>
<style>
  :root { --bg:#0f172a; --card:#1e293b; --muted:#94a3b8; --text:#f8fafc; --border:#334155; --green:#22c55e; --yellow:#f59e0b; --red:#ef4444; }
  * { box-sizing:border-box; }
  body { margin:0; padding:16px; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  .lane { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:14px; margin-bottom:14px; }
  .lane h3 { margin:0 0 10px 0; text-transform:uppercase; font-size:13px; color:var(--muted); }
  .items { display:flex; flex-wrap:wrap; gap:10px; }
  .sess { border:1px solid var(--border); border-radius:8px; padding:10px; min-width:220px; background:#0f172a; }
  .sess.green { border-left:4px solid var(--green); }
  .sess.yellow { border-left:4px solid var(--yellow); }
  .sess.red { border-left:4px solid var(--red); }
  .mono { font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:12px; }
</style>
</head>
<body>
  <h2 id="hdr">RSI 3-Tier Session Timeline</h2>
  <div id="lanes"></div>
<script>
function esc(v){ return String(v ?? "").replace(/[&<>"']/g, s => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[s])); }
async function refresh(){
  const res = await fetch("/api/state");
  const d = await res.json();
  document.getElementById("hdr").textContent = "Timeline: " + d.case_id + " (" + d.stage + " R" + d.round_id + " A" + d.attempt_id + ")";
  const tiers = ["heavy","medium","light"];
  document.getElementById("lanes").innerHTML = tiers.map(tier => {
    const list = (d.lanes||{})[tier] || [];
    const cards = list.map(s => "<div class='sess "+esc(s.context_zone)+"'><div><b>"+esc(s.role)+"</b> <span class='mono'>"+esc(s.task_id||s.session_id)+"</span></div><div class='mono'>tokens="+esc(s.context_tokens)+" ("+esc(s.context_zone)+") | "+esc(s.status)+"</div><div class='mono'>R"+esc(s.round_id)+" A"+esc(s.attempt_id)+" resumed="+esc(s.resumed)+"</div></div>").join("");
    return "<div class='lane'><h3>"+tier+"</h3><div class='items'>"+(cards||"<span class='mono' style='color:#94a3b8'>empty</span>")+"</div></div>";
  }).join("");
}
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>
"""


def _make_handler(
    case_dir: Path,
    *,
    kind: str,
) -> type[BaseHTTPRequestHandler]:
    class _BoardHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send(self, status: int, content_type: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/api/state":
                payload = (
                    build_board_state(case_dir)
                    if kind == "project"
                    else _build_timeline_state(case_dir)
                )
                body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
                self._send(HTTPStatus.OK, "application/json; charset=utf-8", body)
                return
            if path in ("/", "/index.html"):
                html = _PROJECT_HTML if kind == "project" else _TIMELINE_HTML
                self._send(HTTPStatus.OK, "text/html; charset=utf-8", html.encode("utf-8"))
                return
            self._send(
                HTTPStatus.NOT_FOUND,
                "application/json; charset=utf-8",
                b'{"ok":false,"message":"not found"}',
            )

    return _BoardHandler


def serve_boards(
    case_dir: Path,
    *,
    port_project: int = 8796,
    port_timeline: int = 8795,
    on_ready: Callable[[], None] | None = None,
) -> None:
    """Serve the 8796 project board and 8795 timeline board concurrently."""
    case_real = Path(case_dir).expanduser().resolve(strict=False)
    build_board_state(case_real)

    project_srv = ThreadingHTTPServer(
        ("127.0.0.1", port_project),
        _make_handler(case_real, kind="project"),
    )
    try:
        timeline_srv = ThreadingHTTPServer(
            ("127.0.0.1", port_timeline),
            _make_handler(case_real, kind="timeline"),
        )
    except Exception:
        project_srv.server_close()
        raise

    stop_event = threading.Event()
    prev_sigint = signal.getsignal(signal.SIGINT)
    prev_sigterm = signal.getsignal(signal.SIGTERM)

    def _handle_stop(_signum: int, _frame: Any) -> None:
        stop_event.set()

    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, _handle_stop)
        signal.signal(signal.SIGTERM, _handle_stop)

    t_proj = threading.Thread(target=project_srv.serve_forever, daemon=True)
    t_time = threading.Thread(target=timeline_srv.serve_forever, daemon=True)
    t_proj.start()
    t_time.start()

    if on_ready is not None:
        on_ready()

    try:
        while not stop_event.is_set():
            stop_event.wait(timeout=0.5)
    finally:
        project_srv.shutdown()
        timeline_srv.shutdown()
        project_srv.server_close()
        timeline_srv.server_close()
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, prev_sigint)
            signal.signal(signal.SIGTERM, prev_sigterm)
