"""Dual-view real-time HTTP boards (8796 project board & 8795 timeline board)."""

from __future__ import annotations

import json
import signal
import subprocess
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from functools import cache
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from rsi import agent_runner, paths, state_store, verifier
from rsi import contracts as C
from rsi.state_store import atomic_write_json
from rsi.wave_scheduler import node_healthy, node_inventory

_WEB_DIR = Path(__file__).resolve().parent / "web"
_ASSETS = {
    "/project.css": ("project.css", "text/css; charset=utf-8"),
    "/session.js": ("session.js", "application/javascript; charset=utf-8"),
    "/app.js": ("app.js", "application/javascript; charset=utf-8"),
    "/timeline.js": ("timeline.js", "application/javascript; charset=utf-8"),
}
_NO_FAIL = {"present": False, "gate_code": None, "source_stage": None}
_NO_FAIL |= {"summary": None, "receipt_path": None}
_SESS_KS = ("stage", "round_id", "attempt_id", "started_at", "updated_at")
_SESS_KS += ("duration_s", "tool_calls_count", "context_tokens", "resumed", "context_window_size")
_SESS_KS += ("model_uid", "requested_permission_mode", "permission_mode")
_RECON_KS = ("memory_bandwidth_gb_s", "topology_tags", "node_count", "devices_per_node")
_RECON_KS += ("physical_device_count", "interconnect", "hardware_pool", "accelerator_name")


def _rjson(path: Path) -> dict[str, Any] | list[Any] | None:
    try:
        d = json.loads(path.read_text("utf-8")) if path.is_file() else None
        return d if isinstance(d, (dict, list)) else None
    except (OSError, ValueError):
        return None


def _num(v: Any, d: float = 0.0) -> float:
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else d


def _inum(v: Any, d: int = 0) -> int:
    return int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else d


def _ptr_entry(raw: Any, ledger: list[dict[str, Any]], *, is_champ: bool) -> dict[str, Any]:
    ptr = raw if isinstance(raw, dict) else {}
    op = ptr.get("operating_point") if isinstance(ptr.get("operating_point"), dict) else {}
    sha, rid = str(ptr.get("commit") or ""), _inum(ptr.get("source_round") or ptr.get("round_id"))
    if rid == 0 and sha:
        for e in reversed(ledger):
            if e.get("commit_sha") == sha:
                rid = _inum(e.get("round"))
                break
    rc = op.get("concurrency") or op.get("candidate_concurrency") or op.get("optimal_concurrency")
    lbl = str(
        op.get("arch_label") or ptr.get("arch_label") or ("champion" if is_champ else "trunk")
    )
    hr = round(_num(op.get("roofline_headroom_pct") or ptr.get("roofline_headroom_pct")), 2)
    out = {"commit": sha, "round_id": rid, "arch_label": lbl}
    out |= {"optimal_concurrency": _inum(rc or ptr.get("optimal_concurrency"))}
    return out | {
        "tok_s_per_unit": round(_num(ptr.get("tok_s_per_unit")), 4),
        "roofline_headroom_pct": hr,
    }


def _enrich(
    tid: str, role: str, status: str, px: bool, wr: dict[str, Any] | None
) -> dict[str, Any]:
    act, hits, fb = "GRAY", 0, 0
    acc_st, acc_d = ("EXACT_SKIP" if px else "PENDING"), 0.0
    perf: dict[str, Any] = {}
    ce_note: str | None = None
    if isinstance(wr, dict):
        av, ap = wr.get("activation_verified"), wr.get("activation_proof")
        hits, fb = _inum(wr.get("activation_hits"), 1 if av else 0), _inum(wr.get("fallback_count"))
        if isinstance(ap, dict) and ap.get("locator"):
            act = "GREEN" if (av is True and fb == 0) else "RED"
        elif av is True and fb == 0:
            act = "GREEN"
        elif av is False or fb > 0:
            act = "RED"
        if not px and isinstance(acc := wr.get("accuracy_min_summary"), dict):
            p = acc.get("passed")
            acc_st = "PASS" if p is True else ("FAIL" if p is False else acc_st)
            bs, cs = _num(acc.get("baseline_score")), _num(acc.get("candidate_score"))
            if bs > 0.0:
                acc_d = round((cs - bs) / bs * 100.0, 3)
        if isinstance(ps := wr.get("performance_summary"), dict):
            perf = {
                k: ps[k]
                for k in ("measured_tok_s_per_unit", "tok_s_per_unit", "concurrency", "gain_pct")
                if k in ps
            }
        if isinstance(ce := wr.get("counter_evidence"), dict) and ce:
            ce_note = (
                str(ce.get("summary") or ce.get("hypothesis_challenged") or "").strip() or None
            )
    row: dict[str, Any] = {"task_id": tid, "role": role, "status": status, "pixelwise_exact": px}
    row["reported_status"] = (wr or {}).get("status")
    row |= {"activation_proof_status": act, "activation_hits": hits, "fallback_count": fb}
    row |= {"min_accuracy_status": acc_st, "min_accuracy_delta_pct": acc_d}
    return row | {"performance_summary": perf, "counter_evidence_summary": ce_note}


def _build_tasks(
    adir: Path, wm: dict[str, Any], frozen: dict[str, Any], sessions: dict[str, str]
) -> list[dict[str, Any]]:
    runs = adir / "module_runs"
    tasks: dict[str, dict[str, Any]] = {}
    for task in wm["tasks"] if isinstance(wm.get("tasks"), list) else ():
        if not isinstance(task, dict):
            continue
        try:
            tasks.setdefault(C.validate_task_id(task.get("task_id")), task)
        except ValueError:
            continue
    if runs.is_dir() and not runs.is_symlink():
        for ch in sorted(runs.iterdir()):
            if not ch.is_symlink() and (ch / "worker_result.json").is_file():
                tasks.setdefault(ch.name, {})

    # A draft review (including one left by a failed reviewer) is not an approval.
    approved = None
    if "wave_manifest_sha256" in frozen:
        try:
            verifier.verify_frozen_artifact(
                frozen, "wave_manifest_sha256", adir / "wave_manifest.json"
            )
            approved = verifier.resolve_approved_task_ids(wm)
        except (C.GateError, OSError):
            pass
    rows = []
    for tid, task in tasks.items():
        report_path = runs / tid / "worker_result.json"
        report = (
            None
            if runs.is_symlink() or report_path.parent.is_symlink() or report_path.is_symlink()
            else _rjson(report_path)
        )
        wr = report if isinstance(report, dict) else {}
        role = str((task or wr).get("role") or C.ROLE_WORKER)
        record = state_store.module_outcome(frozen, tid)
        outcome = record.get("status") if isinstance(record, dict) else None
        status = outcome.upper() if outcome in ("succeeded", "failed", "timed_out") else "PENDING"
        row = _enrich(tid, role, status, (task or wr).get("pixelwise_exact") is True, wr)
        row["session_status"] = sessions.get(tid)
        row["review_status"] = None
        if role == C.ROLE_WORKER and approved is not None and task:
            if tid not in approved:
                row["review_status"] = "SHELVED"
            elif status == "SUCCEEDED":
                row["review_status"] = "APPROVED_FOR_S3"
        if desc := str(
            task.get("title") or task.get("objective") or task.get("description") or ""
        ).strip():
            row["title"] = desc
        rows.append(row)
    return rows


def _build_s3_recon(adir: Path | None) -> dict[str, Any]:
    res: dict[str, Any] = {"recommended_concurrency": 0, "abba_verified": False}
    res |= {"sweep_triggered": False, "probed_points": [], "selected_concurrency": 0}
    res |= {"sizing_error_pct": 0.0, "predicted_tok_s_per_unit": 0.0}
    res |= {"measured_tok_s_per_unit": 0.0, "selected_tok_s_per_unit": 0.0, "selection_method": ""}
    if adir is None:
        return res
    sr = _rjson(adir / "sizing_recommendation.json")
    abba = _rjson(adir / "s3_bundle/abba_verdict.json")
    hm = _rjson(adir / "s3_bundle/handoff_manifest.json")
    if isinstance(sr, dict) and isinstance(rop := sr.get("recommended_operating_point"), dict):
        res["recommended_concurrency"] = _inum(
            rop.get("concurrency_c_star") or rop.get("concurrency")
        )
        res["predicted_tok_s_per_unit"] = round(_num(rop.get("predicted_tok_s_per_unit")), 4)
    if isinstance(abba, dict):
        res["abba_verified"] = abba.get("abba_verified") is True
        res["sweep_triggered"] = bool(abba.get("sweep_triggered", False))
        res["selected_concurrency"] = _inum(abba.get("selected_concurrency"))
        res["sizing_error_pct"] = round(_num(abba.get("sizing_error_pct")), 3)
        res["measured_tok_s_per_unit"] = round(_num(abba.get("measured_tok_s_per_unit")), 4)
        selected = abba.get("selected_tok_s_per_unit")
        if selected is None and res["selected_concurrency"] == abba.get("concurrency"):
            selected = res["measured_tok_s_per_unit"]
        res["selected_tok_s_per_unit"] = round(_num(selected), 4)
        res["selection_method"] = str(abba.get("selection_method") or "")
        if isinstance(pts := abba.get("probed_points"), list):
            p_out = []
            for p in pts:
                if isinstance(p, dict):
                    row = {"concurrency": _inum(p.get("concurrency"))}
                    row |= {"tok_s_per_unit": round(_num(p.get("tok_s_per_unit")), 4)}
                    row |= {"sla_met": bool(p.get("sla_met", True))}
                    p_out.append(row | {"point_role": str(p.get("point_role") or "abba")})
            res["probed_points"] = p_out
    lop = hm.get("locked_operating_point") if isinstance(hm, dict) else None
    if isinstance(lop, dict):
        if res["selected_concurrency"] == 0:
            res["selected_concurrency"] = _inum(lop.get("candidate_concurrency"))
        if not res["selection_method"] and lop.get("selection_method"):
            res["selection_method"] = str(lop.get("selection_method"))
        if lop.get("selection_method") == "narrow_sweep":
            res["sweep_triggered"] = True
    return res


def _build_extras(
    cdir: Path,
    spec: dict[str, Any],
    ls: dict[str, Any],
    recon: dict[str, Any] | None,
    ledger: list[dict[str, Any]],
    nids: list[str],
    dpn: int,
    total_dev: int,
    attempt_tasks: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    replay = r if isinstance(r := _rjson(cdir / "workload_replay.json"), dict) else None
    rc_sum = {k: recon[k] for k in _RECON_KS if k in recon} if isinstance(recon, dict) else {}
    tinfo: dict[str, Any] = {"case_id": str(spec.get("case_id") or cdir.name)}
    tinfo |= {
        "case_instance_id": str(spec.get("case_instance_id") or ls.get("case_instance_id") or "")
    }
    tinfo |= {"framework_version": str(spec.get("framework_version") or "v3")}
    for k in ("target", "benchmark", "cluster", "hardware", "accuracy_policy", "acceptance_policy"):
        tinfo[k] = v if isinstance(v := spec.get(k), dict) else {}
    if isinstance(spec.get("sla_tiers"), (list, dict)) and "sla_tiers" not in tinfo["benchmark"]:
        tinfo["benchmark"] = tinfo["benchmark"] | {"sla_tiers": spec["sla_tiers"]}
    tinfo |= {"recon": rc_sum, "workload_replay": replay}
    tinfo |= {
        "node_count": len(nids) or _inum(rc_sum.get("node_count")),
        "devices_per_node": dpn,
        "total_devices": total_dev,
    }
    history = []
    for idx, e in enumerate(ledger):
        fm = e.get("formal_metrics") if isinstance(e.get("formal_metrics"), dict) else {}
        op = e.get("operating_point") if isinstance(e.get("operating_point"), dict) else {}
        c_v = (
            e.get("concurrency")
            or fm.get("concurrency")
            or op.get("concurrency")
            or op.get("candidate_concurrency")
        )
        av = (
            round(_num(e.get("accuracy_score")), 4)
            if isinstance(e.get("accuracy_score"), (int, float))
            else None
        )
        history.append(
            {
                "id": str(e.get("run_id") or f"pt_{idx}"),
                "index": idx,
                "round": _inum(e.get("round")),
                "attempt": _inum(e.get("attempt"), 1),
                "entry_type": str(e.get("entry_type") or ""),
                "commit_sha": str(e.get("commit_sha") or ""),
                "tok_s_per_unit": round(_num(e.get("tok_s_per_unit")), 4),
                "concurrency": _inum(c_v),
                "physical_device_count": _inum(e.get("physical_device_count")),
                "accuracy_score": av,
                "sla_satisfied": e["sla_satisfied"]
                if isinstance(e.get("sla_satisfied"), bool)
                else None,
                "audit_verdict": str(e.get("audit_verdict") or "").upper(),
                "is_new_champion": bool(e.get("is_new_champion")),
                "formal_metrics": fm,
                "recorded_at": str(e.get("recorded_at") or ""),
                "run_dir": str(e.get("run_dir") or ""),
            }
        )
    s1_arch: dict[str, Any] = {
        "exists": False,
        "size_bytes": 0,
        "char_count": 0,
        "updated_at": None,
        "headings": [],
        "summary": "",
        "excerpt": "",
        "truncated": False,
    }
    if (ap := cdir / "s1_architecture.md").is_file():
        try:
            st, txt = ap.stat(), ap.read_text("utf-8", errors="replace")
            lns = [ln.strip() for ln in txt.splitlines() if ln.strip()]
            s1_arch = {
                "exists": True,
                "size_bytes": int(st.st_size),
                "char_count": len(txt),
                "updated_at": datetime.fromtimestamp(st.st_mtime, UTC).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "headings": [ln.lstrip("# ").strip() for ln in lns if ln.startswith("#")][:8],
                "summary": " / ".join(ln.lstrip("#-* ").strip() for ln in lns[:6])[:400],
                "excerpt": "\n".join(txt.splitlines()[:32])[:2400],
                "truncated": len(txt) > 2400,
            }
        except OSError:
            pass
    sh = _rjson(cdir / "shelved_hypotheses.json")
    sh_l = (
        sh.get("hypotheses", []) if isinstance(sh, dict) else (sh if isinstance(sh, list) else [])
    )
    sz = _rjson(cdir / "sizing_model_state.json")
    cal = (
        [x for x in (sz.get("calibration_residuals") or []) if isinstance(x, dict)]
        if isinstance(sz, dict)
        else []
    )
    sd = _rjson(cdir / "stop_state.json")
    arts = {
        "contract": bool(spec),
        "recon": bool(rc_sum),
        "replay": bool(replay),
        "s1_architecture": bool(s1_arch["exists"]),
        "subset_lock": (cdir / "accuracy_subset_lock.json").is_file(),
        "frozen_base": (cdir / "accuracy/frozen_base.jsonl").is_file(),
        "y0_bundle": (cdir / "y0_bundle/handoff_manifest.json").is_file(),
        "sizing_state": isinstance(sz, dict),
    }
    ov: dict[str, Any] = {
        "created_at": str(spec.get("created_at") or ls.get("created_at") or ""),
        "stage_updated_at": str(ls.get("updated_at") or ""),
        "y0_status": ls.get("y0_status"),
        "stopped_by_user": bool(ls.get("stopped_by_user"))
        or (isinstance(sd, dict) and bool(sd.get("stopped"))),
        "stop_reason": str(sd.get("reason") or "") if isinstance(sd, dict) else "",
        "stopped_at": sd.get("requested_at")
        if isinstance(sd, dict) and sd.get("stopped")
        else None,
        "formal_run_in_flight": v
        if isinstance(v := ls.get("formal_run_in_flight"), dict)
        else None,
        "sizing_model_version": _inum(sz.get("model_version")) if isinstance(sz, dict) else 0,
        "devices_per_node": dpn,
        "total_devices": total_dev,
        "artifacts": arts,
        "attempt_tasks": attempt_tasks,
    }
    return {
        "overview": ov,
        "task_info": tinfo,
        "history_points": history,
        "s1_architecture": s1_arch,
        "shelved_list": [x for x in sh_l if isinstance(x, dict)],
        "calibration_residuals": cal,
    }


def compute_board_state(case_dir: Path) -> dict[str, Any]:
    """Purely in-memory §10.1 board state computation (strictly read-only; zero disk writes)."""
    cdir = Path(case_dir).expanduser().resolve(strict=False)
    spec = r if isinstance(r := _rjson(cdir / "case_spec.json"), dict) else {}
    ls = r if isinstance(r := _rjson(cdir / "loop_state.json"), dict) else {}
    ledger: list[dict[str, Any]] = []
    if (lp := cdir / "e2e_ledger.jsonl").is_file():
        try:
            for raw in lp.read_text("utf-8").splitlines():
                if ln := raw.strip():
                    try:
                        if isinstance(obj := json.loads(ln), dict):
                            ledger.append(obj)
                    except json.JSONDecodeError:
                        pass
        except OSError:
            pass
    recon = r if isinstance(r := _rjson(cdir / "cluster_model_recon.json"), dict) else None
    rid, aid = _inum(ls.get("current_round")), _inum(ls.get("current_attempt"), 1)
    sessions: dict[str, dict[str, str]] = {}
    raw = _rjson(cdir / "agent_sessions.json")
    for item in raw if isinstance(raw, list) else ():
        if isinstance(item, dict) and item.get("stage") == C.S2_OPTIMIZE:
            key = paths.attempt_key(item.get("round_id"), item.get("attempt_id"))
            sessions.setdefault(key, {})[str(item.get("task_id"))] = item.get("status")
    current = paths.attempt_key(rid, aid)
    adir, wm, attempt_tasks = None, {}, {}
    for directory in (cdir / "rounds").glob("r*/attempt_*"):
        ids = paths.attempt_ids(directory)
        if (
            not ids
            or directory.is_symlink()
            or directory.parent.is_symlink()
            or not directory.is_dir()
        ):
            continue
        key = paths.attempt_key(*ids)
        manifest = _rjson(directory / "wave_manifest.json")
        manifest = manifest if isinstance(manifest, dict) else {}
        try:
            frozen = state_store.frozen_attempt(ls, *ids)
        except C.GateError:
            frozen = {}
        if not isinstance(frozen.get("module_outcomes", {}), dict):
            frozen = {}
        attempt_tasks[key] = _build_tasks(directory, manifest, frozen, sessions.get(key, {}))
        if key == current:
            adir, wm = directory, manifest
    hm = (
        r
        if (adir and isinstance(r := _rjson(adir / "s3_bundle/handoff_manifest.json"), dict))
        else None
    )
    bt = (wm or {}).get("base_trunk") if isinstance((wm or {}).get("base_trunk"), dict) else {}
    wt_d = ls.get("working_trunk") if isinstance(ls.get("working_trunk"), dict) else {}
    tgt = spec.get("target") if isinstance(spec.get("target"), dict) else {}
    sha = str(
        (hm or {}).get("commit_sha")
        or bt.get("commit_sha")
        or wt_d.get("commit")
        or tgt.get("base_commit")
        or ""
    )
    afr: dict[str, Any] = dict(_NO_FAIL)
    # DEBUG_FIX advances the attempt before the failure has been resolved.
    if isinstance(active := ls.get("active_failure_receipt"), dict) and active.get("present"):
        afr.update(active)
    elif isinstance(gblk := ls.get("active_gate_block"), dict) and gblk.get("present"):
        afr = {
            "present": True,
            "gate_code": gblk.get("gate_code"),
            "source_stage": gblk.get("stage"),
            "summary": gblk.get("message"),
            "receipt_path": gblk.get("archived_run_dir"),
        }
    elif isinstance(active := ls.get("active_failure_receipt"), dict):
        afr.update(active)
    elif adir and isinstance(fr := _rjson(fr_p := adir / "failure_receipt.json"), dict):
        afr = {
            "present": True,
            "gate_code": fr.get("triggered_gate_id"),
            "source_stage": fr.get("failed_stage"),
        }
        afr |= {"summary": fr.get("io_scribe_summary") or fr.get("recommended_debug_focus")}
        afr["receipt_path"] = fr_p.relative_to(cdir).as_posix()
    champ = _ptr_entry(ls.get("best_champion"), ledger, is_champ=True)
    trunk = _ptr_entry(ls.get("working_trunk"), ledger, is_champ=False)
    ctps = champ["tok_s_per_unit"]
    trunk["delta_vs_champion_pct"] = (
        round((trunk["tok_s_per_unit"] - ctps) / ctps * 100.0, 3) if ctps > 0 else 0.0
    )
    dpn0 = C.devices_per_node(spec) or _inum((recon or {}).get("devices_per_node"))
    rmap = node_inventory(recon or {})
    nids = C.contract_nodes(spec) or list(rmap)
    q_map: dict[str, str] = {}
    for raw in (
        ls.get("quarantined_nodes"),
        _rjson(cdir / "quarantined_nodes.json"),
        _rjson(adir / "quarantined_nodes.json") if adir else None,
    ):
        if isinstance(raw, list):
            for it in raw:
                if isinstance(it, str) and it.strip():
                    q_map.setdefault(it.strip(), "quarantined")
                elif isinstance(it, dict) and (
                    nid := str(it.get("node_id") or it.get("id") or "").strip()
                ):
                    q_map[nid] = str(it.get("reason") or "quarantined")
        elif isinstance(raw, dict):
            for k, v in raw.items():
                if nid := str(k).strip():
                    q_map[nid] = str(v) if v else "quarantined"
    l_map: dict[str, dict[str, Any]] = {}
    for raw in (
        ls.get("node_leases"),
        _rjson(cdir / "node_leases.json"),
        _rjson(adir / "node_leases.json") if adir else None,
    ):
        if isinstance(raw, dict):
            l_map.update({str(k): v for k, v in raw.items() if isinstance(v, dict)})
        elif isinstance(raw, list):
            for v in raw:
                if isinstance(v, dict) and (nid := str(v.get("node_id") or "").strip()):
                    l_map[nid] = v
    anodes = []
    for nid in nids:
        rn = rmap.get(nid, {})
        ndpn = _inum(rn.get("devices_per_node") or rn.get("device_count"), dpn0)
        ntags = (
            [str(t) for t in rn.get("topology_tags", [])]
            if isinstance(rn.get("topology_tags"), list)
            else []
        )
        le = l_map.get(nid, {})
        if rmap and not le.get("task_id") and (not rn or not node_healthy(rn)):
            q_map.setdefault(nid, "health_check_failed" if rn else "not_in_inventory")
        if nid in q_map:
            row = {"node_id": nid, "status": "QUARANTINED", "task_id": None, "run_tag": None}
            row |= {"mem_used_mib": 0, "health_ok": False, "quarantine_reason": q_map[nid]}
            anodes.append(row | {"devices_per_node": ndpn, "topology_tags": ntags})
            continue
        st = str(le.get("status") or "").upper()
        st = (
            st
            if st in {"IDLE", "LEASED", "CLEANING", "QUARANTINED"}
            else ("LEASED" if le.get("task_id") else "IDLE")
        )
        row = {
            "node_id": nid,
            "status": st,
            "task_id": le.get("task_id"),
            "run_tag": le.get("run_tag"),
        }
        row |= {
            "mem_used_mib": _inum(le.get("mem_used_mib")),
            "health_ok": st != "QUARANTINED" and bool(le.get("health_ok", True)),
        }
        anodes.append(
            row | {"quarantine_reason": None, "devices_per_node": ndpn, "topology_tags": ntags}
        )
    td0 = C.device_capacity(spec) or _inum((recon or {}).get("physical_device_count"))
    total_dev = td0 if td0 > 0 else (sum(n["devices_per_node"] for n in anodes) or len(nids) * dpn0)
    cid = str(ls.get("case_id") or spec.get("case_id") or cdir.name)
    ts = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    out: dict[str, Any] = {"schema_version": "v3.1", "case_id": cid, "updated_at": ts}
    out |= {
        "stage": str(ls.get("stage") or C.S0_CONTRACT),
        "s2_mode": str(ls.get("s2_mode") or C.S2_MODE_DEV_OPT),
    }
    out |= {
        "round_intent": ls.get("round_intent"),
        "round_id": rid,
        "attempt_id": aid,
    }
    out |= {
        "commit_c": sha,
        "active_failure_receipt": afr,
        "pointers": {"best_champion": champ, "working_trunk": trunk},
    }
    out |= {
        "allowed_nodes": anodes,
        "tasks": attempt_tasks.get(current, []),
        "s3_sizing_reconciliation": _build_s3_recon(adir),
    }
    return out | _build_extras(cdir, spec, ls, recon, ledger, nids, dpn0, total_dev, attempt_tasks)


def build_board_state(case_dir: Path) -> dict[str, Any]:
    """Compute §10.1 ``board_state.json`` and write it atomically to disk."""
    cdir = Path(case_dir).expanduser().resolve(strict=False)
    state = compute_board_state(cdir)
    atomic_write_json(cdir / "board_state.json", state, indent=2)
    return state


@cache
def _model_windows() -> dict[str, int]:
    """One read-only model listing per board process, never on the daemon's dispatch path."""
    try:
        result = subprocess.run(
            [agent_runner._resolve_cli(), "models", "list", "--format", "json"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=5,
            check=True,
        )
        return {
            variant["model_uid"]: size
            for family in json.loads(result.stdout)["families"]
            for variant in family["variants"]
            if type(size := variant.get("max_context_tokens")) is int and size > 0
        }
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError, AttributeError):
        return {}


def _sess_row(sid, role, tier, tid, board, st="UNKNOWN", **kw) -> dict[str, Any]:
    toks, window = _inum(kw.get("context_tokens")), _inum(kw.get("context_window_size"))
    uid = kw.get("model_uid")
    if not window and isinstance(uid, str) and uid:
        window = _model_windows().get(uid, 0)
    ratio = toks / window if toks > 0 and window > 0 else None
    zone = (
        None if ratio is None else "red" if ratio >= 0.9 else "yellow" if ratio >= 0.6 else "green"
    )
    return {
        **kw,
        "session_id": str(sid),
        "role": role,
        "tier": tier,
        "task_id": tid,
        "stage": kw.get("stage") or board.get("stage"),
        "status": str(st),
        "round_id": _inum(kw.get("round_id"), board["round_id"]),
        "attempt_id": _inum(kw.get("attempt_id"), board["attempt_id"]),
        "duration_s": round(_num(kw.get("duration_s")), 3),
        "tool_calls_count": _inum(kw.get("tool_calls_count")),
        "resumed": bool(kw.get("resumed")),
        "context_tokens": toks if toks > 0 else None,
        "context_window_size": window if window > 0 else None,
        "context_usage_percent": round(100 * ratio, 1) if ratio is not None else None,
        "context_zone": zone,
    }


def _normalize_sessions(case_dir: Path, board: dict[str, Any]) -> list[dict[str, Any]]:
    raw = _rjson(case_dir / "agent_sessions.json")
    if not isinstance(raw, list):
        # Resume IDs and task reports do not establish whether a session is running.
        return []
    tasks = {
        (key, t["task_id"]): t
        for key, rows in board.get("overview", {}).get("attempt_tasks", {}).items()
        for t in rows
    }
    out, seen = [], set()
    for it in reversed(raw):
        if not isinstance(it, dict):
            continue
        role = str(it.get("role") or C.ROLE_WORKER)
        tier = it.get("tier") or C.ROLE_TIERS.get(role, C.TIER_MEDIUM)
        tid, sid = it.get("task_id"), it.get("session_id") or ""
        kw = {k: it.get(k) for k in _SESS_KS}
        kw["ended_at"] = it.get("ended_at")
        # Legacy context_tokens stored cumulative usage. Only the most recent dispatch
        # of a task ID owns its live trace; older rows must rely on their own snapshot.
        if "model_uid" not in it and "context_window_size" not in it:
            kw["context_tokens"] = None
            if isinstance(tid, str) and tid not in seen:
                kw.update(agent_runner.trace_session_metrics(case_dir, tid, sid))
        if isinstance(tid, str):
            seen.add(tid)
        row = _sess_row(sid, role, tier, tid, board, it.get("status") or "UNKNOWN", **kw)
        if row["stage"] == C.S2_OPTIMIZE and isinstance(tid, str):
            key = paths.attempt_key(row["round_id"], row["attempt_id"])
            if task := tasks.pop((key, tid), None):
                row["delivery"] = {
                    k: task[k] for k in ("status", "reported_status", "review_status")
                }
        out.append(row)
    return out[::-1]


def _make_handler(
    case_dir: Path, *, kind: str, port_project: int = 8796, port_timeline: int = 8795
) -> type[BaseHTTPRequestHandler]:
    cdir = Path(case_dir).expanduser().resolve(strict=False)
    ports = {"project": port_project, "timeline": port_timeline}

    class _H(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send(self, st: int, ct: str, body: bytes) -> None:
            self.send_response(st)
            self.send_header("Content-Type", ct)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            p, ct_j = self.path.split("?", 1)[0], "application/json; charset=utf-8"
            if p == "/api/state":
                disk = _rjson(cdir / "board_state.json")
                if (cdir / "loop_state.json").is_file():
                    bd = compute_board_state(cdir)
                    if isinstance(disk, dict):
                        for k, v in disk.items():
                            if k not in bd:
                                bd[k] = v
                        ds3 = disk.get("s3_sizing_reconciliation")
                        if (
                            isinstance(ds3, dict)
                            and ds3.get("selected_concurrency")
                            and not bd["s3_sizing_reconciliation"].get("selected_concurrency")
                        ):
                            bd["s3_sizing_reconciliation"] = ds3
                else:
                    bd = dict(disk) if isinstance(disk, dict) else compute_board_state(cdir)
                sessions = _normalize_sessions(cdir, bd)
                if kind == "project":
                    bd["agent_sessions"], bd["ports"] = sessions, ports
                    pl: dict[str, Any] = bd
                else:
                    lanes: dict[str, list[dict[str, Any]]] = {t: [] for t in C.TIERS}
                    for s in sessions:
                        t = s.get("tier")
                        lanes[t if t in lanes else C.TIER_MEDIUM].append(s)
                    pl = {
                        "schema_version": "v3.1",
                        "case_id": bd["case_id"],
                        "updated_at": bd["updated_at"],
                        "stage": bd["stage"],
                        "round_id": bd["round_id"],
                        "attempt_id": bd["attempt_id"],
                        "s2_mode": bd.get("s2_mode"),
                        "round_intent": bd.get("round_intent"),
                        "created_at": (bd.get("overview") or {}).get("created_at"),
                        "stopped_by_user": (bd.get("overview") or {}).get("stopped_by_user"),
                        "stopped_at": (bd.get("overview") or {}).get("stopped_at"),
                        "ports": ports,
                        "lanes": lanes,
                    }
                self._send(
                    HTTPStatus.OK,
                    ct_j,
                    json.dumps(pl, ensure_ascii=False, indent=2).encode("utf-8"),
                )
            elif p in ("/", "/index.html"):
                fp = _WEB_DIR / ("project.html" if kind == "project" else "timeline.html")
                self._send(HTTPStatus.OK, "text/html; charset=utf-8", fp.read_bytes())
            elif p in _ASSETS and (fp := _WEB_DIR / _ASSETS[p][0]).is_file():
                self._send(HTTPStatus.OK, _ASSETS[p][1], fp.read_bytes())
            else:
                self._send(HTTPStatus.NOT_FOUND, ct_j, b'{"ok":false,"message":"not found"}')

    return _H


def serve_boards(
    case_dir: Path,
    *,
    port_project: int = 8796,
    port_timeline: int = 8795,
    on_ready: Callable[[], None] | None = None,
) -> None:
    """Serve the 8796 project board and 8795 timeline board concurrently (strictly read-only HTTP GET)."""
    cdir = Path(case_dir).expanduser().resolve(strict=False)
    if not (cdir / "board_state.json").is_file():
        build_board_state(cdir)
    ph = _make_handler(cdir, kind="project", port_project=port_project, port_timeline=port_timeline)
    th = _make_handler(
        cdir, kind="timeline", port_project=port_project, port_timeline=port_timeline
    )
    psrv = ThreadingHTTPServer(("127.0.0.1", port_project), ph)
    try:
        tsrv = ThreadingHTTPServer(("127.0.0.1", port_timeline), th)
    except Exception:
        psrv.server_close()
        raise
    ev, is_main = threading.Event(), threading.current_thread() is threading.main_thread()
    pi, pt = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
    if is_main:
        signal.signal(signal.SIGINT, lambda *_: ev.set())
        signal.signal(signal.SIGTERM, lambda *_: ev.set())
    for s in (psrv, tsrv):
        threading.Thread(target=s.serve_forever, daemon=True).start()
    if on_ready is not None:
        on_ready()
    try:
        while not ev.is_set():
            ev.wait(timeout=0.5)
    finally:
        for s in (psrv, tsrv):
            s.shutdown()
            s.server_close()
        if is_main:
            signal.signal(signal.SIGINT, pi)
            signal.signal(signal.SIGTERM, pt)
