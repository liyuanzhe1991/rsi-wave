"""Dual-view real-time HTTP boards (8796 project board & 8795 timeline board)."""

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

from rsi import contracts as C
from rsi.state_store import atomic_write_json
from rsi.wave_scheduler import extract_node_ids

_R_RE, _A_RE = re.compile(r"^r(\d+)$"), re.compile(r"^attempt_(\d+)$")
_NO_FAIL = {"present": False, "gate_code": None, "source_stage": None}
_NO_FAIL |= {"summary": None, "receipt_path": None}
_SESS_KS = ("stage", "round_id", "attempt_id", "started_at", "updated_at")
_SESS_KS += ("duration_s", "tool_calls_count", "context_tokens", "resumed")


def _rjson(path: Path) -> dict[str, Any] | list[Any] | None:
    try:
        d = json.loads(path.read_text("utf-8")) if path.is_file() else None
        return d if isinstance(d, (dict, list)) else None
    except (OSError, json.JSONDecodeError):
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
    def_l = "champion" if is_champ else "trunk"
    lbl = str(op.get("arch_label") or ptr.get("arch_label") or def_l)
    hr = round(_num(op.get("roofline_headroom_pct") or ptr.get("roofline_headroom_pct")), 2)
    tps = round(_num(ptr.get("tok_s_per_unit")), 4)
    out = {"commit": sha, "round_id": rid, "arch_label": lbl}
    out |= {"optimal_concurrency": _inum(rc or ptr.get("optimal_concurrency"))}
    return out | {"tok_s_per_unit": tps, "roofline_headroom_pct": hr}


def _enrich(tid: str, role: str, m_st: str, px: bool, wr: dict[str, Any] | None) -> dict[str, Any]:
    st, act, hits, fb = m_st, "GRAY", 0, 0
    acc_st, acc_d = ("EXACT_SKIP" if px else "PENDING"), 0.0
    if isinstance(wr, dict):
        st = str(wr.get("status") or "").strip() or st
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
    row = {"task_id": tid, "role": role, "status": st, "pixelwise_exact": px}
    row |= {"activation_proof_status": act, "activation_hits": hits, "fallback_count": fb}
    return row | {"min_accuracy_status": acc_st, "min_accuracy_delta_pct": acc_d}


def _build_tasks(adir: Path | None, wm: dict[str, Any] | None) -> list[dict[str, Any]]:
    out, seen, mruns = [], set(), (adir / "module_runs") if adir else None
    if isinstance(wm, dict) and isinstance(wm.get("tasks"), list):
        for it in wm["tasks"]:
            tid = str(it.get("task_id") or "").strip() if isinstance(it, dict) else ""
            if not tid or tid in seen:
                continue
            seen.add(tid)
            rw = _rjson(mruns / tid / "worker_result.json") if mruns else None
            r, s = str(it.get("role") or "worker"), str(it.get("status") or "PENDING")
            out.append(
                _enrich(
                    tid, r, s, bool(it.get("pixelwise_exact")), rw if isinstance(rw, dict) else None
                )
            )
    if mruns and mruns.is_dir():
        for ch in sorted(mruns.iterdir(), key=lambda p: p.name):
            if not ch.is_dir() or ch.name in seen:
                continue
            if isinstance(wr := _rjson(ch / "worker_result.json"), dict):
                seen.add(ch.name)
                r, s = str(wr.get("role") or "worker"), str(wr.get("status") or "PASS")
                out.append(_enrich(ch.name, r, s, bool(wr.get("pixelwise_exact")), wr))
    return out


def _build_s3_recon(adir: Path | None) -> dict[str, Any]:
    res: dict[str, Any] = {"recommended_concurrency": 0, "abba_verified": False}
    res |= {"sweep_triggered": False, "probed_points": [], "selected_concurrency": 0}
    res["sizing_error_pct"] = 0.0
    if adir is None:
        return res
    sr = _rjson(adir / "sizing_recommendation.json")
    abba = _rjson(adir / "s3_bundle/abba_verdict.json")
    hm = _rjson(adir / "s3_bundle/handoff_manifest.json")
    if isinstance(sr, dict) and isinstance(rop := sr.get("recommended_operating_point"), dict):
        c0 = _inum(rop.get("concurrency_c_star"))
        res["recommended_concurrency"] = res["selected_concurrency"] = c0
    if isinstance(abba, dict):
        res["abba_verified"] = bool(abba.get("abba_verified", abba.get("passed", False)))
        res["sweep_triggered"] = bool(abba.get("sweep_triggered", False))
        sc0 = res["selected_concurrency"]
        res["selected_concurrency"] = _inum(abba.get("selected_concurrency"), sc0)
        res["sizing_error_pct"] = round(_num(abba.get("sizing_error_pct")), 3)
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
    if isinstance(lop, dict) and res["selected_concurrency"] == 0:
        res["selected_concurrency"] = _inum(lop.get("candidate_concurrency"))
        if lop.get("selection_method") == "narrow_sweep":
            res["sweep_triggered"] = True
    return res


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
    adir, rr = None, cdir / "rounds"
    if rr.is_dir():
        rds = [
            (int(m.group(1)), p)
            for p in rr.iterdir()
            if p.is_dir() and (m := _R_RE.fullmatch(p.name))
        ]
        for rn, rdir in sorted(rds, key=lambda x: x[0], reverse=True):
            ats = [
                (int(m.group(1)), p)
                for p in rdir.iterdir()
                if p.is_dir() and (m := _A_RE.fullmatch(p.name))
            ]
            if ats:
                an, adir = max(ats, key=lambda x: x[0])
                rid, aid = (rn if rid == 0 and rn > 0 else rid), (an if an > 0 else aid)
                break
    if adir is None and (exp := rr / f"r{rid}" / f"attempt_{aid}").is_dir():
        adir = exp
    wm = r if (adir and isinstance(r := _rjson(adir / "wave_manifest.json"), dict)) else None
    hm_p = (adir / "s3_bundle/handoff_manifest.json") if adir else None
    hm = r if (hm_p and isinstance(r := _rjson(hm_p), dict)) else None
    bt = (wm or {}).get("base_trunk") if isinstance((wm or {}).get("base_trunk"), dict) else {}
    wt_d = ls.get("working_trunk") if isinstance(ls.get("working_trunk"), dict) else {}
    tgt = spec.get("target") if isinstance(spec.get("target"), dict) else {}
    c0 = (hm or {}).get("commit_sha") or bt.get("commit_sha")
    sha = str(c0 or wt_d.get("commit") or tgt.get("base_commit") or "")
    afr: dict[str, Any] = dict(_NO_FAIL)
    if adir and isinstance(fr := _rjson(fr_p := adir / "failure_receipt.json"), dict):
        afr = {"present": True, "gate_code": fr.get("triggered_gate_id")}
        afr |= {"source_stage": fr.get("failed_stage")}
        afr |= {"summary": fr.get("io_scribe_summary") or fr.get("recommended_debug_focus")}
        afr["receipt_path"] = fr_p.relative_to(cdir).as_posix()
    champ = _ptr_entry(ls.get("best_champion"), ledger, is_champ=True)
    trunk = _ptr_entry(ls.get("working_trunk"), ledger, is_champ=False)
    ctps = champ["tok_s_per_unit"]
    dpct = round((trunk["tok_s_per_unit"] - ctps) / ctps * 100.0, 3) if ctps > 0 else 0.0
    trunk["delta_vs_champion_pct"] = dpct
    nids = extract_node_ids(spec, "target", "cluster", "hardware")
    nids = nids or (extract_node_ids(recon) if recon else [])
    q_map: dict[str, str] = {}
    q_s = [ls.get("quarantined_nodes"), _rjson(cdir / "quarantined_nodes.json")]
    q_s.append(_rjson(adir / "quarantined_nodes.json") if adir else None)
    for raw in q_s:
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
    l_s = [ls.get("node_leases"), _rjson(cdir / "node_leases.json")]
    l_s.append(_rjson(adir / "node_leases.json") if adir else None)
    for raw in l_s:
        if isinstance(raw, dict):
            l_map.update({str(k): v for k, v in raw.items() if isinstance(v, dict)})
        elif isinstance(raw, list):
            for v in raw:
                if isinstance(v, dict) and (nid := str(v.get("node_id") or "").strip()):
                    l_map[nid] = v
    anodes = []
    for nid in nids:
        if nid in q_map:
            row = {"node_id": nid, "status": "QUARANTINED", "task_id": None, "run_tag": None}
            anodes.append(
                row | {"mem_used_mib": 0, "health_ok": False, "quarantine_reason": q_map[nid]}
            )
            continue
        le = l_map.get(nid, {})
        st = str(le.get("status") or "").upper()
        if st not in {"IDLE", "LEASED", "CLEANING", "QUARANTINED"}:
            st = "LEASED" if le.get("task_id") else "IDLE"
        row = {"node_id": nid, "status": st, "task_id": le.get("task_id")}
        row |= {"run_tag": le.get("run_tag"), "mem_used_mib": _inum(le.get("mem_used_mib"))}
        anodes.append(
            row | {"health_ok": bool(le.get("health_ok", True)), "quarantine_reason": None}
        )
    cid = str(ls.get("case_id") or spec.get("case_id") or cdir.name)
    ts = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    out = {"schema_version": "v3.1", "case_id": cid, "updated_at": ts}
    out |= {"stage": str(ls.get("stage") or C.S0_CONTRACT)}
    out |= {"s2_mode": str(ls.get("s2_mode") or C.S2_MODE_DEV_OPT)}
    out |= {"round_intent": str(ls.get("round_intent") or C.INTENT_PERF_OPT)}
    out |= {"round_id": rid, "attempt_id": aid, "commit_c": sha, "active_failure_receipt": afr}
    out |= {"pointers": {"best_champion": champ, "working_trunk": trunk}, "allowed_nodes": anodes}
    out |= {"tasks": _build_tasks(adir, wm), "s3_sizing_reconciliation": _build_s3_recon(adir)}
    return out


def build_board_state(case_dir: Path) -> dict[str, Any]:
    """Compute §10.1 ``board_state.json`` and write it atomically to disk."""
    cdir = Path(case_dir).expanduser().resolve(strict=False)
    state = compute_board_state(cdir)
    atomic_write_json(cdir / "board_state.json", state, indent=2)
    return state


def _sess_row(sid, role, tier, tid, board, st="COMPLETED", **kw) -> dict[str, Any]:
    toks = _inum(kw.get("context_tokens"))
    zone = "red" if toks >= 450000 else ("yellow" if toks >= 300000 else "green")
    d: dict[str, Any] = {"session_id": str(sid), "role": role, "tier": tier, "task_id": tid}
    d |= {"stage": kw.get("stage") or board.get("stage")}
    d |= {"round_id": _inum(kw.get("round_id"), board["round_id"])}
    d |= {"attempt_id": _inum(kw.get("attempt_id"), board["attempt_id"])}
    d |= {"started_at": kw.get("started_at"), "ended_at": kw.get("ended_at")}
    d |= {"duration_s": round(_num(kw.get("duration_s")), 3)}
    d |= {"tool_calls_count": _inum(kw.get("tool_calls_count")), "context_tokens": toks}
    d |= {"context_zone": zone, "resumed": bool(kw.get("resumed", False)), "status": str(st)}
    if "updated_at" in kw:
        d["updated_at"] = kw["updated_at"]
    return d


def _normalize_sessions(case_dir: Path, board: dict[str, Any]) -> list[dict[str, Any]]:
    raw = _rjson(case_dir / "agent_sessions.json")
    if isinstance(raw, list):
        out = []
        for it in raw:
            if not isinstance(it, dict):
                continue
            r = str(it.get("role") or "worker")
            t = str(it.get("tier") or C.ROLE_TIERS.get(r, C.TIER_MEDIUM))
            kw = {k: it.get(k) for k in _SESS_KS}
            kw["ended_at"] = it.get("ended_at") or it.get("updated_at")
            sid, tid = it.get("session_id") or "", it.get("task_id")
            out.append(_sess_row(sid, r, t, tid, board, it.get("status") or "COMPLETED", **kw))
        return out
    ls = r if isinstance(r := _rjson(case_dir / "loop_state.json"), dict) else {}
    out = []
    if isinstance(act := ls.get("active_agent_sessions"), dict):
        for k, sid in act.items():
            if not sid:
                continue
            r = "architect" if "architect" in k else ("sizing" if "sizing" in k else "e2e")
            t = C.ROLE_TIERS.get(r, C.TIER_HEAVY)
            out.append(
                _sess_row(
                    sid, r, t, None, board, "ACTIVE", started_at=ls.get("updated_at"), resumed=True
                )
            )
    for tk in board.get("tasks", []):
        r = tk["role"] if tk["role"] in C.ROLES else "worker"
        t, tid = C.ROLE_TIERS.get(r, C.TIER_MEDIUM), tk["task_id"]
        kw = {"started_at": board["updated_at"]}
        out.append(_sess_row(f"task-{tid}", r, t, tid, board, tk["status"], **kw))
    return out


_BASE_CSS = """:root{--bg:#0f172a;--card:#1e293b;--m:#94a3b8;--t:#f8fafc;--b:#334155;--g:#22c55e;--r:#ef4444;--a:#f59e0b;--bl:#38bdf8}*{box-sizing:border-box}body{margin:0;padding:16px;font-family:system-ui,sans-serif;background:var(--bg);color:var(--t)}.card,.lane{background:var(--card);border:1px solid var(--b);border-radius:10px;padding:14px;margin-bottom:14px}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:14px}.banner{display:none;padding:12px;border-radius:8px;background:#7f1d1d;border:1px solid var(--r);margin-bottom:14px}.banner.active{display:block}.pill{padding:4px 10px;border-radius:999px;border:1px solid var(--b);font-size:12px;color:var(--m);margin-right:6px}.pill.active{background:var(--bl);color:#0f172a;font-weight:700}.badge{padding:2px 8px;border-radius:6px;font-size:12px;background:#334155;margin-right:6px}.badge.DEV_OPT{background:#0369a1}.badge.DEBUG_FIX{background:#b91c1c}.dot{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:6px}.GREEN,.PASS,.IDLE{background:var(--g)}.RED,.FAIL,.QUARANTINED{background:var(--r)}.GRAY,.PENDING,.CLEANING{background:var(--m)}.EXACT_SKIP,.LEASED{background:var(--a)}table{width:100%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:6px;border-bottom:1px solid var(--b)}th{color:var(--m)}.items{display:flex;flex-wrap:wrap;gap:10px}.sess{border:1px solid var(--b);border-radius:8px;padding:10px;min-width:220px;background:var(--bg)}.sess.green{border-left:4px solid var(--g)}.sess.yellow{border-left:4px solid var(--a)}.sess.red{border-left:4px solid var(--r)}.mono{font-family:ui-monospace,monospace;font-size:12px}"""
_ESC = """const E=v=>String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));"""
_PROJECT_HTML = f"""<!doctype html><html lang='zh-CN'><head><meta charset='utf-8'/><title>RSI Project Board (8796)</title><style>{_BASE_CSS}</style></head><body><div id='fb' class='banner'></div><div class='card'><div style='display:flex;justify-content:space-between;flex-wrap:wrap'><h2 id='title'>RSI Project Board</h2><div id='meta' class='mono'></div></div><div id='stages' style='margin-top:8px'></div></div><div class='grid'><div class='card'><h3>Best Champion</h3><div id='champ'></div></div><div class='card'><h3>Working Trunk</h3><div id='trunk'></div></div><div class='card'><h3>S3 Sizing Reconciliation</h3><div id='sizing'></div></div></div><div class='grid'><div class='card'><h3>Wave Node Pool</h3><div id='nodes'></div></div><div class='card'><h3>Tasks</h3><div id='tasks'></div></div></div><script>{_ESC}const S=["S0_CONTRACT","S1_PREPARE","S2_OPTIMIZE","S3_INTEGRATE","S4_FORMAL"];async function r(){{const d=await(await fetch("/api/state")).json(),a=d.active_failure_receipt||{{}},f=document.getElementById("fb");f.className=a.present?"banner active":"banner";f.innerHTML=a.present?"<b>FAILURE ("+E(a.source_stage)+"/"+E(a.gate_code)+")</b>: "+E(a.summary)+" <span class=mono>["+E(a.receipt_path)+"]</span>":"";document.getElementById("title").textContent="Case: "+d.case_id;document.getElementById("meta").innerHTML="<span class='badge "+E(d.s2_mode)+"'>"+E(d.s2_mode)+"</span><span class=badge>"+E(d.round_intent)+"</span> R"+E(d.round_id)+" A"+E(d.attempt_id)+" "+E((d.commit_c||"").slice(0,12));document.getElementById("stages").innerHTML=S.map(s=>"<span class='pill "+(s===d.stage?"active":"")+"'>"+s+"</span>").join("");const c=(d.pointers||{{}}).best_champion||{{}},w=(d.pointers||{{}}).working_trunk||{{}},sr=d.s3_sizing_reconciliation||{{}};document.getElementById("champ").innerHTML="<div class=mono>"+E(c.commit||"-")+"</div><div>tok_s: <b>"+E(c.tok_s_per_unit)+"</b> C="+E(c.optimal_concurrency)+" R"+E(c.round_id)+"</div>";document.getElementById("trunk").innerHTML="<div class=mono>"+E(w.commit||"-")+"</div><div>tok_s: <b>"+E(w.tok_s_per_unit)+"</b> ("+E(w.delta_vs_champion_pct)+"%) C="+E(w.optimal_concurrency)+" R"+E(w.round_id)+"</div>";document.getElementById("sizing").innerHTML="<div>C*="+E(sr.recommended_concurrency)+" Sel="+E(sr.selected_concurrency)+" ABBA="+E(sr.abba_verified)+" Sweep="+E(sr.sweep_triggered)+" Err="+E(sr.sizing_error_pct)+"%</div><table><tr><th>C</th><th>tok_s</th><th>SLA</th><th>Role</th></tr>"+(sr.probed_points||[]).map(p=>"<tr><td>"+E(p.concurrency)+"</td><td>"+E(p.tok_s_per_unit)+"</td><td>"+E(p.sla_met)+"</td><td>"+E(p.point_role)+"</td></tr>").join("")+"</table>";document.getElementById("nodes").innerHTML="<table><tr><th>Node</th><th>Status</th><th>Task</th><th>MiB</th></tr>"+(d.allowed_nodes||[]).map(n=>"<tr><td class=mono>"+E(n.node_id)+"</td><td><span class='dot "+E(n.status)+"'></span>"+E(n.status)+"</td><td class=mono>"+E(n.task_id||"-")+"</td><td>"+E(n.mem_used_mib)+"</td></tr>").join("")+"</table>";document.getElementById("tasks").innerHTML="<table><tr><th>Task</th><th>Role</th><th>Status</th><th>Act</th><th>Acc</th></tr>"+(d.tasks||[]).map(t=>"<tr><td class=mono>"+E(t.task_id)+"</td><td>"+E(t.role)+"</td><td>"+E(t.status)+"</td><td><span class='dot "+E(t.activation_proof_status)+"'></span>"+E(t.activation_proof_status)+"</td><td><span class='dot "+E(t.min_accuracy_status)+"'></span>"+E(t.min_accuracy_status)+"</td></tr>").join("")+"</table>";}}r();setInterval(r,3000);</script></body></html>"""
_TIMELINE_HTML = f"""<!doctype html><html lang='zh-CN'><head><meta charset='utf-8'/><title>RSI Session Timeline (8795)</title><style>{_BASE_CSS}</style></head><body><h2 id='hdr'>RSI 3-Tier Session Timeline</h2><div id='lanes'></div><script>{_ESC}async function r(){{const d=await(await fetch("/api/state")).json();document.getElementById("hdr").textContent="Timeline: "+d.case_id+" ("+d.stage+" R"+d.round_id+" A"+d.attempt_id+")";document.getElementById("lanes").innerHTML=["heavy","medium","light"].map(t=>"<div class=lane><h3>"+t+"</h3><div class=items>"+(((d.lanes||{{}})[t]||[]).map(s=>"<div class='sess "+E(s.context_zone)+"'><div><b>"+E(s.role)+"</b> <span class=mono>"+E(s.task_id||s.session_id)+"</span></div><div class=mono>"+E(s.status)+" | "+E(s.duration_s)+"s | tools="+E(s.tool_calls_count||0)+"</div><div class=mono>tokens="+E(s.context_tokens)+" R"+E(s.round_id)+" A"+E(s.attempt_id)+"</div></div>").join("")||"<span class=mono>empty</span>")+"</div></div>").join("");}}r();setInterval(r,3000);</script></body></html>"""


def _make_handler(case_dir: Path, *, kind: str) -> type[BaseHTTPRequestHandler]:
    cdir = Path(case_dir).expanduser().resolve(strict=False)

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
                bd = dict(disk) if isinstance(disk, dict) else compute_board_state(cdir)
                if kind == "project":
                    if isinstance(_rjson(cdir / "agent_sessions.json"), list):
                        bd["agent_sessions"] = _normalize_sessions(cdir, bd)
                    pl = bd
                else:
                    lanes: dict[str, list[dict[str, Any]]] = {t: [] for t in C.TIERS}
                    for s in _normalize_sessions(cdir, bd):
                        t = s.get("tier")
                        lanes[t if t in lanes else C.TIER_MEDIUM].append(s)
                    pl = {"schema_version": "v3.1", "case_id": bd["case_id"]}
                    pl |= {"updated_at": bd["updated_at"], "stage": bd["stage"]}
                    pl |= {"round_id": bd["round_id"], "attempt_id": bd["attempt_id"]}
                    pl["lanes"] = lanes
                body = json.dumps(pl, ensure_ascii=False, indent=2).encode("utf-8")
                self._send(HTTPStatus.OK, ct_j, body)
            elif p in ("/", "/index.html"):
                html = _PROJECT_HTML if kind == "project" else _TIMELINE_HTML
                self._send(HTTPStatus.OK, "text/html; charset=utf-8", html.encode("utf-8"))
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
    ph, th = _make_handler(cdir, kind="project"), _make_handler(cdir, kind="timeline")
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
