"""Five-stage pure-Python RSI microkernel orchestration daemon."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import math
import os
import re
import shutil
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

from rsi import agent_runner as AR
from rsi import contracts as C
from rsi import kb as KB
from rsi import paths
from rsi import state_store as SS
from rsi import verifier as V
from rsi import wave_scheduler as WS
from rsi.adapters import aiperf
from rsi.agent_runner import _maybe_await, _repo_root_default
from rsi.board import build_board_state

FormalExecFn = Callable[..., dict[str, Any] | Awaitable[dict[str, Any]]]
RemoteProbeFn = Callable[..., dict[str, Any] | Awaitable[dict[str, Any]]]

_G03, _G12, _G13 = (
    C.G03_CASE_STOPPED_BY_USER,
    C.G12_POSTRUN_DEVICE_NOT_IDLE,
    C.G13_ACTIVATION_PROOF_UNMET,
)
_G14, _G15 = C.G14_ACCURACY_OR_TAU_FAILED, C.G15_FORMAL_CONTRACT_VIOLATION
_G16 = C.G16_AUDITOR_REJECTED
_wjson, _aledger, _git = SS.atomic_write_json, SS.append_ledger_entry, WS._git
_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_E2E_DOCS = ("cluster_exec.md", "accuracy_harness.md", "aiperf.md")
_FINAL_T = frozenset({"S4_FORMAL_PASS", "S4_FORMAL_REJECTED", "Y0_BASELINE", "Y0_NOT_RUNNABLE"})
_DEFAULT_FORMAL_TIMEOUT_S = 7200.0
_DEFAULT_CACHE_FLUSH_PATHS = ("/reset_cache", "/flush_cache", "/reset_prefix_cache")
_DEFAULT_METRICS_PATH = "/metrics"
_S3_OUTS = ("handoff_manifest.json", "engine_launch.sh", "client_bench.sh", "full_accuracy.jsonl")
_CORE_F = ("case_spec.json", "loop_state.json", "e2e_ledger.jsonl")
_CORE_F += ("sizing_model_state.json", "shelved_hypotheses.json")
_CL_ROLES = frozenset({C.ROLE_PROFILER, C.ROLE_E2E, C.ROLE_WORKER})
_NO_FAIL = {"present": False, "gate_code": None, "source_stage": None}
_NO_FAIL |= {"summary": None, "receipt_path": None}
_P_EP = 'engine_launch.sh MUST write ready instance URL JSON array to "$RSI_HEALTH_ENDPOINTS_FILE".'
_P_S1 = (
    "Generate y0_bundle, lock accuracy_subset_lock.json, and produce accuracy/frozen_base.jsonl "
    "when runnable (Y0 does NOT require meeting target SLA thresholds: measure and record stock "
    "baseline as RUNNABLE even if latency misses SLA; system auto-marks sla_satisfied=false). "
    f"{_P_EP}"
)
_P_BF = "Original engine boot crashed in S1. Apply minimal semantically equivalent `boot_fix` "
_P_BF += "(`boot_fix_applied.applied=true`), or confirm `y0_status='NOT_RUNNABLE'`."
_P_SCR = "Distill large raw logs into round_context_brief.md; preserve exact errors and paths."
_P_ABBA = "Run ABBA strictly on sizing_recommendation.json concurrency_c_star; "
_P_ABBA += "if prediction holds and SLA is met, lock C* directly."
_NR_D = {"baseline_available": False, "y0_status": C.Y0_NOT_RUNNABLE, "mode": "candidate_only"}
_NR_D["instructions"] = "Evaluate candidate-only on C* with full SLA metrics; no gain_pct."
_P_ABBA_NR = json.dumps(_NR_D)
_P_SWEEP = "C* missed SLA/drifted; run narrow Sweep strictly on sizing narrow_sweep_grid."
_ENV_KS = ("worktree", "allowed_nodes", "run_id", "engine_log_dir", "client_raw_dir")
_ENV_KS += ("disable_client_warmup",)
_DISP_KS = (
    "s2_mode",
    "round_intent",
    "tool_docs",
    "kb_nav",
    "verify_cmd",
    "inline_context",
    "task_objective",
)
_SESS = {"arch": "architect_session_id", "sizing": "sizing_session_id"}
_SESS["e2e"] = "e2e_s3_s4_session_id"
_SKW = {"ic": "inline_context", "docs": "tool_docs", "kb": "kb_nav", "vcmd": "verify_cmd"}
_SKW |= {"wt": "worktree", "nodes": "allowed_nodes", "rid": "run_id", "res": "resume_id"}
_SKW |= {"elog": "engine_log_dir", "raw": "client_raw_dir", "rsm": "resume_scope_matches"}


@dataclass(slots=True)
class DaemonHooks:
    """Optional injectable callbacks for deterministic local simulation and testing."""

    backend_runner: AR.BackendRunner | None = None
    cluster_exec_fn: WS.ClusterExecFn | None = None
    formal_exec_fn: FormalExecFn | None = None
    remote_probe_fn: RemoteProbeFn | None = None
    engine_repo: Path | None = None
    heartbeat_timeout_s: float | None = None
    max_followups: int = 2


@dataclass(slots=True)
class _Ctx:
    cdir: Path
    rroot: Path
    sroot: Path
    hooks: DaemonHooks | None
    stage: str
    ls: dict[str, Any]
    wt: Path | None = None
    nodes: list[str] | None = None
    elog: Path | None = None
    raw: Path | None = None

    async def run(self, role: str, tid: str, inp=(), out=(), *, sess=None, **kw) -> C.SessionResult:
        check_stop_state(self.cdir)
        dkw = {_SKW.get(k, k): v for k, v in kw.items()}
        dkw.setdefault("s2_mode", self.ls.get("s2_mode"))
        dkw.setdefault("round_intent", self.ls.get("round_intent"))
        if role in _CL_ROLES:
            defs = {"worktree": self.wt, "allowed_nodes": self.nodes}
            defs |= {"engine_log_dir": self.elog, "client_raw_dir": self.raw}
            for k, v in defs.items():
                if v is not None:
                    dkw.setdefault(k, v)
            dkw.setdefault("run_id", f"{self.cdir.name}_{tid}")
        sk = _SESS.get(sess or "", sess)
        sessions = self.ls.setdefault("active_agent_sessions", {})
        if sk and "resume_id" not in dkw:
            dkw["resume_id"] = sessions.get(sk)
        tier = C.ROLE_TIERS[role]
        ins, outs = [str(p) for p in inp], [str(p) for p in out]
        ekw = {k: dkw[k] for k in _ENV_KS if k in dkw} | {"repo_root": self.rroot}
        bdkw = {k: dkw[k] for k in _DISP_KS if k in dkw}
        def_kb, def_docs = _default_role_kb_and_docs(self.rroot, role, self.stage)
        cur_kb = dict(bdkw.get("kb_nav") or {})
        if not cur_kb.get("topic_files") and def_kb.get("topic_files"):
            cur_kb["topic_files"] = list(def_kb["topic_files"])
        if not cur_kb.get("entry_ids") and def_kb.get("entry_ids"):
            cur_kb["entry_ids"] = list(def_kb["entry_ids"])
        if not cur_kb.get("queries") and def_kb.get("queries"):
            cur_kb["queries"] = list(def_kb["queries"])
        cur_docs = list(bdkw.get("tool_docs") or ()) or def_docs
        bdkw |= {"kb_nav": cur_kb, "tool_docs": cur_docs}
        bkw = {"task_id": tid, "role": role, "tier": tier, "stage": self.stage}
        ep = AR.build_dispatch_envelope(
            self.cdir, **bkw, input_paths=ins, output_paths=outs, **bdkw, **ekw
        )
        br = self.hooks.backend_runner if self.hooks else None
        mf = self.hooks.max_followups if self.hooks else 2
        ikw = {"resume_id": dkw.get("resume_id"), "backend_runner": br, "max_followups": mf}
        ikw |= {"output_paths": outs, "verify_cmd": dkw.get("verify_cmd")}
        ikw["resume_scope_matches"] = dkw.get("resume_scope_matches", True)
        if dkw.get("is_done_fn") is not None:
            ikw["is_done_fn"] = dkw["is_done_fn"]
        if dkw.get("allow_same_task_followup"):
            ikw["allow_same_task_followup"] = True
        raw_nodes = () if role in C.NO_CLUSTER_ROLES else (dkw.get("allowed_nodes") or ())
        eff_nodes = list(dict.fromkeys(s for n in raw_nodes if n and (s := str(n).strip())))
        eff_rid = str(dkw.get("run_id") or f"{self.cdir.name}_{tid}")
        no_res = role in (C.ROLE_WORKER, C.ROLE_E2E) and not ikw["resume_scope_matches"]
        eff_res = None if no_res else (dkw.get("resume_id") or None)
        cur_r, cur_a = self.ls.get("current_round"), self.ls.get("current_attempt")
        rnd_id = int(cur_r) if cur_r is not None else 0
        att_id = int(cur_a) if cur_a is not None else 1
        started_at, t0 = _now(), time.monotonic()
        running_row: dict[str, Any] = {
            "session_id": str(eff_res or ""),
            "role": role,
            "tier": tier,
            "task_id": tid,
            "stage": self.stage,
            "round_id": rnd_id,
            "attempt_id": att_id,
            "status": "RUNNING",
            "started_at": started_at,
            "ended_at": None,
            "duration_s": 0.0,
            "tool_calls_count": 0,
            "context_tokens": 0,
            "nodes": list(eff_nodes),
            "resumed": bool(eff_res),
        }
        _upsert_agent_session(self.cdir, tid, running_row)
        _set_node_leases(self.cdir, eff_nodes, task_id=tid, run_tag=eff_rid)
        build_board_state(self.cdir)
        ckw = {"case_dir": self.cdir, "role": role, "tier": tier, "task_id": tid}
        res: C.SessionResult | None = None
        try:
            res = await AR.invoke_agent(**ckw, envelope_path=ep, **ikw, **ekw)
            if sk:
                sessions[sk] = res.session_id
            return res
        finally:
            _set_node_leases(self.cdir, eff_nodes, task_id=tid)
            ended_at = _now()
            dur_s = (
                round(float(res.duration_s), 4)
                if res is not None
                else round(max(0.0, time.monotonic() - t0), 4)
            )
            final_row = running_row | {
                "status": res.status if res is not None else "FAILED",
                "ended_at": ended_at,
                "updated_at": ended_at,
                "duration_s": dur_s,
                "session_id": res.session_id if res is not None else str(eff_res or ""),
                "tool_calls_count": int(res.tool_calls_count) if res is not None else 0,
                "context_tokens": _read_trace_context_tokens(self.cdir, tid),
            }
            _upsert_agent_session(self.cdir, tid, final_row, match_started_at=started_at)
            build_board_state(self.cdir)

    def save(self, extra: list[str] | None = None, s3_rec: Any = None) -> None:
        _save_seal(self.cdir, self.ls, self.sroot, extra=extra, s3_rec=s3_rec)

    def ledger(self, rid, et, rnd, att, sha, pdc, rdir, verd, **kw) -> str:
        inst = str(self.ls["case_instance_id"])
        return _write_ledger(
            self.cdir, self.sroot, inst, rid, et, rnd, att, sha, pdc, rdir, verd, **kw
        )

    async def auditor(self, rdir: Path, sha: str, tid: str, inp, note: str):
        ar_p = rdir / "audit_receipt.json"
        if ar_p.exists() or ar_p.is_symlink():
            if not ar_p.is_symlink():
                existing = _rjson(ar_p)
                ex_ver = (
                    str(existing.get("verdict") or "").strip().upper()
                    if isinstance(existing, dict)
                    else ""
                )
                if isinstance(existing, dict) and ex_ver in {"PASS", "REJECT"} and bool(sha):
                    bind_res = V.verify_audit_and_commit_binding(
                        rdir, expected_commit=sha, require_receipt=True
                    )
                    non_verdict_violations = [
                        item
                        for item in bind_res.violations
                        if not item.startswith("auditor verdict ")
                    ]
                    binding_valid = (
                        bind_res.passed if ex_ver == "PASS" else not non_verdict_violations
                    )
                    if binding_valid:
                        return ar_p, existing
            os.replace(ar_p, rdir / "audit_receipt.prev.json")
        inst = str(self.ls["case_instance_id"])
        tkw = {"action": "issue", "run_dir": str(rdir), "commit_c": sha}
        tok = SS.issue_or_consume_audit_token(self.sroot, inst, **tkw)
        vcmd = f"python3 -m rsi audit-sign --case {self.cdir.name} --run-dir {rdir}"
        vcmd += f" --verdict <PASS|REJECT> --notes <md> --audit-token {tok}"
        ic = f"{note} One-time audit token: {tok}"
        await self.run(C.ROLE_AUDITOR, tid, inp, [ar_p], ic=ic, vcmd=vcmd)
        return ar_p, d if isinstance(d := _rjson(ar_p), dict) else None

    async def fail(
        self,
        rnd,
        att,
        gate,
        ldir,
        msg,
        cat=None,
        tids=None,
        extra_evidence_paths: Sequence[Path] | None = None,
    ) -> Path:
        is_s3 = self.stage == C.S3_INTEGRATE
        st: Literal["S3_INTEGRATE", "S4_FORMAL"] = C.S3_INTEGRATE if is_s3 else C.S4_FORMAL
        fkw = {"failed_stage": st, "gate_code": gate, "raw_log_dir": ldir, "error_summary": msg}
        fkw |= {"suspected_task_ids": tids, "failure_category": cat}
        fkw |= {"extra_evidence_paths": extra_evidence_paths}
        fkw |= {"repo_root": self.rroot, "seal_root": self.sroot, "hooks": self.hooks}
        return await route_failure_to_debug_fix(self.cdir, rnd, att, **fkw)

    async def formal(self, spec, bdir: Path, rdir: Path, rid: str, rnd: int, att: int):
        fkw = {"bundle_dir": bdir, "run_dir": rdir, "run_id": rid, "run_tag": rid}
        fkw |= {"round_id": rnd, "attempt_id": att, "seal_root": self.sroot}
        fkw |= {"repo_root": self.rroot, "hooks": self.hooks}
        return await _execute_six_step_formal_run(self.cdir, spec, self.ls, **fkw)


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _rjson(path: Path, default: Any = None) -> Any:
    try:
        return json.loads(path.read_text("utf-8")) if path.exists() else default
    except (OSError, json.JSONDecodeError):
        return default


def _tail(text: str, n: int = C.INLINE_CONTEXT_MAX_BYTES) -> str:
    b = text.encode("utf-8")
    return text if len(b) <= n else b[-n:].decode("utf-8", errors="ignore")


def _nodes(spec: dict[str, Any], recon: dict[str, Any] | None = None) -> list[str]:
    if isinstance(recon, dict) and (rn := WS.extract_node_ids(recon)):
        return rn
    return WS.extract_node_ids(spec, "target", "cluster", "hardware")


def _pdc(spec: dict[str, Any]) -> int:
    for k in ("target", "cluster", "hardware"):
        if isinstance(s := spec.get(k), dict):
            if isinstance(p := s.get("physical_device_count"), int) and p > 0:
                return p
            nc, dpn = s.get("node_count"), s.get("devices_per_node")
            if isinstance(nc, int) and isinstance(dpn, int) and nc > 0 and dpn > 0:
                return nc * dpn
    return 1


def _load_ls(cdir: Path) -> dict[str, Any]:
    if not isinstance(d := _rjson(cdir / "loop_state.json"), dict):
        raise FileNotFoundError(f"loop_state.json not found or invalid in {cdir}")
    return d


def _save_seal(cdir: Path, ls: dict[str, Any], sroot: Path | None, *, extra=None, s3_rec=None):
    ls["updated_at"] = _now()
    _wjson(cdir / "loop_state.json", ls)
    board = build_board_state(cdir)
    if s3_rec is not None:
        board["s3_sizing_reconciliation"] = s3_rec
        _wjson(cdir / "board_state.json", board)
    if inst := str(ls.get("case_instance_id") or ""):
        SS.seal_case(cdir, sroot or paths.DEFAULT_SEAL_ROOT, inst, extra_rel_paths=extra)


def _ptr(sha: str, bp: str, op: dict[str, Any], tps: float, ts: str, **kw) -> dict[str, Any]:
    d = {"commit": sha, "bundle_path": bp, "operating_point": op, "tok_s_per_unit": tps}
    return d | {"updated_at": ts} | kw


def _write_ledger(cdir, sroot, inst, rid, et, rnd, att, sha, pdc, rdir, verd, **kw) -> str:
    d: dict[str, Any] = {"schema_version": "rsi.e2e_ledger_entry.v1", "run_id": rid}
    d |= {"case_id": cdir.name, "entry_type": et, "round": rnd, "attempt": att, "commit_sha": sha}
    d |= {"base_trunk_sha": kw.pop("base_trunk_sha", None)}
    d |= {"is_new_champion": kw.pop("is_new_champion", False)}
    d |= {"tok_s_per_unit": kw.pop("tps", 0.0), "physical_device_count": pdc}
    d |= {"sla_satisfied": kw.pop("sla_satisfied", False)}
    d |= {"formal_metrics": kw.pop("metrics", {}), "accuracy_score": kw.pop("acc", 0.0)}
    d |= {"audit_verdict": verd, "audit_receipt_sha256": kw.pop("audit_sha", None)}
    return _aledger(cdir, sroot, inst, d | {"run_dir": rdir, "recorded_at": _now()} | kw)


def _in_flight(kind, rid, rtag, rnd, att, rrel, bpath, sha, **kw) -> dict[str, Any]:
    d = {"kind": kind, "run_id": rid, "run_tag": rtag, "round": rnd, "attempt": att}
    return d | {"run_dir": rrel, "bundle_dir": bpath, "commit_c": sha} | kw


def _ok(res: C.SessionResult, *req: Path, jdict: bool = False, label: str = "") -> bool:
    ok = res.status == "COMPLETED" and res.exit_code == 0
    for p in req if ok else ():
        miss = not p.is_file() or p.stat().st_size == 0
        if miss or (jdict and (not isinstance(d := _rjson(p), dict) or not d)):
            ok = False
    if label and not ok:
        st = f"(status={res.status}, exit_code={res.exit_code}, error={res.error})"
        raise RuntimeError(f"{label} failed {st}")
    return ok


async def _clean_nodes(cdir, spec, ls, nodes, rtag, elog, rroot, hooks) -> None:
    q_set = set(ls.get("quarantined_nodes") or [])
    ckw = {"case_id": cdir.name, "run_tag": rtag, "engine_log_dir": elog}
    ckw |= {"quarantined_nodes": q_set, "cluster_exec_fn": hooks.cluster_exec_fn if hooks else None}
    ckw |= {"spec": spec, "case_dir": cdir, "repo_root": rroot}
    if (await WS.verify_node_clean_or_quarantine(nodes, **ckw)).newly_quarantined:
        ls["quarantined_nodes"] = sorted(q_set)


async def _reprobe_quarantined_nodes(
    cdir: Path,
    spec: dict[str, Any],
    ls: dict[str, Any],
    rroot: Path,
    hooks: DaemonHooks | None,
    log_dir: Path,
    sroot: Path | None = None,
) -> set[str]:
    """Re-probe quarantined nodes via the shared cleanup/probe evaluator; release verified clean ones."""
    q_set = {str(n).strip() for n in (ls.get("quarantined_nodes") or []) if str(n).strip()}
    if not q_set:
        return q_set
    has_exec = bool(hooks and hooks.cluster_exec_fn)
    if not has_exec:
        _, _, _, _, has_p = WS._resolve_cluster_exec_options(
            spec=spec, case_dir=cdir, engine_log_dir=log_dir
        )
        if not has_p:
            return q_set
    probe_q: set[str] = set()
    rcpt = await WS.verify_node_clean_or_quarantine(
        sorted(q_set),
        case_id=cdir.name,
        run_tag=f"{cdir.name}_reprobe",
        engine_log_dir=log_dir,
        quarantined_nodes=probe_q,
        cluster_exec_fn=hooks.cluster_exec_fn if hooks else None,
        spec=spec,
        case_dir=cdir,
        repo_root=rroot,
        action="probe_only",
    )
    recovered = set(rcpt.clean_nodes) - set(rcpt.newly_quarantined)
    if recovered:
        q_set -= recovered
        ls["quarantined_nodes"] = sorted(q_set)
        _save_seal(cdir, ls, sroot)
    return q_set


def _resolve_kb_domain_files(rroot: Path, doms: Sequence[str]) -> list[str]:
    return KB.resolve_domain_files(rroot / "kb/data", doms)


def _sizing_kb_nav(rroot: Path, phase: Literal["s1", "s2", "s3"]) -> dict[str, Any]:
    topics = ("sizing.workload_and_calibration", "sizing.capacity_and_pd_planning")
    methods = {
        "s1": (
            "sizing.workload_and_calibration.trace_replay_and_arrival_modeling",
            "sizing.workload_and_calibration.controlled_pd_stress_calibration",
            "sizing.capacity_and_pd_planning.five_ceilings_and_kv_capacity",
        ),
        "s2": (
            "sizing.workload_and_calibration.backsub_error_gate",
            "sizing.capacity_and_pd_planning.five_ceilings_and_kv_capacity",
            "sizing.capacity_and_pd_planning.pd_and_multistage_ratio_allocation",
        ),
        "s3": (
            "sizing.capacity_and_pd_planning.pd_and_multistage_ratio_allocation",
            "sizing.capacity_and_pd_planning.config_search_and_reconciliation",
            "sizing.workload_and_calibration.backsub_error_gate",
        ),
    }[phase]
    return {
        "topic_files": _resolve_kb_domain_files(rroot, ("sizing", *topics)),
        "entry_ids": [*topics, *methods],
        "queries": [f"python3 -m rsi kb show {m}" for m in (*topics, *methods)],
    }


_ROLE_DEFAULT_DOMAINS: dict[str, tuple[str, ...]] = {
    C.ROLE_AUDITOR: ("audit",),
    C.ROLE_PROFILER: ("tools", "e2e.profiling_and_anatomy", "comm.interconnect_runtime"),
    C.ROLE_E2E: (
        "e2e",
        "kvcache.reuse_and_events",
        "serving.architecture",
        "serving.routing",
        "tools.health_and_comm_probes",
    ),
}

_ROLE_DEFAULT_DOCS: dict[str, tuple[str, ...]] = {
    C.ROLE_AUDITOR: ("aiperf.md", "accuracy_harness.md"),
    C.ROLE_PROFILER: ("cluster_exec.md", "trace_replay.md"),
    C.ROLE_E2E: _E2E_DOCS,
    C.ROLE_WORKER: _E2E_DOCS,
}


def _default_role_kb_and_docs(
    rroot: Path, role: str, stage: str
) -> tuple[dict[str, Any], list[str]]:
    docs = [
        str(p)
        for n in _ROLE_DEFAULT_DOCS.get(role, ())
        if (p := rroot / "docs" / "tools" / n).is_file()
    ]
    if role == C.ROLE_IO_SCRIBE:
        return {}, []
    if role == C.ROLE_SIZING:
        ph: Literal["s1", "s2", "s3"] = (
            "s1" if stage == C.S1_PREPARE else ("s3" if stage == C.S3_INTEGRATE else "s2")
        )
        return _sizing_kb_nav(rroot, ph), docs
    if role in (C.ROLE_ARCHITECT, C.ROLE_WORKER):
        base_f = [
            str(p)
            for rel in ("kb/data/principles.json", "kb/data/index.json")
            if (p := rroot / rel).is_file()
        ]
        q = ["python3 -m rsi kb find <keyword>"] if base_f else []
        return ({"topic_files": base_f, "queries": q} if base_f else {}), docs
    doms = _ROLE_DEFAULT_DOMAINS.get(role, ())
    tfiles = _resolve_kb_domain_files(rroot, doms) if doms else []
    q = [f"python3 -m rsi kb find --domain {doms[0].split('.', 1)[0]}"] if tfiles and doms else []
    return ({"topic_files": tfiles, "queries": q} if tfiles else {}), docs


def _dedup_paths(items: Sequence[Path]) -> list[Path]:
    out: list[Path] = []
    seen: set[Path] = set()
    for p in items:
        rp = p.resolve(strict=False)
        if rp not in seen:
            seen.add(rp)
            out.append(p)
    return out


def _attempt_sort_key(path: Path) -> tuple[int, str]:
    suffix = path.name.split("_", 1)[1] if "_" in path.name else ""
    return (int(suffix) if suffix.isdigit() else -1, path.name)


def _prev_attempt_dirs(cdir: Path, round_id: int, attempt_id: int) -> list[Path]:
    cands: list[Path] = []
    if (
        attempt_id > 1
        and (pa := cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id - 1}").is_dir()
    ):
        cands.append(pa)
    pr = cdir / "rounds" / f"r{round_id - 1}"
    if round_id > 1 and pr.is_dir():
        atts = sorted((p for p in pr.glob("attempt_*") if p.is_dir()), key=_attempt_sort_key)
        if atts:
            cands.append(atts[-1])
    return cands


def _prev_sizing_inputs(cdir: Path, round_id: int, attempt_id: int) -> list[Path]:
    found: list[Path] = []
    for pd in _prev_attempt_dirs(cdir, round_id, attempt_id):
        for rel in ("sizing_recommendation.json", "s3_bundle/abba_verdict.json"):
            if (p := pd / rel).is_file():
                found.append(p)
    return found


def check_stop_state(case_dir: Path) -> None:
    """Raise `GateError(G03_CASE_STOPPED_BY_USER)` iff `stop_state.json` has `stopped=True`."""
    sp = Path(case_dir) / "stop_state.json"
    if isinstance(d := _rjson(sp), dict) and d.get("stopped") is True:
        reason = str(d.get("reason") or "stopped by user")
        msg = f"Case {Path(case_dir).name} is stopped by user: {reason}"
        raise C.GateError(_G03, msg, data={"stop_state_path": str(sp), "reason": reason})


def should_invoke_io_scribe(
    inline_text: str,
    raw_log_dirs: Sequence[Path] = (),
    *,
    threshold_bytes: int = C.INLINE_CONTEXT_MAX_BYTES,
) -> bool:
    """Return True iff raw context/log volume exceeds the 16KB inline threshold."""
    total = len(inline_text.encode("utf-8"))
    for d in raw_log_dirs:
        if (p := Path(d)).is_dir():
            for it in p.rglob("*"):
                if it.is_file() and not it.is_symlink():
                    with contextlib.suppress(OSError):
                        total += it.stat().st_size
    return total > threshold_bytes


@dataclass(slots=True)
class _RoundContext:
    raw_ctx: str
    raw_dirs: list[Path]
    ce_paths: list[Path]
    failure_receipt_paths: list[Path]
    feedback_paths: list[Path]
    ce_summary: str
    ledger_tail: str


def _collect_round_context(cdir: Path, rid: int, aid: int, ls: dict[str, Any]) -> _RoundContext:
    hdr = f"Stage={ls.get('stage')} Round={rid} Attempt={aid}"
    hdr += f" S2Mode={ls.get('s2_mode')} Y0Status={ls.get('y0_status')}"
    bc = json.dumps(ls.get("best_champion"), ensure_ascii=False)
    wt = json.dumps(ls.get("working_trunk"), ensure_ascii=False)
    parts: list[str] = [hdr, f"best_champion={bc}", f"working_trunk={wt}"]
    raw_dirs: list[Path] = []
    ce_paths: list[Path] = []
    fr_paths: list[Path] = []
    fb_paths: list[Path] = []
    ce_lines: list[str] = []
    ledger_tail = ""
    lp = cdir / "e2e_ledger.jsonl"
    if lp.exists() and (lns := [x for x in lp.read_text("utf-8").splitlines() if x.strip()]):
        ledger_tail = "Recent e2e_ledger entries:\n" + "\n".join(lns[-5:])
        parts.append(ledger_tail)
    for pd in _prev_attempt_dirs(cdir, rid, aid):
        if (fr := pd / "failure_receipt.json").is_file():
            fr_paths.append(fr)
            parts.append(f"Previous failure_receipt ({fr}):\n{fr.read_text('utf-8')}")
        if (fb := pd / "s2_wave_feedback.json").is_file():
            fb_paths.append(fb)
            parts.append(f"Previous S2 wave feedback ({fb}):\n{fb.read_text('utf-8')}")
        for sub in ("s4_run/engine_logs", "s3_bundle/engine_logs"):
            if (sd := pd / sub).exists():
                raw_dirs.append(sd)
        if (mr := pd / "module_runs").exists():
            for td in sorted(p for p in mr.iterdir() if p.is_dir()):
                wp = td / "worker_result.json"
                wr = _rjson(wp)
                ce = wr.get("counter_evidence") if isinstance(wr, dict) else None
                rs = str(wr.get("role") or C.ROLE_WORKER) if isinstance(wr, dict) else ""
                has = isinstance(ce, dict) and bool(ce.get("has_regression_or_anomaly"))
                ok_ce = has or (isinstance(ce, dict) and bool(ce.get("observations")))
                if rs in C.COUNTER_EVIDENCE_ROLES and ok_ce:
                    ce_paths.append(wp)
                    line = f"counter_evidence ({wp}): {json.dumps(ce, ensure_ascii=False)}"
                    ce_lines.append(line)
                    parts.append(line)
                if (el := td / "engine_logs").exists():
                    raw_dirs.append(el)
    if not fb_paths and isinstance(lfb := ls.get("last_s2_feedback"), dict) and lfb:
        parts.append(f"Previous S2 wave feedback: {json.dumps(lfb, ensure_ascii=False)}")
    ce_summary = "\n".join(ce_lines)
    return _RoundContext(
        "\n\n".join(parts), raw_dirs, ce_paths, fr_paths, fb_paths, ce_summary, ledger_tail
    )


def _ledger_has_final(cdir: Path, run_id: str) -> bool:
    if not (lp := cdir / "e2e_ledger.jsonl").is_file():
        return False
    with contextlib.suppress(OSError, json.JSONDecodeError):
        for ln in lp.read_text("utf-8").splitlines():
            r = json.loads(ln) if ln.strip() else None
            if (
                isinstance(r, dict)
                and r.get("run_id") == run_id
                and r.get("entry_type") in _FINAL_T
            ):
                return True
    return False


def _ledger_has_y0(cdir: Path) -> bool:
    if not (lp := cdir / "e2e_ledger.jsonl").is_file():
        return False
    with contextlib.suppress(OSError, json.JSONDecodeError):
        for ln in lp.read_text("utf-8").splitlines():
            r = json.loads(ln) if ln.strip() else None
            if isinstance(r, dict) and r.get("entry_type") in {"Y0_BASELINE", "Y0_NOT_RUNNABLE"}:
                return True
    return False


def _is_git(p: Path) -> bool:
    return p.is_dir() and (
        (p / ".git").exists() or _git(p, "rev-parse", "--git-dir").returncode == 0
    )


def _has_sha(repo: Path, sha: str) -> bool:
    s = str(sha or "").strip()
    return (
        bool(_SHA_RE.fullmatch(s))
        and _git(repo, "cat-file", "-e", f"{s}^{{commit}}").returncode == 0
    )


def _resolve_engine_repo(spec: dict[str, Any], cdir: Path, hooks=None) -> Path | None:
    if hooks and hooks.engine_repo is not None:
        return Path(hooks.engine_repo).expanduser().resolve()
    eng = spec.get("engine") if isinstance(spec.get("engine"), dict) else {}
    tgt = spec.get("target") if isinstance(spec.get("target"), dict) else {}
    raws = (eng.get("src_dir"), eng.get("engine_src_dir"), tgt.get("engine_repo_url"))
    for raw in (*raws, tgt.get("engine_src_dir"), cdir / "engine_src"):
        if isinstance(raw, Path):
            p = raw.expanduser()
        elif isinstance(raw, str) and (t := raw.strip()):
            if t.startswith("file://"):
                t = urllib.parse.unquote(urllib.parse.urlparse(t).path)
            elif "://" in t or (":" in t and "@" in t.split(":", 1)[0]):
                continue
            p = Path(t).expanduser()
        else:
            continue
        if not p.is_absolute() and _is_git(rel := (cdir / p).resolve()):
            return rel
        if _is_git(res := p.resolve()):
            return res
    return None


def _ensure_commit_in_engine_repo(
    engine_repo: Path,
    commit_sha: str,
    direct_sources: Sequence[Path | str | None] = (),
) -> bool:
    """Ensure `commit_sha` exists in `engine_repo`; fetch only from explicit `direct_sources`."""
    eng, sha = Path(engine_repo).resolve(), str(commit_sha or "").strip()
    if not _SHA_RE.fullmatch(sha):
        return False
    if _has_sha(eng, sha):
        return True
    refs = ("+HEAD:refs/rsi-sync/head", "+refs/heads/*:refs/rsi-sync/heads/*")
    for raw in direct_sources:
        if not raw:
            continue
        src = Path(raw).expanduser().resolve()
        if src == eng or not _is_git(src) or not _has_sha(src, sha):
            continue
        _git(eng, "fetch", str(src), sha)
        if not _has_sha(eng, sha):
            _git(eng, "fetch", str(src), *refs)
        if _has_sha(eng, sha):
            _git(eng, "update-ref", f"refs/rsi-commits/{sha}", sha)
            return True
    return False


def _ffloat(v: Any) -> float | None:
    if isinstance(v, bool) or v is None:
        return None
    try:
        f = float(v.strip() if isinstance(v, str) else v)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _pos_int(v: Any, *, rnd: bool = False) -> int | None:
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, int):
        return v if v > 0 else None
    if isinstance(v, float) and math.isfinite(v) and v > 0:
        if rnd:
            return n if (n := round(v)) > 0 else None
        return int(v) if v.is_integer() else None
    if not rnd and isinstance(v, str) and (t := v.strip().lstrip("Cc")).isdigit():
        return n if (n := int(t)) > 0 else None
    return None


def _base_commit(wm: dict[str, Any], ls: dict[str, Any], spec: dict[str, Any]) -> str | None:
    base_trunk = wm.get("base_trunk") if isinstance(wm, dict) else None
    if isinstance(base_trunk, dict):
        commit_val = str(base_trunk.get("commit") or "").strip()
        commit_sha_val = str(base_trunk.get("commit_sha") or "").strip()
        if commit_val and commit_sha_val and commit_val.lower() != commit_sha_val.lower():
            raise C.GateError(_G15, "Conflicting commit and commit_sha in wave_manifest.base_trunk")
        for raw in (commit_val, commit_sha_val, str(base_trunk.get("base_commit") or "").strip()):
            if _SHA_RE.fullmatch(raw):
                return raw
    fallback_sections = (
        ls.get("working_trunk"),
        ls.get("best_champion"),
        spec.get("target"),
        spec.get("engine"),
    )
    for sec in fallback_sections:
        if isinstance(sec, dict):
            for key in ("commit", "commit_sha", "base_commit"):
                if _SHA_RE.fullmatch(candidate := str(sec.get(key) or "").strip()):
                    return candidate
    return None


def _opt_point(rec: dict[str, Any]) -> tuple[int | None, float, bool, dict[int, float]]:
    curve: dict[int, float] = {}
    pts = rec.get("points") or rec.get("curve") or rec.get("probed_points")
    if isinstance(pts, dict):
        items: Any = pts.items()
    elif isinstance(pts, list):
        items = [(it.get("concurrency"), it) for it in pts if isinstance(it, dict)]
    else:
        items = rec.items()
    for k, v in items:
        if (ck := _pos_int(k)) is None:
            continue
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            curve[ck] = float(v)
        elif isinstance(v, dict) and "tok_s_per_unit" in v:
            ok_s = v.get("sla_met", True) is not False and v.get("sla_satisfied", True) is not False
            if ok_s:
                curve[ck] = float(v["tok_s_per_unit"])
    if curve:
        bc = max(curve, key=curve.__getitem__)
        return bc, curve[bc], True, curve
    op = rec.get("operating_point") if isinstance(rec.get("operating_point"), dict) else {}
    rc = rec.get("optimal_concurrency") or rec.get("concurrency")
    oc = _pos_int(rc or op.get("candidate_concurrency") or op.get("concurrency"))
    sc = float(rec.get("tok_s_per_unit", 0.0) or 0.0)
    if oc is not None:
        curve[oc] = sc
    return oc, sc, rec.get("sla_satisfied", rec.get("sla_met", True)) is not False, curve


def reconcile_champion_comparison(
    baseline: dict[str, Any],
    candidate: dict[str, Any],
    *,
    claimed_baseline_concurrency: int | None = None,
    claimed_baseline_tok_s_per_unit: float | None = None,
) -> dict[str, Any]:
    """Compare baseline and candidate strictly at EACH version's own SLA-compliant optimal point."""
    bc, bopt, bsla, bcurve = _opt_point(baseline)
    cc, copt, csla, _ = _opt_point(candidate)
    cl_c = claimed_baseline_concurrency
    if cl_c is None:
        rc = candidate.get("claimed_baseline_concurrency")
        rc = rc or candidate.get("compared_baseline_concurrency")
        cl_c = _pos_int(rc or candidate.get("baseline_compared_concurrency"))
    cl_s = claimed_baseline_tok_s_per_unit
    if cl_s is None:
        rs = candidate.get("claimed_baseline_tok_s_per_unit")
        rs = candidate.get("baseline_compared_tok_s_per_unit") if rs is None else rs
        cl_s = float(rs) if rs is not None else None
    diff_c = cl_c is not None and bc is not None and cl_c != bc
    if diff_c and ((sub := bcurve.get(cl_c)) is None or sub < bopt):
        msg = f"Mismatched concurrency comparison blocked: baseline optimal is C{bc}={bopt}"
        msg += f", refusing C{cl_c}={sub}"
        d = {"baseline_optimal_concurrency": bc, "baseline_optimal_tok_s_per_unit": bopt}
        raise C.GateError(_G15, msg, data=d | {"claimed_baseline_concurrency": cl_c})
    if cl_s is not None and cl_s < bopt - 1e-9:
        msg = f"Understated baseline comparison blocked: claimed {cl_s} < true optimal {bopt}"
        d = {"claimed_baseline_tok_s_per_unit": cl_s, "true_optimal": bopt}
        raise C.GateError(_G15, msg, data=d)
    delta, dpct = copt - bopt, round(((copt - bopt) / bopt * 100.0) if bopt > 0 else 0.0, 4)
    res: dict[str, Any] = {"baseline_optimal_concurrency": bc, "baseline_tok_s_per_unit": bopt}
    res |= {"candidate_optimal_concurrency": cc, "candidate_tok_s_per_unit": copt}
    res |= {"delta_tok_s_per_unit": delta, "delta_pct": dpct}
    res |= {"candidate_beats_baseline": bool(csla and (not bsla or copt > bopt))}
    return res | {"comparison_mode": "each_at_own_optimal_point"}


def _op_cfg(p1: dict[str, Any] | None, p2: dict[str, Any] | None = None) -> dict[str, Any]:
    srcs = []
    for p in (p1, p2):
        if isinstance(p, dict):
            srcs.append(p)
            if isinstance(op := p.get("operating_point"), dict):
                srcs.append(op)
    out: dict[str, Any] = {}
    for k in ("pool_config", "split_config", "topology"):
        if (val := next((s[k] for s in srcs if s.get(k) is not None), None)) is not None:
            out[k] = dict(val) if isinstance(val, dict) else val
    return out


def _pt_sla(pt: dict[str, Any], stub: dict[str, Any], has_sla: bool) -> bool:
    if pt.get("sla_satisfied") is False or pt.get("sla_met") is False:
        return False
    m = pt.get("measured_metrics")
    m = m if (isinstance(m, dict) and m) else pt.get("metrics")
    if isinstance(m, dict) and m:
        return bool(V.evaluate_sla_tiers(m, stub))
    return False if has_sla else (pt.get("sla_satisfied") is True or pt.get("sla_met") is True)


def _extract_pt_metrics(pt: dict[str, Any]) -> dict[str, float]:
    out: dict[str, float] = {}
    for mk in ("metrics", "measured_metrics"):
        if isinstance(raw := pt.get(mk), dict):
            for k, val in raw.items():
                if (f := _ffloat(val)) is not None:
                    out[str(k)] = f
    if not out:
        skip = {
            "concurrency",
            "candidate_concurrency",
            "measured_concurrency",
            "observed_concurrency",
            "selected_concurrency",
            "recommended_concurrency",
            "tok_s_per_unit",
            "measured_tok_s_per_unit",
            "candidate_tok_s_per_unit",
            "baseline_tok_s_per_unit",
            "selected_tok_s_per_unit",
            "predicted_tok_s_per_unit",
            "sizing_error_pct",
            "signed_error_pct",
            "gain_pct",
            "relative_gain_pct",
            "sigma",
            "accuracy_score",
        }
        for k, val in pt.items():
            if k not in skip and (f := _ffloat(val)) is not None:
                out[str(k)] = f
    return out


def _extract_abba_measured_c(ad: dict[str, Any]) -> tuple[int | None, bool]:
    """Extract measured ABBA concurrency without ever substituting recommended C*."""
    vals: list[int | None] = []
    for k in (
        "measured_concurrency",
        "observed_concurrency",
        "concurrency",
        "candidate_concurrency",
    ):
        if ad.get(k) is not None:
            vals.append(_pos_int(ad[k]))
    if vals:
        valid = [v for v in vals if v is not None]
        consistent = len(valid) == len(vals) and len(set(valid)) == 1
        return (valid[0] if consistent else None), consistent
    if isinstance(op := ad.get("operating_point"), dict):
        for k in ("concurrency", "candidate_concurrency"):
            if op.get(k) is not None:
                pc = _pos_int(op[k])
                return pc, pc is not None
    for pk in ("probed_points", "points"):
        raw = ad.get(pk)
        if not isinstance(raw, list):
            continue
        abba_pts = [
            p
            for p in raw
            if isinstance(p, dict)
            and str(p.get("point_role") or "").strip().lower() in {"abba", "c_star"}
        ]
        if len(abba_pts) == 1:
            pt = abba_pts[0]
            rc = pt.get("concurrency")
            pc = _pos_int(pt.get("candidate_concurrency") if rc is None else rc)
            if pc is not None:
                return pc, True
    return None, False


def _match_sweep_grid(
    pc: int, pcfg: dict[str, Any], grid: list[Any] | None
) -> tuple[bool, dict[str, Any] | None]:
    if not grid:
        return True, None
    if pc <= 0:
        return False, None
    ckeys = ("concurrency", "candidate_concurrency", "concurrency_c_star")
    for ent in grid:
        if isinstance(ent, dict):
            ec = next((ent[k] for k in ckeys if ent.get(k) is not None), None)
            c_ok = True
            for k in ("pool_config", "split_config"):
                if isinstance(ev := ent.get(k), dict) and ev and pcfg.get(k) != ev:
                    c_ok = False
            if _pos_int(ec) == pc and c_ok:
                return True, ent
        elif _pos_int(ent) == pc:
            return True, None
    return False, None


def _point_dedup_key(concurrency: int, cfg: dict[str, Any]) -> tuple[int, str]:
    pcfg = cfg.get("pool_config")
    return (concurrency, json.dumps(pcfg if isinstance(pcfg, dict) else {}, sort_keys=True))


def _signed_error_info(pred: float, obs: float | None) -> tuple[float | None, str]:
    if pred <= 0 or obs is None or obs <= 0:
        return None, "unknown"
    signed = round((obs - pred) / pred * 100.0, 4)
    if signed < 0:
        return signed, "overestimated"
    if signed > 0:
        return signed, "underestimated"
    return 0.0, "exact"


def _pool_matches(pt_pool: Any, rec_pool: dict[str, Any] | None) -> bool:
    if not rec_pool:
        return True
    return isinstance(pt_pool, dict) and pt_pool == rec_pool


def _record_sizing_calibration_feedback(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    rec: dict[str, Any],
) -> dict[str, Any] | None:
    """Append same-operating-point `(C*, pool_config)` calibration residual to `sizing_model_state.json`."""
    ssp = case_dir / "sizing_model_state.json"
    def_s = {"schema_version": "rsi.sizing_model_state.v1", "case_id": case_dir.name}
    sst = d if isinstance(d := _rjson(ssp), dict) else def_s
    c_star = _pos_int(rec.get("recommended_concurrency")) or 0
    pred = v if (v := _ffloat(rec.get("predicted_tok_s_per_unit"))) and v > 0 else 0.0
    rop = rec.get("recommended_operating_point")
    raw_rp = (
        rec.get("recommended_pool_config")
        if isinstance(rec.get("recommended_pool_config"), dict)
        and rec.get("recommended_pool_config")
        else (rop.get("pool_config") if isinstance(rop, dict) else None)
    )
    if not (isinstance(raw_rp, dict) and raw_rp):
        sr_p = (
            case_dir
            / "rounds"
            / f"r{round_id}"
            / f"attempt_{attempt_id}"
            / "sizing_recommendation.json"
        )
        if isinstance(sr_d := _rjson(sr_p), dict) and isinstance(
            sr_rop := sr_d.get("recommended_operating_point"), dict
        ):
            raw_rp = sr_rop.get("pool_config")
    rec_pool: dict[str, Any] | None = dict(raw_rp) if isinstance(raw_rp, dict) and raw_rp else None
    obs = _ffloat(rec.get("observed_at_c_star_tok_s_per_unit"))
    if obs is None and c_star > 0:
        for pt in rec.get("probed_points") or ():
            if (
                isinstance(pt, dict)
                and _pos_int(pt.get("concurrency")) == c_star
                and _pool_matches(pt.get("pool_config"), rec_pool)
                and (pv := _ffloat(pt.get("tok_s_per_unit")))
                and pv > 0
            ):
                obs = pv
                break
    if obs is None or obs <= 0:
        return None
    signed_err, err_dir = _signed_error_info(pred, obs)
    ts = _now()
    row: dict[str, Any] = {
        "round": round_id,
        "attempt": attempt_id,
        "recorded_at": ts,
        "c_star": c_star,
        "recommended_concurrency": c_star,
        "selected_concurrency": rec.get("selected_concurrency"),
        "predicted_tok_s_per_unit": pred,
        "observed_at_c_star_tok_s_per_unit": obs,
        "selected_tok_s_per_unit": rec.get("selected_tok_s_per_unit"),
        "signed_error_pct": signed_err,
        "error_direction": err_dir,
        "sizing_error_pct": rec.get("sizing_error_pct"),
        "selection_method": rec.get("selection_method"),
    }
    if rec_pool:
        row["pool_config"] = rec_pool
    if isinstance(rl := sst.setdefault("calibration_residuals", []), list):
        rl.append(row)
    _wjson(ssp, sst | {"updated_at": ts})
    return row


def reconcile_sizing_in_s3(
    sizing_pred: dict[str, Any],
    abba_result: dict[str, Any],
    probed_points: list[dict[str, Any]] | None = None,
    *,
    sla_tiers: list[dict[str, Any]] | dict[str, Any] | None = None,
    tolerance_pct: float = 10.0,
    y0_status: str | None = None,
) -> dict[str, Any]:
    """Decide direct adoption of sizing `C*` vs narrow `Sweep` fallback in `S3_INTEGRATE`."""
    sd = sizing_pred if isinstance(sizing_pred, dict) else {}
    ad = abba_result if isinstance(abba_result, dict) else {}
    rop = r if isinstance(r := sd.get("recommended_operating_point"), dict) else {}
    rc0 = rop.get("concurrency_c_star")
    cs = _pos_int(rop.get("concurrency") if rc0 is None else rc0) or 0
    raw_rp = rop.get("pool_config")
    if not (isinstance(raw_rp, dict) and raw_rp):
        raw_rp = sd.get("pool_config")
    rec_pool: dict[str, Any] | None = dict(raw_rp) if isinstance(raw_rp, dict) and raw_rp else None
    acfg = _op_cfg(ad, rop)
    measured_c, c_consistent = _extract_abba_measured_c(ad)
    abba_pool_ok = _pool_matches(acfg.get("pool_config"), rec_pool)
    cm = c_consistent and measured_c is not None and cs > 0 and measured_c == cs and abba_pool_ok
    pred = v if (v := _ffloat(rop.get("predicted_tok_s_per_unit"))) and v > 0 else 0.0
    mkeys = ("measured_tok_s_per_unit", "candidate_tok_s_per_unit", "tok_s_per_unit")
    meas = next((v for k in mkeys if (v := _ffloat(ad.get(k))) and v > 0), 0.0)
    stub, has_sla = {"benchmark": {"sla_tiers": sla_tiers or []}}, bool(sla_tiers)
    verdict = str(ad.get("verdict") or "").strip().upper()
    bad_v = ad.get("passed") is False or ad.get("abba_verified") is False
    efail = not ad or bad_v or verdict in {"FAIL", "REJECT"}
    sla_ok = (not efail) and _pt_sla(ad, stub, has_sla)
    obs_at_c_star: float | None = meas if (cm and meas > 0) else None
    err = (
        abs(meas - pred) / pred * 100.0
        if (pred > 0 and meas > 0)
        else (100.0 if (pred > 0 or meas > 0) else 0.0)
    )

    def _mk(ok, method, sw, sc, stps, pts, cfg=None, obs_cs=None) -> dict[str, Any]:
        eff_obs = obs_at_c_star if obs_cs is None else obs_cs
        eff_err = (
            abs(eff_obs - pred) / pred * 100.0
            if (pred > 0 and eff_obs is not None and eff_obs > 0)
            else err
        )
        signed_err, err_dir = _signed_error_info(pred, eff_obs)
        o: dict[str, Any] = {"ok": ok, "selection_method": method, "sweep_triggered": sw}
        o |= {
            "abba_verified": ok,
            "recommended_concurrency": cs,
            "recommended_pool_config": dict(rec_pool) if rec_pool else None,
            "measured_concurrency": measured_c,
        }
        o |= {"selected_concurrency": sc, "selected_tok_s_per_unit": stps}
        o |= {"predicted_tok_s_per_unit": pred, "observed_at_c_star_tok_s_per_unit": eff_obs}
        o |= {"sizing_error_pct": round(eff_err, 4), "signed_error_pct": signed_err}
        o |= {"error_direction": err_dir, "probed_points": pts}
        if cfg is not None:
            o |= {"selected_config": cfg, "selected_pool_config": cfg.get("pool_config")}
        if ok and y0_status == C.Y0_NOT_RUNNABLE:
            o["baseline_comparison_mode"] = "candidate_only_not_runnable"
        return o

    direct = not efail and cs > 0 and pred > 0 and meas > 0 and cm and sla_ok
    if direct and err <= tolerance_pct:
        dcfg = acfg
        pt0: dict[str, Any] = {
            "concurrency": cs,
            "tok_s_per_unit": meas,
            "sla_met": True,
            "point_role": "abba",
        }
        if dm := _extract_pt_metrics(ad):
            pt0["measured_metrics"] = dm
        if "pool_config" in dcfg:
            pt0["pool_config"] = dcfg["pool_config"]
        return _mk(True, "abba_direct", False, cs, meas, [pt0], dcfg, obs_cs=meas)

    grid = rg if isinstance(rg := sd.get("narrow_sweep_grid"), list) and rg else None
    merged: dict[tuple[int, str], tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None]] = {}
    invalid_rows: list[dict[str, Any]] = []

    if measured_c is not None and measured_c > 0 and meas > 0:
        a_ig, a_ent = _match_sweep_grid(measured_c, acfg, grid)
        arow: dict[str, Any] = {
            "concurrency": measured_c,
            "tok_s_per_unit": meas,
            "sla_met": sla_ok,
            "in_grid": a_ig,
            "point_role": "abba",
        }
        if am := _extract_pt_metrics(ad):
            arow["measured_metrics"] = am
        for k in ("pool_config", "split_config", "topology"):
            if k in acfg:
                arow[k] = acfg[k]
        merged[_point_dedup_key(measured_c, acfg)] = (arow, acfg, a_ent)

    pt_tkeys = ("tok_s_per_unit", "measured_tok_s_per_unit", "candidate_tok_s_per_unit")
    for pt in list(probed_points or ad.get("narrow_sweep_results") or []):
        if not isinstance(pt, dict):
            continue
        rc = pt.get("concurrency")
        pc = _pos_int(pt.get("candidate_concurrency") if rc is None else rc) or 0
        ptps = next((v for k in pt_tkeys if (v := _ffloat(pt.get(k))) and v > 0), 0.0)
        psla = _pt_sla(pt, stub, has_sla)
        pcfg = _op_cfg(pt, rop)
        ig, ment = _match_sweep_grid(pc, pcfg, grid)
        bcfg = _op_cfg(pt, ment or rop)
        row: dict[str, Any] = {
            "concurrency": pc,
            "tok_s_per_unit": ptps,
            "sla_met": psla,
            "in_grid": ig,
            "point_role": str(pt.get("point_role") or "narrow_sweep"),
        }
        if pm := _extract_pt_metrics(pt):
            row["measured_metrics"] = pm
        for k in ("pool_config", "split_config", "topology"):
            if k in bcfg:
                row[k] = bcfg[k]
        if pc <= 0 or ptps <= 0:
            invalid_rows.append(row)
            continue
        key = _point_dedup_key(pc, bcfg)
        if key not in merged:
            merged[key] = (row, bcfg, ment)
        else:
            prev_row, _, _ = merged[key]
            # Prefer compliant over non-compliant; if same compliance, keep higher throughput / newer measurement.
            if (psla and not prev_row["sla_met"]) or (
                psla == prev_row["sla_met"] and ptps >= float(prev_row["tok_s_per_unit"])
            ):
                merged[key] = (row, bcfg, ment)

    npts = [r for r, _, _ in merged.values()] + invalid_rows
    if obs_at_c_star is None and cs > 0:
        for row, _, _ in merged.values():
            if (
                row["concurrency"] == cs
                and _pool_matches(row.get("pool_config"), rec_pool)
                and float(row["tok_s_per_unit"]) > 0
            ):
                obs_at_c_star = float(row["tok_s_per_unit"])
                break

    comp = [
        (row, cfg, ent)
        for row, cfg, ent in merged.values()
        if row["sla_met"] and int(row["concurrency"]) > 0 and float(row["tok_s_per_unit"]) > 0
    ]
    if not comp:
        return _mk(False, "narrow_sweep", True, None, 0.0, npts, obs_cs=obs_at_c_star)
    best_row, best_cfg, best_ent = max(comp, key=lambda x: float(x[0]["tok_s_per_unit"]))
    final_cfg = _op_cfg(best_cfg, best_ent or rop)
    if "pool_config" not in final_cfg and isinstance(rop.get("pool_config"), dict):
        final_cfg["pool_config"] = dict(rop["pool_config"])
    return _mk(
        True,
        "narrow_sweep",
        True,
        int(best_row["concurrency"]),
        float(best_row["tok_s_per_unit"]),
        npts,
        final_cfg,
        obs_cs=obs_at_c_star,
    )


def _read_trace_context_tokens(case_dir: Path, task_id: str) -> int:
    td = _rjson(case_dir / "dispatches" / f"{task_id}_trace.json")
    fm = td.get("final_metrics") if isinstance(td, dict) else None
    raw = fm.get("total_prompt_tokens") if isinstance(fm, dict) else None
    return (
        int(raw) if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0 else 0
    )


def _set_node_leases(
    case_dir: Path,
    nodes: Sequence[str],
    *,
    task_id: str,
    run_tag: str | None = None,
) -> None:
    if not nodes:
        return
    lp = case_dir / "node_leases.json"
    raw = _rjson(lp)
    leases: dict[str, dict[str, Any]] = {}
    if isinstance(raw, dict):
        leases = {str(k): v for k, v in raw.items() if isinstance(v, dict)}
    elif isinstance(raw, list):
        for v in raw:
            if isinstance(v, dict) and (nid := str(v.get("node_id") or "").strip()):
                leases[nid] = v
    if run_tag is not None:
        for n in nodes:
            leases[n] = {"node_id": n, "status": "LEASED", "task_id": task_id, "run_tag": run_tag}
    else:
        for n in nodes:
            cur = leases.get(n)
            if isinstance(cur, dict) and cur.get("task_id") == task_id:
                leases.pop(n, None)
    _wjson(lp, leases)


def _upsert_agent_session(
    case_dir: Path,
    task_id: str,
    row: dict[str, Any],
    *,
    match_started_at: str | None = None,
) -> None:
    sp = case_dir / "agent_sessions.json"
    rows = r if isinstance(r := _rjson(sp), list) else []
    target_idx: int | None = None
    for idx in range(len(rows) - 1, -1, -1):
        cur = rows[idx]
        if not isinstance(cur, dict) or cur.get("task_id") != task_id:
            continue
        if cur.get("status") == "RUNNING" and (
            match_started_at is None or cur.get("started_at") == match_started_at
        ):
            target_idx = idx
            break
    if target_idx is None and match_started_at is not None:
        for idx in range(len(rows) - 1, -1, -1):
            cur = rows[idx]
            if (
                isinstance(cur, dict)
                and cur.get("task_id") == task_id
                and cur.get("status") == "RUNNING"
            ):
                target_idx = idx
                break
    if target_idx is not None:
        rows[target_idx] = row
    else:
        rows.append(row)
    _wjson(sp, rows)


def _cache_probe_config(
    spec: dict[str, Any] | None,
) -> tuple[tuple[str, ...], str, tuple[str, ...]]:
    if not isinstance(spec, dict):
        return _DEFAULT_CACHE_FLUSH_PATHS, _DEFAULT_METRICS_PATH, ()
    secs = [
        s
        for k in ("benchmark", "target", "engine", "cluster")
        if isinstance(s := spec.get(k), dict)
    ]
    secs.append(spec)
    flush_paths: tuple[str, ...] = _DEFAULT_CACHE_FLUSH_PATHS
    for s in secs:
        raw = s.get("cache_flush_paths")
        if isinstance(raw, list) and (
            cleaned := [f"/{p.lstrip('/')}" for x in raw if isinstance(x, str) and (p := x.strip())]
        ):
            flush_paths = tuple(dict.fromkeys(cleaned))
            break
    metrics_path = _DEFAULT_METRICS_PATH
    for s in secs:
        raw = s.get("metrics_path")
        if isinstance(raw, str) and (p := raw.strip()):
            metrics_path = f"/{p.lstrip('/')}"
            break
    metric_keys: tuple[str, ...] = ()
    for s in secs:
        raw = s.get("cache_metric_keys")
        if isinstance(raw, list) and (
            cleaned := [p for x in raw if isinstance(x, str) and (p := x.strip())]
        ):
            metric_keys = tuple(dict.fromkeys(cleaned))
            break
    return flush_paths, metrics_path, metric_keys


def _spec_requires_zero_cache(spec: dict[str, Any] | None) -> bool:
    if not isinstance(spec, dict):
        return True
    b = spec.get("benchmark") if isinstance(spec.get("benchmark"), dict) else {}
    ws = b.get("formal_window_spec") if isinstance(b.get("formal_window_spec"), dict) else {}
    w = b.get("formal_window") if isinstance(b.get("formal_window"), dict) else {}
    cands = (
        b.get("zero_cache_required"),
        ws.get("zero_cache_required"),
        w.get("zero_cache_required"),
        b.get("zero_cache_start"),
    )
    return next((v for v in cands if isinstance(v, bool)), True)


def _formal_script_timeout_s(spec: dict[str, Any] | None) -> float:
    if (ev := _ffloat(os.environ.get("RSI_FORMAL_TIMEOUT_S"))) is not None and ev > 0:
        return ev
    if isinstance(spec, dict) and isinstance(b := spec.get("benchmark"), dict):
        ws = b.get("formal_window_spec") if isinstance(b.get("formal_window_spec"), dict) else {}
        w = b.get("formal_window") if isinstance(b.get("formal_window"), dict) else {}
        for raw in (
            b.get("formal_timeout_s"),
            b.get("script_timeout_s"),
            ws.get("timeout_s"),
            w.get("timeout_s"),
        ):
            if (fv := _ffloat(raw)) is not None and fv > 0:
                return fv
    return _DEFAULT_FORMAL_TIMEOUT_S


def _parse_live_metrics(
    body: str, cache_metric_keys: Sequence[str] = ()
) -> tuple[float | None, float | None, float | None]:
    custom = tuple(str(k).strip() for k in cache_metric_keys if str(k).strip())
    with contextlib.suppress(json.JSONDecodeError):
        if isinstance(d := json.loads(body), dict):
            lower_map = {str(k).lower(): v for k, v in d.items()}

            def _pk(ks: tuple[str, ...]) -> float | None:
                vs = []
                for k in ks:
                    raw = d[k] if k in d else lower_map.get(k.lower())
                    if raw is not None and (v := _ffloat(raw)) is not None:
                        vs.append(v)
                return max(vs) if vs else None

            ck = custom or (
                "cached_tokens",
                "cached_tokens_sum",
                "cached_tokens_max_series",
                "residual_cached_tokens",
                "evictable_tokens",
                "num_cached_tokens",
            )
            rk = ("running_requests", "num_running_reqs", "num_requests_running")
            qk = ("waiting_requests", "num_queue_reqs", "num_requests_waiting")
            return _pk(ck), _pk(rk), _pk(qk)
    cv = rv = qv = None
    custom_l = tuple(k.lower() for k in custom)
    for ln in body.splitlines():
        if not (st := ln.strip()) or st.startswith("#") or len(ps := st.split()) < 2:
            continue
        if (v := _ffloat(ps[-1])) is None:
            continue
        m = ps[0].split("{", 1)[0].lower()
        is_cache = (
            any(m == k or m.endswith((f":{k}", f"_{k}")) for k in custom_l)
            if custom_l
            else m.endswith(("cached_tokens", "evictable_tokens", "used_tokens"))
        )
        if is_cache:
            cv = v if cv is None else max(cv, v)
        elif "running_req" in m or "requests_running" in m:
            rv = v if rv is None else max(rv, v)
        elif any(k in m for k in ("queue_req", "waiting_req", "requests_waiting")):
            qv = v if qv is None else max(qv, v)
    return cv, rv, qv


def _flush_and_probe_sync(
    endpoints: list[str],
    timeout_s: float = 5.0,
    *,
    cache_flush_paths: Sequence[str] = _DEFAULT_CACHE_FLUSH_PATHS,
    metrics_path: str = _DEFAULT_METRICS_PATH,
    cache_metric_keys: Sequence[str] = (),
) -> dict[str, Any]:
    insts, obs, hdr = [], [], {"Content-Type": "application/json"}
    af = ai = ao = aok = True
    fpaths = tuple(cache_flush_paths) or _DEFAULT_CACHE_FLUSH_PATHS
    mpath = f"/{metrics_path.lstrip('/')}" if metrics_path else _DEFAULT_METRICS_PATH
    for base in endpoints:
        fok, ferr = False, None
        for ep in fpaths:
            req = urllib.request.Request(f"{base}{ep}", data=b"{}", headers=hdr, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=timeout_s) as r:
                    if 200 <= r.status < 300:
                        fok, ferr = True, None
                        break
            except urllib.error.HTTPError as exc:
                ferr = f"HTTP {exc.code} on {ep}"
                if exc.code not in (404, 405):
                    break
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                ferr = str(exc)
                break
        pok, cv, rv, qv, perr = False, None, None, None, None
        for att in range(3):
            try:
                with urllib.request.urlopen(f"{base}{mpath}", timeout=timeout_s) as r:
                    if 200 <= r.status < 300:
                        body = r.read().decode("utf-8", errors="replace")
                        cv, rv, qv = _parse_live_metrics(body, cache_metric_keys)
                        pok, perr = True, None
                        if cv == 0.0 and not rv and not qv:
                            break
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                perr = str(exc)
            if att < 2:
                time.sleep(0.1)
        cobs, idle = pok and cv is not None, pok and not rv and not qv
        iok = fok and cobs and cv == 0.0 and idle
        af, ai, ao, aok = af and fok, ai and idle, ao and cobs, aok and iok
        if cobs and cv is not None:
            obs.append(cv)
        rec = {"url": base, "ok": iok, "flush_ok": fok, "flush_error": ferr, "probe_error": perr}
        rec |= {"is_idle": idle, "cache_metric_observed": cobs}
        rec |= {"cached_tokens": cv if pok else None, "num_running_reqs": rv if pok else None}
        insts.append(rec | {"num_queue_reqs": qv if pok else None})
    cok = bool(endpoints) and ao and bool(obs)
    mc = (int(m) if (m := max(obs)).is_integer() else m) if cok else None
    zok = bool(endpoints) and aok and af and ai and cok and mc is not None and float(mc) == 0.0
    out: dict[str, Any] = {"ok": zok, "observed_at": _now(), "flush_requested": True}
    out |= {"flush_ok": af, "cache_metric_observed": cok, "pre_score_max_cached_tokens": mc}
    out |= {"all_instances_idle": ai, "zero_verified": zok, "disable_client_warmup": True}
    return out | {"instances": insts}


def _resolve_and_verify_bundle_scripts(bundle_dir: Path, man: dict[str, Any]) -> tuple[Path, Path]:
    """Resolve and verify bundle launch/bench scripts consistently with `handoff_manifest`."""
    scripts = man.get("scripts") if isinstance(man.get("scripts"), dict) else {}
    specs = (
        ("launch_script", "engine_launch", "engine_launch.sh"),
        ("bench_script", "client_bench", "client_bench.sh"),
    )
    rels: list[str] = []
    for top_key, nested_key, default_name in specs:
        top_raw, nested_raw = man.get(top_key), scripts.get(nested_key)
        top_val = top_raw.strip() if isinstance(top_raw, str) and top_raw.strip() else ""
        nested_val = (
            nested_raw.strip() if isinstance(nested_raw, str) and nested_raw.strip() else ""
        )
        if top_raw is not None and not top_val:
            raise C.GateError(_G15, f"handoff_manifest.{top_key} must be a non-empty string")
        if nested_raw is not None and not nested_val:
            raise C.GateError(
                _G15, f"handoff_manifest.scripts.{nested_key} must be a non-empty string"
            )
        if top_val and nested_val and top_val != nested_val:
            msg = (
                f"handoff_manifest script conflict: "
                f"{top_key}={top_val!r} != scripts.{nested_key}={nested_val!r}"
            )
            raise C.GateError(_G15, msg)
        rels.append(top_val or nested_val or default_name)

    csums = man.get("sha256_checksums") if isinstance(man.get("sha256_checksums"), dict) else None
    broot = bundle_dir.resolve()
    paths_out: list[Path] = []
    for rel in rels:
        rel_p = Path(rel)
        if rel_p.is_absolute():
            raise C.GateError(_G15, f"handoff_manifest script path must be relative: {rel!r}")
        target = bundle_dir / rel_p
        if target.is_symlink():
            raise C.GateError(_G15, f"handoff_manifest script must not be symlink: {rel!r}")
        try:
            norm_rel = target.resolve(strict=False).relative_to(broot).as_posix()
        except ValueError as exc:
            raise C.GateError(_G15, f"handoff_manifest script escapes bundle_dir: {rel!r}") from exc
        if not target.is_file():
            raise C.GateError(_G15, f"Missing required bundle script: {target}")
        if csums is not None:
            exp = csums.get(rel) if rel in csums else csums.get(norm_rel)
            if not isinstance(exp, str) or not _SHA256_RE.fullmatch(exp.strip()):
                raise C.GateError(_G15, f"Bundle script missing/invalid SHA-256 for {rel}")
            if (act := _sha256_file(target)) != exp.strip().lower():
                msg = f"Bundle script SHA-256 mismatch for {rel}: expected {exp}, got {act}"
                raise C.GateError(_G15, msg)
        paths_out.append(target)
    return paths_out[0], paths_out[1]


_terminate_process_group = C._terminate_process_group


async def _run_script_to_logs(
    script: Path,
    label: str,
    elog: Path,
    penv: dict[str, str],
    timeout_s: float,
    *,
    case_dir: Path | None = None,
) -> None:
    """Run a formal script redirecting stdout/stderr to disk files (never PIPE) with pg timeout."""
    out_log = elog / f"{label}.stdout.log"
    err_log = elog / f"{label}.stderr.log"
    proc: asyncio.subprocess.Process | None = None
    deadline = time.monotonic() + timeout_s
    with out_log.open("wb") as out_fh, err_log.open("wb") as err_fh:
        proc = await asyncio.create_subprocess_exec(
            "bash",
            str(script),
            stdout=out_fh,
            stderr=err_fh,
            env=penv,
            start_new_session=True,
        )
        try:
            while True:
                if case_dir is not None:
                    check_stop_state(case_dir)
                rem = deadline - time.monotonic()
                if rem <= 0:
                    raise TimeoutError(f"{script.name} timed out after {timeout_s:.1f}s")
                try:
                    await asyncio.wait_for(proc.wait(), timeout=min(0.5, rem))
                    break
                except TimeoutError:
                    continue
        except BaseException:
            await _terminate_process_group(proc)
            raise
    if proc.returncode != 0:
        tail = ""
        with contextlib.suppress(OSError):
            tail = err_log.read_bytes()[-2048:].decode("utf-8", errors="replace")[:500]
        raise RuntimeError(f"{script.name} exited with {proc.returncode}: {tail}")


def _locked_operating_point_env(manifest: dict[str, Any], run_dir: Path) -> dict[str, str]:
    lop = manifest.get("locked_operating_point")
    lop_d = lop if isinstance(lop, dict) else {}
    rc = lop_d.get("candidate_concurrency")
    locked_c = _pos_int(lop_d.get("concurrency") if rc is None else rc)
    locked_pool = lop_d.get("pool_config") if isinstance(lop_d.get("pool_config"), dict) else {}
    return {
        "RSI_LOCKED_CONCURRENCY": str(locked_c) if locked_c is not None else "",
        "RSI_LOCKED_POOL_CONFIG_JSON": json.dumps(locked_pool, sort_keys=True, ensure_ascii=False),
        "RSI_EFFECTIVE_CONFIG_FILE": str(run_dir / "effective_config.json"),
    }


async def _default_formal_script_runner(
    *,
    case_dir: Path,
    bundle_dir: Path,
    run_dir: Path,
    launch_script: Path,
    bench_script: Path,
    manifest: dict[str, Any],
    spec: dict[str, Any],
    commit_c: str,
    run_id: str,
    nodes: list[str],
    physical_device_count: int,
    fenv: dict[str, str],
) -> None:
    """Default 6-step formal script runner: archive stale cache/endpoint files, run via disk logs."""
    elog = run_dir / "engine_logs"
    ep_f = run_dir / "health_endpoints.json"
    cz = run_dir / "pre_score_cache_zero.json"
    eff_f = run_dir / "effective_config.json"
    for stale in (cz, ep_f, eff_f):
        if stale.exists() or stale.is_symlink():
            os.replace(stale, stale.with_name(f"{stale.name}.prev"))
    lop = manifest.get("locked_operating_point")
    lop_d = lop if isinstance(lop, dict) else {}
    brel = str(bundle_dir.relative_to(case_dir))
    eff_fenv = {
        **_locked_operating_point_env(manifest, run_dir),
        **fenv,
        "RSI_HEALTH_ENDPOINTS_FILE": str(ep_f),
    }
    eff_fenv.setdefault("RSI_EFFECTIVE_CONFIG_FILE", str(eff_f))
    penv = {**os.environ, **eff_fenv}
    timeout_s = _formal_script_timeout_s(spec)
    raw_un = (
        manifest.get("used_nodes")
        if isinstance(manifest.get("used_nodes"), list)
        else manifest.get("nodes")
    )
    decl_un = (
        list(dict.fromkeys(str(x).strip() for x in raw_un if isinstance(x, str) and str(x).strip()))
        if isinstance(raw_un, list)
        else []
    )
    raw_ug = manifest.get("used_gpus", lop_d.get("used_gpus"))
    decl_ug = (
        int(raw_ug)
        if isinstance(raw_ug, int) and not isinstance(raw_ug, bool) and raw_ug > 0
        else None
    )
    meta: dict[str, Any] = {"run_id": run_id, "case_id": case_dir.name, "commit_c": commit_c}
    meta |= {
        "commit_sha": commit_c,
        "leased_nodes": nodes,
        "physical_device_count": physical_device_count,
    }
    if decl_un:
        meta["used_nodes"] = decl_un
    if decl_ug is not None:
        meta["used_gpus"] = decl_ug
    meta |= {"bundle_dir": brel, "locked_operating_point": lop, "started_at": _now()}
    _wjson(run_dir / "meta_and_git.json", meta)
    check_stop_state(case_dir)
    await _run_script_to_logs(
        launch_script, "engine_launch", elog, penv, timeout_s, case_dir=case_dir
    )
    check_stop_state(case_dir)
    if pcv := V.verify_effective_pool_config(run_dir, lop_d):
        msg = f"Effective runtime config mismatch after engine launch: {'; '.join(pcv)}"
        raise C.GateError(_G15, msg, data={"violations": pcv})
    eff_doc = _rjson(eff_f) if eff_f.is_file() else None
    ep_doc = _rjson(ep_f) if ep_f.is_file() else None
    rt_v: list[str] = []
    rt_pdc = V.resolve_used_device_count(
        spec,
        manifest,
        {"used_nodes": decl_un} if decl_un else {},
        allowed_nodes=nodes,
        runtime_sources=(eff_doc, ep_doc),
        violations=rt_v,
    )
    if rt_v:
        raise C.GateError(
            _G15,
            f"Runtime deployed GPU check failed before client launch: {'; '.join(rt_v)}",
            data={"violations": rt_v},
        )
    physical_device_count = rt_pdc
    meta["physical_device_count"] = rt_pdc
    meta["used_gpus"] = rt_pdc
    if isinstance(eff_doc, dict) and isinstance(
        eff_ns := (eff_doc.get("used_nodes") or eff_doc.get("nodes")), list
    ):
        clean_ens = [str(x).strip() for x in eff_ns if isinstance(x, str) and str(x).strip()]
        if clean_ens:
            meta["used_nodes"] = list(dict.fromkeys(clean_ens))
    _wjson(run_dir / "meta_and_git.json", meta)
    if not cz.exists() and (eps := _load_endpoints(ep_f, manifest, spec)):
        fpaths, mpath, mkeys = _cache_probe_config(spec)
        _wjson(
            cz,
            await asyncio.to_thread(
                _flush_and_probe_sync,
                eps,
                cache_flush_paths=fpaths,
                metrics_path=mpath,
                cache_metric_keys=mkeys,
            ),
        )
    if _spec_requires_zero_cache(spec) and (
        zcv := V.check_pre_score_cache_zero(_rjson(cz) if cz.exists() else None)
    ):
        msg = f"Pre-score zero-cache check failed before client launch: {'; '.join(zcv)}"
        raise C.GateError(_G15, msg, data={"cache_zero_path": str(cz), "violations": zcv})
    check_stop_state(case_dir)
    inv: dict[str, Any] = {"run_id": run_id, "case_id": case_dir.name, "commit_c": commit_c}
    inv |= {"physical_device_count": physical_device_count, "used_gpus": physical_device_count}
    if "used_nodes" in meta:
        inv["used_nodes"] = meta["used_nodes"]
    inv |= {"script": str(bench_script.relative_to(case_dir))}
    inv |= {"locked_operating_point": lop, "disable_client_warmup": True}
    inv |= {"env": {k: eff_fenv[k] for k in sorted(eff_fenv)}, "invoked_at": _now()}
    _wjson(run_dir / "run_invocation.json", inv)
    await _run_script_to_logs(
        bench_script, "client_bench", elog, penv, timeout_s, case_dir=case_dir
    )


def _load_endpoints(ep_file: Path, man: dict[str, Any], spec: dict[str, Any] | None) -> list[str]:
    raw_items: list[Any] = []
    if ep_file.is_file() and (raw := ep_file.read_text("utf-8", errors="replace").strip()):
        parsed: Any = None
        is_json = False
        with contextlib.suppress(json.JSONDecodeError):
            parsed = json.loads(raw)
            is_json = True
        if is_json:
            if isinstance(parsed, list):
                raw_items = parsed
            elif isinstance(parsed, dict):
                for k in ("endpoints", "urls"):
                    if k in parsed and parsed[k] is not None:
                        rl = parsed[k]
                        if not isinstance(rl, list):
                            raise C.GateError(_G15, f"Invalid non-list {k!r} in {ep_file}: {rl!r}")
                        if rl:
                            raw_items = rl
                            break
            else:
                raise C.GateError(_G15, f"Invalid endpoints JSON payload in {ep_file}: {parsed!r}")
        else:
            raw_items = [ln.strip() for ln in raw.splitlines() if ln.strip()]
    if not raw_items:
        cl = (spec or {}).get("cluster")
        cl_ep = cl.get("health_endpoints") if isinstance(cl, dict) else None
        for src in (man.get("health_endpoints"), man.get("engine_endpoints"), cl_ep):
            if isinstance(src, list) and src:
                raw_items = src
                break
    cleaned: list[str] = []
    for idx, u in enumerate(raw_items):
        if not isinstance(u, str) or not (s := u.strip()):
            raise C.GateError(
                _G15, f"Invalid empty or non-string endpoint URL at index {idx}: {u!r}"
            )
        if not s.startswith(("http://", "https://")):
            raise C.GateError(
                _G15, f"Invalid endpoint URL missing http(s):// scheme at index {idx}: {s!r}"
            )
        cleaned.append(s.rstrip("/"))
    return cleaned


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
) -> tuple[str, dict[str, Any], C.BundleVerificationResult]:
    """Run Steps 1-6 pure-Python zero-cache formal execution with guaranteed finally cleanup."""
    if not isinstance(man := _rjson(bundle_dir / "handoff_manifest.json"), dict):
        raise C.GateError(_G15, f"Missing or invalid handoff_manifest.json in {bundle_dir}")
    if not _SHA_RE.fullmatch(sha := str(man.get("commit_sha") or "")):
        raise C.GateError(_G15, f"handoff_manifest.json has invalid 40-char commit_sha: {sha!r}")
    lp, bp = _resolve_and_verify_bundle_scripts(bundle_dir, man)
    elog, craw = run_dir / "engine_logs", run_dir / "client_raw"
    elog.mkdir(parents=True, exist_ok=True)
    craw.mkdir(parents=True, exist_ok=True)
    rroot = (repo_root or _repo_root_default()).resolve()
    q_set = await _reprobe_quarantined_nodes(
        case_dir, spec, loop_state, rroot, hooks, elog, seal_root
    )
    recon = _rjson(case_dir / "cluster_model_recon.json", {}) or {}
    contract_nodes = _nodes(spec, recon)
    healthy_nodes = [n for n in contract_nodes if n not in q_set]
    if contract_nodes and not healthy_nodes:
        missing = [n for n in contract_nodes if n in q_set]
        msg = (
            f"All {len(contract_nodes)} contract nodes are quarantined; "
            f"clean nodes and run 'rsi resume' (quarantined={missing})"
        )
        raise C.GateError(_G12, msg, data={"quarantined_nodes": missing})
    raw_mn = man.get("used_nodes") if isinstance(man.get("used_nodes"), list) else man.get("nodes")
    man_nodes = (
        list(dict.fromkeys(str(x).strip() for x in raw_mn if isinstance(x, str) and str(x).strip()))
        if isinstance(raw_mn, list)
        else []
    )
    if man_nodes:
        if contract_nodes:
            bad_mn = [n for n in man_nodes if n not in contract_nodes]
            if bad_mn:
                raise C.GateError(
                    _G15, f"handoff_manifest nodes outside contract allowed_nodes: {bad_mn}"
                )
        q_hit = [n for n in man_nodes if n in q_set]
        if q_hit:
            raise C.GateError(
                _G12,
                f"handoff_manifest requested quarantined nodes: {q_hit}",
                data={"quarantined_nodes": q_hit},
            )
        anodes = man_nodes
    else:
        anodes = healthy_nodes
    pdc_v: list[str] = []
    pdc = V.resolve_used_device_count(
        spec,
        man,
        {"used_nodes": man_nodes} if man_nodes else {},
        allowed_nodes=anodes,
        violations=pdc_v,
    )
    if pdc_v:
        raise C.GateError(
            _G15, f"Invalid used GPU denominator in handoff_manifest: {'; '.join(pdc_v)}"
        )
    rrel, brel = str(run_dir.relative_to(case_dir)), str(bundle_dir.relative_to(case_dir))
    kind = "y0" if round_id == 0 else "s4"
    fl = _in_flight(kind, run_id, run_tag, round_id, attempt_id, rrel, brel, sha)
    loop_state["formal_run_in_flight"] = fl | {"nodes": anodes, "started_at": _now()}
    _save_seal(case_dir, loop_state, seal_root)
    ekw = {"case_id": case_dir.name, "role": C.ROLE_E2E, "tier": C.ROLE_TIERS[C.ROLE_E2E]}
    ekw |= {"task_id": run_id, "allowed_nodes": anodes, "run_id": run_id}
    ekw |= {"engine_log_dir": elog, "client_raw_dir": craw, "disable_client_warmup": True}
    fenv = AR.build_agent_env(**ekw)

    stopped_g03 = False
    try:
        if hooks and hooks.formal_exec_fn:
            fkw = {"case_dir": case_dir, "bundle_dir": bundle_dir, "run_dir": run_dir}
            fkw |= {"launch_script": lp, "bench_script": bp, "manifest": man, "commit_c": sha}
            fkw |= {"run_id": run_id, "run_tag": run_tag, "nodes": anodes}
            await _maybe_await(hooks.formal_exec_fn(**fkw, physical_device_count=pdc, env=fenv))
        else:
            await _default_formal_script_runner(
                case_dir=case_dir,
                bundle_dir=bundle_dir,
                run_dir=run_dir,
                launch_script=lp,
                bench_script=bp,
                manifest=man,
                spec=spec,
                commit_c=sha,
                run_id=run_id,
                nodes=anodes,
                physical_device_count=pdc,
                fenv=fenv,
            )
    except C.GateError as exc:
        if exc.gate_code == _G03:
            stopped_g03 = True
        raise
    finally:
        await _clean_nodes(case_dir, spec, loop_state, anodes, run_tag, elog, repo_root, hooks)
        if stopped_g03:
            loop_state["formal_run_in_flight"] = None
            _save_seal(case_dir, loop_state, seal_root)
    return (
        sha,
        man,
        V.verify_bundle(run_dir, spec, loop_state, mode="formal_e2e", case_dir=case_dir),
    )


def _commit_y0_ready(cdir, ls, yp, bpath, rec, *, write_rec=True, **kw):
    ts, m = _now(), rec["metrics"]
    rid, sha, op = rec["rid"], rec["sha"], rec["op"]
    tps, sla, pdc = rec["tps"], rec["sla"], rec["pdc"]
    if (vc := _pos_int(m.get("concurrency"), rnd=True)) is not None:
        op["concurrency"] = op["candidate_concurrency"] = vc
    if write_rec:
        doc = {"schema_version": "rsi.y0_record.v1", "case_id": cdir.name, "y0_status": C.Y0_READY}
        doc |= {"commit_sha": sha, "tok_s_per_unit": tps, "physical_device_count": pdc}
        doc |= {"sla_satisfied": sla, "operating_point": op, "metrics": m, "recorded_at": ts}
        _wjson(yp, doc | kw)
    wt = _ptr(sha, bpath, op, tps, ts, source_round=0)
    ls.update(y0_status=C.Y0_READY, working_trunk=wt, round_intent=C.INTENT_PERF_OPT)
    if sla:
        ls["best_champion"] = _ptr(sha, bpath, op, tps, ts, ledger_run_id=rid)
    elif "best_champion" not in ls or ls.get("y0_status") != C.Y0_READY:
        ls["best_champion"] = None


def run_s0_freeze(case_dir: Path, seed_spec_path: Path, seal_root: Path) -> dict[str, Any]:
    """Validate seed contract (G01), create skeleton, freeze spec, and write external HMAC seal."""
    cdir = Path(case_dir).expanduser().resolve(strict=False)
    sroot = Path(seal_root).expanduser().resolve(strict=False)
    spec = dict(SS.load_case_spec(Path(seed_spec_path).expanduser().resolve(strict=False)))
    spec.setdefault("schema_version", "rsi.case_spec.v1")
    spec.setdefault("created_at", _now())
    spec["case_instance_id"] = inst = str(spec.get("case_instance_id") or uuid.uuid4())
    cid = str(spec.get("case_id") or cdir.name)
    for sub in ("accuracy", "dispatches", "rounds", "y0_bundle", "y0_run"):
        (cdir / sub).mkdir(parents=True, exist_ok=True)
    sdir = paths.get_seal_dir(sroot, inst, create=True)
    if not (np := sdir / "architect_notes.md").exists():
        np.write_text("", encoding="utf-8")
        os.chmod(np, 0o600)
    if not (tp := sdir / ".audit_tokens.json").exists():
        _wjson(tp, {"schema_version": "rsi.audit_tokens.v1", "tokens": []}, mode=0o600)
    _wjson(cdir / "case_spec.json", spec)
    if not (cdir / "e2e_ledger.jsonl").exists():
        (cdir / "e2e_ledger.jsonl").write_text("", encoding="utf-8")
    if not (sh_p := cdir / "shelved_hypotheses.json").exists():
        _wjson(
            sh_p, {"schema_version": "rsi.shelved_hypotheses.v1", "case_id": cid, "hypotheses": []}
        )
    ls = {"schema_version": "rsi.loop_state.v1", "case_id": cid, "case_instance_id": inst}
    ls |= {"stage": C.S1_PREPARE, "y0_status": None, "s2_mode": None, "round_intent": None}
    ls |= {"current_round": 0, "current_attempt": 1, "best_champion": None, "working_trunk": None}
    ls |= {"active_agent_sessions": {v: None for v in _SESS.values()}, "quarantined_nodes": []}
    ls |= {"formal_run_in_flight": None, "active_failure_receipt": dict(_NO_FAIL)}
    ls |= {"stopped_by_user": False, "updated_at": _now()}
    _wjson(cdir / "loop_state.json", ls)
    build_board_state(cdir)
    return {"case_spec": spec, "loop_state": ls, "seal": SS.seal_case(cdir, sroot, inst)}


def _detect_s1_boot_failure(y0_b: Path, res: C.SessionResult, *, case_dir=None) -> dict[str, Any]:
    lp = ((case_dir or y0_b.parent).resolve()) / "accuracy_subset_lock.json"
    pr, man = _rjson(y0_b / "boot_probe_result.json"), _rjson(y0_b / "handoff_manifest.json")
    hp, hm = isinstance(pr, dict) and bool(pr), isinstance(man, dict) and bool(man)
    stat_s = f"(status={res.status}, exit_code={res.exit_code}, error={res.error})"
    if res.exit_code == 127 or not (lp.is_file() and lp.stat().st_size > 0) or (not hp and not hm):
        msg = f"S1 e2e missing accuracy_subset_lock.json or Y0 probe/manifest {stat_s}"
        raise RuntimeError(msg)
    pd, md = (pr if hp else {}), (man if hm else {})
    hint = str(md.get("y0_status") or pd.get("y0_status") or "").upper()
    is_nr = hint == C.Y0_NOT_RUNNABLE or pd.get("not_runnable") is True
    if is_nr or md.get("not_runnable") is True:
        return {"status": C.Y0_NOT_RUNNABLE, "boot_fix_applied": False, "needs_boot_fix": False}
    if isinstance(bf := md.get("boot_fix_applied"), dict) and bf.get("applied") is True:
        _ok(res, label="S1 e2e boot_fix")
        return {"status": C.Y0_RUNNABLE, "boot_fix_applied": True, "needs_boot_fix": False}
    crashed = pd.get("crashed") is True or pd.get("boot_failed") is True
    if crashed or str(pd.get("y0_status") or "").upper() == "BOOT_CRASH":
        return {"status": "BOOT_CRASH", "boot_fix_applied": False, "needs_boot_fix": True}
    if res.status != "COMPLETED" or res.exit_code != 0 or not hm:
        raise RuntimeError(f"S1 e2e failed without boot crash probe or NOT_RUNNABLE {stat_s}")
    return {"status": C.Y0_RUNNABLE, "boot_fix_applied": False, "needs_boot_fix": False}


def _s1_profiler_missing(recon_p: Path, replay_p: Path) -> list[str]:
    miss: list[str] = []
    recon = _rjson(recon_p)
    if not isinstance(recon, dict) or not recon:
        miss.append(f"{recon_p.name} missing or not a non-empty JSON object")
    elif not (isinstance(recon.get("nodes"), list) and len(recon["nodes"]) > 0):
        miss.append(f"{recon_p.name} missing non-empty 'nodes' list")
    replay = _rjson(replay_p)
    if not isinstance(replay, dict) or not replay:
        miss.append(f"{replay_p.name} missing or not a non-empty JSON object")
    return miss


def _tail_elog_stderr(elog: Path, max_bytes: int = 2048) -> str:
    if not elog.is_dir():
        return ""
    snippets: list[str] = []
    for p in sorted(elog.glob("*.stderr.log")):
        if not p.is_file():
            continue
        with contextlib.suppress(OSError):
            if raw := p.read_bytes()[-max_bytes:].decode("utf-8", errors="replace").strip():
                snippets.append(f"[{p.name}]\n{raw}")
    return "\n\n".join(snippets)


def _last_task_session_ok(cdir: Path, task_id: str) -> tuple[bool, str]:
    rows = _rjson(cdir / "agent_sessions.json")
    if isinstance(rows, list):
        for rec in reversed(rows):
            if isinstance(rec, dict) and rec.get("task_id") == task_id:
                if str(rec.get("status") or "").strip().upper() == "COMPLETED":
                    return True, str(rec.get("session_id") or "")
                return False, ""
    return True, ""


def _y0_has_completed_inference(craw_dir: Path, spec: dict[str, Any]) -> bool:
    """Return True if `client_raw` holds a parseable export with completed requests > 0."""
    if not craw_dir.is_dir() or not any(p.is_file() for p in craw_dir.rglob("*")):
        return False
    try:
        exp = aiperf.parse_aiperf_export(craw_dir, physical_device_count=max(_pdc(spec), 1))
    except Exception:  # noqa: BLE001
        return False
    metrics = getattr(exp, "metrics", None)
    comp = metrics.get("completed_requests") if isinstance(metrics, dict) else None
    if isinstance(comp, (int, float)) and not isinstance(comp, bool) and math.isfinite(comp):
        return comp > 0
    all_err = math.isfinite(exp.error_rate) and exp.error_rate >= 1.0
    return bool(math.isfinite(exp.total_tok_s) and exp.total_tok_s > 0.0 and not all_err)


async def run_s1_prepare(
    case_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> C.S1Outcome:
    """Execute S1_PREPARE: profiler recon, architect modeling, e2e Y0/boot_fix, sizing init."""
    check_stop_state(case_dir)
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    sroot = seal_root or paths.DEFAULT_SEAL_ROOT
    y0_b, y0_r, sp = cdir / "y0_bundle", cdir / "y0_run", cdir / "case_spec.json"
    y0_b.mkdir(parents=True, exist_ok=True)
    y0_r.mkdir(parents=True, exist_ok=True)
    recon_p, replay_p = cdir / "cluster_model_recon.json", cdir / "workload_replay.json"
    arch_md, elog = cdir / "s1_architecture.md", y0_r / "engine_logs"
    y0_rec_p, fb_p = y0_r / "y0_record.json", cdir / "accuracy/frozen_base.jsonl"
    lock_p = cdir / "accuracy_subset_lock.json"
    ctx = _Ctx(cdir, rroot, sroot, hooks, C.S1_PREPARE, loop_state, nodes=_nodes(spec), elog=elog)

    def _fb_ready() -> bool:
        return fb_p.is_file() and fb_p.stat().st_size > 0

    def _finalize_y0_not_runnable(*, reason: str | None = None) -> C.S1Outcome:
        nr: dict[str, Any] = {"schema_version": "rsi.y0_record.v1", "case_id": cdir.name}
        nr |= {"y0_status": C.Y0_NOT_RUNNABLE, "tok_s_per_unit": 0.0, "recorded_at": _now()}
        if reason:
            nr["reason"] = reason
        _wjson(y0_rec_p, nr)
        rid = f"{cdir.name}_y0_not_runnable"
        ctx.ledger(rid, "Y0_NOT_RUNNABLE", 0, 1, None, _pdc(spec), "y0_run", "Y0_EXEMPT")
        loop_state.update(
            {
                "y0_status": C.Y0_NOT_RUNNABLE,
                "best_champion": None,
                "working_trunk": None,
                "formal_run_in_flight": None,
                "round_intent": C.INTENT_BRINGUP,
            }
        )
        return C.S1Outcome(C.Y0_NOT_RUNNABLE, y0_rec_p, None)

    sz_p = cdir / "sizing_model_state.json"

    async def _run_s1_sizing() -> None:
        ok_sz, prev_sz_sid = _last_task_session_ok(cdir, "s1_sizing")
        if sz_p.is_file() and isinstance(_rjson(sz_p), dict) and bool(_rjson(sz_p)) and ok_sz:
            if prev_sz_sid and not loop_state.setdefault("active_agent_sessions", {}).get(
                "sizing_session_id"
            ):
                loop_state["active_agent_sessions"]["sizing_session_id"] = prev_sz_sid
            return
        sz_in = _dedup_paths([sp, *[p for p in (recon_p, replay_p) if p.exists()]])
        sres = await ctx.run(C.ROLE_SIZING, "s1_sizing", sz_in, [sz_p], sess="sizing")
        _ok(sres, sz_p, jdict=True, label="S1 sizing")

    # Idempotently reuse an already-completed Y0 baseline (e.g. recovered after crash) and skip straight to s1_sizing.
    y0_st = str(loop_state.get("y0_status") or "").strip().upper()
    existing_y0 = _rjson(y0_rec_p)
    if (
        isinstance(existing_y0, dict)
        and bool(existing_y0)
        and y0_st in {C.Y0_READY, C.Y0_NOT_RUNNABLE}
        and (y0_st == C.Y0_NOT_RUNNABLE or _fb_ready())
        and _ledger_has_y0(cdir)
    ):
        outcome = C.S1Outcome(
            y0_st, y0_rec_p, fb_p if (y0_st == C.Y0_READY and _fb_ready()) else None
        )
        await _run_s1_sizing()
    else:
        if (
            _s1_profiler_missing(recon_p, replay_p)
            or not _last_task_session_ok(cdir, "s1_profiler")[0]
        ):
            pres = await ctx.run(C.ROLE_PROFILER, "s1_profiler", [sp], [recon_p, replay_p])
            if (
                pres.status == "COMPLETED"
                and pres.exit_code == 0
                and (pmiss := _s1_profiler_missing(recon_p, replay_p))
            ):
                p_ic = (
                    "Previous s1_profiler turn completed but missed required core keys: "
                    + "; ".join(pmiss)
                    + ". Deliver cluster_model_recon.json with a non-empty 'nodes' list "
                    "and a non-empty JSON object in workload_replay.json."
                )
                p_in = _dedup_paths([sp, *[p for p in (recon_p, replay_p) if p.exists()]])
                pres = await ctx.run(
                    C.ROLE_PROFILER,
                    "s1_profiler",
                    p_in,
                    [recon_p, replay_p],
                    ic=p_ic,
                    res=pres.session_id or None,
                    allow_same_task_followup=True,
                )
            _ok(pres, recon_p, replay_p, jdict=True, label="S1 profiler")
            if pmiss := _s1_profiler_missing(recon_p, replay_p):
                raise RuntimeError(f"S1 profiler missing required core keys: {'; '.join(pmiss)}")
        ctx.nodes = _nodes(spec, _rjson(recon_p))

        y0_outs, e_in = [y0_b / n for n in _S3_OUTS[:3]] + [lock_p, fb_p], [sp, recon_p]

        def _s1_e2e_done() -> bool:
            l_ok = lock_p.is_file() and lock_p.stat().st_size > 0
            pr = _rjson(y0_b / "boot_probe_result.json")
            md = _rjson(y0_b / "handoff_manifest.json")
            if isinstance(pr, dict) and (
                str(pr.get("y0_status") or "").upper() in {C.Y0_NOT_RUNNABLE, "BOOT_CRASH"}
                or pr.get("not_runnable") is True
                or pr.get("crashed") is True
                or pr.get("boot_failed") is True
            ):
                return l_ok
            if isinstance(md, dict) and (
                str(md.get("y0_status") or "").upper() == C.Y0_NOT_RUNNABLE
                or md.get("not_runnable") is True
            ):
                return l_ok
            return l_ok and all(p.is_file() and p.stat().st_size > 0 for p in y0_outs)

        async def _run_s1_arch() -> None:
            ok_arch, prev_arch_sid = _last_task_session_ok(cdir, "s1_architect")
            if arch_md.is_file() and arch_md.stat().st_size > 0 and ok_arch:
                if prev_arch_sid and not loop_state.setdefault("active_agent_sessions", {}).get(
                    "architect_session_id"
                ):
                    loop_state["active_agent_sessions"]["architect_session_id"] = prev_arch_sid
                return
            ain, aout = [sp, recon_p, replay_p], [arch_md, cdir / "shelved_hypotheses.json"]
            ares = await ctx.run(C.ROLE_ARCHITECT, "s1_architect", ain, aout, sess="arch")
            _ok(ares, arch_md, label="S1 architect")

        async def _run_s1_e2e() -> C.SessionResult:
            ok_e2e, prev_e2e_sid = _last_task_session_ok(cdir, "s1_e2e_y0")
            if _s1_e2e_done() and ok_e2e:
                return C.SessionResult(prev_e2e_sid, "COMPLETED", 0, 1, True, None, 0.0)
            return await ctx.run(
                C.ROLE_E2E,
                "s1_e2e_y0",
                e_in,
                y0_outs,
                ic=_P_S1,
                raw=y0_r / "client_raw",
                is_done_fn=_s1_e2e_done,
            )

        _, _, eres = await asyncio.gather(_run_s1_arch(), _run_s1_sizing(), _run_s1_e2e())
        ctx.raw = y0_r / "client_raw"
        e2e_sid = eres.session_id
        bst = _detect_s1_boot_failure(y0_b, eres, case_dir=cdir)
        if bst["needs_boot_fix"]:
            bf_in = [sp, y0_b / "boot_probe_result.json"]
            bf_out = [y0_outs[0], lock_p, fb_p]
            bkw = {
                "res": e2e_sid or None,
                "rid": f"{cdir.name}_s1_boot_fix",
                "ic": _P_BF,
                "is_done_fn": _s1_e2e_done,
            }
            fres = await ctx.run(C.ROLE_E2E, "s1_e2e_boot_fix", bf_in, bf_out, **bkw)
            if fres.session_id:
                e2e_sid = fres.session_id
            bst = _detect_s1_boot_failure(y0_b, fres, case_dir=cdir)
            if bst["status"] == "BOOT_CRASH":
                raise RuntimeError("S1 e2e boot_fix failed to recover from BOOT_CRASH")

        if bst["status"] == C.Y0_NOT_RUNNABLE:
            outcome = _finalize_y0_not_runnable()
        else:
            asha: str | None = None
            bf_applied = bool(bst["boot_fix_applied"])
            spec_base_sha = str((spec.get("target") or {}).get("base_commit") or "").strip()

            async def _audit_boot_fix_if_needed() -> None:
                nonlocal asha, bf_applied
                man_cur = _rjson(y0_b / "handoff_manifest.json", {}) or {}
                csha = str(
                    man_cur.get("commit_sha") or man_cur.get("commit_c") or spec_base_sha
                ).strip()
                if (
                    not bf_applied
                    and isinstance(bf_d := man_cur.get("boot_fix_applied"), dict)
                    and bf_d.get("applied") is True
                ):
                    bf_applied = True
                if (
                    not bf_applied
                    and spec_base_sha
                    and csha
                    and csha.lower() != spec_base_sha.lower()
                ):
                    bf_applied = True
                if not bf_applied:
                    return
                asha = None
                y0_b_root = y0_b.resolve()
                scripts_d = (
                    man_cur.get("scripts") if isinstance(man_cur.get("scripts"), dict) else {}
                )
                extra_scripts: list[Path] = []
                for raw_s in (
                    man_cur.get("launch_script"),
                    man_cur.get("bench_script"),
                    scripts_d.get("engine_launch"),
                    scripts_d.get("client_bench"),
                ):
                    if isinstance(raw_s, str) and (s_rel := raw_s.strip()):
                        rel_p = Path(s_rel)
                        if not rel_p.is_absolute():
                            cand_p = y0_b / rel_p
                            if (
                                cand_p.is_file()
                                and not cand_p.is_symlink()
                                and cand_p.resolve(strict=False).is_relative_to(y0_b_root)
                            ):
                                extra_scripts.append(cand_p)
                audit_inputs = _dedup_paths([sp, *y0_outs[:3], *extra_scripts])
                note = "Verify S1 boot_fix is minimal and semantically equivalent."
                ar_p, ar = await ctx.auditor(y0_b, csha, "s1_auditor_boot_fix", audit_inputs, note)
                ver = str(ar.get("verdict") or "").strip().upper() if isinstance(ar, dict) else ""
                if not ar_p.is_file() or not isinstance(ar, dict) or ver not in {"PASS", "REJECT"}:
                    raise RuntimeError(
                        "S1 boot_fix auditor execution failed without producing audit_receipt.json"
                    )
                bind_res = V.verify_audit_and_commit_binding(
                    y0_b, expected_commit=csha, require_receipt=True
                )
                if ver != "PASS" or not bind_res.passed:
                    msg = f"Zero-memory auditor rejected S1 boot_fix: {ar}"
                    if bind_res.violations:
                        msg = f"{msg} ({'; '.join(bind_res.violations)})"
                    raise C.GateError(_G16, msg, data={"receipt_path": str(ar_p)})
                asha = _sha256_file(ar_p)

            await _audit_boot_fix_if_needed()
            y0_rid = f"{cdir.name}_y0_formal"

            async def _run_y0_once() -> tuple[
                bool, str, dict[str, Any], C.BundleVerificationResult | None, str, Exception | None
            ]:
                if not _fb_ready():
                    loop_state["formal_run_in_flight"] = None
                    ctx.save()
                    return (
                        False,
                        "",
                        {},
                        None,
                        f"Y0 is runnable but missing required baseline accuracy file: {fb_p}",
                        None,
                    )
                try:
                    s_sha, s_man, s_vres = await ctx.formal(spec, y0_b, y0_r, y0_rid, 0, 1)
                except C.GateError as exc:
                    loop_state["formal_run_in_flight"] = None
                    ctx.save()
                    if exc.gate_code == _G03:
                        raise
                    return False, "", {}, None, str(exc), exc
                except Exception as exc:  # noqa: BLE001
                    loop_state["formal_run_in_flight"] = None
                    ctx.save()
                    return False, "", {}, None, str(exc), exc
                loop_state["formal_run_in_flight"] = None
                if not s_vres.passed:
                    ctx.save()
                    vmsg = f"Y0 formal baseline verification failed: {s_vres.violations}"
                    vexc = C.GateError(
                        s_vres.gate_code or _G15, vmsg, data={"violations": s_vres.violations}
                    )
                    return False, s_sha, s_man, s_vres, vmsg, vexc
                if not _fb_ready():
                    ctx.save()
                    return (
                        False,
                        s_sha,
                        s_man,
                        s_vres,
                        f"Y0 formal run passed but required {fb_p} is missing or empty",
                        None,
                    )
                return True, s_sha, s_man, s_vres, "", None

            def _try_reuse_valid_y0() -> tuple[
                bool, str, dict[str, Any], C.BundleVerificationResult | None
            ]:
                if not _fb_ready():
                    return False, "", {}, None
                ev = V.verify_bundle(y0_r, spec, loop_state, mode="formal_e2e", case_dir=cdir)
                if not ev.passed:
                    return False, "", {}, None
                man_cur = _rjson(y0_b / "handoff_manifest.json", {}) or {}
                exp_sha = str(man_cur.get("commit_sha") or man_cur.get("commit_c") or "").strip()
                if exp_sha and ev.commit_c and ev.commit_c.lower() != exp_sha.lower():
                    return False, "", {}, None
                return True, ev.commit_c or exp_sha, man_cur, ev

            def _y0_client_invoked() -> bool:
                craw_dir = y0_r / "client_raw"
                return (y0_r / "run_invocation.json").is_file() or (
                    craw_dir.is_dir() and any(p.is_file() for p in craw_dir.rglob("*"))
                )

            reused_ok, r_sha, r_man, r_vres = _try_reuse_valid_y0()
            first_client_invoked = False
            if reused_ok:
                y0_ok, sha, man, vres = True, r_sha, r_man, r_vres
                err1 = err2 = ""
                exc1 = exc2 = None
            elif _y0_client_invoked():
                y0_ok, sha, man, vres = False, "", {}, None
                first_client_invoked = True
                err1 = (
                    "Existing incomplete Y0 client_raw/run_invocation.json detected in y0_run; "
                    "refusing automatic second Y0 formal client invocation in S1"
                )
                err2, exc1, exc2 = err1, RuntimeError(err1), RuntimeError(err1)
            else:
                y0_ok, sha, man, vres, err1, exc1 = await _run_y0_once()
                err2, exc2 = err1, exc1
                if not y0_ok:
                    reused_ok, r_sha, r_man, r_vres = _try_reuse_valid_y0()
                    if reused_ok:
                        y0_ok, sha, man, vres = True, r_sha, r_man, r_vres
                        err1 = err2 = ""
                        exc1 = exc2 = None
                if not y0_ok:
                    first_client_invoked = _y0_client_invoked()

            if not y0_ok and first_client_invoked:
                if err2 == err1 and not err1.startswith("Existing incomplete Y0 "):
                    err2 = (
                        f"Y0 formal client was already invoked in attempt 1 ({err1}); "
                        "refusing second Y0 formal run in S1 to preserve raw evidence"
                    )
                    exc2 = (
                        exc1
                        if isinstance(exc1, (C.GateError, FileNotFoundError))
                        else RuntimeError(err2)
                    )
            elif not y0_ok:
                # Level 1 fallback: client was never invoked in attempt 1 (failed pre-client).
                # Feed failure context & logs back to same s1_e2e session, then allow the single Y0 run.
                elog_tail = _tail_elog_stderr(elog)
                fix_ic = (
                    f"S1 Y0 baseline failed before client launch on attempt 1: {err1}\n"
                    f"Engine logs dir: {elog}\n"
                    f"Fix y0_bundle scripts/handoff_manifest.json and ensure {fb_p} and {lock_p} "
                    "are valid before the single Y0 formal run."
                )
                if elog_tail:
                    fix_ic = f"{fix_ic}\n\nRecent engine stderr:\n{elog_tail}"
                fix_in = _dedup_paths(
                    [
                        sp,
                        recon_p,
                        arch_md,
                        *[
                            p
                            for p in (
                                y0_b / "handoff_manifest.json",
                                y0_b / "boot_probe_result.json",
                                elog,
                            )
                            if p.exists()
                        ],
                    ]
                )
                fix_res = await ctx.run(
                    C.ROLE_E2E,
                    "s1_e2e_y0_fix",
                    fix_in,
                    y0_outs,
                    res=e2e_sid or None,
                    rid=f"{cdir.name}_s1_e2e_y0_fix",
                    ic=fix_ic,
                    is_done_fn=_s1_e2e_done,
                )
                if fix_res.exit_code == 127:
                    raise RuntimeError(f"S1 e2e Y0 repair crashed (exit_code=127): {fix_res.error}")
                fix_failed = fix_res.status != "COMPLETED" or fix_res.exit_code != 0
                if fix_failed:
                    err2 = (
                        f"s1_e2e_y0_fix failed (status={fix_res.status}, "
                        f"exit_code={fix_res.exit_code}, error={fix_res.error}); "
                        "refusing Y0 formal run"
                    )
                    exc2 = RuntimeError(err2)
                else:
                    await _audit_boot_fix_if_needed()
                    reused_ok, r_sha, r_man, r_vres = _try_reuse_valid_y0()
                    if reused_ok:
                        y0_ok, sha, man, vres = True, r_sha, r_man, r_vres
                        err2, exc2 = "", None
                    elif _y0_client_invoked():
                        first_client_invoked = True
                        err2 = (
                            "Y0 client_raw/run_invocation.json became non-empty without valid export "
                            "during s1_e2e_y0_fix; refusing duplicate Y0 formal run"
                        )
                        exc2 = RuntimeError(err2)
                    else:
                        y0_ok, sha, man, vres, err2, exc2 = await _run_y0_once()
                        if not y0_ok:
                            reused_ok, r_sha, r_man, r_vres = _try_reuse_valid_y0()
                            if reused_ok:
                                y0_ok, sha, man, vres = True, r_sha, r_man, r_vres
                                err2, exc2 = "", None

            if not y0_ok:
                # Level 2 fallback: escalate persistent Y0 failure to s1_architect (same arch session) unless env crash (exit 127).
                if isinstance(exc2, FileNotFoundError):
                    raise RuntimeError(f"S1 Y0 failed with environment crash: {err2}") from exc2
                esc_p = cdir / "y0_escalation_decision.json"
                elog_tail = _tail_elog_stderr(elog)
                esc_hdr = (
                    "S1 Y0 baseline failed after formal client invocation in attempt 1 "
                    "(second formal run refused to preserve raw evidence)."
                    if first_client_invoked
                    else "S1 Y0 baseline failed after Level-1 s1_e2e inplace repair."
                )
                esc_ic = (
                    f"{esc_hdr}\n"
                    f"- Attempt 1 error: {err1}\n"
                    f"- Attempt 2 error: {err2}\n"
                    f"- Engine logs dir: {elog}\n"
                    f'Write `{esc_p}` with `{{"y0_status": "NOT_RUNNABLE", "reason": "..."}}` '
                    "if baseline cannot run and should proceed via Round-1 bringup "
                    "(requires existing accuracy_subset_lock.json), or update s1_architecture.md "
                    'and record `{{"y0_status": "FAILED", "reason": "..."}}`.'
                )
                if elog_tail:
                    esc_ic = f"{esc_ic}\n\nRecent engine stderr:\n{elog_tail}"
                esc_in = _dedup_paths(
                    [
                        sp,
                        recon_p,
                        replay_p,
                        arch_md,
                        *[
                            p
                            for p in (
                                y0_b / "handoff_manifest.json",
                                y0_b / "boot_probe_result.json",
                                y0_r / "run_invocation.json",
                                y0_r / "client_raw",
                                elog,
                            )
                            if p.exists()
                        ],
                    ]
                )
                esc_res = await ctx.run(
                    C.ROLE_ARCHITECT,
                    "s1_architect_y0_escalation",
                    esc_in,
                    [arch_md, esc_p],
                    sess="arch",
                    ic=esc_ic,
                )
                if esc_res.exit_code == 127:
                    raise RuntimeError(
                        f"S1 architect Y0 escalation crashed (exit_code=127): {esc_res.error}"
                    )
                esc_ok = esc_res.status == "COMPLETED" and esc_res.exit_code == 0
                esc_doc = _rjson(esc_p) if esc_ok else None
                esc_st = (
                    str(esc_doc.get("y0_status") or esc_doc.get("decision") or "").strip().upper()
                    if isinstance(esc_doc, dict)
                    else ""
                )
                arch_nr = (
                    esc_ok
                    and isinstance(esc_doc, dict)
                    and (esc_st == C.Y0_NOT_RUNNABLE or esc_doc.get("not_runnable") is True)
                )
                y0_completed = _y0_has_completed_inference(y0_r / "client_raw", spec)
                if arch_nr and not y0_completed and lock_p.is_file() and lock_p.stat().st_size > 0:
                    esc_reason = str(
                        esc_doc.get("reason") or "s1_architect ruled Y0 NOT_RUNNABLE after retry"
                    )
                    outcome = _finalize_y0_not_runnable(reason=esc_reason)
                else:
                    if not esc_ok:
                        fail_msg = (
                            f"S1 architect Y0 escalation failed "
                            f"(status={esc_res.status}, exit_code={esc_res.exit_code}, "
                            f"error={esc_res.error}); refusing NOT_RUNNABLE decision: {err2}"
                        )
                    elif arch_nr and y0_completed:
                        fail_msg = (
                            "Refusing Y0 NOT_RUNNABLE downgrade: stock engine already completed "
                            f"inference requests in {y0_r / 'client_raw'} ({err2})"
                        )
                    else:
                        fail_msg = (
                            f"S1 Y0 failed after client invocation and s1_architect escalation: {err2}"
                            if first_client_invoked
                            else f"S1 Y0 failed after s1_e2e repair and s1_architect escalation: {err2}"
                        )
                    if isinstance(exc2, C.GateError):
                        raise C.GateError(exc2.gate_code, fail_msg, data=exc2.data) from exc2
                    raise RuntimeError(fail_msg) from exc2
            else:
                assert vres is not None
                tps = float(vres.metrics.get("tok_s_per_unit", 0.0))
                sla = bool(V.evaluate_sla_tiers(vres.metrics, spec))
                op, pdc = (
                    dict(man.get("locked_operating_point") or {}),
                    vres.physical_device_count,
                )
                yrec = {"rid": y0_rid, "sha": sha, "op": op, "tps": tps, "sla": sla}
                yrec |= {"pdc": pdc, "metrics": vres.metrics}
                _commit_y0_ready(
                    cdir, loop_state, y0_rec_p, "y0_bundle", yrec, boot_fix_applied=bf_applied
                )
                lkw = {
                    "base_trunk_sha": sha,
                    "is_new_champion": sla,
                    "tps": tps,
                    "sla_satisfied": sla,
                }
                lkw |= {"metrics": vres.metrics, "acc": 1.0, "audit_sha": asha}
                ctx.ledger(
                    y0_rid,
                    "Y0_BASELINE",
                    0,
                    1,
                    sha,
                    pdc,
                    "y0_run",
                    "PASS" if bf_applied else "Y0_EXEMPT",
                    **lkw,
                )
                outcome = C.S1Outcome(C.Y0_READY, y0_rec_p, fb_p)

    if not (sz_p.is_file() and isinstance(_rjson(sz_p), dict) and bool(_rjson(sz_p))):
        raise RuntimeError(f"S1 sizing_model_state.json missing or empty: {sz_p}")
    loop_state |= {"stage": C.S2_OPTIMIZE, "s2_mode": C.S2_MODE_DEV_OPT}
    loop_state |= {"current_round": 1, "current_attempt": 1}
    ctx.save()
    return outcome


async def run_s2_wave(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    *,
    s2_mode: Literal["DEV_OPT", "DEBUG_FIX"],
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> C.S2Outcome:
    """Execute S2_OPTIMIZE with on-demand io_scribe, architect planning, wave execution, review."""
    check_stop_state(case_dir)
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    sroot = seal_root or paths.DEFAULT_SEAL_ROOT
    spec, ls = SS.load_case_spec(cdir), _load_ls(cdir)
    dpn_s = (
        _pos_int((spec.get("target") or {}).get("devices_per_node"))
        or _pos_int((spec.get("cluster") or {}).get("devices_per_node"))
        or 1
    )
    r_raw = _rjson(cdir / "cluster_model_recon.json")
    recon = (
        ({**r_raw, "devices_per_node": r_raw.get("devices_per_node") or dpn_s})
        if isinstance(r_raw, dict)
        else {"nodes": _nodes(spec), "devices_per_node": dpn_s}
    )
    pfx = f"r{round_id}_a{attempt_id}"
    rdir = cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    rdir.mkdir(parents=True, exist_ok=True)
    q_set = await _reprobe_quarantined_nodes(
        cdir, spec, ls, rroot, hooks, rdir / "reprobe_logs", sroot
    )
    if (all_n := _nodes(spec, recon)) and not [n for n in all_n if n not in q_set]:
        raise C.GateError(
            _G12, "All cluster nodes are quarantined; clean nodes and run 'rsi resume'"
        )
    ls |= {"stage": C.S2_OPTIMIZE, "s2_mode": s2_mode}
    ls |= {"current_round": round_id, "current_attempt": attempt_id}
    ctx = _Ctx(cdir, rroot, sroot, hooks, C.S2_OPTIMIZE, ls)
    wm_p, brief_p = rdir / "wave_manifest.json", rdir / "round_context_brief.md"
    rc = _collect_round_context(cdir, round_id, attempt_id, ls)
    ain = [cdir / n for n in _CORE_F]
    if (cdir / "s1_architecture.md").exists():
        ain.append(cdir / "s1_architecture.md")

    inline_a: str | None = None
    if should_invoke_io_scribe(rc.raw_ctx, rc.raw_dirs):
        sc_in = _dedup_paths(
            [*ain, *rc.failure_receipt_paths, *rc.feedback_paths, *rc.ce_paths, *rc.raw_dirs]
        )
        sc_ic_parts = [_P_SCR]
        if rc.ledger_tail:
            sc_ic_parts.append(rc.ledger_tail)
        if rc.ce_summary:
            sc_ic_parts.append(rc.ce_summary)
        sc_ic = _tail("\n\n".join(sc_ic_parts))
        sc = await ctx.run(C.ROLE_IO_SCRIBE, f"{pfx}_io_scribe", sc_in, [brief_p], ic=sc_ic)
        if _ok(sc, brief_p):
            ain = _dedup_paths([brief_p, *ain, *rc.failure_receipt_paths, *rc.ce_paths])
            inline_a = _tail(rc.ce_summary) if rc.ce_summary else None
        elif rc.ce_summary:
            budget = max(2048, C.INLINE_CONTEXT_MAX_BYTES - len(rc.ce_summary.encode("utf-8")) - 32)
            inline_a = _tail(f"{rc.ce_summary}\n\n{_tail(rc.raw_ctx, budget)}")
        else:
            inline_a = _tail(rc.raw_ctx)
    else:
        inline_a = rc.raw_ctx

    had_prev = wm_p.is_file()
    prev_mt = wm_p.stat().st_mtime_ns if had_prev else None
    at_p = f"{pfx}_architect_plan"
    ares = await ctx.run(C.ROLE_ARCHITECT, at_p, ain, [wm_p], sess="arch", ic=inline_a)
    wm = _rjson(wm_p)
    wm_ok = isinstance(wm, dict) and isinstance(wm.get("tasks"), list)
    wm_fresh = wm_ok and (not had_prev or wm_p.stat().st_mtime_ns != prev_mt)
    if ((ares.status != "COMPLETED" or ares.exit_code != 0) and not wm_fresh) or not wm_ok:
        st_s = f"(status={ares.status}, exit_code={ares.exit_code}, error={ares.error})"
        raise RuntimeError(f"S2 architect failed to produce valid wave_manifest.json {st_s}")
    if wm.get("round_intent"):
        ls["round_intent"] = str(wm["round_intent"])

    eng_repo, base_c = _resolve_engine_repo(spec, cdir, hooks), _base_commit(wm, ls, spec)
    planned_base_trunk = dict(wm["base_trunk"]) if isinstance(wm.get("base_trunk"), dict) else None
    tasks = list(wm.get("tasks") or [])
    rem: list[dict[str, Any]] = []
    all_ok: list[str] = []
    all_fail: list[str] = []
    all_to: list[str] = []
    all_ce: list[dict[str, Any]] = []
    unsched: list[str] = []
    mr_root = rdir / "module_runs"

    def _task_deliverable_verified(t: dict[str, Any]) -> tuple[bool, dict[str, Any] | None]:
        tid = str(t.get("task_id") or "").strip()
        if not tid:
            return False, None
        tdir = mr_root / tid
        wd = _rjson(tdir / "worker_result.json")
        if not isinstance(wd, dict):
            return False, None
        role = str(t.get("role") or C.ROLE_WORKER)
        wst = str(wd.get("status") or "").strip().upper()
        if role == C.ROLE_PROFILER:
            return (
                WS._verify_profiler_deliverable(
                    tdir, wd, case_dir=cdir, round_dir=rdir, repo_root=rroot
                ),
                wd,
            )
        if role == C.ROLE_WORKER:
            return (
                wst in WS._WORKER_PASS
                and V.verify_bundle(tdir, spec, ls, mode="module_bench", case_dir=cdir).passed,
                wd,
            )
        return wst in WS._WORKER_PASS, wd

    for t in tasks:
        tid = str(t.get("task_id") or "").strip()
        tst = str(t.get("status", "PENDING")).strip().upper()
        if tst == "SHELVED" or not tid:
            continue
        if tst in {"FAILED", "TIMED_OUT"}:
            rem.append(t)
            continue
        ok_prev, wd = _task_deliverable_verified(t)
        if not ok_prev:
            rem.append(t)
            continue
        # Preserve only tasks that pass real deliverable verification on same-attempt re-entry.
        role = str(t.get("role") or C.ROLE_WORKER)
        wp = mr_root / tid / "worker_result.json"
        if isinstance(wd, dict):
            ce = wd.get("counter_evidence") if role in C.COUNTER_EVIDENCE_ROLES else None
            if isinstance(ce, dict) and (
                ce.get("has_regression_or_anomaly") or ce.get("observations")
            ):
                all_ce.append({"task_id": tid, "role": role, "result_path": str(wp), **ce})
        all_ok.append(tid)

    async def _inv(**kw: Any) -> C.SessionResult:
        t, hb, cd = kw["task"], kw["heartbeat_fn"], kw["case_dir"]
        tid, doms = str(t["task_id"]), list(t.get("kb_domains") or [])
        role = str(t.get("role") or C.ROLE_WORKER)
        tdir = kw["round_dir"] / "module_runs" / tid
        if role == C.ROLE_PROFILER:
            outs = [tdir / "worker_result.json"]
            tin = [cd / "case_spec.json", wm_p]
            for opt in (cd / "cluster_model_recon.json", cd / "workload_replay.json"):
                if opt.exists():
                    tin.append(opt)
            vcmd = None
        else:
            outs = [tdir / "worker_result.json", tdir / "launch_delta.json"]
            if t.get("pixelwise_exact") is False:
                outs.append(tdir / "accuracy_min.jsonl")
            tin = [cd / "case_spec.json", wm_p, cd / "accuracy_subset_lock.json"]
            vcmd = f"python3 -m rsi verify-bundle --case {cd.name} --mode module_bench --dir {tdir}"
        kb = {"topic_files": _resolve_kb_domain_files(rroot, doms)}
        kb["entry_ids"] = list(t.get("kb_ids") or [])
        kb["queries"] = [f"python3 -m rsi kb show {d}" for d in doms]
        rkw = {"kb": kb, "rsm": False, "vcmd": vcmd, "wt": kw["worktree"]}
        rkw |= {"ic": json.dumps(t, ensure_ascii=False, indent=2), "nodes": kw["pool"].nodes}
        rkw |= {"rid": kw["run_tag"], "elog": kw["engine_log_dir"], "raw": kw["client_raw_dir"]}
        hb()
        res = await ctx.run(role, tid, tin, outs, **rkw)
        hb()
        return res

    while rem:
        check_stop_state(cdir)
        if not (pools := WS.build_node_pools(recon, rem, q_set)):
            unsched = [str(t["task_id"]) for t in rem]
            all_fail.extend(unsched)
            break
        disp = {p.task_id for p in pools}
        batch = [t for t in rem if str(t["task_id"]) in disp]
        wkw = {"invoke_fn": _inv, "quarantined_nodes": q_set, "engine_repo": eng_repo}
        wkw |= {"heartbeat_timeout_s": hooks.heartbeat_timeout_s if hooks else None}
        wkw |= {"cluster_exec_fn": hooks.cluster_exec_fn if hooks else None, "base_commit": base_c}
        wkw |= {"spec": spec, "loop_state": ls, "repo_root": rroot}
        rep = await WS.execute_wave(cdir, rdir, batch, pools, **wkw)
        all_ok.extend(rep.succeeded)
        all_fail.extend(rep.failed)
        all_to.extend(rep.timed_out)
        all_ce.extend(rep.counter_evidences)
        ls["quarantined_nodes"] = sorted(q_set)
        rem = [t for t in rem if str(t["task_id"]) not in disp]

    all_ok = list(dict.fromkeys(all_ok))
    ok_set = set(all_ok)
    sz_mres = [
        p
        for t in tasks
        if (tid := str(t.get("task_id") or "").strip()) in ok_set
        and (p := mr_root / tid / "worker_result.json").exists()
    ]
    mres = [
        p
        for t in tasks
        if (tid := str(t.get("task_id") or "").strip())
        and (p := mr_root / tid / "worker_result.json").exists()
    ]
    sz_p = cdir / "sizing_model_state.json"
    sz_extra = [
        p
        for p in (
            cdir / "e2e_ledger.jsonl",
            cdir / "y0_run/y0_record.json",
            *_prev_sizing_inputs(cdir, round_id, attempt_id),
        )
        if p.exists()
    ]
    sz_in = _dedup_paths([cdir / "case_spec.json", sz_p, *sz_extra, *sz_mres])
    sres = await ctx.run(C.ROLE_SIZING, f"{pfx}_sizing_online", sz_in, [sz_p], sess="sizing")
    _ok(sres, sz_p, jdict=True, label="S2 sizing_online")

    summary = {"succeeded": all_ok, "failed": all_fail, "timed_out": all_to}
    summary |= {"quarantined_nodes": sorted(q_set), "counter_evidences": all_ce}
    summary["unscheduled_insufficient_nodes"] = unsched
    sh_p = cdir / "shelved_hypotheses.json"
    rev_in, sic = [wm_p, sh_p, sz_p, *mres], json.dumps(summary, ensure_ascii=False, indent=2)
    at_r = f"{pfx}_architect_review"
    rres = await ctx.run(C.ROLE_ARCHITECT, at_r, rev_in, [wm_p, sh_p], sess="arch", ic=sic)
    _ok(rres, label="S2 architect_review")

    sh = _rjson(sh_p, {}) or {}
    wm_after = _rjson(wm_p, {}) or {}
    if base_c and isinstance(wm_after, dict):
        try:
            review_base_c = _base_commit(wm_after, ls, spec)
            review_base_conflict = False
        except C.GateError:
            review_base_c = None
            review_base_conflict = True
        after_bt = wm_after.get("base_trunk")
        after_bt_missing = not isinstance(after_bt, dict) or not (
            str(after_bt.get("commit") or "").strip()
            or str(after_bt.get("commit_sha") or "").strip()
        )
        if (
            review_base_conflict
            or not review_base_c
            or review_base_c.lower() != base_c.lower()
            or (planned_base_trunk is not None and after_bt_missing)
        ):
            restored_bt = dict(planned_base_trunk) if planned_base_trunk is not None else {}
            restored_bt["commit"] = base_c
            restored_bt.pop("commit_sha", None)
            wm_after["base_trunk"] = restored_bt
            _wjson(wm_p, wm_after)
    approved = V.resolve_approved_task_ids(wm_after, sh, all_ok, round_id=round_id)
    if approved:
        ls.pop("last_s2_feedback", None)
        ls["stage"] = C.S3_INTEGRATE
    else:
        reasons: list[str] = []
        if not tasks:
            reasons.append("wave_manifest.json contained no tasks")
        if not all_ok:
            reasons.append("no wave tasks passed verification")
        else:
            reasons.append(
                f"verified tasks {all_ok} were shelved or not marked APPROVED_FOR_S3 in architect_review"
            )
        if all_fail:
            reasons.append(f"failed={all_fail}")
        if all_to:
            reasons.append(f"timed_out={all_to}")
        if unsched:
            reasons.append(f"unscheduled_insufficient_nodes={unsched}")
        if q_set:
            reasons.append(f"quarantined_nodes={sorted(q_set)}")
        fb_doc = {
            "round": round_id,
            "attempt": attempt_id,
            "approved_task_ids": [],
            "reason": "; ".join(reasons),
            "succeeded": all_ok,
            "failed": all_fail,
            "timed_out": all_to,
            "unscheduled_insufficient_nodes": unsched,
            "quarantined_nodes": sorted(q_set),
            "recorded_at": _now(),
        }
        _wjson(rdir / "s2_wave_feedback.json", fb_doc)
        ls["last_s2_feedback"] = fb_doc
        ls |= {"stage": C.S2_OPTIMIZE, "current_round": round_id, "current_attempt": attempt_id + 1}
    ctx.save()
    hyps = sh.get("hypotheses") if isinstance(sh, dict) else None
    return C.S2Outcome(wm_p, approved, len(hyps) if isinstance(hyps, list) else 0)


async def run_s3_integrate_and_select(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    s2_outcome: C.S2Outcome,
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> C.S3Outcome:
    """Execute S3_INTEGRATE: merge, activation, accuracy, sizing C* -> ABBA/Sweep (NO auditor)."""
    check_stop_state(case_dir)
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    sroot = seal_root or paths.DEFAULT_SEAL_ROOT
    spec, ls = SS.load_case_spec(cdir), _load_ls(cdir)
    pfx = f"r{round_id}_a{attempt_id}"
    rdir = cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    s3_b = rdir / "s3_bundle"
    s3_log, s3_raw = s3_b / "engine_logs", s3_b / "client_raw"
    s3_log.mkdir(parents=True, exist_ok=True)
    s3_raw.mkdir(parents=True, exist_ok=True)
    wm = _rjson(s2_outcome.wave_manifest_path, {}) or {}
    eng_repo, base_c = _resolve_engine_repo(spec, cdir, hooks), _base_commit(wm, ls, spec)
    existing_wt = cdir / f"wt_{pfx}_s3_merge"
    s3_wt: Path | None = existing_wt if existing_wt.is_dir() else None
    q_set = await _reprobe_quarantined_nodes(cdir, spec, ls, rroot, hooks, s3_log, sroot)
    recon = _rjson(cdir / "cluster_model_recon.json", {}) or {}
    all_n = _nodes(spec, recon)
    anodes = [n for n in all_n if n not in q_set]
    if all_n and not anodes:
        raise C.GateError(
            _G12, "All cluster nodes are quarantined; clean nodes and run 'rsi resume'"
        )
    app_ids = s2_outcome.approved_task_ids
    sp, man_p = cdir / "case_spec.json", s3_b / "handoff_manifest.json"
    t_app = [t for t in (wm.get("tasks") or []) if str(t.get("task_id", "")) in app_ids]
    rtau = any(bool(t.get("requires_natural_tau")) for t in t_app) or None
    ak = {"mode": "s3_gate", "case_dir": cdir, "requires_natural_tau": rtau}

    def _has_c(sha: str, md: dict[str, Any]) -> bool:
        if not (eng_repo and _is_git(eng_repo)):
            return True
        rks = ("merge_worktree", "worktree", "repo_path", "engine_repo")
        extra: list[Path] = []
        for k in rks:
            if isinstance(v := md.get(k), str) and (t := v.strip()):
                p = Path(t).expanduser()
                extra.append((cdir / p).resolve() if not p.is_absolute() else p.resolve())
        sources: list[Path | None] = [s3_wt, *extra]
        return bool(sha) and _ensure_commit_in_engine_repo(eng_repo, sha, sources)

    def _try_reuse_s3_merge() -> tuple[bool, C.AccuracyGateResult | None, str]:
        if not man_p.is_file() or not (s3_b / "full_accuracy.jsonl").is_file():
            return False, None, ""
        if (s3_b / "full_accuracy.jsonl").stat().st_size <= 0:
            return False, None, ""
        if not isinstance(mman := _rjson(man_p), dict) or not mman:
            return False, None, ""
        try:
            _resolve_and_verify_bundle_scripts(s3_b, mman)
        except C.GateError:
            return False, None, ""
        mraw = mman.get("merged_task_ids")
        if (
            isinstance(mraw, list)
            and mraw
            and app_ids
            and {str(x).strip() for x in mraw if str(x).strip()} != set(app_ids)
        ):
            return False, None, ""
        m_csha = str(mman.get("commit_sha") or "").strip()
        m_cc = str(mman.get("commit_c") or "").strip()
        if m_csha and m_cc and m_csha.lower() != m_cc.lower():
            return False, None, ""
        msha = m_csha or m_cc
        if not _SHA_RE.fullmatch(msha) or not _has_c(msha, mman):
            return False, None, ""
        for t in wm.get("tasks") or []:
            tid, ps = str(t.get("task_id", "")), t.get("activation_proof")
            if (
                tid in app_ids
                and isinstance(ps, dict)
                and not V.verify_activation_proof(s3_b, ps).activated
            ):
                return False, None, ""
        acc_chk = V.verify_accuracy_gates(s3_b, spec, ls, **ak)
        return (True, acc_chk, msha) if acc_chk.passed else (False, None, "")

    reused_merge, reused_acc, reused_sha = _try_reuse_s3_merge()
    if not reused_merge and eng_repo and _is_git(eng_repo):
        p = _git(eng_repo, "rev-parse", "--verify", "HEAD^{commit}")
        head = h if (p.returncode == 0 and _SHA_RE.fullmatch(h := p.stdout.strip())) else None
        eb = base_c if (base_c and _has_sha(eng_repo, base_c)) else head
        if eb and _has_sha(eng_repo, eb):
            wkw = {"task_id": f"{pfx}_s3_merge", "base_commit": eb}
            s3_wt = WS.prepare_task_worktree(cdir, eng_repo, **wkw)
    ctx = _Ctx(cdir, rroot, sroot, hooks, C.S3_INTEGRATE, ls, s3_wt, anodes, s3_log, s3_raw)

    async def _fail(gate: str, msg: str, cat: str | None = None, tids=None) -> C.S3Outcome:
        rp = await ctx.fail(round_id, attempt_id, gate, s3_log, msg, cat, tids or app_ids)
        return C.S3Outcome(ok=False, failure_receipt_path=rp)

    async def _step(role, tid, inp, out, req_p, lbl, kw):
        res = await ctx.run(role, tid, inp, out, **kw)
        if not _ok(res, req_p, jdict=True):
            st_s = f"(status={res.status}, exit_code={res.exit_code}, error={res.error})"
            return await _fail(_G15, f"{lbl} dispatch failed {st_s}", "ABBA_FAIL")
        return None

    e2e_sid: str | None = (ls.get("active_agent_sessions") or {}).get("e2e_s3_s4_session_id")
    if reused_merge and reused_acc is not None:
        acc = reused_acc
        verified_merge_sha = reused_sha
    else:
        mctx = {"approved_task_ids": app_ids, "health_endpoints_requirement": _P_EP}
        if s3_wt:
            mctx["merge_worktree"] = str(s3_wt)
        m_in = [sp, s2_outcome.wave_manifest_path, cdir / "accuracy_subset_lock.json"]
        m_out = [s3_b / n for n in _S3_OUTS]
        mkw = {"sess": "e2e", "res": None, "rsm": False, "ic": json.dumps(mctx, ensure_ascii=False)}
        mres = await ctx.run(C.ROLE_E2E, f"{pfx}_s3_merge", m_in, m_out, **mkw)
        e2e_sid = mres.session_id
        if mres.status != "COMPLETED" or mres.exit_code != 0:
            return await _fail(
                _G13, mres.error or "S3 integration merge failed", "INTEGRATION_CONFLICT"
            )

        for t in wm.get("tasks") or []:
            tid, ps = str(t.get("task_id", "")), t.get("activation_proof")
            in_ap = tid in app_ids and isinstance(ps, dict)
            if in_ap and not (ar := V.verify_activation_proof(s3_b, ps)).activated:
                msg = ar.reason or f"activation_proof unmet for {tid}"
                return await _fail(ar.gate_code or _G13, msg, "ACTIVATION_MISSING", [tid])
        mman = _rjson(man_p, {}) or {}
        m_csha = str(mman.get("commit_sha") or "").strip()
        m_cc = str(mman.get("commit_c") or "").strip()
        if m_csha and m_cc and m_csha.lower() != m_cc.lower():
            msg = (
                f"Conflicting commit_sha ({m_csha}) and commit_c ({m_cc}) in handoff_manifest.json"
            )
            return await _fail(_G15, msg, "INTEGRATION_CONFLICT")
        msha = m_csha or m_cc
        if not _SHA_RE.fullmatch(msha) or not _has_c(msha, mman):
            msg = f"Merged commit_c {msha!r} not found in engine_repo {eng_repo}"
            return await _fail(_G15, msg, "INTEGRATION_CONFLICT")

        acc = V.verify_accuracy_gates(s3_b, spec, ls, **ak)
        if not acc.passed:
            return await _fail(
                acc.gate_code or _G14,
                "; ".join(acc.violations) or "S3 accuracy failed",
                "ACCURACY_FAIL",
            )
        verified_merge_sha = msha

    sz_rec_p = rdir / "sizing_recommendation.json"
    sz_prev = _prev_sizing_inputs(cdir, round_id, attempt_id)
    sz_in = _dedup_paths(
        [sp, cdir / "sizing_model_state.json", cdir / "e2e_ledger.jsonl", man_p, *sz_prev]
    )
    sres = await ctx.run(C.ROLE_SIZING, f"{pfx}_sizing_s3", sz_in, [sz_rec_p], sess="sizing")
    sz_rec = _rjson(sz_rec_p)
    sz_rop = sz_rec.get("recommended_operating_point") if isinstance(sz_rec, dict) else None
    sz_c = (
        _pos_int(
            sz_rop.get("concurrency_c_star")
            if isinstance(sz_rop, dict) and sz_rop.get("concurrency_c_star") is not None
            else (
                sz_rop.get("concurrency")
                if isinstance(sz_rop, dict)
                else (
                    sz_rec.get("concurrency_c_star")
                    if sz_rec.get("concurrency_c_star") is not None
                    else (
                        sz_rec.get("recommended_concurrency")
                        if sz_rec.get("recommended_concurrency") is not None
                        else sz_rec.get("concurrency")
                    )
                )
            )
        )
        if isinstance(sz_rec, dict)
        else None
    )
    if not _ok(sres, sz_rec_p, jdict=True) or sz_c is None:
        ls["stage"] = C.S3_INTEGRATE
        ls["current_round"] = round_id
        ls["current_attempt"] = attempt_id
        ctx.save()
        raise RuntimeError(
            f"S3 sizing dispatch failed; s3_bundle preserved for retry "
            f"(status={sres.status}, exit_code={sres.exit_code}, error={sres.error})"
        )
    assert isinstance(sz_rec, dict)
    y0_st, abba_p = str(ls.get("y0_status") or ""), s3_b / "abba_verdict.json"
    ic_a = _P_ABBA_NR if y0_st == C.Y0_NOT_RUNNABLE else _P_ABBA
    ab_in, ab_kw, ab_t = (
        [sp, sz_rec_p, man_p],
        {"res": e2e_sid, "ic": ic_a},
        f"{pfx}_s3_abba",
    )
    if err := await _step(C.ROLE_E2E, ab_t, ab_in, [abba_p, man_p], abba_p, "S3 ABBA", ab_kw):
        return err

    av = _rjson(abba_p, {}) or {}
    bench = spec.get("benchmark") if isinstance(spec.get("benchmark"), dict) else {}
    slat = bench.get("sla_tiers") if "sla_tiers" in bench else spec.get("sla_tiers")
    rkw: dict[str, Any] = {
        "sla_tiers": slat if isinstance(slat, (list, dict)) else None,
        "y0_status": y0_st,
    }
    rec = reconcile_sizing_in_s3(sz_rec, av, av.get("narrow_sweep_results"), **rkw)
    has_sweep_pts = isinstance(av.get("narrow_sweep_results"), list) and bool(
        av.get("narrow_sweep_results")
    )
    if rec["sweep_triggered"] and (not rec["ok"] or not has_sweep_pts):
        prev_abba_pts = [
            dict(pt)
            for pt in (rec.get("probed_points") or [])
            if isinstance(pt, dict)
            and pt.get("point_role") == "abba"
            and (_pos_int(pt.get("concurrency")) or 0) > 0
            and (_ffloat(pt.get("tok_s_per_unit")) or 0.0) > 0.0
        ]
        sw_kw = {"res": e2e_sid, "ic": _P_SWEEP, "rid": f"{cdir.name}_{pfx}_s3_sweep"}
        sw_in, sw_t, sw_out = [sp, sz_rec_p, abba_p], f"{pfx}_s3_narrow_sweep", [abba_p, man_p]
        if err := await _step(C.ROLE_E2E, sw_t, sw_in, sw_out, abba_p, "S3 narrow sweep", sw_kw):
            return err
        av = _rjson(abba_p, {}) or {}
        sw_raw = av.get("narrow_sweep_results")
        combined_pts = [*prev_abba_pts, *(list(sw_raw) if isinstance(sw_raw, list) else [])]
        rec = reconcile_sizing_in_s3(sz_rec, av, combined_pts or None, **rkw)

    if rec["sweep_triggered"]:
        _record_sizing_calibration_feedback(cdir, round_id, attempt_id, rec)
    if not rec["ok"]:
        return await _fail(
            _G15, "ABBA and narrow Sweep found no SLA-compliant operating point", "ABBA_FAIL"
        )

    man = _rjson(man_p, {}) or {}
    final_csha = str(man.get("commit_sha") or "").strip()
    final_cc = str(man.get("commit_c") or "").strip()
    if final_csha and final_cc and final_csha.lower() != final_cc.lower():
        msg = (
            "handoff_manifest commit_sha mutated during S3 selection: "
            f"commit_sha={final_csha} != commit_c={final_cc}"
        )
        return await _fail(_G15, msg, "INTEGRATION_CONFLICT")
    final_sha = final_csha or final_cc
    if final_sha.lower() != verified_merge_sha.lower():
        msg = (
            "handoff_manifest commit_sha mutated during S3 selection: "
            f"{final_sha} != {verified_merge_sha}"
        )
        return await _fail(_G15, msg, "INTEGRATION_CONFLICT")
    lop = dict(man.get("locked_operating_point") or {})
    rop = r if isinstance(r := sz_rec.get("recommended_operating_point"), dict) else {}
    scfg = sc if isinstance(sc := rec.get("selected_config"), dict) else _op_cfg(av, rop)
    sel_c = rec["selected_concurrency"]
    lop |= {"candidate_concurrency": sel_c, "concurrency": sel_c}
    lop["selection_method"] = rec["selection_method"]
    lop["pool_config"] = scfg.get("pool_config", dict(rop.get("pool_config") or {}))
    for k in ("split_config", "topology"):
        if k in scfg:
            lop[k] = scfg[k]
        else:
            lop.pop(k, None)
    _wjson(man_p, man | {"locked_operating_point": lop})
    # Preserve original measured `concurrency` in abba_verdict.json; store chosen point separately.
    av |= {
        "selection_method": rec["selection_method"],
        "sweep_triggered": rec["sweep_triggered"],
        "selected_concurrency": sel_c,
        "selected_operating_point": dict(lop),
        "selected_pool_config": lop["pool_config"],
        "probed_points": rec["probed_points"],
        "sizing_error_pct": rec["sizing_error_pct"],
        "signed_error_pct": rec.get("signed_error_pct"),
        "observed_at_c_star_tok_s_per_unit": rec.get("observed_at_c_star_tok_s_per_unit"),
        "accuracy_score": float(acc.cand_acc),
        "passed": True,
    }
    if av.get("concurrency") is None and rec.get("measured_concurrency") is not None:
        av["concurrency"] = rec["measured_concurrency"]
    if str(av.get("verdict") or "").strip().upper() in {"FAIL", "REJECT"}:
        av["verdict"] = "PASS"
    if av.get("pool_config") is None:
        av["pool_config"] = lop["pool_config"]
    av |= {k: lop[k] for k in ("split_config", "topology") if k in lop}
    if y0_st == C.Y0_NOT_RUNNABLE:
        av["baseline_comparison_mode"] = "candidate_only_not_runnable"
        for k in ("gain_pct", "relative_gain_pct", "baseline_tok_s_per_unit"):
            av.pop(k, None)
    _wjson(abba_p, av)

    gres = V.verify_bundle(s3_b, spec, ls, mode="s3_gate", case_dir=cdir)
    if not gres.passed:
        return await _fail(gres.gate_code or _G15, "; ".join(gres.violations) or "s3_gate failed")
    sha = gres.commit_c or final_sha
    if sha.lower() != verified_merge_sha.lower():
        msg = (
            "handoff_manifest commit_sha mutated during S3 selection: "
            f"{sha} != {verified_merge_sha}"
        )
        return await _fail(_G15, msg, "INTEGRATION_CONFLICT")
    if not _has_c(sha, man):
        msg = f"Final S3 commit_c {sha!r} not found in engine_repo {eng_repo}"
        return await _fail(_G15, msg, "INTEGRATION_CONFLICT")
    ls["stage"] = C.S4_FORMAL
    bks = ("recommended_concurrency", "abba_verified", "sweep_triggered", "probed_points")
    bks += ("selected_concurrency", "sizing_error_pct")
    ctx.save(s3_rec={k: rec[k] for k in bks})
    return C.S3Outcome(True, s3_b, sha, lop)


def _collect_s4_activation_proofs(
    rdir: Path,
    wm: dict[str, Any],
    sh: dict[str, Any],
    man: dict[str, Any],
    round_id: int,
) -> tuple[list[dict[str, Any]], dict[str, set[str]]]:
    """Collect activation_proof specs for approved/merged tasks to check S4 forbidden_fallbacks."""
    approved_ids = V.resolve_approved_task_ids(wm, sh, round_id=round_id) if wm else []
    if not approved_ids and isinstance(man, dict):
        raw_m = man.get("merged_task_ids") if "merged_task_ids" in man else man.get("merged_tasks")
        if isinstance(raw_m, list):
            approved_ids = [s for x in raw_m if isinstance(x, str) and (s := x.strip())]
    approved_set = set(approved_ids)
    proofs: list[dict[str, Any]] = []
    seen: set[str] = set()
    fb_to_tids: dict[str, set[str]] = {}

    def _add_proofs(src: Any, tid: str | None = None) -> None:
        if not isinstance(src, dict):
            return
        plist = src.get("activation_proofs")
        cands = [src.get("activation_proof"), *(plist if isinstance(plist, list) else ())]
        for ps in cands:
            if not isinstance(ps, dict):
                continue
            if tid and isinstance(raw_fbs := ps.get("forbidden_fallbacks"), list):
                for raw_fb in raw_fbs:
                    if isinstance(raw_fb, str) and (fb := raw_fb.strip()):
                        fb_to_tids.setdefault(fb, set()).add(tid)
            key = json.dumps(ps, sort_keys=True, ensure_ascii=False)
            if key not in seen:
                seen.add(key)
                proofs.append(ps)

    for task in wm.get("tasks") or ():
        if not isinstance(task, dict):
            continue
        tid = str(task.get("task_id") or "").strip()
        if not tid or tid not in approved_set:
            continue
        _add_proofs(task, tid)
        wr = _rjson(rdir / "module_runs" / tid / "worker_result.json")
        _add_proofs(wr, tid)
    _add_proofs(man)
    return proofs, fb_to_tids


async def run_formal_bench(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    s3_bundle_dir: Path,
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> C.FormalOutcome:
    """Execute S4_FORMAL: 6-step pure-Python zero-cache run, ledger append, post-run auditor."""
    check_stop_state(case_dir)
    cdir, bdir = Path(case_dir).resolve(), Path(s3_bundle_dir).resolve()
    rroot = (repo_root or _repo_root_default()).resolve()
    sroot = seal_root or paths.DEFAULT_SEAL_ROOT
    spec, ls = SS.load_case_spec(cdir), _load_ls(cdir)
    ctx = _Ctx(cdir, rroot, sroot, hooks, C.S4_FORMAL, ls)
    rdir = cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    s4_r, s4_log = rdir / "s4_run", rdir / "s4_run/engine_logs"
    rid = f"{cdir.name}_r{round_id}_a{attempt_id}_s4"
    s4_log.mkdir(parents=True, exist_ok=True)

    async def _fail(
        gate: str, msg: str, cat: str, tids: list[str] | None = None
    ) -> C.FormalOutcome:
        ls["formal_run_in_flight"] = None
        ctx.save()
        await ctx.fail(round_id, attempt_id, gate, s4_log, msg, cat, tids=tids)
        return C.FormalOutcome(audit_verdict="CRASHED")

    inf = ls.get("formal_run_in_flight")
    is_aw = isinstance(inf, dict) and str(inf.get("phase") or "").upper() == "AWAITING_AUDIT"
    await_ok = is_aw and inf.get("round") == round_id and inf.get("attempt") == attempt_id
    sha, man, vres = "", {}, None
    can_res = not _ledger_has_final(cdir, rid) and (
        await_ok or (s4_r / "client_raw").is_dir() or (s4_r / "audit_receipt.json").is_file()
    )
    if can_res and (cv := V.verify_formal_measurement_only(s4_r, spec)).passed:
        man = _rjson(bdir / "handoff_manifest.json", {}) or {}
        man_sha = str(man.get("commit_sha") or man.get("commit_c") or "").strip()
        inf_sha = str(inf.get("commit_c") or "").strip() if isinstance(inf, dict) else ""
        if man_sha and cv.commit_c and cv.commit_c.lower() != man_sha.lower():
            raise C.GateError(
                _G15,
                "Completed S4 run commit_c conflicts with current s3_bundle "
                "handoff_manifest commit_sha; preserving existing s4_run artifacts",
                data={
                    "s4_commit_c": cv.commit_c,
                    "manifest_commit_sha": man_sha,
                    "run_dir": str(s4_r),
                },
            )
        sha, vres = cv.commit_c or man_sha or inf_sha, cv
    if vres is None:
        try:
            sha, man, vres = await ctx.formal(spec, bdir, s4_r, rid, round_id, attempt_id)
        except C.GateError as exc:
            if exc.gate_code == _G03:
                ls["formal_run_in_flight"] = None
                ctx.save()
                raise
            return await _fail(exc.gate_code, exc.detail, "FORMAL_CONTRACT_FAIL")
        except Exception as exc:  # noqa: BLE001
            return await _fail(_G15, f"S4 formal benchmark crashed: {exc}", "RUNTIME_CRASH")
        if not vres.passed:
            msg = "; ".join(vres.violations) or "formal_e2e contract check failed"
            return await _fail(vres.gate_code or _G15, msg, "FORMAL_CONTRACT_FAIL")

    wm = _rjson(rdir / "wave_manifest.json", {}) or {}
    sh = _rjson(cdir / "shelved_hypotheses.json", {}) or {}
    s4_proofs, fb_to_tids = _collect_s4_activation_proofs(rdir, wm, sh, man, round_id)
    if s4_proofs:
        fb_res = V.check_forbidden_fallbacks_only(s4_r, s4_proofs)
        if not fb_res.activated:
            suspected = sorted(
                {tid for fb in fb_res.matched_fallbacks for tid in fb_to_tids.get(fb, ())}
            )
            msg = (
                fb_res.reason
                or f"Forbidden fallback(s) triggered in S4 formal run: {fb_res.matched_fallbacks}"
            )
            return await _fail(_G13, msg, "ACTIVATION_MISSING", tids=suspected or None)

    idoc = dict(ls.get("formal_run_in_flight") or {})
    rrel, brel = str(s4_r.relative_to(cdir)), str(bdir.relative_to(cdir))
    m_at = idoc.get("measurement_completed_at") or _now()
    fl = _in_flight("s4", rid, rid, round_id, attempt_id, rrel, brel, sha, phase="AWAITING_AUDIT")
    ls["formal_run_in_flight"] = idoc | fl | {"measurement_completed_at": m_at}
    ctx.save()

    b_ns = ("handoff_manifest.json", "full_accuracy.jsonl", "abba_verdict.json")
    r_ns = ("meta_and_git.json", "run_invocation.json", "pre_score_cache_zero.json")
    aud_in = [cdir / "case_spec.json", *(bdir / n for n in b_ns), *(s4_r / n for n in r_ns)]
    aud_in.extend([s4_r / "client_raw", s4_log])
    note = f"Independent zero-memory post-run audit for commit_c={sha}."
    ar_p, ar = await ctx.auditor(s4_r, sha, f"r{round_id}_a{attempt_id}_auditor", aud_in, note)
    raw_verdict = str(ar.get("verdict") or "").strip().upper() if isinstance(ar, dict) else ""
    if not ar_p.is_file() or not isinstance(ar, dict) or raw_verdict not in {"PASS", "REJECT"}:
        if ar_p.exists() or ar_p.is_symlink():
            os.replace(ar_p, s4_r / "audit_receipt.invalid.json")
        ls["stage"] = C.S4_FORMAL
        ls["formal_run_in_flight"] = idoc | fl | {"measurement_completed_at": m_at}
        ctx.save()
        raise RuntimeError(
            "S4 auditor execution failed without producing audit_receipt.json; "
            "formal run preserved in AWAITING_AUDIT"
        )
    rsha = str(ar.get("commit_c") or ar.get("commit_sha") or "").strip()
    rver = raw_verdict
    bound = bool(rsha) and rsha.lower() == sha.lower()
    ares = V.verify_audit_and_commit_binding(s4_r, expected_commit=sha, require_receipt=True)
    non_verdict_v = [x for x in ares.violations if not x.startswith("auditor verdict ")]
    files_ok = ares.passed if rver == "PASS" else (len(non_verdict_v) == 0)
    files_reason = "; ".join(ares.violations if rver == "PASS" else non_verdict_v)
    aok = rver == "PASS" and bound and ares.passed
    if aok:
        cv_post = V.verify_formal_measurement_only(s4_r, spec)
        if cv_post.passed:
            vres = cv_post
        else:
            aok = False
            files_ok = False
            post_reason = "; ".join(cv_post.violations) or "audited formal measurement check failed"
            files_reason = f"{files_reason}; {post_reason}" if files_reason else post_reason
    notes = ""
    for nk in ("notes_excerpt", "notes", "rejection_reason", "reason"):
        if isinstance(nv := ar.get(nk), str) and nv.strip():
            notes = nv.strip()
            break
    tps = float(vres.metrics.get("tok_s_per_unit", 0.0))
    sla = bool(V.evaluate_sla_tiers(vres.metrics, spec))
    lop = dict(man.get("locked_operating_point") or {})
    if (vc := _pos_int(vres.metrics.get("concurrency"), rnd=True)) is not None:
        lop["concurrency"] = lop["candidate_concurrency"] = vc
    acc_g = V.verify_accuracy_gates(bdir, spec, ls, mode="s3_gate", case_dir=cdir)
    pch = ls.get("best_champion")
    cand_rec = {"operating_point": lop, "tok_s_per_unit": tps, "sla_satisfied": sla}
    no_prev = not isinstance(pch, dict) or pch.get("tok_s_per_unit") is None
    beats = no_prev or reconcile_champion_comparison(pch, cand_rec)["candidate_beats_baseline"]
    new_ch, lsha = bool(aok and sla and beats), ""
    if not _ledger_has_final(cdir, rid):
        bsha = _base_commit(wm, ls, spec)
        lkw = {"base_trunk_sha": bsha, "is_new_champion": new_ch, "tps": tps, "sla_satisfied": sla}
        lkw |= {"metrics": vres.metrics, "acc": float(acc_g.cand_acc) if acc_g.passed else 0.0}
        lkw["audit_sha"] = _sha256_file(ar_p) if ar_p.exists() else None
        if not aok and notes:
            lkw["notes_excerpt"] = notes
        et, verd = ("S4_FORMAL_PASS", "PASS") if aok else ("S4_FORMAL_REJECTED", "REJECT")
        pdc = vres.physical_device_count
        lsha = ctx.ledger(rid, et, round_id, attempt_id, sha, pdc, rrel, verd, **lkw)
    ls["formal_run_in_flight"] = None
    if not aok:
        ctx.save()
        msg = (
            f"Auditor rejected S4 formal run "
            f"(verdict={rver}, commit_bound_ok={bound}, files_sha256_ok={files_ok})"
        )
        if files_reason and notes:
            msg = f"{msg}: {files_reason}; {notes}"
        elif files_reason:
            msg = f"{msg}: {files_reason}"
        elif notes:
            msg = f"{msg}: {notes}"
        extra_ev = [ar_p] if ar_p.exists() else []
        await ctx.fail(
            round_id,
            attempt_id,
            _G16,
            s4_log,
            msg,
            "AUDITOR_REJECT",
            extra_evidence_paths=extra_ev,
        )
        return C.FormalOutcome(lsha, "REJECT", False, False)

    fb_l, fb_p, fa_p = False, cdir / "accuracy/frozen_base.jsonl", bdir / "full_accuracy.jsonl"
    if ls.get("y0_status") == C.Y0_NOT_RUNNABLE:
        if not fb_p.exists() and fa_p.exists():
            fb_p.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(fa_p, fb_p)
            fb_l = True
        if fb_p.is_file():
            ls["y0_status"] = C.Y0_READY
    ts = _now()
    ls["working_trunk"] = _ptr(sha, brel, lop, tps, ts, source_round=round_id)
    if new_ch:
        ls["best_champion"] = _ptr(sha, brel, lop, tps, ts, ledger_run_id=rid)
    ls["active_failure_receipt"] = dict(_NO_FAIL)
    ls.setdefault("active_agent_sessions", {})["e2e_s3_s4_session_id"] = None
    ls |= {"stage": C.S2_OPTIMIZE, "s2_mode": C.S2_MODE_DEV_OPT}
    ls |= {"current_round": round_id + 1, "current_attempt": 1}
    ctx.save(extra=[str(ar_p.relative_to(cdir))] if ar_p.exists() else None)
    return C.FormalOutcome(lsha, "PASS", new_ch, fb_l)


async def _default_remote_probe(
    nodes,
    rtag,
    rroot: Path,
    spec,
    cdir: Path,
    elog: Path,
    *,
    timeout_s: float = 60.0,
) -> dict[str, Any]:
    unknown: dict[str, Any] = {"probe_succeeded": False, "alive": None, "healthy": False}
    tool = rroot / "tools/managed_cluster_exec.py"
    if not tool.exists() or not nodes:
        return unknown
    eff_to = max(1.0, float(timeout_s))
    argv = [sys.executable, str(tool), "--probe-only", "--nodes", ",".join(nodes)]
    argv += ["--run-tag", rtag, "--case-id", cdir.name, "--timeout-s", f"{eff_to:.1f}"]
    cl = spec.get("cluster") if isinstance(spec, dict) else None
    ap = ""
    if isinstance(cl, dict):
        ap = str(cl.get("active_probe_cmd") or cl.get("run_active_probe_cmd") or "").strip()
    if ap:
        argv.extend(["--active-probe-cmd", ap])
    okw = {"spec": spec, "case_dir": cdir, "engine_log_dir": elog}
    cfg_p, jt, pc, ct, _ = WS._resolve_cluster_exec_options(**okw)
    opts = (("--config", str(cfg_p) if cfg_p else None), ("--jump-cmd-template", jt))
    for fl, val in (*opts, ("--idle-probe-cmd", pc), ("--cleanup-cmd-template", ct)):
        if val:
            argv.extend([fl, val])
    pipe = asyncio.subprocess.PIPE
    proc: asyncio.subprocess.Process | None = None
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv, stdout=pipe, stderr=pipe, start_new_session=True
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=eff_to + 5.0)
    except asyncio.CancelledError:
        if proc is not None:
            await _terminate_process_group(proc)
        raise
    except (TimeoutError, OSError, ValueError, RuntimeError):
        if proc is not None:
            await _terminate_process_group(proc)
        return unknown
    if proc.returncode != 0:
        return unknown
    raw = out.decode("utf-8", errors="replace").strip()
    if not raw:
        return unknown
    try:
        d = json.loads(raw)
    except json.JSONDecodeError:
        return unknown
    if not isinstance(d, dict) or d.get("probe_succeeded") is not True:
        return unknown
    return {
        "probe_succeeded": True,
        "alive": bool(d.get("run_active", False)),
        "healthy": bool(d.get("healthy", True)),
        "all_devices_clean": bool(d.get("all_devices_clean", False)),
        "postrun_devices": d.get("postrun_devices") or [],
    }


async def _reconcile_interrupted_formal_run_async(
    case_dir: Path,
    spec: dict[str, Any],
    ls: dict[str, Any],
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
    probe_timeout_s: float = 30.0,
) -> Literal[
    "NOOP",
    "REATTACHED",
    "PROBE_UNKNOWN",
    "RECOVERED_FROM_RAW",
    "ROLLED_BACK_TO_DEBUG_FIX",
]:
    if not isinstance(inf := ls.get("formal_run_in_flight"), dict):
        return "NOOP"
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    sroot, inst = seal_root or paths.DEFAULT_SEAL_ROOT, str(ls["case_instance_id"])
    rrel = str(inf.get("run_dir") or "")
    rdir, rtag = (cdir / rrel).resolve(), str(inf.get("run_tag") or inf.get("run_id") or "")
    rid, nodes = str(inf.get("run_id") or rtag), list(inf.get("nodes") or _nodes(spec))
    r_raw, a_raw = inf.get("round"), inf.get("attempt")
    rnd = int(r_raw if r_raw is not None else (ls.get("current_round") or 0))
    att = int(a_raw if a_raw is not None else (ls.get("current_attempt") or 1))
    sha, phase = inf.get("commit_c"), str(inf.get("phase") or "").upper()
    kind = str(inf.get("kind") or "").strip().lower()
    if kind in ("s4", "y0"):
        is_s4 = kind == "s4"
    else:
        is_s4 = rnd >= 1 or ls.get("stage") == C.S4_FORMAL or rdir.name == "s4_run"

    if rid and _ledger_has_final(cdir, rid):
        ls["formal_run_in_flight"] = None
        _save_seal(cdir, ls, sroot)
        return "NOOP"
    if phase == "AWAITING_AUDIT":
        vc = V.verify_formal_measurement_only(rdir, spec)
        if vc.passed:
            if is_s4:
                ls["stage"] = C.S4_FORMAL
            upd = {"phase": "AWAITING_AUDIT"} | ({"commit_c": vc.commit_c} if vc.commit_c else {})
            ls["formal_run_in_flight"] = inf | upd
            _save_seal(cdir, ls, sroot)
            return "RECOVERED_FROM_RAW"

    eff_probe_to = min(max(float(probe_timeout_s), 0.1), 60.0)
    try:
        if hooks and hooks.remote_probe_fn:
            pkw = {"case_dir": cdir, "run_dir": rdir, "run_tag": rtag}
            coro = _maybe_await(hooks.remote_probe_fn(**pkw, nodes=nodes, in_flight=inf))
        else:
            coro = _default_remote_probe(
                nodes, rtag, rroot, spec, cdir, rdir / "engine_logs", timeout_s=eff_probe_to
            )
        pres = await asyncio.wait_for(coro, timeout=eff_probe_to)
    except TimeoutError:
        pres = {"probe_succeeded": False, "alive": None, "healthy": False, "timed_out": True}
    probe_ok = isinstance(pres, dict) and pres.get("probe_succeeded") is not False
    if probe_ok and pres.get("alive") is True and pres.get("healthy", True) is not False:
        if callable(wf := pres.get("wait_fn")):
            await _maybe_await(wf())
        return "REATTACHED"

    if (rent := V.recover_uncommitted_export(rdir, cdir, spec, ls)) is not None:
        if is_s4:
            ls["stage"] = C.S4_FORMAL
            m_at = inf.get("measurement_completed_at") or _now()
            bpath, rsha = str(inf.get("bundle_dir") or ""), rent.get("commit_sha") or sha
            fl = _in_flight("s4", rid, rtag, rnd, att, rrel, bpath, rsha, phase="AWAITING_AUDIT")
            ls["formal_run_in_flight"] = inf | fl | {"measurement_completed_at": m_at}
            _save_seal(cdir, ls, sroot)
            return "RECOVERED_FROM_RAW"
        rent.update(entry_type="Y0_BASELINE", round=0, recovered_from_raw=True)
        _aledger(cdir, sroot, inst, rent)
        rmet = dict(rent["formal_metrics"]) if isinstance(rent.get("formal_metrics"), dict) else {}
        rinv = _rjson(rdir / "run_invocation.json", {}) or {}
        rop = dict(rinv.get("locked_operating_point") or {})
        yp, bpath = rdir / "y0_record.json", str(inf.get("bundle_dir") or "y0_bundle")
        r_rid, r_sha = str(rent.get("run_id") or rid), str(rent.get("commit_sha") or sha or "")
        yrec = {
            "rid": r_rid,
            "sha": r_sha,
            "op": rop,
            "tps": float(rent.get("tok_s_per_unit") or 0.0),
        }
        yrec |= {"sla": bool(rent.get("sla_satisfied")), "metrics": rmet}
        yrec["pdc"] = int(rent.get("physical_device_count") or _pdc(spec))
        ykw = {"write_rec": not yp.exists(), "recovered_from_raw": True}
        _commit_y0_ready(cdir, ls, yp, bpath, yrec, **ykw)
        ls["formal_run_in_flight"] = None
        if (cdir / "sizing_model_state.json").is_file():
            ls |= {"stage": C.S2_OPTIMIZE, "s2_mode": C.S2_MODE_DEV_OPT}
            ls |= {"current_round": 1, "current_attempt": 1}
        else:
            ls |= {"stage": C.S1_PREPARE, "current_round": 0, "current_attempt": 1}
        _save_seal(cdir, ls, sroot)
        return "RECOVERED_FROM_RAW"

    if not probe_ok:
        return "PROBE_UNKNOWN"

    elog = rdir / "engine_logs"
    elog.mkdir(parents=True, exist_ok=True)
    await _clean_nodes(cdir, spec, ls, nodes, rtag, elog, rroot, hooks)
    et = "INTERRUPTED_INCOMPLETE"
    _write_ledger(cdir, sroot, inst, rid, et, rnd, att, sha, _pdc(spec), rrel, et, status=et)
    ls["formal_run_in_flight"] = None
    if not is_s4:
        ls |= {"stage": C.S1_PREPARE, "current_round": 0, "current_attempt": 1}
        _save_seal(cdir, ls, sroot)
        return "ROLLED_BACK_TO_DEBUG_FIX"
    _save_seal(cdir, ls, sroot)
    ctx = _Ctx(cdir, rroot, sroot, hooks, C.S4_FORMAL, ls)
    msg = "Interrupted formal benchmark exited with incomplete raw export"
    await ctx.fail(rnd, att, _G15, elog, msg, "RUNTIME_CRASH")
    return "ROLLED_BACK_TO_DEBUG_FIX"


_reconcile_async = _reconcile_interrupted_formal_run_async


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
    """Reconcile interrupted formal runs (async `(case, spec, ls)` or sync `(case, repo, seal)`)."""
    rkw = {"hooks": hooks, "probe_timeout_s": probe_timeout_s}
    a, b = spec_or_repo_root, loop_state_or_seal_root
    if isinstance(a, (Path, str)) and isinstance(b, (Path, str)):
        cdir, rr, sr = Path(case_dir).resolve(), Path(a).resolve(), Path(b).resolve()
        rkw |= {"repo_root": rr, "seal_root": sr}
        return asyncio.run(
            _reconcile_interrupted_formal_run_async(
                cdir, SS.load_case_spec(cdir), _load_ls(cdir), **rkw
            )
        )
    rkw |= {"repo_root": repo_root, "seal_root": seal_root}
    return _reconcile_interrupted_formal_run_async(case_dir, a, b, **rkw)  # type: ignore[arg-type]


_reconcile_interrupted_formal_run = reconcile_interrupted_formal_run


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
    extra_evidence_paths: Sequence[Path] | None = None,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
) -> Path:
    """Sole rollback funnel: write `failure_receipt.json` and transition to S2_OPTIMIZE (DEBUG_FIX)."""
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    sroot, ldir = seal_root or paths.DEFAULT_SEAL_ROOT, Path(raw_log_dir).resolve()
    pfx = f"r{round_id}_a{attempt_id}"
    rdir = cdir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"
    rdir.mkdir(parents=True, exist_ok=True)
    rcpt_p, brief_p = rdir / "failure_receipt.json", rdir / "round_context_brief.md"
    extra_ps = _dedup_paths(
        [Path(p).resolve() for p in (extra_evidence_paths or ()) if Path(p).exists()]
    )
    ls = _load_ls(cdir)
    ctx = _Ctx(cdir, rroot, sroot, hooks, failed_stage, ls)
    distilled, brief_ok = error_summary, False
    if should_invoke_io_scribe(error_summary, [ldir]):
        ic = f"Summarize failure logs for {failed_stage} ({gate_code}): {error_summary}"
        skw = {"ic": ic, "s2_mode": C.S2_MODE_DEBUG_FIX}
        sc_in = _dedup_paths([ldir, *extra_ps])
        sc = await ctx.run(C.ROLE_IO_SCRIBE, f"{pfx}_failure_scribe", sc_in, [brief_p], **skw)
        if _ok(sc, brief_p):
            distilled = brief_p.read_text("utf-8")
            if error_summary and error_summary not in distilled:
                distilled = f"{error_summary}\n\n{distilled}"
            brief_ok = True
        else:
            distilled = _tail(error_summary)

    def _rel_ev(p: Path) -> str:
        return str(p.relative_to(cdir)) if p.is_relative_to(cdir) else str(p)

    ev_ps = _dedup_paths([ldir, *([brief_p] if brief_ok else []), *extra_ps])
    ev_strs = [_rel_ev(p) for p in ev_ps if p.exists()]
    audit_ev = next((_rel_ev(p) for p in extra_ps if p.name == "audit_receipt.json"), None)

    if hooks and hooks.backend_runner:
        fin = _dedup_paths([ldir, *extra_ps, *([brief_p] if brief_ok else [])])
        rid_e2e = ls.get("active_agent_sessions", {}).get("e2e_s3_s4_session_id")
        ek = {"ic": _tail(distilled), "res": rid_e2e, "s2_mode": C.S2_MODE_DEBUG_FIX}
        await ctx.run(C.ROLE_E2E, f"{pfx}_failure_receipt", fin, [rcpt_p], **ek)

    if rcpt_p.exists() and isinstance(existing_doc := _rjson(rcpt_p), dict):
        merged_ev = list(dict.fromkeys([*(existing_doc.get("evidence_paths") or []), *ev_strs]))
        changed = merged_ev != (existing_doc.get("evidence_paths") or [])
        if merged_ev:
            existing_doc["evidence_paths"] = merged_ev
        if audit_ev and not existing_doc.get("audit_receipt_path"):
            existing_doc["audit_receipt_path"] = audit_ev
            changed = True
        if error_summary and error_summary not in str(
            existing_doc.get("recommended_debug_focus") or ""
        ):
            prev_focus = str(existing_doc.get("recommended_debug_focus") or "").strip()
            existing_doc["recommended_debug_focus"] = (
                f"{error_summary}\n{prev_focus}" if prev_focus else error_summary
            )
            changed = True
        if changed:
            _wjson(rcpt_p, existing_doc)
    else:
        cat_map = {_G13: "ACTIVATION_MISSING", _G14: "ACCURACY_FAIL", _G16: "AUDITOR_REJECT"}
        cat_map[_G15] = "FORMAL_CONTRACT_FAIL" if failed_stage == C.S4_FORMAL else "ABBA_FAIL"
        def_cat = "INTEGRATION_CONFLICT" if failed_stage == C.S3_INTEGRATE else "RUNTIME_CRASH"
        fcat = failure_category or cat_map.get(gate_code or "", def_cat)
        doc: dict[str, Any] = {"schema_version": "rsi.failure_receipt.v1", "case_id": cdir.name}
        doc |= {"round": round_id, "attempt": attempt_id, "failed_stage": failed_stage}
        doc |= {"triggered_gate_id": gate_code or "NONE", "failure_category": fcat}
        doc |= {"io_scribe_summary": distilled, "evidence_paths": ev_strs}
        if audit_ev:
            doc["audit_receipt_path"] = audit_ev
        doc |= {"suspected_task_ids": list(suspected_task_ids or [])}
        _wjson(rcpt_p, doc | {"recommended_debug_focus": error_summary, "created_at": _now()})
    ls.setdefault("active_agent_sessions", {})["e2e_s3_s4_session_id"] = None
    afr = {"present": True, "gate_code": gate_code, "source_stage": failed_stage}
    afr |= {"summary": error_summary[:500], "receipt_path": str(rcpt_p.relative_to(cdir))}
    ls |= {"stage": C.S2_OPTIMIZE, "s2_mode": C.S2_MODE_DEBUG_FIX, "current_round": round_id}
    ls |= {"current_attempt": attempt_id + 1, "active_failure_receipt": afr}
    ctx.save()
    return rcpt_p


async def run_case_daemon(
    case_dir: Path,
    repo_root: Path,
    seal_root: Path,
    *,
    hooks: DaemonHooks | None = None,
    max_steps: int | None = None,
) -> C.DaemonExitStatus:
    """Continuously drive S0 -> S1 -> (S2 -> S3 -> S4)* until user writes `stop_state.json`."""
    cdir, rroot = Path(case_dir).resolve(), Path(repo_root).resolve()
    sroot = Path(seal_root).resolve()
    check_stop_state(cdir)
    spec, ls = SS.load_case_spec(cdir), _load_ls(cdir)
    SS.verify_hmac_seal(cdir, sroot, str(ls["case_instance_id"]))
    ckw = {"repo_root": rroot, "seal_root": sroot, "hooks": hooks}

    def _exit(reason: str) -> C.DaemonExitStatus:
        rnd, stg = int(ls.get("current_round", 0) or 0), str(ls.get("stage", ""))
        return C.DaemonExitStatus(
            reason, stg, rnd, ls.get("best_champion"), ls.get("working_trunk")
        )

    if ls.get("formal_run_in_flight"):
        rec_action = await reconcile_interrupted_formal_run(cdir, spec, ls, **ckw)
        ls = _load_ls(cdir)
        if rec_action in {"REATTACHED", "PROBE_UNKNOWN"}:
            return _exit(rec_action)
    steps, last_s2 = 0, None

    while True:
        try:
            check_stop_state(cdir)
        except C.GateError as exc:
            if exc.gate_code == _G03:
                return _exit(_G03)
            raise
        if max_steps is not None and steps >= max_steps:
            return _exit("MAX_STEPS_REACHED")
        st = str(ls.get("stage", C.S1_PREPARE))
        cur_r = ls.get("current_round")
        rid = int(cur_r) if cur_r is not None else (0 if st == C.S1_PREPARE else 1)
        aid = int(ls["current_attempt"]) if ls.get("current_attempt") is not None else 1
        try:
            if st == C.S0_CONTRACT:
                ls["stage"] = C.S1_PREPARE
                _save_seal(cdir, ls, sroot)
            elif st == C.S1_PREPARE:
                await run_s1_prepare(cdir, spec, ls, **ckw)
            elif st == C.S2_OPTIMIZE:
                is_dbg = ls.get("s2_mode") == C.S2_MODE_DEBUG_FIX
                mode = C.S2_MODE_DEBUG_FIX if is_dbg else C.S2_MODE_DEV_OPT
                last_s2 = await run_s2_wave(cdir, rid, aid, s2_mode=mode, **ckw)
            elif st == C.S3_INTEGRATE:
                if last_s2 is None:
                    wm_p = cdir / "rounds" / f"r{rid}" / f"attempt_{aid}" / "wave_manifest.json"
                    sh = _rjson(cdir / "shelved_hypotheses.json", {}) or {}
                    app = V.resolve_approved_task_ids(
                        _rjson(wm_p, {}) or {}, sh, None, round_id=rid
                    )
                    if not app:
                        ls |= {
                            "stage": C.S2_OPTIMIZE,
                            "current_round": rid,
                            "current_attempt": aid + 1,
                        }
                        _save_seal(cdir, ls, sroot)
                        steps, ls = steps + 1, _load_ls(cdir)
                        continue
                    last_s2 = C.S2Outcome(wm_p, app)
                await run_s3_integrate_and_select(cdir, rid, aid, last_s2, **ckw)
                last_s2 = None
            elif st == C.S4_FORMAL:
                bdir = cdir / "rounds" / f"r{rid}" / f"attempt_{aid}" / "s3_bundle"
                await run_formal_bench(cdir, rid, aid, bdir, **ckw)
            else:
                raise ValueError(f"Unknown RSI stage in loop_state.json: {st!r}")
        except C.GateError as exc:
            if exc.gate_code == _G03:
                ls = _load_ls(cdir)
                return _exit(_G03)
            raise
        steps, ls = steps + 1, _load_ls(cdir)
