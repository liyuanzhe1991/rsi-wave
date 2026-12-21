"""Five-stage pure-Python RSI microkernel orchestration daemon."""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import json
import math
import os
import re
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Awaitable, Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from rsi import agent_runner as AR
from rsi import contracts as C
from rsi import hardware, paths
from rsi import kb as KB
from rsi import sizing as SZ
from rsi import state_store as SS
from rsi import verifier as V
from rsi import wave_scheduler as WS
from rsi.adapters import aiperf
from rsi.agent_runner import _maybe_await, _repo_root_default
from rsi.board import build_board_state
from rsi.state_store import _sha256_file

reconcile_sizing_in_s3 = V.reconcile_sizing_in_s3

FormalExecFn = Callable[..., dict[str, Any] | Awaitable[dict[str, Any]]]
RemoteProbeFn = Callable[..., dict[str, Any] | Awaitable[dict[str, Any]]]

_G02, _G03, _G12, _G13 = (
    C.G02_CONTRACT_TAMPER_BLOCKED,
    C.G03_CASE_STOPPED_BY_USER,
    C.G12_POSTRUN_DEVICE_NOT_IDLE,
    C.G13_ACTIVATION_PROOF_UNMET,
)
_G14, _G15 = C.G14_ACCURACY_OR_TAU_FAILED, C.G15_FORMAL_CONTRACT_VIOLATION
_G16 = C.G16_AUDITOR_REJECTED
_wjson, _aledger, _git = SS.atomic_write_json, SS.append_ledger_entry, WS._git
_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_E2E_DOCS = ("cluster_exec.md", "accuracy_harness.md", "aiperf.md")
_FINAL_T = frozenset({"S4_FORMAL_PASS", "S4_FORMAL_REJECTED", "Y0_BASELINE", "Y0_NOT_RUNNABLE"})
_DEFAULT_FORMAL_TIMEOUT_S = 7200.0
_DEFAULT_CACHE_FLUSH_PATHS = ("/reset_cache", "/flush_cache", "/reset_prefix_cache")
_DEFAULT_METRICS_PATH = "/metrics"
_S3_OUTS = (*C.HANDOFF_FILES, "full_accuracy.jsonl", "merged_slice_profile.json")
_CORE_F = ("case_spec.json", "loop_state.json", "e2e_ledger.jsonl", "shelved_hypotheses.json")
_CL_ROLES = frozenset({C.ROLE_PROFILER, C.ROLE_E2E, C.ROLE_WORKER})
_NO_FAIL = {"present": False, "gate_code": None, "source_stage": None}
_NO_FAIL |= {"summary": None, "receipt_path": None}
_P_EP = 'engine_launch.sh MUST write ready instance URL JSON array to "$RSI_HEALTH_ENDPOINTS_FILE".'
_P_S1 = (
    "Prepare local scripts and lock questions without waiting for architecture or workload replay. "
    "Keep assigned accuracy_subset_lock.json and frozen_base.jsonl unchanged; fill only missing "
    "deliverables. Only run remote node operations once conflicting nodes in "
    "node_leases.json transfer from s1_profiler to s1_e2e_y0. Generate y0_bundle and "
    "accuracy/frozen_base.jsonl when runnable (Y0 does NOT require meeting target SLA thresholds: "
    "measure and record stock baseline as RUNNABLE even if latency misses SLA; system auto-marks "
    f"sla_satisfied=false). {_P_EP}"
)
_P_BF = "Original engine boot crashed in S1. Apply minimal semantically equivalent `boot_fix` "
_P_BF += "(`boot_fix_applied.applied=true`), or confirm `y0_status='NOT_RUNNABLE'`."
_P_SCR = "Distill large raw logs into round_context_brief.md; preserve exact errors and paths."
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
    "architect_section",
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
    sizing_timeout_s: float | None = None
    max_followups: int = 2
    resilient_gates: bool | None = None
    gate_backoff_s: float = 5.0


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
    spec: dict[str, Any] | None = None

    async def finish_lease(self, tid: str, tag: str, elog: Path, *, handoff=None) -> None:
        before = set(self.ls.get("quarantined_nodes") or ())
        quarantine = before.copy()
        try:
            await WS.finish_node_lease(
                self.cdir,
                tid,
                tag,
                engine_log_dir=elog,
                quarantined_nodes=quarantine,
                cluster_exec_fn=self.hooks.cluster_exec_fn if self.hooks else None,
                spec=self.spec,
                repo_root=self.rroot,
                handoff=handoff,
            )
        finally:
            if dirty := quarantine - before:
                self.ls["quarantined_nodes"] = sorted(
                    dirty.union(self.ls.get("quarantined_nodes") or ())
                )
                self.save()

    async def run(self, role: str, tid: str, inp=(), out=(), *, sess=None, **kw) -> C.SessionResult:
        check_stop_state(self.cdir)
        # Multi-turn S1 branches and S2 waves own their leases outside this invocation.
        scoped = self.stage != C.S2_OPTIMIZE and not kw.pop("leased", False)
        dkw = {_SKW.get(k, k): v for k, v in kw.items()}
        dkw.setdefault("s2_mode", self.ls.get("s2_mode"))
        dkw.setdefault("round_intent", self.ls.get("round_intent"))
        if role == C.ROLE_E2E and self.stage == C.S1_PREPARE:
            dkw["disable_client_warmup"] = V.native_warmup_phase(self.spec or {}) is None
        if role in _CL_ROLES:
            defs = {"worktree": self.wt, "allowed_nodes": self.nodes}
            if nodes := dkw.get("allowed_nodes", self.nodes):
                dkw["allowed_nodes"] = _available_nodes(nodes, self.ls)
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
        cur_kb = bdkw.get("kb_nav") or {}
        bdkw["kb_nav"] = def_kb | {k: v for k, v in cur_kb.items() if v}
        bdkw["tool_docs"] = bdkw.get("tool_docs") or def_docs
        bkw = {"task_id": tid, "role": role, "tier": tier, "stage": self.stage}
        ep = AR.build_dispatch_envelope(
            self.cdir, **bkw, input_paths=ins, output_paths=outs, **bdkw, **ekw
        )
        br = self.hooks.backend_runner if self.hooks else None
        mf = self.hooks.max_followups if self.hooks else 2
        ikw = {"resume_id": dkw.get("resume_id"), "backend_runner": br, "max_followups": mf}
        ikw |= {"output_paths": outs, "verify_cmd": dkw.get("verify_cmd")}
        ikw["resume_scope_matches"] = dkw.get("resume_scope_matches", True)
        ikw["pass_fds"] = dkw.get("pass_fds", ())
        ikw["lease_after"] = dkw.get("lease_after")
        if dkw.get("is_done_fn") is not None:
            ikw["is_done_fn"] = dkw["is_done_fn"]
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
            "requested_permission_mode": AR.devin_permission_mode() if br is None else None,
            "started_at": started_at,
            "ended_at": None,
            "duration_s": 0.0,
            "tool_calls_count": 0,
            "context_tokens": None,
            "nodes": list(eff_nodes),
            "resumed": bool(eff_res),
        }
        _upsert_agent_session(self.cdir, tid, running_row)
        build_board_state(self.cdir)
        if scoped and eff_nodes:
            WS.claim_node_leases(self.cdir, tid, eff_rid, eff_nodes)
        ckw = {"case_dir": self.cdir, "role": role, "tier": tier, "task_id": tid}
        res: C.SessionResult | None = None
        cancelled = False
        try:
            res = await AR.invoke_agent(**ckw, envelope_path=ep, **ikw, **ekw)
            if res.status == "TIMED_OUT" and self.stage == C.S1_PREPARE:
                raise TimeoutError(f"{tid}: {res.error}")
            if sk:
                sessions[sk] = res.session_id
            return res
        except C.GateError as exc:
            cancelled = exc.gate_code == _G03
            raise
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            if scoped and eff_nodes:
                await self.finish_lease(
                    tid, eff_rid, dkw.get("engine_log_dir") or self.cdir / tid / "engine_logs"
                )
            ended_at = _now()
            dur_s = (
                round(float(res.duration_s), 4)
                if res is not None
                else round(max(0.0, time.monotonic() - t0), 4)
            )
            final_status = res.status if res is not None else ("ABORTED" if cancelled else "FAILED")
            final_row = running_row | {
                "status": final_status,
                "ended_at": ended_at,
                "updated_at": ended_at,
                "duration_s": dur_s,
                "session_id": res.session_id if res is not None else str(eff_res or ""),
                "tool_calls_count": int(res.tool_calls_count) if res is not None else 0,
            }
            final_row.update(AR.trace_session_metrics(self.cdir, tid, final_row["session_id"]))
            if res is not None:
                final_row["lease_wait_s"] = round(res.lease_wait_s, 4)
                final_row["exit_code"] = res.exit_code
                if res.status in {"TIMED_OUT", "EMPTY_EXIT_EXHAUSTED"}:
                    final_row["error"] = res.error
            _upsert_agent_session(self.cdir, tid, final_row, match_started_at=started_at)
            build_board_state(self.cdir)

    def save(self, extra: list[str] | None = None) -> None:
        _save_seal(self.cdir, self.ls, self.sroot, extra=extra)

    def ledger(self, rid, et, rnd, att, sha, pdc, rdir, verd, **kw) -> dict[str, Any]:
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

    async def formal(
        self,
        spec,
        bdir: Path,
        rdir: Path,
        rid: str,
        rnd: int,
        att: int,
        *,
        selection: C.BundleVerificationResult | None = None,
    ):
        fkw = {"bundle_dir": bdir, "run_dir": rdir, "run_id": rid, "run_tag": rid}
        fkw |= {"round_id": rnd, "attempt_id": att, "seal_root": self.sroot}
        fkw |= {"repo_root": self.rroot, "hooks": self.hooks}
        return await _execute_six_step_formal_run(
            self.cdir, spec, self.ls, selection=selection, **fkw
        )


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _rjson(path: Path, default: Any = None) -> Any:
    try:
        return json.loads(path.read_text("utf-8")) if path.exists() else default
    except (OSError, json.JSONDecodeError):
        return default


def _tail(text: str, n: int = C.INLINE_CONTEXT_MAX_BYTES) -> str:
    b = text.encode("utf-8")
    return text if len(b) <= n else b[-n:].decode("utf-8", errors="ignore")


def _nodes(spec: dict[str, Any], recon: dict[str, Any] | None = None) -> list[str]:
    contract = C.contract_nodes(spec)
    if not recon:
        return contract
    healthy = [
        nid
        for nid, node in WS.node_inventory(recon).items()
        if WS.node_healthy(node) and (not contract or nid in contract)
    ]
    if not healthy:
        raise C.GateError(_G12, "No authorized node passed the live inventory")
    return healthy


def _s1_doc(path: Path) -> dict[str, Any]:
    return {} if path.is_symlink() else V._load_obj(path)[0] or {}


def _s1_acceptance(cdir: Path, task_id: str, *rel_names: str) -> dict[str, Any] | None:
    """Authoritative S1 delivery acceptance stored in `loop_state.json` (fallback to legacy session log)."""
    with contextlib.suppress(FileNotFoundError, OSError):
        rec = (_load_ls(cdir).get("accepted_s1") or {}).get(task_id)
        if (
            isinstance(rec, dict)
            and isinstance(digests := rec.get("files_sha256"), dict)
            and digests
            and all(
                not (p := cdir / name).is_symlink()
                and p.is_file()
                and _sha256_file(p) == digests.get(name)
                for name in rel_names
            )
        ):
            return rec
    return _completed_session(cdir, task_id)


def _record_s1_acceptance(
    cdir: Path,
    ls: dict[str, Any],
    task_id: str,
    *rel_names: str,
    nodes: Sequence[str] | None = None,
    session_id: str | None = None,
) -> None:
    digests = {
        name: _sha256_file(p)
        for name in rel_names
        if not (p := cdir / name).is_symlink() and p.is_file()
    }
    entry: dict[str, Any] = {"files_sha256": digests, "accepted_at": _now()}
    if nodes is not None:
        entry["nodes"] = list(nodes)
    if session_id:
        entry["session_id"] = session_id
    ls.setdefault("accepted_s1", {})[task_id] = entry


def _verified_recon(
    cdir: Path, sroot: Path | None, *, design_spec: dict[str, Any] | None = None
) -> dict[str, Any] | None:
    recon_p = cdir / "cluster_model_recon.json"
    recon = _s1_doc(recon_p)
    if not isinstance(recon.get("nodes"), list) or not recon["nodes"]:
        return None
    if (cdir / hardware.FILE).is_file():
        # Only acceptance against the actual dispatch seals the report. Expiry
        # controls new dispatches, not an already verified measurement.
        seal = SS.verify_hmac_seal(
            cdir, sroot or paths.DEFAULT_SEAL_ROOT, _load_ls(cdir)["case_instance_id"]
        )
        if recon_p.name not in seal["files_sha256"]:
            return None
    elif "reused_hardware" in recon and hardware.invalid_reuse(recon, {}):
        return None
    session = _s1_acceptance(cdir, "s1_profiler", recon_p.name)
    if session is None:
        return None
    # A negative inventory governs the current handoff, but cannot serve as
    # a reusable design input: only a fresh profiler dispatch can clear it.
    if design_spec is not None and (
        hardware.recon_errors(recon, design_spec, cdir, session.get("nodes"))
        or not any(map(WS.node_healthy, recon["nodes"]))
    ):
        return None
    return recon


def _available_nodes(nodes: Sequence[str], ls: dict[str, Any]) -> list[str]:
    quarantined = set(ls.get("quarantined_nodes") or ())
    available = [n for n in nodes if n not in quarantined]
    if nodes and not available:
        raise C.GateError(
            _G12, "All cluster nodes are quarantined; clean nodes and run 'rsi resume'"
        )
    return available


def _load_ls(cdir: Path) -> dict[str, Any]:
    if not isinstance(d := _rjson(cdir / "loop_state.json"), dict):
        raise FileNotFoundError(f"loop_state.json not found or invalid in {cdir}")
    return d


def _save_seal(cdir: Path, ls: dict[str, Any], sroot: Path | None, *, extra=None):
    ls["updated_at"] = _now()
    _wjson(cdir / "loop_state.json", ls)
    build_board_state(cdir)
    if inst := str(ls.get("case_instance_id") or ""):
        SS.seal_case(cdir, sroot or paths.DEFAULT_SEAL_ROOT, inst, extra_rel_paths=extra)


def _ptr(sha: str, bp: str, op: dict[str, Any], tps: float, ts: str, **kw) -> dict[str, Any]:
    d = {"commit": sha, "bundle_path": bp, "operating_point": op, "tok_s_per_unit": tps}
    return d | {"updated_at": ts} | kw


def _write_ledger(
    cdir, sroot, inst, rid, et, rnd, att, sha, pdc, rdir, verd, **kw
) -> dict[str, Any]:
    d: dict[str, Any] = {"schema_version": "rsi.e2e_ledger_entry.v1", "run_id": rid}
    d |= {"case_id": cdir.name, "entry_type": et, "round": rnd, "attempt": att, "commit_sha": sha}
    d |= {"base_trunk_sha": kw.pop("base_trunk_sha", None)}
    d |= {"is_new_champion": kw.pop("is_new_champion", False)}
    d |= {"tok_s_per_unit": kw.pop("tps", 0.0), "physical_device_count": pdc}
    d |= {"sla_satisfied": kw.pop("sla_satisfied", False)}
    d |= {"formal_metrics": kw.pop("metrics", {}), "accuracy_score": kw.pop("acc", 0.0)}
    d |= {"audit_verdict": verd, "audit_receipt_sha256": kw.pop("audit_sha", None)}
    d |= {"run_dir": rdir, "recorded_at": _now()} | kw
    _aledger(cdir, sroot, inst, d)
    return d


def _in_flight(kind, rid, rtag, rnd, att, rrel, bpath, sha, **kw) -> dict[str, Any]:
    d = {"kind": kind, "run_id": rid, "run_tag": rtag, "round": rnd, "attempt": att}
    return d | {"run_dir": rrel, "bundle_dir": bpath, "commit_c": sha} | kw


def _ok(res: C.SessionResult, *req: Path, jdict: bool = False, label: str = "") -> bool:
    ok = res.status == "COMPLETED" and res.exit_code == 0
    for p in req if ok else ():
        if not AR.has_output(p) or (jdict and (not isinstance(d := _rjson(p), dict) or not d)):
            ok = False
    if label and not ok:
        st = f"(status={res.status}, exit_code={res.exit_code}, error={res.error})"
        raise RuntimeError(f"{label} failed {st}")
    return ok


def _formal_task_id(run_id: str, round_id: int) -> str:
    return "s1_e2e_y0" if round_id == 0 else run_id


def _formal_client_invoked(run_dir: Path) -> bool:
    """A pre-created directory tree alone is not evidence of a client invocation."""
    invocation, raw = run_dir / "run_invocation.json", run_dir / "client_raw"
    return (
        invocation.exists()
        or invocation.is_symlink()
        or raw.is_symlink()
        or (raw.exists() and not raw.is_dir())
        or any(p.is_symlink() or not p.is_dir() for p in raw.rglob("*"))
    )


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
    leases = WS.node_leases(cdir)
    isolated = {n: rec for n, rec in leases.items() if rec["status"] == "QUARANTINED"}
    q_set = set(ls.get("quarantined_nodes") or ()) | isolated.keys()
    if not q_set:
        return q_set
    probe_q: set[str] = set()
    opts = {
        "engine_log_dir": log_dir,
        "quarantined_nodes": probe_q,
        "cluster_exec_fn": hooks.cluster_exec_fn if hooks else None,
        "spec": spec,
        "repo_root": rroot,
        "action": "probe_only",
    }
    for tid, tag in sorted({(rec["task_id"], rec["run_tag"]) for rec in isolated.values()}):
        receipt = await WS.finish_node_lease(cdir, tid, tag, **opts)
        q_set.difference_update(receipt.clean_nodes)
    # Nodes quarantined without a lease have no narrower identity than the case.
    if unowned := sorted(q_set - leases.keys()):
        receipt = await WS.verify_node_clean_or_quarantine(
            unowned, case_id=cdir.name, case_dir=cdir, run_tag=cdir.name, **opts
        )
        q_set.difference_update(receipt.clean_nodes)
    q_set.update(probe_q)
    if q_set != set(ls.get("quarantined_nodes") or ()):
        ls["quarantined_nodes"] = sorted(q_set)
        _save_seal(cdir, ls, sroot)
    return q_set


def _resolve_kb_domain_files(rroot: Path, doms: Sequence[str]) -> list[str]:
    return KB.resolve_domain_files(rroot / "kb/data", doms)


def _sizing_kb_nav(rroot: Path, phase: Literal["s1", "s2", "s3"]) -> dict[str, Any]:
    if phase == "s1":
        topic = "sizing.workload_and_calibration"
        return {
            "topic_files": _resolve_kb_domain_files(rroot, (topic,)),
            "entry_ids": [f"{topic}.trace_replay_and_arrival_modeling", "P08"],
        }
    topics = ("sizing.workload_and_calibration", "sizing.capacity_and_pd_planning")
    methods = {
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
    C.ROLE_PROFILER: ("cluster_exec.md",),
    C.ROLE_SIZING: ("trace_replay.md",),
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
        return {"topic_files": base_f}, docs
    doms = _ROLE_DEFAULT_DOMAINS.get(role, ())
    tfiles = _resolve_kb_domain_files(rroot, doms) if doms else []
    q = [f"python3 -m rsi kb find --domain {doms[0].split('.', 1)[0]}"] if tfiles and doms else []
    return ({"topic_files": tfiles, "queries": q} if tfiles else {}), docs


def _prev_attempt_dirs(cdir: Path, round_id: int, attempt_id: int) -> list[Path]:
    # Architect needs the preceding attempt and the last attempt of the preceding round.
    latest = {r: p for r, _, p in paths.prior_attempts(cdir, round_id, attempt_id)}
    return [latest[r] for r in (round_id, round_id - 1) if r in latest]


def check_stop_state(case_dir: Path) -> None:
    """Raise `GateError(G03_CASE_STOPPED_BY_USER)` iff `stop_state.json` has `stopped=True`."""
    sp = Path(case_dir) / "stop_state.json"
    if reason := SS.stop_reason(Path(case_dir)):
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
    if total > threshold_bytes:
        return True
    for directory in raw_log_dirs:
        if directory.is_symlink() or not directory.is_dir():
            continue
        root = directory.resolve()
        for path in root.rglob("*"):
            total += WS.raw_artifact_size(path, root)
            if total > threshold_bytes:
                return True
    return False


@dataclass(slots=True)
class _RoundContext:
    raw_ctx: str
    raw_dirs: list[Path]
    evidence_paths: list[Path]
    ce_summary: str
    ledger_tail: str


def _collect_round_context(cdir: Path, rid: int, aid: int, ls: dict[str, Any]) -> _RoundContext:
    hdr = f"Stage={ls.get('stage')} Round={rid} Attempt={aid}"
    hdr += f" S2Mode={ls.get('s2_mode')} Y0Status={ls.get('y0_status')}"
    bc = json.dumps(ls.get("best_champion"), ensure_ascii=False)
    wt = json.dumps(ls.get("working_trunk"), ensure_ascii=False)
    parts: list[str] = [hdr, f"best_champion={bc}", f"working_trunk={wt}"]
    raw_dirs: list[Path] = []
    evidence: list[Path] = []
    fr_paths: list[Path] = []
    fb_paths: list[Path] = []
    ce_lines: list[str] = []
    ledger_tail = ""
    lp = cdir / "e2e_ledger.jsonl"
    if lp.exists() and (lns := [x for x in lp.read_text("utf-8").splitlines() if x.strip()]):
        ledger_tail = "Recent e2e_ledger entries:\n" + "\n".join(lns[-5:])
        parts.append(ledger_tail)
    for pd in _prev_attempt_dirs(cdir, rid, aid):
        # Review decisions live on the tasks, not in the scheduler's outcome summary.
        manifest = None
        if (wave := pd / "wave_manifest.json").is_file() and not wave.is_symlink():
            evidence.append(wave)
            manifest = _rjson(wave)
        if (fr := pd / "failure_receipt.json").is_file():
            fr_paths.append(fr)
            parts.append(f"Previous failure_receipt ({fr}):\n{fr.read_text('utf-8')}")
        if (fb := pd / "s2_wave_feedback.json").is_file():
            fb_paths.append(fb)
            parts.append(f"Previous S2 wave feedback ({fb}):\n{fb.read_text('utf-8')}")
        for sub in ("s4_run/engine_logs", "s3_bundle/engine_logs"):
            if (sd := pd / sub).exists():
                raw_dirs.append(sd)
        if (mr := pd / "module_runs").is_dir() and not mr.is_symlink():
            tasks = V._task_map(manifest)
            for td in sorted(p for p in mr.iterdir() if p.is_dir() and not p.is_symlink()):
                wp = td / "worker_result.json"
                wr = None if wp.is_symlink() else _rjson(wp)
                role = tasks.get(td.name, {}).get("role")
                if manifest is None:
                    role = aiperf.as_dict(wr).get("role", C.ROLE_WORKER)
                if ce := WS.counter_evidence(wp, role, wr):
                    evidence.append(wp)
                    line = f"counter_evidence: {json.dumps(ce, ensure_ascii=False)}"
                    ce_lines.append(line)
                    parts.append(line)
                if (el := td / "engine_logs").exists():
                    raw_dirs.append(el)
    if (
        isinstance(afr := ls.get("active_failure_receipt"), dict)
        and afr.get("present") is True
        and isinstance(rp := afr.get("receipt_path"), str)
        and rp.strip()
    ):
        cand = Path(rp) if Path(rp).is_absolute() else (cdir / rp)
        with contextlib.suppress(OSError, ValueError):
            resolved = cand.resolve(strict=True)
            resolved.relative_to(cdir.resolve())
            if (
                resolved.is_file()
                and not cand.is_symlink()
                and resolved not in {p.resolve() for p in fr_paths}
            ):
                fr_paths.append(resolved)
                parts.append(f"Active failure_receipt ({resolved}):\n{resolved.read_text('utf-8')}")
    if not fb_paths and isinstance(lfb := ls.get("last_s2_feedback"), dict) and lfb:
        parts.append(f"Previous S2 wave feedback: {json.dumps(lfb, ensure_ascii=False)}")
    ce_summary = "\n".join(ce_lines)
    return _RoundContext(
        "\n\n".join(parts),
        paths.dedup_paths(raw_dirs),
        [*fr_paths, *fb_paths, *evidence],
        ce_summary,
        ledger_tail,
    )


def _accuracy_inputs(case_dir: Path) -> list[Path]:
    # A first successful bringup has a lock but no paired baseline yet.
    files = [case_dir / "accuracy_subset_lock.json"]
    base = case_dir / "accuracy/frozen_base.jsonl"
    if base.is_file() and not base.is_symlink():
        files.append(base)
    return files


def _resolve_trunk_slice_baseline(
    cdir: Path, ls: dict[str, Any], base_commit: str | None = None
) -> Path | None:
    """Locate `s3_bundle/merged_slice_profile.json` for `working_trunk` or `base_commit`."""
    wt = ls.get("working_trunk")
    if isinstance(wt, dict):
        bpath = wt.get("bundle_path")
        wcommit = str(wt.get("commit") or "").strip().lower()
        if (
            isinstance(bpath, str)
            and bpath
            and (not base_commit or wcommit == base_commit.strip().lower())
        ):
            cand = cdir / bpath / "merged_slice_profile.json"
            if cand.is_file() and not cand.is_symlink():
                return cand
    if base_commit:
        target_sha = base_commit.strip().lower()
        rounds_root = cdir / "rounds"
        if rounds_root.is_dir():
            for mp in sorted(
                rounds_root.glob("r*/attempt_*/s3_bundle/merged_slice_profile.json"), reverse=True
            ):
                if mp.is_symlink() or not mp.is_file():
                    continue
                doc = _rjson(mp)
                if (
                    isinstance(doc, dict)
                    and str(doc.get("commit_sha") or "").strip().lower() == target_sha
                ):
                    return mp
    return None


def _s2_architect_common_inputs(
    cdir: Path,
    rc: _RoundContext,
    *,
    brief_p: Path | None = None,
    ls: dict[str, Any] | None = None,
) -> list[Path]:
    """Return the unified S2 Architect core/evidence inputs shared by plan and review."""
    items: list[Path] = []
    if brief_p is not None and brief_p.is_file() and not brief_p.is_symlink():
        items.append(brief_p)
    items.extend(cdir / n for n in _CORE_F)
    for name in (*C.S1_DESIGN_INPUTS, "s1_architecture.md", "y0_run/y0_record.json"):
        path = cdir / name
        if path.is_file() and not path.is_symlink():
            items.append(path)
    if ls is not None and (base_slice := _resolve_trunk_slice_baseline(cdir, ls)) is not None:
        items.append(base_slice)
    return paths.dedup_paths([*items, *rc.evidence_paths])


def _ledger_rows(cdir: Path) -> Iterator[dict[str, Any]]:
    lp = cdir / "e2e_ledger.jsonl"
    if lp.is_symlink():
        raise C.GateError(_G02, "Ledger must not be a symlink")
    with lp.open(encoding="utf-8") as stream:
        for n, line in enumerate(stream, 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise C.GateError(_G02, f"Invalid ledger JSON at line {n}") from exc
            if not isinstance(row, dict):
                raise C.GateError(_G02, f"Invalid ledger object at line {n}")
            yield row


def _find_ledger_entry(
    cdir: Path, run_id: str, *, slot: tuple[int, int] | None = None
) -> dict[str, Any] | None:
    """A finalized run and its S4 round/attempt must identify the same unique row."""
    found = None
    for row in _ledger_rows(cdir):
        pos = row.get("round"), row.get("attempt")
        same_run = row.get("run_id") == run_id
        if not same_run and pos != slot:
            continue
        if (
            found is not None
            or not same_run
            or (slot is not None and pos != slot)
            or row.get("case_id") != cdir.name
            or row.get("entry_type") not in _FINAL_T | {"INTERRUPTED_INCOMPLETE"}
        ):
            raise C.GateError(_G02, f"Conflicting ledger identity for {run_id}")
        found = row
    return found


def _ledger_has_y0(cdir: Path) -> bool:
    if not (cdir / "e2e_ledger.jsonl").exists():
        return False
    return any(
        row.get("entry_type") in {"Y0_BASELINE", "Y0_NOT_RUNNABLE"} for row in _ledger_rows(cdir)
    )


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


_REVIEW_MUTABLE_TASK_KEYS = frozenset(
    {
        "status",
        "review_notes",
        "shelve_reason",
        "decision_reason",
        "reason",
        "notes",
        "summary",
        "approved",
        "shelved",
    }
)


def _wave_definition_fingerprint(wm: dict[str, Any]) -> str:
    """Bind the dispatch order and task definitions, excluding review decisions."""
    tasks = V.resolve_wave_tasks(wm)
    definition = {
        k: wm.get(k)
        for k in ("case_id", "round", "attempt", "base_trunk", "round_intent", "s2_mode")
    }
    definition["tasks"] = [
        {k: v for k, v in task.items() if k not in _REVIEW_MUTABLE_TASK_KEYS}
        for task in tasks.values()
    ]
    return SS.canonical_digest(definition)


def _verify_approved_modules(
    ctx: _Ctx, rdir: Path, approved: list[str], candidates: dict[str, Any]
) -> None:
    """Check both eligibility and current artifacts at each handoff."""
    invalid = [
        tid
        for tid in approved
        if tid not in candidates or SZ.verified_module_result(ctx, candidates[tid], rdir) is None
    ]
    if invalid:
        raise C.GateError(
            _G15,
            f"Approved worker tasks failed verification: {invalid}",
            data={"unverified_approved_task_ids": invalid},
        )


def _update_frozen_attempt(
    ls: dict[str, Any], round_id: int, attempt_id: int, **updates: Any
) -> dict[str, Any]:
    entry = SS.frozen_attempt(ls, round_id, attempt_id) | updates
    ls.setdefault("frozen_attempt_contracts", {})[paths.attempt_key(round_id, attempt_id)] = entry
    return entry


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
    timeout_s: float = 30.0,
    *,
    cache_flush_paths: Sequence[str] = _DEFAULT_CACHE_FLUSH_PATHS,
    metrics_path: str = _DEFAULT_METRICS_PATH,
    cache_metric_keys: Sequence[str] = (),
) -> dict[str, Any]:
    insts, obs = [], []
    hdr = {"Content-Type": "application/json"}
    mhdr = {"Accept-Encoding": "gzip"}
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
                mreq = urllib.request.Request(f"{base}{mpath}", headers=mhdr, method="GET")
                with urllib.request.urlopen(mreq, timeout=timeout_s) as r:
                    if 200 <= r.status < 300:
                        raw = r.read()
                        enc = str(r.headers.get("Content-Encoding") or "").lower()
                        if "gzip" in enc or raw[:2] == b"\x1f\x8b":
                            with contextlib.suppress(OSError, EOFError):
                                raw = gzip.decompress(raw)
                        body = raw.decode("utf-8", errors="replace")
                        cv, rv, qv = _parse_live_metrics(body, cache_metric_keys)
                        pok, perr = True, None
                        if cv == 0.0 and not rv and not qv:
                            break
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                perr = str(exc)
            if att < 2:
                time.sleep(0.5)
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
    out: dict[str, Any] = {
        "ok": zok,
        "observed_at": datetime.now(UTC).isoformat(),
        "flush_requested": True,
    }
    out |= {"flush_ok": af, "cache_metric_observed": cok, "pre_score_max_cached_tokens": mc}
    out |= {"all_instances_idle": ai, "zero_verified": zok}
    return out | {"instances": insts}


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
    physical_device_count: int | None,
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
    decl_src = V.formal_deployment_spec(manifest)
    decl_un = V.deployment_nodes(lop_d, decl_src)
    meta: dict[str, Any] = {"run_id": run_id, "case_id": case_dir.name, "commit_c": commit_c}
    meta |= {"commit_sha": commit_c, "leased_nodes": nodes}
    if physical_device_count is not None:
        meta["physical_device_count"] = physical_device_count
    if decl_un:
        meta["used_nodes"] = decl_un
    meta |= {"bundle_dir": brel, "locked_operating_point": lop, "started_at": _now()}
    _wjson(run_dir / "meta_and_git.json", meta)
    check_stop_state(case_dir)
    await _run_script_to_logs(
        launch_script, "engine_launch", elog, penv, timeout_s, case_dir=case_dir
    )
    check_stop_state(case_dir)
    rt_v: list[str] = []
    deployment = V.runtime_deployment(run_dir, rt_v)
    rt_v.extend(V.verify_effective_pool_config(run_dir, lop_d, deployment=deployment))
    rt_pdc = V.resolve_used_device_count(
        spec,
        decl_src,
        allowed_nodes=nodes,
        runtime_sources=deployment,
        violations=rt_v,
    )
    if physical_device_count is not None and rt_pdc != physical_device_count:
        rt_v.append(f"Runtime device count {rt_pdc} != selected {physical_device_count}")
    if rt_v:
        raise C.GateError(
            _G15,
            f"Runtime deployed GPU check failed before client launch: {'; '.join(rt_v)}",
            data={"violations": rt_v},
        )
    # Y0 has no selected operating point. Its first deployment establishes the denominator.
    meta.update(used_gpus=rt_pdc, physical_device_count=rt_pdc)
    if used_nodes := V.deployment_nodes(deployment[0]):
        meta["used_nodes"] = used_nodes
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
    check_stop_state(case_dir)
    inv: dict[str, Any] = {"run_id": run_id, "case_id": case_dir.name, "commit_c": commit_c}
    inv |= {"physical_device_count": rt_pdc, "used_gpus": rt_pdc}
    if "used_nodes" in meta:
        inv["used_nodes"] = meta["used_nodes"]
    inv |= {"script": str(bench_script.relative_to(case_dir))}
    inv |= {
        "locked_operating_point": lop,
        "disable_client_warmup": eff_fenv[C.ENV_DISABLE_CLIENT_WARMUP] == "1",
    }
    inv |= {
        "env": {k: eff_fenv[k] for k in sorted(eff_fenv)},
        "invoked_at": datetime.now(UTC).isoformat(),
    }
    if errors := V.check_client_start(spec, _rjson(cz), inv):
        msg = f"Pre-score zero-cache check failed before client launch: {'; '.join(errors)}"
        raise C.GateError(_G15, msg, data={"cache_zero_path": str(cz), "violations": errors})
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
    selection: C.BundleVerificationResult | None = None,
) -> tuple[str, dict[str, Any], C.BundleVerificationResult]:
    """Run Steps 1-6 pure-Python zero-cache formal execution with guaranteed finally cleanup."""
    if not isinstance(man := _rjson(bundle_dir / "handoff_manifest.json"), dict):
        raise C.GateError(_G15, f"Missing or invalid handoff_manifest.json in {bundle_dir}")
    sha = V.resolve_manifest_commit(man)
    lp, bp = V.verified_bundle_scripts(bundle_dir, man)
    elog, craw = run_dir / "engine_logs", run_dir / "client_raw"
    elog.mkdir(parents=True, exist_ok=True)
    rroot = (repo_root or _repo_root_default()).resolve()
    q_set = await _reprobe_quarantined_nodes(
        case_dir, spec, loop_state, rroot, hooks, elog, seal_root
    )
    available = _available_nodes(_nodes(spec, _verified_recon(case_dir, seal_root)), loop_state)
    decl_src = V.formal_deployment_spec(man)
    lop_d = (
        man.get("locked_operating_point")
        if isinstance(man.get("locked_operating_point"), dict)
        else {}
    )
    anodes = V.deployment_nodes(lop_d, decl_src) or available
    if q_hit := sorted(q_set.intersection(anodes)):
        raise C.GateError(
            _G12,
            f"handoff_manifest requested quarantined nodes: {q_hit}",
            data={"quarantined_nodes": q_hit},
        )
    pdc_v: list[str] = []
    pdc = V.resolve_used_device_count(spec, decl_src, allowed_nodes=available, violations=pdc_v)
    if selection is not None and pdc != selection.physical_device_count:
        pdc_v.append(f"Formal device count {pdc} != S3 selection {selection.physical_device_count}")
    if pdc_v:
        raise C.GateError(
            _G15, f"Invalid used GPU denominator in handoff_manifest: {'; '.join(pdc_v)}"
        )
    craw.mkdir(parents=True, exist_ok=True)
    rrel, brel = str(run_dir.relative_to(case_dir)), str(bundle_dir.relative_to(case_dir))
    kind = "y0" if round_id == 0 else "s4"
    fl = _in_flight(kind, run_id, run_tag, round_id, attempt_id, rrel, brel, sha)
    loop_state["formal_run_in_flight"] = fl | {"nodes": anodes, "started_at": _now()}
    _save_seal(case_dir, loop_state, seal_root)
    ekw = {"case_id": case_dir.name, "role": C.ROLE_E2E, "tier": C.ROLE_TIERS[C.ROLE_E2E]}
    task_id = _formal_task_id(run_id, round_id)
    ekw |= {"task_id": task_id, "allowed_nodes": anodes, "run_id": run_id}
    ekw |= {"engine_log_dir": elog, "client_raw_dir": craw}
    ekw["disable_client_warmup"] = V.native_warmup_phase(spec) is None
    fenv = AR.build_agent_env(**ekw)

    ctx = _Ctx(
        case_dir,
        rroot,
        seal_root or paths.DEFAULT_SEAL_ROOT,
        hooks,
        C.S1_PREPARE if kind == "y0" else C.S4_FORMAL,
        loop_state,
        spec=spec,
    )
    stopped_g03 = False
    WS.claim_node_leases(case_dir, task_id, run_tag, anodes)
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
                physical_device_count=pdc if selection is not None else None,
                fenv=fenv,
            )
    except C.GateError as exc:
        if exc.gate_code == _G03:
            stopped_g03 = True
        raise
    finally:
        await ctx.finish_lease(task_id, run_tag, elog)
        if stopped_g03:
            loop_state["formal_run_in_flight"] = None
            _save_seal(case_dir, loop_state, seal_root)
    measured = V.verify_formal_measurement_only(
        run_dir,
        spec,
        expected_run_id=run_id,
        selection=selection,
        locked_point=man.get("locked_operating_point"),
    )
    return sha, man, measured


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
    ls.update(y0_status=C.Y0_READY, working_trunk=wt, round_intent=None)
    if sla and rec["eligible"]:
        ls["best_champion"] = _ptr(sha, bpath, op, tps, ts, ledger_run_id=rid)
    elif "best_champion" not in ls or ls.get("y0_status") != C.Y0_READY:
        ls["best_champion"] = None


def run_s0_freeze(
    case_dir: Path, seed_spec_path: Path, seal_root: Path, *, hardware_recon: Path | None = None
) -> dict[str, Any]:
    """Validate seed contract (G01), create skeleton, freeze spec, and write external HMAC seal."""
    cdir = Path(case_dir).expanduser().resolve(strict=False)
    sroot = Path(seal_root).expanduser().resolve(strict=False)
    spec = dict(SS.load_case_spec(Path(seed_spec_path).expanduser().resolve(strict=False)))
    spec.setdefault("schema_version", "rsi.case_spec.v1")
    spec.setdefault("created_at", _now())
    ap = dict(spec.get("acceptance_policy") or {})
    if ap.get("sizing_abba_error_tolerance_pct") is None:
        ap["sizing_abba_error_tolerance_pct"] = float(C.DEFAULT_SIZING_ABBA_ERROR_TOLERANCE_PCT)
    spec["acceptance_policy"] = ap
    spec["case_instance_id"] = inst = str(spec.get("case_instance_id") or uuid.uuid4())
    cid = str(spec.get("case_id") or cdir.name)
    if (cdir / "loop_state.json").exists() or (
        paths.get_seal_dir(sroot, inst) / ".seal.json"
    ).exists():
        raise C.GateError(C.G01_CASE_SPEC_INVALID, f"Case {cid} already initialized; use resume")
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
    snapshot = hardware.snapshot(hardware_recon, spec) if hardware_recon else None
    if snapshot:
        _wjson(cdir / hardware.FILE, snapshot)
    seal = SS.seal_case(cdir, sroot, inst, [hardware.FILE] if snapshot else [])
    return {
        "case_spec": spec,
        "loop_state": ls,
        "seal": seal,
        "hardware_candidates": sorted(snapshot["measurements"]) if snapshot else [],
    }


def _boot_fix_declared(doc: Any) -> bool:
    if not isinstance(doc, dict):
        return False
    bf = doc.get("boot_fix_applied")
    return bf is True or (isinstance(bf, dict) and bf.get("applied") is True)


def _y0_requires_boot_fix_audit(spec, y0_b, man, sha) -> bool:
    base = str((spec.get("target") or {}).get("base_commit") or "").strip().lower()
    return (
        _boot_fix_declared(man)
        or _boot_fix_declared(_rjson(y0_b / "boot_probe_result.json"))
        or bool(base and sha.lower() != base)
    )


def _verify_y0_boot_fix_audit(y0_b: Path, sha: str) -> str:
    receipt = y0_b / "audit_receipt.json"
    check = V.verify_audit_and_commit_binding(y0_b, expected_commit=sha, require_receipt=True)
    if receipt.is_symlink() or not check.passed:
        raise C.GateError(
            _G16,
            f"Invalid or rejected S1 boot_fix audit: {'; '.join(check.violations)}",
            data={"receipt_path": str(receipt)},
        )
    return _sha256_file(receipt)


def _evaluate_y0_accuracy(cdir: Path) -> tuple[int, int] | None:
    lock_p, fb_p = cdir / "accuracy_subset_lock.json", cdir / "accuracy/frozen_base.jsonl"
    if lock_p.is_symlink() or fb_p.is_symlink():
        raise C.GateError(_G14, "Y0 accuracy inputs cannot be symlinks")
    if not lock_p.is_file() or not fb_p.is_file():
        return None
    lock = _rjson(lock_p)
    if not isinstance(lock, dict) or not lock:
        raise C.GateError(_G14, "Missing or invalid Y0 accuracy_subset_lock.json")
    return V.measure_y0_accuracy(fb_p, lock)


def _y0_boot_status(y0_b: Path, manifest: dict[str, Any]) -> str:
    """Interpret the same boot evidence during dispatch, handoff and settlement."""
    probe = aiperf.as_dict(_rjson(y0_b / "boot_probe_result.json"))
    for doc in (manifest, probe):
        if (
            doc.get("not_runnable") is True
            or str(doc.get("y0_status")).strip().upper() == C.Y0_NOT_RUNNABLE
        ):
            return C.Y0_NOT_RUNNABLE
    if not _boot_fix_declared(manifest) and (
        probe.get("crashed") is True
        or probe.get("boot_failed") is True
        or str(probe.get("y0_status")).strip().upper() == "BOOT_CRASH"
    ):
        return "BOOT_CRASH"
    return C.Y0_RUNNABLE


def _s1_design_inputs(cdir: Path, sroot: Path) -> dict[str, Any] | None:
    """Read the same accepted inputs for design, normal advancement and Y0 recovery."""
    spec = SS.load_case_spec(cdir)
    recon = _verified_recon(cdir, sroot, design_spec=spec)
    if recon is None:
        return None
    replay = _s1_doc(cdir / "workload_replay.json")
    if _s1_acceptance(cdir, "s1_sizing", "workload_replay.json") is None or SZ.replay_errors(
        replay, spec
    ):
        return None
    return dict(zip(C.S1_DESIGN_INPUTS, (spec, recon, replay), strict=True))


def _s1_design_ready(cdir: Path, sroot: Path) -> bool:
    inputs = _s1_design_inputs(cdir, sroot)
    return (
        inputs is not None
        and _s1_acceptance(cdir, "s1_architect", *C.S1_DESIGN_OUTPUTS) is not None
        and not V.s1_design_errors(cdir, inputs)
    )


def _s1_required_deliverables_ready(cdir: Path, sroot: Path, *, y0_status: str | None) -> bool:
    """Return True iff all required S1 deliverables exist (independent of sizing_model_state.json)."""
    st = str(y0_status or "").strip().upper()
    if st not in {C.Y0_READY, C.Y0_NOT_RUNNABLE}:
        return False
    if not _s1_design_ready(cdir, sroot):
        return False
    if not AR.has_output(cdir / "accuracy_subset_lock.json"):
        return False
    y0_rec = _rjson(cdir / "y0_run" / "y0_record.json")
    if not (isinstance(y0_rec, dict) and y0_rec) or not _ledger_has_y0(cdir):
        return False
    return st != C.Y0_READY or AR.has_output(cdir / "accuracy/frozen_base.jsonl")


def _settle_y0_baseline(
    cdir: Path,
    sroot: Path,
    spec: dict[str, Any],
    ls: dict[str, Any],
    *,
    y0_b: Path,
    y0_r: Path,
    y0_rid: str,
    sha: str,
    man: dict[str, Any],
    measurement: C.BundleVerificationResult,
    asha: str | None = None,
    recovered_from_raw: bool = False,
    advance_if_ready: bool = False,
) -> C.S1Outcome:
    """Unified Y0 baseline settlement shared by normal S1 completion and crash recovery."""
    y0_rec_p = y0_r / "y0_record.json"
    fb_p = cdir / "accuracy" / "frozen_base.jsonl"
    if man.get("case_id", cdir.name) != cdir.name or _y0_boot_status(y0_b, man) != C.Y0_RUNNABLE:
        raise C.GateError(_G15, "Y0 measurement conflicts with the handoff or boot probe")
    bf_applied = asha is not None or _y0_requires_boot_fix_audit(spec, y0_b, man, sha)
    if bf_applied:
        signed = _verify_y0_boot_fix_audit(y0_b, sha)
        if asha is not None and signed != asha:
            raise C.GateError(_G16, "S1 boot_fix audit changed during Y0 measurement")
        asha = signed
    counts = _evaluate_y0_accuracy(cdir)
    if counts is None and not recovered_from_raw:
        raise C.GateError(_G14, "Missing locked Y0 answers")
    accuracy = {
        "accuracy_correct": counts[0] if counts else None,
        "accuracy_total": counts[1] if counts else None,
        "accuracy_score": counts[0] / counts[1] if counts else None,
        "accuracy_eval_mode": "gold_labels_absolute" if counts else "unknown",
    }
    verdict = "PASS" if bf_applied else "Y0_EXEMPT"
    metrics, pdc = measurement.metrics, measurement.physical_device_count
    tps = float(metrics.get("tok_s_per_unit", 0.0))
    sla = bool(V.evaluate_sla_tiers(metrics, spec))
    rinv = _rjson(y0_r / "run_invocation.json", {}) or {}
    op = dict(man.get("locked_operating_point") or rinv.get("locked_operating_point") or {})
    bpath = str(y0_b.relative_to(cdir)) if y0_b.is_relative_to(cdir) else "y0_bundle"
    rrel = str(y0_r.relative_to(cdir)) if y0_r.is_relative_to(cdir) else "y0_run"
    yrec = {
        "rid": y0_rid,
        "sha": sha,
        "op": op,
        "tps": tps,
        "sla": sla,
        "eligible": counts is not None,
        "pdc": pdc,
        "metrics": metrics,
    }
    ls["baseline_workload"] = V.workload_without_window(measurement.workload)
    details = dict(accuracy, baseline_workload=ls["baseline_workload"])
    if recovered_from_raw:
        details["recovered_from_raw"] = True
    _commit_y0_ready(
        cdir,
        ls,
        y0_rec_p,
        bpath,
        yrec,
        write_rec=not y0_rec_p.exists(),
        boot_fix_applied=bf_applied,
        audit_verdict=verdict,
        audit_receipt_sha256=asha,
        **details,
    )
    if not _ledger_has_y0(cdir):
        inst = str(ls["case_instance_id"])
        _write_ledger(
            cdir,
            sroot,
            inst,
            y0_rid,
            "Y0_BASELINE",
            0,
            1,
            sha,
            pdc,
            rrel,
            verdict,
            base_trunk_sha=sha,
            is_new_champion=sla and counts is not None,
            tps=tps,
            sla_satisfied=sla,
            metrics=metrics,
            audit_sha=asha,
            **details,
        )
    ls["formal_run_in_flight"] = None
    if advance_if_ready:
        if _s1_required_deliverables_ready(cdir, sroot, y0_status=C.Y0_READY):
            ls |= {"stage": C.S2_OPTIMIZE, "s2_mode": C.S2_MODE_DEV_OPT}
            ls |= {"current_round": 1, "current_attempt": 1}
        else:
            ls |= {"stage": C.S1_PREPARE, "current_round": 0, "current_attempt": 1}
    return C.S1Outcome(C.Y0_READY, y0_rec_p, fb_p if counts else None)


def _is_shared_s1_fault(exc: BaseException) -> bool:
    return isinstance(exc, asyncio.CancelledError) or (
        isinstance(exc, C.GateError)
        and exc.gate_code in {_G03, _G02, C.G08_NODE_LEASE_VIOLATION, _G12}
    )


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


def _completed_session(cdir: Path, task_id: str) -> dict[str, Any] | None:
    """An interrupted dispatch invalidates its outputs. Imported files may have no session."""
    rows = _rjson(cdir / "agent_sessions.json")
    if isinstance(rows, list):
        for rec in reversed(rows):
            if isinstance(rec, dict) and rec.get("task_id") == task_id:
                return rec if rec.get("status") == "COMPLETED" else None
    return {}


def _y0_has_completed_inference(craw_dir: Path, spec: dict[str, Any]) -> bool:
    """Return True if `client_raw` holds a parseable export with completed requests > 0."""
    if not craw_dir.is_dir() or not any(p.is_file() for p in craw_dir.rglob("*")):
        return False
    try:
        exp = aiperf.parse_aiperf_export(
            craw_dir, physical_device_count=C.device_capacity(spec) or 1
        )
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
    """Execute S1_PREPARE with 3-way parallel profiler/sizing/Y0, lease handoff, independent recovery."""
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
    recon = _verified_recon(cdir, sroot, design_spec=spec)
    await _reprobe_quarantined_nodes(
        cdir, spec, loop_state, rroot, hooks, cdir / "reprobe_logs", sroot
    )
    ctx = _Ctx(cdir, rroot, sroot, hooks, C.S1_PREPARE, loop_state, elog=elog, spec=spec)
    prof_tag, prof_elog = f"{cdir.name}_s1_profiler", cdir / "s1_profiler/engine_logs"
    e2e_rid = f"{cdir.name}_s1_e2e_y0"
    # A completed agent session can outlive its daemon's cleanup. Only finish matching leases.
    await ctx.finish_lease("s1_profiler", prof_tag, prof_elog)
    await ctx.finish_lease("s1_e2e_y0", e2e_rid, elog)
    ctx.nodes = _available_nodes(_nodes(spec, recon), loop_state)

    def _fb_ready() -> bool:
        return AR.has_output(fb_p)

    def _finalize_y0_not_runnable(*, reason: str | None = None) -> C.S1Outcome:
        nr: dict[str, Any] = {"schema_version": "rsi.y0_record.v1", "case_id": cdir.name}
        nr |= {
            "y0_status": C.Y0_NOT_RUNNABLE,
            "tok_s_per_unit": None,
            "accuracy_score": None,
            "recorded_at": _now(),
        }
        if reason:
            nr["reason"] = reason
        _wjson(y0_rec_p, nr)
        rid = f"{cdir.name}_y0_not_runnable"
        if not _ledger_has_y0(cdir):
            ctx.ledger(
                rid,
                "Y0_NOT_RUNNABLE",
                0,
                1,
                None,
                C.device_capacity(spec) or 1,
                "y0_run",
                "Y0_EXEMPT",
                tps=None,
                acc=None,
            )
        loop_state.update(
            {
                "y0_status": C.Y0_NOT_RUNNABLE,
                "best_champion": None,
                "working_trunk": None,
                "formal_run_in_flight": None,
                "round_intent": C.INTENT_BRINGUP,
            }
        )
        ctx.save()
        return C.S1Outcome(C.Y0_NOT_RUNNABLE, y0_rec_p, None)

    y0_outs = [y0_b / n for n in C.HANDOFF_FILES] + [lock_p, fb_p]

    def _boot_result(res: C.SessionResult) -> str:
        md = aiperf.as_dict(_rjson(y0_b / "handoff_manifest.json"))
        status = _y0_boot_status(y0_b, md)
        if res.exit_code == 127 or not AR.has_output(lock_p):
            raise RuntimeError(f"S1 e2e missing accuracy_subset_lock.json or failed: {res.error}")
        if status == C.Y0_RUNNABLE:
            _ok(res, y0_b / "handoff_manifest.json", jdict=True, label="S1 e2e")
        return status

    def _require_unstarted_client() -> None:
        if _formal_client_invoked(y0_r):
            raise RuntimeError("Interrupted Y0 client invocation; refusing a second dispatch")

    def _s1_e2e_done() -> bool:
        if AR.has_output(lock_p):
            md = aiperf.as_dict(_rjson(y0_b / "handoff_manifest.json"))
            if _y0_boot_status(y0_b, md) != C.Y0_RUNNABLE:
                return True
            if _fb_ready():
                with contextlib.suppress(C.GateError):
                    V.verified_bundle_scripts(y0_b, md)
                    return True
        # A follow-up is another dispatch, even inside one agent session.
        _require_unstarted_client()
        return False

    sessions = loop_state.setdefault("active_agent_sessions", {})
    e2e_active = False

    async def _profiler_branch() -> None:
        if recon is not None:
            return
        inputs = [sp]
        hw = cdir / hardware.FILE
        assigned = {}
        if hw.is_file():
            sealed = SS.prepare_recon_delivery(cdir, sroot, loop_state["case_instance_id"])
            if hw.name in sealed and hardware.current(doc := _rjson(hw, {})):
                inputs.append(hw)
                assigned = doc
        prof_nodes = list(ctx.nodes)
        approved_nodes: list[str] = []
        WS.claim_node_leases(cdir, "s1_profiler", prof_tag, prof_nodes)
        try:
            pres = await ctx.run(
                C.ROLE_PROFILER,
                "s1_profiler",
                inputs,
                [recon_p],
                leased=True,
                nodes=prof_nodes,
                elog=prof_elog,
                is_done_fn=lambda: hardware.recon_errors(
                    _s1_doc(recon_p), spec, cdir, prof_nodes, assigned
                ),
            )
            _ok(pres, label="S1 profiler")
            delivered = _s1_doc(recon_p)
            if errs := hardware.recon_errors(delivered, spec, cdir, prof_nodes, assigned):
                raise RuntimeError(f"S1 profiler delivery invalid: {'; '.join(errs)}")
            _record_s1_acceptance(
                cdir,
                loop_state,
                "s1_profiler",
                recon_p.name,
                nodes=prof_nodes,
                session_id=pres.session_id,
            )
            ctx.save(extra=[recon_p.name] if hw.is_file() else None)
            approved_nodes = _nodes(spec, delivered)
        finally:

            def _handoff() -> tuple[str, str, list[str]] | None:
                ctx.nodes = list(approved_nodes)
                if (
                    approved_nodes
                    and e2e_active
                    and not SS.stop_reason(cdir)
                    and not asyncio.current_task().cancelling()
                ):
                    return "s1_e2e_y0", e2e_rid, approved_nodes
                return None

            await ctx.finish_lease("s1_profiler", prof_tag, prof_elog, handoff=_handoff)
            ctx.nodes = _available_nodes(approved_nodes, loop_state)

    async def _sizing_branch() -> None:
        if (session := _s1_acceptance(cdir, "s1_sizing", replay_p.name)) is not None:
            if session.get("session_id") and not sessions.get("sizing_session_id"):
                sessions["sizing_session_id"] = session["session_id"]
            if not SZ.replay_errors(_s1_doc(replay_p), spec):
                return
        sres = await ctx.run(
            C.ROLE_SIZING,
            "s1_sizing",
            [sp],
            [replay_p],
            sess="sizing",
            is_done_fn=lambda: SZ.replay_errors(_s1_doc(replay_p), spec),
        )
        _ok(sres, label="S1 sizing")
        _record_s1_acceptance(
            cdir, loop_state, "s1_sizing", replay_p.name, session_id=sres.session_id
        )
        ctx.save()

    async def _arch_branch() -> None:
        # A repair can change either input even when a previous design exists.
        await asyncio.wait((t_prof, t_sz))
        if t_prof.exception() or t_sz.exception():
            return
        inputs = _s1_design_inputs(cdir, sroot)
        if inputs is None:
            raise RuntimeError("S1 design inputs changed after delivery")
        session = _s1_acceptance(cdir, "s1_architect", *C.S1_DESIGN_OUTPUTS)
        if session is not None and not V.s1_design_errors(cdir, inputs):
            if session.get("session_id") and not sessions.get("architect_session_id"):
                sessions["architect_session_id"] = session["session_id"]
            return
        ares = await ctx.run(
            C.ROLE_ARCHITECT,
            "s1_architect",
            [cdir / name for name in inputs],
            [cdir / name for name in C.S1_DESIGN_OUTPUTS],
            sess="arch",
            res=None,
            architect_section="design",
            ic=json.dumps({"inputs_sha256": SS.canonical_digest(inputs)}),
            is_done_fn=lambda: V.s1_design_errors(cdir, inputs),
        )
        _ok(ares, label="S1 architect")
        _record_s1_acceptance(
            cdir, loop_state, "s1_architect", *C.S1_DESIGN_OUTPUTS, session_id=ares.session_id
        )
        ctx.save()

    async def _prepare_y0() -> C.SessionResult:
        nonlocal e2e_active
        # While the profiler holds the pool, only local preparation is allowed.
        check_stop_state(cdir)
        e_in = [sp, *(p for p in _accuracy_inputs(cdir) if p.is_file())]
        if t_prof.done() and not t_prof.exception():
            e_in.append(recon_p)
            WS.claim_node_leases(
                cdir, "s1_e2e_y0", e2e_rid, _available_nodes(ctx.nodes, loop_state)
            )
        e2e_active = True
        try:
            return await ctx.run(
                C.ROLE_E2E,
                "s1_e2e_y0",
                e_in,
                y0_outs,
                leased=True,
                lease_after=t_prof if ctx.nodes and not t_prof.done() else None,
                task_objective=_P_S1,
                raw=y0_r / "client_raw",
                is_done_fn=_s1_e2e_done,
            )
        finally:
            e2e_active = False
            await ctx.finish_lease("s1_e2e_y0", e2e_rid, elog)

    async def _prepare_if_needed() -> C.SessionResult:
        session = _completed_session(cdir, "s1_e2e_y0")
        if session is not None and _s1_e2e_done():
            return C.SessionResult(session.get("session_id", ""), "COMPLETED", 0, 1, True)
        had_base = _fb_ready()
        try:
            return await _prepare_y0()
        except TimeoutError:
            if had_base or _formal_client_invoked(y0_r) or _evaluate_y0_accuracy(cdir) is None:
                raise
            ctx.save(extra=[str(p.relative_to(cdir)) for p in _accuracy_inputs(cdir)])
            res = await _prepare_y0()
            SS.verify_hmac_seal(cdir, sroot, loop_state["case_instance_id"])
            return res

    async def _y0_branch() -> C.S1Outcome:
        y0_st = str(loop_state.get("y0_status") or "").strip().upper()
        existing_y0 = _rjson(y0_rec_p)
        if (
            isinstance(existing_y0, dict)
            and bool(existing_y0)
            and y0_st in {C.Y0_READY, C.Y0_NOT_RUNNABLE}
            and (y0_st == C.Y0_NOT_RUNNABLE or _fb_ready())
            and _ledger_has_y0(cdir)
        ):
            return C.S1Outcome(
                y0_st, y0_rec_p, fb_p if (y0_st == C.Y0_READY and _fb_ready()) else None
            )

        asha: str | None = None
        y0_rid = f"{cdir.name}_y0_formal"

        def _settle(sha: str, man: dict[str, Any], vres: C.BundleVerificationResult) -> C.S1Outcome:
            out_y0 = _settle_y0_baseline(
                cdir,
                sroot,
                spec,
                loop_state,
                y0_b=y0_b,
                y0_r=y0_r,
                y0_rid=y0_rid,
                sha=sha,
                man=man,
                measurement=vres,
                asha=asha,
                recovered_from_raw=False,
                advance_if_ready=False,
            )
            ctx.save()
            return out_y0

        def _try_reuse_valid_y0() -> C.S1Outcome | None:
            if not _fb_ready() or not _formal_client_invoked(y0_r):
                return None
            ev = V.verify_bundle(y0_r, spec, loop_state, mode="formal_e2e", case_dir=cdir)
            if not ev.passed:
                return None
            man = V._load_obj_strict(y0_b / "handoff_manifest.json", "Y0 handoff")
            sha = V.resolve_manifest_commit(man)
            V.verified_bundle_scripts(y0_b, man)
            meta = V._load_obj_strict(y0_r / "meta_and_git.json", "Y0 metadata")
            inv = V._load_obj_strict(y0_r / "run_invocation.json", "Y0 invocation")
            if not inv.get("run_id") or inv["run_id"] != meta.get("run_id"):
                raise C.GateError(_G15, "Y0 invocation does not match the measured run")
            for doc in (meta, inv):
                commits = {
                    str(doc[k]).strip().lower() for k in ("commit_c", "commit_sha") if k in doc
                }
                if doc.get("case_id") != cdir.name or commits != {sha}:
                    raise C.GateError(_G15, "Y0 case or commit differs from the handoff")
            return _settle(sha, man, ev)

        def _agent_delivery() -> C.S1Outcome | None:
            # Once a client ran, only the original measurement can settle this case.
            if ready := _try_reuse_valid_y0():
                return ready
            _require_unstarted_client()
            return None

        if ready := _agent_delivery():
            return ready
        try:
            eres = await _prepare_if_needed()
        except TimeoutError:
            if ready := _try_reuse_valid_y0():
                return ready
            raise
        if ready := _agent_delivery():
            return ready

        ctx.raw = y0_r / "client_raw"
        e2e_sid = eres.session_id
        bst = _boot_result(eres)

        # Remote work starts only after the profiler has validated a healthy inventory.
        await asyncio.wait((t_prof,))
        if t_prof.cancelled():
            raise asyncio.CancelledError
        if exc := t_prof.exception():
            raise exc
        if bst == "BOOT_CRASH":
            bf_in = [sp, y0_b / "boot_probe_result.json"]
            bkw = {
                "res": e2e_sid or None,
                "rid": f"{cdir.name}_s1_boot_fix",
                "task_objective": _P_BF,
                "is_done_fn": _s1_e2e_done,
            }
            fres = await ctx.run(C.ROLE_E2E, "s1_e2e_boot_fix", bf_in, y0_outs, **bkw)
            if ready := _agent_delivery():
                return ready
            if fres.session_id:
                e2e_sid = fres.session_id
            bst = _boot_result(fres)
            if bst == "BOOT_CRASH":
                raise RuntimeError("S1 e2e boot_fix failed to recover from BOOT_CRASH")

        if bst == C.Y0_NOT_RUNNABLE:
            return _finalize_y0_not_runnable()

        spec_base_sha = str((spec.get("target") or {}).get("base_commit") or "").strip()

        async def _audit_boot_fix_if_needed() -> None:
            nonlocal asha
            man_cur = _rjson(y0_b / "handoff_manifest.json", {}) or {}
            csha = str(
                man_cur.get("commit_sha") or man_cur.get("commit_c") or spec_base_sha
            ).strip()
            if asha is None and not _y0_requires_boot_fix_audit(spec, y0_b, man_cur, csha):
                return
            audit_inputs = [
                sp,
                y0_b / "handoff_manifest.json",
                *V.verified_bundle_scripts(y0_b, man_cur),
            ]
            note = "Verify S1 boot_fix is minimal and semantically equivalent."
            await ctx.auditor(y0_b, csha, "s1_auditor_boot_fix", audit_inputs, note)
            asha = _verify_y0_boot_fix_audit(y0_b, csha)

        await _audit_boot_fix_if_needed()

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
            _evaluate_y0_accuracy(cdir)
            check_stop_state(cdir)
            try:
                s_sha, s_man, s_vres = await ctx.formal(spec, y0_b, y0_r, y0_rid, 0, 1)
            except C.GateError as exc:
                loop_state["formal_run_in_flight"] = None
                ctx.save()
                if _is_shared_s1_fault(exc):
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

        pending_y0_repair = loop_state.pop("y0_repair_pending", None)
        if isinstance(pending_y0_repair, dict) and not _formal_client_invoked(y0_r):
            prev_arch = cdir / str(pending_y0_repair.get("archived_run_dir") or "")
            prev_elog = prev_arch / "engine_logs" if (prev_arch / "engine_logs").is_dir() else elog
            fix_ic = (
                f"Previous controlled Y0 run failed verification and was archived to {prev_arch}: "
                f"{pending_y0_repair.get('error')}\n"
                f"Fix y0_bundle scripts/handoff_manifest.json and ensure {fb_p} and {lock_p} "
                "are valid before re-running Y0."
            )
            fix_in = paths.dedup_paths(
                [
                    sp,
                    *(
                        p
                        for p in (recon_p, arch_md, y0_b / "handoff_manifest.json", prev_elog)
                        if p.exists()
                    ),
                ]
            )
            prev_fix = await ctx.run(
                C.ROLE_E2E,
                "s1_e2e_y0_fix",
                fix_in,
                y0_outs,
                res=e2e_sid or None,
                rid=f"{cdir.name}_s1_e2e_y0_fix",
                task_objective="Repair Y0 using the archived failure evidence. Preserve the locked subset.",
                ic=fix_ic,
                is_done_fn=_s1_e2e_done,
            )
            if prev_fix.session_id:
                e2e_sid = prev_fix.session_id
            _ok(prev_fix, label="S1 e2e Y0 repair")
            await _audit_boot_fix_if_needed()

        had_client_before_formal = _formal_client_invoked(y0_r)
        y0_ok, sha, man, vres, err1, exc1 = await _run_y0_once()
        controlled_y0_ran = not had_client_before_formal and _formal_client_invoked(y0_r)
        err2, exc2 = err1, exc1
        if not y0_ok and (ready := _try_reuse_valid_y0()):
            return ready
        first_client_invoked = _formal_client_invoked(y0_r)

        if not y0_ok and first_client_invoked:
            err2 = (
                f"Y0 formal client was already invoked in attempt 1 ({err1}); "
                "refusing second Y0 formal run in S1 to preserve raw evidence"
            )
            exc2 = (
                exc1 if isinstance(exc1, (C.GateError, FileNotFoundError)) else RuntimeError(err2)
            )
        elif not y0_ok:
            # Level 1 fallback: client never invoked in attempt 1 -> repair on same s1_e2e session.
            elog_tail = _tail_elog_stderr(elog)
            fix_ic = (
                f"S1 Y0 baseline failed before client launch on attempt 1: {err1}\n"
                f"Engine logs dir: {elog}\n"
                f"Fix y0_bundle scripts/handoff_manifest.json and ensure {fb_p} and {lock_p} "
                "are valid before the single Y0 formal run."
            )
            if elog_tail:
                fix_ic = f"{fix_ic}\n\nRecent engine stderr:\n{elog_tail}"
            fix_in = paths.dedup_paths(
                [
                    sp,
                    *[
                        p
                        for p in (
                            recon_p,
                            arch_md,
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
                task_objective="Repair Y0 using the recorded failure. Preserve the locked subset.",
                ic=fix_ic,
                is_done_fn=_s1_e2e_done,
            )
            if ready := _agent_delivery():
                return ready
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
                had_client_before_retry = _formal_client_invoked(y0_r)
                y0_ok, sha, man, vres, err2, exc2 = await _run_y0_once()
                if not had_client_before_retry and _formal_client_invoked(y0_r):
                    controlled_y0_ran = True
                if not y0_ok and (ready := _try_reuse_valid_y0()):
                    return ready

        if not y0_ok:
            # Level 2 fallback: serialize escalation with s1_architect on the single arch session.
            if isinstance(exc2, FileNotFoundError):
                raise RuntimeError(f"S1 Y0 failed with environment crash: {err2}") from exc2
            await asyncio.wait((t_arch,))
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
                f"- Initial error: {err1}\n"
                f"- Recovery outcome: {err2}\n"
                f"- Engine logs dir: {elog}"
            )
            if elog_tail:
                esc_ic = f"{esc_ic}\n\nRecent engine stderr:\n{elog_tail}"
            esc_in = paths.dedup_paths(
                [
                    sp,
                    *[
                        p
                        for p in (
                            recon_p,
                            replay_p,
                            arch_md,
                            lock_p,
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
                architect_section="y0_escalation",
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
                return _finalize_y0_not_runnable(reason=esc_reason)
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
            if controlled_y0_ran and _formal_client_invoked(y0_r):
                # Preserve all raw Y0 evidence in a read-only archive so S1 is never permanently deadlocked.
                arch_dir = Path(tempfile.mkdtemp(prefix="y0_run.prev.", dir=cdir))
                arch_dir.rmdir()
                y0_r.rename(arch_dir)
                y0_r.mkdir(parents=True, exist_ok=True)
                elog.mkdir(parents=True, exist_ok=True)
                loop_state["y0_repair_pending"] = {
                    "error": fail_msg,
                    "archived_run_dir": arch_dir.relative_to(cdir).as_posix(),
                    "gate_code": exc2.gate_code if isinstance(exc2, C.GateError) else None,
                }
                ctx.save()
            if isinstance(exc2, C.GateError):
                raise C.GateError(exc2.gate_code, fail_msg, data=exc2.data) from exc2
            raise RuntimeError(fail_msg) from exc2

        assert vres is not None
        return _settle(sha, man, vres)

    t_prof = asyncio.create_task(_profiler_branch(), name=f"s1-profiler-{cdir.name}")
    t_sz = asyncio.create_task(_sizing_branch(), name=f"s1-sizing-{cdir.name}")
    t_arch = asyncio.create_task(_arch_branch(), name=f"s1-arch-{cdir.name}")
    t_y0 = asyncio.create_task(_y0_branch(), name=f"s1-y0-{cdir.name}")
    all_tasks: list[asyncio.Task[Any]] = [t_prof, t_sz, t_arch, t_y0]
    pending: set[asyncio.Task[Any]] = set(all_tasks)
    branch_errors: list[BaseException] = []
    try:
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            check_stop_state(cdir)
            for task in done:
                if exc := task.exception():
                    if _is_shared_s1_fault(exc):
                        raise exc
                    branch_errors.append(exc)
    finally:
        # Cancel siblings once. A second cancel can interrupt a lease owner's cleanup.
        for task in pending:
            task.cancel()
        await asyncio.gather(*all_tasks, return_exceptions=True)

    if branch_errors:
        if not SS.stop_reason(cdir):
            ctx.save()
        raise branch_errors[0]

    outcome = t_y0.result()
    if not _s1_required_deliverables_ready(cdir, sroot, y0_status=outcome.y0_status):
        raise RuntimeError(
            f"S1_PREPARE finished with incomplete required deliverables (y0_status={outcome.y0_status})"
        )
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
    sizing: SZ.RoundSizing | None = None,
) -> C.S2Outcome:
    """Execute S2_OPTIMIZE with background RoundSizing, architect planning, wave execution, review."""
    check_stop_state(case_dir)
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    sroot = seal_root or paths.DEFAULT_SEAL_ROOT
    spec, ls = SS.load_case_spec(cdir), _load_ls(cdir)
    pfx = paths.attempt_key(round_id, attempt_id)
    rdir = paths.attempt_dir(cdir, round_id, attempt_id)
    rdir.mkdir(parents=True, exist_ok=True)
    wm_p, planned_p = rdir / "wave_manifest.json", rdir / "wave_manifest.planned.json"
    brief_p, sh_p = rdir / "round_context_brief.md", cdir / "shelved_hypotheses.json"
    mr_root = rdir / "module_runs"
    ctx = _Ctx(cdir, rroot, sroot, hooks, C.S2_OPTIMIZE, ls, spec=spec)
    frozen = SS.frozen_attempt(ls, round_id, attempt_id)
    resumed = "planned_wave_manifest_sha256" in frozen
    if any(p.is_symlink() for p in (rdir, wm_p, planned_p, mr_root)):
        raise C.GateError(_G15, f"Invalid S2 attempt paths in {rdir}")
    if resumed:
        V.verify_frozen_wave(rdir, frozen)
        wm = _rjson(planned_p)
        if "wave_manifest_sha256" in frozen:
            live = _rjson(wm_p)
            approved = V.resolve_approved_task_ids(live)
            _verify_approved_modules(ctx, rdir, approved, V.resolve_wave_tasks(live))
            return C.S2Outcome(wm_p, approved, len((_rjson(sh_p) or {}).get("hypotheses") or []))
        # Until review is sealed, the live manifest is only a draft, not the issued plan.
        _wjson(wm_p, wm)
    elif planned_p.exists() or (mr_root.is_dir() and any(mr_root.iterdir())):
        # `loop_state` is the single authority for frozen plans; archive unsealed interrupted drafts.
        draft_arch = Path(tempfile.mkdtemp(prefix="unsealed_s2.prev.", dir=rdir))
        if planned_p.exists():
            planned_p.rename(draft_arch / planned_p.name)
        if mr_root.is_dir() and any(mr_root.iterdir()):
            mr_root.rename(draft_arch / mr_root.name)
    # A design is a planning input, not a condition on already-issued work.
    first_plan = not resumed and (round_id, attempt_id) == (1, 1)
    if first_plan and not _s1_design_ready(cdir, sroot):
        ls.update(stage=C.S1_PREPARE, current_round=0, s2_mode=None)
        ctx.save()
        await run_s1_prepare(cdir, spec, ls, repo_root=rroot, seal_root=sroot, hooks=hooks)

    recon = _verified_recon(cdir, sroot) or {}
    q_set = await _reprobe_quarantined_nodes(
        cdir, spec, ls, rroot, hooks, rdir / "reprobe_logs", sroot
    )
    allowed = _available_nodes(_nodes(spec, recon), ls)
    inventory = WS.node_inventory(recon)
    recon.setdefault("devices_per_node", C.devices_per_node(spec) or 1)
    recon["nodes"] = [inventory.get(n, n) for n in allowed]
    ls |= {"stage": C.S2_OPTIMIZE, "s2_mode": s2_mode}
    ls |= {"current_round": round_id, "current_attempt": attempt_id}
    owns_sizing = sizing is None
    rsz = sizing if sizing is not None else SZ.RoundSizing()

    try:
        # Start round-level background sizing BEFORE architect planning and wave dispatch.
        rsz.start(ctx, round_id, attempt_id)

        rc = _collect_round_context(cdir, round_id, attempt_id, ls)
        eng_repo = _resolve_engine_repo(spec, cdir, hooks)
        source = [eng_repo] if eng_repo else []
        if not resumed:
            ain = _s2_architect_common_inputs(cdir, rc, ls=ls)
            inline_a: str | None = None
            if should_invoke_io_scribe(rc.raw_ctx, rc.raw_dirs):
                sc_in = paths.dedup_paths([*ain, *rc.raw_dirs])
                sc_ic_parts = [_P_SCR]
                if rc.ledger_tail:
                    sc_ic_parts.append(rc.ledger_tail)
                if rc.ce_summary:
                    sc_ic_parts.append(rc.ce_summary)
                sc_ic = _tail("\n\n".join(sc_ic_parts))
                sc = await ctx.run(C.ROLE_IO_SCRIBE, f"{pfx}_io_scribe", sc_in, [brief_p], ic=sc_ic)
                if _ok(sc, brief_p):
                    ain = [brief_p, *ain]
                    inline_a = _tail(rc.ce_summary) if rc.ce_summary else None
                elif rc.ce_summary:
                    budget = max(
                        2048, C.INLINE_CONTEXT_MAX_BYTES - len(rc.ce_summary.encode("utf-8")) - 32
                    )
                    inline_a = _tail(f"{rc.ce_summary}\n\n{_tail(rc.raw_ctx, budget)}")
                else:
                    inline_a = _tail(rc.raw_ctx)
            else:
                inline_a = rc.raw_ctx

            had_prev = wm_p.is_file()
            prev_mt = wm_p.stat().st_mtime_ns if had_prev else None

            def _plan_errors() -> list[str]:
                cand = None if wm_p.is_symlink() else _rjson(wm_p)
                if not (isinstance(cand, dict) and isinstance(cand.get("tasks"), list)):
                    return ["wave_manifest.json missing valid tasks list"]
                if had_prev and wm_p.stat().st_mtime_ns == prev_mt:
                    return ["wave_manifest.json was not updated for this attempt"]
                try:
                    resolved = V.resolve_wave_tasks(cand)
                    _base_commit(cand, ls, spec)
                except C.GateError as exc:
                    return [exc.detail]
                errs: list[str] = []
                for tid, t in resolved.items():
                    if t["role"] != C.ROLE_WORKER:
                        continue
                    if not isinstance(t.get("pixelwise_exact"), bool):
                        errs.append(f"Worker {tid!r} requires boolean pixelwise_exact")
                    ap = t.get("activation_proof")
                    if ap is not None and not V.is_machine_activation_proof(ap):
                        errs.append(
                            f"Worker {tid!r} activation_proof must use machine-evaluable locator "
                            "(marker, regex:<pat>, or <rel_file>::<marker>) and operator predicate "
                            "(e.g. '> 0', '>= 1', '== true', 'present'), not freeform prose"
                        )
                return errs

            at_p = f"{pfx}_architect_plan"
            ares = await ctx.run(
                C.ROLE_ARCHITECT,
                at_p,
                [*ain, *source],
                [wm_p],
                sess="arch",
                architect_section="debug_fix" if s2_mode == C.S2_MODE_DEBUG_FIX else "plan",
                ic=inline_a,
                is_done_fn=_plan_errors,
            )
            wm = None if wm_p.is_symlink() else _rjson(wm_p)
            wm_ok = isinstance(wm, dict) and isinstance(wm.get("tasks"), list)
            wm_fresh = wm_ok and (not had_prev or wm_p.stat().st_mtime_ns != prev_mt)
            if ares.status == "TIMED_OUT" or (not _ok(ares) and not wm_fresh) or not wm_ok:
                st_s = f"(status={ares.status}, exit_code={ares.exit_code}, error={ares.error})"
                raise RuntimeError(
                    f"S2 architect failed to produce valid wave_manifest.json {st_s}"
                )
            for tid, task in V.resolve_wave_tasks(wm).items():
                if task["role"] == C.ROLE_WORKER and not isinstance(
                    task.get("pixelwise_exact"), bool
                ):
                    raise C.GateError(_G15, f"Worker {tid!r} requires boolean pixelwise_exact")
            _base_commit(wm, ls, spec)
            fp = cdir / "accuracy/frozen_base.jsonl"
            if fp.is_symlink() or (not fp.is_file() and ls.get("y0_status") != C.Y0_NOT_RUNNABLE):
                raise C.GateError(_G14, "Missing or invalid accuracy/frozen_base.jsonl")
            if first_plan and not _s1_design_ready(cdir, sroot):
                raise RuntimeError(
                    "S1 design changed during planning; refusing to freeze stale tasks"
                )
            _wjson(planned_p, wm)
            frozen = _update_frozen_attempt(
                ls,
                round_id,
                attempt_id,
                planned_wave_manifest_sha256=_sha256_file(planned_p),
                module_outcomes={},
                accuracy_subset_lock_sha256=_sha256_file(cdir / "accuracy_subset_lock.json"),
                accuracy_base_sha256=_sha256_file(fp) if fp.is_file() else None,
            )
            if wm.get("round_intent"):
                ls["round_intent"] = str(wm["round_intent"])
            ctx.save(extra=[str(planned_p.relative_to(cdir))])

        base_c = _base_commit(wm, ls, spec)
        planned_fp = _wave_definition_fingerprint(wm)
        # The scheduler observes exits and timeouts that a PASS artifact cannot prove.
        outcomes = frozen.setdefault("module_outcomes", {})
        tasks = wm["tasks"]
        rem = [t for t in tasks if t["task_id"] not in outcomes and t.get("status") != "SHELVED"]
        unsched: list[str] = []
        kb_index = None
        if any(t.get("kb_domains") or t.get("kb_ids") for t in rem):
            try:
                kb_index = KB.kb_index(rroot / "kb/data")
            except (OSError, ValueError, TypeError) as exc:
                print(f"Skipping optional S2 KB references: {exc}", file=sys.stderr)

        async def _inv(**kw: Any) -> C.SessionResult:
            t, hb, cd = kw["task"], kw["heartbeat_fn"], kw["case_dir"]
            tid = str(t["task_id"])
            role = str(t.get("role") or C.ROLE_WORKER)
            tdir = mr_root / tid
            if role == C.ROLE_PROFILER:
                outs = [tdir / "worker_result.json"]
                tin = [cd / "case_spec.json", wm_p]
                for opt in (cd / "cluster_model_recon.json", cd / "workload_replay.json"):
                    if opt.exists():
                        tin.append(opt)
                vcmd = None
            else:
                outs = [tdir / "worker_result.json", tdir / "launch_delta.json"]
                if t.get("pixelwise_exact") is not True:
                    outs.append(tdir / "accuracy_min.jsonl")
                tin = [cd / "case_spec.json", wm_p, *_accuracy_inputs(cd)]
                if (base_slice := _resolve_trunk_slice_baseline(cd, ls, base_c)) is not None:
                    tin.append(base_slice)
                vcmd = f"python3 -m rsi verify-bundle --case {cd.name} --mode module_bench --dir {tdir}"
            # The frozen plan is evidence. Normalize only the copy used for the dispatch.
            doms = KB.resolve_ids(kb_index, t.get("kb_domains"))
            ids = KB.resolve_ids(kb_index, t.get("kb_ids"))
            t_payload = dict(t, kb_domains=doms, kb_ids=ids)
            if pcal := (SZ.load_published_model(cd) or {}).get("pending_calibrations"):
                t_payload["pending_calibrations"] = pcal
            kb = {"topic_files": _resolve_kb_domain_files(rroot, doms)}
            kb["entry_ids"] = list(dict.fromkeys([*doms, *ids]))
            rkw = {"kb": kb, "rsm": False, "vcmd": vcmd, "wt": kw["worktree"]}
            rkw |= {"ic": json.dumps(t_payload, ensure_ascii=False, indent=2)}
            rkw |= {"nodes": kw["pool"].nodes, "rid": kw["run_tag"], "pass_fds": (locks[tid],)}
            rkw |= {"elog": kw["engine_log_dir"], "raw": kw["client_raw_dir"]}

            def _worker_done() -> bool | list[str]:
                report = aiperf.as_dict(_rjson(outs[0]))
                if V.module_report_matches(report, tdir, cd, role, statuses={"FAIL"}):
                    return (
                        not outs[0].is_symlink()
                        and WS.counter_evidence(outs[0], role, report) is not None
                    )
                if not all(AR.has_output(p) for p in outs) or not V.module_evidence_present(
                    tdir, report
                ):
                    return False
                return WS.worker_checkout_errors(kw["worktree"], eng_repo, base_c, report)

            if role == C.ROLE_WORKER:
                rkw["is_done_fn"] = _worker_done
            hb()
            res = await ctx.run(role, tid, tin, outs, **rkw)
            hb()
            return res

        def _record_outcome(tid: str, outcome: dict[str, Any]) -> None:
            outcomes[tid] = outcome
            ls["quarantined_nodes"] = sorted(q_set)
            ctx.save()

        with WS.lock_wave_tasks(cdir, rem) as locks:
            # Worktree locks span attempts, but a lease belongs to one execution.
            locked_runs = {(tid, WS.wave_run_tag(cdir, rdir, tid)) for tid in locks}
            held = WS.node_leases(cdir)
            leased = {
                (e["task_id"], e["run_tag"]) for e in held.values() if e["status"] != "QUARANTINED"
            }
            for tid, tag in locked_runs & leased:
                logs = mr_root / tid / "engine_logs"
                if logs.is_symlink() or logs.parent.is_symlink():
                    raise C.GateError(_G15, f"Invalid module path: {logs}")
                await ctx.finish_lease(tid, tag, logs)
            q_set.update(ls.get("quarantined_nodes") or ())
            held = WS.node_leases(cdir)
            held_runs = {(e["task_id"], e["run_tag"]) for e in held.values()}
            eligible = {tid for tid, _ in locked_runs - held_runs}
            blocked = {t["task_id"] for t in rem} - eligible
            rem = [t for t in rem if t["task_id"] in eligible]
            while rem:
                check_stop_state(cdir)
                if not (pools := WS.build_node_pools(recon, rem, q_set | held.keys())):
                    unsched = [t["task_id"] for t in rem]
                    break
                await WS.execute_wave(
                    cdir,
                    rdir,
                    rem,
                    pools,
                    invoke_fn=_inv,
                    on_outcome=_record_outcome,
                    quarantined_nodes=q_set,
                    engine_repo=eng_repo,
                    base_commit=base_c,
                    heartbeat_timeout_s=hooks.heartbeat_timeout_s if hooks else None,
                    cluster_exec_fn=hooks.cluster_exec_fn if hooks else None,
                    spec=spec,
                    loop_state=ls,
                    repo_root=rroot,
                )
                rem = [t for t in rem if t["task_id"] not in outcomes]

        if blocked:
            raise C.GateError(
                C.G08_NODE_LEASE_VIOLATION, f"S2 tasks still in use: {sorted(blocked)}"
            )

        verified, all_fail, all_to, all_ce, mres = {}, list(unsched), [], [], []
        sess_rows = _rjson(cdir / "agent_sessions.json")
        sess_list = sess_rows if isinstance(sess_rows, list) else []
        revalidated = False
        for task in tasks:
            tid = task["task_id"]
            if tid not in outcomes:
                continue
            rec_out = SS.module_outcome(frozen, tid)
            if (
                rec_out.get("status") == "failed"
                and task.get("role") == C.ROLE_WORKER
                and isinstance(leased_ns := rec_out.get("nodes"), list)
                and leased_ns
                and not q_set.intersection(leased_ns)
            ):
                last_s = next(
                    (
                        r
                        for r in reversed(sess_list)
                        if isinstance(r, dict) and r.get("task_id") == tid
                    ),
                    {},
                )
                if last_s.get("status") == "EMPTY_EXIT_EXHAUSTED" and last_s.get("exit_code") in (
                    0,
                    None,
                ):
                    tdir = mr_root / tid
                    wt_rel = rec_out.get("worktree")
                    wt_cand = (
                        (cdir / wt_rel)
                        if isinstance(wt_rel, str) and wt_rel
                        else paths.task_worktree(cdir, tid)
                    )
                    wd_cand = _rjson(tdir / "worker_result.json")
                    vres_cand = V.verify_bundle(
                        tdir, spec, ls, mode="module_bench", case_dir=cdir, leased_nodes=leased_ns
                    )
                    if (
                        vres_cand.passed
                        and isinstance(wd_cand, dict)
                        and not WS.worker_checkout_errors(wt_cand, eng_repo, base_c, wd_cand)
                    ):
                        outcomes[tid] = {
                            "nodes": list(leased_ns),
                            "base_commit_sha": base_c,
                            "result_commit_sha": vres_cand.commit_c,
                            "launch_delta_sha256": _sha256_file(tdir / "launch_delta.json"),
                            "worktree": wt_cand.relative_to(cdir).as_posix()
                            if wt_cand.is_relative_to(cdir)
                            else str(wt_cand),
                            "status": "succeeded",
                        }
                        revalidated = True
            if SS.module_outcome(frozen, tid).get("status") == "timed_out":
                all_to.append(tid)
            elif SZ.verified_module_result(ctx, task, rdir) is not None:
                verified[tid] = task
            else:
                all_fail.append(tid)
            wp = mr_root / tid / "worker_result.json"
            if wp.is_file() and not wp.is_symlink():
                mres.append(wp)
                if ce := WS.counter_evidence(wp, task["role"], _rjson(wp)):
                    all_ce.append(ce)
        if revalidated:
            ctx.save()
        all_ok = list(verified)
        summary = {"succeeded": all_ok, "failed": all_fail, "timed_out": all_to}
        summary |= {"quarantined_nodes": sorted(q_set), "unscheduled_insufficient_nodes": unsched}
        rev_in = paths.dedup_paths(
            [
                *_s2_architect_common_inputs(cdir, rc, brief_p=brief_p),
                *source,
                wm_p,
                planned_p,
                *mres,
            ]
        )
        sic = json.dumps(summary | {"counter_evidences": all_ce}, ensure_ascii=False, indent=2)

        def _review_done() -> bool:
            return AR.has_output(wm_p) and all(
                t.get("status") not in (None, "PENDING")
                for t in V.resolve_wave_tasks(_rjson(wm_p)).values()
            )

        rres = await ctx.run(
            C.ROLE_ARCHITECT,
            f"{pfx}_architect_review",
            rev_in,
            [wm_p, sh_p, cdir / "s1_architecture.md"],
            is_done_fn=_review_done,
            sess="arch",
            architect_section="review",
            ic=sic,
        )
        _ok(rres, label="S2 architect_review")

        sh = _rjson(sh_p, {}) or {}
        V.verify_frozen_wave(rdir, frozen)
        wm_after = None if wm_p.is_symlink() else _rjson(wm_p)
        if _wave_definition_fingerprint(wm_after) != planned_fp:
            raise C.GateError(_G15, "wave_manifest task definition mutated during architect_review")
        approved = V.resolve_approved_task_ids(wm_after)
        _verify_approved_modules(ctx, rdir, approved, verified)

        _update_frozen_attempt(
            ls,
            round_id,
            attempt_id,
            wave_manifest_sha256=_sha256_file(wm_p),
        )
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
                **summary,
                "recorded_at": _now(),
            }
            _wjson(rdir / "s2_wave_feedback.json", fb_doc)
            ls["last_s2_feedback"] = fb_doc
            ls |= {
                "stage": C.S2_OPTIMIZE,
                "round_intent": None,
                "current_round": round_id,
                "current_attempt": attempt_id + 1,
            }
        ctx.save(extra=[str(wm_p.relative_to(cdir))])
        hyps = sh.get("hypotheses") if isinstance(sh, dict) else None
        return C.S2Outcome(wm_p, approved, len(hyps) if isinstance(hyps, list) else 0)
    finally:
        if owns_sizing:
            await rsz.close()


async def run_s3_integrate_and_select(
    case_dir: Path,
    round_id: int,
    attempt_id: int,
    *,
    repo_root: Path | None = None,
    seal_root: Path | None = None,
    hooks: DaemonHooks | None = None,
    sizing: SZ.RoundSizing | None = None,
) -> C.S3Outcome:
    """Execute S3_INTEGRATE: merge, activation, accuracy, sizing C* -> ABBA/Sweep (NO auditor)."""
    check_stop_state(case_dir)
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    sroot = seal_root or paths.DEFAULT_SEAL_ROOT
    spec, ls = SS.load_case_spec(cdir), _load_ls(cdir)
    pfx = paths.attempt_key(round_id, attempt_id)
    rdir = paths.attempt_dir(cdir, round_id, attempt_id)
    wm_p = rdir / "wave_manifest.json"
    if wm_p.is_symlink() or not wm_p.is_file() or not isinstance(wm := _rjson(wm_p), dict):
        raise C.GateError(_G15, f"Missing or invalid wave_manifest.json in {rdir}")
    app_ids = V.resolve_approved_task_ids(wm)
    if not app_ids:
        raise C.GateError(_G15, "S3_INTEGRATE requires at least one APPROVED_FOR_S3 worker task")
    frozen = SS.frozen_attempt(ls, round_id, attempt_id)
    V.verify_frozen_wave(rdir, frozen)

    s3_b = rdir / "s3_bundle"
    s3_log, s3_raw = s3_b / "engine_logs", s3_b / "client_raw"
    s3_log.mkdir(parents=True, exist_ok=True)
    s3_raw.mkdir(parents=True, exist_ok=True)
    eng_repo, base_c = _resolve_engine_repo(spec, cdir, hooks), _base_commit(wm, ls, spec)
    merge_id = f"{pfx}_s3_merge"
    rec_wt = frozen.get("s3_merge_worktree")
    existing_wt = (
        (cdir / rec_wt)
        if isinstance(rec_wt, str) and rec_wt
        else paths.task_worktree(cdir, merge_id)
    )
    s3_wt: Path | None = (
        existing_wt if existing_wt.is_dir() and not existing_wt.is_symlink() else None
    )
    ctx = _Ctx(
        cdir, rroot, sroot, hooks, C.S3_INTEGRATE, ls, s3_wt, elog=s3_log, raw=s3_raw, spec=spec
    )

    _verify_approved_modules(ctx, rdir, app_ids, V.resolve_wave_tasks(wm))

    sp, man_p = cdir / "case_spec.json", s3_b / "handoff_manifest.json"
    sz_rec_p, abba_p = rdir / "sizing_recommendation.json", s3_b / "abba_verdict.json"

    async def _fail(gate: str, msg: str, cat: str | None = None, tids=None) -> C.S3Outcome:
        rp = await route_failure_to_debug_fix(
            ctx, round_id, attempt_id, gate, s3_log, msg, cat, tids or app_ids
        )
        return C.S3Outcome(ok=False, failure_receipt_path=rp)

    def _has_c(sha: str, md: dict[str, Any]) -> bool:
        if not (eng_repo and _is_git(eng_repo)):
            return True
        extra: list[Path] = []
        for k in ("merge_worktree", "worktree", "repo_path", "engine_repo"):
            if isinstance(v := md.get(k), str) and (t := v.strip()):
                p = Path(t).expanduser()
                extra.append((cdir / p).resolve() if not p.is_absolute() else p.resolve())
        return bool(sha) and _ensure_commit_in_engine_repo(eng_repo, sha, [s3_wt, *extra])

    def _merge_digest(manifest: dict[str, Any]) -> str:
        # Python alone replaces the operating point when selection is complete.
        return SS.canonical_digest(
            {k: v for k, v in manifest.items() if k != "locked_operating_point"}
        )

    if "locked_operating_point" in frozen:
        checked = V.verify_bundle(s3_b, spec, ls, mode="s3_gate", case_dir=cdir)
        if not checked.passed:
            return await _fail(checked.gate_code or _G15, "; ".join(checked.violations))
        return C.S3Outcome(True, s3_b, checked.commit_c, frozen["locked_operating_point"])

    await _reprobe_quarantined_nodes(cdir, spec, ls, rroot, hooks, s3_log, sroot)
    ctx.nodes = _nodes(spec, _verified_recon(cdir, sroot))
    prior_merge = "s3_merge_commit_sha" in frozen
    if prior_merge or man_p.is_file():
        man, merged = V.verify_s3_merge(s3_b, spec, ls, case_dir=cdir)
    else:
        merged = None
    if not prior_merge and (merged is None or not merged.passed):
        if eng_repo and _is_git(eng_repo):
            p = _git(eng_repo, "rev-parse", "--verify", "HEAD^{commit}")
            head = h if (p.returncode == 0 and _SHA_RE.fullmatch(h := p.stdout.strip())) else None
            eb = base_c if (base_c and _has_sha(eng_repo, base_c)) else head
            if eb and _has_sha(eng_repo, eb):
                s3_wt = WS.prepare_task_worktree(cdir, eng_repo, task_id=merge_id, base_commit=eb)
                ctx.wt = s3_wt
                _update_frozen_attempt(
                    ls, round_id, attempt_id, s3_merge_worktree=s3_wt.relative_to(cdir).as_posix()
                )
        m_in = [sp, cdir / "loop_state.json", wm_p, *_accuracy_inputs(cdir)]
        for tid in app_ids:
            module = rdir / "module_runs" / tid
            m_in.extend([module / "worker_result.json", module / "launch_delta.json"])
            wt_rel = SS.module_outcome(frozen, tid).get("worktree")
            worktree = (
                (cdir / wt_rel)
                if isinstance(wt_rel, str) and wt_rel
                else paths.task_worktree(cdir, tid)
            )
            if worktree.is_dir() and not worktree.is_symlink():
                m_in.append(worktree)
        merge_nodes = _available_nodes(ctx.nodes, ls)
        mres = await ctx.run(
            C.ROLE_E2E,
            merge_id,
            m_in,
            [s3_b / n for n in _S3_OUTS],
            nodes=merge_nodes,
            sess="e2e",
            rsm=False,
            ic=_P_EP,
            task_objective=(
                "1) Merge only APPROVED_FOR_S3 tasks and run smoke check (verify activation_proof + "
                "deliver full_accuracy.jsonl); 2) Run isolated post-merge submodule benchmarks "
                "(e.g., separate P and D single-pool profiles, <=90s) and save to "
                "s3_bundle/merged_slice_profile.json as both current sizing_s3 input and next-round "
                "S2 baseline; 3) Deliver s3_bundle scripts & handoff_manifest.json."
            ),
        )
        if mres.status != "COMPLETED" or mres.exit_code != 0:
            return await _fail(
                _G13, mres.error or "S3 integration merge failed", "INTEGRATION_CONFLICT"
            )
        man, merged = V.verify_s3_merge(s3_b, spec, ls, case_dir=cdir)
    assert merged is not None
    if not merged.passed:
        category = {_G13: "ACTIVATION_MISSING", _G14: "ACCURACY_FAIL"}
        gate = _G15 if prior_merge else (merged.gate_code or _G15)
        return await _fail(
            gate, "; ".join(merged.violations), category.get(gate, "INTEGRATION_CONFLICT")
        )
    sha = merged.commit_c
    if not _has_c(sha, man):
        return await _fail(
            _G15,
            f"Merged commit_c {sha!r} not found in engine_repo {eng_repo}",
            "INTEGRATION_CONFLICT",
        )
    identity: dict[str, Any] = {
        "s3_merge_commit_sha": sha,
        "s3_merge_digest": _merge_digest(man),
        "full_accuracy_sha256": _sha256_file(s3_b / "full_accuracy.jsonl"),
    }
    msp_p = s3_b / "merged_slice_profile.json"
    if msp_p.is_file() and not msp_p.is_symlink():
        identity["merged_slice_profile_sha256"] = _sha256_file(msp_p)
    if prior_merge:
        if any(frozen.get(k) != val for k, val in identity.items()):
            return await _fail(_G15, "S3 merge changed after verification", "INTEGRATION_CONFLICT")
    else:
        frozen = _update_frozen_attempt(ls, round_id, attempt_id, **identity)
        ctx.save()

    # Sizing may overlap the build, but cannot predict until that build has passed.
    await (sizing or SZ.RoundSizing()).finish(ctx)
    reused_rec = "sizing_recommendation_sha256" in frozen
    available = _available_nodes(ctx.nodes, ls)
    recal_n = int(frozen.get("s4_recalibration_count") or 0)
    if not reused_rec:
        sz_in = [*SZ.sizing_inputs(ctx, round_id, attempt_id), man_p]
        sz_tid = f"{pfx}_sizing_s3" if recal_n == 0 else f"{pfx}_sizing_s3_recal_{recal_n}"
        sz_ic: dict[str, Any] = {"available_nodes": available}
        if recal_n > 0:
            fb_p = rdir / "s4_calibrations" / f"cal_{recal_n}" / "s4_calibration_feedback.json"
            sz_ic["s4_recalibration_index"] = recal_n
            if fb_doc := _rjson(fb_p):
                sz_ic["s4_calibration_feedback"] = fb_doc
        sres = await ctx.run(
            C.ROLE_SIZING,
            sz_tid,
            sz_in,
            [sz_rec_p],
            sess="sizing",
            ic=json.dumps(sz_ic, ensure_ascii=False),
        )
        if not _ok(sres, sz_rec_p, jdict=True):
            ls["stage"], ls["current_round"], ls["current_attempt"] = (
                C.S3_INTEGRATE,
                round_id,
                attempt_id,
            )
            ctx.save()
            raise RuntimeError(
                f"S3 sizing dispatch failed; s3_bundle preserved for retry "
                f"(status={sres.status}, exit_code={sres.exit_code}, error={sres.error})"
            )

    try:
        if reused_rec:
            V.verify_frozen_artifact(frozen, "sizing_recommendation_sha256", sz_rec_p)
        elif sz_rec_p.is_symlink():
            raise C.GateError(_G15, "Sizing recommendation cannot be a symlink")
        if _merge_digest(_rjson(man_p)) != frozen["s3_merge_digest"]:
            raise C.GateError(_G15, "S3 merge changed while selecting the operating point")
        V.verified_bundle_scripts(s3_b, man)
        sz_allowed = list(frozen.get("sizing_allowed_nodes") or available)
        rec_info = V.validate_sizing_recommendation(
            _rjson(sz_rec_p), spec, allowed_nodes=sz_allowed
        )
        sel_c = int(rec_info["concurrency_c_star"])
        sel_pool = dict(rec_info["pool_config"])
        pred_tps = float(rec_info["predicted_tok_s_per_unit"])
        dv_sel: list[str] = []
        used_gpus, sel_nodes = V.resolve_deployment(
            spec,
            {k: v for k, v in man.items() if k != "locked_operating_point"},
            {"pool_config": sel_pool},
            allowed_nodes=sz_allowed,
            violations=dv_sel,
        )
        if dv_sel or used_gpus <= 0:
            detail = "; ".join(dv_sel) if dv_sel else f"used_gpus={used_gpus}"
            raise C.GateError(_G15, f"S3 sizing_direct deployment invalid: {detail}")
        if not reused_rec:
            frozen.update(
                sizing_recommendation_sha256=_sha256_file(sz_rec_p),
                baseline_commit_sha=V.resolve_baseline_commit(ls),
                sizing_allowed_nodes=sz_allowed,
            )
    except C.GateError as exc:
        if exc.gate_code != _G15:
            raise
        return await _fail(exc.gate_code, exc.detail, "ABBA_FAIL")

    lop = dict(man.get("locked_operating_point") or {}) | {
        "candidate_concurrency": sel_c,
        "concurrency": sel_c,
        "selection_method": "sizing_direct",
        "pool_config": sel_pool,
        "used_gpus": int(used_gpus),
    }
    if sel_nodes:
        lop["nodes"] = list(sel_nodes)
    else:
        lop.pop("nodes", None)
    for k in ("split_config", "topology"):
        if k in sel_pool:
            lop[k] = sel_pool[k]
        else:
            lop.pop(k, None)
    verdict = {
        "passed": True,
        "verdict": "PASS",
        "selection_method": "sizing_direct",
        "abba_verified": False,
        "sweep_triggered": False,
        "recommended_concurrency": sel_c,
        "selected_concurrency": sel_c,
        "concurrency": sel_c,
        "predicted_tok_s_per_unit": pred_tps,
        "observed_at_c_star_tok_s_per_unit": None,
        "measured_tok_s_per_unit": None,
        "selected_tok_s_per_unit": pred_tps,
        "signed_error_pct": None,
        "sizing_error_pct": None,
        "selected_pool_config": sel_pool,
        "pool_config": sel_pool,
        "selected_physical_device_count": int(used_gpus),
        "selected_operating_point": lop,
        "accuracy_score": merged.metrics["accuracy_score"],
        "trials": [],
    }
    _wjson(man_p, man | {"locked_operating_point": lop})
    _wjson(abba_p, verdict)
    _update_frozen_attempt(
        ls,
        round_id,
        attempt_id,
        handoff_manifest_sha256=_sha256_file(man_p),
        abba_verdict_sha256=_sha256_file(abba_p),
        locked_operating_point=lop,
    )
    gres = V.verify_bundle(s3_b, spec, ls, mode="s3_gate", case_dir=cdir)
    if not gres.passed:
        return await _fail(gres.gate_code or _G15, "; ".join(gres.violations) or "s3_gate failed")
    ls["stage"] = C.S4_FORMAL
    ls["active_agent_sessions"][_SESS["e2e"]] = None
    ctx.save()
    return C.S3Outcome(True, s3_b, sha, lop)


def _collect_s4_activation_proofs(
    rdir: Path,
    wm: dict[str, Any],
    man: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, set[str]]]:
    """Collect activation_proof specs for approved/merged tasks to check S4 forbidden_fallbacks."""
    approved_ids = V.resolve_approved_task_ids(wm) if wm else []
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
    """Execute S4_FORMAL: zero-cache measurement, independent audit, then ledger append."""
    check_stop_state(case_dir)
    cdir = Path(case_dir).resolve()
    rroot = (repo_root or _repo_root_default()).resolve()
    sroot = seal_root or paths.DEFAULT_SEAL_ROOT
    spec, ls = SS.load_case_spec(cdir), _load_ls(cdir)
    SS.verify_hmac_seal(cdir, sroot, ls["case_instance_id"])
    ctx = _Ctx(cdir, rroot, sroot, hooks, C.S4_FORMAL, ls, spec=spec)
    rdir = paths.attempt_dir(cdir, round_id, attempt_id)
    bdir, s4_r = rdir / "s3_bundle", rdir / "s4_run"
    rid = f"{cdir.name}_r{round_id}_a{attempt_id}_s4"
    if entry := _find_ledger_entry(cdir, rid, slot=(round_id, attempt_id)):
        return await _project_s4_terminal(ctx, entry)
    if (ls.get("stage"), ls.get("current_round"), ls.get("current_attempt")) != (
        C.S4_FORMAL,
        round_id,
        attempt_id,
    ):
        raise C.GateError(_G15, f"Not the active S4 attempt: {rid}")
    if Path(s3_bundle_dir).absolute() != bdir or s4_r.resolve() != s4_r:
        raise C.GateError(_G15, f"Unexpected S4 bundle or run path for {rid}")
    wm_p, s4_log = rdir / "wave_manifest.json", s4_r / "engine_logs"
    frozen = SS.frozen_attempt(ls, round_id, attempt_id)
    lop = frozen.get("locked_operating_point")
    if not isinstance(lop, dict) or not lop:
        raise C.GateError(_G15, f"Missing frozen S3 selection for {rid}")

    def _check_s3() -> C.BundleVerificationResult:
        if bdir.resolve() != bdir:
            raise C.GateError(_G15, "S3 bundle path must not contain symlinks")
        result = V.verify_bundle(bdir, spec, ls, mode="s3_gate", case_dir=cdir)
        if not result.passed:
            raise C.GateError(result.gate_code or _G15, "; ".join(result.violations))
        return result

    def _check_measurement(selection: C.BundleVerificationResult) -> C.BundleVerificationResult:
        return V.verify_formal_measurement_only(
            s4_r, spec, expected_run_id=rid, selection=selection, locked_point=lop, loop_state=ls
        )

    async def _fail(
        gate: str, msg: str, cat: str, tids: list[str] | None = None
    ) -> C.FormalOutcome:
        ls["formal_run_in_flight"] = None
        await route_failure_to_debug_fix(ctx, round_id, attempt_id, gate, s4_log, msg, cat, tids)
        return C.FormalOutcome(audit_verdict="CRASHED")

    recal_n = int(frozen.get("s4_recalibration_count") or 0)
    can_recal_s3 = str(lop.get("selection_method") or "") == "sizing_direct" and recal_n < 1

    def _recalibrate_to_s3(feedback: dict[str, Any]) -> C.FormalOutcome:
        cal_dir = rdir / "s4_calibrations" / f"cal_{recal_n + 1}"
        if cal_dir.exists():
            shutil.rmtree(cal_dir)
        cal_dir.mkdir(parents=True, exist_ok=True)
        if s4_r.exists():
            shutil.move(str(s4_r), str(cal_dir / "s4_run"))
        sz_p = rdir / "sizing_recommendation.json"
        if sz_p.is_file():
            shutil.move(str(sz_p), str(cal_dir / "sizing_recommendation.json"))
        _wjson(cal_dir / "s4_calibration_feedback.json", feedback)
        hm_clean = {
            k: v
            for k, v in (_rjson(bdir / "handoff_manifest.json") or {}).items()
            if k != "locked_operating_point"
        }
        _wjson(bdir / "handoff_manifest.json", hm_clean)
        (bdir / "abba_verdict.json").unlink(missing_ok=True)
        frozen["s4_recalibration_count"] = recal_n + 1
        for k in (
            "sizing_recommendation_sha256",
            "sizing_allowed_nodes",
            "handoff_manifest_sha256",
            "abba_verdict_sha256",
            "locked_operating_point",
        ):
            frozen.pop(k, None)
        ls["formal_run_in_flight"] = None
        ls["stage"] = C.S3_INTEGRATE
        ctx.save()
        return C.FormalOutcome(audit_verdict="RECALIBRATE_S3")

    selection = _check_s3()
    sha = selection.commit_c
    man = _rjson(bdir / "handoff_manifest.json")
    inf = ls.get("formal_run_in_flight")
    if inf and (inf.get("run_id") != rid or inf.get("commit_c") != sha):
        raise C.GateError(_G15, f"In-flight measurement conflicts with {rid}")
    if not (inf or _formal_client_invoked(s4_r) or (s4_r / "audit_receipt.json").exists()):
        measured = None
        for pre_try in range(2):
            try:
                _, _, measured = await ctx.formal(
                    spec, bdir, s4_r, rid, round_id, attempt_id, selection=selection
                )
                break
            except Exception as exc:
                is_gate = isinstance(exc, C.GateError)
                if is_gate and exc.gate_code in {_G03, _G02, _G12}:
                    raise
                if pre_try == 0 and not _formal_client_invoked(s4_r):
                    arch_d = s4_r / "pre_launch_retry_1"
                    arch_d.mkdir(parents=True, exist_ok=True)
                    for item in list(s4_r.iterdir()):
                        if item.name not in {"client_raw", "engine_logs", arch_d.name}:
                            shutil.move(str(item), str(arch_d / item.name))
                    ls["formal_run_in_flight"] = None
                    ctx.save()
                    await _reprobe_quarantined_nodes(cdir, spec, ls, rroot, hooks, s4_log, sroot)
                    continue
                if is_gate and exc.gate_code == _G12:
                    raise
                if is_gate:
                    return await _fail(exc.gate_code, exc.detail, "FORMAL_CONTRACT_FAIL")
                return await _fail(_G15, f"S4 formal benchmark crashed: {exc}", "RUNTIME_CRASH")
        measured = _check_measurement(selection)
    else:
        measured = _check_measurement(selection)
    if not measured.passed:
        return await _fail(
            measured.gate_code or _G15, "; ".join(measured.violations), "FORMAL_CONTRACT_FAIL"
        )

    wm = _rjson(wm_p, {}) or {}
    s4_proofs, fb_to_tids = _collect_s4_activation_proofs(rdir, wm, man)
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

    if can_recal_s3 and not (s4_r / "audit_receipt.json").exists():
        sz_doc = _rjson(rdir / "sizing_recommendation.json") or {}
        rop = aiperf.as_dict(sz_doc.get("recommended_operating_point"))
        pred_tps = float(rop.get("predicted_tok_s_per_unit") or 0.0)
        obs_tps = float(measured.metrics.get("tok_s_per_unit") or 0.0)
        sla_ok = bool(V.evaluate_sla_tiers(measured.metrics, spec))
        tol = V._extract_spec_tolerance_pct(spec, required=False)
        if tol is None:
            tol = float(C.DEFAULT_SIZING_ABBA_ERROR_TOLERANCE_PCT)
        signed_err, err_dir = V._signed_error_info(pred_tps, obs_tps)
        abs_err = round(abs(signed_err), 4) if signed_err is not None else 0.0
        if not sla_ok or (pred_tps > 0.0 and abs_err > tol):
            return _recalibrate_to_s3(
                {
                    "schema_version": "rsi.s4_calibration_feedback.v1",
                    "case_id": cdir.name,
                    "round": round_id,
                    "attempt": attempt_id,
                    "calibration_index": recal_n + 1,
                    "commit_sha": sha,
                    "measured_ok": True,
                    "tested_operating_point": lop,
                    "predicted_tok_s_per_unit": pred_tps,
                    "observed_tok_s_per_unit": obs_tps,
                    "signed_error_pct": signed_err,
                    "sizing_error_pct": abs_err,
                    "error_direction": err_dir,
                    "tolerance_pct": tol,
                    "sla_satisfied": sla_ok,
                    "metrics": dict(measured.metrics),
                    "reason": "sla_miss_in_s4"
                    if not sla_ok
                    else "sizing_prediction_outside_tolerance",
                }
            )

    idoc = dict(ls.get("formal_run_in_flight") or {})
    rrel, brel = str(s4_r.relative_to(cdir)), str(bdir.relative_to(cdir))
    m_at = idoc.get("measurement_completed_at") or _now()
    fl = _in_flight("s4", rid, rid, round_id, attempt_id, rrel, brel, sha, phase="AWAITING_AUDIT")
    ls["formal_run_in_flight"] = idoc | fl | {"measurement_completed_at": m_at}
    ctx.save()

    aud_in = [
        cdir / "case_spec.json",
        *_accuracy_inputs(cdir),
        rdir / "sizing_recommendation.json",
        bdir / "handoff_manifest.json",
        *V.verified_bundle_scripts(bdir, man),
        bdir / "full_accuracy.jsonl",
        bdir / "abba_verdict.json",
        bdir / "client_raw",
        *(s4_r / name for name in C.FORMAL_FILES),
        s4_r / "client_raw",
        s4_log,
    ]
    rec_wt = frozen.get("s3_merge_worktree")
    merge_wt = (
        (cdir / rec_wt)
        if isinstance(rec_wt, str) and rec_wt
        else paths.task_worktree(cdir, f"{paths.attempt_key(round_id, attempt_id)}_s3_merge")
    )
    for path in (merge_wt, s4_r / "effective_config.json"):
        if path.exists() and not path.is_symlink():
            aud_in.append(path)
    note = f"Independent post-run audit: compare base={_base_commit(wm, ls, spec)} with commit_c={sha}."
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
    SS.verify_hmac_seal(cdir, sroot, ls["case_instance_id"])
    selection = _check_s3()
    vres = _check_measurement(selection)
    if not vres.passed:
        return await _fail(_G15, "; ".join(vres.violations), "FORMAL_CONTRACT_FAIL")
    notes = ""
    for nk in ("notes_excerpt", "notes", "rejection_reason", "reason"):
        if isinstance(nv := ar.get(nk), str) and nv.strip():
            notes = nv.strip()
            break
    tps = float(vres.metrics.get("tok_s_per_unit", 0.0))
    sla = bool(V.evaluate_sla_tiers(vres.metrics, spec))
    pch = ls.get("best_champion")
    cand_rec = {"operating_point": lop, "tok_s_per_unit": tps, "sla_satisfied": sla}
    no_prev = not isinstance(pch, dict) or pch.get("tok_s_per_unit") is None
    beats = no_prev or reconcile_champion_comparison(pch, cand_rec)["candidate_beats_baseline"]
    et, verd = ("S4_FORMAL_PASS", "PASS") if aok else ("S4_FORMAL_REJECTED", "REJECT")
    evidence = {}
    if not aok:
        reason = f"Auditor rejected S4 formal run (verdict={rver}, commit_bound_ok={bound}, files_sha256_ok={files_ok})"
        evidence["notes_excerpt"] = "; ".join(filter(None, (reason, files_reason, notes)))
    elif "baseline_workload" not in ls:
        # The ledger can outlive a crash before the first successful bringup is projected.
        evidence["baseline_workload"] = V.workload_without_window(vres.workload)
    entry = ctx.ledger(
        rid,
        et,
        round_id,
        attempt_id,
        sha,
        vres.physical_device_count,
        rrel,
        verd,
        base_trunk_sha=_base_commit(wm, ls, spec),
        is_new_champion=bool(aok and sla and beats),
        tps=tps,
        sla_satisfied=sla,
        metrics=vres.metrics,
        acc=selection.metrics["accuracy_score"],
        audit_sha=_sha256_file(ar_p),
        **evidence,
    )
    return await _project_s4_terminal(ctx, entry)


async def _project_s4_terminal(ctx: _Ctx, entry: dict[str, Any]) -> C.FormalOutcome:
    """Apply the sealed decision once, without re-running the client, audit or comparison."""
    cdir, ls = ctx.cdir, ctx.ls
    rnd, att, rid = entry["round"], entry["attempt"], entry["run_id"]
    rdir = paths.attempt_dir(cdir, rnd, att)
    s4_r, bdir = rdir / "s4_run", rdir / "s3_bundle"
    verdict = {
        "S4_FORMAL_PASS": "PASS",
        "S4_FORMAL_REJECTED": "REJECT",
        "INTERRUPTED_INCOMPLETE": "CRASHED",
    }.get(entry["entry_type"])
    if not verdict or entry.get("run_dir") != str(s4_r.relative_to(cdir)):
        raise C.GateError(_G02, f"Ledger run directory or type mismatch for {rid}")
    digest = SS.canonical_digest(entry)
    if (ls["current_round"], ls["current_attempt"]) > (rnd, att):
        return C.FormalOutcome(digest, verdict)
    if (ls["current_round"], ls["current_attempt"]) != (rnd, att):
        raise C.GateError(_G02, f"Ledger is ahead of active S4 attempt: {rid}")
    frozen = SS.frozen_attempt(ls, rnd, att)
    ar_p = s4_r / "audit_receipt.json"
    if verdict != "CRASHED" and (
        entry.get("audit_verdict") != verdict
        or entry.get("commit_sha") != frozen.get("s3_merge_commit_sha")
        or ar_p.is_symlink()
        or not ar_p.is_file()
        or _sha256_file(ar_p) != entry.get("audit_receipt_sha256")
    ):
        raise C.GateError(_G02, f"Sealed S4 decision conflicts with the audit or commit: {rid}")
    ls["formal_run_in_flight"] = None
    if verdict != "PASS":
        rejected = verdict == "REJECT"
        msg = entry.get("notes_excerpt") or (
            "Auditor rejected S4 formal run"
            if rejected
            else "Interrupted formal benchmark exited with incomplete raw export"
        )
        await route_failure_to_debug_fix(
            ctx,
            rnd,
            att,
            _G16 if rejected else _G15,
            s4_r / "engine_logs",
            msg,
            "AUDITOR_REJECT" if rejected else "RUNTIME_CRASH",
            extra_evidence_paths=[ar_p] if rejected else [],
        )
        return C.FormalOutcome(digest, verdict)

    new_ch = entry["is_new_champion"]
    if not isinstance(new_ch, bool) or (new_ch and not entry["sla_satisfied"]):
        raise C.GateError(_G02, f"Invalid champion decision: {rid}")
    fb, fa = cdir / "accuracy/frozen_base.jsonl", bdir / "full_accuracy.jsonl"
    first_reference = (
        ls.get("y0_status") == C.Y0_NOT_RUNNABLE and frozen.get("accuracy_base_sha256") is None
    )
    if first_reference:
        source = fb if fb.exists() else fa
        if (
            source.is_symlink()
            or not source.is_file()
            or _sha256_file(source) != frozen["full_accuracy_sha256"]
        ):
            raise C.GateError(_G02, f"First accuracy reference changed for {rid}")
        if source == fa:
            SS._atomic_write_bytes(fb, fa.read_bytes())
        ls["y0_status"] = C.Y0_READY
    if "baseline_workload" in entry:
        ls["baseline_workload"] = entry["baseline_workload"]
    args = (
        entry["commit_sha"],
        str(bdir.relative_to(cdir)),
        frozen["locked_operating_point"],
        entry["tok_s_per_unit"],
        entry["recorded_at"],
    )
    ls["working_trunk"] = _ptr(*args, source_round=rnd)
    if new_ch:
        ls["best_champion"] = _ptr(*args, ledger_run_id=rid)
    ls["active_failure_receipt"] = dict(_NO_FAIL)
    ls |= {"stage": C.S2_OPTIMIZE, "s2_mode": C.S2_MODE_DEV_OPT, "round_intent": None}
    ls |= {"current_round": rnd + 1, "current_attempt": 1}
    ctx.save(extra=[str(ar_p.relative_to(cdir))])
    return C.FormalOutcome(digest, "PASS", new_ch, first_reference)


async def _default_remote_probe(
    nodes,
    rtag,
    rroot: Path,
    spec,
    cdir: Path,
    elog: Path,
    *,
    timeout_s: float = 90.0,
) -> dict[str, Any]:
    unknown: dict[str, Any] = {"probe_succeeded": False, "alive": None, "healthy": False}
    tool = rroot / "tools/managed_cluster_exec.py"
    if not tool.exists() or not nodes:
        return unknown
    eff_to = max(1.0, float(timeout_s))
    argv = [sys.executable, str(tool), "--probe-only", "--nodes", ",".join(nodes)]
    argv += ["--run-tag", rtag, "--case-id", cdir.name, "--timeout-s", f"{eff_to:.1f}"]
    opt_argv, _ = WS._resolve_cluster_exec_options(
        spec=spec, case_dir=cdir, engine_log_dir=elog, action="probe_only"
    )
    argv.extend(opt_argv)
    env = WS._control_plane_env(
        RSI_CASE_ID=cdir.name,
        RSI_ALLOWED_NODES=",".join(nodes),
        RSI_RUN_ID=rtag,
    )
    pipe = asyncio.subprocess.PIPE
    proc: asyncio.subprocess.Process | None = None
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv, stdout=pipe, stderr=pipe, env=env, start_new_session=True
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
    probe_timeout_s: float = 60.0,
) -> Literal[
    "NOOP",
    "REATTACHED",
    "PROBE_UNKNOWN",
    "RECOVERED_FROM_RAW",
    "ROLLED_BACK_TO_DEBUG_FIX",
]:
    cdir, rroot = Path(case_dir).resolve(), (repo_root or _repo_root_default()).resolve()
    sroot, inst = seal_root or paths.DEFAULT_SEAL_ROOT, str(ls["case_instance_id"])
    inf = ls.get("formal_run_in_flight")
    if not isinstance(inf, dict):
        if ls.get("stage") != C.S4_FORMAL:
            return "NOOP"
        rnd, att = ls["current_round"], ls["current_attempt"]
        rid = f"{cdir.name}_r{rnd}_a{att}_s4"
        if entry := _find_ledger_entry(cdir, rid, slot=(rnd, att)):
            SS.verify_hmac_seal(cdir, sroot, inst)
            await _project_s4_terminal(_Ctx(cdir, rroot, sroot, hooks, C.S4_FORMAL, ls), entry)
        return "NOOP"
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

    if entry := _find_ledger_entry(cdir, rid, slot=(rnd, att) if is_s4 else None):
        SS.verify_hmac_seal(cdir, sroot, inst)
        if is_s4:
            await _project_s4_terminal(_Ctx(cdir, rroot, sroot, hooks, C.S4_FORMAL, ls), entry)
            return "NOOP"
        if "baseline_workload" in entry:
            ls["baseline_workload"] = entry["baseline_workload"]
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

    # Recovery establishes completeness only; normal settlement owns audit and scoring.
    measured = V.verify_formal_measurement_only(rdir, spec)
    tid = _formal_task_id(rid, rnd)
    leases = WS.node_leases(cdir)
    if not probe_ok and (not measured.passed or set(nodes).intersection(leases)):
        return "PROBE_UNKNOWN"
    # The client can finish exporting before the ordinary finally block runs.
    if not measured.passed and not leases:
        WS.claim_node_leases(cdir, tid, rtag, nodes)
    ctx = _Ctx(cdir, rroot, sroot, hooks, ls["stage"], ls, spec=spec)
    await ctx.finish_lease(tid, rtag, rdir / "engine_logs")
    if measured.passed:
        if is_s4:
            ls["stage"] = C.S4_FORMAL
            m_at = inf.get("measurement_completed_at") or _now()
            bpath, rsha = str(inf.get("bundle_dir") or ""), measured.commit_c or sha
            fl = _in_flight("s4", rid, rtag, rnd, att, rrel, bpath, rsha, phase="AWAITING_AUDIT")
            ls["formal_run_in_flight"] = inf | fl | {"measurement_completed_at": m_at}
            _save_seal(cdir, ls, sroot)
            return "RECOVERED_FROM_RAW"
        bpath = str(inf.get("bundle_dir") or "y0_bundle")
        y0_b = (cdir / bpath).resolve()
        man_y0 = _rjson(y0_b / "handoff_manifest.json", {}) or {}
        _settle_y0_baseline(
            cdir,
            sroot,
            spec,
            ls,
            y0_b=y0_b,
            y0_r=rdir,
            y0_rid=rid,
            sha=measured.commit_c,
            man=man_y0,
            measurement=measured,
            recovered_from_raw=True,
            advance_if_ready=True,
        )
        _save_seal(cdir, ls, sroot)
        return "RECOVERED_FROM_RAW"

    et = "INTERRUPTED_INCOMPLETE"
    entry = _write_ledger(
        cdir, sroot, inst, rid, et, rnd, att, sha, C.device_capacity(spec) or 1, rrel, et, status=et
    )
    ls["formal_run_in_flight"] = None
    if not is_s4:
        ls |= {"stage": C.S1_PREPARE, "current_round": 0, "current_attempt": 1}
        _save_seal(cdir, ls, sroot)
        return "ROLLED_BACK_TO_DEBUG_FIX"
    await _project_s4_terminal(ctx, entry)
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
    probe_timeout_s: float = 60.0,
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
    ctx: _Ctx,
    round_id: int,
    attempt_id: int,
    gate_code: str | None,
    raw_log_dir: Path,
    error_summary: str,
    failure_category: str | None = None,
    suspected_task_ids: list[str] | None = None,
    *,
    extra_evidence_paths: Sequence[Path] | None = None,
) -> Path:
    """Report the active attempt's failure without inheriting its worktree or nodes."""
    cdir, ls, failed_stage = ctx.cdir, ctx.ls, ctx.stage
    reporter = _Ctx(cdir, ctx.rroot, ctx.sroot, ctx.hooks, failed_stage, ls)
    ldir = raw_log_dir.resolve()
    pfx = paths.attempt_key(round_id, attempt_id)
    rdir = paths.attempt_dir(cdir, round_id, attempt_id)
    rdir.mkdir(parents=True, exist_ok=True)
    rcpt_p, brief_p = rdir / "failure_receipt.json", rdir / "round_context_brief.md"
    extra_ps = paths.dedup_paths(
        [Path(p).resolve() for p in (extra_evidence_paths or ()) if Path(p).exists()]
    )
    ev_ps = paths.dedup_paths([p for p in (ldir, *extra_ps) if p.exists()])
    distilled = error_summary
    if should_invoke_io_scribe(error_summary, [ldir]):
        ic = f"Summarize failure logs for {failed_stage} ({gate_code}): {error_summary}"
        skw = {"ic": ic, "s2_mode": C.S2_MODE_DEBUG_FIX}
        sc = await reporter.run(C.ROLE_IO_SCRIBE, f"{pfx}_failure_scribe", ev_ps, [brief_p], **skw)
        if _ok(sc, brief_p):
            distilled = brief_p.read_text("utf-8")
            if error_summary and error_summary not in distilled:
                distilled = f"{error_summary}\n\n{distilled}"
            ev_ps.append(brief_p)
        else:
            distilled = _tail(error_summary)

    def _rel_ev(p: Path) -> str:
        return str(p.relative_to(cdir)) if p.is_relative_to(cdir) else str(p)

    ev_strs = [_rel_ev(p) for p in ev_ps]
    audit_ev = next((_rel_ev(p) for p in extra_ps if p.name == "audit_receipt.json"), None)

    cat_map = {_G13: "ACTIVATION_MISSING", _G14: "ACCURACY_FAIL", _G16: "AUDITOR_REJECT"}
    cat_map[_G15] = "FORMAL_CONTRACT_FAIL" if failed_stage == C.S4_FORMAL else "ABBA_FAIL"
    def_cat = "INTEGRATION_CONFLICT" if failed_stage == C.S3_INTEGRATE else "RUNTIME_CRASH"
    identity = {
        "schema_version": "rsi.failure_receipt.v1",
        "case_id": cdir.name,
        "round": round_id,
        "attempt": attempt_id,
        "failed_stage": failed_stage,
        "triggered_gate_id": gate_code or "NONE",
        "failure_category": failure_category or cat_map.get(gate_code or "", def_cat),
    }
    if not rcpt_p.is_file():
        ic = json.dumps(identity, ensure_ascii=False) + "\n" + _tail(distilled)
        await reporter.run(
            C.ROLE_E2E,
            f"{pfx}_failure_receipt",
            ev_ps,
            [rcpt_p],
            task_objective="Report the failure and supporting evidence without remeasuring.",
            ic=ic,
            sess="e2e" if failed_stage == C.S3_INTEGRATE else None,
            s2_mode=C.S2_MODE_DEBUG_FIX,
        )
    doc = _rjson(rcpt_p)
    doc = dict(doc) if isinstance(doc, dict) else {}
    doc.update(identity, error_summary=error_summary)
    doc.setdefault("counter_evidence", {})
    doc.setdefault("created_at", _now())
    doc.setdefault("io_scribe_summary", distilled)
    doc.setdefault("suspected_task_ids", list(suspected_task_ids or []))
    existing_ev = doc.get("evidence_paths")
    refs = [p for p in existing_ev if isinstance(p, str)] if isinstance(existing_ev, list) else []
    doc["evidence_paths"] = list(dict.fromkeys([*refs, *ev_strs]))
    if audit_ev:
        doc["audit_receipt_path"] = audit_ev
    focus = str(doc.get("recommended_debug_focus") or "").strip()
    if error_summary not in focus:
        doc["recommended_debug_focus"] = f"{error_summary}\n{focus}".strip()
    if doc != _rjson(rcpt_p):
        _wjson(rcpt_p, doc)
    ls.setdefault("active_agent_sessions", {})[_SESS["e2e"]] = None
    afr = {"present": True, "gate_code": gate_code, "source_stage": failed_stage}
    afr |= {"summary": error_summary[:500], "receipt_path": str(rcpt_p.relative_to(cdir))}
    ls |= {"stage": C.S2_OPTIMIZE, "s2_mode": C.S2_MODE_DEBUG_FIX, "current_round": round_id}
    ls |= {"current_attempt": attempt_id + 1, "active_failure_receipt": afr, "round_intent": None}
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

    if ls.get("formal_run_in_flight") or ls.get("stage") == C.S4_FORMAL:
        rec_action = await reconcile_interrupted_formal_run(cdir, spec, ls, **ckw)
        ls = _load_ls(cdir)
        if rec_action in {"REATTACHED", "PROBE_UNKNOWN"}:
            return _exit(rec_action)
    rsz = SZ.RoundSizing()
    steps = 0
    resilient = (
        hooks.resilient_gates
        if (hooks and hooks.resilient_gates is not None)
        else (max_steps is None)
    )
    backoff_s = max(0.0, float(hooks.gate_backoff_s if hooks else 5.0))

    def _record_gate_block(stage: str, gate_code: str | None, msg: str) -> None:
        cur = _load_ls(cdir)
        prev = (
            cur.get("active_gate_block") if isinstance(cur.get("active_gate_block"), dict) else {}
        )
        same = (
            prev.get("present")
            and prev.get("stage") == stage
            and prev.get("gate_code") == gate_code
        )
        count = int(prev.get("consecutive_blocks") or 0) + 1 if same else 1
        blk: dict[str, Any] = {
            "present": True,
            "stage": stage,
            "gate_code": gate_code or "STAGE_BLOCKED",
            "message": msg[:1000],
            "consecutive_blocks": count,
            "first_blocked_at": prev.get("first_blocked_at") if same else _now(),
            "updated_at": _now(),
        }
        if isinstance(y0_rep := cur.get("y0_repair_pending"), dict) and y0_rep.get(
            "archived_run_dir"
        ):
            blk["archived_run_dir"] = y0_rep["archived_run_dir"]
        cur["active_gate_block"] = blk
        _save_seal(cdir, cur, sroot)

    try:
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
                    await run_s2_wave(cdir, rid, aid, s2_mode=mode, sizing=rsz, **ckw)
                elif st == C.S3_INTEGRATE:
                    await run_s3_integrate_and_select(cdir, rid, aid, sizing=rsz, **ckw)
                elif st == C.S4_FORMAL:
                    bdir = paths.attempt_dir(cdir, rid, aid) / "s3_bundle"
                    await run_formal_bench(cdir, rid, aid, bdir, **ckw)
                else:
                    raise ValueError(f"Unknown RSI stage in loop_state.json: {st!r}")
            except C.GateError as exc:
                if exc.gate_code == _G03:
                    ls = _load_ls(cdir)
                    return _exit(_G03)
                if exc.gate_code in {C.G01_CASE_SPEC_INVALID, _G02}:
                    raise
                _record_gate_block(st, exc.gate_code, exc.detail)
                if not resilient:
                    raise
                steps, ls = steps + 1, _load_ls(cdir)
                if backoff_s > 0 and (max_steps is None or steps < max_steps):
                    await asyncio.sleep(backoff_s)
                continue
            except (RuntimeError, TimeoutError) as exc:
                msg = str(exc)
                if "exit_code=127" in msg:
                    raise
                _record_gate_block(st, None, msg)
                if not resilient:
                    raise
                steps, ls = steps + 1, _load_ls(cdir)
                if backoff_s > 0 and (max_steps is None or steps < max_steps):
                    await asyncio.sleep(backoff_s)
                continue
            ls = _load_ls(cdir)
            if ls.pop("active_gate_block", None) is not None:
                _save_seal(cdir, ls, sroot)
            steps += 1
    finally:
        await rsz.close()
