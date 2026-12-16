"""Unified 9-command CLI entrypoint for ``python3 -m rsi <subcmd>``."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

from rsi import contracts as C
from rsi import state_store as S
from rsi.board import build_board_state, serve_boards
from rsi.paths import DEFAULT_SEAL_ROOT, _res, resolve_case_path

_G01, _G02 = C.G01_CASE_SPEC_INVALID, C.G02_CONTRACT_TAMPER_BLOCKED
_G03, _G04 = C.G03_CASE_STOPPED_BY_USER, C.G04_PATH_BOUNDS_OR_SYMLINK
_G05, _G07 = C.G05_PROTECTED_FILE_WRITE, C.G07_ARCH_NOTE_ISOLATION
_G10, _G16 = C.G10_SUBAGENT_NESTING_BLOCKED, C.G16_AUDITOR_REJECTED
_CASE_ID_RE, _COMMIT_SHA_RE = re.compile(r"^[A-Za-z0-9_-]+$"), re.compile(r"^[0-9a-fA-F]{40}$")
_AUDIT_KEYS = ("meta_and_git.json", "run_invocation.json", "pre_score_cache_zero.json")
_AUDIT_KEYS += ("handoff_manifest.json", "engine_launch.sh", "client_bench.sh")


def _repo_root() -> Path:
    if ov := os.environ.get("RSI_REPO_ROOT", "").strip():
        return _res(ov)
    pkg, cwd = Path(__file__).resolve().parent.parent, Path.cwd().resolve(strict=False)
    return cwd if ((cwd / "cases").is_dir() and not (pkg / "cases").is_dir()) else pkg


def _seal_root() -> Path:
    ov = os.environ.get("RSI_SEAL_ROOT", "").strip()
    return Path(ov).expanduser() if ov else DEFAULT_SEAL_ROOT


def _forbid_subagent(cmd: str, gate: str) -> None:
    if role := os.environ.get(C.ENV_ROLE, "").strip():
        msg = f"Subagent {role!r} cannot invoke 'rsi {cmd}'"
        raise C.GateError(gate, msg, data={"actor_role": role})


def _emit(
    cmd: str, data: Any, msg: str, *, ok: bool = True, gate: str | None = None, rc: int = 0
) -> int:
    doc = {"ok": ok, "command": cmd, "gate_code": gate, "data": data, "message": msg}
    sys.stdout.write(json.dumps(doc, ensure_ascii=False) + "\n")
    sys.stdout.flush()
    return rc


def _open_case(raw: str, *, must_exist: bool = True) -> tuple[str, Path, Path]:
    if not raw or not _CASE_ID_RE.fullmatch(raw):
        raise ValueError(f"Invalid case_id {raw!r}; allowed pattern is [A-Za-z0-9_-]+")
    repo = _repo_root()
    cdir = repo / "cases" / raw
    if must_exist and not cdir.is_dir():
        raise ValueError(f"Case not found: {raw}")
    return raw, repo, cdir


def _load_loop_and_instance(case_dir: Path) -> tuple[dict[str, Any], str]:
    lp = case_dir / "loop_state.json"
    if not lp.is_file():
        raise FileNotFoundError(f"loop_state.json not found under {case_dir}")
    ls = json.loads(lp.read_text("utf-8"))
    if not isinstance(ls, dict):
        raise C.GateError(_G02, "loop_state.json must be a JSON object")
    inst = str(ls.get("case_instance_id") or "").strip()
    if not inst:
        inst = str(S.load_case_spec(case_dir).get("case_instance_id") or "").strip()
    if not inst:
        raise C.GateError(_G01, "Missing case_instance_id in case_spec.json")
    return ls, inst


def _case_spec_schema() -> dict[str, Any]:
    s, i1, obj = {"type": "string"}, {"type": "integer", "minimum": 1}, {"type": "object"}
    sla_p = {"metric": s, "op": {**s, "enum": ["lt", "lte", "gt", "gte"]}, "unit": s}
    sla_p["threshold"] = {"type": "number"}
    t_req = ["engine_repo_url", "base_commit", "node_count", "devices_per_node"]
    t_req.append("physical_device_count")
    tp: dict[str, Any] = {"engine_repo_url": s, "model_identifier": s, "hardware_pool": s}
    tp |= {"base_commit": {**s, "pattern": "^[0-9a-fA-F]{40}$"}, "node_count": i1}
    tp |= {"devices_per_node": i1, "physical_device_count": i1}
    tp |= {"allowed_nodes": {"type": "array", "items": s}}
    tp["memory_bandwidth_gb_s"] = {"type": "number", "exclusiveMinimum": 0}
    fwp = {"duration_or_request_count": i1, "input_distribution": obj}
    fwp["concurrency_levels"] = {"type": "array", "items": i1}
    sla_it = {**obj, "required": ["metric", "op", "threshold", "unit"], "properties": sla_p}
    bp = {"tool": s, "scenario": s, "formal_window_spec": {**obj, "properties": fwp}}
    bp["sla_tiers"] = {"type": "array", "minItems": 1, "items": sla_it}
    pr: dict[str, Any] = {"case_instance_id": s, "accuracy_policy": obj, "acceptance_policy": obj}
    pr |= {
        "schema_version": {**s, "const": "rsi.case_spec.v1"},
        "created_at": {**s, "format": "date-time"},
    }
    pr |= {
        "framework_version": {**s, "const": "v3"},
        "case_id": {**s, "pattern": "^[A-Za-z0-9_-]+$"},
    }
    pr["target"] = {**obj, "required": t_req, "properties": tp}
    pr["benchmark"] = {**obj, "required": ["tool", "scenario", "sla_tiers"], "properties": bp}
    req = ["schema_version", "framework_version", "case_id", "target", "benchmark"]
    out: dict[str, Any] = {"$schema": "https://json-schema.org/draft/2020-12/schema"}
    return {**out, "title": "rsi.case_spec.v1", **obj, "required": req, "properties": pr}


def _verify_bundle_schemas() -> dict[str, Any]:
    deliverables = getattr(C, "DELIVERABLE_SCHEMAS", None)
    deliv_map = dict(deliverables) if isinstance(deliverables, dict) else {}

    wr = ["case_id", "task_id", "round", "attempt", "base_commit_sha", "result_commit_sha"]
    wr += ["status", "activation_verified", "activation_proof", "performance_summary"]
    wr.append("counter_evidence")
    ap = {"required": ["proof_type", "locator", "expected_predicate", "forbidden_fallbacks"]}
    wrs = deliv_map.get(
        "worker_result.json",
        deliv_map.get(
            "worker_result",
            {"schema_version": "rsi.worker_result.v1", "required": wr, "activation_proof": ap},
        ),
    )
    mb_f = ["worker_result.json", "launch_delta.json", "client_raw/", "engine_logs/"]
    mb_c = ["accuracy_min.jsonl (required when pixelwise_exact=false)"]
    mb: dict[str, Any] = {
        "required_files": mb_f,
        "conditional_files": mb_c,
        "worker_result_schema": wrs,
    }
    if (ld := deliv_map.get("launch_delta.json") or deliv_map.get("launch_delta")) is not None:
        mb["launch_delta_schema"] = ld

    s3_f = [
        "handoff_manifest.json",
        "engine_launch.sh",
        "client_bench.sh",
        "full_accuracy.jsonl",
        "abba_verdict.json",
    ]
    hms = deliv_map.get(
        "handoff_manifest.json",
        deliv_map.get("handoff_manifest", "rsi.handoff_manifest.v1"),
    )
    s3: dict[str, Any] = {"required_files": s3_f, "handoff_manifest_schema": hms}
    if (av := deliv_map.get("abba_verdict.json") or deliv_map.get("abba_verdict")) is not None:
        s3["abba_verdict_schema"] = av

    e2e = [
        "run_invocation.json",
        "meta_and_git.json",
        "pre_score_cache_zero.json",
        "client_raw/",
        "engine_logs/",
    ]
    c1 = "is_complete && !was_cancelled && cancelled_request_count == 0 && in_flight_at_exit == 0"
    inv = [
        "RSI_DISABLE_CLIENT_WARMUP == '1'",
        "warmup_request_count == 0",
        c1,
        "submission_valid == true",
        "physical_device_count denominator from case_spec.json",
    ]
    fe: dict[str, Any] = {"required_files": e2e, "invariants": inv}
    for key, field_name in (
        ("run_invocation", "run_invocation_schema"),
        ("meta_and_git", "meta_and_git_schema"),
        ("pre_score_cache_zero", "pre_score_cache_zero_schema"),
        ("audit_receipt", "audit_receipt_schema"),
    ):
        if (val := deliv_map.get(f"{key}.json") or deliv_map.get(key)) is not None:
            fe[field_name] = val

    out: dict[str, Any] = {"module_bench": mb, "s3_gate": s3, "formal_e2e": fe}
    if deliv_map:
        out["deliverables"] = deliv_map
    return out


def _cmd_init(args: argparse.Namespace) -> int:
    if args.schema:
        sys.stdout.write(json.dumps(_case_spec_schema(), ensure_ascii=False, indent=2) + "\n")
        return 0
    if not args.case_id or not args.spec:
        raise ValueError("init requires <case_id> and --spec <seed_json_path> unless --schema")
    _forbid_subagent("init", _G05)
    cid, repo, cdir = _open_case(args.case_id, must_exist=False)
    (repo / "cases").mkdir(parents=True, exist_ok=True)
    if cdir.is_symlink():
        raise C.GateError(_G04, f"Case dir must not be a symlink: {cdir}")
    seed, seal = _res(args.spec), _seal_root()
    if not seed.is_file():
        raise C.GateError(_G01, f"Seed spec file not found: {seed}")
    from rsi.daemon import run_s0_freeze

    res = run_s0_freeze(cdir, seed, seal)
    ls, inst = _load_loop_and_instance(cdir)
    if isinstance(res.get("loop_state"), dict):
        ls = res["loop_state"]
    sp = seal / inst / ".seal.json"
    hp = str(json.loads(sp.read_text("utf-8")).get("hmac_hex") or "")[:16] if sp.exists() else ""
    build_board_state(cdir)
    st = str(ls.get("stage") or "S1_PREPARE")
    data = {"case_id": cid, "case_instance_id": inst, "stage": st, "seal_hmac_prefix": hp}
    data["case_spec_path"] = f"cases/{cid}/case_spec.json"
    return _emit("init", data, "case initialized and sealed")


def _cmd_run_daemon(args: argparse.Namespace) -> int:
    _forbid_subagent("run-daemon", _G10)
    cid, repo, cdir_raw = _open_case(args.case, must_exist=False)
    cdir = resolve_case_path(cdir_raw, repo, ".", must_exist=True, expect_dir=True)
    from rsi.daemon import run_case_daemon

    st = asyncio.run(run_case_daemon(cdir, repo, _seal_root()))
    data = {"case_id": cid, "stopped_stage": st.final_stage, "current_round": st.current_round}
    data |= {"best_champion": st.best_champion, "working_trunk": st.working_trunk}
    return _emit("run-daemon", data, "daemon stopped cleanly", gate=_G03)


def _cmd_stop(args: argparse.Namespace) -> int:
    _forbid_subagent("stop", _G05)
    cid, _, cdir = _open_case(args.case)
    reason = str(args.reason or "").strip()
    if not reason:
        raise ValueError("--reason must be a non-empty string")
    seal, now, (ls, inst) = _seal_root(), S._utc_now_iso(), _load_loop_and_instance(cdir)
    st = {"stopped": True, "reason": reason, "requested_at": now, "requested_by": "user"}
    S.atomic_write_json(cdir / "stop_state.json", st)
    ls.update({"stopped_by_user": True, "updated_at": now})
    S.atomic_write_json(cdir / "loop_state.json", ls)
    S.seal_case(cdir, seal, inst)
    build_board_state(cdir)
    data = {"case_id": cid, "stop_state_path": f"cases/{cid}/stop_state.json", "reason": reason}
    return _emit("stop", data, "stop signal recorded", gate=_G03)


def _cmd_resume(args: argparse.Namespace) -> int:
    _forbid_subagent("resume", _G10)
    cid, repo, cdir = _open_case(args.case)
    seal, now, (_, inst) = _seal_root(), S._utc_now_iso(), _load_loop_and_instance(cdir)
    S.verify_hmac_seal(cdir, seal, inst)
    stop_p, prev = cdir / "stop_state.json", {}
    if stop_p.is_file():
        with contextlib.suppress(OSError, json.JSONDecodeError):
            if isinstance(ld := json.loads(stop_p.read_text("utf-8")), dict):
                prev = ld
    prev.update({"stopped": False, "resumed_at": now})
    S.atomic_write_json(stop_p, prev)
    action = "NOOP"
    with contextlib.suppress(ImportError):
        from rsi import daemon as dmod

        if callable(fn := getattr(dmod, "reconcile_interrupted_formal_run", None)):
            res = fn(cdir, repo, seal)
            val = res if isinstance(res, str) else ""
            val = res.get("action") if isinstance(res, dict) else val
            action = str(val) if val else action
    ls, _ = _load_loop_and_instance(cdir)
    ls.update({"stopped_by_user": False, "quarantined_nodes": [], "updated_at": now})
    S.atomic_write_json(cdir / "loop_state.json", ls)
    S.seal_case(cdir, seal, inst)
    build_board_state(cdir)
    data = {"case_id": cid, "stage": str(ls.get("stage") or ""), "reconcile_action": action}
    data["ready_for_daemon"] = True
    return _emit("resume", data, "case resumed")


def _cmd_arch_note(args: argparse.Namespace) -> int:
    cid, repo, cdir = _open_case(args.case)
    seal, role = _seal_root(), os.environ.get(C.ENV_ROLE, "").strip()
    _, inst = _load_loop_and_instance(cdir)
    if args.read:
        sys.stdout.write(S.rw_arch_note(seal, inst, actor_role=role, mode="read"))
        sys.stdout.flush()
        return 0
    md = resolve_case_path(cdir, repo, args.write, must_exist=True, expect_dir=False).read_text()
    S.rw_arch_note(seal, inst, actor_role=role, mode="write", content=md)
    enc = md.encode("utf-8")
    data = {"case_id": cid, "bytes_written": len(enc), "sha256": hashlib.sha256(enc).hexdigest()}
    return _emit("arch-note", data, "architect notes updated")


def _cmd_kb(args: argparse.Namespace) -> int:
    from rsi.kb import kb_find, kb_index, kb_lint, kb_route, kb_show

    kb_dir, sub = _repo_root() / "kb" / "data", args.kb_subcmd
    if sub == "index":
        if args.write and (role := os.environ.get(C.ENV_ROLE, "").strip()) not in {
            "",
            C.ROLE_IO_SCRIBE,
        }:
            raise C.GateError(
                _G05,
                f"Subagent {role!r} cannot invoke 'rsi kb index --write'",
                data={"actor_role": role},
            )
        r = kb_index(kb_dir, write=bool(args.write))
        d = {"subcommand": "index", "stats": r.get("stats", {})}
        d["schema_version"] = r.get("schema_version")
        return _emit("kb", d, "kb index built")
    if sub == "find":
        ents = kb_find(kb_dir, query=args.query, domain=args.domain, lvl=args.lvl)
        d = {"subcommand": "find", "count": len(ents), "entries": ents}
        return _emit("kb", d, "kb search completed")
    if sub == "route":
        res = kb_route(kb_dir, [t.strip() for t in str(args.traits).split(",") if t.strip()])
        return _emit("kb", {"subcommand": "route", **res}, "kb route completed")
    if sub == "show":
        try:
            res = kb_show(kb_dir, args.target_id, page=args.page)
        except (KeyError, FileNotFoundError) as exc:
            d = {"subcommand": "show", "target_id": args.target_id}
            return _emit("kb", d, str(exc), ok=False, rc=1)
        return _emit("kb", {"subcommand": "show", **res}, "kb entry loaded")
    if sub == "lint":
        ok, errs = kb_lint(kb_dir)
        msg = "kb lint passed" if ok else f"kb lint found {len(errs)} error(s)"
        d = {"subcommand": "lint", "passed": ok, "errors": errs}
        return _emit("kb", d, msg, ok=ok, rc=0 if ok else 1)
    raise ValueError(f"Unknown kb subcommand: {sub!r}")


def _cmd_verify_bundle(args: argparse.Namespace) -> int:
    schemas = _verify_bundle_schemas()
    if args.schema:
        out = schemas[args.mode] if args.mode else schemas
        sys.stdout.write(json.dumps(out, ensure_ascii=False, indent=2) + "\n")
        return 0
    if not args.case or not args.mode or not args.dir:
        raise ValueError("verify-bundle requires --case, --mode, and --dir unless --schema")
    _, repo, cdir = _open_case(args.case)
    rdir = resolve_case_path(cdir, repo, args.dir, must_exist=True, expect_dir=True)
    spec, (ls, _) = S.load_case_spec(cdir), _load_loop_and_instance(cdir)
    from rsi.verifier import verify_bundle

    res = verify_bundle(rdir, spec, ls, mode=args.mode, case_dir=cdir)
    data = {"mode": args.mode, "commit_c": res.commit_c, "metrics": res.metrics}
    data |= {"physical_device_count": res.physical_device_count, "violations": res.violations}
    data |= {"activation_verified": res.activation_ok, "accuracy_passed": res.accuracy_ok}
    msg = "bundle verified" if res.passed else f"bundle verification failed: {res.gate_code}"
    rc = 0 if res.passed else C.GATE_EXIT_CODES.get(res.gate_code or "", 13)
    return _emit("verify-bundle", data, msg, ok=res.passed, gate=res.gate_code, rc=rc)


def _cmd_audit_sign(args: argparse.Namespace) -> int:
    role = os.environ.get(C.ENV_ROLE, "").strip()
    if role != C.ROLE_AUDITOR:
        msg = f"Only RSI_ROLE={C.ROLE_AUDITOR!r} may invoke audit-sign"
        raise C.GateError(_G07, msg, data={"actor_role": role})
    cid, repo, cdir = _open_case(args.case)
    seal, (_, inst) = _seal_root(), _load_loop_and_instance(cdir)
    rdir = resolve_case_path(cdir, repo, args.run_dir, must_exist=True, expect_dir=True)
    notes_p = resolve_case_path(cdir, repo, args.notes, must_exist=True, expect_dir=False)
    rec_p = rdir / "audit_receipt.json"
    if rec_p.exists() or rec_p.is_symlink():
        raise C.GateError(_G16, f"audit_receipt.json already exists at {rec_p}")

    commit_c, src_name = "", ""
    srcs = [("meta_and_git.json", ("commit_sha", "commit_c"))]
    srcs.append(("handoff_manifest.json", ("commit_sha", "commit_c", "base_commit")))
    for fn, keys in srcs:
        if (sp := rdir / fn).is_file():
            src_name = fn
            try:
                doc = json.loads(sp.read_text("utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise C.GateError(_G16, f"Invalid {fn}: {exc}") from exc
            if isinstance(doc, dict):
                commit_c = str(next((doc.get(k) for k in keys if doc.get(k)), "")).strip()
            break
    if not src_name:
        raise C.GateError(_G16, f"Missing meta_and_git.json and handoff_manifest.json in {rdir}")
    if not _COMMIT_SHA_RE.fullmatch(commit_c):
        raise C.GateError(_G16, f"Invalid 40-char commit_c in {src_name}: {commit_c!r}")

    files_sha: dict[str, str] = {}
    cands, craw = [rdir / fn for fn in _AUDIT_KEYS], rdir / "client_raw"
    if craw.is_symlink():
        raise C.GateError(_G16, "Audited artifact directory must not be symlink: client_raw")
    if craw.is_dir():
        cands.extend(sorted(craw.rglob("*")))
    for p in cands:
        if p.is_symlink():
            raise C.GateError(_G16, f"Audited artifact must not be symlink: {p.relative_to(rdir)}")
        if p.is_file():
            files_sha[p.relative_to(rdir).as_posix()] = S._sha256_file(p)
    if not files_sha:
        raise C.GateError(_G16, f"No auditable artifacts found under {rdir}")

    tok_h = S.issue_or_consume_audit_token(
        seal, inst, action="consume", run_dir=str(rdir), commit_c=commit_c, token=args.audit_token
    )
    notes_txt, case_r, vd = notes_p.read_text("utf-8"), cdir.resolve(strict=False), args.verdict
    n_sha = hashlib.sha256(notes_txt.encode()).hexdigest()
    rec: dict[str, Any] = {"schema_version": "rsi.audit_receipt.v1", "case_id": cid}
    rec |= {"case_instance_id": inst, "verdict": vd, "commit_c": commit_c.lower()}
    rec |= {"run_dir": rdir.relative_to(case_r).as_posix(), "notes_sha256": n_sha}
    rec |= {"notes_excerpt": notes_txt[:1024], "files_sha256": files_sha}
    rec |= {"token_sha256": tok_h, "signed_at": S._utc_now_iso()}
    S.atomic_write_json(rec_p, rec)
    rec_sha, rel_rec = S._sha256_file(rec_p), rec_p.relative_to(case_r).as_posix()
    S.seal_case(cdir, seal, inst, extra_rel_paths=[rel_rec])

    ok, rc = vd == "PASS", 0 if vd == "PASS" else C.GATE_EXIT_CODES[_G16]
    data = {"verdict": vd, "commit_c": commit_c.lower(), "audit_receipt_path": rel_rec}
    data["receipt_sha256"] = rec_sha
    return _emit("audit-sign", data, f"audit signed {vd}", ok=ok, gate=None if ok else _G16, rc=rc)


def _cmd_board(args: argparse.Namespace) -> int:
    cid, _, cdir = _open_case(args.case)
    pp, pt = args.port_project, args.port_timeline
    if not (1 <= pp <= 65535 and 1 <= pt <= 65535) or pp == pt:
        raise ValueError("Board ports must be distinct integers in range 1..65535")
    data = {"case_id": cid, "project_url": f"http://127.0.0.1:{pp}/"}
    data["timeline_url"] = f"http://127.0.0.1:{pt}/"
    cb = lambda: _emit("board", data, "board servers listening")
    serve_boards(cdir, port_project=pp, port_timeline=pt, on_ready=cb)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python3 -m rsi", description="RSI v3 control-plane CLI.")
    sub = parser.add_subparsers(dest="command", required=True)

    def _add(name: str, fn: Any, h: str, *, case: bool = True) -> argparse.ArgumentParser:
        sp = sub.add_parser(name, help=h)
        if case:
            sp.add_argument("--case", required=True)
        sp.set_defaults(func=fn)
        return sp

    p = _add("init", _cmd_init, "Initialize and seal a new RSI v3 case.", case=False)
    p.add_argument("case_id", nargs="?")
    p.add_argument("--spec")
    p.add_argument("--schema", action="store_true")
    _add("run-daemon", _cmd_run_daemon, "Run the 5-stage autonomous case daemon.")
    _add("resume", _cmd_resume, "Verify HMAC seal, reconcile state, and clear stop.")
    _add("stop", _cmd_stop, "User-only stop signal.").add_argument("--reason", required=True)
    g = _add("arch-note", _cmd_arch_note, "Architect notes.").add_mutually_exclusive_group(
        required=True
    )
    g.add_argument("--read", action="store_true")
    g.add_argument("--write", metavar="MD_FILE")
    pkb = _add("kb", _cmd_kb, "Query/index/lint KB.", case=False)
    ks = pkb.add_subparsers(dest="kb_subcmd", required=True)
    ks.add_parser("index").add_argument("--write", action="store_true")
    pf = ks.add_parser("find")
    for fl in ("query", "--domain"):
        pf.add_argument(fl, nargs="?" if fl == "query" else None, default=None)
    pf.add_argument("--lvl", choices=["P0", "Q", "L1", "L2", "rn"], default=None)
    ks.add_parser("route").add_argument("--traits", required=True)
    ps = ks.add_parser("show")
    ps.add_argument("target_id")
    ps.add_argument("--page", type=int, default=1)
    ks.add_parser("lint")
    p = _add("verify-bundle", _cmd_verify_bundle, "Read-only bundle verification.", case=False)
    for fl in ("--case", "--dir"):
        p.add_argument(fl)
    p.add_argument("--mode", choices=["module_bench", "s3_gate", "formal_e2e"])
    p.add_argument("--schema", action="store_true")
    p = _add("audit-sign", _cmd_audit_sign, "Auditor-only one-time token signing.")
    for fl in ("--run-dir", "--notes", "--audit-token"):
        p.add_argument(fl, required=True)
    p.add_argument("--verdict", required=True, choices=["PASS", "REJECT"])
    p = _add("board", _cmd_board, "Start dual-view real-time HTTP boards.")
    for fl, df in (("--port-project", 8796), ("--port-timeline", 8795)):
        p.add_argument(fl, type=int, default=df)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    cmd = str(getattr(args, "command", "") or "")
    try:
        return int(args.func(args))
    except C.GateError as err:
        return _emit(cmd, err.data, err.detail, ok=False, gate=err.gate_code, rc=err.exit_code)
    except ValueError as err:
        return _emit(cmd, {}, str(err), ok=False, rc=2)
    except Exception as err:  # noqa: BLE001
        return _emit(cmd, {"error_type": type(err).__name__}, str(err), ok=False, rc=1)


if __name__ == "__main__":
    raise SystemExit(main())
