"""Unified 9-command CLI entrypoint for ``python3 -m rsi <subcmd>``."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import re
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from rsi.board import build_board_state, serve_boards
from rsi.contracts import (
    ENV_ROLE,
    G01_CASE_SPEC_INVALID,
    G02_CONTRACT_TAMPER_BLOCKED,
    G03_CASE_STOPPED_BY_USER,
    G04_PATH_BOUNDS_OR_SYMLINK,
    G05_PROTECTED_FILE_WRITE,
    G07_ARCH_NOTE_ISOLATION,
    G10_SUBAGENT_NESTING_BLOCKED,
    G16_AUDITOR_REJECTED,
    GATE_EXIT_CODES,
    ROLE_ARCHITECT,
    ROLE_AUDITOR,
    GateError,
)
from rsi.paths import DEFAULT_SEAL_ROOT, resolve_case_path
from rsi.state_store import (
    atomic_write_json,
    issue_or_consume_audit_token,
    load_case_spec,
    rw_arch_note,
    seal_case,
    verify_hmac_seal,
)

_CASE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_COMMIT_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")


def _utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _repo_root() -> Path:
    override = os.environ.get("RSI_REPO_ROOT", "").strip()
    if override:
        return Path(override).expanduser().resolve(strict=False)
    pkg_root = Path(__file__).resolve().parent.parent
    cwd = Path.cwd().resolve(strict=False)
    if (cwd / "cases").is_dir() and not (pkg_root / "cases").is_dir():
        return cwd
    return pkg_root


def _seal_root() -> Path:
    override = os.environ.get("RSI_SEAL_ROOT", "").strip()
    if override:
        return Path(override).expanduser()
    return DEFAULT_SEAL_ROOT


def _cases_root(repo_root: Path) -> Path:
    return repo_root / "cases"


def _validate_case_id(case_id: str) -> str:
    if not case_id or not _CASE_ID_RE.fullmatch(case_id):
        raise ValueError(f"Invalid case_id {case_id!r}; allowed pattern is [A-Za-z0-9_-]+")
    return case_id


def _emit_json(
    *,
    ok: bool,
    command: str,
    gate_code: str | None,
    data: dict[str, Any],
    message: str,
) -> None:
    payload = {
        "ok": ok,
        "command": command,
        "gate_code": gate_code,
        "data": data,
        "message": message,
    }
    sys.stdout.write(json.dumps(payload, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def _load_loop_state(case_dir: Path) -> dict[str, Any]:
    loop_path = case_dir / "loop_state.json"
    if not loop_path.exists() or not loop_path.is_file():
        raise FileNotFoundError(f"loop_state.json not found under {case_dir}")
    data = json.loads(loop_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise GateError(G02_CONTRACT_TAMPER_BLOCKED, "loop_state.json must be a JSON object")
    return data


def _resolve_case_instance_id(case_dir: Path, loop_state: dict[str, Any] | None = None) -> str:
    if loop_state and isinstance(loop_state.get("case_instance_id"), str):
        cid = loop_state["case_instance_id"].strip()
        if cid:
            return cid
    spec = load_case_spec(case_dir)
    cid = str(spec.get("case_instance_id") or "").strip()
    if not cid:
        raise GateError(G01_CASE_SPEC_INVALID, "Missing case_instance_id in case_spec.json")
    return cid


def _case_spec_schema() -> dict[str, Any]:
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "rsi.case_spec.v1",
        "type": "object",
        "required": ["schema_version", "framework_version", "case_id", "target", "benchmark"],
        "properties": {
            "schema_version": {"type": "string", "const": "rsi.case_spec.v1"},
            "framework_version": {"type": "string", "const": "v3"},
            "case_id": {"type": "string", "pattern": "^[A-Za-z0-9_-]+$"},
            "case_instance_id": {"type": "string"},
            "created_at": {"type": "string", "format": "date-time"},
            "target": {
                "type": "object",
                "required": [
                    "engine_repo_url",
                    "base_commit",
                    "node_count",
                    "devices_per_node",
                    "physical_device_count",
                ],
                "properties": {
                    "engine_repo_url": {"type": "string"},
                    "base_commit": {"type": "string", "pattern": "^[0-9a-fA-F]{40}$"},
                    "model_identifier": {"type": "string"},
                    "hardware_pool": {"type": "string"},
                    "node_count": {"type": "integer", "minimum": 1},
                    "devices_per_node": {"type": "integer", "minimum": 1},
                    "physical_device_count": {"type": "integer", "minimum": 1},
                    "memory_bandwidth_gb_s": {"type": "number", "exclusiveMinimum": 0},
                    "allowed_nodes": {"type": "array", "items": {"type": "string"}},
                },
            },
            "benchmark": {
                "type": "object",
                "required": ["tool", "scenario", "sla_tiers"],
                "properties": {
                    "tool": {"type": "string"},
                    "scenario": {"type": "string"},
                    "formal_window_spec": {
                        "type": "object",
                        "properties": {
                            "duration_or_request_count": {"type": "integer", "minimum": 1},
                            "concurrency_levels": {
                                "type": "array",
                                "items": {"type": "integer", "minimum": 1},
                            },
                            "input_distribution": {"type": "object"},
                        },
                    },
                    "sla_tiers": {
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "required": ["metric", "op", "threshold", "unit"],
                            "properties": {
                                "metric": {"type": "string"},
                                "op": {"type": "string", "enum": ["lt", "lte", "gt", "gte"]},
                                "threshold": {"type": "number"},
                                "unit": {"type": "string"},
                            },
                        },
                    },
                },
            },
            "accuracy_policy": {"type": "object"},
            "acceptance_policy": {"type": "object"},
        },
    }


def _verify_bundle_schemas() -> dict[str, Any]:
    return {
        "module_bench": {
            "required_files": [
                "worker_result.json",
                "launch_delta.json",
                "client_raw/",
                "engine_logs/",
            ],
            "conditional_files": ["accuracy_min.jsonl (required when pixelwise_exact=false)"],
            "worker_result_schema": {
                "schema_version": "rsi.worker_result.v1",
                "required": [
                    "case_id",
                    "task_id",
                    "round",
                    "attempt",
                    "base_commit_sha",
                    "result_commit_sha",
                    "status",
                    "activation_verified",
                    "activation_proof",
                    "performance_summary",
                    "counter_evidence",
                ],
                "activation_proof": {
                    "required": [
                        "proof_type",
                        "locator",
                        "expected_predicate",
                        "forbidden_fallbacks",
                    ],
                },
            },
        },
        "s3_gate": {
            "required_files": [
                "handoff_manifest.json",
                "engine_launch.sh",
                "client_bench.sh",
                "full_accuracy.jsonl",
                "abba_verdict.json",
            ],
            "handoff_manifest_schema": "rsi.handoff_manifest.v1",
        },
        "formal_e2e": {
            "required_files": [
                "run_invocation.json",
                "meta_and_git.json",
                "pre_score_cache_zero.json",
                "client_raw/",
                "engine_logs/",
            ],
            "invariants": [
                "RSI_DISABLE_CLIENT_WARMUP == '1'",
                "warmup_request_count == 0",
                "is_complete && !was_cancelled && cancelled_request_count == 0 && in_flight_at_exit == 0",
                "submission_valid == true",
                "physical_device_count denominator from case_spec.json",
            ],
        },
    }


# ---------------------------------------------------------------------------
# Subcommand handlers
# ---------------------------------------------------------------------------


def _cmd_init(args: argparse.Namespace) -> int:
    if args.schema:
        sys.stdout.write(json.dumps(_case_spec_schema(), ensure_ascii=False, indent=2) + "\n")
        return 0

    if not args.case_id or not args.spec:
        raise ValueError(
            "init requires <case_id> and --spec <seed_json_path> unless --schema is given"
        )

    actor_role = os.environ.get(ENV_ROLE, "").strip()
    if actor_role:
        raise GateError(
            G05_PROTECTED_FILE_WRITE,
            f"Subagent role {actor_role!r} is forbidden from invoking 'rsi init'",
        )

    case_id = _validate_case_id(args.case_id)
    repo_root = _repo_root()
    seal_root = _seal_root()
    cases_root = _cases_root(repo_root)
    cases_root.mkdir(parents=True, exist_ok=True)
    case_dir = cases_root / case_id
    if case_dir.is_symlink():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK, f"Case directory must not be a symlink: {case_dir}"
        )

    seed_path = Path(args.spec).expanduser().resolve(strict=False)
    if not seed_path.exists() or not seed_path.is_file():
        raise GateError(G01_CASE_SPEC_INVALID, f"Seed spec file not found: {seed_path}")

    from rsi.daemon import run_s0_freeze

    result = run_s0_freeze(case_dir, seed_path, seal_root)
    loop_state = (
        result.get("loop_state")
        if isinstance(result.get("loop_state"), dict)
        else _load_loop_state(case_dir)
    )
    case_instance_id = _resolve_case_instance_id(case_dir, loop_state)

    seal_path = seal_root / case_instance_id / ".seal.json"
    seal_hmac_prefix = ""
    if seal_path.exists():
        seal_doc = json.loads(seal_path.read_text(encoding="utf-8"))
        seal_hmac_prefix = str(seal_doc.get("hmac_hex") or "")[:16]

    build_board_state(case_dir)
    _emit_json(
        ok=True,
        command="init",
        gate_code=None,
        data={
            "case_id": case_id,
            "case_instance_id": case_instance_id,
            "stage": str(loop_state.get("stage") or "S1_PREPARE"),
            "case_spec_path": f"cases/{case_id}/case_spec.json",
            "seal_hmac_prefix": seal_hmac_prefix,
        },
        message="case initialized and sealed",
    )
    return 0


def _cmd_run_daemon(args: argparse.Namespace) -> int:
    actor_role = os.environ.get(ENV_ROLE, "").strip()
    if actor_role:
        raise GateError(
            G10_SUBAGENT_NESTING_BLOCKED,
            f"Subagent role {actor_role!r} is forbidden from invoking 'rsi run-daemon'",
        )

    case_id = _validate_case_id(args.case)
    repo_root = _repo_root()
    seal_root = _seal_root()
    case_dir = resolve_case_path(
        _cases_root(repo_root) / case_id,
        repo_root,
        ".",
        must_exist=True,
        expect_dir=True,
    )

    from rsi.daemon import run_case_daemon

    exit_status = asyncio.run(run_case_daemon(case_dir, repo_root, seal_root))
    _emit_json(
        ok=True,
        command="run-daemon",
        gate_code=G03_CASE_STOPPED_BY_USER,
        data={
            "case_id": case_id,
            "stopped_stage": exit_status.final_stage,
            "current_round": exit_status.current_round,
            "best_champion": exit_status.best_champion,
            "working_trunk": exit_status.working_trunk,
        },
        message="daemon stopped cleanly",
    )
    return 0


def _cmd_stop(args: argparse.Namespace) -> int:
    actor_role = os.environ.get(ENV_ROLE, "").strip()
    if actor_role:
        raise GateError(
            G05_PROTECTED_FILE_WRITE,
            f"Subagent role {actor_role!r} is forbidden from invoking 'rsi stop'",
            data={"actor_role": actor_role},
        )

    case_id = _validate_case_id(args.case)
    reason = str(args.reason or "").strip()
    if not reason:
        raise ValueError("--reason must be a non-empty string")

    repo_root = _repo_root()
    seal_root = _seal_root()
    case_dir = _cases_root(repo_root) / case_id
    if not case_dir.exists() or not case_dir.is_dir():
        raise ValueError(f"Case not found: {case_id}")

    loop_state = _load_loop_state(case_dir)
    case_instance_id = _resolve_case_instance_id(case_dir, loop_state)
    now = _utc_now_iso()

    stop_payload = {
        "stopped": True,
        "reason": reason,
        "requested_at": now,
        "requested_by": "user",
    }
    atomic_write_json(case_dir / "stop_state.json", stop_payload, indent=2)

    loop_state["stopped_by_user"] = True
    loop_state["updated_at"] = now
    atomic_write_json(case_dir / "loop_state.json", loop_state, indent=2)

    seal_case(case_dir, seal_root, case_instance_id)
    build_board_state(case_dir)

    _emit_json(
        ok=True,
        command="stop",
        gate_code=G03_CASE_STOPPED_BY_USER,
        data={
            "case_id": case_id,
            "stop_state_path": f"cases/{case_id}/stop_state.json",
            "reason": reason,
        },
        message="stop signal recorded",
    )
    return 0


def _cmd_resume(args: argparse.Namespace) -> int:
    actor_role = os.environ.get(ENV_ROLE, "").strip()
    if actor_role:
        raise GateError(
            G10_SUBAGENT_NESTING_BLOCKED,
            f"Subagent role {actor_role!r} is forbidden from invoking 'rsi resume'",
        )

    case_id = _validate_case_id(args.case)
    repo_root = _repo_root()
    seal_root = _seal_root()
    case_dir = _cases_root(repo_root) / case_id
    if not case_dir.exists() or not case_dir.is_dir():
        raise ValueError(f"Case not found: {case_id}")

    loop_state = _load_loop_state(case_dir)
    case_instance_id = _resolve_case_instance_id(case_dir, loop_state)
    verify_hmac_seal(case_dir, seal_root, case_instance_id)

    now = _utc_now_iso()
    stop_path = case_dir / "stop_state.json"
    prev_stop: dict[str, Any] = {}
    if stop_path.exists() and stop_path.is_file():
        try:
            loaded = json.loads(stop_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                prev_stop = loaded
        except (OSError, json.JSONDecodeError):
            prev_stop = {}
    prev_stop["stopped"] = False
    prev_stop["resumed_at"] = now
    atomic_write_json(stop_path, prev_stop, indent=2)

    reconcile_action = "NOOP"
    try:
        from rsi import daemon as daemon_mod

        reconcile_fn = getattr(daemon_mod, "reconcile_interrupted_formal_run", None)
        if callable(reconcile_fn):
            res = reconcile_fn(case_dir, repo_root, seal_root)
            if isinstance(res, str) and res:
                reconcile_action = res
            elif isinstance(res, dict) and res.get("action"):
                reconcile_action = str(res["action"])
    except ImportError:
        pass

    loop_state = _load_loop_state(case_dir)
    loop_state["stopped_by_user"] = False
    loop_state["updated_at"] = now
    atomic_write_json(case_dir / "loop_state.json", loop_state, indent=2)

    seal_case(case_dir, seal_root, case_instance_id)
    build_board_state(case_dir)

    _emit_json(
        ok=True,
        command="resume",
        gate_code=None,
        data={
            "case_id": case_id,
            "stage": str(loop_state.get("stage") or ""),
            "reconcile_action": reconcile_action,
            "ready_for_daemon": True,
        },
        message="case resumed",
    )
    return 0


def _cmd_arch_note(args: argparse.Namespace) -> int:
    case_id = _validate_case_id(args.case)
    repo_root = _repo_root()
    seal_root = _seal_root()
    case_dir = _cases_root(repo_root) / case_id
    if not case_dir.exists() or not case_dir.is_dir():
        raise ValueError(f"Case not found: {case_id}")

    loop_state = _load_loop_state(case_dir)
    case_instance_id = _resolve_case_instance_id(case_dir, loop_state)
    actor_role = os.environ.get(ENV_ROLE, "").strip()

    if args.read:
        effective_role = ROLE_ARCHITECT if actor_role == "" else actor_role
        content = rw_arch_note(
            seal_root,
            case_instance_id,
            actor_role=effective_role,
            mode="read",
        )
        sys.stdout.write(content)
        sys.stdout.flush()
        return 0

    md_path = resolve_case_path(
        case_dir,
        repo_root,
        args.write,
        must_exist=True,
        expect_dir=False,
    )
    content = md_path.read_text(encoding="utf-8")
    rw_arch_note(
        seal_root,
        case_instance_id,
        actor_role=actor_role,
        mode="write",
        content=content,
    )
    encoded = content.encode("utf-8")
    _emit_json(
        ok=True,
        command="arch-note",
        gate_code=None,
        data={
            "case_id": case_id,
            "bytes_written": len(encoded),
            "sha256": hashlib.sha256(encoded).hexdigest(),
        },
        message="architect notes updated",
    )
    return 0


def _cmd_kb(args: argparse.Namespace) -> int:
    from rsi.kb import kb_find, kb_index, kb_lint, kb_route, kb_show

    kb_data_dir = _repo_root() / "kb" / "data"
    sub = args.kb_subcmd

    if sub == "index":
        res = kb_index(kb_data_dir, write=bool(args.write))
        _emit_json(
            ok=True,
            command="kb",
            gate_code=None,
            data={
                "subcommand": "index",
                "stats": res.get("stats", {}),
                "schema_version": res.get("schema_version"),
            },
            message="kb index built",
        )
        return 0

    if sub == "find":
        entries = kb_find(kb_data_dir, query=args.query, domain=args.domain, lvl=args.lvl)
        _emit_json(
            ok=True,
            command="kb",
            gate_code=None,
            data={"subcommand": "find", "count": len(entries), "entries": entries},
            message="kb search completed",
        )
        return 0

    if sub == "route":
        traits = [t.strip() for t in str(args.traits).split(",") if t.strip()]
        res = kb_route(kb_data_dir, traits)
        _emit_json(
            ok=True,
            command="kb",
            gate_code=None,
            data={"subcommand": "route", **res},
            message="kb route completed",
        )
        return 0

    if sub == "show":
        try:
            res = kb_show(kb_data_dir, args.target_id, page=args.page)
        except (KeyError, FileNotFoundError) as exc:
            _emit_json(
                ok=False,
                command="kb",
                gate_code=None,
                data={"subcommand": "show", "target_id": args.target_id},
                message=str(exc),
            )
            return 1
        _emit_json(
            ok=True,
            command="kb",
            gate_code=None,
            data={"subcommand": "show", **res},
            message="kb entry loaded",
        )
        return 0

    if sub == "lint":
        passed, errors = kb_lint(kb_data_dir)
        _emit_json(
            ok=passed,
            command="kb",
            gate_code=None,
            data={"subcommand": "lint", "passed": passed, "errors": errors},
            message="kb lint passed" if passed else f"kb lint found {len(errors)} error(s)",
        )
        return 0 if passed else 1

    raise ValueError(f"Unknown kb subcommand: {sub!r}")


def _cmd_verify_bundle(args: argparse.Namespace) -> int:
    schemas = _verify_bundle_schemas()
    if args.schema:
        out = schemas[args.mode] if args.mode else schemas
        sys.stdout.write(json.dumps(out, ensure_ascii=False, indent=2) + "\n")
        return 0

    if not args.case or not args.mode or not args.dir:
        raise ValueError(
            "verify-bundle requires --case, --mode, and --dir unless --schema is given"
        )

    case_id = _validate_case_id(args.case)
    repo_root = _repo_root()
    case_dir = _cases_root(repo_root) / case_id
    if not case_dir.exists() or not case_dir.is_dir():
        raise ValueError(f"Case not found: {case_id}")

    resolved_dir = resolve_case_path(
        case_dir,
        repo_root,
        args.dir,
        must_exist=True,
        expect_dir=True,
    )
    spec = load_case_spec(case_dir)
    loop_state = _load_loop_state(case_dir)

    from rsi.verifier import verify_bundle

    result = verify_bundle(resolved_dir, spec, loop_state, mode=args.mode, case_dir=case_dir)
    _emit_json(
        ok=result.passed,
        command="verify-bundle",
        gate_code=result.gate_code,
        data={
            "mode": args.mode,
            "commit_c": result.commit_c,
            "physical_device_count": result.physical_device_count,
            "metrics": result.metrics,
            "activation_verified": result.activation_ok,
            "accuracy_passed": result.accuracy_ok,
            "violations": result.violations,
        },
        message="bundle verified"
        if result.passed
        else f"bundle verification failed: {result.gate_code}",
    )
    if result.passed:
        return 0
    return GATE_EXIT_CODES.get(result.gate_code or "", 13)


def _cmd_audit_sign(args: argparse.Namespace) -> int:
    actor_role = os.environ.get(ENV_ROLE, "").strip()
    if actor_role != ROLE_AUDITOR:
        raise GateError(
            G07_ARCH_NOTE_ISOLATION,
            f"Only RSI_ROLE={ROLE_AUDITOR!r} may invoke 'rsi audit-sign', got {actor_role!r}",
            data={"actor_role": actor_role},
        )

    case_id = _validate_case_id(args.case)
    repo_root = _repo_root()
    seal_root = _seal_root()
    case_dir = _cases_root(repo_root) / case_id
    if not case_dir.exists() or not case_dir.is_dir():
        raise ValueError(f"Case not found: {case_id}")

    loop_state = _load_loop_state(case_dir)
    case_instance_id = _resolve_case_instance_id(case_dir, loop_state)

    resolved_run_dir = resolve_case_path(
        case_dir,
        repo_root,
        args.run_dir,
        must_exist=True,
        expect_dir=True,
    )
    resolved_notes = resolve_case_path(
        case_dir,
        repo_root,
        args.notes,
        must_exist=True,
        expect_dir=False,
    )

    receipt_path = resolved_run_dir / "audit_receipt.json"
    if receipt_path.exists() or receipt_path.is_symlink():
        raise GateError(
            G16_AUDITOR_REJECTED,
            f"audit_receipt.json already exists at {receipt_path}; overwrite forbidden",
        )

    meta_path = resolved_run_dir / "meta_and_git.json"
    manifest_path = resolved_run_dir / "handoff_manifest.json"
    if meta_path.exists() and meta_path.is_file():
        source_name = "meta_and_git.json"
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise GateError(G16_AUDITOR_REJECTED, f"Invalid meta_and_git.json: {exc}") from exc
        commit_c = str(
            (meta.get("commit_sha") or meta.get("commit_c") or "") if isinstance(meta, dict) else ""
        ).strip()
    elif manifest_path.exists() and manifest_path.is_file():
        source_name = "handoff_manifest.json"
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise GateError(G16_AUDITOR_REJECTED, f"Invalid handoff_manifest.json: {exc}") from exc
        commit_c = str(
            (
                manifest.get("commit_sha")
                or manifest.get("commit_c")
                or manifest.get("base_commit")
                or ""
            )
            if isinstance(manifest, dict)
            else ""
        ).strip()
    else:
        raise GateError(
            G16_AUDITOR_REJECTED,
            f"Missing meta_and_git.json and handoff_manifest.json in {resolved_run_dir}",
        )

    if not _COMMIT_SHA_RE.fullmatch(commit_c):
        raise GateError(
            G16_AUDITOR_REJECTED,
            f"Missing or invalid 40-char commit_c in {source_name}: {commit_c!r}",
        )

    token_hash = issue_or_consume_audit_token(
        seal_root,
        case_instance_id,
        action="consume",
        run_dir=str(resolved_run_dir),
        commit_c=commit_c,
        token=args.audit_token,
    )

    notes_text = resolved_notes.read_text(encoding="utf-8")
    notes_sha256 = hashlib.sha256(notes_text.encode("utf-8")).hexdigest()

    artifact_digests: dict[str, str] = {}
    for fname in (
        "meta_and_git.json",
        "run_invocation.json",
        "pre_score_cache_zero.json",
        "handoff_manifest.json",
        "engine_launch.sh",
        "client_bench.sh",
    ):
        fpath = resolved_run_dir / fname
        if fpath.exists() and fpath.is_file():
            artifact_digests[fname] = hashlib.sha256(fpath.read_bytes()).hexdigest()

    verdict = args.verdict
    receipt_payload = {
        "schema_version": "rsi.audit_receipt.v1",
        "case_id": case_id,
        "case_instance_id": case_instance_id,
        "verdict": verdict,
        "commit_c": commit_c.lower(),
        "run_dir": resolved_run_dir.relative_to(case_dir.resolve(strict=False)).as_posix(),
        "notes_sha256": notes_sha256,
        "notes_excerpt": notes_text[:1024],
        "artifact_digests": artifact_digests,
        "token_sha256": token_hash,
        "signed_at": _utc_now_iso(),
    }
    atomic_write_json(receipt_path, receipt_payload, indent=2)
    receipt_sha256 = hashlib.sha256(receipt_path.read_bytes()).hexdigest()

    rel_receipt = receipt_path.relative_to(case_dir.resolve(strict=False)).as_posix()
    seal_case(case_dir, seal_root, case_instance_id, extra_rel_paths=[rel_receipt])

    is_pass = verdict == "PASS"
    _emit_json(
        ok=is_pass,
        command="audit-sign",
        gate_code=None if is_pass else G16_AUDITOR_REJECTED,
        data={
            "verdict": verdict,
            "commit_c": commit_c.lower(),
            "audit_receipt_path": rel_receipt,
            "receipt_sha256": receipt_sha256,
        },
        message="audit signed PASS" if is_pass else "audit signed REJECT",
    )
    return 0 if is_pass else GATE_EXIT_CODES[G16_AUDITOR_REJECTED]


def _cmd_board(args: argparse.Namespace) -> int:
    case_id = _validate_case_id(args.case)
    port_project = args.port_project
    port_timeline = args.port_timeline
    if not (1 <= port_project <= 65535) or not (1 <= port_timeline <= 65535):
        raise ValueError("Board ports must be in range 1..65535")
    if port_project == port_timeline:
        raise ValueError("--port-project and --port-timeline must be distinct")

    repo_root = _repo_root()
    case_dir = _cases_root(repo_root) / case_id
    if not case_dir.exists() or not case_dir.is_dir():
        raise ValueError(f"Case not found: {case_id}")

    def _on_ready() -> None:
        _emit_json(
            ok=True,
            command="board",
            gate_code=None,
            data={
                "case_id": case_id,
                "project_url": f"http://127.0.0.1:{port_project}/",
                "timeline_url": f"http://127.0.0.1:{port_timeline}/",
            },
            message="board servers listening",
        )

    serve_boards(
        case_dir,
        port_project=port_project,
        port_timeline=port_timeline,
        on_ready=_on_ready,
    )
    return 0


# ---------------------------------------------------------------------------
# Argument parser construction
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m rsi",
        description="RSI v3 microkernel control-plane CLI (9 canonical subcommands).",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # 1. init
    p_init = subparsers.add_parser(
        "init", help="Initialize and seal a new RSI v3 case (S0_CONTRACT)."
    )
    p_init.add_argument("case_id", nargs="?", help="Unique case identifier [A-Za-z0-9_-]+.")
    p_init.add_argument("--spec", help="Path to user seed case_spec JSON file.")
    p_init.add_argument(
        "--schema", action="store_true", help="Print case_spec.json JSON Schema and exit."
    )
    p_init.set_defaults(func=_cmd_init)

    # 2. run-daemon
    p_daemon = subparsers.add_parser("run-daemon", help="Run the 5-stage autonomous case daemon.")
    p_daemon.add_argument("--case", required=True, help="Initialized case_id.")
    p_daemon.set_defaults(func=_cmd_run_daemon)

    # 3. stop
    p_stop = subparsers.add_parser("stop", help="User-only stop signal (forbidden for subagents).")
    p_stop.add_argument("--case", required=True, help="Target case_id.")
    p_stop.add_argument("--reason", required=True, help="Non-empty human stop reason.")
    p_stop.set_defaults(func=_cmd_stop)

    # 4. resume
    p_resume = subparsers.add_parser(
        "resume", help="Verify HMAC seal, reconcile interrupted state, and clear stop."
    )
    p_resume.add_argument("--case", required=True, help="Target case_id.")
    p_resume.set_defaults(func=_cmd_resume)

    # 5. arch-note
    p_arch = subparsers.add_parser(
        "arch-note", help="Read/write external architect_notes.md (architect-only)."
    )
    p_arch.add_argument("--case", required=True, help="Target case_id.")
    grp_arch = p_arch.add_mutually_exclusive_group(required=True)
    grp_arch.add_argument(
        "--read", action="store_true", help="Print architect_notes.md Markdown to stdout."
    )
    grp_arch.add_argument(
        "--write", metavar="MD_FILE", help="Atomically overwrite architect_notes.md from file."
    )
    p_arch.set_defaults(func=_cmd_arch_note)

    # 6. kb
    p_kb = subparsers.add_parser(
        "kb", help="Query, route, show, index, and lint local knowledge base."
    )
    kb_sub = p_kb.add_subparsers(dest="kb_subcmd", required=True)

    p_kb_idx = kb_sub.add_parser("index", help="Build KB index and alias_map.")
    p_kb_idx.add_argument(
        "--write", action="store_true", help="Atomically write kb/data/index.json."
    )

    p_kb_find = kb_sub.add_parser("find", help="Search KB entries by query, domain, and level.")
    p_kb_find.add_argument("query", nargs="?", default=None, help="Optional search keywords.")
    p_kb_find.add_argument("--domain", default=None, help="Filter by KB domain.")
    p_kb_find.add_argument(
        "--lvl", choices=["P0", "Q", "L1", "L2", "rn"], default=None, help="Filter by level."
    )

    p_kb_route = kb_sub.add_parser(
        "route", help="Route KB domains/entries by comma-separated traits."
    )
    p_kb_route.add_argument("--traits", required=True, help="Comma-separated trait tags.")

    p_kb_show = kb_sub.add_parser(
        "show", help="Show a KB entry (supports legacy aliases) or domain tree."
    )
    p_kb_show.add_argument("target_id", help="Entry ID or domain name.")
    p_kb_show.add_argument("--page", type=int, default=1, help="1-based page number.")

    kb_sub.add_parser("lint", help="Validate KB schema, traits, evidence, and alias acyclicity.")
    p_kb.set_defaults(func=_cmd_kb)

    # 7. verify-bundle
    p_vb = subparsers.add_parser(
        "verify-bundle", help="Read-only bundle verification (module_bench|s3_gate|formal_e2e)."
    )
    p_vb.add_argument("--case", help="Target case_id.")
    p_vb.add_argument(
        "--mode", choices=["module_bench", "s3_gate", "formal_e2e"], help="Verification mode."
    )
    p_vb.add_argument("--dir", help="Run or bundle directory path.")
    p_vb.add_argument("--schema", action="store_true", help="Print verification schema and exit.")
    p_vb.set_defaults(func=_cmd_verify_bundle)

    # 8. audit-sign
    p_audit = subparsers.add_parser(
        "audit-sign", help="Auditor-only one-time token verification and receipt signing."
    )
    p_audit.add_argument("--case", required=True, help="Target case_id.")
    p_audit.add_argument("--run-dir", required=True, help="Target y0_run or s4_run directory.")
    p_audit.add_argument(
        "--verdict", required=True, choices=["PASS", "REJECT"], help="Audit verdict."
    )
    p_audit.add_argument("--notes", required=True, help="Path to auditor Markdown report.")
    p_audit.add_argument(
        "--audit-token", required=True, help="One-time audit token issued by daemon."
    )
    p_audit.set_defaults(func=_cmd_audit_sign)

    # 9. board
    p_board = subparsers.add_parser(
        "board", help="Start dual-view real-time HTTP boards (8796 & 8795)."
    )
    p_board.add_argument("--case", required=True, help="Target case_id.")
    p_board.add_argument(
        "--port-project", type=int, default=8796, help="Project board port (default: 8796)."
    )
    p_board.add_argument(
        "--port-timeline", type=int, default=8795, help="Timeline board port (default: 8795)."
    )
    p_board.set_defaults(func=_cmd_board)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    cmd = str(getattr(args, "command", "") or "")
    try:
        return int(args.func(args))
    except GateError as err:
        _emit_json(
            ok=False,
            command=cmd,
            gate_code=err.gate_code,
            data=err.data,
            message=err.detail,
        )
        return err.exit_code
    except ValueError as err:
        _emit_json(
            ok=False,
            command=cmd,
            gate_code=None,
            data={},
            message=str(err),
        )
        return 2
    except Exception as err:  # noqa: BLE001
        _emit_json(
            ok=False,
            command=cmd,
            gate_code=None,
            data={"error_type": type(err).__name__},
            message=str(err),
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
