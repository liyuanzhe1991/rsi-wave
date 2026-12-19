"""Atomic state persistence, contract validation, external HMAC sealing, and token store."""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import tempfile
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO, Literal, NoReturn

from rsi import contracts as C
from rsi.paths import _res, attempt_key, get_seal_dir, resolve_case_path

_G01, _G02 = C.G01_CASE_SPEC_INVALID, C.G02_CONTRACT_TAMPER_BLOCKED
_G04, _G07, _G16 = C.G04_PATH_BOUNDS_OR_SYMLINK, C.G07_ARCH_NOTE_ISOLATION, C.G16_AUDITOR_REJECTED
_CORE_SEALED = ("case_spec.json", "loop_state.json", "e2e_ledger.jsonl")
_HMAC_KEY_FILE, _SEAL_FILE, _ARCH_NOTE_FILE = ".hmac.key", ".seal.json", "architect_notes.md"
_TOKENS_FILE, _TOKENS_LOCK = ".audit_tokens.json", ".audit_tokens.lock"
_COMMIT_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_VALID_SLA_OPS = {"lt", "lte", "gt", "gte", "<", "<=", ">", ">=", "eq", "=="}
_PLACEHOLDERS = {"<string>", "<uuid_string>", "TBD", "TODO", "CHANGEME"}


def _fail(gate: str, msg: str, **data: Any) -> NoReturn:
    raise C.GateError(gate, msg, data=data or None)


def _utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _canonical_json(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def canonical_digest(obj: Any) -> str:
    return hashlib.sha256(_canonical_json(obj)).hexdigest()


def _sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _read_json(path: Path, gate: str, label: str) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise C.GateError(gate, f"Failed to parse {label}: {exc}") from exc


def _atomic_write_bytes(target: Path, data: bytes, *, mode: int | None = None) -> Path:
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.is_symlink():
        _fail(_G04, f"Refusing atomic write to symlink: {target}")
    fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp")
    tp = Path(tmp)
    try:
        if mode is not None:
            os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tp, target)
    except Exception:
        with contextlib.suppress(OSError):
            tp.unlink(missing_ok=True)
        raise
    return target


def atomic_write_json(
    target: Path, payload: dict[str, Any] | list[Any], *, indent: int = 2, mode: int | None = None
) -> Path:
    """Atomically write JSON via same-directory temp file + ``fsync`` + ``os.replace``."""
    raw = (json.dumps(payload, ensure_ascii=False, indent=indent) + "\n").encode("utf-8")
    return _atomic_write_bytes(target, raw, mode=mode)


def _is_str(v: Any) -> bool:
    return isinstance(v, str) and bool(v.strip()) and v.strip() not in _PLACEHOLDERS


def _is_pos(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def _validate_workload_spec(wl: Any) -> None:
    if not isinstance(wl, dict) or not wl:
        _fail(_G01, "benchmark.formal_window_spec.workload must be a non-empty object")
    for k, v in wl.items():
        if not isinstance(k, str) or not k.strip() or v is None:
            _fail(_G01, f"benchmark.formal_window_spec.workload has invalid entry {k!r}")
        if isinstance(v, str) and not _is_str(v):
            _fail(_G01, f"benchmark.formal_window_spec.workload.{k} must be a non-empty string")
    if "datasets" in wl and (not isinstance(wl["datasets"], list) or not wl["datasets"]):
        _fail(_G01, "benchmark.formal_window_spec.workload.datasets must be a non-empty list")
    if "endpoint_type" in wl and not _is_str(wl["endpoint_type"]):
        _fail(
            _G01, "benchmark.formal_window_spec.workload.endpoint_type must be a non-empty string"
        )
    if "fixed_schedule" in wl and not isinstance(wl["fixed_schedule"], bool):
        _fail(_G01, "benchmark.formal_window_spec.workload.fixed_schedule must be a boolean")
    if "extra_inputs" in wl and not isinstance(wl["extra_inputs"], dict):
        _fail(_G01, "benchmark.formal_window_spec.workload.extra_inputs must be an object")
    if "random_seed" in wl and (
        isinstance(wl["random_seed"], bool) or not isinstance(wl["random_seed"], int)
    ):
        _fail(_G01, "benchmark.formal_window_spec.workload.random_seed must be an integer")


def load_case_spec(case_dir: Path) -> dict[str, Any]:
    """Load and validate ``case_spec.json`` against RSI v3 contract invariants (raises G01)."""
    p = Path(case_dir)
    sp = p if (p.is_file() or p.suffix == ".json") else (p / "case_spec.json")
    if not sp.is_file():
        _fail(_G01, f"case_spec.json not found: {sp}")
    spec = _read_json(sp, _G01, "case_spec.json")
    if not isinstance(spec, dict):
        _fail(_G01, "case_spec.json root must be a JSON object")
    if not _is_str(cid := spec.get("case_id")) or any(sep in cid for sep in ("/", "\\", "..")):
        _fail(_G01, f"Invalid or missing case_id: {cid!r}")
    if spec.get("framework_version") != "v3":
        _fail(_G01, f"framework_version must be 'v3', got {spec.get('framework_version')!r}")
    if spec.get("stage") is not None and spec["stage"] not in C.STAGES:
        _fail(_G01, f"Unknown stage: {spec['stage']!r}")
    for key, allowed in (("stages", C.STAGES), ("roles", C.ROLES)):
        val = spec.get(key)
        if val is not None and (not isinstance(val, list) or any(x not in allowed for x in val)):
            _fail(_G01, f"Unknown {key}: {val!r}")
    if not isinstance(bm := spec.get("benchmark"), dict) or not _is_str(bm.get("tool")):
        _fail(_G01, "Missing or invalid 'benchmark.tool'")
    if not (_is_str(bm.get("scenario")) or _is_str(bm.get("dataset") or bm.get("dataset_name"))):
        _fail(_G01, "Missing required 'benchmark.scenario' or 'benchmark.dataset'")
    sla = bm["sla_tiers"] if bm.get("sla_tiers") is not None else spec.get("sla_tiers")
    if isinstance(sla, list) and sla:
        for i, t in enumerate(sla):
            if not isinstance(t, dict) or not t:
                _fail(_G01, f"sla_tiers[{i}] must be non-empty object")
            if "op" in t and t["op"] not in _VALID_SLA_OPS:
                _fail(_G01, f"sla_tiers[{i}].op invalid: {t['op']!r}")
            thr = t.get("threshold")
            if "threshold" in t and (not isinstance(thr, (int, float)) or isinstance(thr, bool)):
                _fail(_G01, f"sla_tiers[{i}].threshold must be numeric")
    elif not (isinstance(sla, dict) and sla):
        _fail(_G01, "Missing or invalid 'sla_tiers'")

    if (fws := bm.get("formal_window_spec")) is not None:
        if not isinstance(fws, dict):
            _fail(_G01, "'benchmark.formal_window_spec' must be an object")
        if "concurrency_levels" in fws:
            cl = fws["concurrency_levels"]
            if not isinstance(cl, list) or not cl or not all(_is_pos(x) for x in cl):
                _fail(
                    _G01,
                    "benchmark.formal_window_spec.concurrency_levels must be a non-empty list of positive integers",
                )
        if "workload" in fws:
            _validate_workload_spec(fws["workload"])
        if "native_warmup_phase" in fws:
            name = fws["native_warmup_phase"]
            if not _is_str(name) or not re.fullmatch(r"\S+", name):
                _fail(_G01, "benchmark.formal_window_spec.native_warmup_phase must name a phase")
            workload = fws.get("workload", {})
            scenario = bm.get("scenario")
            if not _is_str(scenario) or workload.get("scenario", scenario) != scenario:
                _fail(_G01, "Native warmup requires one consistent benchmark.scenario")
            phases = workload.get("phases", [])
            if not isinstance(phases, list) or any(
                not isinstance(p, dict) or (p.get("kind") or p.get("name")) == "warmup"
                for p in phases
            ):
                _fail(_G01, "A native warmup is not a declared workload phase")
        if "streaming" in fws and not isinstance(fws["streaming"], bool):
            _fail(_G01, "benchmark.formal_window_spec.streaming must be a boolean")
        if "token_count_source" in fws:
            tcs = fws["token_count_source"]
            if not isinstance(tcs, str) or tcs not in ("server", "client"):
                _fail(
                    _G01,
                    "benchmark.formal_window_spec.token_count_source must be 'server' or 'client'",
                )

    zero = [
        source["zero_cache_required"]
        for source in (bm, fws or {})
        if "zero_cache_required" in source
    ]
    if zero and (not isinstance(zero[0], bool) or any(z is not zero[0] for z in zero)):
        _fail(_G01, "zero_cache_required must be a consistent boolean")

    has_topo, secs = False, [("", spec)]
    for nm in ("target", "cluster", "hardware", "accuracy_policy", "acceptance_policy"):
        if (sv := spec.get(nm)) is not None:
            if not isinstance(sv, dict):
                _fail(_G01, f"'{nm}' must be an object")
            if (
                nm == "target"
                and "max_devices_per_instance" in sv
                and not _is_pos(sv["max_devices_per_instance"])
            ):
                _fail(_G01, "target.max_devices_per_instance must be a positive integer")
            if nm in ("target", "cluster", "hardware"):
                secs.append((f"{nm}.", sv))
    if isinstance(ap := spec.get("acceptance_policy"), dict) and (
        "sizing_abba_error_tolerance_pct" in ap
    ):
        tol = ap["sizing_abba_error_tolerance_pct"]
        if (
            isinstance(tol, bool)
            or not isinstance(tol, (int, float))
            or not math.isfinite(float(tol))
            or float(tol) < 0.0
        ):
            _fail(
                _G01,
                "acceptance_policy.sizing_abba_error_tolerance_pct must be a finite non-negative number",
            )
    for pref, sec in secs:
        for nk in ("nodes", "allowed_nodes"):
            if (rn := sec.get(nk)) is not None:
                if not isinstance(rn, list) or not rn or not all(_is_str(n) for n in rn):
                    _fail(_G01, f"{pref}{nk} must be non-empty node identifiers")
                has_topo = True
        if pref:
            for ik in ("node_count", "devices_per_node", "physical_device_count"):
                if sec.get(ik) is not None and not _is_pos(sec[ik]):
                    _fail(_G01, f"{pref}{ik} must be a positive integer")
            cnt_ok = _is_pos(sec.get("node_count")) and _is_pos(sec.get("devices_per_node"))
            has_topo = has_topo or _is_pos(sec.get("physical_device_count")) or cnt_ok
    if not has_topo:
        _fail(_G01, "Missing hardware nodes list or valid device topology")
    return spec


def _hmac_key(seal_dir: Path, *, create: bool) -> bytes:
    kp = seal_dir / _HMAC_KEY_FILE
    if kp.is_symlink():
        _fail(_G02, f"HMAC key must not be a symlink: {kp}")
    if kp.exists():
        try:
            key = bytes.fromhex(kp.read_bytes().strip().decode("ascii"))
        except (OSError, UnicodeDecodeError, ValueError) as exc:
            raise C.GateError(_G02, f"Corrupted HMAC key: {kp}") from exc
        if len(key) < 16:
            _fail(_G02, "HMAC key length insufficient")
        return key
    if not create:
        _fail(_G02, f"Missing HMAC key file: {kp}")
    key = secrets.token_bytes(32)
    _atomic_write_bytes(kp, (key.hex() + "\n").encode("ascii"), mode=0o600)
    return key


def _manifest_hmac(key: bytes, body: dict[str, Any]) -> str:
    return hmac.new(key, _canonical_json(body), hashlib.sha256).hexdigest()


def seal_case(
    case_dir: Path,
    seal_root: Path,
    case_instance_id: str,
    extra_rel_paths: list[str] | None = None,
) -> dict[str, Any]:
    """Compute SHA-256 inventory & external HMAC-SHA256 seal in ``.seal.json``."""
    cr, sdir = _res(case_dir), get_seal_dir(seal_root, case_instance_id, create=True)
    key, sp = _hmac_key(sdir, create=True), sdir / _SEAL_FILE
    if sp.is_symlink():
        _fail(_G02, f"Seal manifest is a symlink: {sp}")
    rel_paths: set[str] = set()
    if sp.exists():
        prev_doc = _read_json(sp, _G02, f"seal manifest {sp}")
        prev_files = prev_doc.get("files_sha256") if isinstance(prev_doc, dict) else None
        for prev_rel in prev_files if isinstance(prev_files, dict) else ():
            if not isinstance(prev_rel, str) or not prev_rel:
                _fail(_G02, "Invalid entry in files_sha256")
            try:
                rp = resolve_case_path(cr, cr, prev_rel, must_exist=True, expect_dir=False)
            except C.GateError as exc:
                raise C.GateError(_G02, f"Previously sealed file missing: {prev_rel}") from exc
            if (cr / prev_rel).is_symlink() or not rp.is_file():
                _fail(_G02, f"Previously sealed file missing: {prev_rel}")
            rel_paths.add(prev_rel)
    rel_paths.update(c for c in _CORE_SEALED if (cr / c).exists())
    for extra in extra_rel_paths or []:
        ep = resolve_case_path(cr, cr, extra, must_exist=True, expect_dir=False)
        if not ep.is_file():
            _fail(_G02, f"Cannot seal non-file path: {extra}")
        rel_paths.add(ep.relative_to(cr).as_posix())
    if not rel_paths:
        _fail(_G02, f"No sealable state files found under {cr}")
    files_sha: dict[str, str] = {}
    for rel in sorted(rel_paths):
        rf = resolve_case_path(cr, cr, rel, must_exist=True, expect_dir=False)
        if not rf.is_file():
            _fail(_G02, f"Sealed path is not a regular file: {rel}")
        files_sha[rel] = _sha256_file(rf)
    return _write_seal(sp, key, case_instance_id, files_sha)


def _write_seal(
    sp: Path, key: bytes, case_instance_id: str, files_sha: dict[str, str]
) -> dict[str, Any]:
    body = {"schema_version": "rsi.seal.v1", "case_instance_id": case_instance_id}
    body |= {"sealed_at": _utc_now_iso(), "files_sha256": files_sha}
    doc = {**body, "hmac_hex": _manifest_hmac(key, body)}
    atomic_write_json(sp, doc, indent=2, mode=0o600)
    return doc


def verify_hmac_seal(case_dir: Path, seal_root: Path, case_instance_id: str) -> dict[str, Any]:
    """Verify ``.seal.json`` HMAC signature and every sealed file's SHA-256 digest."""
    cr, sdir = _res(case_dir), get_seal_dir(seal_root, case_instance_id, create=False)
    sp = sdir / _SEAL_FILE
    if sp.is_symlink() or not sp.is_file():
        _fail(_G02, f"Missing or invalid seal manifest: {sp}")
    key, doc = _hmac_key(sdir, create=False), _read_json(sp, _G02, f"seal manifest {sp}")
    if not isinstance(doc, dict) or doc.get("case_instance_id") != case_instance_id:
        _fail(_G02, "Invalid seal manifest or case_instance_id mismatch")
    if not isinstance(stored := doc.get("hmac_hex"), str) or len(stored) != 64:
        _fail(_G02, "Missing or malformed hmac_hex in seal")
    body = {k: v for k, v in doc.items() if k != "hmac_hex"}
    if not hmac.compare_digest(_manifest_hmac(key, body), stored):
        _fail(_G02, "HMAC signature mismatch on .seal.json (tamper detected)")
    if not isinstance(files := doc.get("files_sha256"), dict) or not files:
        _fail(_G02, "Seal manifest files_sha256 is empty")
    for rel, exp in files.items():
        if not isinstance(rel, str) or not isinstance(exp, str):
            _fail(_G02, "Invalid entry in files_sha256")
        try:
            fp = resolve_case_path(cr, cr, rel, must_exist=True, expect_dir=False)
        except C.GateError as exc:
            raise C.GateError(_G02, f"Sealed file missing ({rel}): {exc.detail}") from exc
        if not fp.is_file():
            _fail(_G02, f"Sealed target is not a file: {rel}")
        if not hmac.compare_digest(act := _sha256_file(fp), exp):
            _fail(_G02, f"SHA-256 mismatch for {rel}", file=rel, expected=exp, actual=act)
    return doc


def reopen_delivery_slot(
    case_dir: Path, seal_root: Path, case_instance_id: str, rel_path: str
) -> dict[str, str]:
    """Archive a previously sealed S1/stage deliverable under its digest so a fresh dispatch can write cleanly."""
    cr = _res(case_dir)
    files = verify_hmac_seal(cr, seal_root, case_instance_id)["files_sha256"]
    if digest := files.pop(rel_path, None):
        state = _read_json(cr / "loop_state.json", _G02, "loop state")
        if state["stage"] != C.S1_PREPARE or state.get("frozen_attempt_contracts"):
            _fail(_G02, f"Cannot replace sealed artifact {rel_path!r} used for a frozen plan")
        src = cr / rel_path
        archive = src.with_name(f"{src.stem}.{digest}{src.suffix}")
        if not archive.exists():
            _atomic_write_bytes(archive, src.read_bytes())
        if archive.is_symlink() or not archive.is_file() or _sha256_file(archive) != digest:
            _fail(_G02, f"Cannot preserve sealed artifact {rel_path!r}")
        files[archive.relative_to(cr).as_posix()] = digest
        sdir = get_seal_dir(seal_root, case_instance_id, create=False)
        _write_seal(sdir / _SEAL_FILE, _hmac_key(sdir, create=False), case_instance_id, files)
    return files


def prepare_recon_delivery(
    case_dir: Path, seal_root: Path, case_instance_id: str
) -> dict[str, str]:
    """Retain the verified original under its digest before reopening the S1 delivery slot."""
    return reopen_delivery_slot(case_dir, seal_root, case_instance_id, "cluster_model_recon.json")


def stop_reason(case_dir: Path) -> str | None:
    try:
        doc = json.loads((case_dir / "stop_state.json").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if isinstance(doc, dict) and doc.get("stopped") is True:
        return str(doc.get("reason") or "stopped by user")
    return None


def frozen_attempt(state: Mapping[str, Any], round_id: int, attempt_id: int) -> dict[str, Any]:
    """Absent evidence is distinct from a malformed frozen state. Never reset the latter."""
    entries = state.get("frozen_attempt_contracts", {})
    key = attempt_key(round_id, attempt_id)
    if not isinstance(entries, Mapping) or not isinstance(entry := entries.get(key, {}), dict):
        raise C.GateError(
            C.G15_FORMAL_CONTRACT_VIOLATION, f"Invalid frozen_attempt_contracts[{key!r}]"
        )
    return entry


def module_outcome(frozen: Mapping[str, Any], task_id: str) -> dict[str, Any]:
    """Older checkpoints recorded only the scheduler's terminal status."""
    record = frozen.get("module_outcomes", {}).get(task_id, {})
    return {"status": record} if isinstance(record, str) else record


def load_node_leases(case_dir: Path) -> dict[str, dict[str, str]]:
    """Strictly load ``<case_dir>/node_leases.json`` (absent file defaults to empty ``{}``)."""
    lp = _res(case_dir) / "node_leases.json"
    if lp.is_symlink():
        raise C.GateError(C.G08_NODE_LEASE_VIOLATION, "node_leases.json must not be a symlink")
    if not lp.exists():
        return {}
    if not lp.is_file():
        raise C.GateError(
            C.G08_NODE_LEASE_VIOLATION, f"Invalid node_leases.json path in {case_dir}"
        )
    raw = _read_json(lp, C.G08_NODE_LEASE_VIOLATION, "node_leases.json")
    if not isinstance(raw, dict):
        raise C.GateError(C.G08_NODE_LEASE_VIOLATION, "node_leases.json root must be a JSON object")
    for key, entry in raw.items():
        if not isinstance(key, str) or not (nid := key.strip()) or not isinstance(entry, dict):
            raise C.GateError(C.G08_NODE_LEASE_VIOLATION, f"Malformed lease entry for key {key!r}")
        enid, st, tid, rtag = (entry.get(f) for f in ("node_id", "status", "task_id", "run_tag"))
        if not isinstance(enid, str) or enid.strip() != nid:
            raise C.GateError(
                C.G08_NODE_LEASE_VIOLATION,
                f"Lease entry for {nid!r} has missing or mismatched node_id",
            )
        if st not in ("LEASED", "CLEANING", "QUARANTINED"):
            raise C.GateError(
                C.G08_NODE_LEASE_VIOLATION, f"Invalid lease status for {nid!r}: {st!r}"
            )
        if not isinstance(tid, str) or not tid.strip():
            raise C.GateError(
                C.G08_NODE_LEASE_VIOLATION, f"Lease entry for {nid!r} is missing task_id"
            )
        if not isinstance(rtag, str) or not rtag.strip():
            raise C.GateError(
                C.G08_NODE_LEASE_VIOLATION, f"Lease entry for {nid!r} is missing run_tag"
            )
    return {n.strip(): {**r, "task_id": r["task_id"].strip()} for n, r in raw.items()}


@contextlib.contextmanager
def locked_node_leases(case_dir: Path) -> Iterator[dict[str, dict[str, str]]]:
    """Serialize local lease transitions and run registration, never remote work."""
    # Atomic replacement changes the JSON inode; the case directory stays put.
    fd = os.open(case_dir, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        path = case_dir / "node_leases.json"
        original = load_node_leases(case_dir)
        leases = {node: row.copy() for node, row in original.items()}
        yield leases
        if leases != original:
            atomic_write_json(path, leases)
    finally:
        os.close(fd)


def lease_run_dir(case_dir: Path, task_id: str, lease_tag: str) -> Path:
    """Outstanding invocations belong to a lease, not to a particular log destination."""
    directory = case_dir / "dispatches" / ("runs-" + canonical_digest([task_id, lease_tag]))
    if directory.parent.is_symlink() or directory.is_symlink():
        _fail(_G04, f"Invalid run registry: {directory}")
    return directory


def valid_lease_run_tag(parent: str, tag: str) -> bool:
    if not parent or not isinstance(tag, str):
        return False
    return tag == parent or (
        tag.startswith(parent)
        and ".." not in tag
        and bool(re.fullmatch(r"[_.-][A-Za-z0-9_.-]+", tag[len(parent) :]))
    )


def register_lease_run(
    case_dir: Path, task_id: str, parent: str, tag: str, nodes: list[str]
) -> BinaryIO:
    """Publish and lock the marker before releasing admission. Close the handle, never unlock it."""
    with locked_node_leases(case_dir) as leases:
        for node in nodes:
            row = leases.get(node, {})
            if (row.get("task_id"), row.get("run_tag"), row.get("status")) != (
                task_id,
                parent,
                "LEASED",
            ):
                _fail(C.G08_NODE_LEASE_VIOLATION, f"No active lease for {task_id} on {node}")
        if not valid_lease_run_tag(parent, tag):
            _fail(
                C.G08_NODE_LEASE_VIOLATION,
                f"Use the lease tag {parent!r} or append a delimited suffix",
            )
        path = lease_run_dir(case_dir, task_id, parent) / f"{secrets.token_hex(16)}.json"
        marker = atomic_write_json(path, {"run_tag": tag, "nodes": nodes}).open("rb")
        fcntl.flock(marker, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return marker


def lease_run_active(path: Path) -> bool:
    """A transport can outlive its executor; the last inherited descriptor releases the lock."""
    try:
        with path.open("rb") as marker:
            fcntl.flock(marker, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    except FileNotFoundError:
        pass  # The executor verified cleanup and retired its marker.
    return False


def append_ledger_entry(
    case_dir: Path, seal_root: Path, case_instance_id: str, entry: dict[str, Any]
) -> str:
    """Append a single canonical JSONL record to ``e2e_ledger.jsonl`` and re-seal."""
    if not isinstance(entry, dict):
        raise TypeError("Ledger entry must be a dict")
    cr = _res(case_dir)
    cr.mkdir(parents=True, exist_ok=True)
    lp = cr / "e2e_ledger.jsonl"
    if lp.is_symlink():
        _fail(_G04, f"Ledger file must not be a symlink: {lp}")
    raw = _canonical_json(entry)
    fd = os.open(lp, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            sz = os.fstat(fd).st_size
            pref = b"\n" if (sz > 0 and os.pread(fd, 1, sz - 1) != b"\n") else b""
            os.write(fd, pref + raw + b"\n")
            os.fsync(fd)
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)
    seal_case(cr, seal_root, case_instance_id)
    return hashlib.sha256(raw).hexdigest()


def check_arch_note_access(actor_role: str, target_path: Path | str | None = None) -> None:
    """Enforce that only ``ROLE_ARCHITECT`` may read or write ``architect_notes.md``."""
    if actor_role != C.ROLE_ARCHITECT:
        tp = str(target_path) if target_path else None
        msg = f"Role {actor_role!r} cannot access architect_notes.md"
        _fail(_G07, msg, actor_role=actor_role, target_path=tp)


def rw_arch_note(
    seal_root: Path,
    case_instance_id: str,
    *,
    actor_role: str,
    mode: Literal["read", "write"],
    content: str | None = None,
) -> str:
    """Read or atomically write external ``architect_notes.md`` (architect-only)."""
    check_arch_note_access(actor_role)
    if mode not in ("read", "write"):
        raise ValueError(f"Unsupported mode: {mode!r}; expected 'read' or 'write'")
    np = get_seal_dir(seal_root, case_instance_id, create=(mode == "write")) / _ARCH_NOTE_FILE
    if np.is_symlink():
        _fail(_G04, f"architect_notes.md must not be a symlink: {np}")
    if mode == "read":
        return np.read_text(encoding="utf-8") if np.exists() else ""
    if content is None:
        raise ValueError("content must be provided when mode='write'")
    _atomic_write_bytes(np, content.encode("utf-8"), mode=0o600)
    return content


def _norm_rd(raw: str) -> str:
    s = raw.strip()
    if not s:
        return ""
    c = Path(s).expanduser()
    return str(c.resolve(strict=False)) if c.is_absolute() else os.path.normpath(s)


def issue_or_consume_audit_token(
    seal_root: Path,
    case_instance_id: str,
    *,
    action: Literal["issue", "consume"],
    run_dir: str,
    commit_c: str,
    token: str | None = None,
) -> str:
    """Issue or atomically consume a one-time audit token bound to ``(run_dir, commit_c)``."""
    if action not in ("issue", "consume"):
        raise ValueError(f"Unsupported action: {action!r}; expected 'issue' or 'consume'")
    if not isinstance(commit_c, str) or not _COMMIT_SHA_RE.fullmatch(commit_c):
        _fail(_G16, f"commit_c must be a 40-char hex SHA: {commit_c!r}")
    if not isinstance(run_dir, str) or not run_dir.strip():
        _fail(_G16, "run_dir must be a non-empty string")
    cn, rdn = commit_c.lower(), _norm_rd(run_dir)
    sdir = get_seal_dir(seal_root, case_instance_id, create=(action == "issue"))
    if action == "consume" and not sdir.exists():
        _fail(_G16, f"Seal directory missing: {sdir}")
    tp, lp = sdir / _TOKENS_FILE, sdir / _TOKENS_LOCK
    if tp.is_symlink() or lp.is_symlink():
        _fail(_G04, "Audit token store/lock must not be a symlink")

    lfd = os.open(lp, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lfd, fcntl.LOCK_EX)
        try:
            doc: dict[str, Any] = {"schema_version": "rsi.audit_tokens.v1", "tokens": []}
            if tp.exists():
                ld = _read_json(tp, _G16, "audit token store")
                if not isinstance(ld, dict) or not isinstance(ld.get("tokens"), list):
                    _fail(_G16, "Malformed audit token store")
                doc = ld
            elif action == "consume":
                _fail(_G16, "No audit tokens have been issued")
            if action == "issue":
                pt = secrets.token_hex(32)
                th = hashlib.sha256(pt.encode()).hexdigest()
                rec = {"token_sha256": th, "run_dir": rdn, "commit_c": cn}
                rec |= {"issued_at": _utc_now_iso(), "used": False, "consumed_at": None}
                doc["tokens"].append(rec)
                atomic_write_json(tp, doc, indent=2, mode=0o600)
                return pt
            if not isinstance(token, str) or not token.strip():
                _fail(_G16, "Missing audit token")
            h, m = hashlib.sha256(token.encode()).hexdigest(), None
            for r in doc["tokens"]:
                ts = r.get("token_sha256") if isinstance(r, dict) else None
                if isinstance(ts, str) and hmac.compare_digest(ts, h):
                    m = r
                    break
            if m is None or m.get("used") is True:
                _fail(_G16, "Invalid or already-consumed audit token")
            exp_c = str(m.get("commit_c") or "").lower()
            if not hmac.compare_digest(exp_c, cn):
                _fail(_G16, f"Audit token commit_c mismatch: expected {exp_c}, got {cn}")
            if (exp_rd := _norm_rd(str(m.get("run_dir") or ""))) != rdn:
                _fail(_G16, f"Audit token run_dir mismatch: expected {exp_rd}, got {rdn}")
            m["used"], m["consumed_at"] = True, _utc_now_iso()
            atomic_write_json(tp, doc, indent=2, mode=0o600)
            return h
        finally:
            fcntl.flock(lfd, fcntl.LOCK_UN)
    finally:
        os.close(lfd)
