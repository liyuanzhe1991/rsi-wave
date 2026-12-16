"""Atomic state persistence, contract validation, external HMAC sealing, and token store.

All secrets (``.hmac.key``, ``.seal.json``, ``architect_notes.md``, ``.audit_tokens.json``)
live strictly outside the repository under ``<seal_root>/<case_instance_id>/``.
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from rsi.contracts import (
    G01_CASE_SPEC_INVALID,
    G02_CONTRACT_TAMPER_BLOCKED,
    G04_PATH_BOUNDS_OR_SYMLINK,
    G07_ARCH_NOTE_ISOLATION,
    G16_AUDITOR_REJECTED,
    ROLE_ARCHITECT,
    ROLES,
    STAGES,
    GateError,
)
from rsi.paths import get_seal_dir, resolve_case_path

_CORE_SEALED_REL_PATHS: tuple[str, ...] = (
    "case_spec.json",
    "loop_state.json",
    "e2e_ledger.jsonl",
)
_HMAC_KEY_FILENAME = ".hmac.key"
_SEAL_FILENAME = ".seal.json"
_ARCH_NOTE_FILENAME = "architect_notes.md"
_AUDIT_TOKENS_FILENAME = ".audit_tokens.json"
_AUDIT_TOKENS_LOCK = ".audit_tokens.lock"
_COMMIT_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_VALID_SLA_OPS = frozenset({"lt", "lte", "gt", "gte", "<", "<=", ">", ">=", "eq", "=="})
_PLACEHOLDER_STRINGS = frozenset({"<string>", "<uuid_string>", "TBD", "TODO", "CHANGEME"})


def _utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _atomic_write_bytes(target: Path, data: bytes, *, mode: int | None = None) -> Path:
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.is_symlink():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Refusing atomic write to symlink: {target}",
        )
    fd, tmp_name = tempfile.mkstemp(
        dir=target.parent,
        prefix=f".{target.name}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    try:
        if mode is not None:
            os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except Exception:
        with contextlib.suppress(OSError):
            tmp_path.unlink(missing_ok=True)
        raise
    return target


def atomic_write_json(
    target: Path,
    payload: dict[str, Any] | list[Any],
    *,
    indent: int = 2,
    mode: int | None = None,
) -> Path:
    """Atomically write JSON via same-directory temp file + ``fsync`` + ``os.replace``."""
    rendered = json.dumps(payload, ensure_ascii=False, indent=indent) + "\n"
    return _atomic_write_bytes(target, rendered.encode("utf-8"), mode=mode)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(65536):
            digest.update(chunk)
    return digest.hexdigest()


def _is_nonempty_real_str(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    stripped = value.strip()
    return bool(stripped) and stripped not in _PLACEHOLDER_STRINGS


def _is_pos_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _validate_nodes_list(raw_nodes: Any, field_name: str) -> list[str]:
    if not isinstance(raw_nodes, list) or not raw_nodes:
        raise GateError(
            G01_CASE_SPEC_INVALID,
            f"{field_name} must be a non-empty list of node identifiers",
        )
    cleaned: list[str] = []
    for item in raw_nodes:
        if not _is_nonempty_real_str(item):
            raise GateError(
                G01_CASE_SPEC_INVALID,
                f"{field_name} contains invalid node identifier: {item!r}",
            )
        cleaned.append(item.strip())
    return cleaned


def load_case_spec(case_dir: Path) -> dict[str, Any]:
    """Load and validate ``case_spec.json`` against RSI v3 contract invariants.

    Accepts either a case directory containing ``case_spec.json`` or a direct
    path to a ``.json`` spec file. Raises ``GateError(G01_CASE_SPEC_INVALID)``
    on any missing required field, non-``"v3"`` framework version, legacy
    stage/role enum, or invalid topology/SLA structure.
    """
    path = Path(case_dir)
    spec_path = path if (path.is_file() or path.suffix == ".json") else (path / "case_spec.json")
    if not spec_path.exists() or not spec_path.is_file():
        raise GateError(
            G01_CASE_SPEC_INVALID,
            f"case_spec.json not found: {spec_path}",
        )
    try:
        raw_text = spec_path.read_text(encoding="utf-8")
        spec = json.loads(raw_text)
    except (OSError, json.JSONDecodeError) as exc:
        raise GateError(
            G01_CASE_SPEC_INVALID,
            f"Failed to parse case_spec.json: {exc}",
        ) from exc

    if not isinstance(spec, dict):
        raise GateError(G01_CASE_SPEC_INVALID, "case_spec.json root must be a JSON object")

    case_id = spec.get("case_id")
    if not _is_nonempty_real_str(case_id) or "/" in case_id or "\\" in case_id or ".." in case_id:
        raise GateError(G01_CASE_SPEC_INVALID, f"Invalid or missing case_id: {case_id!r}")

    fw_ver = spec.get("framework_version")
    if fw_ver != "v3":
        raise GateError(
            G01_CASE_SPEC_INVALID,
            f"framework_version must be 'v3', got {fw_ver!r}",
        )

    # Reject deprecated v2 stages or roles if declared in spec.
    if spec.get("stage") is not None and spec["stage"] not in STAGES:
        raise GateError(
            G01_CASE_SPEC_INVALID,
            f"Deprecated or unknown stage in case_spec.json: {spec['stage']!r}",
        )
    if spec.get("stages") is not None and (
        not isinstance(spec["stages"], list) or any(s not in STAGES for s in spec["stages"])
    ):
        raise GateError(
            G01_CASE_SPEC_INVALID,
            f"Deprecated or unknown stages in case_spec.json: {spec['stages']!r}",
        )
    if spec.get("roles") is not None and (
        not isinstance(spec["roles"], list) or any(r not in ROLES for r in spec["roles"])
    ):
        raise GateError(
            G01_CASE_SPEC_INVALID,
            f"Deprecated or unknown roles in case_spec.json: {spec['roles']!r}",
        )

    benchmark = spec.get("benchmark")
    if not isinstance(benchmark, dict):
        raise GateError(G01_CASE_SPEC_INVALID, "Missing or invalid 'benchmark' object")
    if not _is_nonempty_real_str(benchmark.get("tool")):
        raise GateError(G01_CASE_SPEC_INVALID, "Missing or invalid 'benchmark.tool'")
    scenario = benchmark.get("scenario")
    dataset = benchmark.get("dataset") or benchmark.get("dataset_name")
    if not (_is_nonempty_real_str(scenario) or _is_nonempty_real_str(dataset)):
        raise GateError(
            G01_CASE_SPEC_INVALID,
            "Missing required 'benchmark.scenario' or 'benchmark.dataset'",
        )

    # Support sla_tiers either under benchmark.sla_tiers or top-level sla_tiers.
    sla_tiers = benchmark.get("sla_tiers")
    if sla_tiers is None:
        sla_tiers = spec.get("sla_tiers")
    if isinstance(sla_tiers, list):
        if not sla_tiers:
            raise GateError(G01_CASE_SPEC_INVALID, "'sla_tiers' must be non-empty")
        for idx, tier in enumerate(sla_tiers):
            if not isinstance(tier, dict) or not tier:
                raise GateError(
                    G01_CASE_SPEC_INVALID,
                    f"sla_tiers[{idx}] must be a non-empty object",
                )
            if "op" in tier and tier["op"] not in _VALID_SLA_OPS:
                raise GateError(
                    G01_CASE_SPEC_INVALID,
                    f"sla_tiers[{idx}].op invalid: {tier['op']!r}",
                )
            if "threshold" in tier:
                thr = tier["threshold"]
                if not isinstance(thr, (int, float)) or isinstance(thr, bool):
                    raise GateError(
                        G01_CASE_SPEC_INVALID,
                        f"sla_tiers[{idx}].threshold must be numeric",
                    )
    elif isinstance(sla_tiers, dict):
        if not sla_tiers:
            raise GateError(G01_CASE_SPEC_INVALID, "'sla_tiers' mapping must be non-empty")
    else:
        raise GateError(G01_CASE_SPEC_INVALID, "Missing or invalid 'sla_tiers'")

    # Flexible heterogeneous hardware / node topology validation.
    hw_sections: list[tuple[str, dict[str, Any]]] = []
    for sec_name in ("target", "cluster", "hardware"):
        sec_val = spec.get(sec_name)
        if sec_val is not None:
            if not isinstance(sec_val, dict):
                raise GateError(G01_CASE_SPEC_INVALID, f"'{sec_name}' must be an object")
            hw_sections.append((sec_name, sec_val))

    has_valid_topology = False
    for top_key in ("nodes", "allowed_nodes"):
        if top_key in spec and spec[top_key] is not None:
            _validate_nodes_list(spec[top_key], top_key)
            has_valid_topology = True

    for sec_name, sec in hw_sections:
        for node_key in ("nodes", "allowed_nodes"):
            if node_key in sec and sec[node_key] is not None:
                _validate_nodes_list(sec[node_key], f"{sec_name}.{node_key}")
                has_valid_topology = True
        for int_key in ("node_count", "devices_per_node", "physical_device_count"):
            if sec.get(int_key) is not None and not _is_pos_int(sec[int_key]):
                raise GateError(
                    G01_CASE_SPEC_INVALID,
                    f"{sec_name}.{int_key} must be a positive integer",
                )
        if _is_pos_int(sec.get("physical_device_count")) or (
            _is_pos_int(sec.get("node_count")) and _is_pos_int(sec.get("devices_per_node"))
        ):
            has_valid_topology = True

    if not has_valid_topology:
        raise GateError(
            G01_CASE_SPEC_INVALID,
            "Missing hardware nodes list or valid device topology (target/cluster/hardware)",
        )

    for opt_obj in ("accuracy_policy", "acceptance_policy"):
        if opt_obj in spec and spec[opt_obj] is not None and not isinstance(spec[opt_obj], dict):
            raise GateError(G01_CASE_SPEC_INVALID, f"'{opt_obj}' must be an object")

    return spec


def _load_or_create_hmac_key(seal_dir: Path, *, create: bool) -> bytes:
    key_path = seal_dir / _HMAC_KEY_FILENAME
    if key_path.is_symlink():
        raise GateError(
            G02_CONTRACT_TAMPER_BLOCKED,
            f"HMAC key file must not be a symlink: {key_path}",
        )
    if key_path.exists():
        raw = key_path.read_bytes().strip()
        try:
            key = bytes.fromhex(raw.decode("ascii"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise GateError(
                G02_CONTRACT_TAMPER_BLOCKED,
                f"Corrupted HMAC key file: {key_path}",
            ) from exc
        if len(key) < 16:
            raise GateError(G02_CONTRACT_TAMPER_BLOCKED, "HMAC key length insufficient")
        return key
    if not create:
        raise GateError(G02_CONTRACT_TAMPER_BLOCKED, f"Missing HMAC key file: {key_path}")
    key = secrets.token_bytes(32)
    _atomic_write_bytes(key_path, (key.hex() + "\n").encode("ascii"), mode=0o600)
    return key


def _compute_manifest_hmac(key: bytes, manifest_body: dict[str, Any]) -> str:
    canonical = json.dumps(
        manifest_body,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hmac.new(key, canonical, hashlib.sha256).hexdigest()


def seal_case(
    case_dir: Path,
    seal_root: Path,
    case_instance_id: str,
    extra_rel_paths: list[str] | None = None,
) -> dict[str, Any]:
    """Compute SHA-256 inventory & external HMAC-SHA256 seal in ``.seal.json``."""
    case_real = Path(case_dir).expanduser().resolve(strict=False)
    seal_dir = get_seal_dir(seal_root, case_instance_id, create=True)
    key = _load_or_create_hmac_key(seal_dir, create=True)

    rel_paths_to_seal: list[str] = []
    seen: set[str] = set()

    # Preserve previously sealed extra files so incremental re-seals keep them covered.
    seal_path = seal_dir / _SEAL_FILENAME
    if seal_path.exists() and not seal_path.is_symlink():
        try:
            prev_doc = json.loads(seal_path.read_text(encoding="utf-8"))
            prev_files = prev_doc.get("files_sha256")
            if isinstance(prev_files, dict):
                for prev_rel in prev_files:
                    if isinstance(prev_rel, str) and prev_rel not in seen:
                        cand = case_real / prev_rel
                        if cand.exists() and cand.is_file() and not cand.is_symlink():
                            seen.add(prev_rel)
                            rel_paths_to_seal.append(prev_rel)
        except (OSError, json.JSONDecodeError):
            pass

    for core_rel in _CORE_SEALED_REL_PATHS:
        if core_rel not in seen and (case_real / core_rel).exists():
            seen.add(core_rel)
            rel_paths_to_seal.append(core_rel)

    for extra_rel in extra_rel_paths or []:
        resolved_extra = resolve_case_path(
            case_real,
            case_real,
            extra_rel,
            must_exist=True,
            expect_dir=False,
        )
        if not resolved_extra.is_file():
            raise GateError(
                G02_CONTRACT_TAMPER_BLOCKED,
                f"Cannot seal non-file path: {extra_rel}",
            )
        norm_rel = resolved_extra.relative_to(case_real).as_posix()
        if norm_rel not in seen:
            seen.add(norm_rel)
            rel_paths_to_seal.append(norm_rel)

    if not rel_paths_to_seal:
        raise GateError(
            G02_CONTRACT_TAMPER_BLOCKED,
            f"No sealable state files found under {case_real}",
        )

    files_sha256: dict[str, str] = {}
    for rel in sorted(rel_paths_to_seal):
        resolved_file = resolve_case_path(
            case_real,
            case_real,
            rel,
            must_exist=True,
            expect_dir=False,
        )
        if not resolved_file.is_file():
            raise GateError(
                G02_CONTRACT_TAMPER_BLOCKED,
                f"Sealed path is not a regular file: {rel}",
            )
        files_sha256[rel] = _sha256_file(resolved_file)

    manifest_body: dict[str, Any] = {
        "schema_version": "rsi.seal.v1",
        "case_instance_id": case_instance_id,
        "sealed_at": _utc_now_iso(),
        "files_sha256": files_sha256,
    }
    hmac_hex = _compute_manifest_hmac(key, manifest_body)
    seal_doc = {**manifest_body, "hmac_hex": hmac_hex}
    atomic_write_json(seal_path, seal_doc, indent=2, mode=0o600)
    return seal_doc


def verify_hmac_seal(
    case_dir: Path,
    seal_root: Path,
    case_instance_id: str,
) -> dict[str, Any]:
    """Verify ``.seal.json`` HMAC signature and every sealed file's SHA-256 digest."""
    case_real = Path(case_dir).expanduser().resolve(strict=False)
    seal_dir = get_seal_dir(seal_root, case_instance_id, create=False)
    seal_path = seal_dir / _SEAL_FILENAME
    if seal_path.is_symlink() or not seal_path.exists() or not seal_path.is_file():
        raise GateError(
            G02_CONTRACT_TAMPER_BLOCKED,
            f"Missing or invalid seal manifest: {seal_path}",
        )

    key = _load_or_create_hmac_key(seal_dir, create=False)
    try:
        seal_doc = json.loads(seal_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise GateError(
            G02_CONTRACT_TAMPER_BLOCKED,
            f"Corrupted seal manifest {seal_path}: {exc}",
        ) from exc

    if not isinstance(seal_doc, dict):
        raise GateError(G02_CONTRACT_TAMPER_BLOCKED, "Seal manifest root must be a JSON object")

    stored_hmac = seal_doc.get("hmac_hex")
    if not isinstance(stored_hmac, str) or len(stored_hmac) != 64:
        raise GateError(G02_CONTRACT_TAMPER_BLOCKED, "Missing or malformed hmac_hex in seal")
    if seal_doc.get("case_instance_id") != case_instance_id:
        raise GateError(
            G02_CONTRACT_TAMPER_BLOCKED,
            "Seal case_instance_id mismatch",
        )

    manifest_body = {k: v for k, v in seal_doc.items() if k != "hmac_hex"}
    expected_hmac = _compute_manifest_hmac(key, manifest_body)
    if not hmac.compare_digest(expected_hmac, stored_hmac):
        raise GateError(
            G02_CONTRACT_TAMPER_BLOCKED,
            "HMAC signature mismatch on .seal.json (tamper detected)",
        )

    files_sha256 = seal_doc.get("files_sha256")
    if not isinstance(files_sha256, dict) or not files_sha256:
        raise GateError(G02_CONTRACT_TAMPER_BLOCKED, "Seal manifest files_sha256 is empty")

    for rel, expected_sha in files_sha256.items():
        if not isinstance(rel, str) or not isinstance(expected_sha, str):
            raise GateError(G02_CONTRACT_TAMPER_BLOCKED, "Invalid entry in files_sha256")
        try:
            file_path = resolve_case_path(
                case_real,
                case_real,
                rel,
                must_exist=True,
                expect_dir=False,
            )
        except GateError as exc:
            raise GateError(
                G02_CONTRACT_TAMPER_BLOCKED,
                f"Sealed file missing or invalid ({rel}): {exc.detail}",
            ) from exc
        if not file_path.is_file():
            raise GateError(
                G02_CONTRACT_TAMPER_BLOCKED,
                f"Sealed target is not a file: {rel}",
            )
        actual_sha = _sha256_file(file_path)
        if not hmac.compare_digest(actual_sha, expected_sha):
            raise GateError(
                G02_CONTRACT_TAMPER_BLOCKED,
                f"SHA-256 mismatch for sealed file {rel} (tamper detected)",
                data={"file": rel, "expected": expected_sha, "actual": actual_sha},
            )

    return seal_doc


def append_ledger_entry(
    case_dir: Path,
    seal_root: Path,
    case_instance_id: str,
    entry: dict[str, Any],
) -> str:
    """Append a single canonical JSONL record to ``e2e_ledger.jsonl`` and re-seal."""
    if not isinstance(entry, dict):
        raise TypeError("Ledger entry must be a dict")
    case_real = Path(case_dir).expanduser().resolve(strict=False)
    case_real.mkdir(parents=True, exist_ok=True)
    ledger_path = case_real / "e2e_ledger.jsonl"
    if ledger_path.is_symlink():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Ledger file must not be a symlink: {ledger_path}",
        )

    line_str = json.dumps(entry, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    line_bytes = line_str.encode("utf-8")
    entry_sha256 = hashlib.sha256(line_bytes).hexdigest()

    fd = os.open(ledger_path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            size = os.fstat(fd).st_size
            prefix = b""
            if size > 0 and os.pread(fd, 1, size - 1) != b"\n":
                prefix = b"\n"
            os.write(fd, prefix + line_bytes + b"\n")
            os.fsync(fd)
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)

    seal_case(case_real, seal_root, case_instance_id)
    return entry_sha256


def check_arch_note_access(
    actor_role: str,
    target_path: Path | str | None = None,
) -> None:
    """Enforce that only ``ROLE_ARCHITECT`` may read or write ``architect_notes.md``."""
    if actor_role != ROLE_ARCHITECT:
        raise GateError(
            G07_ARCH_NOTE_ISOLATION,
            f"Role {actor_role!r} is forbidden from accessing architect_notes.md "
            f"(only {ROLE_ARCHITECT!r} is permitted)",
            data={
                "actor_role": actor_role,
                "target_path": str(target_path) if target_path is not None else None,
            },
        )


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

    seal_dir = get_seal_dir(seal_root, case_instance_id, create=(mode == "write"))
    note_path = seal_dir / _ARCH_NOTE_FILENAME
    if note_path.is_symlink():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"architect_notes.md must not be a symlink: {note_path}",
        )

    if mode == "read":
        if not note_path.exists():
            return ""
        return note_path.read_text(encoding="utf-8")

    if content is None:
        raise ValueError("content must be provided when mode='write'")
    _atomic_write_bytes(note_path, content.encode("utf-8"), mode=0o600)
    return content


def _normalize_run_dir(raw_run_dir: str) -> str:
    """Canonicalize absolute run_dir paths (resolving OS symlinks like /var -> /private/var)."""
    stripped = raw_run_dir.strip()
    if not stripped:
        return ""
    candidate = Path(stripped).expanduser()
    if candidate.is_absolute():
        return str(candidate.resolve(strict=False))
    return os.path.normpath(stripped)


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
        raise GateError(
            G16_AUDITOR_REJECTED,
            f"commit_c must be a 40-char hex SHA, got {commit_c!r}",
        )
    if not isinstance(run_dir, str) or not run_dir.strip():
        raise GateError(G16_AUDITOR_REJECTED, "run_dir must be a non-empty string")

    commit_norm = commit_c.lower()
    run_dir_norm = _normalize_run_dir(run_dir)

    seal_dir = get_seal_dir(seal_root, case_instance_id, create=(action == "issue"))
    if action == "consume" and not seal_dir.exists():
        raise GateError(G16_AUDITOR_REJECTED, f"Seal directory missing: {seal_dir}")

    tokens_path = seal_dir / _AUDIT_TOKENS_FILENAME
    lock_path = seal_dir / _AUDIT_TOKENS_LOCK
    if tokens_path.is_symlink() or lock_path.is_symlink():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            "Audit token store or lock file must not be a symlink",
        )

    lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        try:
            if action == "issue":
                doc: dict[str, Any] = {"schema_version": "rsi.audit_tokens.v1", "tokens": []}
                if tokens_path.exists():
                    try:
                        loaded = json.loads(tokens_path.read_text(encoding="utf-8"))
                        if isinstance(loaded, dict) and isinstance(loaded.get("tokens"), list):
                            doc = loaded
                    except (OSError, json.JSONDecodeError) as exc:
                        raise GateError(
                            G16_AUDITOR_REJECTED,
                            f"Corrupted audit token store: {exc}",
                        ) from exc

                plaintext = secrets.token_hex(32)
                token_sha256 = hashlib.sha256(plaintext.encode("utf-8")).hexdigest()
                doc["tokens"].append(
                    {
                        "token_sha256": token_sha256,
                        "run_dir": run_dir_norm,
                        "commit_c": commit_norm,
                        "issued_at": _utc_now_iso(),
                        "used": False,
                        "consumed_at": None,
                    }
                )
                atomic_write_json(tokens_path, doc, indent=2, mode=0o600)
                return plaintext

            # action == "consume"
            if not isinstance(token, str) or not token.strip():
                raise GateError(G16_AUDITOR_REJECTED, "Missing audit token")
            if not tokens_path.exists():
                raise GateError(G16_AUDITOR_REJECTED, "No audit tokens have been issued")

            try:
                doc = json.loads(tokens_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise GateError(
                    G16_AUDITOR_REJECTED,
                    f"Corrupted audit token store: {exc}",
                ) from exc

            records = doc.get("tokens") if isinstance(doc, dict) else None
            if not isinstance(records, list):
                raise GateError(G16_AUDITOR_REJECTED, "Malformed audit token store")

            provided_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
            matched_record: dict[str, Any] | None = None
            for rec in records:
                stored_hash = rec.get("token_sha256") if isinstance(rec, dict) else None
                if isinstance(stored_hash, str) and hmac.compare_digest(stored_hash, provided_hash):
                    matched_record = rec

            if matched_record is None:
                raise GateError(G16_AUDITOR_REJECTED, "Invalid audit token")
            if matched_record.get("used") is True:
                raise GateError(
                    G16_AUDITOR_REJECTED,
                    "Audit token has already been consumed (replay blocked)",
                )
            expected_commit = str(matched_record.get("commit_c") or "").lower()
            if not hmac.compare_digest(expected_commit, commit_norm):
                raise GateError(
                    G16_AUDITOR_REJECTED,
                    f"Audit token commit_c mismatch: expected {expected_commit}, got {commit_norm}",
                )
            expected_run_dir = _normalize_run_dir(str(matched_record.get("run_dir") or ""))
            if expected_run_dir != run_dir_norm:
                raise GateError(
                    G16_AUDITOR_REJECTED,
                    f"Audit token run_dir mismatch: expected {expected_run_dir}, "
                    f"got {run_dir_norm}",
                )

            matched_record["used"] = True
            matched_record["consumed_at"] = _utc_now_iso()
            atomic_write_json(tokens_path, doc, indent=2, mode=0o600)
            return provided_hash
        finally:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
    finally:
        os.close(lock_fd)
