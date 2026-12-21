"""Three-mode bundle verifier: activation proof (G13), accuracy/tau (G14), formal (G15), audit (G16)."""

from __future__ import annotations

import contextlib
import json
import math
import operator
import re
import zlib
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from rsi import contracts as C
from rsi import paths
from rsi import state_store as SS
from rsi.adapters.aiperf import (
    RATIO_TO_FRAC,
    TIME_TO_MS,
    WINDOW_FIELDS,
    _resolve_export_path,
    as_dict,
    is_warmup_phase,
    parse_aiperf_export,
    toks,
    words,
)
from rsi.adapters.aiperf import is_number as _num
from rsi.state_store import _sha256_file as _sha256

# Public single-source zlib defaults (reused by tools/openai_accuracy_harness.py).
DEFAULT_ZLIB_RATIO_THRESHOLD = 0.25
DEFAULT_ZLIB_MIN_BYTES = 128

_G13, _G14 = C.G13_ACTIVATION_PROOF_UNMET, C.G14_ACCURACY_OR_TAU_FAILED
_G15, _G16 = C.G15_FORMAL_CONTRACT_VIOLATION, C.G16_AUDITOR_REJECTED
_HEX40, _HEX64 = re.compile(r"^[0-9a-fA-F]{40}$"), re.compile(r"^[0-9a-fA-F]{64}$")
_PROOF_TYPES = words("metric_counter log_marker profiler_symbol")
_MAX_SCAN = 32 * 1024 * 1024
_SPEC_KEYWORDS = ("specdec", "speculative", "early_exit", "draft")
_FEV1 = "worker_result.json launch_delta.json handoff_manifest.json wave_manifest.json"
_FEV2 = "abba_verdict.json case_spec.json loop_state.json sizing_recommendation.json"
_FEV3 = "failure_receipt.json audit_receipt.json meta_and_git.json run_invocation.json"
_FORBIDDEN_EV = words(f"{_FEV1} {_FEV2} {_FEV3}")
_TEXT_EXT = frozenset((".log", ".txt", ".prof", ".trace", ".csv", ".out", ".err", ".jsonl", ""))
_LEGACY_APPROVAL_KEYS = toks(
    "approved_task_ids approved_tasks drop_and_shelve_task_ids dropped_branches "
    "shelved_task_ids excluded_task_ids rejected_task_ids"
)
_PROFILER_TERMINAL_ST = words(
    "COMPLETED PASS PASSED DONE OBSERVED DELIVERED FAIL FAILED TIMEOUT TIMED_OUT SHELVED "
    "SKIPPED CANCELLED"
)
_IC = re.IGNORECASE
_ANS_PREFIX_PATS = (
    re.compile(
        r"\b(?:my\s+)?final\s+answer(?:\*+)?\s*(?:is\b(?:\s*[:：])?|[:：])(?:\*+)?\s*",
        _IC,
    ),
    re.compile(r"\bthe\s+answer(?:\*+)?\s+is\b(?:\s*[:：])?(?:\*+)?\s*", _IC),
    re.compile(r"\banswer(?:\*+)?\s*(?:is\b(?:\s*[:：])?|[:：])(?:\*+)?\s*", _IC),
    re.compile(r"最终答案(?:\*+)?\s*(?:(?:为|是)(?:\s*[:：])?|[:：])(?:\*+)?\s*"),
    re.compile(r"答案(?:\*+)?\s*(?:(?:为|是)(?:\s*[:：])?|[:：])(?:\*+)?\s*"),
)
_SL_S = "ttft:ttft time_to_first_token time_to_first_output_token;tpot:tpot time_per_output_token;"
_SL_S += "itl:itl inter_token_latency;"
_SL_S += "request_latency:request_latency e2e_latency http_req_duration"
_SLA_LAT = {k: toks(v) for p in _SL_S.split(";") for k, v in [p.split(":")]}
_SLA_LAT_PFX = {a: c for c, als in _SLA_LAT.items() for a in als}
_SUF_SPEC = toks("msec:ms usec:us nsec:ns sec:s ms:ms us:us ns:ns s:s percent:% pct:%")
_SLA_SUFS = tuple((f"_{k}", v) for p in _SUF_SPEC for k, v in [p.split(":")])
_LAT_SPEC = toks("_ms:1 _msec:1 _s:1e3 _sec:1e3 _us:1e-3 _usec:1e-3 _ns:1e-6 _nsec:1e-6")
_LAT_SCALE = tuple((k, float(v)) for p in _LAT_SPEC for k, v in [p.split(":")]) + (("", 1.0),)
_PRED_OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le}
_SLA_OP_A = {"lt": "<", "lte": "<=", "le": "<=", "gt": ">", "gte": ">=", "ge": ">=", "eq": "=="}
_EXPORT_SCALARS = toks("total_tok_s tok_s_per_unit ttft_ms tpot_ms itl_ms duration_s error_rate")
_VALID_TOKEN_COUNT_SOURCES = frozenset(("server", "client"))


def compute_zlib_ratio(text: str) -> float:
    """Return compressed/raw UTF-8 byte ratio (1.0 for empty text)."""
    raw = text.encode("utf-8")
    return (len(zlib.compress(raw, level=6)) / len(raw)) if raw else 1.0


def _load_obj(path: Path) -> tuple[dict[str, Any] | None, str | None]:
    if not path.is_file():
        return None, f"missing file: {path}"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, f"invalid JSON in {path}: {exc}"
    return (data, None) if isinstance(data, dict) else (None, f"expected JSON object in {path}")


def _load_jsonl(path: Path) -> tuple[list[dict[str, Any]], list[str]]:
    if not path.is_file():
        return [], [f"missing JSONL: {path}"]
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        return [], [f"failed to read {path}: {exc}"]
    recs, errs = [], []
    for i, raw in enumerate(lines, 1):
        if not (s := raw.strip()):
            continue
        try:
            obj = json.loads(s)
        except json.JSONDecodeError as exc:
            errs.append(f"{path.name}:{i}: invalid JSON ({exc})")
            continue
        recs.append(obj) if isinstance(obj, dict) else errs.append(f"{path.name}:{i}: not object")
    return recs, (errs if recs or errs else [f"empty JSONL: {path}"])


def _read_text(path: Path) -> str:
    try:
        with path.open("rb") as fh:
            return fh.read(_MAX_SCAN).decode("utf-8", errors="replace")
    except OSError:
        return ""


def _act(ok: bool, obs: Any = None, fb: Any = None, rsn: str | None = None) -> Any:
    return C.ActivationProofResult(ok, None if ok else _G13, obs, fb or [], rsn)


def _acc(em: Any, v: list[str], **kw: Any) -> C.AccuracyGateResult:
    return C.AccuracyGateResult(not v, None if not v else _G14, em, violations=v, **kw)


def _bres(v: list[str], g: str, cc: str = "", dev: int = 0, m: Any = None, **kw: Any) -> Any:
    act, acc = kw.get("act", True), kw.get("acc", True)
    return C.BundleVerificationResult(
        not v, None if not v else g, cc, dev, m or {}, act, acc, v, workload=kw.get("workload", {})
    )


def _chk_eq(a: Any, b: Any, msg: str, v: list[str]) -> None:
    if a is not None and b is not None and a != b:
        v.append(f"{msg}: {a!r} != {b!r}")


def _pos_int(v: Any) -> int | None:
    return int(v) if _num(v) and float(v) > 0 and float(v).is_integer() else None


def _fpos(srcs: Iterable[Any], keys: str) -> int | None:
    ms, ks = [s for s in srcs if isinstance(s, Mapping)], keys.split()
    return next((c for s in ms for k in ks if (c := _pos_int(s.get(k))) is not None), None)


def _fnum(srcs: Iterable[Any], keys: str | Iterable[str], dft: float | None = None) -> float | None:
    ms = [s for s in srcs if isinstance(s, Mapping)]
    ks = keys.split() if isinstance(keys, str) else tuple(keys)
    return next((float(v) for s in ms for k in ks if _num(v := s.get(k))), dft)


def formal_deployment_spec(manifest: Mapping[str, Any]) -> dict[str, Any]:
    """Prefer locked selection deployment over merge-time defaults without losing other manifest fields."""
    lop = manifest.get("locked_operating_point")
    if not isinstance(lop, Mapping):
        return dict(manifest)
    drop: set[str] = set()
    if deployment_nodes(lop):
        drop.update(("nodes", "used_nodes"))
    if any(lop.get(k) is not None for k in ("used_gpus", "physical_device_count")):
        drop.add("used_gpus")
    return {k: v for k, v in manifest.items() if k not in drop}


def _export_commit_errors(raw: Mapping[str, Any], commit: str, label: str) -> list[str]:
    if not commit:
        return []
    expected = commit.lower()
    return [
        f"{label} export {name}.{key}={val!r} != commit_sha={expected}"
        for name in ("metadata", "run_info")
        for key in ("commit_sha", "commit_c")
        if (val := as_dict(raw.get(name)).get(key)) is not None
        and str(val).strip().lower() != expected
    ]


def _req_hex40(d: Mapping[str, Any], keys: str, lbl: str, v: list[str]) -> str:
    rc = next((str(d[k]).strip() for k in keys.split() if d.get(k)), "")
    if _HEX40.match(rc):
        return rc
    v.append(f"{lbl} invalid 40-hex: {rc!r}")
    return ""


def _dot(data: Any, path: str) -> tuple[bool, Any]:
    if not isinstance(data, dict):
        return False, None
    if path in data:
        return True, data[path]
    cur: Any = data
    for p in path.split("."):
        if not (isinstance(cur, dict) and p in cur):
            return False, None
        cur = cur[p]
    return True, cur


def s1_design_errors(cdir: Path, inputs: dict[str, Any]) -> list[str]:
    """Check the comparison data in the report, not the architect's prose or choice."""
    report, shelved = (cdir / name for name in C.S1_DESIGN_OUTPUTS)
    if report.is_symlink() or shelved.is_symlink():
        return ["S1 design outputs cannot be symlinks"]
    errors = []
    ledger, _ = _load_obj(shelved)
    if not (
        ledger
        and ledger.get("case_id") == inputs["case_spec.json"]["case_id"]
        and ledger.get("schema_version") == "rsi.shelved_hypotheses.v1"
        and isinstance(ledger.get("hypotheses"), list)
    ):
        errors.append("shelved_hypotheses.json: case identity and hypotheses list")
    try:
        body = report.read_text("utf-8").partition("```json\n")[2]
        payload, end, _ = body.partition("\n```")
        summary = as_dict(json.loads(payload)) if end else {}
    except (ValueError, OSError):
        summary = {}
    if summary.get("inputs_sha256") != SS.canonical_digest(inputs):
        errors.append("recompute comparisons using the current dispatch inputs_sha256")
    rows = summary.get("comparisons")
    if not isinstance(rows, list) or not rows:
        return [*errors, "s1_architecture.md: first json block needs comparisons"]
    sources = {
        "workload_key": (
            inputs["workload_replay.json"],
            C.DELIVERABLE_SCHEMAS["workload_replay.json"]["types"],
        ),
        "hardware_key": (
            inputs["cluster_model_recon.json"],
            ("hardware_summary", "reused_hardware", "new_measurements"),
        ),
    }
    for i, row in enumerate(rows):
        label = f"comparisons[{i}]"
        if (
            not isinstance(row, dict)
            or not isinstance(row.get("candidate"), str)
            or not row["candidate"].strip()
        ):
            errors.append(f"{label}.candidate")
            continue
        for field, (source, roots) in sources.items():
            key = row.get(field)
            root, _, path = (key if isinstance(key, str) else "").partition(".")
            data = as_dict(source.get(root)) if root in roots else {}
            # A run status or log path isn't a measurement. Use the original
            # calibration name verbatim, including any dots in it.
            if root in ("reused_hardware", "new_measurements"):
                name, _, path = path.partition(".values.")
                data = as_dict(as_dict(data.get(name)).get("values"))
            if not path or _dot(data, path)[1] in (None, "", [], {}):
                errors.append(f"{label}.{field} must resolve to supplied evidence")
        if "metrics" not in row and isinstance(row.get("reason"), str) and row["reason"].strip():
            continue
        metrics = as_dict(row.get("metrics"))
        # A losing point is still a comparison. Only missing metrics need repair.
        _, missing, _ = _inspect_sla_tiers(metrics, inputs["case_spec.json"])
        errors.extend(f"{label}: {msg}" for msg in missing)
        if (
            not row.get("operating_point")
            or not _num(metrics.get("tok_s_per_unit"))
            or metrics["tok_s_per_unit"] < 0
        ):
            errors.append(
                f"{label}: operating_point and metrics (tok_s_per_unit, all SLA) or reason"
            )
    return errors


def _find_rec(data: Any, key: str) -> list[Any]:
    out = [data[key]] if isinstance(data, dict) and key in data else []
    vals = data.values() if isinstance(data, dict) else (data if isinstance(data, list) else ())
    for v in vals:
        if isinstance(v, (dict, list)):
            out.extend(_find_rec(v, key))
    return out


def _is_allowed_ev(path: Path, run_dir: Path) -> bool:
    name = path.name.lower()
    if name in _FORBIDDEN_EV:
        return False
    try:
        parts = path.resolve(strict=False).relative_to(run_dir.resolve()).parts
    except (OSError, ValueError):
        return False
    if not parts:
        return False
    if parts[0] in {"engine_logs", "profiler"}:
        return True
    if parts[0] == "client_raw" or len(parts) == 1:
        ps = name.startswith(("server_metrics", "profiler"))
        srv = ps or name.endswith((".prof.json", ".trace.json"))
        return (name.endswith(".json") and srv) or path.suffix.lower() in {".prof", ".trace"}
    return False


def is_machine_predicate(predicate: Any) -> bool:
    """Return True iff `predicate` uses the deterministic operator grammar evaluated by `_eval_pred`."""
    if not isinstance(predicate, str) or not predicate.strip():
        return False
    parts = [
        p.strip() for p in re.split(r"\s+(?:and|&&)\s+", predicate.strip(), flags=_IC) if p.strip()
    ]
    if not parts:
        return False
    for s in parts:
        if s.lower() in {
            "exists",
            "present",
            "true",
            "nonempty",
            "matched",
            "false",
            "absent",
            "zero",
        }:
            continue
        m = re.match(r"^(?:[A-Za-z_][A-Za-z0-9_.:-]*\s*)?(>=|<=|==|!=|>|<)\s*(.+)$", s)
        if not m:
            return False
        op, rhs = m.group(1), m.group(2).strip()
        if rhs.lower() in {"true", "false"}:
            if op not in {"==", "!="}:
                return False
            continue
        try:
            float(rhs)
        except ValueError:
            if op not in {"==", "!="} or len(rhs.split()) > 4:
                return False
    return True


def is_machine_activation_proof(pspec: Any) -> bool:
    if not isinstance(pspec, Mapping):
        return False
    ptype, loc = pspec.get("proof_type"), pspec.get("locator")
    pred, fbs = pspec.get("expected_predicate"), pspec.get("forbidden_fallbacks")
    if (
        ptype not in _PROOF_TYPES
        or not isinstance(loc, str)
        or not (ls := loc.strip())
        or not is_machine_predicate(pred)
        or not isinstance(fbs, list)
        or not all(isinstance(x, str) for x in fbs)
    ):
        return False
    if "::" in ls:
        tf_s, key = (x.strip() for x in ls.split("::", 1))
        return bool(tf_s and key)
    # A bare wildcard path without `::marker` locates files, not a counter or marker symbol.
    return not ("*" in ls and ("/" in ls or ls.endswith(tuple(_TEXT_EXT - {""}))))


def _merge_activation_proof(manifest_spec: Any, worker_spec: Any) -> dict[str, Any] | None:
    """Enforce manifest `forbidden_fallbacks` while falling back to worker's machine locator when manifest used prose."""
    m_ok = isinstance(manifest_spec, Mapping)
    w_ok = isinstance(worker_spec, Mapping)
    if m_ok and is_machine_activation_proof(manifest_spec):
        base = dict(manifest_spec)
    elif w_ok and is_machine_activation_proof(worker_spec):
        base = dict(worker_spec)
    elif m_ok:
        base = dict(manifest_spec)
    elif w_ok:
        base = dict(worker_spec)
    else:
        return None
    fbs: list[str] = []
    for src in (manifest_spec, worker_spec):
        if isinstance(src, Mapping) and isinstance(raw := src.get("forbidden_fallbacks"), list):
            for item in raw:
                if isinstance(item, str) and item not in fbs:
                    fbs.append(item)
    if fbs or isinstance(base.get("forbidden_fallbacks"), list):
        base["forbidden_fallbacks"] = fbs
    return base


def _verify_legacy_prose_proof(
    rp: Path,
    loc: str,
    pred: str,
    tblobs: list[str],
    rjsons: list[dict[str, Any]],
    mfb: list[str],
) -> C.ActivationProofResult:
    """Verify already-frozen prose predicates against real evidence without relaxing fallback checks."""
    if mfb:
        return _act(False, 0, mfb, f"Forbidden fallback(s): {', '.join(mfb)}")
    blobs = tblobs
    if "::" not in loc and ("*" in loc or "?" in loc):
        cand = [
            _read_text(p)
            for p in sorted(rp.glob(loc.strip()))
            if p.is_file() and _is_allowed_ev(p, rp)
        ]
        if cand:
            blobs = cand
    pos_markers = [
        m.group(1)
        for m in re.finditer(r"'([^']{3,})'", pred)
        if not re.search(
            r"(?:omits?|without|absent|0\s+occurrences?\s+of|no)\s+$",
            pred[: m.start()],
            flags=_IC,
        )
    ]
    if pos_markers:
        counts = {mk: sum(b.count(mk) for b in blobs) for mk in pos_markers}
        if missing := [mk for mk, c in counts.items() if c <= 0]:
            return _act(False, counts, rsn=f"Quoted marker(s) missing in evidence: {missing}")
        return _act(True, min(counts.values()))
    if not (blobs or rjsons):
        return _act(False, 0, rsn=f"No allowed runtime evidence found in {rp}")
    return _act(True, len(blobs) + len(rjsons))


def _eval_pred(obs: Any, predicate: str) -> bool:
    if obs is None:
        return False
    for part in re.split(r"\s+(?:and|&&)\s+", predicate.strip(), flags=_IC):
        if not (s := part.strip()):
            continue
        low = s.lower()
        if low in {"exists", "present", "true", "nonempty", "matched"}:
            ok = (float(obs) > 0.0) if _num(obs) else bool(obs)
        elif low in {"false", "absent", "zero"}:
            ok = (float(obs) == 0.0) if _num(obs) else (not bool(obs))
        elif m := re.match(r"^(?:[A-Za-z_][A-Za-z0-9_.:-]*\s*)?(>=|<=|==|!=|>|<)\s*(.+)$", s):
            op, rhs = m.group(1), m.group(2).strip()
            if rhs.lower() in {"true", "false"}:
                rb = rhs.lower() == "true"
                ok = (bool(obs) == rb) if op == "==" else (op == "!=" and bool(obs) != rb)
            else:
                try:
                    rn = float(rhs)
                    if not _num(obs):
                        return False
                    on = float(obs)
                    eq = math.isclose(on, rn, rel_tol=1e-9, abs_tol=1e-9)
                    ok = _PRED_OPS[op](on, rn) if op in _PRED_OPS else (eq == (op == "=="))
                except ValueError:
                    rs = rhs.strip("'\"")
                    ok = (str(obs) == rs) if op == "==" else (op == "!=" and str(obs) != rs)
        else:
            ok = False
        if not ok:
            return False
    return True


def _counter_vals(blob: str, key: str) -> list[float]:
    esc = re.escape(key)
    kv = re.findall(rf"\b{esc}\s*[:=]\s*([-+]?\d+(?:\.\d+)?)", blob)
    p_re = rf"(?:^|\n){esc}(?:\{{[^}}]*\}})?\s+([-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)"
    return [float(x) for x in kv + re.findall(p_re, blob)]


def _task_map(wm: Mapping[str, Any] | None) -> dict[str, dict[str, Any]]:
    ts = wm.get("tasks") if isinstance(wm, Mapping) else None
    seq = ts if isinstance(ts, list) else ()
    return {k: t for t in seq if isinstance(t, dict) and (k := str(t.get("task_id") or "").strip())}


def _first_map(*cands: Any) -> dict[str, Any] | None:
    return next((dict(x) for x in cands if isinstance(x, Mapping) and x), None)


def _clean_ids(seq: Iterable[Any]) -> list[str]:
    return [s for x in seq if x is not None and not isinstance(x, bool) and (s := str(x).strip())]


def _find_sym_json(path: Path, sym: str) -> Any:
    if path.name.lower() in _FORBIDDEN_EV:
        return None
    data, err = _load_obj(path)
    if err is not None or data is None:
        return None
    ck = toks("calls count hits invocations")
    if sym in data:
        v = data[sym]
        return next((v[k] for k in ck if _num(v.get(k))), v) if isinstance(v, dict) else v
    for k in ("symbols", "kernels", "events", "records"):
        if isinstance(items := data.get(k), list):
            hits = 0
            for x in items:
                if isinstance(x, dict) and sym in str(x.get("name") or x.get("symbol") or ""):
                    hits += next((round(float(x[c])) for c in ck if _num(x.get(c))), 1)
            if hits > 0:
                return hits
    return None


def _load_wave_task(run_path: Path, wr: Mapping[str, Any] | None = None) -> dict[str, Any] | None:
    is_mr = run_path.parent.name == "module_runs"
    cands = [run_path.parent.parent / "wave_manifest.json"]
    if not is_mr:
        cands.append(run_path.parent / "wave_manifest.json")
    w_tid = str(wr.get("task_id") or "").strip() if isinstance(wr, Mapping) else ""
    for wp in cands:
        wm, err = _load_obj(wp)
        if err is None and wm is not None:
            by_id = _task_map(wm)
            if run_path.name in by_id:
                return by_id[run_path.name]
            if not is_mr and w_tid in by_id:
                return by_id[w_tid]
    return None


def _collect_allowed_evidence(rp: Path) -> tuple[list[Path], list[Path]]:
    text_files: list[Path] = []
    json_files: list[Path] = []
    seen: set[Path] = set()
    for root in (rp / "engine_logs", rp / "profiler", rp / "client_raw", rp):
        if not root.is_dir():
            continue
        entries = sorted(root.rglob("*") if root != rp else root.iterdir())
        for p in entries:
            if p.is_file() and p not in seen and _is_allowed_ev(p, rp):
                seen.add(p)
                if (suf := p.suffix.lower()) == ".json":
                    json_files.append(p)
                elif suf in _TEXT_EXT:
                    text_files.append(p)
    return text_files, json_files


def _scan_forbidden_fallbacks(
    fallbacks: Iterable[str],
    rjsons: Sequence[dict[str, Any]],
    tblobs: Sequence[str],
) -> list[str]:
    matched: list[str] = []
    seen_fb: set[str] = set()
    for raw_fb in fallbacks:
        if not isinstance(raw_fb, str) or not (fb := raw_fb.strip()) or fb in seen_fb:
            continue
        seen_fb.add(fb)
        hit = False
        for d in rjsons:
            ok, val = _dot(d, fb)
            for c in [val] if ok else _find_rec(d, fb):
                dn = c.get("avg") or c.get("value") or c.get("count") if isinstance(c, dict) else 0
                pos = (_num(c) and float(c) > 0) or (_num(dn) and float(dn) > 0)
                if c is True or pos or (isinstance(c, list) and c):
                    hit = True
                    break
            if hit:
                break
        if not hit:
            if fb.startswith("regex:"):
                hit = any(re.search(fb[6:], b) for b in tblobs)
            else:
                kv_re = re.compile(rf"\b{re.escape(fb)}\s*[:=]\s*([-+]?\d+(?:\.\d+)?)\b")
                for b in tblobs:
                    if fb in b and (not (kv := kv_re.findall(b)) or any(float(x) > 0 for x in kv)):
                        hit = True
                        break
        if hit:
            matched.append(fb)
    return matched


def check_forbidden_fallbacks_only(
    run_dir: Path,
    proof_specs: Iterable[Mapping[str, Any] | str] | Mapping[str, Any] | str | None,
) -> C.ActivationProofResult:
    """Scan allowed evidence in `run_dir` for `forbidden_fallbacks` without checking `locator`."""
    rp = Path(run_dir)
    if proof_specs is None:
        return _act(True)
    if isinstance(proof_specs, (str, Mapping)):
        items: Iterable[Any] = [proof_specs]
    else:
        items = proof_specs
    fallbacks: list[str] = []
    for item in items:
        if isinstance(item, str):
            if fb := item.strip():
                fallbacks.append(fb)
        elif isinstance(item, Mapping):
            raw_fbs = item.get("forbidden_fallbacks")
            if isinstance(raw_fbs, list):
                fallbacks.extend(
                    fb for raw_fb in raw_fbs if isinstance(raw_fb, str) and (fb := raw_fb.strip())
                )
    if not fallbacks or not rp.is_dir():
        return _act(True)
    tfiles, jfiles = _collect_allowed_evidence(rp)
    rjsons = [d for jf in jfiles for d, e in [_load_obj(jf)] if e is None and d is not None]
    tblobs = [_read_text(tf) for tf in tfiles]
    matched = _scan_forbidden_fallbacks(fallbacks, rjsons, tblobs)
    if matched:
        return _act(
            False,
            None,
            matched,
            f"Forbidden fallback(s) triggered in formal run: {', '.join(matched)}",
        )
    return _act(True)


def verify_activation_proof(
    run_dir: Path | dict[str, Any],
    proof_spec: dict[str, Any] | None = None,
    *,
    allow_bundle_relocation: bool = False,
) -> C.ActivationProofResult:
    """Verify `{proof_type, locator, expected_predicate, forbidden_fallbacks}` against evidence."""
    if isinstance(run_dir, dict) and proof_spec is None:
        art = run_dir
        if isinstance(sp := art.get("activation_proof"), dict):
            if not isinstance(fbs := sp.get("forbidden_fallbacks"), list):
                return _act(False, rsn="forbidden_fallbacks must be a list")
            mfb = [str(f) for f in fbs if (_num(v := art.get(f)) and float(v) > 0) or v is True]
            obs = art.get(str(sp.get("locator", "")))
            if mfb:
                return _act(False, obs, mfb, f"Forbidden fallback(s): {mfb}")
            pred = str(sp.get("expected_predicate", "> 0"))
            ok = _eval_pred(obs, pred)
            return _act(ok, obs, rsn=None if ok else f"Predicate {pred!r} unmet: {obs!r}")
        hits, fbc = art.get("activation_hits"), art.get("fallback_count", 0)
        mfb = ["fallback_count"] if (_num(fbc) and float(fbc) > 0) else []
        ok = not mfb and _num(hits) and float(hits) > 0
        return _act(ok, hits, mfb, None if ok else "Activation unmet or fallback hit")
    rp = Path(run_dir)
    if proof_spec is None:
        wm_t = _load_wave_task(rp)
        wr, err = _load_obj(rp / "worker_result.json")
        wm_ps = wm_t.get("activation_proof") if isinstance(wm_t, dict) else None
        wr_ps = wr.get("activation_proof") if isinstance(wr, dict) else None
        proof_spec = _merge_activation_proof(wm_ps, wr_ps)
        if proof_spec is None and err is not None:
            return _act(False, rsn=f"Missing proof_spec & worker_result.json: {err}")
    if not isinstance(proof_spec, dict):
        return _act(False, rsn="activation_proof must be a JSON object")
    ptype, loc = proof_spec.get("proof_type"), proof_spec.get("locator")
    pred, fbs = proof_spec.get("expected_predicate"), proof_spec.get("forbidden_fallbacks")
    chk = (
        (ptype not in _PROOF_TYPES, f"Invalid proof_type {ptype!r}"),
        (not isinstance(loc, str) or not loc.strip(), "locator must be non-empty string"),
        (not isinstance(pred, str) or not pred.strip(), "expected_predicate must be non-empty str"),
        (not isinstance(fbs, list) or not all(isinstance(x, str) for x in fbs), "bad fallbacks"),
        (not rp.is_dir(), f"run_dir missing: {rp}"),
    )
    if err_m := next((msg for bad, msg in chk if bad), None):
        return _act(False, rsn=err_m)
    tfiles, jfiles = _collect_allowed_evidence(rp)
    rjsons = [d for jf in jfiles for d, e in [_load_obj(jf)] if e is None and d is not None]
    tblobs = [_read_text(tf) for tf in tfiles]
    mfb = _scan_forbidden_fallbacks(fbs, rjsons, tblobs)
    if not is_machine_predicate(pred):
        return _verify_legacy_prose_proof(rp, loc, pred, tblobs, rjsons, mfb)
    tfile, matched_files, key = None, [], loc.strip()
    if "::" in loc:
        tf_s, key = (x.strip() for x in loc.split("::", 1))
        if "*" in tf_s or "?" in tf_s:
            matched_files = [
                p for p in sorted(rp.glob(tf_s)) if p.is_file() and _is_allowed_ev(p, rp)
            ]
        else:
            cand_f = rp / tf_s
            if (cand_f.is_file() and _is_allowed_ev(cand_f, rp)) or not allow_bundle_relocation:
                tfile = cand_f
    obs: Any = None
    if ptype == "log_marker":
        if matched_files:
            blobs = [_read_text(p) for p in matched_files]
        elif tfile is not None:
            blobs = [_read_text(tfile)] if (tfile.is_file() and _is_allowed_ev(tfile, rp)) else []
        else:
            blobs = tblobs
        pat = re.compile(key[6:]) if key.startswith("regex:") else None
        obs = sum(len(pat.findall(b)) if pat else b.count(key) for b in blobs)
    elif ptype == "profiler_symbol":
        if tfile is None:
            obs = next((v for jf in jfiles if (v := _find_sym_json(jf, key)) is not None), None)
            obs = sum(b.count(key) for b in tblobs) if obs is None else obs
        elif not tfile.is_file() or not _is_allowed_ev(tfile, rp):
            obs = 0
        else:
            sv = _find_sym_json(tfile, key) if tfile.suffix.lower() == ".json" else None
            obs = sv if sv is not None else _read_text(tfile).count(key)
    elif tfile is not None:
        if _is_allowed_ev(tfile, rp):
            if tfile.suffix.lower() == ".json":
                d, err = _load_obj(tfile)
                ok, val = _dot(d, key) if err is None and d is not None else (False, None)
                obs = val if ok else None
            elif tfile.is_file() and (vs := _counter_vals(_read_text(tfile), key)):
                obs = max(vs)
    else:
        for d in rjsons:
            ok, val = _dot(d, key)
            if ok:
                obs = val
                break
            if rv := [x for x in _find_rec(d, key) if _num(x) or isinstance(x, (str, bool))]:
                obs = rv[0]
                break
        if obs is None and (nums := [v for b in tblobs for v in _counter_vals(b, key)]):
            best = max(nums)
            obs = int(best) if best.is_integer() else best
    if mfb:
        return _act(False, obs, mfb, f"Forbidden fallback(s): {', '.join(mfb)}")
    if obs is None:
        return _act(False, rsn=f"Locator {loc!r} ({ptype}) not observed in {rp}")
    if not _eval_pred(obs, pred):
        return _act(False, obs, rsn=f"Predicate {pred!r} unmet for {loc!r}: {obs!r}")
    return _act(True, obs)


def _qid(rec: dict[str, Any]) -> str | None:
    for k in ("question_id", "qid", "id"):
        if rec.get(k) is not None and (s := str(rec[k]).strip()):
            return s
    return None


def _extract_last_boxed(text: str) -> str | None:
    """Scan balanced braces to extract the content of the last `\\boxed{...}` expression."""
    last: str | None = None
    for match in re.finditer(r"\\boxed\s*\{", text):
        start = match.end()
        depth, idx = 1, start
        while idx < len(text) and depth > 0:
            ch = text[idx]
            if ch == "\\" and idx + 1 < len(text) and text[idx + 1] in "{}":
                idx += 2
                continue
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
            idx += 1
        if depth == 0:
            last = text[start : idx - 1]
    return last


def _clean_extracted_answer(raw: str) -> str:
    text = raw.strip()
    while (trimmed := text.strip(" \t\r\n*\"'`“”‘’").rstrip(".。").strip()) != text:
        text = trimmed
    return text


def _extract_final_answer_from_response(response_text: str) -> str:
    """Extract final answer: strip `<think>`, prefer last balanced `\\boxed{}`, else tail line."""
    cleaned = re.sub(r"<think>.*?</think>", "\n", response_text, flags=_IC | re.DOTALL)
    cleaned = re.sub(r"<think>.*$", "", cleaned, flags=_IC | re.DOTALL).strip()
    if not cleaned:
        return ""
    if (boxed := _extract_last_boxed(cleaned)) is not None:
        return _clean_extracted_answer(boxed)
    lines = [ln.strip() for ln in cleaned.splitlines() if ln.strip()]
    if not lines:
        return ""
    substantive = [ln for ln in lines if re.search(r"[\w\u4e00-\u9fff]", ln)]
    last_line = substantive[-1] if substantive else lines[-1]
    best_end = -1
    for pat in _ANS_PREFIX_PATS:
        for match in pat.finditer(last_line):
            if match.end() > best_end and last_line[match.end() :].strip():
                best_end = match.end()
    candidate = last_line[best_end:] if best_end >= 0 else last_line
    return _clean_extracted_answer(candidate)


def structured_answer(record: Mapping[str, Any]) -> str | None:
    for key in ("predicted_answer", "answer", "prediction"):
        if record.get(key) is not None and (answer := str(record[key]).strip()):
            return answer
    return None


def evaluate_gold_correct(record: dict[str, Any], gold_answer: Any) -> bool:
    """Evaluate a record's predicted answer or final response line against `gold_answer`."""

    def _norm(val: Any) -> str:
        return re.sub(r"\s+", " ", str(val).strip()).rstrip(".。").strip().lower()

    if gold_answer is None or not (gn := _norm(gold_answer)):
        return False
    if (answer := structured_answer(record)) is not None:
        return _norm(answer) == gn
    if not isinstance(resp := record.get("response_text"), str):
        return False
    extracted = _norm(_extract_final_answer_from_response(resp))
    return extracted != "" and extracted == gn


def _resolve_ok(
    rec: dict[str, Any], qid: str, gold: dict[str, Any], v: list[str], role: str
) -> bool:
    claimed = rec["correct"] if isinstance(rec.get("correct"), bool) else None
    if "correct" in rec and claimed is None:
        v.append(f"{role} {qid} non-bool 'correct': {rec['correct']!r}")
    if qid in gold and gold[qid] is not None:
        recomp = evaluate_gold_correct(rec, gold[qid])
        if claimed is not None and claimed != recomp:
            v.append(f"{role} {qid} 'correct' vs gold mismatch: {claimed} != {recomp}")
        return recomp
    if claimed is not None:
        return claimed
    if "correct" not in rec:
        v.append(f"missing gold label & bool 'correct' for {role} {qid}")
    return False


def _kendall_tau_b(xs: list[float], ys: list[float]) -> float:
    if (n := len(xs)) < 2:
        return 1.0
    c = d = tx = ty = 0
    for i in range(n - 1):
        for j in range(i + 1, n):
            dx, dy = xs[i] - xs[j], ys[i] - ys[j]
            if dx == 0.0 and dy == 0.0:
                continue
            tx, ty = tx + int(dx == 0.0), ty + int(dy == 0.0)
            if dx != 0.0 and dy != 0.0:
                c, d = c + int((dx > 0.0) == (dy > 0.0)), d + int((dx > 0.0) != (dy > 0.0))
    if (den := math.sqrt((c + d + tx) * (c + d + ty))) == 0.0:
        eq = all(math.isclose(a, b, rel_tol=1e-6, abs_tol=1e-6) for a, b in zip(xs, ys))
        return 1.0 if eq else 0.0
    return (c - d) / den


def question_gold(question: Mapping[str, Any]) -> Any:
    keys = ("expected_answer", "gold_label", "gold_answer", "answer")
    return next(
        (question[k] for k in keys if question.get(k) is not None and str(question[k]).strip()),
        None,
    )


def resolve_locked_question_set(
    lock: Mapping[str, Any], *, is_full: bool
) -> tuple[list[str], dict[str, Any]]:
    """Use the same ordered IDs and gold labels for dispatch and scoring."""
    gold: dict[str, Any] = {}
    for key in toks("gold_labels gold_answers expected_answers answers"):
        for k, val in as_dict(lock.get(key)).items():
            if val is not None and str(val).strip():
                gold.setdefault(str(k), val)
    questions = lock.get("questions")
    ids = []
    for q in questions if isinstance(questions, list) else ():
        if isinstance(q, dict):
            if qid := _qid(q):
                ids.append(qid)
                if (answer := question_gold(q)) is not None:
                    gold.setdefault(qid, answer)
        elif isinstance(q, (str, int)) and not isinstance(q, bool):
            ids.append(q)
    keys = (
        "full_question_ids full_subset_ids"
        if is_full
        else "min_question_ids min_subset_ids smoke_subset_ids"
    )
    for key in toks(f"{keys} question_ids"):
        if isinstance(seq := lock.get(key), list) and seq:
            ids = seq
            break
    return list(dict.fromkeys(_clean_ids(ids))) or list(gold), gold


def index_question_rows(
    rows: Iterable[dict[str, Any]],
    role: str,
    errors: list[str],
    *,
    expected: set[str] | None = None,
) -> dict[str, dict[str, Any]]:
    indexed = {}
    seen = set()
    for rec in rows:
        if not isinstance(rec, dict) or not (qid := _qid(rec)):
            errors.append(f"{role} record missing question_id")
            continue
        if expected is not None and qid not in expected:
            continue
        if qid in seen:
            # Never publish a usable first (or last) answer for an ambiguous question.
            indexed.pop(qid, None)
            errors.append(f"duplicate {role} question_id: {qid}")
        elif rec.get("error"):
            errors.append(f"{role} {qid} error: {rec['error']}")
        else:
            indexed[qid] = rec
        seen.add(qid)
    return indexed


def _locked_answers(
    path: Path, expected: set[str], role: str, errors: list[str]
) -> dict[str, dict[str, Any]]:
    rows, issues = _load_jsonl(path)
    errors.extend(issues)
    answers = index_question_rows(rows, role, errors, expected=expected)
    if missing := sorted(expected - answers.keys()):
        errors.append(f"{role} missing {len(missing)} locked question(s): {missing[:5]}")
    return answers


def measure_y0_accuracy(frozen_base: Path, subset_lock: dict[str, Any]) -> tuple[int, int]:
    """Score the stock engine against gold, not itself or a candidate threshold."""
    ids, gold = resolve_locked_question_set(subset_lock, is_full=True)
    errors: list[str] = []
    answers = _locked_answers(frozen_base, set(ids), "Y0", errors)
    if not ids or not set(ids) <= gold.keys():
        errors.append("Y0 accuracy requires a locked gold label for each question")
    hits = sum(_resolve_ok(r, q, gold, errors, "Y0") for q, r in answers.items())
    if errors:
        raise C.GateError(_G14, "; ".join(errors))
    return hits, len(answers)


def natural_tau_mean(rows: Iterable[Mapping[str, Any]]) -> float | None:
    """Average per question, never over a hand-picked subset of a mixed run."""
    means = []
    for row in rows:
        if row.get("ignore_eos") is not False or row.get("finish_reason") != "stop":
            return None
        values = row.get("accepted_tokens_per_step")
        if values is None:
            values = _fnum((row,), "natural_tau tau avg_accept_len mean_accepted_tokens")
        steps = values if isinstance(values, list) else [values]
        if not steps or not all(_num(x) and x >= 0 for x in steps):
            return None
        means.append(sum(steps) / len(steps))
    return sum(means) / len(means) if means else None


def repetition_stats(
    record: Mapping[str, Any], threshold: float, min_bytes: int
) -> tuple[float, bool]:
    """When the response is available, derived flags cannot override the frozen rule."""
    text = record.get("response_text")
    if isinstance(text, str):
        ratio = compute_zlib_ratio(text)
        return ratio, len(text.encode("utf-8")) >= min_bytes and ratio < threshold
    if _num(ratio := record.get("zlib_ratio")):
        return ratio, ratio < threshold
    return 1.0, record.get("is_repetition") is True


def verify_paired_accuracy(
    cand_jsonl: Path,
    frozen_base_jsonl: Path | None,
    subset_lock: dict[str, Any],
    accuracy_policy: dict[str, Any],
    *,
    is_full: bool,
    requires_natural_tau: bool = False,
    pixelwise_exact: bool = False,
) -> C.AccuracyGateResult:
    """Verify paired accuracy against `frozen_base.jsonl` or Gold Labels when `NOT_RUNNABLE`."""
    emode = "gold_labels_not_runnable" if frozen_base_jsonl is None else "paired_vs_frozen_base"
    lock, pol = subset_lock or {}, accuracy_policy or {}
    paired, gold = resolve_locked_question_set(lock, is_full=is_full)
    expected = set(paired)
    if not expected or (frozen_base_jsonl is None and not expected <= gold.keys()):
        return _acc(emode, ["Missing locked question IDs or gold labels"])
    v: list[str] = []
    cmap = _locked_answers(cand_jsonl, expected, "candidate", v)
    if v:
        return _acc(emode, v)
    l_thr = int(lock.get("long_context_threshold", 0) or 0)

    def _is_l(r: dict[str, Any]) -> bool:
        ct = r.get("context_tokens")
        return r.get("is_long_context") is True or (l_thr > 0 and _num(ct) and float(ct) >= l_thr)

    long_ids = {q for q, r in cmap.items() if _is_l(r)}
    qs = lock.get("questions") if isinstance(lock.get("questions"), list) else []
    for q in qs:
        if isinstance(q, dict) and (qid := _qid(q)) and _is_l(q):
            long_ids.add(qid)
    for lk in ("long_context_question_ids", "long_context_ids"):
        if isinstance(rl := lock.get(lk), list):
            long_ids.update(str(x) for x in rl)
    min_dec = int(_fnum((pol, lock), "min_decode_tokens", 2.0) or 2)
    z_thr = float(_fnum((pol, lock), "zlib_ratio_threshold", DEFAULT_ZLIB_RATIO_THRESHOLD) or 0.25)
    z_min_b = int(_fnum((pol, lock), "zlib_min_bytes", float(DEFAULT_ZLIB_MIN_BYTES)) or 128)
    z_max_tot = float(_fnum((pol, lock), "zlib_max_total_ratio max_zlib_total_ratio", 0.01) or 0.01)

    def _rep(r: dict[str, Any]) -> bool:
        return repetition_stats(r, z_thr, z_min_b)[1]

    short: list[str] = []
    for q, r in cmap.items():
        dt = _fnum((r,), "decode_tokens output_tokens completion_tokens")
        ids, txt = r.get("raw_token_ids"), r.get("response_text")
        wcnt = len(txt.split()) if isinstance(txt, str) and txt.strip() else 0
        nd = round(dt) if dt is not None else (len(ids) if isinstance(ids, list) else wcnt)
        if nd < min_dec:
            short.append(q)
    if short:
        v.append(f"min_decode_tokens ({min_dec}) violated on {len(short)}: {short[:5]}")
    crep, ntot = {q: _rep(r) for q, r in cmap.items()}, len(cmap)
    z_tot = sum(crep.values()) / ntot
    if z_tot >= z_max_tot:
        v.append(f"total zlib repetition ratio {z_tot:.4f} >= {z_max_tot:.4f}")
    nat_tau = natural_tau_mean(cmap.values())
    if requires_natural_tau:
        if nat_tau is None:
            v.append(
                "natural_tau requires ignore_eos=False, finish_reason=stop and acceptance data on each locked question"
            )
        elif _num(mt := pol.get("min_natural_tau")) and nat_tau < float(mt):
            v.append(f"natural_tau {nat_tau:.4f} < {float(mt):.4f}")
        elif nat_tau <= 0.0:
            v.append(f"natural_tau must be > 0, got {nat_tau:.4f}")
    ckw = {"zlib_total_ratio": z_tot, "min_decode_ok": not short, "natural_tau": nat_tau}
    if frozen_base_jsonl is None:
        hits = sum(_resolve_ok(r, q, gold, v, "candidate") for q, r in cmap.items())
        c_acc = hits / ntot
        min_g = _fnum((pol, lock), "min_gold_accuracy min_objective_score min_absolute_accuracy")
        if min_g is not None and c_acc < min_g - 1e-12:
            v.append(f"gold accuracy {c_acc:.4f} < {min_g:.4f}")
        return _acc(emode, v, base_acc=None, cand_acc=c_acc, **ckw)
    bmap = _locked_answers(frozen_base_jsonl, expected, "baseline", v)
    if len(bmap) != len(paired):
        return _acc(emode, v, **ckw)
    if pixelwise_exact:
        v.extend(_verify_pixelwise_exact_match(cmap, bmap))
    long_ids.update(q for q, rec in bmap.items() if _is_l(rec))
    bok = {q: _resolve_ok(bmap[q], q, gold, v, "baseline") for q in paired}
    cok = {q: _resolve_ok(cmap[q], q, gold, v, "candidate") for q in paired}
    b_acc, c_acc = sum(bok.values()) / len(paired), sum(cok.values()) / len(paired)
    min_rel = float(_fnum((pol,), "min_relative_score_ratio min_main_rel_ratio", 0.98) or 0.98)
    if b_acc > 0.0 and c_acc < b_acc * min_rel - 1e-12:
        v.append(f"main accuracy {c_acc:.4f} < base*ratio {b_acc * min_rel:.4f}")
    plong = [q for q in paired if q in long_ids]
    l_loss = sum(int(bok[q]) - int(cok[q]) for q in plong)
    if plong:
        la_k = "long_context_max_net_loss_abs long_ctx_max_net_loss_abs"
        lr_k = "long_context_max_net_loss_ratio long_ctx_max_net_loss_ratio"
        la, lr = float(_fnum((pol,), la_k, 2.0) or 2.0), float(_fnum((pol,), lr_k, 0.03) or 0.03)
        if l_loss > (l_max := max(la, len(plong) * lr)) + 1e-12:
            v.append(f"long-context net loss {l_loss} > {l_max:.2f} (n={len(plong)})")
    brep = {q: _rep(bmap[q]) for q in paired}
    z_new = sum(1 for q in paired if crep.get(q) and not brep.get(q))
    za, zr = float(pol.get("zlib_max_new_abs", 3)), float(pol.get("zlib_max_new_ratio", 0.003))
    if z_new > (z_max := max(za, len(paired) * zr)) + 1e-12:
        v.append(f"new zlib repetitions {z_new} > {z_max:.2f}")
    if _num(min_kt := pol.get("min_kendall_tau")):
        pairs = []
        for q in paired:
            bs, cs = _fnum((bmap[q],), "score logprob"), _fnum((cmap[q],), "score logprob")
            if bs is not None and cs is not None:
                pairs.append((bs, cs))
        if len(pairs) >= 2:
            tau = _kendall_tau_b([p[0] for p in pairs], [p[1] for p in pairs])
            if tau < float(min_kt) - 1e-12:
                v.append(f"kendall_tau {tau:.4f} < {float(min_kt):.4f} (n={len(pairs)})")
    kw = dict(base_acc=b_acc, cand_acc=c_acc, long_ctx_net_loss=l_loss, zlib_new_rep=z_new, **ckw)
    return _acc(emode, v, **kw)


def check_pre_score_cache_zero(receipt: dict[str, Any] | None) -> list[str]:
    """Validate `pre_score_cache_zero.json` receipt for zero-cache formal runs."""
    if not isinstance(receipt, dict) or not receipt:
        return ["missing or empty pre_score_cache_zero.json receipt"]
    bk = toks("ok flush_ok zero_verified all_instances_idle cache_metric_observed")
    v = [f"pre_score_cache_zero.{k}=False" for k in bk if receipt.get(k) is False]
    top_zero = False
    for pk in ("pre_score_max_cached_tokens", "cached_tokens"):
        if pk not in receipt:
            continue
        val = receipt[pk]
        if not _num(val) or float(val) != 0.0:
            v.append(f"pre_score_cache_zero.{pk} invalid/non-zero: {val!r}")
        else:
            top_zero = True
    if not top_zero:
        v.append("pre_score_cache_zero missing numeric 0 cached_tokens")
    for k in ("residual_cached_tokens", "residual_entries"):
        if _num(receipt.get(k)) and float(receipt[k]) != 0.0:
            v.append(f"pre_score_cache_zero.{k} non-zero ({receipt[k]})")
    ik = toks("cached_tokens_sum cached_tokens_max_series num_running_reqs num_queue_reqs")
    t_sufs = ("used_tokens", "evictable_tokens", "cached_tokens")
    insts = receipt["instances"] if isinstance(receipt.get("instances"), list) else ()
    for i, inst in enumerate(insts):
        if not isinstance(inst, dict):
            v.append(f"pre_score_cache_zero instance[{i}] not object")
            continue
        url = inst.get("url", f"instance[{i}]")
        for k in ("ok", "flush_ok", "is_idle", "cache_metric_observed"):
            if inst.get(k) is False:
                v.append(f"cache_zero {url} {k}=False")
        if not _num(ic := inst.get("cached_tokens")) or float(ic) != 0.0:
            v.append(f"cache_zero {url} invalid/non-zero cached_tokens: {ic!r}")
        for k in ik:
            if _num(inst.get(k)) and float(inst[k]) > 0.0:
                v.append(f"cache_zero {url} {k}={inst[k]} > 0")
        for mn, st in as_dict(inst.get("pool_breakdown")).items():
            if mn.lower().endswith(t_sufs) and isinstance(st, dict):
                for sk in ("sum", "max"):
                    if _num(st.get(sk)) and float(st[sk]) > 0.0:
                        v.append(f"cache_zero {url} {mn}.{sk}={st[sk]} > 0")
    return v


def native_warmup_phase(spec: Mapping[str, Any]) -> str | None:
    window = as_dict(as_dict(spec.get("benchmark")).get("formal_window_spec"))
    return window.get("native_warmup_phase")


def requires_zero_cache(spec: Mapping[str, Any]) -> bool:
    bench = as_dict(spec.get("benchmark"))
    for source in (
        bench,
        as_dict(bench.get("formal_window_spec")),
        as_dict(bench.get("formal_window")),
    ):
        if isinstance(value := source.get("zero_cache_required"), bool):
            return value
    return bench.get("zero_cache_start") is not False


def check_client_start(
    spec: Mapping[str, Any], receipt: dict[str, Any] | None, invocation: dict[str, Any] | None
) -> list[str]:
    """Same pre-client boundary at launch and on replay, before any native warmup."""
    zero = requires_zero_cache(spec)
    disabled = native_warmup_phase(spec) is None
    if not zero and disabled:
        return []
    errors = check_pre_score_cache_zero(receipt) if zero else []
    inv = as_dict(invocation)
    env = as_dict(inv.get("env"))
    key = C.ENV_DISABLE_CLIENT_WARMUP
    if not disabled:
        if key not in env:
            errors.append(f"missing run_invocation.env.{key} for native warmup")
        if zero:
            observed = _parse_iso_ts(as_dict(receipt).get("observed_at"))
            invoked = _parse_iso_ts(inv.get("invoked_at"))
            if observed is None or invoked is None or observed > invoked:
                errors.append("pre_score_cache_zero.observed_at must precede client invocation")
    if any(key in source and source[key] != str(int(disabled)) for source in (env, inv)):
        errors.append(f"{key} disagrees with contract")
    if inv.get("disable_client_warmup", disabled) is not disabled:
        errors.append("run_invocation.disable_client_warmup disagrees with contract")
    return errors


_POOL_EXTRA_KEYS = ("p_gpus", "prefill_gpus", "d_gpus", "decode_gpus", "replica_count", "replicas")


def _deployment_maps(items: Sequence[Any]) -> list[Mapping[str, Any]]:
    """Read hosts, exact counts and topology from the same deployment descriptions."""
    points = (
        "locked_operating_point",
        "operating_point",
        "selected_operating_point",
        "recommended_operating_point",
        "performance_summary",
    )
    rows = [item for item in items if isinstance(item, Mapping)]
    rows.extend(
        sub for row in tuple(rows) for k in points if isinstance(sub := row.get(k), Mapping)
    )
    pools = []
    for row in rows:
        candidates, _ = _extract_all_pool_candidates(row, extra_keys=_POOL_EXTRA_KEYS)
        pools.extend(pool for _, pool, _ in candidates)
        if isinstance(locked := row.get("locked_pool_config"), Mapping):
            pools.append(_norm_pool_map(locked))
    if env_pool := _resolve_locked_pool(*rows):
        pools.append(_norm_pool_map(env_pool))
    return rows + pools


def _pool_gpu_bounds(norm: Mapping[str, Any]) -> tuple[int | None, int | None]:
    pg = _pos_int(norm.get("p_gpus") or norm.get("prefill_gpus"))
    dg = _pos_int(norm.get("d_gpus") or norm.get("decode_gpus"))
    if pg is not None or dg is not None:
        full_pd = (pg + dg) if (pg is not None and dg is not None) else None
        min_pd = (pg or 0) + (dg or 0)
        return full_pd, (min_pd if min_pd > 0 else None)
    role_total = 0
    role_found = False
    for k, val in norm.items():
        if isinstance(k, str) and k.endswith("_instances") and (inst := _pos_int(val)) is not None:
            pfx = k[: -len("_instances")]
            if not pfx:
                continue
            per_inst = _pos_int(norm.get(f"{pfx}_gpus_per_instance"))
            if per_inst is None:
                r_tp = _pos_int(norm.get(f"{pfx}_tp"))
                r_ep = _pos_int(norm.get(f"{pfx}_ep"))
                r_dp = _pos_int(norm.get(f"{pfx}_dp"))
                if r_tp is None and r_ep is None and r_dp is None:
                    continue
                r_pp = _pos_int(norm.get(f"{pfx}_pp")) or 1
                per_inst = max(r_tp or 1, r_ep or 1, r_dp or 1) * r_pp
            role_total += inst * per_inst
            role_found = True
    if role_found and role_total > 0:
        return role_total, role_total
    tp, ep = _pos_int(norm.get("tp")), _pos_int(norm.get("ep"))
    if tp is None and ep is None:
        return None, None
    pp = _pos_int(norm.get("pp")) or 1
    rep = _pos_int(norm.get("replicas") or norm.get("replica_count")) or 1
    return None, max(tp or 1, ep or 1) * pp * rep


def deployment_nodes(*sources: Any) -> list[str]:
    for s in sources:
        if not isinstance(s, Mapping):
            continue
        for k in ("used_nodes", "nodes"):
            rn = s.get(k)
            if isinstance(rn, list) and (
                ns := [str(x).strip() for x in rn if isinstance(x, str) and str(x).strip()]
            ):
                return list(dict.fromkeys(ns))
    for s in sources:
        if isinstance(s, Mapping) and isinstance(sn := s.get("node"), str) and sn.strip():
            return [sn.strip()]
    return []


def runtime_deployment(run_dir: Path, violations: list[str]) -> tuple[dict[str, Any], Any]:
    """Read the deployment once for both topology and device accounting."""
    effective, endpoints = None, None
    path = run_dir / "effective_config.json"
    if path.is_file():
        effective, err = _load_obj(path)
        if err:
            violations.append(f"invalid effective_config.json: {err}")
    # Plain URL lists carry no device evidence; structured endpoints may have it.
    with contextlib.suppress(OSError, ValueError):
        endpoints = json.loads((run_dir / "health_endpoints.json").read_text(encoding="utf-8"))
    return effective or {}, endpoints


def _instances(source: Any) -> list[Mapping[str, Any]]:
    if isinstance(source, Mapping):
        source = source.get("instances") or source.get("endpoints") or source.get("urls")
    return (
        [item for item in source if isinstance(item, Mapping)] if isinstance(source, list) else []
    )


def resolve_deployment(
    spec: Mapping[str, Any],
    *sources: Any,
    allowed_nodes: Sequence[str] | None = None,
    max_gpus: int | None = None,
    runtime_sources: Sequence[Any] = (),
    fallback_sources: Sequence[Any] = (),
    violations: list[str] | None = None,
) -> tuple[int, list[str]]:
    """Resolve `(used_gpus, deployed_nodes)` once: check primary/runtime claims first, then defaults."""
    dpn = C.devices_per_node(spec) or 1
    contract = C.contract_nodes(spec)
    contract_set = set(contract)
    allowed_list = (
        list(
            dict.fromkeys(
                str(n).strip() for n in allowed_nodes if isinstance(n, str) and str(n).strip()
            )
        )
        if allowed_nodes is not None
        else contract
    )
    allowed = set(allowed_list)
    if contract_set and (not allowed or not allowed <= contract_set) and violations is not None:
        violations.append(f"invalid leased nodes for contract: {sorted(allowed)}")
    limits = (C.device_capacity(spec), len(allowed) * dpn, max_gpus or 0)
    ceiling = min((n for n in limits if n > 0), default=0)

    decl_maps, rt_maps = _deployment_maps(sources), _deployment_maps(runtime_sources)
    instance_maps = []
    inst_node_lists: list[list[str]] = []
    min_req = 0
    for source in runtime_sources:
        group = _instances(source)
        group_min = 0
        group_nodes: list[str] = []
        all_inst_named = bool(group)
        for instance in group:
            rows = _deployment_maps([instance])
            instance_maps.extend(rows)
            if len(group) == 1:
                rt_maps.extend(rows)
            inst_ns = [n for r in rows for n in deployment_nodes(r)]
            if inst_ns:
                group_nodes.extend(inst_ns)
            else:
                all_inst_named = False
            bounds = [_pool_gpu_bounds(row)[1] or 0 for row in rows]
            count = _fpos(rows, "used_gpus deployed_gpus physical_device_count")
            group_min += max([count or 0, *bounds])
        if len(group) > 1 and all_inst_named and group_nodes:
            inst_node_lists.append(list(dict.fromkeys(group_nodes)))
        min_req = max(min_req, group_min)

    node_lists = [
        ns for m in (*rt_maps, *decl_maps) if (ns := deployment_nodes(m))
    ] + inst_node_lists
    if len({frozenset(ns) for ns in node_lists}) > 1 and violations is not None:
        violations.append(f"conflicting deployed nodes: {node_lists}")
    explicit_nodes = node_lists[0] if node_lists else []
    if allowed and violations is not None:
        maps = rt_maps + decl_maps + instance_maps
        if outside := {n for m in maps for n in deployment_nodes(m)} - allowed:
            violations.append(f"used nodes outside allowed ceiling: {sorted(outside)}")

    # Explicit counts and complete P+D splits are exact totals, not a priority list.
    totals: dict[int, str] = {}
    for label, maps, count_key in (
        ("runtime", rt_maps, "physical_device_count"),
        ("declared", decl_maps, "physical_device_count_bench"),
    ):
        for m in maps:
            total, lower = _pool_gpu_bounds(m)
            min_req = max(min_req, lower or 0)
            if total is not None:
                totals.setdefault(total, f"{label}_p_plus_d")
            for key in ("used_gpus", "deployed_gpus", count_key):
                if (count := _pos_int(m.get(key))) is not None:
                    totals.setdefault(count, f"{label}.{key}")
    if len(totals) > 1 and violations is not None:
        desc = ", ".join(f"{label}={count}" for count, label in totals.items())
        violations.append(f"conflicting exact GPU totals: {desc}")

    # Consult merge-level fallback defaults only when this run left nodes or exact GPUs unspecified.
    fb_maps = _deployment_maps(fallback_sources) if fallback_sources else []
    fb_nodes = deployment_nodes(*fb_maps)
    use_fb_nodes = (
        not explicit_nodes and bool(fb_nodes) and (not allowed or set(fb_nodes) <= allowed)
    )
    used_nodes = explicit_nodes or (fb_nodes if use_fb_nodes else [])

    # A smaller deployment is valid. Only infer full occupancy when no exact total exists.
    count = len(used_nodes) or _fpos(decl_maps, "used_node_count node_count_requested")
    node_cap = count * dpn if count else ceiling
    cap = min(node_cap, ceiling) if ceiling else node_cap

    if (
        not totals
        and fb_maps
        and (not fb_nodes or set(fb_nodes) <= set(used_nodes or allowed_list))
    ):
        for m in fb_maps:
            total, lower = _pool_gpu_bounds(m)
            if total is not None and (not cap or total <= cap):
                min_req = max(min_req, lower or 0)
                totals.setdefault(total, "fallback_p_plus_d")
            for key in ("used_gpus", "deployed_gpus", "physical_device_count_bench"):
                if (fc := _pos_int(m.get(key))) is not None and (not cap or fc <= cap):
                    totals.setdefault(fc, f"fallback.{key}")

    eff = next(iter(totals), node_cap)
    if (low_v := min(totals, default=eff)) < min_req and violations is not None:
        violations.append(f"used GPUs ({low_v}) < deployed topology GPUs ({min_req})")
    if cap > 0 and (high_v := max(totals, default=eff)) > cap and violations is not None:
        violations.append(f"used GPUs ({high_v}) exceeds allowed capacity ({cap})")

    det_nodes = used_nodes or (
        allowed_list
        if allowed_nodes is not None
        and allowed_list
        and (fb_nodes or eff > (len(allowed_list) - 1) * dpn)
        else []
    )
    return eff, det_nodes


def resolve_used_device_count(
    spec: Mapping[str, Any],
    *sources: Any,
    allowed_nodes: Sequence[str] | None = None,
    max_gpus: int | None = None,
    runtime_sources: Sequence[Any] = (),
    violations: list[str] | None = None,
) -> int:
    """Single-source denominator enforcing `min_topology_gpus <= used_gpus <= allowed_cap_gpus`."""
    return resolve_deployment(
        spec,
        *sources,
        allowed_nodes=allowed_nodes,
        max_gpus=max_gpus,
        runtime_sources=runtime_sources,
        violations=violations,
    )[0]


def _chk_mismatch_conc(comp: dict[str, Any] | None) -> list[str]:
    if not isinstance(comp, dict) or not comp:
        return []
    v: list[str] = []
    oc, cc = comp.get("baseline_optimal_concurrency"), comp.get("baseline_compared_concurrency")
    if isinstance(oc, int) and isinstance(cc, int) and oc != cc:
        v.append(f"mismatched concurrency comparison: compared C={cc} != optimal C={oc}")
    oy = comp.get("baseline_optimal_tok_s_per_unit")
    cy = comp.get("baseline_compared_tok_s_per_unit")
    if _num(oy) and _num(cy) and float(cy) < float(oy):
        v.append(f"mismatched baseline throughput: {float(cy):.4f} < {float(oy):.4f}")
    return v


_POOL_KEY_ALIAS = {
    "tp": "tp",
    "tp_size": "tp",
    "tensor_parallel": "tp",
    "tensor_parallel_size": "tp",
    "dp": "dp",
    "dp_size": "dp",
    "data_parallel": "dp",
    "data_parallel_size": "dp",
    "pp": "pp",
    "pp_size": "pp",
    "pipeline_parallel": "pp",
    "pipeline_parallel_size": "pp",
    "ep": "ep",
    "ep_size": "ep",
    "expert_parallel": "ep",
    "expert_parallel_size": "ep",
}


def _norm_pool_val(val: Any, *, conflicts: list[str] | None = None, prefix: str = "") -> Any:
    if isinstance(val, int):
        return val
    if isinstance(val, float) and val.is_integer():
        return int(val)
    if isinstance(val, str):
        s = val.strip()
        if re.fullmatch(r"[-+]?\d+", s):
            return int(s)
        return s.lower()
    if isinstance(val, Mapping):
        return _norm_pool_map(val, conflicts=conflicts, prefix=prefix)
    return val


def _norm_pool_map(
    raw: Mapping[str, Any],
    *,
    conflicts: list[str] | None = None,
    prefix: str = "",
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    seen_raw_key: dict[str, str] = {}
    for k, val in raw.items():
        if val is None:
            continue
        raw_k = str(k)
        lk = raw_k.strip().lower().replace("-", "_")
        nk = _POOL_KEY_ALIAS.get(lk, lk)
        sub_pfx = f"{prefix}.{nk}" if prefix else nk
        nv = _norm_pool_val(val, conflicts=conflicts, prefix=sub_pfx)
        if nk in out:
            if not C.json_equal(out[nk], nv) and conflicts is not None:
                prev_k = seen_raw_key[nk]
                conflicts.append(
                    f"conflicting synonym keys for {sub_pfx!r}: "
                    f"{prev_k!r}={out[nk]!r} vs {raw_k!r}={nv!r}"
                )
            continue
        out[nk] = nv
        seen_raw_key[nk] = raw_k
    return out


def _extract_all_pool_candidates(
    data: Mapping[str, Any], extra_keys: Iterable[str] = ()
) -> tuple[list[tuple[str, dict[str, Any], bool]], list[str]]:
    """Inspect all explicit pool sub-dicts and flat synonym keys without early exit."""
    candidates: list[tuple[str, dict[str, Any], bool]] = []
    conflicts: list[str] = []
    op = as_dict(data.get("operating_point"))
    sub_sources: tuple[tuple[str, Any], ...] = (
        ("pool_config", data.get("pool_config")),
        ("effective_pool_config", data.get("effective_pool_config")),
        ("observed_pool_config", data.get("observed_pool_config")),
        ("operating_point.pool_config", op.get("pool_config")),
        ("operating_point.effective_pool_config", op.get("effective_pool_config")),
        ("operating_point.observed_pool_config", op.get("observed_pool_config")),
    )
    for label, sub in sub_sources:
        if isinstance(sub, Mapping) and sub:
            sub_c: list[str] = []
            nm = _norm_pool_map(sub, conflicts=sub_c)
            conflicts.extend(f"{label}: {c}" for c in sub_c)
            if nm:
                candidates.append((label, nm, True))

    allowed = set(_POOL_KEY_ALIAS) | {
        str(k).strip().lower().replace("-", "_") for k in extra_keys if str(k).strip()
    }
    for flat_label, src_map in (("top-level", data), ("operating_point", op)):
        if not src_map:
            continue
        flat_raw = {
            k: val
            for k, val in src_map.items()
            if val is not None and str(k).strip().lower().replace("-", "_") in allowed
        }
        if flat_raw:
            flat_c: list[str] = []
            flat_nm = _norm_pool_map(flat_raw, conflicts=flat_c)
            conflicts.extend(f"{flat_label}: {c}" for c in flat_c)
            if flat_nm:
                candidates.append((flat_label, flat_nm, False))

    seen_keys: dict[str, tuple[str, Any]] = {}
    first_explicit: tuple[str, dict[str, Any]] | None = None
    for label, cmap, explicit in candidates:
        for k, val in cmap.items():
            if k in seen_keys:
                prev_lbl, prev_val = seen_keys[k]
                if not C.json_equal(prev_val, val):
                    conflicts.append(
                        f"conflicting pool_config key {k!r}: "
                        f"{prev_lbl}={prev_val!r} vs {label}={val!r}"
                    )
            else:
                seen_keys[k] = (label, val)
        if explicit:
            if first_explicit is None:
                first_explicit = (label, cmap)
            elif not C.json_equal(first_explicit[1], cmap):
                conflicts.append(
                    f"conflicting explicit pool_config objects: "
                    f"{first_explicit[0]}={first_explicit[1]!r} vs {label}={cmap!r}"
                )
    return candidates, conflicts


def _extract_pool_from_dict(
    data: Mapping[str, Any],
    extra_keys: Iterable[str] = (),
    *,
    conflicts: list[str] | None = None,
) -> tuple[dict[str, Any], bool]:
    """Extract normalized pool_config from a dict while checking all sibling & synonym candidates."""
    candidates, found_conflicts = _extract_all_pool_candidates(data, extra_keys)
    if conflicts is not None:
        conflicts.extend(found_conflicts)
    if candidates:
        return candidates[0][1], candidates[0][2]
    return {}, False


def _pool_mismatch(
    locked_norm: dict[str, Any], obs_norm: dict[str, Any], *, explicit: bool
) -> bool:
    if not locked_norm or not obs_norm:
        return False
    for k, lv in locked_norm.items():
        if k in obs_norm and not C.json_equal(obs_norm[k], lv):
            return True
    return explicit and not C.json_equal(obs_norm, locked_norm)


def _check_pool_dict(
    src: str,
    data: Mapping[str, Any],
    locked_norm: dict[str, Any],
    extra_keys: Iterable[str],
    v: list[str],
    *,
    force_explicit: bool = False,
) -> bool:
    before = len(v)
    candidates, conflicts = _extract_all_pool_candidates(data, extra_keys)
    for c in conflicts:
        v.append(f"effective pool_config conflict in {src}: {c}")
    for lbl, obs, explicit in candidates:
        if locked_norm and _pool_mismatch(locked_norm, obs, explicit=explicit or force_explicit):
            v.append(
                f"effective pool_config mismatch in {src} ({lbl}): "
                f"observed={obs!r} != locked={locked_norm!r}"
            )
    return len(v) > before


def verify_effective_pool_config(
    run_dir: Path,
    locked_operating_point: Mapping[str, Any] | None = None,
    *,
    locked_pool: Mapping[str, Any] | None = None,
    locked_concurrency: int | None = None,
    deployment: tuple[dict[str, Any], Any] | None = None,
) -> list[str]:
    """Verify runtime effective pool_config across run_dir artifacts against locked contract."""
    rp = Path(run_dir)
    lop = as_dict(locked_operating_point)
    raw_lp = (
        locked_pool if isinstance(locked_pool, Mapping) and locked_pool else lop.get("pool_config")
    )
    locked_conflicts: list[str] = []
    locked_norm = (
        _norm_pool_map(raw_lp, conflicts=locked_conflicts)
        if isinstance(raw_lp, Mapping) and raw_lp
        else {}
    )
    lc = (
        locked_concurrency
        if locked_concurrency is not None
        else _fpos((lop,), "candidate_concurrency concurrency concurrency_c_star")
    )
    if not locked_norm and not locked_conflicts and lc is None:
        return []
    extra_keys = tuple(locked_norm.keys())
    v: list[str] = [f"locked pool_config conflict: {c}" for c in locked_conflicts]

    def _chk_obs(src: str, obs: dict[str, Any], explicit: bool) -> None:
        if locked_norm and _pool_mismatch(locked_norm, obs, explicit=explicit):
            v.append(
                f"effective pool_config mismatch in {src}: observed={obs!r} != locked={locked_norm!r}"
            )

    ed, ep_raw = deployment or runtime_deployment(rp, v)
    if ed:
        _check_pool_dict("effective_config.json", ed, locked_norm, extra_keys, v)
        ec = _fpos((ed, as_dict(ed.get("operating_point"))), "concurrency candidate_concurrency")
        if lc is not None and ec is not None and ec != lc:
            v.append(f"effective_config.json concurrency mismatch: {ec} != locked {lc}")

    if not locked_norm:
        return v
    for eo in (as_dict(ep_raw), *_instances(ep_raw)):
        _check_pool_dict("health_endpoints.json", eo, locked_norm, extra_keys, v)

    craw = rp / "client_raw"
    if craw.is_dir():
        aud_files = _audited_client_raw_files(rp)
        meta_ks = (
            "metadata",
            "config",
            "input_config",
            "server_config",
            "engine_config",
            "operating_point",
            "effective_config",
        )
        for jf in sorted(craw.rglob("*.json")):
            if not jf.is_file() or jf.name.lower() in _FORBIDDEN_EV:
                continue
            if aud_files is not None and jf.relative_to(craw).as_posix() not in aud_files:
                continue
            jd, jerr = _load_obj(jf)
            if jerr is not None or jd is None:
                continue
            rel = jf.relative_to(rp).as_posix()
            for pk in ("pool_config", "effective_pool_config", "observed_pool_config"):
                for pc in _find_rec(jd, pk):
                    if isinstance(pc, Mapping) and pc:
                        pc_c: list[str] = []
                        pm = _norm_pool_map(pc, conflicts=pc_c)
                        for c in pc_c:
                            v.append(f"effective pool_config conflict in {rel} ({pk}): {c}")
                        _chk_obs(rel, pm, True)
            for sub in (jd, *(as_dict(jd.get(mk)) for mk in meta_ks)):
                if sub:
                    _check_pool_dict(rel, sub, locked_norm, extra_keys, v)

    elog = rp / "engine_logs"
    if elog.is_dir():
        for lf in sorted(elog.rglob("*")):
            lfn = lf.name.lower()
            if (
                not lf.is_file()
                or lfn in _FORBIDDEN_EV
                or lfn == "exec_receipt.json"
                or lfn.startswith(("exec_receipt.json.", "cleanup_receipt.", "tunnel_"))
            ):
                continue
            if lf.suffix.lower() not in (_TEXT_EXT | {".json", ".jsonl"}):
                continue
            rel = lf.relative_to(rp).as_posix()
            for line in _read_text(lf).splitlines():
                s = line.strip()
                if not (s.startswith("{") and s.endswith("}")):
                    continue
                with contextlib.suppress(json.JSONDecodeError):
                    if not isinstance(parsed := json.loads(s), dict):
                        continue
                hit = False
                for pk in ("pool_config", "effective_pool_config", "observed_pool_config"):
                    if (
                        isinstance(sub_pc := parsed.get(pk), Mapping)
                        and sub_pc
                        and _check_pool_dict(rel, {pk: sub_pc}, locked_norm, extra_keys, v)
                    ):
                        hit = True
                if hit:
                    break

    return v


def _resolve_locked_pool(*sources: Any) -> dict[str, Any] | None:
    cands: list[Any] = []
    for src in sources:
        if not isinstance(src, Mapping):
            continue
        cands.extend(
            (
                as_dict(src.get("locked_operating_point")).get("pool_config"),
                as_dict(src.get("operating_point")).get("pool_config"),
                src.get("locked_pool_config"),
                src.get("pool_config"),
            )
        )
        env_d = as_dict(src.get("env"))
        if isinstance(raw_ep := env_d.get("RSI_LOCKED_POOL_CONFIG_JSON"), str) and raw_ep.strip():
            with contextlib.suppress(json.JSONDecodeError):
                parsed = json.loads(raw_ep)
                if isinstance(parsed, dict) and parsed:
                    cands.append(parsed)
    return _first_map(*cands)


def _canon_json_val(val: Any, label: str) -> Any:
    if val is None or isinstance(val, (int, str)):
        return val
    if isinstance(val, float):
        if not math.isfinite(val):
            raise ValueError(f"{label} must be finite, got {val!r}")
        return int(val) if val.is_integer() else val
    if isinstance(val, Mapping):
        return {str(k): _canon_json_val(v, f"{label}.{k}") for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [_canon_json_val(v, f"{label}[{i}]") for i, v in enumerate(val)]
    raise ValueError(f"{label} unsupported JSON value type {type(val).__name__}")


def _norm_workload_map(
    raw: Mapping[str, Any], label: str
) -> tuple[dict[str, Any] | None, list[str]]:
    errs: list[str] = []
    out: dict[str, Any] = {}
    for k, val in raw.items():
        ks = str(k)
        if ks == "streaming":
            if not isinstance(val, bool):
                errs.append(f"{label}.streaming must be bool, got {val!r}")
            else:
                out[ks] = val
        elif ks == "token_count_source":
            if (
                not isinstance(val, str)
                or (tcs := val.strip().lower()) not in _VALID_TOKEN_COUNT_SOURCES
            ):
                errs.append(f"{label}.token_count_source must be 'server' or 'client', got {val!r}")
            else:
                out[ks] = tcs
        else:
            try:
                out[ks] = _canon_json_val(val, f"{label}.{ks}")
            except ValueError as exc:
                errs.append(str(exc))
    return (None, errs) if errs else (out, [])


def _extract_contract_workload(spec: Mapping[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """Extract explicit contract workload/streaming/token_count_source without inventing defaults."""
    bench = as_dict(spec.get("benchmark"))
    raw_fws = bench.get("formal_window_spec")
    if raw_fws is not None and not isinstance(raw_fws, Mapping):
        return {}, ["benchmark.formal_window_spec must be an object"]
    fws = raw_fws if isinstance(raw_fws, Mapping) else {}
    req: dict[str, Any] = {}
    errs: list[str] = []
    if "workload" in fws and fws["workload"] is not None:
        raw_wl = fws["workload"]
        if not isinstance(raw_wl, Mapping) or not raw_wl:
            errs.append("benchmark.formal_window_spec.workload must be a non-empty object")
        else:
            parsed_wl, wl_errs = _norm_workload_map(raw_wl, "benchmark.formal_window_spec.workload")
            errs.extend(wl_errs)
            if parsed_wl is not None:
                req.update(parsed_wl)
    if "streaming" in fws and fws["streaming"] is not None:
        raw_st = fws["streaming"]
        if not isinstance(raw_st, bool):
            errs.append(f"benchmark.formal_window_spec.streaming must be bool, got {raw_st!r}")
        elif "streaming" in req and req["streaming"] is not raw_st:
            errs.append(
                f"conflicting formal_window_spec.streaming={raw_st!r} vs "
                f"workload.streaming={req['streaming']!r}"
            )
        else:
            req["streaming"] = raw_st
    if "token_count_source" in fws and fws["token_count_source"] is not None:
        raw_tcs = fws["token_count_source"]
        if (
            not isinstance(raw_tcs, str)
            or (tcs := raw_tcs.strip().lower()) not in _VALID_TOKEN_COUNT_SOURCES
        ):
            errs.append(
                "benchmark.formal_window_spec.token_count_source must be 'server' or 'client', "
                f"got {raw_tcs!r}"
            )
        elif "token_count_source" in req and req["token_count_source"] != tcs:
            errs.append(
                f"conflicting formal_window_spec.token_count_source={tcs!r} vs "
                f"workload.token_count_source={req['token_count_source']!r}"
            )
        else:
            req["token_count_source"] = tcs
    return req, errs


def _diff_workload_maps(ref: Mapping[str, Any], cur: Mapping[str, Any]) -> list[str]:
    diffs: list[str] = []
    for k in sorted(set(ref) | set(cur)):
        if k not in cur:
            diffs.append(f"missing {k!r} (expected {ref[k]!r})")
        elif k not in ref:
            diffs.append(f"unexpected {k!r}={cur[k]!r}")
        elif not C.json_equal(ref[k], cur[k]):
            diffs.append(f"{k!r}={cur[k]!r} != {ref[k]!r}")
    return diffs


def workload_without_window(workload: Mapping[str, Any]) -> dict[str, Any]:
    """Development and formal runs may have different budgets, not different traffic."""
    result = dict(workload)
    if isinstance(phases := workload.get("phases"), list):
        result["phases"] = [
            {k: v for k, v in phase.items() if k not in WINDOW_FIELDS}
            if isinstance(phase, Mapping)
            else phase
            for phase in phases
            if not is_warmup_phase(phase)
        ]
    return result


def _baseline_workload_error(state: Mapping[str, Any], workload: Mapping[str, Any]) -> str | None:
    baseline = state.get("baseline_workload")
    if baseline is None:
        return None
    if not isinstance(baseline, Mapping):
        return "Invalid baseline_workload in loop_state"
    if diffs := _diff_workload_maps(baseline, workload_without_window(workload)):
        return f"export.workload differs from the case baseline: {'; '.join(diffs)}"
    return None


def _verify_export_workload(
    export: C.NormalizedBenchExport,
    spec: Mapping[str, Any],
    *,
    trial: str | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """Shared workload verifier for Y0/S4 `formal_e2e` and S3 raw exports."""
    label = trial or "formal"
    raw_wl = getattr(export, "workload", None)
    errs: list[str] = []
    if raw_wl is None:
        actual: dict[str, Any] = {}
    elif not isinstance(raw_wl, Mapping):
        actual = {}
        errs.append(f"{label} export.workload must be an object, got {type(raw_wl).__name__}")
    else:
        parsed_wl, norm_errs = _norm_workload_map(raw_wl, f"{label} export.workload")
        errs.extend(norm_errs)
        actual = parsed_wl if parsed_wl is not None else {}
    req_wl, spec_errs = _extract_contract_workload(spec)
    errs.extend(spec_errs)
    native = native_warmup_phase(spec)
    if native:
        req_wl["scenario"] = spec["benchmark"]["scenario"]
        if trial is None and (
            export.native_warmup_phase != native or export.warmup_request_count <= 0
        ):
            errs.append(f"{label} missing or inconsistent native warmup evidence for {native!r}")
    elif trial is None and requires_zero_cache(spec):
        if export.warmup_request_count != 0:
            errs.append(f"zero-cache violated: warmup_request_count={export.warmup_request_count}")
        for phase in actual.get("phases") or ():
            if is_warmup_phase(phase) and (phase.get("duration") or phase.get("num_sessions")):
                errs.append(f"zero-cache violated: configured warmup phase {phase!r}")
    observed = actual
    # S3 trials use short development windows on identical traffic; full formal windows run only in S4.
    if trial is not None:
        req_wl = workload_without_window(req_wl)
        observed = workload_without_window(actual)
    for k, exp_val in req_wl.items():
        if k not in observed:
            errs.append(
                f"{label} export.workload missing contracted key {k!r} (expected {exp_val!r})"
            )
        elif not C.json_equal(observed[k], exp_val):
            errs.append(f"{label} export.workload[{k!r}]={actual[k]!r} != contract {exp_val!r}")
    return actual, errs


def _export_consistency(
    export: C.NormalizedBenchExport,
    devices: int,
    *,
    allow_grace_cancel: bool = False,
) -> list[str]:
    errors = []
    t_phases = [
        p
        for p in (as_dict(export.workload).get("phases") or ())
        if isinstance(p, Mapping) and not is_warmup_phase(p)
    ]
    planned_dur = _fnum(t_phases, "duration")
    send_s = export.profiling_send_s
    grace_ok = (
        allow_grace_cancel
        and export.is_complete is True
        and export.in_flight_at_exit == 0
        and bool(getattr(export, "grace_period_timeout", False))
        and (getattr(export, "request_count", None) or 0) > 0
        and planned_dur is not None
        and planned_dur > 0.0
        and send_s is not None
        and send_s >= planned_dur * 0.95
    )
    if not grace_ok and (
        export.is_complete is not True
        or export.was_cancelled is not False
        or export.cancelled_request_count != 0
        or export.in_flight_at_exit != 0
    ):
        errors.append(
            f"four-way drain failed: is_complete={export.is_complete} "
            f"was_cancelled={export.was_cancelled} cancelled={export.cancelled_request_count} "
            f"in_flight={export.in_flight_at_exit}"
        )
    if devices <= 0:
        errors.append("used GPU denominator must be positive int")
    elif not math.isclose(
        export.tok_s_per_unit, export.total_tok_s / devices, rel_tol=1e-4, abs_tol=1e-6
    ):
        errors.append(
            f"tok_s_per_unit mismatch: {export.tok_s_per_unit} vs {export.total_tok_s / devices}"
        )
    return errors


def _development_measurement_errors(
    export: C.NormalizedBenchExport,
    devices: int,
    *,
    allow_grace_cancel: bool = False,
) -> list[str]:
    """Short trials need valid measurements and clean drain (allowing S3 short grace truncation)."""
    errors = _export_consistency(export, devices, allow_grace_cancel=allow_grace_cancel)
    values = (export.duration_s, export.total_tok_s, export.tok_s_per_unit)
    if not all(_num(x) and x > 0 for x in values):
        errors.append("raw export missing positive duration/throughput")
    return errors


def _normalize_s3_short_window_tok_s(
    export: C.NormalizedBenchExport,
    spec: Mapping[str, Any],
    devices: int,
) -> tuple[float, float]:
    """Deterministically scale S3 short-window output tokens to the formal active-window ratio."""
    formal_dur = _contract_formal_duration_s(spec)
    if not formal_dur or devices <= 0:
        return export.total_tok_s, export.tok_s_per_unit
    f_phases = (
        as_dict(
            as_dict(as_dict(spec.get("benchmark")).get("formal_window_spec")).get("workload")
        ).get("phases")
        or ()
    )
    formal_grace = _fnum(f_phases, "grace_period") or 0.0
    if formal_grace <= 0.0:
        return export.total_tok_s, export.tok_s_per_unit
    t_phases = [
        p
        for p in (as_dict(export.workload).get("phases") or ())
        if isinstance(p, Mapping) and not is_warmup_phase(p)
    ]
    trial_dur = _fnum(t_phases, "duration")
    if trial_dur is None or not (0.0 < trial_dur < formal_dur * 0.8):
        return export.total_tok_s, export.tok_s_per_unit
    m = getattr(export, "metrics", None)
    tot_tok = None
    if isinstance(m, Mapping):
        for tk in ("total_output_tokens", "total_usage_completion_tokens"):
            if _num(m.get(tk)) and float(m[tk]) > 0.0:
                tot_tok = float(m[tk])
                break
    if tot_tok is None:
        return export.total_tok_s, export.tok_s_per_unit
    formal_ratio = formal_dur / (formal_dur + formal_grace)
    eff_total = (tot_tok / trial_dur) * formal_ratio
    return eff_total, eff_total / devices


def _contract_formal_duration_s(spec: Mapping[str, Any]) -> float | None:
    bench = as_dict(spec.get("benchmark"))
    wcfg = as_dict(bench.get("formal_window_spec"))
    phases = as_dict(wcfg.get("workload")).get("phases") or ()
    dur = max(
        _fnum((wcfg, bench), "min_duration_s duration_s duration_sec formal_duration_sec") or 0.0,
        _fnum(phases, "duration") or 0.0,
    )
    return dur if dur > 0 else None


def _scoring_window_errors(
    export: C.NormalizedBenchExport, spec: Mapping[str, Any], obs_rc: int | None
) -> list[str]:
    """Verify the scoring budget for formal measurements and native scenario trials."""
    bench = as_dict(spec.get("benchmark"))
    wcfg = as_dict(bench.get("formal_window_spec"))
    v: list[str] = []
    # The scenario has a single timed phase. Drain affects throughput, not send time.
    measured, planned = export.duration_s, None
    if native_warmup_phase(spec):
        measured = export.profiling_send_s
        planned = _fnum(as_dict(export.workload).get("phases") or (), "duration", 0.0)

    def meets_duration(seconds: float) -> bool:
        return (
            measured is not None
            and measured >= seconds * 0.95
            and (planned is None or planned >= seconds)
        )

    md = _fnum((wcfg, bench), "min_duration_s duration_s duration_sec formal_duration_sec")
    if planned is not None:
        phases = as_dict(wcfg.get("workload")).get("phases") or ()
        md = max(md or 0.0, _fnum(phases, "duration") or 0.0)
    if md and not meets_duration(md):
        v.append(
            f"formal window duration too short or missing: measured={measured}, planned={planned}, required={md:.2f}s"
        )
    mr = _fnum((wcfg, bench), "min_request_count request_count")
    if mr and (obs_rc is None or obs_rc < mr * 0.95):
        v.append(f"formal window request_count too small: {obs_rc} < {mr:.0f}")
    dor = wcfg.get("duration_or_request_count", bench.get("duration_or_request_count"))
    pdor: tuple[str, float] | None = None
    if _num(dor) and float(dor) > 0:
        pdor = ("either", float(dor))
    elif isinstance(dor, str) and (ds := dor.strip().lower()):
        d_re = r"^(\d+(?:\.\d+)?)\s*(s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hour|hours)$"
        r_re = r"^(\d+(?:\.\d+)?)\s*(req|reqs|request|requests|prompts?)$"
        if (m := re.match(d_re, ds)) and float(m.group(1)) > 0:
            sc = {"s": 1.0, "m": 60.0}.get(m.group(2)[0], 3600.0)
            pdor = ("duration", float(m.group(1)) * sc)
        elif (m := re.match(r_re, ds)) and float(m.group(1)) > 0:
            pdor = ("requests", float(m.group(1)))
        elif re.match(r"^\d+(?:\.\d+)?$", ds) and float(ds) > 0:
            pdor = ("either", float(ds))
    if pdor is not None:
        dk, dv = pdor
        d_ok, r_ok = meets_duration(dv), obs_rc is not None and obs_rc >= dv * 0.95
        bad = (dk == "duration" and not d_ok) or (dk == "requests" and not r_ok)
        if bad or (dk == "either" and not (d_ok or r_ok)):
            v.append(
                f"window ({dk}) unmet: measured={measured}/{obs_rc}, planned={planned}, required={dv:.2f}"
            )
    return v


def verify_formal_contract(
    export: C.NormalizedBenchExport | None,
    pre_score_cache_zero: dict[str, Any] | None,
    spec: dict[str, Any],
    *,
    run_invocation: dict[str, Any] | None = None,
    meta_data: dict[str, Any] | None = None,
    user_confirmed_short_drill: bool = False,
    reported_device_count: int | None = None,
    baseline_comparison: dict[str, Any] | None = None,
    run_dir: Path | None = None,
) -> C.BundleVerificationResult:
    """Resolve the formal deployment once, then parse or check the supplied export."""
    v: list[str] = []
    rt_srcs = runtime_deployment(run_dir, v) if run_dir is not None else ()
    meta, invocation = as_dict(meta_data), as_dict(run_invocation)
    leased = meta.get("leased_nodes")
    env_nodes = as_dict(invocation.get("env")).get(C.ENV_ALLOWED_NODES)
    if leased is not None:
        if not isinstance(leased, list) or not all(
            isinstance(n, str) and n.strip() for n in leased
        ):
            return _bres(["invalid leased_nodes"], _G15)
        if env_nodes is not None and env_nodes != ",".join(leased):
            v.append("run_invocation allowed nodes differ from the recorded lease")
    exp_dev = resolve_used_device_count(
        spec, meta, invocation, allowed_nodes=leased, runtime_sources=rt_srcs, violations=v
    )
    if exp_dev <= 0:
        return _bres(v + ["physical_device_count must be > 0"], _G15)
    if export is None:
        if run_dir is None:
            raise ValueError("An export or its run directory is required")
        raw = run_dir / "client_raw"
        try:
            export = parse_aiperf_export(
                raw if raw.is_dir() else run_dir,
                physical_device_count=exp_dev,
                allowed_rel_files=_audited_client_raw_files(run_dir),
            )
        except C.AdapterSchemaError as exc:
            return _bres(v + [f"adapter error ({exc.code}): {exc.detail}"], _G15, dev=exp_dev)
    v.extend(_export_consistency(export, exp_dev))
    formal_wl, wl_errs = _verify_export_workload(export, spec)
    v.extend(wl_errs)
    bench = as_dict(spec.get("benchmark"))
    wcfg = as_dict(bench.get("formal_window_spec"))
    allow_short = user_confirmed_short_drill is True or any(
        source.get(key) is True
        for source in (bench, wcfg)
        for key in ("user_confirmed_short_drill", "allow_short_window_drill")
    )
    rc_a, em = getattr(export, "request_count", None), getattr(export, "metrics", None)
    obs_rc = rc_a if isinstance(rc_a, int) and not isinstance(rc_a, bool) and rc_a >= 0 else None
    if obs_rc is None and isinstance(em, Mapping):
        n = _fnum((em,), "request_count completed_request_count")
        obs_rc = round(n) if n is not None and n >= 0 else None
    if not allow_short:
        if export.submission_valid is not True:
            v.append("formal window rejected: submission_valid is False")
        v.extend(_scoring_window_errors(export, spec, obs_rc))
    v.extend(check_client_start(spec, pre_score_cache_zero, run_invocation))
    for reported in (
        reported_device_count,
        meta.get("physical_device_count"),
        invocation.get("physical_device_count"),
    ):
        if reported is not None and not C.json_equal(reported, exp_dev):
            v.append(f"physical_device_count mismatch: reported={reported}, deployed={exp_dev}")
    lc_srcs: list[Any] = []
    for s in (run_invocation, meta_data):
        if isinstance(s, dict):
            lc_srcs.extend((s.get("locked_operating_point"), s.get("operating_point"), s))
    lc_ks = "candidate_concurrency concurrency concurrency_c_star selected_concurrency locked_concurrency expected_concurrency"
    lc = _fpos(lc_srcs, lc_ks)
    if lc is not None:
        if export.concurrency <= 0:
            v.append(f"formal concurrency missing (expected locked={lc})")
        elif export.concurrency != lc:
            v.append(f"formal concurrency mismatch: {export.concurrency} != locked {lc}")
    locked_pool = _resolve_locked_pool(run_invocation, meta_data)
    if run_dir is not None:
        v.extend(
            verify_effective_pool_config(
                Path(run_dir),
                locked_pool=locked_pool,
                locked_concurrency=lc,
                deployment=rt_srcs,
            )
        )
    elif locked_pool is not None:
        lp_c: list[str] = []
        locked_norm = _norm_pool_map(locked_pool, conflicts=lp_c)
        v.extend(f"locked pool_config conflict: {c}" for c in lp_c)
        for src in (run_invocation, meta_data):
            if not isinstance(src, dict):
                continue
            if isinstance(obs_cfg := src.get("effective_config"), Mapping) and obs_cfg:
                _check_pool_dict("effective_config", obs_cfg, locked_norm, locked_norm.keys(), v)
            for key in ("observed_pool_config", "effective_pool_config"):
                if isinstance(obs_d := src.get(key), Mapping) and obs_d:
                    obs_c: list[str] = []
                    obs_nm = _norm_pool_map(obs_d, conflicts=obs_c)
                    for c in obs_c:
                        v.append(f"effective pool_config conflict in {key}: {c}")
                    if locked_norm and _pool_mismatch(locked_norm, obs_nm, explicit=True):
                        v.append(
                            f"effective pool_config mismatch in {key}: "
                            f"observed={obs_nm!r} != locked={locked_norm!r}"
                        )
    v.extend(_chk_mismatch_conc(baseline_comparison))
    if isinstance(run_invocation, dict):
        v.extend(_chk_mismatch_conc(run_invocation.get("baseline_comparison")))
    ems = em.items() if isinstance(em, Mapping) else ()
    metrics = {str(k): float(x) for k, x in ems if _num(x)}
    for k in _EXPORT_SCALARS:
        val = getattr(export, k, None)
        if _num(val):
            metrics[k] = float(val)
        else:
            metrics.pop(k, None)
    metrics["concurrency"] = float(export.concurrency)
    metrics["warmup_request_count"] = float(export.warmup_request_count)
    if obs_rc is not None:
        metrics["request_count"] = float(obs_rc)
    return _bres(v, _G15, "", exp_dev, metrics, workload=formal_wl)


def _is_speculative_change_type(change_type: Any) -> bool:
    if not isinstance(change_type, str):
        return False
    low = change_type.strip().lower()
    return bool(low) and any(kw in low for kw in _SPEC_KEYWORDS)


def _requires_tau_from_obj(obj: Any) -> bool:
    if not isinstance(obj, Mapping):
        return False
    if obj.get("requires_natural_tau") is True:
        return True
    return _is_speculative_change_type(obj.get("change_type"))


def _extract_pixelwise_flag(obj: Any) -> bool | None:
    if not isinstance(obj, Mapping):
        return None
    top = obj.get("pixelwise_exact")
    if isinstance(top, bool):
        return top
    nested = as_dict(obj.get("accuracy_min_summary")).get("pixelwise_exact")
    return nested if isinstance(nested, bool) else None


def resolve_task_requirements(
    wave_manifest: Mapping[str, Any] | None,
    task_ids: Iterable[str],
    attempt_dir: Path | None = None,
) -> dict[str, bool]:
    """Aggregate task-level `requires_natural_tau` and `pixelwise_exact` across S2/S3.

    Worker declarations may only tighten requirements (setting `requires_natural_tau=True`,
    speculative `change_type`, or `pixelwise_exact=False`) and never relax architect settings.
    """
    clean_tids = list(dict.fromkeys(_clean_ids(task_ids)))
    task_map = _task_map(wave_manifest)
    req_tau = _requires_tau_from_obj(wave_manifest)
    all_px = bool(clean_tids)
    mr_root = (Path(attempt_dir) / "module_runs") if attempt_dir is not None else None
    for tid in clean_tids:
        task = task_map.get(tid)
        wr = _load_obj(mr_root / tid / "worker_result.json")[0] if mr_root is not None else None
        wr_acc = as_dict(wr.get("accuracy_min_summary")) if isinstance(wr, Mapping) else None
        if (
            _requires_tau_from_obj(task)
            or _requires_tau_from_obj(wr)
            or _requires_tau_from_obj(wr_acc)
        ):
            req_tau = True
        all_px = (
            all_px
            and as_dict(task).get("pixelwise_exact") is True
            and _extract_pixelwise_flag(wr) is not False
        )
    return {"requires_natural_tau": req_tau, "pixelwise_exact": all_px}


def _collect_s3_task_ids(
    hm: Mapping[str, Any] | None,
    wm: Mapping[str, Any] | None,
    *,
    approved_ids: Sequence[str] | None = None,
) -> list[str]:
    ids: list[str] = []
    if isinstance(hm, Mapping):
        mraw = hm.get("merged_task_ids") if "merged_task_ids" in hm else hm.get("merged_tasks")
        if isinstance(mraw, list):
            ids.extend(_clean_ids(mraw))
    if approved_ids is not None:
        ids.extend(_clean_ids(approved_ids))
    elif isinstance(wm, Mapping):
        ids.extend(resolve_approved_task_ids(wm))
    return list(dict.fromkeys(ids))


def _verify_pixelwise_exact_match(
    cm: dict[str, dict[str, Any]], bm: dict[str, dict[str, Any]]
) -> list[str]:
    """Compare the same validated, locked pairs used for accuracy."""
    bad: list[str] = []
    for q, candidate in cm.items():
        ct, bt = candidate.get("raw_token_ids"), bm[q].get("raw_token_ids")
        if isinstance(ct, list) and isinstance(bt, list) and ct and bt:
            ok = ct == bt
        else:
            cx = re.sub(r"\s+", " ", str(candidate.get("response_text") or "").strip())
            bx = re.sub(r"\s+", " ", str(bm[q].get("response_text") or "").strip())
            ok = cx == bx
        if not ok:
            bad.append(q)
    return [f"pixelwise_exact mismatch {len(bad)}/{len(cm)}: {bad[:5]}"] if bad else []


def verify_accuracy_gates(
    run_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    mode: Literal["module_bench", "s3_gate"],
    case_dir: Path,
    pixelwise_exact: bool | None = None,
    requires_natural_tau: bool | None = None,
    change_type: str | None = None,
) -> C.AccuracyGateResult:
    """Unified accuracy gate dispatcher for `module_bench` and `s3_gate`."""
    if mode not in ("module_bench", "s3_gate"):
        raise ValueError(f"Unsupported accuracy gate mode: {mode!r}")
    rp, cp, pol = Path(run_dir), Path(case_dir), as_dict(spec.get("accuracy_policy"))
    lock_p = cp / "accuracy_subset_lock.json"
    fp = cp / "accuracy" / "frozen_base.jsonl"
    attempt = _resolve_frozen_attempt_entry(rp.parent if mode == "module_bench" else rp, loop_state)
    frozen = attempt[1] if attempt else {}
    if "accuracy_subset_lock_sha256" in frozen and (
        lock_p.is_symlink()
        or not lock_p.is_file()
        or _sha256(lock_p) != frozen["accuracy_subset_lock_sha256"]
    ):
        return _acc("unknown", ["accuracy_subset_lock.json changed after dispatch"])
    lock = _load_obj(lock_p)[0] or {}
    fbase = fp if fp.is_file() else None
    if "accuracy_base_sha256" in frozen:
        # A later bringup may have established a baseline that did not exist at dispatch.
        reference = frozen["accuracy_base_sha256"]
        if reference is None:
            fbase = None
        elif fp.is_symlink() or not fbase or _sha256(fp) != reference:
            return _acc(
                "paired_vs_frozen_base", ["accuracy/frozen_base.jsonl changed after dispatch"]
            )
    elif fbase is None and loop_state.get("y0_status") != C.Y0_NOT_RUNNABLE:
        return _acc(
            "paired_vs_frozen_base",
            ["accuracy/frozen_base.jsonl is required when y0_status is not NOT_RUNNABLE"],
        )
    emode = "gold_labels_not_runnable" if fbase is None else "paired_vs_frozen_base"
    req_tau = bool(requires_natural_tau) or _is_speculative_change_type(change_type)

    if mode == "module_bench":
        wr = _load_obj(rp / "worker_result.json")[0] or {}
        wm = _load_wave_task(rp, wr)
        wr_acc = as_dict(wr.get("accuracy_min_summary"))
        req_tau = req_tau or any(_requires_tau_from_obj(o) for o in (wm, wr, wr_acc, pol))
        wr_px = _extract_pixelwise_flag(wr)
        wm_px = wm.get("pixelwise_exact") if wm is not None else pixelwise_exact
        if wm_px is False and (wr_px is True or pixelwise_exact is True):
            return _acc(emode, ["worker_result pixelwise_exact=True overrides wave_manifest False"])
        eff_px = wm_px is True and pixelwise_exact is not False and wr_px is not False
        amin = rp / "accuracy_min.jsonl"
        if not amin.is_file():
            if eff_px:
                return _acc(emode, [], cand_acc=1.0)
            return _acc(emode, ["pixelwise_exact=False but accuracy_min.jsonl missing"])
        return verify_paired_accuracy(
            amin,
            fbase,
            lock,
            pol,
            is_full=False,
            requires_natural_tau=req_tau,
            pixelwise_exact=eff_px,
        )
    if mode == "s3_gate":
        hm = _load_obj(rp / "handoff_manifest.json")[0]
        wpath = rp.parent / "wave_manifest.json"
        wm: dict[str, Any] | None = None
        if wpath.is_file():
            wm, werr = _load_obj(wpath)
            if werr is not None or wm is None:
                return C.AccuracyGateResult(
                    passed=False,
                    gate_code=_G15,
                    eval_mode=emode,
                    violations=[f"invalid wave_manifest.json: {werr}"],
                )
        try:
            s3_tids = _collect_s3_task_ids(hm, wm)
        except C.GateError as exc:
            return C.AccuracyGateResult(
                passed=False,
                gate_code=exc.gate_code,
                eval_mode=emode,
                violations=[f"invalid wave_manifest.json: {exc.detail}"],
            )
        reqs = resolve_task_requirements(wm, s3_tids, attempt_dir=rp.parent)
        req_tau = (
            req_tau
            or reqs["requires_natural_tau"]
            or _requires_tau_from_obj(hm)
            or _requires_tau_from_obj(pol)
        )
        facc = rp / "full_accuracy.jsonl"
        if not facc.is_file():
            return _acc(emode, ["missing required s3_bundle/full_accuracy.jsonl"])
        pkw = {"is_full": True, "requires_natural_tau": req_tau}
        return verify_paired_accuracy(facc, fbase, lock, pol, **pkw)
    raise ValueError(f"Unsupported accuracy gate mode: {mode!r}")


def audit_sources(run_dir: Path) -> tuple[str, list[Path], str | None]:
    """Keep signed paths run-relative; bind S4 to its sibling S3 bundle by manifest digest."""
    files = [run_dir / name for name in C.FORMAL_FILES]
    is_s4 = run_dir.name == "s4_run" and paths.attempt_ids(run_dir.parent) is not None
    bundle = run_dir.with_name("s3_bundle") if is_s4 else run_dir
    meta, handoff = run_dir / "meta_and_git.json", bundle / "handoff_manifest.json"
    commit, handoff_sha = "", None
    try:
        if is_s4 or meta.exists() or meta.is_symlink():
            doc = _load_obj_strict(meta, meta.name)
            commit = str(doc.get("commit_c") or doc.get("commit_sha") or "").strip().lower()
            if not _HEX40.fullmatch(commit):
                raise C.GateError(_G16, f"invalid commit in {meta.name}")
        if is_s4 or bundle.name == "y0_bundle" or handoff.exists() or handoff.is_symlink():
            if bundle.is_symlink():
                raise C.GateError(_G16, f"Audited bundle must not be a symlink: {bundle}")
            manifest = _load_obj_strict(handoff, handoff.name)
            candidate = resolve_manifest_commit(manifest)
            if commit and candidate != commit:
                raise C.GateError(_G16, "commit mismatch: meta_and_git vs handoff_manifest")
            commit = candidate
            scripts = verified_bundle_scripts(bundle, manifest)
            if is_s4:
                handoff_sha = _sha256(handoff)
            else:
                files.extend([handoff, *scripts])
    except C.GateError as exc:
        raise C.GateError(_G16, exc.detail) from exc
    if not commit:
        raise C.GateError(_G16, f"missing {meta.name} and {handoff.name} in {run_dir}")
    return commit, files, handoff_sha


def verify_audit_and_commit_binding(
    run_dir: Path, *, expected_commit: str | None = None, require_receipt: bool = False
) -> C.BundleVerificationResult:
    """Verify 40-hex `commit_c` binding and fail-closed `files_sha256` integrity (`G16`)."""
    rp, v = Path(run_dir), []
    try:
        commit_c, required, handoff_sha = audit_sources(rp)
    except C.GateError as exc:
        return _bres([exc.detail], _G16)
    if expected_commit is not None and expected_commit.strip().lower() != commit_c:
        v.append(f"commit mismatch: run={commit_c} != expected={expected_commit}")
    rpath = rp / "audit_receipt.json"
    if not rpath.is_file():
        if require_receipt:
            v.append("missing audit_receipt.json")
        return _bres(v, _G16, commit_c)
    rdata, rerr = _load_obj(rpath)
    if rerr is not None or rdata is None:
        return _bres(v + [f"invalid audit_receipt.json: {rerr}"], _G16, commit_c)
    if rdata.get("handoff_manifest_sha256") != handoff_sha:
        v.append("audit_receipt does not match the S3 handoff manifest")
    if (vd := str(rdata.get("verdict") or "").strip().upper()) != "PASS":
        v.append(f"auditor verdict {vd!r} != 'PASS'")
    ac = _req_hex40(rdata, "commit_c commit_sha", "audit_receipt commit", v)
    if ac and ac.lower() != commit_c:
        v.append(f"commit mismatch: audit_receipt={ac} != run={commit_c}")
    th = rdata.get("audit_token_sha256") or rdata.get("token_sha256")
    if th is not None and not _HEX64.match(str(th).strip()):
        v.append("audit_receipt token SHA-256 malformed")
    fsha = rdata.get("files_sha256")
    if not isinstance(fsha, dict) or not fsha:
        return _bres(v + ["audit_receipt.json missing or empty 'files_sha256'"], _G16, commit_c)
    res_run, covered = rp.resolve(), set()
    for rel_name, exp_sha in fsha.items():
        if not isinstance(rel_name, str) or not (rs := rel_name.strip()):
            v.append(f"invalid path in files_sha256: {rel_name!r}")
            continue
        if not isinstance(exp_sha, str) or not _HEX64.match(exp_sha.strip()):
            v.append(f"invalid SHA-256 for {rs!r} in files_sha256")
            continue
        if (rel_p := Path(rs)).is_absolute():
            v.append(f"audited path must be relative: {rs}")
            continue
        target = rp / rel_p
        try:
            covered.add(target.resolve(strict=False).relative_to(res_run).as_posix())
        except ValueError:
            v.append(f"audited artifact escapes run_dir: {rs}")
            continue
        if target.is_symlink():
            v.append(f"audited artifact must not be symlink: {rs}")
        elif not target.is_file():
            v.append(f"audited artifact missing: {rs}")
        elif _sha256(target) != exp_sha.strip().lower():
            v.append(f"audited artifact SHA-256 drift: {rs}")
    for path in required:
        rel = path.relative_to(rp).as_posix()
        if path.is_file() and rel not in covered:
            v.append(f"files_sha256 missing required artifact: {rel}")
    return _bres(v, _G16, commit_c)


def recompute_from_export_dir(
    export_dir: Path, *, physical_device_count: int
) -> C.NormalizedBenchExport:
    """Recompute normalized metrics from a raw export dir, translating schema errors to G15."""
    try:
        return parse_aiperf_export(Path(export_dir), physical_device_count=physical_device_count)
    except C.AdapterSchemaError as exc:
        msg = f"Export error ({exc.code}): {exc.detail}"
        raise C.GateError(_G15, msg, data={"adapter_error_code": exc.code}) from exc


def matches_attempt(doc: Mapping[str, Any], case_dir: Path, directory: Path) -> bool:
    """Compare declared identity fields to the case and attempt that own the artifact."""
    if doc.get("case_id", case_dir.name) != case_dir.name:
        return False
    ids = paths.attempt_ids(directory)
    if not ids:
        return True
    return all(
        type(doc[key]) is int and doc[key] == expected
        for key, expected in zip(("round", "attempt"), ids, strict=True)
        if key in doc
    )


def module_report_matches(
    report: Mapping[str, Any],
    directory: Path,
    case_dir: Path,
    role: str,
    *,
    statuses: set[str] | frozenset[str] = C.MODULE_PASS_STATUSES,
) -> bool:
    return (
        report.get("task_id") == directory.name
        and str(report.get("role", role)).strip().lower() == role
        and str(report.get("status", "")).strip().upper() in statuses
        and matches_attempt(report, case_dir, directory.parent.parent)
    )


def _change_pct(reference: float, measured: float) -> float:
    return round((measured - reference) / reference * 100.0, 4)


def _module_claims(wr: Mapping[str, Any]) -> tuple[list[tuple[str, Any]], bool]:
    perf = as_dict(wr.get("performance_summary"))
    # S2 workers measure isolated P/D slices; only explicit end-to-end throughput
    # claims require an aiperf export in client_raw.
    claims = [
        (key, src[key])
        for src in (perf, wr)
        for key in ("candidate_tok_s_per_unit", "measured_tok_s_per_unit", "tok_s_per_unit")
        if src.get(key) is not None
    ]
    e2e_gain = perf.get("gain_pct") is not None and perf.get("baseline_tok_s_per_unit") is not None
    return claims, bool(claims) or e2e_gain


_AIPERF_EXPORT_FILENAMES = frozenset(
    {"profile_export_aiperf.json", "aiperf_summary.json", "summary.json"}
)
_SLICE_META_KEYS = frozenset(
    {
        "concurrency",
        "physical_device_count",
        "used_gpus",
        "device_count",
        "slice_raw_file",
        "raw_file",
        "source_file",
    }
)


def _slice_claims_of(perf: Mapping[str, Any]) -> tuple[list[tuple[str, float]], str | None]:
    raw_ref = None
    for rk in ("slice_raw_file", "raw_file", "source_file"):
        rv = perf.get(rk)
        if isinstance(rv, str) and rv.strip():
            raw_ref = rv.strip()
            break
    claims = [
        (str(k), float(val))
        for k, val in perf.items()
        if str(k) not in _SLICE_META_KEYS
        and not str(k).endswith("_pct")
        and not str(k).startswith("baseline_")
        and _num(val)
    ]
    return claims, raw_ref


def _resolve_slice_json_files(
    rp: Path, craw: Path, raw_ref: str | None
) -> tuple[list[Path], str | None]:
    if craw.is_symlink() or not craw.is_dir():
        return [], "client_raw directory missing or symlink"
    root = craw.resolve()
    if raw_ref is not None:
        rel_s = raw_ref.removeprefix("client_raw/").strip()
        rel = Path(rel_s)
        if not rel_s or rel.is_absolute() or ".." in rel.parts:
            return [], f"invalid slice_raw_file path: {raw_ref!r}"
        cand = craw / rel
        if (
            cand.is_symlink()
            or not cand.is_file()
            or cand.resolve().parent != root
            and root not in cand.resolve().parents
        ):
            return [], f"missing or symlinked slice raw file: {raw_ref!r}"
        return [cand], None
    files = [
        p
        for p in sorted(craw.glob("*.json"))
        if p.is_file()
        and not p.is_symlink()
        and p.name not in _AIPERF_EXPORT_FILENAMES
        and p.stat().st_size > 0
    ]
    return files, None


def _extract_slice_scalar(key: str, raw_val: Any) -> tuple[float | None, str | None]:
    if _num(raw_val):
        return float(raw_val), None
    if isinstance(raw_val, Mapping):
        num = next(
            (float(raw_val[k]) for k in ("value", "avg", "p50", "mean") if _num(raw_val.get(k))),
            None,
        )
        if num is None:
            return None, None
        u = raw_val.get("unit")
        if isinstance(u, str) and (uk := u.strip().lower()):
            low = key.lower()
            if low.endswith("_ms"):
                if uk not in TIME_TO_MS:
                    return None, f"unsupported time unit {u!r} for {key!r}"
                return num * TIME_TO_MS[uk], None
            if low.endswith(("_s", "_sec")):
                if uk not in TIME_TO_MS:
                    return None, f"unsupported time unit {u!r} for {key!r}"
                return num * (TIME_TO_MS[uk] / 1000.0), None
        return num, None
    return None, None


def _collect_slice_scalars(obj: Any, out: dict[str, list[float]], errs: list[str]) -> None:
    if isinstance(obj, Mapping):
        for k, val in obj.items():
            ks = str(k)
            sv, err = _extract_slice_scalar(ks, val)
            if err:
                errs.append(err)
            elif sv is not None:
                out.setdefault(ks, []).append(sv)
            elif isinstance(val, (Mapping, list)):
                _collect_slice_scalars(val, out, errs)
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, (Mapping, list)):
                _collect_slice_scalars(item, out, errs)


def _verify_slice_evidence(
    rp: Path, craw: Path, perf: Mapping[str, Any], exp_dev: int
) -> tuple[dict[str, float], list[str]]:
    claims, raw_ref = _slice_claims_of(perf)
    files, ferr = _resolve_slice_json_files(rp, craw, raw_ref)
    if not claims and raw_ref is None and not files:
        return {}, []
    if ferr:
        return {}, [ferr]
    if not files:
        return {}, [
            "worker_result claims slice metrics without a slice JSON original in client_raw"
        ]
    errs: list[str] = []
    scalars: dict[str, list[float]] = {}
    top_scalars: dict[str, float] = {}
    for fp in files:
        doc, perr = _load_obj(fp)
        if perr or not isinstance(doc, Mapping):
            errs.append(f"invalid slice JSON {fp.name}: {perr or 'expected JSON object'}")
            continue
        for dev_k in ("physical_device_count", "used_gpus"):
            if dev_k in doc and _strict_pos_int(doc[dev_k]) != exp_dev:
                errs.append(
                    f"slice {fp.name} {dev_k}={doc[dev_k]!r} != resolved used_gpus={exp_dev}"
                )
        if (
            "concurrency" in doc
            and "concurrency" in perf
            and _strict_pos_int(doc["concurrency"]) != _strict_pos_int(perf["concurrency"])
        ):
            errs.append(
                f"slice {fp.name} concurrency={doc['concurrency']!r} != performance_summary {perf['concurrency']!r}"
            )
        for k, val in doc.items():
            sv, uerr = _extract_slice_scalar(str(k), val)
            if uerr:
                errs.append(uerr)
            elif sv is not None:
                top_scalars.setdefault(str(k), sv)
        _collect_slice_scalars(doc, scalars, errs)
    if errs:
        return {}, errs
    verified: dict[str, float] = {}
    for k, claimed in claims:
        if claimed <= 0.0:
            errs.append(f"slice metric {k}={claimed!r} must be positive")
            continue
        cands = [top_scalars[k]] if k in top_scalars else scalars.get(k, [])
        if not cands:
            errs.append(f"slice raw JSON missing claimed metric {k!r}")
            continue
        matched = next((rv for rv in cands if measurement_matches(k, claimed, rv)), None)
        if matched is None:
            errs.append(
                f"worker_result {k}={claimed!r} contradicts slice raw value(s) {cands[:3]!r}"
            )
            continue
        verified[k] = float(matched)
    if errs:
        return {}, errs
    if not verified:
        return {}, []
    verified["slice_verified"] = 1.0
    return verified, []


def _has_aiperf_export(raw: Path) -> bool:
    if raw.is_symlink() or not raw.is_dir():
        return False
    try:
        p = _resolve_export_path(raw)
        return p.name in _AIPERF_EXPORT_FILENAMES and p.stat().st_size > 0
    except (C.AdapterSchemaError, OSError):
        return False


def module_evidence_present(directory: Path, report: Mapping[str, Any]) -> bool:
    """Ask for missing originals before closing the session, not a rerun to improve a score."""
    _, requires_export = _module_claims(report)
    craw = directory / "client_raw"
    if requires_export and not _has_aiperf_export(craw):
        return False
    if not requires_export and not _has_aiperf_export(craw):
        s_claims, raw_ref = _slice_claims_of(as_dict(report.get("performance_summary")))
        if s_claims or raw_ref is not None:
            files, ferr = _resolve_slice_json_files(directory, craw, raw_ref)
            if ferr or not files:
                return False
    return verify_activation_proof(directory).activated


def _verify_module_bench(
    rp: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    cp: Path,
    leased_nodes: Sequence[str] | None = None,
) -> C.BundleVerificationResult:
    v, commit_c, metrics = [], "", {}
    act_ok, acc_ok, gate = True, True, None
    wr, werr = _load_obj(rp / "worker_result.json")
    perf: dict[str, Any] = {}
    if werr is not None or wr is None:
        v.append(f"worker_result.json invalid/missing: {werr}")
        gate, wr = _G13, {}
    else:
        commit_c = _req_hex40(wr, "result_commit_sha commit_sha", "worker_result commit", v)
        perf = as_dict(wr.get("performance_summary"))
        if not module_report_matches(wr, rp, cp, C.ROLE_WORKER):
            v.append("worker_result identity or status does not match the assigned worker")
    ld = _load_obj(rp / "launch_delta.json")
    if ld[1] is not None or (ld[0] or {}).get("task_id", rp.name) != rp.name:
        v.append("launch_delta.json invalid/missing or belongs to a different task")
    if any((rp / name).is_symlink() for name in ("worker_result.json", "launch_delta.json")):
        v.append("module report and launch delta must be original files")
    wm_t = _load_wave_task(rp, wr)
    # A later round may reuse the task ID and overwrite the live dispatch envelope.
    attempt = _resolve_frozen_attempt_entry(rp.parent, loop_state)
    record = SS.module_outcome(attempt[1], rp.name) if attempt else {}
    if "result_commit_sha" in record:
        for key in ("base_commit_sha", "result_commit_sha"):
            if wr.get(key) != record.get(key):
                v.append(f"worker {key} changed")
        try:
            verify_frozen_artifact(record, "launch_delta_sha256", rp / "launch_delta.json")
        except C.GateError as exc:
            v.append(exc.detail)
    leased_ns = record.get("nodes", leased_nodes)
    if leased_ns is None:
        env_p = cp / "dispatches" / f"{rp.name}_prompt.md"
        if env_p.is_file():
            with contextlib.suppress(OSError):
                m_al = re.search(r"-\s*`RSI_ALLOWED_NODES`:\s*`([^`]*)`", env_p.read_text("utf-8"))
                if m_al:
                    parsed_al = [x.strip() for x in m_al.group(1).split(",") if x.strip()]
                    if parsed_al:
                        leased_ns = parsed_al
    exp_dev = resolve_used_device_count(
        spec,
        wr,
        perf,
        wm_t,
        ld[0],
        allowed_nodes=leased_ns,
        runtime_sources=runtime_deployment(rp, v),
        violations=v,
    )
    pspec = _merge_activation_proof(
        wm_t.get("activation_proof") if isinstance(wm_t, dict) else None,
        wr.get("activation_proof"),
    )
    if not (ares := verify_activation_proof(rp, pspec)).activated:
        act_ok, gate = False, gate or _G13
        v.append(ares.reason or "activation_proof unmet")
    acc = verify_accuracy_gates(rp, spec, loop_state, mode="module_bench", case_dir=cp)
    if not acc.passed:
        acc_ok, gate = False, gate or _G14
        v.extend(acc.violations)
    craw = rp / "client_raw"
    claims, requires_export = _module_claims(wr)
    if craw.is_symlink():
        v.append("module client_raw must not be a symlink")
    elif requires_export or _has_aiperf_export(craw):
        try:
            e = parse_aiperf_export(craw, physical_device_count=exp_dev)
            raw_export = _load_obj(_resolve_export_path(craw))[0] or {}
            v.extend(_export_commit_errors(raw_export, commit_c, "worker_result"))
            v.extend(_development_measurement_errors(e, exp_dev))
            formal_dur = _contract_formal_duration_s(spec)
            obs_send = e.profiling_send_s if e.profiling_send_s is not None else e.duration_s
            sealed_att = bool(attempt and "abba_verdict_sha256" in attempt[1])
            if (
                not sealed_att
                and formal_dur is not None
                and formal_dur >= 300.0
                and obs_send >= formal_dur * 0.8
            ):
                v.append(
                    f"S2 forbids full formal-window experiments (observed {obs_send:.1f}s vs "
                    f"formal {formal_dur:.1f}s); run isolated P or D slice checks (<=120s) only"
                )
            for key, expected in (
                ("concurrency", e.concurrency),
                ("physical_device_count", exp_dev),
            ):
                if key in perf and _strict_pos_int(perf[key]) != expected:
                    v.append(
                        f"worker_result {key}={perf[key]!r} contradicts measurement {expected}"
                    )
            for sk, value in claims:
                if not measurement_matches(sk, value, e.tok_s_per_unit):
                    v.append(
                        f"worker_result {sk}={value!r} contradicts client_raw "
                        f"recomputed tok_s_per_unit={e.tok_s_per_unit:.4f} (used_gpus={exp_dev})"
                    )
                    break
            metrics.update(
                {k: float(val) for k in _EXPORT_SCALARS if _num(val := getattr(e, k, None))}
            )
            if claims:
                metrics["candidate_tok_s_per_unit"] = float(e.tok_s_per_unit)
            # A single candidate export can check the arithmetic, not verify the baseline.
            base, gain = perf.get("baseline_tok_s_per_unit"), perf.get("gain_pct")
            if gain is not None and (
                not _num(base)
                or base <= 0
                or not measurement_matches("gain_pct", gain, _change_pct(base, e.tok_s_per_unit))
            ):
                v.append(
                    f"worker_result gain_pct={gain!r} inconsistent with client_raw and baseline={base!r}"
                )
        except C.AdapterSchemaError as exc:
            v.append(f"client_raw error ({exc.code}): {exc.detail}")
    else:
        s_metrics, s_errs = _verify_slice_evidence(rp, craw, perf, exp_dev)
        v.extend(s_errs)
        metrics.update(s_metrics)
    return _bres(v, gate or _G15, commit_c, exp_dev, metrics, act=act_ok, acc=acc_ok)


def resolve_wave_tasks(wave_manifest: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    """Validate task identities before dispatch, independently of review decisions."""
    if not isinstance(wave_manifest, Mapping):
        raise C.GateError(_G15, "wave_manifest must be a JSON object")
    for label, src in (
        ("wave_manifest", wave_manifest),
        ("wave_manifest.review", wave_manifest.get("review")),
        ("wave_manifest.architect_review", wave_manifest.get("architect_review")),
    ):
        if not isinstance(src, Mapping):
            continue
        for legacy_key in _LEGACY_APPROVAL_KEYS:
            if legacy_key in src:
                raise C.GateError(
                    _G15,
                    f"forbidden legacy approval/exclusion list {label}.{legacy_key!r}; "
                    "use per-task status only",
                )
    raw_tasks = wave_manifest.get("tasks")
    if not isinstance(raw_tasks, list):
        raise C.GateError(_G15, "wave_manifest missing valid 'tasks' list")
    tasks: dict[str, Mapping[str, Any]] = {}
    for idx, task in enumerate(raw_tasks):
        if not isinstance(task, Mapping):
            raise C.GateError(_G15, f"wave_manifest.tasks[{idx}] must be an object")
        try:
            tid = C.validate_task_id(task.get("task_id"))
        except ValueError as exc:
            raise C.GateError(_G15, f"wave_manifest.tasks[{idx}]: {exc}") from exc
        if tid in tasks:
            raise C.GateError(_G15, f"duplicate task_id in wave_manifest: {tid!r}")
        tasks[tid] = task

        role = task.get("role")
        if role not in (C.ROLE_WORKER, C.ROLE_PROFILER):
            raise C.GateError(_G15, f"task {tid!r} has invalid wave role {role!r}")

    return tasks


def resolve_approved_task_ids(wave_manifest: Mapping[str, Any]) -> list[str]:
    """Read S3 approvals only from reviewed worker tasks."""
    approved: list[str] = []
    for tid, task in resolve_wave_tasks(wave_manifest).items():
        role = task["role"]
        raw_st = task.get("status")
        if not isinstance(raw_st, str) or not (st := raw_st.strip().upper()):
            raise C.GateError(_G15, f"task {tid!r} missing non-empty status")

        raw_appr_flag = task.get("approved")
        raw_shelved_flag = task.get("shelved")
        if role == C.ROLE_PROFILER:
            if st in {"APPROVED_FOR_S3", "APPROVED"} or raw_appr_flag is True:
                raise C.GateError(_G15, f"profiler task {tid!r} cannot be approved for S3")
            if st not in _PROFILER_TERMINAL_ST:
                raise C.GateError(
                    _G15,
                    f"profiler task {tid!r} has non-terminal/invalid status {raw_st!r}",
                )
            continue

        if st == "APPROVED_FOR_S3":
            if raw_appr_flag is False or raw_shelved_flag is True:
                raise C.GateError(_G15, f"worker task {tid!r} has conflicting approval flags")
            approved.append(tid)
        elif st == "SHELVED":
            if raw_appr_flag is True:
                raise C.GateError(_G15, f"worker task {tid!r} has conflicting approval flags")
        else:
            raise C.GateError(
                _G15,
                f"worker task {tid!r} has non-terminal/invalid review status {raw_st!r}; "
                "expected 'APPROVED_FOR_S3' or 'SHELVED'",
            )
    return approved


def _strict_pos_int(val: Any) -> int | None:
    return val if isinstance(val, int) and not isinstance(val, bool) and val > 0 else None


def _op_point_key(concurrency: int, norm_pool: Mapping[str, Any]) -> tuple[int, str]:
    return (concurrency, json.dumps(norm_pool, sort_keys=True, ensure_ascii=False))


def _signed_error_info(pred: float, obs: float | None) -> tuple[float | None, str]:
    if not _num(pred) or float(pred) <= 0.0 or obs is None or not _num(obs) or float(obs) <= 0.0:
        return None, "unknown"
    signed = _change_pct(float(pred), float(obs))
    if signed < 0.0:
        return signed, "overestimated"
    if signed > 0.0:
        return signed, "underestimated"
    return 0.0, "exact"


def _parse_iso_ts(val: Any) -> float | None:
    if not isinstance(val, str) or not (txt := val.strip()):
        return None
    try:
        iso = f"{txt[:-1]}+00:00" if txt.endswith("Z") else txt
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.timestamp()
    except ValueError:
        return None


def _extract_allowed_concurrencies(spec: Mapping[str, Any]) -> frozenset[int] | None:
    raw_bench = spec.get("benchmark")
    if raw_bench is not None and not isinstance(raw_bench, Mapping):
        raise C.GateError(_G15, "case_spec.benchmark must be an object")
    bench = raw_bench if isinstance(raw_bench, Mapping) else {}
    raw_fws = bench.get("formal_window_spec")
    if raw_fws is not None and not isinstance(raw_fws, Mapping):
        raise C.GateError(_G15, "case_spec.benchmark.formal_window_spec must be an object")
    fws = raw_fws if isinstance(raw_fws, Mapping) else {}
    if "concurrency_levels" not in fws or fws["concurrency_levels"] is None:
        return None
    raw_levels = fws["concurrency_levels"]
    if not isinstance(raw_levels, list) or not raw_levels:
        raise C.GateError(
            _G15, "benchmark.formal_window_spec.concurrency_levels must be a non-empty list[int >0]"
        )
    out: list[int] = []
    for idx, item in enumerate(raw_levels):
        c = _strict_pos_int(item)
        if c is None:
            raise C.GateError(
                _G15,
                f"benchmark.formal_window_spec.concurrency_levels[{idx}] must be positive int, "
                f"got {item!r}",
            )
        out.append(c)
    return frozenset(out)


def _extract_spec_tolerance_pct(spec: Mapping[str, Any], *, required: bool) -> float | None:
    raw_ap = spec.get("acceptance_policy")
    if raw_ap is not None and not isinstance(raw_ap, Mapping):
        raise C.GateError(_G15, "case_spec.acceptance_policy must be an object")
    ap = raw_ap if isinstance(raw_ap, Mapping) else {}
    if "sizing_abba_error_tolerance_pct" not in ap or ap["sizing_abba_error_tolerance_pct"] is None:
        if required:
            raise C.GateError(
                _G15, "case_spec missing required acceptance_policy.sizing_abba_error_tolerance_pct"
            )
        return None
    tol = ap["sizing_abba_error_tolerance_pct"]
    if not _num(tol) or float(tol) < 0.0:
        raise C.GateError(
            _G15,
            "acceptance_policy.sizing_abba_error_tolerance_pct must be finite non-negative "
            f"number, got {tol!r}",
        )
    return float(tol)


def _normalize_pool_strict(raw: Any, label: str) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise C.GateError(_G15, f"{label} must be a mapping")
    conflicts: list[str] = []
    norm = _norm_pool_map(raw, conflicts=conflicts)
    if conflicts:
        raise C.GateError(_G15, f"{label} invalid: {'; '.join(conflicts)}")
    return norm


def _parse_sizing_recommendation(
    sizing_pred: Mapping[str, Any],
    spec: Mapping[str, Any] | None,
) -> dict[str, Any]:
    if not isinstance(sizing_pred, Mapping):
        raise C.GateError(_G15, "sizing_recommendation must be a JSON object")
    allowed_c: frozenset[int] | None = None
    if spec is not None:
        if not isinstance(spec, Mapping):
            raise C.GateError(_G15, "case_spec must be a JSON object")
        allowed_c = _extract_allowed_concurrencies(spec)
        _extract_spec_tolerance_pct(spec, required=False)

    rop = sizing_pred.get("recommended_operating_point")
    if not isinstance(rop, Mapping):
        raise C.GateError(_G15, "sizing_recommendation missing recommended_operating_point object")
    c_star = _strict_pos_int(rop.get("concurrency_c_star"))
    if c_star is None:
        raise C.GateError(
            _G15,
            "recommended_operating_point.concurrency_c_star must be positive int, "
            f"got {rop.get('concurrency_c_star')!r}",
        )
    if allowed_c is not None and c_star not in allowed_c:
        raise C.GateError(
            _G15,
            f"recommended concurrency_c_star={c_star} outside contract "
            f"concurrency_levels={sorted(allowed_c)}",
        )
    raw_pred = rop.get("predicted_tok_s_per_unit")
    if not _num(raw_pred) or float(raw_pred) <= 0.0:
        raise C.GateError(
            _G15,
            "recommended_operating_point.predicted_tok_s_per_unit must be positive finite number, "
            f"got {raw_pred!r}",
        )
    pred_tps = float(raw_pred)
    rec_pool = _normalize_pool_strict(
        rop.get("pool_config"), "recommended_operating_point.pool_config"
    )

    if "narrow_sweep_grid" not in sizing_pred or not isinstance(
        sizing_pred["narrow_sweep_grid"], list
    ):
        raise C.GateError(_G15, "sizing_recommendation missing 'narrow_sweep_grid' list")
    normalized_grid: list[dict[str, Any]] = []
    seen_grid: set[tuple[int, str]] = set()
    for idx, entry in enumerate(sizing_pred["narrow_sweep_grid"]):
        if isinstance(entry, int) and not isinstance(entry, bool):
            if entry <= 0:
                raise C.GateError(
                    _G15, f"narrow_sweep_grid[{idx}] must be positive int, got {entry!r}"
                )
            pt_c, pt_pool = entry, dict(rec_pool)
        elif isinstance(entry, Mapping):
            pt_c_opt = _strict_pos_int(entry.get("concurrency"))
            if pt_c_opt is None:
                raise C.GateError(
                    _G15,
                    f"narrow_sweep_grid[{idx}].concurrency must be positive int, "
                    f"got {entry.get('concurrency')!r}",
                )
            pt_c = pt_c_opt
            pt_pool = _normalize_pool_strict(
                entry.get("pool_config"), f"narrow_sweep_grid[{idx}].pool_config"
            )
        else:
            raise C.GateError(
                _G15,
                f"narrow_sweep_grid[{idx}] must be positive int or {{concurrency, pool_config}} "
                f"object, got {entry!r}",
            )
        if allowed_c is not None and pt_c not in allowed_c:
            raise C.GateError(
                _G15,
                f"narrow_sweep_grid[{idx}] concurrency={pt_c} outside contract "
                f"concurrency_levels={sorted(allowed_c)}",
            )
        gkey = _op_point_key(pt_c, pt_pool)
        if gkey not in seen_grid:
            seen_grid.add(gkey)
            normalized_grid.append({"concurrency": pt_c, "pool_config": dict(pt_pool)})

    return {
        "concurrency_c_star": c_star,
        "predicted_tok_s_per_unit": pred_tps,
        "pool_config": dict(rec_pool),
        "narrow_sweep_grid": normalized_grid,
        "allowed_concurrencies": sorted(allowed_c) if allowed_c is not None else None,
    }


def check_point_capacity(
    spec: Mapping[str, Any],
    points: Iterable[Mapping[str, Any]],
    allowed_nodes: Sequence[str] | None,
) -> None:
    for point in points:
        errors: list[str] = []
        resolve_used_device_count(spec, point, allowed_nodes=allowed_nodes, violations=errors)
        if errors:
            raise C.GateError(_G15, f"pool_config {point['pool_config']}: {'; '.join(errors)}")


def validate_sizing_recommendation(
    sizing_pred: Mapping[str, Any],
    spec: Mapping[str, Any],
    *,
    allowed_nodes: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Check every proposed operating point before any trial is dispatched."""
    rec = _parse_sizing_recommendation(sizing_pred, spec=spec)
    if allowed_nodes or C.device_capacity(spec):
        check_point_capacity(spec, (rec, *rec["narrow_sweep_grid"]), allowed_nodes)
    return rec


def _extract_finite_metrics(raw: Any, label: str) -> tuple[dict[str, float] | None, str | None]:
    if not isinstance(raw, Mapping):
        return None, f"{label} must be a mapping of finite numeric metrics"
    out: dict[str, float] = {}
    for k, val in raw.items():
        if not _num(val):
            return None, f"{label}[{k!r}] must be a finite number, got {val!r}"
        out[str(k)] = float(val)
    return out, None


def _parse_measured_point(
    raw: Any,
    *,
    tps_key: str,
    point_role: str,
    label: str,
    sla_spec: Mapping[str, Any],
) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(raw, Mapping):
        return None, f"{label} must be a mapping"
    pt_c = _strict_pos_int(raw.get("concurrency"))
    if pt_c is None:
        return None, f"{label}.concurrency must be positive int, got {raw.get('concurrency')!r}"
    try:
        pt_pool = _normalize_pool_strict(raw.get("pool_config"), f"{label}.pool_config")
    except C.GateError as exc:
        return None, exc.detail
    raw_tps = raw.get(tps_key)
    if not _num(raw_tps) or float(raw_tps) <= 0.0:
        return None, f"{label}.{tps_key} must be positive finite number, got {raw_tps!r}"
    pt_metrics, merr = _extract_finite_metrics(raw.get("metrics"), f"{label}.metrics")
    if merr is not None or pt_metrics is None:
        return None, merr or f"invalid {label}.metrics"
    sla_ok, sla_missing, _ = _inspect_sla_tiers(pt_metrics, sla_spec)
    if sla_missing:
        return None, f"{label} missing/invalid SLA metrics: {'; '.join(sla_missing)}"
    return (
        {
            "concurrency": pt_c,
            "pool_config": dict(pt_pool),
            "tok_s_per_unit": float(raw_tps),
            "metrics": dict(pt_metrics),
            "measured_metrics": dict(pt_metrics),
            "sla_met": sla_ok,
            "point_role": point_role,
        },
        None,
    )


def reconcile_sizing_in_s3(
    sizing_pred: Mapping[str, Any],
    abba_result: Mapping[str, Any],
    probed_points: Sequence[Mapping[str, Any]] | None = None,
    *,
    sla_tiers: list[dict[str, Any]] | Mapping[str, Any] | None,
    tolerance_pct: float,
) -> dict[str, Any]:
    """Pure S3 operating-point selector on verified `C*` summary and probed sweep points."""
    rec_c: int | None = None
    rec_pool: dict[str, Any] | None = None
    pred_tps = 0.0
    tol_out: float | None = float(tolerance_pct) if _num(tolerance_pct) else None

    def _result(
        *,
        ok: bool,
        method: str,
        sweep_triggered: bool,
        reason: str,
        abba_verified: bool = False,
        measured_c: int | None = None,
        obs_tps: float | None = None,
        sizing_err: float = 0.0,
        signed_err: float | None = None,
        err_dir: str = "unknown",
        sla_met_c: bool = False,
        winner: Mapping[str, Any] | None = None,
        fallback_metrics: Mapping[str, float] | None = None,
        all_probed: Sequence[dict[str, Any]] = (),
        remaining: Sequence[dict[str, Any]] = (),
    ) -> dict[str, Any]:
        sel_pool = dict(winner["pool_config"]) if winner is not None else None
        out_metrics = (
            dict(winner["metrics"])
            if winner is not None
            else (dict(fallback_metrics) if fallback_metrics is not None else {})
        )
        return {
            "ok": ok,
            "passed": ok,
            "abba_verified": abba_verified,
            "selection_method": method,
            "sweep_triggered": sweep_triggered,
            "recommended_concurrency": rec_c,
            "recommended_pool_config": dict(rec_pool) if rec_pool is not None else None,
            "measured_concurrency": measured_c,
            "selected_concurrency": winner["concurrency"] if winner is not None else None,
            "selected_pool_config": sel_pool,
            "selected_config": {"pool_config": dict(sel_pool)} if sel_pool is not None else None,
            "predicted_tok_s_per_unit": pred_tps,
            "observed_at_c_star_tok_s_per_unit": obs_tps,
            "selected_tok_s_per_unit": float(winner["tok_s_per_unit"])
            if winner is not None
            else 0.0,
            "sizing_error_pct": sizing_err,
            "signed_error_pct": signed_err,
            "error_direction": err_dir,
            "tolerance_pct": tol_out,
            "sla_met_at_c_star": sla_met_c,
            "metrics": out_metrics,
            "probed_points": list(all_probed),
            "remaining_grid": list(remaining),
            "reason": reason,
        }

    def _invalid(reason: str) -> dict[str, Any]:
        return _result(ok=False, method="invalid_evidence", sweep_triggered=False, reason=reason)

    if tol_out is None or tol_out < 0.0:
        return _invalid(
            f"tolerance_pct must be a finite non-negative number, got {tolerance_pct!r}"
        )
    if sla_tiers is not None and not isinstance(sla_tiers, (list, Mapping)):
        return _invalid(f"sla_tiers must be list, mapping, or None, got {type(sla_tiers).__name__}")
    sla_spec: dict[str, Any] = {"benchmark": {"sla_tiers": sla_tiers}}

    try:
        parsed_rec = _parse_sizing_recommendation(sizing_pred, spec=None)
    except C.GateError as exc:
        return _invalid(exc.detail)

    rec_c = parsed_rec["concurrency_c_star"]
    pred_tps = parsed_rec["predicted_tok_s_per_unit"]
    rec_pool = parsed_rec["pool_config"]
    grid_points: list[dict[str, Any]] = parsed_rec["narrow_sweep_grid"]
    rec_key = _op_point_key(rec_c, rec_pool)
    grid_keys = {_op_point_key(pt["concurrency"], pt["pool_config"]) for pt in grid_points}

    c_star_entry, cerr = _parse_measured_point(
        abba_result,
        tps_key="measured_tok_s_per_unit",
        point_role="abba",
        label="abba_result",
        sla_spec=sla_spec,
    )
    if cerr is not None or c_star_entry is None:
        return _invalid(cerr or "invalid abba_result")
    if c_star_entry["concurrency"] != rec_c:
        return _invalid(f"abba_result.concurrency={c_star_entry['concurrency']!r} != C*={rec_c}")
    if not C.json_equal(c_star_entry["pool_config"], rec_pool):
        return _invalid(
            f"abba_result.pool_config={c_star_entry['pool_config']!r} != "
            f"recommended pool_config={rec_pool!r}"
        )
    abba_verified = abba_result.get("abba_verified")
    if not isinstance(abba_verified, bool):
        return _invalid(f"abba_result.abba_verified must be bool, got {abba_verified!r}")

    sweep_entries: list[dict[str, Any]] = []
    seen_probed: set[tuple[int, str]] = set()
    if probed_points is not None:
        if not isinstance(probed_points, Sequence) or isinstance(probed_points, (str, bytes)):
            return _invalid("probed_points must be a sequence of point dicts")
        for idx, pt in enumerate(probed_points):
            entry, perr = _parse_measured_point(
                pt,
                tps_key="tok_s_per_unit",
                point_role="narrow_sweep",
                label=f"probed_points[{idx}]",
                sla_spec=sla_spec,
            )
            if perr is not None or entry is None:
                return _invalid(perr or f"invalid probed_points[{idx}]")
            pt_key = _op_point_key(entry["concurrency"], entry["pool_config"])
            if pt_key == rec_key:
                return _invalid(
                    f"probed_points[{idx}] duplicates C* operating point "
                    f"({entry['concurrency']}, {entry['pool_config']!r})"
                )
            if pt_key not in grid_keys:
                return _invalid(
                    f"probed_points[{idx}] ({entry['concurrency']}, {entry['pool_config']!r}) "
                    "outside narrow_sweep_grid"
                )
            if pt_key in seen_probed:
                return _invalid(
                    f"probed_points[{idx}] duplicates earlier operating point "
                    f"({entry['concurrency']}, {entry['pool_config']!r})"
                )
            seen_probed.add(pt_key)
            sweep_entries.append(entry)

    meas = float(c_star_entry["tok_s_per_unit"])
    raw_abs = abs(((meas - pred_tps) / pred_tps) * 100.0)
    signed_err, err_dir = _signed_error_info(pred_tps, meas)
    sizing_err = round(raw_abs, 4)
    within_tol = raw_abs <= tol_out or math.isclose(raw_abs, tol_out, rel_tol=1e-9, abs_tol=1e-9)
    abba_sla_ok = bool(c_star_entry["sla_met"])
    all_measured = [c_star_entry, *sweep_entries]

    if within_tol and abba_sla_ok:
        ok, method, sweep_triggered = True, "abba_direct", False
        winner: Mapping[str, Any] | None = c_star_entry
        remaining_grid: list[dict[str, Any]] = []
        reason = "abba_direct_within_tolerance_and_sla"
    else:
        method, sweep_triggered = "narrow_sweep", True
        measured_keys = {rec_key} | seen_probed
        remaining_grid = [
            {"concurrency": pt["concurrency"], "pool_config": dict(pt["pool_config"])}
            for pt in grid_points
            if _op_point_key(pt["concurrency"], pt["pool_config"]) not in measured_keys
        ]
        if remaining_grid:
            ok, winner, reason = False, None, "narrow_sweep_remaining_grid_unmeasured"
        elif compliant := [pt for pt in all_measured if pt["sla_met"]]:
            ok = True
            winner = max(compliant, key=lambda pt: pt["tok_s_per_unit"])
            reason = "narrow_sweep_selected_best_sla_compliant"
        else:
            ok, winner, reason = False, None, "no_sla_compliant_operating_point"

    return _result(
        ok=ok,
        method=method,
        sweep_triggered=sweep_triggered,
        reason=reason,
        abba_verified=abba_verified,
        measured_c=rec_c,
        obs_tps=meas,
        sizing_err=sizing_err,
        signed_err=signed_err,
        err_dir=err_dir,
        sla_met_c=abba_sla_ok,
        winner=winner,
        fallback_metrics=c_star_entry["metrics"],
        all_probed=all_measured,
        remaining=remaining_grid,
    )


def _resolve_trial_raw_dir(rp: Path, raw_rel: Any, label: str) -> tuple[Path, Path]:
    if not isinstance(raw_rel, str) or not (rel_s := raw_rel.strip()):
        raise C.GateError(_G15, f"{label}.client_raw_dir must be non-empty relative path")
    if "\\" in rel_s:
        raise C.GateError(_G15, f"{label}.client_raw_dir must use POSIX '/' separators: {rel_s!r}")
    rel_p = Path(rel_s)
    if rel_p.is_absolute() or ".." in rel_p.parts:
        raise C.GateError(_G15, f"{label}.client_raw_dir escapes bundle boundary: {rel_s!r}")
    if len(rel_p.parts) < 2 or rel_p.parts[0] != "client_raw":
        raise C.GateError(
            _G15,
            f"{label}.client_raw_dir must be an independent subdirectory under 'client_raw/': "
            f"{rel_s!r}",
        )
    cur = rp
    for part in rel_p.parts:
        cur = cur / part
        if cur.is_symlink():
            raise C.GateError(_G15, f"{label}.client_raw_dir must not contain symlinks: {rel_s!r}")
    client_raw_root = (rp / "client_raw").resolve()
    resolved_dir = cur.resolve()
    try:
        resolved_dir.relative_to(client_raw_root)
    except ValueError as exc:
        raise C.GateError(
            _G15, f"{label}.client_raw_dir resolves outside client_raw/: {rel_s!r}"
        ) from exc
    if resolved_dir == client_raw_root or not cur.is_dir():
        raise C.GateError(
            _G15,
            f"{label}.client_raw_dir missing or not a subdirectory under client_raw/: {rel_s!r}",
        )
    return cur, resolved_dir


def _mean_trial_metrics(
    trials: Sequence[Mapping[str, Any]], *, concurrency: int
) -> tuple[float, dict[str, float]]:
    mean_tps = math.fsum(float(t["tok_s_per_unit"]) for t in trials) / len(trials)
    common_keys = set(trials[0]["metrics"].keys())
    for t in trials[1:]:
        common_keys &= set(t["metrics"].keys())
    mean_metrics = {
        k: math.fsum(float(t["metrics"][k]) for t in trials) / len(trials)
        for k in sorted(common_keys)
    }
    mean_metrics["tok_s_per_unit"] = mean_tps
    mean_metrics["concurrency"] = float(concurrency)
    return mean_tps, mean_metrics


def resolve_baseline_commit(loop_state: Mapping[str, Any]) -> str | None:
    if not isinstance(loop_state, Mapping):
        raise C.GateError(_G15, "loop_state must be a JSON object")
    wt = loop_state.get("working_trunk")
    if wt is None:
        return None
    if not isinstance(wt, Mapping):
        raise C.GateError(_G15, "loop_state.working_trunk must be an object or None")
    raw_wc = wt.get("commit")
    if raw_wc is None or (isinstance(raw_wc, str) and not raw_wc.strip()):
        return None
    if not isinstance(raw_wc, str) or not _HEX40.match(raw_wc.strip()):
        raise C.GateError(_G15, f"loop_state.working_trunk.commit invalid 40-hex: {raw_wc!r}")
    return raw_wc.strip().lower()


def resolve_manifest_commit(manifest: Mapping[str, Any]) -> str:
    if not isinstance(manifest, Mapping):
        raise C.GateError(_G15, "handoff_manifest must be a JSON object")
    raw_sha = manifest.get("commit_sha")
    if not isinstance(raw_sha, str) or not _HEX40.match(raw_sha.strip()):
        raise C.GateError(
            _G15, f"handoff_manifest missing/invalid explicit 40-hex commit_sha: {raw_sha!r}"
        )
    cand_sha = raw_sha.strip().lower()
    raw_cc = manifest.get("commit_c")
    if raw_cc is not None and str(raw_cc).strip():
        if not isinstance(raw_cc, str) or not _HEX40.match(raw_cc.strip()):
            raise C.GateError(_G15, f"handoff_manifest invalid 40-hex commit_c: {raw_cc!r}")
        if raw_cc.strip().lower() != cand_sha:
            raise C.GateError(
                _G15,
                f"handoff_manifest commit_sha={cand_sha} != commit_c={raw_cc.strip().lower()}",
            )
    return cand_sha


def _reject_non_finite_json(token: str) -> Any:
    raise ValueError(f"non-finite JSON constant: {token}")


def _load_obj_strict(path: Path, label: str) -> dict[str, Any]:
    if path.is_symlink():
        raise C.GateError(_G15, f"{label} must not be a symlink: {path}")
    if not path.is_file():
        raise C.GateError(_G15, f"missing {label}: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"), parse_constant=_reject_non_finite_json)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        raise C.GateError(_G15, f"invalid {label}: {exc}") from exc
    if not isinstance(data, dict):
        raise C.GateError(_G15, f"{label} must be a JSON object: {path}")
    return data


def _summarize_trial_group(
    trials: Sequence[Mapping[str, Any]], *, concurrency: int, label: str
) -> tuple[int, list[str], float, dict[str, float]]:
    pdcs = {int(t["physical_device_count"]) for t in trials}
    if len(pdcs) != 1:
        raise C.GateError(
            _G15, f"inconsistent physical_device_count across {label}: {sorted(pdcs)}"
        )
    node_sets = {tuple(t.get("nodes") or ()) for t in trials if t.get("nodes")}
    if len(node_sets) > 1:
        raise C.GateError(_G15, f"inconsistent deployed nodes across {label}: {sorted(node_sets)}")
    nodes = list(next(iter(node_sets), ()))
    mean_tps, mean_metrics = _mean_trial_metrics(trials, concurrency=concurrency)
    return next(iter(pdcs)), nodes, mean_tps, mean_metrics


def _resolve_frozen_attempt_entry(
    rp: Path,
    loop_state: Mapping[str, Any],
    *,
    manifest: Mapping[str, Any] | None = None,
    round_id: int | None = None,
    attempt_id: int | None = None,
) -> tuple[str, Mapping[str, Any]] | None:
    if not isinstance(loop_state, Mapping):
        raise C.GateError(_G15, "loop_state must be a JSON object")
    target = paths.attempt_ids(rp.parent)
    for source, rnd, att in (
        ("explicit IDs", round_id, attempt_id),
        ("handoff_manifest", (manifest or {}).get("round"), (manifest or {}).get("attempt")),
    ):
        if rnd is None and att is None:
            continue
        if _strict_pos_int(rnd) is None or _strict_pos_int(att) is None:
            raise C.GateError(_G15, f"{source} needs positive round and attempt: {(rnd, att)!r}")
        if target is not None and target != (rnd, att):
            raise C.GateError(_G15, f"{source} {(rnd, att)} conflicts with attempt {target}")
        target = rnd, att
    if target is None:
        return None
    entry = SS.frozen_attempt(loop_state, *target)
    return (paths.attempt_key(*target), entry) if entry else None


def verify_frozen_artifact(frozen: Mapping[str, Any], key: str, path: Path) -> None:
    digest = frozen.get(key)
    if not isinstance(digest, str) or not _HEX64.fullmatch(digest.strip()):
        raise C.GateError(_G15, f"{key} invalid 64-hex: {digest!r}")
    if path.is_symlink() or not path.is_file():
        raise C.GateError(_G15, f"frozen artifact missing or symlink for {key}: {path}")
    if _sha256(path) != digest.strip().lower():
        raise C.GateError(_G15, f"frozen {key} drift for {path}")


def verify_frozen_wave(directory: Path, frozen: Mapping[str, Any]) -> None:
    """The issued plan is frozen before workers run; approvals are frozen at review."""
    if "planned_wave_manifest_sha256" in frozen:
        verify_frozen_artifact(
            frozen, "planned_wave_manifest_sha256", directory / "wave_manifest.planned.json"
        )
    if "wave_manifest_sha256" in frozen or "locked_operating_point" in frozen:
        verify_frozen_artifact(frozen, "wave_manifest_sha256", directory / "wave_manifest.json")


def _verify_frozen_attempt_contract(
    rp: Path,
    frozen_key: str,
    frozen: Mapping[str, Any],
    *,
    candidate_sha: str,
    sizing_pred: Mapping[str, Any],
    abba_result: Mapping[str, Any],
    from_disk: bool,
) -> tuple[bool, str | None]:
    has_frozen_baseline = False
    frozen_baseline: str | None = None
    if "baseline_commit_sha" in frozen:
        has_frozen_baseline = True
        raw_bsha = frozen["baseline_commit_sha"]
        if raw_bsha is None:
            frozen_baseline = None
        elif isinstance(raw_bsha, str) and _HEX40.match(raw_bsha.strip()):
            frozen_baseline = raw_bsha.strip().lower()
        else:
            raise C.GateError(
                _G15,
                f"frozen_attempt_contracts[{frozen_key!r}].baseline_commit_sha must be 40-hex "
                f"or None, got {raw_bsha!r}",
            )

    if (raw_msha := frozen.get("s3_merge_commit_sha")) is not None:
        if not isinstance(raw_msha, str) or not _HEX40.match(raw_msha.strip()):
            raise C.GateError(
                _G15,
                f"frozen_attempt_contracts[{frozen_key!r}].s3_merge_commit_sha invalid 40-hex: "
                f"{raw_msha!r}",
            )
        exp_msha = raw_msha.strip().lower()
        if candidate_sha != exp_msha:
            raise C.GateError(
                _G15,
                f"handoff_manifest commit_sha={candidate_sha} != frozen "
                f"s3_merge_commit_sha={exp_msha}",
            )

    locked = "locked_operating_point" in frozen
    if locked and (not has_frozen_baseline or not frozen.get("s3_merge_commit_sha")):
        raise C.GateError(_G15, "Locked selection lacks its original version binding")
    verify_frozen_wave(rp.parent, frozen)
    for fkey, fpath, in_mem in (
        ("handoff_manifest_sha256", rp / "handoff_manifest.json", None),
        ("full_accuracy_sha256", rp / "full_accuracy.jsonl", None),
        (
            "sizing_recommendation_sha256",
            rp.parent / "sizing_recommendation.json",
            None if from_disk else sizing_pred,
        ),
        ("abba_verdict_sha256", rp / "abba_verdict.json", None if from_disk else abba_result),
    ):
        if fkey not in frozen and not locked:
            continue
        verify_frozen_artifact(frozen, fkey, fpath)
        if in_mem is not None:
            disk_obj = _load_obj_strict(fpath, fpath.name)
            try:
                same = C.json_equal(
                    _canon_json_val(in_mem, fpath.name),
                    _canon_json_val(disk_obj, fpath.name),
                )
            except ValueError as exc:
                raise C.GateError(_G15, f"invalid in-memory {fpath.name}: {exc}") from exc
            if not same:
                raise C.GateError(
                    _G15, f"in-memory {fpath.name} differs from frozen on-disk artifact"
                )

    return has_frozen_baseline, frozen_baseline


def _evaluate_s3_selection_impl(
    rp: Path,
    spec: Mapping[str, Any],
    loop_state: Mapping[str, Any],
    sizing_pred: Mapping[str, Any],
    abba_result: Mapping[str, Any],
    manifest: Mapping[str, Any],
    *,
    round_id: int | None = None,
    attempt_id: int | None = None,
    from_disk: bool = False,
) -> dict[str, Any]:
    if rp.is_symlink() or not rp.is_dir():
        raise C.GateError(_G15, f"s3_bundle directory missing or symlink: {rp}")
    if not isinstance(spec, Mapping):
        raise C.GateError(_G15, "case_spec must be a JSON object")
    tol = _extract_spec_tolerance_pct(spec, required=True)
    assert tol is not None
    bench = as_dict(spec.get("benchmark"))
    sla_tiers = (
        bench["sla_tiers"]
        if "sla_tiers" in bench and bench["sla_tiers"] is not None
        else spec.get("sla_tiers")
    )
    if sla_tiers is not None and not isinstance(sla_tiers, (list, Mapping)):
        raise C.GateError(_G15, f"invalid spec sla_tiers type: {type(sla_tiers).__name__}")
    sla_spec: dict[str, Any] = {"benchmark": {"sla_tiers": sla_tiers}}

    frozen_res = _resolve_frozen_attempt_entry(
        rp, loop_state, manifest=manifest, round_id=round_id, attempt_id=attempt_id
    )
    leases = frozen_res[1].get("trial_leases", {}) if frozen_res else {}
    rec_info = validate_sizing_recommendation(sizing_pred, spec, allowed_nodes=leases.get("0"))
    c_star: int = rec_info["concurrency_c_star"]
    rec_pool: dict[str, Any] = rec_info["pool_config"]
    grid_points: list[dict[str, Any]] = rec_info["narrow_sweep_grid"]
    allowed_c_list: list[int] | None = rec_info["allowed_concurrencies"]
    allowed_c = frozenset(allowed_c_list) if allowed_c_list is not None else None
    rec_key = _op_point_key(c_star, rec_pool)
    grid_keys = {_op_point_key(pt["concurrency"], pt["pool_config"]) for pt in grid_points}
    sweep_allowed_keys = grid_keys - {rec_key}

    candidate_sha = resolve_manifest_commit(manifest)
    if not isinstance(abba_result, Mapping):
        raise C.GateError(_G15, "abba_verdict must be a JSON object")

    if frozen_res is not None:
        point = frozen_res[1].get("locked_operating_point")
        if point is not None and not C.json_equal(point, manifest.get("locked_operating_point")):
            raise C.GateError(
                _G15, "handoff_manifest locked_operating_point changed after selection"
            )
        has_frozen_baseline, frozen_baseline = _verify_frozen_attempt_contract(
            rp,
            frozen_res[0],
            frozen_res[1],
            candidate_sha=candidate_sha,
            sizing_pred=sizing_pred,
            abba_result=abba_result,
            from_disk=from_disk,
        )
        baseline_sha = (
            frozen_baseline if has_frozen_baseline else resolve_baseline_commit(loop_state)
        )
    else:
        baseline_sha = resolve_baseline_commit(loop_state)

    if str(abba_result.get("selection_method", "")).strip().lower() == "sizing_direct" and not (
        abba_result.get("trials") or []
    ):
        sz_allowed = frozen_res[1].get("sizing_allowed_nodes") if frozen_res else None
        dv_direct: list[str] = []
        resolved_dev, det_nodes = resolve_deployment(
            spec,
            {k: v for k, v in manifest.items() if k != "locked_operating_point"},
            {"pool_config": rec_pool},
            allowed_nodes=sz_allowed,
            violations=dv_direct,
        )
        if dv_direct or resolved_dev <= 0:
            detail = "; ".join(dv_direct) if dv_direct else f"resolved_dev={resolved_dev}"
            raise C.GateError(_G15, f"sizing_direct deployment invalid: {detail}")
        pred_tps = float(rec_info["predicted_tok_s_per_unit"])
        return {
            "ok": True,
            "selection_method": "sizing_direct",
            "reason": "sizing_direct_to_s4",
            "recommended_concurrency": c_star,
            "recommended_pool_config": dict(rec_pool),
            "predicted_tok_s_per_unit": pred_tps,
            "observed_at_c_star_tok_s_per_unit": None,
            "selected_concurrency": c_star,
            "selected_pool_config": dict(rec_pool),
            "selected_tok_s_per_unit": pred_tps,
            "selected_physical_device_count": resolved_dev,
            "selected_nodes": list(det_nodes),
            "signed_error_pct": None,
            "sizing_error_pct": None,
            "error_direction": "unmeasured_in_s3",
            "sla_met_at_c_star": None,
            "abba_verified": False,
            "sweep_triggered": False,
            "remaining_grid": [],
            "probed_points": [],
            "c_star_metrics": {},
            "trial_count": 0,
            "sweep_trial_count": 0,
            "workload_sha256": None,
            "workload": {},
            "trials": [],
            "candidate_commit_sha": candidate_sha,
            "baseline_comparison_mode": "sizing_direct",
        }

    requires_abba = baseline_sha is not None

    raw_trials = abba_result.get("trials")
    if not isinstance(raw_trials, list) or not raw_trials:
        raise C.GateError(_G15, "abba_verdict missing non-empty ordered 'trials' list")

    arms: list[str] = []
    for idx, tr in enumerate(raw_trials):
        if not isinstance(tr, Mapping):
            raise C.GateError(_G15, f"trials[{idx}] must be a JSON object")
        arm = tr.get("arm")
        if arm == "A":
            raise C.GateError(
                _G15,
                f"trials[{idx}].arm='A' rejected: ABBA is abolished; S3 verifies only candidate 'B' "
                "and optional 'sweep' trials",
            )
        if arm not in {"B", "sweep"}:
            raise C.GateError(_G15, f"trials[{idx}].arm must be 'B' or 'sweep', got {arm!r}")
        arms.append(arm)

    first_sweep = next((i for i, a in enumerate(arms) if a == "sweep"), len(arms))
    if any(a != "sweep" for a in arms[first_sweep:]):
        raise C.GateError(
            _G15,
            f"invalid trial order: sweep trials must follow candidate 'B' prefix, got {arms!r}",
        )
    prefix_arms = arms[:first_sweep]
    if not prefix_arms or any(a != "B" for a in prefix_arms):
        raise C.GateError(
            _G15, f"S3 trials must start with candidate 'B' trial(s), got {prefix_arms!r}"
        )
    requires_abba = False

    fws = as_dict(bench.get("formal_window_spec"))
    workload_sources = [
        ("benchmark", bench),
        ("formal_window_spec", fws),
        ("abba_verdict", abba_result),
    ]
    pred_created_ts = _parse_iso_ts(sizing_pred.get("created_at"))
    seen_run_ids: set[str] = set()
    seen_dirs: list[tuple[str, Path]] = []
    seen_raw_shas: dict[str, str] = {}
    seen_bench_ids: dict[str, str] = {}
    ref_workload: dict[str, Any] | None = None
    ref_workload_rid = ""
    ref_warmup = 0
    prev_trial_ts: float | None = None
    prev_invocation: float | None = None

    b_trials: list[dict[str, Any]] = []
    sweep_groups: dict[tuple[int, str], list[dict[str, Any]]] = {}
    formal_dur = _contract_formal_duration_s(spec)
    sealed_s3 = bool(frozen_res and "abba_verdict_sha256" in frozen_res[1])

    # A resumed sweep may have a different grant. Never reprice a verified prefix.
    allowed_nodes = None
    for idx, tr in enumerate(raw_trials):
        allowed_nodes = leases.get(str(idx), allowed_nodes)
        arm = tr["arm"]
        raw_rid = tr.get("run_id")
        if not isinstance(raw_rid, str) or not (rid := raw_rid.strip()):
            raise C.GateError(_G15, f"trials[{idx}] missing non-empty run_id")
        if rid in seen_run_ids:
            raise C.GateError(_G15, f"duplicate trial run_id: {rid!r}")
        seen_run_ids.add(rid)
        lbl = f"trials[{idx}]({rid})"

        raw_csha = tr.get("commit_sha")
        if not isinstance(raw_csha, str) or not _HEX40.match(raw_csha.strip()):
            raise C.GateError(_G15, f"{lbl} missing/invalid 40-hex commit_sha: {raw_csha!r}")
        csha = raw_csha.strip().lower()
        if csha != candidate_sha:
            raise C.GateError(
                _G15, f"{lbl} arm={arm!r} commit_sha={csha} != expected {candidate_sha}"
            )

        tc = _strict_pos_int(tr.get("concurrency"))
        if tc is None:
            raise C.GateError(
                _G15, f"{lbl} concurrency must be positive int, got {tr.get('concurrency')!r}"
            )
        if allowed_c is not None and tc not in allowed_c:
            raise C.GateError(
                _G15,
                f"{lbl} concurrency={tc} outside contract concurrency_levels={sorted(allowed_c)}",
            )
        t_pool = _normalize_pool_strict(tr.get("pool_config"), f"{lbl}.pool_config")
        t_key = _op_point_key(tc, t_pool)
        if arm == "B":
            if tc != c_star or not C.json_equal(t_pool, rec_pool):
                raise C.GateError(
                    _G15,
                    f"{lbl} arm={arm!r} operating point ({tc}, {t_pool!r}) != "
                    f"recommended ({c_star}, {rec_pool!r})",
                )
        else:
            if t_key == rec_key:
                raise C.GateError(
                    _G15,
                    f"{lbl} sweep trial must not re-measure C* operating point ({tc}, {t_pool!r})",
                )
            if t_key not in sweep_allowed_keys:
                raise C.GateError(
                    _G15,
                    f"{lbl} sweep operating point ({tc}, {t_pool!r}) outside approved "
                    "narrow_sweep_grid",
                )

        tpdc = _strict_pos_int(tr.get("physical_device_count"))
        if tpdc is None:
            raise C.GateError(
                _G15,
                f"{lbl} physical_device_count must be positive int, "
                f"got {tr.get('physical_device_count')!r}",
            )

        raw_rsha = tr.get("raw_sha256")
        if not isinstance(raw_rsha, str) or not _HEX64.match(raw_rsha.strip()):
            raise C.GateError(_G15, f"{lbl} missing/invalid 64-hex raw_sha256: {raw_rsha!r}")
        trial_rsha = raw_rsha.strip().lower()

        trial_dir, resolved_dir = _resolve_trial_raw_dir(rp, tr.get("client_raw_dir"), lbl)
        for prev_rid, prev_dir in seen_dirs:
            if resolved_dir == prev_dir:
                raise C.GateError(
                    _G15, f"{lbl} reuses client_raw_dir of earlier trial {prev_rid!r}"
                )
            if prev_dir in resolved_dir.parents or resolved_dir in prev_dir.parents:
                raise C.GateError(
                    _G15, f"{lbl} client_raw_dir overlaps with earlier trial {prev_rid!r}"
                )
        seen_dirs.append((rid, resolved_dir))

        try:
            export_path = _resolve_export_path(trial_dir)
            if export_path.is_symlink():
                raise C.GateError(_G15, f"{lbl} export file must not be symlink: {export_path}")
            export_path.resolve().relative_to(resolved_dir)
            parsed = parse_aiperf_export(trial_dir, physical_device_count=tpdc)
        except C.GateError:
            raise
        except (C.AdapterSchemaError, ValueError, OSError) as exc:
            raise C.GateError(_G15, f"{lbl} raw export parse failed: {exc}") from exc

        if parsed.raw_sha256 != trial_rsha:
            raise C.GateError(
                _G15, f"{lbl} raw_sha256 mismatch: trial={trial_rsha} != export={parsed.raw_sha256}"
            )
        if parsed.raw_sha256 in seen_raw_shas:
            raise C.GateError(
                _G15,
                f"{lbl} duplicates raw_sha256 of earlier trial {seen_raw_shas[parsed.raw_sha256]!r}",
            )
        seen_raw_shas[parsed.raw_sha256] = rid

        raw_payload, perr = _load_obj(export_path)
        if perr is not None or raw_payload is None:
            raise C.GateError(_G15, f"{lbl} export JSON unreadable: {perr}")

        top_bid = raw_payload.get("benchmark_id")
        ri_bid = as_dict(raw_payload.get("run_info")).get("benchmark_id")
        eff_bid = (
            top_bid.strip()
            if isinstance(top_bid, str) and top_bid.strip()
            else (ri_bid.strip() if isinstance(ri_bid, str) and ri_bid.strip() else "")
        )
        if eff_bid:
            if eff_bid in seen_bench_ids:
                raise C.GateError(
                    _G15,
                    f"{lbl} reuses benchmark_id {eff_bid!r} from trial {seen_bench_ids[eff_bid]!r}",
                )
            seen_bench_ids[eff_bid] = rid

        exp_meta = as_dict(raw_payload.get("metadata"))
        exp_ic = as_dict(raw_payload.get("input_config"))
        if errs := _export_commit_errors(raw_payload, csha, lbl):
            raise C.GateError(_G15, errs[0])
        workload_sources.extend(
            ((lbl, tr), (f"{lbl}.metadata", exp_meta), (f"{lbl}.input_config", exp_ic))
        )
        trial_wl, wl_errs = _verify_export_workload(parsed, spec, trial=lbl)
        inv_path, zero_path = (
            trial_dir / "run_invocation.json",
            trial_dir / "pre_score_cache_zero.json",
        )
        if inv_path.is_symlink() or zero_path.is_symlink():
            raise C.GateError(_G15, f"{lbl} client start receipts must not be symlinks")
        invocation = as_dict(_load_obj(inv_path)[0]) if inv_path.is_file() else {}
        if invocation and invocation.get("run_id") not in {None, rid}:
            wl_errs.append(f"{lbl} run_invocation.json does not identify trial {rid!r}")
        if zero_path.is_file():
            receipt = as_dict(_load_obj(zero_path)[0])
            if receipt.get("zero_verified") is not True:
                wl_errs.append(f"{lbl} pre_score_cache_zero.json zero_verified is not True")
            observed = _parse_iso_ts(receipt.get("observed_at"))
            if prev_invocation is not None and observed is not None and observed <= prev_invocation:
                wl_errs.append(
                    f"{lbl} pre_score_cache_zero must follow the previous client invocation"
                )
        if invocation:
            prev_invocation = _parse_iso_ts(invocation.get("invoked_at"))
        obs_send = (
            parsed.profiling_send_s if parsed.profiling_send_s is not None else parsed.duration_s
        )
        if (
            not sealed_s3
            and formal_dur is not None
            and formal_dur >= 300.0
            and obs_send >= formal_dur * 0.8
        ):
            wl_errs.append(
                f"{lbl} S3 forbids full formal-window runs (observed {obs_send:.1f}s vs "
                f"formal {formal_dur:.1f}s); use a short S3 verification window (120-240s)"
            )
        if wl_errs:
            raise C.GateError(_G15, "; ".join(wl_errs))
        if ref_workload is None:
            ref_workload, ref_workload_rid = trial_wl, rid
            ref_warmup = parsed.warmup_request_count
        elif bool(parsed.warmup_request_count) != bool(ref_warmup):
            raise C.GateError(
                _G15,
                f"{lbl} warmup_request_count={parsed.warmup_request_count} conflicts with "
                f"{ref_workload_rid!r} ({ref_warmup})",
            )
        elif wl_diffs := _diff_workload_maps(ref_workload, trial_wl):
            raise C.GateError(
                _G15,
                f"{lbl} export.workload differs from {ref_workload_rid!r}: {'; '.join(wl_diffs)}",
            )

        pool_v: list[str] = []
        extra_pool_keys = tuple(t_pool.keys())
        for sub_lbl, sub_obj in (
            ("export", raw_payload),
            ("export.metadata", exp_meta),
            ("export.input_config", exp_ic),
        ):
            if sub_obj:
                _check_pool_dict(f"{lbl}/{sub_lbl}", sub_obj, t_pool, extra_pool_keys, pool_v)
        deployment = runtime_deployment(trial_dir, pool_v)
        pool_v.extend(
            verify_effective_pool_config(
                trial_dir, locked_pool=t_pool, locked_concurrency=tc, deployment=deployment
            )
        )
        if pool_v:
            raise C.GateError(_G15, f"{lbl} pool_config conflict: {'; '.join(pool_v)}")

        tr_decl = {k: v for k, v in tr.items() if k != "physical_device_count"}
        dv: list[str] = []
        resolved_dev, det_nodes = resolve_deployment(
            spec,
            tr_decl,
            {"pool_config": t_pool},
            allowed_nodes=allowed_nodes,
            runtime_sources=(*deployment, raw_payload, exp_meta, exp_ic),
            fallback_sources=(
                {k: v for k, v in manifest.items() if k != "locked_operating_point"},
            ),
            violations=dv,
        )
        if dv or resolved_dev != tpdc:
            detail = "; ".join(dv) if dv else f"resolved={resolved_dev} != trial={tpdc}"
            raise C.GateError(_G15, f"{lbl} device denominator invalid: {detail}")

        if issues := _development_measurement_errors(parsed, tpdc, allow_grace_cancel=True):
            raise C.GateError(_G15, f"{lbl} {'; '.join(issues)}")
        if parsed.concurrency <= 0 or parsed.concurrency != tc:
            raise C.GateError(
                _G15, f"{lbl} raw export concurrency={parsed.concurrency} != trial concurrency={tc}"
            )

        eff_tot_tps, eff_tps = _normalize_s3_short_window_tok_s(parsed, spec, tpdc)
        raw_m = getattr(parsed, "metrics", None)
        if not isinstance(raw_m, Mapping):
            raise C.GateError(_G15, f"{lbl} adapter export missing normalized metrics")
        t_metrics = {str(k): float(v) for k, v in raw_m.items() if _num(v)}
        t_metrics["total_tok_s"] = eff_tot_tps
        t_metrics["tok_s_per_unit"] = eff_tps
        _, missing_sla, _ = _inspect_sla_tiers(t_metrics, sla_spec)
        if missing_sla:
            raise C.GateError(
                _G15, f"{lbl} raw export missing required SLA metrics: {'; '.join(missing_sla)}"
            )

        ts_start_raw = tr.get("started_at") or tr.get("measured_at") or invocation.get("invoked_at")
        ts_end_raw = tr.get("completed_at")
        ts_start = _parse_iso_ts(ts_start_raw)
        ts_end = _parse_iso_ts(ts_end_raw)
        if ts_start is not None and ts_end is not None and ts_end < ts_start:
            raise C.GateError(_G15, f"{lbl} completed_at precedes started_at")
        if pred_created_ts is not None and ts_start is not None and pred_created_ts > ts_start:
            raise C.GateError(
                _G15,
                f"sizing_recommendation.created_at ({sizing_pred.get('created_at')}) is after "
                f"{lbl} timestamp ({ts_start_raw}); prediction must precede measurement",
            )
        if ts_start is not None:
            if prev_trial_ts is not None and ts_start < prev_trial_ts:
                raise C.GateError(_G15, f"{lbl} timestamp precedes earlier trial in sequence")
            prev_trial_ts = ts_start

        verified_item = {
            "concurrency": tc,
            "pool_config": t_pool,
            "physical_device_count": tpdc,
            "nodes": det_nodes,
            "tok_s_per_unit": eff_tps,
            "metrics": t_metrics,
        }
        if arm == "B":
            b_trials.append(verified_item)
        else:
            sweep_groups.setdefault(t_key, []).append(verified_item)

    # All trials share one workload; compare it with the first trusted formal run only once.
    assert ref_workload is not None
    if error := _baseline_workload_error(loop_state, ref_workload):
        raise C.GateError(_G15, error)
    # Hash the common normalized export, never a hand-written trial identifier.
    workload_sha = SS.canonical_digest(ref_workload)
    for name, source in workload_sources:
        if (
            "workload_sha256" in source
            and str(source["workload_sha256"]).strip().lower() != workload_sha
        ):
            raise C.GateError(_G15, f"{name}.workload_sha256 does not match export.workload")

    c_star_pdc, b_nodes, b_tps, b_metrics = _summarize_trial_group(
        b_trials, concurrency=c_star, label="B trials"
    )
    abba_summary = {
        "concurrency": c_star,
        "pool_config": dict(rec_pool),
        "measured_tok_s_per_unit": b_tps,
        "metrics": b_metrics,
        "abba_verified": requires_abba,
    }

    pdc_by_key: dict[tuple[int, str], int] = {rec_key: c_star_pdc}
    nodes_by_key: dict[tuple[int, str], list[str]] = {rec_key: b_nodes}
    probed_for_reconcile: list[dict[str, Any]] = []
    for skey, grp in sweep_groups.items():
        grp_c = grp[0]["concurrency"]
        grp_pdc, grp_nodes, s_tps, s_metrics = _summarize_trial_group(
            grp, concurrency=grp_c, label=f"repeated sweep trials for C={grp_c}"
        )
        pdc_by_key[skey] = grp_pdc
        nodes_by_key[skey] = grp_nodes
        probed_for_reconcile.append(
            {
                "concurrency": grp_c,
                "pool_config": dict(grp[0]["pool_config"]),
                "tok_s_per_unit": s_tps,
                "metrics": s_metrics,
            }
        )

    result = reconcile_sizing_in_s3(
        sizing_pred,
        abba_summary,
        probed_for_reconcile or None,
        sla_tiers=sla_tiers,
        tolerance_pct=tol,
    )
    if result["selection_method"] == "invalid_evidence":
        raise C.GateError(_G15, f"S3 selection evidence invalid: {result.get('reason')}")

    result["c_star_metrics"] = dict(b_metrics)
    result["trial_count"] = len(raw_trials)
    result["sweep_trial_count"] = len(raw_trials) - first_sweep
    result["workload_sha256"] = workload_sha
    result["workload"] = ref_workload
    result["trials"] = raw_trials
    result["candidate_commit_sha"] = candidate_sha
    if result["selected_concurrency"] is not None and result["selected_pool_config"] is not None:
        sel_key = _op_point_key(result["selected_concurrency"], result["selected_pool_config"])
        result["selected_physical_device_count"] = pdc_by_key.get(sel_key, c_star_pdc)
        result["selected_nodes"] = list(nodes_by_key.get(sel_key, b_nodes))
    else:
        result["selected_physical_device_count"] = c_star_pdc
        result["selected_nodes"] = list(b_nodes)

    result["baseline_comparison_mode"] = "candidate_only"
    return result


def evaluate_s3_selection(
    bundle_dir: Path,
    spec: Mapping[str, Any],
    loop_state: Mapping[str, Any],
    sizing_pred: Mapping[str, Any],
    abba_result: Mapping[str, Any],
    manifest: Mapping[str, Any],
) -> dict[str, Any]:
    """Single S3 raw-measurement verifier & operating-point selector shared by daemon and `s3_gate`."""
    return _evaluate_s3_selection_impl(
        Path(bundle_dir), spec, loop_state, sizing_pred, abba_result, manifest, from_disk=False
    )


def verify_s3_selection_bundle(
    bundle_dir: Path,
    spec: Mapping[str, Any],
    loop_state: Mapping[str, Any],
    *,
    round_id: int | None = None,
    attempt_id: int | None = None,
) -> dict[str, Any]:
    """Read-only S3 bundle verifier for daemon, sizing, `s3_gate`, and historical replay."""
    rp = Path(bundle_dir)
    if rp.is_symlink() or not rp.is_dir():
        raise C.GateError(_G15, f"s3_bundle directory missing or symlink: {rp}")
    sizing_pred = _load_obj_strict(
        rp.parent / "sizing_recommendation.json", "sizing_recommendation.json"
    )
    abba_result = _load_obj_strict(rp / "abba_verdict.json", "abba_verdict.json")
    manifest = _load_obj_strict(rp / "handoff_manifest.json", "handoff_manifest.json")
    return _evaluate_s3_selection_impl(
        rp,
        spec,
        loop_state,
        sizing_pred,
        abba_result,
        manifest,
        round_id=round_id,
        attempt_id=attempt_id,
        from_disk=True,
    )


def verified_bundle_scripts(bundle_dir: Path, manifest: Mapping[str, Any]) -> tuple[Path, Path]:
    """Resolve the same checksummed launch and client scripts for verification, audit and execution."""
    scripts = as_dict(manifest.get("scripts"))
    checksums = manifest.get("sha256_checksums")
    if not isinstance(checksums, dict):
        raise C.GateError(_G15, "handoff_manifest missing sha256_checksums")
    root = bundle_dir.resolve()
    verified = set()
    for name, digest in checksums.items():
        rel = Path(name)
        if rel.is_absolute() or ".." in rel.parts:
            raise C.GateError(_G15, f"handoff_manifest path escapes bundle: {name!r}")
        target = bundle_dir / rel
        if not target.is_file() or target.resolve() != root / rel:
            raise C.GateError(_G15, f"missing or symlinked bundle file: {name!r}")
        if not isinstance(digest, str) or _sha256(target) != digest.strip().lower():
            raise C.GateError(_G15, f"bundle checksum mismatch: {name!r}")
        verified.add(rel)

    paths_out = []
    for top, nested, default in C.HANDOFF_SCRIPTS:
        names = [v for v in (manifest.get(top), scripts.get(nested)) if v is not None]
        if any(not isinstance(n, str) or not n.strip() for n in names):
            raise C.GateError(_G15, f"invalid handoff_manifest script: {top}")
        choices = {Path(n.strip()) for n in names} or {Path(default)}
        if len(choices) != 1:
            raise C.GateError(_G15, f"handoff_manifest script conflict: {top} vs scripts.{nested}")
        rel = choices.pop()
        if rel not in verified:
            raise C.GateError(_G15, f"handoff_manifest missing checksum for {rel}")
        paths_out.append(bundle_dir / rel)
    return paths_out[0], paths_out[1]


def _verify_s3_manifest_and_scripts(rp: Path, v: list[str]) -> tuple[dict[str, Any], str]:
    accuracy = rp / "full_accuracy.jsonl"
    if accuracy.is_symlink() or not accuracy.is_file():
        v.append("s3_bundle missing required file: full_accuracy.jsonl")
    hm, commit_c = {}, ""
    try:
        hm = _load_obj_strict(rp / "handoff_manifest.json", "handoff_manifest.json")
        commit_c = resolve_manifest_commit(hm)
        verified_bundle_scripts(rp, hm)
    except C.GateError as exc:
        v.append(exc.detail)
    return hm, commit_c


def _verify_s3_single_task(
    rp: Path,
    tid: str,
    approved_set: set[str],
    wt: Mapping[str, dict[str, Any]],
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    cp: Path,
    v: list[str],
) -> tuple[bool, bool, str | None]:
    if tid not in wt:
        v.append(f"merged task {tid!r} not in wave_manifest.json")
    elif tid not in approved_set:
        v.append(f"merged task {tid!r} not approved for S3")
    elif not (mdir := rp.parent / "module_runs" / tid).is_dir():
        v.append(f"merged task {tid!r} missing module_runs/{tid}")
    elif not (mres := _verify_module_bench(mdir, spec, loop_state, cp)).passed:
        v.append(f"merged task {tid!r} failed module: {'; '.join(mres.violations)}")
        if not mres.activation_ok:
            return False, True, _G13
        if not mres.accuracy_ok:
            return True, False, _G14
    return True, True, None


def _verify_s3_merged_tasks(
    rp: Path,
    hm: Mapping[str, Any],
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    cp: Path,
    v: list[str],
) -> tuple[dict[str, Any] | None, list[str], list[str], bool, bool, str | None]:
    mraw = hm.get("merged_task_ids")
    ok_m = isinstance(mraw, list) and all(isinstance(x, str) and x.strip() for x in mraw)
    mids = [x.strip() for x in mraw] if ok_m else []
    wpath = rp.parent / "wave_manifest.json"
    if not wpath.is_file():
        v.append(f"missing required wave_manifest.json: {wpath}")
        return None, [], mids, True, True, _G15
    wm, werr = _load_obj(wpath)
    if werr is not None or wm is None:
        v.append(f"invalid wave_manifest.json: {werr}")
        return None, [], mids, True, True, _G15
    if not ok_m:
        v.append("handoff_manifest.merged_task_ids must be list[non-empty str]")
    elif len(set(mids)) != len(mids):
        v.append("handoff_manifest.merged_task_ids has duplicate task_ids")
    try:
        exp_app = resolve_approved_task_ids(wm)
    except C.GateError as exc:
        v.append(f"invalid wave_manifest.json approval: {exc.detail}")
        return wm, [], mids, True, True, _G15
    if not exp_app:
        v.append("wave_manifest.json has no approved task_ids for S3")
    if not mids:
        v.append("handoff_manifest.merged_task_ids must be non-empty")
    if set(mids) != set(exp_app):
        miss, extra = sorted(set(exp_app) - set(mids)), sorted(set(mids) - set(exp_app))
        v.append(f"merged_task_ids mismatch: missing={miss}, extra={extra}")
    wt, app_set = _task_map(wm), set(exp_app)
    act_ok, acc_ok, gate = True, True, None
    for tid in mids:
        t_act, t_acc, t_gate = _verify_s3_single_task(rp, tid, app_set, wt, spec, loop_state, cp, v)
        act_ok, acc_ok, gate = act_ok and t_act, acc_ok and t_acc, gate or t_gate
    return wm, exp_app, mids, act_ok, acc_ok, gate


def measurement_matches(key: str, reported: Any, verified: Any) -> bool:
    """Compare a reported value with its replay, independently of the C* selection tolerance."""
    if isinstance(verified, float):
        abs_tol = 1e-3 if key.endswith("_pct") else 1e-4
        return _num(reported) and math.isclose(reported, verified, rel_tol=1e-4, abs_tol=abs_tol)
    return type(reported) is type(verified) and C.json_equal(reported, verified)


def _verify_s3_derived_verdict(
    abba: Mapping[str, Any],
    hm: Mapping[str, Any],
    rec: Mapping[str, Any],
    v: list[str],
) -> None:
    lop = as_dict(hm.get("locked_operating_point"))
    if not isinstance(lop.get("pool_config"), Mapping):
        v.append("handoff_manifest missing locked_operating_point.pool_config mapping")
    locked_c = _strict_pos_int(lop.get("candidate_concurrency"))
    if locked_c != rec["selected_concurrency"]:
        v.append(
            f"handoff_manifest locked candidate_concurrency={locked_c!r} != "
            f"selected={rec['selected_concurrency']!r}"
        )
    try:
        locked_pool = _normalize_pool_strict(
            lop.get("pool_config"), "handoff_manifest.locked_operating_point.pool_config"
        )
    except C.GateError as exc:
        v.append(exc.detail)
    else:
        if not C.json_equal(locked_pool, rec["selected_pool_config"]):
            v.append(
                f"handoff_manifest locked pool_config={locked_pool!r} != "
                f"selected={rec['selected_pool_config']!r}"
            )
    if (hsel := lop.get("selection_method")) is not None and (
        str(hsel).strip().lower() != rec["selection_method"]
    ):
        v.append(f"handoff_manifest selection_method={hsel!r} != {rec['selection_method']!r}")
    if (lgpus := lop.get("used_gpus")) is not None and _strict_pos_int(lgpus) != rec[
        "selected_physical_device_count"
    ]:
        v.append(
            f"handoff_manifest locked used_gpus={lgpus!r} != "
            f"selected={rec['selected_physical_device_count']!r}"
        )
    if (
        (lnodes := deployment_nodes(lop))
        and rec.get("selected_nodes")
        and lnodes != rec["selected_nodes"]
    ):
        v.append(f"handoff_manifest locked nodes={lnodes!r} != selected={rec['selected_nodes']!r}")

    if "passed" in abba and abba["passed"] is not True:
        v.append(f"abba_verdict.passed={abba['passed']!r} != True")
    if "verdict" in abba and str(abba["verdict"]).strip().upper() in {"FAIL", "REJECT"}:
        v.append(f"abba_verdict.verdict={abba['verdict']!r} rejected")
    if "selection_method" in abba and (
        str(abba["selection_method"]).strip().lower() != rec["selection_method"]
    ):
        v.append(
            f"abba_verdict.selection_method={abba['selection_method']!r} != "
            f"{rec['selection_method']!r}"
        )
    for key in (
        "abba_verified",
        "sweep_triggered",
        "selected_concurrency",
        "recommended_concurrency",
        "predicted_tok_s_per_unit",
        "observed_at_c_star_tok_s_per_unit",
        "selected_tok_s_per_unit",
        "signed_error_pct",
        "sizing_error_pct",
    ):
        if key in abba and not measurement_matches(key, abba[key], rec[key]):
            v.append(f"abba_verdict.{key}={abba[key]!r} != recomputed {rec[key]!r}")

    for pkey, allow_rec in (("selected_pool_config", False), ("pool_config", True)):
        if pkey not in abba:
            continue
        try:
            norm_p = _normalize_pool_strict(abba[pkey], f"abba_verdict.{pkey}")
        except C.GateError as exc:
            v.append(exc.detail)
        else:
            ok_sel = C.json_equal(norm_p, rec["selected_pool_config"])
            ok_rec = (
                allow_rec
                and "selected_pool_config" in abba
                and C.json_equal(norm_p, rec["recommended_pool_config"])
            )
            if not (ok_sel or ok_rec):
                v.append(f"abba_verdict.{pkey}={norm_p!r} != {rec['selected_pool_config']!r}")

    if "measured_tok_s_per_unit" in abba:
        measured = abba["measured_tok_s_per_unit"]
        observed = rec["observed_at_c_star_tok_s_per_unit"]
        if not measurement_matches("measured_tok_s_per_unit", measured, observed):
            v.append(f"abba_verdict.measured_tok_s_per_unit={measured!r} != C* {observed!r}")
    for key in ("baseline_tok_s_per_unit", "gain_pct", "relative_gain_pct"):
        if key not in abba:
            continue
        if not rec["abba_verified"]:
            if abba[key] is not None:
                v.append(f"candidate-only abba_verdict must not report relative field {key!r}")
            continue
        expected = rec["gain_pct" if key == "relative_gain_pct" else key]
        if not measurement_matches(key, abba[key], expected):
            v.append(f"abba_verdict.{key}={abba[key]!r} != recomputed {expected!r}")
    v.extend(_chk_mismatch_conc(dict(abba)))


def _verify_s3_selection(
    rp: Path,
    hm: Mapping[str, Any],
    spec: Mapping[str, Any],
    loop_state: Mapping[str, Any],
    v: list[str],
    metrics: dict[str, float],
) -> tuple[dict[str, Any], dict[str, Any] | None, str | None]:
    abba_raw, _ = _load_obj(rp / "abba_verdict.json")
    abba = abba_raw if isinstance(abba_raw, dict) else {}
    try:
        rec = verify_s3_selection_bundle(rp, spec, loop_state)
    except C.GateError as exc:
        v.append(exc.detail)
        return abba, None, exc.gate_code

    gate: str | None = None
    if not rec["ok"]:
        v.append(f"S3 selection failed ({rec.get('reason')})")
        gate = _G15
    else:
        v_before = len(v)
        _verify_s3_derived_verdict(abba, hm, rec, v)
        if len(v) > v_before:
            gate = _G15
    metrics["tok_s_per_unit"] = float(rec["selected_tok_s_per_unit"])
    metrics["candidate_tok_s_per_unit"] = float(rec["selected_tok_s_per_unit"])
    if rec["observed_at_c_star_tok_s_per_unit"] is not None:
        metrics["observed_at_c_star_tok_s_per_unit"] = float(
            rec["observed_at_c_star_tok_s_per_unit"]
        )
    for mk, mv in as_dict(rec.get("metrics")).items():
        if _num(mv):
            metrics.setdefault(str(mk), float(mv))
    if rec.get("abba_verified") is True:
        if _num(rec.get("baseline_tok_s_per_unit")):
            metrics["baseline_tok_s_per_unit"] = float(rec["baseline_tok_s_per_unit"])
        if _num(rec.get("gain_pct")):
            metrics["gain_pct"] = float(rec["gain_pct"])
    return abba, rec, gate


def _verify_s3_activation_proofs(
    rp: Path,
    hm: Mapping[str, Any],
    abba: Mapping[str, Any],
    wm: Mapping[str, Any] | None,
    merged_ids: Iterable[str],
    v: list[str],
) -> bool:
    proofs: list[tuple[dict[str, Any], bool]] = []
    seen_p: set[str] = set()

    def _add_p(src: Any, *, relocated: bool = False) -> None:
        if isinstance(src, Mapping):
            pl = src.get("activation_proofs")
            for ps in [src.get("activation_proof"), *(pl if isinstance(pl, list) else ())]:
                if isinstance(ps, dict):
                    k = json.dumps(ps, sort_keys=True, ensure_ascii=False)
                    if k not in seen_p:
                        seen_p.add(k)
                        proofs.append((ps, relocated))

    _add_p(hm)
    _add_p(abba)
    wt_map = _task_map(wm)
    for tid in merged_ids:
        wr_m, werr_m = _load_obj(rp.parent / "module_runs" / tid / "worker_result.json")
        wm_ps = (wt_map.get(tid) or {}).get("activation_proof")
        wr_ps = (
            wr_m.get("activation_proof") if (werr_m is None and isinstance(wr_m, dict)) else None
        )
        if merged_ps := _merge_activation_proof(wm_ps, wr_ps):
            _add_p({"activation_proof": merged_ps}, relocated=True)
    act_ok = True
    for pspec, relocated in proofs:
        if not (
            ares := verify_activation_proof(rp, pspec, allow_bundle_relocation=relocated)
        ).activated:
            act_ok = False
            v.append(ares.reason or "s3 activation_proof unmet")
    return act_ok


def verify_s3_merge(
    rp: Path, spec: dict[str, Any], loop_state: dict[str, Any], *, case_dir: Path
) -> tuple[dict[str, Any], C.BundleVerificationResult]:
    """Verify the merged build independently of the still-to-be-selected operating point."""
    v, metrics = [], {}
    hm, commit_c = _verify_s3_manifest_and_scripts(rp, v)
    wm, _, mids, act_ok, acc_ok, gate = _verify_s3_merged_tasks(
        rp, hm, spec, loop_state, case_dir, v
    )
    if not _verify_s3_activation_proofs(rp, hm, {}, wm, mids, v):
        act_ok, gate = False, gate or _G13
    acc = verify_accuracy_gates(rp, spec, loop_state, mode="s3_gate", case_dir=case_dir)
    if not acc.passed:
        if acc.gate_code == _G14:
            acc_ok = False
        gate = gate or acc.gate_code or _G14
        v.extend(acc.violations)
    else:
        metrics["accuracy_score"] = acc.cand_acc
    msp_p = rp / "merged_slice_profile.json"
    attempt = _resolve_frozen_attempt_entry(rp, loop_state)
    frozen = attempt[1] if attempt else {}
    if msp_p.is_symlink():
        v.append("s3_bundle/merged_slice_profile.json must not be a symlink")
    elif "merged_slice_profile_sha256" in frozen or msp_p.exists():
        if "merged_slice_profile_sha256" in frozen:
            try:
                verify_frozen_artifact(frozen, "merged_slice_profile_sha256", msp_p)
            except C.GateError as exc:
                v.append(exc.detail)
        msp_doc, msp_err = _load_obj(msp_p)
        if msp_err or not isinstance(msp_doc, Mapping) or not msp_doc:
            v.append(f"invalid s3_bundle/merged_slice_profile.json: {msp_err or 'empty object'}")
        elif (
            commit_c
            and isinstance(m_sha := msp_doc.get("commit_sha"), str)
            and m_sha.strip().lower() != commit_c.lower()
        ):
            v.append(f"merged_slice_profile commit_sha={m_sha!r} != merged commit_c={commit_c!r}")
    return hm, _bres(v, gate or _G15, commit_c, m=metrics, act=act_ok, acc=acc_ok)


def _verify_s3_gate(
    rp: Path, spec: dict[str, Any], loop_state: dict[str, Any], cp: Path
) -> C.BundleVerificationResult:
    hm, merge = verify_s3_merge(rp, spec, loop_state, case_dir=cp)
    v, metrics, gate = merge.violations, merge.metrics, merge.gate_code
    abba, rec, sel_gate = _verify_s3_selection(rp, hm, spec, loop_state, v, metrics)
    if sel_gate is not None:
        gate = gate or sel_gate
    if rec is not None and rec.get("selected_pool_config") is not None:
        sel_src: dict[str, Any] = {
            "physical_device_count": rec["selected_physical_device_count"],
            "pool_config": rec["selected_pool_config"],
        }
        if rec.get("selected_nodes"):
            sel_src["nodes"] = rec["selected_nodes"]
        exp_dev = resolve_used_device_count(
            spec, formal_deployment_spec(hm), runtime_sources=(sel_src,), violations=v
        )
    else:
        exp_dev = resolve_used_device_count(spec, hm, violations=v)
    act_ok = merge.activation_ok
    if not _verify_s3_activation_proofs(rp, {}, abba, None, (), v):
        act_ok, gate = False, gate or _G13
    return _bres(
        v,
        gate or _G15,
        merge.commit_c,
        exp_dev,
        metrics,
        act=act_ok,
        acc=merge.accuracy_ok,
        workload=rec["workload"] if rec is not None else {},
    )


def _audited_client_raw_files(rp: Path) -> set[str] | None:
    """When `audit_receipt.json` has a non-empty `files_sha256`, scope `client_raw/` scoring inputs."""
    ap = rp / "audit_receipt.json"
    if not ap.is_file():
        return None
    rdata, rerr = _load_obj(ap)
    if rerr is not None or rdata is None:
        return None
    fsha = rdata.get("files_sha256")
    if not isinstance(fsha, dict) or not fsha:
        return None
    out: set[str] = set()
    for k in fsha:
        if not isinstance(k, str) or not (s := k.strip().replace("\\", "/")):
            continue
        norm = Path(s).as_posix()
        if norm.startswith("client_raw/"):
            rel = norm[len("client_raw/") :]
            if rel and rel != ".":
                out.add(rel)
    return out


def verify_formal_measurement_only(
    run_dir: Path,
    spec: dict[str, Any],
    *,
    expected_run_id: str | None = None,
    selection: C.BundleVerificationResult | None = None,
    locked_point: Mapping[str, Any] | None = None,
    loop_state: Mapping[str, Any] | None = None,
) -> C.BundleVerificationResult:
    """Verify formal benchmark raw measurement & contract (scoping `client_raw/` to audited files if present)."""
    rp = Path(run_dir)
    v, commit_c = [], ""
    meta, merr = _load_obj(rp / "meta_and_git.json")
    if merr is None and meta is not None:
        commit_c = _req_hex40(meta, "commit_c commit_sha", "meta_and_git.json commit_c", v)
    else:
        v.append(f"missing/invalid meta_and_git.json: {merr}")
    run_inv = _load_obj(rp / "run_invocation.json")[0]
    cache_z = _load_obj(rp / "pre_score_cache_zero.json")[0]
    fres = verify_formal_contract(
        None, cache_z, spec, run_invocation=run_inv, meta_data=meta, run_dir=rp
    )
    exp_dev = fres.physical_device_count
    v.extend(fres.violations)
    if selection is not None:
        _chk_eq(commit_c.lower(), selection.commit_c.lower(), "formal commit differs from S3", v)
        _chk_eq(exp_dev, selection.physical_device_count, "formal device count differs from S3", v)
        invocation = as_dict(run_inv)
        if not expected_run_id or invocation.get("run_id") != expected_run_id:
            v.append("run_invocation.json does not identify this formal window")
        point = as_dict(locked_point)
        if fres.metrics.get("concurrency") != point.get("candidate_concurrency"):
            v.append("formal concurrency differs from S3 locked_operating_point")
        for doc in (invocation, as_dict(meta)):
            _chk_eq(doc.get("run_id"), expected_run_id, "formal run_id mismatch", v)
            _chk_eq(doc.get("commit_c"), commit_c, "formal commit_c mismatch", v)
            pool = _resolve_locked_pool(doc)
            if pool is not None and not C.json_equal(pool, point.get("pool_config")):
                v.append("formal pool_config differs from S3 locked_operating_point")
        diffs = (
            _diff_workload_maps(
                workload_without_window(selection.workload), workload_without_window(fres.workload)
            )
            if selection.workload
            else []
        )
        if diffs:
            v.append(f"formal export.workload differs from S3: {'; '.join(diffs)}")
    if loop_state is not None and (error := _baseline_workload_error(loop_state, fres.workload)):
        v.append(error)
    return _bres(v, _G15, commit_c, exp_dev, fres.metrics, workload=fres.workload)


def verify_bundle(
    run_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    mode: Literal["module_bench", "s3_gate", "formal_e2e"],
    case_dir: Path,
    leased_nodes: Sequence[str] | None = None,
) -> C.BundleVerificationResult:
    """Verify a run directory under `module_bench`, `s3_gate`, or `formal_e2e` mode."""
    rp, cp = Path(run_dir), Path(case_dir)
    if mode == "module_bench":
        return _verify_module_bench(rp, spec, loop_state, cp, leased_nodes=leased_nodes)
    if mode == "s3_gate":
        return _verify_s3_gate(rp, spec, loop_state, cp)
    if mode != "formal_e2e":
        raise ValueError(f"Unsupported verify_bundle mode: {mode!r}")
    # Standalone exports have no frozen attempt. Case S4 replays must use the same S3 as the daemon.
    attempt = _resolve_frozen_attempt_entry(rp, loop_state) if rp.name == "s4_run" else None
    if attempt:
        key, frozen = attempt
        selection = _verify_s3_gate(rp.parent / "s3_bundle", spec, loop_state, cp)
        if not selection.passed:
            return selection
        mres = verify_formal_measurement_only(
            rp,
            spec,
            expected_run_id=f"{cp.name}_{key}_s4",
            selection=selection,
            locked_point=frozen.get("locked_operating_point"),
        )
    else:
        mres = verify_formal_measurement_only(rp, spec)
    v, commit_c, exp_dev = list(mres.violations), mres.commit_c, mres.physical_device_count
    if error := _baseline_workload_error(loop_state, mres.workload):
        v.append(error)
    gate = _G15 if v else None
    if (rp / "audit_receipt.json").is_file():
        akw = {"expected_commit": commit_c or None, "require_receipt": True}
        ares = verify_audit_and_commit_binding(rp, **akw)
        if not ares.passed:
            v.extend(ares.violations)
            gate = gate or _G16
    return _bres(v, gate or _G15, commit_c, exp_dev, mres.metrics, workload=mres.workload)


def _iter_sla(tiers: Any) -> list[tuple[str, str, Any, str]]:
    def _r(m: Any, d: Mapping[str, Any]) -> tuple[str, str, Any, str]:
        op, u = str(d.get("op") or "lte").strip().lower(), str(d.get("unit") or "").strip().lower()
        return (str(m or "").strip().lower(), op, d.get("threshold"), u)

    rules: list[tuple[str, str, Any, str]] = []
    if isinstance(tiers, list):
        for t in tiers:
            rules.append(_r(t.get("metric"), t) if isinstance(t, Mapping) else ("", "", None, ""))
    elif isinstance(tiers, Mapping):
        if "threshold" in tiers and tiers.get("metric"):
            return [_r(tiers.get("metric"), tiers)]
        for k, val in tiers.items():
            if isinstance(val, Mapping):
                if "threshold" in val:
                    rules.append(_r(val.get("metric") or k, val))
                else:
                    rules.extend(_iter_sla(val))
            elif isinstance(val, list):
                rules.extend(_iter_sla(val))
            else:
                mk = str(k).strip().lower()
                op = "gte" if mk.startswith("min_") else "lte"
                nm = mk[4:] if mk.startswith(("max_", "min_")) else mk
                rules.append((nm, op, val, ""))
    return rules


def _inspect_sla_tiers(
    metrics: Mapping[str, Any], spec: Mapping[str, Any]
) -> tuple[bool, list[str], list[str]]:
    """Inspect SLA tiers: return `(passed, missing_or_invalid_reasons, violated_reasons)`."""

    def _su(name: str) -> tuple[str, str]:
        for s, u in _SLA_SUFS:
            if name.endswith(s) and len(name) > len(s):
                return name[: -len(s)], u
        return name, ""

    bench = as_dict(spec.get("benchmark"))
    tiers = bench["sla_tiers"] if bench.get("sla_tiers") is not None else spec.get("sla_tiers")
    if tiers is None:
        return True, [], []
    if not isinstance(tiers, (list, Mapping)):
        return False, [f"invalid sla_tiers specification: {type(tiers).__name__}"], []
    missing_or_invalid: list[str] = []
    violated: list[str] = []
    for rmet, op, thr_raw, exp_u in _iter_sla(tiers):
        if not rmet or not _num(thr_raw):
            missing_or_invalid.append(
                f"invalid SLA tier rule: metric={rmet!r}, threshold={thr_raw!r}"
            )
            continue
        stem, sufu = _su(rmet)
        eu, pct, base = exp_u or sufu, "", stem
        if stem in {"error_rate", "request_error_rate"} or stem.endswith("_error_rate"):
            kind, stem, eu = "ratio", "error_rate", eu or "ratio"
        else:
            m = re.match(r"^(.+?)_(p\d+|min|max|avg|mean|median)$", stem)
            if m and (m.group(1) in _SLA_LAT_PFX or "latency" in m.group(1)):
                base, p = m.group(1), m.group(2)
                pct = "" if p in {"avg", "mean"} else ("p50" if p == "median" else p)
            if base in _SLA_LAT_PFX:
                kind, stem, eu = "latency", _SLA_LAT_PFX[base], eu or "ms"
            elif "latency" in base or eu in TIME_TO_MS:
                kind, stem, eu = "latency", base, eu or "ms"
            else:
                kind = "ratio" if eu in RATIO_TO_FRAC else "other"
        thr, obs = float(thr_raw), None
        if kind == "latency":
            if eu not in TIME_TO_MS:
                missing_or_invalid.append(f"unknown SLA latency unit {eu!r} for {rmet!r}")
                continue
            thr *= TIME_TO_MS[eu]
            bkeys = [f"{b}_{pct}" if pct else b for b in _SLA_LAT.get(stem, (stem,))]
            cands = [(f"{f}{s}", sc) for f in bkeys for s, sc in _LAT_SCALE]
            cands.append((rmet, TIME_TO_MS.get(_su(rmet)[1], 1.0)))
        elif kind == "ratio":
            if eu not in RATIO_TO_FRAC:
                missing_or_invalid.append(f"unknown SLA ratio unit {eu!r} for {rmet!r}")
                continue
            thr *= RATIO_TO_FRAC[eu]
            rk = (
                ("error_rate", "request_error_rate", rmet) if stem == "error_rate" else (stem, rmet)
            )
            cands = [(k, RATIO_TO_FRAC.get(_su(k)[1], 1.0)) for k in rk]
        else:
            cands = [(k, 1.0) for k in (rmet, stem)]
        for k, sc in cands:
            if k in metrics:
                obs = float(metrics[k]) * sc if _num(metrics[k]) else None
                break
        if obs is None or not _num(obs):
            missing_or_invalid.append(f"missing or non-finite SLA metric for {rmet!r}")
            continue
        cl = math.isclose(obs, thr, rel_tol=1e-9, abs_tol=1e-9)
        cm = {"<": obs < thr and not cl, "<=": obs <= thr or cl, ">": obs > thr and not cl}
        cm[">="], cm["=="] = obs >= thr or cl, cl
        norm_op = _SLA_OP_A.get(op, op)
        if norm_op not in cm:
            missing_or_invalid.append(f"unsupported SLA operator {op!r} for {rmet!r}")
            continue
        if not cm[norm_op]:
            violated.append(f"SLA violated for {rmet!r}: observed={obs} not {norm_op} {thr}")
    return (not missing_or_invalid and not violated), missing_or_invalid, violated


def evaluate_sla_tiers(metrics: Mapping[str, Any], spec: Mapping[str, Any]) -> bool:
    """Single-source SLA evaluator with canonical unit conversion and fail-closed missing metrics."""
    return _inspect_sla_tiers(metrics, spec)[0]
