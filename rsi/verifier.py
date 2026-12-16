"""Three-mode bundle verifier: activation proof (G13), accuracy/tau (G14), formal (G15), audit (G16)."""

from __future__ import annotations

import contextlib
import hashlib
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
from rsi.adapters.aiperf import RATIO_TO_FRAC, TIME_TO_MS, as_dict, parse_aiperf_export, toks, words
from rsi.adapters.aiperf import is_number as _num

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
_EXCL_ST = words("SHELVED DROPPED REJECTED FAILED TIMED_OUT")
_EXPLICIT_APPR_ST = words("APPROVED_FOR_S3 APPROVED")
_COMPAT_PASS_ST = words("PASSED PASS")
_AS1 = "concurrency selected_concurrency recommended_concurrency measured_concurrency"
_AS2 = "observed_concurrency baseline_optimal_concurrency baseline_compared_concurrency"
_AS3 = "candidate_concurrency sizing_error_pct gain_pct relative_gain_pct sigma"
_ABBA_SKIP = words(f"{_AS1} {_AS2} {_AS3} accuracy_score round attempt")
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
_SL_S += "itl:itl inter_token_latency inter_chunk_latency;"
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


def compute_zlib_ratio(text: str) -> float:
    """Return compressed/raw UTF-8 byte ratio (1.0 for empty text)."""
    raw = text.encode("utf-8")
    return (len(zlib.compress(raw, level=6)) / len(raw)) if raw else 1.0


def _sha256(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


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
    return C.BundleVerificationResult(not v, None if not v else g, cc, dev, m or {}, act, acc, v)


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
    run_dir: Path | dict[str, Any], proof_spec: dict[str, Any] | None = None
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
        if (wm_t := _load_wave_task(rp)) and wm_t.get("activation_proof") is not None:
            proof_spec = wm_t["activation_proof"]
        else:
            wr, err = _load_obj(rp / "worker_result.json")
            if err is not None or wr is None:
                return _act(False, rsn=f"Missing proof_spec & worker_result.json: {err}")
            proof_spec = wr.get("activation_proof")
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
    tfile, key = (None, loc.strip())
    if "::" in loc:
        tf_s, key = (x.strip() for x in loc.split("::", 1))
        tfile = rp / tf_s
    obs: Any = None
    if ptype == "log_marker":
        ok_t = tfile is not None and tfile.is_file() and _is_allowed_ev(tfile, rp)
        blobs = ([_read_text(tfile)] if ok_t else []) if tfile is not None else tblobs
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


def evaluate_gold_correct(record: dict[str, Any], gold_answer: Any) -> bool:
    """Evaluate a record's predicted answer or final response line against `gold_answer`."""

    def _norm(val: Any) -> str:
        return re.sub(r"\s+", " ", str(val).strip()).rstrip(".。").strip().lower()

    if gold_answer is None or not (gn := _norm(gold_answer)):
        return False
    for pk in ("predicted_answer", "answer", "prediction"):
        if record.get(pk) is not None and (ps := str(record[pk]).strip()):
            return _norm(ps) == gn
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


def verify_paired_accuracy(
    cand_jsonl: Path,
    frozen_base_jsonl: Path | None,
    subset_lock: dict[str, Any],
    accuracy_policy: dict[str, Any],
    *,
    is_full: bool,
    requires_natural_tau: bool = False,
) -> C.AccuracyGateResult:
    """Verify paired accuracy against `frozen_base.jsonl` or Gold Labels when `NOT_RUNNABLE`."""
    emode = "gold_labels_not_runnable" if frozen_base_jsonl is None else "paired_vs_frozen_base"
    crecs, cerrs = _load_jsonl(Path(cand_jsonl))
    if cerrs:
        return _acc(emode, cerrs)
    lock, pol = subset_lock or {}, accuracy_policy or {}
    gold, long_ids, exp_ids = {}, set(), set()
    l_thr = int(lock.get("long_context_threshold", 0) or 0)

    def _is_l(r: dict[str, Any]) -> bool:
        ct = r.get("context_tokens")
        return r.get("is_long_context") is True or (l_thr > 0 and _num(ct) and float(ct) >= l_thr)

    for gk in toks("gold_labels gold_answers expected_answers answers"):
        for k, val in as_dict(lock.get(gk)).items():
            if val is not None:
                gold.setdefault(str(k), val)
    qs = lock.get("questions") if isinstance(lock.get("questions"), list) else []
    aks = toks("expected_answer gold_label gold_answer answer")
    for q in qs:
        if isinstance(q, dict) and (qid := _qid(q)):
            if (gv := next((q[ak] for ak in aks if q.get(ak) is not None), None)) is not None:
                gold.setdefault(qid, gv)
            if _is_l(q):
                long_ids.add(qid)
    for lk in ("long_context_question_ids", "long_context_ids"):
        if isinstance(rl := lock.get(lk), list):
            long_ids.update(str(x) for x in rl)
    fk = "full_question_ids full_subset_ids"
    mk = "min_question_ids min_subset_ids smoke_subset_ids"
    for k in toks(f"{fk if is_full else mk} question_ids"):
        if isinstance(seq := lock.get(k), list) and seq:
            exp_ids = {str(x) for x in seq}
            break
    if not exp_ids and qs:
        for q in qs:
            qid = _qid(q) if isinstance(q, dict) else (str(q) if isinstance(q, (str, int)) else "")
            if qid:
                exp_ids.add(qid)
    exp_ids = exp_ids or set(gold)
    min_dec = int(_fnum((pol, lock), "min_decode_tokens", 2.0) or 2)
    z_thr = float(_fnum((pol, lock), "zlib_ratio_threshold", DEFAULT_ZLIB_RATIO_THRESHOLD) or 0.25)
    z_min_b = int(_fnum((pol, lock), "zlib_min_bytes", float(DEFAULT_ZLIB_MIN_BYTES)) or 128)
    z_max_tot = float(_fnum((pol, lock), "zlib_max_total_ratio max_zlib_total_ratio", 0.01) or 0.01)

    def _rep(r: dict[str, Any]) -> bool:
        if isinstance(exp := r.get("is_repetition"), bool):
            return exp
        txt = r.get("response_text")
        nb = len(txt.encode("utf-8")) if isinstance(txt, str) else 0
        if _num(zr := r.get("zlib_ratio")):
            return (float(zr) < z_thr) if (nb == 0 or nb >= z_min_b) else False
        return isinstance(txt, str) and nb >= z_min_b and compute_zlib_ratio(txt) < z_thr

    v, cmap = [], {}
    for rec in crecs:
        if not (qid := _qid(rec)):
            v.append("candidate record missing question_id")
        elif qid in cmap:
            v.append(f"duplicate candidate question_id: {qid}")
        else:
            cmap[qid] = rec
            if _is_l(rec):
                long_ids.add(qid)
    if exp_ids and (miss := sorted(exp_ids - set(cmap))):
        v.append(f"candidate missing {len(miss)} locked question(s): {miss[:5]}")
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
    z_tot = (sum(crep.values()) / ntot) if ntot else 0.0
    if z_tot >= z_max_tot:
        v.append(f"total zlib repetition ratio {z_tot:.4f} >= {z_max_tot:.4f}")
    taus: list[float] = []
    for r in cmap.values():
        if r.get("ignore_eos") is not False:
            continue
        t = _fnum((r,), "natural_tau tau avg_accept_len mean_accepted_tokens")
        ps = r.get("accepted_tokens_per_step")
        if t is None:
            ns = [float(x) for x in ps if _num(x)] if isinstance(ps, list) else []
            t = float(ps) if _num(ps) else (sum(ns) / len(ns) if ns else None)
        if t is not None:
            taus.append(t)
    nat_tau = (sum(taus) / len(taus)) if taus else None
    if requires_natural_tau:
        if not any(r.get("ignore_eos") is False for r in cmap.values()) or nat_tau is None:
            v.append("requires_natural_tau=True but lacks ignore_eos=False tau records")
        elif _num(mt := pol.get("min_natural_tau")) and nat_tau < float(mt):
            v.append(f"natural_tau {nat_tau:.4f} < {float(mt):.4f}")
        elif nat_tau <= 0.0:
            v.append(f"natural_tau must be > 0, got {nat_tau:.4f}")
    ckw = {"zlib_total_ratio": z_tot, "min_decode_ok": not short, "natural_tau": nat_tau}
    if frozen_base_jsonl is None:
        hits = sum(_resolve_ok(r, q, gold, v, "candidate") for q, r in cmap.items())
        c_acc = hits / ntot if ntot else 0.0
        if not ntot:
            v.append("no valid candidate records for gold-label eval")
        min_g = _fnum((pol, lock), "min_gold_accuracy min_objective_score min_absolute_accuracy")
        if min_g is not None and c_acc < min_g - 1e-12:
            v.append(f"gold accuracy {c_acc:.4f} < {min_g:.4f}")
        return _acc(emode, v, base_acc=None, cand_acc=c_acc, **ckw)
    brecs, berrs = _load_jsonl(Path(frozen_base_jsonl))
    if berrs:
        return _acc(emode, v + berrs, **ckw)
    bmap = {qid: rec for rec in brecs if (qid := _qid(rec))}
    long_ids.update(q for q, rec in bmap.items() if _is_l(rec))
    paired = sorted(set(cmap) & set(bmap))
    if not paired:
        return _acc(emode, v + ["no paired question_id overlap with frozen_base"], **ckw)
    if is_full and (mb := sorted(set(bmap) - set(cmap))):
        v.append(f"full accuracy missing {len(mb)} frozen_base question(s): {mb[:5]}")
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
    bk = toks("ok zero_verified all_instances_idle cache_metric_observed")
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
        for k in ("ok", "is_idle", "cache_metric_observed"):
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


def _exp_devs(spec: dict[str, Any]) -> int:
    t = as_dict(spec.get("target"))
    if (pdc := _pos_int(t.get("physical_device_count"))) is not None:
        return pdc
    n, p = _pos_int(t.get("node_count")), _pos_int(t.get("devices_per_node"))
    return (n * p) if (n and p) else 0


def _flat_maps(items: Sequence[Any]) -> list[Mapping[str, Any]]:
    out: list[Mapping[str, Any]] = []
    sub_ks = (
        "locked_operating_point",
        "operating_point",
        "selected_operating_point",
        "recommended_operating_point",
        "performance_summary",
    )
    for s in items:
        if isinstance(s, Mapping):
            out.append(s)
            for k in sub_ks:
                if isinstance(sub := s.get(k), Mapping):
                    out.append(sub)
    return out


_POOL_EXTRA_KEYS = ("p_gpus", "prefill_gpus", "d_gpus", "decode_gpus", "replica_count", "replicas")


def _pool_gpu_bounds(pool: Mapping[str, Any] | None) -> tuple[int | None, int | None]:
    if not isinstance(pool, Mapping) or not pool:
        return None, None
    norm = _norm_pool_map(pool)
    pg = _pos_int(norm.get("p_gpus") or norm.get("prefill_gpus"))
    dg = _pos_int(norm.get("d_gpus") or norm.get("decode_gpus"))
    if pg is not None or dg is not None:
        full_pd = (pg + dg) if (pg is not None and dg is not None) else None
        min_pd = (pg or 0) + (dg or 0)
        return full_pd, (min_pd if min_pd > 0 else None)
    tp, ep = _pos_int(norm.get("tp")), _pos_int(norm.get("ep"))
    if tp is None and ep is None:
        return None, None
    pp = _pos_int(norm.get("pp")) or 1
    rep = _pos_int(norm.get("replicas") or norm.get("replica_count")) or 1
    return None, max(tp or 1, ep or 1) * pp * rep


def _extract_pools_from_maps(maps: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for m in maps:
        cands, _ = _extract_all_pool_candidates(m, extra_keys=_POOL_EXTRA_KEYS)
        out.extend(cmap for _, cmap, _ in cands if cmap)
        if isinstance(lpc := m.get("locked_pool_config"), Mapping) and lpc:
            out.append(_norm_pool_map(lpc))
    if (env_pc := _resolve_locked_pool(*maps)) is not None:
        out.append(_norm_pool_map(env_pc))
    return out


def _extract_nodes_list(*sources: Any) -> list[str]:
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


def resolve_used_device_count(
    spec: Mapping[str, Any],
    *sources: Any,
    allowed_nodes: Sequence[str] | None = None,
    max_gpus: int | None = None,
    runtime_sources: Sequence[Any] = (),
    violations: list[str] | None = None,
) -> int:
    """Single-source denominator enforcing `min_topology_gpus <= used_gpus <= allowed_cap_gpus`."""
    spec_d = dict(spec) if isinstance(spec, Mapping) else {}
    pool_max = _exp_devs(spec_d)
    ceil_gpus = max_gpus if (isinstance(max_gpus, int) and max_gpus > 0) else pool_max
    t, cl = as_dict(spec_d.get("target")), as_dict(spec_d.get("cluster"))
    dpn = _pos_int(t.get("devices_per_node")) or _pos_int(cl.get("devices_per_node"))
    if dpn is None:
        nc = _pos_int(t.get("node_count")) or _pos_int(cl.get("node_count"))
        dpn = (pool_max // nc) if (nc and pool_max >= nc and pool_max % nc == 0) else 1
    raw_al = (
        allowed_nodes
        if allowed_nodes is not None
        else (t.get("allowed_nodes") or cl.get("allowed_nodes") or ())
    )
    allowed_pool = [str(n).strip() for n in raw_al if isinstance(n, str) and str(n).strip()]

    decl_maps, rt_maps = _flat_maps(sources), _flat_maps(runtime_sources)
    rt_nodes, decl_nodes = _extract_nodes_list(*rt_maps), _extract_nodes_list(*decl_maps)
    used_nodes = rt_nodes or decl_nodes
    if allowed_pool:
        allowed_set = set(allowed_pool)
        for label, nlist in (("runtime", rt_nodes), ("declared", decl_nodes)):
            if (bad_n := [n for n in nlist if n not in allowed_set]) and violations is not None:
                violations.append(f"{label} used nodes outside allowed ceiling: {bad_n}")
                break

    req_nc = _fpos(decl_maps, "used_node_count node_count_requested")
    node_cap = (
        len(used_nodes) * dpn
        if used_nodes
        else (int(req_nc) * dpn if req_nc is not None else ceil_gpus)
    )
    cap = min((x for x in (node_cap, ceil_gpus) if x > 0), default=0)

    rt_pools, decl_pools = _extract_pools_from_maps(rt_maps), _extract_pools_from_maps(decl_maps)
    rt_bounds = [_pool_gpu_bounds(pc) for pc in rt_pools]
    decl_bounds = [_pool_gpu_bounds(pc) for pc in decl_pools]
    min_cands = [b for _, b in (*rt_bounds, *decl_bounds) if b is not None]
    for src in runtime_sources:
        eps = (
            src
            if isinstance(src, list)
            else (
                src.get("endpoints") or src.get("instances") if isinstance(src, Mapping) else None
            )
        )
        if isinstance(eps, list):
            ep_mins = [
                b
                for it in eps
                if isinstance(it, Mapping)
                and (
                    b := max(
                        (
                            mb
                            for pc in _extract_pools_from_maps([it])
                            if (mb := _pool_gpu_bounds(pc)[1]) is not None
                        ),
                        default=None,
                    )
                )
                is not None
            ]
            if ep_mins:
                min_cands.append(sum(ep_mins))
    min_req = max(min_cands, default=None)

    rt_pd = next((f for f, _ in rt_bounds if f is not None), None)
    decl_pd = next((f for f, _ in decl_bounds if f is not None), None)
    rt_u = (
        int(f)
        if (f := _fpos(rt_maps, "used_gpus deployed_gpus physical_device_count")) is not None
        else None
    )
    decl_u = (
        int(f)
        if (f := _fpos(decl_maps, "used_gpus deployed_gpus physical_device_count_bench"))
        is not None
        else None
    )

    exact_totals = [
        (lbl, val)
        for lbl, val in (
            ("runtime_used_gpus", rt_u),
            ("declared_used_gpus", decl_u),
            ("runtime_p_plus_d", rt_pd),
            ("declared_p_plus_d", decl_pd),
        )
        if val is not None
    ]
    if len({val for _, val in exact_totals}) > 1 and violations is not None:
        desc = ", ".join(f"{lbl}={val}" for lbl, val in exact_totals)
        violations.append(f"conflicting exact GPU totals: {desc}")
    eff = next(
        (
            x
            for x in (
                rt_pd,
                rt_u,
                decl_pd,
                decl_u,
                node_cap if (used_nodes or req_nc is not None) else None,
                ceil_gpus,
            )
            if x is not None and x > 0
        ),
        ceil_gpus,
    )
    checked = [x for x in (eff, rt_u, decl_u, rt_pd, decl_pd) if x is not None]
    if min_req is not None and (low_v := min(checked)) < min_req and violations is not None:
        violations.append(f"used GPUs ({low_v}) < deployed topology GPUs ({min_req})")
    if cap > 0 and (high_v := max(checked)) > cap and violations is not None:
        violations.append(f"used GPUs ({high_v}) exceeds allowed capacity ({cap})")
    return eff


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


def _pool_vals_equal(a: Any, b: Any) -> bool:
    if isinstance(a, bool) is not isinstance(b, bool):
        return False
    if isinstance(a, Mapping) and isinstance(b, Mapping):
        return set(a.keys()) == set(b.keys()) and all(_pool_vals_equal(a[k], b[k]) for k in a)
    return a == b


def _norm_pool_val(val: Any, *, conflicts: list[str] | None = None, prefix: str = "") -> Any:
    if isinstance(val, bool):
        return val
    if _num(val):
        f = float(val)
        return int(f) if f.is_integer() else f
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
            if not _pool_vals_equal(out[nk], nv) and conflicts is not None:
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
                if not _pool_vals_equal(prev_val, val):
                    conflicts.append(
                        f"conflicting pool_config key {k!r}: "
                        f"{prev_lbl}={prev_val!r} vs {label}={val!r}"
                    )
            else:
                seen_keys[k] = (label, val)
        if explicit:
            if first_explicit is None:
                first_explicit = (label, cmap)
            elif not _pool_vals_equal(first_explicit[1], cmap):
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
        if k in obs_norm and not _pool_vals_equal(obs_norm[k], lv):
            return True
    return explicit and not _pool_vals_equal(obs_norm, locked_norm)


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

    eff_p = rp / "effective_config.json"
    if eff_p.is_file():
        ed, eerr = _load_obj(eff_p)
        if eerr is not None or ed is None:
            v.append(f"invalid effective_config.json: {eerr}")
        else:
            _check_pool_dict("effective_config.json", ed, locked_norm, extra_keys, v)
            ec = _fpos(
                (ed, as_dict(ed.get("operating_point"))), "concurrency candidate_concurrency"
            )
            if lc is not None and ec is not None and ec != lc:
                v.append(f"effective_config.json concurrency mismatch: {ec} != locked {lc}")

    if not locked_norm:
        return v

    ep_p = rp / "health_endpoints.json"
    if ep_p.is_file():
        with contextlib.suppress(OSError, UnicodeDecodeError, json.JSONDecodeError):
            ep_raw = json.loads(ep_p.read_text(encoding="utf-8"))
            ep_objs: list[Mapping[str, Any]] = []
            if isinstance(ep_raw, dict):
                ep_objs.append(ep_raw)
                for lk in ("endpoints", "instances", "urls"):
                    if isinstance(sub_l := ep_raw.get(lk), list):
                        ep_objs.extend(x for x in sub_l if isinstance(x, Mapping))
            elif isinstance(ep_raw, list):
                ep_objs.extend(x for x in ep_raw if isinstance(x, Mapping))
            for eo in ep_objs:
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
            if not lf.is_file() or lf.name.lower() in _FORBIDDEN_EV:
                continue
            if lf.suffix.lower() not in (_TEXT_EXT | {".json", ".jsonl"}):
                continue
            rel = lf.relative_to(rp).as_posix()
            for line in _read_text(lf).splitlines():
                s = line.strip()
                if (b0 := s.find("{")) >= 0 and (b1 := s.rfind("}")) > b0:
                    with contextlib.suppress(json.JSONDecodeError):
                        if isinstance(
                            parsed := json.loads(s[b0 : b1 + 1]), dict
                        ) and _check_pool_dict(rel, parsed, locked_norm, extra_keys, v):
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


def verify_formal_contract(
    export: C.NormalizedBenchExport,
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
    """Verify formal benchmark contract authenticity (`G15_FORMAL_CONTRACT_VIOLATION`)."""
    v: list[str] = []
    rt_srcs = (
        (
            _load_obj(run_dir / "effective_config.json")[0],
            _load_obj(run_dir / "health_endpoints.json")[0],
        )
        if run_dir is not None
        else ()
    )
    exp_dev = resolve_used_device_count(
        spec, meta_data, run_invocation, runtime_sources=rt_srcs, violations=v
    )
    if exp_dev <= 0:
        v.append("used GPU denominator must be positive int")
    c_rc, ifl = export.cancelled_request_count, export.in_flight_at_exit
    if export.is_complete is not True or export.was_cancelled is not False or c_rc or ifl:
        v.append(
            f"four-way drain failed: is_complete={export.is_complete} "
            f"was_cancelled={export.was_cancelled} cancelled={c_rc} in_flight={ifl}"
        )
    bench = as_dict(spec.get("benchmark"))
    wcfg = as_dict(bench.get("formal_window_spec"))
    sd_k = ("user_confirmed_short_drill", "allow_short_window_drill")
    sd_srcs = [s for s in (run_invocation, bench, wcfg) if isinstance(s, dict)]
    allow_short = user_confirmed_short_drill or any(s.get(k) for s in sd_srcs for k in sd_k)
    rc_a, em = getattr(export, "request_count", None), getattr(export, "metrics", None)
    obs_rc = rc_a if isinstance(rc_a, int) and not isinstance(rc_a, bool) and rc_a >= 0 else None
    if obs_rc is None and isinstance(em, Mapping):
        n = _fnum((em,), "request_count completed_request_count")
        obs_rc = round(n) if n is not None and n >= 0 else None
    if not allow_short:
        if export.submission_valid is not True:
            v.append("formal window rejected: submission_valid is False")
        md = _fnum((wcfg, bench), "min_duration_s duration_s duration_sec formal_duration_sec")
        if md and export.duration_s < md * 0.95:
            v.append(f"formal window duration too short: {export.duration_s:.2f}s < {md:.2f}s")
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
            d_ok, r_ok = export.duration_s >= dv * 0.95, obs_rc is not None and obs_rc >= dv * 0.95
            bad = (dk == "duration" and not d_ok) or (dk == "requests" and not r_ok)
            if bad or (dk == "either" and not (d_ok or r_ok)):
                v.append(f"window ({dk}) unmet: {export.duration_s:.2f}s/{obs_rc} < {dv:.2f}")
    zc_b, zc_w = bench.get("zero_cache_required"), wcfg.get("zero_cache_required")
    zcs = (zc_b, zc_w, bench.get("zero_cache_start"))
    if next((x for x in zcs if isinstance(x, bool)), True) is not False:
        if export.warmup_request_count != 0:
            v.append(f"zero-cache violated: warmup_request_count={export.warmup_request_count}")
        if isinstance(run_invocation, dict):
            env, rk = as_dict(run_invocation.get("env")), "RSI_DISABLE_CLIENT_WARMUP"
            if rk in env or rk in run_invocation:
                if str(env[rk] if rk in env else run_invocation[rk]) != "1":
                    v.append(f"zero-cache violated: {rk} != '1'")
            elif run_invocation.get("disable_client_warmup", True) is not True:
                v.append("zero-cache violated: disable_client_warmup != True")
        v.extend(check_pre_score_cache_zero(pre_score_cache_zero))
    ri_d = as_dict(run_invocation).get("physical_device_count")
    ri_i = ri_d if isinstance(ri_d, int) and not isinstance(ri_d, bool) else None
    rep_dev = reported_device_count if reported_device_count is not None else ri_i
    if exp_dev > 0:
        if rep_dev is not None and rep_dev != exp_dev:
            v.append(f"physical_device_count mismatch: reported={rep_dev}, contract={exp_dev}")
        exp_pu = export.total_tok_s / exp_dev
        if not math.isclose(export.tok_s_per_unit, exp_pu, rel_tol=1e-4, abs_tol=1e-6):
            v.append(f"tok_s_per_unit mismatch: {export.tok_s_per_unit:.6f} vs {exp_pu:.6f}")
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
    return _bres(v, _G15, "", exp_dev, metrics)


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
        wm_px = _extract_pixelwise_flag(task)
        wr_px = _extract_pixelwise_flag(wr)
        if wm_px is False or wr_px is False:
            task_px = False
        elif wm_px is True or wr_px is True:
            task_px = True
        else:
            task_px = False
        all_px = all_px and task_px
    return {"requires_natural_tau": req_tau, "pixelwise_exact": all_px}


def _collect_s3_task_ids(
    hm: Mapping[str, Any] | None,
    wm: Mapping[str, Any] | None,
    loop_state: Mapping[str, Any],
    cp: Path,
) -> list[str]:
    ids: list[str] = []
    if isinstance(hm, Mapping):
        mraw = hm.get("merged_task_ids") if "merged_task_ids" in hm else hm.get("merged_tasks")
        if isinstance(mraw, list):
            ids.extend(_clean_ids(mraw))
    if isinstance(wm, Mapping):
        sdoc = _load_obj(cp / "shelved_hypotheses.json")[0]
        rcands = (wm.get("round"), loop_state.get("current_round"))
        wrnd = next((x for x in rcands if isinstance(x, int) and not isinstance(x, bool)), None)
        ids.extend(resolve_approved_task_ids(wm, sdoc, round_id=wrnd))
    return list(dict.fromkeys(ids))


def _verify_pixelwise_exact_match(amin: Path, fbase: Path) -> list[str]:
    crecs, cerrs = _load_jsonl(amin)
    brecs, berrs = _load_jsonl(fbase)
    if cerrs or berrs:
        return cerrs + berrs
    cm = {q: r for r in crecs if (q := _qid(r))}
    bm = {q: r for r in brecs if (q := _qid(r))}
    paired = sorted(set(cm) & set(bm))
    if not paired:
        return ["pixelwise_exact: no paired question_id overlap with frozen_base"]
    bad: list[str] = []
    for q in paired:
        ct, bt = cm[q].get("raw_token_ids"), bm[q].get("raw_token_ids")
        if isinstance(ct, list) and isinstance(bt, list) and ct and bt:
            ok = ct == bt
        else:
            cx = re.sub(r"\s+", " ", str(cm[q].get("response_text") or "").strip())
            bx = re.sub(r"\s+", " ", str(bm[q].get("response_text") or "").strip())
            ok = cx == bx
        if not ok:
            bad.append(q)
    return [f"pixelwise_exact mismatch {len(bad)}/{len(paired)}: {bad[:5]}"] if bad else []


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
    lock = _load_obj(cp / "accuracy_subset_lock.json")[0] or {}
    fp = cp / "accuracy" / "frozen_base.jsonl"
    y0_s = str(loop_state.get("y0_status") or "").strip().upper()
    if y0_s != C.Y0_NOT_RUNNABLE and not fp.is_file():
        return C.AccuracyGateResult(
            passed=False,
            gate_code=_G14,
            violations=[
                "accuracy/frozen_base.jsonl is required when y0_status is not NOT_RUNNABLE"
            ],
        )
    fbase = fp if fp.is_file() else None
    emode = "gold_labels_not_runnable" if fbase is None else "paired_vs_frozen_base"
    req_tau = bool(requires_natural_tau) or _is_speculative_change_type(change_type)

    if mode == "module_bench":
        wr = _load_obj(rp / "worker_result.json")[0] or {}
        wm = _load_wave_task(rp, wr)
        wr_acc = as_dict(wr.get("accuracy_min_summary"))
        req_tau = req_tau or any(_requires_tau_from_obj(o) for o in (wm, wr, wr_acc, pol))
        wr_px = _extract_pixelwise_flag(wr)
        wm_px = _extract_pixelwise_flag(wm)
        if wm_px is False and (wr_px is True or pixelwise_exact is True):
            return _acc(emode, ["worker_result pixelwise_exact=True overrides wave_manifest False"])
        px_vals = [x for x in (wm_px, pixelwise_exact, wr_px) if x is not None]
        eff_px = bool(px_vals) and all(px_vals)
        amin = rp / "accuracy_min.jsonl"
        if not amin.is_file():
            if eff_px:
                return _acc(emode, [], cand_acc=1.0)
            return _acc(emode, ["pixelwise_exact=False but accuracy_min.jsonl missing"])
        pkw = {"is_full": False, "requires_natural_tau": req_tau}
        res = verify_paired_accuracy(amin, fbase, lock, pol, **pkw)
        if (
            eff_px is True
            and fbase is not None
            and (px_errs := _verify_pixelwise_exact_match(amin, fbase))
        ):
            res.violations.extend(px_errs)
            res.passed, res.gate_code = False, _G14
        return res
    if mode == "s3_gate":
        hm = _load_obj(rp / "handoff_manifest.json")[0]
        wm = _load_obj(rp.parent / "wave_manifest.json")[0]
        s3_tids = _collect_s3_task_ids(hm, wm, loop_state, cp)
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


def verify_audit_and_commit_binding(
    run_dir: Path, *, expected_commit: str | None = None, require_receipt: bool = False
) -> C.BundleVerificationResult:
    """Verify 40-hex `commit_c` binding and fail-closed `files_sha256` integrity (`G16`)."""
    rp, v, commit_c = Path(run_dir), [], ""
    meta_path, manifest_path = rp / "meta_and_git.json", rp / "handoff_manifest.json"
    meta_commit = manifest_commit = ""
    manifest_doc: dict[str, Any] | None = None
    src_label = "meta_and_git"

    if meta_path.is_file():
        meta, merr = _load_obj(meta_path)
        if merr is not None or meta is None:
            v.append(f"invalid or missing meta_and_git.json: {merr}")
        else:
            meta_commit = _req_hex40(meta, "commit_c commit_sha", "meta_and_git commit", v)
    if manifest_path.is_file():
        hm, herr = _load_obj(manifest_path)
        if herr is not None or hm is None:
            v.append(f"invalid handoff_manifest.json: {herr}")
        else:
            manifest_doc = hm
            manifest_commit = _req_hex40(
                hm, "commit_sha commit_c base_commit", "handoff_manifest commit", v
            )
    if not meta_path.is_file() and not manifest_path.is_file():
        v.append(f"invalid or missing meta_and_git.json: missing file: {meta_path}")
    elif meta_commit and manifest_commit and meta_commit.lower() != manifest_commit.lower():
        v.append(
            f"commit mismatch: meta_and_git={meta_commit} != handoff_manifest={manifest_commit}"
        )
    if meta_commit:
        commit_c, src_label = meta_commit, "meta_and_git"
    elif manifest_commit:
        commit_c, src_label = manifest_commit, "handoff_manifest"

    exp_norm: str | None = None
    if expected_commit is not None:
        exp = expected_commit.strip()
        if not _HEX40.match(exp):
            v.append(f"expected_commit invalid 40-hex: {exp!r}")
        else:
            exp_norm = exp
            if commit_c and commit_c.lower() != exp.lower():
                v.append(f"commit mismatch: {src_label}={commit_c} != expected={exp}")
    rpath = rp / "audit_receipt.json"
    if not rpath.is_file():
        if require_receipt:
            v.append("missing audit_receipt.json")
        return _bres(v, _G16, commit_c)
    rdata, rerr = _load_obj(rpath)
    if rerr is not None or rdata is None:
        return _bres(v + [f"invalid audit_receipt.json: {rerr}"], _G16, commit_c)
    if (vd := str(rdata.get("verdict") or "").strip().upper()) != "PASS":
        v.append(f"auditor verdict {vd!r} != 'PASS'")
    source_commit = commit_c
    if ac := _req_hex40(rdata, "commit_c commit_sha", "audit_receipt commit", v):
        if source_commit and ac.lower() != source_commit.lower():
            v.append(f"commit mismatch: audit_receipt={ac} != {src_label}={source_commit}")
        if (
            exp_norm is not None
            and ac.lower() != exp_norm.lower()
            and (not source_commit or source_commit.lower() != exp_norm.lower())
        ):
            v.append(f"commit mismatch: audit_receipt={ac} != expected={exp_norm}")
        if not commit_c:
            commit_c = ac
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
    required_artifacts = (
        "run_invocation.json",
        "meta_and_git.json",
        "pre_score_cache_zero.json",
        "handoff_manifest.json",
        "engine_launch.sh",
        "client_bench.sh",
    )
    for req in required_artifacts:
        if (rp / req).is_file() and req not in covered:
            v.append(f"files_sha256 missing required artifact: {req}")
    if isinstance(manifest_doc, dict) and isinstance(
        manifest_checksums := manifest_doc.get("sha256_checksums"), dict
    ):
        for rel_script, exp_sum in manifest_checksums.items():
            if not isinstance(rel_script, str) or not (rs := rel_script.strip()):
                continue
            if not isinstance(exp_sum, str) or not _HEX64.match(exp_sum.strip()):
                continue
            rel_p = Path(rs)
            if rel_p.is_absolute():
                continue
            target = rp / rel_p
            try:
                target.resolve(strict=False).relative_to(res_run)
            except ValueError:
                continue
            if target.is_symlink():
                v.append(f"bundle script must not be symlink: {rs}")
            elif not target.is_file():
                v.append(f"bundle script missing: {rs}")
            elif _sha256(target) != exp_sum.strip().lower():
                v.append(f"bundle script SHA-256 drift vs handoff_manifest: {rs}")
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
        for k in ("baseline_tok_s_per_unit", "candidate_tok_s_per_unit", "gain_pct"):
            if _num(perf.get(k)):
                metrics[k] = float(perf[k])
        if "candidate_tok_s_per_unit" in metrics:
            metrics.setdefault("tok_s_per_unit", metrics["candidate_tok_s_per_unit"])
    ld = _load_obj(rp / "launch_delta.json")
    if ld[1] is not None:
        v.append("launch_delta.json invalid/missing")
    wm_t = _load_wave_task(rp, wr)
    leased_ns = [str(x).strip() for x in leased_nodes if str(x).strip()] if leased_nodes else None
    if leased_ns is None:
        env_p = cp / "dispatches" / f"{rp.name}_prompt.md"
        if env_p.is_file():
            with contextlib.suppress(OSError):
                m_al = re.search(r"-\s*`RSI_ALLOWED_NODES`:\s*`([^`]*)`", env_p.read_text("utf-8"))
                if m_al:
                    parsed_al = [x.strip() for x in m_al.group(1).split(",") if x.strip()]
                    if parsed_al:
                        leased_ns = parsed_al
    t_spec, cl_spec = as_dict(spec.get("target")), as_dict(spec.get("cluster"))
    dpn_m = (
        _pos_int(t_spec.get("devices_per_node")) or _pos_int(cl_spec.get("devices_per_node")) or 1
    )
    req_m = (
        _pos_int((wm_t or {}).get("node_count_requested")) if isinstance(wm_t, Mapping) else None
    )
    ceil_m = (len(leased_ns) * dpn_m) if leased_ns else ((req_m * dpn_m) if req_m else None)
    rt_m = (_load_obj(rp / "effective_config.json")[0], _load_obj(rp / "health_endpoints.json")[0])
    exp_dev = resolve_used_device_count(
        spec,
        wr,
        perf,
        wm_t,
        ld[0],
        allowed_nodes=leased_ns,
        max_gpus=ceil_m,
        runtime_sources=rt_m,
        violations=v,
    )
    has_wm = isinstance(wm_t, dict) and wm_t.get("activation_proof") is not None
    pspec = wm_t["activation_proof"] if has_wm else wr.get("activation_proof")
    if not (ares := verify_activation_proof(rp, pspec)).activated:
        act_ok, gate = False, gate or _G13
        v.append(ares.reason or "activation_proof unmet")
    acc = verify_accuracy_gates(rp, spec, loop_state, mode="module_bench", case_dir=cp)
    if not acc.passed:
        acc_ok, gate = False, gate or _G14
        v.extend(acc.violations)
    craw = rp / "client_raw"
    if craw.is_dir() and any(craw.glob("*.json")) and exp_dev > 0:
        try:
            e = parse_aiperf_export(craw, physical_device_count=exp_dev)
            for sk in ("candidate_tok_s_per_unit", "measured_tok_s_per_unit", "tok_s_per_unit"):
                raw_sv = perf.get(sk) if sk in perf else wr.get(sk)
                if _num(raw_sv) and not math.isclose(
                    float(raw_sv), e.tok_s_per_unit, rel_tol=0.02, abs_tol=1e-2
                ):
                    v.append(
                        f"worker_result {sk}={float(raw_sv):.4f} contradicts client_raw "
                        f"recomputed tok_s_per_unit={e.tok_s_per_unit:.4f} (used_gpus={exp_dev})"
                    )
                    gate = gate or _G15
                    break
            metrics.update(
                {k: float(val) for k in _EXPORT_SCALARS if _num(val := getattr(e, k, None))}
            )
            metrics["candidate_tok_s_per_unit"] = float(e.tok_s_per_unit)
            metrics["tok_s_per_unit"] = float(e.tok_s_per_unit)
        except C.AdapterSchemaError as exc:
            v.append(f"client_raw error ({exc.code}): {exc.detail}")
            gate = gate or _G15
    return _bres(v, gate or _G15, commit_c, exp_dev, metrics, act=act_ok, acc=acc_ok)


def _collect_excluded(
    wm: Mapping[str, Any], shelved: Mapping[str, Any] | None = None, round_id: int | None = None
) -> set[str]:
    if not isinstance(wm, Mapping):
        return set()
    excl, wr = set(), wm.get("round")
    wr_i = wr if isinstance(wr, int) and not isinstance(wr, bool) else None
    eff_r = round_id if round_id is not None else wr_i
    dks = ("drop_and_shelve_task_ids", "dropped_branches", "shelved_task_ids")
    for src in (wm, wm.get("review"), wm.get("architect_review")):
        for dk in dks if isinstance(src, Mapping) else ():
            for it in src.get(dk) if isinstance(src.get(dk), list) else ():
                raw = it.get("task_id") or it.get("branch_id") if isinstance(it, Mapping) else it
                if isinstance(raw, str) and raw.strip():
                    excl.add(raw.strip())
                elif isinstance(it, Mapping) and raw is not None and str(raw).strip():
                    excl.add(str(raw).strip())
    for t, d in _task_map(wm).items():
        if str(d.get("status") or "").strip().upper() in _EXCL_ST:
            excl.add(t)
    hyps = shelved.get("hypotheses") if isinstance(shelved, Mapping) else None
    for h in hyps if isinstance(hyps, list) else ():
        if isinstance(h, str) and h.strip():
            excl.add(h.strip())
        elif isinstance(h, Mapping):
            hr = h.get("round")
            if eff_r is not None and hr is not None:
                try:
                    if int(hr) != eff_r:
                        continue
                except (TypeError, ValueError):
                    pass
            if tid := str(h.get("task_id") or "").strip():
                excl.add(tid)
    return excl


def resolve_approved_task_ids(
    wave_manifest: Mapping[str, Any],
    shelved_doc: Mapping[str, Any] | None = None,
    verified_succeeded_ids: Iterable[str] | None = None,
    round_id: int | None = None,
) -> list[str]:
    """Single-source resolver for architect-approved task_ids eligible for S3 integration."""
    if not isinstance(wave_manifest, Mapping):
        return []
    tm = _task_map(wave_manifest)
    prof_ids = {
        k for k, t in tm.items() if str(t.get("role") or "").strip().lower() == C.ROLE_PROFILER
    }
    excl = _collect_excluded(wave_manifest, shelved_doc, round_id=round_id) | prof_ids
    ap = wave_manifest.get("approved_task_ids")
    if isinstance(ap, list):
        cands = _clean_ids(ap)
    else:
        elig = {k: t for k, t in tm.items() if k not in prof_ids}
        explicit = [
            k
            for k, t in elig.items()
            if str(t.get("status") or "").strip().upper() in _EXPLICIT_APPR_ST
        ]
        cands = (
            explicit
            if explicit
            else [
                k
                for k, t in elig.items()
                if str(t.get("status") or "").strip().upper() in _COMPAT_PASS_ST
            ]
        )
    succ = set(_clean_ids(verified_succeeded_ids)) if verified_succeeded_ids is not None else None
    return [t for t in dict.fromkeys(cands) if t not in excl and (succ is None or t in succ)]


def _resolve_manifest_scripts(hm: Mapping[str, Any], v: list[str]) -> tuple[str, str]:
    scripts = as_dict(hm.get("scripts"))
    specs = (
        ("launch_script", "engine_launch", "engine_launch.sh"),
        ("bench_script", "client_bench", "client_bench.sh"),
    )
    resolved: list[str] = []
    for top_key, nested_key, default_name in specs:
        top_raw, nested_raw = hm.get(top_key), scripts.get(nested_key)
        top_val = top_raw.strip() if isinstance(top_raw, str) and top_raw.strip() else ""
        nested_val = (
            nested_raw.strip() if isinstance(nested_raw, str) and nested_raw.strip() else ""
        )
        if top_raw is not None and not top_val:
            v.append(f"handoff_manifest.{top_key} must be a non-empty string")
        if nested_raw is not None and not nested_val:
            v.append(f"handoff_manifest.scripts.{nested_key} must be a non-empty string")
        if top_val and nested_val and top_val != nested_val:
            v.append(
                f"handoff_manifest script conflict: {top_key}={top_val!r} != scripts.{nested_key}={nested_val!r}"
            )
        resolved.append(top_val or nested_val or default_name)
    return resolved[0], resolved[1]


def _verify_s3_script(
    rp: Path, script_rel: str, checksums: dict[str, Any] | None, v: list[str]
) -> None:
    rel_p = Path(script_rel)
    if rel_p.is_absolute():
        v.append(f"handoff_manifest script path must be relative: {script_rel!r}")
        return
    target = rp / rel_p
    if target.is_symlink():
        v.append(f"handoff_manifest script must not be symlink: {script_rel!r}")
        return
    try:
        norm_rel = target.resolve(strict=False).relative_to(rp.resolve()).as_posix()
    except ValueError:
        v.append(f"handoff_manifest script escapes s3_bundle: {script_rel!r}")
        return
    if not target.is_file():
        v.append(f"s3_bundle missing required script: {script_rel}")
    if checksums is None:
        return
    expected = checksums.get(script_rel) if script_rel in checksums else checksums.get(norm_rel)
    if not isinstance(expected, str) or not _HEX64.match(expected.strip()):
        v.append(f"handoff_manifest missing/invalid sha256 for {script_rel}")
    elif target.is_file() and _sha256(target) != expected.strip().lower():
        v.append(f"script checksum mismatch: {script_rel}")


def _verify_s3_manifest_and_scripts(rp: Path, v: list[str]) -> tuple[dict[str, Any], str]:
    for req_file in ("handoff_manifest.json", "full_accuracy.jsonl", "abba_verdict.json"):
        if not (rp / req_file).is_file():
            v.append(f"s3_bundle missing required file: {req_file}")
    hm, herr = _load_obj(rp / "handoff_manifest.json")
    if herr is not None or hm is None:
        v.append(f"invalid handoff_manifest.json: {herr}")
        for default_script in ("engine_launch.sh", "client_bench.sh"):
            if not (rp / default_script).is_file():
                v.append(f"s3_bundle missing required script: {default_script}")
        return {}, ""
    commit_c = _req_hex40(hm, "commit_sha commit_c", "handoff_manifest.commit_sha", v)
    launch_rel, bench_rel = _resolve_manifest_scripts(hm, v)
    cs = hm.get("sha256_checksums")
    if not isinstance(cs, dict):
        v.append("handoff_manifest missing sha256_checksums")
        cs_dict: dict[str, Any] | None = None
    else:
        cs_dict = cs
    for script_rel in (launch_rel, bench_rel):
        _verify_s3_script(rp, script_rel, cs_dict, v)
    if _pos_int(as_dict(hm.get("locked_operating_point")).get("candidate_concurrency")) is None:
        v.append("handoff_manifest missing positive candidate_concurrency")
    return hm, commit_c


def _verify_s3_single_task(
    rp: Path,
    tid: str,
    wt: Mapping[str, dict[str, Any]],
    dropped: set[str],
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    cp: Path,
    v: list[str],
) -> tuple[bool, bool, str | None]:
    st = str(wt[tid].get("status") or "").strip().upper() if tid in wt else ""
    if wt and tid not in wt:
        v.append(f"merged task {tid!r} not in wave_manifest.json")
    elif tid in dropped:
        v.append(f"merged task {tid!r} is shelved/dropped")
    elif st in _EXCL_ST:
        v.append(f"merged task {tid!r} has non-approvable status {st!r}")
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
) -> tuple[dict[str, Any] | None, list[str], bool, bool, str | None]:
    mraw = hm.get("merged_task_ids") if "merged_task_ids" in hm else hm.get("merged_tasks")
    mids = _clean_ids(mraw) if isinstance(mraw, list) else []
    wpath = rp.parent / "wave_manifest.json"
    if not wpath.is_file():
        return None, mids, True, True, None
    wm, werr = _load_obj(wpath)
    if werr is not None or wm is None:
        v.append(f"invalid wave_manifest.json: {werr}")
        return None, mids, True, True, None
    ok_m = isinstance(mraw, list) and all(isinstance(x, str) and x.strip() for x in mraw)
    mids = [x.strip() for x in mraw] if ok_m else []
    if not ok_m:
        v.append("handoff_manifest.merged_task_ids must be list[non-empty str]")
    elif len(set(mids)) != len(mids):
        v.append("handoff_manifest.merged_task_ids has duplicate task_ids")
    wt, sdoc = _task_map(wm), _load_obj(cp / "shelved_hypotheses.json")[0]
    rcands = (wm.get("round"), loop_state.get("current_round"))
    wrnd = next((x for x in rcands if isinstance(x, int) and not isinstance(x, bool)), None)
    dropped, exp_app = (
        _collect_excluded(wm, sdoc, round_id=wrnd),
        resolve_approved_task_ids(wm, sdoc, round_id=wrnd),
    )
    if not exp_app:
        v.append("wave_manifest.json has no approved task_ids for S3")
    ri_s = str(wm.get("round_intent") or loop_state.get("round_intent") or "").strip().lower()
    if not mids and (
        bool(wt or exp_app) or ri_s in {"perf_optimization", "architecture_bringup", ""}
    ):
        v.append("handoff_manifest.merged_task_ids must be non-empty")
    if exp_app and set(mids) != set(exp_app):
        miss, extra = sorted(set(exp_app) - set(mids)), sorted(set(mids) - set(exp_app))
        v.append(f"merged_task_ids mismatch: missing={miss}, extra={extra}")
    act_ok, acc_ok, gate = True, True, None
    for tid in mids:
        t_act, t_acc, t_gate = _verify_s3_single_task(rp, tid, wt, dropped, spec, loop_state, cp, v)
        act_ok, acc_ok, gate = act_ok and t_act, acc_ok and t_acc, gate or t_gate
    return wm, mids, act_ok, acc_ok, gate


def _extract_point_metrics(*srcs: Any) -> dict[str, float]:
    out: dict[str, float] = {}
    for src in srcs:
        if isinstance(src, Mapping):
            for k, x in src.items():
                if k not in _ABBA_SKIP and _num(x):
                    out[str(k)] = float(x)
    for src in reversed(srcs):
        if isinstance(src, Mapping):
            for mk in ("metrics", "measured_metrics"):
                for k, x in as_dict(src.get(mk)).items():
                    if _num(x):
                        out[str(k)] = float(x)
    return out


_PT_TPS_KEYS = toks("tok_s_per_unit measured_tok_s_per_unit candidate_tok_s_per_unit")


def _point_sla_ok(pt: Mapping[str, Any], spec: Mapping[str, Any], has_sla: bool) -> bool:
    if pt.get("sla_met") is False or pt.get("sla_satisfied") is False:
        return False
    if not has_sla:
        return True
    pm = _extract_point_metrics(pt)
    return bool(pm) and evaluate_sla_tiers(pm, spec)


def _pick_matching_point(
    raw_pts: Any,
    target_c: int | None,
    *,
    preferred_role: str,
    target_pool: dict[str, Any] | None,
    spec: Mapping[str, Any],
    has_sla: bool,
    exclude_roles: frozenset[str] = frozenset(),
) -> dict[str, Any] | None:
    if not isinstance(raw_pts, list):
        return None
    pts = [p for p in raw_pts if isinstance(p, Mapping)]
    if not pts:
        return None
    if target_c is None:
        return dict(pts[0]) if len(pts) == 1 else None
    matched = [
        p
        for p in pts
        if _fpos((p,), "concurrency candidate_concurrency") == target_c
        and str(p.get("point_role") or "").strip().lower() not in exclude_roles
    ]
    if not matched:
        return None
    if target_pool is not None:
        exact_pool = [p for p in matched if _first_map(p.get("pool_config")) == target_pool]
        if exact_pool:
            matched = exact_pool

    def _rank(pt: Mapping[str, Any]) -> tuple[int, float, int, int, int]:
        sla_ok = int(_point_sla_ok(pt, spec, has_sla))
        tps = _fnum((pt,), _PT_TPS_KEYS, 0.0) or 0.0
        has_m = int(bool(as_dict(pt.get("measured_metrics")) or as_dict(pt.get("metrics"))))
        role_ok = int(str(pt.get("point_role") or "").strip().lower() == preferred_role)
        has_pool = int(_first_map(pt.get("pool_config")) is not None)
        return (sla_ok, tps, has_m, role_ok, has_pool)

    return dict(max(matched, key=_rank))


def _find_selected_point(
    abba: Mapping[str, Any],
    sel: str,
    target_c: int | None,
    target_pool: dict[str, Any] | None,
    *,
    spec: Mapping[str, Any],
    has_sla: bool,
) -> dict[str, Any] | None:
    if sel == "narrow_sweep":
        combined: list[Mapping[str, Any]] = []
        if isinstance(sweep_pts := abba.get("narrow_sweep_results"), list):
            combined.extend(p for p in sweep_pts if isinstance(p, Mapping))
        if isinstance(probed_pts := abba.get("probed_points"), list):
            combined.extend(
                p
                for p in probed_pts
                if isinstance(p, Mapping)
                and str(p.get("point_role") or "").strip().lower() != "c_star"
            )
        return _pick_matching_point(
            combined,
            target_c,
            preferred_role="narrow_sweep",
            target_pool=target_pool,
            spec=spec,
            has_sla=has_sla,
        )
    return _pick_matching_point(
        abba.get("probed_points"),
        target_c,
        preferred_role="abba",
        target_pool=target_pool,
        spec=spec,
        has_sla=has_sla,
    )


def _spec_has_sla(spec: Mapping[str, Any]) -> bool:
    bench = as_dict(spec.get("benchmark"))
    tiers = bench["sla_tiers"] if bench.get("sla_tiers") is not None else spec.get("sla_tiers")
    is_col = isinstance(tiers, (list, Mapping))
    return tiers is not None and (not is_col or bool(_iter_sla(tiers)))


def _verify_abba_direct_point(
    abba: Mapping[str, Any],
    pt: Mapping[str, Any] | None,
    *,
    exp_mc: int | None,
    sel_c: int | None,
    rec_c: int | None,
    locked_c: int | None,
    has_sla: bool,
    spec: Mapping[str, Any],
    v: list[str],
) -> None:
    if (mc := exp_mc or _fpos((pt,), "concurrency") or sel_c) is None:
        v.append("abba_direct missing measured concurrency")
    arc = _pos_int(abba.get("recommended_concurrency"))
    erc = rec_c if rec_c is not None else arc
    _chk_eq(exp_mc, sel_c, "abba_direct measured vs selected_concurrency", v)
    _chk_eq(arc, rec_c, "abba_direct recommended vs sizing concurrency_c_star", v)
    _chk_eq(mc, erc, "abba_direct measured vs recommended concurrency", v)
    _chk_eq(locked_c, erc, "abba_direct locked vs recommended concurrency", v)
    _chk_eq(mc, locked_c, "abba_direct measured vs locked concurrency", v)
    _chk_eq(sel_c, locked_c, "abba_direct selected vs locked concurrency", v)
    if not has_sla:
        return
    am = _extract_point_metrics(abba, pt)
    if abba.get("sla_met") is False or abba.get("sla_satisfied") is False:
        v.append("abba_direct indicates SLA not met")
    elif not am or not evaluate_sla_tiers(am, spec):
        v.append("abba_direct missing SLA metrics or violated sla_tiers")


def _verify_narrow_sweep_point(
    pt: Mapping[str, Any] | None,
    *,
    sel_c: int | None,
    locked_c: int | None,
    ptks: tuple[str, ...],
    has_sla: bool,
    spec: Mapping[str, Any],
    v: list[str],
) -> None:
    _chk_eq(sel_c, locked_c, "narrow_sweep selected vs locked concurrency", v)
    eff_sc = sel_c if sel_c is not None else locked_c
    if eff_sc is None:
        v.append("narrow_sweep missing selected_concurrency")
        return
    if pt is None:
        v.append(
            f"narrow_sweep selected_concurrency ({eff_sc}) not found in abba_verdict measured points"
        )
        return
    pt_tps = _fnum((pt,), ptks)
    if pt_tps is None or pt_tps <= 0.0:
        v.append("narrow_sweep selected point missing positive measured throughput")
    if pt.get("sla_met") is False or pt.get("sla_satisfied") is False:
        v.append("narrow_sweep selected point SLA not met")
    elif has_sla:
        pm = _extract_point_metrics(pt)
        if not pm or not evaluate_sla_tiers(pm, spec):
            v.append("narrow_sweep selected point missing SLA metrics or violated sla_tiers")


def _verify_s3_pool_config(
    abba: Mapping[str, Any],
    pt: Mapping[str, Any] | None,
    *,
    sel: str,
    hpool: dict[str, Any] | None,
    rec_pool: dict[str, Any] | None,
    v: list[str],
) -> None:
    pt_pool = _first_map(pt.get("pool_config")) if isinstance(pt, Mapping) else None
    abba_pool = _first_map(
        abba.get("selected_pool_config"),
        as_dict(abba.get("selected_operating_point")).get("pool_config"),
        abba.get("pool_config"),
        as_dict(abba.get("locked_operating_point")).get("pool_config"),
        as_dict(abba.get("operating_point")).get("pool_config"),
    )
    if sel == "narrow_sweep" and pt_pool is not None:
        _chk_eq(
            abba_pool, pt_pool, "narrow_sweep abba pool_config vs measured point pool_config", v
        )
        apool = pt_pool
    else:
        apool = _first_map(
            abba.get("selected_pool_config"),
            as_dict(abba.get("selected_operating_point")).get("pool_config"),
            pt_pool,
            abba_pool,
        )
    if sel == "abba_direct":
        _chk_eq(apool, rec_pool, "abba_direct pool_config vs sizing pool_config", v)
    epool = apool if apool is not None else rec_pool
    if epool is not None and hpool != epool:
        v.append(f"handoff pool_config mismatch: {hpool!r} != {epool!r}")


def _verify_s3_abba_and_operating_point(
    rp: Path,
    hm: Mapping[str, Any],
    spec: dict[str, Any],
    v: list[str],
    metrics: dict[str, float],
) -> tuple[dict[str, Any], str | None]:
    lop = as_dict(hm.get("locked_operating_point"))
    locked_c, hpool = _pos_int(lop.get("candidate_concurrency")), _first_map(lop.get("pool_config"))
    srec: dict[str, Any] = {}
    if (srp := rp.parent / "sizing_recommendation.json").is_file():
        ld, serr = _load_obj(srp)
        if serr or ld is None:
            v.append(f"invalid sizing_recommendation.json: {serr}")
        else:
            srec = ld
    rop = as_dict(srec.get("recommended_operating_point"))
    rec_c = _fpos((rop, srec), "concurrency_c_star concurrency")
    rec_pool = _first_map(rop.get("pool_config"), srec.get("pool_config"))
    has_sla = _spec_has_sla(spec)

    abba, aerr = _load_obj(rp / "abba_verdict.json")
    if aerr is not None or abba is None:
        v.append(f"invalid abba_verdict.json: {aerr}")
        return {}, None
    vd = str(abba.get("verdict") or "").strip().upper()
    if abba.get("passed") is not True or vd in {"FAIL", "REJECT"}:
        v.append(f"abba_verdict rejected: passed={abba.get('passed')!r}, verdict={vd}")
    mv = _chk_mismatch_conc(abba)
    v.extend(mv)
    gate = _G15 if mv else None
    asel = str(abba.get("selection_method") or "").strip().lower()
    hsel = str(lop.get("selection_method") or "").strip().lower()
    if asel and hsel and asel != hsel:
        v.append(f"selection_method mismatch: abba={asel!r} != handoff={hsel!r}")
    sel = asel or hsel
    exp_mc = _fpos((abba,), "measured_concurrency observed_concurrency concurrency")
    sel_c = _pos_int(abba.get("selected_concurrency"))
    tc = (sel_c or locked_c) if sel == "narrow_sweep" else (exp_mc or sel_c or locked_c)
    target_pool = _first_map(
        hpool,
        abba.get("selected_pool_config"),
        as_dict(abba.get("selected_operating_point")).get("pool_config"),
        abba.get("pool_config"),
    )
    pt = _find_selected_point(abba, sel, tc, target_pool, spec=spec, has_sla=has_sla)
    ptks = _PT_TPS_KEYS
    tks = ("selected_tok_s_per_unit", *ptks)
    mtps = (
        (_fnum((pt,), ptks) or _fnum((abba,), tks))
        if sel == "narrow_sweep"
        else (_fnum((abba,), tks) or (None if any(k in abba for k in tks) else _fnum((pt,), ptks)))
    )
    if mtps is None or mtps <= 0.0:
        v.append("abba_verdict missing positive measured throughput")

    if sel == "abba_direct":
        _verify_abba_direct_point(
            abba,
            pt,
            exp_mc=exp_mc,
            sel_c=sel_c,
            rec_c=rec_c,
            locked_c=locked_c,
            has_sla=has_sla,
            spec=spec,
            v=v,
        )
    elif sel == "narrow_sweep":
        _verify_narrow_sweep_point(
            pt,
            sel_c=sel_c,
            locked_c=locked_c,
            ptks=ptks,
            has_sla=has_sla,
            spec=spec,
            v=v,
        )
    else:
        _chk_eq(sel_c, locked_c, "abba_verdict selected vs locked concurrency", v)

    _verify_s3_pool_config(abba, pt, sel=sel, hpool=hpool, rec_pool=rec_pool, v=v)
    mks = "candidate_tok_s_per_unit baseline_tok_s_per_unit tok_s_per_unit gain_pct sigma ttft_ms tpot_ms"
    metrics.update({k: float(abba[k]) for k in toks(mks) if _num(abba.get(k))})
    return abba, gate


def _verify_s3_activation_proofs(
    rp: Path,
    hm: Mapping[str, Any],
    abba: Mapping[str, Any],
    wm: Mapping[str, Any] | None,
    merged_ids: Iterable[str],
    v: list[str],
) -> bool:
    proofs: list[dict[str, Any]] = []
    seen_p: set[str] = set()

    def _add_p(src: Any) -> None:
        if isinstance(src, Mapping):
            pl = src.get("activation_proofs")
            for ps in [src.get("activation_proof"), *(pl if isinstance(pl, list) else ())]:
                if isinstance(ps, dict):
                    k = json.dumps(ps, sort_keys=True, ensure_ascii=False)
                    if k not in seen_p:
                        seen_p.add(k)
                        proofs.append(ps)

    _add_p(hm)
    _add_p(abba)
    wt_map = _task_map(wm)
    for tid in merged_ids:
        wr_m, werr_m = _load_obj(rp.parent / "module_runs" / tid / "worker_result.json")
        if werr_m is None:
            _add_p(wr_m)
        _add_p(wt_map.get(tid))
    act_ok = True
    for pspec in proofs:
        if not (ares := verify_activation_proof(rp, pspec)).activated:
            act_ok = False
            v.append(ares.reason or "s3 activation_proof unmet")
    return act_ok


def _verify_s3_gate(
    rp: Path, spec: dict[str, Any], loop_state: dict[str, Any], cp: Path
) -> C.BundleVerificationResult:
    v, metrics = [], {}
    hm, commit_c = _verify_s3_manifest_and_scripts(rp, v)
    wm, mids, act_ok, acc_ok, gate = _verify_s3_merged_tasks(rp, hm, spec, loop_state, cp, v)
    abba, abba_gate = _verify_s3_abba_and_operating_point(rp, hm, spec, v, metrics)
    exp_dev = resolve_used_device_count(spec, hm, abba, violations=v)
    if abba_gate is not None:
        gate = abba_gate
    if not _verify_s3_activation_proofs(rp, hm, abba, wm, mids, v):
        act_ok, gate = False, gate or _G13
    s3_tids = _collect_s3_task_ids(hm, wm, loop_state, cp)
    reqs = resolve_task_requirements(wm, s3_tids, attempt_dir=rp.parent)
    acc = verify_accuracy_gates(
        rp,
        spec,
        loop_state,
        mode="s3_gate",
        case_dir=cp,
        requires_natural_tau=reqs["requires_natural_tau"] or None,
    )
    if not acc.passed:
        acc_ok, gate = False, gate or _G14
        v.extend(acc.violations)
    else:
        metrics["accuracy_score"] = acc.cand_acc
    return _bres(v, gate or _G15, commit_c, exp_dev, metrics, act=act_ok, acc=acc_ok)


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
    rt_srcs = (
        _load_obj(rp / "effective_config.json")[0],
        _load_obj(rp / "health_endpoints.json")[0],
    )
    pre_v: list[str] = []
    exp_dev = resolve_used_device_count(
        spec, meta, run_inv, runtime_sources=rt_srcs, violations=pre_v
    )
    v.extend(pre_v)
    if exp_dev <= 0:
        return _bres(v + ["physical_device_count must be > 0"], _G15, commit_c)
    craw = rp / "client_raw" if (rp / "client_raw").is_dir() else rp
    allowed_rel_files = _audited_client_raw_files(rp)
    try:
        export = parse_aiperf_export(
            craw,
            physical_device_count=exp_dev,
            allowed_rel_files=allowed_rel_files,
        )
    except C.AdapterSchemaError as exc:
        return _bres(v + [f"adapter error ({exc.code}): {exc.detail}"], _G15, commit_c, exp_dev)
    rep_dev = _fpos((run_inv, meta), "physical_device_count")
    fkw = {
        "run_invocation": run_inv,
        "meta_data": meta,
        "reported_device_count": rep_dev,
        "run_dir": rp,
    }
    fres = verify_formal_contract(export, cache_z, spec, **fkw)
    v.extend(fres.violations)
    return _bres(v, _G15, commit_c, exp_dev, fres.metrics)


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
    mres = verify_formal_measurement_only(rp, spec)
    v, commit_c, exp_dev = list(mres.violations), mres.commit_c, mres.physical_device_count
    gate = _G15 if not mres.passed else None
    if (rp / "audit_receipt.json").is_file():
        akw = {"expected_commit": commit_c or None, "require_receipt": True}
        ares = verify_audit_and_commit_binding(rp, **akw)
        if not ares.passed:
            v.extend(ares.violations)
            gate = gate or _G16
    return _bres(v, gate or _G15, commit_c, exp_dev, mres.metrics)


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


def evaluate_sla_tiers(metrics: Mapping[str, Any], spec: Mapping[str, Any]) -> bool:
    """Single-source SLA evaluator with canonical unit conversion and fail-closed missing metrics."""

    def _su(name: str) -> tuple[str, str]:
        for s, u in _SLA_SUFS:
            if name.endswith(s) and len(name) > len(s):
                return name[: -len(s)], u
        return name, ""

    bench = as_dict(spec.get("benchmark"))
    tiers = bench["sla_tiers"] if bench.get("sla_tiers") is not None else spec.get("sla_tiers")
    if tiers is None:
        return True
    if not isinstance(tiers, (list, Mapping)):
        return False
    for rmet, op, thr_raw, exp_u in _iter_sla(tiers):
        if not rmet or not _num(thr_raw):
            return False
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
                return False
            thr *= TIME_TO_MS[eu]
            bkeys = [f"{b}_{pct}" if pct else b for b in _SLA_LAT.get(stem, (stem,))]
            cands = [(f"{f}{s}", sc) for f in bkeys for s, sc in _LAT_SCALE]
            cands.append((rmet, TIME_TO_MS.get(_su(rmet)[1], 1.0)))
        elif kind == "ratio":
            if eu not in RATIO_TO_FRAC:
                return False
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
            return False
        cl = math.isclose(obs, thr, rel_tol=1e-9, abs_tol=1e-9)
        cm = {"<": obs < thr and not cl, "<=": obs <= thr or cl, ">": obs > thr and not cl}
        cm[">="], cm["=="] = obs >= thr or cl, cl
        if not cm.get(_SLA_OP_A.get(op, op), False):
            return False
    return True


def recover_uncommitted_export(
    run_dir: Path, case_dir: Path, spec: dict[str, Any], loop_state: dict[str, Any]
) -> dict[str, Any] | None:
    """Recover a valid completed formal export that exited before ledger append."""
    rp, cp = Path(run_dir), Path(case_dir)
    res = verify_formal_measurement_only(rp, spec)
    if not res.passed:
        return None
    ri = _load_obj(rp / "run_invocation.json")[0] or {}
    is_y0, sla_ok = rp.name == "y0_run", evaluate_sla_tiers(res.metrics, spec)
    tps = float(res.metrics.get("tok_s_per_unit", 0.0))
    ap, asha = rp / "audit_receipt.json", None
    if is_y0:
        av, etype = "Y0_EXEMPT", "Y0_BASELINE"
    elif ap.is_file():
        asha, ad = _sha256(ap), _load_obj(ap)[0]
        raw_v = ad.get("verdict") if ad else None
        av = raw_v.strip().upper() if isinstance(raw_v, str) else "PENDING_AUDIT"
        if av == "PASS":
            ares = verify_audit_and_commit_binding(
                rp, expected_commit=res.commit_c or None, require_receipt=True
            )
            if not ares.passed:
                av = "PENDING_AUDIT"
        et_m = {"PASS": "S4_FORMAL_PASS", "REJECT": "S4_FORMAL_REJECTED"}
        etype = et_m.get(av, "S4_FORMAL_PENDING_AUDIT")
    else:
        av, etype = "PENDING_AUDIT", "S4_FORMAL_PENDING_AUDIT"
    bc, wt = as_dict(loop_state.get("best_champion")), as_dict(loop_state.get("working_trunk"))
    pbest = float(bc["tok_s_per_unit"]) if _num(bc.get("tok_s_per_unit")) else None
    ok_c = is_y0 or (ap.is_file() and av == "PASS")
    new_champ = ok_c and sla_ok and (pbest is None or tps > pbest)
    try:
        rel_dir = str(rp.resolve().relative_to(cp.resolve()))
    except ValueError:
        rel_dir = str(rp)
    rnd = int(ri.get("round", 0 if is_y0 else loop_state.get("current_round", 0)))
    att = int(ri.get("attempt", 0 if is_y0 else loop_state.get("current_attempt", 0)))
    cid = str(spec.get("case_id") or loop_state.get("case_id") or cp.name)
    rid = str(ri.get("run_id") or f"recovered_{rp.name}")
    bsha = wt["commit"] if isinstance(wt.get("commit"), str) else None
    k1 = "schema_version run_id case_id entry_type round attempt commit_sha base_trunk_sha"
    k2 = "is_new_champion tok_s_per_unit physical_device_count sla_satisfied formal_metrics"
    k3 = "accuracy_score audit_verdict audit_receipt_sha256 run_dir recorded_at recovered_from_raw"
    v1 = ("rsi.e2e_ledger_entry.v1", rid, cid, etype, rnd, att, res.commit_c or None, bsha)
    v2 = (new_champ, tps, res.physical_device_count, sla_ok, res.metrics)
    acc_s, now = float(ri.get("accuracy_score", 0.0)), datetime.now(UTC).isoformat()
    v3 = (acc_s, av, asha, rel_dir, now, True)
    return dict(zip(f"{k1} {k2} {k3}".split(), (*v1, *v2, *v3), strict=True))
