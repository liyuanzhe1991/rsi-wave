"""AIPerf raw export adapter with dynamic unit normalization and four-way drain parsing."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from rsi import contracts as C


@dataclass(slots=True)
class RichNormalizedBenchExport(C.NormalizedBenchExport):
    """`NormalizedBenchExport` enriched with normalized percentile metrics & request count."""

    metrics: dict[str, float] = field(default_factory=dict)
    request_count: int | None = None


def toks(text: str) -> tuple[str, ...]:
    return tuple(text.split())


def words(text: str) -> frozenset[str]:
    return frozenset(text.split())


def as_dict(v: Any) -> dict[str, Any]:
    return v if isinstance(v, dict) else {}


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _smap(spec: str) -> dict[str, float]:
    return {t: float(f) for s in spec.split(";") for ns, f in [s.split("=")] for t in ns.split()}


_PCT = toks("p1 p5 p10 p25 p50 p75 p90 p95 p99 p999 min max")
_PRI = toks("avg value mean p50 median val")
_NM1 = "schema_version aiperf_version tool_version version benchmark_id telemetry_data input_config"
_NM2 = "run_info was_cancelled is_complete error_summary start_time end_time branch_stats"
_NM3 = "warmup_metrics metadata units unit_map submission_valid submission_invalid_reasons"
_NM4 = "cancelled_request_count in_flight in_flight_at_exit concurrency warmup_request_count"
_NM5 = "physical_device_count device_count tok_s_per_unit client_bottleneck_suspected"
_NM6 = "client_health client_metrics phase_runner status records metrics summary"
_NON_METRIC = words(f"{_NM1} {_NM2} {_NM3} {_NM4} {_NM5} {_NM6}")
_DK1 = "benchmark_duration duration duration_s profiling_duration window_duration"
_DUR_KEYS = toks(f"{_DK1} elapsed elapsed_s")
_DUR_SET = frozenset(_DUR_KEYS)
_L1 = "time_to_first_token ttft ttft_ms time_to_second_token time_to_first_output_token"
_L2 = "time_per_output_token tpot tpot_ms itl itl_ms decode_duration http_req_duration"
_L3 = "http_req_waiting http_req_sending http_req_receiving http_req_connecting http_req_total"
_L4 = "http_req_blocked http_req_dns_lookup http_req_connection_overhead"
_LAT_SET = words(f"{_L1} {_L2} {_L3} {_L4}")
_TPS_SET = words("tok_s total_tok_s req_s qps")
_RATIO_SET = words("error_rate http_req_connection_reused theoretical_prefix_cache_hit")
_FLAT_SET = words("request_count completed_request_count total_output_tokens")

# Canonical single-source unit multipliers (shared with rsi.verifier).
_T1 = "ns nsec nanosecond nanoseconds=1e-6; us usec µs μs microsecond microseconds=1e-3;"
_T2 = " ms msec millisecond milliseconds=1; s sec secs second seconds=1000;"
_T3 = " min mins minute minutes=60000; h hr hour hours=3600000"
TIME_TO_MS = _smap(_T1 + _T2 + _T3)
_TIME_S = {k: v / 1000.0 for k, v in TIME_TO_MS.items()}
_K1 = "tok/s tok/sec token/s token/sec tokens/s tokens/sec tokens/second tokens_per_second"
_K2 = " tok/s/user tok/sec/user tokens/s/user tokens/sec/user=1;"
_K3 = " tok/ms tokens/ms ktok/s ktokens/s ktokens/sec=1000; tok/min tokens/min=0.016666666666666666"
_TOK_S = _smap(_K1 + _K2 + _K3)
_R1 = "req/s req/sec request/s request/sec requests/s requests/sec requests/second"
_R2 = " requests_per_second qps=1; req/ms requests/ms=1000;"
_R3 = " req/min requests/min rpm=0.016666666666666666"
_REQ_S = _smap(_R1 + _R2 + _R3)
RATIO_TO_FRAC = _smap("% pct percent percentage=0.01; ratio fraction=1")
_UT_K = toks("duration latency ratio tok_throughput req_throughput")
_UT_V = ((_TIME_S,), (TIME_TO_MS,), (RATIO_TO_FRAC,), (_TOK_S, _REQ_S), (_REQ_S, _TOK_S))
_UNIT_TBL = dict(zip(_UT_K, _UT_V, strict=True))
_LF1 = "ttft:time_to_first_token ttft ttft_ms time_to_first_output_token"
_LF2 = "itl:inter_token_latency itl itl_ms inter_chunk_latency"
_LF3 = "tpot:time_per_output_token tpot tpot_ms;request_latency:request_latency http_req_duration"
_LF = f"{_LF1};{_LF2};{_LF3}".split(";")
_LAT_FAMS = tuple((k, toks(v)) for p in _LF for k, v in [p.split(":")])
_TK1 = "output_token_throughput total_tok_s token_throughput tok_s"
_TPS_KEYS = toks(f"{_TK1} effective_decode_throughput total_token_throughput")
_IC = re.IGNORECASE
_RE_WARM = re.compile(r"Phase\s+\S+\s+\(warmup\)\s+complete\s*\|\s*completed=(\d+)", _IC)
_RE_PSTART = re.compile(r"Phase\s+\S+\s+\(profiling\)\s+started", _IC)
_PD_S = r"Phase\s+\S+\s+\(profiling\)\s+complete\s*\|\s*completed=(\d+),\s*cancelled=(\d+),\s*errors=(\d+)"
_RE_PDONE = re.compile(_PD_S, _IC)
_PI_S = "in_flight:profiling_in_flight:0 final_requests_cancelled:profiling_cancelled:1 "
_PI_S += "final_request_errors:profiling_errors:0 final_requests_completed:profiling_completed:0"
_PI_R = [s.split(":") for s in _PI_S.split()]
_RE_PINT = tuple((re.compile(rf"\b{p}=(\d+)\b"), k, m == "1") for p, k, m in _PI_R)
_RE_CANC = re.compile(r"\bcancelled=(\d+)\b")
_RE_WCANC = re.compile(r"\bwas_cancelled=(True|False)\b")
_RE_TCONC = re.compile(r"phase\s+profiling.*target\s+concurrency\s+(\d+)", _IC)
_RE_CCONC = re.compile(r"--concurrency(?:\s+|=)(\d+)")


def _pri(e: dict[str, Any]) -> float | None:
    return next((float(e[k]) for k in _PRI if is_number(e.get(k))), None)


def _as_int(obj: Any) -> int | None:
    if is_number(obj):
        return round(float(obj))
    if isinstance(obj, dict):
        n, c = _pri(obj), obj.get("count")
        return round(n) if n is not None else (round(float(c)) if is_number(c) else None)
    return None


def _fint(srcs: tuple[dict[str, Any], ...], keys: tuple[str, ...], lo: int = 0) -> int | None:
    for s in srcs:
        for k in keys:
            if (v := _as_int(s.get(k))) is not None and v >= lo:
                return v
    return None


def _fbool(srcs: tuple[dict[str, Any], ...], key: str, default: bool | None) -> bool | None:
    return next((s[key] for s in srcs if isinstance(s.get(key), bool)), default)


def _pick(nv: dict[str, float], keys: tuple[str, ...]) -> float | None:
    return next((float(nv[k]) for k in keys if k in nv), None)


def _um(d: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for mk in ("units", "unit_map"):
        for k, v in as_dict(d.get(mk)).items():
            if isinstance(v, str) and v.strip():
                out[str(k)] = v.strip()
    return out


def _kind(name: str) -> str:
    low = name.strip().lower()
    if low in _DUR_SET or low.endswith("_duration_s"):
        return "duration"
    if low in _LAT_SET or "latency" in low:
        return "latency"
    if low in _TPS_SET or "throughput" in low:
        return (
            "req_throughput" if ("request" in low or low in {"req_s", "qps"}) else "tok_throughput"
        )
    return "ratio" if (low in _RATIO_SET or low.endswith(("_error_rate", "_pct"))) else "other"


def _conv(name: str, val: float, unit: str) -> float:
    uk, k = unit.strip().lower(), _kind(name)
    if (tables := _UNIT_TBL.get(k)) is not None:
        for tbl in tables:
            if uk in tbl:
                return val * tbl[uk]
        raise C.AdapterSchemaError("SCHEMA_UNSUPPORTED_UNIT", f"Bad {k} unit {unit!r} for {name!r}")
    if uk in TIME_TO_MS and name.strip().lower().endswith("_time"):
        return val * TIME_TO_MS[uk]
    return val * RATIO_TO_FRAC[uk] if uk in RATIO_TO_FRAC else val


def _has_flat(raw: dict[str, Any]) -> bool:
    for k, v in raw.items():
        if k in _NON_METRIC or (k.strip().lower() not in _FLAT_SET and _kind(k) == "other"):
            continue
        if is_number(v) or (isinstance(v, dict) and ("unit" in v or _pri(v) is not None)):
            return True
    return False


def detect_envelope_version(
    raw_payload: dict[str, Any],
) -> tuple[str, Literal["flat_summary", "nested_metrics"]]:
    """Detect benchmark tool version and envelope layout (`flat_summary` or `nested_metrics`)."""
    if not isinstance(raw_payload, dict) or not raw_payload:
        raise C.AdapterSchemaError("SCHEMA_INVALID_PAYLOAD", "Payload must be non-empty JSON")
    av = raw_payload.get("aiperf_version") or raw_payload.get("tool_version")
    sv = raw_payload.get("schema_version")
    if isinstance(av, str) and av.strip():
        s = sv.strip() if isinstance(sv, str) and sv.strip() and sv != av else ""
        ver = f"{av.strip()}+schema{s}" if s else av.strip()
    else:
        raw_vs = (sv, raw_payload.get("version"))
        vs = [str(x).strip() for x in raw_vs if isinstance(x, (str, int, float))]
        ver = next((x for x in vs if x), "unknown")
    if _has_flat(raw_payload):
        return ver, "flat_summary"
    for ck in ("metrics", "records", "summary"):
        c = raw_payload.get(ck)
        is_lst = isinstance(c, list) and bool(c) and all(isinstance(x, dict) for x in c)
        if (isinstance(c, dict) and c) or is_lst:
            return ver, "nested_metrics"
    raise C.AdapterSchemaError("SCHEMA_UNSUPPORTED_ENVELOPE", f"Bad envelope (ver={ver!r})")


def normalize_metrics_units(metrics_raw: dict[str, Any]) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize raw benchmark metrics to canonical units strictly using explicit `unit` metadata."""
    if not isinstance(metrics_raw, dict):
        raise C.AdapterSchemaError("SCHEMA_INVALID_METRICS", "metrics_raw must be a dict")
    um, mapping = _um(metrics_raw), metrics_raw
    if not _has_flat(metrics_raw):
        for ck in ("metrics", "records", "summary"):
            c = metrics_raw.get(ck)
            if isinstance(c, dict) and c:
                um.update(_um(c))
                mapping = c
                break
            if isinstance(c, list) and c:
                if all(isinstance(x, dict) and ("metric" in x or "name" in x) for x in c):
                    mapping = {str(x.get("metric") or x.get("name")): x for x in c}
                    break
                av: dict[str, list[float]] = {}
                au: dict[str, str | None] = {}
                skip = _NON_METRIC | {"request_id", "session_id", "id", "error"}
                for item in c:
                    for k, v in item.items() if isinstance(item, dict) else ():
                        if k in skip:
                            continue
                        if isinstance(v, dict) and (num := _pri(v)) is not None:
                            av.setdefault(k, []).append(num)
                            u = v.get("unit")
                            us = u.strip() if isinstance(u, str) and u.strip() else None
                            au[k] = us or au.get(k, um.get(k))
                        elif is_number(v) and _kind(k) != "other":
                            av.setdefault(k, []).append(float(v))
                            au.setdefault(k, um.get(k))
                mapping = {k: {"avg": sum(vs) / len(vs), "unit": au.get(k)} for k, vs in av.items()}
                break
    norm, umap = {}, {}
    for k, e in mapping.items():
        if k in _NON_METRIC:
            continue
        if isinstance(e, dict):
            pval, pcts = _pri(e), [(pk, float(e[pk])) for pk in _PCT if is_number(e.get(pk))]
            if pval is None and not pcts:
                continue
            ru = e.get("unit")
            us = ru.strip() if isinstance(ru, str) and ru.strip() else um.get(k, "")
            if not us:
                raise C.AdapterSchemaError(C.SCHEMA_UNIT_MISSING, f"Metric {k!r} missing 'unit'")
            if pval is not None:
                norm[k] = _conv(k, pval, us)
            for pk, pv in pcts:
                norm[f"{k}_{pk}"] = _conv(k, pv, us)
            umap[k] = us
        elif is_number(e):
            us = um.get(k, "")
            if _kind(k) != "other" and not us:
                raise C.AdapterSchemaError(C.SCHEMA_UNIT_MISSING, f"Metric {k!r} missing 'unit'")
            if us:
                norm[k], umap[k] = _conv(k, float(e), us), us
    return norm, umap


def parse_aiperf_export(
    client_raw_dir: Path, *, physical_device_count: int
) -> C.NormalizedBenchExport:
    """Parse an AIPerf export directory into a hardware-neutral `NormalizedBenchExport`."""
    pdc = physical_device_count
    if not isinstance(pdc, int) or isinstance(pdc, bool) or pdc <= 0:
        raise ValueError(f"physical_device_count must be positive int, got {pdc!r}")
    raw_dir = Path(client_raw_dir)
    if raw_dir.is_file():
        exp_path = raw_dir
    elif raw_dir.is_dir():
        pri = toks("profile_export_aiperf profile_export aiperf_export summary formal_summary")
        exp_path = next((p for n in pri if (p := raw_dir / f"{n}.json").is_file()), None)
        if exp_path is None:
            skip_p = ("server_metrics", "telemetry")
            cs = [p for p in sorted(raw_dir.glob("*.json")) if not p.name.startswith(skip_p)]
            if not cs:
                raise C.AdapterSchemaError("SCHEMA_EXPORT_NOT_FOUND", f"No JSON in {raw_dir}")
            hits = [p for p in cs if "export" in p.name.lower() or "profile" in p.name.lower()]
            exp_path = hits[0] if hits else cs[0]
    else:
        raise C.AdapterSchemaError("SCHEMA_EXPORT_NOT_FOUND", f"Missing dir: {raw_dir}")
    raw_bytes = exp_path.read_bytes()
    raw_sha = hashlib.sha256(raw_bytes).hexdigest()
    try:
        raw = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise C.AdapterSchemaError("SCHEMA_INVALID_JSON", f"Bad JSON {exp_path}: {exc}") from exc
    tool_ver, _ = detect_envelope_version(raw)
    nvals, umap = normalize_metrics_units(raw)
    log: dict[str, Any] = {}
    base = raw_dir.parent if raw_dir.is_file() else raw_dir
    lpath = next((p for p in (base / "logs/aiperf.log", base / "aiperf.log") if p.is_file()), None)
    if lpath is None and (ld := base / "logs").is_dir():
        lpath = next((p for p in sorted(ld.glob("*.log")) if p.is_file()), None)
    if lpath is not None:
        in_prof = False
        for line in lpath.read_text(encoding="utf-8", errors="replace").splitlines():
            if m := _RE_WARM.search(line):
                log["warmup_completed"] = int(m.group(1))
            in_prof = in_prof or bool(_RE_PSTART.search(line))
            if m := _RE_TCONC.search(line):
                log["concurrency"] = int(m.group(1))
            low = line.lower()
            if in_prof or "profiling" in low:
                pc = log.get("profiling_cancelled", 0)
                if m := _RE_PDONE.search(line):
                    log["profiling_completed"] = int(m.group(1))
                    log["profiling_errors"] = int(m.group(3))
                    log["profiling_cancelled"] = max(pc, int(m.group(2)))
                elif "timed out" in low and "stats:" in low and (m := _RE_CANC.search(line)):
                    log["profiling_cancelled"] = max(pc, int(m.group(1)))
                for pat, key, tmax in _RE_PINT:
                    if m := pat.search(line):
                        v = int(m.group(1))
                        log[key] = max(log.get(key, 0), v) if tmax else v
                if m := _RE_WCANC.search(line):
                    log["was_cancelled"] = m.group(1) == "True"
            if "_finalize_and_process_results completed" in line or "All credits completed" in line:
                log["is_complete"] = True
    meta, st = as_dict(raw.get("metadata")), as_dict(raw.get("status"))
    pr, ic = as_dict(raw.get("phase_runner")), as_dict(raw.get("input_config"))
    phases = [p for p in (ic.get("phases") or []) if isinstance(p, dict)]
    is_complete = bool(_fbool((raw, st, meta, log), "is_complete", False))
    was_canc = bool(_fbool((raw, st, meta), "was_cancelled", False) or log.get("was_cancelled"))
    all_c = [_as_int(s.get("cancelled_request_count")) for s in (raw, st, meta)]
    all_c.append(log.get("profiling_cancelled"))
    canc_cnt = max((c for c in all_c if isinstance(c, int) and c >= 0), default=0)
    ifl = _fint((raw, pr, st, meta), ("in_flight_at_exit", "in_flight"))
    in_flight = (_as_int(log.get("profiling_in_flight")) or 0) if ifl is None else ifl
    dur = next((float(nvals[k]) for k in _DUR_KEYS if nvals.get(k, 0.0) > 0), 0.0)
    t0s, t1s = raw.get("start_time"), raw.get("end_time")
    if dur == 0.0 and isinstance(t0s, str) and isinstance(t1s, str):
        try:
            iso = datetime.fromisoformat
            dur = max(0.0, (iso(t1s) - iso(t0s)).total_seconds())
        except ValueError:
            pass
    if dur == 0.0:
        dur = next((float(p["duration"]) for p in phases if is_number(p.get("duration"))), 0.0)
    prof = [p for p in phases if "profiling" in (p.get("kind"), p.get("name"))]
    csrcs = (raw, *prof, *phases, as_dict(ic.get("loadgen")), as_dict(ic.get("benchmark")), ic)
    conc = _fint(csrcs, ("concurrency",), 1)
    if conc is None:
        cmd = as_dict(raw.get("run_info")).get("cli_command")
        m = _RE_CCONC.search(cmd) if isinstance(cmd, str) else None
        conc = int(m.group(1)) if m else (_as_int(log.get("concurrency")) or 0)
    rc_k, wk = ("completed_request_count", "request_count"), "warmup_request_count"
    wc = [c for s in (raw, ic) if (c := _as_int(s.get(wk))) is not None and c >= 0]
    if wm := as_dict(raw.get("warmup_metrics")):
        hits = [c for k in rc_k if (c := _as_int(wm.get(k))) is not None and c >= 0]
        if not hits:
            for x in wm.values():
                if isinstance(x, dict) and is_number(x.get("count")):
                    hits = [round(float(x["count"]))]
                    break
        wc.extend(hits)
    for p in phases:
        pw = _as_int(p.get("request_count") or p.get("warmup_request_count"))
        if "warmup" in (p.get("kind"), p.get("name")) and pw is not None and pw >= 0:
            wc.append(pw)
    if isinstance(lw := log.get("warmup_completed"), int) and lw >= 0:
        wc.append(lw)
    warmup = max(wc, default=0)
    req_cnt = _fint((raw, meta, nvals), rc_k)
    if req_cnt is None and isinstance(lp := log.get("profiling_completed"), int) and lp >= 0:
        req_cnt = lp
    if req_cnt is None:
        lk = toks("request_latency time_to_first_token inter_token_latency time_per_output_token")
        req_cnt = _fint(tuple(as_dict(raw.get(k)) for k in lk), ("count",))
    if (er := _pick(nvals, ("request_error_rate", "error_rate"))) is not None:
        err_rate = max(0.0, er)
    else:
        es = raw.get("error_summary")
        if isinstance(es, list):
            ec = sum(_as_int(x.get("count")) or 1 if isinstance(x, dict) else 1 for x in es)
        else:
            ec = sum(_as_int(v) or 1 for v in es.values()) if isinstance(es, dict) else 0
        if isinstance(le := log.get("profiling_errors"), int):
            ec = max(ec, le)
        tot = (_fint((raw,), rc_k) or (_as_int(log.get("profiling_completed")) or 0)) + ec
        err_rate = (ec / tot) if tot > 0 else (1.0 if ec > 0 else 0.0)
    cb = _fbool((raw, meta), "client_bottleneck_suspected", None)
    if cb is None:
        c2s = nvals.get("credit_to_start_latency", 0.0)
        cb = c2s > 500.0 or nvals.get("credit_to_start_latency_p99", 0.0) > 2000.0
        for h in (as_dict(raw.get("client_health")), as_dict(raw.get("client_metrics"))):
            cpu = h.get("host_cpu_pct") or h.get("cpu_utilization_pct")
            lag, bq = h.get("event_loop_lag_ms"), h.get("send_queue_backlog")
            hi_c = is_number(cpu) and float(cpu) >= 90.0
            hi_l = (is_number(lag) and float(lag) >= 100.0) or (is_number(bq) and float(bq) > 0)
            cb = cb or h.get("client_bottleneck_suspected") is True or hi_c or hi_l
    sub_valid = _fbool((raw, meta), "submission_valid", None)
    if sub_valid is None:
        cmd = as_dict(raw.get("run_info")).get("cli_command")
        u_cmd = isinstance(cmd, str) and "--unsafe-override" in cmd
        sub_valid = not (ic.get("unsafe_override") is True or u_cmd)
    tot_tok = _pick(nvals, _TPS_KEYS)
    if tot_tok is None:
        ot = nvals.get("total_output_tokens")
        tot_tok = (ot / dur) if (ot is not None and dur > 0) else 0.0
    per_unit = tot_tok / pdc
    ttft, itl = _pick(nvals, _LAT_FAMS[0][1]) or 0.0, _pick(nvals, _LAT_FAMS[1][1]) or 0.0
    tpot_raw = _pick(nvals, _LAT_FAMS[2][1])
    ou = nvals.get("output_token_throughput_per_user", 0.0)
    tpot = tpot_raw if tpot_raw is not None else (itl or (1000.0 / ou if ou > 0.0 else 0.0))
    m: dict[str, float] = {nk: float(nv) for nk, nv in nvals.items() if is_number(nv)}
    for fam, keys in _LAT_FAMS:
        if fam == "request_latency" and (rl := _pick(nvals, keys)) is not None:
            m["request_latency_ms"] = rl
        for pk in _PCT:
            if (pv := _pick(nvals, tuple(f"{sk}_{pk}" for sk in keys))) is not None:
                m[f"{fam}_{pk}_ms"] = pv
    if tpot_raw is None and itl > 0.0:
        for pk in _PCT:
            if f"itl_{pk}_ms" in m:
                m.setdefault(f"tpot_{pk}_ms", m[f"itl_{pk}_ms"])
    sk_s = "total_tok_s tok_s_per_unit ttft_ms tpot_ms itl_ms duration_s concurrency error_rate "
    sk = toks(sk_s + "warmup_request_count")
    sv = (tot_tok, per_unit, ttft, tpot, itl, dur, float(conc), err_rate, float(warmup))
    m.update(zip(sk, sv, strict=True))
    if req_cnt is not None:
        m["request_count"] = float(req_cnt)
    a1 = (tool_ver, raw_sha, dur, conc, warmup, sub_valid, is_complete, was_canc, canc_cnt)
    a2 = (in_flight, tot_tok, per_unit, ttft, tpot, itl, err_rate, bool(cb), umap, m, req_cnt)
    return RichNormalizedBenchExport(*a1, *a2)
