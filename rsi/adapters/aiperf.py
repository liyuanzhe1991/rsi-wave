"""AIPerf raw export adapter: two-stage unit normalization and four-way drain parsing."""

from __future__ import annotations

import hashlib
import json
import math
import re
import shlex
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from rsi import contracts as C

SCHEMA_UNKNOWN_UNIT = "SCHEMA_UNKNOWN_UNIT"
SCHEMA_CONFLICTING_METRICS = "SCHEMA_CONFLICTING_METRICS"
SCHEMA_CONFLICTING_WORKLOAD = "SCHEMA_CONFLICTING_WORKLOAD"
SCHEMA_INVALID_WORKLOAD = "SCHEMA_INVALID_WORKLOAD"


@dataclass(slots=True)
class RichNormalizedBenchExport(C.NormalizedBenchExport):
    """`NormalizedBenchExport` enriched with normalized percentile metrics & request count."""

    metrics: dict[str, float] = field(default_factory=dict)
    request_count: int | None = None
    grace_period_timeout: bool = False


def toks(text: str) -> tuple[str, ...]:
    return tuple(text.split())


def words(text: str) -> frozenset[str]:
    return frozenset(text.split())


def as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _scale_map(spec: str) -> dict[str, float]:
    return {t: float(f) for c in spec.split(";") for n, f in (c.split("="),) for t in n.split()}


_PCTS = toks("p1 p5 p10 p25 p50 p75 p90 p95 p99 p999 min max")
_PRI_KEYS = toks("avg value mean val")
_CONTAINERS = ("metrics", "summary", "records")
_REC_SKIP = words(
    "request_id session_id id error error_message error_code status status_code http_status "
    "metric name unit finish_reason prompt response text model phase benchmark_phase is_error"
)
_TARGET_DUR = toks(
    "target_duration expected_duration planned_duration configured_duration "
    "target_duration_s expected_duration_s planned_duration_s configured_duration_s"
)
_TS_BARE = {
    "start": toks("start_time started_at created_at request_start_time start_timestamp"),
    "end": toks("end_time ended_at completed_at request_end_time end_timestamp"),
}
_TS_SCALES = {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1.0, "sec": 1.0}
_RE_TS_KEY = re.compile(r"^(?:request_)?(start|end)(?:_time|_timestamp)?_(ns|us|ms|s|sec)$")
_NON_METRIC = words(
    "schema_version aiperf_version tool_version version benchmark_id telemetry_data input_config "
    "run_info was_cancelled is_complete error_summary branch_stats warmup_metrics metadata units "
    "unit_map submission_valid submission_invalid_reasons cancelled_request_count "
    "cancelled_requests in_flight in_flight_at_exit concurrency warmup_request_count "
    "warmup_requests physical_device_count device_count tok_s_per_unit client_bottleneck_suspected "
    "client_health client_metrics phase_runner status records metrics summary"
) | frozenset((*_TARGET_DUR, *_TS_BARE["start"], *_TS_BARE["end"]))

# Canonical single-source unit multipliers (TIME_TO_MS & RATIO_TO_FRAC are shared with verifier).
TIME_TO_MS: dict[str, float] = _scale_map(
    "ns nsec nanosecond nanoseconds=1e-6; us usec µs μs microsecond microseconds=1e-3;"
    " ms msec millisecond milliseconds=1; s sec secs second seconds=1000;"
    " min mins minute minutes=60000; h hr hrs hour hours=3600000"
)
_TIME_TO_S = {u: f / 1000.0 for u, f in TIME_TO_MS.items()}
_TOK_TPS = _scale_map(
    "tok/s tok/sec token/s token/sec tokens/s tokens/sec tokens/second tokens_per_second=1;"
    " tok/ms token/ms tokens/ms ktok/s ktok/sec ktoken/s ktoken/sec ktokens/s ktokens/sec=1000;"
    " mtok/s mtok/sec mtokens/s mtokens/sec=1e6;"
    " tok/min token/min tokens/min tok/minute tokens/minute=0.016666666666666666"
)
_REQ_TPS = _scale_map(
    "req/s req/sec request/s request/sec requests/s requests/sec requests/second"
    " requests_per_second qps=1; req/ms request/ms requests/ms kreq/s kreq/sec krequests/s"
    " krequests/sec=1000; req/min request/min requests/min req/minute requests/minute"
    " rpm=0.016666666666666666"
)
RATIO_TO_FRAC: dict[str, float] = _scale_map("% pct percent percentage=0.01; ratio fraction=1")
_TOK_CNT = _scale_map("tok token tokens count=1; ktok ktoken ktokens=1000; mtok mtoken mtokens=1e6")
_REQ_CNT = _scale_map("req reqs request requests count 1 unitless=1")
_UNIT_TBL = {
    "duration": (_TIME_TO_S,),
    "latency": (TIME_TO_MS,),
    "ratio": (RATIO_TO_FRAC,),
    "req_throughput": (_REQ_TPS,),
    "token_count": (_TOK_CNT,),
    "req_count": (_REQ_CNT,),
}


def _kv_toks(spec: str) -> dict[str, tuple[str, ...]]:
    return {k: toks(v) for row in spec.split(";") for k, v in (row.split(":"),)}


# Single-source logical metric groups (strict output throughput; excludes total_token_throughput).
_GROUPS = _kv_toks(
    "duration_s:benchmark_duration profiling_duration window_duration measured_duration "
    "actual_duration elapsed_duration duration duration_s elapsed elapsed_s;"
    "output_tok_s:output_token_throughput decode_token_throughput generation_token_throughput "
    "output_tok_s;ttft_ms:time_to_first_token ttft ttft_ms;"
    "tpot_ms:time_per_output_token tpot tpot_ms;itl_ms:inter_token_latency itl itl_ms;"
    "error_rate:request_error_rate error_rate;"
    "completed_requests:completed_request_count completed_requests successful_requests "
    "success_requests succeeded_requests completed_count;"
    "sent_requests:sent_requests sent_request_count requests_sent total_requests_sent "
    "final_requests_sent;error_requests:error_requests error_request_count failed_requests "
    "failed_request_count errored_requests errored_request_count error_count num_errors;"
    "total_requests:total_request_count total_requests;"
    "total_output_tokens:total_output_tokens total_completion_tokens"
)
_LOGICAL_GROUPS = {k: canon for canon, ks in _GROUPS.items() for k in ks}
_CANON_OUT = "_canonical_output_tokens"
_PER_REQ_TOK = toks(
    "output_tokens output_token_count output_sequence_length "
    "usage_completion_tokens completion_tokens generated_tokens generation_tokens"
)
_PER_REQ_SUM = tuple(f"{k}_sum" for k in _PER_REQ_TOK)
_TOK_SET = frozenset(
    (*_GROUPS["total_output_tokens"], "total_usage_completion_tokens", *_PER_REQ_TOK)
)
_REQ_GRPS = toks("completed_requests sent_requests total_requests error_requests")
_REQ_SET = frozenset(("request_count", *(k for g in _REQ_GRPS for k in _GROUPS[g])))
_ADDITIVE = _REQ_SET | frozenset(
    (*_GROUPS["total_output_tokens"], "total_usage_completion_tokens", *_PER_REQ_SUM, _CANON_OUT)
)
_FLAT_SET = (
    _REQ_SET | _TOK_SET | frozenset((*_GROUPS["output_tok_s"], "effective_decode_throughput"))
)
_REQ_UNIT_KINDS = words("duration latency ratio tok_throughput req_throughput")
_LAT_EXTRA = toks(
    "time_to_second_token time_to_first_output_token decode_duration http_req_duration"
)
_LAT_SET = frozenset((*_GROUPS["ttft_ms"], *_GROUPS["tpot_ms"], *_GROUPS["itl_ms"], *_LAT_EXTRA))
_TPS_SET = words("output_tok_s decode_tok_s generation_tok_s tok_s total_tok_s req_s qps")
_RATIO_SET = frozenset((*_GROUPS["error_rate"], "http_req_connection_reused"))

_IC = re.IGNORECASE
_LOG_INT = r"\d(?:[\d,]*\d)?"
_RE_PHASE = re.compile(
    r"Phase\s+(\S+)\s+\((warmup|profiling)\)\s+(started|sending complete|complete)\b", _IC
)
_RE_TARGET_REQUESTS = re.compile(rf"target:\s*({_LOG_INT})\s+requests?\b", _IC)
_LOG_PATS = tuple(
    (re.compile(rf"\b(?:{'|'.join(alts)})=({_LOG_INT})\b"), key)
    for key, alts in _kv_toks(
        "profiling_sent:sent sent_requests final_requests_sent;"
        "profiling_completed:completed completed_requests final_requests_completed;"
        "profiling_cancelled:cancelled cancelled_requests cancelled_request_count "
        "final_requests_cancelled;"
        "profiling_errors:errors error_requests final_request_errors"
    ).items()
)
_RE_IN_FLIGHT = re.compile(rf"\b(?:in_flight_at_exit|in_flight)=({_LOG_INT})\b")
_RE_WAS_CANC = re.compile(r"\bwas_cancelled=(True|False)\b")
_RE_SESS = re.compile(r"\bsessions\s*:", _IC)
_RE_TCONC = re.compile(rf"phase\s+profiling.*target\s+concurrency\s+({_LOG_INT})\b", _IC)


def _log_int(raw: str) -> int:
    return int(raw.replace(",", ""))


# ---------------------------------------------------------------------------
# Stage 1: Single-leaf unit normalization & logical-key merge
# ---------------------------------------------------------------------------
def _pri(entry: dict[str, Any]) -> float | None:
    return next((float(entry[k]) for k in _PRI_KEYS if is_number(entry.get(k))), None)


def _as_int(obj: Any) -> int | None:
    if is_number(obj):
        return round(float(obj))
    if isinstance(obj, dict):
        v = _pri(obj)
        v = float(obj["count"]) if v is None and is_number(obj.get("count")) else v
        return round(v) if v is not None else None
    return None


def _first_val(mapping: dict[str, float], *keys: str) -> float | None:
    return next((float(mapping[k]) for k in keys if k in mapping), None)


def _hi(a: int | None, b: int | None) -> int | None:
    return b if a is None else (a if b is None else max(a, b))


def _metric_kind(name: str) -> str:
    low = name.strip().lower()
    planned = ("target_", "expected_", "planned_", "configured_")
    if low in _GROUPS["duration_s"] or (
        low.endswith("_duration_s") and not low.startswith(planned)
    ):
        return "duration"
    if low in _LAT_SET or "latency" in low:
        return "latency"
    if low in _TPS_SET or "throughput" in low or low.endswith("_tok_s"):
        return "req_throughput" if "request" in low or low in {"req_s", "qps"} else "tok_throughput"
    if low in _RATIO_SET or low.endswith(("_error_rate", "_error_ratio", "_pct")):
        return "ratio"
    return "token_count" if low in _TOK_SET else ("req_count" if low in _REQ_SET else "other")


def _convert_unit(name: str, value: float, unit: str) -> float:
    low, uk = name.strip().lower(), unit.strip().lower()
    kind = _metric_kind(low)
    if kind == "tok_throughput":
        uk = uk.removesuffix("/user")
        tables = (_TOK_TPS,) if "token" in low or "tok" in low else (_TOK_TPS, _REQ_TPS)
    else:
        tables = _UNIT_TBL.get(kind)
    if tables is not None:
        for tbl in tables:
            if uk in tbl:
                return value * tbl[uk]
        raise C.AdapterSchemaError(SCHEMA_UNKNOWN_UNIT, f"Unknown {kind} unit {unit!r}: {name!r}")
    if uk in TIME_TO_MS and (low.endswith("_time") or low.startswith("http_req_")):
        return value * TIME_TO_MS[uk]
    return value * RATIO_TO_FRAC[uk] if uk in RATIO_TO_FRAC else value


def _logical_metric_id(metric_key: str) -> str:
    low = metric_key.strip().lower()
    if low in _LOGICAL_GROUPS:
        return _LOGICAL_GROUPS[low]
    for pct in _PCTS:
        sfx = f"_{pct}"
        if low.endswith(sfx) and (stem := low[: -len(sfx)]) in _LOGICAL_GROUPS:
            return f"{_LOGICAL_GROUPS[stem]}{sfx}"
    return low


def _is_descriptor_row(item: dict[str, Any]) -> bool:
    name = item.get("metric") if isinstance(item.get("metric"), str) else item.get("name")
    has_val = _pri(item) is not None or "unit" in item or any(is_number(item.get(p)) for p in _PCTS)
    return bool(isinstance(name, str) and name.strip() and has_val)


def _iter_dict_layers(mapping: dict[str, Any]) -> list[dict[str, Any]]:
    layers = [mapping]
    for ck in _CONTAINERS:
        if isinstance(sub := mapping.get(ck), dict) and sub:
            layers.extend(_iter_dict_layers(sub))
    return layers


def _unit_map_of(mapping: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for mk in ("units", "unit_map"):
        for k, u in as_dict(mapping.get(mk)).items():
            if isinstance(u, str) and u.strip():
                out[str(k)] = u.strip()
    return out


def _merge_layers(
    *layers: tuple[dict[str, float], dict[str, str]],
) -> tuple[dict[str, float], dict[str, str]]:
    """Merge normalized layers by logical metric id; raise on cross-layer contradictions."""
    merged_vals: dict[str, float] = {}
    merged_units: dict[str, str] = {}
    seen: dict[str, tuple[str, float]] = {}
    for layer_vals, layer_units in layers:
        for key, val in layer_vals.items():
            lid = _logical_metric_id(key)
            if lid in seen:
                pk, pv = seen[lid]
                if not math.isclose(pv, val, rel_tol=1e-6, abs_tol=1e-9):
                    msg = f"Conflict {lid!r}: {pk}={pv} vs {key}={val}"
                    raise C.AdapterSchemaError(SCHEMA_CONFLICTING_METRICS, msg)
            else:
                seen[lid] = (key, val)
            merged_vals.setdefault(key, val)
        for key, u in layer_units.items():
            prev = merged_units.get(key)
            if not prev or prev == u:
                merged_units[key] = u
            else:
                merged_units[key] = ",".join(sorted({p for p in f"{prev},{u}".split(",") if p}))
    return merged_vals, merged_units


def _normalize_layer(
    mapping: dict[str, Any], inherited_units: dict[str, str], *, is_record: bool = False
) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize direct metric leaves of one mapping immediately into canonical units."""
    local_u = {**inherited_units, **_unit_map_of(mapping)}
    skip = _NON_METRIC | (_REC_SKIP if is_record else frozenset())
    entries = [
        (k, v) for k, v in mapping.items() if k not in skip and not _RE_TS_KEY.match(k.lower())
    ]
    if is_record and (usage := as_dict(mapping.get("usage"))):
        entries.extend(
            (uk, usage[uk])
            for uk in ("completion_tokens", "output_tokens")
            if uk not in mapping and usage.get(uk) is not None
        )

    leaves: list[tuple[dict[str, float], dict[str, str]]] = []
    for key, entry in entries:
        low, kind = key.strip().lower(), _metric_kind(key)
        fb_u = local_u.get(key) or local_u.get(low, "")
        if isinstance(entry, dict):
            pri = _pri(entry)
            pcts = [(p, float(entry[p])) for p in _PCTS if is_number(entry.get(p))]
            r_sum = float(entry["sum"]) if is_number(entry.get("sum")) else None
            r_cnt = float(entry["count"]) if is_number(entry.get("count")) else None
            if is_number(entry.get("median")) and not is_number(entry.get("p50")):
                pcts.append(("p50", float(entry["median"])))
            if kind == "latency" and pri is None and r_sum is not None and (r_cnt or 0) > 0:
                pri = r_sum / r_cnt
            if pri is None:
                pri = r_cnt if kind == "req_count" else (r_sum if kind == "token_count" else None)
            if pri is None and not pcts:
                continue
            ru = entry.get("unit")
            u_str = ru.strip() if isinstance(ru, str) and ru.strip() else fb_u
        elif is_number(entry):
            pri, pcts, r_sum, r_cnt, u_str = float(entry), [], None, None, fb_u
            if not u_str and kind not in _REQ_UNIT_KINDS | {"token_count", "req_count"}:
                continue
        else:
            continue

        if not u_str and kind not in {"token_count", "req_count"}:
            raise C.AdapterSchemaError(C.SCHEMA_UNIT_MISSING, f"Metric {key!r} missing 'unit'")
        conv = (lambda v, k=key, u=u_str: _convert_unit(k, v, u)) if u_str else float
        vals = {f"{key}_{pct}": conv(pv) for pct, pv in pcts}
        if pri is not None:
            vals[key] = conv(pri)

        tok_sum: float | None = None
        if low in _PER_REQ_TOK:
            if r_sum is not None:
                tok_sum = conv(r_sum)
            elif pri is not None and r_cnt is not None and r_cnt >= 0.0:
                tok_sum = vals[key] * r_cnt
            elif is_record and pri is not None:
                tok_sum = vals[key]
        if tok_sum is not None:
            vals[f"{key}_sum"] = tok_sum
        if vals:
            leaves.append((vals, {key: u_str} if u_str else {}))
    merged_v, merged_u = _merge_layers(*leaves) if leaves else ({}, {})
    if is_record and merged_v:
        rec_tok = _first_val(
            merged_v,
            *(f"{k}_sum" for k in _PER_REQ_TOK),
            *_GROUPS["total_output_tokens"],
            "total_usage_completion_tokens",
        )
        if rec_tok is not None:
            merged_v[_CANON_OUT] = rec_tok
    return merged_v, merged_u


def _warmup_record(row: dict[str, Any]) -> bool:
    return any(
        layer.get("is_warmup") is True
        or any(
            "warmup" in str(layer.get(k, "")).lower()
            for k in ("benchmark_phase", "phase_kind", "phase")
        )
        for layer in (*_iter_dict_layers(row), as_dict(row.get("metadata")))
    )


def _normalize_records(
    items: list[Any], inherited_units: dict[str, str]
) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize each record immediately; merge descriptors and aggregate request rows."""
    layers: list[tuple[dict[str, float], dict[str, str]]] = []
    buckets: dict[str, tuple[list[float], set[str], set[str]]] = {}
    out_sum_keys: set[str] = set()
    sum_set = frozenset(_PER_REQ_SUM)

    for item in items:
        if not isinstance(item, dict) or _warmup_record(item):
            continue
        if _is_descriptor_row(item):
            name = str(item.get("metric") or item.get("name")).strip()
            layers.append(_normalize_layer({name: item}, {**inherited_units, **_unit_map_of(item)}))
            continue
        rec_vals, rec_units = _collect_layers(item, inherited_units, is_record=True)
        seen: set[str] = set()
        for key, val in rec_vals.items():
            if key.strip().lower() in sum_set:
                out_sum_keys.add(key)
                continue
            canon = _logical_metric_id(key)
            vals_l, keys_s, units_s = buckets.setdefault(canon, ([], set(), set()))
            if key in rec_units:
                units_s.update(p for p in rec_units[key].split(",") if p)
            if canon not in seen:
                seen.add(canon)
                vals_l.append(val)
                keys_s.add(key)

    if buckets:
        agg_vals, agg_units = {}, {}
        for canon, (vals_l, keys_s, units_s) in buckets.items():
            tot = math.fsum(sorted(vals_l))
            agg = tot if canon in _ADDITIVE else tot / len(vals_l)
            if canon == _CANON_OUT:
                agg_vals[_CANON_OUT] = agg
                if len(out_sum_keys) == 1:
                    agg_vals[next(iter(out_sum_keys))] = agg
                continue
            out_key = next(iter(keys_s)) if len(keys_s) == 1 else canon
            agg_vals[out_key] = agg
            if units_s:
                agg_units[out_key] = ",".join(sorted(units_s))
        layers.append((agg_vals, agg_units))
    return _merge_layers(*layers) if layers else ({}, {})


def _collect_layers(
    mapping: dict[str, Any], inherited_units: dict[str, str], *, is_record: bool = False
) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize direct leaves and merge nested `metrics`, `summary`, and `records` layers."""
    local_u = {**inherited_units, **_unit_map_of(mapping)}
    layers = [_normalize_layer(mapping, local_u, is_record=is_record)]
    for ck in _CONTAINERS:
        box = mapping.get(ck)
        if isinstance(box, dict) and box:
            layers.append(_collect_layers(box, local_u, is_record=is_record))
        elif isinstance(box, list) and box:
            layers.append(_normalize_records(box, local_u))
    return _merge_layers(*layers)


def detect_envelope_version(
    raw_payload: dict[str, Any],
) -> tuple[str, Literal["flat_summary", "nested_metrics"]]:
    """Detect benchmark tool version and envelope layout (`flat_summary` or `nested_metrics`)."""
    if not isinstance(raw_payload, dict) or not raw_payload:
        raise C.AdapterSchemaError("SCHEMA_INVALID_PAYLOAD", "Payload must be non-empty JSON")
    tv = raw_payload.get("aiperf_version") or raw_payload.get("tool_version")
    sv = raw_payload.get("schema_version")
    if isinstance(tv, str) and tv.strip():
        s = sv.strip() if isinstance(sv, str) and sv.strip() and sv != tv else ""
        ver = f"{tv.strip()}+schema{s}" if s else tv.strip()
    else:
        vs = (sv, raw_payload.get("version"))
        clean_vs = [
            str(v).strip() for v in vs if isinstance(v, (str, int, float)) and str(v).strip()
        ]
        ver = clean_vs[0] if clean_vs else "unknown"
    for k, v in raw_payload.items():
        low = k.strip().lower()
        if k in _NON_METRIC or _RE_TS_KEY.match(low):
            continue
        if low not in _FLAT_SET and _metric_kind(low) == "other":
            continue
        if is_number(v) or (isinstance(v, dict) and ("unit" in v or _pri(v) is not None)):
            return ver, "flat_summary"
    for ck in _CONTAINERS:
        box = raw_payload.get(ck)
        if isinstance(box, dict) and box:
            return ver, "nested_metrics"
        if isinstance(box, list) and box and all(isinstance(x, dict) for x in box):
            return ver, "nested_metrics"
    raise C.AdapterSchemaError("SCHEMA_UNSUPPORTED_ENVELOPE", f"Bad envelope (ver={ver!r})")


def normalize_metrics_units(metrics_raw: dict[str, Any]) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize raw benchmark metrics to canonical units strictly using explicit `unit` metadata."""
    if not isinstance(metrics_raw, dict):
        raise C.AdapterSchemaError("SCHEMA_INVALID_METRICS", "metrics_raw must be a dict")
    return _collect_layers(metrics_raw, {})


# ---------------------------------------------------------------------------
# Stage 2: File resolution, phase-ordered log drain, timestamps & export
# ---------------------------------------------------------------------------
def _iter_files(
    base: Path, suffix: str, allowed: frozenset[str] | None, *, include_logs: bool = False
) -> dict[str, Path]:
    root = base.resolve()
    if allowed is not None:
        raw_cands = [base / rel for rel in sorted(allowed) if rel.lower().endswith(suffix)]
    else:
        raw_cands = sorted(base.glob(f"*{suffix}"))
        logs_dir = base / "logs"
        if include_logs and logs_dir.is_dir() and not logs_dir.is_symlink():
            raw_cands.extend(logs_dir.rglob(f"*{suffix}"))
    found: dict[str, Path] = {}
    for p in raw_cands:
        if not p.is_file() or p.is_symlink():
            continue
        try:
            rel = p.relative_to(base).as_posix()
            p.resolve(strict=False).relative_to(root)
        except ValueError:
            continue
        if allowed is None or rel in allowed:
            found[rel] = p
    return found


def _resolve_export_path(raw_dir: Path, allowed: frozenset[str] | None = None) -> Path:
    if raw_dir.is_file():
        if allowed is not None and raw_dir.name not in allowed:
            raise C.AdapterSchemaError("SCHEMA_EXPORT_NOT_FOUND", f"Unallowed: {raw_dir.name}")
        return raw_dir
    if not raw_dir.is_dir():
        raise C.AdapterSchemaError("SCHEMA_EXPORT_NOT_FOUND", f"Missing dir: {raw_dir}")
    skip = ("server_metrics", "telemetry")
    files = _iter_files(raw_dir, ".json", allowed)
    by_rel = {rel: p for rel, p in files.items() if not p.name.startswith(skip)}
    if not by_rel:
        raise C.AdapterSchemaError("SCHEMA_EXPORT_NOT_FOUND", f"No JSON in {raw_dir}")
    for name in toks("profile_export_aiperf profile_export aiperf_export summary formal_summary"):
        if (hit := by_rel.get(f"{name}.json")) is not None:
            return hit
    cands = sorted(by_rel.values())
    hits = [p for p in cands if "export" in p.name.lower() or "profile" in p.name.lower()]
    return hits[0] if hits else cands[0]


def _parse_aiperf_log(raw_dir: Path, allowed: frozenset[str] | None = None) -> dict[str, Any]:
    """Scan ordered `.log` segments; accumulate monotonic events and keep terminal `in_flight`."""
    base = raw_dir.parent if raw_dir.is_file() else raw_dir
    if not base.is_dir():
        return {}
    found = _iter_files(base, ".log", allowed, include_logs=True)
    if logs_dir := {k: v for k, v in found.items() if k.startswith("logs/")}:
        found = logs_dir

    def _nat(s: str) -> tuple[tuple[int, int | str], ...]:
        parts = re.split(r"(\d+)", s)
        return tuple((0, int(t)) if t.isdigit() else (1, t.lower()) for t in parts if t)

    log: dict[str, Any] = {}
    events = []
    profiling = []
    in_warm = False
    prof_send_done = False
    for _, path in sorted(found.items(), key=lambda kv: (_nat(kv[1].name), _nat(kv[0]))):
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            low = line.lower()
            if event := _RE_PHASE.search(line):
                name, kind, state = event.groups()
                in_warm = kind.lower() == "warmup"
                if in_warm:
                    prof_send_done = False
                elif state.lower() == "sending complete":
                    prof_send_done = True
                if state.lower() != "sending complete":
                    events.append((name, kind.lower(), state.lower()))
                if not in_warm:
                    ts = _parse_ts_seconds(line.partition(" - ")[0], None)
                    profiling.append((name, state.lower(), ts))
                if in_warm and (target := _RE_TARGET_REQUESTS.search(line)):
                    log["warmup_target"] = _log_int(target.group(1))
                if in_warm and state.lower() == "complete":
                    req = _RE_SESS.split(line, maxsplit=1)[0]
                    for pattern, key in _LOG_PATS:
                        if match := pattern.search(req):
                            field = key.replace("profiling_", "warmup_")
                            log[field] = log.get(field, 0) + _log_int(match.group(1))
            if m := _RE_TCONC.search(line):
                log.setdefault("concurrency", []).append((path.name, _log_int(m.group(1))))
            is_branch = "branchorchestrator" in low or "branch_orchestrator" in low
            skip = ("warmup" in low and "profiling" not in low) or is_branch
            if not in_warm and not skip:
                req = _RE_SESS.split(line, maxsplit=1)[0]
                for pat, key in _LOG_PATS:
                    if m := pat.search(req):
                        log[key] = max(log.get(key, 0), _log_int(m.group(1)))
                if m := _RE_WAS_CANC.search(line):
                    log["was_cancelled"] = m.group(1) == "True" or log.get("was_cancelled", False)
                if prof_send_done and (
                    "grace_period_timeout=true" in low
                    or "grace_period_timeout_triggered=true" in low
                ):
                    log["grace_period_timeout"] = True
                if m := _RE_IN_FLIGHT.search(req):
                    log["profiling_in_flight"] = _log_int(m.group(1))
                else:
                    sent, comp = log.get("profiling_sent"), log.get("profiling_completed")
                    canc, errs = log.get("profiling_cancelled", 0), log.get("profiling_errors", 0)
                    if (
                        isinstance(sent, int)
                        and sent > 0
                        and isinstance(comp, int)
                        and comp + canc + errs == sent
                    ):
                        log["profiling_in_flight"] = 0
            if "_finalize_and_process_results completed" in line or "All credits completed" in line:
                log["is_complete"] = True
    # Phase completion includes drain; only the sending barrier ends load generation.
    match profiling:
        case [(p, "started", start), (s, "sending complete", sent), (end, "complete", done)] if (
            p == s == end
        ):
            if None not in (start, sent, done) and start < sent <= done:
                log["profiling_send_s"] = sent - start
    # An auto-generated phase is absent from input_config. Require the complete,
    # ordered barrier, not just the presence of a warmup counter somewhere.
    match events:
        case [
            (w, "warmup", "started"),
            (w_end, "warmup", "complete"),
            (p, "profiling", "started"),
            (p_end, "profiling", "complete"),
        ] if w == w_end and p == p_end:
            if log.get("warmup_errors") == log.get("warmup_cancelled") == 0:
                log["warmup_phase"] = w
    return log


def _parse_ts_seconds(value: Any, scale: float | None) -> float | None:
    if isinstance(value, dict) and (p := _pri(value)) is not None:
        ru = value.get("unit")
        if isinstance(ru, str) and (uk := ru.strip().lower()) in _TIME_TO_S:
            return p * _TIME_TO_S[uk]
        return p * scale if scale is not None else None
    if scale is not None:
        return float(value) * scale if is_number(value) else None
    if isinstance(value, str) and (txt := value.strip()):
        try:
            iso = f"{txt[:-1]}+00:00" if txt.endswith("Z") else txt
            return datetime.fromisoformat(iso).timestamp()
        except ValueError:
            return None
    return None


def _measured_timestamp_span(
    dict_layers: tuple[dict[str, Any], ...], records: list[dict[str, Any]]
) -> float:
    def _first(srcs: tuple[dict[str, Any], ...], side: str) -> float | None:
        for s in srcs:
            for k in _TS_BARE[side]:
                if (v := _parse_ts_seconds(s.get(k), None)) is not None:
                    return v
            for k, rv in s.items():
                if (
                    (m := _RE_TS_KEY.match(k.lower()))
                    and m.group(1) == side
                    and (v := _parse_ts_seconds(rv, _TS_SCALES[m.group(2)])) is not None
                ):
                    return v
        return None

    for srcs in (*((ly,) for ly in dict_layers), dict_layers):
        t0, t1 = _first(srcs, "start"), _first(srcs, "end")
        if t0 is not None and t1 is not None and t1 > t0:
            return t1 - t0
    starts, ends = [], []
    for rec in records:
        srcs = (*_iter_dict_layers(rec), as_dict(rec.get("timing")), as_dict(rec.get("metadata")))
        if (t0 := _first(srcs, "start")) is not None:
            starts.append(t0)
        if (t1 := _first(srcs, "end")) is not None:
            ends.append(t1)
    return (max(ends) - min(starts)) if starts and ends and max(ends) > min(starts) else 0.0


def _record_outcome_counts(records: list[dict[str, Any]]) -> tuple[int | None, int | None]:
    ok_s, err_s = words("ok success succeeded completed"), words("error failed errored failure")
    ok_c = err_c = seen = 0
    for r in records:
        if isinstance(r.get("is_error"), bool):
            seen, err_c, ok_c = seen + 1, err_c + int(r["is_error"]), ok_c + int(not r["is_error"])
        elif r.get("error") not in (None, "", False):
            seen, err_c = seen + 1, err_c + 1
        elif isinstance(st := r.get("status"), str) and (low := st.strip().lower()) in ok_s | err_s:
            seen, err_c, ok_c = seen + 1, err_c + int(low in err_s), ok_c + int(low in ok_s)
    if seen == len(records) > 0:
        return ok_c, err_c
    return (None, err_c) if err_c > 0 else (None, None)


def is_warmup_phase(phase: Any) -> bool:
    return isinstance(phase, dict) and (phase.get("kind") or phase.get("name")) == "warmup"


def _extract_target_duration_s(
    raw: dict[str, Any], dict_layers: tuple[dict[str, Any], ...]
) -> float | None:
    """Extract planned/configured profiling duration (used ONLY to validate `submission_valid`)."""
    ic = as_dict(raw.get("input_config"))
    cands: list[Any] = [
        p.get("duration")
        for p in (ic.get("phases") or ())
        if isinstance(p, dict)
        and not is_warmup_phase(p)
        and p.get("type") != "request_count"
        and not is_number(p.get("request_count"))
    ]
    for sec in (as_dict(ic.get("loadgen")), as_dict(ic.get("benchmark")), ic):
        cands.extend(sec.get(k) for k in ("benchmark_duration", "duration", *_TARGET_DUR))
    for src in (*dict_layers, as_dict(raw.get("metadata"))):
        cands.extend(src.get(k) for k in _TARGET_DUR)
    for val in cands:
        if is_number(val) and float(val) > 0.0:
            return float(val)
        if isinstance(val, dict) and (p := _pri(val)) is not None and p > 0.0:
            ru = val.get("unit")
            return _convert_unit("duration", p, ru) if isinstance(ru, str) and ru.strip() else p
    return None


def _extract_signals(
    flag_layers: tuple[dict[str, Any], ...],
    raw_records: list[dict[str, Any]],
    phases: list[dict[str, Any]],
    log: dict[str, Any],
) -> tuple[int, int, bool, int | None, int | None, int | None, bool, bool]:
    """Extract warmup, cancellation, phase-ordered in-flight, and completeness flags."""
    warm = canc = 0
    exit_if: int | None = None
    sum_if: int | None = None
    rec_if: int | None = None
    was_canc = bool(log.get("was_cancelled"))
    rec_inc = rec_inv = False

    def _max_k(d: dict[str, Any], keys: tuple[str, ...], cur: int | None) -> int | None:
        for k in keys:
            if (v := _as_int(d.get(k))) is not None and v >= 0:
                cur = _hi(cur, v)
        return cur

    def _scan(d: dict[str, Any], *, is_rec: bool = False) -> None:
        nonlocal warm, canc, exit_if, sum_if, rec_if, was_canc
        was_canc = was_canc or d.get("was_cancelled") is True
        warm = _max_k(d, ("warmup_request_count", "warmup_requests"), warm) or 0
        canc = _max_k(d, ("cancelled_request_count", "cancelled_requests"), canc) or 0
        exit_if = _max_k(d, ("in_flight_at_exit",), exit_if)
        if (v := _as_int(d.get("in_flight"))) is not None and v >= 0:
            if is_rec:
                rec_if = v
            else:
                sum_if = _hi(sum_if, v)

    for ly in flag_layers:
        _scan(ly)
        if wm := as_dict(ly.get("warmup_metrics")):
            c = _max_k(wm, ("completed_request_count", "request_count"), None)
            if c is None:
                c = next(
                    (
                        round(float(x["count"]))
                        for x in wm.values()
                        if isinstance(x, dict) and is_number(x.get("count"))
                    ),
                    None,
                )
            warm = _hi(warm, c) or 0
    for p in phases:
        if is_warmup_phase(p):
            warm = (
                _max_k(p, ("request_count", "warmup_request_count", "warmup_requests"), warm) or 0
            )
    warm = _max_k(log, ("warmup_completed",), warm) or 0
    canc = _max_k(log, ("profiling_cancelled",), canc) or 0

    w_rows = c_rows = 0
    for item in raw_records:
        if _is_descriptor_row(item):
            mn = str(item.get("metric") or item.get("name")).strip().lower()
            if mn == "was_cancelled" and (item.get("value") is True or (_pri(item) or 0.0) > 0.0):
                was_canc = True
            elif mn == "is_complete" and item.get("value") is False:
                rec_inc = True
            elif mn == "submission_valid" and item.get("value") is False:
                rec_inv = True
            else:
                _scan({mn: item})
            continue
        is_c = False
        for sub in _iter_dict_layers(item):
            rec_inc = rec_inc or sub.get("is_complete") is False
            rec_inv = rec_inv or sub.get("submission_valid") is False
            _scan(sub, is_rec=True)
            st = {str(sub.get(k, "")).strip().lower() for k in ("status", "finish_reason")}
            c_hit = sub.get("was_cancelled") is True or sub.get("cancelled") is True
            if c_hit or st & {"cancelled", "canceled"}:
                was_canc = is_c = True
        w_rows += int(_warmup_record(item))
        c_rows += int(is_c)

    warm, canc = max(warm, w_rows), max(canc, c_rows)
    return warm, canc, was_canc or canc > 0, exit_if, sum_if, rec_if, rec_inc, rec_inv


# ---------------------------------------------------------------------------
# Stage 2.0: Canonical workload evidence (structured input_config first, CLI cross-checked)
# ---------------------------------------------------------------------------
_PHASE_SKIP_KEYS = words(
    "concurrency url urls artifact_dir dir working_dir workdir host hostname benchmark_id"
)
_INF_WORDS = words("inf +inf infinity +infinity")
_RE_INT = re.compile(r"^[+-]?\d+$")


def _norm_public_dataset(name: str) -> str:
    return name.strip().lower().replace("-", "_")


def _as_exact_int(val: Any) -> int | None:
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    return int(val) if isinstance(val, float) and math.isfinite(val) and val.is_integer() else None


def _canon_num(val: float, path: str) -> int | float | str:
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    f = float(val)
    if math.isnan(f):
        raise C.AdapterSchemaError(SCHEMA_INVALID_WORKLOAD, f"Non-finite NaN in {path}")
    if math.isinf(f):
        return "inf" if f > 0 else "-inf"
    if f == 0.0:
        return 0
    return int(f) if f.is_integer() and abs(f) <= (1 << 53) else f


def _canon_val(val: Any, path: str, *, drop_none: bool) -> Any:
    if val is None or isinstance(val, (bool, str)):
        return val
    if isinstance(val, (int, float)):
        return _canon_num(val, path)
    if isinstance(val, list):
        return [_canon_val(x, f"{path}[{i}]", drop_none=drop_none) for i, x in enumerate(val)]
    if isinstance(val, dict):
        out: dict[str, Any] = {}
        for k in sorted(val, key=str):
            if not isinstance(k, str):
                raise C.AdapterSchemaError(
                    SCHEMA_INVALID_WORKLOAD, f"Non-string key in {path}: {k!r}"
                )
            if not (drop_none and val[k] is None):
                out[k] = _canon_val(val[k], f"{path}.{k}", drop_none=drop_none)
        return out
    raise C.AdapterSchemaError(
        SCHEMA_INVALID_WORKLOAD, f"Unserializable workload value in {path}: {type(val).__name__}"
    )


def _merge_val(key: str, sources: list[tuple[str, Any]]) -> Any | None:
    if not sources:
        return None
    s0, v0 = sources[0]
    for s, v in sources[1:]:
        if not C.json_equal(v0, v):
            raise C.AdapterSchemaError(
                SCHEMA_CONFLICTING_WORKLOAD,
                f"Conflicting workload {key!r}: {s0}={v0!r} vs {s}={v!r}",
            )
    return v0


def _parse_dur(
    val: Any,
    path: str,
    *,
    allow_inf: bool = False,
    allow_zero: bool = True,
    parse_str: bool = False,
) -> int | float | str | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, str):
        s = val.strip()
        if allow_inf and s.lower() in _INF_WORDS:
            return "inf"
        if not parse_str:
            return None
        try:
            val = float(s)
        except ValueError:
            return None
    elif isinstance(val, dict) and (p := _pri(val)) is not None:
        ru = val.get("unit")
        val = _convert_unit("duration", p, ru) if isinstance(ru, str) and ru.strip() else p
    if isinstance(val, (int, float)):
        c = _canon_num(val, path)
        if c == "inf":
            return "inf" if allow_inf else None
        if isinstance(c, (int, float)) and (c >= 0 if allow_zero else c > 0):
            return c
    return None


def _parse_cli_opt(flag: str, raw: str) -> Any:
    s = raw.strip()
    if flag in {"--scenario", "--endpoint-type", "--public-dataset"}:
        if not s:
            raise C.AdapterSchemaError(SCHEMA_INVALID_WORKLOAD, f"Empty value for {flag}")
        return _norm_public_dataset(s) if flag == "--public-dataset" else s
    if flag in {
        "--concurrency",
        "--random-seed",
        "--request-count",
        "--warmup-request-count",
        "--num-warmup-sessions",
    }:
        minimum = 1 if flag in {"--request-count", "--concurrency"} else 0
        if not _RE_INT.match(s) or (flag != "--random-seed" and int(s) < minimum):
            raise C.AdapterSchemaError(SCHEMA_INVALID_WORKLOAD, f"Invalid {flag}: {raw!r}")
        return int(s)
    is_gp = flag == "--benchmark-grace-period"
    val = _parse_dur(
        s, f"cli:{flag}", allow_inf=is_gp, allow_zero=flag != "--benchmark-duration", parse_str=True
    )
    if val is None:
        raise C.AdapterSchemaError(SCHEMA_INVALID_WORKLOAD, f"Invalid {flag}: {raw!r}")
    return val


_CLI_BOOL: dict[str, tuple[str, Any, Any]] = {
    "--streaming": ("streaming", True, False),
    "--use-server-token-count": ("token_count_source", "server", "client"),
    "--fixed-schedule": ("fixed_schedule", True, False),
    "--burst-phase-starts": ("burst_phase_starts", True, False),
}
WINDOW_FIELDS = ("duration", "request_count", "grace_period")
_WARMUP_LIMITS = {
    "warmup_duration": "duration",
    "warmup_request_count": "request_count",
    "num_warmup_sessions": "num_sessions",
}
_CLI_VAL_KEYS: dict[str, str] = {
    **{"--" + key.replace("_", "-"): key for key in _WARMUP_LIMITS},
    "--scenario": "scenario",
    "--endpoint-type": "endpoint_type",
    "--public-dataset": "public_dataset",
    "--concurrency": "concurrency",
    "--random-seed": "random_seed",
    "--request-count": "phase_request_count",
    "--benchmark-duration": "phase_duration",
    "--benchmark-grace-period": "phase_grace_period",
}


def _parse_cli_extra(token: str) -> dict[str, Any]:
    s = token.strip()
    if s.startswith("{") and s.endswith("}"):
        try:
            obj = json.loads(s)
        except json.JSONDecodeError as exc:
            raise C.AdapterSchemaError(
                SCHEMA_INVALID_WORKLOAD, f"Invalid JSON in --extra-inputs: {token!r}"
            ) from exc
        if not isinstance(obj, dict):
            raise C.AdapterSchemaError(
                SCHEMA_INVALID_WORKLOAD, f"Expected JSON object in --extra-inputs: {token!r}"
            )
        return _canon_val(obj, "cli:--extra-inputs", drop_none=False)
    if ":" in s:
        k, raw_v = s.split(":", 1)
        if not (k := k.strip()):
            raise C.AdapterSchemaError(
                SCHEMA_INVALID_WORKLOAD, f"Empty key in --extra-inputs: {token!r}"
            )
        try:
            pv = json.loads(raw_v.strip())
        except json.JSONDecodeError:
            pv = raw_v.strip()
        return {k: _canon_val(pv, f"cli:--extra-inputs.{k}", drop_none=False)}
    raise C.AdapterSchemaError(SCHEMA_INVALID_WORKLOAD, f"Invalid --extra-inputs value: {token!r}")


def _parse_cli_workload(cli_cmd: Any) -> tuple[dict[str, list[tuple[str, Any]]], dict[str, Any]]:
    if not isinstance(cli_cmd, str) or not cli_cmd.strip():
        return {}, {}
    try:
        tokens = shlex.split(cli_cmd)
    except ValueError as exc:
        raise C.AdapterSchemaError(
            SCHEMA_INVALID_WORKLOAD, f"Malformed cli_command: {exc}"
        ) from exc

    sources: dict[str, list[tuple[str, Any]]] = {}
    cli_extra: dict[str, Any] = {}
    i, n = 0, len(tokens)
    while i < n and (tok := tokens[i]) != "--":
        flag, eq, eq_val = tok.partition("=")
        if not eq and tok in _CLI_BOOL:
            k, tv, _ = _CLI_BOOL[tok]
            sources.setdefault(k, []).append((f"cli:{tok}", tv))
        elif not eq and tok.startswith("--no-") and (pos := f"--{tok[5:]}") in _CLI_BOOL:
            k, _, fv = _CLI_BOOL[pos]
            sources.setdefault(k, []).append((f"cli:{tok}", fv))
        elif eq and flag in _CLI_BOOL:
            if (low := eq_val.strip().lower()) not in {"true", "false"}:
                raise C.AdapterSchemaError(
                    SCHEMA_INVALID_WORKLOAD, f"Invalid boolean CLI option: {tok!r}"
                )
            k, tv, fv = _CLI_BOOL[flag]
            sources.setdefault(k, []).append((f"cli:{flag}", tv if low == "true" else fv))
        elif flag == "--extra-inputs" or flag in _CLI_VAL_KEYS:
            if eq:
                raw_v = eq_val
            else:
                if i + 1 >= n:
                    raise C.AdapterSchemaError(SCHEMA_INVALID_WORKLOAD, f"Missing value for {flag}")
                i += 1
                raw_v = tokens[i]
            if flag == "--extra-inputs":
                items = [raw_v]
                while (
                    not eq
                    and i + 1 < n
                    and not tokens[i + 1].startswith("-")
                    and (":" in tokens[i + 1] or tokens[i + 1].startswith("{"))
                ):
                    i += 1
                    items.append(tokens[i])
                for item in items:
                    for ek, ev in _parse_cli_extra(item).items():
                        if ek in cli_extra and not C.json_equal(cli_extra[ek], ev):
                            raise C.AdapterSchemaError(
                                SCHEMA_CONFLICTING_WORKLOAD,
                                f"Conflicting cli --extra-inputs {ek!r}: "
                                f"{cli_extra[ek]!r} vs {ev!r}",
                            )
                        cli_extra[ek] = ev
            else:
                sources.setdefault(_CLI_VAL_KEYS[flag], []).append(
                    (f"cli:{flag}", _parse_cli_opt(flag, raw_v))
                )
        i += 1
    return sources, cli_extra


def _normalize_phase(phase: dict[str, Any], idx: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k in sorted(phase, key=str):
        if not isinstance(k, str):
            raise C.AdapterSchemaError(
                SCHEMA_INVALID_WORKLOAD, f"Non-string key in input_config.phases[{idx}]: {k!r}"
            )
        if k in _PHASE_SKIP_KEYS or (v := phase[k]) is None:
            continue
        path = f"input_config.phases[{idx}].{k}"
        if k in {"duration", "grace_period"}:
            dv = _parse_dur(v, path, allow_inf=(k == "grace_period"))
            out[k] = dv if dv is not None else _canon_val(v, path, drop_none=True)
        else:
            out[k] = _canon_val(v, path, drop_none=True)
    return out


def _extract_phases(
    ic: dict[str, Any],
    lg: dict[str, Any],
    bm: dict[str, Any],
    cli_src: dict[str, list[tuple[str, Any]]],
) -> list[dict[str, Any]]:
    raw_phases = ic.get("phases")
    if raw_phases is not None and not isinstance(raw_phases, list):
        raise C.AdapterSchemaError(
            SCHEMA_INVALID_WORKLOAD,
            f"Invalid input_config.phases type: {type(raw_phases).__name__}",
        )
    phases = []
    for idx, item in enumerate(raw_phases or []):
        if not isinstance(item, dict):
            raise C.AdapterSchemaError(
                SCHEMA_INVALID_WORKLOAD,
                f"Invalid input_config.phases[{idx}] type: {type(item).__name__}",
            )
        phases.append(_normalize_phase(item, idx))

    # Structured phases and flat options describe the same two windows. Never mix their budgets.
    profile = {k: list(cli_src.get(f"phase_{k}", ())) for k in WINDOW_FIELDS}
    warm = {limit: list(cli_src.get(key, ())) for key, limit in _WARMUP_LIMITS.items()}
    scoring = [p for p in phases if not is_warmup_phase(p)]
    for lbl, sec in (
        ("input_config.loadgen", lg),
        ("input_config.benchmark", bm),
        ("input_config", ic),
    ):
        for key, limit in _WARMUP_LIMITS.items():
            if sec.get(key) is not None:
                warm[limit].append((f"{lbl}.{key}", sec[key]))
        if sec.get("warmup_requests") is not None:
            warm["request_count"].append((f"{lbl}.warmup_requests", sec["warmup_requests"]))
        if scoring:
            continue
        for dk in ("benchmark_duration", "duration", *_TARGET_DUR):
            if (dv := _parse_dur(sec.get(dk), f"{lbl}.{dk}", allow_zero=False)) is not None:
                profile["duration"].append((f"{lbl}.{dk}", dv))
        for gk in ("grace_period", "benchmark_grace_period"):
            if (gv := _parse_dur(sec.get(gk), f"{lbl}.{gk}", allow_inf=True)) is not None:
                profile["grace_period"].append((f"{lbl}.{gk}", gv))
        for ik in ("request_count", "num_sessions"):
            if (iv := _as_exact_int(sec.get(ik))) is not None and iv > 0:
                profile.setdefault(ik, []).append((f"{lbl}.{ik}", iv))
        for sk in ("timing_mode", "request_rate_mode", "arrival_pattern"):
            if isinstance(sv := sec.get(sk), str) and sv.strip():
                profile.setdefault(sk, []).append((f"{lbl}.{sk}", sv.strip()))
        if is_number(rr := sec.get("request_rate")) and float(rr) > 0:
            profile.setdefault("request_rate", []).append(
                (f"{lbl}.request_rate", _canon_num(rr, f"{lbl}.request_rate"))
            )
    if not scoring:
        phases.append({})
    for is_warm, fields in ((False, profile), (True, warm)):
        targets = [p for p in phases if is_warmup_phase(p) == is_warm]
        for key, sources in fields.items():
            value = _merge_val(f"phases.{key}", sources)
            if value is None or (is_warm and value == 0):
                continue
            if is_warm and not targets:
                targets.append({"kind": "warmup"})
                phases.insert(0, targets[0])
            if len(targets) == 1:
                existing = targets[0].setdefault(key, value)
                _merge_val(f"phases.{key}", [("phase", existing), ("options", value)])
    return [p for p in phases if p]


def _extract_workload(
    layers: tuple[dict[str, Any], ...], ic: dict[str, Any], log: dict[str, Any]
) -> tuple[dict[str, Any], int]:
    """Check each run's operating point separately from its cross-run workload."""
    raw = layers[0]
    meta = as_dict(raw.get("metadata"))
    run_info, ep = as_dict(raw.get("run_info")), as_dict(ic.get("endpoint"))
    lg, bm = as_dict(ic.get("loadgen")), as_dict(ic.get("benchmark"))
    cli_src, cli_extra = _parse_cli_workload(run_info.get("cli_command"))
    out: dict[str, Any] = {}

    def _put(key: str, *srcs: tuple[str, Any]) -> None:
        items = [(lbl, v) for lbl, v in srcs if v is not None]
        if (val := _merge_val(key, [*items, *cli_src.get(key, [])])) is not None:
            out[key] = val

    def _s(v: Any) -> str | None:
        return v.strip() if isinstance(v, str) and v.strip() else None

    def _b(v: Any) -> bool | None:
        return v if isinstance(v, bool) else None

    # 1. datasets (input_config.datasets verbatim; public dataset cross-checked canonically)
    cli_pub_ds = _merge_val("datasets", cli_src.get("public_dataset", []))
    raw_ds, canon_ds = ic.get("datasets"), None
    if raw_ds is not None:
        if not isinstance(raw_ds, (list, dict)):
            raise C.AdapterSchemaError(
                SCHEMA_INVALID_WORKLOAD,
                f"Invalid input_config.datasets type: {type(raw_ds).__name__}",
            )
        canon_ds = _canon_val(raw_ds, "input_config.datasets", drop_none=True)
    if canon_ds:
        if cli_pub_ds is not None:
            ds_items = canon_ds if isinstance(canon_ds, list) else [canon_ds]
            matched = any(
                isinstance(d, dict)
                and isinstance(d.get("dataset"), str)
                and _norm_public_dataset(d["dataset"]) == cli_pub_ds
                and d.get("type") in (None, "public")
                for d in ds_items
            )
            if not matched:
                raise C.AdapterSchemaError(
                    SCHEMA_CONFLICTING_WORKLOAD,
                    f"Conflicting workload 'datasets': input_config.datasets={canon_ds!r} "
                    f"vs cli:--public-dataset={cli_pub_ds!r}",
                )
        out["datasets"] = canon_ds
    elif cli_pub_ds is not None:
        out["datasets"] = [{"dataset": cli_pub_ds, "type": "public"}]

    # 2. Scalar fields (structured input_config primary; CLI cross-checked or fills missing)
    _put(
        "scenario",
        ("input_config.scenario", _s(ic.get("scenario"))),
        ("metadata.scenario", _s(meta.get("scenario"))),
    )
    _put("endpoint_type", ("input_config.endpoint.type", _s(ep.get("type"))))
    _put("streaming", ("input_config.endpoint.streaming", _b(ep.get("streaming"))))
    ustc = _b(ep.get("use_server_token_count"))
    _put(
        "token_count_source",
        (
            "input_config.endpoint.use_server_token_count",
            ("server" if ustc else "client") if ustc is not None else None,
        ),
    )
    phases = _extract_phases(ic, lg, bm, cli_src)
    scoring_sources = (
        ("input_config", ic),
        ("input_config.loadgen", lg),
        ("input_config.benchmark", bm),
        ("input_config.timing", as_dict(ic.get("timing"))),
        *(
            (f"input_config.phases[{i}]", p)
            for i, p in enumerate(ic.get("phases") or [])
            if not is_warmup_phase(p)
        ),
    )
    _put(
        "fixed_schedule",
        *((f"{lbl}.fixed_schedule", _b(d.get("fixed_schedule"))) for lbl, d in scoring_sources),
    )
    sources = (
        *scoring_sources,
        ("metadata", meta),
        ("run_info", run_info),
        *((f"export[{i}]", d) for i, d in enumerate(layers)),
    )
    targets = [(lbl, d["concurrency"]) for lbl, d in sources if d.get("concurrency") is not None]
    targets.extend(cli_src.get("concurrency", ()))
    targets.extend(log.get("concurrency", ()))
    target = _merge_val("concurrency", targets)
    concurrency = _as_exact_int(target)
    if target is not None and (concurrency is None or concurrency <= 0):
        raise C.AdapterSchemaError(SCHEMA_INVALID_WORKLOAD, f"Invalid concurrency: {target!r}")
    seed_srcs = (
        ("run_info", run_info),
        ("input_config", ic),
        ("input_config.loadgen", lg),
        ("input_config.benchmark", bm),
    )
    _put(
        "random_seed",
        *((f"{lbl}.random_seed", _as_exact_int(d.get("random_seed"))) for lbl, d in seed_srcs),
    )
    if "random_seed" not in out and isinstance(ds_list := out.get("datasets"), list) and ds_list:
        seeds = [
            s
            for d in ds_list
            if isinstance(d, dict) and (s := _as_exact_int(d.get("random_seed"))) is not None
        ]
        if len(seeds) == len(ds_list) and len(set(seeds)) == 1:
            out["random_seed"] = seeds[0]

    # 3. extra_inputs (endpoint.extra primary; CLI --extra-inputs verified or fills missing)
    raw_extra = ep.get("extra")
    if raw_extra is not None and not isinstance(raw_extra, dict):
        raise C.AdapterSchemaError(
            SCHEMA_INVALID_WORKLOAD,
            f"Invalid input_config.endpoint.extra type: {type(raw_extra).__name__}",
        )
    extra = _canon_val(raw_extra or {}, "input_config.endpoint.extra", drop_none=False)
    for key, value in cli_extra.items():
        _merge_val(
            f"extra_inputs[{key!r}]",
            [("input_config.endpoint.extra", extra.setdefault(key, value)), ("cli", value)],
        )
    if extra:
        out["extra_inputs"] = extra

    # 4. phases (declared duration/request_count/grace_period/etc., excluding concurrency & run info)
    if phases:
        out["phases"] = phases

    return {k: out[k] for k in sorted(out)}, concurrency or 0


def parse_aiperf_export(
    client_raw_dir: Path,
    *,
    physical_device_count: int,
    allowed_rel_files: Collection[str] | None = None,
) -> C.NormalizedBenchExport:
    """Parse an AIPerf export directory into a hardware-neutral `NormalizedBenchExport`."""
    pdc = physical_device_count
    if not isinstance(pdc, int) or isinstance(pdc, bool) or pdc <= 0:
        raise ValueError(f"physical_device_count must be positive int, got {pdc!r}")

    raw_dir = Path(client_raw_dir)
    allowed: frozenset[str] | None = None
    if allowed_rel_files is not None:
        clean = set()
        for it in allowed_rel_files:
            if isinstance(it, str) and (s := it.strip().replace("\\", "/")):
                rp = Path(s)
                if not rp.is_absolute() and ".." not in rp.parts and rp.as_posix() != ".":
                    clean.add(rp.as_posix())
        allowed = frozenset(clean)
    export_path = _resolve_export_path(raw_dir, allowed)
    raw_bytes = export_path.read_bytes()
    raw_sha = hashlib.sha256(raw_bytes).hexdigest()
    try:
        raw = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise C.AdapterSchemaError("SCHEMA_INVALID_JSON", f"Bad JSON {export_path}: {exc}") from exc

    # Stage 1: Envelope detection & single-leaf canonical normalization across all layers.
    tool_version, _ = detect_envelope_version(raw)
    norm_vals, unit_map = normalize_metrics_units(raw)
    log = _parse_aiperf_log(raw_dir, allowed)

    ic = as_dict(raw.get("input_config"))
    dict_layers = tuple(_iter_dict_layers(raw))
    workload, concurrency = _extract_workload(dict_layers, ic, log)
    aux_dicts: list[dict[str, Any]] = []
    raw_recs: list[dict[str, Any]] = []
    for ly in dict_layers:
        for k in ("status", "metadata", "phase_runner"):
            if isinstance(sub := ly.get(k), dict) and sub:
                aux_dicts.append(sub)
        if isinstance(rl := ly.get("records"), list):
            raw_recs.extend(it for it in rl if isinstance(it, dict))
    flag_layers = (*dict_layers, *aux_dicts)
    records = [it for it in raw_recs if not _is_descriptor_row(it) and not _warmup_record(it)]
    aux_layers = [
        _normalize_layer({k: v for k, v in s.items() if k.strip().lower() in _REQ_SET}, {})
        for s in aux_dicts
    ]
    merged_vals = _merge_layers((norm_vals, unit_map), *aux_layers)[0] if aux_layers else norm_vals
    canon = {_logical_metric_id(k): v for k, v in merged_vals.items()}

    # Stage 2.1: Eligibility flags, concurrency, and strictly measured duration_s.
    warmup, cancelled, was_canc, exit_if, sum_if, rec_if, rec_inc, rec_inv = _extract_signals(
        flag_layers, raw_recs, workload.get("phases", []), log
    )

    # Cross-check the phase log against the separately exported warmup summary.
    wm = as_dict(raw.get("warmup_metrics"))
    native_phase = None
    if (
        warmup > 0
        and warmup == log.get("warmup_completed")
        and warmup == log.get("warmup_target", warmup)
        and all(
            _pri(as_dict(wm.get(key))) == warmup
            for key in ("request_count", "completed_request_count")
        )
        and not any(is_warmup_phase(p) for p in workload.get("phases", ()))
    ):
        native_phase = log.get("warmup_phase")

    def _bflag(key: str, default: bool) -> bool:
        if any(s.get(key) is False for s in flag_layers):
            return False
        return True if any(s.get(key) is True for s in flag_layers) else default

    is_complete = False if rec_inc else _bflag("is_complete", bool(log.get("is_complete")))
    d_val = canon.get("duration_s", 0.0)
    duration_s = d_val if d_val > 0.0 else _measured_timestamp_span(dict_layers, records)

    # Stage 2.2: Request counts, terminal in-flight drain, and fail-closed error_rate.
    def _nn(k: str) -> int | None:
        return round(v) if (v := canon.get(k)) is not None and v >= 0.0 else None

    completed, sent = _nn("completed_requests"), _nn("sent_requests")
    exp_tot, req_field, errors = _nn("total_requests"), _nn("request_count"), _nn("error_requests")
    for ly in flag_layers:
        es = ly.get("error_summary")
        ec = (
            sum(_as_int(x.get("count")) or 1 if isinstance(x, dict) else 1 for x in es)
            if isinstance(es, list) and es
            else (sum(_as_int(v) or 1 for v in es.values()) if isinstance(es, dict) and es else 0)
        )
        if ec > 0:
            errors = _hi(errors, ec)
    if isinstance(le := log.get("profiling_errors"), int) and le >= 0:
        errors = _hi(errors, le)
    if completed is None and isinstance(lc := log.get("profiling_completed"), int) and lc >= 0:
        completed = lc
    if isinstance(ls := log.get("profiling_sent"), int) and ls >= 0:
        sent = _hi(sent, ls)
    if records:
        rec_ok, rec_err = _record_outcome_counts(records)
        if completed is None and rec_ok is not None:
            completed = rec_ok
        errors = _hi(errors, rec_err)

    if exit_if is not None:
        in_flight = exit_if
    elif sum_if is not None:
        in_flight = sum_if
    elif sent and completed is not None and completed + cancelled + (errors or 0) == sent:
        in_flight = 0
    elif isinstance(lif := log.get("profiling_in_flight"), int) and lif >= 0:
        in_flight = lif
    else:
        in_flight = rec_if or 0

    err_obs = max(0.0, d_err) if (d_err := canon.get("error_rate")) is not None else None
    if err_obs is None and errors is not None:
        if completed is not None:
            denom = completed + errors
        elif exp_tot is not None and exp_tot > 0:
            denom = exp_tot
        elif req_field is not None:
            denom = req_field + errors
        else:
            denom = 0
        err_obs = min(1.0, errors / denom) if denom > 0 else (1.0 if errors > 0 else 0.0)
    elif err_obs is None and completed is not None:
        tot = exp_tot if exp_tot is not None else req_field
        if tot and tot == completed:
            err_obs = 0.0
        elif tot and tot > completed:
            err_obs = max(0, tot - completed - cancelled) / tot

    req_cnt = next((c for c in (completed, req_field, exp_tot) if c is not None), None)
    if req_cnt is None:
        lks = toks("request_latency time_to_first_token inter_token_latency time_per_output_token")
        req_cnt = next(
            (
                v
                for ly in dict_layers
                for k in lks
                if (v := _as_int(as_dict(ly.get(k)).get("count"))) is not None and v >= 0
            ),
            None,
        )

    # Stage 2.3: Strict output throughput, client bottleneck check & submission validity.
    tot_tps = _first_val(canon, "output_tok_s", "effective_decode_throughput")
    if tot_tps is None:
        out_t = _first_val(
            canon, _CANON_OUT, "total_output_tokens", "total_usage_completion_tokens", *_PER_REQ_SUM
        )
        if out_t is None and not records:
            out_t = _first_val(canon, *_PER_REQ_TOK)
        tot_tps = out_t / duration_s if out_t is not None and out_t >= 0 and duration_s > 0 else 0.0
    tok_per_unit = tot_tps / pdc

    cb: bool | None = None
    for s in flag_layers:
        if isinstance(s.get("client_bottleneck_suspected"), bool):
            cb = s["client_bottleneck_suspected"]
            break
    if cb is None:
        cb = (
            canon.get("credit_to_start_latency", 0.0) > 500.0
            or canon.get("credit_to_start_latency_p99", 0.0) > 2000.0
        )
        for ly in dict_layers:
            for hk in ("client_health", "client_metrics"):
                h = as_dict(ly.get(hk))
                cpu = h.get("host_cpu_pct") or h.get("cpu_utilization_pct")
                lag, bq = h.get("event_loop_lag_ms"), h.get("send_queue_backlog")
                if (
                    h.get("client_bottleneck_suspected") is True
                    or (is_number(cpu) and float(cpu) >= 90.0)
                    or (is_number(lag) and float(lag) >= 100.0)
                    or (is_number(bq) and float(bq) > 0)
                ):
                    cb = True
    cli_cmd = as_dict(raw.get("run_info")).get("cli_command")
    sub_valid = (
        not rec_inv
        and ic.get("unsafe_override") is not True
        and not (isinstance(cli_cmd, str) and "--unsafe-override" in cli_cmd)
        and not any(s.get("submission_invalid_reasons") for s in flag_layers)
        and _bflag("submission_valid", native_phase is None)
    )
    tgt_s = _extract_target_duration_s(raw, dict_layers)
    if tgt_s is not None and duration_s < tgt_s * 0.95:
        sub_valid = False

    # Stage 2.4: Latency summaries & percentiles (fail-closed NaN when genuinely unobserved).
    ttft_obs = _first_val(canon, "ttft_ms", "time_to_first_output_token")
    itl_obs = canon.get("itl_ms")
    # AIPerf reports per-request time per output token as inter_token_latency.
    tpot_obs = _first_val(canon, "tpot_ms", "itl_ms")

    m_out = {k: float(v) for k, v in norm_vals.items() if is_number(v) and not k.startswith("_")}
    for fam, stems in (
        ("ttft", ("ttft_ms", "time_to_first_output_token")),
        ("itl", ("itl_ms",)),
        ("tpot", ("tpot_ms", "itl_ms")),
        ("request_latency", ("request_latency", "http_req_duration")),
    ):
        if fam == "request_latency" and (rl := _first_val(canon, *stems)) is not None:
            m_out["request_latency_ms"] = rl
        for pct in _PCTS:
            if (pv := _first_val(canon, *(f"{st}_{pct}" for st in stems))) is not None:
                m_out[f"{fam}_{pct}_ms"] = pv

    m_out.update(
        total_tok_s=tot_tps,
        tok_s_per_unit=tok_per_unit,
        duration_s=duration_s,
        concurrency=float(concurrency),
        warmup_request_count=float(warmup),
    )
    for mk, mv in (
        ("ttft_ms", ttft_obs),
        ("tpot_ms", tpot_obs),
        ("itl_ms", itl_obs),
        ("error_rate", err_obs),
    ):
        if mv is not None:
            m_out[mk] = mv
    if completed is not None:
        m_out["completed_requests"] = float(completed)
    if req_cnt is not None:
        m_out["request_count"] = float(req_cnt)

    return RichNormalizedBenchExport(
        tool_version=tool_version,
        raw_sha256=raw_sha,
        duration_s=duration_s,
        concurrency=concurrency,
        warmup_request_count=warmup,
        native_warmup_phase=native_phase,
        profiling_send_s=log.get("profiling_send_s"),
        submission_valid=sub_valid,
        is_complete=is_complete,
        was_cancelled=was_canc,
        cancelled_request_count=cancelled,
        in_flight_at_exit=in_flight,
        total_tok_s=tot_tps,
        tok_s_per_unit=tok_per_unit,
        ttft_ms=ttft_obs if ttft_obs is not None else math.nan,
        tpot_ms=tpot_obs if tpot_obs is not None else math.nan,
        itl_ms=itl_obs if itl_obs is not None else math.nan,
        error_rate=err_obs if err_obs is not None else math.nan,
        client_bottleneck_suspected=bool(cb),
        unit_map=unit_map,
        workload=workload,
        metrics=m_out,
        request_count=req_cnt,
        grace_period_timeout=bool(log.get("grace_period_timeout")),
    )
