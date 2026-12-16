"""AIPerf raw export adapter with two-stage unit normalization and four-way drain parsing."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from rsi import contracts as C

SCHEMA_UNKNOWN_UNIT = "SCHEMA_UNKNOWN_UNIT"
SCHEMA_CONFLICTING_METRICS = "SCHEMA_CONFLICTING_METRICS"


@dataclass(slots=True)
class RichNormalizedBenchExport(C.NormalizedBenchExport):
    """`NormalizedBenchExport` enriched with normalized percentile metrics & request count."""

    metrics: dict[str, float] = field(default_factory=dict)
    request_count: int | None = None


def toks(text: str) -> tuple[str, ...]:
    return tuple(text.split())


def words(text: str) -> frozenset[str]:
    return frozenset(text.split())


def as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _scale_map(spec: str) -> dict[str, float]:
    out: dict[str, float] = {}
    for clause in spec.split(";"):
        names, factor = clause.split("=")
        scale = float(factor)
        for token in names.split():
            out[token] = scale
    return out


_PERCENTILES = toks("p1 p5 p10 p25 p50 p75 p90 p95 p99 p999 min max")
_PRIMARY_KEYS = toks("avg value mean p50 median val")
_CONTAINER_KEYS = ("metrics", "summary", "records")
_RECORD_SKIP_KEYS = words(
    "request_id session_id id error error_message error_code status status_code http_status "
    "metric name unit finish_reason prompt response text model phase benchmark_phase is_error"
)
_NON_METRIC_KEYS = words(
    "schema_version aiperf_version tool_version version benchmark_id telemetry_data input_config "
    "run_info was_cancelled is_complete error_summary start_time end_time started_at ended_at "
    "completed_at created_at request_start_time request_end_time branch_stats warmup_metrics "
    "metadata units unit_map submission_valid submission_invalid_reasons cancelled_request_count "
    "in_flight in_flight_at_exit concurrency warmup_request_count physical_device_count "
    "device_count tok_s_per_unit client_bottleneck_suspected client_health client_metrics "
    "phase_runner status records metrics summary target_duration expected_duration "
    "planned_duration configured_duration target_duration_s expected_duration_s "
    "planned_duration_s configured_duration_s"
)

_MEASURED_DURATION_KEYS = toks(
    "benchmark_duration profiling_duration window_duration measured_duration "
    "actual_duration elapsed_duration duration duration_s elapsed elapsed_s"
)
_MEASURED_DURATION_SET = frozenset(_MEASURED_DURATION_KEYS)
_TARGET_DURATION_KEYS = toks(
    "target_duration expected_duration planned_duration configured_duration "
    "target_duration_s expected_duration_s planned_duration_s configured_duration_s"
)
_LATENCY_SET = words(
    "time_to_first_token ttft ttft_ms time_to_second_token time_to_first_output_token "
    "time_per_output_token tpot tpot_ms itl itl_ms decode_duration http_req_duration "
    "http_req_waiting http_req_sending http_req_receiving http_req_connecting http_req_total "
    "http_req_blocked http_req_dns_lookup http_req_connection_overhead"
)
_THROUGHPUT_SET = words("output_tok_s decode_tok_s generation_tok_s tok_s total_tok_s req_s qps")
_RATIO_SET = words(
    "error_rate request_error_rate http_req_connection_reused theoretical_prefix_cache_hit"
)

# Canonical single-source unit multipliers (TIME_TO_MS and RATIO_TO_FRAC are shared with verifier).
TIME_TO_MS: dict[str, float] = _scale_map(
    "ns nsec nanosecond nanoseconds=1e-6; us usec µs μs microsecond microseconds=1e-3;"
    " ms msec millisecond milliseconds=1; s sec secs second seconds=1000;"
    " min mins minute minutes=60000; h hr hrs hour hours=3600000"
)
_TIME_TO_S: dict[str, float] = {unit: factor / 1000.0 for unit, factor in TIME_TO_MS.items()}
_TOK_TPS_UNITS: dict[str, float] = _scale_map(
    "tok/s tok/sec token/s token/sec tokens/s tokens/sec tokens/second tokens_per_second"
    " tok/s/user tok/sec/user token/s/user token/sec/user tokens/s/user tokens/sec/user"
    " tokens/second/user=1;"
    " tok/ms token/ms tokens/ms ktok/s ktok/sec ktoken/s ktoken/sec ktokens/s ktokens/sec=1000;"
    " mtok/s mtok/sec mtokens/s mtokens/sec=1e6;"
    " tok/min token/min tokens/min tok/minute tokens/minute=0.016666666666666666"
)
_REQ_TPS_UNITS: dict[str, float] = _scale_map(
    "req/s req/sec request/s request/sec requests/s requests/sec requests/second"
    " requests_per_second qps=1;"
    " req/ms request/ms requests/ms kreq/s kreq/sec krequests/s krequests/sec=1000;"
    " req/min request/min requests/min req/minute requests/minute rpm=0.016666666666666666"
)
RATIO_TO_FRAC: dict[str, float] = _scale_map("% pct percent percentage=0.01; ratio fraction=1")
_TOKEN_COUNT_UNITS: dict[str, float] = _scale_map(
    "tok token tokens count=1; ktok ktoken ktokens=1000; mtok mtoken mtokens=1e6"
)
_REQ_COUNT_UNITS: dict[str, float] = _scale_map("req reqs request requests count 1 unitless=1")
_UNIT_TABLES: dict[str, tuple[dict[str, float], ...]] = {
    "duration": (_TIME_TO_S,),
    "latency": (TIME_TO_MS,),
    "ratio": (RATIO_TO_FRAC,),
    "req_throughput": (_REQ_TPS_UNITS,),
    "token_count": (_TOKEN_COUNT_UNITS,),
    "req_count": (_REQ_COUNT_UNITS,),
}

# Strict output/decode throughput keys only (combined total_token_throughput / token_throughput excluded).
_STRICT_OUTPUT_TPS_KEYS = toks(
    "output_token_throughput decode_token_throughput generation_token_throughput output_tok_s"
)
_OUTPUT_TPS_KEYS = (*_STRICT_OUTPUT_TPS_KEYS, "effective_decode_throughput")
_TOTAL_OUT_TOK_KEYS = toks(
    "total_output_tokens total_usage_completion_tokens total_completion_tokens"
)
_PER_REQ_OUT_TOK_KEYS = toks("output_token_count usage_completion_tokens completion_tokens")
_PER_REQ_OUT_SUM_KEYS = tuple(f"{k}_sum" for k in _PER_REQ_OUT_TOK_KEYS)
_TOKEN_COUNT_SET = frozenset(_TOTAL_OUT_TOK_KEYS) | frozenset(_PER_REQ_OUT_TOK_KEYS)
_COMPLETED_KEYS = toks(
    "completed_request_count completed_requests successful_requests "
    "success_requests succeeded_requests completed_count"
)
_EXPLICIT_TOTAL_KEYS = toks("total_request_count total_requests")
_REQUEST_COUNT_KEYS = ("request_count",)
_ERROR_COUNT_KEYS = toks(
    "error_request_count failed_requests failed_request_count "
    "errored_requests errored_request_count error_count num_errors"
)
_REQ_COUNT_SET = (
    frozenset(_COMPLETED_KEYS)
    | frozenset(_EXPLICIT_TOTAL_KEYS)
    | frozenset(_REQUEST_COUNT_KEYS)
    | frozenset(_ERROR_COUNT_KEYS)
)
_ADDITIVE_RECORD_KEYS = (
    _REQ_COUNT_SET | frozenset(_TOTAL_OUT_TOK_KEYS) | frozenset(_PER_REQ_OUT_SUM_KEYS)
)
_FLAT_INDICATOR_SET = _REQ_COUNT_SET | _TOKEN_COUNT_SET | frozenset(_OUTPUT_TPS_KEYS)
_REQUIRED_UNIT_KINDS = words("duration latency ratio tok_throughput req_throughput")

_LATENCY_FAMILIES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("ttft", toks("time_to_first_token ttft ttft_ms time_to_first_output_token")),
    ("itl", toks("inter_token_latency itl itl_ms inter_chunk_latency")),
    ("tpot", toks("time_per_output_token tpot tpot_ms")),
    ("request_latency", toks("request_latency http_req_duration")),
)
_LOGICAL_GROUPS: dict[str, str] = {
    **dict.fromkeys(_MEASURED_DURATION_KEYS, "duration_s"),
    **dict.fromkeys(_STRICT_OUTPUT_TPS_KEYS, "output_tok_s"),
    **dict.fromkeys(toks("time_to_first_token ttft ttft_ms"), "ttft_ms"),
    **dict.fromkeys(toks("time_per_output_token tpot tpot_ms"), "tpot_ms"),
    **dict.fromkeys(toks("inter_token_latency itl itl_ms"), "itl_ms"),
    **dict.fromkeys(("request_error_rate", "error_rate"), "error_rate"),
    **dict.fromkeys(_COMPLETED_KEYS, "completed_requests"),
    **dict.fromkeys(_ERROR_COUNT_KEYS, "error_requests"),
    **dict.fromkeys(_EXPLICIT_TOTAL_KEYS, "total_requests"),
    **dict.fromkeys(_TOTAL_OUT_TOK_KEYS, "total_output_tokens"),
}

_ISO_TS_PAIRS = (
    ("start_time", "end_time"),
    ("started_at", "ended_at"),
    ("started_at", "completed_at"),
    ("created_at", "completed_at"),
    ("request_start_time", "request_end_time"),
)
_TS_SCALES = (("ns", 1e-9), ("us", 1e-6), ("ms", 1e-3), ("s", 1.0), ("sec", 1.0))
_TS_PAIR_SPECS: tuple[tuple[str, str, float | None], ...] = (
    *((s_k, e_k, None) for s_k, e_k in _ISO_TS_PAIRS),
    *(
        (f"{p0}{sfx}", f"{p1}{sfx}", sc)
        for sfx, sc in _TS_SCALES
        for p0, p1 in (("start_time_", "end_time_"), ("start_", "end_"))
    ),
)

_IC = re.IGNORECASE
_RE_WARMUP_DONE = re.compile(r"Phase\s+\S+\s+\(warmup\)\s+complete\s*\|\s*completed=(\d+)", _IC)
_RE_PROF_START = re.compile(r"Phase\s+\S+\s+\(profiling\)\s+started", _IC)
_RE_PROF_DONE = re.compile(
    r"Phase\s+\S+\s+\(profiling\)\s+complete\s*\|\s*completed=(\d+),\s*cancelled=(\d+),\s*errors=(\d+)",
    _IC,
)
_RE_PROF_INTS = tuple(
    (re.compile(rf"\b{field_name}=(\d+)\b"), log_key, take_max)
    for field_name, log_key, take_max in (
        ("in_flight", "profiling_in_flight", False),
        ("final_requests_cancelled", "profiling_cancelled", True),
        ("final_request_errors", "profiling_errors", False),
        ("final_requests_completed", "profiling_completed", False),
    )
)
_RE_CANCELLED = re.compile(r"\bcancelled=(\d+)\b")
_RE_WAS_CANCELLED = re.compile(r"\bwas_cancelled=(True|False)\b")
_RE_TARGET_CONC = re.compile(r"phase\s+profiling.*target\s+concurrency\s+(\d+)", _IC)
_RE_CLI_CONC = re.compile(r"--concurrency(?:\s+|=)(\d+)")


def _primary_value(entry: dict[str, Any]) -> float | None:
    return next((float(entry[k]) for k in _PRIMARY_KEYS if is_number(entry.get(k))), None)


def _as_int(obj: Any) -> int | None:
    if is_number(obj):
        return round(float(obj))
    if isinstance(obj, dict):
        primary = _primary_value(obj)
        if primary is not None:
            return round(primary)
        if is_number(obj.get("count")):
            return round(float(obj["count"]))
    return None


def _first_int(
    sources: tuple[dict[str, Any], ...], keys: tuple[str, ...], minimum: int = 0
) -> int | None:
    for src in sources:
        for key in keys:
            val = _as_int(src.get(key))
            if val is not None and val >= minimum:
                return val
    return None


def _pick_metric(norm_lower: dict[str, float], keys: tuple[str, ...]) -> float | None:
    return next((float(norm_lower[k]) for k in keys if k in norm_lower), None)


def _pick_nonneg_int(norm_lower: dict[str, float], keys: tuple[str, ...]) -> int | None:
    val = _pick_metric(norm_lower, keys)
    return round(val) if val is not None and is_number(val) and val >= 0.0 else None


def _resolve_bool_flag(layers: tuple[dict[str, Any], ...], key: str, default: bool) -> bool:
    flags = [src[key] for src in layers if isinstance(src.get(key), bool)]
    return False if any(f is False for f in flags) else (True if flags else default)


def _extract_unit_map(mapping: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for map_key in ("units", "unit_map"):
        for name, unit in as_dict(mapping.get(map_key)).items():
            if isinstance(unit, str) and unit.strip():
                out[str(name)] = unit.strip()
    return out


def _metric_kind(name: str) -> str:
    low = name.strip().lower()
    planned_pfx = ("target_", "expected_", "planned_", "configured_")
    if low in _MEASURED_DURATION_SET or (
        low.endswith("_duration_s") and not low.startswith(planned_pfx)
    ):
        return "duration"
    if low in _LATENCY_SET or "latency" in low:
        return "latency"
    if low in _THROUGHPUT_SET or "throughput" in low or low.endswith("_tok_s"):
        return (
            "req_throughput" if ("request" in low or low in {"req_s", "qps"}) else "tok_throughput"
        )
    if low in _RATIO_SET or low.endswith(("_error_rate", "_error_ratio", "_pct")):
        return "ratio"
    if low in _TOKEN_COUNT_SET:
        return "token_count"
    return "req_count" if low in _REQ_COUNT_SET else "other"


def _convert_unit(name: str, value: float, unit: str) -> float:
    low, unit_key = name.strip().lower(), unit.strip().lower()
    kind = _metric_kind(low)
    if kind == "tok_throughput":
        has_tok = "token" in low or "tok" in low
        tables: tuple[dict[str, float], ...] | None = (
            (_TOK_TPS_UNITS,) if has_tok else (_TOK_TPS_UNITS, _REQ_TPS_UNITS)
        )
    else:
        tables = _UNIT_TABLES.get(kind)
    if tables is not None:
        for table in tables:
            if unit_key in table:
                return value * table[unit_key]
        raise C.AdapterSchemaError(
            SCHEMA_UNKNOWN_UNIT, f"Unknown {kind} unit {unit!r} for {name!r}"
        )
    if unit_key in TIME_TO_MS and low.endswith("_time"):
        return value * TIME_TO_MS[unit_key]
    return value * RATIO_TO_FRAC[unit_key] if unit_key in RATIO_TO_FRAC else value


def _logical_metric_id(metric_key: str) -> str:
    low = metric_key.strip().lower()
    if low in _LOGICAL_GROUPS:
        return _LOGICAL_GROUPS[low]
    for pct in _PERCENTILES:
        suffix = f"_{pct}"
        if low.endswith(suffix) and (stem := low[: -len(suffix)]) in _LOGICAL_GROUPS:
            return f"{_LOGICAL_GROUPS[stem]}{suffix}"
    return low


def _is_descriptor_row(item: dict[str, Any]) -> bool:
    raw_name = item.get("metric") if isinstance(item.get("metric"), str) else item.get("name")
    if not isinstance(raw_name, str) or not raw_name.strip():
        return False
    has_pct = any(is_number(item.get(pct)) for pct in _PERCENTILES)
    return _primary_value(item) is not None or "unit" in item or has_pct


def _iter_dict_layers(mapping: dict[str, Any]) -> list[dict[str, Any]]:
    layers = [mapping]
    for container_key in ("metrics", "summary"):
        sub = mapping.get(container_key)
        if isinstance(sub, dict) and sub:
            layers.extend(_iter_dict_layers(sub))
    return layers


# ---------------------------------------------------------------------------
# Stage 1: Single-layer leaf immediate normalization & unified layer merging
# ---------------------------------------------------------------------------
def _merge_layers(
    *layers: tuple[dict[str, float], dict[str, str]],
) -> tuple[dict[str, float], dict[str, str]]:
    """Merge normalized layers field-by-field; raise on cross-layer logical contradictions."""
    merged_vals: dict[str, float] = {}
    merged_units: dict[str, str] = {}
    logical_seen: dict[str, tuple[str, float]] = {}

    for layer_vals, layer_units in layers:
        for key, val in layer_vals.items():
            logical_id = _logical_metric_id(key)
            if logical_id in logical_seen:
                prev_key, prev_val = logical_seen[logical_id]
                if not math.isclose(prev_val, val, rel_tol=1e-6, abs_tol=1e-9):
                    msg = f"Conflicting values for {logical_id!r}: {prev_key}={prev_val} vs {key}={val}"
                    raise C.AdapterSchemaError(SCHEMA_CONFLICTING_METRICS, msg)
            else:
                logical_seen[logical_id] = (key, val)
            merged_vals.setdefault(key, val)
        for key, unit_str in layer_units.items():
            if key not in merged_units:
                merged_units[key] = unit_str
            elif merged_units[key] != unit_str:
                parts = {p for p in f"{merged_units[key]},{unit_str}".split(",") if p}
                merged_units[key] = ",".join(sorted(parts))
    return merged_vals, merged_units


def _normalize_layer(
    mapping: dict[str, Any], inherited_units: dict[str, str], *, is_record: bool = False
) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize direct metric leaves of one mapping immediately into canonical units."""
    local_units = {**inherited_units, **_extract_unit_map(mapping)}
    skip_keys = _NON_METRIC_KEYS | (_RECORD_SKIP_KEYS if is_record else frozenset())
    entries = [(k, v) for k, v in mapping.items() if k not in skip_keys]
    if is_record and "completion_tokens" not in mapping:
        usage_tok = as_dict(mapping.get("usage")).get("completion_tokens")
        if usage_tok is not None:
            entries.append(("completion_tokens", usage_tok))

    leaf_layers: list[tuple[dict[str, float], dict[str, str]]] = []
    for key, entry in entries:
        low = key.strip().lower()
        kind = _metric_kind(low)
        fallback_unit = local_units.get(key) or local_units.get(low, "")
        vals: dict[str, float] = {}
        unit_str = ""

        if isinstance(entry, dict):
            primary = _primary_value(entry)
            pcts = [(pct, float(entry[pct])) for pct in _PERCENTILES if is_number(entry.get(pct))]
            raw_sum = float(entry["sum"]) if is_number(entry.get("sum")) else None
            raw_cnt = float(entry["count"]) if is_number(entry.get("count")) else None
            if primary is None and kind == "req_count" and raw_cnt is not None:
                primary = raw_cnt
            if primary is None and kind == "token_count" and raw_sum is not None:
                primary = raw_sum
            if primary is None and not pcts:
                continue
            raw_u = entry.get("unit")
            unit_str = raw_u.strip() if isinstance(raw_u, str) and raw_u.strip() else fallback_unit
            if not unit_str and kind not in {"token_count", "req_count"}:
                raise C.AdapterSchemaError(C.SCHEMA_UNIT_MISSING, f"Metric {key!r} missing 'unit'")
            conv = (lambda v, k=key, u=unit_str: _convert_unit(k, v, u)) if unit_str else float
            if primary is not None:
                vals[key] = conv(primary)
            for pct, pct_val in pcts:
                vals[f"{key}_{pct}"] = conv(pct_val)
            if low in _PER_REQ_OUT_TOK_KEYS:
                if raw_sum is not None:
                    vals[f"{key}_sum"] = conv(raw_sum)
                elif primary is not None and raw_cnt is not None and raw_cnt > 0.0:
                    vals[f"{key}_sum"] = conv(primary) * raw_cnt
                elif is_record and primary is not None:
                    vals[f"{key}_sum"] = conv(primary)
        elif is_number(entry):
            unit_str = fallback_unit
            if kind in _REQUIRED_UNIT_KINDS and not unit_str:
                raise C.AdapterSchemaError(C.SCHEMA_UNIT_MISSING, f"Metric {key!r} missing 'unit'")
            if unit_str:
                vals[key] = _convert_unit(key, float(entry), unit_str)
            elif kind in {"token_count", "req_count"}:
                vals[key] = float(entry)
            if is_record and low in _PER_REQ_OUT_TOK_KEYS and key in vals:
                vals[f"{key}_sum"] = vals[key]

        if vals:
            leaf_layers.append((vals, {key: unit_str} if unit_str else {}))
    return _merge_layers(*leaf_layers) if leaf_layers else ({}, {})


def _normalize_records(
    items: list[Any], inherited_units: dict[str, str]
) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize each record immediately; merge descriptors and aggregate request rows order-independently."""
    desc_layers: list[tuple[dict[str, float], dict[str, str]]] = []
    samples: dict[str, list[float]] = {}
    units_by_key: dict[str, set[str]] = {}

    for item in items:
        if not isinstance(item, dict):
            continue
        if _is_descriptor_row(item):
            metric_name = str(item.get("metric") or item.get("name")).strip()
            row_units = {**inherited_units, **_extract_unit_map(item)}
            desc_layers.append(_normalize_layer({metric_name: item}, row_units))
            continue
        rec_vals, rec_units = _collect_layers(item, inherited_units, is_record=True)
        for key, val in rec_vals.items():
            samples.setdefault(key, []).append(val)
        for key, unit_str in rec_units.items():
            units_by_key.setdefault(key, set()).update(p for p in unit_str.split(",") if p)

    layers = list(desc_layers)
    if samples:
        agg_vals: dict[str, float] = {}
        for key, vals in samples.items():
            total = math.fsum(sorted(vals))
            agg_vals[key] = (
                total if key.strip().lower() in _ADDITIVE_RECORD_KEYS else total / len(vals)
            )
        agg_units = {k: ",".join(sorted(u)) for k, u in units_by_key.items() if u}
        layers.append((agg_vals, agg_units))
    return _merge_layers(*layers) if layers else ({}, {})


def _collect_layers(
    mapping: dict[str, Any], inherited_units: dict[str, str], *, is_record: bool = False
) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize direct leaves and merge nested `metrics`, `summary`, and `records` layers."""
    local_units = {**inherited_units, **_extract_unit_map(mapping)}
    layers = [_normalize_layer(mapping, local_units, is_record=is_record)]
    for container_key in _CONTAINER_KEYS:
        container = mapping.get(container_key)
        if isinstance(container, dict) and container:
            layers.append(_collect_layers(container, local_units, is_record=is_record))
        elif isinstance(container, list) and container:
            layers.append(_normalize_records(container, local_units))
    return _merge_layers(*layers)


def detect_envelope_version(
    raw_payload: dict[str, Any],
) -> tuple[str, Literal["flat_summary", "nested_metrics"]]:
    """Detect benchmark tool version and envelope layout (`flat_summary` or `nested_metrics`)."""
    if not isinstance(raw_payload, dict) or not raw_payload:
        raise C.AdapterSchemaError("SCHEMA_INVALID_PAYLOAD", "Payload must be non-empty JSON")
    tool_ver = raw_payload.get("aiperf_version") or raw_payload.get("tool_version")
    schema_ver = raw_payload.get("schema_version")
    if isinstance(tool_ver, str) and tool_ver.strip():
        has_schema = isinstance(schema_ver, str) and schema_ver.strip() and schema_ver != tool_ver
        version = (
            f"{tool_ver.strip()}+schema{schema_ver.strip()}" if has_schema else tool_ver.strip()
        )
    else:
        raw_vs = (schema_ver, raw_payload.get("version"))
        version = next(
            (str(v).strip() for v in raw_vs if isinstance(v, (str, int, float)) and str(v).strip()),
            "unknown",
        )

    for key, val in raw_payload.items():
        if key in _NON_METRIC_KEYS:
            continue
        low = key.strip().lower()
        if low not in _FLAT_INDICATOR_SET and _metric_kind(low) == "other":
            continue
        is_metric_dict = isinstance(val, dict) and (
            "unit" in val or _primary_value(val) is not None
        )
        if is_number(val) or is_metric_dict:
            return version, "flat_summary"

    for key in _CONTAINER_KEYS:
        box = raw_payload.get(key)
        is_rec_list = isinstance(box, list) and bool(box) and all(isinstance(x, dict) for x in box)
        if (isinstance(box, dict) and box) or is_rec_list:
            return version, "nested_metrics"
    raise C.AdapterSchemaError("SCHEMA_UNSUPPORTED_ENVELOPE", f"Bad envelope (ver={version!r})")


def normalize_metrics_units(metrics_raw: dict[str, Any]) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize raw benchmark metrics to canonical units strictly using explicit `unit` metadata."""
    if not isinstance(metrics_raw, dict):
        raise C.AdapterSchemaError("SCHEMA_INVALID_METRICS", "metrics_raw must be a dict")
    return _collect_layers(metrics_raw, {})


# ---------------------------------------------------------------------------
# Stage 2: Support helpers & single-pass core quantity extraction
# ---------------------------------------------------------------------------
def _normalize_allowed_rel_files(
    allowed_rel_files: Collection[str] | None,
) -> frozenset[str] | None:
    if allowed_rel_files is None:
        return None
    out: set[str] = set()
    for item in allowed_rel_files:
        if not isinstance(item, str) or not (s := item.strip().replace("\\", "/")):
            continue
        rel_p = Path(s)
        if rel_p.is_absolute() or ".." in rel_p.parts:
            continue
        norm = rel_p.as_posix()
        if norm and norm != ".":
            out.add(norm)
    return frozenset(out)


def _resolve_export_path(raw_dir: Path, allowed_set: frozenset[str] | None = None) -> Path:
    if raw_dir.is_file():
        if allowed_set is not None and raw_dir.name not in allowed_set:
            raise C.AdapterSchemaError(
                "SCHEMA_EXPORT_NOT_FOUND", f"Export {raw_dir.name!r} not in allowed audited files"
            )
        return raw_dir
    if not raw_dir.is_dir():
        raise C.AdapterSchemaError("SCHEMA_EXPORT_NOT_FOUND", f"Missing dir: {raw_dir}")
    preferred = toks("profile_export_aiperf profile_export aiperf_export summary formal_summary")
    hit = next(
        (
            p
            for n in preferred
            if (allowed_set is None or f"{n}.json" in allowed_set)
            and (p := raw_dir / f"{n}.json").is_file()
        ),
        None,
    )
    if hit is not None:
        return hit
    skip = ("server_metrics", "telemetry")
    candidates = [
        p
        for p in sorted(raw_dir.glob("*.json"))
        if not p.name.startswith(skip)
        and (allowed_set is None or p.relative_to(raw_dir).as_posix() in allowed_set)
    ]
    if not candidates and allowed_set is not None:
        raw_root = raw_dir.resolve()
        for rel in sorted(allowed_set):
            if not rel.lower().endswith(".json"):
                continue
            cand = raw_dir / rel
            if cand.name.startswith(skip) or not cand.is_file() or cand.is_symlink():
                continue
            try:
                cand.resolve(strict=False).relative_to(raw_root)
            except ValueError:
                continue
            candidates.append(cand)
    if not candidates:
        raise C.AdapterSchemaError("SCHEMA_EXPORT_NOT_FOUND", f"No JSON in {raw_dir}")
    matches = [p for p in candidates if "export" in p.name.lower() or "profile" in p.name.lower()]
    return matches[0] if matches else candidates[0]


def _parse_aiperf_log(raw_dir: Path, allowed_set: frozenset[str] | None = None) -> dict[str, Any]:
    log: dict[str, Any] = {}
    base = raw_dir.parent if raw_dir.is_file() else raw_dir

    def _ok(p: Path) -> bool:
        if not p.is_file():
            return False
        return allowed_set is None or p.relative_to(base).as_posix() in allowed_set

    log_path = next((p for p in (base / "logs/aiperf.log", base / "aiperf.log") if _ok(p)), None)
    if log_path is None and (logs_dir := base / "logs").is_dir():
        log_path = next((p for p in sorted(logs_dir.glob("*.log")) if _ok(p)), None)
    if log_path is None:
        return log

    in_profiling = False
    for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if match := _RE_WARMUP_DONE.search(line):
            log["warmup_completed"] = int(match.group(1))
        in_profiling = in_profiling or bool(_RE_PROF_START.search(line))
        if match := _RE_TARGET_CONC.search(line):
            log["concurrency"] = int(match.group(1))
        low = line.lower()
        if in_profiling or "profiling" in low:
            prev_canc = log.get("profiling_cancelled", 0)
            if match := _RE_PROF_DONE.search(line):
                log["profiling_completed"] = int(match.group(1))
                log["profiling_errors"] = int(match.group(3))
                log["profiling_cancelled"] = max(prev_canc, int(match.group(2)))
            elif "timed out" in low and "stats:" in low and (match := _RE_CANCELLED.search(line)):
                log["profiling_cancelled"] = max(prev_canc, int(match.group(1)))
            for pattern, key, take_max in _RE_PROF_INTS:
                if match := pattern.search(line):
                    val = int(match.group(1))
                    log[key] = max(log.get(key, 0), val) if take_max else val
            if match := _RE_WAS_CANCELLED.search(line):
                log["was_cancelled"] = match.group(1) == "True"
        if "_finalize_and_process_results completed" in line or "All credits completed" in line:
            log["is_complete"] = True
    return log


def _parse_ts_seconds(value: Any, scale: float | None) -> float | None:
    if scale is not None:
        return float(value) * scale if is_number(value) else None
    if isinstance(value, str) and (text := value.strip()):
        try:
            iso = f"{text[:-1]}+00:00" if text.endswith("Z") else text
            return datetime.fromisoformat(iso).timestamp()
        except ValueError:
            return None
    if isinstance(value, dict) and (primary := _primary_value(value)) is not None:
        raw_unit = value.get("unit")
        if isinstance(raw_unit, str) and (uk := raw_unit.strip().lower()) in _TIME_TO_S:
            return primary * _TIME_TO_S[uk]
    return None


def _measured_timestamp_span(
    dict_layers: tuple[dict[str, Any], ...], records: list[dict[str, Any]]
) -> float:
    for start_key, end_key, scale in _TS_PAIR_SPECS:
        for layer in dict_layers:
            t0 = _parse_ts_seconds(layer.get(start_key), scale)
            t1 = _parse_ts_seconds(layer.get(end_key), scale)
            if t0 is not None and t1 is not None and t1 > t0:
                return t1 - t0
    for start_key, end_key, scale in _TS_PAIR_SPECS:
        starts, ends = [], []
        for rec in records:
            srcs = (rec, as_dict(rec.get("metrics")), as_dict(rec.get("timing")))
            t0 = next(
                (v for s in srcs if (v := _parse_ts_seconds(s.get(start_key), scale)) is not None),
                None,
            )
            t1 = next(
                (v for s in srcs if (v := _parse_ts_seconds(s.get(end_key), scale)) is not None),
                None,
            )
            if t0 is not None:
                starts.append(t0)
            if t1 is not None:
                ends.append(t1)
        if starts and ends and max(ends) > min(starts):
            return max(ends) - min(starts)
    return 0.0


def _extract_target_duration_s(
    raw: dict[str, Any], dict_layers: tuple[dict[str, Any], ...]
) -> float | None:
    """Extract planned/configured profiling duration (used ONLY to validate `submission_valid`)."""
    input_cfg = as_dict(raw.get("input_config"))
    candidates: list[Any] = [
        phase.get("duration")
        for phase in (input_cfg.get("phases") or [])
        if isinstance(phase, dict)
        and "warmup" not in (phase.get("kind"), phase.get("name"))
        and phase.get("type") != "request_count"
        and not is_number(phase.get("request_count"))
    ]
    cfg_sections = (
        as_dict(input_cfg.get("loadgen")),
        as_dict(input_cfg.get("benchmark")),
        input_cfg,
    )
    for section in cfg_sections:
        candidates.extend(
            section.get(k) for k in ("benchmark_duration", "duration", *_TARGET_DURATION_KEYS)
        )
    for src in (*dict_layers, as_dict(raw.get("metadata"))):
        candidates.extend(src.get(k) for k in _TARGET_DURATION_KEYS)

    for value in candidates:
        if is_number(value) and float(value) > 0.0:
            return float(value)
        if isinstance(value, dict):
            primary = _primary_value(value)
            if primary is not None and primary > 0.0:
                raw_unit = value.get("unit")
                has_unit = isinstance(raw_unit, str) and raw_unit.strip()
                return _convert_unit("duration", primary, raw_unit) if has_unit else primary
    return None


def _record_outcome_counts(records: list[dict[str, Any]]) -> tuple[int | None, int | None]:
    ok_set, err_set = words("ok success succeeded completed"), words("error failed errored failure")
    ok_count = err_count = classified = 0
    for rec in records:
        if isinstance(rec.get("is_error"), bool):
            classified += 1
            err_count += int(rec["is_error"])
            ok_count += int(not rec["is_error"])
        elif rec.get("error") not in (None, "", False):
            classified += 1
            err_count += 1
        elif isinstance(st := rec.get("status"), str) and (low := st.strip().lower()) in (
            ok_set | err_set
        ):
            classified += 1
            err_count += int(low in err_set)
            ok_count += int(low in ok_set)
    if classified == len(records) > 0:
        return ok_count, err_count
    return (None, err_count) if err_count > 0 else (None, None)


def _extract_error_summary_count(layers: tuple[dict[str, Any], ...]) -> int | None:
    best: int | None = None
    for layer in layers:
        summary = layer.get("error_summary")
        if isinstance(summary, list) and summary:
            count = sum(_as_int(x.get("count")) or 1 if isinstance(x, dict) else 1 for x in summary)
        elif isinstance(summary, dict) and summary:
            count = sum(_as_int(v) or 1 for v in summary.values())
        else:
            count = 0
        if count > 0:
            best = count if best is None else max(best, count)
    return best


def _extract_warmup_metrics_hits(wm: dict[str, Any]) -> list[int]:
    hits = [
        c
        for k in ("completed_request_count", "request_count")
        if (c := _as_int(wm.get(k))) is not None and c >= 0
    ]
    if not hits:
        for item in wm.values():
            if isinstance(item, dict) and is_number(item.get("count")):
                hits = [round(float(item["count"]))]
                break
    return hits


def _extract_eligibility_signals(
    flag_layers: tuple[dict[str, Any], ...],
    raw_record_items: list[dict[str, Any]],
    input_cfg: dict[str, Any],
    phases: list[dict[str, Any]],
    log: dict[str, Any],
) -> tuple[int, int, bool, int, bool, bool]:
    """Extract warmup, cancellation, in-flight, and completeness flags across all layers & records."""
    warmup_counts: list[int] = []
    canc_vals: list[int] = []
    in_flight_vals: list[int] = []
    was_cancelled = bool(log.get("was_cancelled"))
    rec_incomplete = False
    rec_invalid_sub = False

    for layer in flag_layers:
        if layer.get("was_cancelled") is True:
            was_cancelled = True
        if (v := _as_int(layer.get("warmup_request_count"))) is not None and v >= 0:
            warmup_counts.append(v)
        if wm := as_dict(layer.get("warmup_metrics")):
            warmup_counts.extend(_extract_warmup_metrics_hits(wm))
        if (v := _as_int(layer.get("cancelled_request_count"))) is not None and v >= 0:
            canc_vals.append(v)
        for if_k in ("in_flight_at_exit", "in_flight"):
            if (v := _as_int(layer.get(if_k))) is not None and v >= 0:
                in_flight_vals.append(v)

    for cfg_src in (
        input_cfg,
        as_dict(input_cfg.get("loadgen")),
        as_dict(input_cfg.get("benchmark")),
    ):
        if (v := _as_int(cfg_src.get("warmup_request_count"))) is not None and v >= 0:
            warmup_counts.append(v)
    for phase in phases:
        pw = _as_int(phase.get("request_count") or phase.get("warmup_request_count"))
        if "warmup" in (phase.get("kind"), phase.get("name")) and pw is not None and pw >= 0:
            warmup_counts.append(pw)
    if isinstance(lw := log.get("warmup_completed"), int) and lw >= 0:
        warmup_counts.append(lw)
    if isinstance(lc := log.get("profiling_cancelled"), int) and lc >= 0:
        canc_vals.append(lc)
    if isinstance(lif := log.get("profiling_in_flight"), int) and lif >= 0:
        in_flight_vals.append(lif)

    warmup_rec_rows = 0
    cancelled_rec_rows = 0
    for item in raw_record_items:
        if _is_descriptor_row(item):
            mname = str(item.get("metric") or item.get("name")).strip().lower()
            if mname == "warmup_request_count" and (v := _as_int(item)) is not None and v >= 0:
                warmup_counts.append(v)
            elif mname == "cancelled_request_count" and (v := _as_int(item)) is not None and v >= 0:
                canc_vals.append(v)
            elif (
                mname in {"in_flight_at_exit", "in_flight"}
                and (v := _as_int(item)) is not None
                and v >= 0
            ):
                in_flight_vals.append(v)
            elif mname == "was_cancelled" and (
                item.get("value") is True or (_primary_value(item) or 0.0) > 0.0
            ):
                was_cancelled = True
            elif mname == "is_complete" and item.get("value") is False:
                rec_incomplete = True
            elif mname == "submission_valid" and item.get("value") is False:
                rec_invalid_sub = True
            continue

        is_warmup_row = False
        is_cancelled_row = False
        for sub in _iter_dict_layers(item):
            if sub.get("is_complete") is False:
                rec_incomplete = True
            if sub.get("submission_valid") is False:
                rec_invalid_sub = True
            if (v := _as_int(sub.get("warmup_request_count"))) is not None and v >= 0:
                warmup_counts.append(v)
            if wm := as_dict(sub.get("warmup_metrics")):
                warmup_counts.extend(_extract_warmup_metrics_hits(wm))
            if sub.get("is_warmup") is True or any(
                isinstance(ph := sub.get(pk), str) and "warmup" in ph.strip().lower()
                for pk in ("benchmark_phase", "phase")
            ):
                is_warmup_row = True
            if (v := _as_int(sub.get("cancelled_request_count"))) is not None and v >= 0:
                canc_vals.append(v)
            if (
                sub.get("was_cancelled") is True
                or sub.get("cancelled") is True
                or any(
                    isinstance(st := sub.get(sk), str)
                    and st.strip().lower() in {"cancelled", "canceled"}
                    for sk in ("status", "finish_reason")
                )
            ):
                was_cancelled = True
                is_cancelled_row = True
            for if_k in ("in_flight_at_exit", "in_flight"):
                if (v := _as_int(sub.get(if_k))) is not None and v >= 0:
                    in_flight_vals.append(v)
        if is_warmup_row:
            warmup_rec_rows += 1
        if is_cancelled_row:
            cancelled_rec_rows += 1

    if warmup_rec_rows > 0:
        warmup_counts.append(warmup_rec_rows)
    if cancelled_rec_rows > 0:
        canc_vals.append(cancelled_rec_rows)

    warmup_requests = max(warmup_counts, default=0)
    cancelled_count = max(canc_vals, default=0)
    in_flight = max(in_flight_vals, default=0)
    if cancelled_count > 0:
        was_cancelled = True
    return (
        warmup_requests,
        cancelled_count,
        was_cancelled,
        in_flight,
        rec_incomplete,
        rec_invalid_sub,
    )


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
    allowed_set = _normalize_allowed_rel_files(allowed_rel_files)
    export_path = _resolve_export_path(raw_dir, allowed_set)
    raw_bytes = export_path.read_bytes()
    raw_sha = hashlib.sha256(raw_bytes).hexdigest()
    try:
        raw = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise C.AdapterSchemaError("SCHEMA_INVALID_JSON", f"Bad JSON {export_path}: {exc}") from exc

    # Stage 1: Detect envelope & normalize all metric layers into one canonical dictionary.
    tool_version, _ = detect_envelope_version(raw)
    norm_vals, unit_map = normalize_metrics_units(raw)
    log = _parse_aiperf_log(raw_dir, allowed_set)

    meta, status = as_dict(raw.get("metadata")), as_dict(raw.get("status"))
    phase_runner, input_cfg = as_dict(raw.get("phase_runner")), as_dict(raw.get("input_config"))
    phases = [p for p in (input_cfg.get("phases") or []) if isinstance(p, dict)]

    dict_layers = tuple(_iter_dict_layers(raw))
    flag_layers = (*dict_layers, *(s for s in (status, meta, phase_runner) if s))
    raw_record_items = [
        item
        for layer in dict_layers
        if isinstance(rec_list := layer.get("records"), list)
        for item in rec_list
        if isinstance(item, dict)
    ]
    records = [item for item in raw_record_items if not _is_descriptor_row(item)]

    aux_layers = [
        _normalize_layer({k: v for k, v in src.items() if k.strip().lower() in _REQ_COUNT_SET}, {})
        for src in (status, meta)
        if src
    ]
    merged_vals = _merge_layers((norm_vals, unit_map), *aux_layers)[0] if aux_layers else norm_vals
    norm_lower = {key.strip().lower(): val for key, val in merged_vals.items()}

    # Four-way drain, concurrency & warmup (shared across all dict layers & records)
    (
        warmup_requests,
        cancelled_count,
        was_cancelled,
        in_flight,
        rec_incomplete,
        rec_invalid_sub,
    ) = _extract_eligibility_signals(flag_layers, raw_record_items, input_cfg, phases, log)
    is_complete = (
        False
        if rec_incomplete
        else _resolve_bool_flag(flag_layers, "is_complete", bool(log.get("is_complete", False)))
    )

    prof_phases = [p for p in phases if "profiling" in (p.get("kind"), p.get("name"))]
    conc_sources = (
        raw,
        *prof_phases,
        *phases,
        as_dict(input_cfg.get("loadgen")),
        as_dict(input_cfg.get("benchmark")),
        input_cfg,
        *dict_layers[1:],
        meta,
    )
    concurrency = _first_int(conc_sources, ("concurrency",), minimum=1)
    if concurrency is None:
        cli_cmd = as_dict(raw.get("run_info")).get("cli_command")
        match = _RE_CLI_CONC.search(cli_cmd) if isinstance(cli_cmd, str) else None
        concurrency = int(match.group(1)) if match else (_as_int(log.get("concurrency")) or 0)

    # Stage 2.1: Strictly measured duration_s (never planned/target duration).
    duration_s = next(
        (float(norm_lower[k]) for k in _MEASURED_DURATION_KEYS if norm_lower.get(k, 0.0) > 0.0), 0.0
    )
    if duration_s == 0.0:
        duration_s = _measured_timestamp_span(dict_layers, records)

    # Stage 2.2: Error rate & request count (fail-closed NaN when genuinely unobserved).
    completed_cnt = _pick_nonneg_int(norm_lower, _COMPLETED_KEYS)
    explicit_total_cnt = _pick_nonneg_int(norm_lower, _EXPLICIT_TOTAL_KEYS)
    request_cnt_field = _pick_nonneg_int(norm_lower, _REQUEST_COUNT_KEYS)
    error_cnt = _pick_nonneg_int(norm_lower, _ERROR_COUNT_KEYS)
    if (es_cnt := _extract_error_summary_count(flag_layers)) is not None:
        error_cnt = es_cnt if error_cnt is None else max(error_cnt, es_cnt)
    if isinstance(log_errs := log.get("profiling_errors"), int) and log_errs >= 0:
        error_cnt = log_errs if error_cnt is None else max(error_cnt, log_errs)
    if (
        completed_cnt is None
        and isinstance(log_comp := log.get("profiling_completed"), int)
        and log_comp >= 0
    ):
        completed_cnt = log_comp
    if records:
        rec_ok, rec_err = _record_outcome_counts(records)
        if completed_cnt is None and rec_ok is not None:
            completed_cnt = rec_ok
        if rec_err is not None:
            error_cnt = rec_err if error_cnt is None else max(error_cnt, rec_err)

    error_rate_obs: float | None = None
    direct_rate = _pick_metric(norm_lower, ("request_error_rate", "error_rate"))
    total_cand = explicit_total_cnt if explicit_total_cnt is not None else request_cnt_field
    if direct_rate is not None:
        error_rate_obs = max(0.0, direct_rate)
    elif error_cnt is not None:
        if completed_cnt is not None:
            denom = completed_cnt + error_cnt
            error_rate_obs = error_cnt / denom if denom > 0 else 0.0
        elif explicit_total_cnt is not None and explicit_total_cnt > 0:
            error_rate_obs = min(1.0, error_cnt / explicit_total_cnt)
        elif request_cnt_field is not None:
            denom = request_cnt_field + error_cnt
            error_rate_obs = error_cnt / denom if denom > 0 else 0.0
        else:
            error_rate_obs = 1.0 if error_cnt > 0 else 0.0
    elif total_cand is not None and completed_cnt is not None and total_cand > 0:
        if total_cand == completed_cnt and completed_cnt > 0:
            error_rate_obs = 0.0
        elif total_cand > completed_cnt:
            error_rate_obs = max(0, total_cand - completed_cnt - cancelled_count) / total_cand

    request_count = next(
        (c for c in (completed_cnt, request_cnt_field, explicit_total_cnt) if c is not None),
        None,
    )
    if request_count is None:
        lat_keys = toks(
            "request_latency time_to_first_token inter_token_latency time_per_output_token"
        )
        lat_dicts = tuple(as_dict(layer.get(k)) for layer in dict_layers for k in lat_keys)
        request_count = _first_int(lat_dicts, ("count",))

    # Stage 2.3: Strict output/decode throughput (never total_token_throughput / token_throughput).
    total_output_tok_s = _pick_metric(norm_lower, _OUTPUT_TPS_KEYS)
    if total_output_tok_s is None:
        out_tokens = _pick_metric(norm_lower, (*_TOTAL_OUT_TOK_KEYS, *_PER_REQ_OUT_SUM_KEYS))
        if out_tokens is None and not records:
            out_tokens = _pick_metric(norm_lower, _PER_REQ_OUT_TOK_KEYS)
        has_tokens = out_tokens is not None and out_tokens >= 0.0 and duration_s > 0.0
        total_output_tok_s = out_tokens / duration_s if has_tokens else 0.0
    tok_s_per_unit = total_output_tok_s / pdc

    # Client bottleneck self-check & submission validity
    cb_flags = [
        s["client_bottleneck_suspected"]
        for s in flag_layers
        if isinstance(s.get("client_bottleneck_suspected"), bool)
    ]
    client_bottleneck: bool | None = cb_flags[0] if cb_flags else None
    if client_bottleneck is None:
        client_bottleneck = (
            norm_lower.get("credit_to_start_latency", 0.0) > 500.0
            or norm_lower.get("credit_to_start_latency_p99", 0.0) > 2000.0
        )
        for health in (as_dict(raw.get("client_health")), as_dict(raw.get("client_metrics"))):
            cpu = health.get("host_cpu_pct") or health.get("cpu_utilization_pct")
            lag, backlog = health.get("event_loop_lag_ms"), health.get("send_queue_backlog")
            hi_cpu = is_number(cpu) and float(cpu) >= 90.0
            hi_lag = (is_number(lag) and float(lag) >= 100.0) or (
                is_number(backlog) and float(backlog) > 0
            )
            client_bottleneck = (
                client_bottleneck
                or health.get("client_bottleneck_suspected") is True
                or hi_cpu
                or hi_lag
            )

    cli_cmd = as_dict(raw.get("run_info")).get("cli_command")
    unsafe_cli = isinstance(cli_cmd, str) and "--unsafe-override" in cli_cmd
    submission_valid = (
        False
        if rec_invalid_sub
        else _resolve_bool_flag(
            flag_layers,
            "submission_valid",
            not (input_cfg.get("unsafe_override") is True or unsafe_cli),
        )
    )
    target_duration_s = _extract_target_duration_s(raw, dict_layers)
    if target_duration_s is not None and duration_s < target_duration_s * 0.95:
        submission_valid = False

    # Stage 2.4: Latency summaries & percentiles (fail-closed NaN when genuinely unobserved).
    ttft_obs = _pick_metric(norm_lower, _LATENCY_FAMILIES[0][1])
    itl_obs = _pick_metric(norm_lower, _LATENCY_FAMILIES[1][1])
    tpot_raw = _pick_metric(norm_lower, _LATENCY_FAMILIES[2][1])
    tps_per_user = norm_lower.get("output_token_throughput_per_user")
    if tpot_raw is not None:
        tpot_obs: float | None = tpot_raw
    elif itl_obs is not None:
        tpot_obs = itl_obs
    elif tps_per_user is not None and tps_per_user > 0.0:
        tpot_obs = 1000.0 / tps_per_user
    else:
        tpot_obs = None

    metrics_out: dict[str, float] = {k: float(v) for k, v in norm_vals.items() if is_number(v)}
    for family, family_keys in _LATENCY_FAMILIES:
        if (
            family == "request_latency"
            and (rl_val := _pick_metric(norm_lower, family_keys)) is not None
        ):
            metrics_out["request_latency_ms"] = rl_val
        for pct in _PERCENTILES:
            pct_val = _pick_metric(norm_lower, tuple(f"{fk}_{pct}" for fk in family_keys))
            if pct_val is not None:
                metrics_out[f"{family}_{pct}_ms"] = pct_val
    if tpot_raw is None and itl_obs is not None and itl_obs > 0.0:
        for pct in _PERCENTILES:
            if f"itl_{pct}_ms" in metrics_out:
                metrics_out.setdefault(f"tpot_{pct}_ms", metrics_out[f"itl_{pct}_ms"])

    metrics_out.update(
        total_tok_s=total_output_tok_s,
        tok_s_per_unit=tok_s_per_unit,
        duration_s=duration_s,
        concurrency=float(concurrency),
        warmup_request_count=float(warmup_requests),
    )
    if ttft_obs is not None:
        metrics_out["ttft_ms"] = ttft_obs
    if tpot_obs is not None:
        metrics_out["tpot_ms"] = tpot_obs
    if itl_obs is not None:
        metrics_out["itl_ms"] = itl_obs
    if error_rate_obs is not None:
        metrics_out["error_rate"] = error_rate_obs
    if request_count is not None:
        metrics_out["request_count"] = float(request_count)

    return RichNormalizedBenchExport(
        tool_version=tool_version,
        raw_sha256=raw_sha,
        duration_s=duration_s,
        concurrency=concurrency,
        warmup_request_count=warmup_requests,
        submission_valid=submission_valid,
        is_complete=is_complete,
        was_cancelled=was_cancelled,
        cancelled_request_count=cancelled_count,
        in_flight_at_exit=in_flight,
        total_tok_s=total_output_tok_s,
        tok_s_per_unit=tok_s_per_unit,
        ttft_ms=ttft_obs if ttft_obs is not None else math.nan,
        tpot_ms=tpot_obs if tpot_obs is not None else math.nan,
        itl_ms=itl_obs if itl_obs is not None else math.nan,
        error_rate=error_rate_obs if error_rate_obs is not None else math.nan,
        client_bottleneck_suspected=bool(client_bottleneck),
        unit_map=unit_map,
        metrics=metrics_out,
        request_count=request_count,
    )
