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

from rsi.contracts import (
    SCHEMA_UNIT_MISSING,
    AdapterSchemaError,
    NormalizedBenchExport,
)


@dataclass(slots=True)
class RichNormalizedBenchExport(NormalizedBenchExport):
    """`NormalizedBenchExport` enriched with normalized percentile metrics & request count."""

    metrics: dict[str, float] = field(default_factory=dict)
    request_count: int | None = None


_PERCENTILE_KEYS: tuple[str, ...] = (
    "p1",
    "p5",
    "p10",
    "p25",
    "p50",
    "p75",
    "p90",
    "p95",
    "p99",
    "p999",
    "min",
    "max",
)

# Non-metric metadata sections commonly present at the top level of raw exports.
_NON_METRIC_KEYS: frozenset[str] = frozenset(
    {
        "schema_version",
        "aiperf_version",
        "tool_version",
        "version",
        "benchmark_id",
        "telemetry_data",
        "input_config",
        "run_info",
        "was_cancelled",
        "is_complete",
        "error_summary",
        "start_time",
        "end_time",
        "branch_stats",
        "warmup_metrics",
        "metadata",
        "units",
        "unit_map",
        "submission_valid",
        "submission_invalid_reasons",
        "cancelled_request_count",
        "in_flight",
        "in_flight_at_exit",
        "concurrency",
        "warmup_request_count",
        "physical_device_count",
        "device_count",
        "tok_s_per_unit",
        "client_bottleneck_suspected",
        "client_health",
        "client_metrics",
        "phase_runner",
        "status",
        "records",
        "metrics",
        "summary",
    }
)

# Keys representing benchmark window duration (normalized to seconds).
_DURATION_METRIC_KEYS: frozenset[str] = frozenset(
    {
        "benchmark_duration",
        "duration",
        "duration_s",
        "elapsed",
        "elapsed_s",
        "window_duration",
        "profiling_duration",
    }
)

# Keys representing latency / per-request timing (normalized to milliseconds).
_LATENCY_METRIC_KEYS: frozenset[str] = frozenset(
    {
        "time_to_first_token",
        "ttft",
        "ttft_ms",
        "time_to_second_token",
        "time_to_first_output_token",
        "time_per_output_token",
        "tpot",
        "tpot_ms",
        "inter_token_latency",
        "itl",
        "itl_ms",
        "inter_chunk_latency",
        "request_latency",
        "decode_duration",
        "credit_to_start_latency",
        "effective_latency",
        "http_req_duration",
        "http_req_waiting",
        "http_req_sending",
        "http_req_receiving",
        "http_req_connecting",
        "http_req_total",
        "http_req_blocked",
        "http_req_dns_lookup",
        "http_req_connection_overhead",
    }
)

# Keys representing token or request throughput (normalized to tok/s or req/s).
_THROUGHPUT_METRIC_KEYS: frozenset[str] = frozenset(
    {
        "output_token_throughput",
        "total_token_throughput",
        "input_token_throughput",
        "output_token_throughput_per_user",
        "e2e_output_token_throughput",
        "prefill_throughput_per_user",
        "effective_decode_throughput",
        "effective_prefill_throughput",
        "effective_total_throughput",
        "effective_decode_throughput_per_user",
        "effective_prefill_throughput_per_user",
        "active_decode_throughput",
        "active_prefill_throughput",
        "active_total_throughput",
        "active_decode_throughput_per_user",
        "active_prefill_throughput_per_user",
        "token_throughput",
        "tok_s",
        "total_tok_s",
        "request_throughput",
        "req_s",
        "qps",
    }
)

_RATIO_METRIC_KEYS: frozenset[str] = frozenset(
    {
        "request_error_rate",
        "error_rate",
        "http_req_connection_reused",
        "overall_usage_prompt_cache_read_pct",
        "theoretical_prefix_cache_hit",
        "osl_mismatch_diff_pct",
    }
)

_PRIMARY_VALUE_KEYS: tuple[str, ...] = ("avg", "value", "mean", "p50", "median", "val")

# Exact conversion multipliers into canonical units.
_TIME_TO_MS: dict[str, float] = {
    "ns": 1e-6,
    "nsec": 1e-6,
    "nanosecond": 1e-6,
    "nanoseconds": 1e-6,
    "us": 1e-3,
    "usec": 1e-3,
    "µs": 1e-3,
    "μs": 1e-3,
    "microsecond": 1e-3,
    "microseconds": 1e-3,
    "ms": 1.0,
    "msec": 1.0,
    "millisecond": 1.0,
    "milliseconds": 1.0,
    "s": 1000.0,
    "sec": 1000.0,
    "secs": 1000.0,
    "second": 1000.0,
    "seconds": 1000.0,
    "min": 60_000.0,
    "mins": 60_000.0,
    "minute": 60_000.0,
    "minutes": 60_000.0,
    "h": 3_600_000.0,
    "hr": 3_600_000.0,
    "hour": 3_600_000.0,
    "hours": 3_600_000.0,
}

_TIME_TO_S: dict[str, float] = {k: v / 1000.0 for k, v in _TIME_TO_MS.items()}

_TOK_THROUGHPUT_TO_TOK_S: dict[str, float] = {
    "tok/s": 1.0,
    "tok/sec": 1.0,
    "token/s": 1.0,
    "token/sec": 1.0,
    "tokens/s": 1.0,
    "tokens/sec": 1.0,
    "tokens/second": 1.0,
    "tokens_per_second": 1.0,
    "tok/s/user": 1.0,
    "tok/sec/user": 1.0,
    "tokens/s/user": 1.0,
    "tokens/sec/user": 1.0,
    "tok/ms": 1000.0,
    "tokens/ms": 1000.0,
    "tok/min": 1.0 / 60.0,
    "tokens/min": 1.0 / 60.0,
    "ktok/s": 1000.0,
    "ktokens/s": 1000.0,
    "ktokens/sec": 1000.0,
}

_REQ_THROUGHPUT_TO_REQ_S: dict[str, float] = {
    "req/s": 1.0,
    "req/sec": 1.0,
    "request/s": 1.0,
    "request/sec": 1.0,
    "requests/s": 1.0,
    "requests/sec": 1.0,
    "requests/second": 1.0,
    "requests_per_second": 1.0,
    "qps": 1.0,
    "req/ms": 1000.0,
    "requests/ms": 1000.0,
    "req/min": 1.0 / 60.0,
    "requests/min": 1.0 / 60.0,
    "rpm": 1.0 / 60.0,
}

_RATIO_UNITS: dict[str, float] = {
    "%": 0.01,
    "pct": 0.01,
    "percent": 0.01,
    "percentage": 0.01,
    "ratio": 1.0,
    "fraction": 1.0,
}

_FLAT_SIGNAL_KEYS: frozenset[str] = (
    _DURATION_METRIC_KEYS
    | _LATENCY_METRIC_KEYS
    | _THROUGHPUT_METRIC_KEYS
    | frozenset({"request_count", "completed_request_count", "total_output_tokens"})
)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _classify_metric_kind(name: str) -> str:
    low = name.strip().lower()
    if low in _DURATION_METRIC_KEYS or low.endswith("_duration_s"):
        return "duration"
    if low in _LATENCY_METRIC_KEYS or "latency" in low or low in {"ttft", "tpot", "itl"}:
        return "latency"
    if low in _THROUGHPUT_METRIC_KEYS or "throughput" in low:
        if "request" in low or low in {"req_s", "qps"}:
            return "req_throughput"
        return "tok_throughput"
    if low in _RATIO_METRIC_KEYS or low.endswith(("_error_rate", "_pct")):
        return "ratio"
    return "other"


def _is_critical_metric(name: str) -> bool:
    return _classify_metric_kind(name) in {
        "duration",
        "latency",
        "tok_throughput",
        "req_throughput",
        "ratio",
    }


def _extract_primary_number(entry: dict[str, Any]) -> float | None:
    for key in _PRIMARY_VALUE_KEYS:
        val = entry.get(key)
        if _is_number(val):
            return float(val)
    return None


def _convert_value(metric_name: str, raw_value: float, raw_unit: str) -> float:
    unit_key = raw_unit.strip().lower()
    kind = _classify_metric_kind(metric_name)

    if kind == "duration":
        if unit_key in _TIME_TO_S:
            return raw_value * _TIME_TO_S[unit_key]
        raise AdapterSchemaError(
            "SCHEMA_UNSUPPORTED_UNIT",
            f"Unsupported duration unit {raw_unit!r} for metric {metric_name!r}",
        )

    if kind == "latency":
        if unit_key in _TIME_TO_MS:
            return raw_value * _TIME_TO_MS[unit_key]
        raise AdapterSchemaError(
            "SCHEMA_UNSUPPORTED_UNIT",
            f"Unsupported latency unit {raw_unit!r} for metric {metric_name!r}",
        )

    if kind == "tok_throughput":
        if unit_key in _TOK_THROUGHPUT_TO_TOK_S:
            return raw_value * _TOK_THROUGHPUT_TO_TOK_S[unit_key]
        if unit_key in _REQ_THROUGHPUT_TO_REQ_S:
            return raw_value * _REQ_THROUGHPUT_TO_REQ_S[unit_key]
        raise AdapterSchemaError(
            "SCHEMA_UNSUPPORTED_UNIT",
            f"Unsupported token throughput unit {raw_unit!r} for metric {metric_name!r}",
        )

    if kind == "req_throughput":
        if unit_key in _REQ_THROUGHPUT_TO_REQ_S:
            return raw_value * _REQ_THROUGHPUT_TO_REQ_S[unit_key]
        if unit_key in _TOK_THROUGHPUT_TO_TOK_S:
            return raw_value * _TOK_THROUGHPUT_TO_TOK_S[unit_key]
        raise AdapterSchemaError(
            "SCHEMA_UNSUPPORTED_UNIT",
            f"Unsupported request throughput unit {raw_unit!r} for metric {metric_name!r}",
        )

    if kind == "ratio":
        if unit_key in _RATIO_UNITS:
            return raw_value * _RATIO_UNITS[unit_key]
        raise AdapterSchemaError(
            "SCHEMA_UNSUPPORTED_UNIT",
            f"Unsupported ratio unit {raw_unit!r} for metric {metric_name!r}",
        )

    # Non-critical auxiliary metrics (counts, bytes, power, energy, etc.): convert if a known time
    # or throughput unit is declared; otherwise preserve value with its explicit unit recorded.
    if unit_key in _TIME_TO_MS and metric_name.strip().lower().endswith("_time"):
        return raw_value * _TIME_TO_MS[unit_key]
    if unit_key in _RATIO_UNITS:
        return raw_value * _RATIO_UNITS[unit_key]
    return raw_value


def _extract_version_string(raw_payload: dict[str, Any]) -> str:
    aiperf_ver = raw_payload.get("aiperf_version") or raw_payload.get("tool_version")
    schema_ver = raw_payload.get("schema_version")
    generic_ver = raw_payload.get("version")

    if isinstance(aiperf_ver, str) and aiperf_ver.strip():
        if isinstance(schema_ver, str) and schema_ver.strip() and schema_ver != aiperf_ver:
            return f"{aiperf_ver.strip()}+schema{schema_ver.strip()}"
        return aiperf_ver.strip()
    if isinstance(schema_ver, (str, int, float)) and str(schema_ver).strip():
        return str(schema_ver).strip()
    if isinstance(generic_ver, (str, int, float)) and str(generic_ver).strip():
        return str(generic_ver).strip()
    return "unknown"


def _has_flat_metrics(raw_payload: dict[str, Any]) -> bool:
    for key, val in raw_payload.items():
        if key in _NON_METRIC_KEYS:
            continue
        low = key.strip().lower()
        if low in _FLAT_SIGNAL_KEYS and (isinstance(val, dict) or _is_number(val)):
            return True
        if (
            isinstance(val, dict)
            and ("unit" in val or _extract_primary_number(val) is not None)
            and _is_critical_metric(key)
        ):
            return True
    return False


def _has_nested_metrics(raw_payload: dict[str, Any]) -> bool:
    for container_key in ("metrics", "records", "summary"):
        container = raw_payload.get(container_key)
        if isinstance(container, dict) and container:
            return True
        if (
            isinstance(container, list)
            and container
            and all(isinstance(x, dict) for x in container)
        ):
            return True
    return False


def detect_envelope_version(
    raw_payload: dict[str, Any],
) -> tuple[str, Literal["flat_summary", "nested_metrics"]]:
    """Detect benchmark tool version and envelope layout (`flat_summary` or `nested_metrics`)."""
    if not isinstance(raw_payload, dict) or not raw_payload:
        raise AdapterSchemaError(
            "SCHEMA_INVALID_PAYLOAD",
            "Raw export payload must be a non-empty JSON object",
        )

    version_str = _extract_version_string(raw_payload)
    if _has_flat_metrics(raw_payload):
        return version_str, "flat_summary"
    if _has_nested_metrics(raw_payload):
        return version_str, "nested_metrics"

    raise AdapterSchemaError(
        "SCHEMA_UNSUPPORTED_ENVELOPE",
        f"Unrecognized benchmark export envelope (version={version_str!r}, "
        f"keys={sorted(raw_payload.keys())[:10]})",
    )


def _unpack_metrics_mapping(metrics_raw: dict[str, Any]) -> tuple[dict[str, Any], dict[str, str]]:
    """Extract metric entries and any sibling `units`/`unit_map` metadata."""
    units_meta: dict[str, str] = {}
    for meta_key in ("units", "unit_map"):
        raw_meta = metrics_raw.get(meta_key)
        if isinstance(raw_meta, dict):
            for k, v in raw_meta.items():
                if isinstance(v, str) and v.strip():
                    units_meta[str(k)] = v.strip()

    # Check whether `metrics_raw` is already a flat mapping of metrics.
    if _has_flat_metrics(metrics_raw):
        return metrics_raw, units_meta

    for container_key in ("metrics", "records", "summary"):
        container = metrics_raw.get(container_key)
        if isinstance(container, dict) and container:
            # Merge any inner units map.
            for meta_key in ("units", "unit_map"):
                inner_meta = container.get(meta_key)
                if isinstance(inner_meta, dict):
                    for k, v in inner_meta.items():
                        if isinstance(v, str) and v.strip():
                            units_meta[str(k)] = v.strip()
            return container, units_meta

        if isinstance(container, list) and container:
            # Form B: list of metric descriptor records: [{"metric"|"name": k, "unit": u, ...}]
            metric_dict: dict[str, Any] = {}
            is_named_records = all(
                isinstance(item, dict) and ("metric" in item or "name" in item)
                for item in container
            )
            if is_named_records:
                for item in container:
                    m_name = str(item.get("metric") or item.get("name"))
                    metric_dict[m_name] = item
                return metric_dict, units_meta

            # Form C: per-request records list: aggregate numeric fields preserving `unit`.
            agg_values: dict[str, list[float]] = {}
            agg_units: dict[str, str | None] = {}
            for item in container:
                if not isinstance(item, dict):
                    continue
                for k, v in item.items():
                    if k in _NON_METRIC_KEYS or k in {"request_id", "session_id", "id", "error"}:
                        continue
                    if isinstance(v, dict):
                        num = _extract_primary_number(v)
                        if num is not None:
                            agg_values.setdefault(k, []).append(num)
                            u = v.get("unit")
                            if isinstance(u, str) and u.strip():
                                agg_units[k] = u.strip()
                            else:
                                agg_units.setdefault(k, units_meta.get(k))
                    elif _is_number(v) and _is_critical_metric(k):
                        agg_values.setdefault(k, []).append(float(v))
                        agg_units.setdefault(k, units_meta.get(k))
            for k, vals in agg_values.items():
                entry: dict[str, Any] = {"avg": sum(vals) / len(vals)}
                if agg_units.get(k) is not None:
                    entry["unit"] = agg_units[k]
                metric_dict[k] = entry
            return metric_dict, units_meta

    # Fallback: treat `metrics_raw` itself as a plain metric mapping.
    return metrics_raw, units_meta


def normalize_metrics_units(
    metrics_raw: dict[str, Any],
) -> tuple[dict[str, float], dict[str, str]]:
    """Normalize raw benchmark metrics to canonical units strictly using explicit `unit` metadata.

    Canonical units:
    - latency: `ms`
    - duration: `s`
    - token throughput: `tok/s`
    - request throughput: `req/s`
    - ratio / error_rate: `[0, 1]`

    Raises `AdapterSchemaError(SCHEMA_UNIT_MISSING, ...)` if any critical metric or metric
    object lacks an explicit `unit` field.
    """
    if not isinstance(metrics_raw, dict):
        raise AdapterSchemaError(
            "SCHEMA_INVALID_METRICS",
            "metrics_raw must be a dict",
        )

    mapping, units_meta = _unpack_metrics_mapping(metrics_raw)
    normalized: dict[str, float] = {}
    unit_map: dict[str, str] = {}

    for key, entry in mapping.items():
        if key in _NON_METRIC_KEYS:
            continue

        if isinstance(entry, dict):
            primary_val = _extract_primary_number(entry)
            pct_vals = [
                (pk, float(entry[pk])) for pk in _PERCENTILE_KEYS if _is_number(entry.get(pk))
            ]
            if primary_val is None and not pct_vals:
                continue
            raw_unit = entry.get("unit")
            if not (isinstance(raw_unit, str) and raw_unit.strip()):
                raw_unit = units_meta.get(key)
            if not (isinstance(raw_unit, str) and raw_unit.strip()):
                raise AdapterSchemaError(
                    SCHEMA_UNIT_MISSING,
                    f"Metric {key!r} is missing explicit 'unit' metadata; unit guessing is "
                    "forbidden",
                )
            unit_str = raw_unit.strip()
            if primary_val is not None:
                normalized[key] = _convert_value(key, primary_val, unit_str)
            for pk, pv in pct_vals:
                normalized[f"{key}_{pk}"] = _convert_value(key, pv, unit_str)
            unit_map[key] = unit_str
        elif _is_number(entry):
            raw_unit = units_meta.get(key)
            if _is_critical_metric(key):
                if not (isinstance(raw_unit, str) and raw_unit.strip()):
                    raise AdapterSchemaError(
                        SCHEMA_UNIT_MISSING,
                        f"Critical metric {key!r} is missing explicit 'unit' metadata; unit "
                        "guessing is forbidden",
                    )
                unit_str = raw_unit.strip()
                normalized[key] = _convert_value(key, float(entry), unit_str)
                unit_map[key] = unit_str
            elif isinstance(raw_unit, str) and raw_unit.strip():
                unit_str = raw_unit.strip()
                normalized[key] = _convert_value(key, float(entry), unit_str)
                unit_map[key] = unit_str

    return normalized, unit_map


def _locate_export_json(client_raw_dir: Path) -> Path:
    if client_raw_dir.is_file():
        return client_raw_dir
    if not client_raw_dir.is_dir():
        raise AdapterSchemaError(
            "SCHEMA_EXPORT_NOT_FOUND",
            f"client_raw_dir does not exist: {client_raw_dir}",
        )

    preferred_names = (
        "profile_export_aiperf.json",
        "profile_export.json",
        "aiperf_export.json",
        "summary.json",
        "formal_summary.json",
    )
    for name in preferred_names:
        candidate = client_raw_dir / name
        if candidate.is_file():
            return candidate

    json_candidates = sorted(
        p
        for p in client_raw_dir.glob("*.json")
        if p.is_file() and not p.name.startswith(("server_metrics", "telemetry"))
    )
    if json_candidates:
        for p in json_candidates:
            if "export" in p.name.lower() or "profile" in p.name.lower():
                return p
        return json_candidates[0]

    raise AdapterSchemaError(
        "SCHEMA_EXPORT_NOT_FOUND",
        f"No benchmark export JSON found in {client_raw_dir}",
    )


def _locate_aiperf_log(client_raw_dir: Path) -> Path | None:
    base_dir = client_raw_dir.parent if client_raw_dir.is_file() else client_raw_dir
    for rel in (Path("logs") / "aiperf.log", Path("aiperf.log")):
        candidate = base_dir / rel
        if candidate.is_file():
            return candidate
    logs_dir = base_dir / "logs"
    if logs_dir.is_dir():
        for p in sorted(logs_dir.glob("*.log")):
            if p.is_file():
                return p
    return None


def _parse_aiperf_log(log_path: Path | None) -> dict[str, Any]:
    """Parse phase drain, warmup, cancellation, and concurrency markers from aiperf.log."""
    info: dict[str, Any] = {
        "warmup_completed": None,
        "profiling_cancelled": None,
        "profiling_in_flight": None,
        "profiling_errors": None,
        "profiling_completed": None,
        "was_cancelled": None,
        "is_complete": None,
        "concurrency": None,
    }
    if log_path is None or not log_path.is_file():
        return info

    text = log_path.read_text(encoding="utf-8", errors="replace")
    in_profiling = False

    re_warmup_done = re.compile(
        r"Phase\s+\S+\s+\(warmup\)\s+complete\s*\|\s*completed=(\d+)",
        re.IGNORECASE,
    )
    re_prof_start = re.compile(r"Phase\s+\S+\s+\(profiling\)\s+started", re.IGNORECASE)
    re_prof_complete = re.compile(
        r"Phase\s+\S+\s+\(profiling\)\s+complete\s*\|\s*"
        r"completed=(\d+),\s*cancelled=(\d+),\s*errors=(\d+)",
        re.IGNORECASE,
    )
    re_in_flight = re.compile(r"\bin_flight=(\d+)\b")
    re_cancelled = re.compile(r"\bcancelled=(\d+)\b")
    re_final_cancelled = re.compile(r"\bfinal_requests_cancelled=(\d+)\b")
    re_final_errors = re.compile(r"\bfinal_request_errors=(\d+)\b")
    re_final_completed = re.compile(r"\bfinal_requests_completed=(\d+)\b")
    re_was_cancelled = re.compile(r"\bwas_cancelled=(True|False)\b")
    re_target_conc = re.compile(r"phase\s+profiling.*target\s+concurrency\s+(\d+)", re.IGNORECASE)

    for line in text.splitlines():
        m = re_warmup_done.search(line)
        if m:
            info["warmup_completed"] = int(m.group(1))

        if re_prof_start.search(line):
            in_profiling = True

        m_conc = re_target_conc.search(line)
        if m_conc:
            info["concurrency"] = int(m_conc.group(1))

        if in_profiling or "profiling" in line.lower():
            m_inf = re_in_flight.search(line)
            if m_inf:
                info["profiling_in_flight"] = int(m_inf.group(1))

            m_pc = re_prof_complete.search(line)
            if m_pc:
                info["profiling_completed"] = int(m_pc.group(1))
                info["profiling_cancelled"] = max(
                    info["profiling_cancelled"] or 0, int(m_pc.group(2))
                )
                info["profiling_errors"] = int(m_pc.group(3))
            elif "timed out" in line.lower() and "stats:" in line.lower():
                m_c = re_cancelled.search(line)
                if m_c:
                    info["profiling_cancelled"] = max(
                        info["profiling_cancelled"] or 0, int(m_c.group(1))
                    )

            m_fc = re_final_cancelled.search(line)
            if m_fc:
                info["profiling_cancelled"] = max(
                    info["profiling_cancelled"] or 0, int(m_fc.group(1))
                )
            m_fe = re_final_errors.search(line)
            if m_fe:
                info["profiling_errors"] = int(m_fe.group(1))
            m_fcomp = re_final_completed.search(line)
            if m_fcomp:
                info["profiling_completed"] = int(m_fcomp.group(1))
            m_wc = re_was_cancelled.search(line)
            if m_wc:
                info["was_cancelled"] = m_wc.group(1) == "True"

        if "_finalize_and_process_results completed" in line or "All credits completed" in line:
            info["is_complete"] = True

    return info


def _extract_int_field(obj: Any) -> int | None:
    if isinstance(obj, bool):
        return None
    if isinstance(obj, int):
        return obj
    if isinstance(obj, float) and math.isfinite(obj):
        return round(obj)
    if isinstance(obj, dict):
        num = _extract_primary_number(obj)
        if num is not None:
            return round(num)
        cnt = obj.get("count")
        if _is_number(cnt):
            return round(float(cnt))
    return None


def _extract_concurrency(raw_payload: dict[str, Any], log_info: dict[str, Any]) -> int:
    direct = _extract_int_field(raw_payload.get("concurrency"))
    if direct is not None and direct > 0:
        return direct

    input_cfg = raw_payload.get("input_config")
    if isinstance(input_cfg, dict):
        phases = input_cfg.get("phases")
        if isinstance(phases, list):
            for phase in phases:
                if isinstance(phase, dict) and (
                    phase.get("kind") == "profiling" or phase.get("name") == "profiling"
                ):
                    c = _extract_int_field(phase.get("concurrency"))
                    if c is not None and c > 0:
                        return c
            for phase in phases:
                if isinstance(phase, dict):
                    c = _extract_int_field(phase.get("concurrency"))
                    if c is not None and c > 0:
                        return c
        for nested_key in ("loadgen", "benchmark"):
            nested = input_cfg.get(nested_key)
            if isinstance(nested, dict):
                c = _extract_int_field(nested.get("concurrency"))
                if c is not None and c > 0:
                    return c
        c = _extract_int_field(input_cfg.get("concurrency"))
        if c is not None and c > 0:
            return c

    run_info = raw_payload.get("run_info")
    if isinstance(run_info, dict):
        cli_cmd = run_info.get("cli_command")
        if isinstance(cli_cmd, str):
            m = re.search(r"--concurrency(?:\s+|=)(\d+)", cli_cmd)
            if m:
                return int(m.group(1))

    if isinstance(log_info.get("concurrency"), int) and log_info["concurrency"] > 0:
        return log_info["concurrency"]
    return 0


def _extract_warmup_count(raw_payload: dict[str, Any], log_info: dict[str, Any]) -> int:
    candidates: list[int] = []

    explicit = _extract_int_field(raw_payload.get("warmup_request_count"))
    if explicit is not None and explicit >= 0:
        candidates.append(explicit)

    warmup_metrics = raw_payload.get("warmup_metrics")
    if isinstance(warmup_metrics, dict) and warmup_metrics:
        for key in ("request_count", "completed_request_count"):
            cnt = _extract_int_field(warmup_metrics.get(key))
            if cnt is not None and cnt >= 0:
                candidates.append(cnt)
        if not candidates:
            for val in warmup_metrics.values():
                if isinstance(val, dict) and _is_number(val.get("count")):
                    candidates.append(round(float(val["count"])))
                    break

    input_cfg = raw_payload.get("input_config")
    if isinstance(input_cfg, dict):
        cfg_w = _extract_int_field(input_cfg.get("warmup_request_count"))
        if cfg_w is not None and cfg_w >= 0:
            candidates.append(cfg_w)
        phases = input_cfg.get("phases")
        if isinstance(phases, list):
            for phase in phases:
                if isinstance(phase, dict) and (
                    phase.get("kind") == "warmup" or phase.get("name") == "warmup"
                ):
                    pw = _extract_int_field(
                        phase.get("request_count") or phase.get("warmup_request_count")
                    )
                    if pw is not None and pw >= 0:
                        candidates.append(pw)

    log_w = log_info.get("warmup_completed")
    if isinstance(log_w, int) and log_w >= 0:
        candidates.append(log_w)

    return max(candidates) if candidates else 0


def _extract_submission_valid(raw_payload: dict[str, Any]) -> bool:
    if isinstance(raw_payload.get("submission_valid"), bool):
        return raw_payload["submission_valid"]

    metadata = raw_payload.get("metadata")
    if isinstance(metadata, dict) and isinstance(metadata.get("submission_valid"), bool):
        return metadata["submission_valid"]

    input_cfg = raw_payload.get("input_config")
    if isinstance(input_cfg, dict) and input_cfg.get("unsafe_override") is True:
        return False

    run_info = raw_payload.get("run_info")
    if isinstance(run_info, dict):
        cli_cmd = run_info.get("cli_command")
        if isinstance(cli_cmd, str) and "--unsafe-override" in cli_cmd:
            return False

    return True


def _extract_duration_s(raw_payload: dict[str, Any], norm_vals: dict[str, float]) -> float:
    for key in (
        "benchmark_duration",
        "duration",
        "duration_s",
        "profiling_duration",
        "window_duration",
        "elapsed",
        "elapsed_s",
    ):
        if key in norm_vals and norm_vals[key] > 0:
            return float(norm_vals[key])

    start_s = raw_payload.get("start_time")
    end_s = raw_payload.get("end_time")
    if isinstance(start_s, str) and isinstance(end_s, str):
        try:
            dt0 = datetime.fromisoformat(start_s)
            dt1 = datetime.fromisoformat(end_s)
            diff = (dt1 - dt0).total_seconds()
            if diff >= 0:
                return float(diff)
        except ValueError:
            pass

    input_cfg = raw_payload.get("input_config")
    if isinstance(input_cfg, dict) and isinstance(input_cfg.get("phases"), list):
        for phase in input_cfg["phases"]:
            if isinstance(phase, dict) and _is_number(phase.get("duration")):
                return float(phase["duration"])

    return 0.0


def _extract_request_count(
    raw_payload: dict[str, Any],
    norm_vals: dict[str, float],
    log_info: dict[str, Any],
) -> int | None:
    metadata = raw_payload.get("metadata") if isinstance(raw_payload.get("metadata"), dict) else {}
    for source in (raw_payload, metadata):
        for key in ("completed_request_count", "request_count"):
            val = _extract_int_field(source.get(key))
            if val is not None and val >= 0:
                return val
    for key in ("completed_request_count", "request_count"):
        if key in norm_vals and _is_number(norm_vals[key]) and norm_vals[key] >= 0:
            return round(float(norm_vals[key]))
    log_comp = log_info.get("profiling_completed")
    if isinstance(log_comp, int) and log_comp >= 0:
        return log_comp
    for m_key in (
        "request_latency",
        "time_to_first_token",
        "inter_token_latency",
        "time_per_output_token",
    ):
        entry = raw_payload.get(m_key)
        if isinstance(entry, dict) and _is_number(entry.get("count")):
            cnt = round(float(entry["count"]))
            if cnt >= 0:
                return cnt
    return None


def _extract_error_rate(
    raw_payload: dict[str, Any],
    norm_vals: dict[str, float],
    log_info: dict[str, Any],
) -> float:
    for key in ("request_error_rate", "error_rate"):
        if key in norm_vals:
            return max(0.0, float(norm_vals[key]))

    err_count = 0
    err_summary = raw_payload.get("error_summary")
    if isinstance(err_summary, list) and err_summary:
        for item in err_summary:
            if isinstance(item, dict) and _is_number(item.get("count")):
                err_count += round(float(item["count"]))
            else:
                err_count += 1
    elif isinstance(err_summary, dict) and err_summary:
        for val in err_summary.values():
            if _is_number(val):
                err_count += round(float(val))
            else:
                err_count += 1

    if isinstance(log_info.get("profiling_errors"), int):
        err_count = max(err_count, log_info["profiling_errors"])

    req_count = _extract_int_field(
        raw_payload.get("completed_request_count") or raw_payload.get("request_count")
    )
    if req_count is None and isinstance(log_info.get("profiling_completed"), int):
        req_count = log_info["profiling_completed"]

    total = (req_count or 0) + err_count
    if total > 0:
        return err_count / total
    return 1.0 if err_count > 0 else 0.0


def _detect_client_bottleneck(
    raw_payload: dict[str, Any],
    norm_vals: dict[str, float],
) -> bool:
    if isinstance(raw_payload.get("client_bottleneck_suspected"), bool):
        return raw_payload["client_bottleneck_suspected"]

    metadata = raw_payload.get("metadata")
    if isinstance(metadata, dict) and isinstance(metadata.get("client_bottleneck_suspected"), bool):
        return metadata["client_bottleneck_suspected"]

    for health_key in ("client_health", "client_metrics"):
        health = raw_payload.get(health_key)
        if isinstance(health, dict):
            if health.get("client_bottleneck_suspected") is True:
                return True
            cpu = health.get("host_cpu_pct") or health.get("cpu_utilization_pct")
            if _is_number(cpu) and float(cpu) >= 90.0:
                return True
            lag = health.get("event_loop_lag_ms")
            if _is_number(lag) and float(lag) >= 100.0:
                return True
            backlog = health.get("send_queue_backlog")
            if _is_number(backlog) and float(backlog) > 0:
                return True

    # Check normalized credit_to_start_latency (avg > 500 ms or p99 > 2000 ms).
    if norm_vals.get("credit_to_start_latency", 0.0) > 500.0:
        return True
    c2s_raw = raw_payload.get("credit_to_start_latency")
    if isinstance(c2s_raw, dict) and isinstance(c2s_raw.get("unit"), str):
        p99 = c2s_raw.get("p99")
        if _is_number(p99):
            p99_ms = _convert_value("credit_to_start_latency", float(p99), c2s_raw["unit"])
            if p99_ms > 2000.0:
                return True

    return False


def parse_aiperf_export(
    client_raw_dir: Path,
    *,
    physical_device_count: int,
) -> NormalizedBenchExport:
    """Parse an AIPerf export directory into a hardware-neutral `NormalizedBenchExport`."""
    if (
        not isinstance(physical_device_count, int)
        or isinstance(physical_device_count, bool)
        or physical_device_count <= 0
    ):
        raise ValueError(
            f"physical_device_count must be a positive integer, got {physical_device_count!r}"
        )

    raw_dir = Path(client_raw_dir)
    export_path = _locate_export_json(raw_dir)
    raw_bytes = export_path.read_bytes()
    raw_sha256 = hashlib.sha256(raw_bytes).hexdigest()

    try:
        raw_payload = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AdapterSchemaError(
            "SCHEMA_INVALID_JSON",
            f"Failed to decode JSON export {export_path}: {exc}",
        ) from exc

    tool_version, _envelope_kind = detect_envelope_version(raw_payload)
    norm_vals, unit_map = normalize_metrics_units(raw_payload)

    log_path = _locate_aiperf_log(raw_dir)
    log_info = _parse_aiperf_log(log_path)

    # Four-way drain fields.
    metadata = raw_payload.get("metadata") if isinstance(raw_payload.get("metadata"), dict) else {}
    status_obj = raw_payload.get("status") if isinstance(raw_payload.get("status"), dict) else {}

    if isinstance(raw_payload.get("is_complete"), bool):
        is_complete = raw_payload["is_complete"]
    elif isinstance(status_obj.get("is_complete"), bool):
        is_complete = status_obj["is_complete"]
    elif isinstance(metadata.get("is_complete"), bool):
        is_complete = metadata["is_complete"]
    elif isinstance(log_info.get("is_complete"), bool):
        is_complete = log_info["is_complete"]
    else:
        is_complete = False

    if isinstance(raw_payload.get("was_cancelled"), bool):
        was_cancelled = raw_payload["was_cancelled"]
    elif isinstance(status_obj.get("was_cancelled"), bool):
        was_cancelled = status_obj["was_cancelled"]
    elif isinstance(metadata.get("was_cancelled"), bool):
        was_cancelled = metadata["was_cancelled"]
    else:
        was_cancelled = False
    if log_info.get("was_cancelled") is True:
        was_cancelled = True

    cancelled_candidates: list[int] = []
    for source in (raw_payload, status_obj, metadata):
        c_val = _extract_int_field(source.get("cancelled_request_count"))
        if c_val is not None and c_val >= 0:
            cancelled_candidates.append(c_val)
    if isinstance(log_info.get("profiling_cancelled"), int):
        cancelled_candidates.append(log_info["profiling_cancelled"])
    cancelled_request_count = max(cancelled_candidates) if cancelled_candidates else 0

    in_flight_val: int | None = None
    phase_runner = (
        raw_payload.get("phase_runner") if isinstance(raw_payload.get("phase_runner"), dict) else {}
    )
    for source in (raw_payload, phase_runner, status_obj, metadata):
        for key in ("in_flight_at_exit", "in_flight"):
            cand = _extract_int_field(source.get(key))
            if cand is not None and cand >= 0:
                in_flight_val = cand
                break
        if in_flight_val is not None:
            break
    if in_flight_val is None and isinstance(log_info.get("profiling_in_flight"), int):
        in_flight_val = log_info["profiling_in_flight"]
    in_flight_at_exit = in_flight_val if in_flight_val is not None else 0

    duration_s = _extract_duration_s(raw_payload, norm_vals)
    concurrency = _extract_concurrency(raw_payload, log_info)
    warmup_request_count = _extract_warmup_count(raw_payload, log_info)
    submission_valid = _extract_submission_valid(raw_payload)
    error_rate = _extract_error_rate(raw_payload, norm_vals, log_info)

    # Throughput (prefer output_token_throughput in tok/s).
    total_tok_s = 0.0
    for key in (
        "output_token_throughput",
        "total_tok_s",
        "token_throughput",
        "tok_s",
        "effective_decode_throughput",
        "total_token_throughput",
    ):
        if key in norm_vals:
            total_tok_s = float(norm_vals[key])
            break
    else:
        tot_out = norm_vals.get("total_output_tokens")
        if tot_out is not None and duration_s > 0:
            total_tok_s = tot_out / duration_s

    tok_s_per_unit = total_tok_s / physical_device_count

    # Latencies in canonical milliseconds.
    ttft_ms = 0.0
    for key in ("time_to_first_token", "ttft", "ttft_ms", "time_to_first_output_token"):
        if key in norm_vals:
            ttft_ms = float(norm_vals[key])
            break

    itl_ms = 0.0
    for key in ("inter_token_latency", "itl", "itl_ms", "inter_chunk_latency"):
        if key in norm_vals:
            itl_ms = float(norm_vals[key])
            break

    tpot_ms = 0.0
    tpot_explicit = False
    for key in ("time_per_output_token", "tpot", "tpot_ms"):
        if key in norm_vals:
            tpot_ms = float(norm_vals[key])
            tpot_explicit = True
            break
    else:
        if itl_ms > 0.0:
            tpot_ms = itl_ms
        else:
            otps_user = norm_vals.get("output_token_throughput_per_user", 0.0)
            if otps_user > 0.0:
                tpot_ms = 1000.0 / otps_user

    request_count = _extract_request_count(raw_payload, norm_vals, log_info)
    client_bottleneck_suspected = _detect_client_bottleneck(raw_payload, norm_vals)

    export_metrics: dict[str, float] = {
        "total_tok_s": total_tok_s,
        "tok_s_per_unit": tok_s_per_unit,
        "ttft_ms": ttft_ms,
        "tpot_ms": tpot_ms,
        "itl_ms": itl_ms,
        "duration_s": duration_s,
        "concurrency": float(concurrency),
        "error_rate": error_rate,
        "warmup_request_count": float(warmup_request_count),
    }
    if request_count is not None:
        export_metrics["request_count"] = float(request_count)

    # Populate canonical normalized latency percentiles (in ms) for SLA evaluation.
    _latency_families: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("ttft", ("time_to_first_token", "ttft", "ttft_ms", "time_to_first_output_token")),
        ("itl", ("inter_token_latency", "itl", "itl_ms", "inter_chunk_latency")),
        ("tpot", ("time_per_output_token", "tpot", "tpot_ms")),
        ("request_latency", ("request_latency", "http_req_duration")),
    )
    for fam_name, src_keys in _latency_families:
        if fam_name == "request_latency":
            for sk in src_keys:
                if sk in norm_vals:
                    export_metrics["request_latency_ms"] = float(norm_vals[sk])
                    break
        for pk in _PERCENTILE_KEYS:
            for sk in src_keys:
                cand_k = f"{sk}_{pk}"
                if cand_k in norm_vals:
                    export_metrics[f"{fam_name}_{pk}_ms"] = float(norm_vals[cand_k])
                    break

    # If TPOT itself fell back to ITL, propagate ITL percentiles to TPOT as well.
    if not tpot_explicit and itl_ms > 0.0:
        for pk in _PERCENTILE_KEYS:
            itl_pk = f"itl_{pk}_ms"
            tpot_pk = f"tpot_{pk}_ms"
            if itl_pk in export_metrics and tpot_pk not in export_metrics:
                export_metrics[tpot_pk] = export_metrics[itl_pk]

    # Propagate any remaining normalized latency / throughput / ratio entries.
    for nk, nv in norm_vals.items():
        if nk not in export_metrics and _is_number(nv):
            export_metrics[nk] = float(nv)

    return RichNormalizedBenchExport(
        tool_version=tool_version,
        raw_sha256=raw_sha256,
        duration_s=duration_s,
        concurrency=concurrency,
        warmup_request_count=warmup_request_count,
        submission_valid=submission_valid,
        is_complete=is_complete,
        was_cancelled=was_cancelled,
        cancelled_request_count=cancelled_request_count,
        in_flight_at_exit=in_flight_at_exit,
        total_tok_s=total_tok_s,
        tok_s_per_unit=tok_s_per_unit,
        ttft_ms=ttft_ms,
        tpot_ms=tpot_ms,
        itl_ms=itl_ms,
        error_rate=error_rate,
        client_bottleneck_suspected=client_bottleneck_suspected,
        unit_map=unit_map,
        metrics=export_metrics,
        request_count=request_count,
    )
