#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Generic multi-stream timeline interval union, exposed latency breakdown, and TTFT/TPOT/ITL quantiles.
[CLI Flags, Config JSON & Units]
  --input (--input-dir) / --out (--out-json) / --device-count (>0) / --trim-head-s / --trim-tail-s (s) / --run-tag
[Output Files & Exact Schema]
  <out>: {schema_version, run_tag, unit_map, total_span_ms, active_union_ms, compute_ms, memory_ms, comm_exposed_ms,
    idle_gap_ms, ratios{compute,memory,comm_exposed,idle_gap}, physical_device_count, valid_request_count,
    error_request_count, system_throughput_tok_s, per_device_throughput_tok_s, latency_quantiles_ms{ttft_ms,tpot_ms,itl_ms}, timeline_anomalies}
[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  Reads --input read-only; atomically replaces via <out>.<run-tag>.tmp; cleans only .<run-tag>.tmp on SIGTERM/SIGINT.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import signal
import sys
from pathlib import Path
from typing import Any

Interval = tuple[float, float]
UNIT_TO_MS = {"ns": 1e-6, "us": 1e-3, "ms": 1.0, "s": 1e3}
_MEM_CATS = frozenset({"memory", "mem", "memcpy", "h2d", "d2h", "io"})
_COMM_CATS = frozenset({"comm", "communication", "allreduce", "allgather", "nccl", "rccl", "rdma"})
_LAT_SPECS = (
    ("ttft_ms", "ttft", "time_to_first_token"),
    ("tpot_ms", "tpot", "time_per_output_token"),
    ("itl_ms", "itl", "inter_token_latency"),
)


def _merge(ivs: list[Interval]) -> list[Interval]:
    merged: list[Interval] = []
    for s, e in sorted((min(a, b), max(a, b)) for a, b in ivs if b > a):
        if merged and s <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        else:
            merged.append((s, e))
    return merged


def _subtract(base: list[Interval], cover: list[Interval]) -> list[Interval]:
    out: list[Interval] = []
    ci = 0
    for b_s, b_e in base:
        cur = b_s
        while ci < len(cover) and cover[ci][1] <= cur:
            ci += 1
        j = ci
        while j < len(cover) and cover[j][0] < b_e and cur < b_e:
            if cover[j][0] > cur:
                out.append((cur, min(cover[j][0], b_e)))
            cur, j = max(cur, cover[j][1]), j + 1
        if cur < b_e:
            out.append((cur, b_e))
    return out


def _quantiles_ms(vals: list[float]) -> dict[str, float] | None:
    if not vals:
        return None
    s, n = sorted(vals), len(vals)
    out = {"max": round(s[-1], 6)}
    for k, q in (("p50", 0.50), ("p90", 0.90), ("p99", 0.99)):
        pos = q * (n - 1)
        lo = int(pos)
        out[k] = round(s[lo] + (s[min(n - 1, lo + 1)] - s[lo]) * (pos - lo), 6)
    return out


def _load_records(input_path: Path) -> list[tuple[dict[str, Any], Any]]:
    if input_path.is_dir():
        exts = {".jsonl", ".json"}
        files = sorted(p for p in input_path.rglob("*") if p.is_file() and p.suffix in exts)
    elif input_path.is_file():
        files = [input_path]
    else:
        raise FileNotFoundError(f"Input path not found: {input_path}")
    out: list[tuple[dict[str, Any], Any]] = []
    for fp in files:
        if fp.suffix == ".jsonl":
            for ln in fp.read_text(encoding="utf-8").splitlines():
                if ln.strip() and isinstance((o := json.loads(ln)), dict):
                    out.append((o, None))
            continue
        doc = json.loads(fp.read_text(encoding="utf-8"))
        if isinstance(doc, list):
            out.extend((x, None) for x in doc if isinstance(x, dict))
        elif isinstance(doc, dict):
            tu = doc.get("unit", doc.get("time_unit"))
            ev = doc.get("events") if isinstance(doc.get("events"), list) else doc.get("records")
            seq = ev if isinstance(ev, list) else [doc]
            out.extend((x, tu) for x in seq if isinstance(x, dict))
    return out


def _collect_latencies(rec: dict[str, Any], scale: float, bucket: dict[str, list[float]]) -> None:
    for out_k, base, alias in _LAT_SPECS:
        cands = [(f"{base}_{u}", m) for u, m in UNIT_TO_MS.items()]
        for field, mult in (*cands, (base, scale), (alias, scale)):
            if (raw := rec.get(field)) is None:
                continue
            vals = raw if isinstance(raw, list) else [raw]
            bucket[out_k].extend(
                float(v) * mult
                for v in vals
                if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
            )
            break


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Generic multi-stream timeline & latency analyzer.")
    p.add_argument("--input", "--input-dir", dest="input_path", type=Path, required=True)
    p.add_argument("--out", "--out-json", dest="out_json", type=Path, required=True)
    p.add_argument("--device-count", type=int, default=1)
    p.add_argument("--trim-head-s", type=float, default=0.0)
    p.add_argument("--trim-tail-s", type=float, default=0.0)
    p.add_argument("--run-tag")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_tag = args.run_tag or os.environ.get("RSI_RUN_ID") or "timeline_clean"
    if args.device_count <= 0:
        print(json.dumps({"error": "--device-count must be > 0"}), file=sys.stderr)
        return 2

    tmp_path = args.out_json.with_name(f"{args.out_json.name}.{run_tag}.tmp")
    interrupted = [False]
    prev_term = signal.signal(signal.SIGTERM, lambda _s, _f: interrupted.__setitem__(0, True))
    prev_int = signal.signal(signal.SIGINT, lambda _s, _f: interrupted.__setitem__(0, True))

    try:
        ivs: dict[str, list[Interval]] = {"compute": [], "memory": [], "comm": []}
        lats: dict[str, list[float]] = {"ttft_ms": [], "tpot_ms": [], "itl_ms": []}
        valid_reqs = error_reqs = total_tokens = 0
        anomalies: list[str] = []
        for idx, (rec, top_u) in enumerate(_load_records(args.input_path)):
            if interrupted[0]:
                tmp_path.unlink(missing_ok=True)
                return 130
            u = rec.get("unit", rec.get("time_unit", top_u))
            if not isinstance(u, str) or u not in UNIT_TO_MS:
                err = {"error_code": "SCHEMA_UNIT_MISSING", "unit": u, "record_index": idx}
                print(json.dumps(err), file=sys.stderr)
                return 2
            sc = UNIT_TO_MS[u]
            if "start" in rec and "end" in rec:
                s_ms, e_ms = float(rec["start"]) * sc, float(rec["end"]) * sc
            elif "ts" in rec and "dur" in rec:
                s_ms, e_ms = float(rec["ts"]) * sc, (float(rec["ts"]) + float(rec["dur"])) * sc
            else:
                s_ms = e_ms = 0.0
            if e_ms > s_ms:
                rc = str(rec.get("category") or rec.get("lane") or "compute").strip().lower()
                cat = "memory" if rc in _MEM_CATS else ("comm" if rc in _COMM_CATS else "compute")
                ivs[cat].append((s_ms, e_ms))
            _collect_latencies(rec, sc, lats)
            if rec.get("error"):
                error_reqs += 1
            elif "output_tokens" in rec or "completion_tokens" in rec:
                valid_reqs += 1
                total_tokens += int(rec.get("output_tokens") or rec.get("completion_tokens") or 0)

        all_iv = ivs["compute"] + ivs["memory"] + ivs["comm"]
        min_s = min((a for a, _ in all_iv), default=0.0) + args.trim_head_s * 1000.0
        max_e = max((b for _, b in all_iv), default=0.0) - args.trim_tail_s * 1000.0
        if max_e < min_s:
            max_e = min_s
            anomalies.append("trimmed_window_empty")
        m = {
            k: _merge(
                [(max(a, min_s), min(b, max_e)) for a, b in seq if min(b, max_e) > max(a, min_s)]
            )
            for k, seq in ivs.items()
        }
        m_all = _merge(m["compute"] + m["memory"] + m["comm"])
        exposed = _subtract(m["comm"], _merge(m["compute"] + m["memory"]))
        span_ms = max(0.0, max_e - min_s)
        act_ms, comp_ms, mem_ms, comm_ms = (
            sum(b - a for a, b in seq) for seq in (m_all, m["compute"], m["memory"], exposed)
        )
        idle_ms, denom = max(0.0, span_ms - act_ms), span_ms if span_ms > 0 else 1.0
        sys_tps = (total_tokens / (span_ms / 1000.0)) if span_ms > 0 else 0.0
        parts = {"compute": comp_ms, "memory": mem_ms, "comm_exposed": comm_ms, "idle_gap": idle_ms}
        summary: dict[str, Any] = {
            "schema_version": "v3",
            "run_tag": run_tag,
            "unit_map": {},
            "total_span_ms": round(span_ms, 6),
            "active_union_ms": round(act_ms, 6),
            **{f"{k}_ms": round(v, 6) for k, v in parts.items()},
            "ratios": {k: round(v / denom, 6) for k, v in parts.items()},
            "physical_device_count": args.device_count,
            "valid_request_count": valid_reqs,
            "error_request_count": error_reqs,
            "system_throughput_tok_s": round(sys_tps, 6),
            "per_device_throughput_tok_s": round(sys_tps / float(args.device_count), 6),
            "latency_quantiles_ms": {k: _quantiles_ms(v) for k, v in lats.items()},
            "timeline_anomalies": anomalies,
        }
        summary["unit_map"] = {
            **{k: "ms" for k in summary if k.endswith("_ms")},
            "system_throughput_tok_s": "tok/s",
            "per_device_throughput_tok_s": "tok/s",
        }
        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        tmp_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp_path, args.out_json)
        return 0
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)


if __name__ == "__main__":
    raise SystemExit(main())
