#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Generic multi-stream timeline interval union/deduplication and critical-path
  exposed latency breakdown analyzer (compute, memory, exposed comm, idle).
  Also normalizes client raw request timelines by physical device count.

[CLI Flags, Config JSON & Units]
  --input / --input-dir <path>  Input timeline JSON/JSONL or raw export dir.
  --out / --out-json <path>     Output summary JSON path.
  --device-count <int>          Physical device denominator (> 0, optional).
  --trim-head-s <float>         Head trim window in seconds (default 0.0).
  --trim-tail-s <float>         Tail trim window in seconds (default 0.0).
  --run-tag <tag>               Scoped run tag (fallback: RSI_RUN_ID).

[Output Files & Exact Schema]
  <out>: {schema_version, run_tag, unit_map, total_span_ms, active_union_ms,
    compute_ms, memory_ms, comm_exposed_ms, idle_gap_ms,
    ratios{compute,memory,comm_exposed,idle_gap}, physical_device_count,
    valid_request_count, error_request_count, system_throughput_tok_s,
    per_device_throughput_tok_s, timeline_anomalies}

[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  Reads --input read-only. Writes via <out>.<run-tag>.tmp and atomically
  replaces on completion. On SIGTERM/SIGINT, removes only .<run-tag>.tmp
  artifacts and never modifies input files.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
from pathlib import Path
from typing import Any

UNIT_TO_MS: dict[str, float] = {
    "ns": 1e-6,
    "us": 1e-3,
    "ms": 1.0,
    "s": 1e3,
}


def _merge_intervals(intervals: list[tuple[float, float]]) -> list[tuple[float, float]]:
    if not intervals:
        return []
    ordered = sorted((min(a, b), max(a, b)) for a, b in intervals if b > a)
    if not ordered:
        return []
    merged: list[tuple[float, float]] = [ordered[0]]
    for start, end in ordered[1:]:
        prev_s, prev_e = merged[-1]
        if start <= prev_e:
            merged[-1] = (prev_s, max(prev_e, end))
        else:
            merged.append((start, end))
    return merged


def _intervals_len(intervals: list[tuple[float, float]]) -> float:
    return sum(end - start for start, end in intervals)


def _subtract_intervals(
    base: list[tuple[float, float]],
    cover: list[tuple[float, float]],
) -> list[tuple[float, float]]:
    if not base or not cover:
        return list(base)
    result: list[tuple[float, float]] = []
    c_idx = 0
    for b_start, b_end in base:
        cur = b_start
        while c_idx < len(cover) and cover[c_idx][1] <= cur:
            c_idx += 1
        j = c_idx
        while j < len(cover) and cover[j][0] < b_end:
            c_s, c_e = cover[j]
            if c_s > cur:
                result.append((cur, min(c_s, b_end)))
            cur = max(cur, c_e)
            if cur >= b_end:
                break
            j += 1
        if cur < b_end:
            result.append((cur, b_end))
    return result


def _load_records(input_path: Path) -> list[dict[str, Any]]:
    files: list[Path]
    if input_path.is_dir():
        files = sorted(
            p for p in input_path.rglob("*") if p.is_file() and p.suffix in {".jsonl", ".json"}
        )
    elif input_path.is_file():
        files = [input_path]
    else:
        raise FileNotFoundError(f"Input path not found: {input_path}")

    records: list[dict[str, Any]] = []
    for fpath in files:
        if fpath.suffix == ".jsonl":
            with fpath.open("r", encoding="utf-8") as fh:
                for line in fh:
                    s = line.strip()
                    if s:
                        records.append(json.loads(s))
        else:
            payload = json.loads(fpath.read_text(encoding="utf-8"))
            if isinstance(payload, list):
                records.extend(x for x in payload if isinstance(x, dict))
            elif isinstance(payload, dict):
                if isinstance(payload.get("events"), list):
                    records.extend(x for x in payload["events"] if isinstance(x, dict))
                elif isinstance(payload.get("records"), list):
                    records.extend(x for x in payload["records"] if isinstance(x, dict))
                else:
                    records.append(payload)
    return records


def _classify_category(raw: str) -> str:
    low = raw.strip().lower()
    if low in {"compute", "comp", "gemm", "kernel", "attn"}:
        return "compute"
    if low in {"memory", "mem", "memcpy", "h2d", "d2h", "io"}:
        return "memory"
    if low in {"comm", "communication", "allreduce", "allgather", "nccl", "rccl", "rdma"}:
        return "comm"
    return "compute"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generic multi-stream timeline deduplication & breakdown analyzer."
    )
    parser.add_argument(
        "--input",
        "--input-dir",
        dest="input_path",
        type=Path,
        required=True,
        help="Input file or dir.",
    )
    parser.add_argument(
        "--out",
        "--out-json",
        dest="out_json",
        type=Path,
        required=True,
        help="Output summary JSON.",
    )
    parser.add_argument(
        "--device-count", type=int, default=1, help="Physical device count denominator (> 0)."
    )
    parser.add_argument(
        "--trim-head-s", type=float, default=0.0, help="Steady-state head trim (s)."
    )
    parser.add_argument(
        "--trim-tail-s", type=float, default=0.0, help="Steady-state tail trim (s)."
    )
    parser.add_argument("--run-tag", type=str, default=None, help="Scoped run tag.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_tag = args.run_tag or os.environ.get("RSI_RUN_ID") or "timeline_clean"
    if args.device_count <= 0:
        print(json.dumps({"error": "--device-count must be > 0"}), file=sys.stderr)
        return 2

    tmp_path = args.out_json.with_name(f"{args.out_json.name}.{run_tag}.tmp")
    interrupted = [False]

    def _on_signal(_signum: int, _frame: Any) -> None:
        interrupted[0] = True

    prev_term = signal.signal(signal.SIGTERM, _on_signal)
    prev_int = signal.signal(signal.SIGINT, _on_signal)

    try:
        records = _load_records(args.input_path)
        compute_iv: list[tuple[float, float]] = []
        memory_iv: list[tuple[float, float]] = []
        comm_iv: list[tuple[float, float]] = []
        all_iv: list[tuple[float, float]] = []

        valid_reqs = 0
        error_reqs = 0
        total_tokens = 0
        anomalies: list[str] = []

        for rec in records:
            if interrupted[0]:
                if tmp_path.exists():
                    tmp_path.unlink()
                return 130
            unit = str(rec.get("unit") or "ms")
            if unit not in UNIT_TO_MS:
                print(
                    json.dumps({"error_code": "SCHEMA_UNIT_MISSING", "unit": unit}), file=sys.stderr
                )
                return 2
            scale = UNIT_TO_MS[unit]

            if "start" in rec and "end" in rec:
                s_ms = float(rec["start"]) * scale
                e_ms = float(rec["end"]) * scale
            elif "ts" in rec and "dur" in rec:
                s_ms = float(rec["ts"]) * scale
                e_ms = s_ms + float(rec["dur"]) * scale
            else:
                s_ms = e_ms = 0.0

            if e_ms > s_ms:
                cat = _classify_category(str(rec.get("category") or rec.get("lane") or "compute"))
                if cat == "compute":
                    compute_iv.append((s_ms, e_ms))
                elif cat == "memory":
                    memory_iv.append((s_ms, e_ms))
                else:
                    comm_iv.append((s_ms, e_ms))
                all_iv.append((s_ms, e_ms))

            if rec.get("error"):
                error_reqs += 1
            elif "output_tokens" in rec or "completion_tokens" in rec:
                valid_reqs += 1
                total_tokens += int(rec.get("output_tokens") or rec.get("completion_tokens") or 0)

        min_s = min((a for a, _ in all_iv), default=0.0) + args.trim_head_s * 1000.0
        max_e = max((b for _, b in all_iv), default=0.0) - args.trim_tail_s * 1000.0
        if max_e < min_s:
            max_e = min_s
            anomalies.append("trimmed_window_empty")

        def _clip(ivs: list[tuple[float, float]]) -> list[tuple[float, float]]:
            out = []
            for a, b in ivs:
                ca = max(a, min_s)
                cb = min(b, max_e)
                if cb > ca:
                    out.append((ca, cb))
            return out

        m_comp = _merge_intervals(_clip(compute_iv))
        m_mem = _merge_intervals(_clip(memory_iv))
        m_comm = _merge_intervals(_clip(comm_iv))
        m_all = _merge_intervals(m_comp + m_mem + m_comm)

        comp_or_mem = _merge_intervals(m_comp + m_mem)
        exposed_comm = _subtract_intervals(m_comm, comp_or_mem)

        total_span_ms = max(0.0, max_e - min_s)
        active_union_ms = _intervals_len(m_all)
        compute_ms = _intervals_len(m_comp)
        memory_ms = _intervals_len(m_mem)
        comm_exposed_ms = _intervals_len(exposed_comm)
        idle_gap_ms = max(0.0, total_span_ms - active_union_ms)

        denom = total_span_ms if total_span_ms > 0 else 1.0
        span_s = total_span_ms / 1000.0
        sys_tps = (total_tokens / span_s) if span_s > 0 else 0.0
        per_dev_tps = sys_tps / float(args.device_count)

        summary = {
            "schema_version": "v3",
            "run_tag": run_tag,
            "unit_map": {
                "total_span_ms": "ms",
                "active_union_ms": "ms",
                "compute_ms": "ms",
                "memory_ms": "ms",
                "comm_exposed_ms": "ms",
                "idle_gap_ms": "ms",
                "system_throughput_tok_s": "tok/s",
                "per_device_throughput_tok_s": "tok/s",
            },
            "total_span_ms": round(total_span_ms, 6),
            "active_union_ms": round(active_union_ms, 6),
            "compute_ms": round(compute_ms, 6),
            "memory_ms": round(memory_ms, 6),
            "comm_exposed_ms": round(comm_exposed_ms, 6),
            "idle_gap_ms": round(idle_gap_ms, 6),
            "ratios": {
                "compute": round(compute_ms / denom, 6),
                "memory": round(memory_ms / denom, 6),
                "comm_exposed": round(comm_exposed_ms / denom, 6),
                "idle_gap": round(idle_gap_ms / denom, 6),
            },
            "physical_device_count": args.device_count,
            "valid_request_count": valid_reqs,
            "error_request_count": error_reqs,
            "system_throughput_tok_s": round(sys_tps, 6),
            "per_device_throughput_tok_s": round(per_dev_tps, 6),
            "timeline_anomalies": anomalies,
        }

        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        tmp_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp_path, args.out_json)
        return 0
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)


if __name__ == "__main__":
    raise SystemExit(main())
