#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Generic offline trace JSONL analyzer and controlled replay generator.
  Validates explicit time units and computes block-aligned prefix cache
  reuse upper bounds under an infinite-capacity assumption.

[CLI Flags, Config JSON & Units]
  --trace <path>               Input trace JSONL path (read-only).
  --time-unit <ns|us|ms|s|auto>  Required timestamp unit (auto reads record unit).
  --block-size <int>           KV prefix cache block size in tokens (> 0).
  --scale <float>              Arrival time scale factor (default 1.0).
  --max-requests <int>         Optional truncation limit for preview.
  --out / --out-json <path>    Output workload_replay.json path.
  --emit-replay-jsonl <path>   Optional normalized replay JSONL output.
  --run-tag <tag>              Scoped run tag (fallback: RSI_RUN_ID).

[Output Files & Exact Schema]
  <out>: {schema_version, source_trace_sha256, detected_time_unit,
    normalized_duration_s, block_size, total_requests,
    input_len_quantiles{p50,p90,p99,max}, output_len_quantiles{p50,p90,p99,max},
    uncached_miss_len_quantiles{p50,p90,p99,max},
    block_aligned_prefix_hit_upper_bound, infinite_cache_reuse_upper_bound,
    boundary_notes}

[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  Streams --trace read-only. Writes outputs via <path>.<run-tag>.tmp and
  atomically replaces on completion. On SIGTERM/SIGINT, removes only
  .<run-tag>.tmp files without touching source trace or target outputs.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import signal
import sys
from pathlib import Path
from typing import Any

UNIT_TO_SECONDS: dict[str, float] = {
    "ns": 1e-9,
    "us": 1e-6,
    "ms": 1e-3,
    "s": 1.0,
}


def _quantile(sorted_vals: list[int], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    pos = q * (len(sorted_vals) - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(sorted_vals[lo])
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def _quantiles_dict(vals: list[int]) -> dict[str, float]:
    s = sorted(vals)
    return {
        "p50": round(_quantile(s, 0.50), 3),
        "p90": round(_quantile(s, 0.90), 3),
        "p99": round(_quantile(s, 0.99), 3),
        "max": float(s[-1]) if s else 0.0,
    }


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generic offline trace analyzer & prefix reuse upper-bound estimator."
    )
    parser.add_argument("--trace", type=Path, required=True, help="Input trace JSONL path.")
    parser.add_argument(
        "--time-unit",
        choices=("ns", "us", "ms", "s", "auto"),
        required=True,
        help="Timestamp physical unit (ns|us|ms|s|auto).",
    )
    parser.add_argument(
        "--block-size", type=int, required=True, help="Cache block size in tokens (> 0)."
    )
    parser.add_argument("--scale", type=float, default=1.0, help="Time-axis scale factor.")
    parser.add_argument(
        "--max-requests", type=int, default=None, help="Optional max request count."
    )
    parser.add_argument(
        "--out", "--out-json", dest="out_json", type=Path, required=True, help="Output JSON path."
    )
    parser.add_argument(
        "--emit-replay-jsonl", type=Path, default=None, help="Optional normalized replay JSONL."
    )
    parser.add_argument("--run-tag", type=str, default=None, help="Scoped run tag.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_tag = args.run_tag or os.environ.get("RSI_RUN_ID") or "trace_replay"

    if args.block_size <= 0:
        print(json.dumps({"error": "--block-size must be > 0"}), file=sys.stderr)
        return 2
    if not args.trace.is_file():
        print(json.dumps({"error": f"Trace file not found: {args.trace}"}), file=sys.stderr)
        return 2

    tmp_files: list[Path] = []
    out_tmp = args.out_json.with_name(f"{args.out_json.name}.{run_tag}.tmp")
    tmp_files.append(out_tmp)
    replay_tmp = (
        args.emit_replay_jsonl.with_name(f"{args.emit_replay_jsonl.name}.{run_tag}.tmp")
        if args.emit_replay_jsonl is not None
        else None
    )
    if replay_tmp is not None:
        tmp_files.append(replay_tmp)

    def _cleanup_tmps() -> None:
        for p in tmp_files:
            try:
                if p.exists():
                    p.unlink()
            except OSError:
                pass

    interrupted = [False]

    def _on_signal(_signum: int, _frame: Any) -> None:
        interrupted[0] = True

    prev_term = signal.signal(signal.SIGTERM, _on_signal)
    prev_int = signal.signal(signal.SIGINT, _on_signal)

    try:
        detected_unit: str | None = None if args.time_unit == "auto" else args.time_unit
        seen_blocks: set[tuple[int, ...]] = set()
        input_lens: list[int] = []
        output_lens: list[int] = []
        miss_lens: list[int] = []
        total_input_tokens = 0
        total_hit_tokens = 0
        min_offset_s: float | None = None
        max_offset_s: float | None = None
        replay_lines: list[str] = []

        with args.trace.open("r", encoding="utf-8") as fh:
            for idx, line in enumerate(fh):
                if interrupted[0]:
                    _cleanup_tmps()
                    return 130
                if args.max_requests is not None and idx >= args.max_requests:
                    break
                stripped = line.strip()
                if not stripped:
                    continue
                rec = json.loads(stripped)
                rec_unit = rec.get("unit")
                if args.time_unit == "auto":
                    if rec_unit not in UNIT_TO_SECONDS:
                        print(
                            json.dumps({"error_code": "SCHEMA_UNIT_MISSING", "record_index": idx}),
                            file=sys.stderr,
                        )
                        return 2
                    if detected_unit is None:
                        detected_unit = str(rec_unit)
                unit_use = str(rec_unit) if rec_unit in UNIT_TO_SECONDS else str(detected_unit)
                offset_s = (
                    float(rec.get("arrival_offset", 0.0)) * UNIT_TO_SECONDS[unit_use] * args.scale
                )
                min_offset_s = offset_s if min_offset_s is None else min(min_offset_s, offset_s)
                max_offset_s = offset_s if max_offset_s is None else max(max_offset_s, offset_s)

                token_ids = rec.get("prompt_token_ids") or []
                in_len = int(rec.get("input_tokens", len(token_ids)))
                out_len = int(rec.get("output_tokens", 0))
                input_lens.append(in_len)
                output_lens.append(out_len)
                total_input_tokens += in_len

                hit_tokens = 0
                if isinstance(token_ids, list) and len(token_ids) >= args.block_size:
                    num_full_blocks = len(token_ids) // args.block_size
                    for b_idx in range(num_full_blocks):
                        blk = tuple(token_ids[: (b_idx + 1) * args.block_size])
                        if blk in seen_blocks:
                            hit_tokens += args.block_size
                        else:
                            seen_blocks.add(blk)
                miss_len = max(0, in_len - hit_tokens)
                miss_lens.append(miss_len)
                total_hit_tokens += hit_tokens

                if replay_tmp is not None:
                    replay_lines.append(
                        json.dumps(
                            {
                                "request_id": rec.get("request_id", f"req_{idx}"),
                                "arrival_offset_s": round(offset_s, 9),
                                "input_tokens": in_len,
                                "output_tokens": out_len,
                                "session_id": rec.get("session_id"),
                            }
                        )
                        + "\n"
                    )

        duration_s = (
            (max_offset_s - min_offset_s)
            if (min_offset_s is not None and max_offset_s is not None)
            else 0.0
        )
        hit_ub = (total_hit_tokens / total_input_tokens) if total_input_tokens > 0 else 0.0

        summary = {
            "schema_version": "v3",
            "source_trace_sha256": _sha256_file(args.trace),
            "detected_time_unit": detected_unit or args.time_unit,
            "normalized_duration_s": round(duration_s, 6),
            "block_size": args.block_size,
            "total_requests": len(input_lens),
            "input_len_quantiles": _quantiles_dict(input_lens),
            "output_len_quantiles": _quantiles_dict(output_lens),
            "uncached_miss_len_quantiles": _quantiles_dict(miss_lens),
            "block_aligned_prefix_hit_upper_bound": round(hit_ub, 6),
            "infinite_cache_reuse_upper_bound": round(hit_ub, 6),
            "boundary_notes": (
                "Offline infinite-capacity KV prefix reuse upper bound assuming zero eviction "
                "and ideal block alignment; online capacity-constrained hit rate is strictly lower."
            ),
        }

        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        out_tmp.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        os.replace(out_tmp, args.out_json)

        if replay_tmp is not None and args.emit_replay_jsonl is not None:
            args.emit_replay_jsonl.parent.mkdir(parents=True, exist_ok=True)
            replay_tmp.write_text("".join(replay_lines), encoding="utf-8")
            os.replace(replay_tmp, args.emit_replay_jsonl)
        return 0
    except Exception:
        _cleanup_tmps()
        raise
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)


if __name__ == "__main__":
    raise SystemExit(main())
