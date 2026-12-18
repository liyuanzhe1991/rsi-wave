#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Offline trace analyzer & replay generator with server observations and cold prefix estimates (nested AIPerf & flat JSONL).
[CLI Flags, Config JSON & Units]
  --trace / --time-unit <ns|us|ms|s|auto> / --block-size (>0) / --scale / --max-requests / --out (--out-json) / --emit-replay-jsonl / --run-tag
[Output Files & Exact Schema]
  <out>: {schema_version, source_trace_sha256, detected_time_unit, normalized_duration_s, block_size, total_requests,
    input_len_quantiles, output_len_quantiles, reference_cache, cold_cache_estimate, boundary_notes}
[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  Streams --trace read-only; atomically replaces via .<run-tag>.tmp; cleans only .<run-tag>.tmp on SIGTERM/SIGINT.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import sys
from pathlib import Path
from typing import Any

UNIT_TO_SECONDS = {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1.0}
_IN_K = ("input_tokens", "input_length", "prompt_tokens", "num_input_tokens", "isl")
_OUT_K = ("output_tokens", "output_length", "completion_tokens", "num_output_tokens", "osl")
_M_OUT_K = ("output_sequence_length", "output_token_count", "usage_completion_tokens")
_SKIP_K = ("was_cancelled", "cancelled", "is_cancelled", "was_canceled", "canceled")
_ERR_K = ("context_overflow_skip", "has_error", "is_error", "failed")
_OK_STATUS = frozenset({"ok", "success", "succeeded", "complete", "completed"})
_REPLAY_K = ("request_id", "arrival_offset_s", "input_tokens", "output_tokens", "session_id")


class _TraceError(Exception):
    def __init__(self, idx: int, **kw: Any) -> None:
        self.payload = {"record_index": idx, **kw}


def _quantiles(vals: list[int]) -> dict[str, float]:
    if not vals:
        return {"p50": 0.0, "p90": 0.0, "p99": 0.0, "max": 0.0}
    s, n = sorted(vals), len(vals)
    out = {"max": float(s[-1])}
    for k, q in (("p50", 0.50), ("p90", 0.90), ("p99", 0.99)):
        pos, lo = q * (n - 1), int(q * (n - 1))
        out[k] = round(s[lo] + (s[min(n - 1, lo + 1)] - s[lo]) * (pos - lo), 3)
    return out


def _pick(sources: tuple[dict[str, Any], ...], keys: tuple[str, ...]) -> Any:
    return next((s[k] for k in keys for s in sources if s.get(k) is not None), None)


def _resolve_sid(srcs: tuple[dict[str, Any], ...]) -> str | None:
    for k in ("session_id", "conversation_id", "chat_id"):
        for v in (s.get(k) for s in srcs):
            if (isinstance(v, str) and v.strip()) or type(v) is int:
                return v.strip() if isinstance(v, str) else str(v)
    sn = _pick(srcs, ("session_num",))
    ok = type(sn) is int or (isinstance(sn, str) and bool(sn.strip()))
    return f"session_{sn.strip() if isinstance(sn, str) else sn}" if ok else None


def _request_phase(rec: Any, idx: int) -> str | None:
    if not isinstance(rec, dict) or "aiperf_version" in rec:
        raise _TraceError(idx, error="invalid per-request trace record")
    meta = rec.get("metadata")
    sources = (meta, rec) if isinstance(meta, dict) else (rec,)
    phases = set()
    for s in sources:
        st = s.get("status")
        if s.get("cancellation_time_ns") is not None:
            return None
        if isinstance(st, str) and st.strip().lower() not in _OK_STATUS:
            return None
        if s.get("error") not in (None, False, "") or any(s.get(k) for k in _SKIP_K + _ERR_K):
            return None
        if (ph := _pick((s,), ("benchmark_phase", "phase_kind", "phase"))) is not None:
            phases.add(str(ph).strip().lower())
    if not phases:
        return "profiling"
    return phases.pop() if len(phases) == 1 else None


def _cache_summary(prompt_tokens: int, misses: list[int]) -> dict[str, Any]:
    miss_tokens = sum(misses)
    hits = prompt_tokens - miss_tokens
    return {
        "input_tokens": prompt_tokens,
        "hit_tokens": hits,
        "miss_tokens": miss_tokens,
        "hit_rate": hits / prompt_tokens if prompt_tokens else None,
        "uncached_miss_len_quantiles": _quantiles(misses),
    }


def _usage_tokens(metrics: dict[str, Any], key: str) -> int | None:
    metric = metrics.get(key)
    if isinstance(metric, dict) and metric.get("unit") == "tokens":
        value = metric.get("value")
        if type(value) is int and value >= 0:
            return value
    return None


def _walk_radix(root: dict[Any, Any], blocks: list[Any], extra_output_blocks: list[Any]) -> int:
    """Walk and insert prefix blocks in O(total blocks); return matched prefix block count."""
    node, hits, match = root, 0, True
    for key in blocks:
        nxt = node.get(key) if match else None
        if nxt is not None:
            node, hits = nxt, hits + 1
        else:
            match = False
            node = node.setdefault(key, {})
    for key in extra_output_blocks:
        node = node.setdefault(key, {})
    return hits


def _parse_record(
    rec: dict[str, Any], idx: int, tu: str, bs: int, scale: float, base_ns: list[int | None]
) -> tuple[str, float, int, int, list[Any], list[Any], str | None, str, bool]:
    meta, metrics = rec.get("metadata"), rec.get("metrics")
    is_n = isinstance(meta, dict) and isinstance(metrics, dict)
    if is_n:
        srcs: tuple[dict[str, Any], ...] = (rec, meta)
        start_ns = meta.get("request_start_ns")
        rec_u = "ns" if (start_ns is not None or tu == "auto") else None
        v_in = _pick((metrics,), ("input_sequence_length", "usage_prompt_tokens"))
        v_out = _pick((metrics,), _M_OUT_K)
        raw_in = v_in.get("value") if isinstance(v_in, dict) else v_in
        raw_in = _pick((rec,), _IN_K) if raw_in is None else raw_in
        raw_out = v_out.get("value") if isinstance(v_out, dict) else v_out
    else:
        srcs, start_ns = (rec,), None
        rec_u = _pick(srcs, ("unit", "time_unit"))
        raw_in, raw_out = _pick(srcs, _IN_K), _pick(srcs, _OUT_K)
    valid_u = isinstance(rec_u, str) and rec_u in UNIT_TO_SECONDS
    if (tu == "auto" or rec_u is not None) and not valid_u:
        kw = {"unit": rec_u} if rec_u is not None else {}
        raise _TraceError(idx, error_code="SCHEMA_UNIT_MISSING", **kw)
    if tu != "auto" and valid_u and rec_u != tu:
        raise _TraceError(idx, error_code="TIME_UNIT_CONFLICT", expected=tu, found=rec_u)
    u_use = rec_u if valid_u else tu
    if is_n and start_ns is not None:
        base_ns[0] = int(start_ns) if base_ns[0] is None else base_ns[0]
        off_s = (int(start_ns) - base_ns[0]) * 1e-9 * scale
    elif is_n:
        off_s = 0.0
    else:
        raw_t = _pick(srcs, ("arrival_offset", "timestamp", "arrival_time"))
        off_s = (float(raw_t) if raw_t is not None else 0.0) * UNIT_TO_SECONDS[u_use] * scale
    hids = v if isinstance((v := _pick(srcs, ("block_hashes", "hash_ids"))), list) else []
    tids = v if isinstance((v := _pick(srcs, ("prompt_token_ids",))), list) else []
    if is_n and raw_in is None and not tids and not hids:
        raise _TraceError(idx, error="missing input_sequence_length")
    in_len = int(raw_in) if raw_in is not None else (len(tids) or len(hids) * bs)
    out_len = int(raw_out) if raw_out is not None else 0
    if in_len < 0 or out_len < 0:
        raise _TraceError(idx, error="negative token length")
    sid = _resolve_sid(srcs)
    req_id = f"req_{idx}" if (r := _pick(srcs, ("request_id", "x_request_id"))) is None else str(r)
    full, blocks, extra = in_len // bs, [], []
    if hids:
        blocks = [("h", str(h)) for h in hids[:full]]
    elif tids:
        end = (min(len(tids), full * bs) // bs) * bs
        blocks = [("t", tuple(tids[i : i + bs])) for i in range(0, end, bs)]
    elif sid is not None:
        blocks = [("s", sid, b) for b in range(full)]
        extra = [("s", sid, b) for b in range(full, (in_len + out_len) // bs)] if out_len else []
    return u_use, off_s, in_len, out_len, blocks, extra, sid, req_id, is_n


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Generic O(L) offline trace & prefix reuse analyzer.")
    p.add_argument("--trace", type=Path, required=True)
    p.add_argument("--time-unit", choices=("ns", "us", "ms", "s", "auto"), required=True)
    p.add_argument("--block-size", type=int, required=True)
    p.add_argument("--scale", type=float, default=1.0)
    p.add_argument("--max-requests", type=int)
    p.add_argument("--out", "--out-json", dest="out_json", type=Path, required=True)
    p.add_argument("--emit-replay-jsonl", type=Path)
    p.add_argument("--run-tag")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_tag = args.run_tag or os.environ.get("RSI_RUN_ID") or "trace_replay"
    if args.block_size <= 0 or not (0 < args.scale < float("inf")) or not args.trace.is_file():
        print(json.dumps({"error": "invalid --block-size, --scale, or --trace"}), file=sys.stderr)
        return 2

    dsts = [p for p in (args.out_json, args.emit_replay_jsonl) if p]
    outputs = [(p, p.with_name(f"{p.name}.{run_tag}.tmp")) for p in dsts]
    interrupted = [False]
    prev_term = signal.signal(signal.SIGTERM, lambda _s, _f: interrupted.__setitem__(0, True))
    prev_int = signal.signal(signal.SIGINT, lambda _s, _f: interrupted.__setitem__(0, True))
    tu, bs, scale = args.time_unit, args.block_size, args.scale

    try:
        detected, radix, base_ns = (None if tu == "auto" else tu), {}, [None]
        in_lens, out_lens, miss_lens, replay = [], [], [], []
        min_s, max_s = None, None
        warmup, observed_input, observed_misses = 0, 0, []
        with args.trace.open("rb") as fbin:
            trace_sha = hashlib.file_digest(fbin, "sha256").hexdigest()
        with args.trace.open("r", encoding="utf-8") as fh:
            for idx, line in enumerate(fh):
                if interrupted[0]:
                    return 130
                if args.max_requests is not None and len(in_lens) >= args.max_requests:
                    break
                if not line.strip():
                    continue
                rec = json.loads(line)
                phase = _request_phase(rec, idx)
                if phase == "warmup":
                    warmup += 1
                if phase != "profiling":
                    continue
                parsed = _parse_record(rec, idx, tu, bs, scale, base_ns)
                u_use, off_s, in_len, out_len, blocks, extra, sid, req_id, is_n = parsed
                if is_n:
                    prompt = _usage_tokens(rec["metrics"], "usage_prompt_tokens")
                    cached = _usage_tokens(rec["metrics"], "usage_prompt_cache_read_tokens")
                    if prompt is not None and cached is not None and cached <= prompt:
                        observed_input += prompt
                        observed_misses.append(prompt - cached)
                detected = detected or u_use
                min_s = off_s if min_s is None else min(min_s, off_s)
                max_s = off_s if max_s is None else max(max_s, off_s)
                hit_tok = min(in_len, _walk_radix(radix, blocks, extra) * bs)
                in_lens.append(in_len)
                out_lens.append(out_len)
                miss_lens.append(max(0, in_len - hit_tok))
                if args.emit_replay_jsonl is not None:
                    replay.append((is_n, off_s, req_id, in_len, out_len, sid))
        dur_s = (max_s - min_s) if (min_s is not None and max_s is not None) else 0.0
        # A partial set of usage counters is not a measurement of the trace's hit rate.
        reference = {
            "warmup_request_count": warmup,
            "observed_requests": len(observed_misses),
            "hit_rate": None,
        }
        if observed_misses and len(observed_misses) == len(in_lens):
            reference.update(_cache_summary(observed_input, observed_misses))
        summary = {
            "schema_version": "rsi.workload_replay.v1",
            "source_trace_sha256": trace_sha,
            "detected_time_unit": detected or tu,
            "normalized_duration_s": round(dur_s, 6),
            "block_size": bs,
            "total_requests": len(in_lens),
            "input_len_quantiles": _quantiles(in_lens),
            "output_len_quantiles": _quantiles(out_lens),
            "reference_cache": reference,
            "cold_cache_estimate": _cache_summary(sum(in_lens), miss_lens),
            "boundary_notes": (
                "Reference usage describes only the recorded profiling requests. Cold replay "
                "excludes warmup, assumes sequential reuse without eviction, and infers prefixes "
                "from session lengths when block hashes and token IDs are absent. Neither rate "
                "bounds or measures a new run."
            ),
        }
        rl: list[str] = []
        for isn, t, rid, il, ol, sid in replay:
            off = round(t - (min_s or 0.0) if isn else t, 9)
            rl.append(json.dumps(dict(zip(_REPLAY_K, (rid, off, il, ol, sid), strict=True))) + "\n")
        payloads = (json.dumps(summary, indent=2) + "\n", "".join(rl))
        for (dst, tmp), text in zip(outputs, payloads, strict=False):
            dst.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_text(text, encoding="utf-8")
            os.replace(tmp, dst)
        return 0
    except _TraceError as exc:
        print(json.dumps(exc.payload), file=sys.stderr)
        return 2
    finally:
        for _, tmp in outputs:
            tmp.unlink(missing_ok=True)
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)


if __name__ == "__main__":
    raise SystemExit(main())
