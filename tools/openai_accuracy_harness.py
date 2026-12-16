#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Generic OpenAI-compatible HTTP/SSE or offline JSONL accuracy, zlib
  repetition, and natural-termination tau evaluator. Zero hardcoded
  hardware, model, engine, hostname, or case constants.

[CLI Flags, Config JSON & Units]
  --subset-lock <path>     Subset lock JSON or dataset JSONL path.
  --dataset <path>         Read-only evaluation dataset JSONL path.
  --endpoint <url>         OpenAI-compatible base/completions URL.
  --candidates-jsonl <p>   Offline candidate responses JSONL (optional).
  --baseline-jsonl <p>     Paired baseline JSONL (optional for S1 base gen).
  --model <str>            Model identifier for HTTP requests (no default).
  --mode <min|full|pixelwise_exact|sampled_eval>  Evaluation mode.
  --ignore-eos <true|false>  Whether ignore_eos is enabled (default false).
  --min-decode-tokens <int>  Minimum valid decode tokens (default 2).
  --out-jsonl <path>       Per-question output JSONL path.
  --out-summary <path>     Summary JSON path.

[Output Files & Exact Schema]
  <out-jsonl>: {question_id, correct, response_text, raw_token_ids,
    decode_tokens, finish_reason, ignore_eos, zlib_ratio, is_repetition,
    accepted_tokens_per_step, latency_ms, error}
  <out-summary>: {schema_version, run_tag, mode, ignore_eos, total_questions,
    paired_questions, base_correct, candidate_correct, relative_acc_ratio,
    long_context_total, long_context_net_loss, zlib_new_repetitions,
    zlib_total_repetitions, zlib_total_ratio, min_decode_tokens_observed,
    natural_tau_measured, natural_tau_mean, pixelwise_mismatches,
    is_complete, was_cancelled}

[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  On SIGTERM/SIGINT: halts new dispatches, drains in-flight HTTP futures,
  atomically writes partial results (is_complete=false, was_cancelled=true)
  via .<run-tag>.tmp files, and never mutates read-only inputs.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import sys
import time
import urllib.error
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

EXIT_G14 = 13


def _parse_bool(val: str | bool) -> bool:
    if isinstance(val, bool):
        return val
    low = str(val).strip().lower()
    if low in {"1", "true", "yes", "y"}:
        return True
    if low in {"0", "false", "no", "n"}:
        return False
    raise argparse.ArgumentTypeError(f"Invalid boolean value: {val!r}")


def _atomic_write_text(path: Path, text: str, run_tag: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.{run_tag}.tmp")
    tmp_path.write_text(text, encoding="utf-8")
    os.replace(tmp_path, path)


def _compute_zlib_ratio(text: str) -> float:
    raw = text.encode("utf-8")
    if not raw:
        return 1.0
    compressed = zlib.compress(raw)
    return len(compressed) / float(len(raw))


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if stripped:
                rows.append(json.loads(stripped))
    return rows


def _attach_gold_labels(
    questions: list[dict[str, Any]], gold_labels: dict[str, Any]
) -> list[dict[str, Any]]:
    if not gold_labels:
        return questions
    enriched: list[dict[str, Any]] = []
    for item in questions:
        if not isinstance(item, dict):
            continue
        q = dict(item)
        qid = str(q.get("question_id") or q.get("qid") or q.get("id") or "").strip()
        if (
            qid
            and _extract_gold_answer(q) is None
            and qid in gold_labels
            and gold_labels[qid] is not None
        ):
            q["gold_answer"] = gold_labels[qid]
        enriched.append(q)
    return enriched


def _load_dataset(dataset_path: Path | None, subset_lock: Path | None) -> list[dict[str, Any]]:
    if subset_lock is not None:
        if subset_lock.suffix == ".jsonl":
            return _load_jsonl(subset_lock)
        payload = json.loads(subset_lock.read_text(encoding="utf-8"))
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            gold_labels: dict[str, Any] = {}
            for gk in ("gold_labels", "gold_answers", "expected_answers", "answers"):
                raw_g = payload.get(gk)
                if isinstance(raw_g, dict):
                    for k, v in raw_g.items():
                        if v is not None:
                            gold_labels.setdefault(str(k), v)
            if isinstance(payload.get("questions"), list):
                return _attach_gold_labels(payload["questions"], gold_labels)
            if payload.get("dataset_path"):
                return _attach_gold_labels(_load_jsonl(Path(payload["dataset_path"])), gold_labels)
    if dataset_path is not None:
        return _load_jsonl(dataset_path)
    raise ValueError("Either --subset-lock or --dataset must be provided.")


def _normalize_answer(text: str) -> str:
    return " ".join(text.strip().split()).lower()


def _extract_gold_answer(q: dict[str, Any]) -> Any:
    for key in ("gold_answer", "expected_answer", "gold_label", "answer"):
        if key in q and q[key] is not None:
            return q[key]
    return None


def _compute_gold_correct(record: dict[str, Any], gold_answer: Any) -> bool:
    if gold_answer is None:
        return False
    g_norm = _normalize_answer(str(gold_answer))
    for pred_key in ("predicted_answer", "answer", "prediction"):
        if pred_key in record and record[pred_key] is not None:
            return _normalize_answer(str(record[pred_key])) == g_norm
    resp = record.get("response_text")
    if isinstance(resp, str):
        r_norm = _normalize_answer(resp)
        if r_norm == g_norm:
            return True
        if g_norm:
            left_b = r"(?<!\w)" if g_norm[0].isalnum() else ""
            right_b = r"(?!\w)" if g_norm[-1].isalnum() else ""
            return re.search(f"{left_b}{re.escape(g_norm)}{right_b}", r_norm) is not None
    return False


def _query_openai_http(
    item: dict[str, Any],
    *,
    endpoint: str,
    model: str,
    max_tokens: int | None,
    ignore_eos: bool,
    timeout_s: float | None,
    api_key: str | None,
) -> dict[str, Any]:
    url = endpoint.rstrip("/")
    if not url.endswith("/chat/completions") and not url.endswith("/completions"):
        url = f"{url}/v1/chat/completions" if not url.endswith("/v1") else f"{url}/chat/completions"

    body: dict[str, Any] = {
        "model": model,
        "messages": item.get("messages")
        or [{"role": "user", "content": str(item.get("prompt", ""))}],
        "ignore_eos": ignore_eos,
    }
    if max_tokens is not None:
        body["max_tokens"] = max_tokens

    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw_body = json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        return {
            "response_text": "",
            "raw_token_ids": [],
            "decode_tokens": 0,
            "finish_reason": "error",
            "accepted_tokens_per_step": None,
            "latency_ms": (time.monotonic() - t0) * 1000.0,
            "error": str(exc),
        }

    latency_ms = (time.monotonic() - t0) * 1000.0
    choices = raw_body.get("choices") or []
    first = choices[0] if choices else {}
    msg = first.get("message") or {}
    text = str(msg.get("content") if "content" in msg else first.get("text", ""))
    usage = raw_body.get("usage") or {}
    decode_tokens = int(usage.get("completion_tokens", len(text.split()) if text else 0))
    raw_token_ids = first.get("token_ids") or []
    finish_reason = str(first.get("finish_reason") or "stop")
    accepted = first.get("accepted_tokens_per_step")
    return {
        "response_text": text,
        "raw_token_ids": raw_token_ids,
        "decode_tokens": decode_tokens,
        "finish_reason": finish_reason,
        "accepted_tokens_per_step": accepted,
        "latency_ms": latency_ms,
        "error": None,
    }


def _evaluate_record(
    q: dict[str, Any],
    cand: dict[str, Any],
    *,
    ignore_eos: bool,
    min_decode_tokens: int,
    zlib_ratio_threshold: float,
    violations: list[str] | None = None,
) -> dict[str, Any]:
    qid = str(q.get("question_id") or cand.get("question_id"))
    response_text = str(cand.get("response_text") or "")
    raw_token_ids = list(cand.get("raw_token_ids") or [])
    decode_tokens = int(cand.get("decode_tokens", len(raw_token_ids)))
    zlib_ratio = _compute_zlib_ratio(response_text)
    is_repetition = bool(response_text) and (zlib_ratio <= zlib_ratio_threshold)

    error_msg: str | None = str(cand["error"]) if cand.get("error") else None
    claimed_correct: bool | None = None
    if "correct" in cand:
        raw_correct = cand["correct"]
        if not isinstance(raw_correct, bool):
            msg = (
                f"candidate record {qid} has non-boolean 'correct' field: "
                f"{raw_correct!r} (type={type(raw_correct).__name__})"
            )
            if violations is not None:
                violations.append(msg)
            error_msg = f"{error_msg}; {msg}" if error_msg else msg
        else:
            claimed_correct = raw_correct

    expected = _extract_gold_answer(q)
    if expected is not None:
        recomputed = _compute_gold_correct(cand, expected)
        if decode_tokens < min_decode_tokens or cand.get("error"):
            recomputed = False
        if claimed_correct is not None and claimed_correct != recomputed:
            msg = (
                f"candidate record {qid} contradictory 'correct' claim vs gold answer: "
                f"claimed={claimed_correct}, recomputed={recomputed}"
            )
            if violations is not None:
                violations.append(msg)
            error_msg = f"{error_msg}; {msg}" if error_msg else msg
        correct = recomputed
    elif claimed_correct is not None:
        correct = claimed_correct
    else:
        correct = False

    if decode_tokens < min_decode_tokens or error_msg:
        correct = False

    out_rec: dict[str, Any] = {
        "question_id": qid,
        "correct": correct,
        "response_text": response_text,
        "raw_token_ids": raw_token_ids,
        "decode_tokens": decode_tokens,
        "finish_reason": str(cand.get("finish_reason") or "stop"),
        "ignore_eos": ignore_eos,
        "zlib_ratio": round(zlib_ratio, 6),
        "is_repetition": is_repetition,
        "accepted_tokens_per_step": cand.get("accepted_tokens_per_step"),
        "latency_ms": float(cand.get("latency_ms") or 0.0),
        "error": error_msg,
    }
    if "predicted_answer" in cand and cand["predicted_answer"] is not None:
        out_rec["predicted_answer"] = cand["predicted_answer"]
    return out_rec


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generic OpenAI-compatible accuracy & repetition harness."
    )
    parser.add_argument("--subset-lock", type=Path, default=None, help="Subset lock JSON or JSONL.")
    parser.add_argument("--dataset", type=Path, default=None, help="Evaluation dataset JSONL.")
    parser.add_argument(
        "--endpoint", type=str, default=None, help="OpenAI-compatible endpoint URL."
    )
    parser.add_argument(
        "--candidates-jsonl", type=Path, default=None, help="Offline candidate JSONL."
    )
    parser.add_argument("--baseline-jsonl", type=Path, default=None, help="Paired baseline JSONL.")
    parser.add_argument("--model", type=str, default=None, help="Logical model identifier.")
    parser.add_argument(
        "--mode", choices=("min", "full", "pixelwise_exact", "sampled_eval"), default="sampled_eval"
    )
    parser.add_argument("--ignore-eos", nargs="?", const="true", default="false", type=_parse_bool)
    parser.add_argument("--min-decode-tokens", type=int, default=2)
    parser.add_argument("--max-tokens", type=int, default=None)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--measure-tau", action="store_true")
    parser.add_argument("--long-context-threshold", type=int, default=4096)
    parser.add_argument("--zlib-ratio-threshold", type=float, default=0.2)
    parser.add_argument("--timeout-s", type=float, default=None)
    parser.add_argument("--api-key", type=str, default=None)
    parser.add_argument("--run-tag", type=str, default=None)
    parser.add_argument("--out-jsonl", type=Path, required=True, help="Per-question output JSONL.")
    parser.add_argument("--out-summary", type=Path, required=True, help="Summary JSON output.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_tag = args.run_tag or os.environ.get("RSI_RUN_ID") or "acc_eval"

    if args.candidates_jsonl is None and not args.endpoint:
        print(
            json.dumps({"error": "Must provide --endpoint or --candidates-jsonl."}), file=sys.stderr
        )
        return 2
    if args.endpoint and not args.model and args.candidates_jsonl is None:
        print(
            json.dumps({"error": "--model is required when querying --endpoint."}), file=sys.stderr
        )
        return 2

    questions = _load_dataset(args.dataset, args.subset_lock)
    base_map: dict[str, dict[str, Any]] = {}
    if args.baseline_jsonl is not None:
        for row in _load_jsonl(args.baseline_jsonl):
            base_map[str(row["question_id"])] = row

    cand_map: dict[str, dict[str, Any]] = {}
    if args.candidates_jsonl is not None:
        for row in _load_jsonl(args.candidates_jsonl):
            cand_map[str(row["question_id"])] = row

    cancelled = [False]

    def _on_signal(_signum: int, _frame: Any) -> None:
        cancelled[0] = True

    prev_term = signal.signal(signal.SIGTERM, _on_signal)
    prev_int = signal.signal(signal.SIGINT, _on_signal)

    results: list[dict[str, Any]] = []
    violations: list[str] = []
    try:
        if args.candidates_jsonl is not None:
            for q in questions:
                if cancelled[0]:
                    break
                qid = str(q["question_id"])
                cand = cand_map.get(qid, {"question_id": qid, "error": "missing_candidate"})
                results.append(
                    _evaluate_record(
                        q,
                        cand,
                        ignore_eos=args.ignore_eos,
                        min_decode_tokens=args.min_decode_tokens,
                        zlib_ratio_threshold=args.zlib_ratio_threshold,
                        violations=violations,
                    )
                )
        else:
            with ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as pool:
                future_to_q = {}
                for q in questions:
                    if cancelled[0]:
                        break
                    fut = pool.submit(
                        _query_openai_http,
                        q,
                        endpoint=args.endpoint,
                        model=args.model,
                        max_tokens=args.max_tokens,
                        ignore_eos=args.ignore_eos,
                        timeout_s=args.timeout_s,
                        api_key=args.api_key,
                    )
                    future_to_q[fut] = q
                for fut in as_completed(future_to_q):
                    q = future_to_q[fut]
                    cand = fut.result()
                    results.append(
                        _evaluate_record(
                            q,
                            cand,
                            ignore_eos=args.ignore_eos,
                            min_decode_tokens=args.min_decode_tokens,
                            zlib_ratio_threshold=args.zlib_ratio_threshold,
                            violations=violations,
                        )
                    )
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)

    q_map = {str(q["question_id"]): q for q in questions}
    paired = 0
    base_correct = 0
    cand_correct = 0
    long_total = 0
    long_net_loss = 0
    zlib_new_rep = 0
    zlib_total_rep = 0
    min_decode_obs: int | None = None
    pixelwise_mismatches = 0
    tau_samples: list[float] = []

    for rec in results:
        qid = rec["question_id"]
        q = q_map.get(qid, {})
        c_ok = rec["correct"] is True
        if c_ok:
            cand_correct += 1
        if rec["is_repetition"] is True:
            zlib_total_rep += 1
        d_tok = int(rec["decode_tokens"])
        min_decode_obs = d_tok if min_decode_obs is None else min(min_decode_obs, d_tok)

        if not args.ignore_eos and rec.get("finish_reason") != "error":
            if rec.get("accepted_tokens_per_step") is not None:
                val = rec["accepted_tokens_per_step"]
                if isinstance(val, list) and val:
                    tau_samples.append(sum(float(x) for x in val) / len(val))
                elif isinstance(val, (int, float)) and not isinstance(val, bool):
                    tau_samples.append(float(val))
            elif args.measure_tau:
                tau_samples.append(float(d_tok))

        b = base_map.get(qid)
        if b is not None:
            paired += 1
            b_claimed: bool | None = None
            if "correct" in b:
                raw_b_corr = b["correct"]
                if not isinstance(raw_b_corr, bool):
                    violations.append(
                        f"baseline record {qid} has non-boolean 'correct' field: "
                        f"{raw_b_corr!r} (type={type(raw_b_corr).__name__})"
                    )
                else:
                    b_claimed = raw_b_corr
            b_gold = _extract_gold_answer(q)
            if b_gold is not None:
                b_recomputed = _compute_gold_correct(b, b_gold)
                if b_claimed is not None and b_claimed != b_recomputed:
                    violations.append(
                        f"baseline record {qid} contradictory 'correct' claim vs gold answer: "
                        f"claimed={b_claimed}, recomputed={b_recomputed}"
                    )
                b_ok = b_recomputed
            elif b_claimed is not None:
                b_ok = b_claimed
            else:
                b_ok = False

            if b_ok:
                base_correct += 1
            is_long = (
                q.get("is_long_context") is True
                or int(q.get("context_tokens", 0)) >= args.long_context_threshold
            )
            if is_long:
                long_total += 1
                if b_ok and not c_ok:
                    long_net_loss += 1
                elif not b_ok and c_ok:
                    long_net_loss -= 1
            if rec["is_repetition"] is True and b.get("is_repetition") is not True:
                zlib_new_rep += 1
            if args.mode == "pixelwise_exact" and (
                rec["raw_token_ids"] != list(b.get("raw_token_ids") or [])
                or rec["response_text"] != str(b.get("response_text") or "")
            ):
                pixelwise_mismatches += 1

    total_res = len(results)
    rel_ratio = (
        (cand_correct / base_correct)
        if base_correct > 0
        else (1.0 if cand_correct == 0 and paired == 0 else float(cand_correct))
    )
    natural_tau_mean = (sum(tau_samples) / len(tau_samples)) if tau_samples else None

    jsonl_text = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in results)
    _atomic_write_text(args.out_jsonl, jsonl_text, run_tag)

    summary = {
        "schema_version": "v3",
        "run_tag": run_tag,
        "mode": args.mode,
        "ignore_eos": args.ignore_eos,
        "total_questions": len(questions),
        "evaluated_questions": total_res,
        "paired_questions": paired,
        "base_correct": base_correct,
        "candidate_correct": cand_correct,
        "relative_acc_ratio": round(rel_ratio, 6),
        "long_context_total": long_total,
        "long_context_net_loss": long_net_loss,
        "zlib_new_repetitions": zlib_new_rep,
        "zlib_total_repetitions": zlib_total_rep,
        "zlib_total_ratio": round((zlib_total_rep / total_res) if total_res else 0.0, 6),
        "min_decode_tokens_observed": min_decode_obs if min_decode_obs is not None else 0,
        "natural_tau_measured": bool(tau_samples),
        "natural_tau_mean": round(natural_tau_mean, 6) if natural_tau_mean is not None else None,
        "natural_tau": round(natural_tau_mean, 6) if natural_tau_mean is not None else None,
        "pixelwise_mismatches": pixelwise_mismatches,
        "is_complete": not cancelled[0] and total_res == len(questions),
        "was_cancelled": cancelled[0],
        "gate_code": "G14_ACCURACY_OR_TAU_FAILED" if violations else None,
        "violations": violations,
    }
    _atomic_write_text(args.out_summary, json.dumps(summary, indent=2) + "\n", run_tag)
    if cancelled[0]:
        return 130
    return EXIT_G14 if violations else 0


if __name__ == "__main__":
    raise SystemExit(main())
