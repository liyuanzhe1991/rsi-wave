#!/usr/bin/env python3
"""
[Purpose & Supported Protocols]
  Generic OpenAI-compatible HTTP / offline JSONL accuracy, zlib repetition, and natural tau evaluator.
[CLI Flags, Config JSON & Units]
  --subset-lock / --dataset / --endpoint / --model / --api-key / --run-tag / --candidates-jsonl / --baseline-jsonl
  --mode / --ignore-eos / --measure-tau / --min-decode-tokens / --max-tokens / --concurrency / --long-context-threshold
  --zlib-ratio-threshold / --zlib-min-bytes / --timeout-s / --out-jsonl / --out-summary
[Output Files & Exact Schema]
  <out-jsonl>: {question_id, correct, response_text, raw_token_ids, decode_tokens, finish_reason, ignore_eos, zlib_ratio, is_repetition, accepted_tokens_per_step, latency_ms, error}
  <out-summary>: {schema_version, run_tag, mode, ignore_eos, total_questions, paired_questions, base_correct, candidate_correct, relative_acc_ratio, long_context_total, long_context_net_loss, zlib_new_repetitions, zlib_total_repetitions, zlib_total_ratio, min_decode_tokens_observed, natural_tau_measured, natural_tau_mean, natural_tau, pixelwise_mismatches, is_complete, was_cancelled}
[Timeout/Signal Handling & --run-tag Scoped Cleanup]
  SIGTERM/SIGINT stops dispatch, drains in-flight futures, atomically writes via .<run-tag>.tmp (read-only inputs).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import signal
import sys
import time
import urllib.request
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from pathlib import Path
from typing import Any

_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from rsi.verifier import (
    DEFAULT_ZLIB_MIN_BYTES,
    DEFAULT_ZLIB_RATIO_THRESHOLD,
    compute_zlib_ratio,
    evaluate_gold_correct,
    index_question_rows,
    resolve_locked_question_set,
)
from rsi.verifier import question_gold as _gold

EXIT_G14 = 13


def _parse_bool(val: str | bool) -> bool:
    if isinstance(val, bool):
        return val
    low = str(val).strip().lower()
    if low in {"1", "true", "yes", "y", "0", "false", "no", "n"}:
        return low in {"1", "true", "yes", "y"}
    raise argparse.ArgumentTypeError(f"Invalid boolean value: {val!r}")


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as fh:
        return [json.loads(ln) for ln in fh if ln.strip()]


def _load_dataset(
    dataset: Path | None, subset_lock: Path | None, mode: str, errors: list[str]
) -> tuple[list[dict[str, Any]], int]:
    lock = {}
    if subset_lock is not None:
        doc = (
            _load_jsonl(subset_lock)
            if subset_lock.suffix == ".jsonl"
            else json.loads(subset_lock.read_text(encoding="utf-8"))
        )
        lock = {"questions": doc} if isinstance(doc, list) else doc
    if dataset is not None:
        rows = _load_jsonl(dataset)
    elif isinstance(lock.get("questions"), list):
        rows = lock["questions"]
    elif lock.get("dataset_path"):
        rows = _load_jsonl(Path(lock["dataset_path"]))
    else:
        raise ValueError("Either --subset-lock or --dataset must be provided.")

    by_id = index_question_rows(rows, "dataset", errors)
    ids, gold = resolve_locked_question_set(lock, is_full=mode != "min")
    ids = ids or list(by_id)
    questions = []
    for qid in ids:
        if qid not in by_id:
            errors.append(f"dataset missing locked question {qid}")
            continue
        question = by_id[qid] | {"question_id": qid}
        if qid in gold and _gold(question) is None:
            question["gold_answer"] = gold[qid]
        questions.append(question)
    return questions, len(ids)


def _query_http(
    item: dict[str, Any],
    args: argparse.Namespace,
    *,
    cancelled: list[bool] | None = None,
) -> dict[str, Any]:
    if cancelled and cancelled[0]:
        return {
            "response_text": "",
            "raw_token_ids": [],
            "decode_tokens": 0,
            "finish_reason": "cancelled",
            "accepted_tokens_per_step": None,
            "latency_ms": 0.0,
            "error": "cancelled",
            "_cancelled": True,
        }
    url = args.endpoint.rstrip("/")
    if not url.endswith(("/chat/completions", "/completions")):
        url = f"{url}/chat/completions" if url.endswith("/v1") else f"{url}/v1/chat/completions"
    msgs = item.get("messages") or [{"role": "user", "content": str(item.get("prompt", ""))}]
    body: dict[str, Any] = {"model": args.model, "messages": msgs, "ignore_eos": args.ignore_eos}
    if args.max_tokens is not None:
        body["max_tokens"] = args.max_tokens
    hdrs = {"Content-Type": "application/json"}
    if args.api_key:
        hdrs["Authorization"] = f"Bearer {args.api_key}"
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=hdrs, method="POST")
    t0 = time.monotonic()
    res: dict[str, Any] = {"response_text": "", "raw_token_ids": [], "decode_tokens": 0}
    res.update({"finish_reason": "error", "accepted_tokens_per_step": None, "error": None})
    try:
        with urllib.request.urlopen(req, timeout=args.timeout_s) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        first = (raw.get("choices") or [{}])[0]
        msg, usage = first.get("message") or {}, raw.get("usage") or {}
        text = str(msg["content"] if "content" in msg else first.get("text", ""))
        acc = first.get("accepted_tokens_per_step", usage.get("accepted_tokens_per_step"))
        d_tok = int(usage.get("completion_tokens", len(text.split()) if text else 0))
        res.update(
            response_text=text, raw_token_ids=first.get("token_ids") or [], decode_tokens=d_tok
        )
        res.update(
            finish_reason=str(first.get("finish_reason") or "stop"), accepted_tokens_per_step=acc
        )
    except (OSError, json.JSONDecodeError) as exc:
        res["error"] = str(exc)
    res["latency_ms"] = (time.monotonic() - t0) * 1000.0
    return res


def _grade(
    rec: dict[str, Any], qid: str, exp: Any, role: str, viols: list[str], force_no: bool = False
):
    errs: list[str] = []
    claimed = rec["correct"] if isinstance(rec.get("correct"), bool) else None
    if "correct" in rec and claimed is None:
        errs.append(f"{role} {qid} non-boolean 'correct': {rec['correct']!r}")
    if exp is not None:
        recomputed = False if force_no else evaluate_gold_correct(rec, exp)
        if claimed is not None and claimed != recomputed:
            errs.append(f"{role} {qid} contradictory 'correct' vs gold: {claimed} != {recomputed}")
        ok = recomputed
    else:
        ok = bool(claimed)
    viols.extend(errs)
    return (False if (force_no or errs) else ok), errs


def _eval_one(
    q: dict[str, Any], cand: dict[str, Any], args: Any, viols: list[str]
) -> dict[str, Any]:
    qid = str(q.get("question_id") or cand.get("question_id"))
    text, raw_ids = str(cand.get("response_text") or ""), list(cand.get("raw_token_ids") or [])
    d_tok, zr = int(cand.get("decode_tokens", len(raw_ids))), compute_zlib_ratio(text)
    base_err = str(cand["error"]) if cand.get("error") else None
    force_no = d_tok < args.min_decode_tokens or bool(base_err)
    ok, g_errs = _grade(cand, qid, _gold(q), "candidate", viols, force_no)
    errs = ([base_err] if base_err else []) + g_errs
    is_rep = len(text.encode("utf-8")) >= args.zlib_min_bytes and zr < args.zlib_ratio_threshold
    rec: dict[str, Any] = {
        "question_id": qid,
        "correct": ok,
        "response_text": text,
        "raw_token_ids": raw_ids,
        "decode_tokens": d_tok,
        "finish_reason": str(cand.get("finish_reason") or "stop"),
        "ignore_eos": args.ignore_eos,
        "zlib_ratio": round(zr, 6),
        "is_repetition": is_rep,
        "accepted_tokens_per_step": cand.get("accepted_tokens_per_step"),
        "latency_ms": float(cand.get("latency_ms") or 0.0),
        "error": "; ".join(errs) if errs else None,
    }
    if cand.get("predicted_answer") is not None:
        rec["predicted_answer"] = cand["predicted_answer"]
    return rec


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Generic OpenAI-compatible accuracy & zlib harness.")
    for f in ("--endpoint", "--model", "--api-key", "--run-tag"):
        p.add_argument(f)
    for f in ("--subset-lock", "--dataset", "--candidates-jsonl", "--baseline-jsonl"):
        p.add_argument(f, type=Path)
    for f in ("--out-jsonl", "--out-summary"):
        p.add_argument(f, type=Path, required=True)
    p.add_argument("--min-decode-tokens", type=int, default=2)
    p.add_argument("--max-tokens", type=int)
    p.add_argument("--concurrency", type=int, default=1)
    p.add_argument("--long-context-threshold", type=int, default=4096)
    p.add_argument("--zlib-min-bytes", type=int, default=DEFAULT_ZLIB_MIN_BYTES)
    p.add_argument("--zlib-ratio-threshold", type=float, default=DEFAULT_ZLIB_RATIO_THRESHOLD)
    p.add_argument("--timeout-s", type=float)
    modes = ("min", "full", "pixelwise_exact", "sampled_eval")
    p.add_argument("--mode", choices=modes, default="sampled_eval")
    p.add_argument("--ignore-eos", nargs="?", const="true", default="false", type=_parse_bool)
    p.add_argument("--measure-tau", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_tag = args.run_tag or os.environ.get("RSI_RUN_ID") or "acc_eval"
    if args.candidates_jsonl is None and (not args.endpoint or not args.model):
        err = "--model required." if args.endpoint else "Need --endpoint or --candidates-jsonl."
        print(json.dumps({"error": err}), file=sys.stderr)
        return 2

    results, viols = [], []
    questions, total = _load_dataset(args.dataset, args.subset_lock, args.mode, viols)
    if not total:
        viols.append("empty question dataset")
    base_rows = _load_jsonl(args.baseline_jsonl) if args.baseline_jsonl else ()
    cand_rows = _load_jsonl(args.candidates_jsonl) if args.candidates_jsonl else ()
    base_map = index_question_rows(base_rows, "baseline", viols)
    cand_map = index_question_rows(cand_rows, "candidate", viols)
    cancelled = [False]
    prev_term = signal.signal(signal.SIGTERM, lambda _s, _f: cancelled.__setitem__(0, True))
    prev_int = signal.signal(signal.SIGINT, lambda _s, _f: cancelled.__setitem__(0, True))
    try:
        if args.candidates_jsonl is not None:
            for q in questions:
                if cancelled[0]:
                    break
                qid = str(q["question_id"])
                if qid not in cand_map:
                    viols.append(f"candidate missing question {qid}")
                    continue
                results.append(_eval_one(q, cand_map[qid], args, viols))
        else:
            max_workers = max(1, args.concurrency)

            def _worker_query(q: dict[str, Any]) -> dict[str, Any] | None:
                if cancelled[0]:
                    return None
                resp = _query_http(q, args, cancelled=cancelled)
                return None if resp.get("_cancelled") else resp

            q_iter = iter(questions)
            pool = ThreadPoolExecutor(max_workers=max_workers)
            try:
                futs: dict[Future[dict[str, Any] | None], dict[str, Any]] = {}
                pending: set[Future[dict[str, Any] | None]] = set()
                for _ in range(max_workers):
                    if cancelled[0]:
                        break
                    try:
                        q = next(q_iter)
                    except StopIteration:
                        break
                    fut = pool.submit(_worker_query, q)
                    futs[fut] = q
                    pending.add(fut)
                while pending:
                    if cancelled[0]:
                        for pf in pending:
                            pf.cancel()
                        break
                    done, pending = wait(pending, timeout=0.05, return_when=FIRST_COMPLETED)
                    for fut in done:
                        if fut.cancelled():
                            continue
                        resp = fut.result()
                        if resp is not None:
                            results.append(_eval_one(futs[fut], resp, args, viols))
                        if not cancelled[0]:
                            try:
                                nxt = next(q_iter)
                            except StopIteration:
                                continue
                            nfut = pool.submit(_worker_query, nxt)
                            futs[nfut] = nxt
                            pending.add(nfut)
                    if cancelled[0]:
                        for pf in pending:
                            pf.cancel()
                        break
            finally:
                pool.shutdown(wait=True, cancel_futures=True)
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)

    q_map = {str(q["question_id"]): q for q in questions}
    paired = base_ok = cand_ok = long_tot = long_loss = z_new = z_tot = px_err = 0
    min_dec: int | None = None
    tau_samples: list[float] = []
    answered = index_question_rows(results, "candidate", viols)
    for rec in answered.values():
        qid, c_ok, d_tok = rec["question_id"], rec["correct"] is True, int(rec["decode_tokens"])
        q = q_map.get(qid, {})
        cand_ok, z_tot = cand_ok + int(c_ok), z_tot + int(rec["is_repetition"] is True)
        min_dec = d_tok if min_dec is None else min(min_dec, d_tok)
        # Never fabricate natural tau from decode_tokens when accepted_tokens_per_step is absent.
        if not args.ignore_eos and rec.get("finish_reason") != "error":
            val = rec.get("accepted_tokens_per_step")
            vals = val if isinstance(val, list) else ([val] if val is not None else [])
            nums = [
                float(x)
                for x in vals
                if isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)
            ]
            if nums:
                tau_samples.append(sum(nums) / len(nums))
        if (b := base_map.get(qid)) is not None:
            paired += 1
            b_ok, _ = _grade(b, qid, _gold(q), "baseline", viols)
            base_ok += int(b_ok)
            is_long = (
                q.get("is_long_context") is True
                or int(q.get("context_tokens", 0)) >= args.long_context_threshold
            )
            if is_long:
                long_tot += 1
                long_loss += int(b_ok and not c_ok) - int(not b_ok and c_ok)
            z_new += int(rec["is_repetition"] is True and b.get("is_repetition") is not True)
            if args.mode == "pixelwise_exact" and (
                rec["raw_token_ids"] != list(b.get("raw_token_ids") or [])
                or rec["response_text"] != str(b.get("response_text") or "")
            ):
                px_err += 1

    n_res = len(answered)
    if not cancelled[0] and args.baseline_jsonl and paired != n_res:
        viols.append(f"baseline missing {n_res - paired} candidate answer(s)")
    fallback_rel = 1.0 if cand_ok == 0 and paired == 0 else float(cand_ok)
    rel = (cand_ok / base_ok) if base_ok > 0 else fallback_rel
    tau_mean = round(sum(tau_samples) / len(tau_samples), 6) if tau_samples else None
    summary = {
        "schema_version": "v3",
        "run_tag": run_tag,
        "mode": args.mode,
        "ignore_eos": args.ignore_eos,
        "total_questions": total,
        "evaluated_questions": n_res,
        "paired_questions": paired,
        "base_correct": base_ok,
        "candidate_correct": cand_ok,
        "relative_acc_ratio": round(rel, 6),
        "long_context_total": long_tot,
        "long_context_net_loss": long_loss,
        "zlib_new_repetitions": z_new,
        "zlib_total_repetitions": z_tot,
        "zlib_total_ratio": round((z_tot / n_res) if n_res else 0.0, 6),
        "min_decode_tokens_observed": min_dec if min_dec is not None else 0,
        "natural_tau_measured": bool(tau_samples),
        "natural_tau_mean": tau_mean,
        "natural_tau": tau_mean,
        "pixelwise_mismatches": px_err,
        "is_complete": not cancelled[0] and not viols and n_res == total,
        "was_cancelled": cancelled[0],
        "gate_code": "G14_ACCURACY_OR_TAU_FAILED" if viols else None,
        "violations": viols,
    }
    for path, content in (
        (args.out_jsonl, "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in results)),
        (args.out_summary, json.dumps(summary, indent=2) + "\n"),
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{run_tag}.tmp")
        tmp.write_text(content, encoding="utf-8")
        os.replace(tmp, path)
    return 130 if cancelled[0] else (EXIT_G14 if viols else 0)


if __name__ == "__main__":
    raise SystemExit(main())
