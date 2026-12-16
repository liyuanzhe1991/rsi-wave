"""Three-mode bundle verifier: activation proof (G13), accuracy/tau (G14), formal (G15), audit (G16)."""

from __future__ import annotations

import hashlib
import json
import math
import re
import zlib
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from rsi.adapters.aiperf import parse_aiperf_export
from rsi.contracts import (
    G13_ACTIVATION_PROOF_UNMET,
    G14_ACCURACY_OR_TAU_FAILED,
    G15_FORMAL_CONTRACT_VIOLATION,
    G16_AUDITOR_REJECTED,
    Y0_NOT_RUNNABLE,
    AccuracyGateResult,
    ActivationProofResult,
    AdapterSchemaError,
    BundleVerificationResult,
    GateError,
    NormalizedBenchExport,
)

_HEX40_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_VALID_PROOF_TYPES: frozenset[str] = frozenset({"metric_counter", "log_marker", "profiler_symbol"})

# Manifest/declaration files excluded when scanning for runtime `forbidden_fallbacks`.
_DECLARATION_JSON_NAMES: frozenset[str] = frozenset(
    {
        "worker_result.json",
        "launch_delta.json",
        "handoff_manifest.json",
        "wave_manifest.json",
        "case_spec.json",
        "loop_state.json",
        "sizing_recommendation.json",
        "failure_receipt.json",
    }
)

_MAX_TEXT_SCAN_BYTES = 32 * 1024 * 1024
_DEFAULT_MIN_DECODE_TOKENS = 2
_DEFAULT_ZLIB_RATIO_THRESHOLD = 0.25
_DEFAULT_ZLIB_MIN_BYTES = 128
_DEFAULT_MAX_ZLIB_TOTAL_RATIO = 0.01
_DEFAULT_MIN_MAIN_REL_RATIO = 0.98

_SPECULATIVE_CHANGE_TYPES: frozenset[str] = frozenset(
    {"specdec", "speculative", "speculative_decoding", "early_exit"}
)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_json_safe(path: Path) -> tuple[Any | None, str | None]:
    if not path.is_file():
        return None, f"missing file: {path}"
    try:
        return json.loads(path.read_text(encoding="utf-8")), None
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, f"invalid JSON in {path}: {exc}"


def _load_jsonl(path: Path) -> tuple[list[dict[str, Any]], list[str]]:
    if not path.is_file():
        return [], [f"missing JSONL file: {path}"]
    records: list[dict[str, Any]] = []
    errors: list[str] = []
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        return [], [f"failed to read {path}: {exc}"]
    for lineno, raw in enumerate(lines, start=1):
        stripped = raw.strip()
        if not stripped:
            continue
        try:
            obj = json.loads(stripped)
        except json.JSONDecodeError as exc:
            errors.append(f"{path.name}:{lineno}: invalid JSON ({exc})")
            continue
        if not isinstance(obj, dict):
            errors.append(f"{path.name}:{lineno}: expected JSON object")
            continue
        records.append(obj)
    if not records and not errors:
        errors.append(f"empty JSONL file: {path}")
    return records, errors


def _lookup_dot_path(data: Any, key_path: str) -> tuple[bool, Any]:
    if not isinstance(data, dict):
        return False, None
    if key_path in data:
        return True, data[key_path]
    parts = key_path.split(".")
    cur: Any = data
    for part in parts:
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return False, None
    return True, cur


def _recursive_find_key(data: Any, target_key: str) -> list[Any]:
    results: list[Any] = []
    if isinstance(data, dict):
        if target_key in data:
            results.append(data[target_key])
        for val in data.values():
            if isinstance(val, (dict, list)):
                results.extend(_recursive_find_key(val, target_key))
    elif isinstance(data, list):
        for item in data:
            if isinstance(item, (dict, list)):
                results.extend(_recursive_find_key(item, target_key))
    return results


def _collect_run_evidence_files(run_dir: Path) -> tuple[list[Path], list[Path]]:
    """Collect runtime text logs and JSON evidence files under `run_dir`."""
    text_files: list[Path] = []
    json_files: list[Path] = []
    if not run_dir.is_dir():
        return text_files, json_files

    seen: set[Path] = set()
    search_roots = [run_dir / "engine_logs", run_dir / "profiler", run_dir / "client_raw", run_dir]
    for root in search_roots:
        if not root.is_dir():
            continue
        iterator = root.rglob("*") if root != run_dir else root.iterdir()
        for p in sorted(iterator):
            if not p.is_file() or p in seen:
                continue
            seen.add(p)
            suffix = p.suffix.lower()
            if suffix == ".json":
                json_files.append(p)
            elif suffix in {".log", ".txt", ".prof", ".trace", ".csv", ".out", ".err", ""}:
                text_files.append(p)
    return text_files, json_files


def _read_text_bounded(path: Path) -> str:
    try:
        if path.stat().st_size > _MAX_TEXT_SCAN_BYTES:
            with path.open("rb") as fh:
                data = fh.read(_MAX_TEXT_SCAN_BYTES)
            return data.decode("utf-8", errors="replace")
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def _scan_forbidden_fallbacks(
    run_dir: Path,
    forbidden_fallbacks: list[str],
    text_files: list[Path],
    json_files: list[Path],
) -> list[str]:
    if not forbidden_fallbacks:
        return []

    matched: list[str] = []
    runtime_json_payloads: list[dict[str, Any]] = []
    for jf in json_files:
        if jf.name in _DECLARATION_JSON_NAMES:
            continue
        data, err = _load_json_safe(jf)
        if err is None and isinstance(data, dict):
            runtime_json_payloads.append(data)

    # Also inspect `performance_summary.metrics` inside worker_result.json (excluding declaration).
    wr_path = run_dir / "worker_result.json"
    if wr_path.is_file():
        wr_data, wr_err = _load_json_safe(wr_path)
        if wr_err is None and isinstance(wr_data, dict):
            perf = wr_data.get("performance_summary")
            if isinstance(perf, dict) and isinstance(perf.get("metrics"), dict):
                runtime_json_payloads.append(perf["metrics"])

    text_blobs: list[str] = [_read_text_bounded(tf) for tf in text_files]

    for fb in forbidden_fallbacks:
        if not isinstance(fb, str) or not fb.strip():
            continue
        fb_clean = fb.strip()
        hit = False

        # 1. Check structured JSON metric/counter values first.
        for payload in runtime_json_payloads:
            found, val = _lookup_dot_path(payload, fb_clean)
            candidates = [val] if found else _recursive_find_key(payload, fb_clean)
            for cand in candidates:
                if isinstance(cand, bool) and cand is True:
                    hit = True
                    break
                if _is_number(cand) and float(cand) > 0.0:
                    hit = True
                    break
                if isinstance(cand, dict):
                    num = cand.get("avg") or cand.get("value") or cand.get("count")
                    if _is_number(num) and float(num) > 0.0:
                        hit = True
                        break
                if isinstance(cand, list) and len(cand) > 0:
                    hit = True
                    break
            if hit:
                break

        # 2. Check runtime logs/profiler text files.
        if not hit:
            if fb_clean.startswith("regex:"):
                pattern = re.compile(fb_clean[len("regex:") :])
                for blob in text_blobs:
                    if pattern.search(blob):
                        hit = True
                        break
            else:
                kv_re = re.compile(rf"\b{re.escape(fb_clean)}\s*[:=]\s*([-+]?\d+(?:\.\d+)?)\b")
                for blob in text_blobs:
                    if fb_clean not in blob:
                        continue
                    kv_matches = kv_re.findall(blob)
                    if kv_matches:
                        if any(float(m) > 0.0 for m in kv_matches):
                            hit = True
                            break
                        # All occurrences are explicit `fb=0` counters; do not false-trigger.
                    else:
                        hit = True
                        break

        if hit:
            matched.append(fb_clean)

    return matched


def _evaluate_single_predicate(observed: Any, expr: str) -> bool:
    s = expr.strip()
    low = s.lower()
    if low in {"exists", "present", "true", "nonempty", "matched"}:
        if _is_number(observed):
            return float(observed) > 0.0
        return bool(observed)
    if low in {"false", "absent", "zero"}:
        if _is_number(observed):
            return float(observed) == 0.0
        return not bool(observed)

    # Match optional variable prefix + comparison operator + RHS literal.
    m = re.match(
        r"^(?:[A-Za-z_][A-Za-z0-9_.:-]*\s*)?(>=|<=|==|!=|>|<)\s*(.+)$",
        s,
    )
    if not m:
        return False

    op, rhs_raw = m.group(1), m.group(2).strip()
    rhs_low = rhs_raw.lower()

    if rhs_low in {"true", "false"}:
        rhs_bool = rhs_low == "true"
        obs_bool = bool(observed)
        return (
            (obs_bool == rhs_bool)
            if op == "=="
            else (obs_bool != rhs_bool if op == "!=" else False)
        )

    # Try numeric comparison.
    try:
        rhs_num = float(rhs_raw)
        if not _is_number(observed):
            return False
        obs_num = float(observed)
        if op == ">":
            return obs_num > rhs_num
        if op == ">=":
            return obs_num >= rhs_num
        if op == "<":
            return obs_num < rhs_num
        if op == "<=":
            return obs_num <= rhs_num
        if op == "==":
            return math.isclose(obs_num, rhs_num, rel_tol=1e-9, abs_tol=1e-9)
        if op == "!=":
            return not math.isclose(obs_num, rhs_num, rel_tol=1e-9, abs_tol=1e-9)
    except ValueError:
        pass

    # String literal comparison.
    rhs_str = rhs_raw.strip("'\"")
    obs_str = str(observed)
    if op == "==":
        return obs_str == rhs_str
    if op == "!=":
        return obs_str != rhs_str
    return False


def _evaluate_predicate(observed: Any, predicate: str) -> bool:
    if observed is None:
        return False
    parts = re.split(r"\s+(?:and|&&)\s+", predicate.strip(), flags=re.IGNORECASE)
    return all(_evaluate_single_predicate(observed, part) for part in parts if part.strip())


def _split_locator(run_dir: Path, locator: str) -> tuple[Path | None, str]:
    if "::" in locator:
        rel_part, key_part = locator.split("::", 1)
        return run_dir / rel_part.strip(), key_part.strip()
    return None, locator.strip()


def _observe_metric_counter(
    run_dir: Path,
    locator: str,
    text_files: list[Path],
    json_files: list[Path],
) -> Any:
    target_file, key_path = _split_locator(run_dir, locator)

    # 1. Explicit file::key_path lookup.
    if target_file is not None:
        if target_file.suffix.lower() == ".json":
            data, err = _load_json_safe(target_file)
            if err is None and isinstance(data, dict):
                found, val = _lookup_dot_path(data, key_path)
                if found:
                    return val
        elif target_file.is_file():
            blob = _read_text_bounded(target_file)
            vals = _extract_counter_from_text(blob, key_path)
            if vals:
                return max(vals)
        return None

    # 2. Search JSON evidence files (excluding declaration sections).
    search_jsons = [jf for jf in json_files if jf.name not in _DECLARATION_JSON_NAMES]
    for jf in search_jsons:
        data, err = _load_json_safe(jf)
        if err is not None or not isinstance(data, dict):
            continue
        found, val = _lookup_dot_path(data, key_path)
        if found:
            return val
        rec_vals = _recursive_find_key(data, key_path)
        for rv in rec_vals:
            if _is_number(rv) or isinstance(rv, (str, bool)):
                return rv

    # Check worker_result.json performance_summary.metrics as secondary counter carrier.
    wr_path = run_dir / "worker_result.json"
    if wr_path.is_file():
        wr_data, wr_err = _load_json_safe(wr_path)
        if wr_err is None and isinstance(wr_data, dict):
            perf = wr_data.get("performance_summary")
            if isinstance(perf, dict) and isinstance(perf.get("metrics"), dict):
                found, val = _lookup_dot_path(perf["metrics"], key_path)
                if found:
                    return val

    # 3. Search text logs (`key=NUM`, `key: NUM`, or Prometheus `key{...} NUM`).
    numeric_hits: list[float] = []
    for tf in text_files:
        numeric_hits.extend(_extract_counter_from_text(_read_text_bounded(tf), key_path))
    if numeric_hits:
        best = max(numeric_hits)
        return int(best) if best.is_integer() else best
    return None


def _extract_counter_from_text(blob: str, key: str) -> list[float]:
    hits: list[float] = []
    kv_re = re.compile(rf"\b{re.escape(key)}\s*[:=]\s*([-+]?\d+(?:\.\d+)?)")
    for m in kv_re.findall(blob):
        hits.append(float(m))
    prom_re = re.compile(
        rf"(?:^|\n){re.escape(key)}(?:\{{[^}}]*\}})?\s+([-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)"
    )
    for m in prom_re.findall(blob):
        hits.append(float(m))
    return hits


def _observe_log_marker(run_dir: Path, locator: str, text_files: list[Path]) -> int:
    target_file, pattern_str = _split_locator(run_dir, locator)
    files = [target_file] if (target_file is not None and target_file.is_file()) else text_files
    is_regex = pattern_str.startswith("regex:")
    compiled = re.compile(pattern_str[len("regex:") :]) if is_regex else None

    total_matches = 0
    for tf in files:
        blob = _read_text_bounded(tf)
        if compiled is not None:
            total_matches += len(compiled.findall(blob))
        else:
            total_matches += blob.count(pattern_str)
    return total_matches


def _observe_profiler_symbol(
    run_dir: Path,
    locator: str,
    text_files: list[Path],
    json_files: list[Path],
) -> Any:
    target_file, symbol = _split_locator(run_dir, locator)
    if target_file is not None and target_file.is_file():
        if target_file.suffix.lower() == ".json":
            val = _find_symbol_in_json(target_file, symbol)
            if val is not None:
                return val
        return _read_text_bounded(target_file).count(symbol)

    for jf in json_files:
        if jf.name in _DECLARATION_JSON_NAMES:
            continue
        val = _find_symbol_in_json(jf, symbol)
        if val is not None:
            return val

    total_hits = 0
    for tf in text_files:
        total_hits += _read_text_bounded(tf).count(symbol)
    return total_hits


def _find_symbol_in_json(path: Path, symbol: str) -> Any:
    data, err = _load_json_safe(path)
    if err is not None:
        return None
    if isinstance(data, dict):
        if symbol in data:
            val = data[symbol]
            if isinstance(val, dict):
                for ck in ("calls", "count", "hits", "invocations"):
                    if _is_number(val.get(ck)):
                        return val[ck]
            return val
        for key in ("symbols", "kernels", "events", "records"):
            items = data.get(key)
            if isinstance(items, list):
                matches = 0
                for item in items:
                    if isinstance(item, dict) and symbol in str(
                        item.get("name") or item.get("symbol") or ""
                    ):
                        for ck in ("calls", "count", "hits", "invocations"):
                            if _is_number(item.get(ck)):
                                matches += round(float(item[ck]))
                                break
                        else:
                            matches += 1
                if matches > 0:
                    return matches
    return None


def verify_activation_proof(
    run_dir: Path | dict[str, Any],
    proof_spec: dict[str, Any] | None = None,
) -> ActivationProofResult:
    """Verify `{proof_type, locator, expected_predicate, forbidden_fallbacks}` against run logs/metrics."""
    # Convenience support: accept an in-memory artifact dict directly if called with 1 arg.
    if isinstance(run_dir, dict) and proof_spec is None:
        artifact = run_dir
        if isinstance(artifact.get("activation_proof"), dict):
            spec_obj = artifact["activation_proof"]
            locator = str(spec_obj.get("locator", ""))
            predicate = str(spec_obj.get("expected_predicate", "> 0"))
            fallbacks = spec_obj.get("forbidden_fallbacks")
            if not isinstance(fallbacks, list):
                return ActivationProofResult(
                    activated=False,
                    gate_code=G13_ACTIVATION_PROOF_UNMET,
                    reason="activation_proof.forbidden_fallbacks must be a list",
                )
            matched_fb: list[str] = []
            for fb in fallbacks:
                v = artifact.get(fb)
                if (_is_number(v) and float(v) > 0) or (isinstance(v, bool) and v):
                    matched_fb.append(str(fb))
            obs = artifact.get(locator)
            if matched_fb:
                return ActivationProofResult(
                    activated=False,
                    gate_code=G13_ACTIVATION_PROOF_UNMET,
                    observed_value=obs,
                    matched_fallbacks=matched_fb,
                    reason=f"Forbidden fallback(s) detected: {matched_fb}",
                )
            ok = _evaluate_predicate(obs, predicate)
            return ActivationProofResult(
                activated=ok,
                gate_code=None if ok else G13_ACTIVATION_PROOF_UNMET,
                observed_value=obs,
                matched_fallbacks=[],
                reason=None if ok else f"Predicate {predicate!r} unmet for observed={obs!r}",
            )
        hits = artifact.get("activation_hits")
        fb_cnt = artifact.get("fallback_count", 0)
        matched_fb = ["fallback_count"] if (_is_number(fb_cnt) and float(fb_cnt) > 0) else []
        ok = not matched_fb and _is_number(hits) and float(hits) > 0
        return ActivationProofResult(
            activated=ok,
            gate_code=None if ok else G13_ACTIVATION_PROOF_UNMET,
            observed_value=hits,
            matched_fallbacks=matched_fb,
            reason=None if ok else "Activation proof unmet or silent fallback observed",
        )

    run_path = Path(run_dir)
    if proof_spec is None:
        wr_data, wr_err = _load_json_safe(run_path / "worker_result.json")
        if wr_err is not None or not isinstance(wr_data, dict):
            return ActivationProofResult(
                activated=False,
                gate_code=G13_ACTIVATION_PROOF_UNMET,
                reason=f"Missing proof_spec and unable to load worker_result.json: {wr_err}",
            )
        proof_spec = wr_data.get("activation_proof")

    if not isinstance(proof_spec, dict):
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            reason="activation_proof must be a JSON object",
        )

    proof_type = proof_spec.get("proof_type")
    locator = proof_spec.get("locator")
    expected_predicate = proof_spec.get("expected_predicate")
    forbidden_fallbacks = proof_spec.get("forbidden_fallbacks")

    if proof_type not in _VALID_PROOF_TYPES:
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            reason=f"Invalid proof_type {proof_type!r}; expected one of {sorted(_VALID_PROOF_TYPES)}",
        )
    if not isinstance(locator, str) or not locator.strip():
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            reason="activation_proof.locator must be a non-empty string",
        )
    if not isinstance(expected_predicate, str) or not expected_predicate.strip():
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            reason="activation_proof.expected_predicate must be a non-empty string",
        )
    if not isinstance(forbidden_fallbacks, list) or not all(
        isinstance(x, str) for x in forbidden_fallbacks
    ):
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            reason="activation_proof.forbidden_fallbacks must be a list of strings",
        )
    if not run_path.is_dir():
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            reason=f"run_dir does not exist: {run_path}",
        )

    text_files, json_files = _collect_run_evidence_files(run_path)
    matched_fallbacks = _scan_forbidden_fallbacks(
        run_path, forbidden_fallbacks, text_files, json_files
    )

    if proof_type == "metric_counter":
        observed = _observe_metric_counter(run_path, locator, text_files, json_files)
    elif proof_type == "log_marker":
        observed = _observe_log_marker(run_path, locator, text_files)
    else:
        observed = _observe_profiler_symbol(run_path, locator, text_files, json_files)

    if matched_fallbacks:
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            observed_value=observed,
            matched_fallbacks=matched_fallbacks,
            reason=f"Forbidden fallback(s) detected: {', '.join(matched_fallbacks)}",
        )

    if observed is None:
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            observed_value=None,
            matched_fallbacks=[],
            reason=f"Activation locator {locator!r} ({proof_type}) not observed in {run_path}",
        )

    if not _evaluate_predicate(observed, expected_predicate):
        return ActivationProofResult(
            activated=False,
            gate_code=G13_ACTIVATION_PROOF_UNMET,
            observed_value=observed,
            matched_fallbacks=[],
            reason=(
                f"Activation predicate {expected_predicate!r} not satisfied for "
                f"locator {locator!r}: observed={observed!r}"
            ),
        )

    return ActivationProofResult(
        activated=True,
        gate_code=None,
        observed_value=observed,
        matched_fallbacks=[],
        reason=None,
    )


def _record_qid(record: dict[str, Any]) -> str | None:
    for key in ("question_id", "qid", "id"):
        val = record.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return None


def _record_decode_tokens(record: dict[str, Any]) -> int:
    for key in ("decode_tokens", "output_tokens", "completion_tokens"):
        val = record.get(key)
        if _is_number(val):
            return round(float(val))
    raw_ids = record.get("raw_token_ids")
    if isinstance(raw_ids, list):
        return len(raw_ids)
    text = record.get("response_text")
    if isinstance(text, str) and text.strip():
        return len(text.split())
    return 0


def _compute_zlib_ratio(text: str) -> float:
    raw = text.encode("utf-8")
    if not raw:
        return 1.0
    return len(zlib.compress(raw, level=6)) / len(raw)


def _record_is_repetition(
    record: dict[str, Any],
    *,
    ratio_threshold: float,
    min_bytes: int,
) -> bool:
    explicit = record.get("is_repetition")
    if isinstance(explicit, bool):
        return explicit

    text = record.get("response_text")
    raw_len = len(text.encode("utf-8")) if isinstance(text, str) else 0

    zr = record.get("zlib_ratio")
    if _is_number(zr):
        if raw_len == 0 or raw_len >= min_bytes:
            return float(zr) < ratio_threshold
        return False

    if isinstance(text, str) and raw_len >= min_bytes:
        return _compute_zlib_ratio(text) < ratio_threshold
    return False


def _extract_record_tau(record: dict[str, Any]) -> float | None:
    for key in ("natural_tau", "tau", "avg_accept_len", "mean_accepted_tokens"):
        val = record.get(key)
        if _is_number(val):
            return float(val)
    per_step = record.get("accepted_tokens_per_step")
    if _is_number(per_step):
        return float(per_step)
    if isinstance(per_step, list):
        nums = [float(x) for x in per_step if _is_number(x)]
        if nums:
            return sum(nums) / len(nums)
    return None


def _extract_subset_metadata(
    subset_lock: dict[str, Any],
    *,
    is_full: bool,
) -> tuple[set[str], dict[str, Any], set[str], int]:
    expected_ids: set[str] = set()
    gold_labels: dict[str, Any] = {}
    long_ctx_ids: set[str] = set()
    long_threshold = int(subset_lock.get("long_context_threshold", 0) or 0)

    for gold_key in ("gold_labels", "gold_answers", "expected_answers", "answers"):
        raw_gold = subset_lock.get(gold_key)
        if isinstance(raw_gold, dict):
            for k, v in raw_gold.items():
                if v is not None:
                    gold_labels.setdefault(str(k), v)

    raw_questions = subset_lock.get("questions")
    if isinstance(raw_questions, list):
        for q in raw_questions:
            if isinstance(q, dict):
                qid = _record_qid(q)
                if not qid:
                    continue
                for ans_key in ("expected_answer", "gold_label", "gold_answer", "answer"):
                    if ans_key in q and q[ans_key] is not None:
                        gold_labels.setdefault(qid, q[ans_key])
                        break
                if q.get("is_long_context") is True or (
                    long_threshold > 0
                    and _is_number(q.get("context_tokens"))
                    and float(q["context_tokens"]) >= long_threshold
                ):
                    long_ctx_ids.add(qid)

    for long_key in ("long_context_question_ids", "long_context_ids"):
        raw_long = subset_lock.get(long_key)
        if isinstance(raw_long, list):
            long_ctx_ids.update(str(x) for x in raw_long)

    id_keys = (
        ("full_question_ids", "full_subset_ids", "question_ids")
        if is_full
        else ("min_question_ids", "min_subset_ids", "smoke_subset_ids", "question_ids")
    )
    for k in id_keys:
        seq = subset_lock.get(k)
        if isinstance(seq, list) and seq:
            expected_ids = {str(x) for x in seq}
            break
    if not expected_ids and isinstance(raw_questions, list):
        for q in raw_questions:
            if isinstance(q, dict):
                qid = _record_qid(q)
                if qid:
                    expected_ids.add(qid)
            elif isinstance(q, (str, int)):
                expected_ids.add(str(q))
    if not expected_ids and gold_labels:
        expected_ids = set(gold_labels.keys())

    return expected_ids, gold_labels, long_ctx_ids, long_threshold


_FINAL_ANSWER_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bfinal\s+answer(?:\*+)?\s*[:：]\s*(.+)", re.IGNORECASE),
    re.compile(r"\banswer(?:\*+)?\s*[:：]\s*(.+)", re.IGNORECASE),
    re.compile(r"最终答案(?:\*+)?\s*[:：]\s*(.+)", re.IGNORECASE),
    re.compile(r"答案(?:\*+)?\s*[:：]\s*(.+)", re.IGNORECASE),
    re.compile(r"\bthe\s+answer\s+is\b(?:[ \t]*[:：]\s*|[ \t]+)(.+)", re.IGNORECASE),
    re.compile(r"\\boxed\{([^{}]+)\}", re.IGNORECASE),
)


def _normalize_answer(val: Any) -> str:
    return re.sub(r"\s+", " ", str(val).strip()).rstrip(".").strip().lower()


def _strip_answer_fragment(raw: str) -> str:
    text = raw.strip()
    while True:
        updated = text.strip(" \t\r\n*\"'`“”‘’").rstrip(".").strip()
        if updated == text:
            break
        text = updated
    return _normalize_answer(text)


def _extract_final_answer_from_response(response_text: str) -> str:
    cleaned = re.sub(r"<think>.*?</think>", "\n", response_text, flags=re.IGNORECASE | re.DOTALL)
    cleaned = re.sub(r"<think>.*$", "", cleaned, flags=re.IGNORECASE | re.DOTALL)

    last_span: tuple[int, int] | None = None
    last_raw: str | None = None
    for pat in _FINAL_ANSWER_PATTERNS:
        for match in pat.finditer(cleaned):
            span = (match.start(), match.end())
            if last_span is None or span > last_span:
                last_span = span
                last_raw = match.group(1)

    if last_raw is not None:
        return _strip_answer_fragment(last_raw)

    non_empty_lines = [line.strip() for line in cleaned.splitlines() if line.strip()]
    if not non_empty_lines:
        return ""
    return _normalize_answer(non_empty_lines[-1])


def _evaluate_gold_correct(record: dict[str, Any], gold_answer: Any) -> bool:
    if gold_answer is None:
        return False
    g_norm = _normalize_answer(gold_answer)
    if not g_norm:
        return False
    for pred_key in ("predicted_answer", "answer", "prediction"):
        if pred_key in record and record[pred_key] is not None:
            pred_str = str(record[pred_key]).strip()
            if pred_str:
                return _normalize_answer(pred_str) == g_norm
    resp = record.get("response_text")
    if isinstance(resp, str):
        extracted = _extract_final_answer_from_response(resp)
        return bool(extracted) and extracted == g_norm
    return False


evaluate_gold_correct = _evaluate_gold_correct


def _resolve_record_correct(
    record: dict[str, Any],
    qid: str,
    gold_labels: dict[str, Any],
    violations: list[str],
    *,
    role_label: str,
) -> bool:
    claimed_correct: bool | None = None
    has_correct_key = "correct" in record
    if has_correct_key:
        raw_correct = record["correct"]
        if isinstance(raw_correct, bool):
            claimed_correct = raw_correct
        else:
            violations.append(
                f"{role_label} record {qid} has non-boolean 'correct' field: "
                f"{raw_correct!r} (type={type(raw_correct).__name__})"
            )

    if qid in gold_labels and gold_labels[qid] is not None:
        recomputed = _evaluate_gold_correct(record, gold_labels[qid])
        if claimed_correct is not None and claimed_correct != recomputed:
            violations.append(
                f"{role_label} record {qid} contradictory 'correct' claim vs gold answer: "
                f"claimed={claimed_correct}, recomputed={recomputed}"
            )
        return recomputed

    if claimed_correct is not None:
        return claimed_correct

    if not has_correct_key:
        violations.append(f"missing gold label and boolean 'correct' for {role_label} {qid}")
    return False


def verify_paired_accuracy(
    cand_jsonl: Path,
    frozen_base_jsonl: Path | None,
    subset_lock: dict[str, Any],
    accuracy_policy: dict[str, Any],
    *,
    is_full: bool,
    requires_natural_tau: bool = False,
) -> AccuracyGateResult:
    """Verify paired accuracy against `frozen_base.jsonl` or Gold Labels when `NOT_RUNNABLE`."""
    eval_mode: Literal["paired_vs_frozen_base", "gold_labels_not_runnable"] = (
        "gold_labels_not_runnable" if frozen_base_jsonl is None else "paired_vs_frozen_base"
    )
    violations: list[str] = []

    cand_records, cand_errs = _load_jsonl(Path(cand_jsonl))
    if cand_errs:
        violations.extend(cand_errs)
        return AccuracyGateResult(
            passed=False,
            gate_code=G14_ACCURACY_OR_TAU_FAILED,
            eval_mode=eval_mode,
            violations=violations,
        )

    subset_lock = subset_lock or {}
    accuracy_policy = accuracy_policy or {}

    expected_ids, gold_labels, long_ctx_ids, long_threshold = _extract_subset_metadata(
        subset_lock, is_full=is_full
    )

    min_decode_tokens = int(
        accuracy_policy.get(
            "min_decode_tokens",
            subset_lock.get("min_decode_tokens", _DEFAULT_MIN_DECODE_TOKENS),
        )
    )
    zlib_ratio_threshold = float(
        accuracy_policy.get(
            "zlib_ratio_threshold",
            subset_lock.get("zlib_ratio_threshold", _DEFAULT_ZLIB_RATIO_THRESHOLD),
        )
    )
    zlib_min_bytes = int(
        accuracy_policy.get(
            "zlib_min_bytes",
            subset_lock.get("zlib_min_bytes", _DEFAULT_ZLIB_MIN_BYTES),
        )
    )
    max_zlib_total_ratio = float(
        accuracy_policy.get(
            "zlib_max_total_ratio",
            accuracy_policy.get(
                "max_zlib_total_ratio",
                subset_lock.get(
                    "zlib_max_total_ratio",
                    subset_lock.get("max_zlib_total_ratio", _DEFAULT_MAX_ZLIB_TOTAL_RATIO),
                ),
            ),
        )
    )

    cand_by_id: dict[str, dict[str, Any]] = {}
    for rec in cand_records:
        qid = _record_qid(rec)
        if not qid:
            violations.append("candidate record missing question_id")
            continue
        if qid in cand_by_id:
            violations.append(f"duplicate candidate question_id: {qid}")
            continue
        cand_by_id[qid] = rec
        if rec.get("is_long_context") is True or (
            long_threshold > 0
            and _is_number(rec.get("context_tokens"))
            and float(rec["context_tokens"]) >= long_threshold
        ):
            long_ctx_ids.add(qid)

    if expected_ids:
        missing_qids = sorted(expected_ids - set(cand_by_id.keys()))
        if missing_qids:
            violations.append(
                f"candidate missing {len(missing_qids)} locked question(s): {missing_qids[:5]}"
            )

    # 1. Minimum decode length check.
    min_decode_ok = True
    short_qids: list[str] = []
    for qid, rec in cand_by_id.items():
        dec_toks = _record_decode_tokens(rec)
        if dec_toks < min_decode_tokens:
            min_decode_ok = False
            short_qids.append(qid)
    if not min_decode_ok:
        violations.append(
            f"min_decode_tokens ({min_decode_tokens}) violated on {len(short_qids)} question(s): "
            f"{short_qids[:5]}"
        )

    # 2. Candidate zlib repetition detection.
    cand_rep_map: dict[str, bool] = {
        qid: _record_is_repetition(
            rec, ratio_threshold=zlib_ratio_threshold, min_bytes=zlib_min_bytes
        )
        for qid, rec in cand_by_id.items()
    }
    total_cand = len(cand_by_id)
    cand_rep_total = sum(1 for v in cand_rep_map.values() if v)
    zlib_total_ratio = (cand_rep_total / total_cand) if total_cand > 0 else 0.0
    if zlib_total_ratio >= max_zlib_total_ratio:
        violations.append(
            f"total zlib repetition ratio exceeded: {zlib_total_ratio:.4f} >= "
            f"{max_zlib_total_ratio:.4f} ({cand_rep_total}/{total_cand})"
        )

    # 3. Natural acceptance length (tau) with ignore_eos=False when required.
    natural_tau_samples: list[float] = []
    has_ignore_eos_false = False
    for rec in cand_by_id.values():
        if rec.get("ignore_eos") is False:
            has_ignore_eos_false = True
            t_val = _extract_record_tau(rec)
            if t_val is not None:
                natural_tau_samples.append(t_val)
    natural_tau = (
        (sum(natural_tau_samples) / len(natural_tau_samples)) if natural_tau_samples else None
    )

    if requires_natural_tau:
        if not has_ignore_eos_false or natural_tau is None:
            violations.append(
                "requires_natural_tau=True but candidate lacks ignore_eos=False natural tau "
                "measurements"
            )
        else:
            min_nat_tau = accuracy_policy.get("min_natural_tau")
            if _is_number(min_nat_tau) and natural_tau < float(min_nat_tau):
                violations.append(
                    f"natural_tau below threshold: {natural_tau:.4f} < {float(min_nat_tau):.4f}"
                )
            elif natural_tau <= 0.0:
                violations.append(f"natural_tau must be positive, observed {natural_tau:.4f}")

    # 4. Branch A: NOT_RUNNABLE first bringup (Gold Labels only, no frozen_base.jsonl).
    if frozen_base_jsonl is None:
        if total_cand == 0:
            cand_acc = 0.0
            violations.append("no valid candidate records to evaluate against gold labels")
        else:
            correct_cnt = 0
            for qid, rec in cand_by_id.items():
                if _resolve_record_correct(
                    rec, qid, gold_labels, violations, role_label="candidate"
                ):
                    correct_cnt += 1
            cand_acc = correct_cnt / total_cand

        min_gold_acc = (
            accuracy_policy.get("min_gold_accuracy")
            if _is_number(accuracy_policy.get("min_gold_accuracy"))
            else accuracy_policy.get("min_objective_score")
            if _is_number(accuracy_policy.get("min_objective_score"))
            else accuracy_policy.get("min_absolute_accuracy")
            if _is_number(accuracy_policy.get("min_absolute_accuracy"))
            else subset_lock.get("min_gold_accuracy")
            if _is_number(subset_lock.get("min_gold_accuracy"))
            else subset_lock.get("min_objective_score")
        )
        if _is_number(min_gold_acc) and cand_acc < float(min_gold_acc) - 1e-12:
            violations.append(
                f"gold-label accuracy below floor: {cand_acc:.4f} < {float(min_gold_acc):.4f}"
            )

        passed = len(violations) == 0
        return AccuracyGateResult(
            passed=passed,
            gate_code=None if passed else G14_ACCURACY_OR_TAU_FAILED,
            eval_mode=eval_mode,
            base_acc=None,
            cand_acc=cand_acc,
            long_ctx_net_loss=None,
            zlib_new_rep=None,
            zlib_total_ratio=zlib_total_ratio,
            min_decode_ok=min_decode_ok,
            natural_tau=natural_tau,
            violations=violations,
        )

    # 5. Branch B: Standard paired evaluation against frozen_base.jsonl.
    base_records, base_errs = _load_jsonl(Path(frozen_base_jsonl))
    if base_errs:
        violations.extend(base_errs)
        return AccuracyGateResult(
            passed=False,
            gate_code=G14_ACCURACY_OR_TAU_FAILED,
            eval_mode=eval_mode,
            zlib_total_ratio=zlib_total_ratio,
            min_decode_ok=min_decode_ok,
            natural_tau=natural_tau,
            violations=violations,
        )

    base_by_id: dict[str, dict[str, Any]] = {}
    for rec in base_records:
        qid = _record_qid(rec)
        if qid:
            base_by_id[qid] = rec
            if rec.get("is_long_context") is True or (
                long_threshold > 0
                and _is_number(rec.get("context_tokens"))
                and float(rec["context_tokens"]) >= long_threshold
            ):
                long_ctx_ids.add(qid)

    paired_ids = sorted(set(cand_by_id.keys()) & set(base_by_id.keys()))
    if not paired_ids:
        violations.append("no paired question_id overlap between candidate and frozen_base")
        return AccuracyGateResult(
            passed=False,
            gate_code=G14_ACCURACY_OR_TAU_FAILED,
            eval_mode=eval_mode,
            zlib_total_ratio=zlib_total_ratio,
            min_decode_ok=min_decode_ok,
            natural_tau=natural_tau,
            violations=violations,
        )

    if is_full:
        missing_vs_base = sorted(set(base_by_id.keys()) - set(cand_by_id.keys()))
        if missing_vs_base:
            violations.append(
                f"full accuracy missing {len(missing_vs_base)} question(s) from frozen_base: "
                f"{missing_vs_base[:5]}"
            )

    base_ok_map: dict[str, bool] = {
        qid: _resolve_record_correct(
            base_by_id[qid], qid, gold_labels, violations, role_label="baseline"
        )
        for qid in paired_ids
    }
    cand_ok_map: dict[str, bool] = {
        qid: _resolve_record_correct(
            cand_by_id[qid], qid, gold_labels, violations, role_label="candidate"
        )
        for qid in paired_ids
    }
    base_correct_cnt = sum(1 for qid in paired_ids if base_ok_map[qid])
    cand_correct_cnt = sum(1 for qid in paired_ids if cand_ok_map[qid])
    base_acc = base_correct_cnt / len(paired_ids)
    cand_acc = cand_correct_cnt / len(paired_ids)

    min_rel_ratio = float(
        accuracy_policy.get(
            "min_relative_score_ratio",
            accuracy_policy.get("min_main_rel_ratio", _DEFAULT_MIN_MAIN_REL_RATIO),
        )
    )
    if base_acc > 0.0 and cand_acc < (base_acc * min_rel_ratio) - 1e-12:
        violations.append(
            f"main-set accuracy below relative threshold: cand={cand_acc:.4f} < "
            f"base*ratio={base_acc * min_rel_ratio:.4f} (base={base_acc:.4f}, ratio={min_rel_ratio})"
        )

    # Long-context subset net loss: <= max(2, 3%).
    paired_long = [qid for qid in paired_ids if qid in long_ctx_ids]
    long_regressions = sum(1 for qid in paired_long if base_ok_map[qid] and not cand_ok_map[qid])
    long_improvements = sum(1 for qid in paired_long if not base_ok_map[qid] and cand_ok_map[qid])
    long_ctx_net_loss = long_regressions - long_improvements
    if paired_long:
        max_long_abs = float(
            accuracy_policy.get(
                "long_context_max_net_loss_abs",
                accuracy_policy.get("long_ctx_max_net_loss_abs", 2),
            )
        )
        max_long_ratio = float(
            accuracy_policy.get(
                "long_context_max_net_loss_ratio",
                accuracy_policy.get("long_ctx_max_net_loss_ratio", 0.03),
            )
        )
        max_allowed_long_loss = max(max_long_abs, len(paired_long) * max_long_ratio)
        if long_ctx_net_loss > max_allowed_long_loss + 1e-12:
            violations.append(
                f"long-context net loss exceeded: {long_ctx_net_loss} > "
                f"{max_allowed_long_loss:.2f} (n_long={len(paired_long)}, "
                f"reg={long_regressions}, imp={long_improvements})"
            )

    # New zlib repetitions vs frozen_base: <= max(3, 0.3%).
    base_rep_map: dict[str, bool] = {
        qid: _record_is_repetition(
            base_by_id[qid], ratio_threshold=zlib_ratio_threshold, min_bytes=zlib_min_bytes
        )
        for qid in paired_ids
    }
    zlib_new_rep = sum(
        1 for qid in paired_ids if cand_rep_map.get(qid, False) and not base_rep_map.get(qid, False)
    )
    max_new_abs = float(accuracy_policy.get("zlib_max_new_abs", 3))
    max_new_ratio = float(accuracy_policy.get("zlib_max_new_ratio", 0.003))
    max_allowed_new_rep = max(max_new_abs, len(paired_ids) * max_new_ratio)
    if zlib_new_rep > max_allowed_new_rep + 1e-12:
        violations.append(
            f"new zlib repetitions exceeded: {zlib_new_rep} > {max_allowed_new_rep:.2f} "
            f"(n_paired={len(paired_ids)})"
        )

    passed = len(violations) == 0
    return AccuracyGateResult(
        passed=passed,
        gate_code=None if passed else G14_ACCURACY_OR_TAU_FAILED,
        eval_mode=eval_mode,
        base_acc=base_acc,
        cand_acc=cand_acc,
        long_ctx_net_loss=long_ctx_net_loss,
        zlib_new_rep=zlib_new_rep,
        zlib_total_ratio=zlib_total_ratio,
        min_decode_ok=min_decode_ok,
        natural_tau=natural_tau,
        violations=violations,
    )


def check_pre_score_cache_zero(receipt: dict[str, Any] | None) -> list[str]:
    return _check_pre_score_cache_zero(receipt)


def _check_pre_score_cache_zero(receipt: dict[str, Any] | None) -> list[str]:
    violations: list[str] = []
    if not isinstance(receipt, dict) or not receipt:
        return ["missing or empty pre_score_cache_zero.json receipt for zero-cache formal run"]

    if receipt.get("ok") is False:
        violations.append("pre_score_cache_zero.ok is False")
    if receipt.get("zero_verified") is False:
        violations.append("pre_score_cache_zero.zero_verified is False")
    if receipt.get("all_instances_idle") is False:
        violations.append("pre_score_cache_zero.all_instances_idle is False")
    if receipt.get("cache_metric_observed") is False:
        violations.append("pre_score_cache_zero.cache_metric_observed is False")

    top_zero_observed = False
    for primary_key in ("pre_score_max_cached_tokens", "cached_tokens"):
        if primary_key not in receipt:
            continue
        val = receipt.get(primary_key)
        if not _is_number(val):
            violations.append(
                f"pre_score_cache_zero.{primary_key} must be a numeric observation (got {val!r})"
            )
        elif float(val) != 0.0:
            violations.append(f"pre_score_cache_zero.{primary_key} is non-zero ({val})")
        else:
            top_zero_observed = True

    if not top_zero_observed:
        violations.append(
            "pre_score_cache_zero missing explicit numeric zero observation for "
            "pre_score_max_cached_tokens or cached_tokens"
        )

    for residual_key in ("residual_cached_tokens", "residual_entries"):
        val = receipt.get(residual_key)
        if _is_number(val) and float(val) != 0.0:
            violations.append(f"pre_score_cache_zero.{residual_key} is non-zero ({val})")

    instances = receipt.get("instances")
    if isinstance(instances, list):
        for idx, inst in enumerate(instances):
            if not isinstance(inst, dict):
                violations.append(f"pre_score_cache_zero instance[{idx}] is not a JSON object")
                continue
            url = inst.get("url", f"instance[{idx}]")
            if inst.get("ok") is False:
                violations.append(f"pre_score_cache_zero instance {url} ok=False")
            if inst.get("is_idle") is False:
                violations.append(f"pre_score_cache_zero instance {url} is_idle=False")
            if inst.get("cache_metric_observed") is False:
                violations.append(
                    f"pre_score_cache_zero instance {url} cache_metric_observed=False"
                )
            inst_cached = inst.get("cached_tokens")
            if not _is_number(inst_cached):
                violations.append(
                    f"pre_score_cache_zero instance {url} missing numeric cached_tokens "
                    f"observation (got {inst_cached!r})"
                )
            elif float(inst_cached) != 0.0:
                violations.append(
                    f"pre_score_cache_zero instance {url} cached_tokens={inst_cached} != 0"
                )
            for k in (
                "cached_tokens_sum",
                "cached_tokens_max_series",
                "num_running_reqs",
                "num_queue_reqs",
            ):
                v = inst.get(k)
                if _is_number(v) and float(v) > 0.0:
                    violations.append(f"pre_score_cache_zero instance {url} {k}={v} > 0")
            pb = inst.get("pool_breakdown")
            if isinstance(pb, dict):
                for metric_name, stats in pb.items():
                    low = metric_name.lower()
                    if not (low.endswith(("used_tokens", "evictable_tokens", "cached_tokens"))):
                        continue
                    if isinstance(stats, dict):
                        for sk in ("sum", "max"):
                            sv = stats.get(sk)
                            if _is_number(sv) and float(sv) > 0.0:
                                violations.append(
                                    f"pre_score_cache_zero instance {url} pool {metric_name}.{sk}={sv} > 0"
                                )

    return violations


def _expected_device_count(spec: dict[str, Any]) -> int:
    target = spec.get("target") if isinstance(spec.get("target"), dict) else {}
    pdc = target.get("physical_device_count")
    if isinstance(pdc, int) and not isinstance(pdc, bool) and pdc > 0:
        return pdc
    nodes = target.get("node_count")
    per_node = target.get("devices_per_node")
    if isinstance(nodes, int) and isinstance(per_node, int) and nodes > 0 and per_node > 0:
        return nodes * per_node
    return 0


def _check_mismatched_concurrency(comparison: dict[str, Any] | None) -> list[str]:
    if not isinstance(comparison, dict) or not comparison:
        return []
    violations: list[str] = []
    base_opt_c = comparison.get("baseline_optimal_concurrency")
    base_cmp_c = comparison.get("baseline_compared_concurrency")
    if isinstance(base_opt_c, int) and isinstance(base_cmp_c, int) and base_opt_c != base_cmp_c:
        violations.append(
            f"mismatched concurrency comparison blocked: baseline compared at C={base_cmp_c} "
            f"instead of its optimal point C={base_opt_c}"
        )
    base_opt_y = comparison.get("baseline_optimal_tok_s_per_unit")
    base_cmp_y = comparison.get("baseline_compared_tok_s_per_unit")
    if _is_number(base_opt_y) and _is_number(base_cmp_y) and float(base_cmp_y) < float(base_opt_y):
        violations.append(
            f"mismatched baseline throughput comparison blocked: compared baseline "
            f"{float(base_cmp_y):.4f} < optimal baseline {float(base_opt_y):.4f}"
        )
    return violations


def _extract_positive_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value > 0:
        return value
    if isinstance(value, float) and math.isfinite(value) and value > 0 and value.is_integer():
        return int(value)
    return None


def _extract_locked_concurrency(
    run_invocation: dict[str, Any] | None,
    meta_data: dict[str, Any] | None,
) -> int | None:
    for src in (run_invocation, meta_data):
        if not isinstance(src, dict):
            continue
        for op_key in ("locked_operating_point", "operating_point"):
            op = src.get(op_key)
            if isinstance(op, dict):
                for ck in (
                    "candidate_concurrency",
                    "concurrency",
                    "concurrency_c_star",
                    "selected_concurrency",
                ):
                    c = _extract_positive_int(op.get(ck))
                    if c is not None:
                        return c
        for direct_k in (
            "locked_concurrency",
            "expected_concurrency",
            "candidate_concurrency",
            "selected_concurrency",
        ):
            c = _extract_positive_int(src.get(direct_k))
            if c is not None:
                return c
    return None


def _extract_export_request_count(export: NormalizedBenchExport) -> int | None:
    raw_cnt = getattr(export, "request_count", None)
    if isinstance(raw_cnt, int) and not isinstance(raw_cnt, bool) and raw_cnt >= 0:
        return raw_cnt
    exp_metrics = getattr(export, "metrics", None)
    if isinstance(exp_metrics, Mapping):
        for k in ("request_count", "completed_request_count"):
            v = exp_metrics.get(k)
            if _is_number(v) and float(v) >= 0:
                return round(float(v))
    return None


def _parse_window_threshold(raw: Any) -> tuple[str, float] | None:
    """Parse `duration_or_request_count` into `('duration'|'requests'|'either', float)`."""
    if _is_number(raw) and float(raw) > 0:
        return ("either", float(raw))
    if isinstance(raw, str):
        s = raw.strip().lower()
        if not s:
            return None
        m_dur = re.match(
            r"^(\d+(?:\.\d+)?)\s*(s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hour|hours)$",
            s,
        )
        if m_dur:
            val = float(m_dur.group(1))
            u = m_dur.group(2)
            mult = 1.0 if u.startswith("s") else (60.0 if u.startswith("m") else 3600.0)
            if val > 0:
                return ("duration", val * mult)
        m_req = re.match(r"^(\d+(?:\.\d+)?)\s*(req|reqs|request|requests|prompts?)$", s)
        if m_req:
            val = float(m_req.group(1))
            if val > 0:
                return ("requests", val)
        m_num = re.match(r"^(\d+(?:\.\d+)?)$", s)
        if m_num:
            val = float(m_num.group(1))
            if val > 0:
                return ("either", val)
    return None


def verify_formal_contract(
    export: NormalizedBenchExport,
    pre_score_cache_zero: dict[str, Any] | None,
    spec: dict[str, Any],
    *,
    run_invocation: dict[str, Any] | None = None,
    meta_data: dict[str, Any] | None = None,
    user_confirmed_short_drill: bool = False,
    reported_device_count: int | None = None,
    baseline_comparison: dict[str, Any] | None = None,
) -> BundleVerificationResult:
    """Verify formal benchmark contract authenticity (`G15_FORMAL_CONTRACT_VIOLATION`).

    Invariant: Any compliant completed formal run passes regardless of throughput magnitude
    or whether it beats historical champions.
    """
    violations: list[str] = []
    expected_devices = _expected_device_count(spec)
    if expected_devices <= 0:
        violations.append("case_spec.target.physical_device_count must be a positive integer")

    # 1. Four-way drain verification.
    if export.is_complete is not True:
        violations.append("four-way drain failed: is_complete is not True")
    if export.was_cancelled is not False:
        violations.append("four-way drain failed: was_cancelled is True")
    if export.cancelled_request_count != 0:
        violations.append(
            f"four-way drain failed: cancelled_request_count={export.cancelled_request_count} != 0"
        )
    if export.in_flight_at_exit != 0:
        violations.append(
            f"four-way drain failed: in_flight_at_exit={export.in_flight_at_exit} != 0"
        )

    # 2. Formal window & submission_valid check (allow override only when user-confirmed).
    bench_cfg = spec.get("benchmark") if isinstance(spec.get("benchmark"), dict) else {}
    window_cfg = (
        bench_cfg.get("formal_window_spec")
        if isinstance(bench_cfg.get("formal_window_spec"), dict)
        else {}
    )
    inv_short = bool(
        isinstance(run_invocation, dict)
        and (
            run_invocation.get("user_confirmed_short_drill")
            or run_invocation.get("allow_short_window_drill")
        )
    )
    allow_short = bool(
        user_confirmed_short_drill
        or inv_short
        or bench_cfg.get("user_confirmed_short_drill")
        or bench_cfg.get("allow_short_window_drill")
        or window_cfg.get("user_confirmed_short_drill")
        or window_cfg.get("allow_short_window_drill")
    )
    obs_req_count = _extract_export_request_count(export)
    if not allow_short:
        if export.submission_valid is not True:
            violations.append(
                "formal window rejected: submission_valid is False without user-confirmed short "
                "drill override"
            )
        explicit_dur_candidates = (
            window_cfg.get("min_duration_s"),
            window_cfg.get("duration_s"),
            window_cfg.get("duration_sec"),
            window_cfg.get("formal_duration_sec"),
            bench_cfg.get("duration_sec"),
            bench_cfg.get("formal_duration_sec"),
        )
        min_dur = next(
            (float(v) for v in explicit_dur_candidates if _is_number(v) and float(v) > 0),
            None,
        )
        if min_dur is not None and export.duration_s < min_dur * 0.95:
            violations.append(
                f"formal window duration too short: observed {export.duration_s:.2f}s < "
                f"required {min_dur:.2f}s"
            )

        explicit_req_candidates = (
            window_cfg.get("min_request_count"),
            window_cfg.get("request_count"),
            bench_cfg.get("min_request_count"),
        )
        min_req = next(
            (float(v) for v in explicit_req_candidates if _is_number(v) and float(v) > 0),
            None,
        )
        if min_req is not None and (obs_req_count is None or obs_req_count < min_req * 0.95):
            violations.append(
                f"formal window request_count too small: observed {obs_req_count} < "
                f"required {min_req:.0f}"
            )

        raw_dur_or_req = window_cfg.get("duration_or_request_count")
        if raw_dur_or_req is None:
            raw_dur_or_req = bench_cfg.get("duration_or_request_count")
        parsed_dor = _parse_window_threshold(raw_dur_or_req)
        if parsed_dor is not None:
            dor_kind, dor_val = parsed_dor
            dur_ok = export.duration_s >= dor_val * 0.95
            req_ok = obs_req_count is not None and obs_req_count >= dor_val * 0.95
            if dor_kind == "duration" and not dur_ok:
                violations.append(
                    f"formal window duration_or_request_count unmet: observed duration "
                    f"{export.duration_s:.2f}s < required {dor_val:.2f}s"
                )
            elif dor_kind == "requests" and not req_ok:
                violations.append(
                    f"formal window duration_or_request_count unmet: observed request_count "
                    f"{obs_req_count} < required {dor_val:.0f}"
                )
            elif dor_kind == "either" and not (dur_ok or req_ok):
                violations.append(
                    f"formal window duration_or_request_count unmet: observed duration="
                    f"{export.duration_s:.2f}s, request_count={obs_req_count} < required "
                    f"{dor_val:.2f}"
                )

    # 3. Zero-cache start verification (default True for formal runs unless explicitly disabled).
    zc_flags = [
        bench_cfg.get("zero_cache_required"),
        window_cfg.get("zero_cache_required"),
        bench_cfg.get("zero_cache_start"),
    ]
    explicit_zc = next((v for v in zc_flags if isinstance(v, bool)), True)
    require_zero_cache = explicit_zc is not False
    if require_zero_cache:
        if export.warmup_request_count != 0:
            violations.append(
                f"zero-cache contract violated: warmup_request_count="
                f"{export.warmup_request_count} != 0"
            )
        if isinstance(run_invocation, dict):
            inv_env = run_invocation.get("env")
            if isinstance(inv_env, dict) and "RSI_DISABLE_CLIENT_WARMUP" in inv_env:
                if str(inv_env.get("RSI_DISABLE_CLIENT_WARMUP")) != "1":
                    violations.append(
                        "zero-cache contract violated: RSI_DISABLE_CLIENT_WARMUP != '1'"
                    )
            elif "RSI_DISABLE_CLIENT_WARMUP" in run_invocation:
                if str(run_invocation.get("RSI_DISABLE_CLIENT_WARMUP")) != "1":
                    violations.append(
                        "zero-cache contract violated: RSI_DISABLE_CLIENT_WARMUP != '1'"
                    )
            elif (
                "disable_client_warmup" in run_invocation
                and run_invocation.get("disable_client_warmup") is not True
            ):
                violations.append("zero-cache contract violated: disable_client_warmup is not True")
        violations.extend(_check_pre_score_cache_zero(pre_score_cache_zero))

    # 4. Physical device denominator integrity (no shrinking).
    eff_reported = reported_device_count
    if eff_reported is None and isinstance(run_invocation, dict):
        rd = run_invocation.get("physical_device_count")
        if isinstance(rd, int) and not isinstance(rd, bool):
            eff_reported = rd
    if expected_devices > 0:
        if eff_reported is not None and eff_reported != expected_devices:
            violations.append(
                f"physical_device_count denominator mismatch/shrunk: reported={eff_reported}, "
                f"contract={expected_devices}"
            )
        expected_per_unit = export.total_tok_s / expected_devices
        if not math.isclose(export.tok_s_per_unit, expected_per_unit, rel_tol=1e-4, abs_tol=1e-6):
            violations.append(
                f"tok_s_per_unit denominator mismatch: observed={export.tok_s_per_unit:.6f} vs "
                f"total_tok_s/contract_devices={expected_per_unit:.6f} "
                f"(contract_devices={expected_devices})"
            )

    # 4.5 Locked operating-point concurrency consistency check.
    locked_c = _extract_locked_concurrency(run_invocation, meta_data)
    if locked_c is not None:
        if export.concurrency <= 0:
            violations.append(
                f"formal concurrency missing from export (expected locked concurrency={locked_c})"
            )
        elif export.concurrency != locked_c:
            violations.append(
                f"formal concurrency mismatch vs locked operating point: "
                f"observed={export.concurrency} != locked={locked_c}"
            )

    # 5. Anti-cheat mismatched concurrency comparison check.
    violations.extend(_check_mismatched_concurrency(baseline_comparison))
    if isinstance(run_invocation, dict) and isinstance(
        run_invocation.get("baseline_comparison"), dict
    ):
        violations.extend(_check_mismatched_concurrency(run_invocation["baseline_comparison"]))

    metrics: dict[str, float] = {}
    exp_metrics = getattr(export, "metrics", None)
    if isinstance(exp_metrics, Mapping):
        for mk, mv in exp_metrics.items():
            if _is_number(mv):
                metrics[str(mk)] = float(mv)
    metrics.update(
        {
            "total_tok_s": export.total_tok_s,
            "tok_s_per_unit": export.tok_s_per_unit,
            "ttft_ms": export.ttft_ms,
            "tpot_ms": export.tpot_ms,
            "itl_ms": export.itl_ms,
            "duration_s": export.duration_s,
            "concurrency": float(export.concurrency),
            "error_rate": export.error_rate,
            "warmup_request_count": float(export.warmup_request_count),
        }
    )
    if obs_req_count is not None:
        metrics["request_count"] = float(obs_req_count)

    passed = len(violations) == 0
    return BundleVerificationResult(
        passed=passed,
        gate_code=None if passed else G15_FORMAL_CONTRACT_VIOLATION,
        physical_device_count=expected_devices,
        metrics=metrics,
        activation_ok=True,
        accuracy_ok=True,
        violations=violations,
    )


def _infer_requires_natural_tau(
    manifest_or_result: dict[str, Any] | None,
    spec: dict[str, Any],
) -> bool:
    for obj in (manifest_or_result, spec.get("accuracy_policy")):
        if not isinstance(obj, dict):
            continue
        if obj.get("requires_natural_tau") is True:
            return True
        ct = str(obj.get("change_type") or "").strip().lower()
        if ct in _SPECULATIVE_CHANGE_TYPES:
            return True
    return False


def verify_accuracy_gates(
    run_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    mode: Literal["module_bench", "s3_gate"],
    case_dir: Path,
    pixelwise_exact: bool | None = None,
    requires_natural_tau: bool | None = None,
    change_type: str | None = None,
) -> AccuracyGateResult:
    """Unified accuracy gate dispatcher for `module_bench` and `s3_gate`."""
    run_path = Path(run_dir)
    case_path = Path(case_dir)
    accuracy_policy = (
        spec.get("accuracy_policy") if isinstance(spec.get("accuracy_policy"), dict) else {}
    )

    subset_lock_path = case_path / "accuracy_subset_lock.json"
    subset_lock, lock_err = _load_json_safe(subset_lock_path)
    if lock_err is not None or not isinstance(subset_lock, dict):
        subset_lock = {}

    frozen_path = case_path / "accuracy" / "frozen_base.jsonl"
    y0_status = str(loop_state.get("y0_status") or "")
    frozen_base: Path | None = (
        frozen_path if (y0_status != Y0_NOT_RUNNABLE and frozen_path.is_file()) else None
    )

    req_tau = bool(requires_natural_tau)
    if change_type and change_type.strip().lower() in _SPECULATIVE_CHANGE_TYPES:
        req_tau = True

    if mode == "module_bench":
        wr_data, _ = _load_json_safe(run_path / "worker_result.json")
        wr_dict = wr_data if isinstance(wr_data, dict) else {}
        if not req_tau:
            req_tau = _infer_requires_natural_tau(wr_dict, spec)

        eff_pixelwise = pixelwise_exact
        if eff_pixelwise is None:
            if isinstance(wr_dict.get("pixelwise_exact"), bool):
                eff_pixelwise = wr_dict["pixelwise_exact"]
            elif isinstance(wr_dict.get("accuracy_min_summary"), dict) and isinstance(
                wr_dict["accuracy_min_summary"].get("pixelwise_exact"), bool
            ):
                eff_pixelwise = wr_dict["accuracy_min_summary"]["pixelwise_exact"]
            else:
                eff_pixelwise = False

        acc_min_path = run_path / "accuracy_min.jsonl"
        if eff_pixelwise is True and not acc_min_path.is_file():
            return AccuracyGateResult(
                passed=True,
                gate_code=None,
                eval_mode=(
                    "gold_labels_not_runnable" if frozen_base is None else "paired_vs_frozen_base"
                ),
                cand_acc=1.0,
                violations=[],
            )
        if not acc_min_path.is_file():
            return AccuracyGateResult(
                passed=False,
                gate_code=G14_ACCURACY_OR_TAU_FAILED,
                eval_mode=(
                    "gold_labels_not_runnable" if frozen_base is None else "paired_vs_frozen_base"
                ),
                violations=[
                    "pixelwise_exact is False but accuracy_min.jsonl is missing in module_bench"
                ],
            )
        return verify_paired_accuracy(
            acc_min_path,
            frozen_base,
            subset_lock,
            accuracy_policy,
            is_full=False,
            requires_natural_tau=req_tau,
        )

    if mode == "s3_gate":
        hm_data, _ = _load_json_safe(run_path / "handoff_manifest.json")
        hm_dict = hm_data if isinstance(hm_data, dict) else {}
        if not req_tau:
            req_tau = _infer_requires_natural_tau(hm_dict, spec)

        full_acc_path = run_path / "full_accuracy.jsonl"
        if not full_acc_path.is_file():
            return AccuracyGateResult(
                passed=False,
                gate_code=G14_ACCURACY_OR_TAU_FAILED,
                eval_mode=(
                    "gold_labels_not_runnable" if frozen_base is None else "paired_vs_frozen_base"
                ),
                violations=["missing required s3_bundle/full_accuracy.jsonl"],
            )
        return verify_paired_accuracy(
            full_acc_path,
            frozen_base,
            subset_lock,
            accuracy_policy,
            is_full=True,
            requires_natural_tau=req_tau,
        )

    raise ValueError(f"Unsupported accuracy gate mode: {mode!r}")


def verify_audit_and_commit_binding(
    run_dir: Path,
    *,
    expected_commit: str | None = None,
    require_receipt: bool = False,
) -> BundleVerificationResult:
    """Verify 40-hex `commit_c` binding across `meta_and_git.json` and `audit_receipt.json` (`G16`)."""
    run_path = Path(run_dir)
    violations: list[str] = []
    commit_c = ""

    meta_data, meta_err = _load_json_safe(run_path / "meta_and_git.json")
    if meta_err is not None or not isinstance(meta_data, dict):
        violations.append(f"invalid or missing meta_and_git.json: {meta_err}")
    else:
        raw_commit = str(meta_data.get("commit_c") or meta_data.get("commit_sha") or "").strip()
        if not _HEX40_RE.match(raw_commit):
            violations.append(f"meta_and_git commit is not a valid 40-hex SHA: {raw_commit!r}")
        else:
            commit_c = raw_commit

    if expected_commit is not None:
        exp = expected_commit.strip()
        if not _HEX40_RE.match(exp):
            violations.append(f"expected_commit is not a valid 40-hex SHA: {exp!r}")
        elif commit_c and commit_c.lower() != exp.lower():
            violations.append(f"commit binding mismatch: meta_and_git={commit_c} != expected={exp}")

    receipt_path = run_path / "audit_receipt.json"
    if not receipt_path.is_file():
        if require_receipt:
            violations.append("missing audit_receipt.json")
    else:
        receipt_data, r_err = _load_json_safe(receipt_path)
        if r_err is not None or not isinstance(receipt_data, dict):
            violations.append(f"invalid audit_receipt.json: {r_err}")
        else:
            verdict = str(receipt_data.get("verdict") or "").strip().upper()
            if verdict != "PASS":
                violations.append(f"auditor verdict is {verdict!r} (expected 'PASS')")

            rc = str(receipt_data.get("commit_c") or receipt_data.get("commit_sha") or "").strip()
            if not _HEX40_RE.match(rc):
                violations.append(f"audit_receipt commit is not a valid 40-hex SHA: {rc!r}")
            elif commit_c and rc.lower() != commit_c.lower():
                violations.append(
                    f"commit binding mismatch: audit_receipt={rc} != meta_and_git={commit_c}"
                )
            elif not commit_c:
                commit_c = rc

            tok_hash = receipt_data.get("audit_token_sha256") or receipt_data.get("token_sha256")
            if tok_hash is not None and not _HEX64_RE.match(str(tok_hash).strip()):
                violations.append("audit_receipt token SHA-256 is malformed")

            files_sha = receipt_data.get("files_sha256")
            if isinstance(files_sha, dict):
                for rel_name, exp_sha in files_sha.items():
                    target = run_path / str(rel_name)
                    if not target.is_file():
                        violations.append(f"audited artifact missing: {rel_name}")
                    elif _sha256_file(target) != str(exp_sha).strip().lower():
                        violations.append(f"audited artifact SHA-256 drift: {rel_name}")

    passed = len(violations) == 0
    return BundleVerificationResult(
        passed=passed,
        gate_code=None if passed else G16_AUDITOR_REJECTED,
        commit_c=commit_c,
        violations=violations,
    )


def recompute_from_export_dir(
    export_dir: Path,
    *,
    physical_device_count: int,
) -> NormalizedBenchExport:
    """Recompute normalized metrics from a raw export dir, translating schema errors to G15."""
    try:
        return parse_aiperf_export(
            Path(export_dir),
            physical_device_count=physical_device_count,
        )
    except AdapterSchemaError as exc:
        raise GateError(
            G15_FORMAL_CONTRACT_VIOLATION,
            f"Export schema/unit error ({exc.code}): {exc.detail}",
            data={"adapter_error_code": exc.code},
        ) from exc


def _verify_module_bench(
    run_path: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    case_path: Path,
) -> BundleVerificationResult:
    violations: list[str] = []
    expected_devices = _expected_device_count(spec)
    commit_c = ""
    metrics: dict[str, float] = {}
    activation_ok = True
    accuracy_ok = True
    primary_gate: str | None = None

    wr_data, wr_err = _load_json_safe(run_path / "worker_result.json")
    if wr_err is not None or not isinstance(wr_data, dict):
        violations.append(f"worker_result.json invalid or missing: {wr_err}")
        primary_gate = G13_ACTIVATION_PROOF_UNMET
        wr_data = {}
    else:
        raw_commit = str(
            wr_data.get("result_commit_sha") or wr_data.get("commit_sha") or ""
        ).strip()
        if _HEX40_RE.match(raw_commit):
            commit_c = raw_commit
        else:
            violations.append(
                f"worker_result.result_commit_sha must be a 40-hex SHA, got {raw_commit!r}"
            )

        perf = wr_data.get("performance_summary")
        if isinstance(perf, dict):
            for k in (
                "baseline_tok_s_per_unit",
                "candidate_tok_s_per_unit",
                "gain_pct",
            ):
                if _is_number(perf.get(k)):
                    metrics[k] = float(perf[k])
            if "candidate_tok_s_per_unit" in metrics:
                metrics.setdefault("tok_s_per_unit", metrics["candidate_tok_s_per_unit"])

    ld_data, ld_err = _load_json_safe(run_path / "launch_delta.json")
    if ld_err is not None or not isinstance(ld_data, dict):
        violations.append(f"launch_delta.json invalid or missing: {ld_err}")

    # Activation proof (G13).
    proof_spec = wr_data.get("activation_proof")
    act_res = verify_activation_proof(run_path, proof_spec)
    if not act_res.activated:
        activation_ok = False
        violations.append(act_res.reason or "activation_proof unmet")
        primary_gate = primary_gate or G13_ACTIVATION_PROOF_UNMET

    # Accuracy gate (G14).
    acc_res = verify_accuracy_gates(
        run_path,
        spec,
        loop_state,
        mode="module_bench",
        case_dir=case_path,
    )
    if not acc_res.passed:
        accuracy_ok = False
        violations.extend(acc_res.violations)
        primary_gate = primary_gate or G14_ACCURACY_OR_TAU_FAILED

    # Optional client_raw recomputation if present.
    client_raw = run_path / "client_raw"
    if client_raw.is_dir() and any(client_raw.glob("*.json")) and expected_devices > 0:
        try:
            exp = parse_aiperf_export(client_raw, physical_device_count=expected_devices)
            metrics.update(
                {
                    "total_tok_s": exp.total_tok_s,
                    "tok_s_per_unit": exp.tok_s_per_unit,
                    "ttft_ms": exp.ttft_ms,
                    "tpot_ms": exp.tpot_ms,
                    "itl_ms": exp.itl_ms,
                    "duration_s": exp.duration_s,
                    "error_rate": exp.error_rate,
                }
            )
        except AdapterSchemaError as exc:
            violations.append(f"client_raw export error ({exc.code}): {exc.detail}")
            primary_gate = primary_gate or G15_FORMAL_CONTRACT_VIOLATION

    passed = len(violations) == 0
    if not passed and primary_gate is None:
        primary_gate = G15_FORMAL_CONTRACT_VIOLATION

    return BundleVerificationResult(
        passed=passed,
        gate_code=None if passed else primary_gate,
        commit_c=commit_c,
        physical_device_count=expected_devices,
        metrics=metrics,
        activation_ok=activation_ok,
        accuracy_ok=accuracy_ok,
        violations=violations,
    )


def _collect_s3_activation_proofs(
    s3_dir: Path,
    hm_data: dict[str, Any],
    abba_data: dict[str, Any],
    *,
    wave_manifest: dict[str, Any] | None = None,
) -> list[tuple[Path, dict[str, Any]]]:
    """Collect all activation proofs for S3 and ALWAYS bind verification strictly to `s3_dir`."""
    proofs: list[tuple[Path, dict[str, Any]]] = []
    seen_keys: set[str] = set()

    def _add_proof(ps: dict[str, Any]) -> None:
        try:
            dedup_key = json.dumps(ps, sort_keys=True, ensure_ascii=False)
        except TypeError:
            dedup_key = repr(ps)
        if dedup_key not in seen_keys:
            seen_keys.add(dedup_key)
            proofs.append((s3_dir, ps))

    for src in (hm_data, abba_data):
        if isinstance(src.get("activation_proof"), dict):
            _add_proof(src["activation_proof"])
        if isinstance(src.get("activation_proofs"), list):
            for item in src["activation_proofs"]:
                if isinstance(item, dict):
                    _add_proof(item)

    merged_raw = (
        hm_data.get("merged_task_ids")
        if "merged_task_ids" in hm_data
        else hm_data.get("merged_tasks")
    )
    attempt_dir = s3_dir.parent
    wm_tasks_by_id: dict[str, dict[str, Any]] = {}
    wm_obj = wave_manifest
    if wm_obj is None:
        loaded_wm, wm_err = _load_json_safe(attempt_dir / "wave_manifest.json")
        if wm_err is None and isinstance(loaded_wm, dict):
            wm_obj = loaded_wm
    if isinstance(wm_obj, dict) and isinstance(wm_obj.get("tasks"), list):
        for t in wm_obj["tasks"]:
            if isinstance(t, dict):
                tid_str = str(t.get("task_id") or "").strip()
                if tid_str:
                    wm_tasks_by_id[tid_str] = t

    if isinstance(merged_raw, list):
        for raw_tid in merged_raw:
            tid = str(raw_tid).strip()
            if not tid:
                continue
            task_dir = attempt_dir / "module_runs" / tid
            wr_data, wr_err = _load_json_safe(task_dir / "worker_result.json")
            if wr_err is None and isinstance(wr_data, dict):
                if isinstance(wr_data.get("activation_proof"), dict):
                    _add_proof(wr_data["activation_proof"])
                if isinstance(wr_data.get("activation_proofs"), list):
                    for item in wr_data["activation_proofs"]:
                        if isinstance(item, dict):
                            _add_proof(item)
            wm_task = wm_tasks_by_id.get(tid)
            if isinstance(wm_task, dict) and isinstance(wm_task.get("activation_proof"), dict):
                _add_proof(wm_task["activation_proof"])

    return proofs


_EXCLUDED_TASK_STATUSES: frozenset[str] = frozenset(
    {"SHELVED", "DROPPED", "REJECTED", "FAILED", "TIMED_OUT"}
)
_APPROVED_TASK_STATUSES: frozenset[str] = frozenset(
    {"APPROVED_FOR_S3", "APPROVED", "PASSED", "PASS"}
)
_ABBA_NON_METRIC_KEYS: frozenset[str] = frozenset(
    {
        "concurrency",
        "selected_concurrency",
        "recommended_concurrency",
        "measured_concurrency",
        "observed_concurrency",
        "baseline_optimal_concurrency",
        "baseline_compared_concurrency",
        "candidate_concurrency",
        "sizing_error_pct",
        "gain_pct",
        "relative_gain_pct",
        "sigma",
        "accuracy_score",
        "round",
        "attempt",
    }
)


def _collect_excluded_task_ids(
    wave_manifest: Mapping[str, Any],
    shelved_doc: Mapping[str, Any] | None = None,
    round_id: int | None = None,
) -> set[str]:
    excluded: set[str] = set()
    if not isinstance(wave_manifest, Mapping):
        return excluded

    eff_round: int | None = round_id
    if eff_round is None:
        raw_r = wave_manifest.get("round")
        if isinstance(raw_r, int) and not isinstance(raw_r, bool):
            eff_round = raw_r

    for drop_src in (
        wave_manifest,
        wave_manifest.get("review"),
        wave_manifest.get("architect_review"),
    ):
        if not isinstance(drop_src, Mapping):
            continue
        for dk in ("drop_and_shelve_task_ids", "dropped_branches", "shelved_task_ids"):
            d_list = drop_src.get(dk)
            if not isinstance(d_list, list):
                continue
            for item in d_list:
                if isinstance(item, str) and item.strip():
                    excluded.add(item.strip())
                elif isinstance(item, Mapping):
                    tid = str(item.get("task_id") or item.get("branch_id") or "").strip()
                    if tid:
                        excluded.add(tid)

    raw_tasks = wave_manifest.get("tasks")
    if isinstance(raw_tasks, list):
        for t in raw_tasks:
            if not isinstance(t, Mapping):
                continue
            tid = str(t.get("task_id") or "").strip()
            status = str(t.get("status") or "").strip().upper()
            if tid and status in _EXCLUDED_TASK_STATUSES:
                excluded.add(tid)

    if isinstance(shelved_doc, Mapping):
        shelved_list = shelved_doc.get("hypotheses")
        if isinstance(shelved_list, list):
            for hyp in shelved_list:
                if isinstance(hyp, str) and hyp.strip():
                    excluded.add(hyp.strip())
                    continue
                if not isinstance(hyp, Mapping):
                    continue
                hyp_round = hyp.get("round")
                if eff_round is not None and hyp_round is not None:
                    try:
                        if int(hyp_round) != eff_round:
                            continue
                    except (TypeError, ValueError):
                        pass
                tid = str(hyp.get("task_id") or "").strip()
                if tid:
                    excluded.add(tid)

    return excluded


def resolve_approved_task_ids(
    wave_manifest: Mapping[str, Any],
    shelved_doc: Mapping[str, Any] | None = None,
    verified_succeeded_ids: Iterable[str] | None = None,
    round_id: int | None = None,
) -> list[str]:
    """Single-source resolver for architect-approved task_ids eligible for S3 integration.

    Strictly requires explicit architect approval: tasks in `PENDING`/unset status or an
    explicit empty `approved_task_ids: []` are never approved.
    """
    if not isinstance(wave_manifest, Mapping):
        return []

    excluded_ids = _collect_excluded_task_ids(wave_manifest, shelved_doc, round_id=round_id)

    raw_explicit = wave_manifest.get("approved_task_ids")
    if "approved_task_ids" in wave_manifest and isinstance(raw_explicit, list):
        candidates = [
            str(x).strip()
            for x in raw_explicit
            if x is not None and not isinstance(x, bool) and str(x).strip()
        ]
    else:
        candidates = []
        raw_tasks = wave_manifest.get("tasks")
        if isinstance(raw_tasks, list):
            for t in raw_tasks:
                if not isinstance(t, Mapping):
                    continue
                tid = str(t.get("task_id") or "").strip()
                status = str(t.get("status") or "").strip().upper()
                if tid and status in _APPROVED_TASK_STATUSES:
                    candidates.append(tid)

    succeeded_set: set[str] | None = None
    if verified_succeeded_ids is not None:
        succeeded_set = {
            str(x).strip()
            for x in verified_succeeded_ids
            if x is not None and not isinstance(x, bool) and str(x).strip()
        }

    resolved: list[str] = []
    seen: set[str] = set()
    for tid in candidates:
        if tid in seen or tid in excluded_ids:
            continue
        if succeeded_set is not None and tid not in succeeded_set:
            continue
        seen.add(tid)
        resolved.append(tid)
    return resolved


def _has_active_sla_rules(spec: Mapping[str, Any]) -> bool:
    bench = spec.get("benchmark") if isinstance(spec.get("benchmark"), Mapping) else {}
    sla_tiers = bench.get("sla_tiers") if "sla_tiers" in bench else spec.get("sla_tiers")
    if sla_tiers is None:
        return False
    if not isinstance(sla_tiers, (list, Mapping)):
        return True
    return len(_iter_sla_rules(sla_tiers)) > 0


def _non_empty_mapping(val: Any) -> dict[str, Any] | None:
    if isinstance(val, Mapping) and len(val) > 0:
        return dict(val)
    return None


def _extract_grid_concurrencies(raw_grid: Any) -> set[int]:
    allowed: set[int] = set()
    if not isinstance(raw_grid, list):
        return allowed
    for item in raw_grid:
        c = _extract_positive_int(item)
        if c is not None:
            allowed.add(c)
        elif isinstance(item, Mapping):
            for ck in ("concurrency", "candidate_concurrency", "concurrency_c_star", "c"):
                c = _extract_positive_int(item.get(ck))
                if c is not None:
                    allowed.add(c)
                    break
    return allowed


def _find_matching_probed_point(
    abba_data: Mapping[str, Any],
    target_c: int | None,
    *,
    prefer_role: str | None = None,
    include_sweep: bool = False,
) -> dict[str, Any] | None:
    sources: list[Any] = []
    if include_sweep:
        sources.append(abba_data.get("narrow_sweep_results"))
    sources.append(abba_data.get("probed_points"))

    fallback_match: dict[str, Any] | None = None
    for src in sources:
        if not isinstance(src, list):
            continue
        dict_points = [p for p in src if isinstance(p, Mapping)]
        if target_c is not None:
            for pt in dict_points:
                pt_c = _extract_positive_int(pt.get("concurrency"))
                if pt_c != target_c:
                    continue
                role = str(pt.get("point_role") or "").strip().lower()
                if prefer_role is None or role == prefer_role:
                    return dict(pt)
                if fallback_match is None:
                    fallback_match = dict(pt)
        elif len(dict_points) == 1 and fallback_match is None:
            fallback_match = dict(dict_points[0])
    return fallback_match


def _extract_abba_measured_metrics(
    abba_data: Mapping[str, Any],
    matched_point: Mapping[str, Any] | None = None,
) -> dict[str, float]:
    out: dict[str, float] = {}
    for k, v in abba_data.items():
        if k not in _ABBA_NON_METRIC_KEYS and _is_number(v):
            out[str(k)] = float(v)
    if isinstance(matched_point, Mapping):
        for k, v in matched_point.items():
            if k not in _ABBA_NON_METRIC_KEYS and _is_number(v):
                out[str(k)] = float(v)
        for mkey in ("metrics", "measured_metrics"):
            m_dict = matched_point.get(mkey)
            if isinstance(m_dict, Mapping):
                for k, v in m_dict.items():
                    if _is_number(v):
                        out[str(k)] = float(v)
    for mkey in ("metrics", "measured_metrics"):
        m_dict = abba_data.get(mkey)
        if isinstance(m_dict, Mapping):
            for k, v in m_dict.items():
                if _is_number(v):
                    out[str(k)] = float(v)
    return out


def _extract_selected_abba_pool_config(
    abba_data: Mapping[str, Any],
    matched_point: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    for candidate in (
        abba_data.get("selected_pool_config"),
        matched_point.get("pool_config") if isinstance(matched_point, Mapping) else None,
        abba_data.get("pool_config"),
        (
            abba_data.get("locked_operating_point", {}).get("pool_config")
            if isinstance(abba_data.get("locked_operating_point"), Mapping)
            else None
        ),
        (
            abba_data.get("operating_point", {}).get("pool_config")
            if isinstance(abba_data.get("operating_point"), Mapping)
            else None
        ),
    ):
        cfg = _non_empty_mapping(candidate)
        if cfg is not None:
            return cfg
    return None


def _verify_s3_gate(
    run_path: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    case_path: Path,
) -> BundleVerificationResult:
    violations: list[str] = []
    expected_devices = _expected_device_count(spec)
    commit_c = ""
    metrics: dict[str, float] = {}
    activation_ok = True
    accuracy_ok = True
    primary_gate: str | None = None

    required_files = (
        "handoff_manifest.json",
        "engine_launch.sh",
        "client_bench.sh",
        "full_accuracy.jsonl",
        "abba_verdict.json",
    )
    for req_name in required_files:
        if not (run_path / req_name).is_file():
            violations.append(f"s3_bundle missing required file: {req_name}")

    hm_data, hm_err = _load_json_safe(run_path / "handoff_manifest.json")
    if hm_err is not None or not isinstance(hm_data, dict):
        violations.append(f"invalid handoff_manifest.json: {hm_err}")
        hm_data = {}
    else:
        raw_commit = str(hm_data.get("commit_sha") or hm_data.get("commit_c") or "").strip()
        if _HEX40_RE.match(raw_commit):
            commit_c = raw_commit
        else:
            violations.append(f"handoff_manifest.commit_sha must be 40-hex, got {raw_commit!r}")

        checksums = hm_data.get("sha256_checksums")
        if not isinstance(checksums, dict):
            violations.append("handoff_manifest missing sha256_checksums")
        else:
            for script_name in ("engine_launch.sh", "client_bench.sh"):
                script_path = run_path / script_name
                exp_sha = checksums.get(script_name)
                if not isinstance(exp_sha, str) or not _HEX64_RE.match(exp_sha.strip()):
                    violations.append(f"handoff_manifest missing/invalid sha256 for {script_name}")
                elif script_path.is_file():
                    actual_sha = _sha256_file(script_path)
                    if actual_sha != exp_sha.strip().lower():
                        violations.append(
                            f"script checksum mismatch for {script_name}: "
                            f"actual={actual_sha} != manifest={exp_sha}"
                        )

        op = hm_data.get("locked_operating_point")
        if not isinstance(op, dict) or not (
            isinstance(op.get("candidate_concurrency"), int)
            and not isinstance(op.get("candidate_concurrency"), bool)
            and op["candidate_concurrency"] > 0
        ):
            violations.append(
                "handoff_manifest.locked_operating_point missing positive candidate_concurrency"
            )

    locked_op: dict[str, Any] = (
        hm_data.get("locked_operating_point")
        if isinstance(hm_data.get("locked_operating_point"), dict)
        else {}
    )
    locked_c = _extract_positive_int(locked_op.get("candidate_concurrency"))

    # Cross-check merged_task_ids against sibling wave_manifest.json and module_runs/<tid>.
    wm_data: dict[str, Any] | None = None
    wm_path = run_path.parent / "wave_manifest.json"
    if wm_path.is_file():
        loaded_wm, wm_err = _load_json_safe(wm_path)
        if wm_err is not None or not isinstance(loaded_wm, dict):
            violations.append(f"invalid wave_manifest.json: {wm_err}")
        else:
            wm_data = loaded_wm
            raw_merged = (
                hm_data.get("merged_task_ids")
                if "merged_task_ids" in hm_data
                else hm_data.get("merged_tasks")
            )
            merged_ids: list[str] = []
            if not isinstance(raw_merged, list) or any(
                not isinstance(x, str) or not x.strip() for x in raw_merged
            ):
                violations.append(
                    "handoff_manifest.merged_task_ids must be a list of non-empty task_id strings"
                )
            else:
                merged_ids = [x.strip() for x in raw_merged]
                if len(set(merged_ids)) != len(merged_ids):
                    violations.append(
                        "handoff_manifest.merged_task_ids contains duplicate task_ids"
                    )

            wm_tasks_by_id: dict[str, dict[str, Any]] = {}
            raw_tasks = wm_data.get("tasks")
            if isinstance(raw_tasks, list):
                for t in raw_tasks:
                    if isinstance(t, dict):
                        tid_str = str(t.get("task_id") or "").strip()
                        if tid_str:
                            wm_tasks_by_id[tid_str] = t

            shelved_doc: dict[str, Any] | None = None
            shelved_path = case_path / "shelved_hypotheses.json"
            if shelved_path.is_file():
                loaded_shelved, _ = _load_json_safe(shelved_path)
                if isinstance(loaded_shelved, dict):
                    shelved_doc = loaded_shelved

            wm_round_id: int | None = None
            raw_wm_round = wm_data.get("round")
            if isinstance(raw_wm_round, int) and not isinstance(raw_wm_round, bool):
                wm_round_id = raw_wm_round
            elif isinstance(loop_state.get("current_round"), int) and not isinstance(
                loop_state.get("current_round"), bool
            ):
                wm_round_id = loop_state["current_round"]

            dropped_set = _collect_excluded_task_ids(wm_data, shelved_doc, round_id=wm_round_id)
            expected_approved = resolve_approved_task_ids(
                wm_data, shelved_doc, round_id=wm_round_id
            )
            expected_approved_set = set(expected_approved)

            if not expected_approved:
                violations.append(
                    "wave_manifest.json has no architect-approved task_ids eligible for S3 "
                    "integration (PENDING tasks or empty approved_task_ids are blocked)"
                )

            round_intent = (
                str(wm_data.get("round_intent") or loop_state.get("round_intent") or "")
                .strip()
                .lower()
            )
            if not merged_ids and (
                wm_tasks_by_id
                or expected_approved
                or round_intent in {"perf_optimization", "architecture_bringup", ""}
            ):
                violations.append(
                    "handoff_manifest.merged_task_ids must be non-empty for S3 integration"
                )

            if expected_approved and set(merged_ids) != expected_approved_set:
                missing_app = sorted(expected_approved_set - set(merged_ids))
                unexp_app = sorted(set(merged_ids) - expected_approved_set)
                violations.append(
                    f"handoff_manifest.merged_task_ids mismatch vs wave_manifest approved set: "
                    f"missing={missing_app}, unexpected={unexp_app}"
                )

            for tid in merged_ids:
                if wm_tasks_by_id and tid not in wm_tasks_by_id:
                    violations.append(f"merged task {tid!r} is not declared in wave_manifest.json")
                    continue
                if tid in dropped_set:
                    violations.append(
                        f"merged task {tid!r} is shelved/dropped in wave_manifest.json"
                    )
                    continue
                if tid in wm_tasks_by_id:
                    t_status = str(wm_tasks_by_id[tid].get("status") or "").strip().upper()
                    if t_status in _EXCLUDED_TASK_STATUSES:
                        violations.append(
                            f"merged task {tid!r} has non-approvable status {t_status!r} "
                            "in wave_manifest.json"
                        )
                        continue
                mod_dir = run_path.parent / "module_runs" / tid
                if not mod_dir.is_dir():
                    violations.append(f"merged task {tid!r} missing module_runs/{tid}")
                else:
                    mod_res = _verify_module_bench(mod_dir, spec, loop_state, case_path)
                    if not mod_res.passed:
                        violations.append(
                            f"merged task {tid!r} failed module_bench verification: "
                            f"{'; '.join(mod_res.violations)}"
                        )
                        if not mod_res.activation_ok:
                            activation_ok = False
                            primary_gate = primary_gate or G13_ACTIVATION_PROOF_UNMET
                        elif not mod_res.accuracy_ok:
                            accuracy_ok = False
                            primary_gate = primary_gate or G14_ACCURACY_OR_TAU_FAILED

    # Load sibling sizing_recommendation.json if present for S3 operating-point consistency checks.
    sizing_rec: dict[str, Any] = {}
    sizing_rec_path = run_path.parent / "sizing_recommendation.json"
    if sizing_rec_path.is_file():
        loaded_sr, sr_err = _load_json_safe(sizing_rec_path)
        if sr_err is not None or not isinstance(loaded_sr, dict):
            violations.append(f"invalid sizing_recommendation.json: {sr_err}")
        else:
            sizing_rec = loaded_sr

    rec_op = (
        sizing_rec.get("recommended_operating_point")
        if isinstance(sizing_rec.get("recommended_operating_point"), dict)
        else {}
    )
    rec_c_star = _extract_positive_int(
        rec_op.get("concurrency_c_star")
        if "concurrency_c_star" in rec_op
        else rec_op.get("concurrency", sizing_rec.get("concurrency_c_star"))
    )
    raw_grid = sizing_rec.get("narrow_sweep_grid")
    has_nonempty_grid = isinstance(raw_grid, list) and len(raw_grid) > 0
    allowed_grid = _extract_grid_concurrencies(raw_grid) if has_nonempty_grid else set()
    rec_pool_config = _non_empty_mapping(rec_op.get("pool_config")) or _non_empty_mapping(
        sizing_rec.get("pool_config")
    )

    abba_data, abba_err = _load_json_safe(run_path / "abba_verdict.json")
    if abba_err is not None or not isinstance(abba_data, dict):
        violations.append(f"invalid abba_verdict.json: {abba_err}")
        abba_data = {}
    else:
        verdict_str = str(abba_data.get("verdict") or "").strip().upper()
        if abba_data.get("passed") is not True or verdict_str in {"FAIL", "REJECT"}:
            violations.append(
                f"abba_verdict rejected: passed={abba_data.get('passed')!r}, "
                f"verdict={verdict_str or 'FAIL'}"
            )
        mismatch_v = _check_mismatched_concurrency(abba_data)
        if mismatch_v:
            violations.extend(mismatch_v)
            primary_gate = primary_gate or G15_FORMAL_CONTRACT_VIOLATION

        abba_sel_method = str(abba_data.get("selection_method") or "").strip().lower()
        hm_sel_method = str(locked_op.get("selection_method") or "").strip().lower()
        if abba_sel_method and hm_sel_method and abba_sel_method != hm_sel_method:
            violations.append(
                f"selection_method mismatch between abba_verdict ({abba_sel_method!r}) and "
                f"handoff_manifest.locked_operating_point ({hm_sel_method!r})"
            )
        eff_sel_method = abba_sel_method or hm_sel_method

        explicit_measured_c: int | None = None
        for ck in ("measured_concurrency", "observed_concurrency", "concurrency"):
            c_val = _extract_positive_int(abba_data.get(ck))
            if c_val is not None:
                explicit_measured_c = c_val
                break
        selected_c = _extract_positive_int(abba_data.get("selected_concurrency"))

        if eff_sel_method == "narrow_sweep":
            matched_point = _find_matching_probed_point(
                abba_data,
                selected_c if selected_c is not None else locked_c,
                prefer_role="narrow_sweep",
                include_sweep=True,
            )
        else:
            matched_point = _find_matching_probed_point(
                abba_data,
                explicit_measured_c
                if explicit_measured_c is not None
                else (selected_c if selected_c is not None else locked_c),
                prefer_role="abba",
                include_sweep=False,
            )

        # Require positive measured throughput in abba_verdict.
        tps_keys = (
            "selected_tok_s_per_unit",
            "measured_tok_s_per_unit",
            "candidate_tok_s_per_unit",
            "tok_s_per_unit",
        )
        measured_tps: float | None = None
        if eff_sel_method == "narrow_sweep":
            sel_tps = abba_data.get("selected_tok_s_per_unit")
            if _is_number(sel_tps) and float(sel_tps) > 0.0:
                measured_tps = float(sel_tps)
            if measured_tps is None and isinstance(matched_point, Mapping):
                for pk in (
                    "tok_s_per_unit",
                    "measured_tok_s_per_unit",
                    "candidate_tok_s_per_unit",
                ):
                    pv = matched_point.get(pk)
                    if _is_number(pv) and float(pv) > 0.0:
                        measured_tps = float(pv)
                        break
            if measured_tps is None:
                for tk in tps_keys:
                    tv = abba_data.get(tk)
                    if _is_number(tv) and float(tv) > 0.0:
                        measured_tps = float(tv)
                        break
        else:
            top_tps_present = any(tk in abba_data for tk in tps_keys)
            for tk in tps_keys:
                tv = abba_data.get(tk)
                if _is_number(tv) and float(tv) > 0.0:
                    measured_tps = float(tv)
                    break
            if measured_tps is None and not top_tps_present and isinstance(matched_point, Mapping):
                for pk in (
                    "tok_s_per_unit",
                    "measured_tok_s_per_unit",
                    "candidate_tok_s_per_unit",
                ):
                    pv = matched_point.get(pk)
                    if _is_number(pv) and float(pv) > 0.0:
                        measured_tps = float(pv)
                        break

        if measured_tps is None or measured_tps <= 0.0:
            violations.append("abba_verdict missing positive measured throughput")

        if eff_sel_method == "abba_direct":
            measured_c = explicit_measured_c
            if measured_c is None and isinstance(matched_point, Mapping):
                measured_c = _extract_positive_int(matched_point.get("concurrency"))
            if measured_c is None:
                measured_c = selected_c

            if measured_c is None:
                violations.append("abba_direct verdict missing measured concurrency")
            if (
                explicit_measured_c is not None
                and selected_c is not None
                and explicit_measured_c != selected_c
            ):
                violations.append(
                    f"abba_direct measured concurrency ({explicit_measured_c}) != "
                    f"selected_concurrency ({selected_c})"
                )

            abba_rec_c = _extract_positive_int(abba_data.get("recommended_concurrency"))
            eff_rec_c = rec_c_star if rec_c_star is not None else abba_rec_c
            if rec_c_star is not None and abba_rec_c is not None and abba_rec_c != rec_c_star:
                violations.append(
                    f"abba_direct recommended_concurrency ({abba_rec_c}) != "
                    f"sizing_recommendation.concurrency_c_star ({rec_c_star})"
                )
            if eff_rec_c is not None:
                if measured_c is not None and measured_c != eff_rec_c:
                    violations.append(
                        f"abba_direct measured concurrency ({measured_c}) != "
                        f"recommended concurrency_c_star ({eff_rec_c})"
                    )
                if locked_c is not None and locked_c != eff_rec_c:
                    violations.append(
                        f"abba_direct locked_operating_point.candidate_concurrency ({locked_c}) != "
                        f"recommended concurrency_c_star ({eff_rec_c})"
                    )
            if locked_c is not None and measured_c is not None and measured_c != locked_c:
                violations.append(
                    f"abba_direct measured concurrency ({measured_c}) != "
                    f"locked_operating_point.candidate_concurrency ({locked_c})"
                )
            if selected_c is not None and locked_c is not None and selected_c != locked_c:
                violations.append(
                    f"abba_direct selected_concurrency ({selected_c}) != "
                    f"locked_operating_point.candidate_concurrency ({locked_c})"
                )

            if _has_active_sla_rules(spec):
                abba_metrics = _extract_abba_measured_metrics(abba_data, matched_point)
                if abba_data.get("sla_met") is False or abba_data.get("sla_satisfied") is False:
                    violations.append("abba_direct verdict indicates SLA was not met")
                elif not abba_metrics or not evaluate_sla_tiers(abba_metrics, spec):
                    violations.append(
                        "abba_direct missing required measured SLA metrics or violated "
                        "contract sla_tiers"
                    )
        elif eff_sel_method == "narrow_sweep":
            if selected_c is not None and locked_c is not None and selected_c != locked_c:
                violations.append(
                    f"narrow_sweep selected_concurrency ({selected_c}) != "
                    f"locked_operating_point.candidate_concurrency ({locked_c})"
                )
            eff_selected_c = selected_c if selected_c is not None else locked_c
            if has_nonempty_grid:
                if eff_selected_c is None:
                    violations.append(
                        "narrow_sweep missing selected_concurrency against sizing narrow_sweep_grid"
                    )
                elif eff_selected_c not in allowed_grid:
                    violations.append(
                        f"narrow_sweep selected_concurrency ({eff_selected_c}) is outside "
                        f"sizing_recommendation.narrow_sweep_grid ({sorted(allowed_grid)})"
                    )
                if (
                    locked_c is not None
                    and locked_c != eff_selected_c
                    and locked_c not in allowed_grid
                ):
                    violations.append(
                        f"narrow_sweep locked_operating_point.candidate_concurrency ({locked_c}) "
                        f"is outside sizing_recommendation.narrow_sweep_grid ({sorted(allowed_grid)})"
                    )
            if isinstance(matched_point, Mapping):
                if (
                    matched_point.get("sla_met") is False
                    or matched_point.get("sla_satisfied") is False
                ):
                    violations.append("narrow_sweep selected point indicates SLA was not met")
                elif _has_active_sla_rules(spec):
                    pt_metrics = matched_point.get("measured_metrics") or matched_point.get(
                        "metrics"
                    )
                    if (
                        isinstance(pt_metrics, Mapping)
                        and pt_metrics
                        and not evaluate_sla_tiers(pt_metrics, spec)
                    ):
                        violations.append("narrow_sweep selected point violated contract sla_tiers")
        else:
            if selected_c is not None and locked_c is not None and selected_c != locked_c:
                violations.append(
                    f"abba_verdict selected_concurrency ({selected_c}) != "
                    f"locked_operating_point.candidate_concurrency ({locked_c})"
                )

        # Verify pool_config consistency between selected/measured config and handoff_manifest.
        abba_pool_config = _extract_selected_abba_pool_config(abba_data, matched_point)
        if (
            eff_sel_method == "abba_direct"
            and abba_pool_config is not None
            and rec_pool_config is not None
            and abba_pool_config != rec_pool_config
        ):
            violations.append(
                f"abba_direct measured pool_config ({abba_pool_config!r}) != "
                f"sizing_recommendation.recommended_operating_point.pool_config ({rec_pool_config!r})"
            )
        expected_pool_config = abba_pool_config if abba_pool_config is not None else rec_pool_config
        if expected_pool_config is not None:
            hm_pool_config = _non_empty_mapping(locked_op.get("pool_config"))
            if hm_pool_config != expected_pool_config:
                violations.append(
                    f"handoff_manifest.locked_operating_point.pool_config mismatch vs "
                    f"selected operating point: manifest={hm_pool_config!r} != "
                    f"expected={expected_pool_config!r}"
                )

        for k in (
            "candidate_tok_s_per_unit",
            "baseline_tok_s_per_unit",
            "tok_s_per_unit",
            "gain_pct",
            "sigma",
            "ttft_ms",
            "tpot_ms",
        ):
            if _is_number(abba_data.get(k)):
                metrics[k] = float(abba_data[k])

    # Activation proof verification across all merged tasks / bundle proofs (G13).
    # Always verified strictly against S3 integrated artifacts (`run_path`).
    proof_items = _collect_s3_activation_proofs(run_path, hm_data, abba_data, wave_manifest=wm_data)
    for p_dir, p_spec in proof_items:
        act_res = verify_activation_proof(p_dir, p_spec)
        if not act_res.activated:
            activation_ok = False
            violations.append(act_res.reason or "s3 activation_proof unmet")
            primary_gate = primary_gate or G13_ACTIVATION_PROOF_UNMET

    # Full accuracy verification (G14).
    acc_res = verify_accuracy_gates(
        run_path,
        spec,
        loop_state,
        mode="s3_gate",
        case_dir=case_path,
    )
    if not acc_res.passed:
        accuracy_ok = False
        violations.extend(acc_res.violations)
        primary_gate = primary_gate or G14_ACCURACY_OR_TAU_FAILED
    else:
        metrics["accuracy_score"] = acc_res.cand_acc

    passed = len(violations) == 0
    if not passed and primary_gate is None:
        primary_gate = G15_FORMAL_CONTRACT_VIOLATION

    return BundleVerificationResult(
        passed=passed,
        gate_code=None if passed else primary_gate,
        commit_c=commit_c,
        physical_device_count=expected_devices,
        metrics=metrics,
        activation_ok=activation_ok,
        accuracy_ok=accuracy_ok,
        violations=violations,
    )


def _verify_formal_e2e(
    run_path: Path,
    spec: dict[str, Any],
) -> BundleVerificationResult:
    violations: list[str] = []
    expected_devices = _expected_device_count(spec)
    commit_c = ""
    primary_gate: str | None = None

    meta_data, meta_err = _load_json_safe(run_path / "meta_and_git.json")
    if meta_err is None and isinstance(meta_data, dict):
        raw_commit = str(meta_data.get("commit_c") or meta_data.get("commit_sha") or "").strip()
        if _HEX40_RE.match(raw_commit):
            commit_c = raw_commit
        else:
            violations.append(f"meta_and_git.json commit_c must be 40-hex, got {raw_commit!r}")
    else:
        violations.append(f"missing or invalid meta_and_git.json: {meta_err}")

    run_inv_data, _ = _load_json_safe(run_path / "run_invocation.json")
    run_invocation = run_inv_data if isinstance(run_inv_data, dict) else None

    cache_zero_data, _ = _load_json_safe(run_path / "pre_score_cache_zero.json")
    cache_zero = cache_zero_data if isinstance(cache_zero_data, dict) else None

    if expected_devices <= 0:
        return BundleVerificationResult(
            passed=False,
            gate_code=G15_FORMAL_CONTRACT_VIOLATION,
            commit_c=commit_c,
            physical_device_count=0,
            violations=violations + ["case_spec.target.physical_device_count must be > 0"],
        )

    client_raw_dir = run_path / "client_raw"
    if not client_raw_dir.is_dir():
        client_raw_dir = run_path

    try:
        export = parse_aiperf_export(client_raw_dir, physical_device_count=expected_devices)
    except AdapterSchemaError as exc:
        violations.append(f"adapter schema/unit violation ({exc.code}): {exc.detail}")
        return BundleVerificationResult(
            passed=False,
            gate_code=G15_FORMAL_CONTRACT_VIOLATION,
            commit_c=commit_c,
            physical_device_count=expected_devices,
            violations=violations,
        )

    reported_devices: int | None = None
    if isinstance(run_invocation, dict) and isinstance(
        run_invocation.get("physical_device_count"), int
    ):
        reported_devices = run_invocation["physical_device_count"]
    elif isinstance(meta_data, dict) and isinstance(meta_data.get("physical_device_count"), int):
        reported_devices = meta_data["physical_device_count"]

    formal_res = verify_formal_contract(
        export,
        cache_zero,
        spec,
        run_invocation=run_invocation,
        meta_data=meta_data if isinstance(meta_data, dict) else None,
        reported_device_count=reported_devices,
    )
    violations.extend(formal_res.violations)
    if not formal_res.passed:
        primary_gate = G15_FORMAL_CONTRACT_VIOLATION

    # If an audit receipt is already present, verify its commit binding and PASS verdict (G16).
    if (run_path / "audit_receipt.json").is_file():
        audit_res = verify_audit_and_commit_binding(
            run_path, expected_commit=commit_c or None, require_receipt=True
        )
        if not audit_res.passed:
            violations.extend(audit_res.violations)
            primary_gate = primary_gate or G16_AUDITOR_REJECTED

    passed = len(violations) == 0
    if not passed and primary_gate is None:
        primary_gate = G15_FORMAL_CONTRACT_VIOLATION

    return BundleVerificationResult(
        passed=passed,
        gate_code=None if passed else primary_gate,
        commit_c=commit_c,
        physical_device_count=expected_devices,
        metrics=formal_res.metrics,
        activation_ok=True,
        accuracy_ok=True,
        violations=violations,
    )


def verify_bundle(
    run_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
    *,
    mode: Literal["module_bench", "s3_gate", "formal_e2e"],
    case_dir: Path,
) -> BundleVerificationResult:
    """Verify a run directory under `module_bench`, `s3_gate`, or `formal_e2e` mode."""
    run_path = Path(run_dir)
    case_path = Path(case_dir)

    if mode == "module_bench":
        return _verify_module_bench(run_path, spec, loop_state, case_path)
    if mode == "s3_gate":
        return _verify_s3_gate(run_path, spec, loop_state, case_path)
    if mode == "formal_e2e":
        return _verify_formal_e2e(run_path, spec)
    raise ValueError(f"Unsupported verify_bundle mode: {mode!r}")


_SLA_TIME_TO_MS: dict[str, float] = {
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
}

_SLA_RATIO_TO_FRAC: dict[str, float] = {
    "%": 0.01,
    "pct": 0.01,
    "percent": 0.01,
    "percentage": 0.01,
    "ratio": 1.0,
    "fraction": 1.0,
}

_SLA_LATENCY_PREFIXES: dict[str, str] = {
    "time_to_first_token": "ttft",
    "time_to_first_output_token": "ttft",
    "ttft": "ttft",
    "time_per_output_token": "tpot",
    "tpot": "tpot",
    "inter_token_latency": "itl",
    "inter_chunk_latency": "itl",
    "itl": "itl",
    "request_latency": "request_latency",
    "e2e_latency": "request_latency",
    "http_req_duration": "request_latency",
}

_SLA_LATENCY_LONG_ALIASES: dict[str, tuple[str, ...]] = {
    "ttft": ("ttft", "time_to_first_token", "time_to_first_output_token"),
    "tpot": ("tpot", "time_per_output_token"),
    "itl": ("itl", "inter_token_latency", "inter_chunk_latency"),
    "request_latency": ("request_latency", "e2e_latency", "http_req_duration"),
}

_SLA_UNIT_SUFFIXES: tuple[tuple[str, str], ...] = (
    ("_msec", "ms"),
    ("_usec", "us"),
    ("_nsec", "ns"),
    ("_sec", "s"),
    ("_ms", "ms"),
    ("_us", "us"),
    ("_ns", "ns"),
    ("_s", "s"),
    ("_percent", "%"),
    ("_pct", "%"),
)


def _strip_sla_unit_suffix(name: str) -> tuple[str, str]:
    for suffix, unit in _SLA_UNIT_SUFFIXES:
        if name.endswith(suffix) and len(name) > len(suffix):
            return name[: -len(suffix)], unit
    return name, ""


def _parse_sla_metric_identity(raw_metric: str, explicit_unit: str) -> tuple[str, str, str, str]:
    """Return `(kind, canonical_stem, percentile_or_empty, effective_unit)`.

    `kind` is one of `"latency"`, `"ratio"`, or `"other"`.
    """
    m = raw_metric.strip().lower()
    stem, suffix_unit = _strip_sla_unit_suffix(m)
    eff_unit = explicit_unit.strip().lower() or suffix_unit

    if stem in {"error_rate", "request_error_rate"} or stem.endswith("_error_rate"):
        return ("ratio", "error_rate", "", eff_unit or "ratio")

    # Match `<latency_base>` or `<latency_base>_<pXX|min|max|avg|mean>`.
    pct = ""
    base = stem
    m_pct = re.match(r"^(.+?)_(p\d+|min|max|avg|mean|median)$", stem)
    if m_pct:
        cand_base, cand_stat = m_pct.group(1), m_pct.group(2)
        if cand_base in _SLA_LATENCY_PREFIXES or "latency" in cand_base:
            base = cand_base
            pct = (
                ""
                if cand_stat in {"avg", "mean"}
                else ("p50" if cand_stat == "median" else cand_stat)
            )

    if base in _SLA_LATENCY_PREFIXES:
        fam = _SLA_LATENCY_PREFIXES[base]
        return ("latency", fam, pct, eff_unit or "ms")
    if "latency" in base or (eff_unit in _SLA_TIME_TO_MS):
        return ("latency", base, pct, eff_unit or "ms")
    if eff_unit in _SLA_RATIO_TO_FRAC:
        return ("ratio", stem, "", eff_unit)
    return ("other", stem, "", eff_unit)


def _lookup_sla_observed(
    metrics: Mapping[str, Any],
    kind: str,
    stem: str,
    pct: str,
    raw_metric: str,
) -> float | None:
    if kind == "latency":
        bases = _SLA_LATENCY_LONG_ALIASES.get(stem, (stem,))
        candidates: list[tuple[str, float]] = []
        for b in bases:
            full = f"{b}_{pct}" if pct else b
            candidates.append((f"{full}_ms", 1.0))
            candidates.append((f"{full}_msec", 1.0))
            candidates.append((f"{full}_s", 1000.0))
            candidates.append((f"{full}_sec", 1000.0))
            candidates.append((f"{full}_us", 1e-3))
            candidates.append((f"{full}_usec", 1e-3))
            candidates.append((f"{full}_ns", 1e-6))
            candidates.append((f"{full}_nsec", 1e-6))
            # Adapter-normalized long keys like `time_to_first_token_p99` are already in ms.
            candidates.append((full, 1.0))
        if raw_metric:
            raw_stem, raw_u = _strip_sla_unit_suffix(raw_metric.strip().lower())
            if raw_u in _SLA_TIME_TO_MS:
                candidates.append((raw_metric.strip().lower(), _SLA_TIME_TO_MS[raw_u]))
            elif raw_stem:
                candidates.append((raw_metric.strip().lower(), 1.0))
        for k, scale in candidates:
            if k in metrics:
                val = metrics[k]
                return float(val) * scale if _is_number(val) else None
        return None

    if kind == "ratio":
        ratio_keys = (
            ("error_rate", "request_error_rate", raw_metric.strip().lower())
            if stem == "error_rate"
            else (stem, raw_metric.strip().lower())
        )
        for k in ratio_keys:
            if k in metrics:
                val = metrics[k]
                if not _is_number(val):
                    return None
                _, ku = _strip_sla_unit_suffix(k)
                scale = _SLA_RATIO_TO_FRAC.get(ku, 1.0)
                return float(val) * scale
        return None

    for k in (raw_metric.strip().lower(), stem):
        if k in metrics:
            val = metrics[k]
            return float(val) if _is_number(val) else None
    return None


def _compare_sla(obs: float, op: str, thr: float) -> bool:
    close = math.isclose(obs, thr, rel_tol=1e-9, abs_tol=1e-9)
    if op in {"lt", "<"}:
        return obs < thr and not close
    if op in {"lte", "le", "<="}:
        return obs <= thr or close
    if op in {"gt", ">"}:
        return obs > thr and not close
    if op in {"gte", "ge", ">="}:
        return obs >= thr or close
    if op in {"eq", "=="}:
        return close
    return False


def _iter_sla_rules(sla_tiers: Any) -> list[tuple[str, str, Any, str]]:
    """Normalize array-form and dict-form `sla_tiers` into `(metric, op, threshold, unit)` tuples."""
    rules: list[tuple[str, str, Any, str]] = []
    if isinstance(sla_tiers, list):
        for tier in sla_tiers:
            if not isinstance(tier, Mapping):
                rules.append(("", "", None, ""))
                continue
            raw_metric = str(tier.get("metric") or "").strip().lower()
            op = str(tier.get("op") or "lte").strip().lower()
            threshold = tier.get("threshold")
            unit = str(tier.get("unit") or "").strip().lower()
            rules.append((raw_metric, op, threshold, unit))
    elif isinstance(sla_tiers, Mapping):
        for k, v in sla_tiers.items():
            if isinstance(v, Mapping):
                # Nested tier dict like `{"primary": {"ttft_p99_s": 0.5, "max_error_rate": 0.01}}`
                # or descriptor dict `{"metric": ..., "op": ..., "threshold": ..., "unit": ...}`.
                if "threshold" in v:
                    raw_metric = str(v.get("metric") or k).strip().lower()
                    op = str(v.get("op") or "lte").strip().lower()
                    unit = str(v.get("unit") or "").strip().lower()
                    rules.append((raw_metric, op, v.get("threshold"), unit))
                else:
                    rules.extend(_iter_sla_rules(v))
            else:
                mk = str(k).strip().lower()
                op = "lte"
                if mk.startswith("max_"):
                    mk = mk[4:]
                    op = "lte"
                elif mk.startswith("min_"):
                    mk = mk[4:]
                    op = "gte"
                rules.append((mk, op, v, ""))
    return rules


def evaluate_sla_tiers(metrics: Mapping[str, Any], spec: Mapping[str, Any]) -> bool:
    """Single-source SLA evaluator with canonical unit conversion and fail-closed missing metrics.

    Supports both array-form (`[{"metric", "op", "threshold", "unit"}]`) and dict-form
    (`{"primary": {"ttft_p99_s": 0.5, "tpot_p50_ms": 15.0, "max_error_rate": 0.01}}`) SLA specs.
    Any missing or non-finite required SLA metric returns `False`.
    """
    bench = spec.get("benchmark") if isinstance(spec.get("benchmark"), Mapping) else {}
    sla_tiers = bench.get("sla_tiers") if "sla_tiers" in bench else spec.get("sla_tiers")
    if sla_tiers is None:
        return True
    if not isinstance(sla_tiers, (list, Mapping)):
        return False

    rules = _iter_sla_rules(sla_tiers)
    if not rules:
        return True

    for raw_metric, op, threshold, explicit_unit in rules:
        if not raw_metric or not _is_number(threshold):
            return False

        kind, stem, pct, eff_unit = _parse_sla_metric_identity(raw_metric, explicit_unit)
        thr = float(threshold)
        if kind == "latency":
            if eff_unit not in _SLA_TIME_TO_MS:
                return False
            thr *= _SLA_TIME_TO_MS[eff_unit]
        elif kind == "ratio":
            if eff_unit not in _SLA_RATIO_TO_FRAC:
                return False
            thr *= _SLA_RATIO_TO_FRAC[eff_unit]

        obs = _lookup_sla_observed(metrics, kind, stem, pct, raw_metric)
        if obs is None or not _is_number(obs):
            return False

        if not _compare_sla(obs, op, thr):
            return False
    return True


def _evaluate_sla_tiers(metrics: Mapping[str, Any], spec: Mapping[str, Any]) -> bool:
    return evaluate_sla_tiers(metrics, spec)


def recover_uncommitted_export(
    run_dir: Path,
    case_dir: Path,
    spec: dict[str, Any],
    loop_state: dict[str, Any],
) -> dict[str, Any] | None:
    """Recover a valid completed formal export that exited before ledger append."""
    run_path = Path(run_dir)
    case_path = Path(case_dir)
    res = verify_bundle(run_path, spec, loop_state, mode="formal_e2e", case_dir=case_path)
    if not res.passed:
        return None

    run_inv_data, _ = _load_json_safe(run_path / "run_invocation.json")
    run_inv = run_inv_data if isinstance(run_inv_data, dict) else {}

    is_y0 = run_path.name == "y0_run"
    run_id = str(run_inv.get("run_id") or f"recovered_{run_path.name}")
    case_id = str(spec.get("case_id") or loop_state.get("case_id") or case_path.name)
    round_num = int(run_inv.get("round", 0 if is_y0 else loop_state.get("current_round", 0)))
    attempt_num = int(run_inv.get("attempt", 0 if is_y0 else loop_state.get("current_attempt", 0)))

    sla_ok = evaluate_sla_tiers(res.metrics, spec)
    tok_s_per_unit = float(res.metrics.get("tok_s_per_unit", 0.0))

    audit_receipt_path = run_path / "audit_receipt.json"
    audit_receipt_sha256: str | None = None
    if is_y0:
        audit_verdict = "Y0_EXEMPT"
        entry_type = "Y0_BASELINE"
    elif audit_receipt_path.is_file():
        audit_receipt_sha256 = _sha256_file(audit_receipt_path)
        ar_data, _ = _load_json_safe(audit_receipt_path)
        if isinstance(ar_data, dict) and isinstance(ar_data.get("verdict"), str):
            audit_verdict = ar_data["verdict"].strip().upper()
        else:
            audit_verdict = "PENDING_AUDIT"
        if audit_verdict == "PASS":
            entry_type = "S4_FORMAL_PASS"
        elif audit_verdict == "REJECT":
            entry_type = "S4_FORMAL_REJECTED"
        else:
            entry_type = "S4_FORMAL_PENDING_AUDIT"
    else:
        audit_verdict = "PENDING_AUDIT"
        entry_type = "S4_FORMAL_PENDING_AUDIT"

    best_champ = loop_state.get("best_champion")
    prev_best = (
        float(best_champ["tok_s_per_unit"])
        if isinstance(best_champ, dict) and _is_number(best_champ.get("tok_s_per_unit"))
        else None
    )
    audit_allows_champion = is_y0 or (audit_receipt_path.is_file() and audit_verdict == "PASS")
    is_new_champion = (
        audit_allows_champion and sla_ok and (prev_best is None or tok_s_per_unit > prev_best)
    )

    base_trunk_sha: str | None = None
    wt = loop_state.get("working_trunk")
    if isinstance(wt, dict) and isinstance(wt.get("commit"), str):
        base_trunk_sha = wt["commit"]

    try:
        rel_run_dir = str(run_path.resolve().relative_to(case_path.resolve()))
    except ValueError:
        rel_run_dir = str(run_path)

    return {
        "schema_version": "rsi.e2e_ledger_entry.v1",
        "run_id": run_id,
        "case_id": case_id,
        "entry_type": entry_type,
        "round": round_num,
        "attempt": attempt_num,
        "commit_sha": res.commit_c or None,
        "base_trunk_sha": base_trunk_sha,
        "is_new_champion": is_new_champion,
        "tok_s_per_unit": tok_s_per_unit,
        "physical_device_count": res.physical_device_count,
        "sla_satisfied": sla_ok,
        "formal_metrics": res.metrics,
        "accuracy_score": float(run_inv.get("accuracy_score", 0.0)),
        "audit_verdict": audit_verdict,
        "audit_receipt_sha256": audit_receipt_sha256,
        "run_dir": rel_run_dir,
        "recorded_at": datetime.now(UTC).isoformat(),
        "recovered_from_raw": True,
    }
