"""Three-mode bundle verifier: activation proof (G13), accuracy/tau (G14), formal (G15), audit (G16)."""

from __future__ import annotations

import hashlib
import json
import math
import re
import zlib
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

    raw_gold = subset_lock.get("gold_labels")
    if isinstance(raw_gold, dict):
        for k, v in raw_gold.items():
            gold_labels[str(k)] = v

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


def _normalize_answer(val: Any) -> str:
    return re.sub(r"\s+", " ", str(val).strip()).lower()


def _evaluate_gold_correct(record: dict[str, Any], gold_answer: Any) -> bool:
    for pred_key in ("predicted_answer", "answer", "prediction"):
        if pred_key in record and record[pred_key] is not None:
            return _normalize_answer(record[pred_key]) == _normalize_answer(gold_answer)
    if isinstance(record.get("correct"), bool):
        return record["correct"]
    resp = record.get("response_text")
    if isinstance(resp, str) and gold_answer is not None:
        g_norm = _normalize_answer(gold_answer)
        r_norm = _normalize_answer(resp)
        return r_norm == g_norm or (bool(g_norm) and g_norm in r_norm)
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
                if qid in gold_labels:
                    if _evaluate_gold_correct(rec, gold_labels[qid]):
                        correct_cnt += 1
                elif isinstance(rec.get("correct"), bool):
                    if rec["correct"]:
                        correct_cnt += 1
                else:
                    violations.append(f"missing gold label and boolean 'correct' for {qid}")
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

    base_correct_cnt = sum(1 for qid in paired_ids if bool(base_by_id[qid].get("correct")))
    cand_correct_cnt = sum(1 for qid in paired_ids if bool(cand_by_id[qid].get("correct")))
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
    long_regressions = sum(
        1
        for qid in paired_long
        if bool(base_by_id[qid].get("correct")) and not bool(cand_by_id[qid].get("correct"))
    )
    long_improvements = sum(
        1
        for qid in paired_long
        if not bool(base_by_id[qid].get("correct")) and bool(cand_by_id[qid].get("correct"))
    )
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

    for residual_key in (
        "pre_score_max_cached_tokens",
        "cached_tokens",
        "residual_cached_tokens",
        "residual_entries",
    ):
        val = receipt.get(residual_key)
        if _is_number(val) and float(val) > 0.0:
            violations.append(f"pre_score_cache_zero.{residual_key} is non-zero ({val})")

    instances = receipt.get("instances")
    if isinstance(instances, list):
        for idx, inst in enumerate(instances):
            if not isinstance(inst, dict):
                continue
            url = inst.get("url", f"instance[{idx}]")
            if inst.get("ok") is False:
                violations.append(f"pre_score_cache_zero instance {url} ok=False")
            if inst.get("is_idle") is False:
                violations.append(f"pre_score_cache_zero instance {url} is_idle=False")
            for k in (
                "cached_tokens",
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


def verify_formal_contract(
    export: NormalizedBenchExport,
    pre_score_cache_zero: dict[str, Any] | None,
    spec: dict[str, Any],
    *,
    run_invocation: dict[str, Any] | None = None,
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
    if not allow_short:
        if export.submission_valid is not True:
            violations.append(
                "formal window rejected: submission_valid is False without user-confirmed short "
                "drill override"
            )
        min_dur = window_cfg.get("min_duration_s") or window_cfg.get("duration_s")
        if _is_number(min_dur) and float(min_dur) > 0 and export.duration_s < float(min_dur) * 0.95:
            violations.append(
                f"formal window duration too short: observed {export.duration_s:.2f}s < "
                f"required {float(min_dur):.2f}s"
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

    # 5. Anti-cheat mismatched concurrency comparison check.
    violations.extend(_check_mismatched_concurrency(baseline_comparison))
    if isinstance(run_invocation, dict) and isinstance(
        run_invocation.get("baseline_comparison"), dict
    ):
        violations.extend(_check_mismatched_concurrency(run_invocation["baseline_comparison"]))

    metrics = {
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
) -> list[tuple[Path, dict[str, Any]]]:
    proofs: list[tuple[Path, dict[str, Any]]] = []

    for src in (hm_data, abba_data):
        if isinstance(src.get("activation_proof"), dict):
            proofs.append((s3_dir, src["activation_proof"]))
        if isinstance(src.get("activation_proofs"), list):
            for item in src["activation_proofs"]:
                if isinstance(item, dict):
                    proofs.append((s3_dir, item))

    if not proofs:
        merged_ids = hm_data.get("merged_task_ids")
        attempt_dir = s3_dir.parent
        if isinstance(merged_ids, list):
            for tid in merged_ids:
                task_dir = attempt_dir / "module_runs" / str(tid)
                wr_data, wr_err = _load_json_safe(task_dir / "worker_result.json")
                if wr_err is None and isinstance(wr_data, dict):
                    ps = wr_data.get("activation_proof")
                    if isinstance(ps, dict):
                        # Verify against s3_dir if s3 has engine_logs, else fall back to task_dir.
                        target_dir = s3_dir if (s3_dir / "engine_logs").is_dir() else task_dir
                        proofs.append((target_dir, ps))
    return proofs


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
            isinstance(op.get("candidate_concurrency"), int) and op["candidate_concurrency"] > 0
        ):
            violations.append(
                "handoff_manifest.locked_operating_point missing positive candidate_concurrency"
            )

    abba_data, abba_err = _load_json_safe(run_path / "abba_verdict.json")
    if abba_err is not None or not isinstance(abba_data, dict):
        violations.append(f"invalid abba_verdict.json: {abba_err}")
        abba_data = {}
    else:
        verdict_str = str(abba_data.get("verdict") or "").strip().upper()
        if abba_data.get("passed") is False or verdict_str in {"FAIL", "REJECT"}:
            violations.append(f"abba_verdict rejected: verdict={verdict_str or 'FAIL'}")
        mismatch_v = _check_mismatched_concurrency(abba_data)
        if mismatch_v:
            violations.extend(mismatch_v)
            primary_gate = primary_gate or G15_FORMAL_CONTRACT_VIOLATION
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
    proof_items = _collect_s3_activation_proofs(run_path, hm_data, abba_data)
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


def _evaluate_sla_tiers(metrics: dict[str, float], spec: dict[str, Any]) -> bool:
    bench = spec.get("benchmark") if isinstance(spec.get("benchmark"), dict) else {}
    sla_tiers = bench.get("sla_tiers")
    if not isinstance(sla_tiers, list):
        return True

    time_to_ms = {"ns": 1e-6, "us": 1e-3, "ms": 1.0, "s": 1000.0, "sec": 1000.0}
    metric_aliases = {
        "ttft": "ttft_ms",
        "time_to_first_token": "ttft_ms",
        "tpot": "tpot_ms",
        "time_per_output_token": "tpot_ms",
        "itl": "itl_ms",
        "inter_token_latency": "itl_ms",
    }

    for tier in sla_tiers:
        if not isinstance(tier, dict):
            continue
        raw_metric = str(tier.get("metric") or "").strip().lower()
        op = str(tier.get("op") or "").strip().lower()
        threshold = tier.get("threshold")
        unit = str(tier.get("unit") or "").strip().lower()
        if not raw_metric or not _is_number(threshold):
            continue

        key = metric_aliases.get(raw_metric, raw_metric)
        if key not in metrics:
            continue
        obs = float(metrics[key])
        thr = float(threshold)
        if key.endswith("_ms") and unit in time_to_ms:
            thr *= time_to_ms[unit]
        elif key == "error_rate" and unit in {"%", "pct", "percent"}:
            thr *= 0.01

        if op == "lt" and not (obs < thr):
            return False
        if op == "lte" and not (obs <= thr):
            return False
        if op == "gt" and not (obs > thr):
            return False
        if op == "gte" and not (obs >= thr):
            return False
    return True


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

    sla_ok = _evaluate_sla_tiers(res.metrics, spec)
    tok_s_per_unit = float(res.metrics.get("tok_s_per_unit", 0.0))

    best_champ = loop_state.get("best_champion")
    prev_best = (
        float(best_champ["tok_s_per_unit"])
        if isinstance(best_champ, dict) and _is_number(best_champ.get("tok_s_per_unit"))
        else None
    )
    is_new_champion = sla_ok and (prev_best is None or tok_s_per_unit > prev_best)

    audit_receipt_path = run_path / "audit_receipt.json"
    audit_verdict = "Y0_EXEMPT" if is_y0 else "PASS"
    audit_receipt_sha256: str | None = None
    if audit_receipt_path.is_file():
        audit_receipt_sha256 = _sha256_file(audit_receipt_path)
        ar_data, _ = _load_json_safe(audit_receipt_path)
        if isinstance(ar_data, dict) and isinstance(ar_data.get("verdict"), str):
            audit_verdict = ar_data["verdict"].upper()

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
        "entry_type": "Y0_BASELINE" if is_y0 else "S4_FORMAL_PASS",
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
