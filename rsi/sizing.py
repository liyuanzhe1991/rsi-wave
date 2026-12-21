"""Per-daemon RoundSizing lifecycle, verified module/S3 inputs, and atomic model publishing."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import dataclasses
import json
import logging
import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from rsi import contracts as C
from rsi import paths
from rsi import state_store as SS
from rsi import verifier as V
from rsi import wave_scheduler as WS
from rsi.adapters.aiperf import as_dict
from rsi.adapters.aiperf import is_number as _is_finite_num

_SIZING_MODEL_SCHEMA = "rsi.sizing_model_state.v1"
_HEX40 = re.compile(r"^[0-9a-fA-F]{40}$")


def _rjson(path: Path) -> Any:
    try:
        if path.is_symlink() or not path.is_file():
            return None
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def _is_pos_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val > 0


def _is_nonneg_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val >= 0


def _has_non_finite(obj: Any) -> bool:
    if isinstance(obj, float):
        return not math.isfinite(obj)
    if isinstance(obj, Mapping):
        return any(_has_non_finite(k) or _has_non_finite(v) for k, v in obj.items())
    if isinstance(obj, (list, tuple)):
        return any(_has_non_finite(it) for it in obj)
    return False


def _gap(section: dict[str, Any]) -> bool:
    return all(isinstance(v := section.get(k), str) and v.strip() for k in ("reason", "scope"))


def _quantiles(value: Any) -> bool:
    vals = [as_dict(value).get(k) for k in ("p50", "p90", "p99", "max")]
    return all(_is_finite_num(x) and x >= 0 for x in vals) and vals == sorted(vals)


def _token_totals(row: dict[str, Any]) -> bool:
    return all(
        _is_nonneg_int(row.get(k)) for k in ("input_tokens", "hit_tokens", "miss_tokens")
    ) and (row["hit_tokens"] + row["miss_tokens"] == row["input_tokens"])


def _cache_totals(row: dict[str, Any]) -> bool:
    if not _token_totals(row) or not _quantiles(row.get("uncached_miss_len_quantiles")):
        return False
    if row["input_tokens"] == 0:
        return "hit_rate" in row and row["hit_rate"] is None
    return _is_finite_num(row.get("hit_rate")) and math.isclose(
        row["hit_rate"], row["hit_tokens"] / row["input_tokens"]
    )


def _supply_consistent(obs: dict[str, Any], total: int) -> bool:
    # A coverage gap excuses missing observations, not contradictory ones.
    present = {k for k in C.S1_SUPPLY_FIELDS if obs.get(k) is not None}
    if len(present) != len(C.S1_SUPPLY_FIELDS) and not _gap(obs):
        return False
    if not all(_is_finite_num(obs[k]) and obs[k] >= 0 for k in present):
        return False
    if "window_s" in present and (
        obs["window_s"] <= 0 or (obs.get("idle_s") or 0) > obs["window_s"]
    ):
        return False
    if "unfinished_requests" in present and not (
        _is_nonneg_int(obs["unfinished_requests"]) and obs["unfinished_requests"] <= total
    ):
        return False
    if {"in_flight", "waiting_first_token", "after_first_token"} <= present:
        return math.isclose(
            obs["in_flight"],
            obs["waiting_first_token"] + obs["after_first_token"],
            rel_tol=1e-6,
            abs_tol=1e-6,
        )
    return True


def replay_errors(doc: dict[str, Any], spec: dict[str, Any]) -> list[str]:
    """Validate the architect's offline inputs, not a fitted performance model."""
    required = C.DELIVERABLE_SCHEMAS["workload_replay.json"]["required"]
    if missing := [k for k in required if k not in doc]:
        return missing
    total = doc["total_requests"]
    if not _is_pos_int(total) or _has_non_finite(doc):
        return ["positive integer total_requests and finite values required"]
    errors = []
    if (
        doc["schema_version"] != "rsi.workload_replay.v1"
        or doc.get("case_id", spec["case_id"]) != spec["case_id"]
    ):
        errors.append("schema_version or case_id")
    for key in ("input_len_quantiles", "output_len_quantiles"):
        if not _quantiles(doc[key]):
            errors.append(key)
    if not isinstance(doc["boundary_notes"], str) or not doc["boundary_notes"].strip():
        errors.append("boundary_notes")
    rule = as_dict(doc["generation_rule"])
    errors.extend(
        f"generation_rule.{k}"
        for k in C.S1_GENERATION_FIELDS
        if not WS.has_observation(rule.get(k))
    )
    joint = as_dict(doc["joint_distributions"])
    groups = as_dict(joint.get("groups")).values()
    if not _gap(joint) and (
        not all(
            isinstance(g, dict)
            and _is_pos_int(g.get("requests"))
            and _token_totals(g)
            and _is_nonneg_int(g.get("output_tokens"))
            for g in groups
        )
        or sum(g["requests"] for g in groups) != total
    ):
        errors.append("joint_distributions: partition total_requests or explain reason and scope")
    if not _supply_consistent(as_dict(doc["observed_supply"]), total):
        errors.append(
            "observed_supply: same-window means must partition in_flight; check counts and scope"
        )
    cond = as_dict(doc["conditional_supply"])
    if not _gap(cond) and not all(
        WS.has_observation(cond.get(k)) for k in ("conditions", "supply")
    ):
        errors.append("conditional_supply: conditions and supply or reason and scope")

    # Reference usage counters and the cold replay have different denominators.
    ref = as_dict(doc.get("reference_cache"))
    if "source_trace_sha256" in doc or "reference_cache" in doc or "cold_cache_estimate" in doc:
        digest = doc.get("source_trace_sha256")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", digest):
            errors.append("source_trace_sha256")
        if (
            doc.get("detected_time_unit") not in ("s", "ms", "us", "ns")
            or not _is_finite_num(doc.get("normalized_duration_s"))
            or doc["normalized_duration_s"] < 0
            or not _is_pos_int(doc.get("block_size"))
        ):
            errors.append("detected_time_unit, normalized_duration_s, block_size")
        seen = ref.get("observed_requests")
        if not (
            _is_nonneg_int(ref.get("warmup_request_count"))
            and _is_nonneg_int(seen)
            and seen <= total
            and (
                _cache_totals(ref)
                if seen == total
                else "hit_rate" in ref and ref["hit_rate"] is None
            )
        ):
            errors.append("reference_cache: incomplete coverage requires null hit_rate")
        if not _cache_totals(as_dict(doc.get("cold_cache_estimate"))):
            errors.append("cold_cache_estimate")
    elif spec["benchmark"].get("trace_path") and not _gap(as_dict(doc.get("trace_gap"))):
        errors.append("reference trace replay or trace_gap with reason and scope")
    return errors


def _env_sizing_timeout_s() -> float | None:
    raw = os.environ.get("RSI_SIZING_ONLINE_TIMEOUT_S", "").strip()
    if not raw:
        return None
    try:
        val = float(raw)
    except ValueError:
        return None
    return val if math.isfinite(val) and val > 0.0 else None


def _load_spec(ctx: Any, cdir: Path) -> dict[str, Any] | None:
    if isinstance(ctx.spec, dict):
        return ctx.spec
    try:
        return SS.load_case_spec(cdir)
    except (C.GateError, OSError):
        return None


def _validate_sizing_model_state(
    doc: Any,
    *,
    case_id: str,
    expected_round: int | None = None,
    expected_task_id: str | None = None,
) -> tuple[bool, str]:
    if not isinstance(doc, dict) or not doc:
        return False, "sizing_model_state.json must be a non-empty JSON object"
    if _has_non_finite(doc):
        return False, "sizing_model_state.json contains non-finite numbers"
    if doc.get("schema_version") != _SIZING_MODEL_SCHEMA:
        return False, f"invalid schema_version: {doc.get('schema_version')!r}"
    if not isinstance(doc.get("case_id"), str) or doc["case_id"] != case_id:
        return False, f"case_id mismatch: {doc.get('case_id')!r} != {case_id!r}"
    if not _is_pos_int(doc.get("model_version")):
        return False, f"model_version must be positive int, got {doc.get('model_version')!r}"
    cals = doc.get("calibration_residuals")
    if not isinstance(cals, list) or not all(isinstance(it, dict) for it in cals):
        return False, "calibration_residuals must be list[dict]"
    if "pending_calibrations" in doc and doc["pending_calibrations"] is not None:
        pc = doc["pending_calibrations"]
        if not isinstance(pc, list) or not all(isinstance(it, dict) for it in pc):
            return False, "pending_calibrations must be list[dict]"
    upd = doc.get("updated_at")
    if not isinstance(upd, str) or not upd.strip():
        return False, "updated_at must be a non-empty ISO-8601 string"
    if "last_online_round" in doc and doc["last_online_round"] is not None:
        lr = doc["last_online_round"]
        if not _is_nonneg_int(lr):
            return False, f"last_online_round must be non-negative int, got {lr!r}"
        if expected_round is not None and int(lr) != expected_round:
            return False, f"last_online_round mismatch: {lr!r} != {expected_round}"
    if "source_task_id" in doc and doc["source_task_id"] is not None:
        st = doc["source_task_id"]
        if not isinstance(st, str) or not st.strip():
            return False, f"source_task_id must be non-empty str, got {st!r}"
        if expected_task_id is not None and st.strip() != expected_task_id:
            return False, f"source_task_id mismatch: {st!r} != {expected_task_id!r}"
    return True, ""


def load_published_model(case_dir: Path) -> dict[str, Any] | None:
    """Load and validate case-root `sizing_model_state.json`; return dict or None."""
    cdir = Path(case_dir).resolve()
    doc = _rjson(cdir / "sizing_model_state.json")
    if doc is None:
        return None
    ok, _ = _validate_sizing_model_state(doc, case_id=cdir.name)
    return doc if ok else None


def _module_report(ctx: Any, directory: Path, task_id: str, role: str) -> tuple[Path, bool] | None:
    """Return a verified delivery and whether it contains a calibration measurement."""
    if ids := paths.attempt_ids(directory):
        frozen = SS.frozen_attempt(ctx.ls, *ids)
        if (
            "planned_wave_manifest_sha256" in frozen
            and SS.module_outcome(frozen, task_id).get("status") != "succeeded"
        ):
            return None
    task_dir = directory / "module_runs" / task_id
    if task_dir.parent.is_symlink() or task_dir.is_symlink() or not task_dir.is_dir():
        return None
    report = task_dir / "worker_result.json"
    if role == C.ROLE_PROFILER:
        if WS._verify_profiler_deliverable(
            task_dir, _rjson(report), case_dir=ctx.cdir, round_dir=directory, repo_root=ctx.rroot
        ):
            return report, True
        return None
    spec = _load_spec(ctx, ctx.cdir)
    if spec is None:
        return None
    result = V.verify_bundle(task_dir, spec, ctx.ls, mode="module_bench", case_dir=ctx.cdir)
    if not result.passed:
        return None
    measured = (
        result.metrics.get("candidate_tok_s_per_unit", 0) > 0
        or result.metrics.get("slice_verified", 0) > 0
    )
    return report, measured


def _wave_tasks(ctx: Any, directory: Path) -> dict[str, Mapping[str, Any]]:
    if directory.is_symlink() or not directory.resolve().is_relative_to(ctx.cdir.resolve()):
        return {}
    manifest = _rjson(directory / "wave_manifest.json")
    if not isinstance(manifest, dict) or not V.matches_attempt(manifest, ctx.cdir, directory):
        return {}
    try:
        return V.resolve_wave_tasks(manifest)
    except C.GateError:
        return {}


def verified_module_result(ctx: Any, task: Mapping[str, Any], round_dir: Path) -> Path | None:
    """A verified functional delivery is reusable even without calibration data."""
    tid = task.get("task_id")
    owner = _wave_tasks(ctx, round_dir).get(tid) if isinstance(tid, str) else None
    if not owner or owner["role"] != task.get("role"):
        return None
    result = _module_report(ctx, round_dir, tid, owner["role"])
    return result[0] if result else None


@dataclass(slots=True)
class _VerifiedS3Attempt:
    rec_path: Path
    verdict_path: Path
    residual: dict[str, Any]


def _verified_s4_calibration_dirs(
    adir: Path, spec: Mapping[str, Any] | None
) -> list[tuple[Path, dict[str, Any]]]:
    """Return verified S4->S3 recalibration bundles under `adir/s4_calibrations/cal_*`."""
    cal_root = adir / "s4_calibrations"
    if cal_root.is_symlink() or not cal_root.is_dir():
        return []
    out: list[tuple[Path, dict[str, Any]]] = []
    for sub in sorted(cal_root.glob("cal_*")):
        if sub.is_symlink() or not sub.is_dir():
            continue
        fb_p, rec_p = sub / "s4_calibration_feedback.json", sub / "sizing_recommendation.json"
        if fb_p.is_symlink() or rec_p.is_symlink() or not fb_p.is_file() or not rec_p.is_file():
            continue
        fb = _rjson(fb_p)
        if not isinstance(fb, dict) or _has_non_finite(fb):
            continue
        if fb.get("measured_ok") is True and spec is not None:
            mres = V.verify_formal_measurement_only(sub / "s4_run", dict(spec))
            if not mres.passed:
                continue
            obs = mres.metrics.get("tok_s_per_unit")
            if not (
                _is_finite_num(obs)
                and V.measurement_matches(
                    "tok_s_per_unit", fb.get("observed_tok_s_per_unit"), float(obs)
                )
            ):
                continue
        out.append((sub, fb))
    return out


def _verify_prior_s3_attempt(
    adir: Path,
    *,
    round_id: int,
    attempt_id: int,
    ls: Mapping[str, Any],
    spec: Mapping[str, Any] | None,
) -> _VerifiedS3Attempt | None:
    """Re-verify a frozen prior S3 attempt strictly via `verifier.verify_s3_selection_bundle`."""
    if spec is None or not isinstance(ls, Mapping) or adir.is_symlink() or not adir.is_dir():
        return None
    frozen = SS.frozen_attempt(ls, round_id, attempt_id)
    # Historical replay needs these bindings; the verifier validates their values and hashes.
    if "baseline_commit_sha" not in frozen or not all(
        frozen.get(key)
        for key in ("sizing_recommendation_sha256", "abba_verdict_sha256", "s3_merge_commit_sha")
    ):
        return None
    s3_dir = adir / "s3_bundle"
    try:
        sel = V.verify_s3_selection_bundle(
            s3_dir, spec, ls, round_id=round_id, attempt_id=attempt_id
        )
    except (C.GateError, OSError):
        return None

    if sel.get("selection_method") == "sizing_direct":
        s4_dir = adir / "s4_run"
        if s4_dir.is_symlink() or not s4_dir.is_dir():
            return None
        mres = V.verify_formal_measurement_only(s4_dir, dict(spec))
        if not mres.passed:
            return None
        obs_tps = float(mres.metrics.get("tok_s_per_unit", 0.0))
        if obs_tps <= 0.0:
            return None
        pred_tps = float(sel["predicted_tok_s_per_unit"])
        signed_err, err_dir = V._signed_error_info(pred_tps, obs_tps)
        abs_err = round(abs(signed_err), 4) if signed_err is not None else None
        sla_ok = bool(V.evaluate_sla_tiers(mres.metrics, dict(spec)))
        exp_p = V._resolve_export_path(s4_dir / "client_raw")
        raw_sha = V._sha256(exp_p)
        inv = _rjson(s4_dir / "run_invocation.json") or {}
        run_id_s = str(inv.get("run_id") or f"r{round_id}_a{attempt_id}_s4").strip()
        residual = {
            "recommended_concurrency": sel["recommended_concurrency"],
            "recommended_pool_config": sel["recommended_pool_config"],
            "predicted_tok_s_per_unit": pred_tps,
            "observed_at_c_star_tok_s_per_unit": obs_tps,
            "signed_error_pct": signed_err,
            "sizing_error_pct": abs_err,
            "error_direction": err_dir,
            "selection_method": "sizing_direct",
            "selected_concurrency": sel["selected_concurrency"],
            "selected_pool_config": sel["selected_pool_config"],
            "sla_met_at_c_star": sla_ok,
            "abba_verified": False,
            "round": round_id,
            "attempt": attempt_id,
            "recommendation_sha256": frozen["sizing_recommendation_sha256"].strip().lower(),
            "abba_verdict_sha256": frozen["abba_verdict_sha256"].strip().lower(),
            "trial_run_ids": [run_id_s],
            "raw_sha256s": [raw_sha],
        }
        return _VerifiedS3Attempt(
            rec_path=adir / "sizing_recommendation.json",
            verdict_path=s3_dir / "abba_verdict.json",
            residual=residual,
        )

    if sel.get("remaining_grid") or (
        sel.get("ok") is not True and sel.get("reason") != "no_sla_compliant_operating_point"
    ):
        return None

    residual = {
        key: sel[key]
        for key in (
            "recommended_concurrency",
            "recommended_pool_config",
            "predicted_tok_s_per_unit",
            "observed_at_c_star_tok_s_per_unit",
            "signed_error_pct",
            "sizing_error_pct",
            "error_direction",
            "selection_method",
            "selected_concurrency",
            "selected_pool_config",
            "sla_met_at_c_star",
            "abba_verified",
        )
    }
    residual.update(
        round=round_id,
        attempt=attempt_id,
        recommendation_sha256=frozen["sizing_recommendation_sha256"].strip().lower(),
        abba_verdict_sha256=frozen["abba_verdict_sha256"].strip().lower(),
        trial_run_ids=[tr["run_id"].strip() for tr in sel["trials"]],
        raw_sha256s=[tr["raw_sha256"].strip().lower() for tr in sel["trials"]],
    )
    return _VerifiedS3Attempt(
        rec_path=adir / "sizing_recommendation.json",
        verdict_path=s3_dir / "abba_verdict.json",
        residual=residual,
    )


def _collect_verified_s3_calibrations(
    cdir: Path,
    round_id: int,
    attempt_id: int,
    ls: Mapping[str, Any],
    spec: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    """Collect deduplicated canonical calibration residuals strictly from verified prior S3 runs."""
    records: list[dict[str, Any]] = []
    seen_identities: set[tuple[str, str, tuple[str, ...], tuple[str, ...]]] = set()
    for r_num, a_num, adir in paths.prior_attempts(cdir, round_id, attempt_id):
        ver = _verify_prior_s3_attempt(adir, round_id=r_num, attempt_id=a_num, ls=ls, spec=spec)
        if ver is None:
            continue
        res = ver.residual
        ident = (
            str(res["recommendation_sha256"]),
            str(res["abba_verdict_sha256"]),
            tuple(res["trial_run_ids"]),
            tuple(res["raw_sha256s"]),
        )
        if ident in seen_identities:
            continue
        seen_identities.add(ident)
        records.append(res)
    return records


def _validate_candidate_residuals(
    cand_rows: list[dict[str, Any]],
    verified_records: list[dict[str, Any]],
) -> tuple[bool, str]:
    """Ensure candidate residuals reference only verified S3 records without contradiction."""
    by_attempt = {(rec["round"], rec["attempt"]): rec for rec in verified_records}
    for idx, row in enumerate(cand_rows):
        rnd, attempt = row.get("round"), row.get("attempt")
        if not (_is_nonneg_int(rnd) and _is_pos_int(attempt)):
            return False, f"calibration_residuals[{idx}] missing valid integer round/attempt"
        verified = by_attempt.get((rnd, attempt))
        if verified is None:
            return (
                False,
                f"calibration_residuals[{idx}] references unverified attempt r{rnd}_a{attempt}",
            )
        for key, value in row.items():
            # Only text annotations are disposable; an unknown identity is not a note.
            if key == "note" and isinstance(value, str):
                continue
            if key not in verified or not V.measurement_matches(key, value, verified[key]):
                return (
                    False,
                    f"calibration_residuals[{idx}].{key} contradicts replay of r{rnd}_a{attempt}",
                )
    return True, ""


def _is_valid_y0_record(path: Path, *, case_id: str) -> bool:
    doc = _rjson(path)
    if not isinstance(doc, dict) or not doc or _has_non_finite(doc):
        return False
    if "case_id" in doc and (not isinstance(doc["case_id"], str) or doc["case_id"] != case_id):
        return False
    if str(doc.get("y0_status") or "").strip().upper() != C.Y0_READY:
        return False
    tps = doc.get("tok_s_per_unit")
    if not _is_finite_num(tps) or float(tps) <= 0.0:
        return False
    if (
        "commit_sha" in doc
        and doc["commit_sha"] is not None
        and (
            not isinstance(doc["commit_sha"], str)
            or not _HEX40.fullmatch(doc["commit_sha"].strip())
        )
    ):
        return False
    pdc = doc.get("physical_device_count")
    return pdc is None or _is_pos_int(pdc)


def _verified_module_results_for_attempt(ctx: Any, adir: Path) -> list[Path]:
    observations = []
    for tid, task in _wave_tasks(ctx, adir).items():
        result = _module_report(ctx, adir, tid, task["role"])
        if result is not None:
            report, measured = result
            if measured:
                observations.append(report)
    return observations


def sizing_inputs(ctx: Any, round_id: int, attempt_id: int) -> list[Path]:
    """Collect verified shared inputs for S2 sizing_online and S3 sizing_s3."""
    cdir = Path(ctx.cdir).resolve()
    spec = _load_spec(ctx, cdir)
    out: list[Path] = []

    spec_p = cdir / "case_spec.json"
    if spec_p.is_file() and not spec_p.is_symlink():
        out.append(spec_p)

    for json_name in ("cluster_model_recon.json", "workload_replay.json"):
        jp = cdir / json_name
        if isinstance(jd := _rjson(jp), dict) and jd:
            out.append(jp)

    ledger_p = cdir / "e2e_ledger.jsonl"
    if ledger_p.is_file() and not ledger_p.is_symlink():
        out.append(ledger_p)

    y0_p = cdir / "y0_run" / "y0_record.json"
    if _is_valid_y0_record(y0_p, case_id=cdir.name):
        out.append(y0_p)

    pub = load_published_model(cdir)
    if pub is not None:
        pub_round = pub.get("last_online_round")
        if pub_round is None or int(pub_round) <= round_id:
            out.append(cdir / "sizing_model_state.json")

    for r_num, a_num, adir in paths.prior_attempts(cdir, round_id, attempt_id):
        ver = _verify_prior_s3_attempt(adir, round_id=r_num, attempt_id=a_num, ls=ctx.ls, spec=spec)
        if ver is not None:
            out.extend((ver.rec_path, ver.verdict_path))
        msp = adir / "s3_bundle" / "merged_slice_profile.json"
        if msp.is_file() and not msp.is_symlink() and isinstance(_rjson(msp), dict):
            out.append(msp)
        for cal_sub, _ in _verified_s4_calibration_dirs(adir, spec):
            out.extend(
                (cal_sub / "sizing_recommendation.json", cal_sub / "s4_calibration_feedback.json")
            )
        out.extend(_verified_module_results_for_attempt(ctx, adir))

    cur_adir = paths.attempt_dir(cdir, round_id, attempt_id)
    cur_msp = cur_adir / "s3_bundle" / "merged_slice_profile.json"
    if cur_msp.is_file() and not cur_msp.is_symlink() and isinstance(_rjson(cur_msp), dict):
        out.append(cur_msp)
    for cal_sub, _ in _verified_s4_calibration_dirs(cur_adir, spec):
        out.extend(
            (cal_sub / "sizing_recommendation.json", cal_sub / "s4_calibration_feedback.json")
        )
    out.extend(_verified_module_results_for_attempt(ctx, cur_adir))
    return paths.dedup_paths(out)


@dataclass(slots=True)
class _InFlightRun:
    case_dir: Path
    case_instance_id: str
    round_id: int
    attempt_id: int
    deadline: float | None
    input_sid: str
    output_sid: str = ""
    task: asyncio.Task[bool] = dataclasses.field(init=False)

    @property
    def key(self) -> tuple[Path, str, int]:
        return self.case_dir, self.case_instance_id, self.round_id

    @property
    def task_id(self) -> str:
        return f"{paths.attempt_key(self.round_id, self.attempt_id)}_sizing_online"

    @property
    def output_path(self) -> Path:
        return (
            paths.attempt_dir(self.case_dir, self.round_id, self.attempt_id)
            / "sizing_model_state.json"
        )


def _published_session(cdir: Path, round_id: int) -> tuple[str, str] | None:
    """Recover only the session that published this round, never a later S3 call."""
    model = load_published_model(cdir)
    if not model or model.get("last_online_round") != round_id or not model.get("source_task_id"):
        return None
    rows = _rjson(cdir / "agent_sessions.json")
    if not isinstance(rows, list):
        return None
    sizing_rows = (
        row for row in reversed(rows) if isinstance(row, dict) and row.get("role") == C.ROLE_SIZING
    )
    latest = next(sizing_rows, {})
    if latest.get("task_id") != model["source_task_id"] or latest.get("status") != "COMPLETED":
        return None
    previous = next(
        (
            row["session_id"]
            for row in sizing_rows
            if row.get("status") == "COMPLETED" and row.get("session_id")
        ),
        "",
    )
    return previous, str(latest.get("session_id") or "")


def _resume_id(ctx: Any, handoff: tuple[str, str] | None) -> str:
    current = str((ctx.ls.get("active_agent_sessions") or {}).get("sizing_session_id") or "")
    if handoff and handoff[1] and (not current or current == handoff[0]):
        return handoff[1]
    return current


def _candidate(run: _InFlightRun) -> tuple[dict[str, Any], int] | None:
    """The empty-exit probe and the publisher must agree on identity and version."""
    cand = _rjson(run.output_path)
    ok, _ = _validate_sizing_model_state(
        cand, case_id=run.case_dir.name, expected_round=run.round_id, expected_task_id=run.task_id
    )
    if not ok:
        return None
    pub = load_published_model(run.case_dir) or {}
    version = pub.get("model_version", 0)
    if (pub.get("last_online_round") or 0) > run.round_id or cand["model_version"] < version:
        return None
    return cand, version


class RoundSizing:
    """Per-daemon manager decoupling S2 sizing_online from S2 attempts and S3 prediction."""

    def __init__(self, *, timeout_s: float | None = None) -> None:
        if timeout_s is not None and (not _is_finite_num(timeout_s) or float(timeout_s) <= 0.0):
            raise ValueError(f"timeout_s must be positive finite float or None, got {timeout_s!r}")
        self._timeout_s: float | None = float(timeout_s) if timeout_s is not None else None
        self._active: _InFlightRun | None = None
        self._done_round: tuple[Path, str, int] | None = None

    def _effective_timeout_s(self, ctx: Any) -> float | None:
        if self._timeout_s is not None:
            return self._timeout_s
        if ctx.hooks is not None:
            ht = ctx.hooks.sizing_timeout_s
            if _is_finite_num(ht) and float(ht) > 0.0:
                return float(ht)
        return _env_sizing_timeout_s()

    def _can_publish(self, run: _InFlightRun, spec: Mapping[str, Any] | None) -> bool:
        # Only the active task owns publication. Recheck its deadline after synchronous work, too.
        if self._active is not run or SS.stop_reason(run.case_dir):
            return False
        if run.deadline is not None and asyncio.get_running_loop().time() >= run.deadline:
            return False
        state = _rjson(run.case_dir / "loop_state.json")
        if not isinstance(state, dict) or state.get("case_instance_id") != run.case_instance_id:
            return False
        rnd = state.get("current_round")
        if not _is_nonneg_int(rnd) or rnd > run.round_id:
            return False
        if rnd != run.round_id:
            return True
        stage, attempt = state.get("stage"), state.get("current_attempt")
        if stage != C.S3_INTEGRATE:
            return stage != C.S4_FORMAL
        if not _is_pos_int(attempt) or "sizing_recommendation_sha256" in SS.frozen_attempt(
            state, rnd, attempt
        ):
            return False
        rec = _rjson(paths.attempt_dir(run.case_dir, rnd, attempt) / "sizing_recommendation.json")
        if spec is not None and isinstance(rec, dict):
            with contextlib.suppress(C.GateError):
                V.validate_sizing_recommendation(rec, spec)
                return False
        return True

    def _publish(self, run: _InFlightRun, ctx: Any, spec: Mapping[str, Any] | None) -> None:
        root = run.case_dir / "sizing_model_state.json"
        if root.is_symlink():
            raise ValueError(f"refusing to publish through symlink: {root}")
        if not (candidate := _candidate(run)):
            raise ValueError(f"missing, invalid or stale candidate: {run.output_path}")
        doc, version = candidate
        records = _collect_verified_s3_calibrations(
            run.case_dir, run.round_id, run.attempt_id, ctx.ls, spec
        )
        ok, reason = _validate_candidate_residuals(doc["calibration_residuals"], records)
        if not ok:
            raise ValueError(reason)
        if not self._can_publish(run, spec):
            raise ValueError("model publication window closed during validation")
        if doc["model_version"] > version:
            doc.update(
                calibration_residuals=records,
                last_online_round=run.round_id,
                source_task_id=run.task_id,
            )
            SS.atomic_write_json(root, doc)

    async def _run_online(
        self, run: _InFlightRun, ctx: Any, previous: asyncio.Task[bool] | None
    ) -> bool:
        try:
            if previous is not None:
                await asyncio.gather(previous, return_exceptions=True)
            spec = _load_spec(ctx, run.case_dir)
            if not self._can_publish(run, spec):
                return False
            # An unpublished candidate left by a crash cannot satisfy a fresh dispatch.
            out = run.output_path
            out.parent.mkdir(parents=True, exist_ok=True)
            if out.exists() or out.is_symlink():
                os.replace(out, out.with_suffix(".json.prev"))
            inputs = sizing_inputs(ctx, run.round_id, run.attempt_id)
            async with asyncio.timeout_at(run.deadline):
                result = await ctx.run(
                    C.ROLE_SIZING,
                    run.task_id,
                    inputs,
                    [out],
                    resume_id=run.input_sid or None,
                    s2_mode=ctx.ls.get("s2_mode"),
                    round_intent=ctx.ls.get("round_intent"),
                    is_done_fn=lambda: _candidate(run) is not None,
                )
            if result.status != "COMPLETED" or result.exit_code != 0:
                return False
            self._publish(run, ctx, spec)
            run.output_sid = result.session_id
            return True
        except TimeoutError:
            return False
        except (RuntimeError, OSError, ValueError) as exc:
            logging.getLogger(__name__).warning("%s failed: %s", run.task_id, exc)
            return False
        finally:
            if self._active is run:
                self._done_round = run.key

    def start(self, ctx: Any, round_id: int, attempt_id: int) -> asyncio.Task[bool] | None:
        """Start once per round against a snapshot, without mutating the S2 caller's state."""
        cdir = Path(ctx.cdir).resolve()
        inst = ctx.ls["case_instance_id"]
        key = (cdir, inst, round_id)
        if SS.stop_reason(cdir) or self._done_round == key:
            return None
        old = self._active
        if old and old.key == key:
            return old.task if not old.task.done() else None
        if (load_published_model(cdir) or {}).get("last_online_round") == round_id:
            self._done_round = key
            return None

        previous, handoff = None, None
        if old is not None:
            if not old.task.done():
                old.task.cancel()
                previous = old.task
            elif (old.case_dir, old.case_instance_id) == (cdir, inst):
                handoff = old.input_sid, old.output_sid

        state = copy.deepcopy(ctx.ls)
        state.update(stage=C.S2_OPTIMIZE, current_round=round_id, current_attempt=attempt_id)
        snapshot = dataclasses.replace(ctx, stage=C.S2_OPTIMIZE, ls=state)
        budget = self._effective_timeout_s(ctx)
        deadline = asyncio.get_running_loop().time() + budget if budget is not None else None
        run = _InFlightRun(cdir, inst, round_id, attempt_id, deadline, _resume_id(ctx, handoff))
        self._active = run
        run.task = asyncio.create_task(self._run_online(run, snapshot, previous), name=run.task_id)
        return run.task

    async def finish(self, ctx: Any, *, timeout_s: float | None = None) -> bool:
        """Join before S3 prediction, including a daemon restarted directly in S3."""
        if timeout_s is not None and (not _is_finite_num(timeout_s) or timeout_s < 0):
            raise ValueError(f"timeout_s must be non-negative finite float, got {timeout_s!r}")
        cdir = Path(ctx.cdir).resolve()
        run = self._active
        if SS.stop_reason(cdir) or (
            run and run.key != (cdir, ctx.ls["case_instance_id"], ctx.ls["current_round"])
        ):
            await self.close()
            return False

        if run is None:
            handoff = _published_session(cdir, ctx.ls["current_round"])
        else:
            try:
                if not run.task.done():
                    await asyncio.wait({run.task}, timeout=timeout_s)
            except asyncio.CancelledError:
                if self._active is run:
                    await self.close()
                raise
            if self._active is not run:
                return False
            if not run.task.done():
                self._done_round = run.key
                await self.close()
                return False
            self._active = None
            if run.task.cancelled() or not run.task.result() or SS.stop_reason(cdir):
                return False
            handoff = run.input_sid, run.output_sid

        if handoff and (sid := _resume_id(ctx, handoff)):
            ctx.ls.setdefault("active_agent_sessions", {})["sizing_session_id"] = sid
        return run is not None

    async def close(self) -> None:
        """Revoke publication before cancellation, then let the task release resources."""
        run, self._active = self._active, None
        if run is not None:
            run.task.cancel()
            await asyncio.gather(run.task, return_exceptions=True)
